#include "slottab.h"

#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>

#include "log.h"
#include "types.h"

#ifndef MAP_NORESERVE
#define MAP_NORESERVE 0
#endif

#define EVICT_BATCH 8

#ifdef TEST_BUILD
static size_t g_map_limit = SIZE_MAX;

void slottab_test_limit_map(size_t bytes) {
    g_map_limit = bytes ? bytes : SIZE_MAX;
}
#endif

int slottab_init(SlotTab *t, int nslots, size_t stride, size_t path_off,
                 void (*init_entry)(void *)) {
    memset(t, 0, sizeof(*t));
    int max = nslots > SLOTTAB_MAX ? nslots : SLOTTAB_MAX;
    void *base = MAP_FAILED;
    for (;;) {
        base = mmap(NULL, (size_t)max * stride, PROT_READ | PROT_WRITE,
                    MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
#ifdef TEST_BUILD
        if (base != MAP_FAILED && (size_t)max * stride > g_map_limit) {
            munmap(base, (size_t)max * stride);
            base = MAP_FAILED;
        }
#endif
        if (base != MAP_FAILED || max <= nslots) break;
        max = max / 2 > nslots ? max / 2 : nslots;
    }
    if (base == MAP_FAILED) { errno = ENOMEM; return -1; }
    t->base = base;
    t->stride = stride;
    t->mapped = (size_t)max * stride;
    t->normal = nslots;
    t->threshold = nslots / 2;
    t->used_hi = nslots;
    t->init_entry = init_entry;
    t->inited = calloc((size_t)max, 1);
    if (!t->inited ||
        pathidx_init(&t->ix, nslots, max, nslots,
                     (const char *)base + path_off, stride) != 0) {
        free(t->inited);
        munmap(base, t->mapped);
        memset(t, 0, sizeof(*t));
        errno = ENOMEM;
        return -1;
    }
    if (max < SLOTTAB_MAX)
        LOG_WARN(LOG_SUB_SLOTCASK, "cache table reserved %d slots of %d", max,
                 SLOTTAB_MAX);
    for (int i = 0; i < nslots; i++) slottab_prepare(t, i);
    return 0;
}

void slottab_prepare(SlotTab *t, int slot) {
    if (t->inited[slot]) return;
    t->init_entry((char *)t->base + (size_t)slot * t->stride);
    t->inited[slot] = 1;
}

void slottab_destroy(SlotTab *t, void (*destroy_entry)(void *)) {
    if (!t->base) return;
    for (int i = 0; i < t->ix.max; i++)
        if (t->inited[i])
            destroy_entry((char *)t->base + (size_t)i * t->stride);
    pathidx_destroy(&t->ix);
    free(t->inited);
    munmap(t->base, t->mapped);
    memset(t, 0, sizeof(*t));
}

void slottab_insert(SlotTab *t, uint32_t hash, int slot) {
    pathidx_insert(&t->ix, hash, slot);
    if (slot >= t->used_hi) {
        /* One line per doubling of the normal size. */
        for (long at = t->normal; at <= slot; at *= 2)
            if (at >= t->used_hi) {
                LOG_WARN(LOG_SUB_SLOTCASK,
                         "file cache holds more than %ld open files", at);
                break;
            }
        t->used_hi = slot + 1;
    }
}

/* Up to EVICT_BATCH entries in use, oldest first. */
static int oldest_in_use(const SlotTab *t, const SlotTabOps *ops, int *cand) {
    uint64_t age[EVICT_BATCH];
    int n = 0;
    for (int i = 0; i < t->used_hi; i++) {
        if (!ops->in_use(i)) continue;
        uint64_t a = ops->last_access(i);
        if (n == EVICT_BATCH && a >= age[n - 1]) continue;
        int j = n < EVICT_BATCH ? n++ : n - 1;
        for (; j > 0 && age[j - 1] > a; j--) {
            age[j] = age[j - 1];
            cand[j] = cand[j - 1];
        }
        age[j] = a;
        cand[j] = i;
    }
    return n;
}

int slottab_evict(SlotTab *t, const int *count, int floor, int want,
                  const SlotTabOps *ops) {
    int cand[EVICT_BATCH], ev = 0;
    int n = oldest_in_use(t, ops, cand);
    for (int i = 0; i < n && ev < want && *count >= floor; i++)
        if (ops->in_use(cand[i]) && ops->try_evict(cand[i]) > 0) ev++;
    /* The oldest were busy: try every other entry. */
    for (int i = 0; i < t->used_hi && ev < want && *count >= floor; i++)
        if (ops->in_use(i) && ops->try_evict(i) > 0) ev++;
    return ev;
}

int slottab_admit(SlotTab *t, uint32_t hash, const char *path,
                  const int *count, const SlotTabOps *ops, int *found) {
    for (;;) {
        int slot = pathidx_probe(&t->ix, hash, path, found);
        if (*found) return slot;
        if (__atomic_load_n(count, __ATOMIC_RELAXED) >= t->threshold) {
            slottab_evict(t, count, t->threshold, 2, ops);
            slot = pathidx_probe(&t->ix, hash, path, found);  /* mutex was dropped */
            if (*found) return slot;
        }
        if (slot < 0) {
            errno = ENFILE;       /* every reserved slot holds a file in use */
            return -1;
        }
        slottab_prepare(t, slot);
        if (!ops->try_lock || ops->try_lock(slot) == 0) return slot;
        ops->yield_table();       /* a late waiter is still leaving the slot */
    }
}

int cache_file_replaced(int fd, const char *path) {
    struct stat a, b;
    if (stat(path, &b) != 0) return errno == ENOENT ? 1 : -1;
    if (fstat(fd, &a) != 0) return -1;
    return a.st_dev != b.st_dev || a.st_ino != b.st_ino;
}

#define SHED_MAX 4
static int (*g_shed[SHED_MAX])(void);

void slottab_register_shed(int (*shed_one)(void)) {
    for (int i = 0; i < SHED_MAX; i++) {
        int (*expected)(void) = NULL;
        if (__atomic_load_n(&g_shed[i], __ATOMIC_ACQUIRE) == shed_one) return;
        if (__atomic_compare_exchange_n(&g_shed[i], &expected, shed_one, 0,
                                        __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
            return;
        if (expected == shed_one) return;
    }
}

int cache_shed_any(void) {
    for (int i = 0; i < SHED_MAX; i++) {
        int (*fn)(void) = __atomic_load_n(&g_shed[i], __ATOMIC_ACQUIRE);
        if (fn && fn()) return 1;
    }
    return 0;
}

/* 1 = retry; 0 = fail with the caller's errno, which is preserved. */
static int shed_and_retry(void) {
    int err = errno;
    if (err != EMFILE && err != ENFILE && err != ENOMEM) return 0;
    int shed = cache_shed_any();
    errno = err;
    return shed;
}

int open_shed(const char *path, int flags, ...) {
    mode_t mode = 0;
    if (flags & O_CREAT) {
        va_list ap;
        va_start(ap, flags);
        mode = (mode_t)va_arg(ap, int);
        va_end(ap);
    }
    int fd;
    do { fd = open(path, flags, mode); } while (fd < 0 && shed_and_retry());
    return fd;
}

void *mmap_shed(void *addr, size_t len, int prot, int flags, int fd, off_t off) {
    void *m;
    do { m = mmap(addr, len, prot, flags, fd, off); }
    while (m == MAP_FAILED && shed_and_retry());
    return m;
}

DIR *opendir_shed(const char *path) {
    DIR *d;
    do { d = opendir(path); } while (!d && shed_and_retry());
    return d;
}

FILE *fopen_shed(const char *path, const char *mode) {
    FILE *f;
    do { f = fopen(path, mode); } while (!f && shed_and_retry());
    return f;
}

int mkstemp_shed(char *tmpl) {
    /* A failed mkstemp may leave the template changed: restore the X's. */
    size_t n = strlen(tmpl);
    int fd;
    for (;;) {
        fd = mkstemp(tmpl);
        if (fd >= 0 || !shed_and_retry()) return fd;
        if (n >= 6) memcpy(tmpl + n - 6, "XXXXXX", 6);
    }
}

#ifdef TEST_BUILD
#include <limits.h>
#include <stdio.h>

typedef struct { int cache; char *path; } HeldLock;
static __thread HeldLock *t_held;
static __thread int t_nheld, t_cap;
static int g_lockrule_on = 1;

void lockrule_test_enable(int on) {
    __atomic_store_n(&g_lockrule_on, on, __ATOMIC_RELEASE);
}

/* Length of "<indexes>/<field>" and of "<indexes>" in "<indexes>/<field>/N". */
static void split_index_path(const char *p, size_t *field, size_t *indexes) {
    const char *a = strrchr(p, '/');
    *field = a ? (size_t)(a - p) : 0;
    size_t i = *field;
    while (i > 0 && p[i - 1] != '/') i--;
    *indexes = i;
}

static __thread int t_gates;
static __thread int t_lock_pool;

void lockrule_lock_pool_thread(void) { t_lock_pool = 1; }

static void lockrule_fail(const char *why, const char *held) {
    fprintf(stderr, "LOCK RULE: %s\n  holding %s\n", why, held);
    abort();
}

void lockrule_gate_wait(void) {
    if (!__atomic_load_n(&g_lockrule_on, __ATOMIC_ACQUIRE)) return;
    if (t_lock_pool) lockrule_fail("writer gate on a lock-holder thread", "-");
}

void lockrule_gate_held(int delta) { t_gates += delta; }

void lockrule_queue(void) {
    if (!__atomic_load_n(&g_lockrule_on, __ATOMIC_ACQUIRE)) return;
    if (t_nheld > 0) lockrule_fail("pool work queued while holding a file", t_held[0].path);
    if (t_gates > 0) lockrule_fail("pool work queued while holding a writer gate", "-");
}

/* A lock-holder pool task may take a segment, but nothing that a caller could
   hold against it: not while the caller holds a btree or bitmap entry. */
void lockrule_queue_locked(void) {
    if (!__atomic_load_n(&g_lockrule_on, __ATOMIC_ACQUIRE)) return;
    for (int i = 0; i < t_nheld; i++)
        if (t_held[i].cache == LR_BT || t_held[i].cache == LR_BM)
            lockrule_fail("lock-holder work queued under an index file",
                          t_held[i].path);
}

static const char *unsafe_after(const HeldLock *h, int cache, const char *path) {
    if (h->cache == cache && strcmp(h->path, path) == 0) return "already held";
    if (cache == LR_KF) return "keyfile after another file";
    if (cache == LR_SEG && h->cache == LR_SEG) return "second segment";
    if ((cache == LR_BM || cache == LR_BT) && h->cache == cache) {
        size_t f1, d1, f2, d2;
        split_index_path(h->path, &f1, &d1);
        split_index_path(path, &f2, &d2);
        if (cache == LR_BM && d1 == d2 && strncmp(h->path, path, d1) == 0 &&
            strcmp(path, h->path) < 0)
            return "bitmap before a held one";
        if (cache == LR_BT && f1 == f2 && strncmp(h->path, path, f1) == 0 &&
            strcmp(path + f2, h->path + f1) < 0)
            return "lower index shard than a held one";
    }
    return NULL;
}

void lockrule_check(int cache, const char *path) {
    if (!__atomic_load_n(&g_lockrule_on, __ATOMIC_ACQUIRE)) return;
    if (cache == LR_KF && t_lock_pool)
        lockrule_fail("keyfile on a lock-holder thread", path);
    for (int i = 0; i < t_nheld; i++) {
        const char *why = unsafe_after(&t_held[i], cache, path);
        if (!why) continue;
        fprintf(stderr, "LOCK RULE: %s\n  holding %s\n  wants   %s\n", why,
                t_held[i].path, path);
        abort();
    }
}

void lockrule_add(int cache, const char *path) {
    if (t_nheld == t_cap) {
        int n = t_cap ? t_cap * 2 : 64;
        HeldLock *a = realloc(t_held, (size_t)n * sizeof(*a));
        if (!a) abort();
        t_held = a;
        t_cap = n;
    }
    t_held[t_nheld].cache = cache;
    t_held[t_nheld].path = strdup(path);
    if (!t_held[t_nheld].path) abort();
    t_nheld++;
}

void lockrule_remove(int cache, const char *path) {
    for (int i = t_nheld - 1; i >= 0; i--) {
        if (t_held[i].cache != cache || strcmp(t_held[i].path, path) != 0) continue;
        free(t_held[i].path);
        t_held[i] = t_held[--t_nheld];
        break;
    }
    if (t_nheld == 0) {      /* leave nothing behind when the thread exits */
        free(t_held);
        t_held = NULL;
        t_cap = 0;
    }
}
#endif
