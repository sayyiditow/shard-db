/* Admission to a full cache: an open succeeds with a locked, cached entry and
 * never waits for a handle on another file. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "shard_db_internal.h"
#include "shard_test_ctl.h"
#include "slotcask.h"
#include "slottab.h"
#include "btree.h"
#include "bitmap.h"

#define NFILES 64
#define CAP 16

typedef enum { C_KF, C_SEG, C_BM, C_BT } Kind;

static char g_dir[256];

static void file_path(char *out, size_t n, Kind k, int i) {
    static const char *const ext[] = { "kf", "dat", "bm", "idx" };
    snprintf(out, n, "%s/f%03d.%s", g_dir, i, ext[k]);
}

static void child_caches(void) {
    parallel_inline_enter();   /* an inherited IO pool has no threads */
    lockrule_test_enable(0);   /* one thread holds many files on purpose */
    alarm(30);
    slotcask_shutdown();
    bm_cache_shutdown();
    bt_cache_shutdown();
    bm_test_set_cache_cap(CAP);
    slotcask_init(CAP, CAP);
    bm_cache_init(CAP);
    bt_cache_init(CAP);
}

static int count_entries(Kind k, const char *path) {
    int n = 0;
    ShardDb *db = g_db;
    if (k == C_KF) {
        pthread_mutex_lock(&db->kfcache_lock);
        for (int i = 0; i < db->kfcache_slots; i++)
            n += db->kfcache[i].used && !strcmp(db->kfcache[i].path, path);
        pthread_mutex_unlock(&db->kfcache_lock);
    } else if (k == C_SEG) {
        pthread_mutex_lock(&db->segcache_lock);
        for (int i = 0; i < db->segcache_slots; i++)
            n += db->segcache[i].used && !strcmp(db->segcache[i].path, path);
        pthread_mutex_unlock(&db->segcache_lock);
    } else if (k == C_BM) {
        pthread_mutex_lock(&db->bm_cache_lock);
        for (int i = 0; i < db->bm_cache_slots; i++)
            n += db->bm_cache[i].used && !strcmp(db->bm_cache[i].path, path);
        pthread_mutex_unlock(&db->bm_cache_lock);
    } else {
        /* bt_cache* are macros over g_db. */
        pthread_mutex_lock(&bt_cache_lock);
        for (int i = 0; i < bt_cache_slots; i++)
            n += bt_cache[i].used == 1 && !strcmp(bt_cache[i].path, path);
        pthread_mutex_unlock(&bt_cache_lock);
    }
    return n;
}

typedef struct {
    SlotcaskKfHandle kf;
    SlotcaskSegHandle seg;
    BitmapShard *bm;
    BtRangeIter *bt;
    int slot;
} Handle;

static int open_file(Kind k, const char *path, int writer, Handle *h) {
    h->slot = -1;
    if (k == C_KF) {
        if (kfcache_acquire(&h->kf, path, 8, writer) != 0) return -1;
        h->slot = h->kf.slot;
    } else if (k == C_SEG) {
        if (segcache_acquire(&h->seg, path, 1, writer) != 0) return -1;
        h->slot = h->seg.slot;
    } else if (k == C_BM) {
        h->bm = bm_open(path, 64, 1, 1, 2, writer);
        if (!h->bm) return -1;
    } else {
        h->bt = btree_range_iter_open(path, "", 0, 0,
                                      "\xff\xff\xff\xff", 4, 0, 0);
        if (!h->bt) return -1;
    }
    return 0;
}

static void close_file(Kind k, Handle *h) {
    if (k == C_KF) kfcache_release(&h->kf);
    else if (k == C_SEG) segcache_release(&h->seg);
    else if (k == C_BM) bm_close(h->bm);
    else btree_range_iter_close(h->bt);
}

/* Create file i of kind k (keyfile, segment and bitmap opens create). */
static int create_file(Kind k, int i) {
    char p[300];
    file_path(p, sizeof(p), k, i);
    if (k == C_BT) {
        uint8_t hash[16] = { (uint8_t)i, 1 };
        return btree_insert(p, "v1", 2, hash) < 0 ? -1 : 0;
    }
    Handle h;
    if (open_file(k, p, 1, &h) != 0) return -1;
    close_file(k, &h);
    return 0;
}

/* All entries in use, in one cache. */
static int used_entries(Kind k) {
    int n = 0;
    ShardDb *db = g_db;
    if (k == C_KF) {
        pthread_mutex_lock(&db->kfcache_lock);
        for (int i = 0; i < db->kfcache_slots; i++) n += db->kfcache[i].used != 0;
        pthread_mutex_unlock(&db->kfcache_lock);
    } else if (k == C_SEG) {
        pthread_mutex_lock(&db->segcache_lock);
        for (int i = 0; i < db->segcache_slots; i++) n += db->segcache[i].used != 0;
        pthread_mutex_unlock(&db->segcache_lock);
    } else if (k == C_BM) {
        pthread_mutex_lock(&db->bm_cache_lock);
        for (int i = 0; i < db->bm_cache_slots; i++) n += db->bm_cache[i].used != 0;
        pthread_mutex_unlock(&db->bm_cache_lock);
    } else {
        pthread_mutex_lock(&bt_cache_lock);
        for (int i = 0; i < bt_cache_slots; i++) n += bt_cache[i].used != 0;
        pthread_mutex_unlock(&bt_cache_lock);
    }
    return n;
}

static int create_files(Kind k, int from, int to) {
    for (int i = from; i < to; i++)
        if (create_file(k, i) != 0) return -1;
    return 0;
}

/* A held handle must be a cached one: an uncached one has no lock. */
static int held_cached(Kind k, const Handle *h) {
    if (k == C_KF) return h->kf.slot >= 0;
    if (k == C_SEG) return h->seg.slot >= 0;
    return 1;   /* bitmap handles are always cached; btree: counted */
}

#define HELD 40

/* One thread holds more files than the cache has slots. */
static int full_grows(Kind k) {
    child_caches();
    if (create_files(k, 0, HELD + 64) != 0) return 2;
    static Handle h[HELD];
    for (int i = 0; i < HELD; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        if (open_file(k, p, 0, &h[i]) != 0) {
            fprintf(stderr, "  open %d failed: errno %d\n", i, errno);
            return 3;
        }
        if (!held_cached(k, &h[i])) return 4;
        if (count_entries(k, p) != 1) return 5;
    }
    for (int i = 0; i < HELD; i++) close_file(k, &h[i]);
    for (int i = HELD; i < HELD + 64; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        Handle a;
        if (open_file(k, p, 0, &a) != 0) return 6;
        close_file(k, &a);
    }
    if (used_entries(k) > CAP) {
        fprintf(stderr, "  %d entries left\n", used_entries(k));
        return 7;
    }
    return 0;
}

typedef struct {
    ShardDb *db;
    Kind k;
    char path[300];
    _Atomic int done;
    int rc;
} Opener;

static void *writer_thread(void *arg) {
    Opener *o = arg;
    g_db = o->db;
    if (o->k == C_BT) {
        uint8_t hash[16] = { 200, 2 };
        o->rc = btree_insert(o->path, "v2", 2, hash) < 0 ? -1 : 0;
    } else {
        Handle h;
        o->rc = open_file(o->k, o->path, 1, &h);
        if (o->rc == 0) close_file(o->k, &h);
    }
    atomic_store(&o->done, 1);
    return NULL;
}

static int done_within(Opener *o, int ms) {
    for (int i = 0; i < ms && !atomic_load(&o->done); i++) usleep(1000);
    return atomic_load(&o->done);
}

static int start_writer(Opener *o, Kind k, int file, pthread_t *t) {
    memset(o, 0, sizeof(*o));
    o->db = g_db;
    o->k = k;
    file_path(o->path, sizeof(o->path), k, file);
    return pthread_create(t, NULL, writer_thread, o);
}

static int hold(Kind k, int from, int to, Handle *h) {
    for (int i = from; i < to; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        if (open_file(k, p, 0, &h[i - from]) != 0) return -1;
    }
    return 0;
}

/* Handles on other files must not delay a writer. */
static int writer_ignores_others(Kind k) {
    child_caches();
    if (create_files(k, 0, 17) != 0) return 2;
    static Handle h[16];
    if (hold(k, 0, 16, h) != 0) return 3;
    Opener o;
    pthread_t t;
    if (start_writer(&o, k, 16, &t) != 0) return 4;
    int done = done_within(&o, 3000);
    for (int i = 0; i < 16; i++) close_file(k, &h[i]);
    pthread_join(t, NULL);
    return !done ? 5 : o.rc ? 6 : 0;
}

/* Ten held files older than one idle file: the idle one is still closed. */
static int evict_past_busy(Kind k) {
    child_caches();
    if (create_files(k, 0, 22) != 0) return 2;
    static Handle h[20];
    if (hold(k, 0, 20, h) != 0) return 3;
    Handle a;
    char p[300], q[300];
    file_path(p, sizeof(p), k, 20);
    if (open_file(k, p, 0, &a) != 0) return 4;
    close_file(k, &a);
    int before = used_entries(k);
    file_path(q, sizeof(q), k, 21);
    if (open_file(k, q, 0, &a) != 0) return 5;
    close_file(k, &a);
    int rc = count_entries(k, p) != 0 ? 6 : used_entries(k) > before ? 7 : 0;
    for (int i = 0; i < 20; i++) close_file(k, &h[i]);
    return rc;
}

/* Two threads meet here (pthread_barrier_t is not on macOS). */
static pthread_mutex_t g_bar_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_bar_cond = PTHREAD_COND_INITIALIZER;
static int g_bar_waiting;

static void meet(void) {
    pthread_mutex_lock(&g_bar_lock);
    if (++g_bar_waiting == 2) pthread_cond_broadcast(&g_bar_cond);
    while (g_bar_waiting < 2) pthread_cond_wait(&g_bar_cond, &g_bar_lock);
    pthread_mutex_unlock(&g_bar_lock);
}

static void *window_thread(void *arg) {
    Opener *o = arg;
    g_db = o->db;
    int base = o->rc;
    static __thread Handle h[9];
    o->rc = 0;
    for (int i = 0; i < 8; i++) {
        char p[300];
        file_path(p, sizeof(p), C_BM, base + i);
        if (open_file(C_BM, p, 1, &h[i]) != 0) o->rc = -1;
    }
    meet();
    char p[300];
    file_path(p, sizeof(p), C_BM, base + 8);
    if (open_file(C_BM, p, 1, &h[8]) != 0) o->rc = -1;
    else close_file(C_BM, &h[8]);
    for (int i = 0; i < 8; i++)
        if (h[i].bm) close_file(C_BM, &h[i]);
    return NULL;
}

static int bm_two_windows(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_BM, 0, 18) != 0) return 2;
    g_bar_waiting = 0;
    Opener o[2] = { { .db = g_db, .rc = 0 }, { .db = g_db, .rc = 9 } };
    pthread_t t[2];
    for (int i = 0; i < 2; i++)
        if (pthread_create(&t[i], NULL, window_thread, &o[i]) != 0) return 3;
    for (int i = 0; i < 2; i++) pthread_join(t[i], NULL);
    return o[0].rc || o[1].rc ? 4 : 0;
}

/* The save of an idle dirty file fails while another file is opened. */
static int bm_flush_failure_elsewhere(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_BM, 0, 17) != 0) return 2;
    bm_cache_shutdown();
    bm_cache_init(CAP);
    static Handle h[15];
    if (hold(C_BM, 0, 15, h) != 0) return 3;
    char dirty[300], p[300];
    file_path(dirty, sizeof(dirty), C_BM, 15);
    Handle a;
    if (open_file(C_BM, dirty, 1, &a) != 0) return 4;
    uint8_t yes = 1;
    if (bm_set(a.bm, &yes, 1, 3) != 0) return 5;
    close_file(C_BM, &a);
    bm_test_fail_flush_next(EIO);
    file_path(p, sizeof(p), C_BM, 16);
    if (open_file(C_BM, p, 0, &a) != 0) {
        fprintf(stderr, "  open failed: errno %d\n", errno);
        return 6;
    }
    close_file(C_BM, &a);
    int rc = count_entries(C_BM, dirty) == 1 ? 0 : 7;
    for (int i = 0; i < 15; i++) close_file(C_BM, &h[i]);
    return rc;
}

/* A writer on one of many held files still waits for its holder. */
static int bt_full_stays_locked(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_BT, 0, 35) != 0) return 2;
    static Handle h[33];
    if (hold(C_BT, 0, 33, h) != 0) return 3;
    Handle f;
    char p[300];
    file_path(p, sizeof(p), C_BT, 33);
    if (open_file(C_BT, p, 0, &f) != 0) return 4;
    Opener o;
    pthread_t t;
    if (start_writer(&o, C_BT, 33, &t) != 0) return 5;
    int early = done_within(&o, 200);
    close_file(C_BT, &f);
    int done = done_within(&o, 3000);
    for (int i = 0; i < 33; i++) close_file(C_BT, &h[i]);
    pthread_join(t, NULL);
    return early ? 6 : !done ? 7 : o.rc ? 8 : 0;
}

/* A reader of the old file and a reader of its replacement: a writer waits
   for the second one only. */
typedef struct { ShardDb *db; const char *path; BtEntry *entry; int rc; } Publish;

static void *publish_once(void *raw) {
    Publish *p = raw;
    g_db = p->db;
    p->rc = btree_bulk_build(p->path, p->entry, 1);
    return NULL;
}

static int bt_replaced_file(Kind unused) {
    (void)unused;
    child_caches();
    char p[300];
    file_path(p, sizeof(p), C_BT, 0);
    if (create_file(C_BT, 0) != 0) return 2;
    for (int second = 1; second >= 0; second--) {
        Handle old, cur;
        if (open_file(C_BT, p, 0, &old) != 0) return 3;
        uint8_t hash[16] = { 7, 7 };
        BtEntry e = { "v9", 2, { 0 } };
        memcpy(e.hash, hash, 16);
        Publish pub = { g_db, p, &e, -1 };
        pthread_t pt;
        if (pthread_create(&pt, NULL, publish_once, &pub) != 0) return 4;
        pthread_join(pt, NULL);
        if (pub.rc != 0) return 4;
        if (second && open_file(C_BT, p, 0, &cur) != 0) return 5;
        Opener o;
        pthread_t t;
        if (start_writer(&o, C_BT, 0, &t) != 0) return 6;
        if (second) {
            done_within(&o, 100);
            close_file(C_BT, &old);
            int early = done_within(&o, 200);
            close_file(C_BT, &cur);
            pthread_join(t, NULL);
            if (early) return 7;
        } else {
            int done = done_within(&o, 3000);
            close_file(C_BT, &old);
            pthread_join(t, NULL);
            if (!done) return 8;
        }
        if (o.rc) return 9;
    }
    return count_entries(C_BT, p) == 1 ? 0 : 10;
}

static void open_and_close_all(Kind k, int from, int to, int *bad) {
    for (int i = from; i < to; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        Handle h;
        if (open_file(k, p, 0, &h) != 0) { *bad = 1; return; }
        close_file(k, &h);
    }
}

/* Leave the process no free descriptor. */
static int exhaust_fds(void) {
    int fd = open("/dev/null", O_RDONLY);
    if (fd < 0) return -1;
    close(fd);
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) != 0) return -1;
    rl.rlim_cur = (rlim_t)fd;
    return setrlimit(RLIMIT_NOFILE, &rl);
}

/* Only `idle` has idle cached files; a cold open of `k` still succeeds. */
static int fd_limit(Kind k, Kind idle) {
    child_caches();
    if (create_files(k, 0, 1) != 0) return 2;
    if (create_files(idle, 20, 30) != 0) return 3;
    slotcask_shutdown();
    bm_cache_shutdown();
    bt_cache_shutdown();
    slotcask_init(CAP, CAP);
    bm_cache_init(CAP);
    bt_cache_init(CAP);
    int bad = 0;
    open_and_close_all(idle, 20, 30, &bad);
    if (bad) return 4;
    if (exhaust_fds() != 0) return 5;
    char p[300];
    file_path(p, sizeof(p), k, 0);
    Handle h;
    if (open_file(k, p, 0, &h) != 0) {
        fprintf(stderr, "  open failed: errno %d\n", errno);
        return 6;
    }
    close_file(k, &h);
    return 0;
}

static int fd_limit_all(Kind k) {
    static const Kind all[] = { C_KF, C_SEG, C_BM, C_BT };
    for (int i = 0; i < 4; i++) {
        pid_t pid = fork();
        if (pid < 0) return 20;
        if (pid == 0) { int rc = fd_limit(k, all[i]); fflush(NULL); _exit(rc); }
        int st = 0;
        if (waitpid(pid, &st, 0) != pid) return 21;
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
            fprintf(stderr, "  idle cache %d: status %d\n", i,
                    WIFEXITED(st) ? WEXITSTATUS(st) : -WTERMSIG(st));
            return 22;
        }
    }
    return 0;
}

/* New files are created under the same limit. */
static int fd_create(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_SEG, 20, 30) != 0) return 2;
    if (exhaust_fds() != 0) return 3;
    static const Kind kinds[] = { C_BT, C_BM, C_KF };
    for (int i = 0; i < 3; i++)
        if (create_file(kinds[i], 40 + i) != 0) {
            fprintf(stderr, "  create %d failed: errno %d\n", i, errno);
            return 4 + i;
        }
    return 0;
}

static atomic_int g_saving, g_release_save;

static void pause_save(void) {
    atomic_store(&g_saving, 1);
    while (!atomic_load(&g_release_save)) usleep(1000);
}

/* Leaves file 15 idle and dirty (bit 3) behind 15 held files. */
static int dirty_idle(Handle *h, char *dirty, size_t n) {
    child_caches();
    if (create_files(C_BM, 0, 20) != 0) return -1;
    bm_cache_shutdown();
    bm_cache_init(CAP);
    if (hold(C_BM, 0, 15, h) != 0) return -1;
    file_path(dirty, n, C_BM, 15);
    Handle a;
    if (open_file(C_BM, dirty, 1, &a) != 0) return -1;
    uint8_t yes = 1;
    if (bm_set(a.bm, &yes, 1, 3) != 0) return -1;
    close_file(C_BM, &a);
    return 0;
}

static int slow_save(Kind unused) {
    (void)unused;
    static Handle h[15];
    char dirty[300], p[300];
    if (dirty_idle(h, dirty, sizeof(dirty)) != 0) return 2;
    bm_test_set_flush_hook(pause_save);
    Opener evictor, same;
    pthread_t te, ts;
    if (start_writer(&evictor, C_BM, 16, &te) != 0) return 3;
    for (int i = 0; i < 3000 && !atomic_load(&g_saving); i++) usleep(1000);
    if (!atomic_load(&g_saving)) return 4;
    file_path(p, sizeof(p), C_BM, 0);
    Handle other;
    if (open_file(C_BM, p, 0, &other) != 0) return 5;   /* not delayed */
    close_file(C_BM, &other);
    if (start_writer(&same, C_BM, 15, &ts) != 0) return 6;
    if (done_within(&same, 200)) return 7;
    atomic_store(&g_release_save, 1);
    if (!done_within(&same, 5000) || !done_within(&evictor, 5000)) return 8;
    pthread_join(te, NULL);
    pthread_join(ts, NULL);
    Handle a;
    if (open_file(C_BM, dirty, 0, &a) != 0) return 9;
    uint8_t got = 0;
    if (bm_test(a.bm, &(uint8_t){1}, 1, 3) != 1) got = 1;
    close_file(C_BM, &a);
    for (int i = 0; i < 15; i++) close_file(C_BM, &h[i]);
    return got ? 10 : 0;
}

/* The dirty file was replaced: its failed save loses nothing, so the entry is
   dropped instead of kept. */
static int replaced_flush(Kind unused) {
    (void)unused;
    static Handle h[15];
    char dirty[300], repl[300], p[300];
    if (dirty_idle(h, dirty, sizeof(dirty)) != 0) return 2;
    file_path(repl, sizeof(repl), C_BM, 17);
    if (rename(repl, dirty) != 0) return 3;
    bm_test_fail_flush_next(EIO);
    file_path(p, sizeof(p), C_BM, 16);
    Handle a;
    if (open_file(C_BM, p, 0, &a) != 0) return 4;
    close_file(C_BM, &a);
    if (count_entries(C_BM, dirty) != 0) return 5;
    if (open_file(C_BM, dirty, 0, &a) != 0) return 6;
    close_file(C_BM, &a);
    for (int i = 0; i < 15; i++) close_file(C_BM, &h[i]);
    return 0;
}

/* Opens of one file race eviction of it: every handle holds its entry's
   current mapping. */
static atomic_int g_race_stop, g_race_stale, g_race_errors;
static char g_race_path[300];

typedef struct { ShardDb *db; Kind k; } Racer;

static void *race_open(void *raw) {
    Racer *r = raw;
    g_db = r->db;
    while (!atomic_load(&g_race_stop)) {
        Handle h;
        if (open_file(r->k, g_race_path, 0, &h) != 0) {
            atomic_fetch_add(&g_race_errors, 1);
            continue;
        }
        if (r->k == C_BT) { close_file(r->k, &h); continue; }
        const void *got = r->k == C_SEG ? (const void *)h.seg.map : bm_test_map(h.bm);
        int live = r->k == C_SEG && got == g_db->segcache[h.slot].map;
        if (r->k == C_BM) {
            pthread_mutex_lock(&g_db->bm_cache_lock);
            for (int i = 0; i < g_db->bm_cache_slots; i++)
                live |= g_db->bm_cache[i].used && got == g_db->bm_cache[i].map &&
                        !strcmp(g_db->bm_cache[i].path, g_race_path);
            pthread_mutex_unlock(&g_db->bm_cache_lock);
        }
        if (!live) atomic_fetch_add(&g_race_stale, 1);
        close_file(r->k, &h);
    }
    return NULL;
}

static void *race_shed(void *raw) {
    g_db = ((Racer *)raw)->db;
    while (!atomic_load(&g_race_stop)) cache_shed_any();
    return NULL;
}

static int open_vs_evict(Kind k) {
    child_caches();
    if (create_files(k, 0, 1) != 0) return 2;
    file_path(g_race_path, sizeof(g_race_path), k, 0);
    Racer r = { g_db, k };
    pthread_t t[9];
    for (int i = 0; i < 9; i++)
        if (pthread_create(&t[i], NULL, i < 6 ? race_open : race_shed, &r) != 0)
            return 3;
    sleep(5);
    atomic_store(&g_race_stop, 1);
    for (int i = 0; i < 9; i++) pthread_join(t[i], NULL);
    if (atomic_load(&g_race_stale) || atomic_load(&g_race_errors))
        fprintf(stderr, "  stale %d, failed opens %d\n",
                atomic_load(&g_race_stale), atomic_load(&g_race_errors));
    return atomic_load(&g_race_stale) ? 4 : atomic_load(&g_race_errors) ? 5 : 0;
}

/* Opens of a file being republished race eviction of it: none fails. */
static void *race_publish(void *raw) {
    Racer *r = raw;
    g_db = r->db;
    BtEntry row = { "v9", 2, { 7 } };
    while (!atomic_load(&g_race_stop))
        if (btree_bulk_build(g_race_path, &row, 1) != 0)
            atomic_fetch_add(&g_race_errors, 1);
    return NULL;
}

static int publish_vs_evict(Kind k) {
    child_caches();
    if (create_files(k, 0, 1) != 0) return 2;
    file_path(g_race_path, sizeof(g_race_path), k, 0);
    Racer r = { g_db, k };
    pthread_t t[7];
    for (int i = 0; i < 7; i++)
        if (pthread_create(&t[i], NULL, i < 4 ? race_open : i < 6 ? race_shed
                           : race_publish, &r) != 0)
            return 3;
    sleep(5);
    atomic_store(&g_race_stop, 1);
    for (int i = 0; i < 7; i++) pthread_join(t[i], NULL);
    if (atomic_load(&g_race_errors))
        fprintf(stderr, "  failed opens or publishes %d\n",
                atomic_load(&g_race_errors));
    return atomic_load(&g_race_errors) ? 5 : 0;
}

/* Other files, directories and temporary files get descriptors from idle cached
   files too. */
static int fd_other_opens(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_SEG, 20, 30) != 0) return 2;
    char p[300], tmp[300];
    file_path(p, sizeof(p), C_SEG, 20);
    if (exhaust_fds() != 0) return 3;
    int fd = open_shed(p, O_RDONLY);
    if (fd < 0) return 4;
    FILE *f = fopen_shed(p, "r");
    if (!f) return 6;
    DIR *d = opendir_shed(g_dir);
    if (!d) return 8;
    snprintf(tmp, sizeof(tmp), "%s/t-XXXXXX", g_dir);
    if (mkstemp_shed(tmp) < 0) return 10;
    return 0;
}

/* Logging at the descriptor limit never closes cached files from under the log
   lock: a failing save there would log again on the same thread. */
static int log_dead(Kind unused) {
    (void)unused;
    child_caches();
    alarm(8);
    if (create_files(C_KF, 0, 1) != 0) return 2;
    char p[300]; file_path(p, sizeof(p), C_KF, 0);
    Handle a; if (open_file(C_KF, p, 1, &a) != 0) return 3;
    close_file(C_KF, &a);            /* idle, dirty */
    snprintf(g_log_dir, PATH_MAX, "%s/logs", g_dir);
    g_log_level = 3;
    log_init(g_dir); usleep(200000);
    durability_test_sync_fail(DUR_SYNC_KF, NULL, 1, EIO);
    if (exhaust_fds() != 0) return 4;
    LOG_WARN(LOG_SUB_SERVER, "first");
    usleep(500000);
    LOG_WARN(LOG_SUB_SERVER, "second");   /* hangs if g_log_lock is stuck */
    return 0;
}
/* Nothing idle: EMFILE, and success after one release. */
static int fd_limit_all_held(Kind unused) {
    (void)unused;
    child_caches();
    if (create_files(C_KF, 0, 5) != 0) return 2;
    slotcask_shutdown();   /* so file 4 is not already open */
    slotcask_init(CAP, CAP);
    static Handle h[4];
    if (hold(C_KF, 0, 4, h) != 0) return 3;
    if (exhaust_fds() != 0) return 4;
    char p[300];
    file_path(p, sizeof(p), C_KF, 4);
    Handle a;
    errno = 0;
    if (open_file(C_KF, p, 0, &a) == 0) return 5;
    if (errno != EMFILE) return 6;
    close_file(C_KF, &h[0]);
    if (open_file(C_KF, p, 0, &a) != 0) return 7;
    close_file(C_KF, &a);
    return 0;
}

static int normal_sizes(Kind unused) {
    (void)unused;
    parallel_inline_enter();
    static const int caps[] = { 4096, 8192 };
    for (int i = 0; i < 2; i++) {
        slotcask_shutdown();
        bm_cache_shutdown();
        bt_cache_shutdown();
        g_db->fcache_cap = caps[i];
        g_db->btcache_cap = caps[i] / 4;
        if (shard_caches_init() != 0) return 2;
        if (g_db->kfcache_tab.threshold != caps[i]) return 3;
        if (g_db->segcache_tab.threshold != caps[i]) return 4;
        if (g_db->bm_cache_tab.threshold != caps[i]) return 5;
        if (bt_cache_tab.threshold != caps[i] / 4) return 6;
        if (shard_caches_init() != 0) return 7;
    }
    return 0;
}

static int in_child(int (*fn)(Kind), Kind k) {
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        int rc = fn(k);
        fflush(NULL);
        _exit(rc);
    }
    int st = 0;
    if (waitpid(pid, &st, 0) != pid) return -1;
    return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
}

static void make_dir(const char *tag) {
    snprintf(g_dir, sizeof(g_dir), "/tmp/shard-db-admit-%s-%d", tag,
             (int)getpid());
    mkdir(g_dir, 0755);
}

static void remove_dir(void) {
    char cmd[320];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", g_dir);
    if (system(cmd) != 0) fprintf(stderr, "cleanup failed: %s\n", g_dir);
}

static int run_case(int (*fn)(Kind), Kind k, const char *tag,
                    const char *what) {
    int __failed = 0;
    make_dir(tag);
    ASSERT_EQ_INT(in_child(fn, k), 0, what);
    remove_dir();
    return __failed;
}


#define CASE(name, fn, kind, tag, what)                        \
    static int name(void) { return run_case(fn, kind, tag, what); }
CASE(t_fd_create, fd_create, C_KF, "fdnew", "new files are created under the limit")
TEST_REGISTER("test-cache-fd-limit-create", t_fd_create)
CASE(t_slow_save, slow_save, C_BM, "slow", "a slow save delays only its own file")
TEST_REGISTER("test-cache-slow-save", t_slow_save)
CASE(t_replaced_flush, replaced_flush, C_BM, "replf", "a replaced file's failed save is ignored")
TEST_REGISTER("test-cache-bm-replaced-flush", t_replaced_flush)
CASE(t_race_seg, open_vs_evict, C_SEG, "raceseg", "a handle is never a stale mapping")
TEST_REGISTER("test-cache-open-vs-evict-seg", t_race_seg)
CASE(t_race_bm, open_vs_evict, C_BM, "racebm", "a handle is never a stale mapping")
TEST_REGISTER("test-cache-open-vs-evict-bm", t_race_bm)
CASE(t_race_bt, publish_vs_evict, C_BT, "racebt", "no open fails")
TEST_REGISTER("test-cache-publish-vs-evict-bt", t_race_bt)
CASE(t_fd_other, fd_other_opens, C_SEG, "fdoth", "other opens succeed under the limit")
TEST_REGISTER("test-cache-fd-limit-other-opens", t_fd_other)
CASE(t_log_fd, log_dead, C_KF, "logfd", "logging does not hang at the limit")
TEST_REGISTER("test-cache-fd-limit-logging", t_log_fd)
CASE(t_full_grows_kf, full_grows, C_KF, "fullkf", "a full cache still opens")
TEST_REGISTER("test-cache-full-grows-kf", t_full_grows_kf)
CASE(t_full_grows_seg, full_grows, C_SEG, "fullseg", "a full cache still opens")
TEST_REGISTER("test-cache-full-grows-seg", t_full_grows_seg)
CASE(t_full_grows_bm, full_grows, C_BM, "fullbm", "a full cache still opens")
TEST_REGISTER("test-cache-full-grows-bm", t_full_grows_bm)
CASE(t_full_grows_bt, full_grows, C_BT, "fullbt", "a full cache still opens")
TEST_REGISTER("test-cache-full-grows-bt", t_full_grows_bt)
CASE(t_writer_ignores_others_kf, writer_ignores_others, C_KF, "writkf", "other holders do not delay a writer")
TEST_REGISTER("test-cache-writer-ignores-others-kf", t_writer_ignores_others_kf)
CASE(t_writer_ignores_others_bm, writer_ignores_others, C_BM, "writbm", "other holders do not delay a writer")
TEST_REGISTER("test-cache-writer-ignores-others-bm", t_writer_ignores_others_bm)
CASE(t_writer_ignores_others_bt, writer_ignores_others, C_BT, "writbt", "other holders do not delay a writer")
TEST_REGISTER("test-cache-writer-ignores-others-bt", t_writer_ignores_others_bt)
CASE(t_evict_past_busy_kf, evict_past_busy, C_KF, "evickf", "an idle entry is found past busy ones")
TEST_REGISTER("test-cache-evict-past-busy-kf", t_evict_past_busy_kf)
CASE(t_evict_past_busy_seg, evict_past_busy, C_SEG, "evicseg", "an idle entry is found past busy ones")
TEST_REGISTER("test-cache-evict-past-busy-seg", t_evict_past_busy_seg)
CASE(t_evict_past_busy_bm, evict_past_busy, C_BM, "evicbm", "an idle entry is found past busy ones")
TEST_REGISTER("test-cache-evict-past-busy-bm", t_evict_past_busy_bm)
CASE(t_evict_past_busy_bt, evict_past_busy, C_BT, "evicbt", "an idle entry is found past busy ones")
TEST_REGISTER("test-cache-evict-past-busy-bt", t_evict_past_busy_bt)
CASE(t_bm_two_windows, bm_two_windows, C_KF, "bm_two_w", "bm two windows")
TEST_REGISTER("test-cache-bm-two-windows", t_bm_two_windows)
CASE(t_bm_flush_failure_elsewhere, bm_flush_failure_elsewhere, C_KF, "bm_flush", "bm flush failure elsewhere")
TEST_REGISTER("test-cache-bm-flush-failure-elsewhere", t_bm_flush_failure_elsewhere)
CASE(t_bt_full_stays_locked, bt_full_stays_locked, C_KF, "bt_full_", "bt full stays locked")
TEST_REGISTER("test-cache-bt-full-stays-locked", t_bt_full_stays_locked)
CASE(t_bt_replaced_file, bt_replaced_file, C_KF, "bt_repla", "bt replaced file")
TEST_REGISTER("test-cache-bt-replaced-file", t_bt_replaced_file)
CASE(t_fd_kf, fd_limit_all, C_KF, "fdkf", "a full descriptor table closes an idle file")
TEST_REGISTER("test-cache-fd-limit-kf", t_fd_kf)
CASE(t_fd_seg, fd_limit_all, C_SEG, "fdseg", "a full descriptor table closes an idle file")
TEST_REGISTER("test-cache-fd-limit-seg", t_fd_seg)
CASE(t_fd_bm, fd_limit_all, C_BM, "fdbm", "a full descriptor table closes an idle file")
TEST_REGISTER("test-cache-fd-limit-bm", t_fd_bm)
CASE(t_fd_bt, fd_limit_all, C_BT, "fdbt", "a full descriptor table closes an idle file")
TEST_REGISTER("test-cache-fd-limit-bt", t_fd_bt)
CASE(t_fd_held, fd_limit_all_held, C_KF, "fdheld", "nothing idle fails with EMFILE")
TEST_REGISTER("test-cache-fd-limit-held", t_fd_held)
CASE(t_sizes, normal_sizes, C_KF, "sizes", "normal cache sizes")
TEST_REGISTER("test-cache-normal-sizes", t_sizes)
