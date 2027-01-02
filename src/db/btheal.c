/* Btree self-heal, stage 1: see btheal.h. */
#include "types.h"
#include "btree.h"
#include "bitmap.h"
#include "btheal.h"
#include "shard_db_internal.h"
#include "slotcask.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>

/* Linux exposes EUCLEAN for detected on-disk corruption; Darwin does not. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif

#define BTHEAL_FLAG ".btheal-pending"

typedef struct {
    char eff_root[PATH_MAX];
    char object[256];
} BthealEntry;

static BthealEntry *g_ents;
static size_t g_nents, g_capents;
static _Atomic int g_active;   /* == g_nents, readable without a lock */

/* Process-lifetime counters for stats (survive btheal_reset). */
static _Atomic uint64_t g_st_verify_files, g_st_verify_damaged,
                        g_st_counters_fixed, g_st_heals, g_st_heal_failures;

static _Atomic uint64_t g_st_quarantines, g_st_gate_waits, g_st_gate_timeouts;
static _Atomic uint64_t g_st_bm_quarantines, g_st_bm_heals;
static void rt_count_states(uint64_t *quarantined, uint64_t *degraded);

_Static_assert(BTHEAL_MASK_BYTES * 8 >= MAX_SPLITS, "claim mask covers every kf shard");

void btheal_stats2(uint64_t out[7]) {
    uint64_t q = 0, d = 0;
    rt_count_states(&q, &d);
    out[0] = q;
    out[1] = d;
    out[2] = atomic_load_explicit(&g_st_quarantines, memory_order_relaxed);
    out[3] = atomic_load_explicit(&g_st_gate_waits, memory_order_relaxed);
    out[4] = atomic_load_explicit(&g_st_gate_timeouts, memory_order_relaxed);
    out[5] = atomic_load_explicit(&g_st_bm_quarantines, memory_order_relaxed);
    out[6] = atomic_load_explicit(&g_st_bm_heals, memory_order_relaxed);
}

void btheal_stats(uint64_t out[5]) {
    out[0] = atomic_load_explicit(&g_st_verify_files, memory_order_relaxed);
    out[1] = atomic_load_explicit(&g_st_verify_damaged, memory_order_relaxed);
    out[2] = atomic_load_explicit(&g_st_counters_fixed, memory_order_relaxed);
    out[3] = atomic_load_explicit(&g_st_heals, memory_order_relaxed);
    out[4] = atomic_load_explicit(&g_st_heal_failures, memory_order_relaxed);
}

#ifdef TEST_BUILD
static _Atomic int g_fail_flag_write;
static _Atomic int g_fail_heal;
void btheal_test_fail_flag_write(int en) {
    atomic_store(&g_fail_flag_write, en > 0 ? en : 0);
}
void btheal_test_fail_heal(int en) {
    atomic_store(&g_fail_heal, en > 0 ? en : 0);
}
#else
void btheal_test_fail_flag_write(int en) { (void)en; }
void btheal_test_fail_heal(int en) { (void)en; }
#endif

#ifdef TEST_BUILD
static int rt_test_flag_fail(const char *path);
#endif

static void flag_path(char *buf, size_t n, const char *eff_root,
                      const char *object) {
    snprintf(buf, n, "%s/%s/indexes/" BTHEAL_FLAG, eff_root, object);
}

static void idx_dir(char *buf, size_t n, const char *eff_root,
                    const char *object) {
    snprintf(buf, n, "%s/%s/indexes", eff_root, object);
}

/* Create the flag (if absent) and make it durable: file fsync, then the
 * indexes/ directory fsync. 0 ok, -1 errno set. */
static int flag_make_durable(const char *eff_root, const char *object) {
    char p[PATH_MAX], d[PATH_MAX];
    flag_path(p, sizeof p, eff_root, object);
    idx_dir(d, sizeof d, eff_root, object);
#ifdef TEST_BUILD
    {
        int e = atomic_load(&g_fail_flag_write);
        if (e) { errno = e; return -1; }
        if (rt_test_flag_fail(p)) { errno = EIO; return -1; }
    }
#endif
    int fd = open_shed(p, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return -1;
    if (fsync(fd) != 0) { int e = errno; close(fd); errno = e; return -1; }
    close(fd);
    return fsync_dir(d);
}

static int flag_exists(const char *eff_root, const char *object) {
    char p[PATH_MAX];
    flag_path(p, sizeof p, eff_root, object);
    return access(p, F_OK) == 0 ? 1 : (errno == ENOENT ? 0 : -1);
}

#ifdef TEST_BUILD
static _Atomic int g_fail_flag_remove_n;
void btheal_test_fail_flag_remove_n(int n) { atomic_store(&g_fail_flag_remove_n, n > 0 ? n : 0); }
#endif

/* Unlink the flag, then fsync indexes/. *unlinked = 1 once the file is gone
 * (the claim must already be cleared by then). TEST seam: fails after the
 * unlink. 0 ok, -1 errno. */
static int flag_remove_ex(const char *eff_root, const char *object, int *unlinked) {
    char p[PATH_MAX], d[PATH_MAX];
    flag_path(p, sizeof p, eff_root, object);
    idx_dir(d, sizeof d, eff_root, object);
    if (unlinked) *unlinked = 0;
    if (unlink(p) != 0 && errno != ENOENT) return -1;
    if (unlinked) *unlinked = 1;
#ifdef TEST_BUILD
    {
        int v = atomic_load(&g_fail_flag_remove_n);
        while (v > 0)
            if (atomic_compare_exchange_weak(&g_fail_flag_remove_n, &v, v - 1)) { errno = EIO; return -1; }
    }
#endif
    return fsync_dir(d) != 0 ? -1 : 0;
}

static int table_add(const char *eff_root, const char *object) {
    for (size_t i = 0; i < g_nents; i++)
        if (!strcmp(g_ents[i].eff_root, eff_root) &&
            !strcmp(g_ents[i].object, object)) return 0;
    if (g_nents == g_capents) {
        size_t nc = g_capents ? g_capents * 2 : 8;
        BthealEntry *n = realloc(g_ents, nc * sizeof *n);
        if (!n) { errno = ENOMEM; return -1; }
        g_ents = n; g_capents = nc;
    }
    snprintf(g_ents[g_nents].eff_root, sizeof g_ents[g_nents].eff_root,
             "%s", eff_root);
    snprintf(g_ents[g_nents].object, sizeof g_ents[g_nents].object,
             "%s", object);
    g_nents++;
    atomic_store(&g_active, (int)g_nents);
    return 0;
}

void btheal_reset(void) {
    free(g_ents);
    g_ents = NULL;
    g_nents = g_capents = 0;
    atomic_store(&g_active, 0);
}

static int rt_replay_skip(const char *eff_root, const char *object);

int btheal_replay_skip(const char *eff_root, const char *object) {
    if (atomic_load(&g_active) != 0)
        for (size_t i = 0; i < g_nents; i++)
            if (!strcmp(g_ents[i].eff_root, eff_root) &&
                !strcmp(g_ents[i].object, object)) return 1;
    return rt_replay_skip(eff_root, object);
}

int btheal_register_flagged(const char *db_root) {
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (startup_read_schema(db_root, &ents, &cnt) != 0) return -1;
    for (size_t i = 0; i < cnt; i++) {
        char eff_root[PATH_MAX];
        snprintf(eff_root, sizeof eff_root, "%s/%s", db_root, ents[i].dir);
        int f = flag_exists(eff_root, ents[i].object);
        if (f < 0) {
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL %s/%s: cannot read heal flag (errno=%d); startup refused",
                      ents[i].dir, ents[i].object, errno);
            free(ents);
            return -1;
        }
        if (!f) continue;
        /* A flag read back from the page cache after a crash was never
         * proven durable: make it so before trusting it. */
        if (flag_make_durable(eff_root, ents[i].object) != 0 ||
            table_add(eff_root, ents[i].object) != 0) {
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL %s/%s: heal flag could not be made durable (errno=%d); startup refused",
                      ents[i].dir, ents[i].object, errno);
            free(ents);
            return -1;
        }
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL %s/%s: heal flag present; object will be rebuilt before serving",
                 ents[i].dir, ents[i].object);
    }
    free(ents);
    return 0;
}

/* 1 when the object declares a btree or trigram index, or its index list
   cannot be read. */
static int has_paged_index(const char *eff_root, const char *object) {
    static enum IndexType types[MAX_FIELDS];   /* startup is single-threaded */
    int n = load_index_specs(eff_root, object, NULL, types, MAX_FIELDS);
    if (n < 0) return 1;
    for (int i = 0; i < n; i++)
        if (types[i] != IT_BITMAP) return 1;
    return 0;
}

/* Make a durable heal flag for the object and queue it for the startup
   rebuild. 0 ok, -1 refuse startup. */
static int flag_for_rebuild(const char *eff_root, const char *dir,
                            const char *object) {
    if (flag_make_durable(eff_root, object) == 0 &&
        table_add(eff_root, object) == 0)
        return 0;
    LOG_ERROR(LOG_SUB_REINDEX,
              "BTHEAL %s/%s: heal flag could not be made durable (errno=%d); startup refused",
              dir, object, errno);
    return -1;
}

int btheal_startup_flag_upgrade(const char *db_root) {
    char disk[64] = {0};
    int rc = shard_db_version_file_read(db_root, disk, sizeof disk);
    if (rc == SHARD_DB_VERSION_FILE_MISSING) return 0;   /* fresh root */
    if (rc != SHARD_DB_VERSION_FILE_OK) return -1;
    if (shard_db_version_compare(disk, BTHEAL_REINDEX_VERSION) >= 0) return 0;
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (startup_read_schema(db_root, &ents, &cnt) != 0) return -1;
    for (size_t i = 0; i < cnt; i++) {
        char eff_root[PATH_MAX], idir[PATH_MAX];
        snprintf(eff_root, sizeof eff_root, "%s/%s", db_root, ents[i].dir);
        if (btheal_replay_skip(eff_root, ents[i].object)) continue;
        /* NULL outputs: only the count matters. -1 = unreadable, rebuild. */
        if (load_index_specs(eff_root, ents[i].object, NULL, NULL, MAX_FIELDS) == 0)
            continue;
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL %s/%s: upgrading from %s; object will be reindexed before serving",
                 ents[i].dir, ents[i].object, disk);
        idx_dir(idir, sizeof idir, eff_root, ents[i].object);
        mkdirp(idir);                       /* the flag lives there */
        if (flag_for_rebuild(eff_root, ents[i].dir, ents[i].object) != 0) {
            free(ents);
            return -1;
        }
    }
    free(ents);
    return 0;
}

/* Leaves are edited in place, so a kill during a write can leave a btree or
   trigram page valid but short, which no structural check can see. Any object
   with pending markers and such an index is rebuilt. */
int btheal_startup_flag_pending(const char *db_root) {
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (startup_read_schema(db_root, &ents, &cnt) != 0) return -1;
    for (size_t i = 0; i < cnt; i++) {
        char eff_root[PATH_MAX], data_dir[PATH_MAX];
        snprintf(eff_root, sizeof eff_root, "%s/%s", db_root, ents[i].dir);
        snprintf(data_dir, sizeof data_dir, "%s/%s/%s", db_root,
                 ents[i].dir, ents[i].object);
        if (btheal_replay_skip(eff_root, ents[i].object)) continue;
        if (object_has_pending_markers(data_dir) == 0) continue;
        if (!has_paged_index(eff_root, ents[i].object)) continue;
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL %s/%s: pending commit markers; recording heal flag, object will be rebuilt before serving",
                 ents[i].dir, ents[i].object);
        if (flag_for_rebuild(eff_root, ents[i].dir, ents[i].object) != 0) {
            free(ents);
            return -1;
        }
    }
    free(ents);
    return 0;
}

/* Startup, unclean start only, before bmfix_recover_all and the replay:
 * bitmaps that pending KFM2 markers will touch are checked
 * (bm_file_is_corrupt). A damaged one gets a durable heal marker, which
 * bmfix_recover_all then rebuilds before the replay opens it. A scan failure
 * falls back to every shard of the object. A marker write failure refuses
 * startup (the replay would meet the damaged file and refuse anyway). */
int btheal_startup_verify_bitmaps(const char *db_root) {
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (startup_read_schema(db_root, &ents, &cnt) != 0) return -1;
    for (size_t i = 0; i < cnt; i++) {
        char eff_root[PATH_MAX], data_dir[PATH_MAX], base[PATH_MAX];
        snprintf(eff_root, sizeof eff_root, "%s/%s", db_root, ents[i].dir);
        snprintf(data_dir, sizeof data_dir, "%s/%s/%s", db_root, ents[i].dir, ents[i].object);
        int pending = object_has_pending_markers(data_dir);
        if (pending == 0) continue;
        Schema sch = load_schema(eff_root, ents[i].object);
        int splits = sch.splits;
        if (splits <= 0 || splits > MAX_SPLITS) continue;   /* the replay reports it */
        uint8_t *mask = calloc((size_t)splits, 1);
        if (!mask) { free(ents); errno = ENOMEM; return -1; }
        int all = 0;
        if (pending < 0 || slotcask_marker_pending_kf_shards(data_dir, splits, mask) != 0) all = 1;
        idx_dir(base, sizeof base, eff_root, ents[i].object);
        DIR *d = opendir_shed(base);
        if (!d) {
            int oe = errno;
            free(mask);
            if (oe == ENOENT) continue;
            LOG_ERROR(LOG_SUB_REINDEX, "BMHEAL %s/%s: cannot read %s (errno=%d); startup refused",
                      ents[i].dir, ents[i].object, base, oe);
            free(ents); errno = oe; return -1;
        }
        struct dirent *de;
        while ((de = readdir(d)) != NULL) {
            if (de->d_name[0] == '.') continue;
            char fdir[PATH_MAX];
            snprintf(fdir, sizeof fdir, "%s/%s", base, de->d_name);
            DIR *fd = opendir_shed(fdir);
            if (!fd) {
                if (errno == ENOTDIR || errno == ENOENT) continue;   /* index.conf and other plain files */
                int oe = errno;
                LOG_ERROR(LOG_SUB_REINDEX, "BMHEAL %s/%s: cannot read %s (errno=%d); startup refused",
                          ents[i].dir, ents[i].object, fdir, oe);
                closedir(d); free(mask); free(ents);
                errno = oe; return -1;
            }
            struct dirent *fe;
            while ((fe = readdir(fd)) != NULL) {
                const char *nm = fe->d_name;
                size_t l = strlen(nm);
                if (l != 6 || strcmp(nm + 3, ".bm") != 0) continue;
                unsigned sh = 0;
                int ok = 1;
                for (int k = 0; k < 3; k++) {
                    char c = nm[k];
                    if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) { ok = 0; break; }
                    sh = sh * 16 + (unsigned)(c <= '9' ? c - '0' : c - 'a' + 10);
                }
                if (!ok || (int)sh >= splits) continue;
                if (!all && !mask[sh]) continue;
                char p[PATH_MAX];
                snprintf(p, sizeof p, "%s/%s", fdir, nm);
                if (!bm_file_is_corrupt(p)) continue;
                LOG_ERROR(LOG_SUB_REINDEX,
                          "BMHEAL %s/%s: bitmap %s damaged; recording heal marker, shard will be rebuilt before the replay",
                          ents[i].dir, ents[i].object, p);
                if (slotcask_bmfix_heal_marker_write(data_dir, (int)sh) != 0) {
                    LOG_ERROR(LOG_SUB_REINDEX,
                              "BMHEAL %s/%s: heal marker could not be made durable (errno=%d); startup refused",
                              ents[i].dir, ents[i].object, errno);
                    closedir(fd); closedir(d); free(mask); free(ents);
                    return -1;
                }
            }
            closedir(fd);
        }
        closedir(d);
        free(mask);
    }
    free(ents);
    return 0;
}

/* Last path component of an effective root = the tenant dir name. */
static const char *eff_root_dir(const char *eff_root) {
    const char *sl = strrchr(eff_root, '/');
    return sl ? sl + 1 : eff_root;
}

/* "<dir>/<obj>" rebuilt by the last btheal_startup_heal, kept until logged:
   the heal runs before log_init. */
static char **g_rebuilt;
static size_t g_nrebuilt;

static void rebuilt_clear(void) {
    for (size_t i = 0; i < g_nrebuilt; i++) free(g_rebuilt[i]);
    free(g_rebuilt);
    g_rebuilt = NULL;
    g_nrebuilt = 0;
}

/* Best effort: a name that cannot be recorded only goes unlogged. */
static void rebuilt_add(const char *eff_root, const char *object) {
    char name[PATH_MAX];
    snprintf(name, sizeof name, "%s/%s", eff_root_dir(eff_root), object);
    char **n = realloc(g_rebuilt, (g_nrebuilt + 1) * sizeof *n);
    if (!n) return;
    g_rebuilt = n;
    if ((n[g_nrebuilt] = strdup(name)) != NULL) g_nrebuilt++;
}

void btheal_log_rebuilt(void) {
    for (size_t i = 0; i < g_nrebuilt; i++)
        LOG_WARN(LOG_SUB_REINDEX, "BTHEAL %s: indexes rebuilt at startup",
                 g_rebuilt[i]);
    rebuilt_clear();
}

int btheal_startup_heal(const char *db_root) {
    (void)db_root;
    rebuilt_clear();
    for (size_t i = 0; i < g_nents; i++) {
        const char *eff_root = g_ents[i].eff_root;
        const char *obj = g_ents[i].object;
        int n = 0, eno = 0, skipped = 0, rc;
        if (objlock_wrlock(eff_root, obj) != 0) {
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL-REBUILD %s/%s: cannot lock object; serving by scan, "
                      "writes refused, retrying",
                      eff_root, obj);
            (void)btheal_rt_register_degraded(eff_root_dir(eff_root), obj, EDEADLK, 1);
            continue;
        }
#ifdef TEST_BUILD
        {
            int e = atomic_load(&g_fail_heal);
            if (e) { eno = e; rc = -1; goto done; }
        }
#endif
        rc = reindex_object_durable_checked_ex(eff_root, obj, 0, &n, &eno,
                                               &skipped);
        if (rc == 0 && skipped > 0) {
            LOG_WARN(LOG_SUB_REINDEX,
                     "BTHEAL-REBUILD %s/%s: %d invalid index spec(s) skipped",
                     eff_root, obj, skipped);
        }
#ifdef TEST_BUILD
done:
#endif
        int unlinked = 0;
        if (rc == 0) {
            if (flag_remove_ex(eff_root, obj, &unlinked) != 0) rc = -1;
            if (rc != 0) eno = errno;
        }
        objlock_wrunlock(eff_root, obj);
        if (rc != 0) {
            atomic_fetch_add_explicit(&g_st_heal_failures, 1, memory_order_relaxed);
            int fe = eno ? eno : errno;
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL-REBUILD %s/%s: rebuild failed (errno=%d); serving by scan, "
                      "writes refused, retrying",
                      eff_root, obj, fe);
            /* The flag file is known present only when the unlink did not
               happen; after an unlink the claim must not be set (bit 1 with
               no file would let a later replay skip with no evidence). */
            (void)btheal_rt_register_degraded(eff_root_dir(eff_root), obj, fe, unlinked ? 0 : 1);
            continue;
        }
        atomic_fetch_add_explicit(&g_st_heals, 1, memory_order_relaxed);
        rebuilt_add(eff_root, obj);
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL-REBUILD %s/%s: indexes rebuilt, heal flag cleared",
                 eff_root, obj);
    }
    btheal_reset();
    return 0;
}


/* ======================================================================
 * Stage 2: runtime quarantine, gate, flags
 * ====================================================================== */

typedef struct {
    int used;
    int state;
    uint64_t gen;
    _Atomic int flag_durable;
    _Atomic int rebuilding;
    int waiters;
    int logged;
    uint64_t next_attempt_ms;
    uint32_t backoff_ms;
    int fail_count;
    int err;
    uint8_t kinds;                          /* BTHEAL_K_*; 0 reads as all */
    uint8_t bm_all;                         /* every kf shard is damaged */
    uint16_t bm_n;
    uint16_t bm_shards[BTHEAL_MAX_SHARD_LIST];
    uint64_t dmg_seq;                       /* bumped when the damage set grows */
    uint64_t claim_epoch;                   /* see btheal_claim_remove_begin */
    char dir[256];
    char obj[256];
    char reason[96];
    char path[160];
} RtEntry;

static RtEntry *g_rt;
static size_t g_rt_cap;
static pthread_rwlock_t g_rt_rw = PTHREAD_RWLOCK_INITIALIZER;   /* table: leaf lock */
static pthread_mutex_t g_gate_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_gate_cv = PTHREAD_COND_INITIALIZER;
static _Atomic int g_rt_active;       /* number of used entries */
static _Atomic int g_rt_enabled;      /* hooks live (after startup) */
static _Atomic uint64_t g_rt_gen;     /* generation counter */
static char g_rt_root[PATH_MAX];
static _Atomic int g_rt_backoff_fixed_ms;   /* test seam: fixed backoff */

#define RT_BACKOFF_START_MS 60000u
#define RT_BACKOFF_MAX_MS   3600000u

uint64_t btheal_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)(ts.tv_nsec / 1000000);
}

static void rt_notify(void) {
    pthread_mutex_lock(&g_gate_mu);
    pthread_cond_broadcast(&g_gate_cv);
    pthread_mutex_unlock(&g_gate_mu);
}

void btheal_shutdown_wake(void) { rt_notify(); }


static RtEntry *rt_find(const char *dir, const char *obj) {
    for (size_t i = 0; i < g_rt_cap; i++)
        if (g_rt[i].used && !strcmp(g_rt[i].dir, dir) && !strcmp(g_rt[i].obj, obj))
            return &g_rt[i];
    return NULL;
}

static size_t rt_object_count(void) {
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (!g_rt_root[0] || startup_read_schema(g_rt_root, &ents, &cnt) != 0) return 0;
    free(ents);
    return cnt;
}

static int rt_grow_locked(size_t want) {
    if (want <= g_rt_cap) return 0;
    RtEntry *n = realloc(g_rt, want * sizeof *n);
    if (!n) return -1;
    memset(n + g_rt_cap, 0, (want - g_rt_cap) * sizeof *n);
    g_rt = n;
    g_rt_cap = want;
    return 0;
}

int btheal_init(const char *db_root) {
    pthread_rwlock_wrlock(&g_rt_rw);
    atomic_store(&g_rt_enabled, 0);
    free(g_rt);
    g_rt = NULL;
    g_rt_cap = 0;
    atomic_store(&g_rt_active, 0);
    /* Verbatim: requests build their paths and objlock keys as
       "<g_db_root>/<dir>", so the healer must spell the root identically
       (a trailing or doubled slash included). */
    snprintf(g_rt_root, sizeof g_rt_root, "%s", db_root ? db_root : "");
    pthread_rwlock_unlock(&g_rt_rw);
    size_t want = rt_object_count() + 64;
    pthread_rwlock_wrlock(&g_rt_rw);
    int rc = rt_grow_locked(want);
    pthread_rwlock_unlock(&g_rt_rw);
    return rc;
}

int btheal_reserve(void) {
    size_t want = rt_object_count() + 64;
    pthread_rwlock_wrlock(&g_rt_rw);
    int rc = rt_grow_locked(want);
    pthread_rwlock_unlock(&g_rt_rw);
    if (rc != 0) errno = ENOMEM;
    return rc;
}

void btheal_runtime_enable(void) {
#ifdef TEST_BUILD
    /* stage-3a tests pin the un-healed damaged-source contract */
    if (getenv("BT_TEST_NO_RUNTIME_HEAL")) return;
#endif
    atomic_store(&g_rt_enabled, 1);
}

void btheal_rt_reset(void) {
    pthread_rwlock_wrlock(&g_rt_rw);
    atomic_store(&g_rt_enabled, 0);
    for (size_t i = 0; i < g_rt_cap; i++) g_rt[i].used = 0;   /* entries marked unused; the array is freed by btheal_init */
    atomic_store(&g_rt_active, 0);
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

/* <root>/<dir>/<obj>/indexes/<field>/<hhh>.idx|.tg|.bm ; 1 and dir/obj filled
   (and kind/shard when asked: .bm = BITMAP with its kf shard). */
int btheal_path_shape(const char *path, char *dir, size_t dcap, char *obj,
                      size_t ocap, int *kind, unsigned *shard) {
    size_t rl = strlen(g_rt_root);
    if (!rl || strncmp(path, g_rt_root, rl) != 0 || path[rl] != '/') return 0;
    const char *p = path + rl + 1;
    const char *comp[5];
    size_t len[5];
    for (int i = 0; i < 5; i++) {
        comp[i] = p;
        const char *e = strchr(p, '/');
        if (i < 4) {
            if (!e) return 0;
            len[i] = (size_t)(e - p);
            p = e + 1;
        } else {
            if (strchr(p, '/')) return 0;
            len[i] = strlen(p);
        }
        if (len[i] == 0) return 0;
    }
    if (len[2] != 7 || memcmp(comp[2], "indexes", 7) != 0) return 0;
    /* file: exactly three lowercase hex digits then .idx or .tg */
    const char *f = comp[4];
    size_t fl = len[4];
    int is_bm = (fl == 6 && memcmp(f + 3, ".bm", 3) == 0);
    if (!((fl == 7 && memcmp(f + 3, ".idx", 4) == 0) ||
          (fl == 6 && memcmp(f + 3, ".tg", 3) == 0) || is_bm)) return 0;
    unsigned sh = 0;
    for (int i = 0; i < 3; i++) {
        char c = f[i];
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return 0;
        sh = sh * 16 + (unsigned)(c <= '9' ? c - '0' : c - 'a' + 10);
    }
    if (kind) *kind = is_bm ? BTHEAL_K_BITMAP : BTHEAL_K_BTREE;
    if (shard) *shard = sh;
    if (len[0] >= dcap || len[1] >= ocap) return 0;
    memcpy(dir, comp[0], len[0]); dir[len[0]] = '\0';
    memcpy(obj, comp[1], len[1]); obj[len[1]] = '\0';
    if (!valid_filename(dir) || !valid_filename(obj)) return 0;
    return 1;
}

int btheal_path_blocked(const char *path) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0 ||
        !atomic_load_explicit(&g_rt_enabled, memory_order_relaxed)) return 0;
    char dir[256], obj[256];
    int kind = 0;
    unsigned shard = 0;
    if (!btheal_path_shape(path, dir, sizeof dir, obj, sizeof obj, &kind, &shard)) return 0;
    int blocked = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, obj);
    if (e && !atomic_load(&e->rebuilding)) {
        uint8_t k = e->kinds ? e->kinds : (uint8_t)(BTHEAL_K_BTREE | BTHEAL_K_BITMAP);
        if (kind == BTHEAL_K_BTREE) blocked = (k & BTHEAL_K_BTREE) != 0;
        else if (k & BTHEAL_K_BITMAP) {
            blocked = e->kinds == 0 || e->bm_all;
            for (uint16_t i = 0; !blocked && i < e->bm_n; i++)
                if (e->bm_shards[i] == shard) blocked = 1;
        }
    }
    pthread_rwlock_unlock(&g_rt_rw);
    return blocked;
}

int btheal_object_state(const char *dir, const char *object) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    int saved = errno;
    int st = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) st = e->state;
    pthread_rwlock_unlock(&g_rt_rw);
    errno = saved;
    return st;
}

static uint32_t rt_initial_backoff(void) {
    int fx = atomic_load(&g_rt_backoff_fixed_ms);
    return fx > 0 ? (uint32_t)fx : RT_BACKOFF_START_MS;
}

/* Insert (table write lock held). NULL when the table has no free slot. */
static RtEntry *rt_insert_locked(const char *dir, const char *obj, int state) {
    RtEntry *e = rt_find(dir, obj);
    if (e) return e;
    for (size_t i = 0; i < g_rt_cap; i++) {
        if (g_rt[i].used) continue;
        e = &g_rt[i];
        memset(e, 0, sizeof *e);
        e->used = 1;
        e->state = state;
        e->kinds = BTHEAL_K_BTREE;          /* entries not born from a path: btree */
        e->dmg_seq = 1;
        e->gen = atomic_fetch_add(&g_rt_gen, 1) + 1;
        e->backoff_ms = rt_initial_backoff();
        e->next_attempt_ms = btheal_now_ms();
        snprintf(e->dir, sizeof e->dir, "%s", dir);
        snprintf(e->obj, sizeof e->obj, "%s", obj);
        atomic_fetch_add(&g_rt_active, 1);
        atomic_fetch_add_explicit(&g_st_quarantines, 1, memory_order_relaxed);
        return e;
    }
    return NULL;
}

/* Add a damage kind / kf shard to an entry (table write lock held). Bumps
   dmg_seq iff the set grew; never touches flag_durable, state, gen, waiters or
   backoff. shard < 0 with BITMAP means every shard. */
static int rt_merge_locked(RtEntry *e, int kind, int shard) {
    int grew = 0;
    if (e->kinds == 0) { e->kinds = BTHEAL_K_BTREE | BTHEAL_K_BITMAP; e->bm_all = 1; }
    if (!(e->kinds & kind)) { e->kinds |= (uint8_t)kind; grew = 1; }
    if (kind == BTHEAL_K_BITMAP && !e->bm_all) {
        if (shard < 0) { e->bm_all = 1; grew = 1; }
        else {
            int have = 0;
            for (uint16_t i = 0; i < e->bm_n; i++)
                if (e->bm_shards[i] == (uint16_t)shard) have = 1;
            if (!have) {
                if (e->bm_n < BTHEAL_MAX_SHARD_LIST) e->bm_shards[e->bm_n++] = (uint16_t)shard;
                else e->bm_all = 1;
                grew = 1;
            }
        }
    }
    if (grew) e->dmg_seq++;
    return grew;
}

void btheal_quarantine_path(const char *path, const char *reason, int err) {
    if (atomic_load_explicit(&g_rt_enabled, memory_order_relaxed) == 0) return;
    char dir[256], obj[256];
    int kind = 0;
    unsigned shard = 0;
    if (!btheal_path_shape(path, dir, sizeof dir, obj, sizeof obj, &kind, &shard)) return;
    int inserted = 0, overflow = 0, grew = 0;
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, obj);
    if (!e) {
        e = rt_insert_locked(dir, obj, BTHEAL_QUARANTINED);
        if (e) {
            inserted = 1;
            e->kinds = (uint8_t)kind;
            if (kind == BTHEAL_K_BITMAP) {
                e->bm_shards[0] = (uint16_t)shard;
                e->bm_n = 1;
                atomic_fetch_add_explicit(&g_st_bm_quarantines, 1, memory_order_relaxed);
            }
            e->err = err;
            snprintf(e->reason, sizeof e->reason, "%s", reason ? reason : "");
            const char *f = strrchr(path, '/');
            if (f) {                       /* "<field>/<shard file>" */
                const char *q = f;
                while (q > path && q[-1] != '/') q--;
                snprintf(e->path, sizeof e->path, "%s", q);
            }
        } else overflow = 1;
    } else {
        grew = rt_merge_locked(e, kind, kind == BTHEAL_K_BITMAP ? (int)shard : -1);
        if (grew && kind == BTHEAL_K_BITMAP)
            atomic_fetch_add_explicit(&g_st_bm_quarantines, 1, memory_order_relaxed);
    }
    pthread_rwlock_unlock(&g_rt_rw);
    if (overflow)
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL-OVERFLOW %s/%s: no table slot to quarantine (%s); run reindex %s %s",
                  dir, obj, reason ? reason : "", dir, obj);
    if (inserted || grew) rt_notify();
}

void btheal_quarantine_object(const char *eff_root, const char *object,
                              const char *reason, int err) {
    if (atomic_load_explicit(&g_rt_enabled, memory_order_relaxed) == 0) return;
    int saved = errno;
    size_t rl = strlen(g_rt_root);
    if (!rl || strncmp(eff_root, g_rt_root, rl) != 0 || eff_root[rl] != '/') return;
    const char *dir = eff_root + rl + 1;
    /* Without indexes there is nothing to be wrong; an unreadable index.conf
       quarantines. */
    char one[1][256];
    if (load_index_specs(eff_root, object, one, NULL, 1) == 0) { errno = saved; return; }
    int inserted = 0, overflow = 0, grew = 0;
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (!e) {
        e = rt_insert_locked(dir, object, BTHEAL_QUARANTINED);
        if (e) {
            inserted = 1;
            e->kinds = BTHEAL_K_BTREE | BTHEAL_K_BITMAP;
            e->bm_all = 1;
            e->err = err;
            snprintf(e->reason, sizeof e->reason, "%s", reason ? reason : "");
            atomic_fetch_add_explicit(&g_st_bm_quarantines, 1, memory_order_relaxed);
        } else overflow = 1;
    } else {
        grew = rt_merge_locked(e, BTHEAL_K_BTREE, -1);
        if (rt_merge_locked(e, BTHEAL_K_BITMAP, -1)) {
            grew = 1;
            atomic_fetch_add_explicit(&g_st_bm_quarantines, 1, memory_order_relaxed);
        }
    }
    pthread_rwlock_unlock(&g_rt_rw);
    if (overflow)
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL-OVERFLOW %s/%s: no table slot to quarantine (%s); run reindex %s %s",
                  dir, object, reason ? reason : "", dir, object);
    if (inserted || grew) rt_notify();
    errno = saved;
}

/* ---- flags ---- */

static void rt_eff_root(const char *dir, char *out, size_t cap) {
    snprintf(out, cap, "%s/%s", g_rt_root, dir);
}

int btheal_snapshot(const char *dir, const char *object, BthealSnap *out) {
    int found = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) {
        found = 1;
        out->state = e->state;
        out->gen = e->gen;
        out->flag_durable = atomic_load(&e->flag_durable);
        out->kinds = e->kinds;
        out->bm_all = e->bm_all;
        out->bm_n = e->bm_n;
        memcpy(out->bm_shards, e->bm_shards, sizeof out->bm_shards);
        out->dmg_seq = e->dmg_seq;
        out->claim_epoch = e->claim_epoch;
        out->next_attempt_ms = e->next_attempt_ms;
        out->fail_count = e->fail_count;
        out->err = e->err;
        out->logged = e->logged;
        snprintf(out->reason, sizeof out->reason, "%s", e->reason);
        snprintf(out->path, sizeof out->path, "%s", e->path);
    }
    pthread_rwlock_unlock(&g_rt_rw);
    return found;
}

/* Every used entry, in a malloc'd array (caller frees); -1 out of memory. */
int btheal_list_all(BthealKey **out) {
    *out = NULL;
    pthread_rwlock_rdlock(&g_rt_rw);
    size_t cap = g_rt_cap ? g_rt_cap : 1;
    BthealKey *a = malloc(cap * sizeof *a);
    int n = 0;
    if (a) {
        for (size_t i = 0; i < g_rt_cap; i++) {
            if (!g_rt[i].used) continue;
            snprintf(a[n].dir, sizeof a[n].dir, "%s", g_rt[i].dir);
            snprintf(a[n].obj, sizeof a[n].obj, "%s", g_rt[i].obj);
            a[n].gen = g_rt[i].gen;
            n++;
        }
    }
    pthread_rwlock_unlock(&g_rt_rw);
    if (!a) return -1;
    *out = a;
    return n;
}

int btheal_list(BthealKey *out, int max) {
    int n = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    for (size_t i = 0; i < g_rt_cap && n < max; i++) {
        if (!g_rt[i].used) continue;
        snprintf(out[n].dir, sizeof out[n].dir, "%s", g_rt[i].dir);
        snprintf(out[n].obj, sizeof out[n].obj, "%s", g_rt[i].obj);
        out[n].gen = g_rt[i].gen;
        n++;
    }
    pthread_rwlock_unlock(&g_rt_rw);
    return n;
}

void btheal_set_flag_durable(const char *dir, const char *object, uint64_t gen,
                             uint64_t epoch) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen && e->claim_epoch == epoch) {
        atomic_store(&e->flag_durable, 1);
        e->next_attempt_ms = btheal_now_ms();   /* a failed flag write must not delay the rebuild */
    }
    pthread_rwlock_unlock(&g_rt_rw);
}

/* Remove window of the btree flag: clear the claim first, bump the epoch so a
   writer that snapshotted earlier cannot set the bit, and wipe again at the
   end (a writer between the two calls may have set it). */
void btheal_claim_remove_begin(const char *dir, const char *object) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) { atomic_store(&e->flag_durable, 0); e->claim_epoch++; }
    pthread_rwlock_unlock(&g_rt_rw);
}

void btheal_claim_remove_end(const char *dir, const char *object) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) { atomic_store(&e->flag_durable, 0); e->claim_epoch++; }
    pthread_rwlock_unlock(&g_rt_rw);
}

int btheal_claim(const char *dir, const char *object, uint64_t gen,
                 const uint8_t *disk_mask, int splits, BthealClaim *out) {
    int rc = 1;
    memset(out, 0, sizeof *out);
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen) {
        if (disk_mask && splits > 0) {
            /* disk shards never bump dmg_seq: the marker is the evidence */
            int any = 0, all_marked = 1;
            for (int s = 0; s < splits; s++) {
                if (disk_mask[s]) any = 1; else all_marked = 0;
            }
            if (any && e->kinds && !(e->kinds & BTHEAL_K_BITMAP)) e->kinds |= BTHEAL_K_BITMAP;
            if (any && all_marked) e->bm_all = 1;
            else if (any && !e->bm_all)
                for (int s = 0; s < splits; s++) {
                    if (!disk_mask[s]) continue;
                    int have = 0;
                    for (uint16_t i = 0; i < e->bm_n; i++)
                        if (e->bm_shards[i] == (uint16_t)s) have = 1;
                    if (have) continue;
                    if (e->bm_n < BTHEAL_MAX_SHARD_LIST) e->bm_shards[e->bm_n++] = (uint16_t)s;
                    else { e->bm_all = 1; break; }
                }
        }
        out->kinds = e->kinds ? e->kinds : (uint8_t)(BTHEAL_K_BTREE | BTHEAL_K_BITMAP);
        out->all = e->bm_all;
        if (e->kinds & BTHEAL_K_BITMAP || !e->kinds) {
            if (e->bm_all) memset(out->mask, 0xff, sizeof out->mask);
            else
                for (uint16_t i = 0; i < e->bm_n; i++) {
                    unsigned s = e->bm_shards[i];
                    if (splits > 0 && s >= (unsigned)splits) {   /* out of range = every shard */
                        memset(out->mask, 0xff, sizeof out->mask);
                        out->all = 1;
                        break;
                    }
                    out->mask[s >> 3] |= (uint8_t)(1u << (s & 7));
                }
        }
        out->dmg_seq = e->dmg_seq;
        out->claim_epoch = e->claim_epoch;
        rc = 0;
    }
    pthread_rwlock_unlock(&g_rt_rw);
    return rc;
}

void btheal_finish_seq(const char *dir, const char *object, uint64_t gen,
                       uint64_t seq, int ok) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen) {
        if (e->dmg_seq != seq) {
            /* damage arrived after the claim: another cheap attempt, now */
            e->state = BTHEAL_QUARANTINED;
            e->next_attempt_ms = btheal_now_ms();
        } else if (ok) {
            e->used = 0;
            atomic_fetch_sub(&g_rt_active, 1);
        } else {
            e->state = BTHEAL_DEGRADED;
            e->fail_count++;
            e->next_attempt_ms = btheal_now_ms() + e->backoff_ms;
            if (atomic_load(&g_rt_backoff_fixed_ms) <= 0) {
                e->backoff_ms = e->backoff_ms >= RT_BACKOFF_MAX_MS / 2
                                    ? RT_BACKOFF_MAX_MS : e->backoff_ms * 2;
            }
        }
    }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

void btheal_set_logged(const char *dir, const char *object, uint64_t gen) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen) e->logged = 1;
    pthread_rwlock_unlock(&g_rt_rw);
}

void btheal_set_rebuilding(const char *dir, const char *object, int on) {
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) atomic_store(&e->rebuilding, on ? 1 : 0);
    pthread_rwlock_unlock(&g_rt_rw);
}

void btheal_set_state(const char *dir, const char *object, uint64_t gen, int st) {
    int changed = 0;
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen && e->state != st) { e->state = st; changed = 1; }
    pthread_rwlock_unlock(&g_rt_rw);
    if (changed) rt_notify();
}

void btheal_finish(const char *dir, const char *object, uint64_t gen, int ok) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen) {
        if (ok) {
            e->used = 0;
            atomic_fetch_sub(&g_rt_active, 1);
        } else {
            e->state = BTHEAL_DEGRADED;
            e->fail_count++;
            e->next_attempt_ms = btheal_now_ms() + e->backoff_ms;
            if (atomic_load(&g_rt_backoff_fixed_ms) <= 0) {
                e->backoff_ms = e->backoff_ms >= RT_BACKOFF_MAX_MS / 2
                                    ? RT_BACKOFF_MAX_MS : e->backoff_ms * 2;
            }
        }
    }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

void btheal_clear(const char *dir, const char *object) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e) { e->used = 0; atomic_fetch_sub(&g_rt_active, 1); }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

void btheal_clear_gen(const char *dir, const char *object, uint64_t gen) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_find(dir, object);
    if (e && e->gen == gen) { e->used = 0; atomic_fetch_sub(&g_rt_active, 1); }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

int btheal_ensure_flag(const char *path) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    char dir[256], obj[256];
    if (!btheal_path_shape(path, dir, sizeof dir, obj, sizeof obj, NULL, NULL)) return 0;
    BthealSnap sn;
    if (!btheal_snapshot(dir, obj, &sn) || sn.flag_durable ||
        (sn.kinds && !(sn.kinds & BTHEAL_K_BTREE))) return 0;
    char eff[PATH_MAX];
    rt_eff_root(dir, eff, sizeof eff);
    if (flag_make_durable(eff, obj) == 0) {
        btheal_set_flag_durable(dir, obj, sn.gen, sn.claim_epoch);
        return 0;
    }
    btheal_finish(dir, obj, sn.gen, 0);       /* DEGRADED, backoff */
    return -1;
}

int btheal_flush_flags(void) {
    BthealKey *keys;
    int bad = 0;
    int n = btheal_list_all(&keys);
    if (n < 0) return -1;
    for (int i = 0; i < n; i++) {
        BthealSnap sn;
        if (!btheal_snapshot(keys[i].dir, keys[i].obj, &sn)) continue;
        char eff[PATH_MAX];
        rt_eff_root(keys[i].dir, eff, sizeof eff);
        if ((!sn.kinds || (sn.kinds & BTHEAL_K_BTREE)) && !sn.flag_durable) {
            if (flag_make_durable(eff, keys[i].obj) == 0)
                btheal_set_flag_durable(keys[i].dir, keys[i].obj, sn.gen, sn.claim_epoch);
            else
                bad = 1;
        }
        if (!sn.kinds || (sn.kinds & BTHEAL_K_BITMAP)) {
            /* Idempotent and unconditional: writing evidence early is always
               safe, and no bit tracks it. */
            char data_dir[PATH_MAX];
            snprintf(data_dir, sizeof data_dir, "%s/%s", eff, keys[i].obj);
            if (!sn.kinds || sn.bm_all) {
                if (slotcask_bmfix_heal_marker_write(data_dir, -1) != 0) bad = 1;
            } else {
                for (uint16_t j = 0; j < sn.bm_n; j++)
                    if (slotcask_bmfix_heal_marker_write(data_dir, sn.bm_shards[j]) != 0) bad = 1;
            }
        }
    }
    free(keys);
    return bad ? -1 : 0;
}

/* Synchronous heal marker for the shard a failed bm_sync names: the writeback
   error is consumed, so no later open can find it. Changes nothing in the
   table entry on failure (a QUARANTINED entry's next attempt writes the
   marker itself; a DEGRADED one keeps its backoff). */
int btheal_ensure_bm_marker(const char *path) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    char dir[256], obj[256];
    int kind = 0;
    unsigned shard = 0;
    if (!btheal_path_shape(path, dir, sizeof dir, obj, sizeof obj, &kind, &shard) ||
        kind != BTHEAL_K_BITMAP) return 0;
    char eff[PATH_MAX], data_dir[PATH_MAX];
    rt_eff_root(dir, eff, sizeof eff);
    snprintf(data_dir, sizeof data_dir, "%s/%s", eff, obj);
    if (slotcask_bmfix_heal_marker_write(data_dir, (int)shard) == 0) return 0;
    int fe = errno;
    LOG_ERROR(LOG_SUB_REINDEX,
              "BMHEAL %s/%s: heal marker for bitmap shard %u not written (errno=%d); "
              "the next heal attempt writes it; run reindex if the process stops first",
              dir, obj, shard, fe);
    errno = fe;
    return -1;
}

int btheal_all_flags_durable(void) {
    int ok = 1;
    pthread_rwlock_rdlock(&g_rt_rw);
    for (size_t i = 0; i < g_rt_cap; i++)
        if (g_rt[i].used && (!g_rt[i].kinds || (g_rt[i].kinds & BTHEAL_K_BTREE)) &&
            !atomic_load(&g_rt[i].flag_durable)) { ok = 0; break; }
    pthread_rwlock_unlock(&g_rt_rw);
    return ok;
}

static void rt_count_states(uint64_t *quarantined, uint64_t *degraded) {
    *quarantined = *degraded = 0;
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return;
    pthread_rwlock_rdlock(&g_rt_rw);
    for (size_t i = 0; i < g_rt_cap; i++) {
        if (!g_rt[i].used) continue;
        if (g_rt[i].state == BTHEAL_QUARANTINED) (*quarantined)++;
        else if (g_rt[i].state == BTHEAL_DEGRADED) (*degraded)++;
    }
    pthread_rwlock_unlock(&g_rt_rw);
}

/* ---- registration ---- */

int btheal_rt_register_flagged(const char *dir, const char *object) {
    char eff[PATH_MAX];
    rt_eff_root(dir, eff, sizeof eff);
    if (flag_make_durable(eff, object) != 0) return -1;
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_insert_locked(dir, object, BTHEAL_QUARANTINED);
    if (e) atomic_store(&e->flag_durable, 1);
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
    return e ? 0 : -1;
}

int btheal_rt_register_degraded(const char *dir, const char *object, int err,
                                int flag_durable) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_insert_locked(dir, object, BTHEAL_DEGRADED);
    if (e) {
        e->state = BTHEAL_DEGRADED;
        e->err = err;
        e->fail_count++;
        e->next_attempt_ms = btheal_now_ms() + e->backoff_ms;
        atomic_store(&e->flag_durable, flag_durable ? 1 : 0);
    }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
    return e ? 0 : -1;
}

static int rt_replay_skip(const char *eff_root, const char *object) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    const char *d = strrchr(eff_root, '/');
    d = d ? d + 1 : eff_root;
    int skip = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(d, object);
    if (e && atomic_load(&e->flag_durable) &&
        (!e->kinds || (e->kinds & BTHEAL_K_BTREE))) skip = 1;
    pthread_rwlock_unlock(&g_rt_rw);
    return skip;
}

int btheal_kinds_eff(const char *eff_root, const char *object) {
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    const char *d = strrchr(eff_root, '/');
    d = d ? d + 1 : eff_root;
    int k = 0;
    pthread_rwlock_rdlock(&g_rt_rw);
    RtEntry *e = rt_find(d, object);
    if (e) k = e->kinds ? e->kinds : (BTHEAL_K_BTREE | BTHEAL_K_BITMAP);
    pthread_rwlock_unlock(&g_rt_rw);
    return k;
}

/* The healer thread's skip set for the attempt in progress: exactly the
   shards whose heal markers that attempt has just fsynced. */
typedef struct {
    int active;
    int all;
    char dir[256];
    char obj[256];
    uint8_t mask[BTHEAL_MASK_BYTES];
} HealSkip;
static __thread HealSkip tl_skip;

int btheal_replay_skip_bitmap(const char *eff_root, const char *object, int kf_shard) {
    if (!tl_skip.active) return 0;
    if (kf_shard < 0 || kf_shard >= MAX_SPLITS) return 0;
    const char *d = strrchr(eff_root, '/');
    d = d ? d + 1 : eff_root;
    if (strcmp(d, tl_skip.dir) != 0 || strcmp(object, tl_skip.obj) != 0) return 0;
    if (tl_skip.all) return 1;
    return (tl_skip.mask[kf_shard >> 3] >> (kf_shard & 7)) & 1;
}

/* ---- gate ---- */

int btheal_gate_wait(const char *dir, const char *const *objs, int n,
                     uint32_t budget_ms, int max_waiters, uint32_t *waited_ms) {
    if (waited_ms) *waited_ms = 0;
    if (atomic_load_explicit(&g_rt_active, memory_order_relaxed) == 0) return 0;
    uint64_t t0 = btheal_now_ms();
    uint64_t gens[16];
    int counted[16] = {0};
    int rc = 0;
    if (n > 16) n = 16;

    pthread_mutex_lock(&g_gate_mu);
    for (;;) {
        int quarantined = 0;
        pthread_rwlock_rdlock(&g_rt_rw);
        for (int i = 0; i < n; i++) {
            RtEntry *e = rt_find(dir, objs[i]);
            if (!e || e->state != BTHEAL_QUARANTINED) continue;
            quarantined = 1;
            if (!counted[i]) {
                if (max_waiters > 0 && e->waiters >= max_waiters) {
                    rc = -1;                      /* over the waiter cap */
                } else {
                    e->waiters++;
                    counted[i] = 1;
                    gens[i] = e->gen;
                }
            }
        }
        pthread_rwlock_unlock(&g_rt_rw);
        if (!quarantined || rc != 0) break;
        if (!atomic_load(&server_running)) { rc = -2; break; }
        uint64_t now = btheal_now_ms();
        uint64_t used = now - t0;
        if (used >= budget_ms) { rc = -1; break; }
        uint64_t left = budget_ms - used;
        uint32_t slice = left > 100 ? 100 : (uint32_t)left;
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += (long)slice * 1000000L;
        ts.tv_sec += ts.tv_nsec / 1000000000L;
        ts.tv_nsec %= 1000000000L;
        pthread_cond_timedwait(&g_gate_cv, &g_gate_mu, &ts);
    }
    pthread_mutex_unlock(&g_gate_mu);

    pthread_rwlock_wrlock(&g_rt_rw);
    for (int i = 0; i < n; i++) {
        if (!counted[i]) continue;
        RtEntry *e = rt_find(dir, objs[i]);
        if (e && e->gen == gens[i] && e->waiters > 0) e->waiters--;
    }
    pthread_rwlock_unlock(&g_rt_rw);

    uint32_t w_ms = (uint32_t)(btheal_now_ms() - t0);
    if (waited_ms) *waited_ms = w_ms;
    if (w_ms > 0 || rc != 0) atomic_fetch_add_explicit(&g_st_gate_waits, 1, memory_order_relaxed);
    if (rc == -2) { errno = ESHUTDOWN; return -1; }
    if (rc != 0) {
        atomic_fetch_add_explicit(&g_st_gate_timeouts, 1, memory_order_relaxed);
        errno = ETIMEDOUT;
        return -1;
    }
    return 0;
}

/* ---- test seams ---- */

#ifdef TEST_BUILD
static _Atomic int g_rt_fail_flag_n;
static char g_rt_fail_flag_substr[200];
static pthread_mutex_t g_rt_seam_mu = PTHREAD_MUTEX_INITIALIZER;

void btheal_test_fail_flag_write_n(int n, const char *path_substr) {
    pthread_mutex_lock(&g_rt_seam_mu);
    snprintf(g_rt_fail_flag_substr, sizeof g_rt_fail_flag_substr, "%s",
             path_substr ? path_substr : "");
    atomic_store(&g_rt_fail_flag_n, n > 0 ? n : 0);
    pthread_mutex_unlock(&g_rt_seam_mu);
}

static int rt_test_flag_fail(const char *path) {
    if (atomic_load(&g_rt_fail_flag_n) <= 0) return 0;
    int hit = 0;
    pthread_mutex_lock(&g_rt_seam_mu);
    if (atomic_load(&g_rt_fail_flag_n) > 0 &&
        (!g_rt_fail_flag_substr[0] || strstr(path, g_rt_fail_flag_substr))) {
        atomic_fetch_sub(&g_rt_fail_flag_n, 1);
        hit = 1;
    }
    pthread_mutex_unlock(&g_rt_seam_mu);
    return hit;
}

void btheal_test_set_backoff_ms(int ms) {
    atomic_store(&g_rt_backoff_fixed_ms, ms > 0 ? ms : 0);
    uint64_t now = btheal_now_ms();
    pthread_rwlock_wrlock(&g_rt_rw);
    for (size_t i = 0; i < g_rt_cap; i++)
        if (g_rt[i].used && g_rt[i].state == BTHEAL_DEGRADED) {
            g_rt[i].backoff_ms = (uint32_t)ms;
            g_rt[i].next_attempt_ms = now + (uint32_t)ms;
        }
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}

void btheal_test_quarantine(const char *dir, const char *object) {
    pthread_rwlock_wrlock(&g_rt_rw);
    RtEntry *e = rt_insert_locked(dir, object, BTHEAL_QUARANTINED);
    if (e) snprintf(e->reason, sizeof e->reason, "test quarantine");
    pthread_rwlock_unlock(&g_rt_rw);
    rt_notify();
}
#else
void btheal_test_fail_flag_write_n(int n, const char *s) { (void)n; (void)s; }
void btheal_test_set_backoff_ms(int ms) { (void)ms; }
void btheal_test_quarantine(const char *d, const char *o) { (void)d; (void)o; }
#endif

/* ======================================================================
 * Stage 2: flag removal, test seams, the healer thread
 * ====================================================================== */

int btheal_flag_present(const char *eff_root, const char *object) {
    return flag_exists(eff_root, object);
}

int btheal_state_eff(const char *eff_root, const char *object) {
    return btheal_object_state(eff_root_dir(eff_root), object);
}

void btheal_clear_eff(const char *eff_root, const char *object) {
    btheal_clear(eff_root_dir(eff_root), object);
}

int btheal_register_flagged_eff(const char *eff_root, const char *object) {
    (void)btheal_reserve();
    return btheal_rt_register_flagged(eff_root_dir(eff_root), object);
}

int btheal_remove_flag(const char *eff_root, const char *object) {
    return flag_remove_ex(eff_root, object, NULL);
}

#ifdef TEST_BUILD
static _Atomic uint32_t g_gate_cap_test_ms;
static _Atomic int g_park_armed, g_park_parked, g_park_release;
static _Atomic int g_hold_point;      /* 0 none, 1 before-lock, 2 after-lock, 4 after-sweep, 5 after-rebuild */
static _Atomic int g_hold_reached;
static _Atomic int g_fail_heal_n;
static _Atomic int g_fail_sweep_n;
static int test_take(_Atomic int *n) {
    int v = atomic_load(n);
    while (v > 0)
        if (atomic_compare_exchange_weak(n, &v, v - 1)) return 1;
    return 0;
}
static void heal_hold(int point) {
    if (atomic_load(&g_hold_point) != point) return;
    atomic_store(&g_hold_reached, point);
    while (atomic_load(&g_hold_point) == point && atomic_load(&server_running))
        usleep(5000);
    atomic_store(&g_hold_reached, 0);
}
#else
static void heal_hold(int point) { (void)point; }
#endif

#ifdef TEST_BUILD
static int ctl_noop_cb(const char *v, size_t l, const uint8_t *h, void *c) {
    (void)v; (void)l; (void)h; (void)c;
    return 0;
}
#endif

/* Test-control entry (db/test_control.c). Returns a value for queries. */
uint64_t btheal_test_ctl(int op, uint64_t b, const char *text) {
#ifdef TEST_BUILD
    if (!g_db) g_db = __atomic_load_n(&g_shard_db_instance, __ATOMIC_ACQUIRE);   /* the control thread has no instance bound */
    char dir[256] = "", obj[256] = "";
    const char *sl = text ? strchr(text, '/') : NULL;
    if (sl && (size_t)(sl - text) < sizeof dir) {
        memcpy(dir, text, (size_t)(sl - text)); dir[sl - text] = 0;
        snprintf(obj, sizeof obj, "%s", sl + 1);
    }
    switch (op) {
    case 1: btheal_test_quarantine(dir, obj); return 0;
    case 2: btree_test_fail_sync((int)b, text, EIO); return 0;
    case 3: btheal_test_fail_flag_write_n((int)b, text); return 0;
    case 4: btheal_test_set_backoff_ms((int)b); return 0;
    case 5: atomic_store(&g_hold_point, (int)b); return 0;
    case 6: atomic_store(&g_hold_point, 0); return 0;
    case 7: atomic_store(&g_fail_heal_n, (int)b); return 0;
    case 8: atomic_store(&g_fail_sweep_n, (int)b); return 0;
    case 9: btree_test_fail_evict_flush((int)b, text); return 0;
    case 10: return (uint64_t)btheal_object_state(dir, obj);
    case 11: return (uint64_t)atomic_load(&g_hold_reached);
    case 12: return btree_search(text, "x", 1, ctl_noop_cb, NULL) < 0 ? (uint64_t)errno : 0;
    case 13: { uint64_t st[5]; btheal_stats(st); return b < 5 ? st[b] : 0; }
    case 18: return (uint64_t)(int64_t)btree_test_evict_path(text);
    case 19: btheal_quarantine_path(text, "test", EUCLEAN); return 0;
    case 20: { char eff[PATH_MAX]; rt_eff_root(dir, eff, sizeof eff);
               return (uint64_t)btheal_replay_skip_bitmap(eff, obj, (int)b); }
    case 21: slotcask_test_fail_heal_marker_n((int)b, text); return 0;
    case 22: slotcask_test_fail_bmclear_n((int)b); return 0;
    case 23: btheal_test_fail_flag_remove_n((int)b); return 0;
    case 24: bm_test_fail_sync_next((int)b); return 0;
    case 25: bm_test_fail_apply_next((int)b, text); return 0;
    case 26: return btheal_ensure_bm_marker(text) == 0 ? 0 : (uint64_t)errno;
    case 27: { BthealSnap sn; if (!btheal_snapshot(dir, obj, &sn)) return UINT64_MAX;
               switch (b) { case 0: return sn.kinds; case 1: return sn.bm_n; case 2: return sn.bm_all;
                            case 3: return sn.dmg_seq; case 4: return sn.flag_durable;
                            case 5: return sn.claim_epoch; case 6: return (uint64_t)sn.state;
                            case 7: return (uint64_t)sn.fail_count; case 8: return sn.next_attempt_ms; }
               return UINT64_MAX; }
    case 29: bm_test_fail_flush_next((int)b); return 0;
    case 28: { uint64_t st[7]; btheal_stats2(st); return b < 7 ? st[b] : 0; }
    case 14: atomic_store(&g_gate_cap_test_ms, (uint32_t)b); return 0;
    case 15: atomic_store(&g_park_armed, (int)b); return 0;
    case 16: return (uint64_t)atomic_load(&g_park_parked);
    case 17: atomic_store(&g_park_release, 1); return 0;
    }
#else
    (void)op; (void)b; (void)text;
#endif
    return UINT64_MAX;
}

/* Park one request just after it passed the gate and before it takes the
   object lock (the window the post-lock re-check closes). */
void btheal_test_dispatch_park(void) {
#ifdef TEST_BUILD
    int a = atomic_load(&g_park_armed);
    while (a > 0)
        if (atomic_compare_exchange_weak(&g_park_armed, &a, a - 1)) {
            atomic_store(&g_park_release, 0);
            atomic_store(&g_park_parked, 1);
            while (!atomic_load(&g_park_release) && atomic_load(&server_running))
                usleep(5000);
            atomic_store(&g_park_parked, 0);
            return;
        }
#endif
}

/* Longest a request waits at the gate (0 test value = the 30 s default). */
uint32_t btheal_gate_cap_ms(void) {
#ifdef TEST_BUILD
    uint32_t v = atomic_load(&g_gate_cap_test_ms);
    if (v) return v;
#endif
    return 30000u;
}

/* ---- healer thread ---- */

static pthread_t g_healer_tid;
static int g_healer_started;

static void healer_flag_pass(void) {
    BthealKey *keys;
    int n = btheal_list_all(&keys);
    for (int i = 0; i < n; i++) {
        BthealSnap sn;
        if (!btheal_snapshot(keys[i].dir, keys[i].obj, &sn) || sn.gen != keys[i].gen ||
            sn.flag_durable) continue;
        /* the flag (.btheal-pending) is the BTREE claim; a BITMAP-only entry
           has its evidence written by the attempt itself */
        if (sn.kinds && !(sn.kinds & BTHEAL_K_BTREE)) continue;
        if (sn.state == BTHEAL_DEGRADED && btheal_now_ms() < sn.next_attempt_ms) continue;
        char eff[PATH_MAX];
        rt_eff_root(keys[i].dir, eff, sizeof eff);
        if (objlock_rdlock(eff, keys[i].obj) != 0) continue;
        BthealSnap s2;
        if (btheal_snapshot(keys[i].dir, keys[i].obj, &s2) && s2.gen == sn.gen) {
            if (flag_make_durable(eff, keys[i].obj) == 0) {
                btheal_set_flag_durable(keys[i].dir, keys[i].obj, sn.gen, s2.claim_epoch);
            } else {
                int fe = errno;
                LOG_ERROR(LOG_SUB_REINDEX,
                          "BTHEAL-FLAG %s/%s: heal flag write failed (errno=%d); retrying",
                          keys[i].dir, keys[i].obj, fe);
                btheal_finish(keys[i].dir, keys[i].obj, sn.gen, 0);
            }
        }
        objlock_rdunlock(eff, keys[i].obj);
    }
    free(keys);
}

static void skip_set(const char *dir, const char *obj, const BthealClaim *c) {
    memset(&tl_skip, 0, sizeof tl_skip);
    snprintf(tl_skip.dir, sizeof tl_skip.dir, "%s", dir);
    snprintf(tl_skip.obj, sizeof tl_skip.obj, "%s", obj);
    memcpy(tl_skip.mask, c->mask, sizeof tl_skip.mask);
    tl_skip.all = c->all;
    tl_skip.active = 1;
}

static void skip_clear(void) { memset(&tl_skip, 0, sizeof tl_skip); }

/* Heal markers for every claimed shard (or .bmfix-qall), then, when the claim
   has BTREE, the btree flag. Fail closed: nothing is skipped without them. */
static int write_evidence(const char *dir, const char *obj, uint64_t gen,
                          const char *eff, const char *data_dir,
                          const BthealClaim *c, int splits) {
    if (c->kinds & BTHEAL_K_BITMAP) {
        if (c->all) {
            if (slotcask_bmfix_heal_marker_write(data_dir, -1) != 0) return -1;
        } else {
            for (int s = 0; s < splits; s++)
                if (((c->mask[s >> 3] >> (s & 7)) & 1) &&
                    slotcask_bmfix_heal_marker_write(data_dir, s) != 0) return -1;
        }
    }
    if (c->kinds & BTHEAL_K_BTREE) {
        if (flag_make_durable(eff, obj) != 0) return -1;
        btheal_set_flag_durable(dir, obj, gen, c->claim_epoch);
    }
    return 0;
}

static void healer_attempt(const BthealKey *k) {
    char eff[PATH_MAX], data_dir[PATH_MAX];
    rt_eff_root(k->dir, eff, sizeof eff);
    snprintf(data_dir, sizeof data_dir, "%s/%s", eff, k->obj);
    BthealSnap sn;
    if (!btheal_snapshot(k->dir, k->obj, &sn) || sn.gen != k->gen ||
        sn.state == BTHEAL_NONE) return;
    if ((!sn.kinds || (sn.kinds & BTHEAL_K_BTREE)) && !sn.flag_durable) return;
    if (sn.state == BTHEAL_DEGRADED && btheal_now_ms() < sn.next_attempt_ms) return;
    if (!sn.logged) {
        LOG_WARN(LOG_SUB_REINDEX, "%s %s/%s: %s (errno=%d); rebuilding indexes",
                 (sn.kinds == BTHEAL_K_BITMAP) ? "BMHEAL-QUARANTINE" : "BTHEAL-QUARANTINE",
                 k->dir, k->obj, sn.reason[0] ? sn.reason : "damage", sn.err);
        btheal_set_logged(k->dir, k->obj, sn.gen);
    }
    if (sn.state == BTHEAL_DEGRADED) btheal_set_state(k->dir, k->obj, sn.gen, BTHEAL_QUARANTINED);

    heal_hold(1);
    if (!atomic_load(&server_running)) return;
    if (objlock_wrlock(eff, k->obj) != 0) {
        btheal_finish(k->dir, k->obj, sn.gen, 0);
        return;
    }
    heal_hold(2);
    BthealSnap s2;
    if (!btheal_snapshot(k->dir, k->obj, &s2) || s2.gen != sn.gen) {
        objlock_wrunlock(eff, k->obj);
        return;
    }
    char fc[PATH_MAX];
    snprintf(fc, sizeof fc, "%s/fields.conf", data_dir);
    if (access(fc, F_OK) != 0) {          /* object gone: nothing to heal */
        LOG_WARN(LOG_SUB_REINDEX, "BTHEAL-REBUILD %s/%s: object no longer exists; entry dropped",
                 k->dir, k->obj);
        btheal_clear_gen(k->dir, k->obj, sn.gen);
        objlock_wrunlock(eff, k->obj);
        return;
    }

    int rc = 0, eno = 0, n = 0, skipped = 0, replayed = 0, full = 0;
    BthealClaim c;
    memset(&c, 0, sizeof c);
    uint8_t *disk = NULL, *rset = NULL;
    int splits = 0;
    Schema sch = load_schema(eff, k->obj);
    splits = sch.splits;
    if (splits <= 0 || splits > MAX_SPLITS) { rc = -1; eno = EINVAL; goto exit_failed; }
    disk = calloc((size_t)splits, 1);
    rset = calloc((size_t)splits, 1);
    if (!disk || !rset) { rc = -1; eno = ENOMEM; goto exit_failed; }
    if (slotcask_bmfix_marked_shards(data_dir, splits, disk) < 0) {
        rc = -1; eno = errno ? errno : EIO; goto exit_failed;
    }
    {
        int cr = btheal_claim(k->dir, k->obj, sn.gen, disk, splits, &c);
        if (cr == 1) { free(disk); free(rset); objlock_wrunlock(eff, k->obj); return; }
    }
    full = (c.kinds & BTHEAL_K_BTREE) || slotcask_bmfix_disabled_exists(data_dir) != 0;
    if (write_evidence(k->dir, k->obj, sn.gen, eff, data_dir, &c, splits) != 0) {
        rc = -1; eno = errno ? errno : EIO; goto exit_failed;
    }
    btheal_set_rebuilding(k->dir, k->obj, 1);
    skip_set(k->dir, k->obj, &c);
#ifdef TEST_BUILD
    if (test_take(&g_fail_sweep_n)) { rc = -1; eno = EIO; }
#endif
    if (rc == 0) {
        rc = marker_recovery_sweep_object(eff, data_dir, k->obj, &replayed);
        if (rc != 0) eno = errno ? errno : EIO;
    }
    heal_hold(4);
#ifdef TEST_BUILD
    if (rc == 0) {
        int e = atomic_load(&g_fail_heal);
        if (e) { rc = -1; eno = e; }
        else if (test_take(&g_fail_heal_n)) { rc = -1; eno = EIO; }
    }
#endif
    if (rc == 0 && full) {
        /* damage merged while this runs is dropped by the final clear without a
           dmg_seq check (unlike finish_seq below): the reindex republishes every
           index file under the write lock, so nothing is lost. */
        rc = reindex_one_object_locked(eff, k->dir, k->obj, 0, &n, &skipped);
        if (rc != 0) eno = errno ? errno : EIO;
    } else if (rc == 0) {
        /* defensive: a legacy/crafted marker with no planned slot makes the
           sweep resplit and may leave .bmfix-<t> outside the claim */
        uint8_t *post = calloc((size_t)splits, 1);
        if (!post) { rc = -1; eno = ENOMEM; }
        else {
            if (slotcask_bmfix_marked_shards(data_dir, splits, post) < 0) {
                rc = -1; eno = errno ? errno : EIO;
            } else {
                for (int s = 0; s < splits; s++)
                    rset[s] = (c.all || ((c.mask[s >> 3] >> (s & 7)) & 1) || post[s]) ? 1 : 0;
            }
            free(post);
        }
        if (rc == 0) {
            if (bitmap_rebuild_shards_durable(eff, k->obj, rset, &eno) != 0) {
                rc = -1;
                if (!eno) eno = EIO;
            }
        }
        if (rc == 0) {
            char kf_dir[PATH_MAX];
            snprintf(kf_dir, sizeof kf_dir, "%s/data/kf", data_dir);
            if (fsync_dir(kf_dir) != 0) { rc = -1; eno = errno; }
        }
        if (rc == 0) heal_hold(5);   /* test seam: after the durable rebuild, before the marker clear */
        if (rc == 0 && slotcask_bmfix_clear_covered(data_dir, splits, rset) != 0) { rc = -1; eno = errno ? errno : EIO; }
    }
    skip_clear();
    btheal_set_rebuilding(k->dir, k->obj, 0);
    if (rc == 0) {
        atomic_fetch_add_explicit(&g_st_heals, 1, memory_order_relaxed);
        if (c.kinds & BTHEAL_K_BITMAP)
            atomic_fetch_add_explicit(&g_st_bm_heals, 1, memory_order_relaxed);
        if (!full) btheal_finish_seq(k->dir, k->obj, sn.gen, c.dmg_seq, 1);
        LOG_WARN(LOG_SUB_REINDEX, "%s %s/%s: indexes rebuilt",
                 (c.kinds == BTHEAL_K_BITMAP) ? "BMHEAL-REBUILD" : "BTHEAL-REBUILD",
                 k->dir, k->obj);
        free(disk); free(rset);
        objlock_wrunlock(eff, k->obj);
        return;
    }
exit_failed:
    skip_clear();
    btheal_set_rebuilding(k->dir, k->obj, 0);
    free(disk); free(rset);
    atomic_fetch_add_explicit(&g_st_heal_failures, 1, memory_order_relaxed);
    if (c.kinds) btheal_finish_seq(k->dir, k->obj, sn.gen, c.dmg_seq, 0);
    else btheal_finish(k->dir, k->obj, sn.gen, 0);
    {
        BthealSnap s3;
        uint64_t wait_ms = 0;
        if (btheal_snapshot(k->dir, k->obj, &s3) && s3.next_attempt_ms > btheal_now_ms())
            wait_ms = s3.next_attempt_ms - btheal_now_ms();
        LOG_ERROR(LOG_SUB_REINDEX,
                  "%s %s/%s: failed (errno=%d); reads by scan, writes refused; "
                  "retry in %llu s",
                  (c.kinds == BTHEAL_K_BITMAP) ? "BMHEAL-REBUILD" : "BTHEAL-REBUILD",
                  k->dir, k->obj, eno, (unsigned long long)(wait_ms / 1000));
    }
    objlock_wrunlock(eff, k->obj);
}

static void *healer_main(void *arg) {
    (void)arg;
    g_db = g_shard_db_instance;
    sigset_t m;
    sigemptyset(&m);
    sigaddset(&m, SIGTERM);
    sigaddset(&m, SIGINT);
    pthread_sigmask(SIG_BLOCK, &m, NULL);
    g_out = fopen_shed("/dev/null", "w");
    if (!g_out) g_out = stderr;
    while (atomic_load(&server_running)) {
        healer_flag_pass();
        BthealKey *keys;
        int n = btheal_list_all(&keys);
        for (int i = 0; i < n && atomic_load(&server_running); i++)
            healer_attempt(&keys[i]);
        free(keys);
        /* sleep until woken (a new quarantine) or 100 ms: due DEGRADED
           retries and shutdown are noticed by the poll. */
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += 100 * 1000000L;
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
        pthread_mutex_lock(&g_gate_mu);
        pthread_cond_timedwait(&g_gate_cv, &g_gate_mu, &ts);
        pthread_mutex_unlock(&g_gate_mu);
    }
    if (g_out && g_out != stderr) fclose(g_out);
    return NULL;
}

int btheal_healer_start(void) {
    if (g_healer_started) return 0;
    int rc = db_thread_create(&g_healer_tid, healer_main, NULL);
    if (rc != 0) {
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL: healer thread not started (%s); quarantined objects wait for a restart",
                  strerror(rc));
        return -1;
    }
    g_healer_started = 1;
    return 0;
}

void btheal_healer_stop(void) {
    if (!g_healer_started) return;
    btheal_shutdown_wake();
    pthread_join(g_healer_tid, NULL);
    g_healer_started = 0;
}

/* Hook the btree layer into the runtime table before main()/embedded start. */
__attribute__((constructor)) static void btheal_register_btree_hooks(void) {
    btree_set_live_hooks(btheal_path_blocked, btheal_quarantine_path, btheal_ensure_flag);
    bm_set_live_hooks(btheal_path_blocked, btheal_quarantine_path, btheal_ensure_bm_marker);
}
