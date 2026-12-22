/* Btree self-heal, stage 1: see btheal.h. */
#include "types.h"
#include "btree.h"
#include "btheal.h"
#include "shard_db_internal.h"
#include "slotcask.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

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
    }
#endif
    int fd = open(p, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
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

int btheal_replay_skip(const char *eff_root, const char *object) {
    if (atomic_load(&g_active) == 0) return 0;
    for (size_t i = 0; i < g_nents; i++)
        if (!strcmp(g_ents[i].eff_root, eff_root) &&
            !strcmp(g_ents[i].object, object)) return 1;
    return 0;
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

typedef struct {
    uint8_t *shards;   /* idx shard touched */
    int splits;
} HashCtx;

static void hash_cb(const uint8_t hash[16], void *ctx) {
    HashCtx *c = ctx;
    int s = idx_shard_for_hash(hash, c->splits);
    if (s >= 0 && s < c->splits) c->shards[s] = 1;
}

/* Verify one index file. 1 = damaged, 0 = ok, -1 = could not run. */
static int verify_one(const char *path, const char *dir, const char *object) {
    bt_verify_result r = BT_VERIFY_OK;
    BtVerifyReport rep;
    memset(&rep, 0, sizeof rep);
    if (access(path, F_OK) != 0) return errno == ENOENT ? 0 : -1;
    atomic_fetch_add_explicit(&g_st_verify_files, 1, memory_order_relaxed);
    if (btree_verify_file(path, 1, &r, &rep) != 0) {
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL %s/%s: verify of %s could not run (errno=%d)",
                  dir, object, path, errno);
        return -1;
    }
    if (r == BT_VERIFY_DAMAGED) {
        atomic_fetch_add_explicit(&g_st_verify_damaged, 1, memory_order_relaxed);
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL %s/%s: %s damaged (%s)", dir, object, path,
                  rep.reason);
        return 1;
    }
    if (r == BT_VERIFY_COUNTERS || rep.counters_fixed) {
        atomic_fetch_add_explicit(&g_st_counters_fixed, 1, memory_order_relaxed);
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL %s/%s: %s counters fixed in place", dir, object, path);
    }
    return 0;
}

/* Verify the named idx shards (or every shard when `all`) of every field.
 * 1 = damage found, 0 = clean, -1 = could not complete (treated as damage
 * by the caller: an unverifiable index is not trusted). */
static int verify_object(const char *eff_root, const char *object,
                         const char *dir, const uint8_t *shards, int nshards,
                         int all) {
    char base[PATH_MAX];
    idx_dir(base, sizeof base, eff_root, object);
    DIR *d = opendir(base);
    if (!d) return errno == ENOENT ? 0 : -1;
    int result = 0;
    struct dirent *de;
    errno = 0;
    while ((de = readdir(d)) != NULL && result != 1) {
        if (de->d_name[0] == '.') continue;
        char fdir[PATH_MAX];
        snprintf(fdir, sizeof fdir, "%s/%s", base, de->d_name);
        DIR *fd = opendir(fdir);
        if (!fd) {
            if (errno == ENOTDIR) { errno = 0; continue; }   /* index.conf and other plain files */
            result = -1;                      /* cannot look: not trusted */
            break;
        }
        struct dirent *fe;
        errno = 0;
        while ((fe = readdir(fd)) != NULL && result != 1) {
            const char *n = fe->d_name;
            size_t l = strlen(n);
            if (l < 5) continue;
            int is_idx = !strcmp(n + l - 4, ".idx");
            int is_tg = !strcmp(n + l - 3, ".tg");
            if (!is_idx && !is_tg) continue;
            if (strstr(n, ".new.")) continue;
            if (!all) {
                char *end = NULL;
                long id = strtol(n, &end, 16);
                if (end == n || id < 0 || id >= nshards || !shards[id])
                    continue;
            }
            char p[PATH_MAX];
            snprintf(p, sizeof p, "%s/%s", fdir, n);
            int v = verify_one(p, dir, object);
            if (v == 1) result = 1;
            else if (v < 0) result = -1;
            errno = 0;
        }
        if (fe == NULL && errno != 0) result = -1;
        closedir(fd);
        errno = 0;
    }
    if (de == NULL && errno != 0 && result == 0) result = -1;
    closedir(d);
    return result;
}

int btheal_startup_verify(const char *db_root) {
    StartupSchemaEntry *ents = NULL;
    size_t cnt = 0;
    if (startup_read_schema(db_root, &ents, &cnt) != 0) return -1;
    for (size_t i = 0; i < cnt; i++) {
        char eff_root[PATH_MAX], data_dir[PATH_MAX];
        snprintf(eff_root, sizeof eff_root, "%s/%s", db_root, ents[i].dir);
        snprintf(data_dir, sizeof data_dir, "%s/%s/%s", db_root,
                 ents[i].dir, ents[i].object);
        if (btheal_replay_skip(eff_root, ents[i].object)) continue;
        int pending = object_has_pending_markers(data_dir);
        if (pending == 0) continue;
        Schema sch = load_schema(eff_root, ents[i].object);
        uint8_t *shards = NULL;
        int all = 1;
        if (pending > 0 && sch.splits > 0) {
            shards = calloc((size_t)sch.splits, 1);
            if (shards) {
                HashCtx hc = { shards, sch.splits };
                if (marker_pending_record_hashes(data_dir, hash_cb, &hc) == 0)
                    all = 0;
            }
        }
        int v = verify_object(eff_root, ents[i].object, ents[i].dir, shards,
                              sch.splits > 0 ? sch.splits : 0, all);
        free(shards);
        if (v == 0) continue;
        LOG_ERROR(LOG_SUB_REINDEX,
                  "BTHEAL %s/%s: index %s; recording heal flag, object will be rebuilt before serving",
                  ents[i].dir, ents[i].object,
                  v > 0 ? "damaged" : "could not be verified");
        if (flag_make_durable(eff_root, ents[i].object) != 0 ||
            table_add(eff_root, ents[i].object) != 0) {
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL %s/%s: heal flag could not be made durable (errno=%d); startup refused",
                      ents[i].dir, ents[i].object, errno);
            free(ents);
            return -1;
        }
    }
    free(ents);
    return 0;
}

int btheal_startup_heal(const char *db_root) {
    (void)db_root;
    for (size_t i = 0; i < g_nents; i++) {
        const char *eff_root = g_ents[i].eff_root;
        const char *obj = g_ents[i].object;
        int n = 0, eno = 0, skipped = 0, rc;
        if (objlock_wrlock(eff_root, obj) != 0) {
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL-REBUILD %s/%s: cannot lock object; startup refused",
                      eff_root, obj);
            return -1;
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
        if (rc == 0) {
            char p[PATH_MAX], d[PATH_MAX];
            flag_path(p, sizeof p, eff_root, obj);
            idx_dir(d, sizeof d, eff_root, obj);
            if (unlink(p) != 0 && errno != ENOENT) rc = -1;
            else if (fsync_dir(d) != 0) rc = -1;
            if (rc != 0) eno = errno;
        }
        objlock_wrunlock(eff_root, obj);
        if (rc != 0) {
            atomic_fetch_add_explicit(&g_st_heal_failures, 1, memory_order_relaxed);
            LOG_ERROR(LOG_SUB_REINDEX,
                      "BTHEAL-REBUILD %s/%s: rebuild failed (errno=%d); startup refused, "
                      "heal flag kept for the next start",
                      eff_root, obj, eno ? eno : errno);
            return -1;
        }
        atomic_fetch_add_explicit(&g_st_heals, 1, memory_order_relaxed);
        LOG_WARN(LOG_SUB_REINDEX,
                 "BTHEAL-REBUILD %s/%s: indexes rebuilt, heal flag cleared",
                 eff_root, obj);
    }
    btheal_reset();
    return 0;
}
