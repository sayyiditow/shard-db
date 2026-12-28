/* Single writes overlap their segment, index and keyfile syncs, and replay
 * syncs everything it trusts before clearing a marker. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "slotcask.h"
#include "types.h"
#include "trigram.h"
#include "bitmap.h"
#include "shard_db.h"
#include <xxhash.h>

#include "shard_test_ctl.h"
#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

int marker_slot_test_read(const char *path, uint32_t *batch_id, size_t *body_len);

/* ── engine level ── */

typedef struct { char base[64]; SlotcaskDb db; } SwDb;

static int sw_open(SwDb *w) {
    slotcask_init(64, 64);
    snprintf(w->base, sizeof(w->base), "/tmp/shard-db-swo-XXXXXX");
    if (!mkdtemp(w->base)) return -1;
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    memset(&w->db, 0, sizeof(w->db));
    shard_test_ctl_reset();
    return slotcask_open(&w->db, w->base, 8, 1, 64);
}

static void sw_close(SwDb *w) {
    slotcask_close(&w->db);
    char cmd[128];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", w->base);
    system(cmd);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int marker_count(const char *obj_dir) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", obj_dir);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t len = strlen(e->d_name);
        if (len > 11 && strcmp(e->d_name + len - 11, "_marker.dat") == 0) n++;
        if (len > 3 && strcmp(e->d_name + len - 3, ".mk") == 0) {
            /* slot files persist; count only one holding a live marker */
            char path[PATH_MAX + 256];
            snprintf(path, sizeof(path), "%s/%s", kdir, e->d_name);
            if (marker_slot_test_read(path, NULL, NULL) == 0) n++;
        }
    }
    closedir(d);
    return n;
}

static int put(SwDb *w, uint64_t k, const char *v) {
    SlotcaskUpsertOpts o;
    memset(&o, 0, sizeof(o));
    return slotcask_upsert_with_hooks(&w->db, 0, &k, 8, v, strlen(v), &o, NULL);
}

static int del(SwDb *w, uint64_t k) {
    SlotcaskDeleteResult dr;
    memset(&dr, 0, sizeof(dr));
    return slotcask_delete_with_hooks(&w->db, &k, 8, NULL, &dr);
}

static int has(SwDb *w, uint64_t k) {
    void *v = NULL;
    size_t n = 0;
    int rc = slotcask_get(&w->db, &k, 8, &v, &n);
    free(v);
    return rc == 0;
}

/* Keys that share key 1's kf shard, so their writes run its marker gate. */
static void same_shard(uint64_t *out, int want) {
    int target = -1, n = 0;
    for (uint64_t k = 1; n < want; k++) {
        uint8_t h[16];
        compute_hash_raw((const char *)&k, 8, h);
        int s = compute_record_shard(h, 8);
        if (target < 0) target = s;
        if (s == target) out[n++] = k;
    }
}

static _Atomic int g_blocked, g_release;
static void *block_worker(void *arg) {
    (void)arg;
    atomic_fetch_add(&g_blocked, 1);
    while (!atomic_load(&g_release)) usleep(1000);
    return NULL;
}
static void *fill_pool(void *arg) {
    int n = *(int *)arg;
    char *slots = calloc((size_t)n, 1);
    parallel_for_io(block_worker, slots, n, 1);
    free(slots);
    return NULL;
}

static int test_single_write_overlap_run(void) {
    (void)test_get_process_db();
    if (parallel_io_pool_size() == 0) parallel_io_pool_init(4);
    SwDb w;
    ASSERT_EQ_INT(sw_open(&w), 0, "open");
    if (t_ctx->failed) return 1;
    uint64_t k[9];                    /* k[8] is never written */
    same_shard(k, 9);

    (void)slotcask_test_overlap_jobs();
    ASSERT_EQ_INT(put(&w, k[0], "one"), 0, "insert");
    ASSERT_EQ_INT(slotcask_test_overlap_jobs(), 2, "insert: segment and keyfile syncs overlap");
    ASSERT_EQ_INT(put(&w, k[0], "two"), 0, "update");
    ASSERT_EQ_INT(slotcask_test_overlap_jobs(), 2, "update overlaps");
    ASSERT_EQ_INT(del(&w, k[0]), 0, "delete");
    ASSERT_EQ_INT(slotcask_test_overlap_jobs(), 1, "delete overlaps the keyfile sync");

    /* A saturated IO pool does not stall a single write. */
    int n = parallel_io_pool_size();
    atomic_store(&g_blocked, 0);
    atomic_store(&g_release, 0);
    pthread_t filler;
    pthread_create(&filler, NULL, fill_pool, &n);
    for (int i = 0; i < 5000 && atomic_load(&g_blocked) < n; i++) usleep(1000);
    ASSERT_EQ_INT(atomic_load(&g_blocked), n, "all io workers blocked");
    ASSERT_EQ_INT(put(&w, k[1], "busy"), 0, "insert completes with no free io worker");
    atomic_store(&g_release, 1);
    pthread_join(filler, NULL);

    /* A failed keyfile pwrite is seen by the caller, not lost on a job thread. */
    int seen = slotcask_test_kf_pwrite_surfaced();
    slotcask_test_kf_pwrite_fail_next(EIO);
    ASSERT_EQ_INT(put(&w, k[2], "once"), 0, "one-shot pwrite failure converges");
    ASSERT_TRUE(slotcask_test_kf_pwrite_surfaced() > seen, "one-shot failure surfaced");
    ASSERT_TRUE(has(&w, k[2]), "record present after replay");

    slotcask_test_kf_pwrite_fail_sticky(EIO);
    errno = 0;
    int rc = put(&w, k[3], "stuck");
    int e = errno;
    slotcask_test_kf_pwrite_fail_sticky(0);
    ASSERT_TRUE(rc != 0 && e == EINPROGRESS, "sticky pwrite failure is not acknowledged");
    ASSERT_EQ_INT(marker_count(w.base), 1, "marker retained");
    ASSERT_EQ_INT(put(&w, k[4], "next"), 0, "next write replays");
    ASSERT_TRUE(has(&w, k[3]), "replayed record present");
    ASSERT_EQ_INT(marker_count(w.base), 0, "marker cleared");

    /* Replay syncs what it finds already in place. Deleting an absent key on
       the shard runs only the marker gate. */
    struct { int phase; const char *what; int kind; } cases[] = {
        { SHARD_TEST_PHASE_K, "insert, keyfile sync failed", 0 },
        { SHARD_TEST_PHASE_K, "delete, keyfile sync failed", 1 },
        { SHARD_TEST_PHASE_T, "update, tombstone sync failed", 2 },
    };
    ASSERT_EQ_INT(put(&w, k[5], "base"), 0, "seed delete");
    ASSERT_EQ_INT(put(&w, k[6], "base"), 0, "seed update");
    for (size_t i = 0; i < 3; i++) {
        g_shard_test_fail_phase = cases[i].phase;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        rc = cases[i].kind == 0 ? put(&w, k[7], "new")
           : cases[i].kind == 1 ? del(&w, k[5]) : put(&w, k[6], "newer");
        g_shard_test_fail_phase = -1;
        g_shard_test_fail_sticky = 0;
        ASSERT_TRUE(rc != 0, cases[i].what);
        ASSERT_EQ_INT(marker_count(w.base), 1, "marker retained");
        slotcask_test_kf_sync_bytes_reset();
        int before = slotcask_test_seg_flag_durable_count();
        (void)del(&w, k[8]);
        ASSERT_EQ_INT(marker_count(w.base), 0, "replay cleared the marker");
        ASSERT_TRUE(slotcask_test_seg_flag_durable_count() > before,
                    "replay synced the segment flags it trusted");
        if (cases[i].phase == SHARD_TEST_PHASE_K)
            ASSERT_TRUE(slotcask_test_kf_sync_bytes() > 0,
                        "replay synced the keyfile slot it trusted");
    }
    ASSERT_TRUE(has(&w, k[7]) && !has(&w, k[5]) && has(&w, k[6]), "replayed state");

    /* A slot found already in place is stored again before the marker clears:
       with every keyfile pwrite failing, replay must not be able to finish. */
    for (int op = 0; op < 2; op++) {
        uint64_t key = op == 0 ? k[2] + 0 : k[7];
        if (op == 0) { ASSERT_EQ_INT(del(&w, key), 0, "remove for reinsert"); }
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        rc = op == 0 ? put(&w, key, "again") : del(&w, key);
        g_shard_test_fail_phase = -1;
        g_shard_test_fail_sticky = 0;
        ASSERT_TRUE(rc != 0, "keyfile sync failed");
        slotcask_test_kf_pwrite_fail_sticky(EIO);
        (void)del(&w, k[8]);
        slotcask_test_kf_pwrite_fail_sticky(0);
        ASSERT_EQ_INT(marker_count(w.base), 1,
                      op == 0 ? "insert replay rewrites the slot"
                              : "delete replay rewrites the slot");
        (void)del(&w, k[8]);
        ASSERT_EQ_INT(marker_count(w.base), 0, "replayed once pwrite works");

        /* The write's own retry after a failed keyfile sync stores again too:
           it makes more keyfile writes than the same write without a fault. */
        long writes[2];
        for (int fault = 0; fault < 2; fault++) {
            if (op == 0) { ASSERT_EQ_INT(del(&w, key), 0, "remove again"); }
            else { ASSERT_EQ_INT(put(&w, key, "seed"), 0, "seed again"); }
            if (fault) {
                g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
                g_shard_test_fail_occurrence = 1;
                g_shard_test_fail_sticky = 0;
                g_shard_test_sync_counts[SHARD_TEST_PHASE_K] = 0;
            }
            long before = slotcask_test_kf_pwrites();
            ASSERT_EQ_INT(op == 0 ? put(&w, key, "again") : del(&w, key), 0,
                          "write converges");
            writes[fault] = slotcask_test_kf_pwrites() - before;
            g_shard_test_fail_phase = -1;
        }
        ASSERT_TRUE(writes[1] > writes[0], op == 0 ? "insert retry rewrites the slot"
                                                   : "delete retry rewrites the slot");
    }
    sw_close(&w);
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-single-write-overlap", test_single_write_overlap_run)

/* ── daemon: a failed sync is not acknowledged, and survives a restart ── */

static char *ask(TestEnv *env, const char *req) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int count_where(TestEnv *env, const char *field, const char *op,
                       const char *value) {
    char req[512];
    snprintf(req, sizeof(req),
             "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"o\","
             "\"criteria\":[{\"field\":\"%s\",\"op\":\"%s\",\"value\":\"%s\"}]}",
             field, op, value);
    char *r = ask(env, req);
    int n = r ? tu_parse_count(r) : -1;
    free(r);
    return n;
}

/* The record must read as written (deleted == 0) or gone, in every index. */
static void expect_state(TestEnv *env, const char *name, const char *tag,
                         int present) {
    char req[256];
    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"o\",\"key\":\"k2\"}");
    char *r = ask(env, req);
    ASSERT_TRUE(r && (strstr(r, name) != NULL) == present, "get agrees");
    free(r);
    ASSERT_EQ_INT(count_where(env, "name", "eq", name), present, "btree agrees");
    ASSERT_EQ_INT(count_where(env, "title", "contains", name), present, "trigram agrees");
    ASSERT_EQ_INT(count_where(env, "tag", "eq", tag), present, "bitmap agrees");
    snprintf(req, sizeof(req),
             "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":"
             "[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"%s\"}]}", name);
    r = ask(env, req);
    ASSERT_TRUE(r && (strstr(r, "\"k2\"") != NULL) == present, "indexed find agrees");
    free(r);
}

static void write_req(char *req, size_t cap, const char *mode,
                      const char *name, const char *tag) {
    if (strcmp(mode, "delete") == 0)
        snprintf(req, cap, "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"o\",\"key\":\"k2\"}");
    else
        snprintf(req, cap,
                 "{\"mode\":\"%s\",\"dir\":\"default\",\"object\":\"o\",\"key\":\"k2\","
                 "\"value\":{\"name\":\"%s\",\"title\":\"%s\",\"tag\":\"%s\"}}",
                 mode, name, name, tag);
}

static int test_single_write_sync_failure_run(void) {
    static const int phases[] = { SHARD_TEST_PHASE_A, SHARD_TEST_PHASE_I,
                                  SHARD_TEST_PHASE_K };
    static const char *modes[] = { "insert", "update", "delete" };
    for (int i = 0; i < 9; i++) {
        int phase = phases[i / 3];
        const char *mode = modes[i % 3];
        if (phase == SHARD_TEST_PHASE_A && i % 3 == 2) continue; /* no payload */
        TestEnv env = {0};
        if (test_env_start(&env) != 0) return 1;
        int port = env.port;
        char root[256], obj[300], req[512];
        snprintf(root, sizeof(root), "%s", env.db_root);
        snprintf(obj, sizeof(obj), "%s/default/o", root);
        free(ask(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
        free(ask(&env, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"o\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:32\","
                       "\"title:varchar:64\",\"tag:varchar:8\"],"
                       "\"indexes\":[\"name\",\"title:trigram\",\"tag:bitmap\","
                       "\"name+tag\"]}"));
        if (i % 3 != 0) {
            write_req(req, sizeof(req), "insert", "before01", "old");
            free(ask(&env, req));
        }
        /* I is one-shot: a failed index sync is never retried. A and K
           syncs are retried by replay, so only a sticky failure shows. */
        ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, phase, 1,
                          phase != SHARD_TEST_PHASE_I), 0, "arm fault");
        write_req(req, sizeof(req), mode, "after002", "new");
        char *r = ask(&env, req);
        ASSERT_TRUE(r && strstr(r, "\"error\""), "failed sync is not acknowledged");
        free(r);
        ASSERT_EQ_INT(marker_count(obj), 1, "marker retained");
        for (int restarted = 0; restarted < 2; restarted++) {
            if (restarted) {
                test_env_kill(&env);
                ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
                ASSERT_EQ_INT(marker_count(obj), 0, "restart replayed the marker");
            } else if (phase != SHARD_TEST_PHASE_I) {
                continue;    /* A and K failures promise nothing until replay */
            }
            expect_state(&env, "after002", "new", i % 3 != 2);
            if (i % 3 != 0) expect_state(&env, "before01", "old", 0);
        }
        test_env_stop(&env);
        if (t_ctx->failed) return 1;
    }
    return 0;
}
TEST_REGISTER("test-single-write-sync-failure", test_single_write_sync_failure_run)

/* ── every index file a single write touches is synced ── */

static void expect_synced(const char *root, const uint8_t hash[16],
                          const char *tag_changed, const char *what) {
    static const char *bt[] = { "name", "name+tag" };
    char paths[4][PATH_MAX];
    int shard = idx_shard_for_hash(hash, 8), n = 0;
    for (int i = 0; i < 2; i++)
        build_idx_path(paths[n++], PATH_MAX, root, "o", bt[i], shard);
    tg_build_path(paths[n++], PATH_MAX, root, "o", "title", shard);
    bm_build_path(paths[n++], PATH_MAX, root, "o", tag_changed,
                      compute_record_shard(hash, 8));
    for (int i = 0; i < n; i++) {
        uint64_t want = XXH64(paths[i], strlen(paths[i]), 0);
        int found = 0;
        for (long j = 0; j < index_sync_test_log_count() && !found; j++)
            found = index_sync_test_log_hash((int)j) == want;
        if (!found) fprintf(stderr, "# %s: not synced: %s\n", what, paths[i]);
        ASSERT_TRUE(found, what);
    }
}

static int test_single_write_synced_paths_run(void) {
    ShardDb *db = test_get_process_db();
    ASSERT_NOT_NULL(db, "process db");
    if (!db) return 1;
    static const char *reqs[] = {
        "{\"mode\":\"add-dir\",\"dir\":\"default\"}",
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"o\",\"splits\":8,"
        "\"max_key\":16,\"fields\":[\"name:varchar:32\",\"title:varchar:64\",\"tag:varchar:8\"],"
        "\"indexes\":[\"name\",\"title:trigram\",\"tag:bitmap\",\"name+tag\"]}",
    };
    for (int i = 0; i < 2; i++) {
        char *r = NULL;
        ASSERT_EQ_INT(tu_pdb_request(db, reqs[i], &r), 0, "setup");
        shard_db_free_result(r);
    }
    char root[PATH_MAX];
    snprintf(root, sizeof(root), "%s/default", test_get_process_db_root());
    uint8_t hash[16];
    compute_hash_raw("k2", 2, hash);
    ASSERT_TRUE(idx_shard_for_hash(hash, 8) != 0, "key is off index shard 0");
    static const char *modes[] = { "insert", "update", "delete" };
    static const char *names[] = { "before01", "after002", "after002" };
    for (int i = 0; i < 3; i++) {
        char req[512], *r = NULL;
        write_req(req, sizeof(req), modes[i], names[i], i ? "new" : "old");
        index_sync_test_log_reset();
        ASSERT_EQ_INT(tu_pdb_request(db, req, &r), 0, modes[i]);
        shard_db_free_result(r);
        expect_synced(root, hash, "tag", modes[i]);
    }
    tu_pdb_drop_object(db, "default", "o");
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-single-write-synced-paths", test_single_write_synced_paths_run)
