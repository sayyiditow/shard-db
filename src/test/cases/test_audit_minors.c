/* Small audit-minor regressions: rename-field refuses an embedded NUL in a
 * field name (it used to truncate and rename a different field), and the
 * object lock refuses a key that would not fit its buffer (a truncated key
 * would let two objects share one lock). */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <sys/stat.h>
#include <errno.h>
#include <pthread.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int test_audit_minors_rename_nul_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rn\",\"splits\":8,\"max_key\":16,"
                   "\"fields\":[\"a:int\",\"b:int\"]}", &resp);
    free(resp); resp = NULL;

    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\\u0000x\",\"new\":\"c\"}", &resp);
    ASSERT_CONTAINS(resp, "invalid field name", "NUL in old name refused");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\",\"new\":\"c\\u0000x\"}", &resp);
    ASSERT_CONTAINS(resp, "invalid field name", "NUL in new name refused");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"describe-object\",\"dir\":\"default\",\"object\":\"rn\"}", &resp);
    ASSERT_CONTAINS(resp, "\"a\"", "field a was not renamed");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\",\"new\":\"c\"}", &resp);
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "a plain rename still works");
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-audit-minors-rename-nul", test_audit_minors_rename_nul_run)

static int test_audit_minors_objlock_key_run(void) {
    /* A legal long root (dir 64 + object 255 under a 600-byte root) must lock, and
       two objects that differ only past byte 511 must not share a lock. */
    char longroot[600];
    memset(longroot, 'r', sizeof longroot - 1);
    longroot[sizeof longroot - 1] = '\0';
    char objA[256], objB[256];
    memset(objA, 'o', 254); objA[254] = 'a'; objA[255] = '\0';
    memset(objB, 'o', 254); objB[254] = 'b'; objB[255] = '\0';
    ASSERT_EQ_INT(objlock_wrlock(longroot, objA), 0, "long key locks (not truncated away)");
    int tr = objlock_try_rdlock(longroot, objB);
    ASSERT_EQ_INT(tr, 0,
                  "an object differing only in the tail has its own lock (a shared lock would be held for write)");
    if (tr == 0) objlock_rdunlock(longroot, objB);   /* never unlock a lock we did not get */
    objlock_wrunlock(longroot, objA);
    /* beyond any legal key the lock is refused, never truncated */
    char absurd[PATH_MAX + 400];
    memset(absurd, 'x', sizeof absurd - 1);
    absurd[sizeof absurd - 1] = '\0';
    errno = 0;
    ASSERT_EQ_INT(objlock_rdlock(absurd, "a"), -1, "absurd key refused");
    ASSERT_EQ_INT(errno, ENAMETOOLONG, "refusal reports ENAMETOOLONG");
    objlock_rdunlock(absurd, "a");   /* no lock was taken: must be a harmless no-op */
    ASSERT_EQ_INT(objlock_rdlock("short-root", "a"), 0, "a normal key still locks");
    objlock_rdunlock("short-root", "a");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-audit-minors-objlock-key", test_audit_minors_objlock_key_run)

/* shard-stats <dir> <object> must not queue behind a rebuild's object lock
 * (it used to run under the generic per-object rdlock). The reshard is held
 * deterministically by the REBUILD_TEST_PAUSE hook: its marker file exists
 * exactly while the daemon holds the object write lock. */
typedef struct { int port; } DiagVac;
static void *diag_vac_thread(void *a) {
    DiagVac *v = a;
    TestClientCfg cfg = { .port = v->port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (tc) {
        char *r = NULL;
        tc_request(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"dg\",\"splits\":16}", &r);
        free(r); tc_close(tc);
    }
    return NULL;
}

static int diag_append_env(const char *db_root, const char *line) {
    char base[256];
    snprintf(base, sizeof base, "%s", db_root);
    char *slash = strrchr(base, '/');
    if (!slash) return -1;
    *slash = '\0';
    char path[300];
    snprintf(path, sizeof path, "%s/db.env", base);
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

static int test_diag_shard_stats_no_block_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof root, "%s", env.db_root);
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"dg\",\"splits\":8,\"max_key\":16,"
                   "\"fields\":[\"v:varchar:40\"]}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"dg\",\"records\":"
                   "{\"a\":{\"v\":\"x\"},\"b\":{\"v\":\"y\"},\"c\":{\"v\":\"z\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":3", "loaded");
    free(resp); resp = NULL;
    tc_close(tc);
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(diag_append_env(root, "export REBUILD_TEST_PAUSE_PHASE=after-stage"), 0, "pause phase");
    ASSERT_EQ_INT(diag_append_env(root, "export REBUILD_TEST_PAUSE_MS=4000"), 0, "pause length");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart armed");
    if (env.daemon_pid <= 0) { test_rm_rf(root); return 1; }

    DiagVac v = { port };
    pthread_t th;
    int spawned = pthread_create(&th, NULL, diag_vac_thread, &v) == 0;
    ASSERT_TRUE(spawned, "spawn vacuum");
    if (!spawned) { test_env_stop(&env); return 1; }
    char marker[PATH_MAX];
    snprintf(marker, sizeof marker, "%s/default/dg/.rebuild-test-after-stage.active", root);
    int waited = -1;
    for (int ms = 0; ms < 60000 && waited != 0; ms += 20) {
        if (access(marker, F_OK) == 0) waited = 0; else usleep(20000);
    }
    ASSERT_EQ_INT(waited, 0, "reshard reached the pause (write lock held)");

    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect 2");
    if (tc) {
        tc_request(tc, "{\"mode\":\"shard-stats\",\"dir\":\"default\",\"object\":\"dg\"}", &resp);
        int held = access(marker, F_OK) == 0;
        /* mid-rebuild the data dir is swapped: stats or the documented "no kf data" error */
        ASSERT_TRUE(resp && (strstr(resp, "\"keyfiles\"") || strstr(resp, "has no kf data")),
                    "shard-stats answered (stats or no-kf-data) without waiting");
        ASSERT_TRUE(held, "answered while the rebuild still held the lock");
        free(resp); resp = NULL;
    }
    pthread_join(th, NULL);
    if (tc) {
        tc_request(tc, "{\"mode\":\"shard-stats\",\"dir\":\"default\",\"object\":\"dg\"}", &resp);
        ASSERT_CONTAINS(resp, "\"splits\":16", "resharded object reports splits=16");
        free(resp); resp = NULL;
        tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"dg\"}", &resp);
        ASSERT_CONTAINS(resp, "3", "count intact");
        free(resp);
        tc_close(tc);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-diag-shard-stats-no-block", test_diag_shard_stats_no_block_run)

/* A lock-free reader can call load_schema between create-object publishing
 * fields.conf and adding the schema.conf line. That miss must not be cached,
 * and load_schema_peek must never populate the cache at all. */
static int test_diag_schema_miss_not_cached_run(void) {
    ShardDb *tc = test_get_process_db();
    ASSERT_NOT_NULL(tc, "process db");
    if (!tc) return 1;
    const char *root = test_get_process_db_root();
    char eff[512], path[1024];
    snprintf(eff, sizeof eff, "%s/default", root);
    mkdir(eff, 0700);
    snprintf(path, sizeof path, "%s/dgmiss", eff); mkdir(path, 0700);
    snprintf(path, sizeof path, "%s/dgmiss/fields.conf", eff);
    FILE *f = fopen(path, "w");
    ASSERT_NOT_NULL(f, "fields.conf");
    if (!f) return 1;
    fprintf(f, "v:varchar:10\n"); fclose(f);
    snprintf(path, sizeof path, "%s/schema.conf", root);
    f = fopen(path, "a");
    ASSERT_NOT_NULL(f, "schema.conf");
    if (!f) return 1;
    fclose(f);                                 /* exists, but has no dgmiss line */
    Schema a = load_schema(eff, "dgmiss");
    ASSERT_EQ_INT(a.splits, 0, "no schema.conf line yet: zero schema");
    f = fopen(path, "a");
    if (f) { fprintf(f, "default:dgmiss:8:16:2:1:layout=packed\n"); fclose(f); }
    Schema peek = load_schema_peek(eff, "dgmiss");
    ASSERT_EQ_INT(peek.splits, 8, "peek sees the new line");
    /* peek stored nothing: rewriting the line is visible to load_schema */
    ASSERT_EQ_INT(tu_run_cmd("sed -i.bak 's/^default:dgmiss:8:/default:dgmiss:16:/' '%s' && rm -f '%s.bak'", path, path), 0, "rewrite line");
    Schema b = load_schema(eff, "dgmiss");
    ASSERT_EQ_INT(b.splits, 16, "neither the miss nor peek was cached");
    invalidate_schema_caches(eff, "dgmiss");
    schema_conf_edit(root, SCO_REMOVE, "default", "dgmiss", NULL);
    snprintf(path, sizeof path, "%s/dgmiss", eff);
    test_rm_rf(path);
    invalidate_schema_caches(eff, "dgmiss");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-diag-schema-miss-not-cached", test_diag_schema_miss_not_cached_run)
