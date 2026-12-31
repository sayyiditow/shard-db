/* The batched vacuum/rebuild insert path: several batches per kf shard, the
 * pending-bytes budget, rollback when a later batch is refused, a kill in the
 * middle of a rebuild, and the planned-slot count of ordinary bulk insert. */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "bappend.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define VRB_N 40000          /* over two 4096-record batches per shard */
#define VRB_BIG 700          /* x 60 KB crosses the 32 MiB budget */
#define VRB_BIG_LEN 60000
#define VRB_CHUNK 2000
#define VRB_CHUNKS (VRB_N / VRB_CHUNK)

static char *vrb_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int vrb_int(TestEnv *env, const char *json) {
    char *r = vrb_req(env, json);
    int v = r ? atoi(r) : -1;
    free(r);
    return v;
}

static long vrb_windows(TestEnv *env) {
    char *r = vrb_req(env, "{\"mode\":\"stats-prom\"}");
    const char *p = r ? strstr(r, "\nshard_db_commit_windows_total ") : NULL;
    long v = p ? atol(strchr(p + 1, ' ') + 1) : -1;
    free(r);
    return v;
}

static int vrb_insert(TestEnv *env, const char *obj, const char *prefix,
                      int from, int n, int pad) {
    size_t cap = (size_t)n * (size_t)(96 + pad) + 512, off = 0;
    char *req = malloc(cap), *fill = malloc((size_t)pad + 1);
    if (!req || !fill) { free(req); free(fill); return -1; }
    memset(fill, 'f', (size_t)pad);
    fill[pad] = '\0';
    off = tappendf(req, cap, off, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
                                  "\"object\":\"%s\",\"records\":[", obj);
    for (int i = from; i < from + n; i++)
        off = tappendf(req, cap, off,
            "%s{\"key\":\"%s%06d\",\"value\":{\"a\":%d,\"b\":\"%s%d\"}}",
            i > from ? "," : "", prefix, i, i, fill, i);
    off = tappendf(req, cap, off, "]}");
    char *r = off < cap ? vrb_req(env, req) : NULL;
    int ok = r && !strstr(r, "\"error\"");
    free(r); free(req); free(fill);
    return ok ? 0 : -1;
}

/* Every value of one key range, as the server renders it. */
static char *vrb_get_range(TestEnv *env, const char *prefix, int from, int n) {
    size_t cap = (size_t)n * 16 + 256, off = 0;
    char *req = malloc(cap);
    if (!req) return NULL;
    off = tappendf(req, cap, off, "{\"mode\":\"get\",\"dir\":\"default\","
                                  "\"object\":\"vrb\",\"keys\":[");
    for (int i = from; i < from + n; i++)
        off = tappendf(req, cap, off, "%s\"%s%06d\"", i > from ? "," : "",
                       prefix, i);
    off = tappendf(req, cap, off, "]}");
    char *r = off < cap ? vrb_req(env, req) : NULL;
    free(req);
    return r;
}

static void vrb_snapshot(TestEnv *env, char **snap) {
    for (int c = 0; c < VRB_CHUNKS; c++)
        snap[c] = vrb_get_range(env, "k", c * VRB_CHUNK, VRB_CHUNK);
    for (int c = 0; c < VRB_BIG / 100; c++)
        snap[VRB_CHUNKS + c] = vrb_get_range(env, "big", c * 100, 100);
}

static void vrb_check(TestEnv *env, char **want, int count, const char *when) {
    char *got[VRB_CHUNKS + VRB_BIG / 100] = {0};
    int differ = 0;
    vrb_snapshot(env, got);
    for (int c = 0; c < VRB_CHUNKS + VRB_BIG / 100; c++) {
        if (!got[c] || !want[c] || strcmp(got[c], want[c]) != 0) differ++;
        free(got[c]);
    }
    char msg[120];
    snprintf(msg, sizeof(msg), "%s: all keys and values unchanged", when);
    ASSERT_EQ_INT(differ, 0, msg);
    snprintf(msg, sizeof(msg), "%s: count", when);
    ASSERT_EQ_INT(vrb_int(env, "{\"mode\":\"count\",\"dir\":\"default\","
                               "\"object\":\"vrb\"}"), count, msg);
    snprintf(msg, sizeof(msg), "%s: index", when);
    ASSERT_EQ_INT(vrb_int(env, "{\"mode\":\"count\",\"dir\":\"default\","
                               "\"object\":\"vrb\",\"criteria\":[{\"field\":\"a\","
                               "\"op\":\"gte\",\"value\":0}]}"), count, msg);
}

static const char *VRB_VACUUM =
    "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vrb\",\"compact\":true}";

static int test_vacuum_rebuild_batch_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    free(vrb_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    char *r = vrb_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"vrb\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"b:varchar:65000\"],"
        "\"indexes\":[\"a:btree\"]}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "create object");
    free(r);
    for (int from = 0; from < VRB_N; from += 10000)
        ASSERT_EQ_INT(vrb_insert(&env, "vrb", "k", from, 10000, 1), 0, "load");
    for (int from = 0; from < VRB_BIG; from += 100)
        ASSERT_EQ_INT(vrb_insert(&env, "vrb", "big", from, 100, VRB_BIG_LEN), 0,
                      "load large records");
    r = vrb_req(&env, "{\"mode\":\"delete\",\"dir\":\"default\","
                      "\"object\":\"vrb\",\"key\":\"k000000\"}");
    free(r);
    int count = VRB_N + VRB_BIG - 1;
    char *want[VRB_CHUNKS + VRB_BIG / 100] = {0};
    vrb_snapshot(&env, want);
    vrb_check(&env, want, count, "before");

    /* A shard capped at 8192 slots takes the first batch and refuses a
       later one: the rebuild must roll back to the original. */
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(&env, 8192, 8192), 0, "arm cap");
    r = vrb_req(&env, VRB_VACUUM);
    ASSERT_CONTAINS(r, "\"error\"", "capped rebuild fails");
    free(r);
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(&env, 0, 0), 0, "disarm cap");
    vrb_check(&env, want, count, "after refused batch");

    long before = vrb_windows(&env);
    r = vrb_req(&env, VRB_VACUUM);
    ASSERT_CONTAINS(r, "\"status\":\"rebuilt\"", "batched compact rebuild");
    free(r);
    long windows = vrb_windows(&env) - before;
    ASSERT_TRUE(before >= 0 && windows > 8 && windows < 200,
                "several batches per shard, not one window per record");
    vrb_check(&env, want, count, "after rebuild");

    /* Kill while the rebuild's first window is paused after its marker. */
    char root[512];
    snprintf(root, sizeof(root), "%s", env.db_root);
    int port = env.port;
    test_env_stop_keep(&env);
    char conf[700];
    snprintf(conf, sizeof(conf), "%s", root);
    char *slash = strrchr(conf, '/');
    if (slash) snprintf(slash, sizeof(conf) - (size_t)(slash - conf), "/db.env");
    FILE *f = fopen(conf, "r");
    char original[4096] = {0};
    size_t len = f ? fread(original, 1, sizeof(original) - 1, f) : 0;
    if (f) fclose(f);
    f = fopen(conf, "a");
    ASSERT_TRUE(f && len > 0, "open db.env");
    if (f) {
        fputs("export DURABILITY_TEST_PAUSE_PHASE=win-A\n"
              "export DURABILITY_TEST_PAUSE_MS=60000\n", f);
        fclose(f);
    }
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart paused");
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 2000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (tc) {
        char *resp = NULL;
        ASSERT_TRUE(tc_request(tc, VRB_VACUUM, &resp) != 0,
                    "rebuild is still running");
        free(resp);
        tc_close(tc);
    }
    test_env_kill(&env);
    f = fopen(conf, "w");
    if (f) { fwrite(original, 1, len, f); fclose(f); }
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    vrb_check(&env, want, count, "after kill");

    for (int c = 0; c < VRB_CHUNKS + VRB_BIG / 100; c++) free(want[c]);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A deferred bulk insert that fits under the growth ceiling is not refused
   part-way: each planned slot counts once. */
static int test_bulk_cap_counts_once_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    free(vrb_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(&env, 256, 256), 0, "arm cap");
    free(vrb_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"cap\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"b:varchar:16\"]}"));
    ASSERT_EQ_INT(vrb_insert(&env, "cap", "c", 0, 1100, 1), 0, "bulk insert");
    ASSERT_EQ_INT(vrb_int(&env, "{\"mode\":\"count\",\"dir\":\"default\","
                                "\"object\":\"cap\"}"), 1100, "all inserted");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-vacuum-rebuild-batch", test_vacuum_rebuild_batch_run)
TEST_REGISTER("test-bulk-cap-counts-once", test_bulk_cap_counts_once_run)
