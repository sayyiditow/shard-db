/* T9 R-1: rebuild free-space preflight (docs/plans/2026-12-03-audit-slice4-
   maintenance-fixes.md). With the TEST_BUILD free-bytes seam at 1 byte a
   rebuild (vacuum compact) is refused before the transaction begins and the
   object is unchanged. */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char *sp_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int test_rebuild_space_preflight(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    free(sp_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    char *r = sp_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sp\",\"splits\":8,"
        "\"max_key\":16,\"fields\":[\"a:int\",\"b:varchar:16\"],\"indexes\":[\"a\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create object");
    free(r);
    for (int i = 0; i < 10; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"sp\",\"key\":\"k%d\","
            "\"value\":{\"a\":%d,\"b\":\"x\"}}", i, i);
        r = sp_req(&env, req);
        ASSERT_CONTAINS(r, "\"status\":\"inserted\"", "insert");
        free(r);
    }
    test_env_stop_keep(&env);

    char schema_before[PATH_MAX + 32], schema_path[PATH_MAX];
    snprintf(schema_path, sizeof(schema_path), "%s/schema.conf", root);
    char *sb = tu_read_file(schema_path);
    snprintf(schema_before, sizeof(schema_before), "%s", sb ? sb : "");
    free(sb);

    ASSERT_EQ_INT(tu_run_cmd("echo 'export REBUILD_TEST_FREE_BYTES=1' >> \"$(dirname '%s')/db.env\"",
                             root), 0, "arm free-bytes seam");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) { test_rm_rf(root); return 1; }

    r = sp_req(&env, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"sp\",\"compact\":true}");
    ASSERT_CONTAINS(r, "insufficient free space for rebuild: need about ",
                    "vacuum compact refused by the space preflight");
    ASSERT_CONTAINS(r, " bytes, 1 available", "reply names the available bytes");
    free(r);

    char *sa = tu_read_file(schema_path);
    ASSERT_TRUE(sa && strcmp(sa, schema_before) == 0, "schema.conf unchanged");
    free(sa);
    r = sp_req(&env, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"sp\"}");
    ASSERT_EQ_INT(r ? tu_parse_count(r) : -1, 10, "records unchanged");
    free(r);
    char p[PATH_MAX];
    struct stat st;
    snprintf(p, sizeof(p), "%s/default/sp/.rebuild_txn.active", root);
    ASSERT_TRUE(lstat(p, &st) != 0, "no .rebuild_txn.active");
    snprintf(p, sizeof(p), "%s/default/sp/.rebuild_txn.done", root);
    ASSERT_TRUE(lstat(p, &st) != 0, "no .rebuild_txn.done");
    snprintf(p, sizeof(p), "%s/default/sp/.rebuild_txn.preparing", root);
    ASSERT_TRUE(lstat(p, &st) != 0, "no .rebuild_txn.preparing");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-rebuild-space-preflight", test_rebuild_space_preflight)
