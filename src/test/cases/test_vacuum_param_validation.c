/* Audit slice 4, T1 (V-1, V-2, V-4, X-1, RS-1): request validation for the
 * maintenance modes.
 *
 *  - vacuum: `splits` must be a bare JSON integer or a quoted digit string
 *    >= 1 (absent/null = no reshard); `compact` must be true/false (bare or
 *    quoted). Malformed values used to run the light vacuum (or, for 16.5, a
 *    reshard to 16) silently.
 *  - invalid-splits text lists 8.
 *  - reindex of a missing object answers an error, not success.
 *  - restore validates `dir` like every other mode.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *req(TestClient *tc, const char *json) {
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) {
        free(resp);
        return NULL;
    }
    return resp;
}

/* splits column of `default:<object>:` in schema.conf, or -1. */
static int schema_splits(const char *db_root, const char *object) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/schema.conf", db_root);
    FILE *f = fopen(path, "r");
    if (!f) return -1;
    char prefix[256];
    snprintf(prefix, sizeof(prefix), "default:%s:", object);
    char line[1024];
    int splits = -1;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, prefix, strlen(prefix)) == 0) {
            splits = atoi(line + strlen(prefix));
            break;
        }
    }
    fclose(f);
    return splits;
}

static void expect_error(TestClient *tc, const char *json, const char *needle,
                         const char *desc) {
    char *resp = req(tc, json);
    ASSERT_NOT_NULL(resp, desc);
    if (resp) {
        ASSERT_CONTAINS(resp, "\"error\"", desc);
        ASSERT_CONTAINS(resp, needle, desc);
    }
    free(resp);
}

static int test_vacuum_param_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(resp);
    resp = req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\","
                   "\"object\":\"vp\",\"splits\":8,\"max_key\":16,"
                   "\"fields\":[\"v:int\"],\"indexes\":[\"v\"]}");
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create vp");
    free(resp);
    for (int i = 0; i < 20; i++) {
        char q[256];
        snprintf(q, sizeof(q),
                 "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"vp\","
                 "\"key\":\"k%d\",\"value\":{\"v\":%d}}", i, i);
        resp = req(tc, q);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "insert record");
        free(resp);
    }

    /* Malformed splits: error, nothing resharded. */
    static const char *bad_splits[] = {
        "\"abc\"", "0", "-16", "16.5", "true", "\"\"", "\"16x\"", "\"-8\"",
        "1e3", "99999999999"
    };
    for (size_t i = 0; i < sizeof(bad_splits) / sizeof(bad_splits[0]); i++) {
        char q[256], d[128];
        snprintf(q, sizeof(q),
                 "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                 "\"splits\":%s}", bad_splits[i]);
        snprintf(d, sizeof(d), "vacuum splits=%s rejected", bad_splits[i]);
        expect_error(tc, q, "splits must be a positive integer", d);
        ASSERT_EQ_INT(schema_splits(env.db_root, "vp"), 8,
                      "schema.conf splits unchanged after malformed splits");
    }

    /* Malformed compact. */
    static const char *bad_compact[] = { "1", "\"yes\"", "0", "\"TRUE\"" };
    for (size_t i = 0; i < sizeof(bad_compact) / sizeof(bad_compact[0]); i++) {
        char q[256], d[128];
        snprintf(q, sizeof(q),
                 "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                 "\"compact\":%s}", bad_compact[i]);
        snprintf(d, sizeof(d), "vacuum compact=%s rejected", bad_compact[i]);
        expect_error(tc, q, "compact must be true or false", d);
    }

    /* Valid integer that is not an allowed split count: text lists 8. */
    expect_error(tc,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\",\"splits\":12}",
        "{4, 8,", "splits=12 error lists 4..");
    expect_error(tc,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\",\"splits\":7}",
        "{4, 8,", "splits=7 error lists 4..");
    ASSERT_EQ_INT(schema_splits(env.db_root, "vp"), 8,
                  "schema.conf splits unchanged after invalid splits");

    /* create-object uses the same text. */
    expect_error(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"vp2\","
        "\"splits\":12,\"max_key\":16,\"fields\":[\"v:int\"]}",
        "{4, 8,", "create-object splits=12 error lists 4..");

    /* Valid forms keep working. */
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\"}");
    ASSERT_CONTAINS(resp, "\"status\":\"vacuumed\"", "plain vacuum");
    free(resp);
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                   "\"splits\":null,\"compact\":false}");
    ASSERT_CONTAINS(resp, "\"status\":\"vacuumed\"", "null splits + compact false");
    free(resp);
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                   "\"compact\":true}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "compact:true succeeds");
    free(resp);
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                   "\"compact\":\"true\"}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "compact:\"true\" succeeds");
    free(resp);
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                   "\"splits\":16}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "splits:16 reshard succeeds");
    free(resp);
    ASSERT_EQ_INT(schema_splits(env.db_root, "vp"), 16, "reshard to 16 applied");
    resp = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vp\","
                   "\"splits\":\"32\"}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "splits:\"32\" reshard succeeds");
    free(resp);
    ASSERT_EQ_INT(schema_splits(env.db_root, "vp"), 32, "reshard to 32 applied");
    resp = req(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"vp\"}");
    ASSERT_TRUE(resp && strncmp(resp, "20", 2) == 0, "records kept: count 20");
    free(resp);

    /* reindex: missing object is an error; a dir filter must be known. */
    expect_error(tc, "{\"mode\":\"reindex\",\"object\":\"nosuch\"}",
                 "not found", "reindex missing object");
    expect_error(tc, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"nosuch\"}",
                 "not found", "reindex missing object with dir");
    expect_error(tc, "{\"mode\":\"reindex\",\"dir\":\"ghostdir\"}",
                 "Unknown dir: ghostdir", "reindex unknown dir");
    resp = req(tc, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"vp\"}");
    ASSERT_CONTAINS(resp, "\"status\":\"reindexed\"", "reindex existing object");
    free(resp);

    /* restore: dir validated up front. */
    expect_error(tc,
        "{\"mode\":\"restore\",\"dir\":\"ghost\",\"object\":\"vp\",\"from\":\"x\"}",
        "Unknown dir: ghost", "restore unknown dir");
    expect_error(tc,
        "{\"mode\":\"restore\",\"dir\":\"../outside\",\"object\":\"vp\",\"from\":\"x\"}",
        "Unknown dir", "restore traversal dir");

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-vacuum-param-validation", test_vacuum_param_validation_run)

/* reindex with no filters over a DB whose only object was dropped
   (schema.conf exists, zero objects) keeps answering success. */
static int test_reindex_empty_db_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(resp);
    resp = req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\","
                   "\"object\":\"gone\",\"splits\":8,\"max_key\":16,"
                   "\"fields\":[\"v:int\"]}");
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create gone");
    free(resp);
    resp = req(tc, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"gone\"}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "drop gone");
    free(resp);
    resp = req(tc, "{\"mode\":\"reindex\"}");
    ASSERT_CONTAINS(resp, "\"status\":\"reindexed\"", "no-filter reindex on empty DB");
    free(resp);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-reindex-empty-db", test_reindex_empty_db_run)
