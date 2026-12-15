/* src/test/cases/test_token_value_validation.c
 * Slice-7 MM-2 (docs/plans/2026-12-15-audit-slice7-fixes.md Task 4):
 * add-token refuses values tokens.conf cannot round-trip (they used to answer
 * token_added and silently die at the next restart).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static char *add_token(TestClient *tc, const char *json_token_literal) {
    char req[600];
    snprintf(req, sizeof(req),
        "{\"mode\":\"add-token\",\"token\":%s,\"perm\":\"rw\"}", json_token_literal);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    return resp;
}

static int count_substr(const char *h, const char *needle) {
    int n = 0;
    for (const char *p = h; h && (p = strstr(p, needle)); p += strlen(needle)) n++;
    return n;
}

static int test_token_value_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char tok_path[300];
    snprintf(tok_path, sizeof(tok_path), "%s/tokens.conf", env.db_root);
    char *before = tu_read_file(tok_path);

    static const char *bad[] = {
        "\"#hash\"", "\"ab:cd\"", "\"ef:gh:r\"", "\" lead\"", "\"trail \"",
        "\"a\tb\"", "\"\"", "\"x:\"",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        char desc[100];
        char *resp = add_token(tc, bad[i]);
        snprintf(desc, sizeof(desc), "add-token %s refused", bad[i]);
        ASSERT_CONTAINS(resp, "invalid token value", desc);
        free(resp);
    }
    {
        char big[300];
        char lit[320];
        memset(big, 'z', 256); big[256] = '\0';
        snprintf(lit, sizeof(lit), "\"%s\"", big);
        char *resp = add_token(tc, lit);
        ASSERT_CONTAINS(resp, "invalid token value", "256-byte token refused");
        free(resp);
    }
    {
        char *after = tu_read_file(tok_path);
        int same = (!before && !after) || (before && after && strcmp(before, after) == 0);
        ASSERT_TRUE(same, "refused values never reached tokens.conf");
        free(after);
    }

    /* Accepted values. */
    char big255[256], lit255[270];
    memset(big255, 'y', 255); big255[255] = '\0';
    snprintf(lit255, sizeof(lit255), "\"%s\"", big255);
    char *resp = add_token(tc, lit255);
    ASSERT_CONTAINS(resp, "token_added", "255-byte token accepted");
    free(resp);
    resp = add_token(tc, "\"tok-1\"");
    ASSERT_CONTAINS(resp, "token_added", "tok-1 accepted");
    free(resp);
    resp = add_token(tc, "\"a#b\"");
    ASSERT_CONTAINS(resp, "token_added", "embedded '#' accepted");
    free(resp);

    /* Round trip: exactly the accepted tokens are on disk and reload. */
    char *conf = tu_read_file(tok_path);
    ASSERT_TRUE(conf && strstr(conf, "tok-1:rw") && strstr(conf, "a#b:rw") && strstr(conf, big255),
                "accepted tokens are in tokens.conf");
    free(conf);
    tc_close(tc);
    test_env_stop_keep(&env);
    ASSERT_TRUE(test_env_start_at(&env, env.db_root, env.port) == 0, "restart");
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect");
    if (tc) {
        resp = NULL;
        tc_request(tc, "{\"mode\":\"list-tokens\"}", &resp);
        ASSERT_TRUE(resp && count_substr(resp, "\"scope\"") == 3,
                    "all three accepted tokens reload after restart");
        free(resp);
        tc_close(tc);
    }
    free(before);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-token-value-validation", test_token_value_validation_run)
