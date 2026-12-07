/* src/test/cases/test_restore_tokens_opt_in.c
 * RS-2 (audit slice 4, T5): restore merges the backup's object tokens into
 * the token store only when the request carries restore_tokens:true. A
 * plain restore must not bring a revoked token back.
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

/* list-tokens shows a 4+4 fingerprint, never the full token. */
#define RTO_TOKEN "optn-restore-tok-zq9x"
#define RTO_FP    "optn...zq9x"

static char *rto_req(TestClient *tc, const char *json) {
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) { free(r); return NULL; }
    return r;
}

static int rto_backup(TestClient *tc, char *ts, size_t cap) {
    char *resp = rto_req(tc, "{\"mode\":\"backup\",\"dir\":\"default\",\"object\":\"tko\"}");
    int ok = 0;
    const char *p = resp ? strstr(resp, "\"path\":\"") : NULL;
    if (p) {
        p += 8;
        const char *q = strchr(p, '"');
        if (q) {
            const char *slash = p;
            for (const char *s = p; s < q; s++) if (*s == '/') slash = s + 1;
            snprintf(ts, cap, "%.*s", (int)(q - slash), slash);
            ok = 1;
        }
    }
    free(resp);
    return ok ? 0 : -1;
}

static int test_restore_tokens_opt_in_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r;

    free(rto_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    r = rto_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"tko\","
                    "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"]}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create tko");
    free(r);
    free(rto_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"tko\","
                     "\"key\":\"k1\",\"value\":{\"name\":\"a\"}}"));
    r = rto_req(tc, "{\"mode\":\"add-token\",\"dir\":\"default\",\"object\":\"tko\","
                    "\"token\":\"" RTO_TOKEN "\",\"perm\":\"rw\"}");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "add object token");
    free(r);
    r = rto_req(tc, "{\"mode\":\"list-tokens\"}");
    ASSERT_CONTAINS(r, RTO_FP, "token listed before backup (non-vacuity)");
    free(r);

    char ts[128];
    ASSERT_EQ_INT(rto_backup(tc, ts, sizeof(ts)), 0, "backup tko");

    r = rto_req(tc, "{\"mode\":\"remove-token\",\"token\":\"" RTO_TOKEN "\"}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "revoke the object token");
    free(r);
    r = rto_req(tc, "{\"mode\":\"list-tokens\"}");
    ASSERT_TRUE(r && !strstr(r, RTO_FP), "token gone after revoke");
    free(r);

    char q[512];
    snprintf(q, sizeof(q), "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"tko\","
                           "\"from\":\"%s\",\"force\":true}", ts);
    r = rto_req(tc, q);
    ASSERT_CONTAINS(r, "\"status\":\"restored\"", "restore without restore_tokens");
    free(r);
    r = rto_req(tc, "{\"mode\":\"list-tokens\"}");
    ASSERT_TRUE(r && !strstr(r, RTO_FP), "plain restore does not bring the revoked token back");
    free(r);

    snprintf(q, sizeof(q), "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"tko\","
                           "\"from\":\"%s\",\"force\":true,\"restore_tokens\":true}", ts);
    r = rto_req(tc, q);
    ASSERT_CONTAINS(r, "\"status\":\"restored\"", "restore with restore_tokens:true");
    free(r);
    r = rto_req(tc, "{\"mode\":\"list-tokens\"}");
    ASSERT_CONTAINS(r, RTO_FP, "restore_tokens:true merges the backup's token");
    free(r);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-restore-tokens-opt-in", test_restore_tokens_opt_in_run)
