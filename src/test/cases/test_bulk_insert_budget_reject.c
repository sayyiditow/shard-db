/* src/test/cases/test_bulk_insert_budget_reject.c
 * Slice 2: when a request nearly fills QUERY_BUFFER_MB, the bookkeeping for rows rejected before
 * the engine (dropped ordinals, error-group key copies) can itself hit the budget. That must fail
 * cleanly (a JSON reply, daemon alive, no double free under ASan), never crash. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "bappend.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int run(void) {
    TestEnv env = {0};
    if (test_env_start_ex(&env, "1") != 0) return 1;   /* QUERY_BUFFER_MB=1 */
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,"
                   "\"fields\":[\"a:int\"]}", &resp); free(resp); resp = NULL;
    size_t cap = 700 * 1024;
    char *req = malloc(cap + 256);
    ASSERT_NOT_NULL(req, "alloc");
    /* Sweep request sizes across the budget boundary; every record is rejected before the engine
       (value is not an object) so only the bookkeeping allocations run. */
    for (size_t target = 150 * 1024; target <= 560 * 1024; target += 22 * 1024) {
        size_t off = (size_t)snprintf(req, cap, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"t\",\"records\":[");
        int i = 0;
        while (off + 40 < target) {
            off = tappendf(req, cap + 200, off, "%s{\"key\":\"k%d\",\"value\":5}", i ? "," : "", i);
            i++;
        }
        snprintf(req + off, cap + 200 - off, "]}");
        free(resp); resp = NULL;
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strchr(resp, '{') != NULL && strstr(resp, "\"error\"") != NULL,
                    "near-budget all-rejected request gets a JSON error reply");
    }
    free(req);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"t\"}", &resp);
    ASSERT_TRUE(resp && atoi(resp) == 0, "daemon alive and nothing inserted");
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-insert-budget-reject", run)
