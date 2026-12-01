/* explain: when the cardinality walk of a seed leaf fails, the leaf's
 * estimated_rows is the table-row bound, never a partial count from the
 * aborted walk (a partial count under-estimates and would pick a worse plan). */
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

#define N_ROWS 100
#define EXPLAIN_REQ \
    "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ex\"," \
    "\"criteria\":[{\"field\":\"score\",\"op\":\"eq\",\"value\":\"5\"}]," \
    "\"explain\":true}"

static long est_rows(const char *resp) {
    const char *p = resp ? strstr(resp, "\"role\":\"seed\",\"estimated_rows\":") : NULL;
    return p ? atol(p + strlen("\"role\":\"seed\",\"estimated_rows\":")) : -1;
}

static int test_explain_walk_error_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ex\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"score:int\"],\"indexes\":[\"score\"]}", &resp);
    free(resp); resp = NULL;
    for (int i = 0; i < N_ROWS; i++) {
        char buf[200];
        snprintf(buf, sizeof(buf),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ex\",\"key\":\"k%03d\","
            "\"value\":{\"score\":%d}}", i, i % 20);
        tc_request(tc, buf, &resp); free(resp); resp = NULL;
    }
    /* Baseline: a healthy walk reports the real (here: 5, the row count) estimate. */
    tc_request(tc, EXPLAIN_REQ, &resp);
    long healthy = est_rows(resp);
    ASSERT_TRUE(healthy >= 0, "healthy explain reports an estimate");
    free(resp); resp = NULL;

    /* Fail one index shard's open inside the estimate walk. Different skip
       counts reach the explain's own estimate wherever the planner's earlier
       estimate walks fall; whichever open fails, no explain may print a
       partial count: every reported estimate is the real count or the table
       bound (100). */
    int saw_table_bound = 0;
    for (int skip = 0; skip < 6; skip++) {
        for (int shard = 0; shard < 2; shard++) {
            ASSERT_EQ_INT(test_env_ctl_set_bt_range_open_fail_nth(&env, shard, skip), 0, "arm open fault");
            tc_request(tc, EXPLAIN_REQ, &resp);
            test_env_ctl_set_bt_range_open_fail(&env, -1);
            long est = est_rows(resp);
            ASSERT_TRUE(est == healthy || est == N_ROWS,
                        "walk failure never prints a partial estimate");
            if (est == N_ROWS && healthy != N_ROWS) saw_table_bound = 1;
            free(resp); resp = NULL;
        }
    }
    ASSERT_TRUE(saw_table_bound, "an injected walk failure surfaced the table-row bound");
    ASSERT_EQ_INT((int)healthy, 5, "healthy estimate is the exact match count");
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-explain-walk-error", test_explain_walk_error_run)
