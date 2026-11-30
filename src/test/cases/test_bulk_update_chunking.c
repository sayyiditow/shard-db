/* Slice 3: a criteria update larger than half the query buffer runs in several
 * engine chunks and still reports one aggregated, exact answer. That more than one
 * chunk really runs is proven by test-bulk-update-faults, whose mid-loop fault leaves
 * both finished and not-attempted records on the same 800-row data set. */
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

#define DO(req) do { free(resp); resp = NULL; tc_request(tc, req, &resp); } while (0)

static int test_bulk_update_chunking_run(void) {
    TestEnv env = {0};
    if (test_env_start_ex(&env, "1") != 0) return 1;      /* QUERY_BUFFER_MB=1 */
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"c\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"pad:varchar:2000\",\"tag:varchar:8\",\"n:int\"],\"indexes\":[\"tag\",\"n\"]}");
    static char big[1700];
    memset(big, 'x', sizeof(big) - 1);
    big[sizeof(big) - 1] = 0;
    enum { TOTAL = 800, BATCH = 10 };
    for (int base = 0; base < TOTAL; base += BATCH) {
        static char req[BATCH * 1800 + 256];
        size_t o = 0; tu_appendf(req, sizeof(req), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"c\",\"records\":{");
        for (int i = 0; i < BATCH; i++)
            tu_appendf(req, sizeof(req), &o, "%s\"k%04d\":{\"pad\":\"%s\",\"tag\":\"a\",\"n\":%d}",
                          i ? "," : "", base + i, big, base + i);
        tu_appendf(req, sizeof(req), &o, "}}");
        DO(req);
        ASSERT_CONTAINS(resp, "\"inserted\":10", "seed batch");
    }
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"c\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}],"
       "\"value\":{\"tag\":\"z\",\"n\":{\"$incr\":1000}}}");
    ASSERT_CONTAINS(resp, "{\"matched\":800,\"updated\":800,\"skipped\":0}", "one aggregated reply over all chunks");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"c\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"z\"}]}");
    ASSERT_TRUE(resp && atoi(resp) == 800, "every record updated (indexed count agrees)");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"c\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}]}");
    ASSERT_TRUE(resp && atoi(resp) == 0, "no stale index entries");
    DO("{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"c\",\"key\":\"k0799\"}");
    ASSERT_CONTAINS(resp, "\"n\":1799", "computed increment applied exactly once");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"c\",\"dry_run\":true,\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"z\"}],"
       "\"value\":{\"n\":1}}");
    ASSERT_CONTAINS(resp, "{\"dry_run\":true,\"matched\":800,\"would_update\":800,\"skipped\":0}", "dry run over chunks");
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-update-chunking", test_bulk_update_chunking_run)
