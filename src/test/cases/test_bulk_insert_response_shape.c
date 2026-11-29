/* Slice 2: `updated` counter and null placeholders in the auto-key `keys` array. */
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
#define OBJ "\"dir\":\"default\",\"object\":\"t\""
#define START() \
    TestEnv env = {0}; \
    if (test_env_start(&env) != 0) return 1; \
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 }; \
    TestClient *tc = tc_connect(&cfg); \
    ASSERT_NOT_NULL(tc, "connect"); \
    if (!tc) { test_env_stop(&env); return 1; } \
    char *resp = NULL; \
    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
#define END() free(resp); tc_close(tc); test_env_stop(&env); return t_ctx->failed > 0 ? 1 : 0;

static int run(void) {
    START()
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,\"fields\":[\"a:int\"]}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\",\"splits\":8,\"max_key\":16,\"auto_key\":\"uuid\",\"fields\":[\"a:int\"]}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"o1\":{\"a\":1},\"o2\":{\"a\":2}}}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"o1\":{\"a\":3},\"o2\":{\"a\":4},\"o3\":{\"a\":5}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":1,\"updated\":2", "overwrites are counted in `updated`");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"o4\":{\"a\":5}}}");
    ASSERT_TRUE(resp && !strstr(resp, "\"updated\""), "no updated member when nothing was overwritten");
    /* auto-key: dropped records leave null at their input position */
    const char *cases[3][2] = {
        {"[{\"value\":5},{\"value\":{\"a\":1}},{\"value\":{\"a\":2}}]", "\"keys\":[null,\""},
        {"[{\"value\":{\"a\":1}},{\"value\":5},{\"value\":{\"a\":2}}]", ",null,\""},
        {"[{\"value\":{\"a\":1}},{\"value\":{\"a\":2}},{\"value\":5}]", ",null]"},
    };
    for (int i = 0; i < 3; i++) {
        char req[512];
        snprintf(req, sizeof(req), "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\",\"records\":%s}", cases[i][0]);
        DO(req);
        ASSERT_CONTAINS(resp, "\"inserted\":2", "two good records inserted");
        ASSERT_CONTAINS(resp, cases[i][1], "null marks the dropped position");
    }
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\",\"records\":[{\"value\":5},{\"value\":6}]}");
    ASSERT_CONTAINS(resp, "\"keys\":[null,null]", "all-dropped batch keeps one null per record");
    END()
}
TEST_REGISTER("test-bulk-insert-response-shape", run)
