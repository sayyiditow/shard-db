/* src/test/cases/test_edit_field_single_reply.c
 *
 * Audit slice 5, T5 (ED-1): edit-field that needs a rebuild answered with TWO
 * JSON documents in one reply frame (`{"status":"rebuilt",...}` then
 * `{"status":"edited",...}`); the docs show one. A client parsing the whole
 * frame as one JSON value failed.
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

static int test_edit_field_single_reply(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"d\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"o\",\"splits\":8,"
                   "\"max_key\":16,\"fields\":[\"name:varchar:20\",\"age:int\"],\"indexes\":[\"name\"]}",
               &resp); free(resp); resp = NULL;
    for (int i = 0; i < 5; i++) {
        char q[256];
        snprintf(q, sizeof(q), "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"o\",\"key\":\"k%d\","
                               "\"value\":{\"name\":\"n%d\",\"age\":%d}}", i, i, i);
        tc_request(tc, q, &resp); free(resp); resp = NULL;
    }
    tc_request(tc, "{\"mode\":\"edit-field\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"name:varchar:40\"]}", &resp);
    ASSERT_NOT_NULL(resp, "edit-field reply");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"status\":\"edited\"", "reply carries the edited status");
        ASSERT_CONTAINS(resp, "\"rebuilt\":true", "edited reply says a rebuild ran");
        /* Exactly one JSON document: one '{' at depth 0, no second line. */
        int docs = 0, depth = 0;
        for (const char *p = resp; *p; p++) {
            if (*p == '{') { if (depth++ == 0) docs++; }
            else if (*p == '}') depth--;
        }
        ASSERT_EQ_INT(docs, 1, "reply frame holds exactly one JSON document");
        ASSERT_TRUE(strstr(resp, "\"status\":\"rebuilt\"") == NULL, "no inner rebuilt status");
    }
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-edit-field-single-reply", test_edit_field_single_reply)
