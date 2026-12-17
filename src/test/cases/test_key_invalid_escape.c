/* src/test/cases/test_key_invalid_escape.c
 * Slice 2: keys that cannot be decoded (bad escape, lone surrogate, NUL, control
 * byte) are `invalid key` on every JSON path; on an auto-key object they never
 * become "key omitted". */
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
#define OBJ "\"dir\":\"default\",\"object\":\"kv\""

static int test_key_invalid_escape_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;

    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"kv\","
       "\"splits\":8,\"max_key\":32,\"fields\":[\"a:int\"]}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\","
       "\"splits\":8,\"max_key\":16,\"auto_key\":\"uuid\",\"fields\":[\"a:int\"]}");
    DO("{\"mode\":\"insert\"," OBJ ",\"key\":\"ok\",\"value\":{\"a\":1}}");

    static const char *bad[] = { "x\\u0000y", "x\\ud800y", "x\\u0001y", "x\\qy", NULL };
    static const char *modes[] = { "insert", "get", "exists", "update", "delete", NULL };
    for (int b = 0; bad[b]; b++) {
        for (int m = 0; modes[m]; m++) {
            char req[256];
            snprintf(req, sizeof(req),
                "{\"mode\":\"%s\"," OBJ ",\"key\":\"%s\",\"value\":{\"a\":2}}", modes[m], bad[b]);
            DO(req);
            char what[96]; snprintf(what, sizeof(what), "%s with %s -> invalid key", modes[m], bad[b]);
            ASSERT_CONTAINS(resp, "{\"error\":\"invalid key\"}", what);
        }
    }
    /* get-multi / exists-multi with an undecodable element. */
    DO("{\"mode\":\"get\"," OBJ ",\"keys\":[\"ok\",\"x\\u0001y\"]}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key at index 1: invalid key\"}",
                    "get-multi rejects an invalid element");
    DO("{\"mode\":\"exists\"," OBJ ",\"keys\":[\"x\\ud800y\"]}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key at index 0: invalid key\"}",
                    "exists-multi rejects an invalid element");

    /* Auto-key object: a bad key is an error, not a generated key. */
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ak\",\"key\":\"x\\u0001y\",\"value\":{\"a\":1}}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key\"}", "auto-key insert with a bad key errors");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ak\"}");
    ASSERT_TRUE(resp && atoi(resp) == 0 && resp[0] == '0', "no record was generated for the bad key");

    /* Bulk JSON: a control-byte key is a row error; others still insert. */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"g1\":{\"a\":1},\"b\\u0001\":{\"a\":2},\"g2\":{\"a\":3}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":2", "bulk inserts the good rows");
    ASSERT_CONTAINS(resp, "\"errors\":1", "bulk counts the control-byte key as one row error");
    /* Bulk JSON on an auto-key object: no generated key for the bad one. */
    /* A present key that is not a string, or is empty, is invalid too (never "omitted"). */
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\","
       "\"records\":[{\"key\":null,\"value\":{\"a\":1}},{\"key\":123,\"value\":{\"a\":1}},"
       "{\"key\":\"\",\"value\":{\"a\":1}}]}");
    ASSERT_CONTAINS(resp, "\"inserted\":0", "non-string and empty keys generate nothing");
    ASSERT_CONTAINS(resp, "\"error\":\"invalid key\"", "non-string and empty keys are invalid");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ak\"}");
    ASSERT_TRUE(resp && resp[0] == '0', "still no record on the auto-key object");
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\","
       "\"records\":[{\"key\":\"x\\u0001y\",\"value\":{\"a\":1}},{\"value\":{\"a\":2}}]}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "auto-key bulk: only the keyless row is generated");
    ASSERT_CONTAINS(resp, "\"errors\":1", "auto-key bulk: the invalid key is a row error");
    /* Rejected rows never cause a whole-request duplicate failure. */
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"|\",\"data\":\"d\\u0001|1\\nd\\u0001|2\\ndg|3\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "valid delimited row inserts");
    ASSERT_CONTAINS(resp, "\"errors\":2", "two identical invalid delimited keys are two row errors");
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\","
       "\"records\":[{\"key\":\"not-a-uuid\",\"value\":{\"a\":1}},{\"key\":\"not-a-uuid\",\"value\":{\"a\":2}},{\"value\":{\"a\":3}}]}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "only the keyless row is generated");
    ASSERT_CONTAINS(resp, "\"error\":\"invalid key\",\"keys\":[\"not-a-uuid\",\"not-a-uuid\"]", "unparseable auto-key is a row error, duplicates included");
    /* A truncated escape fails the whole bulk request (invalid JSON text). */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"t\\u00\":{\"a\":1}}}");
    ASSERT_TRUE(resp && strstr(resp, "\"error\""), "truncated escape fails the request");
    /* bulk-delete JSON list. */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"x\\u0000y\"]}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key\"}", "bulk-delete rejects an invalid key");

    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-key-invalid-escape", test_key_invalid_escape_run)
