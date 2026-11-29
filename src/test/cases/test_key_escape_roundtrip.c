/* src/test/cases/test_key_escape_roundtrip.c
 * Slice 2 (AUD-P3-13): keys are JSON-decoded in every mode, so one key has one
 * spelling. Keys with a quote, a backslash and a surrogate pair round-trip
 * through single writes, bulk-insert, get/exists/update/delete, get-multi,
 * bulk-delete, find excludedKeys (array and string form) and output once-escaped. */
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

static int test_key_escape_roundtrip_run(void) {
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

    /* 1. single insert of a key with a quote: status line echoes it once-escaped. */
    DO("{\"mode\":\"insert\"," OBJ ",\"key\":\"q\\\"1\",\"value\":{\"a\":1}}");
    ASSERT_CONTAINS(resp, "\"status\":\"inserted\",\"key\":\"q\\\"1\"", "insert echoes escaped key");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"q\\\"1\"}");
    ASSERT_CONTAINS(resp, "\"a\":1", "get by decoded key");
    DO("{\"mode\":\"exists\"," OBJ ",\"key\":\"q\\\"1\"}");
    ASSERT_CONTAINS(resp, "true", "exists by decoded key");
    DO("{\"mode\":\"update\"," OBJ ",\"key\":\"q\\\"1\",\"value\":{\"a\":2}}");
    ASSERT_CONTAINS(resp, "\"status\":\"updated\",\"key\":\"q\\\"1\"", "update echoes escaped key");

    /* 2. bulk-insert keys are the same bytes single modes address. */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"a\\\\b\":{\"a\":3},\"p\\\"2\":{\"a\":4}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":2", "bulk inserted two keys");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"a\\\\b\"}");
    ASSERT_CONTAINS(resp, "\"a\":3", "single get finds the bulk-inserted backslash key");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"p\\\"2\"}");
    ASSERT_CONTAINS(resp, "\"a\":4", "single get finds the bulk-inserted quote key");

    /* 3. surrogate pair and the raw UTF-8 spelling are one key. */
    DO("{\"mode\":\"insert\"," OBJ ",\"key\":\"\\ud83d\\ude00\",\"value\":{\"a\":5}}");
    ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "insert surrogate-pair key");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"\xF0\x9F\x98\x80\"}");
    ASSERT_CONTAINS(resp, "\"a\":5", "raw emoji spelling addresses the same key");

    /* 4. keys list escapes exactly once. */
    DO("{\"mode\":\"keys\"," OBJ "}");
    ASSERT_CONTAINS(resp, "\"q\\\"1\"", "keys: quote key escaped once");
    ASSERT_CONTAINS(resp, "\"a\\\\b\"", "keys: backslash key escaped once");

    /* 5. get-multi decodes the same way. */
    DO("{\"mode\":\"get\"," OBJ ",\"keys\":[\"q\\\"1\",\"a\\\\b\"]}");
    ASSERT_CONTAINS(resp, "\"a\":2", "get-multi finds the quote key");
    ASSERT_CONTAINS(resp, "\"a\":3", "get-multi finds the backslash key");

    /* 6. excludedKeys: array form and string form decode before comparing. */
    DO("{\"mode\":\"find\"," OBJ ",\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
       "\"excludedKeys\":[\"q\\\"1\",\"a\\\\b\"]}");
    ASSERT_TRUE(resp && !strstr(resp, "\"q\\\"1\"") && !strstr(resp, "a\\\\b"),
                "array-form excludedKeys excludes decoded keys");
    ASSERT_CONTAINS(resp, "p\\\"2", "non-excluded key still returned");
    DO("{\"mode\":\"find\"," OBJ ",\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
       "\"excludedKeys\":\"q\\\"1,a\\\\b\"}");
    ASSERT_TRUE(resp && !strstr(resp, "\"q\\\"1\"") && !strstr(resp, "a\\\\b"),
                "string-form excludedKeys excludes decoded keys");
    DO("{\"mode\":\"find\"," OBJ ",\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
       "\"excludedKeys\":[\"bad\\ud800\"]}");
    ASSERT_CONTAINS(resp, "\"error\":\"invalid key\"", "undecodable excludedKeys element is rejected");

    /* 7. bulk-delete JSON key list decodes. */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"a\\\\b\"]}");
    DO("{\"mode\":\"exists\"," OBJ ",\"key\":\"a\\\\b\"}");
    ASSERT_CONTAINS(resp, "false", "bulk-delete removed the backslash key");

    /* 8. delete by decoded spelling. */
    DO("{\"mode\":\"delete\"," OBJ ",\"key\":\"q\\\"1\"}");
    ASSERT_CONTAINS(resp, "\"status\":\"deleted\",\"key\":\"q\\\"1\"", "delete echoes escaped key");

    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-key-escape-roundtrip", test_key_escape_roundtrip_run)
