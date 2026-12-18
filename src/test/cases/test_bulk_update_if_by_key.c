/* bulk-update dict form: per-key `if_by_key` (the keyed counterpart of the
 * array form's per-record `if`). */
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
#define OBJ "\"dir\":\"default\",\"object\":\"ibk\""
#define EQ(f, v) "{\"field\":\"" f "\",\"op\":\"eq\",\"value\":\"" v "\"}"

static int test_bulk_update_if_by_key_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ibk\",\"splits\":8,\"max_key\":16,"
       "\"fields\":[\"n:int\",\"s:varchar:16\",\"if:int\"],\"indexes\":[\"n\"]}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{"
       "\"a\":{\"n\":1,\"s\":\"x\",\"if\":5},\"b\":{\"n\":2,\"s\":\"x\"},\"c\":{\"n\":3,\"s\":\"y\"},"
       "\"or\":{\"n\":4,\"s\":\"x\"}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":4", "seed");

    /* hit applies, miss skips, key without a condition is unconditional */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":10},\"b\":{\"n\":20},\"c\":{\"n\":30}},"
       "\"if_by_key\":{\"a\":[" EQ("n", "1") "],\"b\":[" EQ("n", "99") "]}}");
    ASSERT_CONTAINS(resp, "{\"matched\":3,\"updated\":2,\"skipped\":1}", "per-key hit/miss/unconditional");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"a\"}");
    ASSERT_CONTAINS(resp, "\"n\":10", "a updated");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"b\"}");
    ASSERT_CONTAINS(resp, "\"n\":2", "b unchanged on CAS miss");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"c\"}");
    ASSERT_CONTAINS(resp, "\"n\":30", "c updated unconditionally");
    DO("{\"mode\":\"count\"," OBJ ",\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":2}]}");
    ASSERT_TRUE(resp && resp[0] == '1', "index still holds b's old value");

    /* record keys that look like criteria words and a field named `if` stay ordinary */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"or\":{\"n\":40},\"a\":{\"if\":6}},"
       "\"if_by_key\":{\"or\":[" EQ("n", "4") "]}}");
    ASSERT_CONTAINS(resp, "{\"matched\":2,\"updated\":2,\"skipped\":0}", "key named or / field named if");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"a\"}");
    ASSERT_CONTAINS(resp, "\"if\":6", "field named if patched");

    /* top-level if ANDs with the per-key one */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"s\":\"p\"},\"b\":{\"s\":\"p\"}},"
       "\"if\":[" EQ("s", "x") "],\"if_by_key\":{\"a\":[" EQ("n", "10") "],\"b\":[" EQ("n", "2") "]}}");
    ASSERT_CONTAINS(resp, "\"updated\":2", "global and per-key both hold");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"s\":\"q\"},\"b\":{\"s\":\"q\"}},"
       "\"if\":[" EQ("s", "p") "],\"if_by_key\":{\"a\":[" EQ("n", "999") "]}}");
    ASSERT_CONTAINS(resp, "{\"matched\":2,\"updated\":1,\"skipped\":1}", "per-key miss under a holding global if");

    /* dry run honours it and writes nothing */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":true,\"records\":{\"a\":{\"s\":\"z\"},\"b\":{\"s\":\"z\"}},"
       "\"if_by_key\":{\"a\":[" EQ("n", "999") "]}}");
    ASSERT_CONTAINS(resp, "\"dry_run\":true,\"matched\":2,\"would_update\":1,\"skipped\":1", "dry run counts");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"b\"}");
    ASSERT_CONTAINS(resp, "\"s\":\"q\"", "dry run wrote nothing");

    /* invalid per-key condition rejects only that record */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":11},\"b\":{\"n\":21}},"
       "\"if_by_key\":{\"a\":[{\"field\":\"nope\",\"op\":\"eq\",\"value\":\"1\"}]}}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "other record proceeds");
    ASSERT_CONTAINS(resp, "invalid if condition", "invalid condition reported");
    ASSERT_CONTAINS(resp, "\"key\":\"a\"", "error names the key");

    /* "if":[] is a vacuous pass */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"c\":{\"n\":31}},\"if_by_key\":{\"c\":[]}}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "empty condition passes");

    /* request-level errors, nothing written */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":{\"zzz\":[" EQ("n", "1") "]}}");
    ASSERT_CONTAINS(resp, "if_by_key key not in records: zzz", "unknown key rejected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":[" EQ("n", "1") "]}");
    ASSERT_CONTAINS(resp, "if_by_key must be an object", "non-object rejected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":{\"a\":[" EQ("n", "1") "],\"a\":[]}}");
    ASSERT_CONTAINS(resp, "duplicate key in if_by_key", "duplicate key rejected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":[{\"key\":\"a\",\"value\":{\"n\":50}}],\"if_by_key\":{\"a\":[]}}");
    ASSERT_CONTAINS(resp, "if_by_key requires the dict form of records", "array form rejected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],\"value\":{\"s\":\"w\"},"
       "\"if_by_key\":{\"a\":[]}}");
    ASSERT_CONTAINS(resp, "unexpected member 'if_by_key'", "criteria form rejects if_by_key");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"nokey\"],\"if_by_key\":{}}");
    ASSERT_CONTAINS(resp, "unexpected member 'if_by_key'", "bulk-delete rejects if_by_key");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"a\"}");
    ASSERT_CONTAINS(resp, "\"n\":10", "rejected requests wrote nothing");

    /* malformed map text is a request error, never read past the end */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":{\"a\":[] \"b\":[]}}");
    ASSERT_CONTAINS(resp, "if_by_key is not valid JSON", "missing comma rejected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":{\"a\"");
    ASSERT_TRUE(resp == NULL || strstr(resp, "\"updated\":1") == NULL, "truncated request never applies");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"a\"}");
    ASSERT_CONTAINS(resp, "\"n\":10", "malformed requests wrote nothing");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":null}");
    ASSERT_CONTAINS(resp, "if_by_key must be an object", "null rejected");

    /* decoded-key equivalence: escapings of one key collide, and match the record key */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},"
       "\"if_by_key\":{\"\\u0061\":[],\"a\":[]}}");
    ASSERT_CONTAINS(resp, "duplicate key in if_by_key", "escaped duplicate detected");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},"
       "\"if_by_key\":{\"\\u0061\":[" EQ("n", "999") "]}}");
    ASSERT_CONTAINS(resp, "{\"matched\":1,\"updated\":0,\"skipped\":1}", "escaped key matches record key");

    /* a record that is not an object, keyed in if_by_key, is a row error and counts as present */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":5},\"if_by_key\":{\"a\":[]}}");
    ASSERT_TRUE(resp && !strstr(resp, "not in records"), "non-object record still marks its key present");

    /* a long unknown key is reported with a prefix, not an empty name */
    {
        char longreq[1600], big[701];
        memset(big, 'k', 700); big[700] = 0;
        snprintf(longreq, sizeof longreq,
                 "{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"a\":{\"n\":50}},\"if_by_key\":{\"%s\":[]}}", big);
        DO(longreq);
        ASSERT_CONTAINS(resp, "if_by_key key not in records: kkkk", "long key shown as a prefix");
    }

    /* without if_by_key the dict form behaves as before */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"b\":{\"n\":22}}}");
    ASSERT_CONTAINS(resp, "{\"matched\":1,\"updated\":1,\"skipped\":0}", "dict form unchanged");

    free(resp); tc_close(tc); test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-update-if-by-key", test_bulk_update_if_by_key_run)
