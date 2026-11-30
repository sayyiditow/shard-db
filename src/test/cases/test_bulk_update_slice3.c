/* Slice 3: bulk-update / bulk-update-delimited request shape, row errors, dry run
 * and inline delimited decoding. */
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

static void seed(TestClient *tc, char **respp) {
    char *resp = *respp;
    DO("{\"mode\":\"truncate\"," OBJ "}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"k1\":{\"name\":\"a\",\"age\":1,\"req\":\"r\"},"
       "\"k2\":{\"name\":\"b\",\"age\":2,\"req\":\"r\"},\"k3\":{\"name\":\"c\",\"age\":3,\"req\":\"r\"}}}");
    *respp = resp;
}
#define GET_HAS(key, text, msg) do { DO("{\"mode\":\"get\"," OBJ ",\"key\":\"" key "\"}"); \
    ASSERT_CONTAINS(resp, text, msg); } while (0)

static int test_bulk_update_slice3_run(void) {
    START()
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"name:varchar:8\",\"age:int:default=7\",\"req:varchar:8:not_null\"],\"indexes\":[\"age\"]}");
    seed(tc, &resp);

    /* request shape */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"age\":9}},\"limit\":3}");
    ASSERT_CONTAINS(resp, "unexpected member 'limit'", "limit without criteria");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"age\":9}},\"value\":{\"age\":1}}");
    ASSERT_CONTAINS(resp, "unexpected member 'value'", "stray value");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"age\":9}},\"file\":\"/tmp/x\"}");
    ASSERT_CONTAINS(resp, "conflicting selectors", "records + file");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"age\":9}},\"criteria\":[{\"field\":\"age\",\"op\":\"eq\",\"value\":1}],\"value\":{\"age\":1}}");
    ASSERT_CONTAINS(resp, "conflicting selectors", "records + criteria");
    GET_HAS("k1", "\"age\":1", "request errors wrote nothing");

    /* top-level if on records */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"age\":9}},\"if\":[{\"field\":\"age\",\"op\":\"eq\",\"value\":99}]}");
    ASSERT_CONTAINS(resp, "\"updated\":0,\"skipped\":1", "top-level if blocks the update");
    GET_HAS("k1", "\"age\":1", "k1 untouched");

    /* reported row errors */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":[{\"key\":\"k1\",\"value\":{\"nmae\":\"x\"}},{\"id\":\"k2\",\"data\":{\"age\":5}},"
       "{\"key\":\"k3\",\"value\":5},{\"key\":\"k2\",\"value\":{\"req\":null}}]}");
    ASSERT_CONTAINS(resp, "unknown field 'nmae'", "unknown field reported");
    ASSERT_CONTAINS(resp, "missing key", "missing key reported");
    ASSERT_CONTAINS(resp, "value is not an object", "non-object reported");
    ASSERT_CONTAINS(resp, "\"error_count\":4", "exact error count");
    ASSERT_TRUE(resp && !strstr(resp, "\"errors\":4"), "errors is the array");
    GET_HAS("k2", "\"age\":2", "k2 untouched");

    /* dry run per-key */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":true,\"records\":{\"k1\":{\"age\":9},\"zz\":{\"age\":1}}}");
    ASSERT_CONTAINS(resp, "{\"dry_run\":true,\"matched\":2,\"would_update\":1,\"skipped\":1}", "dry run counts");
    GET_HAS("k1", "\"age\":1", "dry run wrote nothing");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":true,\"records\":{\"k1\":{\"req\":null}}}");
    ASSERT_CONTAINS(resp, "\"errors\":[", "dry run reports the row error");

    /* delimited: inline data decoded, delimiter decoded */
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":\"k1|zz|9\\nk2||8\\nnope|x\\n\",\"delimiter\":\"|\"}");
    ASSERT_CONTAINS(resp, "\"updated\":2", "inline delimited update works");
    GET_HAS("k1", "\"name\":\"zz\"", "k1 name patched");
    GET_HAS("k2", "\"age\":8", "k2 age patched, blank cell left alone");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":\"k3\\tq\\t4\",\"delimiter\":\"\\t\"}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "tab delimiter");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":\"k3,q\",\"delimiter\":\"||\"}");
    ASSERT_CONTAINS(resp, "delimiter must be a single character", "multi-char delimiter rejected");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":5}");
    ASSERT_CONTAINS(resp, "invalid data", "non-string data");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":\"k3,q\",\"file\":\"/tmp/x\"}");
    ASSERT_CONTAINS(resp, "conflicting selectors", "data + file");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"data\":\"k3,q,1,r,extra\"}");
    ASSERT_CONTAINS(resp, "row has too many cells", "extra cells rejected");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"dry_run\":true,\"data\":\"k3,changed\"}");
    ASSERT_CONTAINS(resp, "\"would_update\":1", "delimited dry run");
    GET_HAS("k3", "\"name\":\"q\"", "delimited dry run wrote nothing");
    /* dry_run is a write switch: only true/false/"true"/"false" are accepted */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":1,\"records\":{\"k3\":{\"name\":\"zz\"}}}");
    ASSERT_CONTAINS(resp, "invalid dry_run", "numeric dry_run refused");
    GET_HAS("k3", "\"name\":\"q\"", "refused dry_run wrote nothing");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":\"yes\",\"records\":{\"k3\":{\"name\":\"zz\"}}}");
    ASSERT_CONTAINS(resp, "invalid dry_run", "string dry_run refused");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":\"false\",\"records\":{\"k3\":{\"age\":5}}}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "\"false\" is a real run");
    /* delimiter: one byte, never NUL / newline / CR */
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"delimiter\":\"\\u0000\",\"data\":\"k3,q\"}");
    ASSERT_CONTAINS(resp, "delimiter must be a single character", "NUL delimiter refused");
    DO("{\"mode\":\"bulk-update-delimited\"," OBJ ",\"delimiter\":\"\\n\",\"data\":\"k3,q\"}");
    ASSERT_CONTAINS(resp, "delimiter must be a single character", "newline delimiter refused");
    /* a JSON-escaped field name names the same field as its decoded spelling */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k3\":{\"na\\u006de\":\"esc\"}}}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "escaped field name accepted in records");
    GET_HAS("k3", "\"name\":\"esc\"", "escaped name patched the field");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}],\"value\":{\"na\\u006de\":\"crit\"}}");
    ASSERT_CONTAINS(resp, "\"updated\":", "escaped field name accepted in a criteria patch");
    ASSERT_TRUE(resp && !strstr(resp, "unknown field"), "criteria patch check decodes names too");
    GET_HAS("k3", "\"name\":\"crit\"", "escaped name in a criteria patch wrote the field");
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"data\":5}");
    ASSERT_CONTAINS(resp, "invalid data", "insert-delimited non-string data");
    END()
}
TEST_REGISTER("test-bulk-update-slice3", test_bulk_update_slice3_run)
