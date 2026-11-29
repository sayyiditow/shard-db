/* Slice 2: delimited bulk-insert row shape, empty-cell rule and delimiter decoding. */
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
    /* name nullable varchar, age int default 7, req not_null varchar, n2 not_null int */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"name:varchar:8\",\"age:int:default=7\",\"req:varchar:8:not_null\",\"n2:int:not_null\"]}");
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"|\",\"data\":"
       "\"ok1|n|3|r|4\\nshort|n|3|r\\nlong|n|3|r|4|x\\nkeyonly\\nempty|n||r|5\\nnull|||r|6\\nreq|n|3||7\\nbadn2|n|3|r|\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":4", "ok1, empty, null and req rows insert");
    ASSERT_CONTAINS(resp, "\"errors\":4", "short, long, keyonly and badn2 are row errors");
    ASSERT_CONTAINS(resp, "\"error\":\"row has too few cells\",\"keys\":[\"keyonly\",\"short\"]", "too-few group, key-only (rejected at parse) listed first");
    ASSERT_CONTAINS(resp, "\"error\":\"row has too many cells\",\"keys\":[\"long\"]", "too-many group");
    ASSERT_CONTAINS(resp, "n2", "not_null int named in its constructor error");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"empty\"}");
    ASSERT_CONTAINS(resp, "\"age\":7", "empty int cell takes the declared default");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"null\"}");
    ASSERT_CONTAINS(resp, "\"name\":null", "empty nullable varchar cell is NULL");
    ASSERT_CONTAINS(resp, "\"age\":7", "empty cell with default takes the default");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"req\"}");
    ASSERT_CONTAINS(resp, "\"req\":\"\"", "empty not_null varchar cell is the empty string");
    DO("{\"mode\":\"exists\"," OBJ ",\"keys\":[\"short\",\"long\",\"keyonly\",\"badn2\"]}");
    ASSERT_CONTAINS(resp, "\"short\":false", "short row not written");
    ASSERT_CONTAINS(resp, "\"keyonly\":false", "key-only line not written");
    /* trailing delimiter: k|a| is two cells for a 2-field object */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t2\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"a:varchar:8\",\"b:varchar:8\"]}");
    DO("{\"mode\":\"bulk-insert-delimited\",\"dir\":\"default\",\"object\":\"t2\",\"delimiter\":\"|\",\"data\":\"k|a|\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "trailing delimiter is a valid empty last cell");
    /* 1-field object: k is key-only (error), k| is one empty cell (valid) */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t1\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"a:varchar:8\"]}");
    DO("{\"mode\":\"bulk-insert-delimited\",\"dir\":\"default\",\"object\":\"t1\",\"delimiter\":\"|\",\"data\":\"bare\\nwith|\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "k| inserts one row");
    ASSERT_CONTAINS(resp, "\"keys\":[\"bare\"]", "bare key line is a too-few-cells error");
    /* delimiter forms */
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"\\t\",\"data\":\"t1\\tn\\t3\\tr\\t4\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "JSON \\t delimiter is a tab");
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"\",\"data\":\"c1,n,3,r,4\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "empty delimiter means the default comma");
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"||\",\"data\":\"m1||n||3||r||4\\n\"}");
    ASSERT_CONTAINS(resp, "delimiter must be a single character", "multi-character delimiter rejected");
    /* a bare key is a row error even when the same key has a full line; the full line inserts */
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"|\",\"data\":\"d1\\nd1|n|3|r|4\\n\"}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "full line inserts");
    ASSERT_CONTAINS(resp, "\"error\":\"row has too few cells\",\"keys\":[\"d1\"]", "bare line is its own row error");
    /* a bare key whose record already exists is still an error under if_not_exists (never `skipped`) */
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"|\",\"if_not_exists\":true,\"data\":\"d1\\n\"}");
    ASSERT_CONTAINS(resp, "\"errors\":1", "bare key counted as an error even though the key exists");
    ASSERT_TRUE(resp && !strstr(resp, "\"skipped\":1"), "not reported as skipped");
    END()
}
TEST_REGISTER("test-bulk-insert-delimited-shape", run)
