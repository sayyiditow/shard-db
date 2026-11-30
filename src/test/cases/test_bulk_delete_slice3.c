/* Slice 3: bulk-delete request validation, dry run and auto-key keys. */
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
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"k1\":{\"name\":\"a\",\"age\":1},\"k2\":{\"name\":\"b\",\"age\":2},"
       "\"k3\":{\"name\":\"c\",\"age\":3},\"k4\":{\"name\":\"d\",\"age\":4},\"k5\":{\"name\":\"e\",\"age\":5},\"k6\":{\"name\":\"f\",\"age\":6}}}");
    *respp = resp;
}
#define COUNT_IS(n, msg) do { DO("{\"mode\":\"count\"," OBJ "}"); \
    ASSERT_TRUE(resp && atoi(resp) == (n), msg); } while (0)

static int test_bulk_delete_slice3_run(void) {
    START()
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"name:varchar:8\",\"age:int:default=7\"],\"indexes\":[\"age\"]}");
    seed(tc, &resp);
    COUNT_IS(6, "seeded");

    /* T1: unknown criteria field never deletes, whatever the operator */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"nofield\",\"op\":\"not_exists\"}]}");
    ASSERT_CONTAINS(resp, "unknown field 'nofield'", "unknown field rejected");
    COUNT_IS(6, "nothing deleted");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"no\\\"f\",\"op\":\"neq\",\"value\":1}]}");
    ASSERT_CONTAINS(resp, "unknown field", "escaped field name still valid JSON");
    ASSERT_TRUE(resp && strstr(resp, "\\\"") != NULL, "quote escaped");
    COUNT_IS(6, "nothing deleted 2");

    /* T2: request shape */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\"],\"limit\":-1}");
    ASSERT_CONTAINS(resp, "unexpected member 'limit'", "limit without criteria");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}],\"limit\":-1}");
    ASSERT_CONTAINS(resp, "invalid limit", "negative limit");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}],\"limit\":\"abc\"}");
    ASSERT_CONTAINS(resp, "invalid limit", "garbage limit");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}],\"limit\":5.0}");
    ASSERT_CONTAINS(resp, "invalid limit", "fractional limit");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}],\"limit\":2147483648}");
    ASSERT_CONTAINS(resp, "invalid limit", "overflowing limit");
    COUNT_IS(6, "bad limits deleted nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":\"k1\"}");
    ASSERT_CONTAINS(resp, "keys must be an array", "non-array keys");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":null}");
    ASSERT_CONTAINS(resp, "keys must be an array", "null keys");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\"],\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}]}");
    ASSERT_CONTAINS(resp, "conflicting selectors", "keys + criteria");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\"],\"file\":\"/tmp/x\"}");
    ASSERT_CONTAINS(resp, "conflicting selectors", "keys + file");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\"],\"if\":[{\"field\":\"age\",\"op\":\"eq\",\"value\":9}]}");
    ASSERT_CONTAINS(resp, "unexpected member 'if'", "if without criteria");
    COUNT_IS(6, "rejected requests deleted nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[{\"key\":\"k1\"}]}");
    ASSERT_CONTAINS(resp, "invalid key", "object element");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[[\"k1\"]]}");
    ASSERT_CONTAINS(resp, "invalid key", "array element");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[1]}");
    ASSERT_CONTAINS(resp, "invalid key", "number element");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\",null]}");
    ASSERT_CONTAINS(resp, "invalid key", "null element");
    COUNT_IS(6, "non-string elements delete nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[]}");
    ASSERT_CONTAINS(resp, "{\"deleted\":0}", "empty list is answered");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"dry_run\":1,\"keys\":[\"k1\"]}");
    ASSERT_CONTAINS(resp, "invalid dry_run", "numeric dry_run refused");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"dry_run\":\"maybe\",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}]}");
    ASSERT_CONTAINS(resp, "invalid dry_run", "string dry_run refused on criteria delete");
    COUNT_IS(6, "refused dry_run deleted nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"if\":[{\"field\":\"nofield\",\"op\":\"eq\",\"value\":1}],\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":0}]}");
    ASSERT_CONTAINS(resp, "invalid if condition", "bad if refused before the scan");
    COUNT_IS(6, "bad if deleted nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"k1\",\"k1\",\"k2\"]}");
    ASSERT_CONTAINS(resp, "{\"deleted\":2}", "duplicates counted once");
    COUNT_IS(4, "two removed");
    seed(tc, &resp);

    /* T3: dry run */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"dry_run\":true,\"keys\":[\"k1\",\"k2\",\"nope\",\"k1\"]}");
    ASSERT_CONTAINS(resp, "{\"matched\":2,\"deleted\":0,\"skipped\":1,\"dry_run\":true}", "key list dry run");
    COUNT_IS(6, "dry run deleted nothing");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"dry_run\":true,\"keys\":[]}");
    ASSERT_CONTAINS(resp, "\"dry_run\":true", "empty dry run");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"dry_run\":true,\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":4}]}");
    ASSERT_CONTAINS(resp, "\"matched\":3,\"deleted\":0", "criteria dry run still works");
    COUNT_IS(6, "criteria dry run deleted nothing");

    /* criteria delete with limit and if still work */
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"limit\":\"2\",\"criteria\":[{\"field\":\"age\",\"op\":\"gte\",\"value\":1}]}");
    ASSERT_CONTAINS(resp, "\"deleted\":2", "string limit accepted");
    COUNT_IS(4, "limit honoured");

    /* T7: auto-key objects */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\",\"splits\":8,\"max_key\":16,\"auto_key\":\"uuid\","
       "\"fields\":[\"n:int\"],\"indexes\":[\"n\"]}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sq\",\"splits\":8,\"max_key\":8,\"auto_key\":\"seq(s1)\","
       "\"fields\":[\"n:int\"],\"indexes\":[\"n\"]}");
    char recs[4096]; size_t o = 0; tu_appendf(recs, sizeof(recs), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\",\"records\":[");
    for (int i = 0; i < 40; i++) tu_appendf(recs, sizeof(recs), &o, "%s{\"value\":{\"n\":%d}}", i ? "," : "", i);
    tu_appendf(recs, sizeof(recs), &o, "]}");
    DO(recs);
    ASSERT_CONTAINS(resp, "\"inserted\":40", "uuid seeded");
    char *keys = strstr(resp, "\"keys\":[");
    ASSERT_NOT_NULL(keys, "generated keys returned");
    if (!keys) { END() }
    char delreq[4096]; snprintf(delreq, sizeof(delreq), "{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"ak\",%.*s}",
        (int)(strchr(keys, ']') - keys + 1), keys);
    /* upper-case spelling of a key merges with the original: one record, counted once */
    {
        char k0[64] = {0}, up[64] = {0}; const char *q = strstr(keys, "[\"");
        if (q && sscanf(q + 2, "%36[^\"]", k0) == 1) {
            for (size_t i = 0; k0[i]; i++) up[i] = (char)((k0[i] >= 'a' && k0[i] <= 'f') ? k0[i] - 32 : k0[i]);
            char dr[512]; snprintf(dr, sizeof(dr), "{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"ak\",\"dry_run\":true,\"keys\":[\"%s\",\"%s\"]}", k0, up);
            char *keep = resp; resp = NULL;
            DO(dr);
            ASSERT_CONTAINS(resp, "\"matched\":1", "case variants of one uuid key are one record");
            free(resp); resp = keep;
        }
    }
    DO(delreq);
    ASSERT_CONTAINS(resp, "{\"deleted\":40}", "key-list delete works on uuid keys");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ak\"}");
    ASSERT_TRUE(resp && atoi(resp) == 0, "uuid object emptied");
    DO(recs);   /* reinsert */
    DO("{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"ak\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}]}");
    ASSERT_CONTAINS(resp, "\"matched\":40,\"deleted\":40", "criteria delete handles every uuid key (incl. 0x00 bytes)");
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"sq\",\"records\":[{\"value\":{\"n\":1}},{\"value\":{\"n\":2}},{\"value\":{\"n\":3}}]}");
    ASSERT_CONTAINS(resp, "\"keys\":[\"1\",\"2\",\"3\"]", "seq keys");
    DO("{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"sq\",\"keys\":[\"1\",\"2\"]}");
    ASSERT_CONTAINS(resp, "{\"deleted\":2}", "key-list delete on seq keys");
    DO("{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"sq\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}]}");
    ASSERT_CONTAINS(resp, "\"matched\":1,\"deleted\":1", "criteria delete on a seq key with 0x00 bytes");
    DO("{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"sq\",\"keys\":[\"abc\"]}");
    ASSERT_CONTAINS(resp, "invalid key", "unparseable seq key");
    END()
}
TEST_REGISTER("test-bulk-delete-slice3", test_bulk_delete_slice3_run)
