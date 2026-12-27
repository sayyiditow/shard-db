/* Slice 2: strict bulk rows (unknown fields) and grouped error reporting. */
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
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"t\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"name:varchar:8\",\"age:int\",\"req:varchar:8:not_null\"]}");
    /* unknown field names reject the row; good rows still insert */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"g1\":{\"req\":\"r\"},\"u1\":{\"nmae\":\"x\",\"req\":\"r\"},"
       "\"u2\":{\"nmae\":\"y\",\"req\":\"r\"},\"u3\":{\"agee\":1,\"req\":\"r\"},\"g2\":{\"req\":\"r\"}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":2", "good rows inserted");
    ASSERT_CONTAINS(resp, "\"errors\":3", "integer errors count kept");
    ASSERT_CONTAINS(resp, "\"error_groups\":[", "grouped errors present");
    ASSERT_CONTAINS(resp, "{\"error\":\"unknown field 'nmae'\",\"keys\":[\"u1\",\"u2\"]}", "same cause grouped, keys in input order");
    ASSERT_CONTAINS(resp, "{\"error\":\"unknown field 'agee'\",\"keys\":[\"u3\"]}", "distinct cause is its own group");
    DO("{\"mode\":\"exists\"," OBJ ",\"keys\":[\"u1\",\"g1\"]}");
    ASSERT_CONTAINS(resp, "\"u1\":false", "rejected row not written");
    /* parse-time rejects share the groups: no value object, key too long, invalid key */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":[{\"key\":\"p1\",\"value\":5},{\"key\":\"123456789\",\"value\":{\"req\":\"r\"}},"
       "{\"key\":\"c\\u0001\",\"value\":{\"req\":\"r\"}},{\"key\":\"p2\",\"value\":{\"req\":\"r\"}}]}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "one good row");
    ASSERT_CONTAINS(resp, "\"error\":\"value is not an object\",\"keys\":[\"p1\"]", "not-object group");
    ASSERT_CONTAINS(resp, "\"error\":\"key too long\",\"keys\":[\"123456789\"]", "key-too-long group");
    ASSERT_CONTAINS(resp, "\"error\":\"invalid key\",\"keys\":[null]", "invalid key group shows null");
    /* more than 8 keys per group: capped with `more` */
    {
        char req[2048]; size_t off = 0; tu_appendf(req, sizeof(req), &off, "{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{");
        for (int i = 0; i < 12; i++)
            tu_appendf(req, sizeof(req), &off, "%s\"k%02d\":{\"zz\":1,\"req\":\"r\"}", i ? "," : "", i);
        tu_appendf(req, sizeof(req), &off, "}}");
        DO(req);
        ASSERT_CONTAINS(resp, "\"errors\":12", "12 rejected");
        ASSERT_CONTAINS(resp, "\"more\":4", "group lists 8 keys and counts the rest");
        ASSERT_CONTAINS(resp, "\"k00\",\"k01\",\"k02\",\"k03\",\"k04\",\"k05\",\"k06\",\"k07\"]", "first 8 keys by input order");
    }
    /* a dry run lists the same first 8 as the real insert */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"dry_run\":true,\"records\":{\"k00\":{\"zz\":1},\"k01\":{\"zz\":1},"
       "\"k02\":{\"zz\":1},\"k03\":{\"zz\":1},\"k04\":{\"zz\":1},\"k05\":{\"zz\":1},\"k06\":{\"zz\":1},"
       "\"k07\":{\"zz\":1},\"k08\":{\"zz\":1}}}");
    ASSERT_CONTAINS(resp, "\"k00\",\"k01\",\"k02\",\"k03\",\"k04\",\"k05\",\"k06\",\"k07\"]", "dry run: first 8 by input order");
    /* bulk-update errors: parse and engine rejects across shards, merged by
     * input order and capped at 100 */
    {
        static char req[16384], want[16384];
        size_t off = 0, w = 0;
        tu_appendf(req, sizeof(req), &off, "{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{");
        for (int i = 0; i < 120; i++)
            tu_appendf(req, sizeof(req), &off, "%s\"m%03d\":{\"req\":\"r\"}", i ? "," : "", i);
        tu_appendf(req, sizeof(req), &off, "}}");
        DO(req);
        ASSERT_CONTAINS(resp, "\"inserted\":120", "update seed");
        off = 0;
        tu_appendf(req, sizeof(req), &off, "{\"mode\":\"bulk-update\"," OBJ ",\"records\":[");
        tu_appendf(want, sizeof(want), &w, "\"errors\":[");
        for (int i = 0; i < 120; i++) {
            /* every third record is rejected at parse time */
            tu_appendf(req, sizeof(req), &off, "%s{\"key\":\"m%03d\",\"value\":%s}", i ? "," : "", i,
                       i % 3 == 1 ? "5" : "{\"zz\":1}");
            if (i < 100)
                tu_appendf(want, sizeof(want), &w, "%s{\"key\":\"m%03d\",", i ? "|" : "", i);
        }
        tu_appendf(req, sizeof(req), &off, "]}");
        DO(req);
        ASSERT_CONTAINS(resp, "\"error_count\":120,\"errors_more\":20", "update errors capped");
        const char *at = resp ? strstr(resp, "\"errors\":[") : NULL;
        int ordered = at != NULL;
        for (char *k = strtok(want + strlen("\"errors\":["), "|"); k && ordered; k = strtok(NULL, "|")) {
            at = strstr(at, "{\"key\":");
            ordered = at && strncmp(at, k, strlen(k)) == 0;
            if (at) at++;
        }
        ASSERT_TRUE(ordered, "update errors are the first 100 by input order");
    }
    /* an error text containing a quote is JSON-escaped */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"q1\":{\"a\\\"b\":1,\"req\":\"r\"}}}");
    ASSERT_CONTAINS(resp, "unknown field 'a\\\"b'", "field name escaped in the group text");
    /* every row dropped: no engine work, still grouped */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"z1\":{\"zz\":1}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":0", "all rejected");
    ASSERT_CONTAINS(resp, "\"error_groups\":[", "all-rejected response still has groups");
    END()
}
TEST_REGISTER("test-bulk-insert-error-groups", run)
