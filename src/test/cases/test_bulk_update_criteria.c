/* Slice 3: criteria-driven bulk-update (and per-record `if`, computed patches,
 * dry run, limit, validation) on packed objects. */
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
#define OBJ "\"dir\":\"default\",\"object\":\"pbu\""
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

static int test_bulk_update_criteria_run(void) {
    START()
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"pbu\",\"splits\":8,\"max_key\":16,"
       "\"fields\":[\"status:varchar:16\",\"amount:int\",\"bonus:int\",\"req:varchar:8:not_null\"],"
       "\"indexes\":[\"status\",\"amount\"]}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{"
       "\"k1\":{\"status\":\"paid\",\"amount\":10,\"bonus\":1,\"req\":\"r\"},"
       "\"k2\":{\"status\":\"paid\",\"amount\":20,\"bonus\":2,\"req\":\"r\"},"
       "\"k3\":{\"status\":\"open\",\"amount\":30,\"bonus\":3,\"req\":\"r\"},"
       "\"k4\":{\"status\":\"open\",\"amount\":40,\"req\":\"r\"}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":4", "seed");

    /* dry run: counts, nothing written */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"dry_run\":true,\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"paid\"}],"
       "\"value\":{\"status\":\"done\"}}");
    ASSERT_CONTAINS(resp, "{\"dry_run\":true,\"matched\":2,\"would_update\":2,\"skipped\":0}", "dry run counts");
    DO("{\"mode\":\"count\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}]}");
    ASSERT_TRUE(resp && resp[0] == '0', "dry run wrote nothing");

    /* live update, indexed field: index and record agree afterwards */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"paid\"}],"
       "\"value\":{\"status\":\"done\"}}");
    ASSERT_CONTAINS(resp, "{\"matched\":2,\"updated\":2,\"skipped\":0}", "criteria update");
    DO("{\"mode\":\"count\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}]}");
    ASSERT_TRUE(resp && resp[0] == '2', "two records now done (indexed)");
    DO("{\"mode\":\"count\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"paid\"}]}");
    ASSERT_TRUE(resp && resp[0] == '0', "old index entries gone");

    /* limit */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"limit\":1,\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"open\"}],"
       "\"value\":{\"status\":\"lim\"}}");
    ASSERT_CONTAINS(resp, "\"matched\":1,\"updated\":1", "limit 1");

    /* computed patches */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],"
       "\"value\":{\"amount\":{\"$incr\":5}}}");
    ASSERT_CONTAINS(resp, "\"updated\":2", "$incr");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],"
       "\"value\":{\"bonus\":{\"$copy\":\"amount\"}}}");
    ASSERT_CONTAINS(resp, "\"updated\":2", "$copy");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"k1\"}");
    ASSERT_CONTAINS(resp, "\"amount\":15", "$incr applied");
    ASSERT_CONTAINS(resp, "\"bonus\":15", "$copy applied");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],"
       "\"value\":{\"amount\":{\"$incr\":1},\"bonus\":{\"$copy\":\"amount\"}}}");
    ASSERT_CONTAINS(resp, "copy source is computed", "computed copy source is a whole-request error");
    /* NULL target: row error, others proceed */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"amount\",\"op\":\"gte\",\"value\":0}],"
       "\"value\":{\"bonus\":{\"$incr\":1}}}");
    ASSERT_CONTAINS(resp, "\"errors\":[", "NULL target reported");
    ASSERT_CONTAINS(resp, "\"key\":\"", "error names the key");

    /* top-level if: skipped when it does not hold */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"amount\",\"op\":\"gte\",\"value\":0}],"
       "\"if\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],\"value\":{\"req\":\"z\"}}");
    ASSERT_CONTAINS(resp, "\"matched\":4,\"updated\":2,\"skipped\":2", "static top-level if filters the matched rows (the changed-since-match guarantee is pinned by test-typed-bulk-update u_matched)");

    /* validation */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"nofield\",\"op\":\"not_exists\"}],\"value\":{\"req\":\"x\"}}");
    ASSERT_CONTAINS(resp, "unknown field 'nofield'", "unknown criteria field");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[],\"value\":{\"req\":\"x\"}}");
    ASSERT_CONTAINS(resp, "Missing criteria", "empty criteria");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],\"value\":[1]}");
    ASSERT_CONTAINS(resp, "value must be an object", "value shape");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],\"value\":{\"nmae\":\"x\"}}");
    ASSERT_CONTAINS(resp, "unknown field 'nmae'", "unknown patch field is a whole-request error");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}],\"value\":{\"req\":null}}");
    ASSERT_CONTAINS(resp, "\"errors\":[", "NOT NULL violation is a row error");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"criteria\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"zzz\"}],\"value\":{\"req\":\"x\"}}");
    ASSERT_CONTAINS(resp, "{\"matched\":0,\"updated\":0,\"skipped\":0}", "zero matches");

    /* per-record if */
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":[{\"key\":\"k1\",\"value\":{\"req\":\"p\"},\"if\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}]},"
       "{\"key\":\"k3\",\"value\":{\"req\":\"p\"},\"if\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"done\"}]},"
       "{\"key\":\"k2\",\"value\":{\"req\":\"p\"},\"if\":[{\"field\":\"nofield\",\"op\":\"eq\",\"value\":1}]}]}");
    ASSERT_CONTAINS(resp, "\"updated\":1", "only the row whose if holds");
    ASSERT_CONTAINS(resp, "invalid if condition", "bad if is a row error");
    DO("{\"mode\":\"bulk-update\"," OBJ ",\"records\":{\"k1\":{\"req\":\"q\"}},\"if\":[{\"field\":\"status\",\"op\":\"eq\",\"value\":\"nope\"}]}");
    ASSERT_CONTAINS(resp, "\"updated\":0,\"skipped\":1", "top-level if applies to the records form");
    /* auto-key objects: stored 16-byte / 8-byte keys flow through unchanged */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\",\"splits\":8,\"max_key\":16,\"auto_key\":\"uuid\","
       "\"fields\":[\"n:int\",\"tag:varchar:8\"],\"indexes\":[\"n\"]}");
    char recs[2048]; size_t o = 0; tu_appendf(recs, sizeof(recs), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\",\"records\":[");
    for (int i = 0; i < 30; i++) tu_appendf(recs, sizeof(recs), &o, "%s{\"value\":{\"n\":%d}}", i ? "," : "", i);
    tu_appendf(recs, sizeof(recs), &o, "]}");
    DO(recs);
    ASSERT_CONTAINS(resp, "\"inserted\":30", "uuid seeded");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"ak\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],"
       "\"value\":{\"tag\":\"u\",\"n\":{\"$incr\":100}}}");
    ASSERT_CONTAINS(resp, "{\"matched\":30,\"updated\":30,\"skipped\":0}", "every uuid key updated");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ak\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":100}]}");
    ASSERT_TRUE(resp && atoi(resp) == 30, "indexed values moved");
    /* seq keys are 8-byte big-endian ints: every stored key carries 0x00 bytes (deterministic) */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sq\",\"splits\":8,\"max_key\":8,\"auto_key\":\"seq(s9)\","
       "\"fields\":[\"n:int\",\"tag:varchar:8\"],\"indexes\":[\"n\"]}");
    o = 0; tu_appendf(recs, sizeof(recs), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"sq\",\"records\":[");
    for (int i = 0; i < 30; i++) tu_appendf(recs, sizeof(recs), &o, "%s{\"value\":{\"n\":%d}}", i ? "," : "", i);
    tu_appendf(recs, sizeof(recs), &o, "]}");
    DO(recs);
    ASSERT_CONTAINS(resp, "\"inserted\":30", "seq seeded");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"sq\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],"
       "\"value\":{\"tag\":\"s\"}}");
    ASSERT_CONTAINS(resp, "{\"matched\":30,\"updated\":30,\"skipped\":0}", "every seq key (0x00 bytes) updated");
    END()
}
TEST_REGISTER("test-bulk-update-criteria", test_bulk_update_criteria_run)
