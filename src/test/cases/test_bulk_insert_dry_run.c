/* Slice 2: dry_run on bulk-insert / bulk-insert-delimited writes nothing. */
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
#include <ctype.h>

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
       "\"fields\":[\"name:varchar:8\",\"age:int:default=7\",\"req:varchar:8:not_null\",\"seq:long:default=seq(s1)\"]}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\",\"splits\":8,\"max_key\":16,\"auto_key\":\"uuid\","
       "\"fields\":[\"n:int\"]}");
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"e1\":{\"req\":\"old\"}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":1", "seed");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"e1\"}");
    char seeded[256]; snprintf(seeded, sizeof(seeded), "%s", resp);

    /* counts and nothing written */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"dry_run\":true,\"records\":{\"n1\":{\"req\":\"r\"},\"n2\":{\"req\":\"r\"},"
       "\"e1\":{\"req\":\"new\"},\"bad\":{\"nmae\":1,\"req\":\"r\"}}}");
    ASSERT_CONTAINS(resp, "{\"dry_run\":true,\"would_insert\":2,\"would_update\":1,\"skipped\":0,\"errors\":1", "dry-run counts");
    ASSERT_CONTAINS(resp, "unknown field 'nmae'", "dry run reports the row error");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 1 && !isdigit((unsigned char)resp[1]), "nothing inserted");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"e1\"}");
    ASSERT_EQ_STR(resp, seeded, "existing record untouched");
    /* if_not_exists */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"dry_run\":true,\"if_not_exists\":true,\"records\":{\"n1\":{\"req\":\"r\"},\"e1\":{\"req\":\"x\"}}}");
    ASSERT_CONTAINS(resp, "\"would_insert\":1,\"would_update\":0,\"skipped\":1", "if_not_exists skips existing");
    /* seq default must not move: the seed took seq 1, so the next real insert gets 2 */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"s1\":{\"req\":\"r\"}}}");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"s1\"}");
    ASSERT_CONTAINS(resp, "\"seq\":2", "dry runs did not advance the sequence");
    /* auto-key: omitted keys placeholders, no false duplicates, no keys array, nothing written */
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ak\",\"dry_run\":true,"
       "\"records\":[{\"value\":{\"n\":1}},{\"value\":{\"n\":2}},{\"value\":{\"n\":3}}]}");
    ASSERT_CONTAINS(resp, "\"would_insert\":3,\"would_update\":0", "omitted auto-keys count as would_insert");
    ASSERT_TRUE(resp && !strstr(resp, "\"keys\""), "no keys array in a dry run");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ak\"}");
    ASSERT_TRUE(resp && atoi(resp) == 0 && !isdigit((unsigned char)resp[1]), "auto-key dry run wrote nothing");
    /* delimited form */
    DO("{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"dry_run\":true,\"delimiter\":\"|\",\"data\":\"d1|n|3|r|\\nd2|n|3|r|\\nshort|n\\n\"}");
    ASSERT_CONTAINS(resp, "\"would_insert\":2", "delimited dry run counts");
    ASSERT_CONTAINS(resp, "row has too few cells", "delimited dry run reports shape errors");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 2 && !isdigit((unsigned char)resp[1]), "delimited dry run wrote nothing");
    /* an indexed object: a dry run changes no bytes on disk (no segment, marker or index writes) */
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ix\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"name:varchar:8\",\"age:int\"],\"indexes\":[\"name\",\"age\"]}");
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ix\",\"records\":{\"i1\":{\"name\":\"a\",\"age\":1}}}");
    /* A first read of a cold keyfile shard allocates its blocks (any `exists` does), so warm
       every shard the dry run will read before measuring. */
    DO("{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"ix\",\"keys\":[\"i1\",\"i2\",\"i3\"]}");
    DO("{\"mode\":\"size\",\"dir\":\"default\",\"object\":\"ix\"}");
    long size_before = resp ? atol(resp) : -1;
    DO("{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ix\",\"dry_run\":true,"
       "\"records\":{\"i2\":{\"name\":\"b\",\"age\":2},\"i3\":{\"name\":\"c\",\"age\":3},\"i1\":{\"name\":\"z\",\"age\":9}}}");
    ASSERT_CONTAINS(resp, "\"would_insert\":2,\"would_update\":1", "indexed dry run counts");
    DO("{\"mode\":\"size\",\"dir\":\"default\",\"object\":\"ix\"}");
    ASSERT_TRUE(size_before > 0 && resp && atol(resp) == size_before, "indexed dry run wrote no bytes on disk");
    /* rerun without dry_run produces the predicted result */
    DO("{\"mode\":\"bulk-insert\"," OBJ ",\"records\":{\"n1\":{\"req\":\"r\"},\"n2\":{\"req\":\"r\"},\"e1\":{\"req\":\"new\"}}}");
    ASSERT_CONTAINS(resp, "\"inserted\":2", "live run inserts what the dry run predicted");
    END()
}
TEST_REGISTER("test-bulk-insert-dry-run", run)
