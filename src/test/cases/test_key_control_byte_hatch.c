/* src/test/cases/test_key_control_byte_hatch.c
 * A key holding a control byte cannot be created or addressed over JSON (it is
 * `invalid key`), but a key stored that way earlier (here: via the text
 * protocol, which does no check) must stay removable. The documented escape
 * hatch is the newline-separated file form of bulk-delete, which takes raw
 * lines. */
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
#include <unistd.h>

#define DO(req) do { free(resp); resp = NULL; tc_request(tc, req, &resp); } while (0)
#define OBJ "\"dir\":\"default\",\"object\":\"kv\""

static int test_key_control_byte_hatch_run(void) {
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
    DO("{\"mode\":\"insert\"," OBJ ",\"key\":\"plain\",\"value\":{\"a\":1}}");

    /* Seed a key with a 0x01 byte over the text protocol (fields \x1F-separated). */
    DO("insert\x1F" "default\x1F" "kv\x1F" "ba\x01" "d\x1F" "{\"a\":2}");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 2, "text-protocol insert stored the control-byte key");

    /* JSON refuses to address it, in every shape. */
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"ba\\u0001d\"}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key\"}", "JSON get refuses the key");
    DO("{\"mode\":\"delete\"," OBJ ",\"key\":\"ba\\u0001d\"}");
    ASSERT_CONTAINS(resp, "{\"error\":\"invalid key\"}", "JSON delete refuses the key");
    DO("{\"mode\":\"bulk-delete\"," OBJ ",\"keys\":[\"ba\\u0001d\"]}");
    ASSERT_CONTAINS(resp, "invalid key", "JSON bulk-delete key list refuses the key");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 2, "refused requests deleted nothing");

    /* The newline-file form takes raw lines: it removes the key, nothing else. */
    char path[256];
    snprintf(path, sizeof(path), "/tmp/key_hatch_%d.txt", (int)getpid());
    FILE *f = fopen(path, "wb");
    ASSERT_NOT_NULL(f, "write key file");
    if (f) { fputs("ba\x01" "d\n", f); fclose(f); }
    char req[512];
    snprintf(req, sizeof(req), "{\"mode\":\"bulk-delete\"," OBJ ",\"file\":\"%s\"}", path);
    DO(req);
    unlink(path);
    ASSERT_CONTAINS(resp, "\"deleted\":1", "file form deleted the control-byte key");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 1, "only the plain key remains");
    DO("{\"mode\":\"get\"," OBJ ",\"key\":\"plain\"}");
    ASSERT_CONTAINS(resp, "\"a\":1", "plain key untouched");

    /* The object is clean afterwards: vacuum succeeds and the counts hold. */
    DO("{\"mode\":\"vacuum\"," OBJ "}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "vacuum reports no error");
    DO("{\"mode\":\"count\"," OBJ "}");
    ASSERT_TRUE(resp && atoi(resp) == 1, "count stable after vacuum");

    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-key-control-byte-hatch", test_key_control_byte_hatch_run)
