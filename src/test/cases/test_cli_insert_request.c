/* src/test/cases/test_cli_insert_request.c
 * The shard-cli insert form's request builder (src/cli/req.c, compiled into the
 * test binary without ncurses): the value dict goes under "value" (the daemon
 * rejects "data" with "Missing value"), and keys, field names and values are
 * JSON-escaped so a quote or backslash is stored exactly. The update form's
 * builder (cli_build_update_request) is covered the same way.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "req.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int test_cli_insert_request_unit(void) {
    const char *names[]  = { "plain", "we\"ird", "empty" };
    const char *values[] = { "a\"b\\c", "tab\there", "" };
    char *req = cli_build_insert_request("d\"ir", "obj", "k\\1", 3, names, values);
    ASSERT_NOT_NULL(req, "builder returns a request");
    if (!req) return 1;
    ASSERT_CONTAINS(req, "\"mode\":\"insert\"", "mode");
    ASSERT_CONTAINS(req, "\"value\":{", "record dict is under value");
    ASSERT_TRUE(strstr(req, "\"data\"") == NULL, "no data key");
    ASSERT_CONTAINS(req, "\"dir\":\"d\\\"ir\"", "dir escaped");
    ASSERT_CONTAINS(req, "\"key\":\"k\\\\1\"", "key escaped");
    ASSERT_CONTAINS(req, "\"plain\":\"a\\\"b\\\\c\"", "value quote and backslash escaped");
    ASSERT_CONTAINS(req, "\"we\\\"ird\":\"tab\\u0009here\"", "field name escaped, control char escaped");
    ASSERT_TRUE(strstr(req, "\"empty\"") == NULL, "empty value skipped");
    size_t n = strlen(req);
    ASSERT_TRUE(n > 2 && req[n - 1] == '}' && req[n - 2] == '}', "closed object");
    free(req);

    /* A large value grows the buffer without truncation. */
    char *big = malloc(100001);
    memset(big, 'x', 100000); big[100000] = '\0';
    const char *bn[] = { "f" }; const char *bv[] = { big };
    req = cli_build_insert_request("default", "o", "k", 1, bn, bv);
    ASSERT_NOT_NULL(req, "big request");
    if (req) { ASSERT_TRUE(strlen(req) > 100000 && req[strlen(req) - 1] == '}', "big value kept whole");
                 ASSERT_CONTAINS(req, "\"dir\":\"default\",\"object\":\"o\",\"key\":\"k\"", "short names kept");
                 ASSERT_CONTAINS(req, "{\"f\":\"xxx", "one-char field name kept"); free(req); }
    free(big);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-insert-request-unit", test_cli_insert_request_unit)

/* One-character strings and strings made only of escapes must survive whole. */
static int test_cli_json_escape_edges(void) {
    char *e = cli_json_escape_alloc("5");
    ASSERT_TRUE(e && strcmp(e, "5") == 0, "one char kept");
    free(e);
    e = cli_json_escape_alloc("\"");
    ASSERT_TRUE(e && strcmp(e, "\\\"") == 0, "lone quote escaped");
    free(e);
    e = cli_json_escape_alloc("\x01\x02");
    ASSERT_TRUE(e && strcmp(e, "\\u0001\\u0002") == 0, "all-control string keeps its last char");
    free(e);
    e = cli_json_escape_alloc("");
    ASSERT_TRUE(e && e[0] == '\0', "empty stays empty");
    free(e);
    const char *n[] = { "a", "b" }; const char *v[] = { "5", "Q" };
    char *req = cli_build_insert_request("d", "o", "k", 2, n, v);
    ASSERT_NOT_NULL(req, "builder");
    if (req) {
        ASSERT_CONTAINS(req, "\"dir\":\"d\",\"object\":\"o\",\"key\":\"k\"", "one-char dir/object/key kept");
        ASSERT_CONTAINS(req, "\"a\":\"5\",\"b\":\"Q\"", "one-char field names and values kept");
        free(req);
    }
    req = cli_build_update_request("d", "o", "k", 1, n, v);
    ASSERT_NOT_NULL(req, "update builder");
    if (req) { ASSERT_CONTAINS(req, "\"a\":\"5\"", "update keeps a one-char value"); free(req); }
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-json-escape-edges", test_cli_json_escape_edges)

static int test_cli_insert_request_daemon(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"cli_ins\",\"splits\":8,"
        "\"max_key\":32,\"fields\":[\"name:varchar:64\",\"note:varchar:64\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
    free(resp); resp = NULL;

    const char *names[]  = { "name", "note" };
    const char *values[] = { "a\"b\\c", "plain" };
    char *req = cli_build_insert_request("default", "cli_ins", "q\"k", 2, names, values);
    ASSERT_NOT_NULL(req, "builder");
    if (req) {
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "daemon accepts the builder's request");
        free(resp); resp = NULL; free(req);
    }
    tc_request(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cli_ins\",\"key\":\"q\\\"k\"}", &resp);
    ASSERT_CONTAINS(resp, "\"name\":\"a\\\"b\\\\c\"", "value with quote and backslash stored exactly");
    ASSERT_CONTAINS(resp, "\"note\":\"plain\"", "second field stored");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-insert-request-daemon", test_cli_insert_request_daemon)

static int test_cli_update_request_unit(void) {
    const char *names[]  = { "plain", "we\"ird", "empty" };
    const char *values[] = { "a\"b\\c", "tab\there", "" };
    char *req = cli_build_update_request("d\"ir", "obj", "k\\1", 3, names, values);
    ASSERT_NOT_NULL(req, "builder returns a request");
    if (!req) return 1;
    ASSERT_CONTAINS(req, "\"mode\":\"update\"", "mode");
    ASSERT_CONTAINS(req, "\"value\":{", "record dict is under value");
    ASSERT_CONTAINS(req, "\"dir\":\"d\\\"ir\"", "dir escaped");
    ASSERT_CONTAINS(req, "\"key\":\"k\\\\1\"", "key escaped");
    ASSERT_CONTAINS(req, "\"plain\":\"a\\\"b\\\\c\"", "value quote and backslash escaped");
    ASSERT_CONTAINS(req, "\"we\\\"ird\":\"tab\\u0009here\"", "field name escaped, control char escaped");
    ASSERT_TRUE(strstr(req, "\"empty\"") == NULL, "empty value skipped");
    free(req);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-update-request-unit", test_cli_update_request_unit)

static int test_cli_update_request_daemon(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"cli_upd\",\"splits\":8,"
        "\"max_key\":32,\"fields\":[\"name:varchar:64\",\"note:varchar:64\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
    free(resp); resp = NULL;

    const char *names[] = { "name", "note" };
    const char *v0[] = { "orig", "keepme" };
    char *req = cli_build_insert_request("default", "cli_upd", "u\"k", 2, names, v0);
    ASSERT_NOT_NULL(req, "insert builder");
    if (req) { tc_request(tc, req, &resp); free(resp); resp = NULL; free(req); }

    const char *v1[] = { "a\"b\\c", "" };   /* empty note: server keeps existing */
    req = cli_build_update_request("default", "cli_upd", "u\"k", 2, names, v1);
    ASSERT_NOT_NULL(req, "update builder");
    if (req) {
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "daemon accepts the builder's request");
        free(resp); resp = NULL; free(req);
    }
    tc_request(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cli_upd\",\"key\":\"u\\\"k\"}", &resp);
    ASSERT_CONTAINS(resp, "\"name\":\"a\\\"b\\\\c\"", "value with quote and backslash stored exactly");
    ASSERT_CONTAINS(resp, "\"note\":\"keepme\"", "untouched field kept");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-update-request-daemon", test_cli_update_request_daemon)
