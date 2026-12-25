/* src/test/cases/test_cli_req_helpers.c
 * shard-cli's request and JSON helpers (src/cli/req.c, compiled into the test
 * binary without ncurses): criteria packing, value objects, key arrays, auth
 * injection, member insertion, and the small JSON reader used to render replies.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "req.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int test_cli_pack_criteria(void) {
    const char *f[] = { "name", "age", "tag", "n", "gone" };
    const char *o[] = { "eq", "between", "in", "eq", "exists" };
    const char *v[] = { "say \"hi\"\\x", "10,20", "a, b,,c", "x\",\"op\":\"neq", "" };
    char *j = cli_pack_criteria(5, f, o, v);
    ASSERT_NOT_NULL(j, "packed");
    if (!j) return 1;
    ASSERT_CONTAINS(j, "{\"field\":\"name\",\"op\":\"eq\",\"value\":\"say \\\"hi\\\"\\\\x\"}", "quote and backslash escaped");
    ASSERT_CONTAINS(j, "\"op\":\"between\",\"value\":\"10\",\"value2\":\"20\"", "between splits on the comma");
    ASSERT_CONTAINS(j, "\"op\":\"in\",\"value\":[\"a\",\"b\",\"c\"]", "in list trimmed, empties skipped");
    ASSERT_CONTAINS(j, "\"value\":\"x\\\",\\\"op\\\":\\\"neq\"", "an injected criterion stays one string value");
    ASSERT_CONTAINS(j, "{\"field\":\"gone\",\"op\":\"exists\"}", "exists has no value");
    ASSERT_TRUE(j[0] == '[' && j[strlen(j) - 1] == ']', "array");
    free(j);

    /* A value far beyond the old fixed buffers is kept whole. */
    char *big = malloc(20001);
    memset(big, 'x', 20000); big[20000] = '\0';
    const char *bf[] = { "f" }, *bo[] = { "eq" }, *bv[] = { big };
    j = cli_pack_criteria(1, bf, bo, bv);
    ASSERT_TRUE(j && strlen(j) > 20000, "long value not truncated");
    free(j); free(big);

    j = cli_pack_criteria(0, f, o, v);
    ASSERT_TRUE(j && strcmp(j, "[]") == 0, "no criteria -> []");
    free(j);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-pack-criteria", test_cli_pack_criteria)

static int test_cli_value_object_and_keys(void) {
    const char *n[] = { "a", "b\"q", "c", "d", "e" };
    const char *v[] = { "1", "two\\", "", CLI_NULL_TOKEN, CLI_EMPTY_TOKEN };
    char *j = cli_build_value_object(5, n, v);
    ASSERT_TRUE(j != NULL, "value object");
    if (j) {
        ASSERT_TRUE(strcmp(j, "{\"a\":\"1\",\"b\\\"q\":\"two\\\\\",\"d\":null,\"e\":\"\"}") == 0,
                    "empty skipped, <null> -> null, <empty> -> \"\", strings escaped");
        free(j);
    }
    j = cli_build_value_object(1, n, (const char *const[]){ "" });
    ASSERT_TRUE(j && strcmp(j, "{}") == 0, "all empty -> {}");
    free(j);

    const char *k[] = { "k\"1", "k\\2", "k3" };
    j = cli_build_keys_array(3, k);
    ASSERT_TRUE(j && strcmp(j, "[\"k\\\"1\",\"k\\\\2\",\"k3\"]") == 0, "keys escaped");
    free(j);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-value-object-keys", test_cli_value_object_and_keys)

static int test_cli_auth_and_members(void) {
    char *r = cli_inject_auth("{\"mode\":\"stats\"}", "tok");
    ASSERT_TRUE(r && strcmp(r, "{\"mode\":\"stats\",\"auth\":\"tok\"}") == 0, "auth appended");
    free(r);
    r = cli_inject_auth("{}", "t\"k\\");
    ASSERT_TRUE(r && strcmp(r, "{\"auth\":\"t\\\"k\\\\\"}") == 0, "empty object, token escaped");
    free(r);
    r = cli_inject_auth("{\"mode\":\"stats\"}  \n", "tok");
    ASSERT_TRUE(r && strcmp(r, "{\"mode\":\"stats\",\"auth\":\"tok\"}") == 0, "trailing whitespace tolerated");
    free(r);
    r = cli_inject_auth("not json", "tok");
    ASSERT_TRUE(r == NULL, "a request that cannot take the token is refused, never sent bare");
    r = cli_inject_auth("{\"mode\":\"stats\"}", "");
    ASSERT_TRUE(r && strcmp(r, "{\"mode\":\"stats\"}") == 0, "no token: plain copy");
    free(r);
    r = cli_json_add_member("{\"a\":1}", "\"explain\":true");
    ASSERT_TRUE(r && strcmp(r, "{\"a\":1,\"explain\":true}") == 0, "member added");
    free(r);
    ASSERT_TRUE(cli_json_add_member("[1]", "\"x\":1") == NULL, "arrays are not objects");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-auth-members", test_cli_auth_and_members)

static int test_cli_json_reader(void) {
    char out[64];
    const char *in = "\"a\\n\\t\\\"b\\\\ \\u00e9 \\u20ac \\ud83d\\ude00 \\u0000z\"";
    cli_json_unescape(in, strlen(in), out, sizeof(out));
    ASSERT_TRUE(strcmp(out, "a\n\t\"b\\ \xc3\xa9 \xe2\x82\xac \xf0\x9f\x98\x80 z") == 0, "escapes and \\u sequences decoded to UTF-8");
    cli_json_unescape("\"abcdefghij\"", 12, out, 6);
    ASSERT_TRUE(strcmp(out, "abcde") == 0, "output bounded, NUL-terminated");
    cli_json_unescape("42", 2, out, sizeof(out));
    ASSERT_TRUE(strcmp(out, "42") == 0, "non-string copied verbatim");
    cli_json_unescape(NULL, 7, out, sizeof(out));
    ASSERT_TRUE(out[0] == '\0', "NULL slice -> empty");

    char *u = cli_json_unescape_alloc("\"plain text\"", 12);
    ASSERT_TRUE(u && strcmp(u, "plain text") == 0, "alloc variant keeps every character");
    free(u);

    const char *obj = "{\"a\\\"b\":1,\"c\":{\"d\":[1,\"}\"]},\"e\":\"x\"}";
    size_t vl = 0;
    const char *v = cli_json_find_key(obj, "e", &vl);
    ASSERT_TRUE(v && vl == 3 && memcmp(v, "\"x\"", 3) == 0, "key after a key with an escaped quote and a nested value");
    v = cli_json_find_key(obj, "c", &vl);
    ASSERT_TRUE(v && vl == 13, "nested value skipped whole, bracket inside a string ignored");
    ASSERT_TRUE(cli_json_find_key(obj, "zz", &vl) == NULL, "absent key");

    const char *s = "ab\\\"cd\" tail";
    const char *e = cli_json_str_end(s, s + strlen(s));
    ASSERT_TRUE(e && *e == '"' && e - s == 6, "string end honours backslash escapes");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-json-reader", test_cli_json_reader)
