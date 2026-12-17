/* src/test/cases/test_value_surrogate_pairs.c
 * FKE-2: JSON surrogate-pair escapes in record values decode to one 4-byte
 * UTF-8 code point; lone/mispaired surrogates are rejected.
 */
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

static int bytes_contain(const char *s, const char *needle, size_t nlen) {
    if (!s) return 0;
    size_t sl = strlen(s);
    if (nlen > sl) return 0;
    for (size_t i = 0; i + nlen <= sl; i++)
        if (memcmp(s + i, needle, nlen) == 0) return 1;
    return 0;
}
static int has_emoji_value(const char *resp) {
    if (!resp) return 0;
    static const char prefix[] = "\"g\":\"";
    static const unsigned char emoji[4] = { 0xF0, 0x9F, 0x98, 0x80 };
    const char *p = resp;
    while ((p = strstr(p, prefix)) != NULL) {
        p += sizeof(prefix) - 1;
        if ((unsigned char)p[0] == emoji[0] && (unsigned char)p[1] == emoji[1] &&
            (unsigned char)p[2] == emoji[2] && (unsigned char)p[3] == emoji[3] &&
            p[4] == '"')
            return 1;
    }
    return 0;
}
static int has_cesu8(const char *resp) {
    static const unsigned char hi[3] = { 0xED, 0xA0, 0xBD };
    static const unsigned char lo[3] = { 0xED, 0xB8, 0x80 };
    return bytes_contain(resp, (const char *)hi, 3) ||
           bytes_contain(resp, (const char *)lo, 3);
}
static void do_req(TestClient *tc, const char *q, char **resp) {
    *resp = NULL;
    tc_request(tc, q, resp);
}
static int test_value_surrogate_pairs_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r = NULL;
    do_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &r); free(r); r = NULL;
    do_req(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"surr\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"g:varchar:32\"],"
        "\"indexes\":[\"g\"]}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "surr object created");
    free(r); r = NULL;

    /* Insert with the JSON surrogate-pair escape spelling (ASCII-safe wire). */
    do_req(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"surr\","
        "\"key\":\"e1\",\"value\":{\"g\":\"\\ud83d\\ude00\"}}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"inserted\"", "insert surrogate-pair value");
    free(r); r = NULL;
    do_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"surr\",\"key\":\"e1\"}", &r);
    ASSERT_TRUE(has_emoji_value(r), "insert stores one 4-byte UTF-8 emoji");
    ASSERT_TRUE(!has_cesu8(r), "insert response has no CESU-8 surrogate bytes");
    free(r); r = NULL;

    /* Update with uppercase escapes. */
    do_req(tc,
        "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"surr\","
        "\"key\":\"e1\",\"value\":{\"g\":\"\\uD83D\\uDE00\"}}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"updated\"", "update surrogate-pair value");
    free(r); r = NULL;
    do_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"surr\",\"key\":\"e1\"}", &r);
    ASSERT_TRUE(has_emoji_value(r), "update stores 4-byte UTF-8 emoji");
    ASSERT_TRUE(!has_cesu8(r), "update response has no CESU-8 bytes");
    free(r); r = NULL;

    /* Bulk insert with the surrogate-pair escape. */
    do_req(tc,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"surr\","
        "\"records\":[{\"key\":\"e2\",\"value\":{\"g\":\"\\ud83d\\ude00\"}}]}", &r);
    ASSERT_CONTAINS(r, "\"inserted\":1", "bulk-insert surrogate-pair value");
    free(r); r = NULL;
    do_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"surr\",\"key\":\"e2\"}", &r);
    ASSERT_TRUE(has_emoji_value(r), "bulk-insert stores 4-byte UTF-8 emoji");
    ASSERT_TRUE(!has_cesu8(r), "bulk-insert response has no CESU-8 bytes");
    free(r); r = NULL;

    /* find on raw UTF-8 emoji and escaped spelling both match the same rows. */
    do_req(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"surr\","
        "\"criteria\":[{\"field\":\"g\",\"op\":\"eq\",\"value\":\"\xF0\x9F\x98\x80\"}]}", &r);
    ASSERT_CONTAINS(r, "\"key\":\"e1\"", "find raw emoji matches e1");
    ASSERT_CONTAINS(r, "\"key\":\"e2\"", "find raw emoji matches e2");
    free(r); r = NULL;
    do_req(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"surr\","
        "\"criteria\":[{\"field\":\"g\",\"op\":\"eq\",\"value\":\"\\ud83d\\ude00\"}]}", &r);
    ASSERT_CONTAINS(r, "\"key\":\"e1\"", "find escaped emoji matches e1");
    ASSERT_CONTAINS(r, "\"key\":\"e2\"", "find escaped emoji matches e2");
    free(r); r = NULL;

    /* Lone high, lone low, and high followed by non-low are invalid. */
    const char *bad_values[] = {
        "\\ud83d",           /* lone high */
        "\\ude00",           /* lone low */
        "\\ud83d\\u0041",    /* high followed by non-low escape */
        "\\ud83dX"           /* high followed by raw character */
    };
    for (size_t i = 0; i < sizeof(bad_values)/sizeof(bad_values[0]); i++) {
        char q[512];
        snprintf(q, sizeof(q),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"surr\","
            "\"key\":\"bad%zu\",\"value\":{\"g\":\"%s\"}}", i, bad_values[i]);
        do_req(tc, q, &r);
        ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "invalid"),
                    "lone/mispaired surrogate insert errors with invalid ...");
        ASSERT_TRUE(r && !strstr(r, "\"status\":\"inserted\""), "surrogate insert stores nothing");
        free(r); r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"surr\",\"key\":\"bad%zu\"}", i);
        do_req(tc, q, &r);
        ASSERT_CONTAINS(r, "\"error\"", "rejected surrogate row is absent");
        free(r); r = NULL;
    }
    /* Invalid update leaves the record unchanged. */
    do_req(tc,
        "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"surr\","
        "\"key\":\"e1\",\"value\":{\"g\":\"\\ud83d\"}}", &r);
    ASSERT_TRUE(r && strstr(r, "\"error\""), "lone surrogate update errors");
    free(r); r = NULL;
    do_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"surr\",\"key\":\"e1\"}", &r);
    ASSERT_TRUE(has_emoji_value(r), "failed surrogate update leaves value intact");
    free(r);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-value-surrogate-pairs", test_value_surrogate_pairs_run)
