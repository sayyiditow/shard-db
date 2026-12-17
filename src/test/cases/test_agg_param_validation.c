/* src/test/cases/test_agg_param_validation.c
 * AG-4 / D5: strict aggregate parameter and spec validation on the JSON
 * and NQL entry points, plus acceptance of the documented valid forms.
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

static void expect_err(TestClient *tc, const char *tail,
                       const char *needle, const char *desc) {
    size_t cap = strlen(tail) + 256;
    char *req = malloc(cap);
    if (!req) { ASSERT_TRUE(0, "alloc req"); return; }
    snprintf(req, cap,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"t\",%s}", tail);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(req);
    int ok = resp && strncmp(resp, "{\"error\":", 9) == 0 &&
             (!needle || strstr(resp, needle) != NULL);
    char msg[512];
    snprintf(msg, sizeof(msg), "%s (needle=%s got=%.300s)", desc,
             needle ? needle : "(error)", resp ? resp : "(null)");
    ASSERT_TRUE(ok, msg);
    free(resp);
}

static void expect_ok(TestClient *tc, const char *tail,
                      const char *needle, const char *desc) {
    size_t cap = strlen(tail) + 256;
    char *req = malloc(cap);
    if (!req) { ASSERT_TRUE(0, "alloc req"); return; }
    snprintf(req, cap,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"t\",%s}", tail);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(req);
    int ok = resp && !strstr(resp, "\"error\"") &&
             (!needle || strstr(resp, needle) != NULL);
    char msg[512];
    snprintf(msg, sizeof(msg), "%s (needle=%s got=%.300s)", desc,
             needle ? needle : "(ok)", resp ? resp : "(null)");
    ASSERT_TRUE(ok, msg);
    free(resp);
}

static int test_agg_param_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"t\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"g:varchar:16\",\"v:varchar:16\",\"n:int\","
        "\"s:varchar:16\"],\"indexes\":[\"n\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create t");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"t\",\"records\":["
        "{\"key\":\"k1\",\"value\":{\"g\":\"a\",\"v\":\"x\",\"n\":1,\"s\":\"p\"}},"
        "{\"key\":\"k2\",\"value\":{\"g\":\"b\",\"v\":\"x\",\"n\":2,\"s\":\"q\"}},"
        "{\"key\":\"k3\",\"value\":{\"g\":\"a\",\"v\":\"y\",\"n\":3,\"s\":\"r\"}}"
        "]}", &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":3", "seed t");
    free(resp); resp = NULL;

    const char *agg_c = "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]";

    /* ---- limit ---- */
    const char *bad_limits[] = { "-1", "\"x\"", "1.5", "true", "null", "[1]", NULL };
    for (int i = 0; bad_limits[i]; i++) {
        char tail[512];
        snprintf(tail, sizeof(tail),
            "\"group_by\":[\"g\"],%s,\"limit\":%s", agg_c, bad_limits[i]);
        expect_err(tc, tail, "limit must be a non-negative integer",
                   "limit type rejection");
    }
    {
        char tail[512];
        snprintf(tail, sizeof(tail),
            "\"group_by\":[\"g\"],%s,\"limit\":3000000000", agg_c);
        expect_err(tc, tail, "limit out of range", "limit overflow");
    }

    /* ---- order ---- */
    const char *bad_orders[] = { "\"sideways\"", "5", "null", "\"\"", NULL };
    for (int i = 0; bad_orders[i]; i++) {
        char tail[512];
        snprintf(tail, sizeof(tail),
            "\"group_by\":[\"g\"],%s,\"order_by\":\"c\",\"order\":%s",
            agg_c, bad_orders[i]);
        expect_err(tc, tail, "order must be asc or desc", "order rejection");
    }

    /* ---- format ---- */
    const char *bad_formats[] = { "\"xml\"", "\"dict\"", "5", NULL };
    for (int i = 0; bad_formats[i]; i++) {
        char tail[512];
        snprintf(tail, sizeof(tail),
            "\"group_by\":[\"g\"],%s,\"format\":%s", agg_c, bad_formats[i]);
        expect_err(tc, tail, "format must be rows or csv", "format rejection");
    }

    /* ---- delimiter ---- */
    expect_err(tc,
        "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"format\":\"csv\",\"delimiter\":\"ab\"",
        "delimiter must be a single character", "delimiter two chars");
    expect_err(tc,
        "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"format\":\"csv\",\"delimiter\":\"\\\"\"",
        "delimiter must be a single character", "delimiter quote");
    expect_err(tc,
        "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"format\":\"csv\",\"delimiter\":\"\"",
        "delimiter must be a single character", "delimiter empty");

    /* ---- total / explain strict booleans ---- */
    const char *bad_bools[] = { "\"yes\"", "null", "5", NULL };
    for (int i = 0; bad_bools[i]; i++) {
        char tail[512];
        snprintf(tail, sizeof(tail), "\"group_by\":[\"g\"],%s,\"total\":%s",
                 agg_c, bad_bools[i]);
        expect_err(tc, tail, "total must be true or false", "total strict");
        snprintf(tail, sizeof(tail), "\"group_by\":[\"g\"],%s,\"explain\":%s",
                 agg_c, bad_bools[i]);
        expect_err(tc, tail, "explain must be true or false", "explain strict");
    }
    /* Validation runs before the explain branch. */
    expect_err(tc,
        "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"limit\":-1,\"explain\":true",
        "limit must be a non-negative integer",
        "limit validated before explain branch");
    expect_err(tc,
        "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"total\":\"yes\",\"explain\":true",
        "total must be true or false",
        "total validated before explain branch");

    /* ---- group_by shape ---- */
    const char *bad_groups[] = {
        "\"group_by\":{}", "\"group_by\":5", "\"group_by\":[\"g\",\"g\"]",
        "\"group_by\":[\"\"]", "\"group_by\":[1]", "\"group_by\":\"\"",
        "\"group_by\":null", NULL
    };
    for (int i = 0; bad_groups[i]; i++) {
        char tail[512];
        snprintf(tail, sizeof(tail),
            "%s,\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
            bad_groups[i]);
        expect_err(tc, tail, "group_by must be an array of unique field names",
                   "group_by shape rejection");
    }

    /* ---- aggregates shape / entry errors ---- */
    expect_err(tc, "\"group_by\":[\"g\"]", "Missing aggregates",
               "missing aggregates");
    expect_err(tc, "\"aggregates\":{}", "aggregates must be an array",
               "aggregates object");
    expect_err(tc, "\"aggregates\":\"count\"", "aggregates must be an array",
               "aggregates string");
    expect_err(tc, "\"aggregates\":[]", "No valid aggregates",
               "empty aggregates");
    expect_err(tc, "\"aggregates\":[{\"field\":\"n\",\"alias\":\"x\"}]",
               "aggregate spec requires fn", "entry missing fn");
    {
        char *big = malloc(2048);
        size_t off = (size_t)snprintf(big, 2048,
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\",\"pad\":\"");
        for (int i = 0; i < 1100; i++) big[off++] = 'x';
        snprintf(big + off, 2048 - off, "\"}]");
        expect_err(tc, big, "too long", "over-long spec object rejected");
        free(big);
    }

    /* ---- per-function field requirements ---- */
    const char *fns[] = { "sum", "avg", "min", "max", NULL };
    for (int i = 0; fns[i]; i++) {
        char tail[256];
        snprintf(tail, sizeof(tail),
                 "\"aggregates\":[{\"fn\":\"%s\",\"alias\":\"x\"}]", fns[i]);
        char needle[128];
        snprintf(needle, sizeof(needle), "aggregate %s requires a field", fns[i]);
        expect_err(tc, tail, needle, "fn without field rejected");
    }

    /* ---- alias rules ---- */
    expect_err(tc, "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"\"}]",
               "aggregate alias must not be empty", "empty alias");
    expect_err(tc,
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"c\"}]",
        "duplicate aggregate alias 'c'", "duplicate explicit alias");
    expect_err(tc, "\"aggregates\":[{\"fn\":\"count\"},{\"fn\":\"count\"}]",
               "duplicate aggregate alias 'count'", "duplicate derived alias");
    expect_err(tc,
        "\"group_by\":[\"g\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"g\"}]",
        "alias 'g' collides with a group_by field",
        "alias collides with group field");
    expect_err(tc,
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"a\\\"b\"}]",
        "alias contains an unsupported character", "alias quote");
    expect_err(tc,
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"a\\\\b\"}]",
        "alias contains an unsupported character", "alias backslash");
    expect_err(tc,
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"a\\u0001b\"}]",
        "alias contains an unsupported character", "alias control char");
    {
        char *big = malloc(512);
        size_t off = (size_t)snprintf(big, 512,
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"");
        for (int i = 0; i < 300; i++) big[off++] = 'a';
        snprintf(big + off, 512 - off, "\"}]");
        expect_err(tc, big, "aggregate alias too long (max 255 bytes)",
                   "alias too long");
        free(big);
    }

    /* A '}' inside a string is part of the value, not the spec end. */
    expect_ok(tc, "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"a}b\"}]",
              "\"a}b\":3", "brace inside alias string parsed string-aware");
    /* A raw control byte in an alias is rejected. */
    expect_err(tc, "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"a\001b\"}]",
               "alias contains an unsupported character", "alias raw control byte");
    /* Unknown fn echoes a sanitised name (quotes cannot break the reply). */
    expect_err(tc, "\"aggregates\":[{\"fn\":\"zz\"}]",
               "unknown aggregate function 'zz'", "unknown fn");
    expect_err(tc, "\"aggregates\":[{\"fn\":\"a\\\"b\"}]",
               "unknown aggregate function 'a??b'", "unknown fn echo sanitised");
    /* 256-byte group_by member is an error, not a silent cut. */
    {
        char *big = malloc(600);
        size_t off = (size_t)snprintf(big, 600, "\"group_by\":[\"");
        for (int i = 0; i < 256; i++) big[off++] = 'g';
        snprintf(big + off, 600 - off,
                 "\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]");
        expect_err(tc, big, NULL, "256-byte group_by member rejected");
        free(big);
    }
    /* Scan path (criteria): a known typed field in order_by without
       group_by is ignored, not an error. */
    expect_ok(tc, "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"2\"}],"
                  "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"s\"}],"
                  "\"order_by\":\"s\"",
              "\"s\":5", "scan path order_by alias without group_by");
    expect_ok(tc, "\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"p\"}],"
                  "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"s2\"}],"
                  "\"order_by\":\"v\"",
              "\"s2\":1", "scan path known field order_by without group_by");

    /* ---- order_by rules ---- */
    expect_err(tc,
        "\"group_by\":[\"g\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"zz\"",
        "unknown field 'zz' in order_by", "unknown order_by with group_by");
    expect_err(tc,
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"zz\"",
        "unknown field 'zz' in order_by", "unknown order_by without group_by");
    expect_err(tc,
        "\"group_by\":[\"g\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"n\"",
        "order_by 'n' is not a group_by field or aggregate alias",
        "known field not in group_by");

    /* ---- NQL errors ---- */
    {
        tc_request(tc, "aggregate a t sum()", &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") &&
                    strstr(resp, "aggregate sum requires a field"),
                    "NQL sum() without field errors");
        free(resp); resp = NULL;
        tc_request(tc, "aggregate a t count() --order-by zz", &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") &&
                    strstr(resp, "unknown field 'zz' in order_by"),
                    "NQL unknown --order-by errors on no-group count");
        free(resp); resp = NULL;
        tc_request(tc, "aggregate a t count(),count()", &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") &&
                    strstr(resp, "duplicate aggregate alias 'count'"),
                    "NQL duplicate derived aliases error");
        free(resp); resp = NULL;
        tc_request(tc, "aggregate a t count() --group-by g,g", &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") &&
                    strstr(resp, "group_by must be an array of unique field names"),
                    "NQL duplicate --group-by errors");
        free(resp); resp = NULL;
    }

    /* ---- positive forms ---- */
    expect_ok(tc, "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"limit\":0", "\"c\":2", "limit:0 accepted");
    expect_ok(tc, "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"format\":\"rows\"", "\"g\":\"a\"", "format rows accepted");
    expect_ok(tc, "\"group_by\":[\"g\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"format\":\"csv\",\"delimiter\":\"\\t\"", "c\n", "format csv tab accepted");
    expect_ok(tc, "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\"}]",
              "\"sum_n\":6", "absent alias defaults to fn_field");
    expect_ok(tc, "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"total\":\"true\"", "\"total\":1", "total string true accepted");
    expect_ok(tc, "\"group_by\":\"v\","
                  "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
              "\"v\":\"x\"", "single-string group_by accepted");
    expect_ok(tc, "\"group_by\":[],"
                  "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
              "\"c\":3", "empty array group_by accepted");
    /* Without group_by a known typed field in order_by is ignored on every path. */
    expect_ok(tc, "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"order_by\":\"n\"",
              "\"c\":3", "known order_by field ignored without group_by");
    expect_ok(tc, "\"group_by\":[\"g\"],"
                  "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
                  "\"order_by\":\"c\",\"order\":\"DESC\"",
              "\"c\":2", "order DESC accepted");

    tc_request(tc, "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"t\"}", &resp);
    ASSERT_EQ_STR(resp, "3\n", "daemon healthy after validation cases");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-agg-param-validation", test_agg_param_validation_run)
