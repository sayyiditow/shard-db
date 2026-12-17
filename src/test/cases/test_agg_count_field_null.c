/* src/test/cases/test_agg_count_field_null.c
 * AG-5 / D2: whole-table count(field) must exclude NULL for every type,
 * and the encoded unset markers (empty varchar, all-zero calendar/time,
 * all-zero uuid). Numeric zero is a real value and counts. Indexed ix and
 * unindexed nx twins must agree on every route: whole-table, grouped,
 * criteria-filtered, multi-spec, total, CSV and NQL.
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

static const char *FIELDS =
    "[\"n:int\",\"sh:short\",\"l:long\",\"f:float\",\"d:double\","
    "\"m:numeric:10,2\",\"b:bool\",\"by:byte\",\"dt:date\","
    "\"dtt:datetime\",\"dtm:datetimems\",\"tm:time\",\"u:uuid\","
    "\"e:enum(a,b)\",\"ip:ipv4\",\"ip6:ipv6\",\"ts:timestamp\","
    "\"s:varchar:20\",\"g:varchar:8\",\"k:int\"]";

static const char *ALL_FIELDS[] = {
    "n","sh","l","f","d","m","b","by","dt","dtt","dtm","tm","u","e",
    "ip","ip6","ts","s","g","k", NULL
};

static int json_int_after(const char *resp, const char *key, long long *out) {
    if (!resp) return -1;
    char pat[64];
    snprintf(pat, sizeof(pat), "\"%s\":", key);
    const char *p = strstr(resp, pat);
    if (!p) return -1;
    p += strlen(pat);
    if (*p == 'n' && strncmp(p, "null", 4) == 0) return -1;
    char *end = NULL;
    long long v = strtoll(p, &end, 10);
    if (end == p) return -1;
    *out = v;
    return 0;
}

static long long sum_c_occurrences(const char *resp) {
    if (!resp) return -1;
    long long total = 0;
    const char *p = resp;
    while ((p = strstr(p, "\"c\":")) != NULL) {
        p += 4;
        char *end = NULL;
        long long v = strtoll(p, &end, 10);
        if (end == p) return -1;
        total += v;
        p = end;
    }
    return total;
}

static void build_records(char **out) {
    size_t cap = 200000;
    char *buf = malloc(cap);
    if (!buf) { *out = NULL; return; }
    size_t off = 0;
    off += (size_t)snprintf(buf + off, cap - off, "[");
    for (int i = 0; i < 100; i++) {
        if (i < 40) {
            const char *vals;
            if (i == 0) {
                vals = "\"n\":0,\"sh\":0,\"l\":0,\"f\":0,\"d\":0,"
                       "\"m\":\"0.00\",\"b\":false,\"by\":0,\"dt\":20240101,"
                       "\"dtt\":20240101010101,\"dtm\":20240101010101123,"
                       "\"tm\":\"01:02:03\","
                       "\"u\":\"11111111-1111-1111-1111-111111111111\","
                       "\"e\":\"a\",\"ip\":\"1.2.3.4\",\"ip6\":\"::1\","
                       "\"ts\":0,\"s\":\"v\",\"g\":\"gg\"";
            } else {
                vals = "\"n\":5,\"sh\":5,\"l\":5,\"f\":1.5,\"d\":2.5,"
                       "\"m\":\"3.00\",\"b\":true,\"by\":5,\"dt\":20240101,"
                       "\"dtt\":20240101010101,\"dtm\":20240101010101123,"
                       "\"tm\":\"01:02:03\","
                       "\"u\":\"11111111-1111-1111-1111-111111111111\","
                       "\"e\":\"a\",\"ip\":\"1.2.3.4\",\"ip6\":\"::1\","
                       "\"ts\":1700000000000,\"s\":\"v\",\"g\":\"gg\"";
            }
            off += (size_t)snprintf(buf + off, cap - off,
                "%s{\"key\":\"r%03d\",\"value\":{\"k\":%d,%s}}",
                i ? "," : "", i, i % 7, vals);
        } else {
            off += (size_t)snprintf(buf + off, cap - off,
                "%s{\"key\":\"r%03d\",\"value\":{\"k\":%d}}",
                i ? "," : "", i, i % 7);
        }
    }
    snprintf(buf + off, cap - off, "]");
    *out = buf;
}

static int run_on_object(TestClient *tc, const char *obj,
                         const char *records) {
    char *resp = NULL;
    char req[2048];
    size_t ins_cap = strlen(records) + 256;
    char *ins = malloc(ins_cap);
    ASSERT_NOT_NULL(ins, "alloc bulk request");
    if (!ins) return -1;
    snprintf(ins, ins_cap,
        "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\","
        "\"records\":%s}", obj, records);
    tc_request(tc, ins, &resp);
    free(ins);
    ASSERT_NOT_NULL(resp, "bulk insert response");
    ASSERT_CONTAINS(resp, "\"inserted\":100", "bulk inserted 100");
    free(resp); resp = NULL;

    for (int fi = 0; ALL_FIELDS[fi]; fi++) {
        const char *f = ALL_FIELDS[fi];
        long long expected = strcmp(f, "k") == 0 ? 100 : 40;
        char msg[256];

        /* whole-table count(field) */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        long long got = -1;
        ASSERT_EQ_INT(json_int_after(resp, "c", &got), 0, "whole parse");
        snprintf(msg, sizeof(msg), "%s whole-table count(%s)", obj, f);
        ASSERT_EQ_INT(got, expected, msg);
        free(resp); resp = NULL;

        /* grouped sum */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"group_by\":[\"k\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        long long gsum = sum_c_occurrences(resp);
        snprintf(msg, sizeof(msg), "%s grouped sum count(%s)", obj, f);
        ASSERT_EQ_INT(gsum, expected, msg);
        free(resp); resp = NULL;

        /* criteria k >= 0 */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"k\",\"op\":\"gte\",\"value\":\"0\"}],"
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        got = -1;
        ASSERT_EQ_INT(json_int_after(resp, "c", &got), 0, "criteria parse");
        snprintf(msg, sizeof(msg), "%s criteria count(%s)", obj, f);
        ASSERT_EQ_INT(got, expected, msg);
        free(resp); resp = NULL;

        /* count mode with exists criterion */
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"%s\",\"op\":\"exists\"}]}", obj, f);
        tc_request(tc, req, &resp);
        long long ex = resp ? strtoll(resp, NULL, 10) : -1;
        snprintf(msg, sizeof(msg), "%s count exists(%s)", obj, f);
        ASSERT_EQ_INT(ex, expected, msg);
        free(resp); resp = NULL;

        /* multi-spec whole-table count(field) + count(*) */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"},"
            "{\"fn\":\"count\",\"alias\":\"all\"}]}", obj, f);
        tc_request(tc, req, &resp);
        long long cval = -1, allval = -1;
        ASSERT_EQ_INT(json_int_after(resp, "c", &cval), 0, "multi c parse");
        ASSERT_EQ_INT(json_int_after(resp, "all", &allval), 0, "multi all parse");
        snprintf(msg, sizeof(msg), "%s multi-spec count(%s)", obj, f);
        ASSERT_EQ_INT(cval, expected, msg);
        ASSERT_EQ_INT(allval, 100, "multi-spec count(*)");
        free(resp); resp = NULL;

        /* total wrapper */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"total\":true,"
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        got = -1;
        json_int_after(resp, "c", &got);
        snprintf(msg, sizeof(msg), "%s total count(%s)", obj, f);
        ASSERT_EQ_INT(got, expected, msg);
        ASSERT_CONTAINS(resp, "\"total\":1", "total wrapper present");
        free(resp); resp = NULL;

        /* CSV */
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"format\":\"csv\","
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        char expr[64];
        snprintf(expr, sizeof(expr), "c\n%lld\n", expected);
        snprintf(msg, sizeof(msg), "%s CSV count(%s)", obj, f);
        ASSERT_CONTAINS(resp, expr, msg);
        free(resp); resp = NULL;
    }

    /* NQL count(n) */
    snprintf(req, sizeof(req), "aggregate a %s count(n)", obj);
    tc_request(tc, req, &resp);
    long long got = -1;
    ASSERT_EQ_INT(json_int_after(resp, "count_n", &got), 0, "NQL parse");
    char nmsg[128];
    snprintf(nmsg, sizeof(nmsg), "%s NQL count(n)", obj);
    ASSERT_EQ_INT(got, 40, nmsg);
    free(resp); resp = NULL;

    return 0;
}

/* Separate zero/empty-marker phase: a record whose only non-NULL values are
   the encoded unset markers (empty varchar, midnight time, all-zero uuid;
   omitted calendar fields) must not contribute to count(field). */
static void run_marker_object(TestClient *tc, const char *obj) {
    char *resp = NULL;
    char req[2048];
    size_t ins_cap = 2048;
    char *ins = malloc(ins_cap);
    if (!ins) { ASSERT_NOT_NULL(ins, "alloc marker records"); return; }
    snprintf(ins, ins_cap,
        "%s", "[{\"key\":\"m0\",\"value\":{\"k\":0,\"n\":0,\"sh\":0,\"l\":0,"
              "\"f\":0,\"d\":0,\"m\":\"0.00\",\"b\":false,\"by\":0,"
              "\"dt\":20240101,\"dtt\":20240101010101,"
              "\"dtm\":20240101010101123,\"tm\":\"01:02:03\","
              "\"u\":\"11111111-1111-1111-1111-111111111111\","
              "\"e\":\"a\",\"ip\":\"1.2.3.4\",\"ip6\":\"::1\",\"ts\":0,"
              "\"s\":\"v\",\"g\":\"gg\"}},"
              "{\"key\":\"m1\",\"value\":{\"k\":1,\"s\":\"\","
              "\"tm\":\"00:00:00\","
              "\"u\":\"00000000-0000-0000-0000-000000000000\"}},"
              "{\"key\":\"m2\",\"value\":{\"k\":2}}]");
    char *full = malloc(strlen(ins) + 256);
    snprintf(full, strlen(ins) + 256,
        "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\","
        "\"records\":%s}", obj, ins);
    tc_request(tc, full, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":3", "marker object inserted");
    free(resp); resp = NULL;
    free(full); free(ins);

    for (int fi = 0; ALL_FIELDS[fi]; fi++) {
        const char *f = ALL_FIELDS[fi];
        long long expected = strcmp(f, "k") == 0 ? 3 : 1;
        char msg[256];

        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        long long got = -1;
        json_int_after(resp, "c", &got);
        snprintf(msg, sizeof(msg), "%s marker whole-table count(%s)", obj, f);
        ASSERT_EQ_INT(got, expected, msg);
        free(resp); resp = NULL;

        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"group_by\":[\"k\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        long long gsum = sum_c_occurrences(resp);
        snprintf(msg, sizeof(msg), "%s marker grouped sum count(%s)", obj, f);
        ASSERT_EQ_INT(gsum, expected, msg);
        free(resp); resp = NULL;

        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"k\",\"op\":\"gte\",\"value\":\"0\"}],"
            "\"aggregates\":[{\"fn\":\"count\",\"field\":\"%s\",\"alias\":\"c\"}]}",
            obj, f);
        tc_request(tc, req, &resp);
        got = -1;
        json_int_after(resp, "c", &got);
        snprintf(msg, sizeof(msg), "%s marker criteria count(%s)", obj, f);
        ASSERT_EQ_INT(got, expected, msg);
        free(resp); resp = NULL;
    }
}

static int test_agg_count_field_null_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp);
    free(resp); resp = NULL;
    char req[4096];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ix\","
        "\"splits\":8,\"max_key\":12,\"fields\":%s,"
        "\"indexes\":[\"n\",\"l\",\"d\",\"m\",\"e\",\"b\",\"dt\",\"s\"]}",
        FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create ix");
    free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"nx\","
        "\"splits\":8,\"max_key\":12,\"fields\":%s}", FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create nx");
    free(resp); resp = NULL;

    /* Marker-twins for the separate zero/empty-marker phase. */
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ixm\","
        "\"splits\":8,\"max_key\":12,\"fields\":%s,"
        "\"indexes\":[\"n\",\"l\",\"d\",\"m\",\"e\",\"b\",\"dt\",\"s\"]}",
        FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create ixm");
    free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"nxm\","
        "\"splits\":8,\"max_key\":12,\"fields\":%s}", FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create nxm");
    free(resp); resp = NULL;

    char *records = NULL;
    build_records(&records);
    ASSERT_NOT_NULL(records, "build records");
    if (records) {
        run_on_object(tc, "ix", records);
        run_on_object(tc, "nx", records);
        free(records);
    }
    run_marker_object(tc, "ixm");
    run_marker_object(tc, "nxm");

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-agg-count-field-null", test_agg_count_field_null_run)
