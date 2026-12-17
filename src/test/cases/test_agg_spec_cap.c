/* src/test/cases/test_agg_spec_cap.c
 * AG-3 / D1: aggregate spec cap. More than MAX_AGG_SPECS (32) specs must
 * answer {"error":"too many aggregates (max 32)"} on both the JSON and NQL
 * entry points, before any fixed array sized by MAX_AGG_SPECS is touched.
 * 32 distinct-alias specs still succeed and the daemon keeps serving.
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

static char *build_sum_specs(int n, const char *field) {
    size_t cap = (size_t)n * 64 + 8;
    char *out = malloc(cap);
    if (!out) return NULL;
    size_t off = 0;
    off += (size_t)snprintf(out + off, cap - off, "[");
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(out + off, cap - off,
            "%s{\"fn\":\"sum\",\"field\":\"%s\",\"alias\":\"a%d\"}",
            i ? "," : "", field, i);
    }
    snprintf(out + off, cap - off, "]");
    return out;
}

static char *build_nql_aggs(int n) {
    size_t cap = (size_t)n * 32 + 64;
    char *out = malloc(cap);
    if (!out) return NULL;
    size_t off = 0;
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(out + off, cap - off, "%ssum(f%d)",
                                i ? "," : "", i);
    }
    out[off] = '\0';
    return out;
}

static int test_agg_spec_cap_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp);
    free(resp); resp = NULL;

    char fields[4096];
    size_t foff = 0;
    foff += (size_t)snprintf(fields + foff, sizeof(fields) - foff,
                             "[\"n:int\"");
    for (int i = 0; i < 33; i++)
        foff += (size_t)snprintf(fields + foff, sizeof(fields) - foff,
                                 ",\"f%d:int\"", i);
    snprintf(fields + foff, sizeof(fields) - foff, "]");
    char req[8192];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"cap\","
        "\"splits\":8,\"max_key\":16,\"fields\":%s,\"indexes\":[\"n\"]}",
        fields);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create cap object");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"cap\",\"key\":\"k1\","
        "\"value\":{\"n\":3}}", &resp);

    /* 40 distinct-alias sum specs on one indexed int field, no criteria:
       reaches the no-criteria stack arrays on the base build. */
    {
        char *specs = build_sum_specs(40, "n");
        ASSERT_NOT_NULL(specs, "alloc 40 specs");
        if (specs) {
            size_t rcap = strlen(specs) + 256;
            char *r = malloc(rcap);
            snprintf(r, rcap,
                "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"cap\","
                "\"aggregates\":%s}", specs);
            tc_request(tc, r, &resp);
            ASSERT_NOT_NULL(resp, "40-spec response");
            ASSERT_CONTAINS(resp, "\"error\":\"too many aggregates (max 32)\"",
                            "40 specs rejected with cap error");
            free(resp); resp = NULL;
            free(r); free(specs);
        }
    }

    /* 33 distinct-alias specs error. */
    {
        char *specs = build_sum_specs(33, "n");
        ASSERT_NOT_NULL(specs, "alloc 33 specs");
        if (specs) {
            size_t rcap = strlen(specs) + 256;
            char *r = malloc(rcap);
            snprintf(r, rcap,
                "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"cap\","
                "\"aggregates\":%s}", specs);
            tc_request(tc, r, &resp);
            ASSERT_NOT_NULL(resp, "33-spec response");
            ASSERT_CONTAINS(resp, "\"error\":\"too many aggregates (max 32)\"",
                            "33 specs rejected with cap error");
            free(resp); resp = NULL;
            free(r); free(specs);
        }
    }

    /* 500 distinct-alias specs error. */
    {
        char *specs = build_sum_specs(500, "n");
        ASSERT_NOT_NULL(specs, "alloc 500 specs");
        if (specs) {
            size_t rcap = strlen(specs) + 256;
            char *r = malloc(rcap);
            snprintf(r, rcap,
                "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"cap\","
                "\"aggregates\":%s}", specs);
            tc_request(tc, r, &resp);
            ASSERT_NOT_NULL(resp, "500-spec response");
            ASSERT_CONTAINS(resp, "\"error\":\"too many aggregates (max 32)\"",
                            "500 specs rejected with cap error");
            free(resp); resp = NULL;
            free(r); free(specs);
        }
    }

    /* 32 distinct-alias specs succeed. */
    {
        char *specs = build_sum_specs(32, "n");
        ASSERT_NOT_NULL(specs, "alloc 32 specs");
        if (specs) {
            size_t rcap = strlen(specs) + 256;
            char *r = malloc(rcap);
            snprintf(r, rcap,
                "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"cap\","
                "\"aggregates\":%s}", specs);
            tc_request(tc, r, &resp);
            ASSERT_NOT_NULL(resp, "32-spec response");
            ASSERT_TRUE(resp && !strstr(resp, "\"error\""),
                        "32 specs accepted");
            ASSERT_CONTAINS(resp, "\"a31\":3", "32-spec answer value");
            free(resp); resp = NULL;
            free(r); free(specs);
        }
    }

    /* NQL with 33 specs (one argv token, no spaces). */
    {
        char *aggs = build_nql_aggs(33);
        ASSERT_NOT_NULL(aggs, "alloc nql aggs");
        if (aggs) {
            size_t rcap = strlen(aggs) + 128;
            char *r = malloc(rcap);
            snprintf(r, rcap, "aggregate a cap %s", aggs);
            tc_request(tc, r, &resp);
            ASSERT_NOT_NULL(resp, "NQL 33-spec response");
            ASSERT_CONTAINS(resp, "\"error\":\"too many aggregates (max 32)\"",
                            "NQL 33 specs rejected with cap error");
            free(resp); resp = NULL;
            free(r); free(aggs);
        }
    }

    /* Daemon still serves afterwards. */
    tc_request(tc,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"cap\","
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]}", &resp);
    ASSERT_NOT_NULL(resp, "post-cap count response");
    ASSERT_CONTAINS(resp, "\"c\":1", "daemon healthy after cap errors");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-agg-spec-cap", test_agg_spec_cap_run)
