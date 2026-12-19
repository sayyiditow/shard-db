/* Boundary-value regressions found by the 2026-12-19 indexed-type matrix
 * (docs/plans/audit-artifacts/AUD-S4-probe1.py): every case runs against an
 * indexed object and an unindexed twin and expects the same, correct count.
 *   - zero-valued ipv4 / ipv6 / uuid were treated as "absent" by the scan
 *     matcher, so eq/between never matched 0.0.0.0, :: or the nil UUID
 *   - BETWEEN ignored its bounds for time / ipv4 / ipv6 / uuid on the scan
 *     path, matched nothing for byte, and was unsupported for enum
 *   - open-ended index ranges (gt/gte/neq) cut off keys that start with four
 *     0xFF bytes and are longer (LONG_MAX, max timestamp, all-ff uuid/ipv6) */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct { const char *type, *lo, *mid, *hi; } BvCase;

static int bv_count(TestClient *tc, const char *obj, const char *crit) {
    char req[1024];
    snprintf(req, sizeof req,
             "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":[%s]}", obj, crit);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    int n = resp ? atoi(resp) : -1;
    if (resp && strstr(resp, "error")) n = -2;
    free(resp);
    return n;
}

static void bv_load(TestClient *tc, const char *obj, const char *type, int indexed,
                    const char *lo, const char *mid, const char *hi) {
    char req[2048], *resp = NULL;
    snprintf(req, sizeof req,
             "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
             "\"fields\":[\"f:%s\",\"g:int\"]%s}", obj, type,
             indexed ? ",\"indexes\":[\"f\"]" : "");
    tc_request(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof req,
             "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"%s\",\"records\":{"
             "\"lo\":{\"f\":%s,\"g\":0},\"mid\":{\"f\":%s,\"g\":1},\"hi\":{\"f\":%s,\"g\":2}}}",
             obj, lo, mid, hi);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":3", "boundary rows loaded");
    free(resp);
}

static int test_boundary_values_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp);

    /* type, lo (min / zero), mid, hi (max / all-ff) as JSON literals */
    static const BvCase cases[] = {
        { "ipv4",      "\"0.0.0.0\"", "\"127.0.0.1\"", "\"255.255.255.255\"" },
        { "ipv6",      "\"::\"", "\"::1\"", "\"ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff\"" },
        { "uuid",      "\"00000000-0000-0000-0000-000000000000\"",
                       "\"7fffffff-ffff-ffff-ffff-ffffffffffff\"",
                       "\"ffffffff-ffff-ffff-ffff-ffffffffffff\"" },
        { "time",      "\"00:00:00\"", "\"12:00:00\"", "\"23:59:59\"" },
        { "byte",      "0", "127", "255" },
        { "long",      "-9223372036854775808", "0", "9223372036854775807" },
        { "timestamp", "0", "1700000000000", "9223372036854775807" },
        { "enum(a,b,c)", "\"a\"", "\"b\"", "\"c\"" },
    };
    for (size_t i = 0; i < sizeof cases / sizeof *cases; i++) {
        const BvCase *c = &cases[i];
        char ix[32], sc[32], crit[512];
        snprintf(ix, sizeof ix, "ix%zu", i);
        snprintf(sc, sizeof sc, "sc%zu", i);
        bv_load(tc, ix, c->type, 1, c->lo, c->mid, c->hi);
        bv_load(tc, sc, c->type, 0, c->lo, c->mid, c->hi);
        const char *objs[2] = { ix, sc };
        for (int k = 0; k < 2; k++) {
            const char *o = objs[k];
            snprintf(crit, sizeof crit, "{\"field\":\"f\",\"op\":\"eq\",\"value\":%s}", c->lo);
            ASSERT_EQ_INT(bv_count(tc, o, crit), 1, "eq on the minimum / zero value matches its row");
            snprintf(crit, sizeof crit, "{\"field\":\"f\",\"op\":\"gte\",\"value\":%s}", c->lo);
            ASSERT_EQ_INT(bv_count(tc, o, crit), 3, "gte min sees every row incl. the maximum");
            snprintf(crit, sizeof crit, "{\"field\":\"f\",\"op\":\"gt\",\"value\":%s}", c->lo);
            ASSERT_EQ_INT(bv_count(tc, o, crit), 2, "gt min sees mid and maximum");
            snprintf(crit, sizeof crit, "{\"field\":\"f\",\"op\":\"between\",\"value\":[%s,%s]}", c->lo, c->mid);
            ASSERT_EQ_INT(bv_count(tc, o, crit), 2, "between min..mid is exactly lo and mid");
            snprintf(crit, sizeof crit, "{\"field\":\"f\",\"op\":\"between\",\"value\":[%s,%s]}", c->mid, c->hi);
            ASSERT_EQ_INT(bv_count(tc, o, crit), 2, "between mid..max is exactly mid and hi");
        }
    }
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-boundary-values", test_boundary_values_run)
