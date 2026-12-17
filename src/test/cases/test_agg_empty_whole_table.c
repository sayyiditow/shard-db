/* src/test/cases/test_agg_empty_whole_table.c
 * AG-2 / D3: a whole-table aggregate (no group_by, no having) over zero
 * matching records emits exactly one row (count 0, sum 0 at declared scale,
 * avg/min/max null), JSON and CSV, with and without total, identically for
 * indexed and unindexed objects. A group_by over no match stays [].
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

static int test_agg_empty_whole_table_run(void) {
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
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ix\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"m:numeric:10,2\",\"s:varchar:16\"],"
        "\"indexes\":[\"n\",\"m\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create ix");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"nx\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"m:numeric:10,2\",\"s:varchar:16\"]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create nx");
    free(resp); resp = NULL;

    for (const char *o = "ix"; o; o = strcmp(o, "ix") == 0 ? "nx" : NULL) {
        char req[1024];
        snprintf(req, sizeof(req),
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\","
            "\"records\":["
            "{\"key\":\"k1\",\"value\":{\"n\":1,\"m\":\"1.50\",\"s\":\"a\"}},"
            "{\"key\":\"k2\",\"value\":{\"n\":-2,\"m\":\"2.25\",\"s\":\"b\"}}"
            "]}", o);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"inserted\":2", "seed rows");
        free(resp); resp = NULL;
    }

    const char *aggs =
        "[{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"sn\"},"
        "{\"fn\":\"avg\",\"field\":\"n\",\"alias\":\"an\"},"
        "{\"fn\":\"min\",\"field\":\"n\",\"alias\":\"minn\"},"
        "{\"fn\":\"max\",\"field\":\"n\",\"alias\":\"maxn\"},"
        "{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"m\",\"alias\":\"sm\"},"
        "{\"fn\":\"min\",\"field\":\"s\",\"alias\":\"mins\"}]";
    const char *crit =
        "[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"9999\"}]";
    const char *want_json =
        "{\"sn\":0,\"an\":null,\"minn\":null,\"maxn\":null,\"c\":0,"
        "\"sm\":0.00,\"mins\":null}\n";
    const char *want_csv =
        "sn,an,minn,maxn,c,sm,mins\n"
        "0,0,0,0,0,0.00,\n";

    char r_ix[4096], r_nx[4096];
    char req[4096];
    /* JSON object (with and without total) */
    for (int tot = 0; tot < 2; tot++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":%s,\"aggregates\":%s%s}",
            "ix", crit, aggs, tot ? ",\"total\":true" : "");
        tc_request(tc, req, &resp);
        snprintf(r_ix, sizeof(r_ix), "%s", resp ? resp : "(null)");
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":%s,\"aggregates\":%s%s}",
            "nx", crit, aggs, tot ? ",\"total\":true" : "");
        tc_request(tc, req, &resp);
        snprintf(r_nx, sizeof(r_nx), "%s", resp ? resp : "(null)");
        free(resp); resp = NULL;

        ASSERT_EQ_STR(r_ix, r_nx, tot ? "total: ix == nx" : "json: ix == nx");
        if (!tot) {
            ASSERT_EQ_STR(r_ix, want_json, "empty whole-table JSON row");
        } else {
            char want[512];
            snprintf(want, sizeof(want),
                     "{\"rows\":{\"sn\":0,\"an\":null,\"minn\":null,"
                     "\"maxn\":null,\"c\":0,\"sm\":0.00,\"mins\":null},"
                     "\"total\":1}\n");
            ASSERT_EQ_STR(r_ix, want, "empty whole-table total row");
        }
    }

    /* CSV */
    for (const char *o = "ix"; o; o = strcmp(o, "ix") == 0 ? "nx" : NULL) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":%s,\"aggregates\":%s,\"format\":\"csv\"}",
            o, crit, aggs);
        tc_request(tc, req, &resp);
        if (strcmp(o, "ix") == 0)
            snprintf(r_ix, sizeof(r_ix), "%s", resp ? resp : "(null)");
        else
            snprintf(r_nx, sizeof(r_nx), "%s", resp ? resp : "(null)");
        ASSERT_EQ_STR(resp, want_csv, "empty whole-table CSV row");
        free(resp); resp = NULL;
    }
    ASSERT_EQ_STR(r_ix, r_nx, "CSV ix == nx");

    /* group_by over no match stays [] */
    for (const char *o = "ix"; o; o = strcmp(o, "ix") == 0 ? "nx" : NULL) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":%s,\"group_by\":[\"n\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]}", o, crit);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "[]", "group_by empty match stays []");
        ASSERT_TRUE(resp && !strstr(resp, "\"c\""), "no row emitted");
        free(resp); resp = NULL;
    }

    /* Regression cover for the other whole-table routes:
       (a) empty objects — indexed numeric fast paths and indexed calendar
           text min/max shortcut. */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"emp_i\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],"
        "\"indexes\":[\"n\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create emp_i");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"emp_dt\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"dt:date\"],"
        "\"indexes\":[\"dt\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create emp_dt");
    free(resp); resp = NULL;

    tc_request(tc,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"emp_i\","
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"s\"},"
        "{\"fn\":\"avg\",\"field\":\"n\",\"alias\":\"a\"},"
        "{\"fn\":\"min\",\"field\":\"n\",\"alias\":\"mn\"},"
        "{\"fn\":\"max\",\"field\":\"n\",\"alias\":\"mx\"}]}", &resp);
    ASSERT_EQ_STR(resp,
        "{\"c\":0,\"s\":0,\"a\":null,\"mn\":null,\"mx\":null}\n",
        "empty indexed numeric object row");
    free(resp); resp = NULL;

    tc_request(tc,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"emp_dt\","
        "\"aggregates\":[{\"fn\":\"min\",\"field\":\"dt\",\"alias\":\"mn\"},"
        "{\"fn\":\"max\",\"field\":\"dt\",\"alias\":\"mx\"}]}", &resp);
    ASSERT_EQ_STR(resp, "{\"mn\":null,\"mx\":null}\n",
                  "empty indexed calendar object row");
    free(resp); resp = NULL;

    /* (b) indexed numeric criteria matching no records: scalar emit route. */
    tc_request(tc,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"ix\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"9999\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"sn\"},"
        "{\"fn\":\"avg\",\"field\":\"n\",\"alias\":\"an\"},"
        "{\"fn\":\"min\",\"field\":\"n\",\"alias\":\"mn\"},"
        "{\"fn\":\"max\",\"field\":\"n\",\"alias\":\"mx\"}]}", &resp);
    ASSERT_EQ_STR(resp,
        "{\"c\":0,\"sn\":0,\"an\":null,\"mn\":null,\"mx\":null}\n",
        "indexed scalar empty row");
    free(resp); resp = NULL;

    /* Having with no group_by keeps its existing behaviour (having still
       filters the single bucket; no zero-bucket special case). */
    snprintf(req, sizeof(req),
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"ix\","
        "\"criteria\":%s,\"aggregates\":%s,"
        "\"having\":[{\"field\":\"c\",\"op\":\"gt\",\"value\":\"0\"}]}",
        crit, aggs);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "[]", "having drops empty-match bucket (unchanged)");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-agg-empty-whole-table", test_agg_empty_whole_table_run)
