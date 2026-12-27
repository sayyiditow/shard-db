/* src/test/cases/test_query_error_contracts.c
 * FC-14/16/15 / D6/D7/D11: count never answers 0 on budget, a find error
 * before the first row is one JSON error document (no envelope/header),
 * bitmap deferred-collector budget is an error, and timeout framing.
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
#include <errno.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#define EC_ROWS 50000

static void ec_load(TestClient *tc, const char *obj) {
    /* 250-row chunks keep each bulk request inside the 1 MiB test budget
     * now that the up-front reserve check counts engine memory too. */
    const int chunk = 250;
    char *body = malloc((size_t)chunk * 80 + 64);
    if (!body) return;
    for (int base = 0; base < EC_ROWS; base += chunk) {
        size_t off = 0;
        body[off++] = '{';
        for (int i = base; i < base + chunk && i < EC_ROWS; i++) {
            if (tu_appendf(body, (size_t)chunk * 80 + 64, &off,
                "%s\"k%05d\":{\"n\":%d,\"s\":\"%s\"}",
                i == base ? "" : ",", i, i % 1000,
                (i % 2 == 0) ? "alpha" : "beta") != 0) break;
        }
        body[off++] = '}';
        body[off] = '\0';
        char *req = malloc(off + 512);
        if (!req) break;
        snprintf(req, off + 512,
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\",\"records\":%s}",
            obj, body);
        char *resp = NULL;
        int trc = tc_request(tc, req, &resp);
        if (resp && strstr(resp, "\"error\"")) {
            TAP_DIAG("# ec_load %s chunk %d error: %.120s\n", obj, base, resp);
        }
        free(resp);
        free(req);
        if (trc != 0) break;
    }
    free(body);
}

static int count_error_occurrences(const char *s) {
    if (!s) return 0;
    int n = 0;
    while ((s = strstr(s, "{\"error\"")) != NULL) { n++; s += 8; }
    return n;
}

static void check_single_error(TestClient *tc, const char *req,
                               const char *needle, const char *forbidden,
                               const char *desc) {
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0 || !resp) {
        char d[256];
        snprintf(d, sizeof(d), "%s: request failed", desc);
        ASSERT_TRUE(0, d);
        free(resp);
        return;
    }
    char d[512];
    snprintf(d, sizeof(d), "%s: starts with error doc (got %.100s)", desc, resp);
    ASSERT_TRUE(resp[0] == '{' && strncmp(resp, "{\"error\":", 9) == 0, d);
    snprintf(d, sizeof(d), "%s: exactly one error doc", desc);
    ASSERT_EQ_INT(count_error_occurrences(resp), 1, d);
    if (needle) {
        snprintf(d, sizeof(d), "%s: contains %s", desc, needle);
        ASSERT_CONTAINS(resp, needle, d);
    }
    if (forbidden) {
        snprintf(d, sizeof(d), "%s: has no %s", desc, forbidden);
        ASSERT_TRUE(strstr(resp, forbidden) == NULL, d);
    }
    free(resp);
}

static long parse_count_resp(const char *resp) {
    if (!resp) return -1;
    char *end = NULL;
    long v = strtol(resp, &end, 10);
    if (end == resp) return -1;
    return v;
}

static int total_is_zero(const char *resp) {
    if (!resp) return 1;
    const char *t = strstr(resp, "\"total\":");
    return t && strncmp(t, "\"total\":0", 9) == 0 &&
           (t[9] == '\0' || t[9] == '\n' || t[9] == ',' || t[9] == '}');
}

static TestEnv *g_ec_env;
static void run_core_contracts(TestClient *tc) {
    char *resp = NULL;
    char req[4096];

    /* (a) count over a single-leaf candidate set > QUERY_BUFFER_MB must not
       answer 0. */
    const char *count_reqs[] = {
        "[{\"field\":\"n\",\"op\":\"lt\",\"value\":\"45000\"}]",
        "[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"0\"},{\"field\":\"n\",\"op\":\"lt\",\"value\":\"45000\"}]",
    };
    const char *count_desc[] = { "n lt 45000", "same-field range pair" };
    for (int i = 0; i < 2; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_ix\",\"criteria\":%s}",
            count_reqs[i]);
        tc_request(tc, req, &resp);
        char d[128];
        snprintf(d, sizeof(d), "count %s indexed == 50000 (got %.80s)",
                 count_desc[i], resp ? resp : "(null)");
        ASSERT_EQ_INT(parse_count_resp(resp), 50000, d);
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_no\",\"criteria\":%s}",
            count_reqs[i]);
        tc_request(tc, req, &resp);
        snprintf(d, sizeof(d), "count %s unindexed == 50000", count_desc[i]);
        ASSERT_EQ_INT(parse_count_resp(resp), 50000, d);
        free(resp); resp = NULL;
    }
    /* large IN form > buffer: 1000 values each present on many rows */
    {
        size_t cap = 20000;
        char *crit = malloc(cap);
        size_t off = 0;
        if (crit) {
            (void)tu_appendf(crit, cap, &off,
                "[{\"field\":\"n\",\"op\":\"in\",\"value\":[");
            for (int i = 0; i < 1000; i++)
                (void)tu_appendf(crit, cap, &off, "%s%d", i ? "," : "", i);
            (void)tu_appendf(crit, cap, &off, "]}]");
        }
        if (crit) {
            char *req2 = malloc(off + 256);
            if (req2) {
                snprintf(req2, off + 256,
                    "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_ix\","
                    "\"criteria\":%s}", crit);
                tc_request(tc, req2, &resp);
                char d[160];
                snprintf(d, sizeof(d), "count n in 1000 values indexed == 50000 (got %.80s)",
                         resp ? resp : "(null)");
                ASSERT_EQ_INT(parse_count_resp(resp), 50000, d);
                free(resp); resp = NULL;
                free(req2);
            }
            free(crit);
        }
    }

    /* (b) unordered find total:true never prints total:0 (true total or null) */
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"lt\",\"value\":\"45000\"}],"
        "\"limit\":1,\"total\":true}", &resp);
    {
        char d[256];
        snprintf(d, sizeof(d), "find total:true not total:0 (got %.120s)",
                 resp ? resp : "(null)");
        ASSERT_TRUE(resp && !total_is_zero(resp), d);
        snprintf(d, sizeof(d), "find total:true has rows+total");
        ASSERT_TRUE(resp && strstr(resp, "\"rows\":") && strstr(resp, "\"total\":"), d);
        if (resp && !strstr(resp, "\"total\":null"))
            ASSERT_CONTAINS(resp, "\"total\":50000",
                            "find total:true answers the true total");
    }
    free(resp); resp = NULL;

    /* (c) guards already green on base */
    tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":{\"or\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"0\"},"
        "{\"field\":\"n\",\"op\":\"lt\",\"value\":\"70000\"}]}}", &resp);
    ASSERT_CONTAINS(resp, "query memory buffer exceeded",
                    "pure-OR count answers buffer error");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"lt\",\"value\":\"45000\"},"
        "{\"field\":\"s\",\"op\":\"eq\",\"value\":\"alpha\"}]}", &resp);
    ASSERT_CONTAINS(resp, "query memory buffer exceeded",
                    "single-leaf+postfilter count keeps documented error");
    free(resp); resp = NULL;
    /* trigram guard */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ec_tg\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"s:varchar:32\"],"
        "\"indexes\":[\"s:trigram\"]}", &resp);
    free(resp); resp = NULL;
    for (int i = 0; i < 20; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"ec_tg\","
            "\"key\":\"t%d\",\"value\":{\"s\":\"%s\"}}",
            i, i < 10 ? "alpha" : "beta");
        tc_request(tc, req, &resp); free(resp); resp = NULL;
    }
    tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ec_tg\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"contains\",\"value\":\"alpha\"}]}",
        &resp);
    ASSERT_EQ_INT(parse_count_resp(resp), 10, "trigram count == 10");
    free(resp); resp = NULL;

    /* (d) lazy envelope: ordered-buffer budget error is one doc per shape */
    const char *shapes[] = { "", ",\"format\":\"rows\"",
                             ",\"format\":\"dict\"", ",\"format\":\"csv\"" };
    const char *shape_desc[] = { "array", "rows", "dict", "csv" };
    for (int i = 0; i < 4; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_no\","
            "\"criteria\":[],\"order_by\":\"s\"%s}", shapes[i]);
        check_single_error(tc, req, "query memory buffer exceeded",
                           i == 2 ? "\"rows\"" : (i == 1 ? "\"rows\"" : NULL),
                           shape_desc[i]);
    }

    /* join shape error (OR union budget) */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"jr\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:8\"]}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"jr\","
        "\"key\":\"alpha\",\"value\":{\"v\":\"x\"}}", &resp);
    free(resp); resp = NULL;
    check_single_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":{\"or\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"0\"},"
        "{\"field\":\"n\",\"op\":\"lt\",\"value\":\"70000\"}]},"
        "\"join\":[{\"object\":\"jr\",\"local\":\"s\",\"remote\":\"key\",\"as\":\"jr\"}]}",
        "query memory buffer exceeded", "\"columns\"", "join");

    /* timeout before first row: one error document per shape */
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_no\",\"timeout_ms\":1,"
        "\"criteria\":[{\"field\":\"s\",\"op\":\"regex\",\"value\":\"a.*z\"}]}",
        &resp);
    {
        char d[256];
        snprintf(d, sizeof(d), "timeout before rows array: %.100s",
                 resp ? resp : "(null)");
        ASSERT_TRUE(resp && strstr(resp, "\"error\":\"query_timeout\""), d);
        ASSERT_EQ_INT(count_error_occurrences(resp), 1,
                      "timeout before rows array single doc");
        ASSERT_TRUE(resp && resp[0] == '{', "timeout before rows array no [");
    }
    free(resp); resp = NULL;
    const char *tfmt[] = { "rows", "dict", "csv" };
    for (int i = 0; i < 3; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_no\",\"timeout_ms\":1,"
            "\"format\":\"%s\","
            "\"criteria\":[{\"field\":\"s\",\"op\":\"regex\",\"value\":\"a.*z\"}]}",
            tfmt[i]);
        check_single_error(tc, req, "query_timeout",
                           i == 0 ? "\"rows\"" : NULL, "timeout before rows");
    }
    check_single_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_no\",\"timeout_ms\":1,"
        "\"criteria\":[{\"field\":\"s\",\"op\":\"regex\",\"value\":\"a.*z\"}],"
        "\"join\":[{\"object\":\"jr\",\"local\":\"s\",\"remote\":\"key\",\"as\":\"jr\"}]}",
        "query_timeout", "\"columns\"", "join timeout before rows");

    /* successful zero-row find still answers the empty shape */
    for (int i = 0; i < 4; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_ix\","
            "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"-1\"}]%s}",
            shapes[i]);
        tc_request(tc, req, &resp);
        if (i == 0) {
            ASSERT_CONTAINS(resp, "[]", "zero-row array is []");
        } else if (i == 1) {
            ASSERT_CONTAINS(resp, "\"rows\":[]", "zero-row rows envelope");
        } else if (i == 2) {
            char d[200];
            snprintf(d, sizeof(d), "zero-row dict is {} (got %.80s)",
                     resp ? resp : "(null)");
            ASSERT_TRUE(resp && strncmp(resp, "{}", 2) == 0, d);
        } else {
            ASSERT_CONTAINS(resp, "key,n,s", "zero-row csv is header-only");
            ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                        "zero-row csv no error");
        }
        free(resp); resp = NULL;
    }
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"-1\"}],"
        "\"join\":[{\"object\":\"jr\",\"local\":\"s\",\"remote\":\"key\",\"as\":\"jr\"}]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"columns\":", "zero-row join columns");
    ASSERT_CONTAINS(resp, "\"rows\":[]", "zero-row join rows empty");
    free(resp); resp = NULL;

    /* (e) bitmap deferred collector budget becomes an error, not partial */
    ASSERT_EQ_INT(test_env_ctl_set_defer_budget(g_ec_env, 1024), 0,
                  "arm deferred collector budget hook");
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"ec_ix\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"exists\"},"
        "{\"field\":\"s\",\"op\":\"eq\",\"value\":\"zzzz-none\"}],"
        "\"limit\":5}", &resp);
    {
        char d[300];
        snprintf(d, sizeof(d), "bitmap deferred budget answers buffer error "
                 "(got %.160s)", resp ? resp : "(null)");
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") &&
                    strstr(resp, "query memory buffer exceeded"), d);
        ASSERT_TRUE(resp && strstr(resp, "[]") == NULL,
                    "bitmap deferred budget is not an empty success");
    }
    free(resp);
}

static int test_query_error_contracts_before_timeout_run(void) {
    TestEnv env = {0};
    if (test_env_start_ex(&env, "1") != 0) {
        TAP_DIAG("# test-query-error-contracts: daemon spawn failed\n");
        return 1;
    }
    g_ec_env = &env;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;
    const char *objs[2] = { "ec_ix", "ec_no" };
    const int add_idx[2] = { 1, 0 }; /* indexed after seeding */
    for (int o = 0; o < 2; o++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\",\"s:varchar:32\"]}",
            objs[o]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create ec object");
        free(resp); resp = NULL;
        ec_load(tc, objs[o]);
        if (add_idx[o]) {
            snprintf(req, sizeof(req),
                "{\"mode\":\"add-index\",\"dir\":\"a\",\"object\":\"%s\","
                "\"fields\":[\"n\",\"s:bitmap\",\"s\"]}", objs[o]);
            tc_request(tc, req, &resp);
            ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                        "ec indexes added after seeding");
            free(resp); resp = NULL;
        }
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\"}", objs[o]);
        tc_request(tc, req, &resp);
        ASSERT_EQ_INT(parse_count_resp(resp), EC_ROWS, "loaded all rows");
        free(resp); resp = NULL;
    }
    run_core_contracts(tc);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-query-error-contracts",
              test_query_error_contracts_before_timeout_run)
