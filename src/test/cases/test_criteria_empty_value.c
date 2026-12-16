/* src/test/cases/test_criteria_empty_value.c
 * FC-4 / D5: JSON accepts an empty-string operand where well defined,
 * matches NQL and scan/index paths, rejects it for numeric/date/len_*,
 * and distinguishes missing value, null value and unknown operator errors.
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

/* keys: e -> "", a -> "a", ab -> "ab", z -> NULL */
static int parse_mask(const char *resp, const char *obj) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    int mask = 0;
    const char *p = resp;
    while ((p = strstr(p, "\"key\":\"")) != NULL) {
        p += strlen("\"key\":\"");
        const char *e = strchr(p, '"');
        if (!e) return -1;
        size_t n = (size_t)(e - p);
        if (n == 1 && p[0] == 'e') mask |= 1;
        else if (n == 1 && p[0] == 'a') mask |= 2;
        else if (n == 2 && p[0] == 'a' && p[1] == 'b') mask |= 4;
        else if (n == 1 && p[0] == 'z') mask |= 8; /* NULL row */
        else return -1;
        p = e;
    }
    return mask;
}

static long parse_count_resp(const char *resp) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    char *end = NULL;
    long v = strtol(resp, &end, 10);
    if (end == resp) return -1;
    return v;
}

typedef struct {
    const char *op;
    const char *val;
    const char *val2;    /* NULL except between */
    int         mask;
    const char *nql;
} EcCase;

static const EcCase cases[] = {
    { "eq", "", NULL, 1, "s eq ''" },
    { "neq", "", NULL, 6, "s neq ''" },
    { "lt", "", NULL, 0, "s lt ''" },
    { "gt", "", NULL, 6, "s gt ''" },
    { "lte", "", NULL, 1, "s lte ''" },
    { "gte", "", NULL, 7, "s gte ''" },
    { "between", "", "", 1, "s between '' and ''" },
    { "like", "", NULL, 1, "s like ''" },
    { "not_like", "", NULL, 6, "s not_like ''" },
    { "ilike", "", NULL, 1, "s ilike ''" },
    { "not_ilike", "", NULL, 6, "s not_ilike ''" },
    { "in", "", NULL, 1, "s in ('')" },
    { "not_in", "", NULL, 6, "s not_in ('')" },
    { "starts", "", NULL, 7, "s starts ''" },
    { "ends", "", NULL, 7, "s ends ''" },
    { "contains", "", NULL, 7, "s contains ''" },
    { "not_contains", "", NULL, 0, "s not_contains ''" },
    { "icontains", "", NULL, 7, "s icontains ''" },
    { "not_icontains", "", NULL, 0, "s not_icontains ''" },
    { "istarts", "", NULL, 7, "s istarts ''" },
    { "ends", "", NULL, 7, "s ends ''" },
    { "iends", "", NULL, 7, "s iends ''" },
    { "regex", "^$", NULL, 1, "s regex '^$'" },
    { "regex", "", NULL, 7, "s regex ''" },
    { "not_regex", "", NULL, 0, "s not_regex ''" },
};
#define N_CASES ((int)(sizeof(cases) / sizeof(cases[0])))

static int popcount_mask(int m) { return __builtin_popcount((unsigned)m); }

static void check_json_case(TestClient *tc, const char *obj, const EcCase *c) {
    char req[1024];
    char *resp = NULL;
    char desc[256];
    if (c->val2) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"s\",\"op\":\"%s\",\"value\":\"%s\","
            "\"value2\":\"%s\"}],\"limit\":100}",
            obj, c->op, c->val ? c->val : "", c->val2);
    } else {
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"s\",\"op\":\"%s\",\"value\":\"%s\"}],\"limit\":100}",
            obj, c->op, c->val ? c->val : "");
    }
    tc_request(tc, req, &resp);
    int got = parse_mask(resp, obj);
    snprintf(desc, sizeof(desc), "%s %s '%s' mask=%d got=%d resp=%.100s",
             obj, c->op, c->val ? c->val : "", c->mask, got,
             resp ? resp : "(null)");
    ASSERT_EQ_INT(got, c->mask, desc);
    free(resp); resp = NULL;

    snprintf(req, sizeof(req),
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"%s\",\"value\":\"%s\"%s%s%s}]}",
        obj, c->op, c->val ? c->val : "",
        c->val2 ? ",\"value2\":\"" : "", c->val2 ? c->val2 : "",
        c->val2 ? "\"" : "");
    tc_request(tc, req, &resp);
    snprintf(desc, sizeof(desc), "%s count %s '%s' == %d (got %.80s)",
             obj, c->op, c->val ? c->val : "", popcount_mask(c->mask),
             resp ? resp : "(null)");
    ASSERT_EQ_INT(parse_count_resp(resp), popcount_mask(c->mask), desc);
    free(resp); resp = NULL;
}

static void check_nql_case(TestClient *tc, const char *obj, const EcCase *c) {
    char req[1024];
    char *resp = NULL;
    snprintf(req, sizeof(req),
        "find a %s \"%s\" --limit 100", obj, c->nql);
    tc_request(tc, req, &resp);
    int got = parse_mask(resp, obj);
    char desc[256];
    snprintf(desc, sizeof(desc), "NQL %s %s mask=%d got=%d resp=%.100s",
             obj, c->nql, c->mask, got, resp ? resp : "(null)");
    ASSERT_EQ_INT(got, c->mask, desc);
    free(resp); resp = NULL;
    snprintf(req, sizeof(req), "count a %s \"%s\"", obj, c->nql);
    tc_request(tc, req, &resp);
    snprintf(desc, sizeof(desc), "NQL count %s %s == %d (got %.80s)",
             obj, c->nql, popcount_mask(c->mask), resp ? resp : "(null)");
    ASSERT_EQ_INT(parse_count_resp(resp), popcount_mask(c->mask), desc);
    free(resp); resp = NULL;
}

static int test_criteria_empty_value_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-criteria-empty-value: daemon spawn failed\n");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;

    const char *objs[3] = { "cv", "cvb", "cvt" };
    const char *idxs[3] = { "", ",\"indexes\":[\"s\"]", ",\"indexes\":[\"s:trigram\"]" };
    for (int i = 0; i < 3; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"s:varchar:16\"]%s}",
            objs[i], idxs[i]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create empty-value object");
        free(resp); resp = NULL;
        const char *ins[] = {
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"%s\",\"key\":\"e\",\"value\":{\"s\":\"\"}}",
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"%s\",\"key\":\"a\",\"value\":{\"s\":\"a\"}}",
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"%s\",\"key\":\"ab\",\"value\":{\"s\":\"ab\"}}",
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"%s\",\"key\":\"z\",\"value\":{}}",
        };
        for (int k = 0; k < 4; k++) {
            snprintf(req, sizeof(req), ins[k], objs[i]);
            tc_request(tc, req, &resp);
            free(resp); resp = NULL;
        }
    }

    for (int ci = 0; ci < N_CASES; ci++) {
        for (int oi = 0; oi < 3; oi++) {
            check_json_case(tc, objs[oi], &cases[ci]);
            if (oi == 0) check_nql_case(tc, objs[oi], &cases[ci]);
        }
    }

    /* order_by with empty bounds on an indexed field matches the scan. */
    {
        const char *crits[3] = {
            "[{\"field\":\"s\",\"op\":\"lt\",\"value\":\"\"}]",
            "[{\"field\":\"s\",\"op\":\"lte\",\"value\":\"\"}]",
            "[{\"field\":\"s\",\"op\":\"between\",\"value\":\"\",\"value2\":\"\"}]",
        };
        const int masks[3] = { 0, 1, 1 };
        for (int i = 0; i < 3; i++) {
            char req[1024];
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"cvb\","
                "\"criteria\":%s,\"order_by\":\"s\",\"limit\":100}", crits[i]);
            tc_request(tc, req, &resp);
            char desc[200];
            snprintf(desc, sizeof(desc), "order_by empty-bound case %d mask=%d got=%d",
                     i, masks[i], parse_mask(resp, "cvb"));
            ASSERT_EQ_INT(parse_mask(resp, "cvb"), masks[i], desc);
            free(resp); resp = NULL;
        }
    }

    /* numeric, date and len_* still reject "". */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"cvt2\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\",\"d:date\"]}",
        &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"cvt2\","
        "\"key\":\"r1\",\"value\":{\"n\":1,\"d\":\"20260101\"}}",
        &resp); free(resp); resp = NULL;
    const char *bad_vals[3] = {
        "[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"\"}]",
        "[{\"field\":\"d\",\"op\":\"eq\",\"value\":\"\"}]",
        "[{\"field\":\"s\",\"op\":\"len_eq\",\"value\":\"\"}]",
    };
    const char *bad_objs[3] = { "cvt2", "cvt2", "cv" };
    for (int i = 0; i < 3; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\",\"criteria\":%s}",
            bad_objs[i], bad_vals[i]);
        tc_request(tc, req, &resp);
        char desc[160];
        snprintf(desc, sizeof(desc), "reject empty value case %d (got %.80s)", i,
                 resp ? resp : "(null)");
        ASSERT_TRUE(resp && strstr(resp, "\"error\""), desc);
        free(resp); resp = NULL;
    }

    /* distinct criterion error messages. */
    const char *err_cases[5][2] = {
        { "[{\"field\":\"s\",\"op\":\"eq\"}]", "criterion value missing" },
        { "[{\"field\":\"s\",\"op\":\"eq\",\"value\":null}]", "criterion value must not be null" },
        { "[{\"field\":\"s\",\"op\":\"nosuchop\",\"value\":\"x\"}]", "unknown operator 'nosuchop'" },
        { "[{\"op\":\"eq\",\"value\":\"x\"}]", "criterion needs field and op" },
        { "[{\"field\":\"s\",\"value\":\"x\"}]", "criterion needs field and op" },
    };
    for (int i = 0; i < 5; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"cv\",\"criteria\":%s}",
            err_cases[i][0]);
        tc_request(tc, req, &resp);
        char desc[200];
        snprintf(desc, sizeof(desc), "error message case %d wants %s got %.120s",
                 i, err_cases[i][1], resp ? resp : "(null)");
        ASSERT_CONTAINS(resp, err_cases[i][1], desc);
        free(resp); resp = NULL;
    }
    /* between missing value2 and null value2 */
    tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"cv\",\"criteria\":"
        "[{\"field\":\"s\",\"op\":\"between\",\"value\":\"a\"}]}", &resp);
    ASSERT_CONTAINS(resp, "criterion value missing", "between missing value2");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"cv\",\"criteria\":"
        "[{\"field\":\"s\",\"op\":\"between\",\"value\":\"a\",\"value2\":null}]}", &resp);
    ASSERT_CONTAINS(resp, "criterion value must not be null",
                    "between null value2");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-criteria-empty-value", test_criteria_empty_value_run)
