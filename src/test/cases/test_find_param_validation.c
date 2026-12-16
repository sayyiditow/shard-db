/* src/test/cases/test_find_param_validation.c
 * FC-6..FC-9 / D8 / D9: strict find/fetch/keys/count parameter validation
 * and cursor messages / malformed cursor values.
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

static int count_keys(const char *resp) {
    if (!resp) return 0;
    int n = 0;
    const char *p = resp;
    while ((p = strstr(p, "\"key\":\"")) != NULL) { n++; p += 7; }
    return n;
}

static void expect_error(TestClient *tc, const char *req, const char *param,
                         const char *desc) {
    char *resp = NULL;
    tc_request(tc, req, &resp);
    char d[300];
    snprintf(d, sizeof(d), "%s: error naming %s (got %.120s)", desc, param,
             resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") && strstr(resp, param), d);
    free(resp);
}

static void expect_ok(TestClient *tc, const char *req, const char *needle,
                      const char *desc) {
    char *resp = NULL;
    tc_request(tc, req, &resp);
    char d[300];
    snprintf(d, sizeof(d), "%s: ok contains %s (got %.120s)", desc, needle,
             resp ? resp : "(null)");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\"") && strstr(resp, needle), d);
    free(resp);
}

static int test_find_param_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-find-param-validation: daemon spawn failed\n");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"pv\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"s:varchar:16\",\"flag:bool\"],"
        "\"indexes\":[\"n\",\"flag:bitmap\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create pv");
    free(resp); resp = NULL;
    for (int i = 1; i <= 5; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"pv\","
            "\"key\":\"k%d\",\"value\":{\"n\":%d,\"s\":\"v%d\",\"flag\":%s}}",
            i, i, i, (i % 2) ? "true" : "false");
        tc_request(tc, req, &resp); free(resp); resp = NULL;
    }

    /* Valid spellings keep working. */
    {
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[],\"offset\":\"2\",\"limit\":\"5\"}", &resp);
        ASSERT_EQ_INT(count_keys(resp), 3, "offset:'2' limit:'5' works");
        free(resp); resp = NULL;
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[],\"order_by\":\"n\",\"order\":\"DESC\",\"limit\":1}",
            &resp);
        ASSERT_CONTAINS(resp, "\"key\":\"k5\"", "order DESC works");
        free(resp); resp = NULL;
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[],\"limit\":0}", &resp);
        ASSERT_EQ_INT(count_keys(resp), 5, "limit:0 means default");
        free(resp); resp = NULL;
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[],\"fields\":\"\",\"limit\":1}", &resp);
        ASSERT_CONTAINS(resp, "\"s\":\"v", "fields:\"\" means all fields");
        ASSERT_CONTAINS(resp, "\"flag\":", "fields:\"\" includes every field");
        free(resp); resp = NULL;
    }
    /* CSV delimiter: real TAB and two-character \t text both mean TAB. */
    {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"1\"}],"
            "\"format\":\"csv\",\"fields\":\"s\",\"delimiter\":\"\t\",\"limit\":1}");
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "key\ts", "real TAB delimiter");
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\","
            "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"1\"}],"
            "\"format\":\"csv\",\"fields\":\"s\",\"delimiter\":\"\\\\t\",\"limit\":1}");
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "key\ts", "two-character \\t delimiter");
        free(resp); resp = NULL;
    }

    /* Invalid parameters answer an error naming the parameter. */
    const char *bad_offset[] = {
        ",\"offset\":\"abc\"", ",\"offset\":true", ",\"offset\":1.5",
        ",\"offset\":-1", ",\"offset\":null", ",\"offset\":[1]",
    };
    for (size_t i = 0; i < sizeof(bad_offset)/sizeof(bad_offset[0]); i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[]%s}",
            bad_offset[i]);
        expect_error(tc, req, "offset", "invalid offset");
    }
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"offset\":3000000000}",
        "offset", "offset overflow");
    {
        char *r = NULL;
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
            "\"offset\":3000000000}", &r);
        ASSERT_TRUE(r && !strstr(r, "must not be negative"),
                    "offset overflow is a range error, not negative error");
        free(r);
    }
    const char *bad_limit[] = {
        ",\"limit\":\"x\"", ",\"limit\":-1", ",\"limit\":1.5",
        ",\"limit\":true", ",\"limit\":null", ",\"limit\":[1]",
    };
    for (size_t i = 0; i < sizeof(bad_limit)/sizeof(bad_limit[0]); i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[]%s}",
            bad_limit[i]);
        expect_error(tc, req, "limit", "invalid limit");
    }
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"order\":\"sideways\"}", "order", "invalid order");
    const char *bad_fmt[] = { ",\"format\":\"xml\"", ",\"format\":5",
                              ",\"format\":\"\"" };
    for (size_t i = 0; i < sizeof(bad_fmt)/sizeof(bad_fmt[0]); i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[]%s}",
            bad_fmt[i]);
        expect_error(tc, req, "format", "invalid format");
    }
    const char *bad_delim[] = {
        ",\"delimiter\":\"ab\"", ",\"delimiter\":\"\\\"\"",
        ",\"delimiter\":\"\\n\"", ",\"delimiter\":\"\"",
    };
    for (size_t i = 0; i < sizeof(bad_delim)/sizeof(bad_delim[0]); i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
            "\"format\":\"csv\"%s}", bad_delim[i]);
        expect_error(tc, req, "delimiter", "invalid delimiter");
    }
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"excludedKeys\":5}", "excludedKeys", "excludedKeys number");
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"excludedKeys\":[1,2]}", "excludedKeys", "excludedKeys array non-string");
    expect_error(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"excludedKeys\":5}", "excludedKeys", "count excludedKeys number");
    expect_error(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"excludedKeys\":[1,2]}", "excludedKeys", "count excludedKeys array non-string");
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"order_by\":\"\"}", "order_by", "order_by empty");
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"order_by\":\"n,n\"}", "order_by", "order_by duplicate");

    /* keys and fetch share offset/limit validation. */
    expect_error(tc,
        "{\"mode\":\"keys\",\"dir\":\"a\",\"object\":\"pv\",\"offset\":-1}",
        "offset", "keys offset negative");
    expect_error(tc,
        "{\"mode\":\"keys\",\"dir\":\"a\",\"object\":\"pv\",\"offset\":\"abc\"}",
        "offset", "keys offset garbage");
    expect_error(tc,
        "{\"mode\":\"fetch\",\"dir\":\"a\",\"object\":\"pv\",\"limit\":\"x\"}",
        "limit", "fetch limit garbage");
    expect_ok(tc,
        "{\"mode\":\"keys\",\"dir\":\"a\",\"object\":\"pv\",\"offset\":\"2\",\"limit\":\"2\"}",
        "k3", "keys offset:'2' limit:'2' works");

    expect_error(tc,
        "{\"mode\":\"keys\",\"dir\":\"a\",\"object\":\"pv\",\"delimiter\":\"ab\"}",
        "delimiter", "keys delimiter two characters");
    expect_error(tc,
        "{\"mode\":\"keys\",\"dir\":\"a\",\"object\":\"pv\",\"format\":\"xml\"}",
        "format", "keys format unknown");

    /* Cursor: malformed value and bitmap-indexed field messages. */
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"order_by\":\"n\",\"cursor\":{\"n\":\"abc\",\"key\":\"zz\"}}",
        "cursor", "cursor malformed int value");
    expect_error(tc,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
        "\"order_by\":\"flag\",\"cursor\":null}",
        "cursor requires a btree index on the order_by field (this field has a bitmap index)",
        "cursor on bitmap field message");
    {
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"pv\",\"criteria\":[],"
            "\"order_by\":\"n\",\"order\":\"asc\",\"limit\":2,\"cursor\":null}",
            &resp);
        ASSERT_CONTAINS(resp, "\"cursor\":{", "valid cursor page 1 works");
        free(resp); resp = NULL;
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-find-param-validation", test_find_param_validation_run)
