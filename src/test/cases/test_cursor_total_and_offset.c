/* CUR-3 / CUR-4: cursor total falls back to a counting pass and is always
 * numeric on find; positive offset with cursor is rejected. */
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

extern const char *plan_filter_kind_for_test(
    const char *db_root, const char *object,
    const char *criteria_json, const char *order_by, int fetching,
    char *out_field, size_t fsz, char *out_order, size_t osz,
    int *out_total_cheap);

static int extract_cursor_json(const char *resp, char *out, size_t out_sz) {
    if (!resp) return 0;
    const char *p = SAFE_STRSTR(resp, "\"cursor\":{");
    if (!p) return 0;
    p += strlen("\"cursor\":");
    const char *start = p;
    int depth = 0;
    const char *c = p;
    while (*c) {
        if (*c == '{') depth++;
        else if (*c == '}') { depth--; if (depth == 0) { c++; break; } }
        c++;
    }
    size_t n = (size_t)(c - start);
    if (n + 1 > out_sz) return 0;
    memcpy(out, start, n);
    out[n] = '\0';
    return 1;
}

static int extract_total(const char *resp) {
    if (!resp) return -1;
    const char *p = SAFE_STRSTR(resp, "\"total\":");
    if (!p) return -1;
    p += strlen("\"total\":");
    if (*p == 'n') return -2;
    return atoi(p);
}

static int count_of(TestClient *tc, const char *obj, const char *criteria,
                    const char *excl_json, char **out_resp) {
    char req[2048];
    if (excl_json && excl_json[0])
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"ct\",\"object\":\"%s\","
            "\"criteria\":%s,\"excludedKeys\":%s}", obj, criteria, excl_json);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"ct\",\"object\":\"%s\","
            "\"criteria\":%s}", obj, criteria);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    int n = tu_parse_count(resp);
    if (out_resp) *out_resp = resp;
    else free(resp);
    return n;
}

static int test_cursor_total_and_offset_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"ct\"}", &resp);
    free(resp); resp = NULL;

    const char *objects[2] = {"cto", "cto_scan"};
    const char *idxs[2] = {",\"indexes\":[\"n\",\"v\"]", ""};
    for (int o = 0; o < 2; o++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"ct\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":16,"
            "\"fields\":[\"n:int\",\"v:int\",\"w:int\",\"s:varchar:16\"]%s}",
            objects[o], idxs[o]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create cto object");
        free(resp); resp = NULL;
    }

    char *recs = malloc(65536);
    ASSERT_NOT_NULL(recs, "alloc records buffer");
    if (!recs) { tc_close(tc); test_env_stop(&env); return 1; }
    size_t used = (size_t)snprintf(recs, 65536, "[");
    for (int i = 0; i < 30; i++) {
        char vpart[64] = "";
        if (i % 3 != 0) snprintf(vpart, sizeof(vpart), ",\"v\":%d", i);
        used += (size_t)snprintf(recs + used, 65536 - used,
            "%s{\"key\":\"k%02d\",\"value\":{\"n\":%d%s,\"w\":%d,"
            "\"s\":\"%s\"}}", i ? "," : "", i, i, vpart, i % 4,
            (i % 5 == 0) ? "alpha" : "beta");
    }
    snprintf(recs + used, 65536 - used, "]");
    for (int o = 0; o < 2; o++) {
        char *req = malloc(65536 + 256);
        ASSERT_NOT_NULL(req, "alloc bulk request");
        if (!req) break;
        snprintf(req, 65536 + 256,
            "{\"mode\":\"bulk-insert\",\"dir\":\"ct\",\"object\":\"%s\","
            "\"records\":%s}", objects[o], recs);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"inserted\":30", "bulk-insert cto rows");
        free(resp); resp = NULL;
        free(req);
    }
    free(recs);

    /* ---- total numeric and equal to scan count for non-cheap plans ---- */
    const char *shapes[3] = {
        "[{\"field\":\"v\",\"op\":\"not_exists\"}]",
        "[{\"or\":[{\"field\":\"w\",\"op\":\"eq\",\"value\":\"1\"},"
        "{\"field\":\"s\",\"op\":\"eq\",\"value\":\"alpha\"}]}]",
        "[{\"field\":\"v\",\"op\":\"neq\",\"value\":\"5\"}]",
    };
    const char *shape_names[3] = { "not_exists", "or", "neq" };
    for (int si = 0; si < 3; si++) {
        int scan = count_of(tc, "cto_scan", shapes[si], NULL, NULL);
        char req[2048];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":5,\"cursor\":null,\"total\":true}", shapes[si]);
        tc_request(tc, req, &resp);
        char label[96];
        snprintf(label, sizeof(label), "%s cursor total numeric page1", shape_names[si]);
        int t1 = extract_total(resp);
        ASSERT_TRUE(t1 >= 0, label);
        snprintf(label, sizeof(label), "%s cursor total equals scan page1", shape_names[si]);
        ASSERT_EQ_INT(t1, scan, label);
        char cur[1024];
        int has_cur = extract_cursor_json(resp, cur, sizeof(cur));
        free(resp); resp = NULL;
        ASSERT_TRUE(has_cur, "total shape page1 emitted cursor");
        if (has_cur) {
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
                "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
                "\"limit\":5,\"cursor\":%s,\"total\":true}", shapes[si], cur);
            tc_request(tc, req, &resp);
            snprintf(label, sizeof(label), "%s cursor total numeric page2", shape_names[si]);
            int t2 = extract_total(resp);
            ASSERT_TRUE(t2 >= 0, label);
            snprintf(label, sizeof(label), "%s cursor total equals scan page2", shape_names[si]);
            ASSERT_EQ_INT(t2, scan, label);
            free(resp); resp = NULL;
        }
    }

    /* ---- offset > 0 rejected on page 1 and later pages ---- */
    {
        /* walk shape: criteria [] order_by n */
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":3,\"offset\":3,\"cursor\":null}", &resp);
        ASSERT_CONTAINS(resp, "offset cannot be combined with cursor",
                        "walk page1 offset+cursor rejected");
        free(resp); resp = NULL;

        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":3,\"cursor\":null}", &resp);
        char cur[1024];
        int has_cur = extract_cursor_json(resp, cur, sizeof(cur));
        free(resp); resp = NULL;
        ASSERT_TRUE(has_cur, "walk page1 cursor for later offset test");
        if (has_cur) {
            char req[2048];
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
                "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
                "\"limit\":3,\"offset\":3,\"cursor\":%s}", cur);
            tc_request(tc, req, &resp);
            ASSERT_CONTAINS(resp, "offset cannot be combined with cursor",
                            "walk later-page offset+cursor rejected");
            free(resp); resp = NULL;
        }

        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":3,\"offset\":0,\"cursor\":null}", &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL &&
                    strstr(resp, "\"rows\":") != NULL,
                    "walk offset:0 accepted");
        free(resp); resp = NULL;

        /* C1 small-prefilter shortcut shape: v eq 4 -> one match k04 */
        char field[64] = {0}, order[32] = {0};
        int cheap = -1;
        plan_filter_kind_for_test(env.db_root, "ct/cto",
            "[{\"field\":\"v\",\"op\":\"eq\",\"value\":\"4\"}]",
            "n", 1, field, sizeof(field), order, sizeof(order), &cheap);
        ASSERT_EQ_STR(order, "sort", "shortcut shape plans as sort");

        const char *crit = "[{\"field\":\"v\",\"op\":\"eq\",\"value\":\"4\"}]";
        char req[2048];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":1,\"offset\":3,\"cursor\":null}", crit);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "offset cannot be combined with cursor",
                        "shortcut page1 offset+cursor rejected");
        free(resp); resp = NULL;

        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":1,\"cursor\":null}", crit);
        tc_request(tc, req, &resp);
        char cur2[1024];
        int has_cur2 = extract_cursor_json(resp, cur2, sizeof(cur2));
        free(resp); resp = NULL;
        ASSERT_TRUE(has_cur2, "shortcut page1 cursor for later offset test");
        if (has_cur2) {
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
                "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
                "\"limit\":1,\"offset\":3,\"cursor\":%s}", crit, cur2);
            tc_request(tc, req, &resp);
            ASSERT_CONTAINS(resp, "offset cannot be combined with cursor",
                            "shortcut later-page offset+cursor rejected");
            free(resp); resp = NULL;
        }

        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":1,\"offset\":0,\"cursor\":null}", crit);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL &&
                    strstr(resp, "\"rows\":") != NULL,
                    "shortcut offset:0 accepted");
        free(resp); resp = NULL;
    }

    /* ---- total with excludedKeys ---- */
    {
        const char *crit = "[{\"field\":\"v\",\"op\":\"not_exists\"}]";
        const char *excl = "\"k00,k01,ghost\"";
        int scan = count_of(tc, "cto_scan", crit, excl, NULL);
        char req[2048];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":%s,\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":5,\"cursor\":null,\"excludedKeys\":%s,"
            "\"total\":true}", crit, excl);
        tc_request(tc, req, &resp);
        ASSERT_EQ_INT(extract_total(resp), scan,
                      "not_exists total subtracts existing matching excluded");
        free(resp); resp = NULL;

        int scan_all = count_of(tc, "cto_scan", "[]", "\"k00,k05,ghost\"", NULL);
        tc_request(tc,
            "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"cto\","
            "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
            "\"limit\":5,\"cursor\":null,\"excludedKeys\":\"k00,k05,ghost\","
            "\"total\":true}", &resp);
        ASSERT_EQ_INT(extract_total(resp), scan_all,
                      "tree-null total subtracts excluded keys");
        free(resp); resp = NULL;
    }

    /* ---- total with excludedKeys on an auto_key object ---- */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"ct\",\"object\":\"akobj\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"n:int\"],"
        "\"indexes\":[\"n\"],\"auto_key\":\"seq(ctoseq)\"}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create auto_key object");
    free(resp); resp = NULL;
    for (int i = 0; i < 6; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"ct\",\"object\":\"akobj\","
            "\"value\":{\"n\":%d}}", i);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                    "auto_key insert");
        free(resp); resp = NULL;
    }
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"akobj\","
        "\"criteria\":[],\"order_by\":\"n\",\"order\":\"asc\","
        "\"limit\":2,\"cursor\":null,\"excludedKeys\":\"1,3,missing,99\","
        "\"total\":true}", &resp);
    ASSERT_EQ_INT(extract_total(resp), 4,
                  "auto_key cursor total subtracts excluded wire keys");
    free(resp); resp = NULL;

    /* ---- tiny timeout yields an error document, never a numeric total ---- */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"ct\",\"object\":\"big\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"s:varchar:16\"],\"indexes\":[\"n\"]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create big object");
    free(resp); resp = NULL;
    {
        size_t cap = 3 * 1024 * 1024;
        char *buf = malloc(cap);
        ASSERT_NOT_NULL(buf, "alloc big bulk buffer");
        if (buf) {
            size_t off = (size_t)snprintf(buf, cap,
                "{\"mode\":\"bulk-insert\",\"dir\":\"ct\",\"object\":\"big\","
                "\"records\":[");
            for (int i = 0; i < 30000; i++)
                off += (size_t)snprintf(buf + off, cap - off,
                    "%s{\"key\":\"b%05d\",\"value\":{\"n\":%d,\"s\":\"val%d\"}}",
                    i ? "," : "", i, i, i);
            snprintf(buf + off, cap - off, "]}");
            tc_request(tc, buf, &resp);
            ASSERT_CONTAINS(resp, "\"inserted\":30000", "bulk-insert big rows");
            free(resp); resp = NULL;
            free(buf);
        }
    }
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"ct\",\"object\":\"big\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"val5\"}],"
        "\"order_by\":\"n\",\"order\":\"asc\",\"limit\":5,"
        "\"cursor\":null,\"total\":true,\"timeout_ms\":1}", &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") != NULL,
                "tiny timeout yields error document");
    ASSERT_TRUE(resp && strstr(resp, "\"total\":") == NULL,
                "tiny timeout never yields numeric total");
    ASSERT_CONTAINS(resp, "query_timeout", "tiny timeout is query_timeout");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-cursor-total-and-offset", test_cursor_total_and_offset_run)
