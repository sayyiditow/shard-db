/* CUR-2: indexed double/float canonicalise -0.0 to +0.0 so cursor
 * walks terminate and return every row, indexed counts match scans, and
 * indexed group-by shows one 0 bucket. */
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

static void row_key_list(const char *resp, char keys[][16], int *n, int maxn) {
    if (!resp) return;
    const char *rows = strstr(resp, "\"rows\":");
    if (!rows) return;
    const char *end = strstr(rows, "\"cursor\":");
    if (!end) end = resp + strlen(resp);
    const char *p = rows;
    while ((p = strstr(p, "\"key\":\"")) != NULL && p < end) {
        p += strlen("\"key\":\"");
        const char *e = strchr(p, '"');
        if (!e || e > end) break;
        size_t len = (size_t)(e - p);
        if (*n < maxn && len < 16) {
            memcpy(keys[*n], p, len);
            keys[*n][len] = '\0';
            (*n)++;
        }
        p = e + 1;
    }
}

/* Returns number of keys seen (capped), sets *terminated when a page
 * returned cursor:null. *pages_out reports pages walked (cap 200). */
static int walk_field(TestClient *tc, const char *obj, const char *field,
                      int desc, char keys[][16], int maxkeys,
                      int *terminated, int *pages_out) {
    char cursor[1024] = "null";
    int n = 0, pages = 0;
    *terminated = 0;
    for (; pages < 200; pages++) {
        char req[2048];
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"sz\",\"object\":\"%s\","
            "\"criteria\":[],\"order_by\":\"%s\",\"order\":\"%s\","
            "\"limit\":7,\"cursor\":%s}", obj, field, desc ? "desc" : "asc",
            cursor);
        char *resp = NULL;
        tc_request(tc, req, &resp);
        if (!resp || strstr(resp, "\"error\"")) { free(resp); pages_out[0] = pages; return -1; }
        row_key_list(resp, keys, &n, maxkeys);
        char next[1024];
        if (extract_cursor_json(resp, next, sizeof(next))) {
            snprintf(cursor, sizeof(cursor), "%s", next);
        } else {
            if (strstr(resp, "\"cursor\":null")) *terminated = 1;
            free(resp);
            pages++;
            break;
        }
        free(resp);
        pages++;
    }
    pages_out[0] = pages;
    return n;
}

static int bucket_count(const char *resp, const char *gb_key,
                        const char *gb_val, const char *agg_key) {
    if (!resp) return -1;
    char needle[128];
    snprintf(needle, sizeof(needle), "\"%s\":\"%s\"", gb_key, gb_val);
    const char *b = strstr(resp, needle);
    if (!b) return -1;
    const char *end = strchr(b, '}');
    if (!end) return -1;
    char tmp[512];
    size_t len = (size_t)(end - b) + 1;
    if (len >= sizeof(tmp)) len = sizeof(tmp) - 1;
    memcpy(tmp, b, len);
    tmp[len] = '\0';
    char an[128];
    snprintf(an, sizeof(an), "\"%s\":", agg_key);
    const char *v = strstr(tmp, an);
    if (!v) return -1;
    v += strlen(an);
    return atoi(v);
}

static int test_cursor_signed_zero_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"sz\"}", &resp);
    free(resp); resp = NULL;

    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"sz\",\"object\":\"sgn\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"d:double\",\"f:float\"],"
        "\"indexes\":[\"d\",\"f\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create indexed object");
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"sz\",\"object\":\"sgn_scan\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"d:double\",\"f:float\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create scan twin object");
    free(resp); resp = NULL;

    /* 60 rows: 20 x -0.0, 20 x 0.0, 20 x distinct non-zero (-9.5 .. 9.5). */
    char *recs = malloc(32768);
    ASSERT_NOT_NULL(recs, "alloc records buffer");
    if (!recs) { tc_close(tc); test_env_stop(&env); return 1; }
    size_t used = (size_t)snprintf(recs, 32768, "[");
    for (int i = 0; i < 60; i++) {
        const char *dt, *ft;
        char num[32];
        if (i < 20) { dt = "\"-0.0\""; ft = "\"-0.0\""; }
        else if (i < 40) { dt = "\"0.0\""; ft = "\"0.0\""; }
        else {
            snprintf(num, sizeof(num), "\"%.1f\"", (double)i - 49.5);
            dt = num; ft = num;
        }
        used += (size_t)snprintf(recs + used, 32768 - used,
            "%s{\"key\":\"k%02d\",\"value\":{\"d\":%s,\"f\":%s}}",
            i ? "," : "", i, dt, ft);
    }
    used += (size_t)snprintf(recs + used, 32768 - used, "]");
    for (int o = 0; o < 2; o++) {
        const char *obj = o == 0 ? "sgn" : "sgn_scan";
        char *req = malloc(32768 + 256);
        ASSERT_NOT_NULL(req, "alloc bulk request");
        if (!req) break;
        snprintf(req, 32768 + 256,
            "{\"mode\":\"bulk-insert\",\"dir\":\"sz\",\"object\":\"%s\","
            "\"records\":%s}", obj, recs);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"inserted\":60", "bulk-insert 60 signed-zero rows");
        free(resp); resp = NULL;
        free(req);
    }
    free(recs);

    const char *fields[2] = {"d", "f"};
    for (int fi = 0; fi < 2; fi++) {
        const char *field = fields[fi];
        for (int dir = 0; dir < 2; dir++) {
            static char keys[512][16];
            int terminated = 0, pages = 0;
            int n = walk_field(tc, "sgn", field, dir, keys, 512,
                               &terminated, &pages);
            char desc_buf[128];
            snprintf(desc_buf, sizeof(desc_buf), "%s %s cursor walk terminates",
                     field, dir ? "DESC" : "ASC");
            ASSERT_TRUE(terminated, desc_buf);
            snprintf(desc_buf, sizeof(desc_buf), "%s %s cursor walk returns 60 rows",
                     field, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(n, 60, desc_buf);
            int missing = 0, dup = 0;
            for (int k = 0; k < 60; k++) {
                char want[16];
                snprintf(want, sizeof(want), "k%02d", k);
                int count = 0;
                for (int j = 0; j < n; j++)
                    if (strcmp(keys[j], want) == 0) count++;
                if (count == 0) missing++;
                else if (count > 1) dup++;
            }
            snprintf(desc_buf, sizeof(desc_buf), "%s %s cursor walk every key once",
                     field, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(missing, 0, desc_buf);
            snprintf(desc_buf, sizeof(desc_buf), "%s %s cursor walk no duplicates",
                     field, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(dup, 0, desc_buf);
        }
    }

    const char *ops[5] = {"eq", "gte", "lte", "lt", "gt"};
    const int expected[5] = {40, 50, 50, 10, 10};
    for (int lit = 0; lit < 2; lit++)   /* query literal "0" and "-0" */
    for (int fi = 0; fi < 2; fi++) {
        for (int oi = 0; oi < 5; oi++) {
            const char *field = fields[fi];
            int counts[2] = {0, 0};
            for (int o = 0; o < 2; o++) {
                const char *obj = o == 0 ? "sgn" : "sgn_scan";
                char req[512];
                snprintf(req, sizeof(req),
                    "{\"mode\":\"count\",\"dir\":\"sz\",\"object\":\"%s\","
                    "\"criteria\":[{\"field\":\"%s\",\"op\":\"%s\",\"value\":\"%s\"}]}",
                    obj, field, ops[oi], lit ? "-0" : "0");
                tc_request(tc, req, &resp);
                counts[o] = tu_parse_count(resp);
                free(resp); resp = NULL;
            }
            char desc_buf[128];
            snprintf(desc_buf, sizeof(desc_buf), "%s %s 0 indexed count equals scan",
                     field, ops[oi]);
            ASSERT_EQ_INT(counts[0], counts[1], desc_buf);
            snprintf(desc_buf, sizeof(desc_buf), "%s %s 0 scan count correct",
                     field, ops[oi]);
            ASSERT_EQ_INT(counts[1], expected[oi], desc_buf);
        }
    }

    /* Indexed group-by over double collapses -0.0 and 0.0 into one "0"
       bucket (count 40); no "-0" bucket. */
    tc_request(tc,
        "{\"mode\":\"aggregate\",\"dir\":\"sz\",\"object\":\"sgn\","
        "\"group_by\":[\"d\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"n\"}]}", &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL, "aggregate succeeds");
    ASSERT_TRUE(resp && strstr(resp, "\"d\":\"-0\"") == NULL,
                "aggregate has no separate -0 group");
    ASSERT_EQ_INT(bucket_count(resp, "d", "0", "n"), 40,
                  "aggregate 0 group count is 40");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-cursor-signed-zero", test_cursor_signed_zero_run)
