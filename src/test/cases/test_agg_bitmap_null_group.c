/* src/test/cases/test_agg_bitmap_null_group.c
 * AG-1 / D4 differential matrix: bitmap group-by routes must emit the NULL
 * group exactly like the no-index scan, and must not invent a remainder on
 * timeout. Compares ix (bitmap indexes) against nx (no indexes) for every
 * bitmap route: popcount, slot-walk, hbm decline, varchar decline, all-NULL
 * and all-empty dictionaries, plus having/order/limit/total/CSV and the
 * one-shot deadline seam (control phase 19).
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

#define NROWS 120

static const char *FIELDS =
    "[\"e:enum(red,green,blue)\",\"b:bool\",\"vc:varchar:16\","
    "\"vc2:varchar:8\",\"vcall:varchar:8\",\"eall:enum(p,q)\","
    "\"nn:enum(x,y)\",\"h:int\"]";

/* Canonicalize a JSON response: sort array rows (top-level array or rows
   wrapper) so unordered hash iteration order does not matter. */
static int split_array_rows(const char *start, const char *end,
                            char ***rows_out, int *n_out) {
    char **rows = NULL;
    int n = 0, cap = 0;
    const char *p = start;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' ||
                           *p == '\r' || *p == ',')) p++;
        if (p >= end) break;
        const char *rs = p;
        int depth = 0, instr = 0, esc = 0;
        while (p < end) {
            char c = *p;
            if (instr) {
                if (esc) esc = 0;
                else if (c == '\\') esc = 1;
                else if (c == '"') instr = 0;
                p++;
                continue;
            }
            if (c == '"') { instr = 1; p++; continue; }
            if (c == '{' || c == '[') depth++;
            else if (c == '}' || c == ']') {
                if (depth == 0) break;
                depth--;
            } else if (c == ',' && depth == 0) break;
            p++;
        }
        size_t len = (size_t)(p - rs);
        if (len) {
            if (n >= cap) {
                cap = cap ? cap * 2 : 16;
                rows = realloc(rows, (size_t)cap * sizeof(*rows));
            }
            rows[n] = malloc(len + 1);
            memcpy(rows[n], rs, len);
            rows[n][len] = '\0';
            n++;
        }
        if (p < end && *p == ',') p++;
    }
    *rows_out = rows;
    *n_out = n;
    return 0;
}

static int row_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

static char *canon_array_body(const char *start, const char *end) {
    char **rows = NULL;
    int n = 0;
    split_array_rows(start, end, &rows, &n);
    qsort(rows, (size_t)n, sizeof(*rows), row_cmp);
    size_t cap = (size_t)(end - start) + (size_t)n * 4 + 16;
    char *out = malloc(cap);
    size_t off = 0;
    off += (size_t)snprintf(out + off, cap - off, "[");
    for (int i = 0; i < n; i++) {
        off += (size_t)snprintf(out + off, cap - off, "%s%s",
                                i ? "," : "", rows[i]);
        free(rows[i]);
    }
    off += (size_t)snprintf(out + off, cap - off, "]");
    free(rows);
    return out;
}

static char *canon_json(const char *resp) {
    if (!resp) return strdup("(null)");
    size_t len = strlen(resp);
    while (len > 0 && (resp[len - 1] == '\n' || resp[len - 1] == '\r')) len--;
    if (strstr(resp, "\"error\"")) {
        char *out = malloc(len + 1);
        memcpy(out, resp, len);
        out[len] = '\0';
        return out;
    }
    const char *rows = strstr(resp, "\"rows\":[");
    if (rows) {
        const char *astart = rows + strlen("\"rows\":") + 1;
        const char *aend = NULL;
        int depth = 0, instr = 0, esc = 0;
        for (const char *p = astart; *p; p++) {
            char c = *p;
            if (instr) {
                if (esc) esc = 0;
                else if (c == '\\') esc = 1;
                else if (c == '"') instr = 0;
                continue;
            }
            if (c == '"') { instr = 1; continue; }
            if (c == '[') depth++;
            else if (c == ']') { depth--; if (depth == 0) { aend = p + 1; break; } }
        }
        if (aend) {
            char *body = canon_array_body(astart, aend - 1);
            const char *prefix_end = rows + strlen("\"rows\":");
            size_t need = (size_t)(prefix_end - resp) + strlen(body) +
                          strlen(aend) + 2;
            char *out = malloc(need);
            snprintf(out, need, "%.*s%s%s", (int)(prefix_end - resp), resp,
                     body, aend);
            free(body);
            return out;
        }
    }
    if (resp[0] == '[') {
        const char *astart = resp + 1;
        const char *aend = resp + len - 1;
        if (*aend == ']') {
            char *body = canon_array_body(astart, aend);
            size_t need = strlen(body) + 4;
            char *out = malloc(need);
            size_t off = 0;
            for (const char *s = body; *s; s++) out[off++] = *s;
            out[off] = '\0';
            /* canon_array_body already has the brackets */
            free(body);
            return out;
        }
    }
    char *out = malloc(len + 1);
    memcpy(out, resp, len);
    out[len] = '\0';
    return out;
}

static char *canon_csv(const char *resp) {
    if (!resp) return strdup("(null)");
    const char *nl = strchr(resp, '\n');
    if (!nl) return strdup(resp);
    size_t hlen = (size_t)(nl - resp) + 1;
    const char *body = nl + 1;
    char *copy = strdup(body);
    if (!copy) return NULL;
    char **lines = NULL;
    int n = 0, cap = 0;
    char *save = NULL;
    for (char *tok = strtok_r(copy, "\n", &save); tok;
         tok = strtok_r(NULL, "\n", &save)) {
        if (n >= cap) {
            cap = cap ? cap * 2 : 8;
            lines = realloc(lines, (size_t)cap * sizeof(*lines));
        }
        lines[n++] = tok;
    }
    qsort(lines, (size_t)n, sizeof(*lines), row_cmp);
    size_t total = hlen + 16;
    for (int i = 0; i < n; i++) total += strlen(lines[i]) + 1;
    char *out = malloc(total);
    size_t off = 0;
    memcpy(out, resp, hlen);
    off = hlen;
    for (int i = 0; i < n; i++)
        off += (size_t)snprintf(out + off, total - off, "%s\n", lines[i]);
    free(lines);
    free(copy);
    return out;
}

static char *send_agg(TestClient *tc, const char *obj, const char *tail) {
    size_t cap = strlen(tail) + 256;
    char *req = malloc(cap);
    if (!req) return NULL;
    snprintf(req, cap,
        "{\"mode\":\"aggregate\",\"dir\":\"a\",\"object\":\"%s\",%s}",
        obj, tail);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(req);
    return resp;
}

static void compare_shape(TestClient *tc, const char *tail, const char *desc) {
    char *ri = send_agg(tc, "ix", tail);
    char *rn = send_agg(tc, "nx", tail);
    char *ci = canon_json(ri);
    char *cn = canon_json(rn);
    int eq = ci && cn && strcmp(ci, cn) == 0;
    if (!eq) {
        char msg[512];
        snprintf(msg, sizeof(msg),
                 "%s (ix=%.260s nx=%.260s)", desc,
                 ri ? ri : "(null)", rn ? rn : "(null)");
        ASSERT_TRUE(0, msg);
    } else {
        ASSERT_TRUE(1, desc);
    }
    free(ci); free(cn); free(ri); free(rn);
}

static void compare_csv(TestClient *tc, const char *tail, const char *desc) {
    char *ri = send_agg(tc, "ix", tail);
    char *rn = send_agg(tc, "nx", tail);
    char *ci = canon_csv(ri);
    char *cn = canon_csv(rn);
    int eq = ci && cn && strcmp(ci, cn) == 0;
    char msg[512];
    snprintf(msg, sizeof(msg), "%s (ix=%.220s nx=%.220s)", desc,
             ri ? ri : "(null)", rn ? rn : "(null)");
    ASSERT_TRUE(eq, msg);
    free(ci); free(cn); free(ri); free(rn);
}

static void build_records(char **out) {
    size_t cap = 120000;
    char *buf = malloc(cap);
    if (!buf) { *out = NULL; return; }
    size_t off = 0;
    off += (size_t)snprintf(buf + off, cap - off, "[");
    for (int i = 0; i < NROWS; i++) {
        char val[1024];
        size_t vo = 0;
        vo += (size_t)snprintf(val + vo, sizeof(val) - vo, "{");
        int first = 1;
        if (i % 5 != 0) {
            static const char *ev[] = { "red", "green", "blue" };
            vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
                "%s\"e\":\"%s\"", first ? "" : ",", ev[i % 3]);
            first = 0;
        }
        if (i % 5 != 1) {
            vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
                "%s\"b\":%s", first ? "" : ",", (i % 2) ? "true" : "false");
            first = 0;
        }
        if (i % 5 != 2) {
            if (i % 4 == 0)
                vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
                    "%s\"vc\":\"\"", first ? "" : ",");
            else {
                static const char *vv[] = { "aa", "bb", "cc" };
                vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
                    "%s\"vc\":\"%s\"", first ? "" : ",", vv[i % 3]);
            }
            first = 0;
        }
        /* vc2 and eall are always omitted (all NULL). */
        vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
            "%s\"vcall\":\"\"", first ? "" : ",");
        first = 0;
        vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
            "%s\"nn\":\"%s\"", first ? "" : ",", (i % 2) ? "x" : "y");
        first = 0;
        if (i % 5 != 3) {
            vo += (size_t)snprintf(val + vo, sizeof(val) - vo,
                "%s\"h\":%d", first ? "" : ",", (i % 7) - 3);
            first = 0;
        }
        vo += (size_t)snprintf(val + vo, sizeof(val) - vo, "}");
        off += (size_t)snprintf(buf + off, cap - off,
            "%s{\"key\":\"r%03d\",\"value\":%s}",
            i ? "," : "", i, val);
    }
    snprintf(buf + off, cap - off, "]");
    *out = buf;
}

static int test_agg_bitmap_null_group_run(void) {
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
        "\"splits\":8,\"max_key\":16,\"fields\":%s,"
        "\"indexes\":[\"e:bitmap\",\"b:bitmap\",\"vc:bitmap\","
        "\"vc2:bitmap\",\"vcall:bitmap\",\"eall:bitmap\",\"nn:bitmap\","
        "\"h\"]}", FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create ix");
    free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"nx\","
        "\"splits\":8,\"max_key\":16,\"fields\":%s}", FIELDS);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create nx");
    free(resp); resp = NULL;

    char *records = NULL;
    build_records(&records);
    ASSERT_NOT_NULL(records, "build records");
    if (!records) { tc_close(tc); test_env_stop(&env); return 1; }
    for (const char *o = "ix"; o; o = strcmp(o, "ix") == 0 ? "nx" : NULL) {
        size_t cap = strlen(records) + 256;
        char *ins = malloc(cap);
        snprintf(ins, cap,
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\","
            "\"records\":%s}", o, records);
        tc_request(tc, ins, &resp);
        ASSERT_CONTAINS(resp, "\"inserted\":120", "bulk insert 120");
        free(resp); resp = NULL;
        free(ins);
    }
    free(records);

    /* No criteria — popcount route (enum/bool) and varchar declines. */
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "no-criteria enum popcount matches scan (NULL group)");
    compare_shape(tc,
        "\"group_by\":[\"b\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "no-criteria bool popcount matches scan (NULL group)");
    compare_shape(tc,
        "\"group_by\":[\"vc\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "no-criteria varchar bitmap declines to scan (NULL and empty)");
    compare_shape(tc,
        "\"group_by\":[\"vc2\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "all-NULL varchar bitmap matches scan");
    compare_shape(tc,
        "\"group_by\":[\"vcall\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "all-empty varchar bitmap matches scan");
    compare_shape(tc,
        "\"group_by\":[\"eall\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "all-NULL enum bitmap matches scan");
    compare_shape(tc,
        "\"group_by\":[\"nn\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "enum bitmap no NULL rows matches scan");
    {
        char *ri = send_agg(tc, "ix",
            "\"group_by\":[\"nn\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],\"total\":true");
        ASSERT_TRUE(ri && !strstr(ri, "\"nn\":null"),
                    "group field with no NULLs emits no NULL row");
        ASSERT_CONTAINS(ri, "\"total\":2",
                        "group field with no NULLs total equals scan");
        free(ri);
    }

    /* Bitmap criteria — slot-walk route. */
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"true\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "bitmap criteria slot-walk matches scan");
    compare_shape(tc,
        "\"group_by\":[\"b\"],\"criteria\":[{\"field\":\"e\",\"op\":\"eq\",\"value\":\"red\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "bitmap criteria on other enum matches scan");
    compare_shape(tc,
        "\"group_by\":[\"eall\"],\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"true\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "all-NULL enum with bitmap criteria matches scan");

    /* Criteria on the group field itself: NULL count must be zero. */
    {
        char *ri = send_agg(tc, "ix",
            "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"e\",\"op\":\"eq\",\"value\":\"red\"}],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]");
        ASSERT_TRUE(ri && !strstr(ri, "\"e\":null"),
                    "criteria on group field emits no NULL row");
        free(ri);
    }
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"e\",\"op\":\"eq\",\"value\":\"red\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "criteria on group field matches scan");
    {
        char *ri = send_agg(tc, "ix",
            "\"group_by\":[\"e\"],"
            "\"criteria\":[{\"field\":\"e\",\"op\":\"eq\",\"value\":\"red\"}],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],\"total\":true");
        ASSERT_TRUE(ri && !strstr(ri, "\"e\":null"),
                    "zero-NULL shape emits no NULL row");
        ASSERT_CONTAINS(ri, "\"total\":1", "zero-NULL shape total equals scan");
        free(ri);
    }

    /* Btree criteria / mixed criteria: scan fallback regression cover. */
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"h\",\"op\":\"gte\",\"value\":\"0\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "btree criteria matches scan");
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"true\"},"
        "{\"field\":\"h\",\"op\":\"gte\",\"value\":\"0\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "mixed bitmap+btree criteria matches scan");

    /* Two bitmap criteria: slot walk with n_crit == 2. */
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"true\"},"
        "{\"field\":\"nn\",\"op\":\"eq\",\"value\":\"x\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "two bitmap criteria slot-walk matches scan");

    /* order_by on a bool group. */
    compare_shape(tc,
        "\"group_by\":[\"b\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"b\",\"order\":\"desc\"",
        "order_by bool group matches scan");

    /* Mutations: deletes and update-to-NULL clear bitmap bits; the NULL
       remainder must keep matching the scan on both objects. */
    for (const char *o = "ix"; o; o = strcmp(o, "ix") == 0 ? "nx" : NULL) {
        for (int i = 1; i < NROWS; i += 7) {
            char m[256];
            snprintf(m, sizeof(m),
                "{\"mode\":\"delete\",\"dir\":\"a\",\"object\":\"%s\","
                "\"key\":\"r%03d\"}", o, i);
            tc_request(tc, m, &resp);
            free(resp); resp = NULL;
        }
        for (int i = 2; i < NROWS; i += 9) {
            if (i % 7 == 1) continue;   /* deleted above */
            char m[256];
            snprintf(m, sizeof(m),
                "{\"mode\":\"update\",\"dir\":\"a\",\"object\":\"%s\","
                "\"key\":\"r%03d\",\"value\":{\"e\":null,\"b\":null}}", o, i);
            tc_request(tc, m, &resp);
            { char um[300]; snprintf(um, sizeof(um), "update-to-NULL accepted (%.200s)", resp ? resp : "(null)"); ASSERT_TRUE(resp && !strstr(resp, "\"error\""), um); }
            free(resp); resp = NULL;
        }
    }
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "after delete/update-to-NULL: enum popcount matches scan");
    compare_shape(tc,
        "\"group_by\":[\"b\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "after delete/update-to-NULL: bool popcount matches scan");
    compare_shape(tc,
        "\"group_by\":[\"e\"],\"criteria\":[{\"field\":\"nn\",\"op\":\"eq\",\"value\":\"x\"}],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "after delete/update-to-NULL: slot walk matches scan");

    /* hbm route declines to scan (sum/avg/min/max on bitmap group). */
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"h\",\"alias\":\"s\"},"
        "{\"fn\":\"avg\",\"field\":\"h\",\"alias\":\"a\"},"
        "{\"fn\":\"min\",\"field\":\"h\",\"alias\":\"mn\"},"
        "{\"fn\":\"max\",\"field\":\"h\",\"alias\":\"mx\"}]",
        "no-criteria hbm group_by enum declines to scan");
    compare_shape(tc,
        "\"group_by\":[\"vc\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"},"
        "{\"fn\":\"sum\",\"field\":\"h\",\"alias\":\"s\"}]",
        "no-criteria hbm group_by varchar declines to scan");

    /* Two group fields (scan route regression cover). */
    compare_shape(tc,
        "\"group_by\":[\"e\",\"b\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]",
        "two group fields matches scan");

    /* count(field) alongside (declines bitmap routes, regression cover). */
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"field\":\"h\",\"alias\":\"c\"}]",
        "grouped count(field) matches scan");

    /* having / order_by / limit / total / CSV. */
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"having\":[{\"field\":\"c\",\"op\":\"gt\",\"value\":\"10\"}]",
        "having matches scan");
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"c\",\"order\":\"desc\"",
        "order_by alias desc matches scan");
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"e\",\"order\":\"asc\"",
        "order_by group asc matches scan (NULL last)");
    compare_shape(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"order_by\":\"c\",\"order\":\"desc\",\"limit\":2,\"total\":true",
        "limit+total matches scan");
    compare_csv(tc,
        "\"group_by\":[\"e\"],"
        "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
        "\"format\":\"csv\",\"order_by\":\"e\"",
        "CSV group_by enum matches scan");
    {
        char *ri = send_agg(tc, "ix",
            "\"group_by\":[\"e\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],"
            "\"total\":true");
        ASSERT_CONTAINS(ri, "\"total\":4", "total includes NULL group");
        free(ri);
    }

    /* Deadline seam: popcount route and slot-walk route must answer
       query_timeout, never a partial remainder. */
    {
        int arm = test_env_ctl_set_agg_bitmap_timeout(&env, 1);
        ASSERT_EQ_INT(arm, 0, "arm popcount deadline seam");
        char *r = send_agg(tc, "ix",
            "\"timeout_ms\":60000,\"group_by\":[\"e\"],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]");
        ASSERT_NOT_NULL(r, "popcount timeout response");
        ASSERT_CONTAINS(r, "\"error\":\"query_timeout\"",
                        "popcount deadline seam answers query_timeout");
        free(r);
        test_env_ctl_set_agg_bitmap_timeout(&env, 0);
    }
    {
        int arm = test_env_ctl_set_agg_bitmap_timeout(&env, 1);
        ASSERT_EQ_INT(arm, 0, "arm slot-walk deadline seam");
        char *r = send_agg(tc, "ix",
            "\"timeout_ms\":60000,\"group_by\":[\"e\"],"
            "\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"true\"}],"
            "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}]");
        ASSERT_NOT_NULL(r, "slot-walk timeout response");
        ASSERT_CONTAINS(r, "\"error\":\"query_timeout\"",
                        "slot-walk deadline seam answers query_timeout");
        free(r);
        test_env_ctl_set_agg_bitmap_timeout(&env, 0);
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-agg-bitmap-null-group", test_agg_bitmap_null_group_run)
