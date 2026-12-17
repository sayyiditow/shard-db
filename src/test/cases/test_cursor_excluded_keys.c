/* CUR-1: excludedKeys is honored on every cursor page (btree walk and the
 * C1 small-prefilter shortcut), including total subtraction. */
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

typedef struct {
    char key[8];
    int n, m, score;
    const char *flag;
    char name[8];
} EkRow;

#define EK_N 24
static EkRow g_rows[EK_N];
static int g_sort_shape;
static int g_sort_desc;

static int hex_key(const char *key) {
    if (!key || strcmp(key, "ghost") == 0) return -1;
    if (strlen(key) != 3 || key[0] != 'k') return -1;
    int v = (key[1] - '0') * 10 + (key[2] - '0');
    return v >= 0 && v < EK_N ? v : -1;
}

static int row_matches(int shape, const EkRow *r) {
    switch (shape) {
        case 0: return 1;
        case 1: return r->m >= 2 && r->m <= 5;
        case 2: return strcmp(r->flag, "yes") == 0;
        case 3: return r->m == 3;
        case 4: return 1;
    }
    return 0;
}

static int ek_cmp(const void *pa, const void *pb) {
    const EkRow *a = pa, *b = pb;
    int c = 0;
    if (g_sort_shape == 4) {
        if (a->score != b->score) c = a->score < b->score ? -1 : 1;
        else c = strcmp(a->name, b->name);
    } else {
        c = a->n < b->n ? -1 : (a->n > b->n ? 1 : strcmp(a->key, b->key));
    }
    return g_sort_desc ? -c : c;
}

static int ek_excluded(const char *excl_csv, const char *key) {
    char buf[256];
    snprintf(buf, sizeof(buf), "%s", excl_csv);
    char *save = NULL;
    for (char *tok = strtok_r(buf, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
        if (strcmp(tok, key) == 0) return 1;
    return 0;
}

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

static int extract_total(const char *resp) {
    if (!resp) return -1;
    const char *p = SAFE_STRSTR(resp, "\"total\":");
    if (!p) return -1;
    p += strlen("\"total\":");
    if (*p == 'n') return -2;
    return atoi(p);
}

static int test_cursor_excluded_keys_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    for (int i = 0; i < EK_N; i++) {
        EkRow *r = &g_rows[i];
        snprintf(r->key, sizeof(r->key), "k%02d", i);
        r->n = i;
        r->m = i % 8;
        r->flag = (i % 2 == 0) ? "yes" : "no";
        r->score = i / 4;
        snprintf(r->name, sizeof(r->name), "nm%02d", 3 - (i % 4));
    }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"ek\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"ek\",\"object\":\"ekobj\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"m:int\",\"flag:varchar:8\","
        "\"score:int\",\"name:varchar:16\"],"
        "\"indexes\":[\"n\",\"m\",\"flag:bitmap\",\"score+name\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
    free(resp); resp = NULL;

    char *buf = malloc(32768);
    ASSERT_NOT_NULL(buf, "alloc bulk buffer");
    if (!buf) { tc_close(tc); test_env_stop(&env); return 1; }
    size_t used = (size_t)snprintf(buf, 32768, "{\"mode\":\"bulk-insert\","
        "\"dir\":\"ek\",\"object\":\"ekobj\",\"records\":[");
    for (int i = 0; i < EK_N; i++) {
        EkRow *r = &g_rows[i];
        used += (size_t)snprintf(buf + used, 32768 - used,
            "%s{\"key\":\"%s\",\"value\":{\"n\":%d,\"m\":%d,"
            "\"flag\":\"%s\",\"score\":%d,\"name\":\"%s\"}}",
            i ? "," : "", r->key, r->n, r->m, r->flag, r->score, r->name);
    }
    snprintf(buf + used, 32768 - used, "]}");
    tc_request(tc, buf, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":24", "bulk-insert 24 rows");
    free(resp); resp = NULL;
    free(buf);

    /* Confirm the selective shape is a small-prefilter ("sort") plan. */
    {
        char field[64] = {0}, order[32] = {0};
        int cheap = -1;
        plan_filter_kind_for_test(env.db_root, "ek/ekobj",
            "[{\"field\":\"m\",\"op\":\"eq\",\"value\":\"3\"}]",
            "n", 1, field, sizeof(field), order, sizeof(order), &cheap);
        ASSERT_EQ_STR(order, "sort", "selective shape plans as sort (small prefilter)");
    }

    typedef struct {
        const char *label;
        int shape;
        const char *criteria;
        const char *order_by_lit;
        const char *excluded;
        int limit;
    } Shape;
    Shape shapes[5] = {
        { "none", 0, "[]", "\"n\"", "k00,k03,k07,k12,k23,ghost", 4 },
        { "btree-range", 1,
          "[{\"field\":\"m\",\"op\":\"between\",\"value\":\"2\",\"value2\":\"5\"}]",
          "\"n\"", "k02,k05,k10,k11,k19,k23,ghost", 4 },
        { "bitmap-eq", 2,
          "[{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"yes\"}]",
          "\"n\"", "k00,k06,k14,k22,k01,ghost", 4 },
        { "selective-shortcut", 3,
          "[{\"field\":\"m\",\"op\":\"eq\",\"value\":\"3\"}]",
          "\"n\"", "k03,k00,ghost", 1 },
        { "composite", 4, "[]", "[\"score\",\"name\"]",
          "k01,k06,k03,k12,ghost", 3 },
    };

    for (int si = 0; si < 5; si++) {
        Shape *sh = &shapes[si];
        for (int dir = 0; dir < 2; dir++) {
            /* Build expected sequence: matches minus existing excluded. */
            static EkRow exp[EK_N];
            int nexp = 0;
            for (int i = 0; i < EK_N; i++) {
                if (!row_matches(sh->shape, &g_rows[i])) continue;
                if (ek_excluded(sh->excluded, g_rows[i].key)) continue;
                exp[nexp++] = g_rows[i];
            }
            g_sort_shape = sh->shape;
            g_sort_desc = dir;
            qsort(exp, (size_t)nexp, sizeof(EkRow), ek_cmp);

            static char seen[128][16];
            int nseen = 0;
            char cursor[1024] = "null";
            int terminated = 0, pages = 0, bad_total = 0, total_null = 0;
            for (; pages < 100; pages++) {
                char req[2048];
                snprintf(req, sizeof(req),
                    "{\"mode\":\"find\",\"dir\":\"ek\",\"object\":\"ekobj\","
                    "\"criteria\":%s,\"order_by\":%s,\"order\":\"%s\","
                    "\"limit\":%d,\"cursor\":%s,"
                    "\"excludedKeys\":\"%s\",\"total\":true}",
                    sh->criteria, sh->order_by_lit, dir ? "desc" : "asc",
                    sh->limit, cursor, sh->excluded);
                tc_request(tc, req, &resp);
                char label[96];
                snprintf(label, sizeof(label), "%s %s page no error",
                         sh->label, dir ? "DESC" : "ASC");
                ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL, label);
                if (!resp || strstr(resp, "\"error\"")) { free(resp); resp = NULL; break; }
                row_key_list(resp, seen, &nseen, 128);
                int tot = extract_total(resp);
                if (tot == -2) total_null = 1;
                else if (tot != nexp) bad_total = 1;
                char next[1024];
                int has_next = extract_cursor_json(resp, next, sizeof(next));
                if (has_next) {
                    snprintf(cursor, sizeof(cursor), "%s", next);
                    free(resp); resp = NULL;
                } else {
                    if (strstr(resp, "\"cursor\":null")) terminated = 1;
                    free(resp); resp = NULL;
                    pages++;
                    break;
                }
            }
            char label[96];
            snprintf(label, sizeof(label), "%s %s walk terminates",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_TRUE(terminated, label);
            snprintf(label, sizeof(label), "%s %s walk row count",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(nseen, nexp, label);
            snprintf(label, sizeof(label), "%s %s total equals matches-minus-excluded",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_TRUE(!bad_total && !total_null, label);
            int mismatch = 0;
            for (int i = 0; i < nseen && i < nexp; i++)
                if (strcmp(seen[i], exp[i].key) != 0) mismatch++;
            snprintf(label, sizeof(label), "%s %s exact ordered sequence",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(mismatch, 0, label);
            int excl_hits = 0, dups = 0;
            for (int i = 0; i < nseen; i++) {
                if (ek_excluded(sh->excluded, seen[i])) excl_hits++;
                for (int j = i + 1; j < nseen; j++)
                    if (strcmp(seen[i], seen[j]) == 0) dups++;
            }
            snprintf(label, sizeof(label), "%s %s no excluded key emitted",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(excl_hits, 0, label);
            snprintf(label, sizeof(label), "%s %s no duplicates",
                     sh->label, dir ? "DESC" : "ASC");
            ASSERT_EQ_INT(dups, 0, label);
        }
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-cursor-excluded-keys", test_cursor_excluded_keys_run)
