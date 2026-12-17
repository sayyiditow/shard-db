/* src/test/cases/test_fetch_keyset_walk.c
 * FKE-1: `fetch` pagination is a stable keyset walk over
 * (kf shard id, hash16) with opaque k1: cursor tokens.
 *
 * Wire-level cases fail on the base binary because the old cursor was a
 * skip count over live keyfile entries.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "slotcask.h"
#include "typed_row.h"
#include "packed_record.h"
#include "packed_csv_command.h"
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct {
    char **v;
    size_t n, cap;
} KeyList;

static void kl_free(KeyList *l) {
    for (size_t i = 0; i < l->n; i++) free(l->v[i]);
    free(l->v);
    memset(l, 0, sizeof(*l));
}
static int kl_add(KeyList *l, const char *s, size_t n) {
    if (l->n == l->cap) {
        size_t nc = l->cap ? l->cap * 2 : 16;
        char **nv = realloc(l->v, nc * sizeof(*nv));
        if (!nv) return -1;
        l->v = nv; l->cap = nc;
    }
    char *copy = malloc(n + 1);
    if (!copy) return -1;
    memcpy(copy, s, n); copy[n] = '\0';
    l->v[l->n++] = copy;
    return 0;
}
static int kl_contains(const KeyList *l, const char *s) {
    for (size_t i = 0; i < l->n; i++)
        if (strcmp(l->v[i], s) == 0) return 1;
    return 0;
}
static int kl_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}
static int kl_equal_set(const KeyList *a, const KeyList *b) {
    if (a->n != b->n) return 0;
    KeyList sa = {0}, sb = {0};
    for (size_t i = 0; i < a->n; i++) if (kl_add(&sa, a->v[i], strlen(a->v[i]))) return 0;
    for (size_t i = 0; i < b->n; i++) if (kl_add(&sb, b->v[i], strlen(b->v[i]))) { kl_free(&sa); return 0; }
    qsort(sa.v, sa.n, sizeof(char *), kl_cmp);
    qsort(sb.v, sb.n, sizeof(char *), kl_cmp);
    int eq = 1;
    for (size_t i = 0; i < sa.n && eq; i++) if (strcmp(sa.v[i], sb.v[i])) eq = 0;
    kl_free(&sa); kl_free(&sb);
    return eq;
}
static const char *skip_ws(const char *p) {
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    return p;
}
static const char *skip_json_value(const char *p) {
    p = skip_ws(p);
    if (*p == '"') {
        p++;
        while (*p) {
            if (*p == '\\' && p[1]) p += 2;
            else if (*p == '"') return p + 1;
            else p++;
        }
        return p;
    }
    if (*p == '{' || *p == '[') {
        char open = *p, close = open == '{' ? '}' : ']';
        int depth = 0;
        while (*p) {
            if (*p == '"') {
                p++;
                while (*p) {
                    if (*p == '\\' && p[1]) p += 2;
                    else if (*p == '"') { p++; break; }
                    else p++;
                }
                continue;
            }
            if (*p == open) depth++;
            else if (*p == close) { depth--; p++; if (!depth) return p; continue; }
            p++;
        }
        return p;
    }
    while (*p && *p != ',' && *p != '}' && *p != ']') p++;
    return p;
}
static const char *extract_json_string(const char *p, char **out) {
    p = skip_ws(p);
    if (*p != '"') return NULL;
    p++;
    const char *start = p;
    while (*p && *p != '"') {
        if (*p == '\\' && p[1]) p += 2;
        else p++;
    }
    if (*p != '"') return NULL;
    size_t n = (size_t)(p - start);
    char *s = malloc(n + 1);
    if (!s) return NULL;
    memcpy(s, start, n); s[n] = '\0';
    *out = s;
    return p + 1;
}
/* Extract keys in wire order for the three JSON fetch formats. */
static int extract_keys(const char *resp, const char *fmt, KeyList *out) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    if (fmt && strcmp(fmt, "rows") == 0) {
        const char *p = strstr(resp, "\"rows\":");
        if (!p) return -1;
        p = strchr(p, '[');
        if (!p) return -1;
        p++;
        for (;;) {
            p = skip_ws(p);
            if (*p == ']' || !*p) break;
            if (*p == ',') { p++; continue; }
            if (*p != '[') return -1;
            p = skip_ws(p + 1);
            char *key = NULL;
            const char *q = extract_json_string(p, &key);
            if (!q) return -1;
            if (kl_add(out, key, strlen(key))) { free(key); return -1; }
            free(key);
            p = q;
            while (*p && *p != ']') {
                if (*p == '"') p = skip_json_value(p);
                else p++;
            }
            if (*p == ']') p++;
        }
        return 0;
    }
    if (fmt && strcmp(fmt, "dict") == 0) {
        const char *p = strstr(resp, "\"results\":");
        if (!p) return -1;
        p = strchr(p, '{');
        if (!p) return -1;
        p++;
        for (;;) {
            p = skip_ws(p);
            if (*p == '}' || !*p) break;
            if (*p == ',') { p++; continue; }
            char *key = NULL;
            p = extract_json_string(p, &key);
            if (!p) return -1;
            if (kl_add(out, key, strlen(key))) { free(key); return -1; }
            free(key);
            p = skip_ws(p);
            if (*p != ':') return -1;
            p = skip_json_value(p + 1);
        }
        return 0;
    }
    const char *p = resp;
    while ((p = strstr(p, "\"key\":")) != NULL) {
        p += strlen("\"key\":");
        char *key = NULL;
        const char *q = extract_json_string(p, &key);
        if (!q) return -1;
        if (kl_add(out, key, strlen(key))) { free(key); return -1; }
        free(key);
        p = q;
    }
    return 0;
}
/* 1 = string cursor stored in *out (caller frees); 0 = cursor:null; -1 absent/garbage. */
static int extract_cursor(const char *resp, char **out) {
    *out = NULL;
    if (!resp) return -1;
    const char *p = strstr(resp, "\"cursor\":");
    if (!p) return -1;
    p = skip_ws(p + strlen("\"cursor\":"));
    if (!strncmp(p, "null", 4)) return 0;
    if (*p == '"') {
        char *s = NULL;
        if (!extract_json_string(p, &s)) return -1;
        *out = s;
        return 1;
    }
    return -1;
}
static void req(TestClient *tc, const char *json, char **resp) {
    *resp = NULL;
    tc_request(tc, json, resp);
}
static int add_dir(TestClient *tc, const char *dir) {
    char q[256], *r = NULL;
    snprintf(q, sizeof(q), "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", dir);
    req(tc, q, &r);
    int ok = r && !strstr(r, "\"error\"");
    free(r);
    return ok ? 0 : -1;
}
static int create_obj(TestClient *tc, const char *dir, const char *obj, int splits) {
    char q[512], *r = NULL;
    snprintf(q, sizeof(q),
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"%s\","
        "\"splits\":%d,\"max_key\":16,\"fields\":[\"n:int\"]}",
        dir, obj, splits);
    req(tc, q, &r);
    int ok = r && strstr(r, "\"status\":\"created\"");
    free(r);
    return ok ? 0 : -1;
}
static int bulk_insert_range(TestClient *tc, const char *dir, const char *obj,
                             const char *prefix, int start, int count) {
    int chunk = 400;
    for (int base = 0; base < count; base += chunk) {
        int end = base + chunk;
        if (end > count) end = count;
        size_t cap = (size_t)(end - base) * 64 + 512;
        char *q = malloc(cap);
        if (!q) return -1;
        size_t off = (size_t)snprintf(q, cap,
            "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"%s\",\"records\":[",
            dir, obj);
        int first = 1;
        for (int i = base; i < end; i++) {
            int n = snprintf(q + off, cap - off,
                "%s{\"key\":\"%s%06d\",\"value\":{\"n\":%d}}",
                first ? "" : ",", prefix, start + i, start + i);
            if (n < 0 || (size_t)n >= cap - off) { free(q); return -1; }
            off += (size_t)n;
            first = 0;
        }
        int n = snprintf(q + off, cap - off, "]}");
        if (n < 0 || (size_t)n >= cap - off) { free(q); return -1; }
        off += (size_t)n;
        char *r = NULL;
        req(tc, q, &r);
        free(q);
        int ok = r && !strstr(r, "\"error\"");
        free(r);
        if (!ok) return -1;
    }
    return 0;
}
static int delete_key_list(TestClient *tc, const char *dir, const char *obj,
                           const KeyList *keys, size_t from, size_t to) {
    for (size_t base = from; base < to; base += 400) {
        size_t end = base + 400;
        if (end > to) end = to;
        size_t cap = (end - base) * 32 + 512;
        char *q = malloc(cap);
        if (!q) return -1;
        size_t off = (size_t)snprintf(q, cap,
            "{\"mode\":\"bulk-delete\",\"dir\":\"%s\",\"object\":\"%s\",\"keys\":[",
            dir, obj);
        for (size_t i = base; i < end; i++) {
            int n = snprintf(q + off, cap - off, "%s\"%s\"",
                             i == base ? "" : ",", keys->v[i]);
            if (n < 0 || (size_t)n >= cap - off) { free(q); return -1; }
            off += (size_t)n;
        }
        int n = snprintf(q + off, cap - off, "]}");
        if (n < 0 || (size_t)n >= cap - off) { free(q); return -1; }
        char *r = NULL;
        req(tc, q, &r);
        free(q);
        int ok = r && !strstr(r, "\"error\"");
        free(r);
        if (!ok) return -1;
    }
    return 0;
}
static int fetch_page(TestClient *tc, const char *dir, const char *obj,
                      const char *fmt, int offset, int has_offset,
                      const char *cursor, int limit, char **resp) {
    char q[1024];
    size_t off = (size_t)snprintf(q, sizeof(q),
        "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":%d",
        dir, obj, limit);
    if (fmt) off += (size_t)snprintf(q + off, sizeof(q) - off, ",\"format\":\"%s\"", fmt);
    if (has_offset)
        off += (size_t)snprintf(q + off, sizeof(q) - off, ",\"offset\":%d", offset);
    if (cursor) {
        int esc = strchr(cursor, '"') || strchr(cursor, '\\');
        if (esc) {
            /* Tokens themselves are ASCII; invalid-token tests never hit this. */
            return -1;
        }
        off += (size_t)snprintf(q + off, sizeof(q) - off, ",\"cursor\":\"%s\"", cursor);
    }
    if (off >= sizeof(q)) return -1;
    req(tc, q, resp);
    return 0;
}
/* Walk all pages from `start_cursor`; concatenates keys into out. */
static int walk_all(TestClient *tc, const char *dir, const char *obj,
                    const char *fmt, int limit, const char *start_cursor,
                    KeyList *out, int *pages) {
    char *cursor = start_cursor ? strdup(start_cursor) : NULL;
    if (start_cursor && !cursor) return -1;
    int max_pages = 100000;
    int p = 0;
    while (p < max_pages) {
        char *resp = NULL;
        if (fetch_page(tc, dir, obj, fmt, 0, 0, cursor, limit, &resp) != 0) {
            free(cursor); free(resp); return -1;
        }
        free(cursor); cursor = NULL;
        p++;
        if (!resp || strstr(resp, "\"error\"")) { free(resp); return -1; }
        if (extract_keys(resp, fmt, out) != 0) { free(resp); return -1; }
        char *next = NULL;
        int cr = extract_cursor(resp, &next);
        free(resp);
        if (cr < 0) { free(next); return -1; }
        if (cr == 0) { if (pages) *pages = p; return 0; }
        cursor = next;
    }
    free(cursor);
    return -1;
}
static int full_listing(TestClient *tc, const char *dir, const char *obj,
                        const char *fmt, int total, KeyList *out) {
    char *resp = NULL;
    if (fetch_page(tc, dir, obj, fmt, 0, 0, NULL, total + 10, &resp) != 0) return -1;
    int rc = extract_keys(resp, fmt, out);
    free(resp);
    return rc;
}
static int all_distinct(const KeyList *l) {
    KeyList s = {0};
    for (size_t i = 0; i < l->n; i++) {
        if (kl_contains(&s, l->v[i])) { kl_free(&s); return 0; }
        if (kl_add(&s, l->v[i], strlen(l->v[i]))) { kl_free(&s); return 0; }
    }
    kl_free(&s);
    return 1;
}
static int seq_equal(const KeyList *a, const KeyList *b) {
    if (a->n != b->n) return 0;
    for (size_t i = 0; i < a->n; i++)
        if (strcmp(a->v[i], b->v[i])) return 0;
    return 1;
}

/* ---------------- Case 1: quiet walk equals listing, all formats ------- */
static void check_quiet_walk(TestClient *tc, const char *dir) {
    const char *obj = "walk_quiet";
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "quiet: create object");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "k", 0, 23), 0, "quiet: seed 23 rows");
    const char *fmts[] = { NULL, "rows", "dict" };
    int limits[] = { 1, 7, 23, 24 };
    for (size_t fi = 0; fi < sizeof(fmts) / sizeof(fmts[0]); fi++) {
        const char *fmt = fmts[fi];
        KeyList full = {0};
        ASSERT_EQ_INT(full_listing(tc, dir, obj, fmt, 23, &full), 0, "quiet: full listing");
        ASSERT_EQ_INT((int)full.n, 23, "quiet: full listing row count");
        for (size_t li = 0; li < sizeof(limits) / sizeof(limits[0]); li++) {
            int lim = limits[li];
            KeyList got = {0};
            int pages = 0;
            int rc = walk_all(tc, dir, obj, fmt, lim, NULL, &got, &pages);
            char desc[160];
            snprintf(desc, sizeof(desc), "quiet fmt=%s limit=%d: walk completes",
                     fmt ? fmt : "array", lim);
            ASSERT_EQ_INT(rc, 0, desc);
            snprintf(desc, sizeof(desc), "quiet fmt=%s limit=%d: no duplicates",
                     fmt ? fmt : "array", lim);
            ASSERT_TRUE(all_distinct(&got), desc);
            snprintf(desc, sizeof(desc), "quiet fmt=%s limit=%d: equals full listing order",
                     fmt ? fmt : "array", lim);
            ASSERT_TRUE(seq_equal(&got, &full), desc);
            snprintf(desc, sizeof(desc), "quiet fmt=%s limit=%d: set equals listing",
                     fmt ? fmt : "array", lim);
            ASSERT_TRUE(kl_equal_set(&got, &full), desc);
            kl_free(&got);
        }
        kl_free(&full);
    }
}

/* ---------------- Case 2: consume-and-delete walk ---------------------- */
static void check_consume_delete(TestClient *tc, const char *dir) {
    const char *obj = "walk_consume";
    const int total = 120, lim = 10;
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "consume: create object");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "c", 0, total), 0, "consume: seed");
    KeyList served = {0};
    char *cursor = NULL;
    int stop = 0;
    for (int iter = 0; iter < 100 && !stop; iter++) {
        char *resp = NULL;
        if (fetch_page(tc, dir, obj, NULL, 0, 0, cursor, lim, &resp) != 0) break;
        free(cursor); cursor = NULL;
        if (!resp || strstr(resp, "\"error\"")) { free(resp); break; }
        KeyList page = {0};
        if (extract_keys(resp, NULL, &page) != 0) { kl_free(&page); free(resp); break; }
        char *next = NULL;
        int cr = extract_cursor(resp, &next);
        free(resp);
        if (cr < 0) { kl_free(&page); free(next); break; }
        for (size_t i = 0; i < page.n; i++)
            kl_add(&served, page.v[i], strlen(page.v[i]));
        if (page.n && delete_key_list(tc, dir, obj, &page, 0, page.n) != 0) {
            kl_free(&page); free(next); break;
        }
        kl_free(&page);
        if (cr == 0) { free(next); stop = 1; }
        else cursor = next;
    }
    ASSERT_EQ_INT((int)served.n, total, "consume-delete: served every row exactly once");
    ASSERT_TRUE(all_distinct(&served), "consume-delete: no duplicate rows");
    /* Every original key must be present exactly once. */
    int missing = 0;
    for (int i = 0; i < total; i++) {
        char k[32];
        snprintf(k, sizeof(k), "c%06d", i);
        if (!kl_contains(&served, k)) missing++;
    }
    ASSERT_EQ_INT(missing, 0, "consume-delete: no rows silently lost");
    kl_free(&served);
    free(cursor);
}

/* ---------------- Case 3: growth/resplit between pages ----------------- */
static void check_growth_between_pages(TestClient *tc, TestEnv *env, const char *dir) {
    const char *obj = "walk_growth";
    const int pre = 300, lim = 25;
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(env, 64, 0), 0,
                  "growth: shrink kf shard tier to 64 slots");
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "growth: create object");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "g", 0, pre), 0, "growth: seed pre-existing");
    KeyList pre_keys = {0};
    for (int i = 0; i < pre; i++) {
        char k[32]; snprintf(k, sizeof(k), "g%06d", i);
        kl_add(&pre_keys, k, strlen(k));
    }
    KeyList served = {0};
    char *resp = NULL;
    ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, 0, 0, NULL, lim, &resp), 0,
                  "growth: page 1 request");
    if (!resp || strstr(resp, "\"error\"")) {
        ASSERT_TRUE(0, "growth: page 1 succeeds");
        free(resp); kl_free(&pre_keys); return;
    }
    ASSERT_EQ_INT(extract_keys(resp, NULL, &served), 0, "growth: page 1 keys");
    char *cursor = NULL;
    int cr = extract_cursor(resp, &cursor);
    free(resp);
    ASSERT_TRUE(cr == 1 && cursor != NULL, "growth: page 1 emits cursor");
    /* Insert enough rows to force every shard to grow/resplit. */
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "p", 0, 1600), 0,
                  "growth: bulk insert forces resplit");
    int iter = 0;
    while (cr == 1 && cursor && iter++ < 10000) {
        char *next_resp = NULL;
        if (fetch_page(tc, dir, obj, NULL, 0, 0, cursor, lim, &next_resp) != 0) break;
        free(cursor); cursor = NULL;
        if (!next_resp || strstr(next_resp, "\"error\"")) { free(next_resp); break; }
        if (extract_keys(next_resp, NULL, &served) != 0) { free(next_resp); break; }
        char *next = NULL;
        cr = extract_cursor(next_resp, &next);
        free(next_resp);
        if (cr != 1) { free(next); break; }
        cursor = next;
    }
    free(cursor);
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(env, 0, 0), 0, "growth: restore kf tier");
    ASSERT_TRUE(all_distinct(&served), "growth: zero duplicate rows across resplit");
    int missing = 0;
    for (size_t i = 0; i < pre_keys.n; i++)
        if (!kl_contains(&served, pre_keys.v[i])) missing++;
    ASSERT_EQ_INT(missing, 0, "growth: every pre-existing row served");
    kl_free(&pre_keys);
    kl_free(&served);
}

/* ---------------- Case 4: delete interleaved rows after page 1 --------- */
static void check_delete_unserved(TestClient *tc, const char *dir) {
    const char *obj = "walk_delete_unserved";
    const int total = 60, lim = 10;
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "delete-mixed: create");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "u", 0, total), 0, "delete-mixed: seed");
    char *resp = NULL;
    ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, 0, 0, NULL, lim, &resp), 0,
                  "delete-mixed: page 1");
    if (!resp || strstr(resp, "\"error\"")) {
        ASSERT_TRUE(0, "delete-mixed: page 1 succeeds");
        free(resp); return;
    }
    KeyList served = {0};
    ASSERT_EQ_INT(extract_keys(resp, NULL, &served), 0, "delete-mixed: page 1 keys");
    char *cursor = NULL;
    int cr = extract_cursor(resp, &cursor);
    free(resp);
    ASSERT_TRUE(cr == 1 && cursor != NULL, "delete-mixed: page 1 cursor");
    /* Delete every other key across the object (probe 3 case E): some are
       already served, some are not; every survivor must still be served. */
    KeyList doomed = {0};
    for (int i = 0; i < total; i += 2) {
        char k[32]; snprintf(k, sizeof(k), "u%06d", i);
        kl_add(&doomed, k, strlen(k));
    }
    ASSERT_EQ_INT((int)doomed.n, total / 2, "delete-mixed: choose half the rows");
    ASSERT_EQ_INT(delete_key_list(tc, dir, obj, &doomed, 0, doomed.n), 0,
                  "delete-mixed: delete interleaved rows");
    int iter = 0;
    while (cr == 1 && cursor && iter++ < 1000) {
        char *next_resp = NULL;
        if (fetch_page(tc, dir, obj, NULL, 0, 0, cursor, lim, &next_resp) != 0) break;
        free(cursor); cursor = NULL;
        if (!next_resp || strstr(next_resp, "\"error\"")) { free(next_resp); break; }
        if (extract_keys(next_resp, NULL, &served) != 0) { free(next_resp); break; }
        char *next = NULL;
        cr = extract_cursor(next_resp, &next);
        free(next_resp);
        if (cr != 1) { free(next); break; }
        cursor = next;
    }
    free(cursor);
    ASSERT_TRUE(all_distinct(&served), "delete-mixed: no duplicates");
    /* Survivors = all uNNNNNN not in doomed. */
    int missing = 0;
    for (int i = 0; i < total; i++) {
        char k[32]; snprintf(k, sizeof(k), "u%06d", i);
        int is_doomed = 0;
        for (size_t j = 0; j < doomed.n; j++)
            if (!strcmp(doomed.v[j], k)) { is_doomed = 1; break; }
        if (!is_doomed && !kl_contains(&served, k)) missing++;
    }
    ASSERT_EQ_INT(missing, 0, "delete-mixed: every surviving row served");
    kl_free(&served);
    kl_free(&doomed);
}


/* ---------------- Case 5: offset contiguity / tombstone+skew fixture ---- */
static int extract_csv_keys(const char *resp, KeyList *out) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    const char *p = strchr(resp, '\n');
    if (!p) return -1; /* header only */
    p++;
    while (*p) {
        const char *eol = strchr(p, '\n');
        if (!eol) eol = p + strlen(p);
        if (eol > p) {
            const char *comma = memchr(p, ',', (size_t)(eol - p));
            size_t n = comma ? (size_t)(comma - p) : (size_t)(eol - p);
            if (kl_add(out, p, n)) return -1;
        }
        if (!*eol) break;
        p = eol + 1;
    }
    return 0;
}
static int skew_kf_headers(const TestEnv *env, const char *dir, const char *obj, int splits) {
    for (int s = 0; s < splits; s++) {
        char path[512];
        snprintf(path, sizeof(path), "%s/%s/%s/data/kf/%03d.kf",
                 env->db_root, dir, obj, s);
        int fd = open(path, O_WRONLY);
        if (fd < 0) return -1;
        uint64_t wrong_total = 9000000ULL + (uint64_t)s;
        uint64_t wrong_deleted = 8999999ULL;
        ssize_t a = pwrite(fd, &wrong_total, sizeof(wrong_total), 8);
        ssize_t b = pwrite(fd, &wrong_deleted, sizeof(wrong_deleted), 16);
        close(fd);
        if (a != (ssize_t)sizeof(wrong_total) || b != (ssize_t)sizeof(wrong_deleted))
            return -1;
    }
    return 0;
}
static void check_offset_contiguity(TestClient *tc, TestEnv *env, const char *dir) {
    const char *obj = "walk_offset";
    const int total = 52;
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "offset: create object");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "a", 0, 60), 0, "offset: seed 60");
    /* Delete a third (20 rows), then insert 12 new rows. */
    KeyList doomed = {0};
    for (int i = 0; i < 20; i++) {
        char k[32]; snprintf(k, sizeof(k), "a%06d", i);
        kl_add(&doomed, k, strlen(k));
    }
    ASSERT_EQ_INT(delete_key_list(tc, dir, obj, &doomed, 0, doomed.n), 0,
                  "offset: delete a third");
    kl_free(&doomed);
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "b", 0, 12), 0,
                  "offset: insert again");
    ASSERT_EQ_INT(skew_kf_headers(env, dir, obj, 8), 0,
                  "offset: skew kf header counters");

    KeyList full = {0};
    ASSERT_EQ_INT(full_listing(tc, dir, obj, NULL, total, &full), 0,
                  "offset: full listing");
    ASSERT_EQ_INT((int)full.n, total, "offset: full listing count");
    ASSERT_TRUE(all_distinct(&full), "offset: full listing distinct");

    const char *fmts[] = { NULL, "rows", "dict" };
    for (size_t fi = 0; fi < sizeof(fmts)/sizeof(fmts[0]); fi++) {
        const char *fmt = fmts[fi];
        KeyList got = {0};
        const int page = 7;
        for (int off = 0; off < total; off += page) {
            char *resp = NULL;
            if (fetch_page(tc, dir, obj, fmt, off, 1, NULL, page, &resp) != 0) break;
            if (!resp || strstr(resp, "\"error\"")) { free(resp); break; }
            if (extract_keys(resp, fmt, &got) != 0) { free(resp); break; }
            free(resp);
        }
        char desc[160];
        snprintf(desc, sizeof(desc), "offset fmt=%s: pages contiguous and complete",
                 fmt ? fmt : "array");
        ASSERT_TRUE(seq_equal(&got, &full), desc);
        snprintf(desc, sizeof(desc), "offset fmt=%s: no duplicates",
                 fmt ? fmt : "array");
        ASSERT_TRUE(all_distinct(&got), desc);
        kl_free(&got);
    }
    /* CSV offset pages (header skipped by extractor). */
    {
        KeyList got = {0};
        const int page = 7;
        for (int off = 0; off < total; off += page) {
            char *resp = NULL;
            if (fetch_page(tc, dir, obj, "csv", off, 1, NULL, page, &resp) != 0) break;
            if (!resp || strstr(resp, "\"error\"")) { free(resp); break; }
            if (extract_csv_keys(resp, &got) != 0) { free(resp); break; }
            free(resp);
        }
        ASSERT_TRUE(seq_equal(&got, &full), "offset csv: pages contiguous and complete");
        ASSERT_TRUE(all_distinct(&got), "offset csv: no duplicates");
        kl_free(&got);
        char *resp = NULL;
        ASSERT_EQ_INT(fetch_page(tc, dir, obj, "csv", total, 1, NULL, 5, &resp), 0,
                      "offset csv: beyond end request");
        const char *nl = resp ? strchr(resp, '\n') : NULL;
        ASSERT_TRUE(resp && !strstr(resp, "\"error\"") && nl && nl[1] == '\0',
                    "offset csv: beyond-end returns header only");
        free(resp);
    }
    /* Legacy \x1F text protocol fetch keeps the same offset order. */
    {
        KeyList got = {0};
        const int page = 7;
        for (int off = 0; off < total; off += page) {
            char q[512];
            snprintf(q, sizeof(q), "fetch\x1F" "%s\x1F%s\x1F%d\x1F%d",
                     dir, obj, off, page);
            char *resp = NULL;
            req(tc, q, &resp);
            if (!resp || strstr(resp, "\"error\"")) { free(resp); break; }
            if (extract_keys(resp, NULL, &got) != 0) { free(resp); break; }
            free(resp);
        }
        ASSERT_TRUE(seq_equal(&got, &full), "legacy fetch offset pages contiguous and complete");
        ASSERT_TRUE(all_distinct(&got), "legacy fetch offset pages no duplicates");
        kl_free(&got);
    }
    /* Offset alone, beyond end: cursor is null. */
    {
        char *resp = NULL;
        ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, total + 5, 1, NULL, 5, &resp), 0,
                      "offset beyond end request");
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "offset beyond end succeeds");
        ASSERT_CONTAINS(resp, "\"results\":[]", "offset beyond end has empty results");
        ASSERT_CONTAINS(resp, "\"cursor\":null", "offset beyond end has null cursor");
        free(resp);
    }
    /* Offset page -> its cursor continues contiguously; offset:0 + cursor allowed. */
    {
        char *resp = NULL;
        ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, 0, 1, NULL, 7, &resp), 0,
                      "offset->cursor: first page");
        KeyList first = {0};
        ASSERT_EQ_INT(extract_keys(resp, NULL, &first), 0, "offset->cursor: first keys");
        char *tok = NULL;
        int cr = extract_cursor(resp, &tok);
        free(resp);
        ASSERT_TRUE(cr == 1 && tok != NULL, "offset->cursor: first page cursor token");
        if (cr == 1 && tok) {
            char *next = NULL;
            ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, 0, 1, tok, 7, &next), 0,
                          "offset->cursor: second page request");
            KeyList second = {0};
            ASSERT_EQ_INT(extract_keys(next, NULL, &second), 0, "offset->cursor: second keys");
            free(next);
            KeyList combined = {0};
            for (size_t i = 0; i < first.n; i++) kl_add(&combined, first.v[i], strlen(first.v[i]));
            for (size_t i = 0; i < second.n; i++) kl_add(&combined, second.v[i], strlen(second.v[i]));
            KeyList expect = {0};
            for (size_t i = 0; i < combined.n && i < full.n; i++)
                kl_add(&expect, full.v[i], strlen(full.v[i]));
            ASSERT_TRUE(seq_equal(&combined, &expect), "offset->cursor: contiguous rows");
            kl_free(&combined); kl_free(&expect); kl_free(&second);
        }
        free(tok); kl_free(&first);
    }
    kl_free(&full);
}

/* ---------------- Case 6: token shape, stale, invalid, conflicts -------- */
static int token_shape_ok(const char *tok, int splits) {
    if (!tok) return 0;
    int rounded = 0, shard = 0;
    int n = 0;
    if (sscanf(tok, "k1:%d:%d:%n", &rounded, &shard, &n) != 2) return 0;
    if (rounded != splits || shard < 0 || shard >= splits) return 0;
    char prefix[32];
    snprintf(prefix, sizeof(prefix), "k1:%d:%d:", splits, shard);
    if (strncmp(tok, prefix, strlen(prefix)) != 0) return 0;
    const char *hex = tok + strlen(prefix);
    if (strlen(hex) != 32) return 0;
    for (int i = 0; i < 32; i++)
        if (!((hex[i] >= '0' && hex[i] <= '9') || (hex[i] >= 'a' && hex[i] <= 'f')))
            return 0;
    return 1;
}
static void expect_fetch_error(TestClient *tc, const char *request,
                               const char *needle, const char *desc) {
    char *resp = NULL;
    req(tc, request, &resp);
    char d[400];
    snprintf(d, sizeof(d), "%s: expected error '%s' (got %.180s)", desc, needle,
             resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") && strstr(resp, needle), d);
    free(resp);
}
static void check_tokens(TestClient *tc, const char *dir) {
    const char *obj = "walk_tokens";
    ASSERT_EQ_INT(create_obj(tc, dir, obj, 8), 0, "tokens: create object");
    ASSERT_EQ_INT(bulk_insert_range(tc, dir, obj, "t", 0, 20), 0, "tokens: seed");
    char *resp = NULL;
    ASSERT_EQ_INT(fetch_page(tc, dir, obj, NULL, 0, 0, NULL, 5, &resp), 0,
                  "tokens: first page");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "tokens: first page ok");
    char *tok = NULL;
    int cr = extract_cursor(resp, &tok);
    free(resp);
    ASSERT_EQ_INT(cr, 1, "tokens: page 1 emits string cursor");
    ASSERT_TRUE(token_shape_ok(tok, 8), "tokens: cursor is k1:<splits>:<shard>:<32 hex>");
    if (!tok) return;
    char tokcopy[128];
    snprintf(tokcopy, sizeof(tokcopy), "%s", tok);

    /* cursor:null and absent both start; numeric / empty / malformed invalid. */
    {
        char q[512], *r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,\"cursor\":null}",
            dir, obj);
        req(tc, q, &r);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "tokens: cursor:null starts a walk");
        free(r);
    }
    const char *bad_cursors[] = {
        "\"1\"", "\"0\"", "\"\"", "\"null\"", "\"junk\"",
        "\"k1:8:8:00000000000000000000000000000000\"",
        "\"k1:8:0:0000000000000000000000000000000\"",
        "\"k1:8:0:000000000000000000000000000000000\"",
        "\"k1:8:0:0000000000000000000000000000000A\"",
        "5", "true", "{}", "[]"
    };
    for (size_t i = 0; i < sizeof(bad_cursors)/sizeof(bad_cursors[0]); i++) {
        char q[512];
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,\"cursor\":%s}",
            dir, obj, bad_cursors[i]);
        char desc[128];
        snprintf(desc, sizeof(desc), "tokens: invalid cursor case %zu", i);
        expect_fetch_error(tc, q, "invalid cursor", desc);
    }
    /* cursor + positive offset is rejected; offset:0 + cursor works. */
    {
        char q[512];
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"offset\":1,\"cursor\":\"%s\"}", dir, obj, tokcopy);
        expect_fetch_error(tc, q, "offset cannot be combined with cursor",
                           "tokens: cursor+offset rejected");
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"offset\":0,\"cursor\":\"%s\"}", dir, obj, tokcopy);
        char *r = NULL;
        req(tc, q, &r);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "tokens: offset:0 + cursor allowed");
        free(r);
    }
    /* csv + cursor rejected; csv + cursor:null allowed. */
    {
        char q[512];
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"format\":\"csv\",\"cursor\":\"%s\"}", dir, obj, tokcopy);
        expect_fetch_error(tc, q, "cursor cannot be combined with format csv",
                           "tokens: csv+cursor rejected");
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"format\":\"csv\",\"cursor\":null}", dir, obj);
        char *r = NULL;
        req(tc, q, &r);
        ASSERT_TRUE(r && !strstr(r, "\"error\"") && strstr(r, "key,"),
                    "tokens: csv + cursor:null allowed");
        free(r);
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"format\":\"csv\",\"total\":true}", dir, obj);
        expect_fetch_error(tc, q, "total with format=csv is not supported",
                           "tokens: csv+total still errors");
    }
    /* total:true returns numeric live count and keeps cursor in every JSON format. */
    {
        char q[512], *r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,\"total\":true}",
            dir, obj);
        req(tc, q, &r);
        ASSERT_CONTAINS(r, "\"results\":[", "tokens: total keeps results envelope");
        ASSERT_TRUE(r && !strstr(r, "\"rows\":"), "tokens: total does not rename to rows");
        ASSERT_CONTAINS(r, "\"total\":20", "tokens: total numeric live count");
        ASSERT_TRUE(r && strstr(r, "\"cursor\":\"k1:"), "tokens: total keeps cursor token");
        free(r); r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"format\":\"rows\",\"total\":true}", dir, obj);
        req(tc, q, &r);
        ASSERT_CONTAINS(r, "\"columns\":[", "tokens: rows total envelope");
        ASSERT_CONTAINS(r, "\"cursor\":\"k1:", "tokens: rows cursor member");
        ASSERT_CONTAINS(r, "\"total\":20", "tokens: rows total value");
        free(r); r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"format\":\"dict\",\"total\":true}", dir, obj);
        req(tc, q, &r);
        ASSERT_CONTAINS(r, "\"results\":{", "tokens: dict total envelope");
        ASSERT_CONTAINS(r, "\"cursor\":\"k1:", "tokens: dict cursor member");
        ASSERT_CONTAINS(r, "\"total\":20", "tokens: dict total value");
        free(r);
    }
    /* Large limit on a small object succeeds (heap bounded by live count). */
    {
        char q[512], *r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":1000000000}",
            dir, obj);
        req(tc, q, &r);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "tokens: huge limit on small object succeeds");
        ASSERT_CONTAINS(r, "\"cursor\":null", "tokens: huge limit completes with null cursor");
        free(r);
    }
    /* Reshard invalidates the old token with the distinct stale message. */
    {
        char q[512], *r = NULL;
        snprintf(q, sizeof(q),
            "{\"mode\":\"vacuum\",\"dir\":\"%s\",\"object\":\"%s\",\"splits\":16}",
            dir, obj);
        req(tc, q, &r);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "tokens: vacuum splits=16 succeeds");
        free(r);
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"cursor\":\"%s\"}", dir, obj, tokcopy);
        expect_fetch_error(tc, q,
            "cursor is stale: object was resharded; restart the walk",
            "tokens: stale cursor after reshard");
        /* A well-formed token for the new splits but out-of-range shard is invalid. */
        snprintf(q, sizeof(q),
            "{\"mode\":\"fetch\",\"dir\":\"%s\",\"object\":\"%s\",\"limit\":5,"
            "\"cursor\":\"k1:16:16:00000000000000000000000000000000\"}", dir, obj);
        expect_fetch_error(tc, q, "invalid cursor",
                           "tokens: out-of-range shard on current splits invalid");
    }
    free(tok);
}

/* ---------------- Direct primitive tests (budget / carry-over) --------- */
typedef struct {
    TypedSchema *ts;
    FieldSchema fs;
    Schema sc;
    SlotcaskDb db;
    char root[96];
    int opened;
} PFix;
static int pfix_remove(const char *p, const struct stat *st, int kind, struct FTW *walk) {
    (void)st; (void)walk;
    return kind == FTW_DP ? rmdir(p) : unlink(p);
}
static void pfix_close(PFix *f) {
    if (f->opened) slotcask_close(&f->db);
    slotcask_shutdown();
    free(f->ts);
    if (f->root[0]) nftw(f->root, pfix_remove, 16, FTW_DEPTH | FTW_PHYS);
}
static int pfix_open(PFix *f, int splits) {
    memset(f, 0, sizeof(*f));
    f->ts = calloc(1, sizeof(*f->ts));
    if (!f->ts) return -1;
    f->ts->typed = 1;
    f->ts->nfields = 1;
    const char *types[1] = { "int" };
    parse_field_type(types[0], &f->ts->fields[0]);
    snprintf(f->ts->fields[0].name, sizeof(f->ts->fields[0].name), "n");
    f->ts->fields[0].name_len = 1;
    if (typed_schema_bind_packed(f->ts, types, 1, NULL, 0) != DEC_OK) { TAP_DIAG("# pfix bind failed\n"); return -1; }
    size_t bound = 0;
    if (pkr_slot_bound(&f->ts->packed, 32, &bound) != DEC_OK) { TAP_DIAG("# pfix bound failed\n"); return -1; }
    f->sc = (Schema){ .splits = splits, .streams = 1, .slot_size = (int)bound,
                      .max_key = 32, .max_value = f->ts->total_size };
    f->fs.ts = f->ts;
    f->fs.auto_key_schema_snapshot = f->sc;
    strcpy(f->root, "/tmp/shard-fetch-keyset-XXXXXX");
    if (!mkdtemp(f->root)) { TAP_DIAG("# pfix mkdtemp failed\n"); return -1; }
    slotcask_init(64, 64);
    int rc = slotcask_open(&f->db, f->root, splits, 1, (int)bound);
    if (rc) TAP_DIAG("# pfix open failed rc=%d errno=%d (%s)\n", rc, errno, strerror(errno));
    f->opened = rc == 0;
    return rc;
}
static int pfix_seed(PFix *f, const char *key, int n) {
    char json[64];
    snprintf(json, sizeof(json), "{\"n\":%d}", n);
    uint8_t *bytes = NULL; size_t len = 0;
    if (typed_encode_alloc(f->ts, json, 1, NULL, NULL, &bytes, &len, NULL, 0) != 0)
        return -1;
    SlotcaskUpsertOpts opts = { .record_hdr2 = PKR_FLAGS };
    int rc = slotcask_upsert_with_hooks(&f->db, -1, key, strlen(key), bytes, len, &opts, NULL);
    free(bytes);
    return rc;
}
static int walk_capture_cb(const uint8_t hash[16], const void *key, size_t klen,
                           const void *value, size_t vlen, uint8_t hdr2, void *ctx) {
    (void)hash; (void)value; (void)vlen; (void)hdr2;
    KeyList *kl = ctx;
    return kl_add(kl, (const char *)key, klen);
}
static void check_direct_budget_and_carry(TestEnv *env) {
    (void)env;
    PFix f;
    if (pfix_open(&f, 1)) { ASSERT_TRUE(0, "direct: open budget fixture"); pfix_close(&f); return; }
    for (int i = 0; i < 128; i++) {
        char k[16]; snprintf(k, sizeof(k), "a%03d", i);
        if (pfix_seed(&f, k, i)) break;
    }
    {
        KeyList got = {0};
        size_t retained = 0;
        SlotcaskCursorPos last = {0};
        int rc = slotcask_walk_live_after_checked(&f.db, NULL, 0, 128, 65536,
            &retained, walk_capture_cb, &got, &last);
        ASSERT_EQ_INT(rc, 0, "direct: quiet primitive walk completes");
        ASSERT_EQ_INT((int)got.n, 128, "direct: quiet primitive returns all rows");
        ASSERT_EQ_INT((int)retained, 0, "direct: heap charge released");
        kl_free(&got);
    }
    {
        /* 240 bytes permits capacity 8 (8*24=192); reaching 16 entries (384)
           must fail with ENOMEM and leave retained unchanged. */
        KeyList got = {0};
        size_t retained = 0;
        errno = 0;
        int rc = slotcask_walk_live_after_checked(&f.db, NULL, 0, 128, 240,
            &retained, walk_capture_cb, &got, NULL);
        ASSERT_EQ_INT(rc, -1, "direct: tiny budget fails");
        ASSERT_EQ_INT(errno, ENOMEM, "direct: tiny budget returns ENOMEM");
        ASSERT_EQ_INT((int)retained, 0, "direct: tiny-budget heap charge released");
        kl_free(&got);
    }
    {
        KeyList got = {0};
        size_t retained = 0;
        int rc = slotcask_walk_live_after_checked(&f.db, NULL, 0, 4, 240,
            &retained, walk_capture_cb, &got, NULL);
        ASSERT_EQ_INT(rc, 0, "direct: tiny budget succeeds for bounded page");
        ASSERT_EQ_INT((int)got.n, 4, "direct: bounded page returns requested rows");
        ASSERT_EQ_INT((int)retained, 0, "direct: bounded page charge released");
        kl_free(&got);
    }
    pfix_close(&f);

    /* Multi-shard fixture: offset listing must equal cursor-walk listing at
       every offset, including shard-boundary carry-over. */
    extern _Atomic size_t g_shard_test_kf_initial_slots;
    atomic_store(&g_shard_test_kf_initial_slots, 64);
    if (pfix_open(&f, 8)) {
        atomic_store(&g_shard_test_kf_initial_slots, 0);
        ASSERT_TRUE(0, "direct: open multi-shard fixture");
        pfix_close(&f);
        return;
    }
    atomic_store(&g_shard_test_kf_initial_slots, 0);
    for (int i = 0; i < 200; i++) {
        char k[16]; snprintf(k, sizeof(k), "m%03d", i);
        if (pfix_seed(&f, k, i)) break;
    }
    KeyList full = {0};
    {
        SlotcaskCursorPos after, last;
        int have = 0;
        for (;;) {
            KeyList page = {0};
            size_t retained = 0;
            int rc = slotcask_walk_live_after_checked(&f.db, have ? &after : NULL,
                0, 7, 65536, &retained, walk_capture_cb, &page, &last);
            if (rc != 0) break;
            ASSERT_EQ_INT((int)retained, 0, "direct: cursor page charge released");
            int more = page.n == 7;
            for (size_t i = 0; i < page.n; i++)
                kl_add(&full, page.v[i], strlen(page.v[i]));
            kl_free(&page);
            if (!more) break;
            after = last; have = 1;
        }
    }
    ASSERT_EQ_INT((int)full.n, 200, "direct: cursor listing sees all records");
    ASSERT_TRUE(all_distinct(&full), "direct: cursor listing has no duplicates");
    for (int off = 0; off <= 200; off++) {
        KeyList page = {0};
        size_t retained = 0;
        int rc = slotcask_walk_live_after_checked(&f.db, NULL, off, 5, 65536,
            &retained, walk_capture_cb, &page, NULL);
        if (rc != 0) { ASSERT_EQ_INT(rc, 0, "direct: offset walk succeeds"); kl_free(&page); break; }
        size_t expect_n = off < 200 ? (size_t)(200 - off < 5 ? 200 - off : 5) : 0;
        int eq = page.n == expect_n;
        for (size_t i = 0; eq && i < page.n; i++)
            if (strcmp(page.v[i], full.v[off + (int)i])) eq = 0;
        if (!eq) {
            char d[128]; snprintf(d, sizeof(d), "direct: offset %d matches cursor listing", off);
            ASSERT_TRUE(0, d);
            kl_free(&page);
            break;
        }
        ASSERT_EQ_INT((int)retained, 0, "direct: offset page charge released");
        kl_free(&page);
    }
    kl_free(&full);
    pfix_close(&f);
}

static int test_fetch_keyset_walk_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    ASSERT_EQ_INT(add_dir(tc, "default"), 0, "add-dir default");

    check_quiet_walk(tc, "default");
    check_consume_delete(tc, "default");
    check_delete_unserved(tc, "default");
    check_offset_contiguity(tc, &env, "default");
    check_tokens(tc, "default");
    check_growth_between_pages(tc, &env, "default");
    check_direct_budget_and_carry(&env);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-fetch-keyset-walk", test_fetch_keyset_walk_run)
