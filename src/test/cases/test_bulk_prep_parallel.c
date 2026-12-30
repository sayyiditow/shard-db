/* src/test/cases/test_bulk_prep_parallel.c
 *
 * Phase B of docs/plans/2026-12-29-bulk-prep-single-pass.md: preparation on the
 * compute pool must answer exactly as the one-thread path does. Chunks are
 * forced small so every boundary case is reached with small inputs.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include "test_runner.h"
#include "test_assert.h"
#include "bappend.h"
#include "fixtures.h"
#include "test_client.h"
#include "types.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"

#define DIR "bpq"
#define FIELDS "\"max_key\":16,\"fields\":[\"a:int\",\"s:varchar:32\"]"
#define IDX FIELDS ",\"indexes\":[\"a\",\"s\"]"

void bulk_prep_replies_and_syntax(void);

static const size_t CHUNKS[] = {1, 7, 64, 4096};
#define NCHUNKS (sizeof CHUNKS / sizeof CHUNKS[0])

static char *bpq(ShardDb *db, const char *json) {
    char *r = NULL;
    (void)tu_pdb_request(db, json, &r);
    char *out = strdup(r ? r : "");
    shard_db_free_result(r);
    size_t n = strlen(out);
    while (n && (out[n - 1] == '\n' || out[n - 1] == '\r')) out[--n] = 0;
    return out;
}

static void bpq_object(ShardDb *db, const char *obj, const char *extra) {
    char req[768];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    free(bpq(db, req));
    tu_pdb_drop_object(db, DIR, obj);
    snprintf(req, sizeof req,
             "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"%s\",\"splits\":8,%s}",
             DIR, obj, extra);
    free(bpq(db, req));
}

static char *bpq_get(ShardDb *db, const char *obj, const char *mode, const char *key) {
    char req[256];
    snprintf(req, sizeof req, "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"key\":\"%s\"}",
             mode, DIR, obj, key);
    return bpq(db, req);
}

static long bpq_count(ShardDb *db, const char *obj) {
    char req[256];
    snprintf(req, sizeof req, "{\"mode\":\"count\",\"dir\":\"%s\",\"object\":\"%s\"}", DIR, obj);
    char *r = bpq(db, req);
    long n = atol(r);
    free(r);
    return n;
}

/* body_key: "records" (text is JSON) or "data" (text is the escaped CSV string). */
static char *bpq_send(ShardDb *db, const char *mode, const char *obj, const char *body_key,
                      const char *text, const char *extra) {
    size_t cap = strlen(text) + strlen(extra) + 256;
    char *req = malloc(cap);
    int quoted = !strcmp(body_key, "data");
    snprintf(req, cap, "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"%s\":%s%s%s%s}",
             mode, DIR, obj, body_key, quoted ? "\"" : "", text, quoted ? "\"" : "", extra);
    char *r = bpq(db, req);
    free(req);
    return r;
}

/* What the indexes answer; keys are left out when the server draws them. */
static char *bpq_indexed(ShardDb *db, const char *obj, int keys) {
    char req[320];
    snprintf(req, sizeof req,
             "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"criteria\":"
             "[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}]%s}",
             keys ? "find" : "count", DIR, obj,
             keys ? ",\"order_by\":\"a\",\"limit\":10000" : "");
    return bpq(db, req);
}

/* The same request on a fresh object, on one thread and with forced chunks:
 * the reply, the record count and what the indexes answer must be identical. `seed` fills the object. */
static void bpq_same(ShardDb *db, const char *fields, const char *seed, const char *mode,
                     const char *body_key, const char *text, const char *extra, const char *label) {
    shard_test_ctl_reset();
    bpq_object(db, "same", fields);
    if (seed) free(bpq_send(db, "bulk-insert", "same", "records", seed, ""));
    char *want = bpq_send(db, mode, "same", body_key, text, extra);
    long want_n = bpq_count(db, "same");
    int keys = !strstr(fields, "auto_key");
    char *want_ix = bpq_indexed(db, "same", keys);
    for (size_t c = 0; c < NCHUNKS; c++) {
        bpq_object(db, "same", fields);
        if (seed) free(bpq_send(db, "bulk-insert", "same", "records", seed, ""));
        g_typed_bulk_chunk_bytes = CHUNKS[c];
        char *got = bpq_send(db, mode, "same", body_key, text, extra);
        g_typed_bulk_chunk_bytes = 0;
        long got_n = bpq_count(db, "same");
        char *got_ix = bpq_indexed(db, "same", keys);
        int same = !strcmp(want, got) && want_n == got_n && !strcmp(want_ix, got_ix);
        free(got_ix);
        if (!same)
            TAP_DIAG("%s chunk=%zu count %ld/%ld want %.400s got %.400s", label, CHUNKS[c],
                     want_n, got_n, want, got);
        ASSERT_TRUE(same, label);
        free(got);
    }
    free(want);
    free(want_ix);
    tu_pdb_drop_object(db, DIR, "same");
}

/* Case 1: phase A replies and syntax errors, with forced chunks. */
static int test_bulk_par_replies(void) {
    for (size_t c = 0; c < NCHUNKS; c++) {
        shard_test_ctl_reset();
        g_typed_bulk_chunk_bytes = CHUNKS[c];
        bulk_prep_replies_and_syntax();
        g_typed_bulk_chunk_bytes = 0;
        ASSERT_TRUE(atomic_load(&g_shard_test_bulk_par_parses) > 0, "the parallel path ran");
    }
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 2: text made to mislead a splitter. */
static int test_bulk_par_splitter(void) {
    ShardDb *db = test_get_process_db();
    static const char *const text[] = {
        "[{\"key\":\"a,]}\\\"\",\"value\":{\"a\":1,\"s\":\"x,y]z}w\\\\\"}},"
        "{\"key\":\"b\\\\\\\"\",\"value\":{\"a\":2,\"s\":\"\\\\\\\",\"}},"
        "{\"key\":\"c\",\"value\":{\"a\":3},\"z\":[[[{\"q\":[1,2]}]],3]},"
        "{\"key\":\"d\",\"value\":{\"a\":4}}]",
        "{\"k,1\":{\"a\":1,\"s\":\",]\"},\"k]2\":{\"a\":2},\"k}3\":{\"a\":3,\"s\":\"{[\"}}",
        /* wrong bracket kinds, unterminated string, empty records */
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\":\"k2\",\"value\":{\"a\":1]},{\"key\":\"k3\"}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\":\"k2\",\"value\":{\"a\":[1}]}]",
        "[,]", "[ ]", "{ }", "[{\"key\":\"k1\",\"value\":{\"a\":1}},,{\"key\":\"k2\",\"value\":{}}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\":\"k2\",\"value\":{\"s\":\"open}}]",
        "[1,2,3]", "[[1],[2,[3]]]",
    };
    for (size_t i = 0; i < sizeof text / sizeof text[0]; i++) {
        char label[32];
        snprintf(label, sizeof label, "splitter %zu", i);
        bpq_same(db, FIELDS, NULL, "bulk-insert", "records", text[i], "", label);
    }
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 3: CSV cuts at line ends. Case 4: duplicates across chunks. */
static int test_bulk_par_csv_dups(void) {
    ShardDb *db = test_get_process_db();
    bpq_same(db, IDX, NULL, "bulk-insert-delimited", "data",
             "c1,1,x\\r\\nc2,2,y\\r\\n\\r\\n\\n\\nc3,3,a-line-much-longer-than-a-chunk\\rc4,4,w\\nbad\\nc5,5,last", "",
             "csv cuts");
    bpq_same(db, FIELDS, NULL, "bulk-insert-delimited", "data", "\\n\\r\\n\\n", "", "csv only blank lines");
    bpq_same(db, IDX, NULL, "bulk-insert", "records",
             "{\"d1\":{\"a\":1},\"d2\":{\"a\":2},\"d3\":{\"a\":3},\"d4\":{\"a\":4},\"d1\":{\"a\":5}}", "",
             "plain duplicate");
    bpq_same(db, "\"max_key\":16,\"fields\":[\"a:int\"],\"auto_key\":\"uuid\"", NULL, "bulk-insert",
             "records",
             "[{\"key\":\"3f2504e0-4f89-41d3-9a0c-0305e82c3301\",\"value\":{\"a\":1}},"
             "{\"key\":\"3f2504e0-4f89-41d3-9a0c-0305e82c3302\",\"value\":{\"a\":2}},"
             "{\"key\":\"3F2504E0-4F89-41D3-9A0C-0305E82C3301\",\"value\":{\"a\":3}}]", "",
             "duplicate in two spellings");

    /* supplied against generated, and numbers assigned in input order */
    for (size_t c = 0; c < NCHUNKS; c++) {
        shard_test_ctl_reset();
        bpq_object(db, "sq", "\"max_key\":8,\"fields\":[\"a:int\"],\"auto_key\":\"seq(bpq_seq)\"");
        char *r = bpq_send(db, "bulk-insert", "sq", "records", "[{\"value\":{\"a\":0}}]", "");
        const char *p = strstr(r, "\"keys\":[\"");
        long first = p ? atol(p + 9) : -1;
        free(r);
        ASSERT_TRUE(first >= 0, "first generated key");
        char text[512];
        g_typed_bulk_chunk_bytes = CHUNKS[c];
        snprintf(text, sizeof text,
                 "[{\"key\":\"%ld\",\"value\":{\"a\":1}},{\"value\":{\"a\":2}}]", first + 1);
        r = bpq_send(db, "bulk-insert", "sq", "records", text, "");
        ASSERT_CONTAINS(r, "duplicate key in records", "supplied equals generated");
        free(r);
        r = bpq_send(db, "bulk-insert", "sq", "records",
                     "[{\"value\":{\"a\":10}},{\"key\":\"900\",\"value\":{\"a\":11}},"
                     "{\"value\":{\"a\":12}},{\"value\":{\"a\":13}},{\"key\":\"901\",\"value\":{\"a\":14}},"
                     "{\"value\":{\"a\":15}}]", "");
        g_typed_bulk_chunk_bytes = 0;
        char want[256];
        snprintf(want, sizeof want, "\"keys\":[\"%ld\",\"900\",\"%ld\",\"%ld\",\"901\",\"%ld\"]",
                 first + 2, first + 3, first + 4, first + 5);
        if (!strstr(r, want)) TAP_DIAG("want %s got %s", want, r);
        ASSERT_TRUE(strstr(r, want) != NULL, "generated numbers follow input order");
        free(r);
        char key[32];
        snprintf(key, sizeof key, "%ld", first + 4);
        r = bpq_get(db, "sq", "get", key);
        ASSERT_CONTAINS(r, "13", "each generated key holds its own row");
        free(r);
        tu_pdb_drop_object(db, DIR, "sq");
    }
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

static char *bpq_rows(int n, const char *extra) {
    size_t cap = (size_t)n * 96 + strlen(extra) + 64, off = 0;
    char *body = malloc(cap);
    off = tappendf(body, cap, off, "[");
    for (int i = 0; i < n; i++)
        off = tappendf(body, cap, off, "%s{\"key\":\"r%05d\",\"value\":{\"a\":%d,\"s\":\"v%d\"}}",
                       i ? "," : "", i, i, i);
    tappendf(body, cap, off, "%s]", extra);
    return body;
}

/* Case 5: a budget that runs out inside a worker. */
static int test_bulk_par_budget(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    const int N = 2000;
    char *body = bpq_rows(N, "");
    const char *const fields[] = {FIELDS, IDX};
    for (int f = 0; f < 2; f++) {
        int full = 0, refused = 0;
        for (size_t budget = 6u << 20; budget >= 32u << 10; budget -= budget > (1u << 20) ? 128u << 10 : 32u << 10) {
            shard_test_ctl_reset();
            db->query_buffer_max_bytes = saved;
            bpq_object(db, "tb", fields[f]);
            db->query_buffer_max_bytes = budget;
            g_typed_bulk_chunk_bytes = 4096;
            char *r = bpq_send(db, "bulk-insert", "tb", "records", body, "");
            g_typed_bulk_chunk_bytes = 0;
            db->query_buffer_max_bytes = saved;
            long n = bpq_count(db, "tb");
            if (strstr(r, "\"inserted\":2000") && n == N) full++;
            else if (strstr(r, "\"inserted\"") == NULL && strstr(r, "\"error\"") && n == 0) refused++;
            else {
                TAP_DIAG("budget=%zu count=%ld reply=%.300s", budget, n, r);
                ASSERT_TRUE(0, "either the full reply or one error with nothing written");
            }
            free(r);
        }
        TAP_DIAG("full=%d refused=%d", full, refused);
        ASSERT_TRUE(full > 0 && refused > 0, "the steps cover both outcomes");
    }
    free(body);
    tu_pdb_drop_object(db, DIR, "tb");
    db->query_buffer_max_bytes = saved;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 6: per-row `if` and `if_by_key` across chunks. */
static int test_bulk_par_updates(void) {
    ShardDb *db = test_get_process_db();
    const char *seed = "{\"k1\":{\"a\":1},\"k2\":{\"a\":2},\"k3\":{\"a\":3},\"k4\":{\"a\":4}}";
    bpq_same(db, IDX, seed, "bulk-update", "records",
             "[{\"key\":\"k1\",\"value\":{\"a\":10},\"if\":[[\"a\",\"eq\",\"1\"]]},"
             "{\"key\":\"k2\",\"value\":{\"a\":20},\"if\":[[\"a\",\"eq\",\"9\"]]},"
             "{\"key\":\"k3\",\"value\":{\"a\":30},\"if\":{\"bad\":1}},"
             "{\"key\":\"k4\",\"value\":{\"a\":40}}]", "", "per-row if");
    bpq_same(db, IDX, seed, "bulk-update", "records",
             "{\"k1\":{\"a\":10},\"k2\":{\"a\":20},\"k3\":{\"a\":30},\"k4\":{\"a\":40}}",
             ",\"if_by_key\":{\"k1\":[[\"a\",\"eq\",\"1\"]],\"k4\":[[\"a\",\"eq\",\"9\"]]}", "if_by_key");
    bpq_same(db, IDX, seed, "bulk-update", "records", "{\"k1\":{\"a\":10}}",
             ",\"if_by_key\":{\"zz\":[[\"a\",\"eq\",\"1\"]]}", "if_by_key key not in records");
    bpq_same(db, IDX, seed, "bulk-update-delimited", "data", "k1,10,x\\nk2,20,y\\nk3\\nk4,40,z", "",
             "csv update");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 7: rows retried after ENOMEM land under their own keys. */
static int test_bulk_par_retry(void) {
    ShardDb *db = test_get_process_db();
    const int N = 40;
    char *body = bpq_rows(N, "");
    const char *const fields[] = {FIELDS, IDX};
    for (int f = 0; f < 2; f++) {
        for (size_t c = 0; c < NCHUNKS; c++) {
            shard_test_ctl_reset();
            bpq_object(db, "rt", fields[f]);
            g_typed_bulk_chunk_bytes = CHUNKS[c];
            atomic_store(&g_shard_test_bulk_build_enomem_mask,
                         1ull | (1ull << 1) | (1ull << 20) | (1ull << 39));
            char *r = bpq_send(db, "bulk-insert", "rt", "records", body, "");
            g_typed_bulk_chunk_bytes = 0;
            ASSERT_CONTAINS(r, "\"inserted\":40", "retried rows are inserted");
            free(r);
            ASSERT_EQ_INT(bpq_count(db, "rt"), N, "count");
            for (int i = 0; i < N; i++) {
                char key[16], want[32];
                snprintf(key, sizeof key, "r%05d", i);
                snprintf(want, sizeof want, "\"v%d\"", i);
                r = bpq_get(db, "rt", "get", key);
                ASSERT_CONTAINS(r, want, "value under its own key");
                free(r);
            }
        }
    }
    free(body);
    tu_pdb_drop_object(db, DIR, "rt");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 8: enough rows for parallel placement (over 2048), with rows retried. */
static int test_bulk_par_placement(void) {
    ShardDb *db = test_get_process_db();
    const int N = 5000;
    char *body = bpq_rows(N, "");
    const char *const fields[] = {FIELDS, IDX};
    for (int f = 0; f < 2; f++) {
        shard_test_ctl_reset();
        bpq_object(db, "pl", fields[f]);
        g_typed_bulk_chunk_bytes = 4096;
        atomic_store(&g_shard_test_bulk_build_enomem_mask, 1ull | (1ull << 1) | (1ull << 63));
        char *r = bpq_send(db, "bulk-insert", "pl", "records", body, "");
        g_typed_bulk_chunk_bytes = 0;
        ASSERT_CONTAINS(r, "\"inserted\":5000", "all rows placed and inserted");
        free(r);
        ASSERT_EQ_INT(bpq_count(db, "pl"), N, "count");
        int wrong = 0;
        for (int i = 0; i < N; i++) {
            char key[16], want[32];
            snprintf(key, sizeof key, "r%05d", i);
            snprintf(want, sizeof want, "\"v%d\"", i);
            r = bpq_get(db, "pl", "get", key);
            if (!strstr(r, want)) wrong++;
            free(r);
        }
        ASSERT_EQ_INT(wrong, 0, "every value is under its own key");
        wrong = 0;
        for (int i = 0; f == 1 && i < N; i++) {
            char req[256];
            snprintf(req, sizeof req,
                     "{\"mode\":\"count\",\"dir\":\"%s\",\"object\":\"pl\",\"criteria\":"
                     "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v%d\"}]}", DIR, i);
            r = bpq(db, req);
            if (atol(r) != 1) wrong++;
            free(r);
        }
        ASSERT_EQ_INT(wrong, 0, "every record is under its own index entry");
    }
    free(body);
    tu_pdb_drop_object(db, DIR, "pl");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 9: auto keys with rejected CSV rows: keys[] stays in input order. */
static int test_bulk_par_csv_order(void) {
    ShardDb *db = test_get_process_db();
    bpq_same(db, "\"max_key\":8,\"fields\":[\"a:int\",\"s:varchar:32\"],\"auto_key\":\"seq(bpq_order)\"",
             NULL, "bulk-insert-delimited", "data",
             ",1,a\\n700,2,b\\n,3,c\\n,4\\n701,5,d\\nbad,6,e\\n,7,f\\n702,notint,g\\n,8,h\\n703,9,i", "",
             "auto-key csv with rejected rows");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 13: a request that starts while another is preparing stays on one thread. */
static int test_bulk_par_busy(void) {
    ShardDb *db = test_get_process_db();
    char *body = bpq_rows(200, "");
    shard_test_ctl_reset();
    bpq_object(db, "busy", FIELDS);
    g_typed_bulk_chunk_bytes = 64;
    atomic_fetch_add(&g_typed_bulk_preparing, 1);
    char *r = bpq_send(db, "bulk-insert", "busy", "records", body, "");
    atomic_fetch_sub(&g_typed_bulk_preparing, 1);
    ASSERT_CONTAINS(r, "\"inserted\":200", "inserted while another request prepares");
    free(r);
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_par_parses), 0, "stays on one thread");
    r = bpq_send(db, "bulk-insert", "busy", "records", body, "");
    free(r);
    ASSERT_TRUE(atomic_load(&g_shard_test_bulk_par_parses) > 0, "a lone request uses the pool");
    ASSERT_EQ_INT(atomic_load(&g_typed_bulk_preparing), 0, "every request gives its turn back");
    g_typed_bulk_chunk_bytes = 0;
    free(body);
    tu_pdb_drop_object(db, DIR, "busy");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 10: the real switch-on size; only requests that reach it take a turn. */
static int test_bulk_par_threshold(void) {
    ShardDb *db = test_get_process_db();
    const int sizes[] = {2000, 60000};
    for (int s = 0; s < 2; s++) {
        char *body = bpq_rows(sizes[s], "");
        int large = strlen(body) >= g_typed_bulk_parallel_min_bytes;
        ASSERT_EQ_INT(large, s, "one request on each side of the switch-on size");
        shard_test_ctl_reset();
        bpq_object(db, "th", FIELDS);
        char *r = bpq_send(db, "bulk-insert", "th", "records", body, "");
        ASSERT_CONTAINS(r, "\"inserted\":", "inserted");
        free(r);
        ASSERT_EQ_INT(bpq_count(db, "th"), sizes[s], "count");
        ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_turns), large, "takes a turn only when large");
        ASSERT_EQ_INT(atomic_load(&g_shard_test_bulk_par_parses) > 0,
                      large && parallel_pool_size() >= 3, "uses the pool only when large");
        free(body);
    }
    tu_pdb_drop_object(db, DIR, "th");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 11: the deadline passes inside a chunk task. */
static int test_bulk_par_timeout(void) {
    ShardDb *db = test_get_process_db();
    char *body = bpq_rows(3000, "");
    static const char *const data[] = {"k1|1|x\\nk2|2|y\\nk3|3|z\\n"};
    for (int csv = 0; csv < 2; csv++) {
        shard_test_ctl_reset();
        bpq_object(db, "to", IDX);
        g_typed_bulk_chunk_bytes = 7;
        atomic_store(&g_shard_test_bulk_worker_expire, 1);
        char *r = bpq_send(db, csv ? "bulk-insert-delimited" : "bulk-insert", "to", csv ? "data" : "records",
                           csv ? data[0] : body, "");
        atomic_store(&g_shard_test_bulk_worker_expire, 0);
        g_typed_bulk_chunk_bytes = 0;
        ASSERT_CONTAINS(r, "query_timeout", "a task that runs out of time fails the request");
        free(r);
        ASSERT_EQ_INT(bpq_count(db, "to"), 0, "nothing written");
        ASSERT_EQ_INT(atomic_load(&g_typed_bulk_preparing), 0, "turn given back");
    }
    free(body);
    tu_pdb_drop_object(db, DIR, "to");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

typedef struct { ShardDb *db; const char *body; char *reply; } BpqCall;
static void *bpq_first(void *raw) {
    BpqCall *c = raw;
    c->reply = bpq_send(c->db, "bulk-insert", "c1", "records", c->body, "");
    return NULL;
}

/* Case 12: two requests at once; the second finds the first still preparing. */
static int test_bulk_par_concurrent(void) {
    ShardDb *db = test_get_process_db();
    char *body = bpq_rows(500, "");
    shard_test_ctl_reset();
    bpq_object(db, "c1", IDX);
    bpq_object(db, "c2", IDX);
    g_typed_bulk_chunk_bytes = 64;
    atomic_store(&g_shard_test_bulk_hold, 1);
    BpqCall first = {db, body, NULL};
    pthread_t thread;
    /* A request needs the server's 8 MB stack; macOS threads default to 512 KB. */
    int started = !db_thread_create(&thread, bpq_first, &first);
    ASSERT_TRUE(started, "first caller started");
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_bulk_hold) != 2; i++) usleep(1000);
    ASSERT_EQ_INT(atomic_load(&g_shard_test_bulk_hold), 2, "the first request holds its turn");
    char *r = bpq_send(db, "bulk-insert", "c2", "records", body, "");
    ASSERT_CONTAINS(r, "\"inserted\":500", "the second finishes while the first prepares");
    free(r);
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_par_parses), 0, "the second stays on one thread");
    atomic_store(&g_shard_test_bulk_hold, 0);
    if (started) pthread_join(thread, NULL);
    ASSERT_CONTAINS(first.reply ? first.reply : "", "\"inserted\":500", "the first inserted");
    free(first.reply);
    ASSERT_TRUE(atomic_load(&g_shard_test_bulk_par_parses) > 0, "the first used the pool");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_turns), 2, "both took a turn");
    ASSERT_EQ_INT(atomic_load(&g_typed_bulk_preparing), 0, "both gave it back");
    g_typed_bulk_chunk_bytes = 0;
    free(body);
    tu_pdb_drop_object(db, DIR, "c1");
    tu_pdb_drop_object(db, DIR, "c2");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bulk-par-concurrent", test_bulk_par_concurrent)
TEST_REGISTER("test-bulk-par-threshold", test_bulk_par_threshold)
TEST_REGISTER("test-bulk-par-timeout", test_bulk_par_timeout)
TEST_REGISTER("test-bulk-par-placement", test_bulk_par_placement)
TEST_REGISTER("test-bulk-par-busy", test_bulk_par_busy)
TEST_REGISTER("test-bulk-par-csv-order", test_bulk_par_csv_order)
TEST_REGISTER("test-bulk-par-replies", test_bulk_par_replies)
TEST_REGISTER("test-bulk-par-splitter", test_bulk_par_splitter)
TEST_REGISTER("test-bulk-par-csv-dups", test_bulk_par_csv_dups)
TEST_REGISTER("test-bulk-par-budget", test_bulk_par_budget)
TEST_REGISTER("test-bulk-par-updates", test_bulk_par_updates)
TEST_REGISTER("test-bulk-par-retry", test_bulk_par_retry)
