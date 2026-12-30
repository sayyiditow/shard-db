/* src/test/cases/test_bulk_prep_passes.c
 *
 * Bulk-insert preparation (docs/plans/2026-12-29-bulk-prep-single-pass.md):
 * pins the replies, stored values, duplicate rules and sequence use that the
 * single-pass preparation must keep, and guards its new failure paths
 * (retry after ENOMEM, a shard that fails at publish, borrowed varchar text).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "test_runner.h"
#include "test_assert.h"
#include "bappend.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"
#include "test_client.h"

#define DIR "bpp"

/* Reply of one request, without the trailing newline. Caller frees. */
static char *bpp(ShardDb *db, const char *json) {
    char *r = NULL;
    (void)tu_pdb_request(db, json, &r);
    char *out = strdup(r ? r : "");
    shard_db_free_result(r);
    size_t n = strlen(out);
    while (n && (out[n - 1] == '\n' || out[n - 1] == '\r')) out[--n] = 0;
    return out;
}

static int bpp_has(ShardDb *db, const char *json, const char *needle) {
    char *r = bpp(db, json);
    int hit = strstr(r, needle) != NULL;
    if (!hit) TAP_DIAG("want %s in: %.600s", needle, r);
    free(r);
    return hit;
}

static void bpp_object(ShardDb *db, const char *obj, const char *extra) {
    char req[768];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    free(bpp(db, req));
    tu_pdb_drop_object(db, DIR, obj);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"%s\",\"splits\":8,%s}",
        DIR, obj, extra);
    free(bpp(db, req));
}

static long bpp_count(ShardDb *db, const char *obj) {
    char req[256];
    snprintf(req, sizeof req, "{\"mode\":\"count\",\"dir\":\"%s\",\"object\":\"%s\"}", DIR, obj);
    char *r = bpp(db, req);
    long n = atol(r);
    free(r);
    return n;
}

static char *bpp_insert(ShardDb *db, const char *obj, const char *records) {
    size_t cap = strlen(records) + 256;
    char *req = malloc(cap);
    snprintf(req, cap, "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"%s\",\"records\":%s}",
             DIR, obj, records);
    char *r = bpp(db, req);
    free(req);
    return r;
}

static char *bpp_csv(ShardDb *db, const char *obj, const char *mode, const char *data) {
    size_t cap = strlen(data) + 256;
    char *req = malloc(cap);
    snprintf(req, cap, "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"data\":\"%s\"}",
             mode, DIR, obj, data);
    char *r = bpp(db, req);
    free(req);
    return r;
}

#define SEQ_FIELDS "\"max_key\":8,\"fields\":[\"a:int\",\"s:varchar:16\"],\"auto_key\":\"seq(bpp_seq)\""
#define PLAIN_FIELDS "\"max_key\":16,\"fields\":[\"a:int\",\"s:varchar:16\"]"

/* Number of the single key in a {"inserted":1,"keys":["N"]} reply, -1 otherwise. */
static long bpp_next_seq(ShardDb *db, const char *obj) {
    char *r = bpp_insert(db, obj, "[{\"value\":{\"a\":1}}]");
    const char *p = strstr(r, "\"keys\":[\"");
    long n = p ? atol(p + 9) : -1;
    free(r);
    return n;
}

/* Cases 1-4: duplicates on auto-key objects and sequence use. */
static int test_bulk_prep_duplicates(void) {
    ShardDb *db = test_get_process_db();
    bpp_object(db, "u", "\"max_key\":16,\"fields\":[\"a:int\"],\"auto_key\":\"uuid\"");
    char *r = bpp_insert(db, "u",
        "[{\"key\":\"3f2504e0-4f89-41d3-9a0c-0305e82c3301\",\"value\":{\"a\":1}},"
        "{\"key\":\"3F2504E0-4F89-41D3-9A0C-0305E82C3301\",\"value\":{\"a\":2}}]");
    ASSERT_CONTAINS(r, "duplicate key in records", "uuid in two cases is a duplicate");
    free(r);
    ASSERT_EQ_INT(bpp_count(db, "u"), 0, "uuid duplicate writes nothing");

    bpp_object(db, "s", SEQ_FIELDS);
    r = bpp_insert(db, "s", "[{\"key\":\"0\",\"value\":{\"a\":1}},{\"key\":\"-0\",\"value\":{\"a\":2}}]");
    ASSERT_CONTAINS(r, "duplicate key in records", "0 and -0 are a duplicate");
    free(r);
    ASSERT_EQ_INT(bpp_count(db, "s"), 0, "seq duplicate writes nothing");
    r = bpp_insert(db, "s", "[{\"key\":\"01\",\"value\":{\"a\":1}}]");
    ASSERT_CONTAINS(r, "invalid key", "01 stays an invalid key row");
    free(r);

    long n1 = bpp_next_seq(db, "s");
    ASSERT_TRUE(n1 >= 0, "generated key returned");
    r = bpp_insert(db, "s",
        "[{\"key\":\"0\",\"value\":{\"a\":1}},{\"key\":\"-0\",\"value\":{\"a\":2}},{\"value\":{\"a\":3}}]");
    ASSERT_CONTAINS(r, "duplicate key in records", "two spellings plus an omitted key");
    free(r);
    ASSERT_EQ_INT(bpp_next_seq(db, "s"), n1 + 1, "a refused request draws no sequence number");

    long n2 = bpp_next_seq(db, "s");
    char records[160];
    snprintf(records, sizeof records,
             "[{\"key\":\"%ld\",\"value\":{\"a\":1}},{\"value\":{\"a\":2}}]", n2 + 1);
    r = bpp_insert(db, "s", records);
    ASSERT_CONTAINS(r, "duplicate key in records", "supplied key equal to a generated one");
    free(r);

    tu_pdb_drop_object(db, DIR, "u");
    tu_pdb_drop_object(db, DIR, "s");
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 5: full replies and stored values for mixed good and bad input. */
static void bpp_values(ShardDb *db, const char *obj, const char *const *keys,
                       char *out, size_t cap) {
    size_t off = strlen(out);
    for (int i = 0; keys[i]; i++) {
        char req[256];
        snprintf(req, sizeof req, "{\"mode\":\"get\",\"dir\":\"%s\",\"object\":\"%s\",\"key\":\"%s\"}",
                 DIR, obj, keys[i]);
        char *r = bpp(db, req);
        off = tappendf(out, cap, off, "%s=%s\n", keys[i], r);
        free(r);
    }
}

#include "bulk_prep_expected.h"

static void bpp_expect(const char *label, const char *got, const char *want) {
    int same = strcmp(got, want) == 0;
    if (!same) TAP_DIAG("%s got: %s", label, got);
    ASSERT_TRUE(same, label);
}

static int test_bulk_prep_replies(void) {
    ShardDb *db = test_get_process_db();
    char got[8192];

    bpp_object(db, "pa", PLAIN_FIELDS);
    char *r = bpp_insert(db, "pa",
        "[{\"key\":\"k1\",\"value\":{\"a\":1,\"s\":\"x\"}},"
        "{\"key\":\"bad\\u0001\",\"value\":{\"a\":2}},"
        "{\"key\":\"much_too_long_key_here\",\"value\":{\"a\":3}},"
        "{\"key\":\"k4\",\"value\":5},"
        "{\"key\":\"k5\",\"value\":{\"zz\":1}},"
        "{\"key\":\"k6\",\"key\":\"k6b\",\"value\":{\"a\":1},\"value\":{\"a\":66}},"
        "{\"\\u006bey\":\"k7\",\"value\":{\"a\":7,\"s\":\"e\\\"q\\\\\"}},"
        "{\"key\":\"k\\u00418\",\"value\":{\"a\":8},\"if\":[[\"a\",\"eq\",\"1\"]]},"
        "{\"value\":{\"a\":9}},{\"key\":\"\",\"value\":{\"a\":10}},7]");
    snprintf(got, sizeof got, "%s\n", r);
    free(r);
    const char *const ka[] = {"k1", "k6b", "k7", "kA8", "k4", "k5", NULL};
    bpp_values(db, "pa", ka, got, sizeof got);
    bpp_expect("json array", got, BPP_JSON_ARRAY);

    bpp_object(db, "pd", PLAIN_FIELDS);
    r = bpp_insert(db, "pd",
        "{\"d1\":{\"a\":1},\"bad\\u0001\":{\"a\":2},\"much_too_long_key_here\":{\"a\":3},"
        "\"d4\":[1],\"d5\":{\"zz\":1},\"d\\u00416\":{\"a\":6,\"s\":\"\\u00e9\"},\"\":{\"a\":7}}");
    snprintf(got, sizeof got, "%s\n", r);
    free(r);
    const char *const kd[] = {"d1", "dA6", "d5", NULL};
    bpp_values(db, "pd", kd, got, sizeof got);
    bpp_expect("json dict", got, BPP_JSON_DICT);

    bpp_object(db, "pc", PLAIN_FIELDS);
    r = bpp_csv(db, "pc", "bulk-insert-delimited",
        "c1,1,x\\r\\nbad\\u0001,2,y\\nmuch_too_long_key_here,3,z\\rc4,4\\n\\n\\r\\n"
        "c5,5,a,b\\nc6,notint,q\\nc7\\n,8,e\\nc9,9,\\nc10,10,last");
    snprintf(got, sizeof got, "%s\n", r);
    free(r);
    const char *const kc[] = {"c1", "c9", "c10", "c4", NULL};
    bpp_values(db, "pc", kc, got, sizeof got);
    bpp_expect("csv", got, BPP_CSV);

    bpp_object(db, "au", "\"max_key\":16,\"fields\":[\"a:int\",\"s:varchar:16\"],\"auto_key\":\"uuid\"");
    r = bpp_insert(db, "au",
        "[{\"key\":\"3F2504E0-4F89-41D3-9A0C-0305E82C3301\",\"value\":5},"
        "{\"key\":\"3F2504E0-4F89-41D3-9A0C-0305E82C3302\",\"value\":{\"zz\":1}},"
        "{\"key\":\"nope\",\"value\":{\"a\":1}},"
        "{\"key\":\"3F2504E0-4F89-41D3-9A0C-0305E82C3303\",\"value\":{\"a\":3}}]");
    snprintf(got, sizeof got, "%s\n", r);
    free(r);
    r = bpp_csv(db, "au", "bulk-insert-delimited",
        "3F2504E0-4F89-41D3-9A0C-0305E82C3304\\n3F2504E0-4F89-41D3-9A0C-0305E82C3305,5,e");
    tappendf(got, sizeof got, strlen(got), "%s\n", r);
    free(r);
    bpp_expect("auto uuid", got, BPP_AUTO_UUID);

    bpp_object(db, "as", SEQ_FIELDS);
    r = bpp_insert(db, "as",
        "[{\"key\":\"-0\",\"value\":5},{\"value\":7},{\"key\":\"100\",\"value\":{\"a\":1}},"
        "{\"value\":{\"a\":2}},{\"key\":\"x\",\"value\":{\"a\":3}},{\"value\":{\"zz\":1}},"
        "{\"value\":{\"a\":4}}]");
    snprintf(got, sizeof got, "%s\n", r);
    free(r);
    tappendf(got, sizeof got, strlen(got), "next=%ld\n", bpp_next_seq(db, "as"));
    bpp_expect("auto seq", got, BPP_AUTO_SEQ);

    const char *const objs[] = {"pa", "pd", "pc", "au", "as"};
    for (int i = 0; i < 5; i++) tu_pdb_drop_object(db, DIR, objs[i]);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 6: a syntax error anywhere refuses the whole request. */
/* A case that did write must not fail the ones after it. */
static void bpp_count_zero(ShardDb *db, const char *label) {
    long n = bpp_count(db, "j");
    ASSERT_EQ_INT(n, 0, label);
    if (n) bpp_object(db, "j", PLAIN_FIELDS);
}

static void bpp_refused(ShardDb *db, const char *records, const char *label) {
    char *r = bpp_insert(db, "j", records);
    ASSERT_TRUE(strstr(r, "\"inserted\"") == NULL && strstr(r, "\"error\"") != NULL, label);
    free(r);
    bpp_count_zero(db, label);
}

/* Same text from a server-local file. len may cover an embedded NUL. */
static void bpp_refused_file(ShardDb *db, const char *records, size_t len, const char *label) {
    char path[] = "/tmp/shard-db-bpp-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0 && write(fd, records, len) == (ssize_t)len, "write records file");
    if (fd >= 0) close(fd);
    char req[256];
    snprintf(req, sizeof req,
             "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"j\",\"file\":\"%s\"}", DIR, path);
    char *r = bpp(db, req);
    ASSERT_TRUE(strstr(r, "\"inserted\"") == NULL && strstr(r, "\"error\"") != NULL, label);
    free(r);
    bpp_count_zero(db, label);
    unlink(path);
}

/* levels = containers from the document root, counting the root and the record. */
static void bpp_nested(char *buf, size_t cap, int dict, int levels) {
    size_t off = tappendf(buf, cap, 0, dict ? "{\"n\":{\"a\":1},\"m\":{\"x\":"
                                            : "[{\"key\":\"n\",\"value\":{\"a\":1},\"x\":");
    for (int i = 2; i < levels; i++) off = tappendf(buf, cap, off, "[");
    for (int i = 2; i < levels; i++) off = tappendf(buf, cap, off, "]");
    tappendf(buf, cap, off, dict ? "}}" : "}]");
}

static int test_bulk_prep_syntax(void) {
    ShardDb *db = test_get_process_db();
    bpp_object(db, "j", PLAIN_FIELDS);
    static const char *const bad[] = {
        /* array form; the first record has a row error before the syntax error */
        "[{\"key\":\"k1\",\"value\":5},{\"key\":\"k2\",\"value\":{\"s\":\"\\q\"}}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"\\qey\":\"k2\",\"value\":{\"a\":1}}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}} {\"key\":\"k2\",\"value\":{\"a\":1}}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\" \"k2\",\"value\":{\"a\":1}}]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},]",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\":\"k2\",\"value\":{\"a\":1}}}",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}},{\"key\":\"k2\",\"value\":{\"a\":1}",
        "[{\"key\":\"k1\",\"value\":{\"a\":1}}] x",
        /* dict form */
        "{\"k1\":5,\"k2\":{\"s\":\"\\q\"}}",
        "{\"k1\":{\"a\":1},\"k\\q\":{\"a\":1}}",
        "{\"k1\":{\"a\":1},\"k2\":{\"\\qa\":1}}",
        "{\"k1\":{\"a\":1} \"k2\":{\"a\":1}}",
        "{\"k1\":{\"a\":1},\"k2\" {\"a\":1}}",
        "{\"k1\":{\"a\":1},}",
        "{\"k1\":{\"a\":1},\"k2\":{\"a\":1}]",
        "{\"k1\":{\"a\":1},\"k2\":{\"a\":1}",
        "{\"k1\":{\"a\":1}} x",
    };
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) {
        char label[64];
        snprintf(label, sizeof label, "syntax case %zu inline", i);
        /* Inline, text after the records value belongs to the request parser, and
         * the request's own closing brace completes a truncated dict. */
        size_t n = strlen(bad[i]);
        int outer = !strcmp(bad[i] + n - 2, " x") || !strcmp(bad[i], "{\"k1\":{\"a\":1},\"k2\":{\"a\":1}");
        if (!outer) bpp_refused(db, bad[i], label);
        snprintf(label, sizeof label, "syntax case %zu file", i);
        bpp_refused_file(db, bad[i], strlen(bad[i]), label);
    }
    static const char nul_between[] = "[{\"key\":\"k1\",\"value\":{\"a\":1}},\0{\"key\":\"k2\"}]";
    bpp_refused_file(db, nul_between, sizeof nul_between - 1, "embedded NUL between records");
    static const char nul_string[] = "[{\"key\":\"k\0001\",\"value\":{\"a\":1}}]";
    bpp_refused_file(db, nul_string, sizeof nul_string - 1, "embedded NUL in a string");

    char deep[1024];
    for (int dict = 0; dict < 2; dict++) {
        bpp_nested(deep, sizeof deep, dict, 65);
        bpp_refused(db, deep, "65 levels refused");
        bpp_nested(deep, sizeof deep, dict, 64);
        char *r = bpp_insert(db, "j", deep);
        ASSERT_CONTAINS(r, "\"inserted\":", "64 levels accepted");
        free(r);
        bpp_object(db, "j", PLAIN_FIELDS);
    }
    tu_pdb_drop_object(db, DIR, "j");
    return t_ctx->failed > 0 ? 1 : 0;
}

static char *bpp_rows(const char *prefix, int from, int n, const char *extra) {
    size_t cap = (size_t)n * 96 + strlen(extra) + 64, off = 0;
    char *body = malloc(cap);
    off = tappendf(body, cap, off, "[");
    for (int i = from; i < from + n; i++)
        off = tappendf(body, cap, off, "%s{\"key\":\"%s%05d\",\"value\":{\"a\":%d,\"s\":\"v%d\"}}",
                       i > from ? "," : "", prefix, i, i, i % 100);
    tappendf(body, cap, off, "%s]", extra);
    return body;
}

#define IDX_FIELDS PLAIN_FIELDS ",\"indexes\":[\"a\",\"s\"]"

/* Cases 7 and 8: each key is hashed once, and the new bytes are budgeted. */
static int test_bulk_prep_hash_and_budget(void) {
    ShardDb *db = test_get_process_db();
    const int N = 3000;
    bpp_object(db, "h", IDX_FIELDS);
    char *body = bpp_rows("h", 0, N, "");
    shard_test_ctl_reset();
    char *r = bpp_insert(db, "h", body);
    ASSERT_CONTAINS(r, "\"inserted\":3000", "indexed insert");
    free(r);
    ASSERT_EQ_INT((long long)atomic_load(&g_shard_test_bulk_key_hashes), N, "one hash per key");
    size_t used = atomic_load(&g_shard_test_bulk_used_at_check);
    size_t want = (size_t)N * (shard_test_bulk_row_size() + sizeof(SlotcaskBulkRec) +
                               shard_test_bulk_cell_size());
    TAP_DIAG("used_at_check=%zu want>=%zu", used, want);
    ASSERT_TRUE(used >= want, "rows, engine records and cells are on the budget");
    free(body);
    tu_pdb_drop_object(db, DIR, "h");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 9: a first build that runs out of memory is retried; counts stay exact. */
static void bpp_retry_case(ShardDb *db, const char *fields, unsigned long long fail_mask,
                           int rows, const char *label) {
    bpp_object(db, "rt", fields);
    size_t cap = (size_t)rows * 96 + 64, off = 0;
    char *body = malloc(cap);
    off = tappendf(body, cap, off, "[");
    for (int i = 0; i < rows; i++)
        off = tappendf(body, cap, off, "%s{\"key\":\"r%02d\",\"value\":{%s}}", i ? "," : "", i,
                       i == 3 ? "\"zz\":1" : "\"a\":1,\"s\":\"ok\"");
    tappendf(body, cap, off, "]");
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_bulk_build_enomem_mask, fail_mask);
    char *r = bpp_insert(db, "rt", body);
    int good = rows >= 4 ? rows - 1 : rows;
    char want[64];
    snprintf(want, sizeof want, "\"inserted\":%d", good);
    ASSERT_CONTAINS(r, want, label);
    ASSERT_CONTAINS(r, "unknown field", label);
    free(r);
    ASSERT_EQ_INT(bpp_count(db, "rt"), good, label);
    for (int i = 0; i < rows; i++) {
        char req[160], want_get[64];
        snprintf(req, sizeof req, "{\"mode\":\"exists\",\"dir\":\"%s\",\"object\":\"rt\",\"key\":\"r%02d\"}",
                 DIR, i);
        snprintf(want_get, sizeof want_get, "%s", i == 3 ? "false" : "true");
        ASSERT_TRUE(bpp_has(db, req, want_get), label);
    }
    char req[160];
    snprintf(req, sizeof req, "{\"mode\":\"exists\",\"dir\":\"%s\",\"object\":\"rt\",\"key\":\"\"}", DIR);
    char *e = bpp(db, req);
    ASSERT_TRUE(strcmp(e, "true") != 0, "no empty key was committed");
    free(e);
    free(body);
    tu_pdb_drop_object(db, DIR, "rt");
    shard_test_ctl_reset();
}

static int test_bulk_prep_retry(void) {
    ShardDb *db = test_get_process_db();
    /* row 3 is invalid; rows 3 and 5 fail their first build with ENOMEM */
    unsigned long long mask = (1ull << 3) | (1ull << 5);
    bpp_retry_case(db, PLAIN_FIELDS, mask, 40, "retry, unindexed");
    bpp_retry_case(db, IDX_FIELDS, mask, 40, "retry, indexed");
    /* five rows over eight shards: shards holding only the invalid row occur */
    bpp_retry_case(db, PLAIN_FIELDS, 1ull << 3, 5, "invalid row alone in its shard");
    bpp_retry_case(db, IDX_FIELDS, 1ull << 3, 5, "invalid row alone, indexed");
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 10: the same mix while the budget is stepped down to refusal. */
static int test_bulk_prep_tight_budget(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    const int N = 2000;
    char *body = bpp_rows("t", 0, N, ",{\"key\":\"zz\",\"value\":{\"zz\":1}}");
    size_t top = 6u * 1024 * 1024, step = 128u * 1024;
    int full = 0, refused = 0;
    for (size_t budget = top; budget >= step; budget -= step) {
        db->query_buffer_max_bytes = saved;
        bpp_object(db, "tb", IDX_FIELDS);
        db->query_buffer_max_bytes = budget;
        char *r = bpp_insert(db, "tb", body);
        db->query_buffer_max_bytes = saved;
        long n = bpp_count(db, "tb");
        if (strstr(r, "\"inserted\":2000") && n == N) full++;
        else if (strstr(r, "\"inserted\"") == NULL && n == 0) refused++;
        else {
            TAP_DIAG("budget=%zu count=%ld reply=%.300s", budget, n, r);
            ASSERT_TRUE(0, "either the full reply or one error with nothing written");
        }
        free(r);
        if (refused >= 3) break;
    }
    TAP_DIAG("full=%d refused=%d", full, refused);
    ASSERT_TRUE(full > 0 && refused > 0, "the steps cover both outcomes");
    free(body);
    tu_pdb_drop_object(db, DIR, "tb");
    db->query_buffer_max_bytes = saved;
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A budget that fits the rows but not the index bridges must refuse the request
 * and free everything (LSan reports a leak in the sanitizer run). */
static int test_bulk_prep_refused_indexed(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    const int N = 2000;
    char *body = bpp_rows("r", 0, N, "");
    static const char *const modes[] = {
        "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"ri\",\"records\":%s}",
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"ri\",\"if_not_exists\":true,\"records\":%s}",
    };
    bpp_object(db, "ri", IDX_FIELDS);
    free(bpp_insert(db, "ri", body));
    size_t cap = strlen(body) + 256;
    char *req = malloc(cap);
    for (int m = 0; m < 2; m++) {
        snprintf(req, cap, modes[m], DIR, body);
        int bridge_refused = 0;
        for (size_t budget = 6u << 20; budget >= 64u << 10; budget -= 16u << 10) {
            db->query_buffer_max_bytes = budget;
            char *r = bpp(db, req);
            db->query_buffer_max_bytes = saved;
            if (strstr(r, "index memory budget exceeded")) bridge_refused++;
            free(r);
            if (bridge_refused) break;
        }
        TAP_DIAG("mode %d: bridge refusals %d", m, bridge_refused);
        ASSERT_TRUE(bridge_refused > 0, "the steps reach an index bridge refusal");
    }
    ASSERT_EQ_INT(bpp_count(db, "ri"), N, "refused requests wrote nothing new");
    free(req);
    free(body);
    tu_pdb_drop_object(db, DIR, "ri");
    db->query_buffer_max_bytes = saved;
    return t_ctx->failed > 0 ? 1 : 0;
}

/* typed_encode_alloc without defaults stores zero values for omitted fields. */
static int test_bulk_prep_encode_omitted(void) {
    ShardDb *db = test_get_process_db();
    bpp_object(db, "eo", "\"fields\":[\"a:int\",\"s:varchar:16\",\"b:int\"]");
    char root[1024];
    snprintf(root, sizeof root, "%s/%s", db->db_root, DIR);
    TypedSchema *ts = load_typed_schema(root, "eo");
    ASSERT_NOT_NULL(ts, "schema");
    if (!ts) return 1;
    uint8_t *x = NULL, *y = NULL;
    size_t xn = 0, yn = 0;
    char err[128] = "";
    ASSERT_EQ_INT(typed_encode_alloc(ts, "{\"a\":1}", 0, NULL, NULL, &x, &xn, err, sizeof err), 0, "omitted");
    ASSERT_EQ_INT(typed_encode_alloc(ts, "{\"a\":1,\"s\":\"\",\"b\":0}", 0, NULL, NULL, &y, &yn, err, sizeof err), 0, "explicit");
    ASSERT_TRUE(x && y && xn == yn && !memcmp(x, y, xn), "omitted fields encode as zero values");
    free(x);
    free(y);
    tu_pdb_drop_object(db, DIR, "eo");

    /* an omitted not_null field is stored as zero, not refused */
    bpp_object(db, "en", "\"fields\":[\"a:int\",\"b:int:not_null\"]");
    ts = load_typed_schema(root, "en");
    ASSERT_NOT_NULL(ts, "not_null schema");
    if (!ts) return 1;
    x = y = NULL;
    ASSERT_EQ_INT(typed_encode_alloc(ts, "{\"a\":1}", 0, NULL, NULL, &x, &xn, err, sizeof err), 0, "omitted not_null");
    ASSERT_EQ_INT(typed_encode_alloc(ts, "{\"a\":1,\"b\":0}", 0, NULL, NULL, &y, &yn, err, sizeof err), 0, "explicit not_null");
    ASSERT_TRUE(x && y && xn == yn && !memcmp(x, y, xn), "omitted not_null field encodes as zero");
    free(x);
    free(y);
    tu_pdb_drop_object(db, DIR, "en");
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 11: a shard that fails at publish leaves its rows as errors. */
static int test_bulk_prep_publish_fail(void) {
    ShardDb *db = test_get_process_db();
    const int N = 400;
    bpp_object(db, "pf", PLAIN_FIELDS);
    char *body = bpp_rows("p", 0, N, "");
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_bulk_publish_fail_shard, 3);   /* shard id 2 */
    char *r = bpp_insert(db, "pf", body);
    atomic_store(&g_shard_test_bulk_publish_fail_shard, 0);
    const char *p = strstr(r, "\"inserted\":");
    long inserted = p ? atol(p + 11) : -1;
    ASSERT_CONTAINS(r, "commit failed", "failed shard rows report commit failed");
    ASSERT_TRUE(inserted > 0 && inserted < N, "other shards are inserted");
    ASSERT_EQ_INT(bpp_count(db, "pf"), inserted, "inserted equals the stored count");
    free(r);
    free(body);
    tu_pdb_drop_object(db, DIR, "pf");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Case 12: varchar defaults and escaped text read back exactly. */
static int test_bulk_prep_varchar_text(void) {
    ShardDb *db = test_get_process_db();
    bpp_object(db, "vd",
        "\"max_key\":16,\"fields\":[\"a:int\",\"lit:varchar:64:default=literal-default-value-long\","
        "\"sh:varchar:8:default=ab\",\"rnd:varchar:64:default=random(20)\",\"s:varchar:64\","
        "\"e:varchar:64\"]");
    char *r = bpp_insert(db, "vd",
        "[{\"key\":\"j1\",\"value\":{\"a\":1,\"s\":\"plain-unescaped-text\",\"e\":\"q\\\"uote\\\\d\"}},"
        "{\"key\":\"j2\",\"value\":{\"a\":2,\"s\":\"second-plain-text\",\"e\":\"\"}}]");
    ASSERT_CONTAINS(r, "\"inserted\":2", "json defaults insert");
    free(r);
    r = bpp_csv(db, "vd", "bulk-insert-delimited", "v1,3,,,,csv-text-value,other");
    ASSERT_CONTAINS(r, "\"inserted\":1", "csv defaults insert");
    free(r);
    static const char *const keys[] = {"j1", "j2", "v1"};
    static const char *const text[] = {"\"s\":\"plain-unescaped-text\",\"e\":\"q\\\"uote\\\\d\"",
                                       "\"s\":\"second-plain-text\"", "\"s\":\"csv-text-value\",\"e\":\"other\""};
    for (int i = 0; i < 3; i++) {
        char req[160];
        snprintf(req, sizeof req, "{\"mode\":\"get\",\"dir\":\"%s\",\"object\":\"vd\",\"key\":\"%s\"}",
                 DIR, keys[i]);
        r = bpp(db, req);
        ASSERT_CONTAINS(r, "\"lit\":\"literal-default-value-long\"", "literal default");
        ASSERT_CONTAINS(r, "\"sh\":\"ab\"", "short default");
        const char *p = strstr(r, "\"rnd\":\"");
        ASSERT_TRUE(p && strcspn(p + 7, "\"") == 40, "random(20) default is 40 hex digits");
        ASSERT_CONTAINS(r, text[i], "supplied text");
        free(r);
    }
    tu_pdb_drop_object(db, DIR, "vd");
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Updates: rejected rows still take part in the duplicate check. */
static int test_bulk_prep_update_dups(void) {
    ShardDb *db = test_get_process_db();
    bpp_object(db, "up", PLAIN_FIELDS);
    char *r = bpp_insert(db, "up", "{\"k1\":{\"a\":1},\"k2\":{\"a\":2}}");
    free(r);
    char req[512];
    snprintf(req, sizeof req, "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"up\",\"records\":"
             "[{\"key\":\"k1\",\"value\":{\"a\":9}},{\"key\":\"k1\",\"value\":7}]}", DIR);
    ASSERT_TRUE(bpp_has(db, req, "duplicate key in records"), "rejected row equal to a good row");
    snprintf(req, sizeof req, "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"up\",\"records\":"
             "[{\"key\":\"k1\",\"value\":7},{\"key\":\"k1\",\"value\":8}]}", DIR);
    ASSERT_TRUE(bpp_has(db, req, "duplicate key in records"), "two rejected rows, no good row");
    r = bpp_csv(db, "up", "bulk-update-delimited", "k1\\nk1,9,n");
    ASSERT_TRUE(strstr(r, "duplicate") == NULL && strstr(r, "\"updated\":1") != NULL,
                "a key-only line is skipped, not a duplicate");
    free(r);
    r = bpp_csv(db, "up", "bulk-update-delimited", ",9,n\\n,8,m");
    ASSERT_TRUE(strstr(r, "duplicate") == NULL && strstr(r, "missing key") != NULL,
                "two empty keys are two missing-key rows");
    free(r);
    tu_pdb_drop_object(db, DIR, "up");
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The server parses an inline request once; a request that goes wrong after a
 * valid "mode" must be answered exactly as before. */
static int test_bulk_prep_malformed_request(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    static const char *const bad[] = {
        "{\"mode\":\"bulk-insert\",\"dir\":\"nodir\",\"object\":\"o\",,,",
        "{\"mode\":\"count\",\"dir\":",
        "{\"mode\":\"bulk-insert\"",
    };
    static const char *const want[] = {
        "{\"error\":\"Unknown dir: nodir\"}",
        "{\"error\":\"Missing mode, dir, or object\"}",
        "{\"error\":\"Missing mode, dir, or object\"}",
    };
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) {
        char *r = NULL;
        ASSERT_EQ_INT(tc_request(tc, bad[i], &r), 0, "a reply arrives");
        ASSERT_TRUE(r && strstr(r, want[i]), "malformed request is answered as before");
        free(r);
    }
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bulk-prep-duplicates", test_bulk_prep_duplicates)
TEST_REGISTER("test-bulk-prep-replies", test_bulk_prep_replies)
TEST_REGISTER("test-bulk-prep-syntax", test_bulk_prep_syntax)
TEST_REGISTER("test-bulk-prep-hash-budget", test_bulk_prep_hash_and_budget)
TEST_REGISTER("test-bulk-prep-retry", test_bulk_prep_retry)
TEST_REGISTER("test-bulk-prep-tight-budget", test_bulk_prep_tight_budget)
TEST_REGISTER("test-bulk-prep-publish-fail", test_bulk_prep_publish_fail)
TEST_REGISTER("test-bulk-prep-varchar-text", test_bulk_prep_varchar_text)
TEST_REGISTER("test-bulk-prep-update-dups", test_bulk_prep_update_dups)
TEST_REGISTER("test-bulk-prep-malformed-request", test_bulk_prep_malformed_request)
TEST_REGISTER("test-bulk-prep-refused-indexed", test_bulk_prep_refused_indexed)
TEST_REGISTER("test-bulk-prep-encode-omitted", test_bulk_prep_encode_omitted)

/* test_bulk_prep_parallel.c runs these two again with forced chunks. */
void bulk_prep_replies_and_syntax(void) {
    test_bulk_prep_replies();
    test_bulk_prep_syntax();
}
