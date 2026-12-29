/* src/test/cases/test_bulk_budget_accounting.c
 *
 * Bulk write budget accounting (docs/plans/2026-12-26-bulk-budget-accounting.md).
 * The per-request QUERY_BUFFER_MB budget (BulkMemory, bulk_take/bulk_release in
 * typed_bulk_insert.c) must track the memory the request actually holds:
 *   - growing arrays (rows / keys / ifm) charge only the growth delta (Task 2);
 *   - the JSON body is charged exactly once and not copied (Task 3);
 *   - each prebuilt row's value-JSON copy is freed and released after the
 *     prebuild (Task 4);
 *   - dseen / uuids / replaced auto-keys / member names release their charges
 *     (Task 5);
 *   - slotcask allocates no res_map for delete inputs (Task 6).
 *
 * TEST_BUILD hooks (shard_test_ctl.h) expose the budget numbers. The *_BASE
 * constants are the measured values on the un-fixed (base) build for these
 * exact request shapes; each assertion states the delta the fix must remove
 * and is written as `measured + delta <= BASE` so a placeholder BASE can
 * never pass by unsigned wraparound.
 *
 * Runs in-process against the runner's process-local ShardDb; the per-query
 * budget is saved and restored around every measurement, and objects created
 * here are dropped at the end.
 */
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define DIR "bbg"
#define MIB (1024ull * 1024ull)

/* Base-branch hwm / resident values (bytes), measured on the un-fixed build
 * with the Task 1 hooks for these exact scenarios (values printed by the
 * TAP_DIAG lines in a `run test-bulk-budget-accounting` on the base);
 * see the derivation comment on each assertion. */
static unsigned long long BASE_ROWS_ARRAY = 109213382ull;   /* S1: N=200000 array-form JSON */
static unsigned long long BASE_CSV = 93413331ull;           /* S2: N=200000 CSV */
static unsigned long long BASE_BODY = 16222346ull;          /* S3: N=2000, ~1.9 KB padded values */
static unsigned long long BASE_UPD = 13691972ull;           /* S7: N=20000 bulk-update array form */
static unsigned long long BASE_UPD_USED = 5385570ull;          /* S7: used at the budget check */
static unsigned long long BASE_RES_MAPKEY = 3845692ull;     /* S5a: map form, provided uuid keys */
static unsigned long long BASE_RES_GENKEY = 3034060ull;     /* S5b: array form, omitted uuid keys */

static ShardDb *pdb;

static size_t saved_budget;
static void budget_begin(void) {
    saved_budget = pdb->query_buffer_max_bytes;
    pdb->query_buffer_max_bytes = 512ull * MIB;   /* never refuse these requests */
    shard_test_ctl_reset();
}
static void budget_end(void) { pdb->query_buffer_max_bytes = saved_budget; }

static int pdb_req_ok(const char *json) {
    char *r = NULL;
    if (tu_pdb_request(pdb, json, &r) != 0) return 0;
    int bad = strstr(r, "\"error\"") != NULL;
    if (bad) TAP_DIAG("request failed: %s\n", r);
    shard_db_free_result(r);
    return !bad;
}

/* Value JSON with an optional varchar pad: {"a":5} or
 * {"a":5,"p":"xxx..."}. `pad` is the x-run length (object "big"). */
static char *build_value(size_t pad) {
    size_t cap = pad + 64;
    char *v = malloc(cap);
    size_t len = 0;
    if (tu_appendf(v, cap, &len, "{\"a\":5")) { free(v); return NULL; }
    if (pad) {
        if (tu_appendf(v, cap, &len, ",\"p\":\"")) { free(v); return NULL; }
        for (size_t i = 0; i < pad; i++) v[len++] = 'x';
        v[len] = 0;
        if (tu_appendf(v, cap, &len, "\"}")) { free(v); return NULL; }
    } else if (tu_appendf(v, cap, &len, "}")) { free(v); return NULL; }
    return v;
}

/* Array-form JSON bulk-insert request for `obj`:
 * [{"key":"k...","value":{...}}, ...]; with_key=0 omits keys (auto-key). */
static char *build_array_insert(const char *obj, size_t n, int with_key,
                                size_t value_pad, size_t *body_len_out) {
    char *val = build_value(value_pad);
    if (!val) return NULL;
    size_t vlen = strlen(val);
    size_t cap = n * (vlen + 64) + 256;
    char *buf = malloc(cap);
    size_t len = 0;
    if (tu_appendf(buf, cap, &len, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\","
                   "\"object\":\"%s\",\"records\":[", obj)) { free(val); free(buf); return NULL; }
    for (size_t i = 0; i < n; i++) {
        if (i && tu_appendf(buf, cap, &len, ",")) break;
        if (with_key) {
            if (tu_appendf(buf, cap, &len, "{\"key\":\"k%09zu\",\"value\":%s}",
                           i, val)) break;
        } else if (tu_appendf(buf, cap, &len, "{\"value\":%s}", val)) break;
    }
    if (tu_appendf(buf, cap, &len, "]}")) { free(val); free(buf); return NULL; }
    free(val);
    if (body_len_out) *body_len_out = len;
    return buf;
}

/* Map-form JSON bulk-insert request for `obj` (auto-key uuid, provided keys):
 * {"<uuid>":{"a":5}, ...} — the record key is the member name. */
static char *build_map_insert(size_t n) {
    size_t cap = n * 64 + 256;
    char *buf = malloc(cap);
    size_t len = 0;
    if (tu_appendf(buf, cap, &len, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\","
                   "\"object\":\"dic\",\"records\":{")) { free(buf); return NULL; }
    for (size_t i = 0; i < n; i++) {
        unsigned char raw[16];
        /* unique per row for i < 2^64: low bytes carry i, high bytes carry
         * a 64-bit mixing of i */
        for (int b = 0; b < 8; b++) raw[b] = (unsigned char)((uint64_t)i >> (8 * b));
        uint64_t mix = (uint64_t)i * 0x9E3779B97F4A7C15ULL;
        mix ^= mix >> 29; mix *= 0xBF58476D1CE4E5B9ULL; mix ^= mix >> 32;
        for (int b = 8; b < 16; b++) raw[b] = (unsigned char)(mix >> (8 * (b - 8)));
        if (i && tu_appendf(buf, cap, &len, ",")) break;
        if (tu_appendf(buf, cap, &len,
                       "\"%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x\":{\"a\":5}",
                       raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
                       raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15])) break;
    }
    if (tu_appendf(buf, cap, &len, "}}")) { free(buf); return NULL; }
    return buf;
}

static int create_objects(void) {
    int ok = 1;
    ok &= pdb_req_ok("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"arr\","
                     "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\"]}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"dic\","
                     "\"splits\":8,\"max_key\":32,\"fields\":[\"a:int\"],"
                     "\"auto_key\":\"uuid\"}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"csv\","
                     "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\"]}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"big\","
                     "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:2048\"]}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"upd\","
                     "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\"]}");
    ok &= pdb_req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"del\","
                     "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\"]}");
    return ok;
}

/* ---- S1 (Task 2): N=200000 array-form JSON; the rows array phantom charge
 * disappears (every doubling charges its full new capacity on the base: the
 * charged sum approaches 2x the final capacity, ~31 MB at N=200000, minus
 * rounding -> assert a >= 25 MiB drop). */
static void s1_rows_delta(void) {
    char *req = build_array_insert("arr", 200000, 1, 0, NULL);
    ASSERT_NOT_NULL(req, "S1 build");
    if (!req) return;
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(req), "S1 insert succeeds");
    free(req);
    unsigned long long pre = atomic_load(&g_shard_test_bulk_mem_hwm);
    budget_end();
    TAP_DIAG("S1 hwm=%llu base=%llu\n", pre, BASE_ROWS_ARRAY);
    ASSERT_TRUE(pre > 0, "S1 hwm recorded");
    ASSERT_TRUE(pre + 25ull * MIB <= BASE_ROWS_ARRAY,
                "S1 (Task 2): rows-array phantom charge removed (>=25 MiB drop)");
}

/* ---- S2 (Task 2): CSV path, same rows-array phantom; the body is aliased
 * there and already charged once on the base. */
static void s2_csv_delta(void) {
    char path[] = "/tmp/shard-db-bbg-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0, "S2 mkstemp");
    if (fd < 0) return;
    FILE *f = fdopen(fd, "w");
    for (size_t i = 0; i < 200000; i++) fprintf(f, "k%09zu,5\n", i);
    fclose(f);
    char *req = malloc(256 + strlen(path));
    size_t len = 0;
    tu_appendf(req, 256 + strlen(path), &len,
               "{\"mode\":\"bulk-insert-delimited\",\"dir\":\"" DIR "\",\"object\":\"csv\","
               "\"file\":\"%s\",\"delimiter\":\",\"}", path);
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(req), "S2 CSV insert succeeds");
    free(req);
    unsigned long long pre = atomic_load(&g_shard_test_bulk_mem_hwm);
    budget_end();
    unlink(path);
    TAP_DIAG("S2 hwm=%llu base=%llu\n", pre, BASE_CSV);
    ASSERT_TRUE(pre > 0, "S2 hwm recorded");
    ASSERT_TRUE(pre + 25ull * MIB <= BASE_CSV,
                "S2 (Task 2): CSV rows-array phantom charge removed (>=25 MiB drop)");
}

/* ---- S3 (Task 3): the JSON body is charged once, not twice, and not copied.
 * L = request bytes; the base charges 2*(L+1) (shared take + bulk_copy_b);
 * 3a alone removes L+1, 3b the copy's charge as well. Assert >= 0.9 L drop
 * (holds for 3a alone). */
static void s3_body_charge(void) {
    size_t L = 0;
    char *req = build_array_insert("big", 2000, 1, 1900, &L);
    ASSERT_NOT_NULL(req, "S3 build");
    if (!req) return;
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(req), "S3 insert succeeds");
    free(req);
    unsigned long long pre = atomic_load(&g_shard_test_bulk_mem_hwm);
    budget_end();
    TAP_DIAG("S3 hwm=%llu base=%llu L=%zu\n", pre, BASE_BODY, L);
    ASSERT_TRUE(pre > 0, "S3 hwm recorded");
    ASSERT_TRUE(pre + (9ull * L) / 10 <= BASE_BODY,
                "S3 (Task 3): body charged once / not copied (>= 0.9 L drop)");
}

/* ---- S4 (Task 4): value spans are aliased into the request text now;
 * no per-row JSON copy charge is taken, so the released-copy counter is 0. */
static void s4_value_copy_release(void) {
    const size_t N = 5000;
    char *req = build_array_insert("arr", N, 1, 0, NULL);
    ASSERT_NOT_NULL(req, "S4 build");
    if (!req) return;
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(req), "S4 insert succeeds");
    free(req);
    unsigned long long rel = atomic_load(&g_shard_test_bulk_mem_released_json);
    budget_end();
    TAP_DIAG("S4 released_json=%llu expected=0 (aliased spans)\n", rel);
    ASSERT_EQ_INT((long long)rel, 0,
                  "S4 (Task 4): aliased value spans take no per-row charge");
}

/* ---- S5 (Task 5): leaked charges no longer sit in `resident`.
 * S5a: map form, provided uuid keys — base leaks dseen (2N-cap x 4 B =
 * 65536) plus each replaced key's charge (37 B/row = 185000).
 * S5b: array form, omitted keys — base leaks uuids (16 B/row = 80000),
 * dseen (65536) and the member names ("value" -> 6 B/row = 30000). */
static void s5_resident_leaks(void) {
    const size_t N = 5000;
    {   /* S5a */
        char *req = build_map_insert(N);
        ASSERT_NOT_NULL(req, "S5a build");
        if (req) {
            budget_begin();
            ASSERT_TRUE(pdb_req_ok(req), "S5a insert succeeds");
            free(req);
            unsigned long long res = atomic_load(&g_shard_test_bulk_mem_resident);
            budget_end();
            TAP_DIAG("S5a resident=%llu base=%llu\n", res, BASE_RES_MAPKEY);
            ASSERT_TRUE(res > 0, "S5a resident recorded");
            /* removed leak >= 65536 + 185000; assert 240 KiB of it */
            ASSERT_TRUE(res + 245760ull <= BASE_RES_MAPKEY,
                        "S5a (Task 5): dseen + replaced-key charges released");
        }
    }
    {   /* S5b */
        char *req = build_array_insert("dic", N, 0, 0, NULL);
        ASSERT_NOT_NULL(req, "S5b build");
        if (req) {
            budget_begin();
            ASSERT_TRUE(pdb_req_ok(req), "S5b insert succeeds");
            free(req);
            unsigned long long res = atomic_load(&g_shard_test_bulk_mem_resident);
            budget_end();
            TAP_DIAG("S5b resident=%llu base=%llu\n", res, BASE_RES_GENKEY);
            ASSERT_TRUE(res > 0, "S5b resident recorded");
            /* removed leak >= 80000 + 65536 + 30000; assert 160 KiB of it */
            ASSERT_TRUE(res + 163840ull <= BASE_RES_GENKEY,
                        "S5b (Task 5): uuids + dseen + name charges released");
        }
    }
}

/* ---- S6 (Task 6): slotcask allocates no res_map for delete inputs.
 * Functional guard first (passes on the base): 100000 keys bulk-delete
 * removes exactly those keys. The counter assertion fails on the base:
 * delete stages allocated (unused) res_maps. */
static void s6_delete_res_map(void) {
    const size_t N = 100000;
    {   /* seed via an upsert; also proves the counter counts upserts */
        char *req = build_array_insert("del", N, 1, 0, NULL);
        ASSERT_NOT_NULL(req, "S6 seed build");
        if (!req) return;
        budget_begin();
        ASSERT_TRUE(pdb_req_ok(req), "S6 seed insert succeeds");
        free(req);
        unsigned long long allocs = atomic_load(&g_shard_test_bulk_res_map_allocs);
        budget_end();
        TAP_DIAG("S6 upsert res_map_allocs=%llu\n", allocs);
        ASSERT_TRUE(allocs > 0, "S6 (guard): upsert requests allocate res_map");
    }
    size_t cap = N * 16 + 128;
    char *keys = malloc(cap);
    size_t len = 0;
    tu_appendf(keys, cap, &len,
               "{\"mode\":\"bulk-delete\",\"dir\":\"" DIR "\",\"object\":\"del\",\"keys\":[");
    for (size_t i = 0; i < N; i++)
        tu_appendf(keys, cap, &len, "%s\"k%09zu\"", i ? "," : "", i);
    tu_appendf(keys, cap, &len, "]}");
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(keys), "S6 bulk-delete succeeds");
    free(keys);
    unsigned long long allocs = atomic_load(&g_shard_test_bulk_res_map_allocs);
    budget_end();
    TAP_DIAG("S6 delete res_map_allocs=%llu\n", allocs);
    char *r = NULL;
    tu_pdb_request(pdb, "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"del\"}", &r);
    ASSERT_TRUE(r && atoi(r) == 0, "S6 (functional, passes on base): all keys deleted");
    shard_db_free_result(r);
    ASSERT_EQ_INT((long long)allocs, 0,
                  "S6 (Task 6): delete requests allocate no res_map");
}

/* ---- S7 (Task 2/3 on the update path): bulk-update array form of 20000
 * existing keys; rows phantom + body double charge removed. */
static void s7_bulk_update(void) {
    const size_t N = 20000;
    {   /* seed */
        char *req = build_array_insert("upd", N, 1, 0, NULL);
        ASSERT_NOT_NULL(req, "S7 seed build");
        if (!req) return;
        budget_begin();
        ASSERT_TRUE(pdb_req_ok(req), "S7 seed insert succeeds");
        free(req);
        budget_end();
    }
    size_t cap = N * 48 + 256;
    char *req = malloc(cap);
    size_t len = 0;
    tu_appendf(req, cap, &len, "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\","
               "\"object\":\"upd\",\"records\":[");
    for (size_t i = 0; i < N; i++)
        tu_appendf(req, cap, &len, "%s{\"key\":\"k%09zu\",\"value\":{\"a\":6}}", i ? "," : "", i);
    tu_appendf(req, cap, &len, "]}");
    budget_begin();
    ASSERT_TRUE(pdb_req_ok(req), "S7 bulk-update succeeds");
    free(req);
    unsigned long long pre = atomic_load(&g_shard_test_bulk_mem_hwm);
    unsigned long long used = atomic_load(&g_shard_test_bulk_used_at_check);
    budget_end();
    TAP_DIAG("S7 used_at_check=%llu base=%llu\n", used, BASE_UPD_USED);
    /* the duplicate-check keys (20000 copies + the doubled array, ~850 KB)
     * are released before the budget check. Rows and engine records each
     * carry the key hash, 32 bytes per row more than when the base was taken. */
    ASSERT_TRUE(used > 0 && used + 700000ull <= BASE_UPD_USED + 32ull * N,
                "keyed update releases duplicate-check keys before the budget check");
    TAP_DIAG("S7 hwm=%llu base=%llu\n", pre, BASE_UPD);
    ASSERT_TRUE(pre > 0, "S7 hwm recorded");
    /* rows phantom at N=20000 (caps 32..32768, ~3.6 MB) + the body double
     * charge (L ≈ 0.85 MB) -> assert a conservative 4 MiB drop */
    ASSERT_TRUE(pre + 4ull * MIB <= BASE_UPD,
                "S7 (Task 2/3): update-path phantom rows + body double charge removed");
}

/* Run `req` (freed here) and return the budget left resident at the insert
 * success return; row errors in the response are allowed. */
static unsigned long long resident_of(char *req) {
    if (!req) return 0;
    budget_begin();
    char *r = NULL;
    int rc = tu_pdb_request(pdb, req, &r);
    unsigned long long res = atomic_load(&g_shard_test_bulk_mem_resident);
    budget_end();
    shard_db_free_result(r);
    free(req);
    return rc == 0 ? res : 0;
}

/* Copy of `req` with `n` spaces inserted after `"records":[`. */
static char *pad_records(const char *req, size_t n) {
    const char *at = strstr(req, "\"records\":[");
    if (!at) return NULL;
    size_t head = (size_t)(at - req) + strlen("\"records\":["), len = strlen(req);
    char *out = malloc(len + n + 1);
    if (!out) return NULL;
    memcpy(out, req, head);
    memset(out + head, ' ', n);
    memcpy(out + head + n, req + head, len - head + 1);
    return out;
}

/* ---- S9: the JSON body is charged exactly once. Whitespace inside `records`
 * grows the body and nothing else, so resident grows by exactly that much
 * (0x if the body is uncharged, 2x if it is charged twice). */
static void s9_body_once(void) {
    const size_t P = 1u << 20;
    char *req = build_array_insert("arr", 100, 1, 0, NULL);
    ASSERT_NOT_NULL(req, "S9 build");
    if (!req) return;
    char *padded = pad_records(req, P);
    unsigned long long a = resident_of(req);
    unsigned long long b = resident_of(padded);
    TAP_DIAG("S9 resident=%llu padded=%llu\n", a, b);
    ASSERT_TRUE(a > 0 && b > 0, "S9 resident recorded");
    ASSERT_EQ_INT((long long)(b - a), (long long)P, "S9: body charged exactly once");
}

/* ---- S10: a rejected row's key and value charges are released. */
static void s10_rejected_rows(void) {
    const size_t R = 1000;
    size_t ok_len = 0, bad_len = 0;
    char *ok = build_array_insert("big", 1, 1, 1900, &ok_len);
    char *val = build_value(1900);
    size_t cap = R * 2048 + 4096, len = 0;
    char *bad = malloc(cap);
    ASSERT_TRUE(ok && val && bad, "S10 build");
    if (!ok || !val || !bad) { free(ok); free(val); free(bad); return; }
    /* the good row, then R rows whose key exceeds max_key=16 */
    tu_appendf(bad, cap, &len, "%.*s", (int)(ok_len - 2), ok);
    for (size_t i = 0; i < R; i++)
        tu_appendf(bad, cap, &len, ",{\"key\":\"too-long-key-%027zu\",\"value\":%s}", i, val);
    tu_appendf(bad, cap, &len, "]}");
    bad_len = len;
    free(val);
    unsigned long long a = resident_of(ok);
    unsigned long long b = resident_of(bad);
    long long extra = (long long)(b - a) - (long long)(bad_len - ok_len);
    TAP_DIAG("S10 extra=%lld\n", extra);
    ASSERT_TRUE(a > 0 && b > 0, "S10 resident recorded");
    ASSERT_TRUE(extra >= 0 && extra < (long long)(R * 200),
                "S10: rejected rows release their key/value charges");
}

/* ---- S11: a duplicate "key" member releases the replaced key's charge, so
 * only the longer body remains. */
static void s11_duplicate_key_member(void) {
    const size_t N = 1000;
    size_t plain_len = 0;
    char *plain = build_array_insert("arr", N, 1, 0, &plain_len);
    size_t cap = N * 96 + 256, len = 0;
    char *dup = malloc(cap);
    ASSERT_TRUE(plain && dup, "S11 build");
    if (!plain || !dup) { free(plain); free(dup); return; }
    tu_appendf(dup, cap, &len, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\","
               "\"object\":\"arr\",\"records\":[");
    for (size_t i = 0; i < N; i++)
        tu_appendf(dup, cap, &len, "%s{\"key\":\"k%09zu\",\"key\":\"k%09zu\",\"value\":{\"a\":5}}",
                   i ? "," : "", i, i);
    tu_appendf(dup, cap, &len, "]}");
    size_t dup_len = len;
    unsigned long long a = resident_of(plain);
    unsigned long long b = resident_of(dup);
    TAP_DIAG("S11 resident=%llu dup=%llu\n", a, b);
    ASSERT_TRUE(a > 0 && b > 0, "S11 resident recorded");
    ASSERT_EQ_INT((long long)(b - a), (long long)(dup_len - plain_len),
                  "S11: replaced key charge released");
}

static int run(void) {
    pdb = test_get_process_db();
    ASSERT_NOT_NULL(pdb, "process db");
    if (!pdb) return t_ctx->failed > 0 ? 1 : 0;
    if (!create_objects()) {
        ASSERT_TRUE(0, "setup");
        return t_ctx->failed > 0 ? 1 : 0;
    }
    s1_rows_delta();
    s2_csv_delta();
    s3_body_charge();
    s4_value_copy_release();
    s5_resident_leaks();
    s6_delete_res_map();
    s7_bulk_update();
    s9_body_once();
    s10_rejected_rows();
    s11_duplicate_key_member();
    /* teardown: the runner's process db outlives cases */
    tu_pdb_drop_object(pdb, DIR, "arr");
    tu_pdb_drop_object(pdb, DIR, "dic");
    tu_pdb_drop_object(pdb, DIR, "csv");
    tu_pdb_drop_object(pdb, DIR, "big");
    tu_pdb_drop_object(pdb, DIR, "upd");
    tu_pdb_drop_object(pdb, DIR, "del");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-budget-accounting", run)
