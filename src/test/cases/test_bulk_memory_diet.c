/* src/test/cases/test_bulk_memory_diet.c
 * Memory-diet regression tests (docs/plans/2026-12-27-bulk-memory-diet.md).
 */
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "test_runner.h"
#include "test_assert.h"
#include "bappend.h"
#include "fixtures.h"
#include "types.h"
#include "typed_row.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"

#define DIR "bmd"

static int bmd_req(ShardDb *db, const char *json) {
    char *r = NULL;
    int rc = tu_pdb_request(db, json, &r);
    int bad = rc != 0 || (r && strstr(r, "\"error\"") != NULL);
    shard_db_free_result(r);
    return bad ? -1 : 0;
}

static void bmd_setup(ShardDb *db) {
    char req[512];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    bmd_req(db, req);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"obj\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:64\"]}", DIR);
    bmd_req(db, req);
}

static int test_bulk_json_value_alias(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    db->query_buffer_max_bytes = 256ull * 1024 * 1024;
    bmd_setup(db);
    shard_test_ctl_reset();
    const size_t N = 2000;
    size_t cap = N * 64 + 256;
    char *req = malloc(cap);
    ASSERT_NOT_NULL(req, "request buffer");
    if (!req) { db->query_buffer_max_bytes = saved; return t_ctx->failed > 0 ? 1 : 0; }
    size_t off = 0;
    off = tappendf(req, cap, off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"obj\",\"records\":[", DIR);
    for (size_t i = 0; i < N; i++)
        off = tappendf(req, cap, off,
            "%s{\"key\":\"k%05zu\",\"value\":{\"a\":%zu,\"p\":\"value-%zu\"}}",
            i ? "," : "", i, i, i);
    tappendf(req, cap, off, "]}");
    char *out = NULL;
    int rc = tu_pdb_request(db, req, &out);
    int ok = rc == 0 && out && !strstr(out, "\"error\"") && !strstr(out, "\"errors\"");
    shard_db_free_result(out);
    unsigned long long hwm = atomic_load(&g_shard_test_bulk_mem_hwm);
    unsigned long long rel = atomic_load(&g_shard_test_bulk_mem_released_json);
    TAP_DIAG("value_alias hwm=%llu released_json=%llu\n", hwm, rel);
    ASSERT_TRUE(ok, "JSON bulk insert succeeds");
    ASSERT_TRUE(hwm > 0 && hwm <= 600000ull, "aliased values stay within new hwm bound");
    ASSERT_EQ_INT((long long)rel, 0, "aliased values take no per-row copy charge");
    free(req);
    tu_pdb_drop_object(db, DIR, "obj");
    db->query_buffer_max_bytes = saved;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bulk_json_span_api(void) {
    const char *src = "{\"a\":1} trailing";
    ASSERT_EQ_INT(typed_json_validate_span(src, 7), 0, "span validator accepts exact value");
    ASSERT_TRUE(typed_json_validate_span(src, 16) != 0, "span validator rejects trailing bytes");
    ASSERT_TRUE(typed_json_validate_span(src, 0) != 0, "span validator rejects zero length");
    ASSERT_TRUE(typed_json_validate_span(src, SIZE_MAX) != 0, "span validator rejects SIZE_MAX");
    const char nul[] = {'{','"','a','"',':','1','}',0,' '};
    ASSERT_TRUE(typed_json_validate_span(nul, sizeof nul) != 0, "span validator rejects embedded NUL");
    uint8_t *out = (uint8_t *)0x1;
    size_t olen = 1;
    char err[64];
    ASSERT_TRUE(typed_insert_alloc_span_ex(NULL, NULL, src, 7, NULL, NULL, 0,
                                           &out, &olen, err, sizeof err) != 0,
                "insert span constructor rejects NULL schema");
    ASSERT_TRUE(out == NULL && olen == 0, "insert span constructor clears output on failure");
    ASSERT_TRUE(typed_update_computed_alloc_span_ex(NULL, NULL, src, 7, 0,
                                                    &out, &olen, err, sizeof err) != 0,
                "update span constructor rejects NULL inputs");
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bulk_json_direct_decode(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    db->query_buffer_max_bytes = 256ull * 1024 * 1024;
    char req[512];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    bmd_req(db, req);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"dd\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:64\"]}", DIR);
    bmd_req(db, req);
    shard_test_ctl_reset();
    const size_t N = 2000;
    size_t cap = N * 64 + 256, off = 0;
    char *body = malloc(cap);
    ASSERT_NOT_NULL(body, "request buffer");
    if (!body) { db->query_buffer_max_bytes = saved; return t_ctx->failed > 0 ? 1 : 0; }
    off = tappendf(body, cap, off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"dd\",\"records\":[", DIR);
    for (size_t i = 0; i < N; i++)
        off = tappendf(body, cap, off,
            "%s{\"key\":\"k%05zu\",\"value\":{\"a\":%zu,\"p\":\"value-%zu\"}}",
            i ? "," : "", i, i, i);
    tappendf(body, cap, off, "]}");
    char *out = NULL;
    int rc = tu_pdb_request(db, body, &out);
    int ok = rc == 0 && out && !strstr(out, "\"error\"") && !strstr(out, "\"errors\"");
    shard_db_free_result(out);
    unsigned long long hwm = atomic_load(&g_shard_test_bulk_mem_hwm);
    TAP_DIAG("direct_decode hwm=%llu\n", hwm);
    ASSERT_TRUE(ok, "direct JSON decode insert succeeds");
    ASSERT_TRUE(hwm > 0 && hwm <= 600000ull, "direct decode avoids BulkDec charge");
    free(body);
    tu_pdb_drop_object(db, DIR, "dd");
    db->query_buffer_max_bytes = saved;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bulk_inline_records_nocopy(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    db->query_buffer_max_bytes = 256ull * 1024 * 1024;
    char req[512];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    bmd_req(db, req);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"nc\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:64\"]}", DIR);
    bmd_req(db, req);
    shard_test_ctl_reset();
    char body[4096];
    snprintf(body, sizeof body,
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"nc\","
        "\"records\":["
        "{\"key\":\"k1\",\"value\":{\"a\":1,\"p\":\"x\"}},"
        "{\"key\":\"k2\",\"value\":{\"a\":2,\"p\":\"y\"}}],\"if_not_exists\":false}", DIR);
    char *out = NULL;
    int rc = tu_pdb_request(db, body, &out);
    int ok = rc == 0 && out && !strstr(out, "\"error\"");
    shard_db_free_result(out);
    unsigned long long copied = atomic_load(&g_shard_test_bulk_records_copy_bytes);
    TAP_DIAG("inline_records copied_bytes=%llu\n", copied);
    ASSERT_TRUE(ok, "inline records span insert succeeds");
    ASSERT_EQ_INT((long long)copied, 0, "inline records body is not strdup'd");
    shard_test_ctl_reset();
    snprintf(body, sizeof body,
        "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"nc\","
        "\"records\":{"
        "\"k1\":{\"a\":11,\"p\":\"x2\"},"
        "\"k2\":{\"a\":12,\"p\":\"y2\"}}}", DIR);
    out = NULL;
    rc = tu_pdb_request(db, body, &out);
    ok = rc == 0 && out && !strstr(out, "\"error\"");
    shard_db_free_result(out);
    copied = atomic_load(&g_shard_test_bulk_records_copy_bytes);
    TAP_DIAG("inline_records update copied_bytes=%llu\n", copied);
    ASSERT_TRUE(ok, "inline records span update succeeds");
    ASSERT_EQ_INT((long long)copied, 0, "inline update records body is not strdup'd");
    tu_pdb_drop_object(db, DIR, "nc");
    db->query_buffer_max_bytes = saved;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The record-span table of a JSON bulk request (32 B per record) is held while the row table is
 * built, so both must be on the request's budget at once. */
static int test_bulk_json_span_table_charged(void) {
    ShardDb *db = test_get_process_db();
    size_t saved = db->query_buffer_max_bytes;
    db->query_buffer_max_bytes = 256ull * 1024 * 1024;
    char req[512];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    bmd_req(db, req);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"sp\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\"]}", DIR);
    bmd_req(db, req);
    shard_test_ctl_reset();
    const size_t N = 20000;
    size_t cap = N * 48 + 256, off = 0;
    char *body = malloc(cap);
    ASSERT_NOT_NULL(body, "request buffer");
    if (!body) { db->query_buffer_max_bytes = saved; return t_ctx->failed > 0 ? 1 : 0; }
    off = tappendf(body, cap, off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"sp\",\"records\":[", DIR);
    for (size_t i = 0; i < N; i++)
        off = tappendf(body, cap, off, "%s{\"key\":\"k%05zu\",\"value\":{\"a\":1}}", i ? "," : "", i);
    tappendf(body, cap, off, "]}");
    ASSERT_EQ_INT(bmd_req(db, body), 0, "JSON bulk insert succeeds");
    size_t got = atomic_load(&g_shard_test_bulk_scan_charge);
    size_t parsed = atomic_load(&g_shard_test_bulk_parsed_charge);
    size_t want = N * (shard_test_bulk_row_size() + shard_test_bulk_span_size());
    size_t records = strlen(strchr(body, '[')) - 1;   /* the source span the request charges */
    TAP_DIAG("scan_charge=%zu want>=%zu parsed=%zu records=%zu\n", got, want, parsed, records);
    ASSERT_TRUE(got >= want, "span table and row table are both charged");
    ASSERT_TRUE(parsed >= N * shard_test_bulk_row_size() && parsed < want,
                "span table charge is released after the parse");
    /* Room for the source and part of the span table: refused from inside the record scan. */
    shard_test_ctl_reset();
    db->query_buffer_max_bytes = records + 1 + 96 * 1024;
    char *out = NULL;
    int rc = tu_pdb_request(db, body, &out);
    ASSERT_TRUE(rc != 0 || (out && strstr(out, "\"error\"")), "over-budget span table is an error reply");
    shard_db_free_result(out);
    ASSERT_TRUE(atomic_load(&g_shard_test_bulk_mem_hwm) >= records + 1 + 64 * 1024,
                "the refusal happens while the span table grows");
    free(body);
    tu_pdb_drop_object(db, DIR, "sp");
    db->query_buffer_max_bytes = saved;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bulk_struct_slim(void) {
    size_t row = shard_test_bulk_row_size();
    size_t cell = shard_test_bulk_cell_size();
    TAP_DIAG("bulk_row=%zu bulk_cell=%zu bridge_0=%zu\n", row, cell, typed_bulk_index_bridge_bytes(0));
    ASSERT_TRUE(row <= 80, "BulkRow <= 80 bytes");
    ASSERT_TRUE(cell == 8, "BulkCell is row pointer only");
    ASSERT_TRUE(typed_bulk_index_bridge_bytes(100) <=
                typed_bulk_index_bridge_bytes(0) + 100 * 32,
                "bridge record <= 32 bytes/row");
    return t_ctx->failed > 0 ? 1 : 0;
}
static int test_bulk_slotcask_diet(void) {
    size_t state = shard_test_slotcask_bulk_state_size();
    size_t res = shard_test_req_slot_res_size();
    TAP_DIAG("slotcask_state=%zu req_slot_res=%zu\n", state, res);
    ASSERT_TRUE(state <= 80, "SlotcaskBulkState <= 80 bytes");
    ASSERT_TRUE(res <= 16, "ReqSlotRes <= 16 bytes");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-json-span-table-charged", test_bulk_json_span_table_charged)
TEST_REGISTER("test-bulk-json-value-alias", test_bulk_json_value_alias)
TEST_REGISTER("test-bulk-json-span-api", test_bulk_json_span_api)
TEST_REGISTER("test-bulk-struct-slim", test_bulk_struct_slim)
TEST_REGISTER("test-bulk-json-direct-decode", test_bulk_json_direct_decode)
TEST_REGISTER("test-bulk-inline-records-nocopy", test_bulk_inline_records_nocopy)
static int test_bulk_btree_apply_staging(void) {
    ShardDb *db = test_get_process_db();
    size_t saved_budget = db->query_buffer_max_bytes;
    int saved_window = db->bulk_commit_window;
    db->query_buffer_max_bytes = 256ull * 1024 * 1024;
    db->bulk_commit_window = 512;
    char req[1024];
    snprintf(req, sizeof req, "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", DIR);
    bmd_req(db, req);
    snprintf(req, sizeof req,
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"stg\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"a:int\",\"s:varchar:32\"],"
        "\"indexes\":[\"a:btree\",\"s:btree\"]}", DIR);
    bmd_req(db, req);
    shard_test_ctl_reset();
    const size_t N = 3000;
    size_t cap = N * 64 + 512, off = 0;
    char *body = malloc(cap);
    ASSERT_NOT_NULL(body, "request buffer");
    if (!body) { db->bulk_commit_window = saved_window; db->query_buffer_max_bytes = saved_budget; return t_ctx->failed > 0 ? 1 : 0; }
    off = tappendf(body, cap, off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"stg\",\"records\":[", DIR);
    for (size_t i = 0; i < N; i++)
        off = tappendf(body, cap, off,
            "%s{\"key\":\"k%05zu\",\"value\":{\"a\":%zu,\"s\":\"v-%zu\"}}",
            i ? "," : "", i, i, i);
    tappendf(body, cap, off, "]}");
    char *out = NULL;
    int rc = tu_pdb_request(db, body, &out);
    int ok = rc == 0 && out && !strstr(out, "\"error\"");
    shard_db_free_result(out);
    unsigned long long hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    TAP_DIAG("btree_apply_staging hwm_index=%llu\n", hwm_i);
    ASSERT_TRUE(ok, "multi-window indexed insert succeeds");
    ASSERT_TRUE(hwm_i > 0 && hwm_i <= 150000ull, "btree staging stays within bound");
    /* Update an indexed field across windows too. */
    off = (size_t)snprintf(body, cap,
        "{\"mode\":\"bulk-update\",\"dir\":\"%s\",\"object\":\"stg\",\"records\":{", DIR);
    for (size_t i = 0; i < N; i++)
        off = tappendf(body, cap, off,
            "%s\"k%05zu\":{\"a\":%zu,\"s\":\"u-%zu\"}", i ? "," : "", i, N + i, i);
    tappendf(body, cap, off, "}}");
    out = NULL;
    rc = tu_pdb_request(db, body, &out);
    ok = rc == 0 && out && !strstr(out, "\"error\"");
    shard_db_free_result(out);
    ASSERT_TRUE(ok, "multi-window indexed update succeeds");
    char q[512];
    snprintf(q, sizeof q,
        "{\"mode\":\"find\",\"dir\":\"%s\",\"object\":\"stg\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"u-0\"}]}", DIR);
    out = NULL;
    rc = tu_pdb_request(db, q, &out);
    ok = rc == 0 && out && !strstr(out, "\"error\"") &&
         strstr(out, "\"key\":\"k00000\"") != NULL;
    shard_db_free_result(out);
    ASSERT_TRUE(ok, "updated btree index finds the updated row");
    free(body);
    tu_pdb_drop_object(db, DIR, "stg");
    db->bulk_commit_window = saved_window;
    db->query_buffer_max_bytes = saved_budget;
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bulk-slotcask-diet", test_bulk_slotcask_diet)
TEST_REGISTER("test-bulk-btree-apply-staging", test_bulk_btree_apply_staging)
