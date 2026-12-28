/* src/test/cases/test_bulk_delete_budget.c
 *
 * Bulk delete and criteria update stay inside QUERY_BUFFER_MB
 * (docs/plans/2026-12-28-bulk-delete-update-memory.md). Runs in-process
 * against the runner's process-local ShardDb; the budget is saved and
 * restored around every measured request, and objects are dropped at the end.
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
#include "shard_test_ctl.h"

#define DIR "bdb"
#define MIB (1024ull * 1024ull)

static ShardDb *pdb;

/* Run `req` under `budget` (0 = unchanged); the reply is returned (caller
 * frees). Counters are reset first. */
static char *run_req(const char *req, unsigned long long budget) {
    size_t saved = pdb->query_buffer_max_bytes;
    pdb->query_buffer_max_bytes = budget ? budget : 512ull * MIB;
    shard_test_ctl_reset();
    char *r = NULL;
    int rc = tu_pdb_request(pdb, req, &r);
    pdb->query_buffer_max_bytes = saved;
    return rc == 0 ? r : NULL;
}

static int req_has(const char *req, unsigned long long budget, const char *want) {
    char *r = run_req(req, budget);
    int ok = r && strstr(r, want) != NULL;
    if (!ok) TAP_DIAG("reply: %.400s\n", r ? r : "(none)");
    shard_db_free_result(r);
    return ok;
}

static long long count_of(const char *obj, const char *criteria) {
    char req[512];
    snprintf(req, sizeof(req), "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"%s\"%s%s}",
             obj, criteria ? ",\"criteria\":" : "", criteria ? criteria : "");
    char *r = run_req(req, 0);
    long long n = r ? atoll(r) : -1;
    shard_db_free_result(r);
    return n;
}

static int create_object(const char *obj, const char *fields, const char *indexes) {
    char req[512];
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"splits\":4,"
             "\"max_key\":16,\"fields\":[%s],\"indexes\":[%s]}", obj, fields, indexes);
    char *r = run_req(req, 0);
    int ok = r && !strstr(r, "\"error\"");
    if (!ok) TAP_DIAG("create: %s\n", r ? r : "(none)");
    shard_db_free_result(r);
    return ok;
}

/* n rows k%06zu with {"a": i%10, "p": <pad x's>} */
static int seed(const char *obj, size_t from, size_t n, size_t pad) {
    size_t cap = n * (pad + 96) + 256, len = 0;
    char *buf = malloc(cap);
    char *x = malloc(pad + 1);
    memset(x, 'x', pad);
    x[pad] = 0;
    tu_appendf(buf, cap, &len, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"records\":[", obj);
    for (size_t i = from; i < from + n; i++) {
        tu_appendf(buf, cap, &len, "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu", i > from ? "," : "", i, i % 10);
        if (pad) tu_appendf(buf, cap, &len, ",\"p\":\"%s\"", x);
        tu_appendf(buf, cap, &len, "}}");
    }
    tu_appendf(buf, cap, &len, "]}");
    char *r = run_req(buf, 0);
    int ok = r && !strstr(r, "\"error\"");
    if (!ok) TAP_DIAG("seed: %.300s\n", r ? r : "(none)");
    shard_db_free_result(r);
    free(buf);
    free(x);
    return ok;
}

static char *delete_keys_req(const char *obj, size_t from, size_t n) {
    size_t cap = n * 12 + 256, len = 0;
    char *buf = malloc(cap);
    tu_appendf(buf, cap, &len, "{\"mode\":\"bulk-delete\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"keys\":[", obj);
    for (size_t i = from; i < from + n; i++)
        tu_appendf(buf, cap, &len, "%s\"k%06zu\"", i > from ? "," : "", i);
    tu_appendf(buf, cap, &len, "]}");
    return buf;
}

static void check_chunk_memory(const char *label) {
    size_t chunks = atomic_load(&g_shard_test_bulk_del_chunks);
    size_t need = atomic_load(&g_shard_test_bulk_del_need);
    size_t held = atomic_load(&g_shard_test_bulk_del_held);
    size_t live = atomic_load(&g_shard_test_bulk_hwm_engine) +
                  atomic_load(&g_shard_test_bulk_hwm_index);
    TAP_DIAG("%s chunks=%zu need=%zu held=%zu live=%zu\n", label, chunks, need, held, live);
    ASSERT_TRUE(chunks >= 3, "delete runs in at least 3 chunks");
    ASSERT_TRUE(live > 0 && live <= need, "live memory stays within the chunk estimate");
    ASSERT_TRUE(held + need <= 2 * MIB, "held plus chunk stays within the budget");
}

static void key_file_over_budget(void) {
    ASSERT_TRUE(create_object("kf", "\"a:int\"", ""), "kf object");
    ASSERT_TRUE(seed("kf", 0, 100, 0), "kf seed");
    char path[] = "/tmp/shard-db-bdb-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0, "mkstemp");
    FILE *f = fdopen(fd, "w");
    for (size_t i = 0; i < 100000; i++) fprintf(f, "k%06zu\n", i);
    fclose(f);
    char req[512];
    snprintf(req, sizeof(req), "{\"mode\":\"bulk-delete\",\"dir\":\"" DIR "\",\"object\":\"kf\",\"file\":\"%s\"}", path);
    ASSERT_TRUE(req_has(req, 1 * MIB, "query memory buffer exceeded"), "oversized key file is refused");
    ASSERT_EQ_INT(count_of("kf", NULL), 100, "nothing deleted");
    unlink(path);
}

static void unindexed_no_lookups(void) {
    char *req = delete_keys_req("kf", 0, 50);
    ASSERT_TRUE(req_has(req, 0, "{\"deleted\":50}"), "unindexed delete");
    free(req);
    ASSERT_EQ_INT((long long)atomic_load(&g_shard_test_bulk_del_lookups), 0, "no size lookups");
}

static void indexed_chunked(void) {
    ASSERT_TRUE(create_object("ix", "\"a:int\",\"p:varchar:20000\"", "\"a\",\"p:trigram\""), "ix object");
    ASSERT_TRUE(seed("ix", 0, 400, 16000), "ix seed");
    char *req = delete_keys_req("ix", 0, 350);
    ASSERT_TRUE(req_has(req, 2 * MIB, "{\"deleted\":350}"), "indexed delete succeeds in a small budget");
    free(req);
    check_chunk_memory("indexed");
    ASSERT_EQ_INT(count_of("ix", NULL), 50, "rows left");
    ASSERT_EQ_INT(count_of("ix", "[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"3\"}]"), 5, "btree index agrees");
    ASSERT_EQ_INT(count_of("ix", "[{\"field\":\"p\",\"op\":\"contains\",\"value\":\"xxxx\"}]"), 50, "trigram index agrees");
}

static void criteria_chunked(void) {
    ASSERT_TRUE(seed("ix", 1000, 400, 16000), "criteria seed");
    ASSERT_TRUE(req_has("{\"mode\":\"bulk-delete\",\"dir\":\"" DIR "\",\"object\":\"ix\","
                        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
                        "\"if\":[{\"field\":\"a\",\"op\":\"neq\",\"value\":\"3\"}]}",
                        2 * MIB, "{\"matched\":450,\"deleted\":405,\"skipped\":45}"),
                "criteria delete aggregates across chunks");
    check_chunk_memory("criteria");
    ASSERT_EQ_INT(count_of("ix", NULL), 45, "rows left");
    ASSERT_EQ_INT(count_of("ix", "[{\"field\":\"p\",\"op\":\"contains\",\"value\":\"xxxx\"}]"), 45, "trigram index agrees");
}

static void record_too_big(void) {
    ASSERT_TRUE(create_object("one", "\"a:int\",\"p:varchar:400000\"", "\"a\""), "one object");
    ASSERT_TRUE(seed("one", 0, 3, 0) && seed("one", 10, 1, 300000), "one seed");
    char *req = delete_keys_req("one", 0, 11);
    ASSERT_TRUE(req_has(req, 256 * 1024, "query memory buffer exceeded"), "record over budget refused");
    free(req);
    ASSERT_EQ_INT(count_of("one", NULL), 4, "nothing deleted");
}

static void setup_failure_counts_nothing(void) {
    char *req = delete_keys_req("one", 0, 3);
    size_t saved = pdb->query_buffer_max_bytes;
    pdb->query_buffer_max_bytes = 512ull * MIB;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_fail_request_begin, 1);
    char *r = NULL;
    tu_pdb_request(pdb, req, &r);
    ASSERT_TRUE(r && strstr(r, "{\"deleted\":0}"), "failed request setup deletes nothing");
    shard_db_free_result(r);
    free(req);
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_fail_request_begin, 1);
    r = NULL;
    tu_pdb_request(pdb, "{\"mode\":\"bulk-delete\",\"dir\":\"" DIR "\",\"object\":\"one\","
                        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}]}", &r);
    ASSERT_TRUE(r && strstr(r, "{\"matched\":4,\"deleted\":0,\"skipped\":4}"), "criteria: all skipped");
    shard_db_free_result(r);
    pdb->query_buffer_max_bytes = saved;
    ASSERT_EQ_INT(count_of("one", NULL), 4, "nothing deleted");
}

static void update_one_budget(void) {
    ASSERT_TRUE(create_object("up", "\"a:int\",\"p:varchar:2000000\"", ""), "up object");
    ASSERT_TRUE(seed("up", 0, 12000, 0), "up seed");
    const unsigned long long budget = 2 * MIB;
    ASSERT_TRUE(req_has("{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"up\","
                        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
                        "\"value\":{\"a\":1}}", budget, "\"updated\":12000"),
                "large criteria update succeeds");
    size_t peak = atomic_load(&g_shard_test_bulk_upd_peak);
    TAP_DIAG("update peak=%zu budget=%llu\n", peak, budget);
    ASSERT_TRUE(peak > 0 && peak <= budget, "matched set plus chunk stays within one budget");

    ASSERT_TRUE(seed("up", 50000, 1, 280000), "huge row");
    ASSERT_TRUE(req_has("{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"up\","
                        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
                        "\"value\":{\"a\":2}}", 3 * MIB, "query memory budget exceeded"),
                "a row that cannot fit beside the match set is refused");
    ASSERT_EQ_INT(count_of("up", "[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"2\"}]"), 0, "nothing written");
}

static int run(void) {
    pdb = test_get_process_db();
    ASSERT_NOT_NULL(pdb, "process db");
    if (!pdb) return 1;
    ASSERT_TRUE(req_has("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", 0, ""), "add dir");
    key_file_over_budget();
    unindexed_no_lookups();
    indexed_chunked();
    criteria_chunked();
    record_too_big();
    setup_failure_counts_nothing();
    update_one_budget();
    const char *objs[] = {"kf", "ix", "one", "up"};
    for (size_t i = 0; i < sizeof(objs) / sizeof(objs[0]); i++)
        tu_pdb_drop_object(pdb, DIR, objs[i]);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bulk-delete-budget", run)
