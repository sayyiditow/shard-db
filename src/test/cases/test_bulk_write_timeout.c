/* src/test/cases/test_bulk_write_timeout.c
 *
 * docs/plans/2026-12-30-bulk-write-timeout.md: a bulk write whose time is up at
 * its last check before writing answers query_timeout and writes nothing; once
 * writing has started it is never stopped.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "test_runner.h"
#include "test_assert.h"
#include "bappend.h"
#include "fixtures.h"
#include "types.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"

#define DIR "bwt"
#define ROWS 50
#define TIMED_OUT "{\"error\":\"query_timeout\"}"
#define T "\"timeout_ms\":60000,\"dir\":\"" DIR "\",\"object\":\"o\""
#define ALL "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}]"

static char *req(ShardDb *db, const char *json) {
    char *r = NULL;
    (void)tu_pdb_request(db, json, &r);
    char *out = strdup(r ? r : "");
    shard_db_free_result(r);
    size_t n = strlen(out);
    while (n && (out[n - 1] == '\n' || out[n - 1] == '\r')) out[--n] = 0;
    return out;
}

static void object(ShardDb *db, const char *fields) {
    char q[512];
    free(req(db, "{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}"));
    tu_pdb_drop_object(db, DIR, "o");
    snprintf(q, sizeof q, "{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"o\","
             "\"splits\":8,\"max_key\":16,%s}", fields);
    free(req(db, q));
}
#define INDEXED "\"fields\":[\"a:int\",\"s:varchar:32\"],\"indexes\":[\"a\",\"s:bitmap\"]"

/* ROWS records k0.. as a bulk-insert request. */
static void insert_json(char *q, size_t cap, const char *extra) {
    size_t u = 0;
    tu_appendf(q, cap, &u, "{\"mode\":\"bulk-insert\"," T "%s,\"records\":[", extra);
    for (int i = 0; i < ROWS; i++)
        tu_appendf(q, cap, &u, "%s{\"key\":\"k%d\",\"value\":{\"a\":1,\"s\":\"x\"}}",
                   i ? "," : "", i);
    tu_appendf(q, cap, &u, "]}");
}
static void delete_keys(char *q, size_t cap, const char *extra) {
    size_t u = 0;
    tu_appendf(q, cap, &u, "{\"mode\":\"bulk-delete\"," T "%s,\"keys\":[", extra);
    for (int i = 0; i < ROWS; i++) tu_appendf(q, cap, &u, "%s\"k%d\"", i ? "," : "", i);
    tu_appendf(q, cap, &u, "]}");
}

/* A count reply; -1 for anything else, so an error never reads as zero. */
static long number(const char *r) {
    return *r >= '0' && *r <= '9' ? atol(r) : -1;
}

/* Records in all, and records the two indexes answer for the value `a`/`s`. */
static void expect(ShardDb *db, long total, int a, const char *s, long matching, const char *label) {
    char q[512];
    char *r = req(db, "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"o\"}");
    ASSERT_EQ_INT(number(r), total, label);
    free(r);
    snprintf(q, sizeof q, "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"o\",\"criteria\":"
             "[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"%d\"}]}", a);
    r = req(db, q);
    ASSERT_EQ_INT(number(r), matching, label);
    free(r);
    snprintf(q, sizeof q, "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"o\",\"criteria\":"
             "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"%s\"}]}", s);
    r = req(db, q);
    ASSERT_EQ_INT(number(r), matching, label);
    free(r);
}

/* With the switch on the request is refused; returns after switching it off. */
static void refused(ShardDb *db, const char *q, const char *label) {
    atomic_store(&g_shard_test_bulk_gate_expire, 1);
    char *r = req(db, q);
    atomic_store(&g_shard_test_bulk_gate_expire, 0);
    if (strcmp(r, TIMED_OUT)) TAP_DIAG("%s: %.300s\n", label, r);
    ASSERT_TRUE(!strcmp(r, TIMED_OUT), label);
    free(r);
}
static void succeeds(ShardDb *db, const char *q, const char *part, const char *label) {
    char *r = req(db, q);
    ASSERT_CONTAINS(r, part, label);
    free(r);
}

static void t_writes(ShardDb *db) {
    char q[8192];
    shard_test_ctl_reset();
    object(db, INDEXED);

    insert_json(q, sizeof q, "");
    refused(db, q, "insert_json");
    expect(db, 0, 1, "x", 0, "insert_json wrote nothing");
    succeeds(db, q, "\"inserted\":50", "insert_json without the switch");

    const char *csv = "{\"mode\":\"bulk-insert-delimited\"," T ",\"data\":\"c1,3,z\\nc2,3,z\\n\"}";
    refused(db, csv, "insert_csv");
    expect(db, ROWS, 3, "z", 0, "insert_csv wrote nothing");
    succeeds(db, csv, "\"inserted\":2", "insert_csv without the switch");
    succeeds(db, "{\"mode\":\"bulk-delete\"," T ",\"keys\":[\"c1\",\"c2\"]}", "\"deleted\":2", "csv rows removed");

    const char *rec = "{\"mode\":\"bulk-update\"," T ",\"records\":"
                      "[{\"key\":\"k0\",\"value\":{\"a\":2,\"s\":\"y\"}}]}";
    refused(db, rec, "update_records");
    expect(db, ROWS, 2, "y", 0, "update_records changed nothing");
    succeeds(db, rec, "\"updated\":1", "update_records without the switch");

    const char *drec = "{\"mode\":\"bulk-update-delimited\"," T ",\"data\":\"k0,5,v\\n\"}";
    refused(db, drec, "update_delimited");
    expect(db, ROWS, 5, "v", 0, "update_delimited changed nothing");
    succeeds(db, drec, "\"updated\":1", "update_delimited without the switch");

    const char *crit = "{\"mode\":\"bulk-update\"," T "," ALL ",\"value\":{\"a\":4,\"s\":\"w\"}}";
    refused(db, crit, "update_criteria");
    expect(db, ROWS, 4, "w", 0, "update_criteria changed nothing");
    succeeds(db, crit, "\"updated\":50", "update_criteria without the switch");

    const char *del = "{\"mode\":\"bulk-delete\"," T "," ALL "}";
    atomic_store(&g_shard_test_bulk_del_chunks, 0);
    refused(db, del, "delete_criteria");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_del_chunks), 0, "no delete chunk ran");
    expect(db, ROWS, 4, "w", ROWS, "delete_criteria removed nothing");

    char dk[2048];
    delete_keys(dk, sizeof dk, "");
    refused(db, dk, "delete_keys");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_del_chunks), 0, "no delete chunk ran");
    expect(db, ROWS, 4, "w", ROWS, "delete_keys removed nothing");

    /* Dry runs write nothing and are not gated. */
    atomic_store(&g_shard_test_bulk_gate_expire, 1);
    insert_json(q, sizeof q, ",\"dry_run\":true");
    succeeds(db, q, "\"dry_run\":true", "dry insert");
    succeeds(db, "{\"mode\":\"bulk-update\"," T ",\"dry_run\":true,\"records\":"
                 "[{\"key\":\"k0\",\"value\":{\"a\":9}}]}", "\"would_update\":1", "dry update");
    succeeds(db, "{\"mode\":\"bulk-update\"," T ",\"dry_run\":true," ALL ",\"value\":{\"a\":9}}",
             "\"would_update\":50", "dry criteria update");
    succeeds(db, "{\"mode\":\"bulk-delete\"," T ",\"dry_run\":true," ALL "}",
             "\"matched\":50", "dry criteria delete");
    delete_keys(dk, sizeof dk, ",\"dry_run\":true");
    succeeds(db, dk, "\"matched\":50", "dry key delete");
    atomic_store(&g_shard_test_bulk_gate_expire, 0);

    succeeds(db, del, "\"deleted\":50", "delete_criteria without the switch");
    expect(db, 0, 4, "w", 0, "all deleted");
    insert_json(q, sizeof q, "");
    succeeds(db, q, "\"inserted\":50", "reload");
    delete_keys(dk, sizeof dk, "");
    succeeds(db, dk, "\"deleted\":50", "delete_keys without the switch");
}

static int checks;
static void expire_from_second_check(void *ctx) {
    (void)ctx;
    if (++checks == 2) atomic_store(&g_shard_test_bulk_gate_expire, 1);
}

/* A later chunk of a criteria update is never stopped. */
static void t_later_chunk(ShardDb *db) {
    shard_test_ctl_reset();
    object(db, "\"fields\":[\"a:int\",\"p:varchar:65536\"]");
    size_t pad = 2048, cap = 600 * (pad + 96) + 256, u = 0;
    char *seed = malloc(cap), *fill = malloc(pad + 1);
    ASSERT_TRUE(seed && fill, "buffers");
    if (!seed || !fill) { free(seed); free(fill); return; }
    memset(fill, 'p', pad); fill[pad] = 0;
    tu_appendf(seed, cap, &u, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"o\",\"records\":[");
    for (int i = 0; i < 600; i++)
        tu_appendf(seed, cap, &u, "%s{\"key\":\"k%d\",\"value\":{\"a\":1,\"p\":\"%s\"}}",
                   i ? "," : "", i, fill);
    tu_appendf(seed, cap, &u, "]}");
    succeeds(db, seed, "\"inserted\":600", "seed");
    free(seed); free(fill);

    size_t saved = db->query_buffer_max_bytes;
    db->query_buffer_max_bytes = 1024 * 1024;
    checks = 0;
    shard_db_test_set_bulk_check_gate_hook(expire_from_second_check, NULL);
    succeeds(db, "{\"mode\":\"bulk-update\"," T "," ALL ",\"value\":{\"a\":7}}",
             "\"updated\":600", "update_criteria_later_chunk");
    shard_db_test_set_bulk_check_gate_hook(NULL, NULL);
    atomic_store(&g_shard_test_bulk_gate_expire, 0);
    db->query_buffer_max_bytes = saved;
    ASSERT_TRUE(checks >= 2, "the update ran in two or more chunks");
}

static void outlast(void *ctx) {
    (void)ctx;
    usleep(800 * 1000);
}
/* A deadline that really passes, measured from the start of the request. */
static void t_real_deadline(ShardDb *db) {
    shard_test_ctl_reset();
    object(db, INDEXED);
    char q[8192];
    insert_json(q, sizeof q, "");
    succeeds(db, q, "\"inserted\":50", "seed");
    shard_db_test_set_bulk_check_gate_hook(outlast, NULL);
#define SHORT "\"timeout_ms\":500,\"dir\":\"" DIR "\",\"object\":\"o\""
    const char *qs[] = {
        "{\"mode\":\"bulk-insert\"," SHORT ",\"records\":[{\"key\":\"n\",\"value\":{\"a\":6,\"s\":\"u\"}}]}",
        "{\"mode\":\"bulk-update\"," SHORT "," ALL ",\"value\":{\"a\":6,\"s\":\"u\"}}",
    };
    for (int i = 0; i < 2; i++) {
        char *r = req(db, qs[i]);
        ASSERT_TRUE(!strcmp(r, TIMED_OUT), "real deadline refused");
        free(r);
        expect(db, ROWS, 6, "u", 0, "real deadline wrote nothing");
    }
    shard_db_test_set_bulk_check_gate_hook(NULL, NULL);
}

static int run(void) {
    ShardDb *db = test_get_process_db();
    ASSERT_NOT_NULL(db, "process db");
    if (!db) return 1;
    t_writes(db);
    t_later_chunk(db);
    t_real_deadline(db);
    tu_pdb_drop_object(db, DIR, "o");
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-write-timeout", run)
