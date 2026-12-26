/* src/test/cases/test_index_fanout_reindex.c
 * Regression for the 2026-12-26 index fan-out curve: an object built at
 * splits 64 under the OLD curve has 8 idx shard files per indexed field
 * (000..007). After upgrading, index_splits_for(64) == 4, so the four
 * higher-numbered files are stale and unreferenced. A full `reindex`
 * must rewrite the index at the new count AND remove the obsolete
 * 004..007 files (reindex_cleanup_obsolete); reads must be exact before
 * and after.
 *
 * RED on a build where index_splits_for(64) is still 8: the planted
 * 004..007 files stay live (the count is 8), so the "removed" asserts
 * fail.
 *
 * Daemon test on a free port and tmpdir (test_env_start harness).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "../db/types.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#define OBJ "fan_ix"
#define NREC 500

static int idx_shard_exists(TestEnv *env, const char *field, int s) {
    char path[512];
    size_t len = 0;
    if (tu_appendf(path, sizeof(path), &len,
                   "%s/default/" OBJ "/indexes/%s/%03d.idx",
                   env->db_root, field, s) != 0)
        return -1;
    struct stat st;
    return stat(path, &st) == 0;
}

/* Copy src_shard's file to dst_shard (simulates the old 8-file layout). */
static void copy_idx_shard(TestEnv *env, const char *field,
                           int src_shard, int dst_shard) {
    char src[512], dst[512];
    size_t len = 0;
    ASSERT_EQ_INT(tu_appendf(src, sizeof(src), &len,
                             "%s/default/" OBJ "/indexes/%s/%03d.idx",
                             env->db_root, field, src_shard), 0, "src path build");
    len = 0;
    ASSERT_EQ_INT(tu_appendf(dst, sizeof(dst), &len,
                             "%s/default/" OBJ "/indexes/%s/%03d.idx",
                             env->db_root, field, dst_shard), 0, "dst path build");
    FILE *in = fopen(src, "rb");
    ASSERT_NOT_NULL(in, "open source idx shard for copy");
    if (!in) return;
    FILE *out = fopen(dst, "wb");
    ASSERT_NOT_NULL(out, "open destination idx shard for copy");
    if (!out) { fclose(in); return; }
    char buf[4096];
    size_t n;
    while ((n = fread(buf, 1, sizeof(buf), in)) > 0)
        ASSERT_EQ_INT((int)fwrite(buf, 1, n, out), (int)n, "copy idx shard bytes");
    ASSERT_EQ_INT(ferror(in), 0, "read source idx shard");
    fclose(in);
    ASSERT_EQ_INT(fclose(out), 0, "close destination idx shard");
}

static int is_error_resp(const char *resp) {
    return resp && strstr(resp, "\"error\"") != NULL;
}

static char *ask(TestClient *tc, const char *req) {
    char *resp = NULL;
    tc_request(tc, req, &resp);
    return resp;
}

/* count with one criteria leaf; returns the bare integer or -1 on error. */
static int count_crit(TestClient *tc, const char *crit) {
    char req[512];
    size_t len = 0;
    if (tu_appendf(req, sizeof(req), &len,
                   "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\","
                   "\"criteria\":%s}", crit) != 0)
        return -1;
    char *resp = ask(tc, req);
    ASSERT_TRUE(resp && !is_error_resp(resp), "count answers without error");
    int v = resp ? atoi(resp) : -1;
    free(resp);
    return v;
}

static int test_index_fanout_reindex_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    free(ask(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));

    /* 1. create-object at splits 64 with one btree-indexed int field. */
    resp = ask(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"splits\":64,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"tag:varchar:16\"],\"indexes\":[\"n\"]}");
    ASSERT_CONTAINS(resp, "\"created\"", "fan_ix created at splits 64");
    free(resp); resp = NULL;

    /* Bulk-insert 500 records with known field values: n = i, tag fixed. */
    {
        size_t cap = (size_t)NREC * 64 + 64;
        char *body = malloc(cap);
        ASSERT_NOT_NULL(body, "alloc bulk body");
        if (!body) return 1;
        size_t off = 0;
        ASSERT_EQ_INT(tu_appendf(body, cap, &off, "["), 0, "bulk body open");
        for (int i = 0; i < NREC; i++)
            ASSERT_EQ_INT(tu_appendf(body, cap, &off,
                       "%s{\"key\":\"k%04d\",\"value\":{\"n\":%d,\"tag\":\"t\"}}",
                       i > 0 ? "," : "", i, i), 0, "bulk body record");
        ASSERT_EQ_INT(tu_appendf(body, cap, &off, "]"), 0, "bulk body close");
        char *req = malloc(off + 160);
        ASSERT_NOT_NULL(req, "alloc bulk request");
        if (!req) { free(body); return 1; }
        size_t rlen = 0;
        ASSERT_EQ_INT(tu_appendf(req, off + 160, &rlen,
                   "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
                   "\"object\":\"" OBJ "\",\"records\":%s}", body), 0,
                   "bulk request build");
        resp = ask(tc, req);
        ASSERT_TRUE(resp && !is_error_resp(resp), "bulk insert 500 records");
        free(resp); free(req); free(body);
    }
    resp = ask(tc,
        "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
    ASSERT_EQ_INT(resp ? atoi(resp) : -1, NREC, "500 records live");
    free(resp); resp = NULL;

    /* Precondition: at least shard 000 exists (all of 000..003 must exist
       once 500 records are routed, but pin the copy source explicitly). */
    ASSERT_TRUE(idx_shard_exists(&env, "n", 0), "000.idx exists before copy");

    /* 2. Plant stale old-curve shards 004..007 next to the live 000..003
       (index_splits_for(64) == 4 under the new curve). */
    for (int s = 4; s < 8; s++) copy_idx_shard(&env, "n", 0, s);

    /* 3. Full reindex of the object. */
    resp = ask(tc,
        "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
    ASSERT_TRUE(resp && !is_error_resp(resp), "reindex succeeds");
    free(resp); resp = NULL;

    ASSERT_EQ_INT(index_splits_for(64), 4, "precondition: new curve idx count is 4");
    for (int s = 0; s < 4; s++) {
        char msg[64];
        size_t len = 0;
        ASSERT_EQ_INT(tu_appendf(msg, sizeof(msg), &len,
                                 "%03d.idx exists after reindex", s), 0,
                      "assert message build");
        ASSERT_TRUE(idx_shard_exists(&env, "n", s), msg);
    }
    for (int s = 4; s < 8; s++) {
        char msg[64];
        size_t len = 0;
        ASSERT_EQ_INT(tu_appendf(msg, sizeof(msg), &len,
                                 "stale %03d.idx removed by reindex", s), 0,
                      "assert message build");
        ASSERT_TRUE(!idx_shard_exists(&env, "n", s), msg);
    }

    /* 4. Exact reads on the indexed field: equality, range, in. */
    ASSERT_EQ_INT(count_crit(tc,
        "[{\"field\":\"n\",\"op\":\"eq\",\"value\":7}]"), 1, "count eq n=7");
    ASSERT_EQ_INT(count_crit(tc,
        "[{\"field\":\"n\",\"op\":\"gte\",\"value\":400}]"), 100,
        "count range n>=400");
    ASSERT_EQ_INT(count_crit(tc,
        "[{\"field\":\"n\",\"op\":\"between\",\"value\":100,\"value2\":199}]"),
        100, "count between 100..199");
    ASSERT_EQ_INT(count_crit(tc,
        "[{\"field\":\"n\",\"op\":\"in\",\"value\":\"10,20,30\"}]"), 3,
        "count in (10,20,30)");
    {
        char *r = ask(tc,
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"" OBJ "\","
            "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":123}],"
            "\"limit\":10}");
        ASSERT_TRUE(r && !is_error_resp(r), "find eq answers");
        ASSERT_TRUE(r && strstr(r, "\"k0123\"") != NULL, "find eq returns k0123");
        free(r);
    }

    tc_close(tc);
    test_env_stop(&env);
    return 0;
}

TEST_REGISTER("test-index-fanout-reindex", test_index_fanout_reindex_run)
