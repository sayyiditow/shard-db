/* ENG-16 (docs/plans/2026-12-01-audit-engine-fixes.md Task 2): a field
 * may carry several index types at once (btree + trigram on a varchar,
 * btree + bitmap on a bool). idx_touch_cmp on the unfixed tree compares
 * (field, idx_shard) but not type, so the window dedupe and the chain
 * barrier's merged dedupe collapse the two touches into one — the other
 * file is never fsynced before the marker clear (pre-existing on main).
 *
 * Red on base: the sync set after a deferred bulk-insert (+ bulk-update)
 * contains the .idx path but NOT the .tg (or .bm) path of the same
 * field/shard. Green: both appear.
 *
 * The bitmap/btree variant needs kf shard == idx shard == 0 so the two
 * touches share (field, shard) and can collapse (splits=8 ->
 * index_splits_for(8)=2): keys are probed so hash16 routes to data shard
 * 0 (kf shard 0) AND idx_shard_for_hash == 0. Unpinned keys would make
 * this variant green on base (the touches never collide).
 *
 * Daemon-based (test-server + control channel); path identity asserted
 * by XXH64 over the exact path bytes (see test-idx-touch-long-name).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <stdio.h>

/* Bounded append: never lets the offset pass the buffer (CodeQL
   cpp/overflowing-snprintf: a size derived from snprintf's return value). */
static size_t req_appendf(char *buf, size_t cap, size_t off, const char *fmt, ...) {
    if (off >= cap) return cap ? cap - 1 : 0;
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + off, cap - off, fmt, ap);
    va_end(ap);
    if (n < 0) return off;
    size_t end = off + (size_t)n;
    return end >= cap ? cap - 1 : end;
}

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

static int pathlog_contains(TestEnv *env, const char *needle) {
    int n = test_env_ctl_get_pathlog_count(env);
    if (n < 0) return -1;
    unsigned long long want = XXH64(needle, strlen(needle), 0);
    for (int i = 0; i < n; i++) {
        unsigned long long h = 0;
        if (test_env_ctl_get_pathlog_hash(env, i, &h) != 0) return -1;
        if (h == want) return 1;
    }
    return 0;
}

/* varchar field with BOTH a btree and a trigram index. */
static int trigram_case(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    char req[2048];
    int failed = 0;

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"tcx\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:8\"],"
        "\"indexes\":[\"v\",\"v:trigram\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"created\"", "btree+trigram object created");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    size_t off = (size_t)snprintf(req, sizeof(req),
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"tcx\","
        "\"records\":[");
    for (int i = 0; i < 8; i++)
        off = req_appendf(req, sizeof(req), off,
                 "%s{\"key\":\"T%d\",\"value\":{\"v\":\"word%d\"}}",
                 i ? "," : "", i, i);
    snprintf(req + off, sizeof(req) - off, "]}");
    test_env_ctl_reset_pathlog(&env);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":8", "bulk-insert acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    /* Both files of the same (field, idx shard) must be in the sync set:
     * collect the paths the records hash to and require, for at least
     * one shard, BOTH the .idx and the .tg entry. */
    int both = 0, failed_path = 0;
    for (int i = 0; i < 8; i++) {
        char key[24];
        snprintf(key, sizeof(key), "T%d", i);
        uint8_t h[16];
        compute_hash_raw(key, strlen(key), h);
        int shard = idx_shard_for_hash(h, 8);
        char p[512];
        snprintf(p, sizeof(p), "%s/default/tcx/indexes/v/%03x.idx",
                 env.db_root, (unsigned)shard);
        int has_idx = pathlog_contains(&env, p);
        snprintf(p, sizeof(p), "%s/default/tcx/indexes/v/%03x.tg",
                 env.db_root, (unsigned)shard);
        int has_tg = pathlog_contains(&env, p);
        if (has_idx < 0 || has_tg < 0) failed_path = 1;
        if (has_idx == 1 && has_tg == 1) both = 1;
    }
    ASSERT_EQ_INT(failed_path, 0, "path log readable");
    ASSERT_EQ_INT(both, 1, "same field synced BOTH its .idx and its .tg shard");

    test_env_ctl_reset_pathlog(&env);
    tc_request(tc,
        "{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"tcx\","
        "\"records\":[{\"key\":\"T0\",\"value\":{\"v\":\"words0\"}},"
        "{\"key\":\"T1\",\"value\":{\"v\":\"words1\"}}]}", &resp);
    ASSERT_CONTAINS(resp, "\"updated\":2", "bulk-update acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;
    both = 0;
    for (int i = 0; i < 2; i++) {
        char key[24];
        snprintf(key, sizeof(key), "T%d", i);
        uint8_t h[16];
        compute_hash_raw(key, strlen(key), h);
        int shard = idx_shard_for_hash(h, 8);
        char p[512];
        snprintf(p, sizeof(p), "%s/default/tcx/indexes/v/%03x.idx",
                 env.db_root, (unsigned)shard);
        int has_idx = pathlog_contains(&env, p);
        snprintf(p, sizeof(p), "%s/default/tcx/indexes/v/%03x.tg",
                 env.db_root, (unsigned)shard);
        int has_tg = pathlog_contains(&env, p);
        if (has_idx == 1 && has_tg == 1) both = 1;
    }
    ASSERT_EQ_INT(both, 1, "update syncs BOTH index files of the field");

    tc_close(tc);
    test_env_stop(&env);
    return (failed || t_ctx->failed > 0) ? 1 : 0;
}

/* bool field with BOTH an explicit btree and a bitmap index, records
 * pinned to kf shard 0 with idx shard 0 (the collapse precondition). */
static int bitmap_case(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    char req[2048];
    int failed = 0;

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"tcb\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"flag:bool\"],"
        "\"indexes\":[\"flag:bitmap\",\"flag:btree\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"created\"", "bitmap+btree object created");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    /* Keys pinned to kf shard 0 AND idx shard 0 (splits=8: data shards
     * 0-3 map to idx 0). */
    char keys[4][24];
    int found = 0;
    for (int i = 0; found < 4 && i < 2000000; i++) {
        snprintf(keys[found], sizeof(keys[0]), "P%d", i);
        uint8_t h[16];
        compute_hash_raw(keys[found], strlen(keys[found]), h);
        int kf_shard = compute_record_shard(h, 8);
        int i_shard = idx_shard_for_hash(h, 8);
        if (kf_shard == 0 && i_shard == 0) found++;
    }
    ASSERT_EQ_INT(found, 4, "pinned keys probed");

    size_t off = (size_t)snprintf(req, sizeof(req),
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"tcb\","
        "\"records\":[");
    for (int i = 0; i < 4; i++)
        off = req_appendf(req, sizeof(req), off,
                 "%s{\"key\":\"%s\",\"value\":{\"flag\":%s}}",
                 i ? "," : "", keys[i], i % 2 ? "false" : "true");
    snprintf(req + off, sizeof(req) - off, "]}");
    test_env_ctl_reset_pathlog(&env);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":4", "bulk-insert acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    /* Same (field, shard 0): BOTH the .bm and the .idx path must be in
     * the sync set. */
    char p[512];
    snprintf(p, sizeof(p), "%s/default/tcb/indexes/flag/000.bm", env.db_root);
    int has_bm = pathlog_contains(&env, p);
    snprintf(p, sizeof(p), "%s/default/tcb/indexes/flag/000.idx", env.db_root);
    int has_idx = pathlog_contains(&env, p);
    ASSERT_EQ_INT(has_bm, 1, "bitmap shard path is in the sync set");
    ASSERT_EQ_INT(has_idx, 1, "btree shard path is in the sync set");
    if (has_bm != 1 || has_idx != 1) failed = 1;

    test_env_ctl_reset_pathlog(&env);
    char ureq[512];
    snprintf(ureq, sizeof(ureq),
        "{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"tcb\","
        "\"records\":[{\"key\":\"%s\",\"value\":{\"flag\":false}}]}", keys[0]);
    tc_request(tc, ureq, &resp);
    ASSERT_CONTAINS(resp, "\"updated\":1", "bulk-update acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;
    snprintf(p, sizeof(p), "%s/default/tcb/indexes/flag/000.bm", env.db_root);
    has_bm = pathlog_contains(&env, p);
    snprintf(p, sizeof(p), "%s/default/tcb/indexes/flag/000.idx", env.db_root);
    has_idx = pathlog_contains(&env, p);
    ASSERT_EQ_INT(has_bm, 1, "update syncs the bitmap shard");
    ASSERT_EQ_INT(has_idx, 1, "update syncs the btree shard");
    if (has_bm != 1 || has_idx != 1) failed = 1;

    tc_close(tc);
    test_env_stop(&env);
    return (failed || t_ctx->failed > 0) ? 1 : 0;
}

static int test_idx_touch_type_collapse(void) {
    return trigram_case();
}

static int test_idx_touch_type_collapse_bitmap(void) {
    return bitmap_case();
}

TEST_REGISTER("test-idx-touch-type-collapse", test_idx_touch_type_collapse)
TEST_REGISTER("test-idx-touch-type-collapse-bitmap", test_idx_touch_type_collapse_bitmap)
