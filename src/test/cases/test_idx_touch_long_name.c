/* ENG-7 (docs/plans/2026-12-01-audit-engine-fixes.md Task 2): a composite
 * index whose name exceeds 127 bytes must be synced under its REAL name.
 * On the unfixed tree IdxTouch.field is char[128] and idx_touch_record
 * snprintf-truncates the 129-byte composite "aaaa…a+bbbb…b" (64+1+64) to
 * its first 127 bytes, so every deferred bulk flush fsyncs (and thereby
 * creates) indexes/<first-127-bytes>/NNN.idx while the real shard's
 * pages stay dirty in mmap until an unrelated sync.
 *
 * Red on base: (1) the stray truncated-prefix directory exists under
 * indexes/ after a bulk-insert + bulk-update + bulk-delete; (2) the real
 * indexes/<composite>/NNN.idx paths are absent from the daemon's
 * index-sync path log. Green: no stray directory and every expected
 * real shard path appears in the log.
 * Assertion (3), a composite lookup returning the rows, is a
 * sanity check that stays green on both trees (ENG-7 is a durability
 * gap, not a visibility gap).
 *
 * Daemon-based (test-server + control channel). The path log is exposed
 * through TEST_HOOK_GET_GLOBALS selectors: the reply carries one uint64,
 * so exact path identity is asserted by XXH64 over the full path bytes
 * (computed here over the same bytes the daemon logs).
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
#include <sys/stat.h>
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

#define OBJ "longidx"
#define NK 8

/* Two 64-byte field names (valid_field_name caps at 127) whose composite
   "a64+b64" is 129 bytes — past IdxTouch.field's base width of 128. */
#define A64 "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
#define B64 "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

/* Is `needle`'s XXH64 present among the log's retained entries? */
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

static int test_idx_touch_long_name(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    char req[8192];
    int failed = 0;

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;

    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
             "\"splits\":8,\"max_key\":16,"
             "\"fields\":[\"%s:varchar:8\",\"%s:varchar:8\",\"s:varchar:8\"],"
             "\"indexes\":[\"%s+%s\",\"s\"]}",
             OBJ, A64, B64, A64, B64);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"created\"", "object with 129-byte composite created");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    size_t off = (size_t)snprintf(req, sizeof(req),
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"records\":[");
    for (int i = 0; i < NK; i++)
        off = req_appendf(req, sizeof(req), off,
                 "%s{\"key\":\"K%d\",\"value\":{\"%s\":\"av%d\","
                 "\"%s\":\"bv%d\",\"s\":\"sv%d\"}}",
                 i ? "," : "", i, A64, i, B64, i, i);
    snprintf(req + off, sizeof(req) - off, "]}");
    test_env_ctl_reset_pathlog(&env);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":8", "bulk-insert acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    off = (size_t)snprintf(req, sizeof(req),
        "{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"records\":[");
    for (int i = 0; i < NK; i++)
        off = req_appendf(req, sizeof(req), off,
                 "%s{\"key\":\"K%d\",\"value\":{\"%s\":\"au%d\",\"s\":\"su%d\"}}",
                 i ? "," : "", i, A64, i, i);
    snprintf(req + off, sizeof(req) - off, "]}");
    test_env_ctl_reset_pathlog(&env);
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"updated\":8", "bulk-update acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    test_env_ctl_reset_pathlog(&env);
    tc_request(tc,
        "{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"keys\":[\"K0\",\"K1\",\"K2\",\"K3\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"deleted\":4", "bulk-delete acked");
    if (resp && strstr(resp, "\"error\"")) failed = 1;
    free(resp); resp = NULL;

    /* (1) No stray directory named by the composite's first 127 bytes. */
    char stray[PATH_MAX];
    snprintf(stray, sizeof(stray), "%s/default/%s/indexes/%.*s",
             env.db_root, OBJ, 127, A64 "+" B64);
    ASSERT_TRUE(!tu_file_exists(stray),
                "no stray indexes/<first-127-bytes> directory exists");

    /* (2) Every real composite shard path the records hash to was in the
     * sync set. splits=8 -> index_splits_for(8)=2 idx shards. */
    char comp_path[512];
    int saw_any = 0;
    for (int i = 0; i < NK; i++) {
        char key[24];
        snprintf(key, sizeof(key), "K%d", i);
        uint8_t h[16];
        compute_hash_raw(key, strlen(key), h);
        int shard = idx_shard_for_hash(h, 8);
        snprintf(comp_path, sizeof(comp_path),
                 "%s/default/%s/indexes/" A64 "+" B64 "/%03x.idx",
                 env.db_root, OBJ, (unsigned)shard);
        int has = pathlog_contains(&env, comp_path);
        ASSERT_EQ_INT(has, 1, "real composite .idx path is in the sync set");
        if (has != 1) failed = 1;
        saw_any = 1;
    }
    ASSERT_EQ_INT(saw_any, 1, "composite expectations computed");

    /* Sanity: the plain single-field index synced under its real name. */
    int s_any = 0;
    for (int i = 0; i < NK; i++) {
        char key[24];
        snprintf(key, sizeof(key), "K%d", i);
        uint8_t h[16];
        compute_hash_raw(key, strlen(key), h);
        int shard = idx_shard_for_hash(h, 8);
        snprintf(comp_path, sizeof(comp_path),
                 "%s/default/%s/indexes/s/%03x.idx",
                 env.db_root, OBJ, (unsigned)shard);
        if (pathlog_contains(&env, comp_path) == 1) s_any = 1;
    }
    ASSERT_EQ_INT(s_any, 1, "single-field index paths appear in the sync set");

    /* (3) A lookup through the composite returns the surviving rows
     * (both eq leaves -> PRIMARY_INTERSECT drives the composite). */
    snprintf(req, sizeof(req),
             "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"criteria\":{\"and\":[{\"field\":\"" A64 "\",\"op\":\"eq\","
             "\"value\":\"au4\"},{\"field\":\"" B64 "\",\"op\":\"eq\","
             "\"value\":\"bv4\"}]}}");
    tc_request(tc, req, &resp);
    ASSERT_CONTAINS(resp, "\"key\":\"K4\"", "composite lookup returns the row");
    free(resp); resp = NULL;

    tc_close(tc);
    test_env_stop(&env);
    return (failed || t_ctx->failed > 0) ? 1 : 0;
}

TEST_REGISTER("test-idx-touch-long-name", test_idx_touch_long_name)
