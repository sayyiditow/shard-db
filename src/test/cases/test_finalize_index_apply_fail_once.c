/* ENG-2 (docs/plans/2026-12-01-audit-engine-fixes.md Task 4): a finalize
 * retry must never re-enter the index apply hook after the first try
 * consumed its staged state. On the unfixed tree the coordinator's
 * immediate in-place retry re-runs the hook; the btree/trigram primitives
 * are idempotent, but the bitmap part is NOT re-runnable:
 * bitmap_prepare_window_apply zeroes the window's entries, so the retry
 * records no bitmap touches, the bitmap file is never fsynced, and the
 * marker is cleared anyway — the request reports SUCCESS while its bitmap
 * durability is lost (only a power loss exposes the missing bits; the
 * request-level outcome is the observable discriminator here).
 *
 * Red on base: the faulted request PROCEEDS to success — the bulk variant
 * answers "inserted":8, the single-record variant answers the plain
 * inserted ack — instead of the pending outcome the plan mandates.
 * Green: both variants report {"error":"durability outcome pending; ..."};
 * a follow-up write on the same kf shard runs the marker gate whose
 * replay re-derives the index work from the marker (including bitmap)
 * and syncs it; afterwards plain count == per-index counts for every
 * indexed field, every key reads back, no markers remain, and the state
 * survives a restart without the knob.
 *
 * Two variants:
 *   test-finalize-index-apply-fail-once  — deferred bulk-insert (one
 *               window of eight same-shard records) via
 *               APPLY_WINDOW_TEST_FAIL_NEXT=1.
 *   test-finalize-insert-apply-fail-once — single-record insert via
 *               INS_APPLY_COMMIT_TEST_FAIL_NEXT=1.
 *
 * Daemon-based (test_env_start_at + db.env knob, following
 * test_deferred_window_faults.c). No fixed ports/paths.
 */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"

#include <dirent.h>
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

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define OBJ "idxaf"
#define NSPLITS 8
#define NK 8

/* Same-kf-shard keys "<prefix><n>": every key routes to the first one's
   shard, so one follow-up write replays every retained marker of the
   faulted request. */
static int faf_same_shard_keys(const char *prefix, char (*out)[24], int want) {
    int target = -1, found = 0;
    for (int i = 0; found < want && i < 2000000; i++) {
        char k[24];
        snprintf(k, sizeof(k), "%s%d", prefix, i);
        uint8_t h[16];
        compute_hash_raw(k, strlen(k), h);
        int s = compute_record_shard(h, NSPLITS);
        if (target < 0) target = s;
        if (s == target) memcpy(out[found++], k, sizeof(k));
    }
    return found;
}

static void faf_write_env(const char *base, const char *db_root, int port,
                          const char *extra) {
    char path[400];
    snprintf(path, sizeof(path), "%s/db.env", base);
    FILE *f = fopen(path, "w");
    if (!f) return;
    fprintf(f, "export DB_ROOT=\"%s\"\nexport PORT=%d\nexport TIMEOUT=0\n"
               "export LOG_DIR=\"%s/logs\"\nexport LOG_LEVEL=2\n",
            db_root, port, base);
    if (extra && extra[0]) fprintf(f, "%s", extra);
    fclose(f);
}

static long faf_count_crit(TestClient *tc, const char *criteria) {
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"criteria\":%s}", criteria);
    tc_request(tc, req, &resp);
    long v = resp ? atol(resp) : -1;
    free(resp);
    return v;
}

/* Plain count must equal every per-index count decomposition. */
static void faf_assert_counts(TestClient *tc, long plain, int flags_true,
                              int flags_false, const char *tag) {
    char msg[160];
    long c_true = faf_count_crit(tc, "{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"true\"}");
    snprintf(msg, sizeof(msg), "%s: count(flag=true) == %d (%ld)", tag,
             flags_true, c_true);
    ASSERT_EQ_INT((int)c_true, flags_true, msg);
    long c_false = faf_count_crit(tc, "{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"false\"}");
    snprintf(msg, sizeof(msg), "%s: count(flag=false) == %d (%ld)", tag,
             flags_false, c_false);
    ASSERT_EQ_INT((int)c_false, flags_false, msg);
    snprintf(msg, sizeof(msg), "%s: bitmap eq counts sum to the plain count "
             "(%ld + %ld vs %ld)", tag, c_true, c_false, plain);
    ASSERT_EQ_INT((int)(c_true + c_false), (int)plain, msg);
    long c_v = faf_count_crit(tc, "{\"field\":\"v\",\"op\":\"eq\",\"value\":\"v3\"}");
    snprintf(msg, sizeof(msg), "%s: count(v=v3) == 1 (%ld)", tag, c_v);
    ASSERT_EQ_INT((int)c_v, 1, msg);
    long c_vlast = faf_count_crit(tc, "{\"field\":\"v\",\"op\":\"eq\",\"value\":\"vlast\"}");
    snprintf(msg, sizeof(msg), "%s: count(v=vlast) == 1 (%ld)", tag, c_vlast);
    ASSERT_EQ_INT((int)c_vlast, 1, msg);
}

static int faf_marker_count(const char *db_root) {
    char kdir[700];
    snprintf(kdir, sizeof(kdir), "%s/default/" OBJ "/data/kf", db_root);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) n++;
    }
    closedir(d);
    return n;
}

/* ── variant 1: deferred bulk-insert, one faulted window ─────────────── */

static int test_finalize_index_apply_fail_once(void) {
    char tmpl[512];
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    snprintf(tmpl, sizeof(tmpl), "%s/shard-db-fiaf-XXXXXX",
             tmpdir && tmpdir[0] ? tmpdir : "/tmp");
    char *base = mkdtemp(tmpl);
    if (!base) return 1;
    char db_root[600];
    snprintf(db_root, sizeof(db_root), "%s/data", base);
    mkdir(db_root, 0755);
    int port = test_pick_port();
    faf_write_env(base, db_root, port, "export APPLY_WINDOW_TEST_FAIL_NEXT=1\n");
    TestEnv env = {0};
    if (test_env_start_at(&env, db_root, port) != 0) {
        tu_run_cmd("rm -rf %s", base);
        return 1;
    }
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); tu_run_cmd("rm -rf %s", base); return 1; }
    char msg[200];
    char *resp = NULL;
    char req[4096];

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"splits\":8,\"max_key\":24,\"fields\":[\"v:varchar:16\",\"flag:bool\"],"
        "\"indexes\":[\"v\",\"flag\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"created\"", "object with btree+bitmap created");
    if (resp && strstr(resp, "\"error\"")) goto out_fail;
    free(resp); resp = NULL;

    char keys[NK + 1][24];
    ASSERT_EQ_INT(faf_same_shard_keys("f", keys, NK + 1), NK + 1,
                  "same-shard keys");

    size_t off = (size_t)snprintf(req, sizeof(req),
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"records\":[");
    for (int i = 0; i < NK; i++)
        off = req_appendf(req, sizeof(req), off,
                 "%s{\"key\":\"%s\",\"value\":{\"v\":\"v%d\","
                 "\"flag\":\"%s\"}}",
                 i ? "," : "", keys[i], i, (i % 2) ? "true" : "false");
    snprintf(req + off, sizeof(req) - off, "]}");
    tc_request(tc, req, &resp);
    ASSERT_NOT_NULL(resp, "faulted bulk request replied");
    TAP_DIAG("# bulk reply: %.160s\n", resp ? resp : "(null)");
    /* The fault must really have fired: the window's outcome is pending,
       not the success base reports after re-entering the consumed hook. */
    snprintf(msg, sizeof(msg), "faulted request reports pending (%.120s)",
             resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "durability outcome pending"), msg);
    free(resp); resp = NULL;

    /* A later write on the same kf shard runs the marker gate; its replay
       re-derives the index work (including bitmap) from the marker. */
    resp = malloc(256);
    ASSERT_NOT_NULL(resp, "alloc follow-up reply");
    snprintf(resp, 256,
             "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"records\":[{\"key\":\"%s\",\"value\":{\"v\":\"vlast\","
             "\"flag\":\"true\"}}]}", keys[NK]);
    tc_request(tc, resp, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":1", "follow-up write acked (gate replay ran)");
    free(resp); resp = NULL;

    long plain = -1;
    {
        char creq[256];
        snprintf(creq, sizeof(creq),
                 "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
        tc_request(tc, creq, &resp);
        plain = resp ? atol(resp) : -1;
        free(resp); resp = NULL;
        snprintf(msg, sizeof(msg), "plain count == %d (%ld)", NK + 1, plain);
        ASSERT_EQ_INT((int)plain, NK + 1, msg);
    }
    faf_assert_counts(tc, plain, 5, 4, "after gate replay");

    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"key\":\"%s\"}", keys[3]);
    tc_request(tc, req, &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"v\":\"v3\""),
                "a faulted-window record reads back");
    free(resp); resp = NULL;

    ASSERT_EQ_INT(faf_marker_count(db_root), 0, "no markers retained after replay");

    /* Restart without the knob: the converged state must be stable. */
    tc_close(tc); tc = NULL;
    test_env_stop_keep(&env);
    faf_write_env(base, db_root, port, NULL);
    if (test_env_start_at(&env, db_root, port) != 0) {
        ASSERT_TRUE(0, "restart");
        test_env_stop(&env);
        tu_run_cmd("rm -rf %s", base);
        return 1;
    }
    TestClientCfg c2 = { .port = port, .io_timeout_ms = 120000 };
    tc = tc_connect(&c2);
    ASSERT_NOT_NULL(tc, "reconnect");
    if (tc) {
        char creq[256];
        snprintf(creq, sizeof(creq),
                 "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
        tc_request(tc, creq, &resp);
        long plain2 = resp ? atol(resp) : -1;
        free(resp); resp = NULL;
        ASSERT_EQ_INT((int)plain2, NK + 1, "plain count after restart");
        faf_assert_counts(tc, plain2, 5, 4, "after restart");
        tc_close(tc);
    }
    test_env_stop(&env);
    tu_run_cmd("rm -rf %s", base);
    return t_ctx->failed > 0 ? 1 : 0;

out_fail:
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    tu_run_cmd("rm -rf %s", base);
    return 1;
}
TEST_REGISTER("test-finalize-index-apply-fail-once",
              test_finalize_index_apply_fail_once)

/* ── variant 2: single-record insert ─────────────────────────────────── */

static int test_finalize_insert_apply_fail_once(void) {
    char tmpl[512];
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    snprintf(tmpl, sizeof(tmpl), "%s/shard-db-fiaf-ins-XXXXXX",
             tmpdir && tmpdir[0] ? tmpdir : "/tmp");
    char *base = mkdtemp(tmpl);
    if (!base) return 1;
    char db_root[600];
    snprintf(db_root, sizeof(db_root), "%s/data", base);
    mkdir(db_root, 0755);
    int port = test_pick_port();
    faf_write_env(base, db_root, port,
                  "export INS_APPLY_COMMIT_TEST_FAIL_NEXT=1\n");
    TestEnv env = {0};
    if (test_env_start_at(&env, db_root, port) != 0) {
        tu_run_cmd("rm -rf %s", base);
        return 1;
    }
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); tu_run_cmd("rm -rf %s", base); return 1; }
    char msg[200];
    char *resp = NULL;
    char req[512];

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"" OBJ "\","
        "\"splits\":8,\"max_key\":24,\"fields\":[\"v:varchar:16\",\"flag:bool\"],"
        "\"indexes\":[\"v\",\"flag\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"created\"", "object with btree+bitmap created");
    if (resp && strstr(resp, "\"error\"")) goto out_fail;
    free(resp); resp = NULL;

    char keys[2][24];
    ASSERT_EQ_INT(faf_same_shard_keys("s", keys, 2), 2, "same-shard keys");

    /* The faulted insert: its apply_commit consumed the staged state and
       then reported failure; the in-place replay must NOT re-enter it. */
    snprintf(req, sizeof(req),
             "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"key\":\"%s\",\"value\":{\"v\":\"v0\",\"flag\":\"true\"}}",
             keys[0]);
    tc_request(tc, req, &resp);
    ASSERT_NOT_NULL(resp, "faulted insert replied");
    TAP_DIAG("# insert reply: %.160s\n", resp ? resp : "(null)");
    snprintf(msg, sizeof(msg), "faulted insert reports pending (%.120s)",
             resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "durability outcome pending"), msg);
    free(resp); resp = NULL;

    /* Follow-up insert on the same kf shard: the marker gate replays and
       converges the retained window before this record plans. */
    snprintf(req, sizeof(req),
             "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"key\":\"%s\",\"value\":{\"v\":\"vlast\",\"flag\":\"false\"}}",
             keys[1]);
    tc_request(tc, req, &resp);
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "follow-up insert acked");
    free(resp); resp = NULL;

    char creq[256];
    snprintf(creq, sizeof(creq),
             "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
    tc_request(tc, creq, &resp);
    long plain = resp ? atol(resp) : -1;
    free(resp); resp = NULL;
    ASSERT_EQ_INT((int)plain, 2, "plain count == 2 after gate replay");
    /* The replay re-derived both records' index work: bitmap true==1,
       false==1; btree lookups hit. */
    long c_true = faf_count_crit(tc, "{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"true\"}");
    ASSERT_EQ_INT((int)c_true, 1, "count(flag=true) == 1 after replay");
    long c_false = faf_count_crit(tc, "{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"false\"}");
    ASSERT_EQ_INT((int)c_false, 1, "count(flag=false) == 1 after replay");
    long c_v = faf_count_crit(tc, "{\"field\":\"v\",\"op\":\"eq\",\"value\":\"v0\"}");
    ASSERT_EQ_INT((int)c_v, 1, "count(v=v0) == 1 after replay");

    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"" OBJ "\","
             "\"key\":\"%s\"}", keys[0]);
    tc_request(tc, req, &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"v\":\"v0\""),
                "faulted record reads back after replay");
    free(resp); resp = NULL;

    ASSERT_EQ_INT(faf_marker_count(db_root), 0, "no markers retained after replay");

    /* Restart without the knob: state stable. */
    tc_close(tc); tc = NULL;
    test_env_stop_keep(&env);
    faf_write_env(base, db_root, port, NULL);
    if (test_env_start_at(&env, db_root, port) != 0) {
        ASSERT_TRUE(0, "restart");
        test_env_stop(&env);
        tu_run_cmd("rm -rf %s", base);
        return 1;
    }
    TestClientCfg c2 = { .port = port, .io_timeout_ms = 120000 };
    tc = tc_connect(&c2);
    ASSERT_NOT_NULL(tc, "reconnect");
    if (tc) {
        snprintf(creq, sizeof(creq),
                 "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"" OBJ "\"}");
        tc_request(tc, creq, &resp);
        long plain2 = resp ? atol(resp) : -1;
        free(resp); resp = NULL;
        ASSERT_EQ_INT((int)plain2, 2, "plain count after restart");
        long c_true2 = faf_count_crit(tc, "{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"true\"}");
        ASSERT_EQ_INT((int)c_true2, 1, "count(flag=true) after restart");
        tc_close(tc);
    }
    test_env_stop(&env);
    tu_run_cmd("rm -rf %s", base);
    return t_ctx->failed > 0 ? 1 : 0;

out_fail:
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    tu_run_cmd("rm -rf %s", base);
    return 1;
}
TEST_REGISTER("test-finalize-insert-apply-fail-once",
              test_finalize_insert_apply_fail_once)
