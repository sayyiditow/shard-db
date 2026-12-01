/* src/test/cases/test_deferred_window_faults.c
 * The TCP bulk-insert (deferred request) path under durability faults:
 *
 *  AUD-QRY-11 (K counters on the deferred path; the in-place finalize retry
 *               is covered by the FINALIZE_TEST_FAIL_AFTER_KF seam below):
 *               a one-shot K-barrier fault leaves the window's marker retained;
 *               the gate replay that follows must book every insert exactly
 *               once (count == live == inserted, orphaned == 0), also after a
 *               restart.
 *  AUD-BULK-DEFER-CONT  a request whose array repeats a key across a window
 *               boundary (BULK_COMMIT_WINDOW=16), with a sticky K fault on the
 *               windows, must converge after disarm to last-wins values, an
 *               exact count and no duplicate keys, also after a restart.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include "shard_test_ctl.h"
#include "bappend.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

extern void compute_hash_raw(const char *key, size_t key_len, uint8_t hash_out[16]);

#define OBJ "dwf"
#define NSPLITS 8

/* Same-kf-shard keys "<prefix><n>": every key routes to the first one's shard. */
static int same_shard_keys(const char *prefix, char (*out)[24], int want) {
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

static long ask_long(TestClient *tc, const char *mode) {
    char req[256], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"%s\",\"dir\":\"default\",\"object\":\"" OBJ "\"}", mode);
    tc_request(tc, req, &resp);
    long v = resp ? atol(resp) : -1;
    free(resp);
    return v;
}

static int setup_object(TestClient *tc, int indexed) {
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, indexed
        ? "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"splits\":8,"
          "\"max_key\":24,\"fields\":[\"v:varchar:16\"],\"indexes\":[\"v\"]}"
        : "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"splits\":8,"
          "\"max_key\":24,\"fields\":[\"v:varchar:16\"]}", &resp);
    int ok = resp && strstr(resp, "\"created\"") != NULL;
    free(resp);
    return ok ? 0 : -1;
}

/* bulk-insert {key, value.v=<vals[i]>} for the given keys; returns the reply (caller frees). */
static char *bulk_insert(TestClient *tc, char (*keys)[24], const char **vals, int n) {
    size_t cap = (size_t)n * 96 + 256;
    char *req = malloc(cap);
    if (!req) return NULL;
    size_t off = tappendf(req, cap, 0,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"records\":[");
    for (int i = 0; i < n; i++)
        off = tappendf(req, cap, off, "%s{\"key\":\"%s\",\"value\":{\"v\":\"%s\"}}",
                       i ? "," : "", keys[i], vals[i]);
    tappendf(req, cap, off, "]}");
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(req);
    return resp;
}

static int restart(TestEnv *env, TestClient **tc) {
    tc_close(*tc);
    *tc = NULL;
    test_env_stop_keep(env);
    if (test_env_start_at(env, env->db_root, env->port) != 0) return -1;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    *tc = tc_connect(&cfg);
    return *tc ? 0 : -1;
}

static const char *VALS[64] = {
    "v0","v1","v2","v3","v4","v5","v6","v7","v8","v9","v10","v11","v12","v13","v14","v15",
    "v16","v17","v18","v19","v20","v21","v22","v23","v24","v25","v26","v27","v28","v29","v30","v31",
};

#define NK 8

static int one_shot_fault_booked_once(int phase, int indexed, const char *tag) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    ASSERT_EQ_INT(setup_object(tc, indexed), 0, "object created");

    char keys[NK + 1][24];
    ASSERT_EQ_INT(same_shard_keys("q", keys, NK + 1), NK + 1, "same-shard keys");
    char msg[200];

    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, phase, 1, 0), 0, "arm one-shot fault");
    char *resp = bulk_insert(tc, keys, VALS, NK);
    ASSERT_NOT_NULL(resp, "faulted request replied");
    TAP_DIAG("# %s reply: %.160s\n", tag, resp ? resp : "(null)");
    snprintf(msg, sizeof(msg), "%s: reply (%.100s)", tag, resp ? resp : "(null)");
    /* The fault must really have fired: the window's outcome is pending. */
    ASSERT_TRUE(resp && strstr(resp, "durability outcome pending"), msg);
    free(resp);
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);

    /* A later write on the same kf shard runs the marker gate (replaying any
       retained marker) before it plans. */
    const char *one[1] = { "last" };
    resp = bulk_insert(tc, &keys[NK], one, 1);
    ASSERT_TRUE(resp && strstr(resp, "\"inserted\":1"), "follow-up write acked");
    free(resp);

    ASSERT_EQ_INT((int)ask_long(tc, "count"), NK + 1, "count equals the records inserted (booked once)");
    ASSERT_EQ_INT((int)ask_long(tc, "orphaned"), 0, "no tombstones booked");
    char req[256];
    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"key\":\"%s\"}", keys[3]);
    tc_request(tc, req, &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"v\":\"v3\""), "a faulted-window record reads back");
    free(resp); resp = NULL;

    ASSERT_EQ_INT(restart(&env, &tc), 0, "restart");
    if (tc) {
        ASSERT_EQ_INT((int)ask_long(tc, "count"), NK + 1, "count after restart");
        ASSERT_EQ_INT((int)ask_long(tc, "orphaned"), 0, "no tombstones after restart");
        tc_close(tc);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_deferred_k_fault_booked_once(void) {
    return one_shot_fault_booked_once(SHARD_TEST_PHASE_K, 0, "K barrier fault");
}
TEST_REGISTER("test-deferred-k-fault-booked-once", test_deferred_k_fault_booked_once)

/* AUD-BULK-DEFER-CONT. Two windows of one request must never name the same key
 * (the later plan cannot see the earlier window's effect). Request-level
 * dedupe rejects such a request whole, before any window plans; with a sticky
 * K fault armed nothing may be written or retained. A duplicate-free request
 * spanning two windows under the same fault then converges after disarm. */
#define NDUP 20
static int count_keys_present(TestClient *tc, char (*uniq)[24], int n, int *dups) {
    char *resp = NULL;
    int present = 0;
    *dups = 0;
    tc_request(tc, "{\"mode\":\"keys\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"limit\":1000}", &resp);
    for (int i = 0; resp && i < n; i++) {
        char needle[40];
        snprintf(needle, sizeof(needle), "\"%s\"", uniq[i]);
        const char *p = strstr(resp, needle);
        if (p) { present++; if (strstr(p + 1, needle)) (*dups)++; }
    }
    free(resp);
    return present;
}

static int test_deferred_dup_key_across_windows(void) {
    char *saved = getenv("BULK_COMMIT_WINDOW");
    char *saved_copy = saved ? strdup(saved) : NULL;
    setenv("BULK_COMMIT_WINDOW", "16", 1);
    TestEnv env = {0};
    int rc0 = test_env_start(&env);
    if (rc0 != 0) {
        if (saved_copy) { setenv("BULK_COMMIT_WINDOW", saved_copy, 1); free(saved_copy); }
        else unsetenv("BULK_COMMIT_WINDOW");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) goto done;
    ASSERT_EQ_INT(setup_object(tc, 0), 0, "object created");

    char uniq[NDUP + 1][24];
    ASSERT_EQ_INT(same_shard_keys("d", uniq, NDUP + 1), NDUP + 1, "same-shard keys");
    char keys[NDUP][24];
    const char *vals[NDUP];
    int dups;
    char msg[200];

    /* Phase 1: repeated key at positions 0 and 17 (different windows). */
    for (int i = 0; i < 19; i++) { memcpy(keys[i], uniq[i], 24); vals[i] = VALS[i]; }
    memcpy(keys[17], uniq[0], 24);
    vals[17] = "LAST";
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K fault");
    char *resp = bulk_insert(tc, keys, vals, 19);
    snprintf(msg, sizeof(msg), "repeated key rejected at request level (%.80s)", resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "duplicate key in records"), msg);
    free(resp);
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    ASSERT_EQ_INT((int)ask_long(tc, "count"), 0, "the rejected request wrote nothing");

    /* Phase 2: distinct keys over two windows, sticky K fault on the first window. */
    for (int i = 0; i < 19; i++) { memcpy(keys[i], uniq[i], 24); vals[i] = VALS[i]; }
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K fault again");
    resp = bulk_insert(tc, keys, vals, 19);
    ASSERT_NOT_NULL(resp, "faulted request replied");
    TAP_DIAG("# faulted two-window reply: %.200s\n", resp ? resp : "(null)");
    free(resp);
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    const char *tail[1] = { "tail" };
    resp = bulk_insert(tc, &uniq[19], tail, 1);       /* gate replay runs first */
    ASSERT_TRUE(resp && strstr(resp, "\"inserted\":1"), "follow-up write acked");
    free(resp);

    for (int pass = 0; pass < 2 && tc; pass++) {
        const char *w = pass ? "after restart" : "before restart";
        snprintf(msg, sizeof(msg), "exact count (%s)", w);
        ASSERT_EQ_INT((int)ask_long(tc, "count"), 20, msg);
        ASSERT_EQ_INT((int)ask_long(tc, "orphaned"), 0, "no stray tombstones");
        int nk = count_keys_present(tc, uniq, 20, &dups);
        snprintf(msg, sizeof(msg), "all keys present once (%s: %d present, %d dup)", w, nk, dups);
        ASSERT_TRUE(nk == 20 && dups == 0, msg);
        char req[256];
        snprintf(req, sizeof(req),
                 "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"" OBJ "\",\"key\":\"%s\"}", uniq[17]);
        tc_request(tc, req, &resp);
        snprintf(msg, sizeof(msg), "second-window record intact (%s: %.60s)", w, resp ? resp : "(null)");
        ASSERT_TRUE(resp && strstr(resp, "\"v\":\"v17\""), msg);
        free(resp); resp = NULL;
        if (pass == 0 && restart(&env, &tc) != 0) { ASSERT_TRUE(0, "restart"); break; }
    }
    if (tc) tc_close(tc);
done:
    test_env_stop(&env);
    if (saved_copy) { setenv("BULK_COMMIT_WINDOW", saved_copy, 1); free(saved_copy); }
    else unsetenv("BULK_COMMIT_WINDOW");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-deferred-dup-key-across-windows", test_deferred_dup_key_across_windows)

/* AUD-QRY-11 (finalize retry): FINALIZE_TEST_FAIL_AFTER_KF=1 fails the first
 * deferred bulk_finalize_one_kf_window attempt AFTER its kf apply succeeded;
 * the in-place forward retry re-enters the applied commit. The insert must
 * still succeed and be booked exactly once (kf_commit_planned_slot's re-entry
 * guard), also after a restart. */
static void write_env(const char *base, const char *db_root, int port, const char *extra) {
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

static int finalize_retry_case(int indexed) {
    char tmpl[512];
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    snprintf(tmpl, sizeof(tmpl), "%s/shard-db-fr-XXXXXX", tmpdir && tmpdir[0] ? tmpdir : "/tmp");
    char *base = mkdtemp(tmpl);
    if (!base) return 1;
    char db_root[600];
    snprintf(db_root, sizeof(db_root), "%s/data", base);
    mkdir(db_root, 0755);
    int port = test_pick_port();
    write_env(base, db_root, port, "export FINALIZE_TEST_FAIL_AFTER_KF=1\n");
    TestEnv env = {0};
    if (test_env_start_at(&env, db_root, port) != 0) { tu_run_cmd("rm -rf %s", base); return 1; }
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); tu_run_cmd("rm -rf %s", base); return 1; }
    ASSERT_EQ_INT(setup_object(tc, indexed), 0, "object created");

    char keys[NK][24];
    ASSERT_EQ_INT(same_shard_keys("f", keys, NK), NK, "same-shard keys");
    char *resp = bulk_insert(tc, keys, VALS, NK);
    char msg[200];
    snprintf(msg, sizeof(msg), "request succeeds after the finalize retry (%.100s)", resp ? resp : "(null)");
    ASSERT_TRUE(resp && strstr(resp, "\"inserted\":8") && !strstr(resp, "pending"), msg);
    free(resp);
    for (int pass = 0; pass < 2 && tc; pass++) {
        const char *w = pass ? "after restart" : "before restart";
        snprintf(msg, sizeof(msg), "count == records inserted, booked once (%s)", w);
        ASSERT_EQ_INT((int)ask_long(tc, "count"), NK, msg);
        snprintf(msg, sizeof(msg), "orphaned == 0 (%s)", w);
        ASSERT_EQ_INT((int)ask_long(tc, "orphaned"), 0, msg);
        if (pass == 0) {
            /* restart without the knob */
            tc_close(tc); tc = NULL;
            test_env_stop_keep(&env);
            write_env(base, db_root, port, NULL);
            if (test_env_start_at(&env, db_root, port) != 0) { ASSERT_TRUE(0, "restart"); break; }
            TestClientCfg c2 = { .port = port, .io_timeout_ms = 60000 };
            tc = tc_connect(&c2);
            ASSERT_NOT_NULL(tc, "reconnect");
        }
    }
    if (tc) tc_close(tc);
    test_env_stop(&env);
    tu_run_cmd("rm -rf %s", base);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_deferred_finalize_retry_booked_once(void) { return finalize_retry_case(0); }
TEST_REGISTER("test-deferred-finalize-retry-booked-once", test_deferred_finalize_retry_booked_once)
static int test_deferred_finalize_retry_booked_once_indexed(void) { return finalize_retry_case(1); }
TEST_REGISTER("test-deferred-finalize-retry-booked-once-indexed", test_deferred_finalize_retry_booked_once_indexed)
