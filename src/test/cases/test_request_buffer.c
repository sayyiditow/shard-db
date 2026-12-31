/* src/test/cases/test_request_buffer.c
 *
 * A request of 1 MiB or more leaves the per-connection request buffer resident;
 * it is given back to the OS after the next smaller request
 * (docs/plans/2026-12-31-request-buffer-release.md):
 *   - one connection keeps answering across small / large / oversized requests
 *   - one release per run of large requests, after the small one that follows
 *   - Linux: resident memory falls, and idle connections stay cheap
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"

#include <glob.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define RB_MIB ((size_t)1 << 20)
#define RB_SMALL "{\"mode\":\"db-dirs\"}"
#define RB_LINE "request buffer released"
#define RB_CONNS 8

static TestClient *rb_connect(const TestEnv *env) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    return tc_connect(&cfg);
}

/* {"mode":"<mode>","pad":"xxx..."} with `pad` bytes of padding. */
static char *rb_padded(const char *mode, size_t pad) {
    char *q = malloc(pad + 64);
    if (!q) return NULL;
    int n = snprintf(q, 64, "{\"mode\":\"%s\",\"pad\":\"", mode);
    memset(q + n, 'x', pad);
    memcpy(q + n + pad, "\"}", 3);
    return q;
}

/* 1 if the reply to `q` contains `want`. */
static int rb_expect(TestClient *tc, const char *q, const char *want) {
    char *r = NULL;
    int ok = q && tc_request(tc, q, &r) == 0 && r && strstr(r, want);
    free(r);
    return ok;
}

/* Release lines in <base>/logs; DEBUG goes to the *-info.log files. */
static int rb_count(const TestEnv *env) {
    char pat[PATH_MAX];
    const char *slash = strrchr(env->db_root, '/');
    if (!slash) return -1;
    snprintf(pat, sizeof(pat), "%.*s/logs/*-info.log",
             (int)(slash - env->db_root), env->db_root);
    glob_t g;
    if (glob(pat, 0, NULL, &g) != 0) return 0;
    int count = 0;
    for (size_t i = 0; i < g.gl_pathc; i++) {
        FILE *f = fopen(g.gl_pathv[i], "r");
        if (!f) continue;
        char *line = NULL;
        size_t cap = 0;
        while (getline(&line, &cap, f) >= 0)
            if (strstr(line, RB_LINE)) count++;
        free(line);
        fclose(f);
    }
    globfree(&g);
    return count;
}

/* Logging is asynchronous: poll up to 10 s for `want` release lines. */
static int rb_wait_count(const TestEnv *env, int want) {
    struct timespec ts = { 0, 20 * 1000 * 1000 };
    int n = rb_count(env);
    for (int i = 0; i < 500 && n < want; i++) {
        nanosleep(&ts, NULL);
        n = rb_count(env);
    }
    return n;
}

/* Restart the daemon with one more db.env line (the last value wins). */
static int rb_restart(TestEnv *env, const char *line) {
    int port = env->port;
    char root[256], path[300];
    snprintf(root, sizeof(root), "%s", env->db_root);
    char *slash = strrchr(root, '/');
    if (!slash) return -1;
    snprintf(path, sizeof(path), "%.*s/db.env", (int)(slash - root), root);
    test_env_stop_keep(env);
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    if (fclose(f) != 0) return -1;
    return test_env_start_at(env, root, port);
}

/* Returns the release-line count the log must still show afterwards. */
static int rb_correctness(TestEnv *env) {
    int before = rb_count(env);
    TestClient *tc = rb_connect(env);
    ASSERT_TRUE(tc != NULL, "correctness: connect");
    if (!tc) return before;
    char *big = rb_padded("db-dirs", 4 * RB_MIB);
    char *want = NULL;
    ASSERT_EQ_INT(tc_request(tc, RB_SMALL, &want), 0, "correctness: first small request");
    if (want && big) {
        /* S = small, B = large. A release follows the first S after a B. */
        static const char *const groups[] = { "BS", "BBSS", "BS" };
        for (int g = 0; g < 3; g++) {
            int served = 1;
            for (const char *p = groups[g]; *p; p++)
                served &= rb_expect(tc, *p == 'B' ? big : RB_SMALL, want);
            ASSERT_TRUE(served, "correctness: every reply in the group");
            ASSERT_EQ_INT(rb_wait_count(env, before + g + 1) - before, g + 1,
                          "one release per run of large requests");
        }
    }
    free(want);
    free(big);
    tc_close(tc);
    return before + 3;
}

static void rb_oversized(TestEnv *env, int released) {
    ASSERT_EQ_INT(rb_restart(env, "export MAX_REQUEST_SIZE=2097152"), 0,
                  "oversized: restart with a 2 MiB cap");
    ASSERT_EQ_INT(rb_count(env), released, "no late release from the earlier requests");
    TestClient *tc = rb_connect(env);
    ASSERT_TRUE(tc != NULL, "oversized: connect");
    if (!tc) return;
    char *huge = rb_padded("db-dirs", 3 * RB_MIB);
    int before = rb_count(env);
    ASSERT_TRUE(rb_expect(tc, huge, "Request too large"), "oversized: refused");
    ASSERT_TRUE(rb_expect(tc, RB_SMALL, "\"d\""), "oversized: next request served");
    ASSERT_EQ_INT(rb_wait_count(env, before + 1) - before, 1,
                  "oversized: buffer released");
    free(huge);
    tc_close(tc);
}

#if defined(__linux__) && !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
/* Anonymous resident memory of the daemon in KiB, -1 if unreadable. */
static long rb_rss_anon(const TestEnv *env) {
    char path[64], line[256];
    snprintf(path, sizeof(path), "/proc/%ld/status", (long)env->daemon_pid);
    FILE *f = fopen(path, "r");
    if (!f) return -1;
    long kb = -1;
    while (fgets(line, sizeof(line), f))
        if (strncmp(line, "RssAnon:", 8) == 0) { kb = atol(line + 8); break; }
    fclose(f);
    return kb;
}

static void rb_memory(TestEnv *env) {
    ASSERT_EQ_INT(rb_restart(env, "export MAX_REQUEST_SIZE=33554432"), 0,
                  "memory: restore the 32 MiB cap");
    ASSERT_EQ_INT(rb_restart(env, "export WORKERS=8"), 0, "memory: 8 workers");

    TestClient *tc = rb_connect(env);
    ASSERT_TRUE(tc != NULL, "memory: connect");
    if (!tc) return;
    char *big = rb_padded("nope", 20 * RB_MIB);
    ASSERT_TRUE(rb_expect(tc, RB_SMALL, "\"d\""), "memory: warm-up request");
    long base = rb_rss_anon(env);
    int before = rb_count(env);
    ASSERT_TRUE(rb_expect(tc, big, "error"), "memory: 20 MiB request answered");
    ASSERT_TRUE(rb_expect(tc, RB_SMALL, "\"d\""), "memory: small request after it");
    ASSERT_EQ_INT(rb_wait_count(env, before + 1) - before, 1, "memory: released");
    long after = rb_rss_anon(env);
    ASSERT_TRUE(base > 0 && after > 0 && after - base < 10 * 1024,
                "daemon memory falls after a large request");
    free(big);
    tc_close(tc);

    /* Catches a missing MADV_NOHUGEPAGE only where transparent huge pages are
       "always"; elsewhere it passes either way. */
    TestClient *many[RB_CONNS] = {0};
    base = rb_rss_anon(env);
    int served = 0;
    for (int i = 0; i < RB_CONNS; i++) {
        many[i] = rb_connect(env);
        if (many[i] && rb_expect(many[i], RB_SMALL, "\"d\"")) served++;
    }
    after = rb_rss_anon(env);
    ASSERT_EQ_INT(served, RB_CONNS, "memory: every connection served");
    ASSERT_TRUE(base > 0 && after > 0 && after - base < 8 * 1024,
                "open connections do not cost megabytes each");
    for (int i = 0; i < RB_CONNS; i++)
        if (many[i]) tc_close(many[i]);
}
#endif

static int test_request_buffer_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    ASSERT_EQ_INT(rb_restart(&env, "export LOG_LEVEL=4\nexport MAX_REQUEST_SIZE=33554432"), 0,
                  "restart with debug logging");
    TestClient *tc = rb_connect(&env);
    ASSERT_TRUE(tc && rb_expect(tc, "{\"mode\":\"add-dir\",\"dir\":\"d\"}", "{"),
                "setup: add-dir");
    if (tc) tc_close(tc);

    int released = rb_correctness(&env);
    rb_oversized(&env, released);
#if defined(__linux__) && !defined(__SANITIZE_ADDRESS__) && !defined(__SANITIZE_THREAD__)
    rb_memory(&env);
#endif

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-request-buffer", test_request_buffer_run)
