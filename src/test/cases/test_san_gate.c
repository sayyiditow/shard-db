/* src/test/cases/test_san_gate.c
 * Proves the ASan gate fails a leaking case: under `run-all` a worker leaves
 * through _exit and a child's exit status is not looked at, so the runner has
 * to find both kinds itself (test_runner.c, san_watch_*). The probe case
 * leaks only when SHARD_TEST_LEAK_PROBE asks it to. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void *volatile g_probe_sink;

/* LeakSanitizer scans registers and live stacks conservatively, so one stale
   pointer hides a block. Leak several, on a thread that is gone by the time
   of the check. */
static void *probe_leak_thread(void *arg) {
    for (int i = 0; i < 16; i++) g_probe_sink = malloc(4096);
    g_probe_sink = NULL;
    return arg;
}

static void probe_leak(void) {
    pthread_t t;
    if (pthread_create(&t, NULL, probe_leak_thread, NULL) == 0)
        pthread_join(t, NULL);
}

static int test_san_probe_run(void) {
    const char *mode = getenv("SHARD_TEST_LEAK_PROBE");
    if (mode && strcmp(mode, "self") == 0) probe_leak();
    if (mode && strcmp(mode, "child") == 0) {
        int rc = system("SHARD_TEST_LEAK_PROBE=self "
                        "./build/bin/shard-db-test run test-san-probe "
                        ">/dev/null 2>&1");
        (void)rc; /* ignored, as a daemon's exit status is */
    }
    ASSERT_TRUE(1, "probe ran");
    return 0;
}
TEST_REGISTER("test-san-probe", test_san_probe_run)

#if defined(BUILD_ASAN) && defined(__linux__)
static void expect_failed_run(const char *mode, const char *marker) {
    /* The planted report must not land in this case's own report directory,
       which the nested runner would inherit: send its own to stderr. */
    char cmd[384];
    snprintf(cmd, sizeof(cmd),
             "ASAN_OPTIONS=\"$ASAN_OPTIONS:log_path=stderr\" "
             "SHARD_TEST_LEAK_PROBE=%s ./build/bin/shard-db-test run-all "
             "--filter test-san-probe --jobs 2 2>&1", mode);
    FILE *p = popen(cmd, "r");
    ASSERT_NOT_NULL(p, "popen");
    if (!p) return;
    char line[1024];
    int seen = 0;
    while (fgets(line, sizeof(line), p))
        if (strstr(line, marker)) seen = 1;
    int status = pclose(p);
    ASSERT_TRUE(status != 0, mode);
    ASSERT_TRUE(seen, marker);
}
#endif

static int test_san_gate_run(void) {
#if defined(BUILD_ASAN) && defined(__linux__)
    expect_failed_run("self", "memory leaked in the test process");
    expect_failed_run("child", "sanitizer report from a child process");
#else
    ASSERT_TRUE(1, "needs a Linux ASan build");
#endif
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-san-gate", test_san_gate_run)
