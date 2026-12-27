/* src/bench/shard-db-bench.c
 *
 * Bench runner. Reuses the test_runner registry/dispatch machinery
 * because each binary has its own g_head — a bench is just a TEST_REGISTER'd
 * function that prints latency stats instead of TAP assertions.
 */
#include "test_runner.h"
#include "fixtures.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(int argc, char **argv) {
    /* Line-buffer stdout so each printf flushes on '\n'. Without this,
       stdout pipes to a file get block-buffered (8 KB) and progress
       output appears all-at-once at process exit. Benches print
       progress while running — we want it visible immediately. */
    setvbuf(stdout, NULL, _IOLBF, 0);

    /* Bench daemons run on the daemon's default compute pool (THREADS=0).
       The harness pins THREADS=2 so concurrent test daemons keep a bounded
       CPU fan-out; a bench inherits that pin unless it lifts it, and every
       fan-out phase then runs on two threads. SHARD_BENCH_THREADS overrides
       (2 reproduces the old pin on this same binary). */
    {
        const char *threads = getenv("SHARD_BENCH_THREADS");
        test_fixture_set_threads(threads && *threads ? atoi(threads) : 0);
    }

    if (argc < 2) {
        fprintf(stderr, "usage: shard-db-bench list | run <name> | run-all\n");
        return 1;
    }
    if (strcmp(argv[1], "list") == 0) {
        for (const TestCaseEntry *p = test_first(); p; p = p->next)
            printf("%s\n", p->name);
        return 0;
    }
    if (strcmp(argv[1], "run") == 0 && argc >= 3) return test_run_one(argv[2]);
    if (strcmp(argv[1], "run-all") == 0) return test_run_all(NULL, NULL, 1, 0);
    fprintf(stderr, "unknown subcommand: %s\n", argv[1]);
    return 1;
}
