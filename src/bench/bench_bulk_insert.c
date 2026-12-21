/* src/bench/bench_bulk_insert.c — bulk-insert CPU cost micro-benchmark
 *
 * In-process (embedded API, no daemon, no TCP). Times whole bulk-insert
 * requests of CHUNK records each, so it covers the per-record work the
 * daemon does for every inserted row (JSON parse, typed-row build, record
 * encode, index build) while the request body is built outside the timer.
 * Standalone: registered only in shard-db-bench, never part of the suite/CI.
 *
 * Run it on tmpfs (default /dev/shm) so the result is CPU cost, not fsync
 * latency; the durability path has its own benchmark (bench-single-write).
 * Compare binaries with scripts/bench-ab.py.
 *
 * Env: SHARD_BENCH_COUNT (default 100000 records), SHARD_BENCH_CHUNK
 *      (default 5000), SHARD_BENCH_DIR (default /dev/shm/shard-bench-bulk).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include "shard_db.h"
#include "bench_stats.h"
#include "test_runner.h"

static void quiet_log(int type, const char *msg, void *ud) {
    (void)ud;
    if (type == SHARD_DB_LOG_ERROR) fputs(msg, stderr);
}

static int run_q(ShardDb *db, const char *json) {
    char *out = NULL;
    size_t n = 0;
    int rc = shard_db_query(db, json, &out, &n);
    int bad = rc != 0 || !out || strstr(out, "\"error\"") != NULL;
    if (bad) fprintf(stderr, "bench-bulk-insert: query failed: %.160s -> %.200s\n",
                     json, out ? out : "(null)");
    if (out) shard_db_free_result(out);
    return bad ? -1 : 0;
}

static int build_chunk(char *buf, size_t cap, const char *obj, int first, int n) {
    size_t off = 0;
    BENCH_SB_APPEND(buf, off, cap,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"%s\",\"records\":{", obj);
    for (int i = first; i < first + n; i++)
        BENCH_SB_APPEND(buf, off, cap,
            "%s\"k%09d\":{\"name\":\"nm%08d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}",
            i > first ? "," : "", i, i, i % 1000, i % 7, i * 3);
    BENCH_SB_APPEND(buf, off, cap, "}}");
    return off + 1 < cap ? 0 : -1;
}

static void report(const char *label, BenchHist *h, int chunk) {
    uint64_t p50 = bench_hist_p50_ns(h);
    uint64_t p90 = h->count ? h->samples_ns[(h->count * 9) / 10] : 0;
    printf("  %-14s N=%zu  median=%8.1f us   p90=%8.1f us   (%d rec/request, %.2f us/rec)\n",
           label, h->count, (double)p50 / 1000.0, (double)p90 / 1000.0, chunk,
           (double)p50 / 1000.0 / chunk);
}

static int bench_bulk_insert_run(void) {
    const char *e = getenv("SHARD_BENCH_COUNT");
    int total = e ? atoi(e) : 100000;
    e = getenv("SHARD_BENCH_CHUNK");
    int chunk = e ? atoi(e) : 5000;
    if (total <= 0) total = 100000;
    if (chunk <= 0 || chunk > total) chunk = 5000;
    int nchunks = total / chunk;

    char root[1024];
    const char *dir = getenv("SHARD_BENCH_DIR");
    if (dir && *dir) snprintf(root, sizeof root, "%s", dir);
    else snprintf(root, sizeof root, "/dev/shm/shard-bench-bulk");
    if (!bench_path_safe(root)) { fprintf(stderr, "bench-bulk-insert: unsafe dir\n"); return 1; }
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    if (mkdir(root, 0755) != 0) { perror("bench-bulk-insert: mkdir"); return 1; }

    printf("======================================\n");
    printf("  bulk-insert CPU cost (%d records, %d per request)\n", nchunks * chunk, chunk);
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-bulk-insert: shard_db_open failed\n"); return 1; }
    run_q(db, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    const char *fields = "\"fields\":[\"name:varchar:24\",\"n:int\",\"cat:varchar:12\",\"amount:long\"]";
    char q[1024];
    snprintf(q, sizeof q, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"flat\","
             "\"splits\":16,\"max_key\":16,%s}", fields);
    int fail = run_q(db, q);
    snprintf(q, sizeof q, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ind\","
             "\"splits\":16,\"max_key\":16,%s,\"indexes\":[\"name\",\"n\"]}", fields);
    fail |= run_q(db, q);

    size_t cap = (size_t)chunk * 140 + 256;
    char *body = malloc(cap);
    uint64_t *buf = malloc((size_t)nchunks * sizeof(uint64_t));
    const char *objs[2] = {"flat", "ind"};
    const char *labels[2] = {"binsert_flat", "binsert_ind"};
    for (int o = 0; o < 2 && !fail; o++) {
        BenchHist h;
        bench_hist_init(&h, buf, (size_t)nchunks);
        for (int c = 0; c < nchunks && !fail; c++) {
            if (build_chunk(body, cap, objs[o], c * chunk, chunk) != 0) { fail = 1; break; }
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, body);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        if (!fail) report(labels[o], &h, chunk);
        if (!fail && getenv("SHARD_BENCH_PHASES")) {   /* cumulative commit-phase counters */
            char *st = NULL; size_t sn = 0;
            if (shard_db_query(db, "{\"mode\":\"stats\"}", &st, &sn) == 0 && st) {
                const char *c = strstr(st, "\"windows_total\"");
                printf("  [%s] commit phases: %.420s\n", labels[o], c ? c : "(no commit block)");
            }
            if (st) shard_db_free_result(st);
        }
        if (!fail) {   /* correctness guard: every inserted record must be counted */
            char cq[256], *out = NULL;
            size_t on = 0;
            snprintf(cq, sizeof cq,
                     "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\"}", objs[o]);
            if (shard_db_query(db, cq, &out, &on) != 0 || !out ||
                atol(out) != (long)nchunks * chunk) {
                fprintf(stderr, "bench-bulk-insert: %s count %s != %ld\n", objs[o],
                        out ? out : "(null)", (long)nchunks * chunk);
                fail = 1;
            }
            if (out) shard_db_free_result(out);
        }
    }
    free(body); free(buf);
    shard_db_close(db);
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    return fail ? 1 : 0;
}

TEST_REGISTER("bench-bulk-insert", bench_bulk_insert_run)
