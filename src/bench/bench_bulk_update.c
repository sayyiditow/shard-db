/* src/bench/bench_bulk_update.c — bulk-update / bulk-delete CPU cost micro-benchmark
 *
 * In-process (embedded API, no daemon, no TCP). Seeds an indexed object, then
 * times whole bulk-update (per-key partial `records` form, touching an indexed
 * field) and bulk-delete (key list) requests of CHUNK records each. This is the
 * workload where the per-acquire cache identity stat() dominated (C2).
 * Standalone: registered only in shard-db-bench, never part of the suite/CI.
 *
 * Run on tmpfs (default /dev/shm) so the result is CPU cost, not fsync latency.
 * Compare binaries with scripts/bench-ab.py.
 *
 * Env: SHARD_BENCH_COUNT (default 100000), SHARD_BENCH_CHUNK (default 5000),
 *      SHARD_BENCH_DIR (default /dev/shm/shard-bench-bupd).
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

static int run_q(ShardDb *db, const char *json, const char *expect) {
    char *out = NULL;
    size_t n = 0;
    int rc = shard_db_query(db, json, &out, &n);
    int bad = rc != 0 || !out || strstr(out, "\"error\"") != NULL ||
              (expect && !strstr(out, expect));
    if (bad) fprintf(stderr, "bench-bulk-update: query failed: %.120s -> %.200s\n",
                     json, out ? out : "(null)");
    if (out) shard_db_free_result(out);
    return bad ? -1 : 0;
}

static int build_insert(char *buf, size_t cap, int first, int n) {
    size_t off = 0;
    BENCH_SB_APPEND(buf, off, cap,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ind\",\"records\":{");
    for (int i = first; i < first + n; i++)
        BENCH_SB_APPEND(buf, off, cap,
            "%s\"k%09d\":{\"name\":\"nm%08d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}",
            i > first ? "," : "", i, i, i % 1000, i % 7, i * 3);
    BENCH_SB_APPEND(buf, off, cap, "}}");
    return off + 1 < cap ? 0 : -1;
}

static int build_update(char *buf, size_t cap, int first, int n) {
    size_t off = 0;
    BENCH_SB_APPEND(buf, off, cap,
        "{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"ind\",\"records\":{");
    for (int i = first; i < first + n; i++)
        BENCH_SB_APPEND(buf, off, cap, "%s\"k%09d\":{\"name\":\"up%08d\",\"amount\":%d}",
                        i > first ? "," : "", i, i, i * 5);
    BENCH_SB_APPEND(buf, off, cap, "}}");
    return off + 1 < cap ? 0 : -1;
}

static int build_delete(char *buf, size_t cap, int first, int n) {
    size_t off = 0;
    BENCH_SB_APPEND(buf, off, cap,
        "{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"ind\",\"keys\":[");
    for (int i = first; i < first + n; i++)
        BENCH_SB_APPEND(buf, off, cap, "%s\"k%09d\"", i > first ? "," : "", i);
    BENCH_SB_APPEND(buf, off, cap, "]}");
    return off + 1 < cap ? 0 : -1;
}

static void report(const char *label, BenchHist *h, int chunk) {
    uint64_t p50 = bench_hist_p50_ns(h);
    uint64_t p90 = h->count ? h->samples_ns[(h->count * 9) / 10] : 0;
    printf("  %-14s N=%zu  median=%8.1f us   p90=%8.1f us   (%d rec/request, %.2f us/rec)\n",
           label, h->count, (double)p50 / 1000.0, (double)p90 / 1000.0, chunk,
           (double)p50 / 1000.0 / chunk);
}

static int bench_bulk_update_run(void) {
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
    else snprintf(root, sizeof root, "/dev/shm/shard-bench-bupd");
    if (!bench_path_safe(root)) { fprintf(stderr, "bench-bulk-update: unsafe dir\n"); return 1; }
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    if (mkdir(root, 0755) != 0) { perror("bench-bulk-update: mkdir"); return 1; }

    printf("======================================\n");
    printf("  bulk-update / bulk-delete CPU cost (%d records, %d per request)\n",
           nchunks * chunk, chunk);
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-bulk-update: shard_db_open failed\n"); return 1; }
    run_q(db, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", NULL);
    int fail = run_q(db,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ind\","
        "\"splits\":16,\"max_key\":16,\"fields\":[\"name:varchar:24\",\"n:int\","
        "\"cat:varchar:12\",\"amount:long\"],\"indexes\":[\"name\",\"n\"]}", NULL);

    size_t cap = (size_t)chunk * 140 + 256;
    char *body = malloc(cap);
    uint64_t *buf = malloc((size_t)nchunks * sizeof(uint64_t));
    if (!body || !buf) { free(body); free(buf); shard_db_close(db); return 1; }
    for (int c = 0; c < nchunks && !fail; c++) {      /* seed, untimed */
        if (build_insert(body, cap, c * chunk, chunk) != 0) { fail = 1; break; }
        fail |= run_q(db, body, NULL);
    }
    const char *labels[2] = {"bupdate_ind", "bdelete_ind"};
    for (int p = 0; p < 2 && !fail; p++) {
        BenchHist h;
        bench_hist_init(&h, buf, (size_t)nchunks);
        for (int c = 0; c < nchunks && !fail; c++) {
            int rc = p == 0 ? build_update(body, cap, c * chunk, chunk)
                            : build_delete(body, cap, c * chunk, chunk);
            if (rc != 0) { fail = 1; break; }
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, body, NULL);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        if (!fail) report(labels[p], &h, chunk);
        if (!fail) {   /* correctness guard on the final state */
            char *out = NULL;
            size_t on = 0;
            long want = p == 0 ? (long)nchunks * chunk : 0;
            if (shard_db_query(db, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"ind\"}",
                               &out, &on) != 0 || !out || atol(out) != want) {
                fprintf(stderr, "bench-bulk-update: %s count %s != %ld\n", labels[p],
                        out ? out : "(null)", want);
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

TEST_REGISTER("bench-bulk-update", bench_bulk_update_run)
