/* src/bench/bench_single_write.c — single-write commit latency micro-benchmark
 *
 * In-process (embedded API, no daemon, no TCP): times the durable commit path
 * of one single insert / update / delete, which is where the per-write
 * msync / fdatasync / marker syncs live. Standalone: registered only in
 * shard-db-bench, never part of the test suite or CI.
 *
 * It is for before/after comparison of durability-path changes, so it reports
 * the median and p90 (not the mean: a slow outlier fsync is noise) and the
 * number of sync syscalls is left to strace. Run it with scripts/bench-ab.sh
 * to interleave two binaries and cancel disk drift.
 *
 * IMPORTANT: run it on the filesystem you care about. /tmp is usually tmpfs
 * (fsync is free there). Default directory: $SHARD_BENCH_DIR or
 * $HOME/.cache/shard-bench-single-write.
 *
 * Env: SHARD_BENCH_COUNT (default 1500), SHARD_BENCH_DIR,
 *      SHARD_BENCH_INDEXED=1 (add two btree indexes), =2 (one bitmap index on cat),
 *      SHARD_BENCH_PREWARM=N (bulk-load N records first: steady-state pages).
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

static int mkdir_p(const char *path) {
    char tmp[1024];
    snprintf(tmp, sizeof tmp, "%s", path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p != '/') continue;
        *p = 0;
        if (mkdir(tmp, 0755) != 0 && access(tmp, F_OK) != 0) return -1;
        *p = '/';
    }
    return (mkdir(tmp, 0755) != 0 && access(tmp, F_OK) != 0) ? -1 : 0;
}

/* Drop engine log lines (one INFO per write): printing them would be part of
   the measured time and clutters the report. Errors are still surfaced. */
static void quiet_log(int type, const char *msg, void *ud) {
    (void)ud;
    if (type == SHARD_DB_LOG_ERROR) fputs(msg, stderr);
}

static int run_q(ShardDb *db, const char *json) {
    char *out = NULL;
    size_t n = 0;
    int rc = shard_db_query(db, json, &out, &n);
    int bad = rc != 0 || !out || strstr(out, "\"error\"") != NULL;
    if (bad) fprintf(stderr, "bench-single-write: query failed: %.200s -> %.200s\n",
                     json, out ? out : "(null)");
    if (out) shard_db_free_result(out);
    return bad ? -1 : 0;
}

static void report(const char *label, BenchHist *h) {
    uint64_t p50 = bench_hist_p50_ns(h);   /* sorts in place */
    uint64_t p90 = h->count ? h->samples_ns[(h->count * 9) / 10] : 0;
    printf("  %-14s N=%zu  median=%8.1f us   p90=%8.1f us\n", label, h->count,
           (double)p50 / 1000.0, (double)p90 / 1000.0);
}

static int bench_single_write_run(void) {
    const char *cnt = getenv("SHARD_BENCH_COUNT");
    int n = cnt ? atoi(cnt) : 1500;
    if (n <= 0) n = 1500;
    int indexed = getenv("SHARD_BENCH_INDEXED") ? atoi(getenv("SHARD_BENCH_INDEXED")) : 0;

    char root[1024];
    const char *dir = getenv("SHARD_BENCH_DIR");
    if (dir && *dir) snprintf(root, sizeof root, "%s", dir);
    else snprintf(root, sizeof root, "%s/.cache/shard-bench-single-write",
                  getenv("HOME") ? getenv("HOME") : "/tmp");
    char cmd_rm[1100];
    snprintf(cmd_rm, sizeof cmd_rm, "%s", root);
    if (bench_path_safe(cmd_rm)) {
        char *argv[] = {"rm", "-rf", cmd_rm, NULL};
        bench_safe_exec(argv);
    }
    if (mkdir_p(root) != 0) { fprintf(stderr, "bench-single-write: mkdir %s failed\n", root); return 1; }

    printf("======================================\n");
    printf("  single-write commit latency (%d ops, %s)\n", n,
           indexed == 2 ? "1 bitmap index" : indexed ? "2 btree indexes" : "no indexes");
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-single-write: shard_db_open failed\n"); return 1; }
    char q[1024];
    snprintf(q, sizeof q,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"w\",\"splits\":%d,"
        "\"max_key\":16,\"fields\":[\"name:varchar:24\",\"n:int\",\"cat:varchar:12\",\"amount:long\"]%s}",
        getenv("SHARD_BENCH_SPLITS") ? atoi(getenv("SHARD_BENCH_SPLITS")) : 16,
        indexed == 2 ? ",\"indexes\":[\"cat:bitmap\"]" : indexed ? ",\"indexes\":[\"name\",\"n\"]" : "");
    run_q(db, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    if (run_q(db, q) != 0) { shard_db_close(db); return 1; }

    /* SHARD_BENCH_PREWARM=N: bulk-load N unrelated records first so the keyfile
       and index pages the timed writes land on are already allocated and
       previously synced (steady state), not first-touch sparse blocks. */
    {
        const char *pw = getenv("SHARD_BENCH_PREWARM");
        int pre = pw ? atoi(pw) : 0;
        char *big = pre > 0 ? malloc((size_t)8192 * 160 + 256) : NULL;
        for (int base = 0; big && base < pre; base += 8192) {
            int m = pre - base < 8192 ? pre - base : 8192;
            size_t off = (size_t)snprintf(big, 256,
                "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"w\",\"records\":{");
            for (int i = 0; i < m; i++)
                off += (size_t)snprintf(big + off, 160,
                    "%s\"pre%08d\":{\"name\":\"p%d\",\"n\":%d,\"cat\":\"c\",\"amount\":%d}",
                    i ? "," : "", base + i, base + i, (base + i) % 1000, base + i);
            snprintf(big + off, 8, "}}");
            if (run_q(db, big) != 0) { free(big); shard_db_close(db); return 1; }
        }
        free(big);
    }
    uint64_t *buf = malloc((size_t)n * sizeof(uint64_t));
    BenchHist h;
    int fail = 0;

    /* warm up: first writes allocate files and touch cold pages */
    for (int i = 0; i < 50 && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"w\","
                 "\"key\":\"warm%d\",\"value\":{\"name\":\"w%d\",\"n\":%d,\"cat\":\"c\",\"amount\":%d}}", i, i, i, i);
        fail |= run_q(db, q);
    }

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"w\","
                 "\"key\":\"k%08d\",\"value\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}}",
                 i, i, i % 1000, i % 7, i);
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("insert", &h);

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"w\","
                 "\"key\":\"k%08d\",\"value\":{\"n\":%d,\"amount\":%d}}", i, (i * 7) % 1000, i);
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("update", &h);

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"w\","
                 "\"key\":\"k%08d\"}", i);
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("delete", &h);

    free(buf);
    shard_db_close(db);
    if (bench_path_safe(cmd_rm)) {
        char *argv[] = {"rm", "-rf", cmd_rm, NULL};
        bench_safe_exec(argv);
    }
    return fail ? 1 : 0;
}

TEST_REGISTER("bench-single-write", bench_single_write_run)
