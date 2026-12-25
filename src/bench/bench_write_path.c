/* src/bench/bench_write_path.c — write-path latency micro-benchmark
 *
 * In-process (embedded API, no daemon, no TCP). Every phase runs on its own
 * freshly created object so the keyfile/segment allocation state is the one a
 * young object has, plus one phase on a pre-loaded ("mature") object:
 *   ins_plain    single insert, no indexes
 *   ins_idx      single insert, 2 btree + 1 bitmap index
 *   upd_idx      single update changing 2 indexed fields
 *   del_idx      single delete
 *   ins_mature   single insert into an object preloaded with RECORDS rows
 *   bulk_20k     one 20 000-record bulk-insert request (per-request latency)
 * Output lines match scripts/bench-ab.py ("  phase  N=..  median= .. us  p90= .. us").
 * Standalone: registered only in shard-db-bench.
 *
 * Env: SHARD_BENCH_COUNT (single ops per phase, default 400),
 *      SHARD_BENCH_RECORDS (mature preload, default 100000),
 *      SHARD_BENCH_BULK_REPS (bulk requests, default 5),
 *      SHARD_BENCH_SPLITS (default 8), SHARD_BENCH_DIR (use an ext4/xfs path,
 *      not tmpfs: fdatasync is free there),
 *      SHARD_BENCH_ONLY=<substr> (run only phases whose label matches).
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

static void quiet_log(int type, const char *msg, void *ud) {
    (void)ud;
    if (type == SHARD_DB_LOG_ERROR) fputs(msg, stderr);
}

static int run_q(ShardDb *db, const char *json) {
    char *out = NULL;
    size_t n = 0;
    int rc = shard_db_query(db, json, &out, &n);
    int bad = rc != 0 || !out || strstr(out, "\"error\"") != NULL;
    if (bad) fprintf(stderr, "bench-write-path: query failed: %.120s -> %.200s\n",
                     json, out ? out : "(null)");
    if (out) shard_db_free_result(out);
    return bad ? -1 : 0;
}

static void report(const char *label, BenchHist *h) {
    uint64_t p50 = bench_hist_p50_ns(h);
    uint64_t p90 = h->count ? h->samples_ns[(h->count * 9) / 10] : 0;
    printf("  %-14s N=%zu  median=%8.1f us   p90=%8.1f us\n", label, h->count,
           (double)p50 / 1000.0, (double)p90 / 1000.0);
}

static int phase_wanted(const char *label) {
    const char *o = getenv("SHARD_BENCH_ONLY");
    return !o || !*o || strstr(label, o) != NULL;
}

static int make_obj(ShardDb *db, const char *obj, int splits, int indexed) {
    char q[1024];
    snprintf(q, sizeof q,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\",\"splits\":%d,"
        "\"max_key\":16,\"fields\":[\"name:varchar:24\",\"n:int\",\"cat:varchar:12\",\"amount:long\"],"
        "\"indexes\":%s}", obj, splits,
        indexed ? "[\"n\",\"amount\",\"cat:bitmap\"]" : "[]");
    return run_q(db, q);
}

/* Deterministic bulk body of m records starting at base (reused by preload and the
   timed bulk phase). Returns malloc'd request or NULL. */
static char *bulk_req(const char *obj, int base, int m) {
    char *big = malloc((size_t)m * 160 + 256);
    if (!big) return NULL;
    size_t off = (size_t)snprintf(big, 256,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"%s\",\"records\":{", obj);
    for (int i = 0; i < m; i++)
        off += (size_t)snprintf(big + off, 160,
            "%s\"k%08d\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}",
            i ? "," : "", base + i, base + i, (base + i) % 1000, (base + i) % 7,
            ((base + i) * 7) % 100000);
    snprintf(big + off, 8, "}}");
    return big;
}

static int bench_write_path_run(void) {
    const char *cnt = getenv("SHARD_BENCH_COUNT");
    int n = cnt ? atoi(cnt) : 400;
    if (n <= 0) n = 400;
    const char *rc = getenv("SHARD_BENCH_RECORDS");
    int records = rc ? atoi(rc) : 100000;
    if (records < 1000) records = 1000;
    const char *br = getenv("SHARD_BENCH_BULK_REPS");
    int reps = br ? atoi(br) : 5;
    if (reps <= 0) reps = 5;
    int splits = getenv("SHARD_BENCH_SPLITS") ? atoi(getenv("SHARD_BENCH_SPLITS")) : 8;

    char root[1024];
    const char *dir = getenv("SHARD_BENCH_DIR");
    if (dir && *dir) snprintf(root, sizeof root, "%s", dir);
    else snprintf(root, sizeof root, "%s/.cache/shard-bench-write-path",
                  getenv("HOME") ? getenv("HOME") : "/tmp");
    char cmd_rm[1100];
    snprintf(cmd_rm, sizeof cmd_rm, "%s", root);
    if (bench_path_safe(cmd_rm)) {
        char *argv[] = {"rm", "-rf", cmd_rm, NULL};
        bench_safe_exec(argv);
    }
    if (mkdir_p(root) != 0) { fprintf(stderr, "bench-write-path: mkdir %s failed\n", root); return 1; }

    printf("======================================\n");
    printf("  write-path latency (%d ops/phase, %d mature records, %d splits)\n", n, records, splits);
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-write-path: shard_db_open failed\n"); return 1; }
    run_q(db, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");

    size_t bufn = (size_t)(n > reps ? n : reps);
    uint64_t *buf = malloc(bufn * sizeof(uint64_t));
    if (!buf) { shard_db_close(db); return 1; }
    BenchHist h;
    char q[512];
    int fail = 0;

    if (phase_wanted("ins_plain") && !fail) {
        fail |= make_obj(db, "p", splits, 0);
        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"p\","
                "\"key\":\"k%08d\",\"value\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}}",
                i, i, i, i % 7, i);
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        report("ins_plain", &h);
    }

    if ((phase_wanted("ins_idx") || phase_wanted("upd_idx") || phase_wanted("del_idx")) && !fail) {
        fail |= make_obj(db, "i", splits, 1);
        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"i\","
                "\"key\":\"k%08d\",\"value\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}}",
                i, i, i, i % 7, i);
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        report("ins_idx", &h);

        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"i\","
                "\"key\":\"k%08d\",\"value\":{\"n\":%d,\"amount\":%d}}", i, i + 7, i + 9);
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        report("upd_idx", &h);

        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"i\","
                "\"key\":\"k%08d\"}", i);
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        report("del_idx", &h);
    }

    if (phase_wanted("ins_mature") && !fail) {
        fail |= make_obj(db, "m", splits, 1);
        for (int base = 0; base < records && !fail; base += 8192) {
            int m = records - base < 8192 ? records - base : 8192;
            char *big = bulk_req("m", base, m);
            if (!big) { fail = 1; break; }
            fail |= run_q(db, big);
            free(big);
        }
        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"m\","
                "\"key\":\"z%08d\",\"value\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}}",
                i, i, i, i % 7, i);
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        report("ins_mature", &h);
    }

    if (phase_wanted("bulk_20k") && !fail) {
        BenchHist hc;
        uint64_t *cbuf = malloc((size_t)reps * sizeof(uint64_t));
        if (!cbuf) { fail = 1; }
        else bench_hist_init(&hc, cbuf, (size_t)reps);
        bench_hist_init(&h, buf, (size_t)reps);
        for (int r = 0; r < reps && !fail; r++) {
            char obj[16];
            snprintf(obj, sizeof obj, "b%d", r);
            uint64_t tc = bench_now_ns();
            fail |= make_obj(db, obj, splits, 1);
            bench_hist_add(&hc, bench_now_ns() - tc);
            char *big = bulk_req(obj, 0, 20000);
            if (!big) { fail = 1; break; }
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, big);
            bench_hist_add(&h, bench_now_ns() - t0);
            free(big);
        }
        report("bulk_20k", &h);
        if (cbuf) { report("create_obj", &hc); free(cbuf); }
    }

    free(buf);
    shard_db_close(db);
    return fail ? 1 : 0;
}

TEST_REGISTER("bench-write-path", bench_write_path_run)
