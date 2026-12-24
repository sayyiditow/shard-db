/* src/bench/bench_read_path.c — read-path latency micro-benchmark
 *
 * In-process (embedded API, no daemon, no TCP). Loads N records, then times:
 *   get          single-key get, warm
 *   exists       single-key exists
 *   get_multi    20-key get
 *   count_*      count: btree eq, btree range, bitmap eq, AND of two btree leaves
 *   find_*       find: btree eq, range + order_by, cursor page, bitmap eq, OR,
 *                unindexed with limit (early-out scan)
 *   agg_*        aggregate: sum group_by bitmap, count group_by btree (1000
 *                groups), avg over a btree range
 *   join_find    find with an inner join to a small object
 *   scan_count   count with an unindexed criteria (full keyfile+segment scan)
 *   get_bulk     single-key get while another thread bulk-inserts
 * Output lines match scripts/bench-ab.py ("  phase  N=..  median= .. us  p90= .. us").
 * Standalone: registered only in shard-db-bench.
 *
 * Env: SHARD_BENCH_COUNT (ops per phase, default 3000),
 *      SHARD_BENCH_RECORDS (loaded records, default 200000),
 *      SHARD_BENCH_SPLITS (default 16), SHARD_BENCH_DIR,
 *      SHARD_BENCH_ONLY=<substr> (run only battery phases whose label matches),
 *      SHARD_BENCH_SKIP_SCAN=1 (omit scan_count; for profiling the point paths).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <stdatomic.h>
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
    if (bad) fprintf(stderr, "bench-read-path: query failed: %.200s -> %.200s\n",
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

/* SHARD_BENCH_ONLY=<substr>: run only the battery phases whose label contains it. */
static int phase_wanted(const char *label) {
    const char *o = getenv("SHARD_BENCH_ONLY");
    return !o || !*o || strstr(label, o) != NULL;
}

/* Cheap deterministic key spread so the timed gets do not walk in insert order. */
static int pick(int i, int records) {
    return (int)(((unsigned long long)i * 2654435761ULL) % (unsigned)records);
}

typedef struct {
    ShardDb *db;
    atomic_int stop;
    int base;
} Writer;

static void *writer_main(void *arg) {
    Writer *w = arg;
    char *big = malloc((size_t)500 * 160 + 256);
    int round = 0;
    while (big && !atomic_load(&w->stop)) {
        size_t off = (size_t)snprintf(big, 256,
            "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"r\",\"records\":{");
        for (int i = 0; i < 500; i++)
            off += (size_t)snprintf(big + off, 160,
                "%s\"w%09d\":{\"name\":\"n%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}",
                i ? "," : "", w->base + round * 500 + i, i, i % 1000, i % 7, i);
        snprintf(big + off, 8, "}}");
        char *out = NULL;
        size_t n = 0;
        if (shard_db_query(w->db, big, &out, &n) == 0 && out) shard_db_free_result(out);
        round++;
    }
    free(big);
    return NULL;
}

static int bench_read_path_run(void) {
    const char *cnt = getenv("SHARD_BENCH_COUNT");
    int n = cnt ? atoi(cnt) : 3000;
    if (n <= 0) n = 3000;
    const char *rc = getenv("SHARD_BENCH_RECORDS");
    int records = rc ? atoi(rc) : 200000;
    if (records < 1000) records = 1000;

    char root[1024];
    const char *dir = getenv("SHARD_BENCH_DIR");
    if (dir && *dir) snprintf(root, sizeof root, "%s", dir);
    else snprintf(root, sizeof root, "%s/.cache/shard-bench-read-path",
                  getenv("HOME") ? getenv("HOME") : "/tmp");
    char cmd_rm[1100];
    snprintf(cmd_rm, sizeof cmd_rm, "%s", root);
    if (bench_path_safe(cmd_rm)) {
        char *argv[] = {"rm", "-rf", cmd_rm, NULL};
        bench_safe_exec(argv);
    }
    if (mkdir_p(root) != 0) { fprintf(stderr, "bench-read-path: mkdir %s failed\n", root); return 1; }

    printf("======================================\n");
    printf("  read-path latency (%d ops/phase, %d records)\n", n, records);
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-read-path: shard_db_open failed\n"); return 1; }
    char q[2048];
    snprintf(q, sizeof q,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"r\",\"splits\":%d,"
        "\"max_key\":16,\"fields\":[\"name:varchar:24\",\"n:int\",\"cat:varchar:12\",\"amount:long\",\"u:int\"],"
        "\"indexes\":[\"name\",\"n\",\"amount\",\"cat:bitmap\"]}",
        getenv("SHARD_BENCH_SPLITS") ? atoi(getenv("SHARD_BENCH_SPLITS")) : 16);
    run_q(db, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    if (run_q(db, q) != 0) { shard_db_close(db); return 1; }
    if (run_q(db, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"d\",\"splits\":8,"
                  "\"max_key\":16,\"fields\":[\"label:varchar:24\"]}") != 0) { shard_db_close(db); return 1; }
    for (int c = 0; c < 7; c++) {
        snprintf(q, sizeof q, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"d\","
                 "\"key\":\"c%d\",\"value\":{\"label\":\"label %d\"}}", c, c);
        if (run_q(db, q) != 0) { shard_db_close(db); return 1; }
    }

    char *big = malloc((size_t)8192 * 200 + 256);
    for (int base = 0; big && base < records; base += 8192) {
        int m = records - base < 8192 ? records - base : 8192;
        size_t off = (size_t)snprintf(big, 256,
            "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"r\",\"records\":{");
        for (int i = 0; i < m; i++)
            off += (size_t)snprintf(big + off, 200,
                "%s\"k%08d\":{\"name\":\"nm%d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d,\"u\":%d}",
                i ? "," : "", base + i, base + i, (base + i) % 1000, (base + i) % 7,
                ((base + i) * 7) % 100000, (base + i) % 1000);
        snprintf(big + off, 8, "}}");
        if (run_q(db, big) != 0) { free(big); shard_db_close(db); return 1; }
    }
    free(big);

    /* Largest histogram any phase asks for: the battery phases use n/3 and n/10
       with floors of 100 and 30, the scan phase at least 20, the point phases n. */
    size_t bufn = (size_t)n;
    if (bufn < 100) bufn = 100;
    uint64_t *buf = malloc(bufn * sizeof(uint64_t));
    if (!buf) { fprintf(stderr, "bench-read-path: out of memory\n"); shard_db_close(db); return 1; }
    BenchHist h;
    int fail = 0;

    for (int i = 0; i < 200 && !fail; i++) {      /* warm the mappings */
        snprintf(q, sizeof q, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"r\",\"key\":\"k%08d\"}",
                 pick(i, records));
        fail |= run_q(db, q);
    }

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"r\",\"key\":\"k%08d\"}",
                 pick(i + 1000, records));
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("get", &h);

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"r\",\"key\":\"k%08d\"}",
                 pick(i + 5000, records));
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("exists", &h);

    bench_hist_init(&h, buf, (size_t)n);
    for (int i = 0; i < n && !fail; i++) {
        size_t off = (size_t)snprintf(q, sizeof q,
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"r\",\"keys\":[");
        for (int k = 0; k < 20; k++)
            off += (size_t)snprintf(q + off, sizeof q - off, "%s\"k%08d\"", k ? "," : "",
                                    pick(i * 20 + k + 9000, records));
        snprintf(q + off, sizeof q - off, "]}");
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    report("get_multi", &h);

    /* ---- query-mode battery (repeated; heavy phases use fewer reps) ---- */
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wformat-extra-args"
#define TIMEQ(label, reps, fmt) do {                                              \
        int _r = phase_wanted(label) ? (reps) : 0;                                \
        if (_r) {                                                                 \
        bench_hist_init(&h, buf, (size_t)_r);                                     \
        for (int i = 0; i < _r && !fail; i++) {                                   \
            int a = i % 1000, b = (int)(((unsigned long long)i * 2654435761ULL) % 90000); \
            snprintf(q, sizeof q, "{\"dir\":\"default\",\"object\":\"r\"," fmt "}", a, b); \
            uint64_t t0 = bench_now_ns();                                         \
            fail |= run_q(db, q);                                                 \
            bench_hist_add(&h, bench_now_ns() - t0);                              \
        }                                                                         \
        report(label, &h);                                                        \
        }                                                                         \
    } while (0)
    int hv = n / 10 < 30 ? 30 : n / 10;
    int md = n / 3 < 100 ? 100 : n / 3;
    TIMEQ("count_eq", md, "\"mode\":\"count\",\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"%d\"}]");
    TIMEQ("count_range", md, "\"mode\":\"count\",\"criteria\":[{\"field\":\"amount\",\"op\":\"between\",\"value\":\"%d\",\"value2\":\"90000\"}]");
    TIMEQ("count_bitmap", md, "\"mode\":\"count\",\"criteria\":[{\"field\":\"cat\",\"op\":\"eq\",\"value\":\"c%d\"}]");
    TIMEQ("count_and", md, "\"mode\":\"count\",\"criteria\":[{\"field\":\"n\",\"op\":\"lt\",\"value\":\"500\"},{\"field\":\"amount\",\"op\":\"gt\",\"value\":\"%d\"}]");
    TIMEQ("find_eq", md, "\"mode\":\"find\",\"limit\":50,\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"%d\"}]");
    TIMEQ("find_order", md, "\"mode\":\"find\",\"limit\":100,\"order_by\":\"amount\",\"criteria\":[{\"field\":\"amount\",\"op\":\"gt\",\"value\":\"%d\"}]");
    TIMEQ("find_cursor", md, "\"mode\":\"find\",\"limit\":100,\"order_by\":\"amount\",\"cursor\":null,\"criteria\":[{\"field\":\"amount\",\"op\":\"gt\",\"value\":\"%d\"}]");
    TIMEQ("find_bitmap", md, "\"mode\":\"find\",\"limit\":50,\"criteria\":[{\"field\":\"cat\",\"op\":\"eq\",\"value\":\"c%d\"}]");
    TIMEQ("find_or", md, "\"mode\":\"find\",\"limit\":50,\"criteria\":[{\"or\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"%d\"},{\"field\":\"cat\",\"op\":\"eq\",\"value\":\"c3\"}]}]");
    TIMEQ("find_scan_lim", hv, "\"mode\":\"find\",\"limit\":20,\"criteria\":[{\"field\":\"u\",\"op\":\"eq\",\"value\":\"%d\"}]");
    TIMEQ("agg_sum_grp", hv, "\"mode\":\"aggregate\",\"aggregates\":[{\"fn\":\"sum\",\"field\":\"amount\",\"alias\":\"s\"}],\"group_by\":\"cat\"");
    TIMEQ("agg_cnt_grp", hv, "\"mode\":\"aggregate\",\"aggregates\":[{\"fn\":\"count\",\"alias\":\"c\"}],\"group_by\":\"n\"");
    TIMEQ("agg_avg_range", hv, "\"mode\":\"aggregate\",\"aggregates\":[{\"fn\":\"avg\",\"field\":\"amount\",\"alias\":\"a\"}],\"criteria\":[{\"field\":\"amount\",\"op\":\"between\",\"value\":\"%d\",\"value2\":\"90000\"}]");
    TIMEQ("join_find", md, "\"mode\":\"find\",\"limit\":50,\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"%d\"}],"
          "\"join\":[{\"object\":\"d\",\"local\":\"cat\",\"remote\":\"key\",\"as\":\"dim\",\"type\":\"inner\",\"fields\":[\"label\"]}]");
#pragma GCC diagnostic pop
#undef TIMEQ

    /* A full unindexed scan is expensive; fewer ops. */
    int sn = (getenv("SHARD_BENCH_SKIP_SCAN") || getenv("SHARD_BENCH_ONLY")) ? 0 : (n / 100 < 20 ? 20 : n / 100);
    bench_hist_init(&h, buf, (size_t)(sn ? sn : 1));
    for (int i = 0; i < sn && !fail; i++) {
        snprintf(q, sizeof q, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"r\","
                 "\"criteria\":[{\"field\":\"u\",\"op\":\"eq\",\"value\":\"%d\"}]}", i % 1000);
        uint64_t t0 = bench_now_ns();
        fail |= run_q(db, q);
        bench_hist_add(&h, bench_now_ns() - t0);
    }
    if (sn) report("scan_count", &h);

    /* gets while a second thread bulk-inserts into the same object */
    {
        Writer w = { .db = db, .base = records + 1000000 };
        atomic_init(&w.stop, 0);
        pthread_t th;
        int started = pthread_create(&th, NULL, writer_main, &w) == 0;
        if (!started) { fprintf(stderr, "bench-read-path: writer thread failed\n"); fail = 1; }
        usleep(50000);
        bench_hist_init(&h, buf, (size_t)n);
        for (int i = 0; i < n && !fail; i++) {
            snprintf(q, sizeof q, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"r\",\"key\":\"k%08d\"}",
                     pick(i + 20000, records));
            uint64_t t0 = bench_now_ns();
            fail |= run_q(db, q);
            bench_hist_add(&h, bench_now_ns() - t0);
        }
        atomic_store(&w.stop, 1);
        if (started) pthread_join(th, NULL);
        report("get_bulk", &h);
    }

    free(buf);
    shard_db_close(db);
    if (bench_path_safe(cmd_rm)) {
        char *argv[] = {"rm", "-rf", cmd_rm, NULL};
        bench_safe_exec(argv);
    }
    return fail ? 1 : 0;
}

TEST_REGISTER("bench-read-path", bench_read_path_run)
