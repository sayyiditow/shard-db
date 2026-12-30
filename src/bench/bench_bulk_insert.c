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
 *      (default 5000), SHARD_BENCH_DIR (default /dev/shm/shard-bench-bulk),
 *      SHARD_BENCH_FORMAT (json-dict (default), json-array, csv),
 *      SHARD_BENCH_SOURCE (inline (default), file),
 *      SHARD_BENCH_CALLERS (default 1; threads sending requests at once, at
 *      most the daemon's concurrent-query cap, which is at least 4),
 *      SHARD_BENCH_PARALLEL=off (prepare every request on one thread) or the
 *      input size in bytes from which to use the pool (default 2 MiB).
 * The *_cpu lines are process CPU per request: one mean over the run, printed
 * in both the median and p90 columns so scripts/bench-ab.py can read it.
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
#include <sys/resource.h>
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

enum { FMT_DICT, FMT_ARRAY, FMT_CSV };

/* Writes one request into buf. For a file source the records go to `path` and
 * the request names it. Returns 0 on success. */
static int build_chunk(char *buf, size_t cap, const char *obj, int first, int n,
                       int fmt, const char *path) {
    size_t off = 0;
    const char *mode = fmt == FMT_CSV ? "bulk-insert-delimited" : "bulk-insert";
    const char *member = fmt == FMT_CSV ? "data" : "records";
    if (!path)
        BENCH_SB_APPEND(buf, off, cap,
            "{\"mode\":\"%s\",\"dir\":\"default\",\"object\":\"%s\",\"%s\":%s",
            mode, obj, member, fmt == FMT_CSV ? "\"" : "");
    if (fmt != FMT_CSV)
        BENCH_SB_APPEND(buf, off, cap, "%s", fmt == FMT_DICT ? "{" : "[");
    for (int i = first; i < first + n; i++) {
        const char *sep = i > first ? "," : "";
        if (fmt == FMT_CSV)
            /* inline, the newline is a JSON escape inside the "data" string */
            BENCH_SB_APPEND(buf, off, cap, "k%09d,nm%08d,%d,c%d,%d%s",
                            i, i, i % 1000, i % 7, i * 3, path ? "\n" : "\\n");
        else if (fmt == FMT_DICT)
            BENCH_SB_APPEND(buf, off, cap,
                "%s\"k%09d\":{\"name\":\"nm%08d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}",
                sep, i, i, i % 1000, i % 7, i * 3);
        else
            BENCH_SB_APPEND(buf, off, cap,
                "%s{\"key\":\"k%09d\",\"value\":{\"name\":\"nm%08d\",\"n\":%d,\"cat\":\"c%d\",\"amount\":%d}}",
                sep, i, i, i % 1000, i % 7, i * 3);
    }
    if (fmt != FMT_CSV)
        BENCH_SB_APPEND(buf, off, cap, "%s", fmt == FMT_DICT ? "}" : "]");
    if (off + 1 >= cap) return -1;
    if (!path) {
        BENCH_SB_APPEND(buf, off, cap, "%s}", fmt == FMT_CSV ? "\"" : "");
        return off + 1 < cap ? 0 : -1;
    }
    FILE *f = fopen(path, "w");
    if (!f) return -1;
    int bad = fwrite(buf, 1, off, f) != off;
    if (fclose(f) != 0 || bad) return -1;
    off = 0;
    BENCH_SB_APPEND(buf, off, cap,
        "{\"mode\":\"%s\",\"dir\":\"default\",\"object\":\"%s\",\"file\":\"%s\"}",
        mode, obj, path);
    return off + 1 < cap ? 0 : -1;
}

typedef struct {
    ShardDb *db;
    const char *obj, *root;
    int chunk, nchunks, fmt, from_file;
    size_t cap;
    uint64_t *ns;              /* one sample per chunk */
    atomic_int next, fail;
} Load;

typedef struct { Load *load; int id; pthread_t th; } Caller;

static void *caller_main(void *arg) {
    Caller *c = arg;
    Load *l = c->load;
    char *body = malloc(l->cap), path[1100];
    snprintf(path, sizeof path, "%s/request-%d.tmp", l->root, c->id);
    if (!body) atomic_store(&l->fail, 1);
    while (!atomic_load(&l->fail)) {
        int k = atomic_fetch_add(&l->next, 1);
        if (k >= l->nchunks) break;
        if (build_chunk(body, l->cap, l->obj, k * l->chunk, l->chunk, l->fmt,
                        l->from_file ? path : NULL) != 0) {
            atomic_store(&l->fail, 1);
            break;
        }
        uint64_t t0 = bench_now_ns();
        if (run_q(l->db, body)) atomic_store(&l->fail, 1);
        l->ns[k] = bench_now_ns() - t0;
    }
    free(body);
    return NULL;
}

extern size_t g_typed_bulk_parallel_min_bytes;   /* typed_bulk_insert.h */

static double cpu_us(void) {
    struct rusage u;
    getrusage(RUSAGE_SELF, &u);
    return (double)(u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1e6 +
           (double)(u.ru_utime.tv_usec + u.ru_stime.tv_usec);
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

    e = getenv("SHARD_BENCH_FORMAT");
    int fmt = FMT_DICT;
    if (e && !strcmp(e, "json-array")) fmt = FMT_ARRAY;
    else if (e && !strcmp(e, "csv")) fmt = FMT_CSV;
    else if (e && *e && strcmp(e, "json-dict")) {
        fprintf(stderr, "bench-bulk-insert: unknown SHARD_BENCH_FORMAT %s\n", e);
        return 1;
    }
    e = getenv("SHARD_BENCH_SOURCE");
    int from_file = e && !strcmp(e, "file");
    if (e && *e && !from_file && strcmp(e, "inline")) {
        fprintf(stderr, "bench-bulk-insert: unknown SHARD_BENCH_SOURCE %s\n", e);
        return 1;
    }
    e = getenv("SHARD_BENCH_CALLERS");
    int callers = e ? atoi(e) : 1;
    if (callers < 1 || callers > 64) callers = 1;

    e = getenv("SHARD_BENCH_PARALLEL");
    if (e && !strcmp(e, "off")) g_typed_bulk_parallel_min_bytes = (size_t)-1;
    else if (e && atol(e) > 0) g_typed_bulk_parallel_min_bytes = (size_t)atol(e);   /* bytes */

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
    uint64_t *ns = calloc((size_t)nchunks, sizeof(uint64_t));
    uint64_t *buf = malloc((size_t)nchunks * sizeof(uint64_t));
    if (!ns || !buf) fail = 1;
    const char *objs[2] = {"flat", "ind"};
    const char *labels[2] = {"binsert_flat", "binsert_ind"};
    for (int o = 0; o < 2 && !fail; o++) {
        BenchHist h;
        bench_hist_init(&h, buf, (size_t)nchunks);
        Load load = {db, objs[o], root, chunk, nchunks, fmt, from_file, cap, ns, 0, 0};
        Caller cl[64];
        int started = 0;
        double cpu0 = cpu_us();
        for (; started < callers && !fail; started++) {
            cl[started] = (Caller){&load, started, 0};
            if (pthread_create(&cl[started].th, NULL, caller_main, &cl[started])) {
                fail = 1;
                break;
            }
        }
        for (int t = 0; t < started; t++) pthread_join(cl[t].th, NULL);
        fail |= atomic_load(&load.fail);
        double cpu = (cpu_us() - cpu0) / nchunks;   /* includes building the request */
        for (int c = 0; c < nchunks && !fail; c++) bench_hist_add(&h, ns[c]);
        if (!fail) report(labels[o], &h, chunk);
        if (!fail) printf("  %s_cpu   N=%d  median=%8.1f us   p90=%8.1f us\n",
                          labels[o], nchunks, cpu, cpu);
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
    free(ns); free(buf);
    shard_db_close(db);
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    return fail ? 1 : 0;
}

TEST_REGISTER("bench-bulk-insert", bench_bulk_insert_run)
