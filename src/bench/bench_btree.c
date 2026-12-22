/* src/bench/bench_btree.c — standalone B+ tree write micro-benchmark
 *
 * Daemon-free, network-free. Opens a ShardDb on a scratch root (the btree
 * cache lives on it), builds a pre-existing tree with btree_bulk_build, then
 * times the btree write paths per operation / per window:
 *
 *   rinsert      one btree_insert, random key order, no sync (CPU only)
 *   rdelete      one btree_delete, random key order, no sync
 *   wsyncW       W random inserts followed by one btree_sync_path (one window)
 *   wclustW      W adjacent-key inserts (many edits per page) + one sync
 *   bmergesmall  btree_bulk_merge of a batch far smaller than the tree
 *                (point-insert branch: existing > 16x batch and > 1000)
 *   bmergelarge  btree_bulk_merge of a batch comparable to the tree
 *                (extract + rebuild branch)
 *
 * Output lines match scripts/bench-ab.py:
 *     "  <phase>  N=<n>  median= <x> us   p90= <y> us"
 * (phase names are [A-Za-z0-9_] only: bench-ab.py silently drops others).
 *
 * IMPORTANT: run it on the filesystem you care about. /tmp is usually tmpfs
 * (fdatasync is free there, mmap write-fault and writeback costs do not
 * show). The scratch root is ALWAYS <base>/shard-bench-btree, where <base> is
 * $SHARD_BENCH_DIR or $HOME/.cache; that subdirectory (never <base> itself)
 * is deleted before and after the run.
 *
 * Env: SHARD_BENCH_ONLY (comma list of phase groups to run: point, window, merge;
 *      default all; for profiling one group at a time),
 *      SHARD_BENCH_COUNT (ops per phase, default 3000),
 *      SHARD_BENCH_PRE (entries already in the tree, default 200000),
 *      SHARD_BENCH_DIR, SHARDKV_BULK_RATIO (read by btree_bulk_merge; unset
 *      it for comparable runs).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <limits.h>
#include <sys/stat.h>
#include "shard_db.h"
#include "btree.h"
#include "bench_stats.h"
#include "test_runner.h"

static int bb_mkdir_p(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s", path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p != '/') continue;
        *p = 0;
        if (mkdir(tmp, 0755) != 0 && access(tmp, F_OK) != 0) return -1;
        *p = '/';
    }
    return (mkdir(tmp, 0755) != 0 && access(tmp, F_OK) != 0) ? -1 : 0;
}

static void bb_quiet_log(int type, const char *msg, void *ud) {
    (void)ud;
    if (type == SHARD_DB_LOG_ERROR) fputs(msg, stderr);
}

static uint64_t bb_rng = 0x9E3779B97F4A7C15ull;
static uint64_t bb_next(void) {
    bb_rng ^= bb_rng << 13; bb_rng ^= bb_rng >> 7; bb_rng ^= bb_rng << 17;
    return bb_rng;
}

static void bb_hash(uint64_t id, uint8_t h[BT_HASH_SIZE]) {
    uint64_t a = id * 0x9E3779B97F4A7C15ull, b = (id ^ 0xD6E8FEB86659FD93ull) * 0xC2B2AE3D27D4EB4Full;
    memcpy(h, &a, 8);
    memcpy(h + 8, &b, 8);
}

static int bb_cmp_d(const void *a, const void *b) {
    double x = *(const double *)a, y = *(const double *)b;
    return x < y ? -1 : x > y;
}

static void bb_report(const char *phase, double *us, int n) {
    if (n <= 0) return;
    qsort(us, (size_t)n, sizeof *us, bb_cmp_d);
    printf("  %-10s  N=%d  median= %.1f us   p90= %.1f us\n", phase, n, us[n / 2], us[(n * 9) / 10]);
}

static void bb_key(char *k, size_t cap, uint64_t id) { snprintf(k, cap, "key-%010llu", (unsigned long long)id); }

/* One window: W inserts (random or clustered), then one btree_sync_path. */
static int bb_window_phase(const char *name, const char *path, int windows, int W, int clustered,
                           uint64_t *next_id, uint64_t universe) {
    double *us = malloc((size_t)windows * sizeof *us);
    if (!us) return -1;
    for (int w = 0; w < windows; w++) {
        uint64_t base = clustered ? (bb_next() % universe) : 0;
        uint64_t t0 = bench_now_ns();
        for (int i = 0; i < W; i++) {
            uint64_t id = clustered ? (universe + (*next_id)++ * 1) : (universe + (*next_id)++);
            char k[24]; uint8_t h[BT_HASH_SIZE];
            /* clustered: new keys sort right after one random existing key so a window
               hits few pages; random: key suffix scrambled so each lands on its own leaf. */
            if (clustered) snprintf(k, sizeof k, "key-%010llu~%06d", (unsigned long long)base, i);
            else bb_key(k, sizeof k, (bb_next() % universe));
            bb_hash(id, h);
            if (btree_insert(path, k, strlen(k), h) != 0) { free(us); return -1; }
        }
        if (btree_sync_path(path) != 0) { free(us); return -1; }
        us[w] = (double)(bench_now_ns() - t0) / 1e3;
    }
    bb_report(name, us, windows);
    free(us);
    return 0;
}

static int bb_want(const char *group) {
    const char *o = getenv("SHARD_BENCH_ONLY");
    return !o || !*o || strstr(o, group) != NULL;
}

static int bench_btree_run(void) {
    const char *cnt = getenv("SHARD_BENCH_COUNT");
    int N = cnt ? atoi(cnt) : 3000;
    if (N <= 0) N = 3000;
    const char *pre_s = getenv("SHARD_BENCH_PRE");
    int PRE = pre_s ? atoi(pre_s) : 200000;
    if (PRE < 2000) PRE = 2000;
    int windows = N / 10 < 30 ? 30 : N / 10;

    const char *base = getenv("SHARD_BENCH_DIR");
    char basebuf[PATH_MAX];
    if (!base || !*base) {
        snprintf(basebuf, sizeof basebuf, "%s/.cache", getenv("HOME") ? getenv("HOME") : "/tmp");
        base = basebuf;
    }
    char root[PATH_MAX];
    snprintf(root, sizeof root, "%s/shard-bench-btree", base);
    if (!bench_path_safe(root)) { fprintf(stderr, "bench-btree: unsafe path %s\n", root); return 1; }
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    if (bb_mkdir_p(root) != 0) { fprintf(stderr, "bench-btree: mkdir %s failed\n", root); return 1; }

    printf("======================================\n");
    printf("  btree write microbenchmark (N=%d, pre-existing=%d)\n", N, PRE);
    printf("  dir: %s\n", root);
    printf("======================================\n");

    shard_db_set_log_handler_global(bb_quiet_log, NULL);
    ShardDb *db = shard_db_open(root);
    if (!db) { fprintf(stderr, "bench-btree: shard_db_open failed\n"); return 1; }

    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/bench.idx", root);

    /* Pre-existing sorted tree. */
    BtEntry *ents = calloc((size_t)PRE, sizeof(BtEntry));
    char *strs = calloc((size_t)PRE, 24);
    if (!ents || !strs) { fprintf(stderr, "bench-btree: OOM\n"); shard_db_close(db); return 1; }
    for (int i = 0; i < PRE; i++) {
        char *k = strs + (size_t)i * 24;
        bb_key(k, 24, (uint64_t)i);
        ents[i].value = k;
        ents[i].vlen = strlen(k);
        bb_hash((uint64_t)i, ents[i].hash);
    }
    if (btree_bulk_build(path, ents, (size_t)PRE) != 0) {
        fprintf(stderr, "bench-btree: bulk_build failed\n");
        shard_db_close(db);
        return 1;
    }
    if (btree_sync_path(path) != 0) { fprintf(stderr, "bench-btree: sync failed\n"); shard_db_close(db); return 1; }
    uint64_t universe = (uint64_t)PRE, next_id = 0;
    int rc = 0;

    /* rinsert / rdelete: per-op CPU + page edit, no sync. */
    if (bb_want("point")) {
        double *us = malloc((size_t)N * sizeof *us);
        if (!us) { rc = 1; goto done; }
        for (int i = 0; i < N; i++) {
            char k[24]; uint8_t h[BT_HASH_SIZE];
            bb_key(k, sizeof k, bb_next() % universe);
            bb_hash(universe + next_id++, h);
            uint64_t t0 = bench_now_ns();
            if (btree_insert(path, k, strlen(k), h) != 0) { rc = 1; break; }
            us[i] = (double)(bench_now_ns() - t0) / 1e3;
        }
        if (!rc) bb_report("rinsert", us, N);
        if (!rc) {
            for (int i = 0; i < N; i++) {
                /* delete a pre-existing entry: key i*stride, hash for that id */
                uint64_t id = (uint64_t)((bb_next() % (uint64_t)PRE));
                char k[24]; uint8_t h[BT_HASH_SIZE];
                bb_key(k, sizeof k, id);
                bb_hash(id, h);
                uint64_t t0 = bench_now_ns();
                (void)btree_delete(path, k, strlen(k), h);
                us[i] = (double)(bench_now_ns() - t0) / 1e3;
            }
            bb_report("rdelete", us, N);
        }
        free(us);
        if (rc) goto done;
        (void)btree_sync_path(path);
    }

    /* Window phases: W edits then one fdatasync. */
    if (bb_want("window")) {
        static const int Ws[] = {1, 8, 64, 512};
        for (size_t i = 0; i < sizeof Ws / sizeof Ws[0]; i++) {
            char nm[16];
            snprintf(nm, sizeof nm, "wsync%d", Ws[i]);
            if (bb_window_phase(nm, path, windows, Ws[i], 0, &next_id, universe) != 0) { rc = 1; goto done; }
        }
        static const int Cs[] = {8, 64, 512};
        for (size_t i = 0; i < sizeof Cs / sizeof Cs[0]; i++) {
            char nm[16];
            snprintf(nm, sizeof nm, "wclust%d", Cs[i]);
            if (bb_window_phase(nm, path, windows, Cs[i], 1, &next_id, universe) != 0) { rc = 1; goto done; }
        }
    }

    /* btree_bulk_merge: small batch (point-insert branch) and large batch (rebuild branch). */
    if (bb_want("merge")) {
        static const struct { const char *name; int batch; int reps; } m[] = {
            {"bmergesmall", 200, 20}, {"bmergelarge", 0, 3}};
        for (int mi = 0; mi < 2; mi++) {
            int batch = m[mi].batch ? m[mi].batch : PRE / 2;
            int reps = m[mi].reps;
            BtEntry *be = calloc((size_t)batch, sizeof *be);
            char *bs = calloc((size_t)batch, 24);
            double *us = malloc((size_t)reps * sizeof *us);
            if (!be || !bs || !us) { free(be); free(bs); free(us); rc = 1; goto done; }
            for (int r = 0; r < reps; r++) {
                for (int i = 0; i < batch; i++) {
                    char *k = bs + (size_t)i * 24;
                    bb_key(k, 24, bb_next() % universe);
                    be[i].value = k; be[i].vlen = strlen(k);
                    bb_hash(universe + next_id++, be[i].hash);
                }
                uint64_t t0 = bench_now_ns();
                int mrc = btree_bulk_merge(path, be, (size_t)batch);
                if (mrc != 0) { fprintf(stderr, "bench-btree: bulk_merge rc=%d\n", mrc); rc = 1; break; }
                if (btree_sync_path(path) != 0) { rc = 1; break; }
                us[r] = (double)(bench_now_ns() - t0) / 1e3;
            }
            if (!rc) bb_report(m[mi].name, us, reps);
            free(be); free(bs); free(us);
            if (rc) goto done;
        }
    }

done:
    free(ents);
    free(strs);
    shard_db_close(db);
    { char *argv[] = {"rm", "-rf", root, NULL}; bench_safe_exec(argv); }
    printf("======================================\n");
    printf("  btree microbenchmark %s\n", rc ? "FAILED" : "complete");
    printf("======================================\n");
    return rc;
}

TEST_REGISTER("bench-btree", bench_btree_run);
