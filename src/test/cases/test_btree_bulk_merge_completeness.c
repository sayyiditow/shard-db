/* src/test/cases/test_btree_bulk_merge_completeness.c
 *
 * Slice-8 FC-13: after two large bulk merges into one btree file, indexed
 * lookups returned fewer entries than were inserted (values with long
 * duplicate runs lost entries; only `reindex` repaired it). This drives
 * btree_bulk_merge directly with the shape seen on the wire (two batches
 * of ~12.5k entries over 1000 distinct 4-byte values, random 16-byte
 * hashes) and compares every value's search count and the full range walk
 * with the inserted multiset.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "btree.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define NVALS 1000

static int g_count;
static int count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h; (void)ctx;
    g_count++;
    return 0;
}

/* Order check for the full leaf-chain walk: (value, hash) must never decrease. */
static int g_ord_n, g_ord_bad, g_ord_have;
static char g_ord_pv[64]; static size_t g_ord_pl; static uint8_t g_ord_ph[BT_HASH_SIZE];
static int order_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)ctx;
    g_ord_n++;
    if (g_ord_have) {
        size_t m = vl < g_ord_pl ? vl : g_ord_pl;
        int c = memcmp(g_ord_pv, v, m);
        if (c == 0) c = g_ord_pl < vl ? -1 : g_ord_pl > vl ? 1 : memcmp(g_ord_ph, h, BT_HASH_SIZE);
        if (c > 0) g_ord_bad++;
    }
    memcpy(g_ord_pv, v, vl < sizeof(g_ord_pv) ? vl : sizeof(g_ord_pv));
    g_ord_pl = vl; memcpy(g_ord_ph, h, BT_HASH_SIZE); g_ord_have = 1;
    return 0;
}

static uint64_t g_lcg = 88172645463325252ULL;
static uint64_t lcg(void) {
    g_lcg = g_lcg * 6364136223846793005ULL + 1442695040888963407ULL;
    return g_lcg >> 11;
}

static void make_batch(BtEntry *e, char (*vals)[4], size_t n, int *expect) {
    for (size_t i = 0; i < n; i++) {
        uint32_t v = (uint32_t)(lcg() % NVALS);
        expect[v]++;
        uint32_t be = (v ^ 0x80000000u);
        vals[i][0] = (char)(be >> 24); vals[i][1] = (char)(be >> 16);
        vals[i][2] = (char)(be >> 8);  vals[i][3] = (char)be;
        e[i].value = vals[i];
        e[i].vlen = 4;
        for (int k = 0; k < BT_HASH_SIZE; k += 8) {
            uint64_t r = lcg();
            memcpy(e[i].hash + k, &r, 8);
        }
    }
}

static int run_shape(size_t batch, int nbatches, const char *label) {
    char tmpl[] = "/tmp/shard-db-bt-complete-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return 1; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 4];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);

    int expect[NVALS] = {0};
    BtEntry *e = malloc(batch * sizeof(BtEntry));
    char (*vals)[4] = malloc(batch * 4);
    for (int b = 0; b < nbatches; b++) {
        make_batch(e, vals, batch, expect);
        char what[96];
        snprintf(what, sizeof(what), "%s: merge %d", label, b);
        int mrc = btree_bulk_merge(path, e, batch); if (mrc != 0) fprintf(stderr, "  merge rc=%d errno=%d (%s)\n", mrc, errno, strerror(errno)); ASSERT_EQ_INT(mrc, 0, what);
    }
    int bad = 0, shown = 0;
    for (uint32_t v = 0; v < NVALS; v++) {
        uint32_t be = v ^ 0x80000000u;
        char key[4] = {(char)(be >> 24), (char)(be >> 16), (char)(be >> 8), (char)be};
        g_count = 0;
        btree_search(path, key, 4, count_cb, NULL);
        if (g_count != expect[v]) {
            bad++;
            if (shown++ < 5)
                fprintf(stderr, "  %s: value %u indexed %d expected %d\n", label, v, g_count, expect[v]);
        }
    }
    char what[96];
    snprintf(what, sizeof(what), "%s: every value's entry count matches (%d wrong)", label, bad);
    ASSERT_EQ_INT(bad, 0, what);
    g_count = 0;
    { char lo[4] = {(char)0x80,0,0,0}, hi[4] = {(char)0x80,0,(char)0x03,(char)0xff}; btree_range(path, lo, 4, hi, 4, count_cb, NULL); }
    int total = 0;
    for (int v = 0; v < NVALS; v++) total += expect[v];
    snprintf(what, sizeof(what), "%s: full walk sees every entry (%d of %d)", label, g_count, total);
    ASSERT_EQ_INT(g_count, total, what);
    g_ord_n = g_ord_bad = g_ord_have = 0;
    { char lo[4] = {(char)0x80,0,0,0}, hi[4] = {(char)0x80,0,(char)0x03,(char)0xff}; btree_range(path, lo, 4, hi, 4, order_cb, NULL); }
    snprintf(what, sizeof(what), "%s: leaf-chain walk is in (value,hash) order (%d out-of-order steps)", label, g_ord_bad);
    ASSERT_EQ_INT(g_ord_bad, 0, what);
    free(e); free(vals);
    unlink(path);
    return 0;
}

/* Randomised merge sequence: sizes straddle the rebuild/insert-batch ratio so
   both strategies and their hand-offs are exercised on one file. The tree is
   checked for order and per-value completeness after every merge. */
static int fuzz_sequence(uint64_t seed, int steps) {
    char tmpl[] = "/tmp/shard-db-bt-fuzz-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return 1; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 4];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);
    g_lcg = seed;
    static const size_t sizes[] = {50, 128, 500, 1024, 2048, 3000, 6000, 12500};
    int expect[NVALS] = {0};
    BtEntry *e = malloc(13000 * sizeof(BtEntry));
    char (*vals)[4] = malloc(13000 * 4);
    for (int st = 0; st < steps; st++) {
        size_t n = sizes[lcg() % (sizeof(sizes) / sizeof(sizes[0]))];
        make_batch(e, vals, n, expect);
        int mrc = btree_bulk_merge(path, e, n);
        char what[128];
        snprintf(what, sizeof(what), "fuzz seed %llu step %d (batch %zu): merge ok", (unsigned long long)seed, st, n);
        ASSERT_EQ_INT(mrc, 0, what);
        g_ord_n = g_ord_bad = g_ord_have = 0;
        { char lo[4] = {(char)0x80,0,0,0}, hi[4] = {(char)0x80,0,(char)0x03,(char)0xff}; btree_range(path, lo, 4, hi, 4, order_cb, NULL); }
        int total = 0;
        for (int v = 0; v < NVALS; v++) total += expect[v];
        int bad = 0;
        for (uint32_t v = 0; v < NVALS && !bad; v++) {
            uint32_t be = v ^ 0x80000000u;
            char key[4] = {(char)(be >> 24), (char)(be >> 16), (char)(be >> 8), (char)be};
            g_count = 0;
            btree_search(path, key, 4, count_cb, NULL);
            if (g_count != expect[v]) bad = 1;
        }
        if (g_ord_bad || g_ord_n != total || bad) {
            snprintf(what, sizeof(what), "fuzz seed %llu step %d (batch %zu): order_bad=%d walked=%d expected=%d search_mismatch=%d",
                     (unsigned long long)seed, st, n, g_ord_bad, g_ord_n, total, bad);
            ASSERT_TRUE(0, what);
            break;
        }
    }
    free(e); free(vals);
    unlink(path);
    return 0;
}

static int check_tree(const char *path, int *expect, const char *label, int step) {
    g_ord_n = g_ord_bad = g_ord_have = 0;
    { char lo[4] = {(char)0x80,0,0,0}, hi[4] = {(char)0x80,0,(char)0x03,(char)0xff}; btree_range(path, lo, 4, hi, 4, order_cb, NULL); }
    int total = 0, bad = 0;
    for (int v = 0; v < NVALS; v++) total += expect[v];
    for (uint32_t v = 0; v < NVALS && !bad; v++) {
        uint32_t be = v ^ 0x80000000u;
        char key[4] = {(char)(be >> 24), (char)(be >> 16), (char)(be >> 8), (char)be};
        g_count = 0;
        btree_search(path, key, 4, count_cb, NULL);
        if (g_count != expect[v]) bad = 1;
    }
    char what[160];
    snprintf(what, sizeof(what), "%s step %d: order_bad=%d walked=%d expected=%d search_mismatch=%d", label, step, g_ord_bad, g_ord_n, total, bad);
    ASSERT_TRUE(!g_ord_bad && g_ord_n == total && !bad, what);
    return g_ord_bad || g_ord_n != total || bad;
}

/* Pure insert-batch growth (no rebuild): isolates the splice path. */
static int insert_batch_growth(size_t first, size_t each, int steps, const char *label) {
    char tmpl[] = "/tmp/shard-db-bt-ib-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return 1; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 4];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);
    int expect[NVALS] = {0};
    size_t cap = first > each ? first : each;
    BtEntry *e = malloc(cap * sizeof(BtEntry));
    char (*vals)[4] = malloc(cap * 4);
    make_batch(e, vals, first, expect);
    ASSERT_EQ_INT(btree_bulk_merge(path, e, first), 0, "seed build");
    if (check_tree(path, expect, label, -1)) goto out;
    for (int st = 0; st < steps; st++) {
        make_batch(e, vals, each, expect);
        ASSERT_EQ_INT(btree_insert_batch(path, e, each), 0, "insert batch");
        if (check_tree(path, expect, label, st)) break;
    }
out:
    free(e); free(vals);
    unlink(path);
    return 0;
}

/* Bulk-build leaf-count sweep. A level whose child count is one more than a
   multiple of the page fan-out leaves its last parent holding only a leftmost
   pointer (count 0); the builders must still link it. Sweeping the entry
   count walks the leaf count across that boundary for every fan-out. */
static int count_sweep_check(const char *path, int *expect, const char *label, size_t n) {
    char what[160];
    snprintf(what, sizeof(what), "%s n=%zu", label, n);
    return check_tree(path, expect, what, 0);
}

/* Entry counts straddling the points where a level's child count is 1 mod the
   fan-out (about 147 and 293 leaves for 4-byte values at 4 KiB pages, i.e.
   n of roughly 28k and 56k), stepping by less than one leaf (~190 entries). */
static size_t sweep_next(size_t n) {
    if (n < 27000) return 27000;
    if (n < 29000) return n + 100;
    if (n < 55000) return 55000;
    return n + 100;
}
#define SWEEP_END 57000

static void build_count_sweep(void) {
    char tmpl[] = "/tmp/shard-db-bt-sweep-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 16];
    const size_t cap = 62000;
    BtEntry *e = malloc(cap * sizeof(BtEntry));
    char (*vals)[4] = malloc(cap * 4);
    for (size_t n = 20000; n <= SWEEP_END; n = sweep_next(n)) {
        int expect[NVALS] = {0};
        snprintf(path, sizeof(path), "%s.%zu.idx", tmpl, n);
        unlink(path);
        g_lcg = 12345 + n;
        make_batch(e, vals, n, expect);
        ASSERT_EQ_INT(btree_bulk_merge(path, e, n), 0, "sweep build");
        int bad = count_sweep_check(path, expect, "bulk build sweep", n);
        if (!bad) {
            /* Searches also walk the leaf chain, so an unlinked last subtree
               only shows once inserts route into it: grow the tree and
               re-check order and completeness. */
            make_batch(e, vals, 4000, expect);
            ASSERT_EQ_INT(btree_insert_batch(path, e, 4000), 0, "sweep insert batch");
            bad = count_sweep_check(path, expect, "bulk build sweep + inserts", n);
        }
        unlink(path);
        if (bad) break;
    }
    free(e); free(vals);
}

/* The streaming builder (reindex path) shares the internal-level logic. Feed
   it entries in (value, hash) order, as the spill-merge does. */
static int be_cmp(const void *a, const void *b) {
    const BtEntry *x = a, *y = b;
    int c = memcmp(x->value, y->value, 4);
    return c ? c : memcmp(x->hash, y->hash, BT_HASH_SIZE);
}

static void stream_count_sweep(void) {
    char tmpl[] = "/tmp/shard-db-bt-ssweep-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 16];
    const size_t cap = 62000;
    BtEntry *e = malloc(cap * sizeof(BtEntry));
    char (*vals)[4] = malloc(cap * 4);
    for (size_t n = 20000; n <= SWEEP_END; n = sweep_next(n)) {
        int expect[NVALS] = {0};
        snprintf(path, sizeof(path), "%s.%zu.idx", tmpl, n);
        unlink(path);
        g_lcg = 777 + n;
        make_batch(e, vals, n, expect);
        qsort(e, n, sizeof(BtEntry), be_cmp);
        BtStreamBuilder *b = bt_stream_build_open(path);
        ASSERT_NOT_NULL(b, "stream open");
        if (!b) break;
        int ok = 1;
        for (size_t i = 0; i < n && ok; i++)
            ok = bt_stream_build_add(b, e[i].value, e[i].vlen, e[i].hash) == 0;
        ASSERT_TRUE(ok, "stream add");
        ASSERT_EQ_INT(bt_stream_build_finish(b), BT_PUBLISH_OK, "stream finish");
        int bad = count_sweep_check(path, expect, "stream build sweep", n);
        if (!bad) {
            /* As for the bulk build: only inserts expose an unlinked tail. */
            make_batch(e, vals, 4000, expect);
            ASSERT_EQ_INT(btree_insert_batch(path, e, 4000), 0, "stream sweep insert batch");
            bad = count_sweep_check(path, expect, "stream build sweep + inserts", n);
        }
        unlink(path);
        if (bad) break;
    }
    free(e); free(vals);
}

/* Variable-length separators: a few ~500-byte values among many short ones make
   internal-page entries differ ~20x in size, so an entry-count split point can
   leave one half too full for the separator inserted after it. Every inserted
   (value, hash) must stay reachable by search, and the leaf chain ordered. */
#define VL_LONG 500
static uint8_t g_find_hash[BT_HASH_SIZE]; static int g_find_hit;
static int find_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)ctx;
    if (memcmp(h, g_find_hash, BT_HASH_SIZE) == 0) g_find_hit = 1;
    return 0;
}
static char g_vp[VL_LONG + 8]; static size_t g_vpl; static uint8_t g_vph[BT_HASH_SIZE];
static int g_vhave, g_vbad;
static int vl_order_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)ctx;
    if (g_vhave) {
        size_t m = vl < g_vpl ? vl : g_vpl;
        int c = memcmp(g_vp, v, m);
        if (c == 0) c = g_vpl < vl ? -1 : g_vpl > vl ? 1 : memcmp(g_vph, h, BT_HASH_SIZE);
        if (c > 0) g_vbad++;
    }
    memcpy(g_vp, v, vl); g_vpl = vl; memcpy(g_vph, h, BT_HASH_SIZE); g_vhave = 1;
    return 0;
}

static void variable_length_growth(uint64_t seed) {
    char tmpl[] = "/tmp/shard-db-bt-vl-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 4];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);
    g_lcg = seed;
    enum { N = 6000, STEP = 300 };
    static char vbuf[N][VL_LONG];
    static BtEntry ent[N];
    for (int i = 0; i < N; i++) {
        int is_long = (lcg() % 10) < 2;
        size_t l = is_long ? (size_t)(VL_LONG - (int)(lcg() % 8)) : 3 + lcg() % 4;
        for (size_t k = 0; k < l; k++) vbuf[i][k] = (char)(1 + lcg() % 250);

        ent[i].value = vbuf[i]; ent[i].vlen = l;
        for (int k = 0; k < BT_HASH_SIZE; k += 8) { uint64_t r = lcg(); memcpy(ent[i].hash + k, &r, 8); }
    }
    for (int off = 0; off < N; off += STEP) {
        int rc = btree_insert_batch(path, ent + off, STEP);
        ASSERT_EQ_INT(rc, 0, "variable-length insert batch");
        if (rc != 0) break;
    }
    int missing = 0;
    for (int i = 0; i < N; i++) {
        memcpy(g_find_hash, ent[i].hash, BT_HASH_SIZE); g_find_hit = 0;
        btree_search(path, ent[i].value, ent[i].vlen, find_cb, NULL);
        if (!g_find_hit) missing++;
    }
    char what[96];
    snprintf(what, sizeof(what), "variable-length growth seed %llu: %d of %d entries unreachable by search", (unsigned long long)seed, missing, N);
    ASSERT_EQ_INT(missing, 0, what);
    char lo[1] = {0}, hi[VL_LONG + 8]; memset(hi, 0xff, sizeof(hi));
    g_vhave = g_vbad = 0;
    btree_range(path, lo, 1, hi, sizeof(hi), vl_order_cb, NULL);
    snprintf(what, sizeof(what), "variable-length growth seed %llu: leaf chain ordered (%d bad)", (unsigned long long)seed, g_vbad);
    ASSERT_EQ_INT(g_vbad, 0, what);
    unlink(path);
}

static int test_btree_bulk_merge_completeness_run(void) {
    insert_batch_growth(12500, 500, 40, "build 12.5k then insert_batch 500");
    insert_batch_growth(2000, 100, 100, "build 2k then insert_batch 100");
    insert_batch_growth(60, 100, 150, "build 60 then insert_batch 100 (many splits)");
    for (uint64_t sd = 1; sd <= 6; sd++) fuzz_sequence(sd * 7919ULL, 24);
    run_shape(12500, 2, "2x12.5k");
    run_shape(25000, 2, "2x25k");
    run_shape(5000, 6, "6x5k");
    run_shape(12500, 1, "single 12.5k build");
    for (uint64_t sd = 1; sd <= 4; sd++) variable_length_growth(sd * 104729ULL);
    build_count_sweep();
    stream_count_sweep();
    bt_cache_shutdown();
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-btree-bulk-merge-completeness", test_btree_bulk_merge_completeness_run)

