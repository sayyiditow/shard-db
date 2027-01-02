/* Self-heal stage 1: btree_verify_file.
 *
 *   test-btheal-verify-clean      clean trees verify OK (multi-level, empty, after deletes)
 *   test-btheal-verify-corrupt    targeted corruptions are DAMAGED; a wrong entry_count is
 *                                 COUNTERS and is fixed in place
 *   test-btheal-verify-tears      every subset of the pages a split changes either verifies
 *                                 DAMAGED or reads exactly the before-set or the after-set
 *
 * In-process, own tmp dir, removes what it creates. The tmp dir is not under any schema
 * object, so nothing but the verifier looks at these files.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "btree.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* Darwin has no EUCLEAN; btree.c maps it to EIO there. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif

#define KEYLEN 180   /* long keys: few entries per page, so height 3 is reachable */

static void mk_key(char *k, uint32_t id) {
    memset(k, 'p', KEYLEN);
    snprintf(k, 12, "k%010u", id);
    k[11] = 'p';
}
static void mk_hash(uint8_t h[16], uint32_t id) {
    memset(h, 0, 16);
    memcpy(h, &id, 4);
    h[15] = (uint8_t)(id * 7 + 1);
}

static char g_dir[] = "/tmp/shard-db-btheal-verify-XXXXXX";
static char g_path[PATH_MAX];

static int setup(const char *name) {
    snprintf(g_dir, sizeof g_dir, "/tmp/shard-db-btheal-verify-XXXXXX");
    if (!mkdtemp(g_dir)) return -1;
    snprintf(g_path, sizeof g_path, "%s/%s.idx", g_dir, name);
    return 0;
}
static void teardown(void) {
    btree_cache_invalidate(g_path);
    unlink(g_path);
    rmdir(g_dir);
}

static uint8_t *vt_read_file(size_t *len) {
    int fd = open(g_path, O_RDONLY);
    if (fd < 0) return NULL;
    struct stat st;
    if (fstat(fd, &st) != 0) { close(fd); return NULL; }
    uint8_t *b = malloc((size_t)st.st_size);
    if (!b || pread(fd, b, (size_t)st.st_size, 0) != st.st_size) { free(b); close(fd); return NULL; }
    close(fd);
    *len = (size_t)st.st_size;
    return b;
}

static int vt_write_at(uint64_t off, const void *buf, size_t n) {
    int fd = open(g_path, O_WRONLY);
    if (fd < 0) return -1;
    int ok = pwrite(fd, buf, n, (off_t)off) == (ssize_t)n;
    fsync(fd);
    close(fd);
    btree_cache_invalidate(g_path);
    return ok ? 0 : -1;
}

static bt_verify_result verify(int fix, BtVerifyReport *rep) {
    bt_verify_result r = BT_VERIFY_OK;
    BtVerifyReport local;
    int rc = btree_verify_file(g_path, fix, &r, rep ? rep : &local);
    return rc == 0 ? r : BT_VERIFY_DAMAGED;
}

static int build(uint32_t n) {
    for (uint32_t i = 0; i < n; i++) {
        char k[KEYLEN]; uint8_t h[16];
        /* scrambled order so splits happen all over the tree */
        uint32_t id = (uint32_t)(((uint64_t)i * 2654435761u) % 1000003u);
        mk_key(k, id); mk_hash(h, id);
        if (btree_insert(g_path, k, KEYLEN, h) != 0) return -1;
    }
    return btree_sync_path(g_path);
}

static int test_verify_clean(void) {
    ASSERT_EQ_INT(setup("clean"), 0, "tmp dir");
    ASSERT_EQ_INT(build(3000), 0, "build 3000 entries");
    BtVerifyReport rep;
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "multi-level tree verifies OK");
    ASSERT_EQ_INT((int)rep.live_entries, 3000, "walked count");
    ASSERT_EQ_INT((int)rep.orphan_pages, 0, "no orphan pages on a clean tree");

    /* deletes leave tombstones; counters stay consistent */
    for (uint32_t i = 0; i < 3000; i += 3) {
        char k[KEYLEN]; uint8_t h[16];
        uint32_t id = (uint32_t)(((uint64_t)i * 2654435761u) % 1000003u);
        mk_key(k, id); mk_hash(h, id);
        btree_delete(g_path, k, KEYLEN, h);
    }
    btree_sync_path(g_path);
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "tree with tombstones verifies OK");
    ASSERT_EQ_INT((int)rep.live_entries, 2000, "live count after deletes");
    teardown();

    /* empty tree: one insert then its delete */
    ASSERT_EQ_INT(setup("empty"), 0, "tmp dir");
    char k[KEYLEN]; uint8_t h[16];
    mk_key(k, 1); mk_hash(h, 1);
    ASSERT_EQ_INT(btree_insert(g_path, k, KEYLEN, h), 0, "insert");
    ASSERT_EQ_INT(btree_delete(g_path, k, KEYLEN, h), 0, "delete");
    btree_sync_path(g_path);
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "empty tree verifies OK");
    teardown();
    return 0;
}

static int test_verify_corrupt(void) {
    ASSERT_EQ_INT(setup("corrupt"), 0, "tmp dir");
    ASSERT_EQ_INT(build(2500), 0, "build");
    size_t flen;
    uint8_t *img = vt_read_file(&flen);
    ASSERT_NOT_NULL(img, "read the file");
    BtFileHeader *fh = (BtFileHeader *)img;
    const size_t PG = (size_t)bt_page_size;
    ASSERT_TRUE(fh->height >= 2, "height >= 2");
    uint32_t pc = fh->page_count;
    BtVerifyReport rep;

    /* wrong entry_count: COUNTERS, then fixed in place and verifies OK */
    uint64_t good = fh->entry_count, bad = good + 1;
    ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, entry_count), &bad, 8), 0, "plant entry_count+1");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_COUNTERS, "entry_count off by one is COUNTERS");
    ASSERT_EQ_INT(verify(1, &rep), BT_VERIFY_OK, "fix_counters repairs it");
    ASSERT_EQ_INT(rep.counters_fixed, 1, "report says counters fixed");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "stays fixed");
    ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, entry_count), &good, 8), 0, "restore");

    /* zeroed page that the tree references */
    uint8_t *zeros = calloc(1, PG);
    uint32_t victim = pc / 2;
    ASSERT_EQ_INT(vt_write_at((uint64_t)victim * PG, zeros, PG), 0, "zero a page");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "zeroed referenced page is DAMAGED");
    ASSERT_TRUE(rep.reason[0] != 0, "reason recorded");
    ASSERT_EQ_INT(vt_write_at((uint64_t)victim * PG, img + (size_t)victim * PG, PG), 0, "restore page");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "restored file verifies OK");

    /* root's first child id >= page_count */
    {
        uint32_t root = fh->root_page;
        uint8_t *rp = img + (size_t)root * PG;
        BtPageHeader *rh = (BtPageHeader *)rp;
        ASSERT_EQ_INT((int)rh->page_type, 0, "root is internal");
        uint16_t off = *(uint16_t *)(rp + sizeof(BtPageHeader));
        uint16_t dlen = (uint16_t)(*(uint16_t *)(rp + off) & 0x7FFF);
        uint64_t child_off = (uint64_t)root * PG + off + 2 + dlen - 4;
        uint32_t wild = pc + 5;
        ASSERT_EQ_INT(vt_write_at(child_off, &wild, 4), 0, "plant wild child");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "child id >= page_count is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(child_off, rp + off + 2 + dlen - 4, 4), 0, "restore child");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "restored");
    }

    /* leaf chain: find the first leaf and the second via next_leaf */
    {
        uint32_t first = 0;
        for (uint32_t id = 1; id < pc && !first; id++) {
            BtPageHeader *ph = (BtPageHeader *)(img + (size_t)id * PG);
            if (ph->page_type == 1 && ph->prev_leaf == 0) first = id;
        }
        ASSERT_TRUE(first != 0, "found the first leaf");
        BtPageHeader *fp = (BtPageHeader *)(img + (size_t)first * PG);
        uint32_t second = fp->next_leaf;
        ASSERT_TRUE(second != 0, "has a second leaf");
        /* next_leaf cycle back to itself */
        uint64_t nl_off = (uint64_t)first * PG + offsetof(BtPageHeader, next_leaf);
        ASSERT_EQ_INT(vt_write_at(nl_off, &first, 4), 0, "plant chain cycle");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "leaf chain cycle is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(nl_off, &second, 4), 0, "restore next_leaf");
        /* prev_leaf of the second leaf wrong */
        uint64_t pl_off = (uint64_t)second * PG + offsetof(BtPageHeader, prev_leaf);
        uint32_t wrong = 0;
        ASSERT_EQ_INT(vt_write_at(pl_off, &wrong, 4), 0, "plant wrong prev_leaf");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "prev_leaf mismatch is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(pl_off, &first, 4), 0, "restore prev_leaf");
    }

    /* an unreferenced leaf with entries: copy a real leaf into a page beyond the tree */
    {
        uint32_t src = 0;
        for (uint32_t id = 1; id < pc && !src; id++) {
            BtPageHeader *ph = (BtPageHeader *)(img + (size_t)id * PG);
            if (ph->page_type == 1 && ph->count >= 4) src = id;
        }
        ASSERT_TRUE(src != 0, "found a leaf to copy");
        /* grow the file by one page holding a copy, and bump page_count so the tree could
           reach it, but nothing references it */
        uint32_t new_pc = pc + 1;
        ASSERT_EQ_INT(vt_write_at((uint64_t)pc * PG, img + (size_t)src * PG, PG), 0, "append orphan page");
        ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, page_count), &new_pc, 4), 0, "page_count+1");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "unreferenced leaf with entries is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, page_count), &pc, 4), 0, "restore page_count");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "restored");
    }

    /* wrong last_leaf_page */
    {
        uint32_t good_last = fh->last_leaf_page, wrong = 1;
        ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, last_leaf_page), &wrong, 4), 0, "plant last_leaf_page");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "wrong last_leaf_page is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(offsetof(BtFileHeader, last_leaf_page), &good_last, 4), 0, "restore");
    }

    /* out-of-order keys: raise one digit of a leaf's first (anchor) entry above its successor.
       (Swapping two slot offsets is NOT used: prefix-compressed entries can then decode as
       plausible, sorted keys, which is the documented residual of a structural check.) */
    {
        uint32_t leaf = 0;
        for (uint32_t id = 1; id < pc && !leaf; id++) {
            BtPageHeader *ph = (BtPageHeader *)(img + (size_t)id * PG);
            if (ph->page_type == 1 && ph->count >= 4) leaf = id;
        }
        ASSERT_TRUE(leaf != 0, "found a leaf with >= 4 entries");
        uint8_t *lp = img + (size_t)leaf * PG;
        uint16_t off0 = *(uint16_t *)(lp + sizeof(BtPageHeader));
        uint64_t bo = (uint64_t)leaf * PG + off0 + 3 + 2;   /* suffix byte 2: second digit */
        uint8_t nine = '9', orig = lp[off0 + 3 + 2];
        ASSERT_TRUE(orig != '9', "digit can be raised");
        ASSERT_EQ_INT(vt_write_at(bo, &nine, 1), 0, "raise a digit of the first entry");
        ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_DAMAGED, "out-of-order leaf is DAMAGED");
        ASSERT_EQ_INT(vt_write_at(bo, &orig, 1), 0, "restore digit");
    }
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "fully restored file verifies OK");
    free(zeros);
    free(img);
    teardown();
    return 0;
}

/* FNV-1a over the ascending walk. */
typedef struct { uint64_t h; uint32_t n; } Seq;
static int seq_cb(const char *v, size_t vl, const uint8_t *hash, void *ctx) {
    Seq *s = ctx;
    for (size_t i = 0; i < vl; i++) { s->h ^= (uint8_t)v[i]; s->h *= 1099511628211ull; }
    for (int i = 0; i < 16; i++) { s->h ^= hash[i]; s->h *= 1099511628211ull; }
    s->n++;
    return 0;
}
static Seq walk(void) {
    Seq s = {1469598103934665603ull, 0};
    char lo[2] = {0, 0}, hi[KEYLEN + 2];
    memset(hi, 0xff, sizeof hi);
    btree_range(g_path, lo, 0, hi, sizeof hi, seq_cb, &s);
    return s;
}

static int cmp_u32(const void *a, const void *b) {
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return x < y ? -1 : x > y;
}
/* Expected sequence for the first n ids of the scrambled insert order (values sort by id). */
static Seq expect(uint32_t n) {
    uint32_t *ids = malloc(n * sizeof *ids);
    for (uint32_t i = 0; i < n; i++) ids[i] = (uint32_t)(((uint64_t)i * 2654435761u) % 1000003u);
    qsort(ids, n, sizeof *ids, cmp_u32);
    Seq s = {1469598103934665603ull, 0};
    for (uint32_t i = 0; i < n; i++) {
        char k[KEYLEN]; uint8_t h[16];
        mk_key(k, ids[i]); mk_hash(h, ids[i]);
        seq_cb(k, KEYLEN, h, &s);
    }
    free(ids);
    return s;
}

static int test_verify_tears(void) {
    ASSERT_EQ_INT(setup("tears"), 0, "tmp dir");
    const uint32_t N = 1600;
    const size_t PG = (size_t)bt_page_size;
    size_t plen = 0;
    uint8_t *prev = NULL;
    uint32_t split_cases = 0, bad_walks = 0, undetected = 0, internal_splits = 0;
    uint32_t prev_height = 1;

    for (uint32_t i = 0; i < N; i++) {
        char k[KEYLEN]; uint8_t h[16];
        uint32_t id = (uint32_t)(((uint64_t)i * 2654435761u) % 1000003u);
        mk_key(k, id); mk_hash(h, id);
        if (btree_insert(g_path, k, KEYLEN, h) != 0) { free(prev); prev = NULL; teardown(); ASSERT_TRUE(0, "insert"); return 0; }
        btree_sync_path(g_path);
        size_t len;
        uint8_t *cur = vt_read_file(&len);
        if (!cur) { free(prev); prev = NULL; teardown(); ASSERT_TRUE(0, "read after insert"); return 0; }
        if (prev) {
            uint32_t pp = (uint32_t)(plen / PG), cp = (uint32_t)(len / PG);
            uint32_t maxp = cp > pp ? cp : pp;
            uint32_t changed[64]; uint32_t nch = 0;
            for (uint32_t p = 0; p < maxp && nch < 64; p++) {
                int in_prev = p < pp, in_cur = p < cp;
                if (!in_cur) continue;
                if (!in_prev || memcmp(prev + (size_t)p * PG, cur + (size_t)p * PG, PG) != 0)
                    changed[nch++] = p;
            }
            /* a split = more than the leaf page and the header changed */
            if (nch >= 4) {
                uint32_t k8 = nch > 8 ? 8 : nch;     /* the rest keep their "after" version */
                BtFileHeader *cfh = (BtFileHeader *)cur;
                if (cfh->height > prev_height) internal_splits++;
                Seq before = expect(i), after = expect(i + 1);
                for (uint32_t mask = 0; mask < (1u << k8); mask++) {
                    uint8_t *mix = malloc(len);
                    memcpy(mix, cur, len);
                    /* start from "before" for pages in the subset-complement */
                    for (uint32_t b = 0; b < k8; b++) {
                        if (mask & (1u << b)) continue;     /* bit set = after version */
                        uint32_t p = changed[b];
                        if (p < pp) memcpy(mix + (size_t)p * PG, prev + (size_t)p * PG, PG);
                        else memset(mix + (size_t)p * PG, 0, PG);
                    }
                    int fd = open(g_path, O_WRONLY);
                    if (fd >= 0) { (void)!pwrite(fd, mix, len, 0); fsync(fd); close(fd); }
                    btree_cache_invalidate(g_path);
                    bt_verify_result r = verify(0, NULL);
                    if (r != BT_VERIFY_DAMAGED) {
                        Seq w = walk();
                        int is_before = w.h == before.h && w.n == before.n;
                        int is_after = w.h == after.h && w.n == after.n;
                        if (!is_before && !is_after) undetected++;
                        if (r == BT_VERIFY_COUNTERS && !is_before && !is_after) bad_walks++;
                    }
                    free(mix);
                }
                split_cases++;
                /* put the real "after" file back */
                int fd = open(g_path, O_WRONLY);
                if (fd >= 0) { (void)!pwrite(fd, cur, len, 0); fsync(fd); close(fd); }
                btree_cache_invalidate(g_path);
            }
            prev_height = ((BtFileHeader *)cur)->height;
        }
        free(prev);
        prev = cur; plen = len;
    }
    free(prev);
    char msg[160];
    snprintf(msg, sizeof msg, "exercised %u split inserts (%u raised the height)", split_cases, internal_splits);
    ASSERT_TRUE(split_cases >= 10, msg);
    ASSERT_TRUE(internal_splits >= 1, "at least one root split was exercised");
    snprintf(msg, sizeof msg, "%u subsets verified clean/counters yet read neither the before nor after set", undetected);
    ASSERT_EQ_INT((int)undetected, 0, msg);
    ASSERT_EQ_INT((int)bad_walks, 0, "no COUNTERS result hid a wrong walk");
    teardown();
    return 0;
}

/* A damaged page met during the iterator's seek must fail the open instead
   of yielding an empty or short iterator that reads as "no entries". */
static int test_iter_open_damage(void) {
    ASSERT_EQ_INT(setup("iter"), 0, "tmp dir");
    ASSERT_EQ_INT(build(2500), 0, "build");
    BtRangeIter *it = btree_range_iter_open(g_path, NULL, 0, 0, NULL, 0, 0, 0);
    ASSERT_NOT_NULL(it, "clean tree opens");
    int n = 0;
    const char *v; size_t vl; const uint8_t *h;
    while (it && btree_range_iter_next(it, &v, &vl, &h) > 0) n++;
    ASSERT_EQ_INT(n, 2500, "clean tree walks every entry");
    btree_range_iter_close(it);

    size_t flen;
    uint8_t *img = vt_read_file(&flen);
    ASSERT_NOT_NULL(img, "read the file");
    BtFileHeader *fh = (BtFileHeader *)img;
    const size_t PG = (size_t)bt_page_size;
    uint32_t root = fh->root_page;
    uint8_t *rp = img + (size_t)root * PG;
    ASSERT_EQ_INT((int)((BtPageHeader *)rp)->page_type, 0, "root is internal");
    /* An internal page's leftmost child lives in its next_leaf field; an
       open-ended seek descends through it. */
    uint64_t child_off = (uint64_t)root * PG + offsetof(BtPageHeader, next_leaf);
    uint32_t wild = 0x7fffff00u;
    ASSERT_EQ_INT(vt_write_at(child_off, &wild, 4), 0, "plant a child id far past the map");
    errno = 0;
    it = btree_range_iter_open(g_path, NULL, 0, 0, NULL, 0, 0, 0);
    ASSERT_TRUE(it == NULL, "open fails instead of returning an iterator");
    ASSERT_EQ_INT(errno, EUCLEAN, "errno is EUCLEAN");
    if (it) btree_range_iter_close(it);
    free(img);
    teardown();
    return 0;
}

/* Trees every reindex produces: bulk-built, bulk-merged, then edited in place. */
static int test_verify_bulk_shapes(void) {
    ASSERT_EQ_INT(setup("bulk"), 0, "tmp dir");
    enum { N = 5000, M = 400 };
    char *keys = malloc((size_t)(N + M) * KEYLEN);
    BtEntry *ents = calloc(N, sizeof(BtEntry));
    BtEntry *more = calloc(M, sizeof(BtEntry));
    ASSERT_TRUE(keys && ents && more, "alloc");
    for (uint32_t i = 0; i < N + M; i++) mk_key(keys + (size_t)i * KEYLEN, i * 2 + (i >= N));
    for (uint32_t i = 0; i < N; i++) {
        ents[i].value = keys + (size_t)i * KEYLEN; ents[i].vlen = KEYLEN;
        mk_hash(ents[i].hash, i * 2);
    }
    ASSERT_EQ_INT(btree_bulk_build(g_path, ents, N), 0, "bulk build");
    BtVerifyReport rep;
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "bulk-built tree verifies OK");
    ASSERT_EQ_INT((int)rep.live_entries, N, "bulk-built count");
    for (uint32_t i = 0; i < M; i++) {
        more[i].value = keys + (size_t)(N + i) * KEYLEN; more[i].vlen = KEYLEN;
        mk_hash(more[i].hash, (N + i) * 2 + 1);
    }
    ASSERT_EQ_INT(btree_bulk_merge(g_path, more, M), 0, "bulk merge");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "merged tree verifies OK");
    ASSERT_EQ_INT((int)rep.live_entries, N + M, "merged count");
    ASSERT_EQ_INT(build(1500), 0, "in-place inserts on top");
    ASSERT_EQ_INT(verify(0, &rep), BT_VERIFY_OK, "edited bulk tree verifies OK");
    free(keys); free(ents); free(more);
    teardown();
    return 0;
}

static int ow_count_cb(const char *v, size_t vl, const uint8_t h[16], BtOrderedWalkHandle *hd, void *ctx) {
    (void)v; (void)vl; (void)h; (void)hd;
    (*(int *)ctx)++;
    return 0;
}

/* A damaged leaf in the middle of an ordered k-way walk fails the walk
   (EUCLEAN); it must not read as a clean end of that range. */
static int test_ordered_walk_damage(void) {
    ASSERT_EQ_INT(setup("ordwalk"), 0, "tmp dir");
    ASSERT_EQ_INT(build(2500), 0, "build");
    BtOrderedRangeSpec spec = { .file_idx = 0, .path = g_path, .min_val = NULL, .min_len = 0,
                                .max_val = NULL, .max_len = 0, .tie_id = 0 };
    int n = 0;
    ASSERT_EQ_INT(btree_walk_ordered_ranges(&spec, 1, 0, ow_count_cb, &n), 0, "clean walk succeeds");
    ASSERT_EQ_INT(n, 2500, "clean walk delivers every entry");
    size_t flen;
    uint8_t *img = vt_read_file(&flen);
    ASSERT_NOT_NULL(img, "read");
    BtFileHeader *fh = (BtFileHeader *)img;
    uint32_t bad = 0x7ffffff0u;
    uint64_t off = (uint64_t)fh->last_leaf_page * (size_t)bt_page_size + offsetof(BtPageHeader, count);
    ASSERT_TRUE(fh->last_leaf_page != fh->root_page, "tree has more than one leaf");
    ASSERT_EQ_INT(vt_write_at(off, &bad, 4), 0, "damage the last leaf");
    n = 0;
    errno = 0;
    int rc = btree_walk_ordered_ranges(&spec, 1, 0, ow_count_cb, &n);
    ASSERT_EQ_INT(rc, -1, "the walk fails instead of ending early");
    ASSERT_EQ_INT(errno, EUCLEAN, "errno is EUCLEAN");
    ASSERT_TRUE(n < 2500, "and it did not deliver everything");
    free(img);
    teardown();
    return 0;
}

TEST_REGISTER("test-btheal-verify-clean", test_verify_clean);
TEST_REGISTER("test-btheal-verify-corrupt", test_verify_corrupt);
TEST_REGISTER("test-btheal-verify-tears", test_verify_tears);
TEST_REGISTER("test-btheal-iter-open-damage", test_iter_open_damage);
TEST_REGISTER("test-btheal-verify-bulk-shapes", test_verify_bulk_shapes);
TEST_REGISTER("test-btheal-ordered-walk-damage-unit", test_ordered_walk_damage);
