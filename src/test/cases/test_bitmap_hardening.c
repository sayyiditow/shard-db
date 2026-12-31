/* Bitmap hardening (self-heal stage 3a): header/dictionary validation,
 * warm-hit damage, poisoned dictionary, failure-atomic publish, space
 * reservation and padding-bit masking. Unit-level: no daemon.
 * Plan: docs/plans/2026-12-23-bitmap-hardening-stage3a.md. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "bitmap.h"
#include "types.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifndef EUCLEAN
#define EUCLEAN EIO
#endif

/* On-disk header offsets (struct BmHeader is packed, 32 bytes). */
#define H_VERSION 4
#define H_FLAGS 6
#define H_SLOTS 8
#define H_NVALUES 12
#define H_DICTOFF 16
#define H_BMOFF 20
#define H_STRIDE 24
#define H_MAXVAL 28

static void bh_put(const char *path, off_t off, const void *v, size_t n) {
    int fd = open(path, O_RDWR);
    if (fd < 0) { ASSERT_TRUE(0, "open for patch"); return; }
    ssize_t w = pwrite(fd, v, n, off);
    ASSERT_TRUE(w == (ssize_t)n, "patch pwrite");
    close(fd);
}
static void bh_put32(const char *path, off_t off, uint32_t v) { bh_put(path, off, &v, 4); }
static void bh_put16(const char *path, off_t off, uint16_t v) { bh_put(path, off, &v, 2); }

static uint32_t bh_get32(const char *path, off_t off) {
    uint32_t v = 0;
    int fd = open(path, O_RDONLY);
    if (fd >= 0) { if (pread(fd, &v, 4, off) != 4) v = 0; close(fd); }
    return v;
}

static const uint8_t V_BIG[6] = { 1, 0, 'A', 1, 0, 'B' };   /* parses as two tiny entries */
static const uint8_t V_C[1] = { 'C' };

/* Kinds of file the cases start from. */
enum { K_BOOL, K_ENUM, K_ENUM2, K_EMPTY };

static void bh_make(const char *path, int kind) {
    unlink(path);
    bm_cache_invalidate(path);
    BitmapShard *bm = NULL;
    if (kind == K_BOOL) {
        bm = bm_open(path, 64, 1, 1, 0, 1);
        if (bm) { bm_set(bm, (const uint8_t *)"\x01", 1, 3); }
    } else if (kind == K_ENUM) {
        bm = bm_open(path, 64, 1, 0, 0, 1);
        if (bm) {
            bm_set(bm, (const uint8_t *)"red", 3, 1);
            bm_set(bm, (const uint8_t *)"green", 5, 2);
            bm_set(bm, (const uint8_t *)"blue", 4, 3);
        }
    } else if (kind == K_ENUM2) {   /* dictionary that survives a shortened first length */
        bm = bm_open(path, 64, 1, 0, 0, 1);
        if (bm) {
            bm_set(bm, V_BIG, sizeof V_BIG, 1);
            bm_set(bm, V_C, sizeof V_C, 2);
        }
    } else {
        bm = bm_open(path, 64, 1, 0, 0, 1);
    }
    ASSERT_NOT_NULL(bm, "create bitmap file");
    if (bm) { bm_sync(bm); bm_close(bm); }
    bm_cache_invalidate(path);
}

static void bh_expect_reject(const char *path, const char *what) {
    bm_cache_invalidate(path);
    errno = 0;
    BitmapShard *bm = bm_open(path, 0, 0, 0, 0, 1);
    int e = errno;
    char msg[160];
    snprintf(msg, sizeof msg, "rejected: %s", what);
    ASSERT_TRUE(bm == NULL, msg);
    snprintf(msg, sizeof msg, "EUCLEAN: %s", what);
    ASSERT_TRUE(bm == NULL && e == EUCLEAN, msg);
    if (bm) bm_close(bm);
}

static void bh_expect_open(const char *path, const char *what) {
    bm_cache_invalidate(path);
    BitmapShard *bm = bm_open(path, 0, 0, 0, 0, 1);
    char msg[160];
    snprintf(msg, sizeof msg, "opens: %s", what);
    ASSERT_NOT_NULL(bm, msg);
    if (bm) bm_close(bm);
}

static int bh_tmp_root(char *root, size_t n) {
    snprintf(root, n, "/tmp/shard-db-bm-hard-XXXXXX");
    if (!mkdtemp(root)) { ASSERT_TRUE(0, "mkdtemp"); return -1; }
    bm_cache_shutdown();
    bm_cache_init(16);
    return 0;
}

static void bh_cleanup(const char *root) {
    bm_cache_shutdown();
    tu_run_cmd("rm -rf '%s'", root);
}

static int test_bitmap_hdr_validate_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/v.bm", root);

    /* Good files of every shape open. */
    bh_make(p, K_BOOL);  bh_expect_open(p, "bool file");
    bh_make(p, K_ENUM);  bh_expect_open(p, "enum file");
    bh_make(p, K_EMPTY); bh_expect_open(p, "empty file");
    bh_make(p, K_ENUM);  bh_put32(p, H_MAXVAL, 0);
    bh_expect_open(p, "legacy max_values == 0");
    bh_make(p, K_BOOL);  bh_put32(p, H_MAXVAL, 1);
    bh_expect_open(p, "bool file with max_values 1 (bitmap(1) on a bool field)");

    /* Bad header fields. */
    bh_make(p, K_ENUM); bh_put16(p, H_VERSION, 2);
    bh_expect_reject(p, "unknown version");
    bh_make(p, K_ENUM); bh_put16(p, H_FLAGS, 0x8000);
    bh_expect_reject(p, "unknown flag");
    bh_make(p, K_ENUM); bh_put32(p, H_DICTOFF, 8);
    bh_expect_reject(p, "dict_off below the header");
    bh_make(p, K_ENUM);
    { uint32_t bo = bh_get32(p, H_BMOFF); bh_put32(p, H_DICTOFF, bo + 8); }
    bh_expect_reject(p, "dict_off past bitmaps_off");
    bh_make(p, K_ENUM); bh_put32(p, H_MAXVAL, 1);
    bh_expect_reject(p, "n_values above max_values (non-bool)");
    bh_make(p, K_BOOL); bh_put32(p, H_NVALUES, 1);
    bh_expect_reject(p, "bool flag with n_values != 2");
    bh_make(p, K_ENUM);
    bh_put32(p, H_SLOTS, 0xFFFFFFFFu); bh_put32(p, H_STRIDE, 0);
    bh_expect_reject(p, "slots 0xFFFFFFFF with the 32-bit-wrapped stride 0");

    /* Pinning cases (already rejected by the size check on base). */
    bh_make(p, K_ENUM); bh_put32(p, H_NVALUES, 1000);
    bh_expect_reject(p, "body past EOF");
    bh_make(p, K_ENUM); bh_put32(p, H_NVALUES, 0x40000000u);
    bh_expect_reject(p, "n_values * stride overflow");

    /* Dictionary damage. */
    bh_make(p, K_ENUM2);
    { uint32_t d = bh_get32(p, H_DICTOFF); bh_put16(p, d, 3); }   /* first entry 6 -> 3 */
    bh_expect_reject(p, "shortened entry: walk still consumes n_values but ends early");
    bh_make(p, K_ENUM);
    { uint32_t d = bh_get32(p, H_DICTOFF); bh_put16(p, d, 0xFFF0); }
    bh_expect_reject(p, "dictionary entry past the region");

    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-hdr-validate", test_bitmap_hdr_validate_run)

/* ── Task 2: warm-hit and slotmap validation ─────────────────────────── */

static uint32_t bh_ident_map(uint32_t slot, void *ctx) { (void)ctx; return slot; }

static int test_bitmap_warm_damage_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/w.bm", root);

    /* A: header damaged through the shared mapping (existing helper). */
    bh_make(p, K_ENUM);
    { BitmapShard *w = bm_open(p, 0, 0, 0, 0, 1); ASSERT_NOT_NULL(w, "cache the file"); if (w) bm_close(w); }
    ASSERT_EQ_INT(bm_test_damage_header_bounds(p), 0, "damage the warm header");
    errno = 0;
    BitmapShard *a = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_TRUE(a == NULL && errno == EUCLEAN, "warm hit with an out-of-bounds header: EUCLEAN");
    if (a) bm_close(a);

    /* B: dict_off past bitmaps_off, written with pwrite behind a warm entry. */
    bh_make(p, K_ENUM);
    { BitmapShard *w = bm_open(p, 0, 0, 0, 0, 1); ASSERT_NOT_NULL(w, "cache the file again"); if (w) bm_close(w); }
    { uint32_t bo = bh_get32(p, H_BMOFF); bh_put32(p, H_DICTOFF, bo + 8); }
    errno = 0;
    BitmapShard *b = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_TRUE(b == NULL && errno == EUCLEAN, "warm hit with dict_off past bitmaps_off: EUCLEAN");
    if (b) bm_close(b);

    /* D: the dictionary changed in place but still parses (a value's bytes): the
       per-entry dictionary checksum catches what a structural re-walk cannot. */
    bh_make(p, K_ENUM);
    { BitmapShard *w2 = bm_open(p, 0, 0, 0, 0, 1); ASSERT_NOT_NULL(w2, "cache the file for the checksum case"); if (w2) bm_close(w2); }
    { uint32_t d = bh_get32(p, H_DICTOFF); uint8_t x = 'x'; bh_put(p, (off_t)d + 2, &x, 1); }   /* 'red' -> 'xed' */
    errno = 0;
    BitmapShard *dd = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_TRUE(dd == NULL && errno == EUCLEAN, "warm hit with a changed dictionary value: EUCLEAN");
    if (dd) bm_close(dd);

    /* C: dictionary damage behind a warm entry (valid header): the header-only
       warm check passes, so the slot remap itself must refuse (EUCLEAN), which
       is what lets the keyfile rebuild skip and retire the file. */
    bh_make(p, K_ENUM2);
    BitmapShard *w = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_NOT_NULL(w, "warm handle for the remap case");
    if (w) {
        uint32_t d = bh_get32(p, H_DICTOFF);
        bh_put16(p, d, 3);                       /* shortened first entry, as in the validate case */
        char tmp[PATH_MAX + 16];
        errno = 0;
        int rc = bm_slotmap_prepare(w, 128, bh_ident_map, NULL, tmp, sizeof tmp);
        ASSERT_TRUE(rc == -1 && errno == EUCLEAN, "slotmap prepare refuses a damaged dictionary");
        ASSERT_TRUE(tmp[0] == '\0', "no temp path left behind");
        bm_close(w);
    }

    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-warm-damage", test_bitmap_warm_damage_run)

/* bm_file_is_corrupt must agree with what bm_open rejects (it drives the
   keyfile-rebuild skip-and-retire path), including dictionary-only damage;
   bm_slotmap_stage must refuse a staged image whose dictionary is damaged. */
static int test_bitmap_corrupt_probe_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/k.bm", root);

    bh_make(p, K_ENUM2);
    ASSERT_EQ_INT(bm_file_is_corrupt(p), 0, "a healthy file is not corrupt");
    { uint32_t d = bh_get32(p, H_DICTOFF); bh_put16(p, d, 3); }
    ASSERT_EQ_INT(bm_file_is_corrupt(p), 1, "dictionary-only damage is corrupt");
    bh_make(p, K_ENUM);
    { uint32_t d = bh_get32(p, H_DICTOFF); bh_put16(p, d, 0xFFF0); }
    ASSERT_EQ_INT(bm_file_is_corrupt(p), 1, "dictionary entry past the region is corrupt");
    ASSERT_EQ_INT(bm_file_is_corrupt("/nonexistent/none.bm"), 0, "a missing file is not reported corrupt");

    /* Staged image with a damaged dictionary is refused before anything is extended. */
    bh_make(p, K_ENUM2);
    BitmapShard *w = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_NOT_NULL(w, "writer handle");
    if (w) {
        char tmp[PATH_MAX + 16];
        ASSERT_EQ_INT(bm_slotmap_prepare(w, 128, bh_ident_map, NULL, tmp, sizeof tmp), 0, "prepare a healthy image");
        { uint32_t d = bh_get32(tmp, H_DICTOFF); bh_put16(tmp, d, 3); }   /* damage the staged copy */
        BmSlotmapStage st;
        errno = 0;
        ASSERT_TRUE(bm_slotmap_stage(w, tmp, &st) == -1 && errno == EUCLEAN, "stage refuses a damaged image");
        bm_slotmap_discard(tmp);
        bm_close(w);
    }

    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-corrupt-probe", test_bitmap_corrupt_probe_run)

/* ── Task 3: poisoned-dictionary guard ───────────────────────────────── */

static size_t bh_slurp(const char *path, uint8_t *buf, size_t cap) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return 0;
    ssize_t n = pread(fd, buf, cap, 0);
    close(fd);
    return n < 0 ? 0 : (size_t)n;
}

static int test_bitmap_dict_poison_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/d.bm", root);

    /* Shortening the first entry's length leaves a dictionary whose walk still
       consumes n_values entries (it now ends before bitmaps_off): a count-only
       guard would let bm_dict_add rebuild from the short walk and drop 'C'. */
    bh_make(p, K_ENUM2);
    BitmapShard *w = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_NOT_NULL(w, "writer handle");
    if (w) {
        uint32_t d = bh_get32(p, H_DICTOFF);
        bh_put16(p, d, 3);
        static uint8_t before[4096], after[4096];
        size_t nb = bh_slurp(p, before, sizeof before);
        errno = 0;
        int rc = bm_set(w, (const uint8_t *)"zzz", 3, 5);
        ASSERT_TRUE(rc == -1 && errno == EUCLEAN, "adding a value to a poisoned dictionary is refused");
        size_t na = bh_slurp(p, after, sizeof after);
        ASSERT_TRUE(nb > 0 && nb == na && memcmp(before, after, nb) == 0,
                    "the file is byte-identical after the refusal");
        char tmp[PATH_MAX + 8];
        snprintf(tmp, sizeof tmp, "%s.tmp", p);
        ASSERT_TRUE(access(tmp, F_OK) != 0, "no temp file left behind");
        bm_close(w);
    }

    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-dict-poison", test_bitmap_dict_poison_run)

/* ── Task 4: failure-atomic publish ──────────────────────────────────── */

static int bh_publish_failure_case(const char *root, int step) {
    char p[PATH_MAX], tmp[PATH_MAX + 8];
    snprintf(p, sizeof p, "%s/p%d.bm", root, step);
    snprintf(tmp, sizeof tmp, "%s.tmp", p);
    bh_make(p, K_ENUM);
    BitmapShard *bm = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_NOT_NULL(bm, "writer handle");
    if (!bm) return 1;
    static uint8_t before[8192], after[8192];
    size_t nb = bh_slurp(p, before, sizeof before);
    int fd_before = bm_test_handle_fd(bm);

    bm_test_fail_publish_next(step);
    int rc = bm_set(bm, (const uint8_t *)"purple", 6, 9);   /* new value: bm_dict_add -> bm_publish */
    ASSERT_EQ_INT(rc, -1, "a failed publish step fails the set");
    /* The old mapping must still be intact and readable (a failed mmap used to
       leave the entry pointing at unmapped memory). */
    ASSERT_EQ_INT(bm_test(bm, (const uint8_t *)"red", 3, 1), 1, "old bit still readable");
    ASSERT_EQ_INT(bm_test(bm, (const uint8_t *)"green", 5, 2), 1, "old bit (2) still readable");
    ASSERT_EQ_INT(bm_test_handle_fd(bm), fd_before, "handle fd untouched");
    size_t na = bh_slurp(p, after, sizeof after);
    ASSERT_TRUE(nb > 0 && nb == na && memcmp(before, after, nb) == 0, "live file unchanged");
    ASSERT_TRUE(access(tmp, F_OK) != 0, "temp removed");

    /* Unarmed retry on the same handle works and leaves a live fd on the live inode. */
    rc = bm_set(bm, (const uint8_t *)"purple", 6, 9);
    ASSERT_EQ_INT(rc, 0, "retry after the failure succeeds");
    ASSERT_EQ_INT(bm_test(bm, (const uint8_t *)"purple", 6, 9), 1, "new value readable");
    struct stat sf, sp;
    ASSERT_TRUE(fstat(bm_test_handle_fd(bm), &sf) == 0 && stat(p, &sp) == 0 &&
                sf.st_ino == sp.st_ino, "handle fd is the live inode");
    bm_close(bm);
    return 0;
}

static int test_bitmap_publish_failure_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    bm_test_fail_reset();
    bh_publish_failure_case(root, 1);   /* open of the temp fails */
    bh_publish_failure_case(root, 2);   /* mmap of the temp fails */
    bm_test_fail_reset();
    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-publish-failure", test_bitmap_publish_failure_run)

/* ── Task 5: reserved space for temporaries and growth ───────────────── */

static int test_bitmap_falloc_failure_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX], tmp[PATH_MAX + 8];
    bm_test_fail_reset();

    /* (1) create */
    snprintf(p, sizeof p, "%s/c.bm", root);
    snprintf(tmp, sizeof tmp, "%s.tmp", p);
    unlink(p);
    bm_test_fail_falloc_next(ENOSPC);
    errno = 0;
    BitmapShard *c = bm_open(p, 64, 1, 1, 0, 1);
    ASSERT_TRUE(c == NULL && errno == ENOSPC, "create fails with ENOSPC");
    ASSERT_TRUE(access(p, F_OK) != 0 && access(tmp, F_OK) != 0, "no file or temp left behind");
    if (c) bm_close(c);

    /* (2) new dictionary value */
    snprintf(p, sizeof p, "%s/d.bm", root);
    snprintf(tmp, sizeof tmp, "%s.tmp", p);
    bh_make(p, K_ENUM);
    BitmapShard *d = bm_open(p, 0, 0, 0, 0, 1);
    ASSERT_NOT_NULL(d, "writer handle");
    if (d) {
        static uint8_t before[8192], after[8192];
        size_t nb = bh_slurp(p, before, sizeof before);
        bm_test_fail_falloc_next(ENOSPC);
        errno = 0;
        int rc = bm_set(d, (const uint8_t *)"violet", 6, 4);
        ASSERT_TRUE(rc == -1 && errno == ENOSPC, "new value fails with ENOSPC");
        size_t na = bh_slurp(p, after, sizeof after);
        ASSERT_TRUE(nb > 0 && nb == na && memcmp(before, after, nb) == 0, "file unchanged");
        ASSERT_TRUE(access(tmp, F_OK) != 0, "no temp left behind");
        ASSERT_EQ_INT(bm_test(d, (const uint8_t *)"red", 3, 1), 1, "handle still readable");

        /* (3) grow across a stride boundary */
        bm_test_fail_falloc_next(ENOSPC);
        errno = 0;
        rc = bm_grow(d, 4096);
        ASSERT_TRUE(rc == -1 && errno == ENOSPC, "grow fails with ENOSPC");
        na = bh_slurp(p, after, sizeof after);
        ASSERT_TRUE(nb > 0 && nb == na && memcmp(before, after, nb) == 0, "file unchanged by failed grow");
        ASSERT_TRUE(access(tmp, F_OK) != 0, "no temp left after failed grow");
        ASSERT_EQ_INT(bm_grow(d, 4096), 0, "unarmed grow succeeds");
        bm_close(d);
    }

    bm_test_fail_reset();
    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-falloc-failure", test_bitmap_falloc_failure_run)

/* ── Task 6: padding bits ────────────────────────────────────────────── */

static int g_walk_n;
static int bh_walk_cb(uint32_t slot, void *ctx) { (void)slot; (void)ctx; g_walk_n++; return 0; }

static int test_bitmap_padding_count_run(void) {
    char root[64];
    if (bh_tmp_root(root, sizeof root) != 0) return 1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/pad.bm", root);
    unlink(p);

    /* slots = 10: stride 2, bits 10..15 of the last byte are padding. */
    BitmapShard *bm = bm_open(p, 10, 1, 0, 0, 1);
    ASSERT_NOT_NULL(bm, "create 10-slot bitmap");
    if (bm) {
        bm_set(bm, (const uint8_t *)"x", 1, 1);
        bm_set(bm, (const uint8_t *)"x", 1, 9);
        bm_sync(bm);
        uint32_t bo = bh_get32(p, H_BMOFF);
        uint8_t byte1 = 0x02 | 0xFC;                /* live bit 9 plus padding bits 10..15 */
        bh_put(p, (off_t)bo + 1, &byte1, 1);        /* value 0's bitmap, byte 1 */
        g_walk_n = 0;
        bm_walk(bm, (const uint8_t *)"x", 1, bh_walk_cb, NULL);
        ASSERT_EQ_INT(g_walk_n, 2, "walk sees only the two live bits");
        ASSERT_EQ_INT((int)bm_count(bm, (const uint8_t *)"x", 1), 2,
                      "bm_count ignores padding bits");
        bm_close(bm);
    }

    /* bm_and_popcount: two leaves, one with padding set, different strides. */
    {
        uint8_t a[2] = { 0x03, 0xFF };              /* slots 16: bits 0,1,8..15 */
        uint8_t b[2] = { 0xFF, 0xFC };              /* slots 10: stride 2; bits 10..15 are padding */
        const uint8_t *maps[2] = { a, b };
        uint32_t slots[2] = { 16, 10 };
        /* AND = {0x03, 0xFC}; with min_slots 10 only bit 8..9 of byte 1 count: 0xFC & 0x03 = 0 */
        ASSERT_EQ_INT((int)bm_and_popcount(maps, slots, 2, 2), 2, "padding of the shortest leaf is masked");
        uint32_t slots_full[2] = { 16, 16 };
        ASSERT_EQ_INT((int)bm_and_popcount(maps, slots_full, 2, 2), 2 + 6, "no mask when slots fill the byte");
        /* different strides: stride is the minimum, 8-slot leaf */
        uint8_t c[1] = { 0xF0 }, d2[2] = { 0xFF, 0xFF };
        const uint8_t *maps2[2] = { c, d2 };
        uint32_t slots2[2] = { 8, 16 };
        ASSERT_EQ_INT((int)bm_and_popcount(maps2, slots2, 2, 1), 4, "min stride leaf");
    }

    bh_cleanup(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bitmap-padding-count", test_bitmap_padding_count_run)

/* A failed existence check is not "no file": creating over the path would
   replace a live bitmap with an empty one. */
static int test_bitmap_stat_error_keeps_file_run(void) {
    bm_cache_init(8);
    char path[256];
    snprintf(path, sizeof(path), "/tmp/shard-db-bm-stat-%d.bm", (int)getpid());
    bh_make(path, K_ENUM);

    bm_test_fail_stat_next(EIO);
    errno = 0;
    BitmapShard *bm = bm_open(path, 64, 1, 0, 0, 1);
    int e = errno;
    ASSERT_TRUE(bm == NULL, "open fails");
    ASSERT_EQ_INT(e, EIO, "with the check's errno");
    if (bm) bm_close(bm);

    bm = bm_open(path, 0, 0, 0, 0, 0);
    ASSERT_NOT_NULL(bm, "file still opens");
    if (bm) {
        ASSERT_EQ_INT((int)bm_count(bm, (const uint8_t *)"green", 5), 1,
                      "values survive");
        bm_close(bm);
    }
    bm_cache_invalidate(path);
    unlink(path);
    return t_ctx->failed ? 1 : 0;
}

TEST_REGISTER("test-bitmap-stat-error-keeps-file",
              test_bitmap_stat_error_keeps_file_run)
