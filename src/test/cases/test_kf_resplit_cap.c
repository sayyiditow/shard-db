/* ENG-13: kf growth is capped at 2^31 slots per shard (D1,
 * docs/plans/2026-12-02-engine-hardening.md, human-accepted 2026-12-02).
 * Every 32-bit slot value (BmHeader.slots on disk, KfMarkerSlot.kf_slot,
 * scan callbacks, bm_set/clear/test) must stay wide enough for the cap,
 * with the marker INSERT sentinel (UINT32_MAX) unreachable. The cap is
 * enforced centrally at the top of kfcache_resplit_locked — before any
 * allocation — so all five resplit callers refuse uniformly and same-cap
 * rebuilds (compaction) stay allowed.
 *
 * Cases here (standalone slotcask, seam (64,64) unless stated):
 *   1. a growth resplit past the cap returns -1/ENOSPC before Phase A
 *      (no .new staging file) — via the TEST_BUILD resplit driver;
 *      red on base by compile failure (the driver does not exist there,
 *      and base resplits anyway);
 *   3. marker replay at the cap converges (D5: replay is exempt and may
 *      fill toward 100%; guard, green on base too);
 *   4. the production cap accessor reads exactly 2^31 (bypasses the
 *      seam; red on base by compile failure);
 *   5. a bitmap-indexed shard refuses the same way, with no bitmap
 *      remap work started (red on base: base resplits);
 *   6. the kf_bmfix_prepare bound admits exactly 2^31 and refuses 2^31+1
 *      (red on base by compile failure; base bound was UINT32_MAX/2);
 *   7. guard: bm_open's writer path round-trips a 2^31-slot header and
 *      stride arithmetic (bm_open now takes uint32_t; green on base too).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "bitmap.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

/* On-disk mirror of bitmap.c's packed BmHeader (32 bytes, layout pinned in
   bitmap.c) — the test reads the file back directly to assert the header
   round-trip. */
struct krc_bm_header_mirror {
    uint32_t magic;
    uint16_t version;
    uint16_t flags;
    uint32_t slots;
    uint32_t n_values;
    uint32_t dict_off;
    uint32_t bitmaps_off;
    uint32_t stride;
    uint32_t max_values;
};

static void krc_cleanup_dir(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
} KrcDb;

static int krc_db_open(KrcDb *w) {
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-resplit-cap-test-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    atomic_store(&g_shard_test_kf_initial_slots, 64);
    memset(&w->db, 0, sizeof(w->db));
    if (slotcask_open(&w->db, w->base, 8, 1, 64) != 0) return -1;
    w->db.bulk_commit_window = 0;
    return 0;
}

static void krc_db_close(KrcDb *w) {
    slotcask_close(&w->db);
    krc_cleanup_dir(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static size_t krc_shard_capacity(const char *dir, int shard) {
    char kf_path[512];
    snprintf(kf_path, sizeof(kf_path), "%s/data/kf/%03d.kf", dir, shard);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, 64, 0) != 0) return 0;
    size_t cap = kh.capacity;
    kfcache_release(&kh);
    return cap;
}

static int krc_new_file_exists(const char *dir, int shard) {
    char p[512];
    struct stat st;
    snprintf(p, sizeof(p), "%s/data/kf/%03d.kf.new", dir, shard);
    return stat(p, &st) == 0;
}

static int krc_marker_scan(const char *base) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", base);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) n++;
    }
    closedir(d);
    return n;
}

/* Trivial two-phase hooks so a single write takes the indexed (marker)
 * window path. They stage nothing. */
static int krc_prepare_noop(const uint8_t *nv, size_t nvl, uint32_t slot,
                            void *ctx) {
    (void)nv; (void)nvl; (void)slot; (void)ctx;
    return 0;
}
static int krc_apply_noop(const uint8_t *nv, size_t nvl, uint32_t slot,
                          void *ctx) {
    (void)nv; (void)nvl; (void)slot; (void)ctx;
    return 0;
}

/* One indexed single write of a string key. */
static int krc_write(KrcDb *w, const char *key, const char *value) {
    SlotcaskUpsertOpts so;
    memset(&so, 0, sizeof(so));
    so.has_indexed_fields = 1;
    so.prepare_commit = krc_prepare_noop;
    so.apply_commit   = krc_apply_noop;
    return slotcask_upsert_with_hooks(&w->db, 0, key, strlen(key),
                                      value, strlen(value), &so, NULL);
}

static int krc_read_eq(KrcDb *w, const char *key, const char *expect) {
    void *v = NULL; size_t vl = 0;
    if (slotcask_get(&w->db, key, strlen(key), &v, &vl) != 0) return 0;
    int ok = vl == strlen(expect) && memcmp(v, expect, vl) == 0;
    free(v);
    return ok;
}

static int test_kf_resplit_cap_run(void) {
    /* Test 4 — the production cap (bypasses the seam entirely). */
    ASSERT_TRUE(slotcask_test_default_max_slots() == ((size_t)1 << 31),
                "production kf_max_slots is exactly 2^31 slots");

    /* Test 6 — the kf_bmfix_prepare remap bound admits exactly 2^31. */
    ASSERT_EQ_INT(slotcask_test_bmfix_cap_allows((size_t)1 << 31), 1,
                  "bmfix bound allows 2^31");
    ASSERT_EQ_INT(slotcask_test_bmfix_cap_allows(((size_t)1 << 31) + 1), 0,
                  "bmfix bound refuses 2^31 + 1");
    ASSERT_EQ_INT(slotcask_test_bmfix_cap_allows(64), 1,
                  "bmfix bound allows ordinary capacities");

    KrcDb w;
    ASSERT_EQ_INT(krc_db_open(&w), 0, "open resplit-cap db");
    if (t_ctx->failed) return 1;
    atomic_store(&g_shard_test_kf_max_slots, 64);   /* the seam cap */

    /* Test 1 — growth resplit past the cap refuses before Phase A. */
    ASSERT_EQ_INT(krc_shard_capacity(w.base, 0), 64, "shard 0 at the seam tier");
    errno = 0;
    ASSERT_EQ_INT(slotcask_test_resplit(&w.db, 0, 128), -1,
                  "growth resplit past the cap refused");
    ASSERT_EQ_INT(errno, ENOSPC, "cap refusal errno is ENOSPC");
    ASSERT_EQ_INT(krc_new_file_exists(w.base, 0), 0,
                  "refusal happens before Phase A (no .new staged)");
    ASSERT_EQ_INT((int)krc_shard_capacity(w.base, 0), 64,
                  "capacity unchanged by the refusal");

    /* Same-cap rebuild (compaction shape) stays allowed at the cap. */
    uint64_t ep_before = slotcask_test_identity_epoch();
    ASSERT_EQ_INT(slotcask_test_resplit(&w.db, 0, 64), 0,
                  "same-cap rebuild is not capped");
    ASSERT_TRUE(slotcask_test_identity_epoch() > ep_before,
                "C2: a resplit rename bumps the cache identity epoch");

    /* Test 5 — a bitmap-indexed shard refuses the same way, with no
       remap work started (no .new staging file). */
    {
        char dir[PATH_MAX], bm_path[PATH_MAX];
        snprintf(dir, sizeof(dir), "%s/indexes", w.base);
        ASSERT_EQ_INT(mkdir(dir, 0755), 0, "indexes dir created");
        snprintf(dir, sizeof(dir), "%s/indexes/f", w.base);
        ASSERT_EQ_INT(mkdir(dir, 0755), 0, "field indexes dir created");
        snprintf(bm_path, sizeof(bm_path), "%s/000.bm", dir);
        bm_cache_init(16);
        BitmapShard *bm = bm_open(bm_path, 64, 1, 0, 0, 1 /* writer */);
        ASSERT_NOT_NULL(bm, "bitmap shard created");
        if (bm) {
            ASSERT_EQ_INT(bm_set(bm, (const uint8_t *)"a", 1, 3), 0,
                          "bitmap bit set");
            bm_close(bm);
        }
        errno = 0;
        ASSERT_EQ_INT(slotcask_test_resplit(&w.db, 0, 128), -1,
                      "bitmap-indexed growth past the cap refused");
        ASSERT_EQ_INT(errno, ENOSPC, "bitmap-indexed refusal errno ENOSPC");
        ASSERT_EQ_INT(krc_new_file_exists(w.base, 0), 0,
                      "bitmap-indexed refusal stages no .new file");
        ASSERT_EQ_INT((int)krc_shard_capacity(w.base, 0), 64,
                      "bitmap-indexed capacity unchanged");
    }

    /* Test 7 — guard: the writer path round-trips a 2^31-slot header
       (bm_open takes uint32_t slots now). Sparse file: n_values 0 keeps
       it tiny; the header asserts the stride arithmetic. */
    {
        char bm_path[PATH_MAX];
        snprintf(bm_path, sizeof(bm_path), "%s/huge.bm", w.base);
        bm_cache_init(16);
        BitmapShard *bm = bm_open(bm_path, 1u << 31, 1, 0, 0, 1 /* writer */);
        ASSERT_NOT_NULL(bm, "2^31-slot bitmap created");
        if (bm) bm_close(bm);
        FILE *fp = fopen(bm_path, "rb");
        ASSERT_NOT_NULL(fp, "huge bitmap readable");
        if (fp) {
            struct krc_bm_header_mirror h;
            ASSERT_EQ_INT((int)fread(&h, sizeof(h), 1, fp), 1, "header read");
            fclose(fp);
            ASSERT_TRUE(h.slots == (1u << 31), "header slots == 2^31");
            ASSERT_TRUE(h.stride == ((1u << 31) + 7u) / 8u,
                        "header stride == ceil(2^31/8)");
            ASSERT_EQ_INT(h.n_values, 0, "non-bool creation leaves dict empty");
        }
        BitmapShard *ro = bm_open(bm_path, 0, 0, 0, 0, 1 /* writer re-open */);
        ASSERT_NOT_NULL(ro, "2^31-slot bitmap re-opens");
        if (ro) {
            ASSERT_EQ_INT(bm_test(ro, (const uint8_t *)"a", 1, 0), 0,
                          "fresh bitmap bit unset");
            bm_close(ro);
        }
        (void)unlink(bm_path);
    }

    /* Test 3 — convergence guard: a marker retained just below 75% on a
       capped shard replays to completion and clears. The replay-resplit
       exemption itself (D5) is not reachable through the request path,
       because D6 refuses any new-key write planned at >= 75%, so no
       request can create a marker above that load. */
    {
        /* 49 keys routed to ONE kf shard: the fill must concentrate on a
           single 64-slot shard to reach the 75% trigger. */
        char fill_keys[49][32];
        int nfill = 0, fill_shard = -1;
        for (int i = 0; nfill < 49 && i < 4000; i++) {
            char cand[32];
            snprintf(cand, sizeof(cand), "rp-%04d", i);
            uint8_t h[16];
            compute_hash_raw(cand, strlen(cand), h);
            int shard = compute_record_shard(h, 8);
            if (fill_shard < 0) fill_shard = shard;
            if (shard == fill_shard)
                snprintf(fill_keys[nfill++], sizeof(fill_keys[0]), "%s", cand);
        }
        ASSERT_EQ_INT(nfill, 49, "49 same-shard fill keys found");
        for (int i = 0; i < 47; i++) {
            char v[32];
            snprintf(v, sizeof(v), "v-%d", i);
            ASSERT_EQ_INT(krc_write(&w, fill_keys[i], v), 0,
                          "seed fill insert succeeds");
        }
        /* Insert #48 runs at pre-insert load 47/64 (below 75%): allowed.
           Its K barrier fails sticky, so the marker is retained. */
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        ASSERT_EQ_INT(krc_write(&w, fill_keys[47], "v-47"), -1,
                      "sticky-K write leaves the outcome pending");
        ASSERT_EQ_INT(krc_marker_scan(w.base), 1, "marker retained at the cap");
        g_shard_test_fail_phase = -1;
        g_shard_test_fail_occurrence = 0;
        g_shard_test_fail_sticky = 0;

        /* The next write's marker gate replays the retained marker to
           completion (its refused resplit is ignored per D5) and clears
           it. This write's own NEW key is then refused by D6 at 75% —
           base (uncapped seam semantics) resplits and succeeds instead,
           so rc is deliberately not asserted here. */
        (void)krc_write(&w, fill_keys[48], "v-final");
        ASSERT_EQ_INT(krc_marker_scan(w.base), 0,
                      "marker replay converged at the cap and cleared");
        ASSERT_TRUE(krc_read_eq(&w, fill_keys[47], "v-47"),
                    "the replayed record is durable and readable");
        ASSERT_TRUE(krc_read_eq(&w, fill_keys[0], "v-0"),
                    "seed records readable after the convergence");
    }

    krc_db_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-kf-resplit-cap", test_kf_resplit_cap_run)
