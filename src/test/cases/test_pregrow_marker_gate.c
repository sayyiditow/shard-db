/* ENG-12: slotcask_pregrow_worker resplit a kf shard without running
 * kf_shard_marker_gate, unlike every other writer. A retained KFM2 marker
 * names kf slots of the CURRENT table layout; a resplit renumbers slots, so
 * a later replay would repoint the wrong slot. The pregrow worker must run
 * the gate first and skip the resplit when it cannot converge the marker.
 * Fixture: template test_window_release_routes.c route 3 (retained marker
 * via the sticky-K fault knob). Red on base: the ungated pregrow resplits
 * the marker shard (docs/plans/2026-12-02-engine-hardening.md T3). */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "fixtures.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

static void pmg_cleanup_dir(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
} PmgDb;

static int pmg_db_open(PmgDb *w) {
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-pregrow-gate-test-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    /* Materialise the shards at a 64-slot initial tier (the seam, like
       test_kf_uncapped_growth Part 1) so a 125-record pregrow projection
       actually wants a double. Max seam 0 = the production 2^31 cap. */
    atomic_store(&g_shard_test_kf_initial_slots, 64);
    memset(&w->db, 0, sizeof(w->db));
    if (slotcask_open(&w->db, w->base, 8, 1, 64) != 0) return -1;
    w->db.bulk_commit_window = 0;
    return 0;
}

static void pmg_db_close(PmgDb *w) {
    slotcask_close(&w->db);
    pmg_cleanup_dir(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int pmg_marker_scan(const char *base) {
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

/* Capacity of one kf shard (parameterised shard0_capacity from
 * test_kf_uncapped_growth.c). */
static size_t pmg_shard_capacity(const char *dir, int shard) {
    char kf_path[512];
    snprintf(kf_path, sizeof(kf_path), "%s/data/kf/%03d.kf", dir, shard);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, 64, 0) != 0) return 0;
    size_t cap = kh.capacity;
    kfcache_release(&kh);
    return cap;
}

/* Trivial two-phase hooks: the window coordinator needs the prepare/apply
 * pair wired for an indexed single write; they stage nothing. */
static int pmg_prepare_noop(const uint8_t *new_value, size_t new_vlen,
                            uint32_t planned_kf_slot, void *ctx) {
    (void)new_value; (void)new_vlen; (void)planned_kf_slot; (void)ctx;
    return 0;
}
static int pmg_apply_noop(const uint8_t *new_value, size_t new_vlen,
                          uint32_t planned_kf_slot, void *ctx) {
    (void)new_value; (void)new_vlen; (void)planned_kf_slot; (void)ctx;
    return 0;
}

/* One indexed single write of `key`. Returns slotcask_upsert_with_hooks's rc. */
static int pmg_seed_write(PmgDb *w, uint64_t key, int shard) {
    char v[8] = "pregrow";
    SlotcaskUpsertOpts so;
    memset(&so, 0, sizeof(so));
    so.has_indexed_fields = 1;
    so.prepare_commit = pmg_prepare_noop;
    so.apply_commit   = pmg_apply_noop;
    so.abort_commit   = NULL;
    (void)shard;
    return slotcask_upsert_with_hooks(&w->db, 0, &key, sizeof(key),
                                      v, strlen(v), &so, NULL);
}

static int test_pregrow_marker_gate_run(void) {
    PmgDb w;
    ASSERT_EQ_INT(pmg_db_open(&w), 0, "open pregrow-gate db");
    if (t_ctx->failed) return 1;

    uint64_t key = 4242;
    uint8_t h[16];
    compute_hash_raw((const char *)&key, sizeof(key), h);
    int shard = compute_record_shard(h, 8);

    /* Case 1 (the fix): a retained marker whose replay cannot converge
       (sticky K fault) must hold the pregrow resplit off that shard. */
    g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
    g_shard_test_fail_occurrence = 1;
    g_shard_test_fail_sticky = 1;
    ASSERT_EQ_INT(pmg_seed_write(&w, key, shard), -1,
                  "seed write fails (sticky K defeat)");
    ASSERT_EQ_INT(pmg_marker_scan(w.base), 1, "seed marker retained");

    size_t cap_before = pmg_shard_capacity(w.base, shard);
    ASSERT_TRUE(cap_before > 0, "marker shard capacity readable");
    /* 1000 records over 8 shards: 125/shard projected onto a 64-slot shard
       trips the 75% pre-grow trigger, so the worker wants a double. */
    ASSERT_EQ_INT(slotcask_pregrow_kf(&w.db, 1000), 0, "pregrow runs");
    ASSERT_EQ_INT((int)pmg_shard_capacity(w.base, shard), (int)cap_before,
                  "retained marker holds the pregrow resplit (gate skip)");

    int grew = 0;
    for (int s = 0; s < 8; s++)
        if (s != shard && pmg_shard_capacity(w.base, s) > cap_before) grew = 1;
    ASSERT_TRUE(grew, "at least one ungated shard still grew");

    /* Case 2 (guard, green on base too): once the marker CAN converge, the
       gate replays it forward on the next write, and the same pregrow grows
       the shard normally. */
    g_shard_test_fail_phase = -1;
    g_shard_test_fail_occurrence = 0;
    g_shard_test_fail_sticky = 0;
    ASSERT_EQ_INT(pmg_seed_write(&w, key, shard), 0,
                  "clean write converges the retained marker");
    ASSERT_EQ_INT(pmg_marker_scan(w.base), 0, "marker cleared by the gate replay");
    ASSERT_EQ_INT(slotcask_pregrow_kf(&w.db, 1000), 0, "pregrow runs again");
    ASSERT_TRUE(pmg_shard_capacity(w.base, shard) > cap_before,
                "converged shard grows normally");

    pmg_db_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-pregrow-marker-gate", test_pregrow_marker_gate_run)
