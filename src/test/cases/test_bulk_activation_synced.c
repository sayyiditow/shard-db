/* ENG-1 (docs/plans/2026-12-01-audit-engine-fixes.md Task 1): a deferred
 * fresh-insert request's activation pass (chain-flush segment barrier
 * pass 0) must actually sync the segment files whose flag bytes it
 * activated. On the unfixed tree bulk_seg_apply_flags stores flag=1
 * through the mmap without marking the segcache entry dirty, so the
 * A pass (store=0) skips every file as clean — the counter below is 0,
 * the marker is cleared, and a power loss leaves the kf entry pointing
 * at a flag-0 (staged, invisible) record.
 *
 * Red proof: slotcask_test_seg_sync_groups_a_pass() == 0 on base (the
 * P-wave sync already cleared dirty and nothing re-marks it). Green:
 * >= 1 after the fix. The dirty-state check is a post-fix invariant
 * only (green on base too — base never sets dirty); it pins that no
 * segment file touched by the request stays dirty after the request
 * returns.
 *
 * Honest limit (plan): no case simulates power loss (dropping unsynced
 * mmap pages); ENG-1 is pinned by this sync-count assertion, not by a
 * crash that loses the page cache.
 *
 * In-process through slotcask_bulk_request_execute (pattern:
 * test_marker_v2.c::mv2_retain_one_marker) so the process-local
 * accessors are directly visible. Multi-window: bulk_commit_window is
 * pinned below the record count. streams=1 keeps every record in one
 * segment file; the a_pass tag itself is carried in SegSyncGroupWork,
 * so the counter stays correct for streams > 1 too.
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define BAS_NK 6
#define BAS_SPLITS 8
#define BAS_STREAMS 1

static void bas_rm_rf(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

/* No-op window hooks (state NULL) — same shape as test_marker_v2.c. */
static int bas_noop_prepare(SlotcaskBulkRec *recs, const size_t *active,
                            size_t nactive, void *ctx,
                            void **out_window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    *out_window_state = NULL;
    return 0;
}
static int bas_noop_apply(SlotcaskBulkRec *recs, const size_t *active,
                          size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx; (void)window_state;
    return 0;
}
static void bas_noop_terminal(void *ctx, void *window_state) {
    (void)ctx; (void)window_state;
}

static int bas_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, BAS_SPLITS);
}

/* Every .dat segment file under base/data/streams: report (sid, fid). */
static int bas_scan_segments(const char *base, uint8_t (*sids)[],
                             uint16_t (*fids)[], int max) {
    char sdir[PATH_MAX];
    snprintf(sdir, sizeof(sdir), "%s/data/streams", base);
    DIR *d = opendir(sdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (e->d_name[0] < '0' || e->d_name[0] > '9') continue;
        int sid = atoi(e->d_name);
        char fdir[PATH_MAX];
        snprintf(fdir, sizeof(fdir), "%s/%03u", sdir, (unsigned)sid);
        DIR *fd = opendir(fdir);
        if (!fd) continue;
        struct dirent *fe;
        while ((fe = readdir(fd)) != NULL) {
            size_t L = strlen(fe->d_name);
            if (L > 4 && strcmp(fe->d_name + L - 4, ".dat") == 0) {
                if (n < max) {
                    (*sids)[n] = (uint8_t)sid;
                    (*fids)[n] = (uint16_t)atoi(fe->d_name);
                }
                n++;
            }
        }
        closedir(fd);
    }
    closedir(d);
    return n;
}

static int test_bulk_activation_synced(void) {
    char base[] = "/tmp/shard-db-bulk-act-sync-XXXXXX";
    if (!mkdtemp(base)) return 1;
    SlotcaskDb db;
    memset(&db, 0, sizeof(db));
    slotcask_init(64, 64);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", base);
    snprintf(k, sizeof(k), "%s/data/kf", base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) {
        bas_rm_rf(base);
        return 1;
    }
    if (slotcask_open(&db, base, BAS_SPLITS, BAS_STREAMS, 64) != 0) {
        bas_rm_rf(base);
        slotcask_shutdown();
        return 1;
    }
    db.bulk_commit_window = 2;   /* 6 records -> 3 windows */
    shard_test_ctl_reset();

    /* Fresh keys, all on kf shard 0. */
    char keys[BAS_NK][24];
    char vals[BAS_NK][24];
    SlotcaskBulkRec recs[BAS_NK];
    int found = 0;
    for (int i = 0; found < BAS_NK && i < 2000000; i++) {
        snprintf(keys[found], sizeof(keys[0]), "bas-%d", i);
        if (bas_shard_of(keys[found]) == 0) {
            snprintf(vals[found], sizeof(vals[0]), "v%d", found);
            memset(&recs[found], 0, sizeof(recs[0]));
            recs[found].key = keys[found];
            recs[found].klen = strlen(keys[found]);
            recs[found].value = vals[found];
            recs[found].vlen = strlen(vals[found]);
            found++;
        }
    }
    ASSERT_EQ_INT(found, BAS_NK, "same-shard keys probed");

    SlotcaskBulkOpts opts;
    memset(&opts, 0, sizeof(opts));
    opts.has_indexed_fields = 1;
    opts.prepare_window = bas_noop_prepare;
    opts.apply_window = bas_noop_apply;
    opts.commit_done = bas_noop_terminal;
    opts.release_window = bas_noop_terminal;
    opts.abort_window = bas_noop_terminal;

    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = 0;
    in.recs = recs;
    in.nrecs = BAS_NK;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    in.opts.upsert = opts;

    slotcask_test_seg_sync_a_pass_reset();
    int rc = slotcask_bulk_request_execute(&db, &in, 1);
    ASSERT_EQ_INT(rc, 0, "deferred fresh-insert request succeeds");

    /* Red assertion: the activation (A) pass performed at least one
     * segment sync group. Base: 0 (every group skipped as clean). */
    long groups = slotcask_test_seg_sync_groups_a_pass();
    ASSERT_TRUE(groups >= 1,
                "A pass performed at least one segment sync group "
                "(slotcask_test_seg_sync_groups_a_pass() >= 1)");

    /* Post-fix invariant (green on base too): no segment file touched by
     * the request is dirty after the request returns. */
    uint8_t sids[16];
    uint16_t fids[16];
    int nseg = bas_scan_segments(base, &sids, &fids, 16);
    ASSERT_TRUE(nseg >= 1, "request touched at least one segment file");
    for (int i = 0; i < nseg && i < 16; i++) {
        char msg[128];
        snprintf(msg, sizeof(msg), "segment %u/%u clean after request",
                 (unsigned)sids[i], (unsigned)fids[i]);
        ASSERT_EQ_INT(slotcask_test_seg_dirty(&db, sids[i], fids[i]), 0, msg);
    }

    /* Records actually readable (the kf entries point at live records). */
    for (int i = 0; i < BAS_NK; i++) {
        void *v = NULL; size_t vl = 0;
        ASSERT_EQ_INT(slotcask_get(&db, keys[i], strlen(keys[i]), &v, &vl), 0,
                      "record readable after request");
        int ok = v && vl == strlen(vals[i]) &&
                 memcmp(v, vals[i], vl) == 0;
        free(v);
        ASSERT_TRUE(ok, "record content round-trips");
    }

    slotcask_close(&db);
    bas_rm_rf(base);
    slotcask_shutdown();
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bulk-activation-synced", test_bulk_activation_synced)
