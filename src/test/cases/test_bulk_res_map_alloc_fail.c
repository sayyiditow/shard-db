/* ENG-6 (docs/plans/2026-12-01-audit-engine-fixes.md Task 3): a failed
 * rs->res_map calloc in slotcask_bulk_stage_shard must fail the whole
 * stage closed, not silently disable cross-window/cross-member slot
 * reservations. With the map gone, window N+1 (or a chain joiner) plans
 * the same still-flag-0 slot window N planned, and at finalize
 * kf_commit_planned_slot overwrites it — one key becomes unreachable and
 * the header counts double-book.
 *
 * Red on base: the one-shot RES_MAP fault knob is armed and the request
 * PROCEEDS (records succeed) instead of failing closed. Green: every
 * record of the faulted shard's stage reports -1, no marker file
 * exists, nothing is readable, and an identical follow-up request (knob
 * consumed) succeeds with correct counts.
 *
 * Two variants:
 *   test-bulk-res-map-alloc-fail        — one request, three windows
 *               (bulk_commit_window = 2, six same-shard keys).
 *   test-bulk-res-map-alloc-fail-chain  — a two-member commit chain
 *               (PRE_MERGE/GATE_WAIT choreography from
 *               test_bulk_chain_pregrow); the knob is consumed by the
 *               committer's stage (staging runs before the park seam),
 *               so the committer fails closed and the joiner proceeds.
 *
 * In-process slotcask (own tmpdir, kf tier 64 via the W1 seam), no
 * daemon, no fixed ports/paths.
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define BRM_NK 6
#define BRM_SPLITS 8
#define BRM_TIER 64

static void brm_rm_rf(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

/* No-op window hooks (state NULL). */
static int brm_noop_prepare(SlotcaskBulkRec *recs, const size_t *active,
                            size_t nactive, void *ctx,
                            void **out_window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    *out_window_state = NULL;
    return 0;
}
static int brm_noop_apply(SlotcaskBulkRec *recs, const size_t *active,
                          size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx; (void)window_state;
    return 0;
}
static void brm_noop_terminal(void *ctx, void *window_state) {
    (void)ctx; (void)window_state;
}

static void brm_fill_opts(SlotcaskBulkOpts *o) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = brm_noop_prepare;
    o->apply_window = brm_noop_apply;
    o->commit_done = brm_noop_terminal;
    o->release_window = brm_noop_terminal;
    o->abort_window = brm_noop_terminal;
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
    int opened;
} Brm;

static int brm_open(Brm *w, size_t commit_window) {
    memset(w, 0, sizeof(*w));
    atomic_store(&g_shard_test_kf_initial_slots, BRM_TIER);
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-res-map-fail-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    if (slotcask_open(&w->db, w->base, BRM_SPLITS, 1, 64) != 0) return -1;
    w->opened = 1;
    w->db.bulk_commit_window = commit_window;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, BRM_TIER);
    return 0;
}

static void brm_close(Brm *w) {
    if (w->opened) slotcask_close(&w->db);
    brm_rm_rf(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int brm_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, BRM_SPLITS);
}

static int brm_marker_count(const char *base) {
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

static int brm_readable(Brm *w, const char *key, const char *want) {
    void *v = NULL; size_t vl = 0;
    int rc = slotcask_get(&w->db, key, strlen(key), &v, &vl);
    if (rc != 0) return 0;
    int ok = vl == strlen(want) && memcmp(v, want, vl) == 0;
    free(v);
    return ok;
}

/* ── variant 1: one request, three windows ──────────────────────────── */

static void brm_fill_batch(char keys[][24], char vals[][24],
                           SlotcaskBulkRec *recs, const char *prefix, int n,
                           int shard) {
    int found = 0;
    for (int i = 0; found < n && i < 2000000; i++) {
        snprintf(keys[found], sizeof(keys[0]), "%s%d", prefix, i);
        if (brm_shard_of(keys[found]) == shard) {
            snprintf(vals[found], sizeof(vals[0]), "v%d", found);
            memset(&recs[found], 0, sizeof(recs[0]));
            recs[found].key = keys[found];
            recs[found].klen = strlen(keys[found]);
            recs[found].value = vals[found];
            recs[found].vlen = strlen(vals[found]);
            found++;
        }
    }
}

static int test_bulk_res_map_alloc_fail(void) {
    Brm w;
    ASSERT_EQ_INT(brm_open(&w, 2 /* three windows over six records */), 0,
                  "open db");
    if (t_ctx->failed) { brm_close(&w); return 1; }

    char keys[BRM_NK][24];
    char vals[BRM_NK][24];
    SlotcaskBulkRec recs[BRM_NK];
    brm_fill_batch(keys, vals, recs, "r", BRM_NK, 0);

    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = 0;
    in.recs = recs;
    in.nrecs = BRM_NK;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    brm_fill_opts(&in.opts.upsert);

    slotcask_test_res_map_fail_next(1);   /* one-shot */
    errno = 0;
    int rc = slotcask_bulk_request_execute(&w.db, &in, 1);
    ASSERT_EQ_INT(rc, -1, "faulted request fails closed");
    ASSERT_EQ_INT(errno, ENOMEM, "faulted request errno ENOMEM");
    for (int i = 0; i < BRM_NK; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "record %d reported failure", i);
        ASSERT_EQ_INT(recs[i].status, -1, msg);
    }
    ASSERT_EQ_INT(brm_marker_count(w.base), 0, "no marker file exists");
    for (int i = 0; i < BRM_NK; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "record %d not readable after failure", i);
        ASSERT_EQ_INT(brm_readable(&w, keys[i], vals[i]), 0, msg);
    }

    /* Identical follow-up (knob consumed) succeeds with correct counts. */
    int rc2 = slotcask_bulk_request_execute(&w.db, &in, 1);
    ASSERT_EQ_INT(rc2, 0, "follow-up request (knob consumed) succeeds");
    for (int i = 0; i < BRM_NK; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "record %d readable after follow-up", i);
        ASSERT_EQ_INT(brm_readable(&w, keys[i], vals[i]), 1, msg);
    }
    ASSERT_EQ_INT(brm_marker_count(w.base), 0, "no markers after follow-up");

    brm_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-res-map-alloc-fail", test_bulk_res_map_alloc_fail)

/* ── variant 2: two-member commit chain ─────────────────────────────── */

#define BRM_CN 30

typedef struct {
    Brm *w;
    SlotcaskBulkShardInput in;
    int rc;
    int err;
} BrmReq;

static void *brm_req_thread(void *arg) {
    BrmReq *r = arg;
    errno = 0;
    r->rc = slotcask_bulk_request_execute(&r->w->db, &r->in, 1);
    r->err = errno;
    return NULL;
}

static int test_bulk_res_map_alloc_fail_chain(void) {
    Brm *w = calloc(1, sizeof(*w));
    ASSERT_NOT_NULL(w, "alloc");
    if (!w) return 1;
    if (brm_open(w, 4096 /* each member one window */) != 0) {
        ASSERT_TRUE(0, "open db");
        brm_close(w); free(w);
        return 1;
    }

    static char ka[BRM_CN][24], va[BRM_CN][24], kb[BRM_CN][24], vb[BRM_CN][24];
    static SlotcaskBulkRec ra[BRM_CN], rb[BRM_CN];
    brm_fill_batch(ka, va, ra, "ca", BRM_CN, 0);
    brm_fill_batch(kb, vb, rb, "cb", BRM_CN, 0);

    BrmReq reqa, reqb;
    memset(&reqa, 0, sizeof(reqa));
    memset(&reqb, 0, sizeof(reqb));
    reqa.w = reqb.w = w;
    reqa.in.kf_shard_id = reqb.in.kf_shard_id = 0;
    reqa.in.recs = ra; reqa.in.nrecs = BRM_CN;
    reqb.in.recs = rb; reqb.in.nrecs = BRM_CN;
    reqa.in.kind = reqb.in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    brm_fill_opts(&reqa.in.opts.upsert);
    brm_fill_opts(&reqb.in.opts.upsert);

    pthread_t tha = 0, thb = 0;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, BRM_TIER);
    g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
    g_shard_test_pause_occurrence = 1;

    slotcask_test_res_map_fail_next(1);   /* one-shot: committer's stage */
    if (pthread_create(&tha, NULL, brm_req_thread, &reqa) != 0) {
        ASSERT_TRUE(0, "spawn committer");
        atomic_store(&g_shard_test_pause_release, 1);
        brm_close(w); free(w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 1; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                "committer parked at PRE_MERGE (its stage already ran)");

    g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
    g_shard_test_pause_occurrence = 1;
    if (pthread_create(&thb, NULL, brm_req_thread, &reqb) != 0) {
        ASSERT_TRUE(0, "spawn joiner");
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        brm_close(w); free(w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 2; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 2,
                "joiner queued before the committer's take");
    atomic_store(&g_shard_test_pause_release, 1);
    pthread_join(tha, NULL);
    pthread_join(thb, NULL);

    /* The faulted committer failed closed; the joiner committed cleanly
     * inside the same chain. */
    ASSERT_EQ_INT(reqa.rc, -1, "faulted committer request fails closed");
    ASSERT_EQ_INT(reqa.err, ENOMEM, "faulted committer errno ENOMEM");
    for (int i = 0; i < BRM_CN; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "committer record %d reported failure", i);
        ASSERT_EQ_INT(ra[i].status, -1, msg);
    }
    ASSERT_EQ_INT(reqb.rc, 0, "joiner request succeeds");
    for (int i = 0; i < BRM_CN; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "joiner record %d succeeded", i);
        ASSERT_EQ_INT(rb[i].status, 0, msg);
    }
    ASSERT_EQ_INT(brm_marker_count(w->base), 0, "no markers retained");
    for (int i = 0; i < BRM_CN; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "committer key %d unreadable", i);
        ASSERT_EQ_INT(brm_readable(w, ka[i], va[i]), 0, msg);
    }
    for (int i = 0; i < BRM_CN; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "joiner key %d readable", i);
        ASSERT_EQ_INT(brm_readable(w, kb[i], vb[i]), 1, msg);
    }
    /* A stage-failed committer cannot report the shard's free capacity,
     * so the admission cap (max_chain_records) falls back to the owner's
     * own record count and the joiner is NOT admitted: each member runs
     * its own chain (existing admission contract). On the unfixed tree
     * the committer's stage proceeded, the capacity probe ran (64 free
     * slots), and both merged into one chain. */
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_chains), 2,
                  "joiner serialized into its own chain after the "
                  "committer's stage failure");

    /* Follow-up of the faulted member (knob consumed) succeeds. */
    int rc2 = slotcask_bulk_request_execute(&w->db, &reqa.in, 1);
    ASSERT_EQ_INT(rc2, 0, "committer follow-up (knob consumed) succeeds");
    for (int i = 0; i < BRM_CN; i++) {
        char msg[64];
        snprintf(msg, sizeof(msg), "committer key %d readable after retry", i);
        ASSERT_EQ_INT(brm_readable(w, ka[i], va[i]), 1, msg);
    }

    brm_close(w);
    free(w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-res-map-alloc-fail-chain",
              test_bulk_res_map_alloc_fail_chain)
