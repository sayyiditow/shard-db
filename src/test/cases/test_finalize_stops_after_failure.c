/* ENG-3 (docs/plans/2026-12-01-audit-engine-fixes.md Task 5): once one
 * window's (or chain member's) finalize fails, later windows/members must
 * NOT finalize behind its staged flag==0 holes. On the unfixed tree the
 * loop continues: later windows converge, their markers are cleared, and
 * their records are committed at slots planned BEHIND the failed window's
 * holes — unreachable on probe (kf linear probing stops at flag==0) while
 * the request acks them. The fold rule (Task 0d) turns any retained
 * (published && !cleared) window into a pending (-2) outcome without
 * touching per-record statuses, so a skipped window is reported honestly
 * and gate/startup replay converges it in marker order.
 *
 * Variant a (test-finalize-stops-after-failure): one request, three
 *   windows (bulk_commit_window = 2, six same-shard records), window 1's
 *   finalize fails before K (bulk_test_fail_window_finalize_ordinal(1)).
 *   Red on base: after the request returns, windows 2..3' markers are
 *   GONE and their records read back (base finalized them behind the
 *   holes). Green: all three markers remain, only window 1's records are
 *   absent-by-fault, and after a follow-up write's gate replay every key
 *   is readable with no markers left.
 *
 * Variant b (test-finalize-stops-after-failure-chain): two-member chain
 *   (PRE_MERGE/GATE_WAIT choreography as in test_bulk_chain_pregrow),
 *   one record per member, committer (member 1) fails before K via
 *   bulk_test_fail_member_finalize_ordinal(1). The joiner's key is chosen
 *   so its probe starts at the committer record's planned slot
 *   (kf_slot_for over the 64-slot W1 tier), forcing the joiner's commit
 *   behind the committer's hole. Red on base: the joiner's request
 *   returns SUCCESS while its key is unreadable (committed behind the
 *   hole). Green: the joiner is pending (-2/EINPROGRESS); after a
 *   follow-up write's gate replay every key of both members plus the
 *   follow-up reads back via get/exists, and each member's terminal hook
 *   (release/commit_done/abort) fired exactly once.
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

#define FSF_SPLITS 8
#define FSF_TIER 64

static void fsf_rm_rf(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

/* Hook counters: each member must hit exactly one terminal hook. */
typedef struct {
    atomic_int prepares;
    atomic_int applies;
    atomic_int commits;
    atomic_int releases;
    atomic_int aborts;
} FsfHooks;

static int fsf_prepare(SlotcaskBulkRec *recs, const size_t *active,
                       size_t nactive, void *ctx, void **out_window_state) {
    (void)recs; (void)active; (void)nactive;
    atomic_fetch_add(&((FsfHooks *)ctx)->prepares, 1);
    *out_window_state = NULL;
    return 0;
}
static int fsf_apply(SlotcaskBulkRec *recs, const size_t *active,
                     size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)window_state;
    atomic_fetch_add(&((FsfHooks *)ctx)->applies, 1);
    return 0;
}
static void fsf_commit_done(void *ctx, void *window_state) {
    (void)window_state;
    atomic_fetch_add(&((FsfHooks *)ctx)->commits, 1);
}
static void fsf_release(void *ctx, void *window_state) {
    (void)window_state;
    atomic_fetch_add(&((FsfHooks *)ctx)->releases, 1);
}
static void fsf_abort(void *ctx, void *window_state) {
    (void)window_state;
    atomic_fetch_add(&((FsfHooks *)ctx)->aborts, 1);
}

static void fsf_fill_opts(SlotcaskBulkOpts *o, FsfHooks *h) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = fsf_prepare;
    o->apply_window = fsf_apply;
    o->commit_done = fsf_commit_done;
    o->release_window = fsf_release;
    o->abort_window = fsf_abort;
    atomic_init(&h->prepares, 0);
    atomic_init(&h->applies, 0);
    atomic_init(&h->commits, 0);
    atomic_init(&h->releases, 0);
    atomic_init(&h->aborts, 0);
    o->bulk_hook_ctx = h;
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
    int opened;
} Fsf;

static int fsf_open(Fsf *w, size_t commit_window) {
    memset(w, 0, sizeof(*w));
    atomic_store(&g_shard_test_kf_initial_slots, FSF_TIER);
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-finalize-stop-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    if (slotcask_open(&w->db, w->base, FSF_SPLITS, 1, 64) != 0) return -1;
    w->opened = 1;
    w->db.bulk_commit_window = commit_window;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, FSF_TIER);
    return 0;
}

static void fsf_close(Fsf *w) {
    if (w->opened) slotcask_close(&w->db);
    fsf_rm_rf(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int fsf_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, FSF_SPLITS);
}

static int fsf_marker_count(const char *base) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", base);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) n++;
        if (L > 3 && strcmp(e->d_name + L - 3, ".mk") == 0) {
            char sp[PATH_MAX];
            snprintf(sp, sizeof(sp), "%s/%s", kdir, e->d_name);
            if (marker_slot_test_read(sp, NULL, NULL) == 0) n++;
        }
    }
    closedir(d);
    return n;
}

static int fsf_readable(Fsf *w, const char *key, const char *want) {
    void *v = NULL; size_t vl = 0;
    int rc = slotcask_get(&w->db, key, strlen(key), &v, &vl);
    if (rc != 0) return 0;
    int ok = vl == strlen(want) && memcmp(v, want, vl) == 0;
    free(v);
    return ok;
}

static int fsf_exists_probe(Fsf *w, const char *key) {
    return slotcask_exists(&w->db, key, strlen(key));
}

static void fsf_fill_batch(char keys[][24], char vals[][24],
                           SlotcaskBulkRec *recs, const char *prefix, int n,
                           int shard) {
    int found = 0;
    for (int i = 0; found < n && i < 2000000; i++) {
        snprintf(keys[found], sizeof(keys[0]), "%s%d", prefix, i);
        if (fsf_shard_of(keys[found]) == shard) {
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

/* ── variant a: one request, three windows, window 1 fails ─────────── */

#define FSF_NK 6

static int test_finalize_stops_after_failure(void) {
    Fsf w;
    ASSERT_EQ_INT(fsf_open(&w, 2 /* three windows over six records */), 0,
                  "open db");
    if (t_ctx->failed) { fsf_close(&w); return 1; }

    char keys[FSF_NK + 1][24], vals[FSF_NK + 1][24];
    SlotcaskBulkRec recs[FSF_NK + 1];
    fsf_fill_batch(keys, vals, recs, "r", FSF_NK, 0);
    /* The follow-up write's key must hit the same shard. */
    int found = 0;
    for (int i = 0; !found && i < 2000000; i++) {
        char k[24];
        snprintf(k, sizeof(k), "rLast%d", i);
        if (fsf_shard_of(k) == 0) {
            memcpy(keys[FSF_NK], k, sizeof(keys[0]));
            strcpy(vals[FSF_NK], "vlast");
            memset(&recs[FSF_NK], 0, sizeof(recs[0]));
            recs[FSF_NK].key = keys[FSF_NK];
            recs[FSF_NK].klen = strlen(keys[FSF_NK]);
            recs[FSF_NK].value = vals[FSF_NK];
            recs[FSF_NK].vlen = strlen(vals[FSF_NK]);
            found = 1;
        }
    }
    ASSERT_EQ_INT(found, 1, "same-shard follow-up key found");

    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = 0;
    in.recs = recs;
    in.nrecs = FSF_NK;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks hooks;
    fsf_fill_opts(&in.opts.upsert, &hooks);

    bulk_test_fail_window_finalize_ordinal(1);   /* window 1 fails before K */
    errno = 0;
    int rc = slotcask_bulk_request_execute(&w.db, &in, 1);
    /* execute() maps any per-shard -2 (retained window) to -1/EINPROGRESS;
       the fold's own per-shard verdict stays in in.rc. */
    ASSERT_EQ_INT(in.rc, -2, "shard outcome is the retained -2");
    ASSERT_EQ_INT(rc, -1, "request reports the pending outcome");
    ASSERT_EQ_INT(errno, EINPROGRESS, "request errno EINPROGRESS");
    /* ENG-3 skip: on the fixed tree NO window's apply hook runs — window 1
       fails before A and windows 2..3 are never entered (base re-enters
       the hook for windows 2..3, apply == 4). */
    ASSERT_EQ_INT((int)atomic_load(&hooks.applies), 0,
                  "no window finalized behind the failed one");
    ASSERT_EQ_INT((int)atomic_load(&hooks.prepares), 3,
                  "all three windows prepared");

    /* RED discriminator: on base, windows 2..3 were finalized and cleared
       behind window 1's holes (1 marker); on the fixed tree their markers
       are retained (3 markers) and their records are not yet in the kf. */
    int markers = fsf_marker_count(w.base);
    char msg[128];
    snprintf(msg, sizeof(msg), "windows 2..3 markers retained (%d)", markers);
    ASSERT_EQ_INT(markers, 3, msg);
    for (int i = 2; i < FSF_NK; i++) {
        snprintf(msg, sizeof(msg),
                 "window-2/3 record %d not yet readable (behind the hole)", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 0, msg);
    }
    /* Window 1's records are absent on every tree (its finalize failed). */
    for (int i = 0; i < 2; i++) {
        snprintf(msg, sizeof(msg), "faulted window's record %d unreadable", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 0, msg);
    }
    /* Per-record statuses are untouched by the pending fold. */
    for (int i = 0; i < FSF_NK; i++) {
        snprintf(msg, sizeof(msg), "record %d status untouched", i);
        ASSERT_EQ_INT(recs[i].status, 0, msg);
    }

    /* Disarm and run the gate replay via a follow-up write on the shard. */
    bulk_test_fail_window_finalize_ordinal(0);
    SlotcaskBulkShardInput fin;
    memset(&fin, 0, sizeof(fin));
    fin.kf_shard_id = 0;
    fin.recs = &recs[FSF_NK];
    fin.nrecs = 1;
    fin.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks fhooks;
    fsf_fill_opts(&fin.opts.upsert, &fhooks);
    errno = 0;
    int frc = slotcask_bulk_request_execute(&w.db, &fin, 1);
    ASSERT_EQ_INT(frc, 0, "follow-up write (gate replay) succeeds");

    for (int i = 0; i < FSF_NK + 1; i++) {
        snprintf(msg, sizeof(msg), "key %d readable after gate replay", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 1, msg);
    }
    ASSERT_EQ_INT(fsf_marker_count(w.base), 0, "no markers after replay");
    /* One terminal per retained window: all three were released exactly
       once; none aborted (published) or committed (never converged). */
    ASSERT_EQ_INT((int)atomic_load(&hooks.releases), 3,
                  "each retained window released exactly once");
    ASSERT_EQ_INT((int)atomic_load(&hooks.aborts), 0,
                  "faulted request never aborts (marker was published)");
    ASSERT_EQ_INT((int)atomic_load(&hooks.commits), 0,
                  "faulted request never reports commit_done");
    ASSERT_EQ_INT((int)atomic_load(&fhooks.commits), 1,
                  "follow-up request committed cleanly");

    fsf_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-finalize-stops-after-failure",
              test_finalize_stops_after_failure)

/* ── variant d: one request, three windows, window 1's slot sync fails ──
   Window 1 publishes into the slot but its fdatasync is unconfirmed. Windows
   2..3 would fall back to marker FILES whose directory fsync succeeds, so a
   crash would replay only those, committing behind window 1's flag==0 slots.
   They must not publish at all: their records fail retryably (-1). */
static int test_finalize_stops_after_slot_sync_failure_windows(void) {
    Fsf w;
    ASSERT_EQ_INT(fsf_open(&w, 2 /* three windows over six records */), 0, "open db");
    if (t_ctx->failed) { fsf_close(&w); return 1; }

    char keys[FSF_NK + 1][24], vals[FSF_NK + 1][24];
    SlotcaskBulkRec recs[FSF_NK + 1];
    fsf_fill_batch(keys, vals, recs, "r", FSF_NK, 0);
    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = 0;
    in.recs = recs;
    in.nrecs = FSF_NK;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks hooks;
    fsf_fill_opts(&in.opts.upsert, &hooks);

    marker_slot_test_fail_sync_ordinal(1);   /* window 1's slot sync unconfirmed */
    errno = 0;
    int rc = slotcask_bulk_request_execute(&w.db, &in, 1);
    marker_slot_test_fail_sync_ordinal(0);
    ASSERT_EQ_INT(rc, -1, "request does not report success");
    ASSERT_EQ_INT(in.rc, -2, "window 1 is the retained -2");
    ASSERT_EQ_INT(fsf_marker_count(w.base), 1,
                  "only window 1's slot marker exists (windows 2..3 published none)");
    char msg[96];
    for (int i = 2; i < FSF_NK; i++) {
        snprintf(msg, sizeof(msg), "later-window record %d failed retryably", i);
        ASSERT_EQ_INT(recs[i].status, -1, msg);
        snprintf(msg, sizeof(msg), "later-window record %d unreadable", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 0, msg);
    }
    ASSERT_EQ_INT((int)atomic_load(&hooks.prepares), 1,
                  "only window 1 was planned/prepared");

    /* A follow-up write's gate replay converges window 1 only. */
    char kl[24] = "", vl[24] = "vlast";
    SlotcaskBulkRec rl;
    for (int i = 0; i < 2000000; i++) {
        snprintf(kl, sizeof(kl), "rLast%d", i);
        if (fsf_shard_of(kl) == 0) break;
    }
    memset(&rl, 0, sizeof(rl));
    rl.key = kl; rl.klen = strlen(kl); rl.value = vl; rl.vlen = strlen(vl);
    SlotcaskBulkShardInput fin;
    memset(&fin, 0, sizeof(fin));
    fin.kf_shard_id = 0; fin.recs = &rl; fin.nrecs = 1;
    fin.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks fhooks;
    fsf_fill_opts(&fin.opts.upsert, &fhooks);
    ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &fin, 1), 0,
                  "follow-up write (gate replay) succeeds");
    for (int i = 0; i < 2; i++) {
        snprintf(msg, sizeof(msg), "window-1 record %d readable after replay", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 1, msg);
    }
    for (int i = 2; i < FSF_NK; i++) {
        snprintf(msg, sizeof(msg), "later-window record %d never written", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 0, msg);
    }
    ASSERT_EQ_INT(fsf_marker_count(w.base), 0, "no markers after replay");
    fsf_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-finalize-stops-after-slot-sync-failure-windows",
              test_finalize_stops_after_slot_sync_failure_windows)

/* ── variant b: two-member chain, committer fails ───────────────────── */

#define FSF_CN 1

typedef struct {
    Fsf *w;
    SlotcaskBulkShardInput in;
    int rc;
    int err;
} FsfReq;

static void *fsf_req_thread(void *arg) {
    FsfReq *r = arg;
    errno = 0;
    r->rc = slotcask_bulk_request_execute(&r->w->db, &r->in, 1);
    r->err = errno;
    return NULL;
}

/* Find a pair of shard-0 keys whose kf probe START slot is the same
   (64-slot tier), so the joiner's record plans behind the committer's. */
static int fsf_pinned_pair(char *ka, char *va, char *kb, char *vb,
                           SlotcaskBulkRec *ra, SlotcaskBulkRec *rb) {
    size_t want_slot = (size_t)-1;
    /* Committer: the first shard-0 "ca<n>" key. */
    for (int i = 0; i < 2000000; i++) {
        char k[24];
        snprintf(k, sizeof(k), "ca%d", i);
        if (fsf_shard_of(k) != 0) continue;
        uint8_t h[16];
        compute_hash_raw(k, strlen(k), h);
        want_slot = kf_slot_for(h, FSF_TIER);
        snprintf(ka, 24, "%s", k);
        snprintf(va, 24, "va%d", i);
        memset(ra, 0, sizeof(*ra));
        ra->key = ka; ra->klen = strlen(ka);
        ra->value = va; ra->vlen = strlen(va);
        break;
    }
    if (want_slot == (size_t)-1) return 0;
    /* Joiner: the first shard-0 "cb<n>" key probing from the same slot. */
    for (int j = 0; j < 2000000; j++) {
        char k[24];
        snprintf(k, sizeof(k), "cb%d", j);
        if (fsf_shard_of(k) != 0) continue;
        uint8_t h[16];
        compute_hash_raw(k, strlen(k), h);
        if (kf_slot_for(h, FSF_TIER) != want_slot) continue;
        snprintf(kb, 24, "%s", k);
        snprintf(vb, 24, "vb%d", j);
        memset(rb, 0, sizeof(*rb));
        rb->key = kb; rb->klen = strlen(kb);
        rb->value = vb; rb->vlen = strlen(vb);
        return 1;
    }
    return 0;
}

static int fsf_chain_slot_mode;   /* 1: fail the committer's slot fdatasync instead */
static int fsf_chain_body(void) {
    Fsf *w = calloc(1, sizeof(*w));
    ASSERT_NOT_NULL(w, "alloc");
    if (!w) return 1;
    if (fsf_open(w, 4096 /* each member one window */) != 0) {
        ASSERT_TRUE(0, "open db");
        fsf_close(w); free(w);
        return 1;
    }

    static char ka[24], va[24], kb[24], vb[24];
    static SlotcaskBulkRec ra, rb;
    ASSERT_EQ_INT(fsf_pinned_pair(ka, va, kb, vb, &ra, &rb), 1,
                  "probe-pinned committer/joiner key pair found");

    FsfReq reqa, reqb;
    memset(&reqa, 0, sizeof(reqa));
    memset(&reqb, 0, sizeof(reqb));
    reqa.w = reqb.w = w;
    reqa.in.kf_shard_id = reqb.in.kf_shard_id = 0;
    reqa.in.recs = &ra; reqa.in.nrecs = FSF_CN;
    reqb.in.recs = &rb; reqb.in.nrecs = FSF_CN;
    reqa.in.kind = reqb.in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    static FsfHooks ha, hb;
    fsf_fill_opts(&reqa.in.opts.upsert, &ha);
    fsf_fill_opts(&reqb.in.opts.upsert, &hb);

    pthread_t tha = 0, thb = 0;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, FSF_TIER);
    g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
    g_shard_test_pause_occurrence = 1;

    if (fsf_chain_slot_mode)   /* committer's slot publish: written, sync unconfirmed */
        marker_slot_test_fail_sync_ordinal(1);
    else
        bulk_test_fail_member_finalize_ordinal(1);   /* committer fails before K */
    if (pthread_create(&tha, NULL, fsf_req_thread, &reqa) != 0) {
        ASSERT_TRUE(0, "spawn committer");
        marker_slot_test_fail_sync_ordinal(0);
        bulk_test_fail_member_finalize_ordinal(0);
        atomic_store(&g_shard_test_pause_release, 1);
        fsf_close(w); free(w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 1; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                "committer parked at PRE_MERGE");

    g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
    g_shard_test_pause_occurrence = 1;
    if (pthread_create(&thb, NULL, fsf_req_thread, &reqb) != 0) {
        ASSERT_TRUE(0, "spawn joiner");
        marker_slot_test_fail_sync_ordinal(0);
        bulk_test_fail_member_finalize_ordinal(0);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        fsf_close(w); free(w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 2; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 2,
                "joiner queued before the committer's take");
    atomic_store(&g_shard_test_pause_release, 1);
    pthread_join(tha, NULL);
    pthread_join(thb, NULL);

    char msg[160];
    /* execute() maps any retained (-2) member to -1/EINPROGRESS; the
       fold's own verdict lives in in.rc. Committer: pending on every
       tree (its finalize failed). Joiner: the RED discriminator — base
       finalizes it behind the committer's hole and acks success; the
       fixed tree skips it and reports the pending outcome. */
    ASSERT_EQ_INT(reqa.in.rc, -2, "committer fold verdict is the retained -2");
    ASSERT_EQ_INT(reqa.rc, -1, "committer reports the pending outcome");
    ASSERT_EQ_INT(reqa.err, EINPROGRESS, "committer errno EINPROGRESS");
    /* Slot mode: the joiner never publishes (an unconfirmed slot intent must
       not be followed by a durable later marker), so it fails retryably
       (-1/EIO, nothing staged) instead of pending. */
    ASSERT_EQ_INT(reqb.in.rc, fsf_chain_slot_mode ? -1 : -2,
                  "joiner fold verdict (-2 retained, or -1 retryable in slot mode)");
    ASSERT_EQ_INT(reqb.rc, -1, "joiner reports the pending/failed outcome");
    ASSERT_EQ_INT(reqb.err, fsf_chain_slot_mode ? EIO : EINPROGRESS,
                  "joiner errno (EINPROGRESS, or EIO in slot mode)");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_chains), 1,
                  "one merged chain");

    snprintf(msg, sizeof(msg), "committer key unreadable before replay (%.24s)", ka);
    ASSERT_EQ_INT(fsf_readable(w, ka, va), 0, msg);
    snprintf(msg, sizeof(msg), "joiner key unreadable before replay (%.24s)", kb);
    ASSERT_EQ_INT(fsf_readable(w, kb, vb), 0, msg);
    ASSERT_EQ_INT(fsf_exists_probe(w, ka), 0, "committer key not exists");
    ASSERT_EQ_INT(fsf_exists_probe(w, kb), 0, "joiner key not exists");
    ASSERT_EQ_INT(fsf_marker_count(w->base), fsf_chain_slot_mode ? 1 : 2,
                  "retained markers (the joiner publishes none in slot mode)");

    /* Disarm; a follow-up write on the shard runs the gate replay, which
       converges both retained markers in marker order. */
    bulk_test_fail_member_finalize_ordinal(0);
    marker_slot_test_fail_sync_ordinal(0);
    static SlotcaskBulkRec rlast;
    static char kl[24], vl[24];
    int found = 0;
    for (int i = 0; !found && i < 2000000; i++) {
        snprintf(kl, sizeof(kl), "cl%d", i);
        if (fsf_shard_of(kl) == 0) {
            strcpy(vl, "vlast");
            memset(&rlast, 0, sizeof(rlast));
            rlast.key = kl; rlast.klen = strlen(kl);
            rlast.value = vl; rlast.vlen = strlen(vl);
            found = 1;
        }
    }
    ASSERT_EQ_INT(found, 1, "same-shard follow-up key found");
    SlotcaskBulkShardInput fin;
    memset(&fin, 0, sizeof(fin));
    fin.kf_shard_id = 0;
    fin.recs = &rlast; fin.nrecs = 1;
    fin.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks fhooks;
    fsf_fill_opts(&fin.opts.upsert, &fhooks);
    errno = 0;
    int frc = slotcask_bulk_request_execute(&w->db, &fin, 1);
    ASSERT_EQ_INT(frc, 0, "follow-up write (gate replay) succeeds");

    snprintf(msg, sizeof(msg), "committer key readable after replay (%.24s)", ka);
    ASSERT_EQ_INT(fsf_readable(w, ka, va), 1, msg);
    snprintf(msg, sizeof(msg), "joiner key readable after replay (%.24s)", kb);
    ASSERT_EQ_INT(fsf_readable(w, kb, vb), fsf_chain_slot_mode ? 0 : 1, msg);
    snprintf(msg, sizeof(msg), "follow-up key readable (%.24s)", kl);
    ASSERT_EQ_INT(fsf_readable(w, kl, vl), 1, msg);
    ASSERT_EQ_INT(fsf_exists_probe(w, ka), 1, "committer key exists");
    ASSERT_EQ_INT(fsf_exists_probe(w, kb), fsf_chain_slot_mode ? 0 : 1, "joiner key exists");
    ASSERT_EQ_INT(fsf_marker_count(w->base), 0, "no markers after replay");

    /* Exactly one terminal hook per member, no matter the skip. */
    ASSERT_EQ_INT((int)atomic_load(&ha.releases), 1,
                  "committer released exactly once");
    ASSERT_EQ_INT((int)atomic_load(&ha.commits), 0,
                  "committer never commit_done");
    ASSERT_EQ_INT((int)atomic_load(&ha.aborts), 0,
                  "committer never abort");
    if (fsf_chain_slot_mode) {
        /* Never planned, so nothing was prepared and no hook may fire. */
        ASSERT_EQ_INT((int)(atomic_load(&hb.releases) + atomic_load(&hb.aborts) +
                            atomic_load(&hb.commits)), 0,
                      "unpublished joiner fired no terminal hook");
    } else
    ASSERT_EQ_INT((int)atomic_load(&hb.releases), 1,
                  "skipped joiner released exactly once");
    ASSERT_EQ_INT((int)atomic_load(&hb.commits), 0,
                  "skipped joiner never commit_done");
    if (!fsf_chain_slot_mode)
    ASSERT_EQ_INT((int)atomic_load(&hb.aborts), 0,
                  "skipped joiner never abort");
    ASSERT_EQ_INT((int)atomic_load(&fhooks.commits), 1,
                  "follow-up committed cleanly");

    fsf_close(w);
    free(w);
    return t_ctx->failed > 0 ? 1 : 0;
}
static int test_finalize_stops_after_failure_chain(void) {
    fsf_chain_slot_mode = 0;
    return fsf_chain_body();
}
TEST_REGISTER_FILE_MARKERS("test-finalize-stops-after-failure-chain",
              test_finalize_stops_after_failure_chain)

/* Variant c: marker SLOT mode. The committer's slot publish reports an
   unconfirmed fdatasync, so its finalize is skipped (marker_dir_failed) and
   the joiner must be held back behind its holes exactly as for a failed
   finalize (review finding: the skip used to return 0 and not stop the
   chain). */
static int test_finalize_stops_after_slot_sync_failure(void) {
    fsf_chain_slot_mode = 1;
    return fsf_chain_body();
}
TEST_REGISTER("test-finalize-stops-after-slot-sync-failure",
              test_finalize_stops_after_slot_sync_failure)

/* ── variant e (convergence smoke test): window 1's K-store pwrite fails ──
   The failed pwrite is parked per thread; the deferred request must fail the
   window at its own apply (not leave the error for whichever sync on this
   thread runs next). Contract pinned here: the fault surfaces exactly once
   and, after the request and a follow-up write, every record is readable and
   no marker is left (no acknowledged-but-lost window). The cross-window
   absorption interleaving itself (abandoned reservations in a later window)
   is not constructible with the current harness. */
static int test_finalize_kf_pwrite_failure_windows(void) {
    Fsf w;
    ASSERT_EQ_INT(fsf_open(&w, 2 /* three windows over six records */), 0, "open db");
    if (t_ctx->failed) { fsf_close(&w); return 1; }

    char keys[FSF_NK][24], vals[FSF_NK][24];
    SlotcaskBulkRec recs[FSF_NK];
    fsf_fill_batch(keys, vals, recs, "e", FSF_NK, 0);

    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = 0;
    in.recs = recs;
    in.nrecs = FSF_NK;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks hooks;
    fsf_fill_opts(&in.opts.upsert, &hooks);

    int before = slotcask_test_kf_pwrite_surfaced();
    slotcask_test_kf_pwrite_fail_next(EIO);
    int rc = slotcask_bulk_request_execute(&w.db, &in, 1);
    slotcask_test_kf_pwrite_fail_next(0);
    ASSERT_EQ_INT(slotcask_test_kf_pwrite_parked(), 0,
                  "no K-store pwrite error left parked on this thread");
    ASSERT_EQ_INT(slotcask_test_kf_pwrite_surfaced() - before, 1,
                  "the failed kf pwrite surfaced exactly once");
    (void)rc;   /* the request may recover the window itself or leave it retained */

    /* A follow-up write on the shard replays any retained window. */
    char kk[1][24], vv[1][24];
    SlotcaskBulkRec one[1];
    fsf_fill_batch(kk, vv, one, "f", 1, 0);
    SlotcaskBulkShardInput fin;
    memset(&fin, 0, sizeof(fin));
    fin.kf_shard_id = 0;
    fin.recs = one;
    fin.nrecs = 1;
    fin.kind = SLOTCASK_BULK_INPUT_UPSERT;
    FsfHooks fhooks;
    fsf_fill_opts(&fin.opts.upsert, &fhooks);
    ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &fin, 1), 0,
                  "follow-up write succeeds");
    char msg[64];
    for (int i = 0; i < FSF_NK; i++) {
        snprintf(msg, sizeof(msg), "key %d readable after replay", i);
        ASSERT_EQ_INT(fsf_readable(&w, keys[i], vals[i]), 1, msg);
    }
    ASSERT_EQ_INT(fsf_marker_count(w.base), 0, "no markers after replay");
    fsf_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-finalize-kf-pwrite-failure-windows",
              test_finalize_kf_pwrite_failure_windows)
