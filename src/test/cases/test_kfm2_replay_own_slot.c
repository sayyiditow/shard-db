/* ENG-4 (docs/plans/2026-12-01-audit-engine-fixes.md Task 6): KFM2 upsert
 * replay must accept a planned slot that already holds THIS record
 * (flag==1, 16-byte hash match, (stream,file,offset) == the marker's NEW
 * location — the same identity guard kf_commit_planned_slot's re-entry
 * check uses). On the unfixed tree the insert branch fails closed
 * (step3_rc = -1) whenever the planned slot holds flag==1, because the
 * probe from the hash start stopped at an EARLIER flag==0 slot and never
 * reached the record's own slot.
 *
 * State crafted (in-process, deferred coordinator + kf surgery):
 *   - A two-member commit chain: committer keyA (probe start slot S),
 *     joiner keyB (SAME probe start slot S). keyA plans slot S; keyB
 *     plans S+1 behind keyA's reservation.
 *   - The committer's finalize fails before A (member fault knob) and
 *     the ENG-3 skip keeps the joiner's finalize from running: both
 *     markers stay retained, keyA is staged (segment flag==0, kf slot S
 *     unwritten), keyB is staged at S+1.
 *   - Kf surgery (no request owns the shard gate): keyB's kf entry is
 *     written at S+1 exactly as its K step would have stored it — flag 1,
 *     hash(keyB), (stream,file,offset) == marker keyB's NEW location —
 *     and the header total bumped to 1. This is the crash state "the K
 *     store landed but the marker was never cleared".
 *   - The markers are renamed so keyB's sorts first (marker_ref_cmp
 *     orders by (kf_shard, batch_id, nonce); the nonce lives only in the
 *     name — content is self-describing), so keyB's marker replays while
 *     slot S is still a hole.
 *
 * Red on base: the follow-up single-record write's marker gate replays
 * keyB's marker; kf_lookup stops at the flag==0 hole (not found); the
 * planned-slot branch sees flag==1 at S+1 and fails closed — the write
 * wedges. Green: the replay accepts the slot as already committed, both
 * markers clear, keyA/keyB/follow-up all read back, and the kf header
 * totals are consistent (live == 3, deleted == 0).
 *
 * In-process slotcask (own tmpdir, kf tier 64 via the W1 seam, no
 * daemon, no fixed ports/paths).
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_db_internal.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define KOS_SPLITS 8
#define KOS_TIER 64

static void kos_rm_rf(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

/* No-op window hooks (state NULL). */
static int kos_prepare(SlotcaskBulkRec *recs, const size_t *active,
                       size_t nactive, void *ctx, void **out_window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    *out_window_state = NULL;
    return 0;
}
static int kos_apply(SlotcaskBulkRec *recs, const size_t *active,
                     size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx; (void)window_state;
    return 0;
}
static void kos_terminal(void *ctx, void *window_state) {
    (void)ctx; (void)window_state;
}

static void kos_fill_opts(SlotcaskBulkOpts *o) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = kos_prepare;
    o->apply_window = kos_apply;
    o->commit_done = kos_terminal;
    o->release_window = kos_terminal;
    o->abort_window = kos_terminal;
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
    int opened;
} Kos;

static int kos_open(Kos *w) {
    memset(w, 0, sizeof(*w));
    atomic_store(&g_shard_test_kf_initial_slots, KOS_TIER);
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-replay-own-slot-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    if (slotcask_open(&w->db, w->base, KOS_SPLITS, 1, 64) != 0) return -1;
    w->opened = 1;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, KOS_TIER);
    return 0;
}

static void kos_close(Kos *w) {
    if (w->opened) slotcask_close(&w->db);
    kos_rm_rf(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int kos_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, KOS_SPLITS);
}

static int kos_marker_count(const char *base, char paths[][PATH_MAX], int max) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", base);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) {
            if (n < max) snprintf(paths[n], PATH_MAX, "%s/%s", kdir, e->d_name);
            n++;
        }
    }
    closedir(d);
    return n;
}

typedef struct {
    Kos *w;
    SlotcaskBulkShardInput in;
    int rc;
    int err;
} KosReq;

static void *kos_req_thread(void *arg) {
    KosReq *r = arg;
    errno = 0;
    r->rc = slotcask_bulk_request_execute(&r->w->db, &r->in, 1);
    r->err = errno;
    return NULL;
}

static int test_kfm2_replay_own_slot(void) {
    Kos w;
    ASSERT_EQ_INT(kos_open(&w), 0, "open db");
    if (t_ctx->failed) { kos_close(&w); return 1; }
    char msg[160];

    /* Committer keyA: the first shard-0 "ka<n>" key. Joiner keyB: the
       first shard-0 "kb<n>" key probing from the SAME slot. Follow-up
       key: any shard-0 key. */
    size_t start_slot = (size_t)-1;
    static char ka[24], va[24], kb[24], vb[24], kf[24], vf[24];
    static SlotcaskBulkRec ra, rb, rf;
    int found = 0;
    for (int i = 0; i < 2000000 && !found; i++) {
        snprintf(ka, sizeof(ka), "ka%d", i);
        if (kos_shard_of(ka) != 0) continue;
        uint8_t h[16];
        compute_hash_raw(ka, strlen(ka), h);
        start_slot = kf_slot_for(h, KOS_TIER);
        snprintf(va, sizeof(va), "va%d", i);
        memset(&ra, 0, sizeof(ra));
        ra.key = ka; ra.klen = strlen(ka);
        ra.value = va; ra.vlen = strlen(va);
        found = 1;
    }
    ASSERT_EQ_INT(found, 1, "committer key found");
    found = 0;
    for (int j = 0; j < 2000000 && !found; j++) {
        snprintf(kb, sizeof(kb), "kb%d", j);
        if (kos_shard_of(kb) != 0) continue;
        uint8_t h[16];
        compute_hash_raw(kb, strlen(kb), h);
        if (kf_slot_for(h, KOS_TIER) != start_slot) continue;
        snprintf(vb, sizeof(vb), "vb%d", j);
        memset(&rb, 0, sizeof(rb));
        rb.key = kb; rb.klen = strlen(kb);
        rb.value = vb; rb.vlen = strlen(vb);
        found = 1;
    }
    ASSERT_EQ_INT(found, 1, "same-probe-start joiner key found");
    found = 0;
    for (int f = 0; f < 2000000 && !found; f++) {
        snprintf(kf, sizeof(kf), "kf%d", f);
        if (kos_shard_of(kf) == 0) {
            snprintf(vf, sizeof(vf), "vf%d", f);
            memset(&rf, 0, sizeof(rf));
            rf.key = kf; rf.klen = strlen(kf);
            rf.value = vf; rf.vlen = strlen(vf);
            found = 1;
        }
    }
    ASSERT_EQ_INT(found, 1, "follow-up key found");

    KosReq reqa, reqb;
    memset(&reqa, 0, sizeof(reqa));
    memset(&reqb, 0, sizeof(reqb));
    reqa.w = reqb.w = &w;
    reqa.in.kf_shard_id = reqb.in.kf_shard_id = 0;
    reqa.in.recs = &ra; reqa.in.nrecs = 1;
    reqb.in.recs = &rb; reqb.in.nrecs = 1;
    reqa.in.kind = reqb.in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    kos_fill_opts(&reqa.in.opts.upsert);
    kos_fill_opts(&reqb.in.opts.upsert);

    /* Choreography: committer parks at PRE_MERGE; joiner queues at
       GATE_WAIT; the committer's finalize fails before A (member knob)
       and the ENG-3 skip leaves the joiner unfinalized. Both markers
       stay retained; both records stay staged. */
    pthread_t tha = 0, thb = 0;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, KOS_TIER);
    g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
    g_shard_test_pause_occurrence = 1;
    bulk_test_fail_member_finalize_ordinal(1);

    if (pthread_create(&tha, NULL, kos_req_thread, &reqa) != 0) {
        ASSERT_TRUE(0, "spawn committer");
        atomic_store(&g_shard_test_pause_release, 1);
        kos_close(&w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 1; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                "committer parked at PRE_MERGE");

    g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
    g_shard_test_pause_occurrence = 1;
    if (pthread_create(&thb, NULL, kos_req_thread, &reqb) != 0) {
        ASSERT_TRUE(0, "spawn joiner");
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        kos_close(&w);
        return t_ctx->failed > 0 ? 1 : 0;
    }
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < 2; i++)
        usleep(1000);
    ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 2,
                "joiner queued before the committer's take");
    atomic_store(&g_shard_test_pause_release, 1);
    pthread_join(tha, NULL);
    pthread_join(thb, NULL);
    ASSERT_EQ_INT(reqa.in.rc, -2, "committer fold verdict retained");
    ASSERT_EQ_INT(reqb.in.rc, -2, "joiner fold verdict retained");

    char paths[4][PATH_MAX];
    ASSERT_EQ_INT(kos_marker_count(w.base, paths, 4), 2,
                  "two markers retained");
    uint64_t total = 0, deleted = 0;
    ASSERT_EQ_INT(slotcask_sum_kf_totals(&w.db, &total, &deleted), 0,
                  "kf totals readable");
    ASSERT_EQ_INT((int)total, 0, "nothing committed yet (both staged)");

    /* Identify the markers by their planned slots: keyA's == S,
       keyB's == S+1. */
    KfMarkerSlot mslot = {0};
    char patha[PATH_MAX], pathb[PATH_MAX];
    int identified = 0;
    for (int i = 0; i < 2; i++) {
        KfMarkerSlot slots[4];
        size_t count = 0;
        if (kf_batch_marker_read_path_for_test(paths[i], slots, 4,
                                               &count) != 0 || count != 1)
            continue;
        if ((uint32_t)slots[0].kf_slot == (uint32_t)start_slot) {
            snprintf(patha, sizeof(patha), "%s", paths[i]);
            identified |= 1;
        } else if ((uint32_t)slots[0].kf_slot ==
                   (uint32_t)start_slot + 1) {
            snprintf(pathb, sizeof(pathb), "%s", paths[i]);
            memcpy(&mslot, &slots[0], sizeof(mslot));
            identified |= 2;
        }
    }
    ASSERT_EQ_INT(identified, 3, "both markers identified by planned slot");

    /* Kf surgery (no request owns the shard gate): store keyB's kf entry
       at S+1 exactly as its K step would have — flag 1, hash(keyB), and
       the marker's NEW location — then bump the header total to 1. */
    {
        uint8_t hb[16];
        compute_hash_raw(kb, strlen(kb), hb);
        SlotcaskKfEntry e;
        memset(&e, 0, sizeof(e));
        memcpy(e.hash, hb, 16);
        e.flag = 1;
        e.stream_id = mslot.new_stream_id;
        e.file_id = mslot.new_file_id;
        e.offset = mslot.new_offset;
        char kpath[PATH_MAX];
        snprintf(kpath, sizeof(kpath), "%s/data/kf/000.kf", w.base);
        int fd = open(kpath, O_RDWR | O_CLOEXEC);
        ASSERT_TRUE(fd >= 0, "open kf shard for surgery");
        if (fd < 0) { kos_close(&w); return 1; }
        SlotcaskKfHeader hdr;
        ssize_t nr = pread(fd, &hdr, sizeof(hdr), 0);
        ASSERT_EQ_INT((int)nr, (int)sizeof(hdr), "read kf header");
        hdr.total = 1;
        ssize_t nw1 = pwrite(fd, &hdr, sizeof(hdr), 0);
        ssize_t nw2 = pwrite(fd, &e, sizeof(e),
                             (off_t)(SLOTCASK_KF_HDR_SIZE +
                                     (size_t)(start_slot + 1) * sizeof(e)));
        int src = fsync(fd);
        close(fd);
        ASSERT_EQ_INT((int)nw1, (int)sizeof(hdr), "header surgery written");
        ASSERT_EQ_INT((int)nw2, (int)sizeof(e), "kf entry surgery written");
        ASSERT_EQ_INT(src, 0, "surgery fsynced");
    }
    /* The record is committed but unreachable: its probe stops at S. */
    ASSERT_EQ_INT(slotcask_exists(&w.db, kb, strlen(kb)), 0,
                  "joiner record committed but behind the hole");
    ASSERT_EQ_INT(slotcask_sum_kf_totals(&w.db, &total, &deleted), 0,
                  "kf totals readable after surgery");
    ASSERT_EQ_INT((int)total, 1, "kf header total == 1 (surgery)");

    /* Rename so keyB's marker sorts first (nonce 1; any retained
       marker's real nonce is far above 1). */
    {
        char bpath[PATH_MAX];
        snprintf(bpath, sizeof(bpath),
                 "%s/data/kf/000_batch_0_0000000000000001_marker.dat",
                 w.base);
        ASSERT_EQ_INT(rename(pathb, bpath), 0,
                      "renamed keyB marker to sort first");
        snprintf(pathb, sizeof(pathb), "%s", bpath);
    }

    /* Disarm; the follow-up single-record write runs the marker gate:
       keyB's marker replays FIRST (slot S still a hole), then keyA's. */
    bulk_test_fail_member_finalize_ordinal(0);
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, KOS_TIER);
    bulk_barrier_seq_log_reset();

    SlotcaskUpsertOpts so;
    memset(&so, 0, sizeof(so));
    errno = 0;
    int rc = slotcask_upsert_with_hooks(&w.db, 0, kf, strlen(kf),
                                        vf, strlen(vf), &so, NULL);
    snprintf(msg, sizeof(msg), "follow-up write through the gate succeeds "
             "(rc=%d errno=%s)", rc, strerror(errno));
    ASSERT_EQ_INT(rc, 0, msg);

    ASSERT_EQ_INT(kos_marker_count(w.base, paths, 4), 0,
                  "both markers cleared after replay");
    /* Durability pin: the own-slot accept must sync its slot+header
       BEFORE any marker clear begins. The tag log records both events in
       order; the accept (keyB's marker) replays first. */
    {
        long ntags = bulk_barrier_seq_log_count();
        int sync_at = -1, clear_at = -1;
        for (long k = 0; k < ntags; k++) {
            uint64_t tg = bulk_barrier_seq_log_at((int)k);
            if (tg == BULK_BARRIER_SEQ_OWN_SLOT_SYNC && sync_at < 0)
                sync_at = (int)k;
            if (tg == BULK_BARRIER_SEQ_MARKER_CLEAR_BEGIN && clear_at < 0)
                clear_at = (int)k;
        }
        ASSERT_TRUE(sync_at >= 0, "own-slot accept branch ran and synced");
        ASSERT_TRUE(clear_at >= 0, "a marker clear ran");
        ASSERT_TRUE(sync_at < clear_at,
                    "own-slot accept syncs the kf slot before the clear");
    }

    void *v = NULL; size_t vl = 0;
    ASSERT_EQ_INT(slotcask_get(&w.db, ka, strlen(ka), &v, &vl), 0,
                  "committer record readable after replay");
    int ok = v && vl == strlen(va) && memcmp(v, va, vl) == 0;
    free(v); v = NULL;
    ASSERT_TRUE(ok, "committer record content");
    ASSERT_EQ_INT(slotcask_get(&w.db, kb, strlen(kb), &v, &vl), 0,
                  "joiner record readable after replay");
    ok = v && vl == strlen(vb) && memcmp(v, vb, vl) == 0;
    free(v); v = NULL;
    ASSERT_TRUE(ok, "joiner record content");
    ASSERT_EQ_INT(slotcask_get(&w.db, kf, strlen(kf), &v, &vl), 0,
                  "follow-up record readable");
    ok = v && vl == strlen(vf) && memcmp(v, vf, vl) == 0;
    free(v); v = NULL;
    ASSERT_TRUE(ok, "follow-up record content");

    ASSERT_EQ_INT(slotcask_sum_kf_totals(&w.db, &total, &deleted), 0,
                  "kf totals readable");
    ASSERT_EQ_INT((int)total, 3, "kf header total == 3 live records");
    ASSERT_EQ_INT((int)deleted, 0, "kf header deleted == 0");

    kos_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-kfm2-replay-own-slot", test_kfm2_replay_own_slot)
