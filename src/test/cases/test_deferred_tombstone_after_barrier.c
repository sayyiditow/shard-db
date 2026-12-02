/* ENG-5 (docs/plans/2026-12-01-audit-engine-fixes.md Task 7): on the
 * deferred path the OLD record's tombstone (T) must be STORED by the
 * request commit barrier — after the merged index flush (step 1) and the
 * K flush (step 2) — never during finalize. Storing T in finalize lets
 * another request's sync of the SHARED stream file make T durable alone
 * (K/I still in flight), and the replay shortcuts read "OLD already
 * tombstoned" (Gap-C) as "the whole update converged", skipping the very
 * index diff that would have converged it.
 *
 * Chosen observation route (per the plan's either/or): IN-PROCESS
 * through slotcask_bulk_request_execute — the barrier-order log (index flush,
 * K flush, activation sync, then the T store) and the
 * mapped segment bytes are directly readable here, and the park seam is
 * the deterministic SHARD_TEST_PHASE handshake pause
 * (SHARD_TEST_PHASE_BEFORE_BARRIER, between per-member finalize and the
 * merged barrier) rather than a time-based durability_test_pause.
 *
 * Flow: one stream (streams=1), so every OLD payload sits in the SAME
 * segment file. Two keys are inserted, then bulk-updated through the
 * deferred request, which parks at BEFORE_BARRIER. Parked state: OLD
 * flags are still 1 and NEW flags are 1 (both trees — that is the fix's
 * contract; base shows OLD already 2, which is the red). Release; the
 * request returns success; OLD flags are 2; the barrier-order log shows
 * the merged index flush (tag 1) and the K flush (tag 2) BEFORE the T
 * store (tag 3). A concurrent-shard sync variant: while parked, a second
 * request on a DIFFERENT kf shard runs to completion (with streams=1 it
 * shares the same segment file) — its barrier sync may flush the shared
 * stream file; the parked request's OLD flags must still be 1 at that
 * moment (base: already 2), because T is stored only by the parked
 * request's own barrier.
 * Observation limits (stated honestly): flags are asserted through the
 * mapped/page-cache bytes, not through a power-loss simulation; the
 * ordering invariant is asserted through the tag log.
 *
 * In-process slotcask (own tmpdir, kf tier 64 via the W1 seam, no
 * daemon, no fixed ports/paths).
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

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

#define DTB_SPLITS 8
#define DTB_TIER 64
#define DTB_NK 2

static void dtb_rm_rf(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

static int dtb_prepare(SlotcaskBulkRec *recs, const size_t *active,
                       size_t nactive, void *ctx, void **out_window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    *out_window_state = NULL;
    return 0;
}
static int dtb_apply(SlotcaskBulkRec *recs, const size_t *active,
                     size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx; (void)window_state;
    return 0;
}
static void dtb_terminal(void *ctx, void *window_state) {
    (void)ctx; (void)window_state;
}

static void dtb_fill_opts(SlotcaskBulkOpts *o) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = dtb_prepare;
    o->apply_window = dtb_apply;
    o->commit_done = dtb_terminal;
    o->release_window = dtb_terminal;
    o->abort_window = dtb_terminal;
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
    int opened;
} Dtb;

static int dtb_open(Dtb *w) {
    memset(w, 0, sizeof(*w));
    atomic_store(&g_shard_test_kf_initial_slots, DTB_TIER);
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-tombstone-barrier-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX], s[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    snprintf(s, sizeof(s), "%s/data/streams/000", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    if (slotcask_open(&w->db, w->base, DTB_SPLITS, 1, 64) != 0) return -1;
    (void)s;
    w->opened = 1;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, DTB_TIER);
    return 0;
}

static void dtb_close(Dtb *w) {
    if (w->opened) slotcask_close(&w->db);
    dtb_rm_rf(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int dtb_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, DTB_SPLITS);
}

/* Flag byte (offset+18) of the record whose key AND value bytes match
 * (OLD and NEW records of an update share the key; the values differ),
 * found by walking the little-endian record headers of stream 0 / file
 * 0. */
static int dtb_seg_flag(const Dtb *w, const char *key, const char *val,
                        uint8_t *out_flag) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/data/streams/000/000000.dat", w->base);
    int fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -1;
    size_t klen_want = strlen(key);
    uint64_t off = 0;
    int rc = -1;
    for (;;) {
        uint8_t hdr[24];
        ssize_t nr = pread(fd, hdr, sizeof(hdr), (off_t)off);
        if (nr != (ssize_t)sizeof(hdr)) break;   /* EOF / partial */
        uint16_t klen; uint32_t vlen;
        memcpy(&klen, hdr + 16, 2);
        memcpy(&vlen, hdr + 20, 4);
        size_t total = 24 + (size_t)klen + vlen;
        total = (total + 7) & ~(size_t)7;
        size_t vlen_want = strlen(val);
        if (klen == klen_want && vlen == vlen_want) {
            char kb[128], vb[128];
            nr = pread(fd, kb, klen, (off_t)(off + 24));
            nr = pread(fd, vb, vlen, (off_t)(off + 24 + klen));
            if (nr == (ssize_t)vlen && memcmp(kb, key, klen) == 0 &&
                memcmp(vb, val, vlen) == 0) {
                uint8_t flag;
                nr = pread(fd, &flag, 1, (off_t)(off + 18));
                if (nr == 1) { *out_flag = flag; rc = 0; }
                break;
            }
        }
        off += total;
    }
    close(fd);
    return rc;
}

typedef struct {
    Dtb *w;
    SlotcaskBulkShardInput in;
    int rc;
    int err;
} DtbReq;

static void *dtb_req_thread(void *arg) {
    DtbReq *r = arg;
    errno = 0;
    r->rc = slotcask_bulk_request_execute(&r->w->db, &r->in, 1);
    r->err = errno;
    return NULL;
}

static void dtb_fill_recs(SlotcaskBulkRec *recs, char (*keys)[24],
                          char (*vals)[24], const char *prefix, int n,
                          int shard) {
    int found = 0;
    for (int i = 0; found < n && i < 2000000; i++) {
        snprintf(keys[found], sizeof(keys[0]), "%s%d", prefix, i);
        if (dtb_shard_of(keys[found]) == shard) {
            snprintf(vals[found], sizeof(vals[0]), "%s%d", prefix, found);
            memset(&recs[found], 0, sizeof(recs[0]));
            recs[found].key = keys[found];
            recs[found].klen = strlen(keys[found]);
            recs[found].value = vals[found];
            recs[found].vlen = strlen(vals[found]);
            found++;
        }
    }
}

static int test_deferred_tombstone_after_barrier(void) {
    Dtb w;
    ASSERT_EQ_INT(dtb_open(&w), 0, "open db");
    if (t_ctx->failed) { dtb_close(&w); return 1; }
    char msg[160];

    /* Two same-shard keys; one stream file holds every payload. */
    static char k1[DTB_NK][24], v1[DTB_NK][24], k2[DTB_NK][24], v2[DTB_NK][24];
    static SlotcaskBulkRec r1[DTB_NK], r2[DTB_NK];
    dtb_fill_recs(r1, k1, v1, "t", DTB_NK, 0);
    for (int i = 0; i < DTB_NK; i++) {
        snprintf(k2[i], sizeof(k2[i]), "%s", k1[i]);
        snprintf(v2[i], sizeof(v2[i]), "u%d", i);
        memset(&r2[i], 0, sizeof(r2[0]));
        r2[i].key = k2[i]; r2[i].klen = strlen(k2[i]);
        r2[i].value = v2[i]; r2[i].vlen = strlen(v2[i]);
    }

    SlotcaskBulkShardInput in1, in2;
    memset(&in1, 0, sizeof(in1));
    memset(&in2, 0, sizeof(in2));
    in1.kf_shard_id = in2.kf_shard_id = 0;
    in1.recs = r1; in1.nrecs = DTB_NK;
    in2.recs = r2; in2.nrecs = DTB_NK;
    in1.kind = in2.kind = SLOTCASK_BULK_INPUT_UPSERT;
    dtb_fill_opts(&in1.opts.upsert);
    dtb_fill_opts(&in2.opts.upsert);

    /* Seed: plain inserts (their barrier tags are reset away below). */
    errno = 0;
    ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &in1, 1), 0,
                  "seed insert succeeds");
    for (int i = 0; i < DTB_NK; i++) {
        void *v = NULL; size_t vl = 0;
        ASSERT_EQ_INT(slotcask_get(&w.db, k1[i], strlen(k1[i]), &v, &vl), 0,
                      "seed record readable");
        int ok = v && vl == strlen(v1[i]) && memcmp(v, v1[i], vl) == 0;
        free(v);
        ASSERT_TRUE(ok, "seed record content");
    }

    /* The deferred UPDATE request, parked between finalize and the
       merged barrier. */
    DtbReq req;
    memset(&req, 0, sizeof(req));
    req.w = &w;
    req.in = in2;
    g_shard_test_pause_phase = SHARD_TEST_PHASE_BEFORE_BARRIER;
    g_shard_test_pause_occurrence = 1;
    bulk_barrier_seq_log_reset();
    pthread_t th;
    ASSERT_EQ_INT(pthread_create(&th, NULL, dtb_req_thread, &req), 0,
                  "spawn update request");

    /* Deterministic choreography: wait until the UPDATE's chain has
       actually taken the pause (occurrence 1) before starting the
       concurrent request, so the insert can never steal the park slot
       and run its barrier interleaved with the update's. */
    for (int i = 0; i < 30000; i++) {
        if (atomic_load(&g_shard_test_pause_hits) >= 1) break;
        struct timespec ts = { 0, 1000000L };
        nanosleep(&ts, NULL);
    }
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_pause_hits), 1,
                  "update parked at BEFORE_BARRIER");

    /* A concurrent request on a DIFFERENT kf shard completes while the
       update is parked: with streams=1 it shares the segment file, so its
       barrier may sync that file; T must still not be stored by it. */
    static char ko[24], vo[24];
    static SlotcaskBulkRec ro;
    int found = 0;
    for (int i = 0; i < 2000000 && !found; i++) {
        snprintf(ko, sizeof(ko), "o%d", i);
        if (dtb_shard_of(ko) == 1) {
            snprintf(vo, sizeof(vo), "o%d", i);
            memset(&ro, 0, sizeof(ro));
            ro.key = ko; ro.klen = strlen(ko);
            ro.value = vo; ro.vlen = strlen(vo);
            found = 1;
        }
    }
    ASSERT_EQ_INT(found, 1, "other-shard key found");
    SlotcaskBulkShardInput ino;
    memset(&ino, 0, sizeof(ino));
    ino.kf_shard_id = 1;
    ino.recs = &ro; ino.nrecs = 1;
    ino.kind = SLOTCASK_BULK_INPUT_UPSERT;
    dtb_fill_opts(&ino.opts.upsert);
    errno = 0;
    ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &ino, 1), 0,
                  "concurrent other-shard request succeeds while parked");

    /* Parked state: the update's finalize has run but the barrier has
       not. NEW flags are 1 (activation ran); OLD flags must still be 1
       on the fixed tree — base already stored T (flag 2) in finalize. */
    for (int i = 0; i < DTB_NK; i++) {
        uint8_t oldf = 0, newf = 0;
        ASSERT_EQ_INT(dtb_seg_flag(&w, k1[i], v1[i], &oldf), 0,
                      "seed (OLD) record found in the shared stream");
        snprintf(msg, sizeof(msg),
                 "OLD flag of %s still 1 while parked at the barrier", k1[i]);
        ASSERT_EQ_INT((int)oldf, 1, msg);
        ASSERT_EQ_INT(dtb_seg_flag(&w, k2[i], v2[i], &newf), 0,
                      "updated (NEW) record found in the shared stream");
        snprintf(msg, sizeof(msg), "NEW flag of %s is 1 (activated)", k2[i]);
        ASSERT_EQ_INT((int)newf, 1, msg);
    }

    /* Release; the barrier stores T after its index and K flushes. */
    atomic_store(&g_shard_test_pause_release, 1);
    pthread_join(th, NULL);
    g_shard_test_pause_phase = -1;
    g_shard_test_pause_occurrence = 1;
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots, DTB_TIER);

    ASSERT_EQ_INT(req.rc, 0, "update request succeeds");
    for (int i = 0; i < DTB_NK; i++) {
        uint8_t oldf = 0;
        ASSERT_EQ_INT(dtb_seg_flag(&w, k1[i], v1[i], &oldf), 0,
                      "OLD record found after the barrier");
        snprintf(msg, sizeof(msg), "OLD flag of %s is 2 after the barrier",
                 k1[i]);
        ASSERT_EQ_INT((int)oldf, 2, msg);
        void *v = NULL; size_t vl = 0;
        ASSERT_EQ_INT(slotcask_get(&w.db, k2[i], strlen(k2[i]), &v, &vl), 0,
                      "updated record readable");
        int ok = v && vl == strlen(v2[i]) && memcmp(v, v2[i], vl) == 0;
        free(v);
        ASSERT_TRUE(ok, "updated record content");
    }

    /* Barrier-order log: index flush (1) and K flush (2) both precede
       the T store (3). */
    long n = bulk_barrier_seq_log_count();
    ASSERT_TRUE(n >= 3, "barrier order log has the three tags");
    int i_t = -1;
    for (long i = 0; i < n; i++)
        if (bulk_barrier_seq_log_at((int)i) == BULK_BARRIER_SEQ_T_STORE)
            i_t = (int)i;
    ASSERT_TRUE(i_t >= 3, "T store logged after at least three barrier steps");
    /* The concurrent shard-1 request finished while the update was parked,
       so after the release only the update's barrier logs: the two tags
       immediately before its T store are its own index flush then K
       flush. */
    ASSERT_EQ_INT((int)bulk_barrier_seq_log_at(i_t - 3),
                  BULK_BARRIER_SEQ_INDEX_FLUSH,
                  "index flush is the first of the update's barrier steps");
    ASSERT_EQ_INT((int)bulk_barrier_seq_log_at(i_t - 2),
                  BULK_BARRIER_SEQ_K_FLUSH,
                  "K flush follows the index flush");
    ASSERT_EQ_INT((int)bulk_barrier_seq_log_at(i_t - 1),
                  BULK_BARRIER_SEQ_A_SYNC,
                  "activation sync follows K and precedes the T store");

    dtb_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-deferred-tombstone-after-barrier",
              test_deferred_tombstone_after_barrier)
