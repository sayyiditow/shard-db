/* kf header counters (total / deleted) are exact after a failed counter
 * pwrite or an interrupted window (docs/plans/2026-12-21-kf-counter-drift.md).
 *
 * Booking is an increment and the K re-run guards skip an already published
 * slot, so a failed counter store (or a torn crash writeback) used to leave
 * the header off until the next resplit or vacuum. The fix recounts the shard
 * from its slots on the failing request and before marker replay.
 *
 * Every check compares the header with an independent pread scan of the .kf
 * files. In-process slotcask (own tmpdir, no daemon, no fixed ports).
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "fixtures.h"
#include "shard_test_ctl.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define KC_SPLITS 8

typedef struct { SlotcaskDb db; char base[PATH_MAX]; } Kc;

static void kc_rm(const Kc *w) {
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", w->base);
    if (system(cmd) != 0) { /* best effort */ }
}

static int kc_open(Kc *w) {
    slotcask_init(64, 64);
    memset(w, 0, sizeof(*w));
    char b[] = "/tmp/shard-db-kc-test-XXXXXX";
    if (!mkdtemp(b)) { slotcask_shutdown(); return -1; }
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) goto fail;
    if (slotcask_open(&w->db, w->base, KC_SPLITS, 1, 64) != 0) goto fail;
    w->db.bulk_commit_window = 0;
    shard_test_ctl_reset();
    return 0;
fail:
    kc_rm(w);
    slotcask_shutdown();
    return -1;
}

static void kc_close(Kc *w) {
    slotcask_close(&w->db);
    kc_rm(w);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int kc_prepare(SlotcaskBulkRec *r, const size_t *a, size_t n, void *c,
                      void **ws) {
    (void)r; (void)a; (void)n; (void)c;
    *ws = NULL;
    return 0;
}
static int kc_apply(SlotcaskBulkRec *r, const size_t *a, size_t n, void *c,
                    void *ws) {
    (void)r; (void)a; (void)n; (void)c; (void)ws;
    return 0;
}

static int kc_shard(uint64_t key) {
    uint8_t h[16];
    compute_hash_raw((const char *)&key, sizeof(key), h);
    return compute_record_shard(h, KC_SPLITS);
}

static int kc_upsert(Kc *w, uint64_t key) {
    char v[8] = "recount";
    SlotcaskBulkRec rec;
    memset(&rec, 0, sizeof(rec));
    rec.key = &key; rec.klen = sizeof(key);
    rec.value = v;  rec.vlen = 7;
    SlotcaskBulkOpts o;
    memset(&o, 0, sizeof(o));
    o.has_indexed_fields = 1;
    o.prepare_window = kc_prepare;
    o.apply_window = kc_apply;
    return slotcask_bulk_upsert_in_kfshard(&w->db, kc_shard(key), &rec, 1, &o);
}

static int kc_delete(Kc *w, uint64_t key) {
    SlotcaskBulkRec rec;
    SlotcaskBulkDeleteOpts dopt;
    memset(&rec, 0, sizeof(rec));
    memset(&dopt, 0, sizeof(dopt));
    rec.key = &key; rec.klen = sizeof(key);
    return slotcask_bulk_delete_in_kfshard(&w->db, kc_shard(key), &rec, 1, &dopt);
}

/* Header counters and slot counts straight from the .kf files. */
static void kc_scan(const Kc *w, long *live, long *tomb, uint64_t *ht,
                    uint64_t *hd) {
    *live = *tomb = 0; *ht = *hd = 0;
    for (int s = 0; s < KC_SPLITS; s++) {
        char path[PATH_MAX];
        snprintf(path, sizeof path, "%s/data/kf/%03d.kf", w->base, s);
        int fd = open(path, O_RDONLY);
        if (fd < 0) continue;
        off_t sz = lseek(fd, 0, SEEK_END);
        uint8_t hdr[SLOTCASK_KF_HDR_SIZE];
        if (pread(fd, hdr, sizeof hdr, 0) == (ssize_t)sizeof hdr) {
            uint64_t t, d;
            memcpy(&t, hdr + 8, 8); memcpy(&d, hdr + 16, 8);
            *ht += t; *hd += d;
        }
        size_t body = sz > (off_t)SLOTCASK_KF_HDR_SIZE
                    ? (size_t)sz - SLOTCASK_KF_HDR_SIZE : 0;
        uint8_t *buf = body ? malloc(body) : NULL;
        if (buf && pread(fd, buf, body, SLOTCASK_KF_HDR_SIZE) == (ssize_t)body) {
            for (size_t o = 0; o + sizeof(SlotcaskKfEntry) <= body;
                 o += sizeof(SlotcaskKfEntry)) {
                SlotcaskKfEntry e;
                memcpy(&e, buf + o, sizeof e);
                if (e.flag == 1) (*live)++;
                else if (e.flag == 2) (*tomb)++;
            }
        }
        free(buf);
        close(fd);
    }
}

#define ASSERT_HEADER_EXACT(w, label) do {                                   \
    long l_, t_; uint64_t ht_, hd_;                                          \
    kc_scan((w), &l_, &t_, &ht_, &hd_);                                      \
    char m_[160];                                                            \
    snprintf(m_, sizeof m_, "%s: header total=%llu deleted=%llu, slots "    \
             "live=%ld tomb=%ld", (label), (unsigned long long)ht_,         \
             (unsigned long long)hd_, l_, t_);                               \
    ASSERT_TRUE(ht_ == (uint64_t)(l_ + t_) && hd_ == (uint64_t)t_, m_);      \
} while (0)

/* Fresh insert: pwrite 1 = slot, 2 = total. The total store fails after the
   slot landed; the inline replay converges and books nothing. */
static int test_kc_insert_counter_fail(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    ASSERT_EQ_INT(kc_upsert(&w, 11), 0, "clean insert");
    int runs0 = slotcask_test_kf_recount_runs();
    slotcask_test_kf_pwrite_fail_nth(2, EIO);
    (void)kc_upsert(&w, 12);
    slotcask_test_kf_pwrite_fail_nth(0, 0);
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0,
                "the failed pwrite triggered a recount");
    ASSERT_HEADER_EXACT(&w, "insert with failed total store");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Delete: the tombstone store lands, the deleted counter store fails. */
static int test_kc_delete_counter_fail(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    ASSERT_EQ_INT(kc_upsert(&w, 21), 0, "clean insert");
    ASSERT_EQ_INT(kc_upsert(&w, 22), 0, "clean insert");
    int runs0 = slotcask_test_kf_recount_runs();
    slotcask_test_kf_pwrite_fail_nth(2, EIO);
    (void)kc_delete(&w, 21);
    slotcask_test_kf_pwrite_fail_nth(0, 0);
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0, "failure injected, recount ran");
    ASSERT_HEADER_EXACT(&w, "delete with failed deleted store");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Tombstone reuse books deleted-1: that store fails after the slot landed. */
static int test_kc_reuse_counter_fail(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    ASSERT_EQ_INT(kc_upsert(&w, 31), 0, "clean insert");
    ASSERT_EQ_INT(kc_delete(&w, 31), 0, "clean delete");
    int runs0 = slotcask_test_kf_recount_runs();
    slotcask_test_kf_pwrite_fail_nth(2, EIO);
    (void)kc_upsert(&w, 31);
    slotcask_test_kf_pwrite_fail_nth(0, 0);
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0, "failure injected, recount ran");
    ASSERT_HEADER_EXACT(&w, "reuse with failed deleted store");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Guard: with no fault the hot path never scans or rewrites the header. */
static int test_kc_clean_path_no_recount(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    int runs0 = slotcask_test_kf_recount_runs();
    for (uint64_t k = 100; k < 140; k++)
        ASSERT_EQ_INT(kc_upsert(&w, k), 0, "insert");
    for (uint64_t k = 100; k < 140; k += 3)
        ASSERT_EQ_INT(kc_delete(&w, k), 0, "delete");
    ASSERT_EQ_INT(slotcask_test_kf_recount_runs() - runs0, 0,
                  "no recount on the clean path");
    ASSERT_HEADER_EXACT(&w, "clean path");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A sticky K failure keeps the marker; the counters are then tampered the
   way a torn writeback would leave them, and the next writer's gate replay
   must recount before it books. */
static int kc_retain_marker(Kc *w, uint64_t key) {
    shard_test_ctl_reset();
    g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
    g_shard_test_fail_occurrence = 1;
    g_shard_test_fail_sticky = 1;
    int rc = kc_upsert(w, key);
    g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
    g_shard_test_fail_sticky = 0;
    return rc;
}

static int test_kc_replay_recounts_first(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    for (uint64_t k = 200; k < 230; k++)
        ASSERT_EQ_INT(kc_upsert(&w, k), 0, "insert");
    uint64_t key = 777;
    int rc = kc_retain_marker(&w, key);
    ASSERT_TRUE(rc != 0, "sticky K failure leaves the window unresolved");
    int shard = kc_shard(key);
    uint64_t t = 0, d = 0;
    ASSERT_EQ_INT(slotcask_sum_kf_totals(&w.db, &t, &d), 0, "totals read");
    /* Torn-writeback shapes: header short on the shard, then over. */
    ASSERT_EQ_INT(slotcask_test_set_kf_total(&w.db, shard, 1, 7), 0, "tamper");
    /* A clean write on the same shard hits the marker gate, replays. */
    int runs0 = slotcask_test_kf_recount_runs();
    uint64_t other = 778;
    while (kc_shard(other) != shard) other++;
    ASSERT_EQ_INT(kc_upsert(&w, other), 0, "follow-up write replays and commits");
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0,
                "marker replay recounted the shard");
    ASSERT_HEADER_EXACT(&w, "after replay");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A slot flag outside 0..2 is corruption: recount fails closed, the write
   is refused, the marker stays. */
static int test_kc_bad_flag_fails_closed(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    ASSERT_EQ_INT(kc_upsert(&w, 300), 0, "insert");
    uint64_t key = 301;
    ASSERT_TRUE(kc_retain_marker(&w, key) != 0, "marker retained");
    int shard = kc_shard(key);
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/data/kf/%03d.kf", w.base, shard);
    int fd = open(path, O_RDWR);
    ASSERT_TRUE(fd >= 0, "open kf");
    if (fd < 0) { kc_close(&w); return 1; }
    /* Find a spare empty slot far from the data and give it flag 3. */
    off_t off = SLOTCASK_KF_HDR_SIZE + (off_t)sizeof(SlotcaskKfEntry) * 40 + 16;
    uint8_t orig = 0, bad = 3;
    ASSERT_EQ_INT((int)pread(fd, &orig, 1, off), 1, "read flag");
    ASSERT_EQ_INT((int)pwrite(fd, &bad, 1, off), 1, "plant bad flag");
    uint64_t other = 302;
    while (kc_shard(other) != shard) other++;
    ASSERT_TRUE(kc_upsert(&w, other) != 0, "write refused while recount fails");
    ASSERT_EQ_INT((int)pwrite(fd, &orig, 1, off), 1, "restore flag");
    close(fd);
    ASSERT_EQ_INT(kc_upsert(&w, other), 0, "write succeeds once the flag is sane");
    ASSERT_HEADER_EXACT(&w, "after bad flag repaired");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}


/* ---- deferred request path (slotcask_bulk_request_execute) -------------- */

static int kc_reject_first(SlotcaskBulkRec *recs, const size_t *active,
                           size_t nactive, void *ctx, void **ws) {
    (void)ctx;
    *ws = NULL;
    if (nactive > 0) recs[active[0]].status = -1;   /* policy rejection */
    return 0;
}
static void kc_terminal(void *ctx, void *ws) { (void)ctx; (void)ws; }

static int kc_request(Kc *w, SlotcaskBulkRec *recs, size_t n, int reject_first) {
    SlotcaskBulkShardInput in;
    memset(&in, 0, sizeof(in));
    in.kf_shard_id = kc_shard(*(const uint64_t *)recs[0].key);
    in.recs = recs;
    in.nrecs = n;
    in.kind = SLOTCASK_BULK_INPUT_UPSERT;
    in.opts.upsert.has_indexed_fields = 1;
    in.opts.upsert.prepare_window = reject_first ? kc_reject_first : kc_prepare;
    in.opts.upsert.apply_window = kc_apply;
    in.opts.upsert.commit_done = kc_terminal;
    in.opts.upsert.release_window = kc_terminal;
    in.opts.upsert.abort_window = kc_terminal;
    return slotcask_bulk_request_execute(&w->db, &in, 1);
}

static void kc_two_same_shard_keys(uint64_t *a, uint64_t *b) {
    *a = 5000;
    *b = *a + 1;
    while (kc_shard(*b) != kc_shard(*a)) (*b)++;
}

/* Deferred bulk: the counter store fails in finalize's K, the in-place
   retry converges and books nothing. */
static int test_kc_deferred_retry_counter_fail(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    uint64_t a, b;
    kc_two_same_shard_keys(&a, &b);
    uint64_t keys[2] = { a, b };
    SlotcaskBulkRec recs[2];
    memset(recs, 0, sizeof(recs));
    for (int i = 0; i < 2; i++) {
        recs[i].key = &keys[i]; recs[i].klen = sizeof(uint64_t);
        recs[i].value = "dv"; recs[i].vlen = 2;
    }
    int runs0 = slotcask_test_kf_recount_runs();
    slotcask_test_kf_pwrite_fail_nth(2, EIO);
    (void)kc_request(&w, recs, 2, 0);
    slotcask_test_kf_pwrite_fail_nth(0, 0);
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0, "failure injected, recount ran");
    ASSERT_HEADER_EXACT(&w, "deferred bulk with failed total store");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Publishing window with an abandoned reservation (prepare_window rejects
   the first record): kf_write_tombstone_at_slot pwrites 1 = slot, 2 = total,
   3 = deleted. The total store fails; resolve then books nothing. */
static int test_kc_abandoned_durable_counter_fail(void) {
    Kc w;
    ASSERT_EQ_INT(kc_open(&w), 0, "open db");
    if (t_ctx->failed) return 1;
    uint64_t a, b;
    kc_two_same_shard_keys(&a, &b);
    uint64_t keys[2] = { a, b };
    SlotcaskBulkRec recs[2];
    memset(recs, 0, sizeof(recs));
    for (int i = 0; i < 2; i++) {
        recs[i].key = &keys[i]; recs[i].klen = sizeof(uint64_t);
        recs[i].value = "dv"; recs[i].vlen = 2;
    }
    int runs0 = slotcask_test_kf_recount_runs();
    slotcask_test_kf_pwrite_fail_nth(2, EIO);
    (void)kc_request(&w, recs, 2, 1);
    slotcask_test_kf_pwrite_fail_nth(0, 0);
    ASSERT_TRUE(slotcask_test_kf_recount_runs() > runs0, "failure injected, recount ran");
    ASSERT_HEADER_EXACT(&w, "abandoned tombstone with failed total store");
    kc_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-counter-recount-insert", test_kc_insert_counter_fail)
TEST_REGISTER("test-kf-counter-recount-delete", test_kc_delete_counter_fail)
TEST_REGISTER("test-kf-counter-recount-reuse", test_kc_reuse_counter_fail)
TEST_REGISTER("test-kf-counter-recount-clean-path", test_kc_clean_path_no_recount)
TEST_REGISTER("test-kf-counter-recount-replay", test_kc_replay_recounts_first)
TEST_REGISTER("test-kf-counter-recount-bad-flag", test_kc_bad_flag_fails_closed)
TEST_REGISTER("test-kf-counter-recount-deferred", test_kc_deferred_retry_counter_fail)
TEST_REGISTER("test-kf-counter-recount-abandoned", test_kc_abandoned_durable_counter_fail)
