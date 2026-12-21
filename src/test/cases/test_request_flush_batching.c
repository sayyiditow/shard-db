/* Task 3f — request-level commit batching (two-epoch waves, per-shard
 * writer gates). docs/plans/2026-09-05-request-level-commit-batching.md.
 *
 * Red on base: SlotcaskBulkShardInput / slotcask_bulk_request_execute /
 * SHARD_TEST_PHASE_SHARD_PUBLISHED / the state-bearing hook signatures do
 * not exist yet (compile-red).
 *
 * Covers:
 *   1. multi-window retention via the shard-published pause (marker files
 *      only — no same-shard mutation while the coordinator holds the
 *      gate),
 *   2. payload-flush failure → -1, no markers, nothing committed,
 *   3. commit-flush failure → EINPROGRESS, retained markers, gate replay
 *      (golden) / fail-closed (corrupt),
 *   4. D5: M-phase fallback (OLD-derived) payloads sync before the
 *      marker and survive gate replay,
 *   5. post-M failure semantics (an apply-hook failure stays pending —
 *      the hook is entered once per window, ENG-2 — and the retained
 *      marker converges at the next gate replay; both attempts failing
 *      retains the marker and reports EINPROGRESS),
 *   6. concurrency: disjoint-shard overlap, shared-shard serialization,
 *      touched/untouched admission table, reader visibility,
 *   7. inline/limited-pool execution (nested + 2-worker pool, 8 shards).
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

#define RF_SPLITS 8

/* ── shared scaffold (mirrors test-commit-phase-metrics) ─────────────── */

static void rf_cleanup_dir(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
} RfDb;

static int rf_db_open(RfDb *w) {
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-req-flush-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    memset(&w->db, 0, sizeof(w->db));
    if (slotcask_open(&w->db, w->base, RF_SPLITS, 1, 64) != 0) return -1;
    w->db.bulk_commit_window = 16;
    shard_test_ctl_reset();
    return 0;
}

static void rf_db_close(RfDb *w) {
    slotcask_close(&w->db);
    rf_cleanup_dir(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

/* rt_marker_scan lifted verbatim from test_window_release_routes.c. */
static int rt_marker_scan(const char *base) {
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

/* Collect full marker paths (exact-path identity — names are never
 * reconstructed from shard/batch). */
static int rf_marker_paths(const char *base, char paths[][PATH_MAX], int max) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", base);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) {
            if (n < max)
                snprintf(paths[n], PATH_MAX, "%s/%s", kdir, e->d_name);
            n++;
        }
    }
    closedir(d);
    return n;
}

static int rf_shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, RF_SPLITS);
}

/* Fill `out` with a key that hashes to shard 0 (probed suffix). */
static void rf_key_shard0(const char *prefix, int i, char *out, size_t cap) {
    int attempt = 0;
    for (;; attempt++) {
        snprintf(out, cap, "%s-%d-%d", prefix, i, attempt);
        if (rf_shard_of(out) == 0) return;
    }
}

/* Find two distinct shard-0 keys with the same initial kf probe slot. */
static int rf_colliding_keys(size_t kf_cap, char out_a[32], char out_b[32]) {
    int *seen = malloc(kf_cap * sizeof(*seen));
    if (!seen) return -1;
    for (size_t i = 0; i < kf_cap; i++) seen[i] = -1;
    for (int i = 0; i < 2000000; i++) {
        char key[32];
        uint8_t hash[16];
        snprintf(key, sizeof(key), "rf-collision-%d", i);
        compute_hash_raw(key, strlen(key), hash);
        if (compute_record_shard(hash, RF_SPLITS) != 0) continue;
        size_t slot = kf_slot_for(hash, kf_cap);
        if (seen[slot] >= 0) {
            snprintf(out_a, 32, "rf-collision-%d", seen[slot]);
            snprintf(out_b, 32, "%s", key);
            free(seen);
            return 0;
        }
        seen[slot] = i;
    }
    free(seen);
    return -1;
}

/* ── window hooks ────────────────────────────────────────────────────── */

static int rf_noop_prepare(SlotcaskBulkRec *recs, const size_t *active,
                           size_t nactive, void *ctx,
                           void **out_window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    *out_window_state = NULL;
    return 0;
}
static int rf_noop_apply(SlotcaskBulkRec *recs, const size_t *active,
                         size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)ctx;
    (void)window_state;
    return 0;
}
static void rf_noop_terminal(void *ctx, void *window_state) {
    (void)ctx; (void)window_state;
}

/* Counting apply hook: fails its first call, succeeds afterwards
 * (finalize's idempotent retry must converge) — or always fails. */
typedef struct { int calls; int fail_first; int fail_all; } RfApplyCtl;
static int rf_ctl_apply(SlotcaskBulkRec *recs, const size_t *active,
                        size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)window_state;
    RfApplyCtl *c = ctx;
    c->calls++;
    if (c->fail_all) return -1;
    if (c->fail_first && c->calls == 1) return -1;
    return 0;
}

/* value_compute that rewrites the payload (OLD-derived branch → M-phase
 * fallback staging → D5 pre-marker sync). Stamps 'D5' at the start of
 * the caller-provided scratch buffer. */
static int rf_d5_value_compute(const SlotcaskOldRecord *old,
                               SlotcaskBulkRec *rec) {
    (void)old;
    if (rec->vlen < 3) return -1;
    memcpy((void *)rec->value, "D5", 2);
    return 0;
}

/* ── batch + request drivers ─────────────────────────────────────────── */

typedef struct {
    char (*keys)[24];
    char (*vals)[24];
    SlotcaskBulkRec *recs;
    SlotcaskBulkRec *perm;   /* per-batch permutation target — must stay
                                 alive for the whole request: inputs point
                                 into it, including while the request is
                                 parked at the shard-published pause */
    size_t n;
} RfBatch;

/* Fill n records; every key hashes to want_shard (probed suffix), or
 * spreads across shards i % RF_SPLITS when want_shard < 0. */
static void rf_batch_fill(RfBatch *b, int prefix, size_t n,
                          const char *val, int want_shard) {
    for (size_t i = 0; i < n; i++) {
        int shard = want_shard >= 0 ? want_shard : (int)(i % RF_SPLITS);
        int attempt = 0;
        for (;; attempt++) {
            snprintf(b->keys[i], sizeof(b->keys[i]), "rf-%d-%04zu-%d",
                     prefix, i, attempt);
            if (rf_shard_of(b->keys[i]) == shard) break;
        }
        snprintf(b->vals[i], sizeof(b->vals[i]), "%s-%04zu", val, i);
        memset(&b->recs[i], 0, sizeof(b->recs[i]));
        b->recs[i].key = b->keys[i];
        b->recs[i].klen = strlen(b->keys[i]);
        b->recs[i].value = b->vals[i];
        b->recs[i].vlen = strlen(b->vals[i]);
    }
    b->n = n;
}

static void rf_fill_opts(SlotcaskBulkOpts *o, RfApplyCtl *ctl) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = rf_noop_prepare;
    o->apply_window = ctl ? rf_ctl_apply : rf_noop_apply;
    o->commit_done = rf_noop_terminal;
    o->release_window = rf_noop_terminal;
    o->abort_window = rf_noop_terminal;
    o->bulk_hook_ctx = ctl;
}

/* Counting hook set with fail_all switch (B3b member-isolation tests). */
typedef struct {
    int prepare, apply, commit_done, release_window, abort_window;
    int fail_all;
} RfHookCtl;
static int rf_hc_prepare(SlotcaskBulkRec *recs, const size_t *active,
                         size_t nactive, void *ctx, void **out_window_state) {
    (void)recs; (void)active; (void)nactive;
    ((RfHookCtl *)ctx)->prepare++;
    *out_window_state = NULL;
    return 0;
}
static int rf_hc_apply(SlotcaskBulkRec *recs, const size_t *active,
                       size_t nactive, void *ctx, void *window_state) {
    (void)recs; (void)active; (void)nactive; (void)window_state;
    RfHookCtl *c = ctx;
    c->apply++;
    return c->fail_all ? -1 : 0;
}
static void rf_hc_commit_done(void *ctx, void *window_state) {
    (void)window_state;
    ((RfHookCtl *)ctx)->commit_done++;
}
static void rf_hc_release_window(void *ctx, void *window_state) {
    (void)window_state;
    ((RfHookCtl *)ctx)->release_window++;
}
static void rf_hc_abort_window(void *ctx, void *window_state) {
    (void)window_state;
    ((RfHookCtl *)ctx)->abort_window++;
}
static void rf_fill_hc_opts(SlotcaskBulkOpts *o, RfHookCtl *c) {
    memset(o, 0, sizeof(*o));
    o->has_indexed_fields = 1;
    o->prepare_window = rf_hc_prepare;
    o->apply_window = rf_hc_apply;
    o->commit_done = rf_hc_commit_done;
    o->release_window = rf_hc_release_window;
    o->abort_window = rf_hc_abort_window;
    o->bulk_hook_ctx = c;
}

/* Check-only value_compute (accepts every OLD, never touches
 * rec->value) — the same OLD-dependent shape query_bulk's bulk-update
 * wiring uses, marking the input chain-inadmissible for scenario 19. */
static int rf_accept_value_compute(const SlotcaskOldRecord *old,
                                   SlotcaskBulkRec *rec) {
    (void)old; (void)rec;
    return 0;
}

/* Build one input per touched shard (records bucketed by their real kf
 * shard, ascending) and run one deferred request. */
static int rf_run_request(RfDb *w, RfBatch *b, SlotcaskBulkOpts *opts) {
    SlotcaskBulkShardInput inputs[RF_SPLITS];
    size_t ninputs = 0;
    size_t bucket_start[RF_SPLITS], bucket_n[RF_SPLITS];
    for (int s = 0; s < RF_SPLITS; s++) bucket_n[s] = 0;
    for (size_t i = 0; i < b->n; i++) bucket_n[rf_shard_of(b->keys[i])]++;
    size_t run = 0;
    for (int s = 0; s < RF_SPLITS; s++) {
        bucket_start[s] = run;
        if (bucket_n[s] == 0) continue;
        /* Records are not contiguous per shard when want_shard < 0;
           permute a copy so each input's recs slice is one shard's. */
        run += bucket_n[s];
    }
    if (run != b->n) return -1;
    /* Stable partition into the batch's OWN permutation buffer: inputs
       point into it for the request's whole life (including while parked
       at the pause), so it must never be shared between requests. */
    if (!b->perm) return -1;
    size_t cursors[RF_SPLITS];
    for (int s = 0; s < RF_SPLITS; s++) cursors[s] = bucket_start[s];
    for (size_t i = 0; i < b->n; i++) {
        int s = rf_shard_of(b->keys[i]);
        b->perm[cursors[s]++] = b->recs[i];
    }
    for (int s = 0; s < RF_SPLITS; s++) {
        if (bucket_n[s] == 0) continue;
        inputs[ninputs].kf_shard_id = s;
        inputs[ninputs].recs = b->perm + bucket_start[s];
        inputs[ninputs].nrecs = bucket_n[s];
        inputs[ninputs].kind = SLOTCASK_BULK_INPUT_UPSERT;
        inputs[ninputs].opts.upsert = *opts;
        inputs[ninputs].rc = 0;
        ninputs++;
    }
    return slotcask_bulk_request_execute(&w->db, inputs, ninputs);
}

static int rf_record_visible(RfDb *w, const char *key, const char *want) {
    void *v = NULL; size_t vl = 0;
    int rc = slotcask_get(&w->db, key, strlen(key), &v, &vl);
    if (rc != 0) return 0;
    int ok = vl == strlen(want) && memcmp(v, want, vl) == 0;
    free(v);
    return ok;
}

static void rf_wait_pause_hit(void) {
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) == 0; i++)
        usleep(1000);
}
static void rf_release_pause(void) {
    atomic_store(&g_shard_test_pause_release, 1);
}

typedef struct {
    RfDb *w;
    RfBatch *b;
    int done;
    int rc;
} RfReqThr;

static void *rf_req_thread(void *raw) {
    RfReqThr *a = raw;
    SlotcaskBulkOpts opts;
    rf_fill_opts(&opts, NULL);
    a->rc = rf_run_request(a->w, a->b, &opts);
    __atomic_store_n(&a->done, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* Drives one execute() over two FIXED shard inputs (no bucketing), so a
   test can pin exactly which shards a request touches. Caller owns the
   inputs for the request's whole life. */
struct RfTwoShardArgs {
    RfDb *w;
    SlotcaskBulkShardInput *ins;   /* 2 inputs */
    int done;
    int rc;
};

static void *rf_two_shard_req_thread(void *raw) {
    struct RfTwoShardArgs *a = raw;
    a->rc = slotcask_bulk_request_execute(&a->w->db, a->ins, 2);
    __atomic_store_n(&a->done, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* Drives one execute() over one FIXED shard input (B3b scenarios). */
struct RfOneShardArgs {
    RfDb *w;
    SlotcaskBulkShardInput *in;
    int done;
    int rc;
    int err;
};

static void *rf_one_shard_req_thread(void *raw) {
    struct RfOneShardArgs *a = raw;
    a->rc = slotcask_bulk_request_execute(&a->w->db, a->in, 1);
    a->err = errno;
    __atomic_store_n(&a->done, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* Poll until the armed pause counter reaches `n` (B3b choreographies):
 * each hit proves the corresponding thread passed its push / reached
 * its seam. Never used as the admission proof itself — the GATE_WAIT
 * pause hit is. */
static void rf_wait_pause_hits_at_least(int n) {
    for (int i = 0; i < 30000 && atomic_load(&g_shard_test_pause_hits) < n;
         i++)
        usleep(1000);
}

typedef struct {
    RfDb *w;
    const char *key;
    const char *val;
    int kind;             /* 0 upsert, 1 insert, 2 delete, 3 bulk-upsert,
                             4 bulk-delete, 5 pregrow */
    int shard;
    int done;
    int rc;
} RfWriterThr;

static void *rf_writer_thread(void *raw) {
    RfWriterThr *a = raw;
    if (a->kind == 0 || a->kind == 1) {
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        so.if_not_exists = (a->kind == 1);
        a->rc = slotcask_upsert_with_hooks(&a->w->db, 0, a->key,
                                           strlen(a->key), a->val,
                                           strlen(a->val), &so, NULL);
    } else if (a->kind == 2) {
        SlotcaskDeleteOpts dopt;
        memset(&dopt, 0, sizeof(dopt));
        a->rc = slotcask_delete_with_hooks(&a->w->db, a->key,
                                           strlen(a->key), &dopt, NULL);
    } else if (a->kind == 3 || a->kind == 4) {
        SlotcaskBulkRec rec;
        memset(&rec, 0, sizeof(rec));
        rec.key = a->key; rec.klen = strlen(a->key);
        rec.value = a->val; rec.vlen = a->val ? strlen(a->val) : 0;
        if (a->kind == 3) {
            SlotcaskBulkOpts o;
            memset(&o, 0, sizeof(o));
            a->rc = slotcask_bulk_upsert_in_kfshard(&a->w->db, a->shard,
                                                    &rec, 1, &o);
        } else {
            SlotcaskBulkDeleteOpts o;
            memset(&o, 0, sizeof(o));
            a->rc = slotcask_bulk_delete_in_kfshard(&a->w->db, a->shard,
                                                    &rec, 1, &o);
        }
    } else {
        a->rc = slotcask_pregrow_kf(&a->w->db, 64);
    }
    __atomic_store_n(&a->done, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* Flip one bit inside slot 0's checksum-covered region (new_offset),
 * leaving the stored checksum untouched → the reader must fail closed. */
static int rf_flip_bit_bad_checksum(const char *path) {
    int fd = open(path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return -1;
    size_t off = 16 + offsetof(KfMarkerSlot, new_offset);
    uint8_t byte;
    ssize_t nr = pread(fd, &byte, 1, (off_t)off);
    if (nr != 1) { close(fd); return -1; }
    byte ^= 0x01;
    ssize_t nw = pwrite(fd, &byte, 1, (off_t)off);
    int rc = (nw == 1 && fsync(fd) == 0) ? 0 : -1;
    close(fd);
    return rc;
}

/* Waits up to ms for *flag != 0. Returns 1 when the flag set. */
static int rf_wait_flag(const int *flag, int ms) {
    for (int i = 0; i < ms; i++) {
        if (__atomic_load_n(flag, __ATOMIC_SEQ_CST)) return 1;
        usleep(1000);
    }
    return 0;
}

/* Bounded wait for the scenario-9 sibling: visibility flips at finalize's
   A step, and the unpaused sibling finalizes independently of any other
   request — its completion is not synchronized with anything the test
   waits on. Poll until exactly one of the two shards is visible. A
   timeout means the sibling stalled (engine) or the parked record leaked
   visibility early (seam bug); the caller's assertion reports either. */
static int rf_wait_exactly_one_visible(RfDb *w, const char *k0, const char *v0,
                                       const char *k1, const char *v1, int ms) {
    for (int i = 0; i < ms; i++) {
        int s0 = rf_record_visible(w, k0, v0);
        int s1 = rf_record_visible(w, k1, v1);
        if (s0 != s1) return 1;
        usleep(1000);
    }
    return 0;
}

/* Nested-task body for scenario 7a (named function — C, not a lambda). */
typedef struct { RfDb *w; RfBatch *b; int done; int rc; } RfNest;
static void *rf_nested_req_task(void *raw) {
    RfNest *n = raw;
    SlotcaskBulkOpts opts;
    rf_fill_opts(&opts, NULL);
    n->rc = rf_run_request(n->w, n->b, &opts);
    __atomic_store_n(&n->done, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* ══════════════════════════════════════════════════════════════════════ */

static int test_request_flush_batching_run(void) {
    RfDb w;
    ASSERT_EQ_INT(rf_db_open(&w), 0, "open request-flush db");
    if (t_ctx->failed) return 1;

    /* ── Scenario 1: multi-window retention via the shard-published pause ── */
    {
        static RfBatch b;
        static char keys[40][24], vals[40][24];
        static SlotcaskBulkRec recs[40];
        static SlotcaskBulkRec perm0[40];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm0;
        rf_batch_fill(&b, 0, 40, "v0", 0);

        uint64_t w0 = __atomic_load_n(&g_db->commit_windows_total,
                                      __ATOMIC_RELAXED);
        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
        g_shard_test_pause_occurrence = 1;

        RfReqThr ta = { .w = &w, .b = &b, .done = 0, .rc = 0 };
        pthread_t th;
        ASSERT_EQ_INT(pthread_create(&th, NULL, rf_req_thread, &ta), 0,
                      "spawn request thread");
        rf_wait_pause_hit();
        ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                    "shard-published pause hit");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 3,
                      "3 windows published at pause");
        rf_release_pause();
        pthread_join(th, NULL);
        ASSERT_EQ_INT(ta.rc, 0, "deferred request rc 0");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "markers cleared after join");

        uint64_t w1 = __atomic_load_n(&g_db->commit_windows_total,
                                      __ATOMIC_RELAXED);
        ASSERT_TRUE(w1 == w0 + 3, "commit_windows_total +3");
        int visible = 1;
        for (size_t i = 0; i < b.n && visible; i++)
            visible = rf_record_visible(&w, b.keys[i], b.vals[i]);
        ASSERT_TRUE(visible, "all records readable after join");
    }

    /* ── Scenario 2: payload-flush failure → no markers, not committed ── */
    {
        static RfBatch b;
        static char keys[8][24], vals[8][24];
        static SlotcaskBulkRec recs[8];
        static SlotcaskBulkRec perm1[8];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm1;
        rf_batch_fill(&b, 1, 8, "v1", 0);

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_P;
        g_shard_test_fail_occurrence = 1;

        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);
        ASSERT_EQ_INT(rf_run_request(&w, &b, &opts), -1,
                      "payload flush failure rc");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "no markers after P failure");
        ASSERT_TRUE(!rf_record_visible(&w, b.keys[0], b.vals[0]),
                     "record not committed after P failure");
        ASSERT_EQ_INT(b.perm[0].status, -1,
                      "record status -1 after P failure");
    }

    /* ── Scenario 3: commit-flush failure → retained → gate replay ── */
    {
        static RfBatch b;
        static char keys[8][24], vals[8][24];
        static SlotcaskBulkRec recs[8];
        static SlotcaskBulkRec perm2[8];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm2;
        rf_batch_fill(&b, 2, 8, "v2", 0);

        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        ASSERT_EQ_INT(rf_run_request(&w, &b, &opts), -1,
                      "commit-flush failure rc");
        ASSERT_EQ_INT(errno, EINPROGRESS, "errno EINPROGRESS");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        g_shard_test_fail_sticky = 0;
        ASSERT_EQ_INT(rt_marker_scan(w.base), 1, "marker retained");

        /* Golden follow-up single-record write on the shard: the gate
           replays the retained marker, converges, and clears it. */
        char fk[24], fv[24];
        rf_key_shard0("rf-follow", 2, fk, sizeof(fk));
        snprintf(fv, sizeof(fv), "follow");
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      0, "golden follow-up write succeeds");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "retained marker cleared");
        ASSERT_TRUE(rf_record_visible(&w, b.keys[0], b.vals[0]),
                    "replayed record visible");

        /* Corrupt-marker case: another retained marker, corrupted via the
           exact-path test accessor → the follow-up write fails closed and
           the marker stays. */
        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        static RfBatch b2;
        static char keys2[4][24], vals2[4][24];
        static SlotcaskBulkRec recs2[4];
        static SlotcaskBulkRec perm3[4];
        b2.keys = keys2; b2.vals = vals2; b2.recs = recs2; b2.perm = perm3;
        rf_batch_fill(&b2, 3, 4, "v3", 0);
        ASSERT_EQ_INT(rf_run_request(&w, &b2, &opts), -1,
                      "second commit-flush failure rc");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        g_shard_test_fail_sticky = 0;
        char paths[4][PATH_MAX];
        ASSERT_EQ_INT(rf_marker_paths(w.base, paths, 4), 1, "one retained");
        ASSERT_EQ_INT(rf_flip_bit_bad_checksum(paths[0]), 0,
                      "flip checksum-covered byte");
        rf_key_shard0("rf-follow", 3, fk, sizeof(fk));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      -1, "corrupt marker: follow-up fails closed");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 1,
                      "corrupt marker retained");

        /* Operator recovery: a corrupt marker fails closed forever — the
           documented action is to investigate and remove it. Do that here
           so later scenarios start clean. */
        ASSERT_EQ_INT(unlink(paths[0]), 0, "operator removes corrupt marker");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "clean after recovery");
    }

    /* ── Scenario 4: D5 — OLD-derived (computed) payloads survive replay ── */
    {
        static RfBatch b;
        static char keys[4][24], vals[4][24];
        static SlotcaskBulkRec recs[4];
        static SlotcaskBulkRec perm4[4];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm4;
        rf_batch_fill(&b, 4, 4, "v4", 0);

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);
        opts.value_compute = rf_d5_value_compute;
        opts.value_rewrites_payload = 1;
        ASSERT_EQ_INT(rf_run_request(&w, &b, &opts), -1,
                      "D5 request commit-flush failure rc");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        g_shard_test_fail_sticky = 0;

        /* Follow-up write drives gate replay; the computed payload must
           surface intact. */
        char fk[24], fv[24];
        rf_key_shard0("rf-follow", 4, fk, sizeof(fk));
        snprintf(fv, sizeof(fv), "follow4");
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      0, "D5 follow-up write succeeds");
        void *v = NULL; size_t vl = 0;
        ASSERT_EQ_INT(slotcask_get(&w.db, b.keys[0], strlen(b.keys[0]),
                                   &v, &vl), 0, "D5 record visible");
        ASSERT_TRUE(vl >= 2 && v && memcmp(v, "D5", 2) == 0,
                    "computed payload intact after replay");
        free(v);
    }

    /* ── Scenario 5: post-M failure semantics (finalize retry) ── */
    {
        /* 5a: the apply hook fails its first (only) in-request entry —
           the request reports pending and the retained marker converges
           at the next gate replay. ENG-2 (docs/plans/2026-12-01-audit-
           engine-fixes.md): the hook is never re-entered in-process —
           base re-ran it on the finalize retry (benign for this trivially
           re-runnable hook, corrupting for real staged-state hooks) and
           reported success. */
        shard_test_ctl_reset();
        char mpaths0[8][PATH_MAX];
        ASSERT_EQ_INT(rf_marker_paths(w.base, mpaths0, 8), 0,
                      "5a starts with no retained markers");
        static RfBatch b;
        static char keys[4][24], vals[4][24];
        static SlotcaskBulkRec recs[4];
        static SlotcaskBulkRec perm5[4];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm5;
        rf_batch_fill(&b, 5, 4, "v5", 0);

        RfApplyCtl ctl;
        memset(&ctl, 0, sizeof(ctl));
        ctl.fail_first = 1;
        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, &ctl);
        errno = 0;
        int rc5a = rf_run_request(&w, &b, &opts);
        int err5a = errno;
        ASSERT_EQ_INT(rc5a, -1, "in-hook failure reports pending");
        ASSERT_EQ_INT(err5a, EINPROGRESS, "pending errno EINPROGRESS");
        ASSERT_EQ_INT(ctl.calls, 1, "apply hook entered once (ENG-2)");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 1,
                      "marker retained while the hook failure is unresolved");
        ASSERT_TRUE(!rf_record_visible(&w, b.keys[0], "v5-0000"),
                    "record not visible before the gate replay");
        /* A follow-up write drives the gate replay: the retained marker
           converges through the recovery index diff (recomputed from the
           staged records), never by re-running the user hook. */
        char fk5a[24], fv5a[24];
        rf_key_shard0("rf-follow", 6, fk5a, sizeof(fk5a));
        snprintf(fv5a, sizeof(fv5a), "follow5a");
        SlotcaskUpsertOpts so5a;
        memset(&so5a, 0, sizeof(so5a));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk5a,
                                                 strlen(fk5a), fv5a,
                                                 strlen(fv5a), &so5a, NULL),
                      0, "5a follow-up replay converges");
        ASSERT_EQ_INT(ctl.calls, 1,
                      "gate replay converges without re-running the hook");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "marker cleared after replay");
        for (size_t i = 0; i < b.n; i++)
            ASSERT_TRUE(rf_record_visible(&w, b.keys[i], b.vals[i]),
                        "record visible after the gate replay");

        /* 5b: both attempts fail → EINPROGRESS, marker retained,
           input rc -2. */
        shard_test_ctl_reset();
        memset(&ctl, 0, sizeof(ctl));
        ctl.fail_all = 1;
        static RfBatch b2;
        static char keys2[4][24], vals2[4][24];
        static SlotcaskBulkRec recs2[4];
        b2.keys = keys2; b2.vals = vals2; b2.recs = recs2;
        rf_batch_fill(&b2, 6, 4, "v6", 0);
        SlotcaskBulkOpts opts2;
        rf_fill_opts(&opts2, &ctl);
        SlotcaskBulkShardInput in;
        memset(&in, 0, sizeof(in));
        in.kf_shard_id = 0;
        in.recs = b2.recs; in.nrecs = b2.n;
        in.kind = SLOTCASK_BULK_INPUT_UPSERT;
        in.opts.upsert = opts2;
        ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &in, 1), -1,
                      "both finalize attempts fail rc");
        ASSERT_EQ_INT(errno, EINPROGRESS, "both-fail errno EINPROGRESS");
        ASSERT_EQ_INT(in.rc, -2, "retained window reports rc -2");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 1,
                      "marker retained after both fail");

        /* Cleanup for later scenarios: replay the retained marker. */
        char fk[24], fv[24];
        rf_key_shard0("rf-follow", 5, fk, sizeof(fk));
        snprintf(fv, sizeof(fv), "follow5");
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      0, "5b follow-up replay converges");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "5b marker cleared");
    }

    /* ── Scenario 6: concurrency (disjoint overlap, shared-shard gate,
     *    admission table, reader visibility) ── */
    {
        static RfBatch ba;
        static char keysa[8][24], valsa[8][24];
        static SlotcaskBulkRec recsa[8];
        static SlotcaskBulkRec perm7[8];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perm7;
        rf_batch_fill(&ba, 7, 8, "v7", 0);       /* all records on shard 0 */
        pthread_t tha, thb;

        /* 6a: request B on disjoint shard 1 completes while A is paused. */
        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
        g_shard_test_pause_occurrence = 1;
        RfReqThr ta = { .w = &w, .b = &ba, .done = 0, .rc = 0 };
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_req_thread, &ta), 0,
                      "spawn A");
        rf_wait_pause_hit();

        static RfBatch bb;
        static char keysb[8][24], valsb[8][24];
        static SlotcaskBulkRec recsb[8];
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb;
        rf_batch_fill(&bb, 8, 8, "v8", 1);       /* all records on shard 1 */
        SlotcaskBulkShardInput inb;
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 1;
        inb.recs = bb.recs; inb.nrecs = bb.n;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT;
        SlotcaskBulkOpts ob;
        rf_fill_opts(&ob, NULL);
        inb.opts.upsert = ob;
        ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, &inb, 1), 0,
                      "B on disjoint shard completes while A paused");
        ASSERT_TRUE(rf_record_visible(&w, bb.keys[0], bb.vals[0]),
                    "B's record readable while A paused");
        rf_release_pause();
        pthread_join(tha, NULL);
        ASSERT_EQ_INT(ta.rc, 0, "A converges after release");

        /* 6b: a request sharing shard 0 serializes on the gate. */
        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
        g_shard_test_pause_occurrence = 1;
        static RfBatch bc;
        static char keysc[8][24], valsc[8][24];
        static SlotcaskBulkRec recsc[8];
        static SlotcaskBulkRec perm9[8];
        bc.keys = keysc; bc.vals = valsc; bc.recs = recsc; bc.perm = perm9;
        rf_batch_fill(&bc, 9, 8, "v9", 0);
        RfReqThr ta2 = { .w = &w, .b = &ba, .done = 0, .rc = 0 };
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_req_thread, &ta2), 0,
                      "spawn A (shard 0)");
        rf_wait_pause_hit();
        RfReqThr tb = { .w = &w, .b = &bc, .done = 0, .rc = 0 };
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_req_thread, &tb), 0,
                      "spawn B (shard 0, must block on gate)");
        ASSERT_TRUE(!rf_wait_flag(&tb.done, 400),
                     "B does not complete its stage wave while A paused");
        rf_release_pause();
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        ASSERT_EQ_INT(tb.rc, 0, "B completes after A ends");

        /* 6c/6d + admission table: ordinary writers to the touched shard
           queue on the gate; single upsert/insert/delete, both legacy
           bulk entries, and pregrow. */
        static const struct {
            const char *name;
            int kind;
        } apis[] = {
            { "single upsert", 0 },
            { "insert-only",   1 },
            { "single delete", 2 },
            { "legacy bulk upsert", 3 },
            { "legacy bulk delete", 4 },
            { "pregrow",       5 },
        };
        for (size_t ai = 0; ai < sizeof(apis) / sizeof(apis[0]); ai++) {
            char wk[24], wv[24];
            int attempt = 0;
            for (;; attempt++) {   /* probe the writer key onto shard 0 */
                snprintf(wk, sizeof(wk), "rf-writer-%02zu-%d", ai, attempt);
                if (rf_shard_of(wk) == 0) break;
            }
            snprintf(wv, sizeof(wv), "wv-%02zu", ai);
            if (apis[ai].kind == 2) {
                SlotcaskUpsertOpts sso;
                memset(&sso, 0, sizeof(sso));
                ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, wk,
                                                         strlen(wk), wv,
                                                         strlen(wv), &sso,
                                                         NULL), 0,
                              "seed key for delete admission");
            }
            shard_test_ctl_reset();
            g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
            g_shard_test_pause_occurrence = 1;
            RfReqThr ta3 = { .w = &w, .b = &ba, .done = 0, .rc = 0 };
            ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_req_thread, &ta3),
                          0, "spawn A for admission table");
            rf_wait_pause_hit();
            ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                        "A paused inside the admission iteration");
            RfWriterThr wr = { .w = &w, .key = wk, .val = wv,
                               .kind = apis[ai].kind, .shard = 0,
                               .done = 0, .rc = 0 };
            ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_writer_thread, &wr),
                          0, apis[ai].name);
            ASSERT_TRUE(!rf_wait_flag(&wr.done, 400),
                         "writer to touched shard queues on the gate");
            rf_release_pause();
            pthread_join(tha, NULL);
            pthread_join(thb, NULL);
            ASSERT_EQ_INT(wr.rc, 0, apis[ai].name);
        }

        /* 6e: readers between waves see only coherent old/new records. */
        shard_test_ctl_reset();
        char rk[24];
        int rk_shard = -1, rattempt = 0;
        for (;; rattempt++) {   /* probe a reader key onto a fixed shard */
            snprintf(rk, sizeof(rk), "rf-reader-%d", rattempt);
            rk_shard = rf_shard_of(rk);
            if (rk_shard >= 0) break;    /* any shard works; keep it */
        }
        SlotcaskUpsertOpts sso;
        memset(&sso, 0, sizeof(sso));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, rk, strlen(rk),
                                                 "old", 3, &sso, NULL), 0,
                      "seed reader key");
        static RfBatch bd;
        static char keysd[4][24], valsd[4][24];
        static SlotcaskBulkRec recsd[4];
        static SlotcaskBulkRec perm10[4];
        bd.keys = keysd; bd.vals = valsd; bd.recs = recsd; bd.perm = perm10;
        rf_batch_fill(&bd, 10, 4, "v10", rk_shard);
        snprintf(bd.keys[0], sizeof(bd.keys[0]), "%s", rk);
        snprintf(bd.vals[0], sizeof(bd.vals[0]), "new");
        bd.recs[0].key = bd.keys[0]; bd.recs[0].klen = strlen(bd.keys[0]);
        bd.recs[0].value = bd.vals[0]; bd.recs[0].vlen = strlen(bd.vals[0]);
        g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
        g_shard_test_pause_occurrence = 1;
        RfReqThr te = { .w = &w, .b = &bd, .done = 0, .rc = 0 };
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_req_thread, &te), 0,
                      "spawn reader-visibility request");
        rf_wait_pause_hit();
        ASSERT_TRUE(rf_record_visible(&w, rk, "old"),
                    "between waves the reader sees the OLD record");
        rf_release_pause();
        pthread_join(tha, NULL);
        ASSERT_TRUE(rf_record_visible(&w, rk, "new"),
                    "after finalize the reader sees the NEW record");
    }

    /* ── Scenario 7: inline/limited-pool execution ── */
    {
        parallel_pool_init(2);

        static RfBatch b;
        static char keys[64][24], vals[64][24];
        static SlotcaskBulkRec recs[64];
        static SlotcaskBulkRec perm11[64];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm11;
        rf_batch_fill(&b, 11, 64, "v11", -1);   /* 8 records × 8 shards */

        /* 7a: the request runs from inside an outer pool task with more
           shard inputs than workers — nested phases force inline and the
           request must complete without deadlock. */
        static RfNest nest;
        nest.w = &w; nest.b = &b; nest.done = 0; nest.rc = 0;
        parallel_for_io(rf_nested_req_task, &nest, 1, sizeof(nest));
        ASSERT_TRUE(nest.done, "nested request completed");
        ASSERT_EQ_INT(nest.rc, 0, "nested request rc 0");

        /* 7b: two-worker pool, eight shard inputs, phases join without
           one resident waiter per shard. */
        static RfBatch b2;
        static char keys2[64][24], vals2[64][24];
        static SlotcaskBulkRec recs2[64];
        static SlotcaskBulkRec perm12[64];
        b2.keys = keys2; b2.vals = vals2; b2.recs = recs2; b2.perm = perm12;
        rf_batch_fill(&b2, 12, 64, "v12", -1);
        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);
        ASSERT_EQ_INT(rf_run_request(&w, &b2, &opts), 0,
                      "8-shard request on a 2-worker pool");
        ASSERT_TRUE(rf_record_visible(&w, b2.keys[63], b2.vals[63]),
                    "last record of the 8-shard request visible");

        parallel_pool_shutdown();
    }

    /* ── Scenario 8: G1 — a request never holds two writer gates at
     * once. Red until B1's pipeline loop (Task 4): the wave coordinator
     * holds every touched gate simultaneously, so the counter observes
     * RF_SPLITS on the multi-shard batch. ── */
    {
        static RfBatch b;
        static char keys[64][24], vals[64][24];
        static SlotcaskBulkRec recs[64];
        static SlotcaskBulkRec perm20[64];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm20;
        rf_batch_fill(&b, 20, 64, "v20", -1);   /* 8 records × 8 shards */
        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);
        shard_test_ctl_reset();
        ASSERT_EQ_INT(rf_run_request(&w, &b, &opts), 0,
                      "8-shard request for G1 measurement");
        ASSERT_TRUE(rf_record_visible(&w, b.keys[63], b.vals[63]),
                    "G1 request committed");
        ASSERT_TRUE(atomic_load(&g_shard_test_gate_held_max) <= 1,
                    "G1: at most one writer gate held per thread "
                    "(wave coordinator fails this: holds all touched)");
    }

    /* ── Scenario 9 (B2): intra-request overlap — A touches shards
     * {0,1}; exactly ONE of its two pipelines parks at the seam while
     * the other completes; B (disjoint shard 2) completes throughout.
     * Red on B1's caller-serial dispatch: A's second pipeline never
     * starts while the first is parked, so zero shards complete. ── */
    {
        /* The runner's process DB deliberately starts no thread pools,
           so parallel_for_io would run both pipelines inline on this
           thread and the overlap proof would degenerate to
           caller-serial (the parked first task never returns). Start an
           IO pool for this scenario, mirroring scenario 7's CPU-pool
           pattern; the records of a shard parked at the seam are not
           yet visible (visibility flips at finalize's A step), which is
           what the exactly-one assert probes. */
        parallel_io_pool_init(0);
        static SlotcaskBulkShardInput ains[2];
        static RfBatch b0, b1;
        static char k0[16][24], v0[16][24];
        static SlotcaskBulkRec r0[16], p0[16];
        static char k1[16][24], v1[16][24];
        static SlotcaskBulkRec r1[16], p1[16];
        b0.keys = k0; b0.vals = v0; b0.recs = r0; b0.perm = p0;
        b1.keys = k1; b1.vals = v1; b1.recs = r1; b1.perm = p1;
        rf_batch_fill(&b0, 21, 16, "v21", 0);    /* shard 0 */
        rf_batch_fill(&b1, 23, 16, "v24", 1);    /* shard 1 */
        static RfBatch bb;
        static char keysb[16][24], valsb[16][24];
        static SlotcaskBulkRec recsb[16];
        static SlotcaskBulkRec permb[16];
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&bb, 22, 16, "v22", 2);    /* shard 2 only */

        SlotcaskBulkOpts oa;
        rf_fill_opts(&oa, NULL);
        memset(ains, 0, sizeof(ains));
        ains[0].kf_shard_id = 0; ains[0].recs = r0; ains[0].nrecs = b0.n;
        ains[0].kind = SLOTCASK_BULK_INPUT_UPSERT; ains[0].opts.upsert = oa;
        ains[1].kf_shard_id = 1; ains[1].recs = r1; ains[1].nrecs = b1.n;
        ains[1].kind = SLOTCASK_BULK_INPUT_UPSERT; ains[1].opts.upsert = oa;

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_SHARD_PUBLISHED;
        g_shard_test_pause_occurrence = 1;

        static struct RfTwoShardArgs ta;
        ta.w = &w; ta.ins = ains; ta.done = 0; ta.rc = 0;
        pthread_t tha;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_two_shard_req_thread,
                                     &ta), 0,
                      "spawn A (shards 0+1)");
        rf_wait_pause_hit();
        ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                    "one of A's pipelines parked at its seam");

        RfReqThr tb = { .w = &w, .b = &bb, .done = 0, .rc = 0 };
        pthread_t thb;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_req_thread, &tb), 0,
                      "spawn B (shard 2)");
        ASSERT_TRUE(rf_wait_flag(&tb.done, 5000),
                    "B completes shard 2 while A is paused mid-pipeline");
        ASSERT_EQ_INT(tb.rc, 0, "B rc 0");
        ASSERT_TRUE(rf_record_visible(&w, bb.keys[0], "v22-0000"),
                    "B's record readable while A parked");

        /* Intra-request overlap: exactly one of A's shards committed
           while the other is parked. The unpaused sibling finalizes
           independently of B — wait (bounded) for its finalize
           instead of racing it; the parked record must stay
           invisible (visibility flips at finalize's A step). */
        ASSERT_TRUE(rf_wait_exactly_one_visible(&w, k0[0], "v21-0000",
                                                k1[0], "v24-0000",
                                                5000),
                    "unpaused sibling finalizes while the other "
                    "stays parked");
        int s0v = rf_record_visible(&w, k0[0], "v21-0000");
        int s1v = rf_record_visible(&w, k1[0], "v24-0000");
        ASSERT_TRUE(s0v != s1v,
                    "exactly one of A's pipelines completed while the "
                    "other is parked (0 on caller-serial dispatch)");

        rf_release_pause();
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        parallel_io_pool_shutdown();
        ASSERT_EQ_INT(ta.rc, 0, "A converges after release");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "all markers cleared");
        ASSERT_TRUE(rf_record_visible(&w, k0[0], "v21-0000") &&
                    rf_record_visible(&w, k1[0], "v24-0000"),
                    "both A shards visible after join");
    }

    /* ── Scenario 10: pre-M failure isolation — the P barrier fails for
     * the first pipelined shard only; the sibling shard commits. Red
     * until Task 4: the wave fold marks every shard's records -1. ── */
    {
        static RfBatch b0, b1;
        static char k0[16][24], v0[16][24];
        static SlotcaskBulkRec r0[16], p0[16];
        static char k1[16][24], v1[16][24];
        static SlotcaskBulkRec r1[16], p1[16];
        b0.keys = k0; b0.vals = v0; b0.recs = r0; b0.perm = p0;
        b1.keys = k1; b1.vals = v1; b1.recs = r1; b1.perm = p1;
        rf_batch_fill(&b0, 30, 16, "vA", 0);
        rf_batch_fill(&b1, 31, 16, "vB", 1);
        SlotcaskBulkShardInput ins[2];
        SlotcaskBulkOpts o0, o1;
        int deg0 = 0, deg1 = 0;
        rf_fill_opts(&o0, NULL); o0.out_durability_degraded = &deg0;
        rf_fill_opts(&o1, NULL); o1.out_durability_degraded = &deg1;
        memset(ins, 0, sizeof(ins));
        ins[0].kf_shard_id = 0; ins[0].recs = r0; ins[0].nrecs = b0.n;
        ins[0].kind = SLOTCASK_BULK_INPUT_UPSERT; ins[0].opts.upsert = o0;
        ins[1].kf_shard_id = 1; ins[1].recs = r1; ins[1].nrecs = b1.n;
        ins[1].kind = SLOTCASK_BULK_INPUT_UPSERT; ins[1].opts.upsert = o1;

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_P;
        g_shard_test_fail_occurrence = 1;
        errno = 0;   /* the injected failure leaves errno untouched; a
                        stale EINPROGRESS from an earlier scenario would
                        otherwise surface through the hard-failure fold */
        ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, ins, 2), -1,
                      "P failure yields hard rc -1");
        ASSERT_TRUE(errno != EINPROGRESS,
                    "pre-M failure is not EINPROGRESS");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        /* Under concurrent pipelines either shard may fail first; the
           isolation property is order-independent: exactly one input
           hard-failed, the sibling is clean and committed. */
        int failed_idx = ins[0].rc == -1 ? 0 : 1;
        ASSERT_TRUE(ins[0].rc == -1 || ins[1].rc == -1,
                    "exactly one shard hard-failed on P");
        ASSERT_EQ_INT(ins[failed_idx].rc, -1, "failed shard rc");
        ASSERT_EQ_INT(ins[1 - failed_idx].rc, 0, "sibling shard rc");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "no markers retained");
        ASSERT_EQ_INT(failed_idx == 0 ? deg0 : deg1, 0,
                      "failed shard not degraded (pre-M)");
        ASSERT_EQ_INT(failed_idx == 0 ? deg1 : deg0, 0,
                      "sibling not degraded");
        RfBatch *fb = failed_idx == 0 ? &b0 : &b1;
        RfBatch *sb = failed_idx == 0 ? &b1 : &b0;
        SlotcaskBulkRec *fr = failed_idx == 0 ? r0 : r1;
        SlotcaskBulkRec *sr = failed_idx == 0 ? r1 : r0;
        int fbad = 0, sok = 1;
        for (size_t i = 0; i < fb->n; i++) fbad |= fr[i].status != -1;
        for (size_t i = 0; i < sb->n; i++) sok &= sr[i].status == 0;
        ASSERT_TRUE(fbad == 0, "failed shard records all -1");
        ASSERT_TRUE(sok, "sibling records all 0");
        ASSERT_TRUE(rf_record_visible(&w, sb->keys[0], sb->vals[0]),
                    "sibling record visible after sibling P failure");
    }

    /* ── Scenario 11: post-M failure isolation — the marker-clear dir
     * fsync fails for the first pipelined shard; its marker is retained
     * (EINPROGRESS, degraded, rc -2) while the sibling shard commits
     * clean. Red on the wave coordinator (its single batched clear
     * fails atomically for the whole request); the fix is Task 3's
     * per-shard commit step, so this goes green within Task 3. ── */
    {
        static RfBatch b0, b1;
        static char k0[16][24], v0[16][24];
        static SlotcaskBulkRec r0[16], p0[16];
        static char k1[16][24], v1[16][24];
        static SlotcaskBulkRec r1[16], p1[16];
        b0.keys = k0; b0.vals = v0; b0.recs = r0; b0.perm = p0;
        b1.keys = k1; b1.vals = v1; b1.recs = r1; b1.perm = p1;
        rf_batch_fill(&b0, 40, 16, "vC", 0);
        rf_batch_fill(&b1, 41, 16, "vD", 1);
        SlotcaskBulkShardInput ins[2];
        SlotcaskBulkOpts o0, o1;
        int deg0 = 0, deg1 = 0;
        rf_fill_opts(&o0, NULL); o0.out_durability_degraded = &deg0;
        rf_fill_opts(&o1, NULL); o1.out_durability_degraded = &deg1;
        memset(ins, 0, sizeof(ins));
        ins[0].kf_shard_id = 0; ins[0].recs = r0; ins[0].nrecs = b0.n;
        ins[0].kind = SLOTCASK_BULK_INPUT_UPSERT; ins[0].opts.upsert = o0;
        ins[1].kf_shard_id = 1; ins[1].recs = r1; ins[1].nrecs = b1.n;
        ins[1].kind = SLOTCASK_BULK_INPUT_UPSERT; ins[1].opts.upsert = o1;

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_C;
        g_shard_test_fail_occurrence = 1;
        ASSERT_EQ_INT(slotcask_bulk_request_execute(&w.db, ins, 2), -1,
                      "C failure rc -1");
        ASSERT_EQ_INT(errno, EINPROGRESS, "post-M failure errno");
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        /* Order-independent: exactly one shard retained (-2 + degraded),
           the sibling clean and committed; both shards' records visible
           (K applied before the failed clear). */
        int ret_idx = ins[0].rc == -2 ? 0 : 1;
        ASSERT_TRUE(ins[0].rc == -2 || ins[1].rc == -2,
                    "exactly one shard retained on C failure");
        ASSERT_EQ_INT(ins[ret_idx].rc, -2, "retained shard rc");
        ASSERT_EQ_INT(ret_idx == 0 ? deg0 : deg1, 1, "retained degraded");
        ASSERT_EQ_INT(ins[1 - ret_idx].rc, 0, "sibling rc 0");
        ASSERT_EQ_INT(ret_idx == 0 ? deg1 : deg0, 0, "sibling clean");
        ASSERT_TRUE(rf_record_visible(&w, b0.keys[0], "vC-0000") &&
                    rf_record_visible(&w, b1.keys[0], "vD-0000"),
                    "both shards' records visible");
        /* Golden follow-up single writes on BOTH shards: whichever gate
           replays (or finds already-applied) leaves the state clean. */
        for (int pass = 0; pass < 2; pass++) {
            char fk[24], fv[24];
            snprintf(fk, sizeof(fk), "rf-follow-11-%d", pass);
            int attempt = 0;
            while (rf_shard_of(fk) != pass) {
                snprintf(fk, sizeof(fk), "rf-follow-11-%d-%d", pass,
                         attempt++);
            }
            snprintf(fv, sizeof(fv), "follow11");
            SlotcaskUpsertOpts so;
            memset(&so, 0, sizeof(so));
            ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, pass, fk,
                                                     strlen(fk), fv,
                                                     strlen(fv), &so, NULL),
                          0, "follow-up write converges");
        }
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "markers clean at end");
    }

    /* ── Scenario 12: the gate-replay temp sweep is shard-scoped — a
     * request on shard 0 sweeps only shard 0's publication temporaries.
     * Red until the B1 hotfix: the sweep unlinked every shard's temps,
     * which under per-shard pipelining races another request's in-flight
     * temp on a different shard (its link() fails ENOENT and the whole
     * window's records are dropped pre-marker). ── */
    {
        static RfBatch b;
        static char keys[16][24], vals[16][24];
        static SlotcaskBulkRec recs[16];
        static SlotcaskBulkRec perm50[16];
        b.keys = keys; b.vals = vals; b.recs = recs; b.perm = perm50;
        rf_batch_fill(&b, 50, 16, "v50", 0);      /* shard 0 only */

        char kdir[PATH_MAX];
        snprintf(kdir, sizeof(kdir), "%s/data/kf", w.base);
        char tmp0[PATH_MAX], tmp7[PATH_MAX];
        snprintf(tmp0, sizeof(tmp0),
                 "%s/000_batch_0_00000000000000aa_marker.dat.tmp.%d.1",
                 kdir, (int)getpid());
        snprintf(tmp7, sizeof(tmp7),
                 "%s/007_batch_0_00000000000000bb_marker.dat.tmp.%d.2",
                 kdir, (int)getpid());
        FILE *f0 = fopen(tmp0, "w");
        ASSERT_NOT_NULL(f0, "create shard-0 publication temp");
        if (f0) fclose(f0);
        FILE *f7 = fopen(tmp7, "w");
        ASSERT_NOT_NULL(f7, "create shard-7 publication temp");
        if (f7) fclose(f7);

        SlotcaskBulkOpts opts;
        rf_fill_opts(&opts, NULL);
        ASSERT_EQ_INT(rf_run_request(&w, &b, &opts), 0,
                      "shard-0 request for sweep check");

        ASSERT_EQ_INT(access(tmp0, F_OK), -1,
                      "own-shard publication temp swept by gate replay");
        ASSERT_EQ_INT(access(tmp7, F_OK), 0,
                      "other-shard publication temp left for its gate holder");
        unlink(tmp7);
    }

    /* ── Scenario 13 (B3b): deterministic same-shard chain merge ──
     * A parks at the PRE_MERGE seam holding shard 0's gate; B is proven
     * queued (GATE_WAIT pause fires after B's push, before its blocking
     * lock); release lets A admit B: one chain, two members. Three
     * consecutive cycles prove no waiter/queue state leaks. Red on
     * base: the counter lives at the pipeline head, so two requests
     * report chains == 2. */
    {
        static RfBatch ba, bb;
        static char keysa[16][24], valsa[16][24];
        static SlotcaskBulkRec recsa[16];
        static SlotcaskBulkRec perma[16];
        static char keysb[16][24], valsb[16][24];
        static SlotcaskBulkRec recsb[16];
        static SlotcaskBulkRec permb[16];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&ba, 60, 16, "v60", 0);    /* all shard 0 */
        rf_batch_fill(&bb, 61, 16, "v61", 0);    /* all shard 0 */

        for (int cycle = 0; cycle < 3; cycle++) {
            shard_test_ctl_reset();
            g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
            g_shard_test_pause_occurrence = 1;

            RfReqThr ta = { .w = &w, .b = &ba, .done = 0, .rc = 0 };
            pthread_t tha;
            ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_req_thread, &ta),
                          0, "spawn A (committer)");
            rf_wait_pause_hit();
            ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 1,
                        "A parked at the PRE_MERGE seam holding the gate");

            g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
            g_shard_test_pause_occurrence = 1;
            RfReqThr tb = { .w = &w, .b = &bb, .done = 0, .rc = 0 };
            pthread_t thb;
            ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_req_thread, &tb),
                          0, "spawn B (same shard, must queue)");
            rf_wait_pause_hits_at_least(2);
            ASSERT_TRUE(atomic_load(&g_shard_test_pause_hits) >= 2,
                        "B hit the GATE_WAIT barrier: queued before "
                        "A's take");

            atomic_store(&g_shard_test_pause_release, 1);
            pthread_join(tha, NULL);
            pthread_join(thb, NULL);
            ASSERT_EQ_INT(ta.rc, 0, "A rc 0");
            ASSERT_EQ_INT(tb.rc, 0, "B rc 0");
            long chains = atomic_load(&g_shard_test_bulk_chains);
            ASSERT_EQ_INT((int)chains, 1,
                          "one chain covered both requests");
            ASSERT_TRUE(rf_record_visible(&w, ba.keys[0], "v60-0000") &&
                        rf_record_visible(&w, bb.keys[0], "v61-0000"),
                        "both members' records visible");
            ASSERT_EQ_INT(rt_marker_scan(w.base), 0,
                          "no markers retained");
        }
    }

    /* ── Scenario 14 (B3b): mixed kinds never share a chain ── */
    {
        static RfBatch ba;
        static char keysa[8][24], valsa[8][24];
        static SlotcaskBulkRec recsa[8];
        static SlotcaskBulkRec perma[8];
        static char keysb[8][24];
        static SlotcaskBulkRec recsb[8];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        rf_batch_fill(&ba, 62, 8, "v62", 0);
        SlotcaskUpsertOpts seed_opts;
        memset(&seed_opts, 0, sizeof(seed_opts));
        for (size_t i = 0; i < 8; i++) {
            rf_key_shard0("rf-mk", (int)i, keysb[i], sizeof(keysb[i]));
            ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, keysb[i],
                                                     strlen(keysb[i]),
                                                     "seed", 4, &seed_opts,
                                                     NULL), 0,
                          "seed delete key");
            memset(&recsb[i], 0, sizeof(recsb[i]));
            recsb[i].key = keysb[i];
            recsb[i].klen = strlen(keysb[i]);
        }

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;

        static SlotcaskBulkShardInput ina, inb;
        SlotcaskBulkOpts oa;
        rf_fill_opts(&oa, NULL);
        memset(&ina, 0, sizeof(ina));
        ina.kf_shard_id = 0; ina.recs = recsa; ina.nrecs = ba.n;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        SlotcaskBulkDeleteOpts ob;
        memset(&ob, 0, sizeof(ob));
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 0; inb.recs = recsb; inb.nrecs = 8;
        inb.kind = SLOTCASK_BULK_INPUT_DELETE; inb.opts.delete_ = ob;

        static struct RfOneShardArgs ta;
        ta.w = &w; ta.in = &ina; ta.done = 0; ta.rc = 0; ta.err = 0;
        pthread_t tha;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "spawn A (upsert)");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        static struct RfOneShardArgs tb;
        tb.w = &w; tb.in = &inb; tb.done = 0; tb.rc = 0; tb.err = 0;
        pthread_t thb;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "spawn B (delete)");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        ASSERT_EQ_INT(ta.rc, 0, "A (upsert) rc 0");
        ASSERT_EQ_INT(tb.rc, 0, "B (delete) rc 0");
        long chains = atomic_load(&g_shard_test_bulk_chains);
        ASSERT_EQ_INT((int)chains, 2,
                      "mixed kinds serialize: two chains");
        ASSERT_TRUE(rf_record_visible(&w, ba.keys[0], "v62-0000"),
                    "A's record visible");
        ASSERT_TRUE(!rf_record_visible(&w, keysb[0], "seed"),
                    "B's delete applied");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "no markers retained");
    }

    /* ── Scenario 15 (B3b): admission capacity + queue-full fallback ── */
    {
        enum { N15 = 7 };   /* committer + 6 candidates */
        static RfBatch b15[N15];
        static char k15[N15][16][24], v15[N15][16][24];
        static SlotcaskBulkRec r15[N15][16];
        static SlotcaskBulkRec p15[N15][16];
        static SlotcaskBulkShardInput ins15[N15];
        static struct RfOneShardArgs tas15[N15];
        static pthread_t ths15[N15];
        SlotcaskBulkOpts o15;
        rf_fill_opts(&o15, NULL);
        for (int r = 0; r < N15; r++) {
            b15[r].keys = k15[r]; b15[r].vals = v15[r];
            b15[r].recs = r15[r]; b15[r].perm = p15[r];
            rf_batch_fill(&b15[r], 63 + r, 16, "v63", 0);
            memset(&ins15[r], 0, sizeof(ins15[r]));
            ins15[r].kf_shard_id = 0;
            ins15[r].recs = r15[r]; ins15[r].nrecs = 16;
            ins15[r].kind = SLOTCASK_BULK_INPUT_UPSERT;
            ins15[r].opts.upsert = o15;
        }

        /* 15a: committer parked pre-merge, four waiters queued → one
         * five-member chain (BULK_MERGE_MAX_JOINERS + committer). */
        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;
        tas15[0].w = &w; tas15[0].in = &ins15[0];
        tas15[0].done = 0; tas15[0].rc = 0; tas15[0].err = 0;
        ASSERT_EQ_INT(pthread_create(&ths15[0], NULL,
                                     rf_one_shard_req_thread,
                                     &tas15[0]), 0, "15a spawn committer");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        for (int r = 1; r <= 4; r++) {
            tas15[r].w = &w; tas15[r].in = &ins15[r];
            tas15[r].done = 0; tas15[r].rc = 0; tas15[r].err = 0;
            ASSERT_EQ_INT(pthread_create(&ths15[r], NULL,
                                         rf_one_shard_req_thread,
                                         &tas15[r]), 0, "15a spawn waiter");
        }
        rf_wait_pause_hits_at_least(5);
        atomic_store(&g_shard_test_pause_release, 1);
        for (int r = 0; r <= 4; r++) pthread_join(ths15[r], NULL);
        for (int r = 0; r <= 4; r++)
            ASSERT_EQ_INT(tas15[r].rc, 0, "15a request rc 0");
        long chains15a = atomic_load(&g_shard_test_bulk_chains);
        ASSERT_EQ_INT((int)chains15a, 1,
                      "15a: one chain covered all five requests");
        for (int r = 0; r <= 4; r++)
            ASSERT_TRUE(rf_record_visible(&w, k15[r][0], v15[r][0]),
                        "15a record visible");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "15a no markers");

        /* 15b: six candidates — the queue holds five, the sixth falls
         * through to the gate. All seven must commit exactly once with
         * no retained markers and no waiter state leaking. The retained
         * fifth either runs its own chain or is admitted by the sixth,
         * so chains ∈ {2,3}. */
        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;
        tas15[0].w = &w; tas15[0].in = &ins15[0];
        tas15[0].done = 0; tas15[0].rc = 0; tas15[0].err = 0;
        ASSERT_EQ_INT(pthread_create(&ths15[0], NULL,
                                     rf_one_shard_req_thread,
                                     &tas15[0]), 0, "15b spawn committer");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        for (int r = 1; r <= 6; r++) {
            tas15[r].w = &w; tas15[r].in = &ins15[r];
            tas15[r].done = 0; tas15[r].rc = 0; tas15[r].err = 0;
            ASSERT_EQ_INT(pthread_create(&ths15[r], NULL,
                                         rf_one_shard_req_thread,
                                         &tas15[r]), 0, "15b spawn waiter");
        }
        rf_wait_pause_hits_at_least(7);
        atomic_store(&g_shard_test_pause_release, 1);
        for (int r = 0; r <= 6; r++) pthread_join(ths15[r], NULL);
        for (int r = 0; r <= 6; r++)
            ASSERT_EQ_INT(tas15[r].rc, 0, "15b request rc 0");
        long chains15b = atomic_load(&g_shard_test_bulk_chains);
        ASSERT_TRUE(chains15b >= 2 && chains15b <= 3,
                    "15b: queue-full overflow serialized cleanly");
        for (int r = 0; r <= 6; r++)
            ASSERT_TRUE(rf_record_visible(&w, k15[r][0], v15[r][0]),
                        "15b record visible");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "15b no markers");
        ASSERT_TRUE(atomic_load(&g_shard_test_gate_held_max) <= 1,
                    "15b: G1 — at most one gate held per thread");
    }

    /* ── Scenario 16 (B3b): merged P failure → both members fail ── */
    {
        static RfBatch ba, bb;
        static char keysa[16][24], valsa[16][24];
        static SlotcaskBulkRec recsa[16];
        static SlotcaskBulkRec perma[16];
        static char keysb[16][24], valsb[16][24];
        static SlotcaskBulkRec recsb[16];
        static SlotcaskBulkRec permb[16];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&ba, 70, 16, "v70", 0);
        rf_batch_fill(&bb, 71, 16, "v71", 0);

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_P;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;

        static SlotcaskBulkShardInput ina, inb;
        SlotcaskBulkOpts oa, ob;
        rf_fill_opts(&oa, NULL);
        rf_fill_opts(&ob, NULL);
        memset(&ina, 0, sizeof(ina));
        ina.kf_shard_id = 0; ina.recs = recsa; ina.nrecs = ba.n;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 0; inb.recs = recsb; inb.nrecs = bb.n;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        static struct RfOneShardArgs ta, tb;
        ta.w = &w; ta.in = &ina; ta.done = 0; ta.rc = 0; ta.err = 0;
        tb.w = &w; tb.in = &inb; tb.done = 0; tb.rc = 0; tb.err = 0;
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "16 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "16 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        ASSERT_EQ_INT(ta.rc, -1, "16 A rc -1 (merged P failed)");
        ASSERT_EQ_INT(tb.rc, -1, "16 B rc -1 (merged P failed)");
        ASSERT_TRUE(ta.err != EINPROGRESS && tb.err != EINPROGRESS,
                    "16 pre-M failure is not EINPROGRESS");
        int bad = 0;
        for (size_t i = 0; i < ba.n; i++) bad |= recsa[i].status != -1;
        for (size_t i = 0; i < bb.n; i++) bad |= recsb[i].status != -1;
        ASSERT_TRUE(bad == 0, "16 all member records -1");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "16 no markers");
        ASSERT_TRUE(!rf_record_visible(&w, keysa[0], "v70-0000") &&
                    !rf_record_visible(&w, keysb[0], "v71-0000"),
                    "16 nothing committed");
    }

    /* ── Scenario 17 (B3b): chain K failure → both retained → replay ── */
    {
        static RfBatch ba, bb;
        static char keysa[16][24], valsa[16][24];
        static SlotcaskBulkRec recsa[16];
        static SlotcaskBulkRec perma[16];
        static char keysb[16][24], valsb[16][24];
        static SlotcaskBulkRec recsb[16];
        static SlotcaskBulkRec permb[16];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&ba, 72, 16, "v72", 0);
        rf_batch_fill(&bb, 73, 16, "v73", 0);

        shard_test_ctl_reset();
        g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
        g_shard_test_fail_occurrence = 1;
        g_shard_test_fail_sticky = 1;
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;

        static SlotcaskBulkShardInput ina, inb;
        int deg_a = 0, deg_b = 0;
        SlotcaskBulkOpts oa, ob;
        rf_fill_opts(&oa, NULL); oa.out_durability_degraded = &deg_a;
        rf_fill_opts(&ob, NULL); ob.out_durability_degraded = &deg_b;
        memset(&ina, 0, sizeof(ina));
        ina.kf_shard_id = 0; ina.recs = recsa; ina.nrecs = ba.n;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 0; inb.recs = recsb; inb.nrecs = bb.n;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        static struct RfOneShardArgs ta, tb;
        ta.w = &w; ta.in = &ina; ta.done = 0; ta.rc = 0; ta.err = 0;
        tb.w = &w; tb.in = &inb; tb.done = 0; tb.rc = 0; tb.err = 0;
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "17 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "17 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        g_shard_test_fail_phase = -1; g_shard_test_fail_occurrence = 0;
        g_shard_test_fail_sticky = 0;
        /* a->rc is execute()'s return value; the per-input fold result
         * (rc -2 for a retained shard) lives on the input struct. */
        ASSERT_EQ_INT(ta.in->rc, -2, "17 A retained");
        ASSERT_EQ_INT(tb.in->rc, -2, "17 B retained");
        ASSERT_EQ_INT(ta.err, EINPROGRESS, "17 A EINPROGRESS");
        ASSERT_EQ_INT(tb.err, EINPROGRESS, "17 B EINPROGRESS");
        ASSERT_EQ_INT(deg_a, 1, "17 A degraded");
        ASSERT_EQ_INT(deg_b, 1, "17 B degraded");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 2,
                      "17 one retained marker per member");

        /* Golden follow-up write on the shard: gate replay converges
           BOTH retained markers. */
        char fk[24], fv[24];
        rf_key_shard0("rf-follow", 17, fk, sizeof(fk));
        snprintf(fv, sizeof(fv), "follow17");
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      0, "17 follow-up replay converges");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "17 markers cleared");
        ASSERT_TRUE(rf_record_visible(&w, keysa[0], "v72-0000") &&
                    rf_record_visible(&w, keysb[0], "v73-0000"),
                    "17 both members' records visible after replay");
    }

    /* ── Scenario 18 (B3b): one member's apply failure isolates only
     * that member inside a shared chain ── */
    {
        static RfBatch ba, bb;
        static char keysa[16][24], valsa[16][24];
        static SlotcaskBulkRec recsa[16];
        static SlotcaskBulkRec perma[16];
        static char keysb[4][24], valsb[4][24];
        static SlotcaskBulkRec recsb[4];
        static SlotcaskBulkRec permb[4];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&ba, 74, 16, "v74", 0);
        rf_batch_fill(&bb, 75, 4, "v75", 0);

        RfHookCtl ctl_a, ctl_b;
        memset(&ctl_a, 0, sizeof(ctl_a));
        memset(&ctl_b, 0, sizeof(ctl_b));
        ctl_b.fail_all = 1;

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;

        static SlotcaskBulkShardInput ina, inb;
        SlotcaskBulkOpts oa, ob;
        int deg_b = 0;
        rf_fill_hc_opts(&oa, &ctl_a);
        rf_fill_hc_opts(&ob, &ctl_b);
        ob.out_durability_degraded = &deg_b;
        memset(&ina, 0, sizeof(ina));
        ina.kf_shard_id = 0; ina.recs = recsa; ina.nrecs = ba.n;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 0; inb.recs = recsb; inb.nrecs = bb.n;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        static struct RfOneShardArgs ta, tb;
        ta.w = &w; ta.in = &ina; ta.done = 0; ta.rc = 0; ta.err = 0;
        tb.w = &w; tb.in = &inb; tb.done = 0; tb.rc = 0; tb.err = 0;
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "18 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "18 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        long chains = atomic_load(&g_shard_test_bulk_chains);
        ASSERT_EQ_INT((int)chains, 1, "18 one shared chain");
        ASSERT_EQ_INT(ta.in->rc, 0, "18 A clean");
        ASSERT_EQ_INT(tb.in->rc, -2, "18 B retained");
        ASSERT_EQ_INT(deg_b, 1, "18 B degraded");
        ASSERT_TRUE(rf_record_visible(&w, keysa[0], "v74-0000"),
                    "18 A committed despite B's failure");
        ASSERT_TRUE(!rf_record_visible(&w, keysb[0], "v75-0000"),
                    "18 B not visible before replay");
        /* Exactly one terminal callback per window: A committed, B
           released (both finalize attempts failed → one release). */
        ASSERT_EQ_INT(ctl_a.prepare, 1, "18 A one window prepared");
        ASSERT_EQ_INT(ctl_a.apply, 1, "18 A one apply");
        ASSERT_EQ_INT(ctl_a.commit_done, 1, "18 A commit_done once");
        ASSERT_EQ_INT(ctl_b.prepare, 1, "18 B one window prepared");
        /* ENG-2: the apply hook is entered at most once per window — base
           re-entered it on the second finalize attempt (>= 2); the retry
           now reuses the stored failure and the external outcomes (rc -2,
           retained marker, one release, no commit_done) are unchanged. */
        ASSERT_EQ_INT(ctl_b.apply, 1, "18 B apply entered once (ENG-2)");
        ASSERT_EQ_INT(ctl_b.release_window, 1, "18 B release once");
        ASSERT_EQ_INT(ctl_b.commit_done, 0, "18 B never commit_done");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 1, "18 B marker retained");

        char fk[24], fv[24];
        rf_key_shard0("rf-follow", 18, fk, sizeof(fk));
        snprintf(fv, sizeof(fv), "follow18");
        SlotcaskUpsertOpts so;
        memset(&so, 0, sizeof(so));
        ASSERT_EQ_INT(slotcask_upsert_with_hooks(&w.db, 0, fk, strlen(fk),
                                                 fv, strlen(fv), &so, NULL),
                      0, "18 follow-up replay converges B");
        ASSERT_TRUE(rf_record_visible(&w, keysb[0], "v75-0000"),
                    "18 B visible after replay");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "18 markers cleared");
    }

    /* ── Scenario 19 (B3b rev 3): OLD-dependent inputs are never
     * admitted into a chain ── A (committer) parks at PRE_MERGE; B
     * carries a value_compute (the bulk-update shape: its payload and
     * skip/update decision depend on OLD, which a merged chain
     * evaluates before the committer's apply). B must NOT be admitted:
     * chains == 2, each request commits on its own. Red before the
     * rev-3 fix: B was admitted (chains == 1) and both writers applied
     * against the same pre-A OLD — the lost update the coverage run
     * caught in test-bulk-update-json. */
    {
        static RfBatch ba, bb;
        static char keysa[16][24], valsa[16][24];
        static SlotcaskBulkRec recsa[16];
        static SlotcaskBulkRec perma[16];
        static char keysb[16][24], valsb[16][24];
        static SlotcaskBulkRec recsb[16];
        static SlotcaskBulkRec permb[16];
        ba.keys = keysa; ba.vals = valsa; ba.recs = recsa; ba.perm = perma;
        bb.keys = keysb; bb.vals = valsb; bb.recs = recsb; bb.perm = permb;
        rf_batch_fill(&ba, 76, 16, "v76", 0);
        rf_batch_fill(&bb, 77, 16, "v77", 0);

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;

        static SlotcaskBulkShardInput ina, inb;
        SlotcaskBulkOpts oa, ob;
        rf_fill_opts(&oa, NULL);
        rf_fill_opts(&ob, NULL);
        oa.value_compute = rf_accept_value_compute;   /* OLD-dependent */
        ob.value_compute = rf_accept_value_compute;
        memset(&ina, 0, sizeof(ina));
        ina.kf_shard_id = 0; ina.recs = recsa; ina.nrecs = ba.n;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        memset(&inb, 0, sizeof(inb));
        inb.kf_shard_id = 0; inb.recs = recsb; inb.nrecs = bb.n;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        static struct RfOneShardArgs ta, tb;
        ta.w = &w; ta.in = &ina; ta.done = 0; ta.rc = 0; ta.err = 0;
        tb.w = &w; tb.in = &inb; tb.done = 0; tb.rc = 0; tb.err = 0;
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "19 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "19 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);
        long chains = atomic_load(&g_shard_test_bulk_chains);
        ASSERT_EQ_INT((int)chains, 2,
                      "19 OLD-dependent waiter serialized (not admitted)");
        ASSERT_EQ_INT(ta.rc, 0, "19 A rc 0");
        ASSERT_EQ_INT(tb.rc, 0, "19 B rc 0");
        ASSERT_TRUE(rf_record_visible(&w, keysa[0], "v76-0000") &&
                    rf_record_visible(&w, keysb[0], "v77-0000"),
                    "19 both requests' records visible");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "19 no markers retained");
    }

    /* ── Scenario 20: merged requests reserve one immutable physical
     * slot per key before marker publication. Two distinct keys with the same
     * initial probe slot must receive different recorded kf slots; those are
     * the slots consumed by bitmap/index hooks and persisted in KFM2. */
    {
        char ka[32], kb[32];
        ASSERT_EQ_INT(rf_colliding_keys(w.db.slots_per_shard, ka, kb), 0,
                      "20 find two keys with one initial kf slot");
        char va[] = "collision-a", vb[] = "collision-b";
        SlotcaskBulkRec ra, rb;
        memset(&ra, 0, sizeof(ra));
        memset(&rb, 0, sizeof(rb));
        ra.key = ka; ra.klen = strlen(ka); ra.value = va; ra.vlen = strlen(va);
        rb.key = kb; rb.klen = strlen(kb); rb.value = vb; rb.vlen = strlen(vb);

        SlotcaskBulkOpts oa, ob;
        rf_fill_opts(&oa, NULL);
        rf_fill_opts(&ob, NULL);
        SlotcaskBulkShardInput ina, inb;
        memset(&ina, 0, sizeof(ina));
        memset(&inb, 0, sizeof(inb));
        ina.kf_shard_id = 0; ina.recs = &ra; ina.nrecs = 1;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        inb.kf_shard_id = 0; inb.recs = &rb; inb.nrecs = 1;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;
        struct RfOneShardArgs ta = { .w = &w, .in = &ina };
        struct RfOneShardArgs tb = { .w = &w, .in = &inb };
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "20 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "20 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);

        ASSERT_EQ_INT(ta.rc, 0, "20 A rc 0");
        ASSERT_EQ_INT(tb.rc, 0, "20 B rc 0");
        ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_chains), 1,
                      "20 requests share one chain");
        ASSERT_TRUE(ra.kf_slot != rb.kf_slot,
                    "20 colliding keys reserve distinct immutable slots");
        ASSERT_TRUE(rf_record_visible(&w, ka, va) &&
                    rf_record_visible(&w, kb, vb),
                    "20 both colliding records visible");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "20 no markers retained");
    }

    /* ── Scenario 21: two requests for the same key cannot share a
     * publish-before-finalize chain. The waiter serializes and performs a
     * normal upsert after the first request is fully visible. */
    {
        char key[32];
        rf_key_shard0("rf-same-key", 21, key, sizeof(key));
        char va[] = "same-a", vb[] = "same-b";
        SlotcaskBulkRec ra, rb;
        memset(&ra, 0, sizeof(ra));
        memset(&rb, 0, sizeof(rb));
        ra.key = key; ra.klen = strlen(key); ra.value = va; ra.vlen = strlen(va);
        rb.key = key; rb.klen = strlen(key); rb.value = vb; rb.vlen = strlen(vb);
        SlotcaskBulkOpts oa, ob;
        rf_fill_opts(&oa, NULL);
        rf_fill_opts(&ob, NULL);
        SlotcaskBulkShardInput ina, inb;
        memset(&ina, 0, sizeof(ina));
        memset(&inb, 0, sizeof(inb));
        ina.kf_shard_id = 0; ina.recs = &ra; ina.nrecs = 1;
        ina.kind = SLOTCASK_BULK_INPUT_UPSERT; ina.opts.upsert = oa;
        inb.kf_shard_id = 0; inb.recs = &rb; inb.nrecs = 1;
        inb.kind = SLOTCASK_BULK_INPUT_UPSERT; inb.opts.upsert = ob;

        shard_test_ctl_reset();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_PRE_MERGE;
        g_shard_test_pause_occurrence = 1;
        struct RfOneShardArgs ta = { .w = &w, .in = &ina };
        struct RfOneShardArgs tb = { .w = &w, .in = &inb };
        pthread_t tha, thb;
        ASSERT_EQ_INT(pthread_create(&tha, NULL, rf_one_shard_req_thread,
                                     &ta), 0, "21 spawn A");
        rf_wait_pause_hit();
        g_shard_test_pause_phase = SHARD_TEST_PHASE_GATE_WAIT;
        g_shard_test_pause_occurrence = 1;
        ASSERT_EQ_INT(pthread_create(&thb, NULL, rf_one_shard_req_thread,
                                     &tb), 0, "21 spawn B");
        rf_wait_pause_hits_at_least(2);
        atomic_store(&g_shard_test_pause_release, 1);
        pthread_join(tha, NULL);
        pthread_join(thb, NULL);

        ASSERT_EQ_INT(ta.rc, 0, "21 A rc 0");
        ASSERT_EQ_INT(tb.rc, 0, "21 B rc 0");
        ASSERT_EQ_INT((int)atomic_load(&g_shard_test_bulk_chains), 2,
                      "21 same-key requests serialize");
        ASSERT_TRUE(rf_record_visible(&w, key, vb),
                    "21 serialized second upsert wins");
        ASSERT_EQ_INT(rt_marker_scan(w.base), 0, "21 no markers retained");
    }

    rf_db_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-request-flush-batching", test_request_flush_batching_run)
