/* slotcask.c — bitcask + snake-game free-slot reuse, ported from
 * src/proto_bitcask/proto_bitcask_v2.c (validated 2026-05-07 at 5M scale).
 *
 * Production adaptations vs the prototype:
 *   - Keyfile shards live in the global `kfcache` (mmap MAP_SHARED, per-entry
 *     rwlock, LRU). Modeled on bt_cache in btree.c. Cap from db.env FCACHE_MAX.
 *   - Data segments live in the global `segcache` (same model). Each segment
 *     is mmap'd MAP_SHARED at full SLOTCASK_SEG_MAX_BYTES (sparse file via
 *     ftruncate) so writes are memcpy-into-mmap, eliminating the prototype's
 *     open/close/pwrite per-call bottleneck.
 *
 * Per-object DB state (SlotcaskDb): only per-stream rotation/pool primitives
 * — keyfile and segment data live in the global caches, not the DB struct.
 * That keeps SlotcaskDb tiny (a handful of mutexes + ints per stream) so the
 * engine can keep many of them resident.
 */
#define _GNU_SOURCE
#include "slottab.h"
static int kfcache_shed_one(void);
static int segcache_shed_one(void);
#include "slotcask.h"
#include "btheal.h"
#include "types.h"        /* compute_record_shard — single byte-order source */

#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include <unistd.h>

/* Linux exposes EUCLEAN for detected on-disk corruption; Darwin does not.
   EIO is the portable errno for an unreadable/corrupt storage object. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#include <assert.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/types.h>
#include <sys/mman.h>
#include <errno.h>
#include <dirent.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>
#include "io_direct.h"
#include "trigram.h"       /* tg_build_path — request commit-flush path builder */
#include "bitmap.h"        /* bm_open/bm_sync/bm_close — request bitmap flush */
#include "seg_scan_varlen.h"

/* TEST_BUILD-only window instrumentation (shard_test_ctl.h); inert unless
 * a regression test arms the controls. */
#ifdef TEST_BUILD
#include "shard_test_ctl.h"
long g_shard_test_sync_counts[SHARD_TEST_PHASE_COUNT];

/* ENG-7/ENG-16 test seam: exact paths handed to the index durability
 * flushes — btree/trigram through index_sync_path_set (index.c), bitmap
 * through the chain barrier's fdatasync loop (slotcask.c) and the legacy
 * window flush's bitmap_sync_shard_path (index.c). Fixed ring, most
 * recent IDX_SYNC_LOG_N entries; exposed to daemon tests through the
 * test-control channel as a count plus per-entry XXH64 of the exact
 * bytes (the control reply carries one uint64, so identity is asserted
 * by full-string hash, not by shipping the bytes), reset by accessor or
 * SET_GLOBALS selector. Definitions live here so both the slotcask and
 * index call sites link without a new TU. */
#define IDX_SYNC_LOG_N 64
static char g_idx_sync_log[IDX_SYNC_LOG_N][PATH_MAX];
static int g_idx_sync_log_head;    /* next write slot */
static int g_idx_sync_log_count;   /* retained entries, saturates at N */
static pthread_mutex_t g_idx_sync_log_mu = PTHREAD_MUTEX_INITIALIZER;

void index_sync_test_log_path(const char *path) {
    pthread_mutex_lock(&g_idx_sync_log_mu);
    snprintf(g_idx_sync_log[g_idx_sync_log_head], PATH_MAX, "%s", path);
    g_idx_sync_log_head = (g_idx_sync_log_head + 1) % IDX_SYNC_LOG_N;
    if (g_idx_sync_log_count < IDX_SYNC_LOG_N) g_idx_sync_log_count++;
    pthread_mutex_unlock(&g_idx_sync_log_mu);
}

long index_sync_test_log_count(void) {
    pthread_mutex_lock(&g_idx_sync_log_mu);
    long n = g_idx_sync_log_count;
    pthread_mutex_unlock(&g_idx_sync_log_mu);
    return n;
}

/* Entry i (0 = oldest retained). XXH64 over the exact path bytes. */
uint64_t index_sync_test_log_hash(int i) {
    pthread_mutex_lock(&g_idx_sync_log_mu);
    uint64_t h = 0;
    if (i >= 0 && i < g_idx_sync_log_count) {
        int base = (g_idx_sync_log_head + IDX_SYNC_LOG_N - g_idx_sync_log_count)
                   % IDX_SYNC_LOG_N;
        int slot = (base + i) % IDX_SYNC_LOG_N;
        h = XXH64(g_idx_sync_log[slot], strlen(g_idx_sync_log[slot]), 0);
    }
    pthread_mutex_unlock(&g_idx_sync_log_mu);
    return h;
}

void index_sync_test_log_reset(void) {
    pthread_mutex_lock(&g_idx_sync_log_mu);
    g_idx_sync_log_head = 0;
    g_idx_sync_log_count = 0;
    pthread_mutex_unlock(&g_idx_sync_log_mu);
}

/* ENG-5 test seam: ordered tags for the request durability barrier —
 * 1 = merged index flush done, 2 = merged K flush done, 3 = OLD-record
 * tombstone (T) stored, 4 = ENG-4 own-slot replay accept synced its kf
 * slot, 5 = a replay/legacy marker clear began (not the barrier's
 * batched unlink), 6 = activation (A) sync pass done. The
 * ENG-5 invariant is index < K < A-sync < T in this log; ENG-4 is
 * own-slot sync < marker clear. Fixed ring, same shape as the path log
 * above. */
#define BARRIER_SEQ_LOG_N 64
static uint64_t g_barrier_seq_log[BARRIER_SEQ_LOG_N];
static int g_barrier_seq_log_head;
static int g_barrier_seq_log_count;
static pthread_mutex_t g_barrier_seq_log_mu = PTHREAD_MUTEX_INITIALIZER;

void bulk_barrier_seq_log(uint64_t tag) {
    pthread_mutex_lock(&g_barrier_seq_log_mu);
    g_barrier_seq_log[g_barrier_seq_log_head] = tag;
    g_barrier_seq_log_head = (g_barrier_seq_log_head + 1) % BARRIER_SEQ_LOG_N;
    if (g_barrier_seq_log_count < BARRIER_SEQ_LOG_N) g_barrier_seq_log_count++;
    pthread_mutex_unlock(&g_barrier_seq_log_mu);
}

long bulk_barrier_seq_log_count(void) {
    pthread_mutex_lock(&g_barrier_seq_log_mu);
    long n = g_barrier_seq_log_count;
    pthread_mutex_unlock(&g_barrier_seq_log_mu);
    return n;
}

/* Entry i (0 = oldest retained). */
uint64_t bulk_barrier_seq_log_at(int i) {
    pthread_mutex_lock(&g_barrier_seq_log_mu);
    uint64_t tag = 0;
    if (i >= 0 && i < g_barrier_seq_log_count) {
        int base = (g_barrier_seq_log_head + BARRIER_SEQ_LOG_N -
                    g_barrier_seq_log_count) % BARRIER_SEQ_LOG_N;
        tag = g_barrier_seq_log[(base + i) % BARRIER_SEQ_LOG_N];
    }
    pthread_mutex_unlock(&g_barrier_seq_log_mu);
    return tag;
}

void bulk_barrier_seq_log_reset(void) {
    pthread_mutex_lock(&g_barrier_seq_log_mu);
    g_barrier_seq_log_head = 0;
    g_barrier_seq_log_count = 0;
    pthread_mutex_unlock(&g_barrier_seq_log_mu);
}
_Atomic long g_shard_test_gate_held_max;
_Atomic long g_shard_test_bulk_chains;
_Atomic long g_seg_ext_claims;
_Atomic long g_seg_ext_pause_nth;
_Atomic int  g_seg_ext_pause_when = 1;
_Atomic long g_seg_ext_parked;
_Atomic int  g_seg_ext_release;
_Atomic long g_seg_ext_fail_nth;
_Atomic int  g_seg_ext_fail_errno;
_Atomic long g_seg_ext_crash_after;
_Atomic long g_shard_test_staged_in_wave;   /* records staged by the batched P wave */
_Atomic long g_shard_test_res_checks;
_Atomic long g_shard_test_res_checks_nonempty;
_Atomic long g_shard_test_res_mismatch;
/* W1: TEST_BUILD seams for the per-shard kf slot tier. initial
 * replaces slotcask_default_slots_for_splits() at slotcask_open; max
 * imposes a test-only growth cap on the pre-grow/stage loops (0 = the
 * production cap, ENG-13's 2^31 slots).
 * _Atomic: written on the control thread, read on request threads;
 * the channel ACK is not C synchronization. */
_Atomic size_t g_shard_test_kf_initial_slots;
_Atomic size_t g_shard_test_kf_max_slots;
/* kf allocation seams (see shard_test_ctl.h). alloc_fail is ONE-SHOT: the
 * first kf_alloc_file call after arming consumes it. */
_Atomic int g_shard_test_kf_alloc_fail;
_Atomic int g_shard_test_kf_alloc_fail_sticky;
_Atomic int g_shard_test_kf_fallocate;
/* Bitmap-remap fault injection (tests): mode 1 = fail the prepare/stage step,
   2 = report the commit msync as unconfirmed, 3 = fail the keyfile rename;
   the next `count` hits of that mode fire. */
_Atomic int g_shard_test_bmfix_fault_mode;
_Atomic int g_shard_test_bmfix_fault_count;
_Atomic long g_shard_test_bmfix_backoff_ms;
_Atomic int g_shard_test_bmlock_log;
_Atomic long g_shard_test_fail_phase = -1;
_Atomic long g_shard_test_fail_occurrence;
int  g_shard_test_fail_postlink;
_Atomic int  g_shard_test_fail_sticky;
_Atomic int g_shard_test_pause_phase = -1;
_Atomic int g_shard_test_pause_occurrence = 1;
_Atomic int g_shard_test_pause_hits;
_Atomic int g_shard_test_pause_release;
_Atomic int g_shard_test_bulk_lookup_gap;
_Atomic int g_shard_test_bulk_lookup_gap_hit;
_Atomic int g_shard_test_bulk_lookup_gap_release;
_Atomic size_t g_shard_test_lookup_sort_cmps;
_Atomic int g_shard_test_get_multi_gap;
_Atomic int g_shard_test_get_multi_gap_hit;
_Atomic int g_shard_test_get_multi_gap_release;
/* Park the first caller until the test releases it (see shard_test_ctl.h). */
static void get_multi_gap_park(void) {
    if (atomic_load(&g_shard_test_get_multi_gap) &&
        atomic_fetch_add(&g_shard_test_get_multi_gap_hit, 1) == 0) {
        while (!atomic_load(&g_shard_test_get_multi_gap_release))
            nanosleep(&(struct timespec){0, 1000000L}, NULL);
    }
}
_Atomic int g_shard_test_count_gap;
_Atomic int g_shard_test_count_gap_hit;
/* Bulk write budget accounting (see shard_test_ctl.h for semantics). */
_Atomic size_t g_shard_test_bulk_mem_hwm;
_Atomic size_t g_shard_test_bulk_mem_resident;
_Atomic size_t g_shard_test_bulk_mem_released_json;
_Atomic size_t g_shard_test_bulk_scan_charge;
_Atomic size_t g_shard_test_bulk_parsed_charge;
_Atomic size_t g_shard_test_bulk_res_map_allocs;
_Atomic size_t g_shard_test_bulk_samples;
_Atomic size_t g_shard_test_bulk_need;
_Atomic size_t g_shard_test_bulk_est_index;
_Atomic size_t g_shard_test_bulk_est_engine;
_Atomic size_t g_shard_test_bulk_hwm_index;
_Atomic size_t g_shard_test_bulk_hwm_engine;
_Atomic size_t g_shard_test_bt_merge_hwm;
_Atomic size_t g_shard_test_bt_merge_probe_opens;
_Atomic size_t g_shard_test_bt_merge_peak_calls;
_Atomic size_t g_shard_test_bulk_used_at_check;
_Atomic size_t g_shard_test_bulk_key_hashes;
_Atomic unsigned long long g_shard_test_bulk_build_enomem_mask;
_Atomic int g_shard_test_bulk_publish_fail_shard;
_Atomic size_t g_shard_test_bulk_del_chunks;
_Atomic size_t g_shard_test_bulk_del_need;
_Atomic size_t g_shard_test_bulk_del_held;
_Atomic size_t g_shard_test_bulk_del_lookups;
_Atomic size_t g_shard_test_bulk_upd_peak;
_Atomic int g_shard_test_fail_request_begin;
static _Atomic size_t g_shard_test_bulk_live_engine;
static _Atomic size_t g_shard_test_bulk_live_index;
static void bulk_test_hwm_raise(_Atomic size_t *hwm, size_t v) {
    size_t cur = atomic_load(hwm);
    while (v > cur && !atomic_compare_exchange_weak(hwm, &cur, v)) {}
}
void shard_test_bulk_engine_add(size_t n) {
    size_t live = atomic_fetch_add(&g_shard_test_bulk_live_engine, n) + n;
    bulk_test_hwm_raise(&g_shard_test_bulk_hwm_engine, live);
}
void shard_test_bulk_engine_sub(size_t n) {
    atomic_fetch_sub(&g_shard_test_bulk_live_engine, n);
}
void shard_test_bulk_index_add(size_t n) {
    size_t live = atomic_fetch_add(&g_shard_test_bulk_live_index, n) + n;
    bulk_test_hwm_raise(&g_shard_test_bulk_hwm_index, live);
}
void shard_test_bulk_index_sub(size_t n) {
    atomic_fetch_sub(&g_shard_test_bulk_live_index, n);
}
void shard_test_bulk_live_reset(void) {
    atomic_store(&g_shard_test_bulk_live_engine, 0);
    atomic_store(&g_shard_test_bulk_live_index, 0);
}
#define BULK_ENG_ADD(n) shard_test_bulk_engine_add(n)
#define BULK_ENG_SUB(n) shard_test_bulk_engine_sub(n)

/* Count-gap park hook: fire site for the shard_count_worker pass-1 seam
   (docs/plans/2026-08-27-shard-count-worker-nested-kf-read.md Task 1).
   slotcask.c is linked into every TEST_BUILD binary (runner included),
   while test_control.c exists only in the test-server link — so the seam
   must reference this symbol, not anything in test_control.c. Mirrors
   slotcask_test_set_after_old_hook's install-then-fire shape. */
static pthread_mutex_t g_count_gap_hook_lock = PTHREAD_MUTEX_INITIALIZER;
static shard_db_test_count_gap_fn g_count_gap_fn = NULL;
static void *g_count_gap_ctx = NULL;

void shard_db_test_set_count_gap_hook(shard_db_test_count_gap_fn fn,
                                      void *ctx) {
    pthread_mutex_lock(&g_count_gap_hook_lock);
    g_count_gap_fn = fn;
    g_count_gap_ctx = ctx;
    pthread_mutex_unlock(&g_count_gap_hook_lock);
}

void slotcask_test_count_gap_park(int site) {
    if (atomic_load(&g_shard_test_count_gap) != site ||
        atomic_fetch_add(&g_shard_test_count_gap_hit, 1) != 0)
        return;
    atomic_store(&g_shard_test_count_gap, 0); /* one-shot: disarm on hit */
    shard_db_test_count_gap_fn fn;
    void *ctx;
    pthread_mutex_lock(&g_count_gap_hook_lock);
    fn = g_count_gap_fn;
    ctx = g_count_gap_ctx;
    pthread_mutex_unlock(&g_count_gap_hook_lock);
    if (fn) fn(ctx);   /* blocks until the runner releases (or daemon stop) */
}
#define SHARD_TEST_NOTE_SYNC(p) (shard_test_note_sync(p))
#define SHARD_TEST_PHASE_PAUSE(p) (shard_test_phase_pause(p))
#define SHARD_TEST_FAIL_POSTLINK g_shard_test_fail_postlink
#else
#define SHARD_TEST_NOTE_SYNC(p) (0)
#define SHARD_TEST_PHASE_PAUSE(p) ((void)0)
#define SHARD_TEST_FAIL_POSTLINK 0
#define BULK_ENG_ADD(n) ((void)(n))
#define BULK_ENG_SUB(n) ((void)(n))
#endif

/* Single source of truth for primary-key hashing — defined in util.c. We
   forward-declare it instead of pulling in types.h so slotcask stays
   decoupled from the engine's wider header surface (it links cleanly into
   the standalone test binary alongside util.c). */
extern void compute_hash_raw(const char *key, size_t key_len,
                              uint8_t hash_out[16]);

/* Linux-only mmap hints — collapse to no-ops on macOS. MADV_HUGEPAGE is
   the transparent-hugepage opt-in (kernel still ignores if THP is off, so
   missing it is purely a perf hint, not a correctness one). MAP_POPULATE
   prefaults pages at mmap time; without it the kernel faults on demand,
   which we already handle. */
#ifdef MADV_HUGEPAGE
#define SHARD_MADV_HUGEPAGE(p, sz) madvise((p), (sz), MADV_HUGEPAGE)
#else
#define SHARD_MADV_HUGEPAGE(p, sz) ((void)0)
#endif
#ifndef MAP_POPULATE
#define MAP_POPULATE 0
#endif

/* ============================================================ Helpers */

/* Sort an int[] index array such that the indexed entries' (old_sid,
   old_fid) tuples are non-decreasing. Used by every bulk path (upsert
   + delete) to batch seg-file reads / writes by physical locality —
   one batch hits one segment file once instead of scattering. Different
   bulk paths use slightly different state structs (different field
   names beyond old_sid/old_fid), so this is a macro that takes the
   state-array variable name. Insertion sort because typical batch
   sizes are <200K records and qsort's callback overhead loses by ~2×
   at that scale (measured during 2026.05 perf passes). */
#define SLOTCASK_SORT_IDX_BY_SEG_LOC(idx, n, st) do {              \
    for (int _a = 1; _a < (n); _a++) {                             \
        int _tmp = (idx)[_a];                                      \
        uint8_t  _ta_sid = (st)[_tmp].old_sid;                     \
        uint16_t _ta_fid = (st)[_tmp].old_fid;                     \
        int _b = _a - 1;                                           \
        while (_b >= 0) {                                          \
            int _bi = (idx)[_b];                                   \
            if ((st)[_bi].old_sid <  _ta_sid ||                    \
                ((st)[_bi].old_sid == _ta_sid &&                   \
                 (st)[_bi].old_fid <= _ta_fid)) break;             \
            (idx)[_b + 1] = (idx)[_b];                             \
            _b--;                                                  \
        }                                                          \
        (idx)[_b + 1] = _tmp;                                      \
    }                                                              \
} while (0)

static int next_pow2(int n) { int p = 1; while (p < n) p <<= 1; return p; }

static uint32_t path_hash(const char *s) {
    uint32_t h = 5381;
    while (*s) h = h * 33 + (unsigned char)*s++;
    return h;
}

static inline void compute_hash(const void *key, size_t klen, uint8_t out[16]) {
    compute_hash_raw((const char *)key, klen, out);
}

/* A bulk record's key hash: the caller's when supplied, else computed here. */
static inline void bulk_rec_hash(const SlotcaskBulkRec *r, uint8_t out[16]) {
    if (r->has_hash) {
        memcpy(out, r->hash, 16);
#ifdef TEST_BUILD
        uint8_t check[16];
        compute_hash_raw((const char *)r->key, r->klen, check);
        assert(!memcmp(check, out, 16));
#endif
        return;
    }
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bulk_key_hashes, 1);
#endif
    compute_hash(r->key, r->klen, out);
}

/* Delegates to the version-aware compute_record_shard so the byte-order
   logic lives in exactly one place (storage.c). v2 = little-endian. */
static int shard_for_hash(const uint8_t hash[16], int num_shards) {
    return compute_record_shard(hash, num_shards);
}

size_t kf_slot_for(const uint8_t hash[16], size_t cap) {
    uint64_t v;
    memcpy(&v, hash, 8);
    if ((cap & (cap - 1)) == 0) return (size_t)v & (cap - 1);
    return (size_t)(v % cap);
}

/* mkdir -p */
static int mkdirp_local(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", path);
    size_t n = strlen(tmp);
    if (n > 0 && tmp[n - 1] == '/') tmp[n - 1] = 0;
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = 0;
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
    return 0;
}

/* On-disk layout:
     <data_dir>/data/kf/NNN.kf              keyfile shards (sharded by `splits`)
     <data_dir>/data/streams/NNN/NNNNNN.dat rotating segment files per stream
   The `data/` umbrella keeps engine internals out of the obj root, so
   fields.conf, indexes/, files/, etc. aren't visually mixed with kf/seg
   files. */
void kf_path_for(char out[PATH_MAX], const char *data_dir, int shard_id) {
    snprintf(out, PATH_MAX, "%s/data/kf/%03d.kf", data_dir, shard_id);
}

/* Public wrapper for the bitmap-index read path in query.c. Same layout as
   kf_path_for; exposed so callers don't duplicate the convention. */
void slotcask_kf_path(char *out, size_t outlen,
                      const char *data_dir, int shard_id) {
    snprintf(out, outlen, "%s/data/kf/%03d.kf", data_dir, shard_id);
}
static void stream_dir_for(char out[PATH_MAX], const char *data_dir, int stream_id) {
    snprintf(out, PATH_MAX, "%s/data/streams/%03d", data_dir, stream_id);
}
static void seg_path_for(char out[PATH_MAX], const char *data_dir,
                         int stream_id, uint32_t file_id) {
    snprintf(out, PATH_MAX, "%s/data/streams/%03d/%06u.dat",
             data_dir, stream_id, (unsigned)file_id);
}

/* ============================================================ kfcache */
/* KfCacheEntry moved to shard_db_internal.h; g_kfcache* moved to ShardDb struct */

static void kfcache_entry_init(void *entry) {
    KfCacheEntry *e = entry;
    rwlock_init_writer_preferring(&e->rwlock);
    e->fd = -1;
}

static void kfcache_entry_destroy(void *entry) {
    pthread_rwlock_destroy(&((KfCacheEntry *)entry)->rwlock);
}

int kfcache_init(int cap) {
    if (g_kfcache) return 0;
    if (cap < 16) cap = 16;
    int n = next_pow2(cap * 2);
    if (slottab_init(&g_kfcache_tab, n, sizeof(KfCacheEntry), offsetof(KfCacheEntry, path),
                     kfcache_entry_init) != 0)
        return -1;
    g_kfcache = (KfCacheEntry *)g_kfcache_tab.base;
    g_kfcache_slots = n;
    g_kfcache_count = 0;
    slottab_register_shed(kfcache_shed_one);
    return 0;
}

void kfcache_shutdown(void) {
    pthread_mutex_lock(&g_kfcache_lock);
    if (g_kfcache) {
        for (int i = 0; i < g_kfcache_slots; i++) {
            KfCacheEntry *e = &g_kfcache[i];
            if (!e->used) continue;
            if (e->base && e->map_size > 0) msync(e->base, e->map_size, MS_SYNC);
            if (e->base) munmap(e->base, e->map_size);
            if (e->fd >= 0) close(e->fd);
        }
        slottab_destroy(&g_kfcache_tab, kfcache_entry_destroy);
        g_kfcache = NULL;
        g_kfcache_slots = 0;
        g_kfcache_count = 0;
    }
    pthread_mutex_unlock(&g_kfcache_lock);
}

static int kfcache_probe(const char *path, int *out_found) {
    return pathidx_probe(&g_kfcache_tab.ix, path_hash(path), path, out_found);
}

#ifdef TEST_BUILD
/* 1 when `path` has a resident kfcache entry (no open, no lock on the entry). */
int slotcask_test_kfcache_resident(const char *path) {
    if (!g_db || !g_kfcache) return 0;
    pthread_mutex_lock(&g_kfcache_lock);
    int found = 0;
    (void)kfcache_probe(path, &found);
    pthread_mutex_unlock(&g_kfcache_lock);
    return found;
}
#endif

/* Files whose sync failed, remembered by identity for the life of the
   process: dropping a cache entry (rebuild, restore, reopen) must not forget
   it, because a fresh open reports no error for pages already lost. The held
   descriptor keeps the inode number from being reused. */
typedef struct { dev_t dev; ino_t ino; int fd; char *path; } SyncFailedFile;
static pthread_mutex_t g_sync_failed_lock = PTHREAD_MUTEX_INITIALIZER;
static SyncFailedFile *g_sync_failed;
static int g_sync_failed_cap;
static _Atomic int g_sync_failed_n;    /* 0 lets writes skip the lookup */
static _Atomic int g_sync_failed_lost; /* could not record one: refuse all */

static int sync_failed_find_locked(dev_t dev, ino_t ino) {
    for (int i = 0; i < atomic_load(&g_sync_failed_n); i++)
        if (g_sync_failed[i].dev == dev && g_sync_failed[i].ino == ino) return 1;
    return 0;
}

static void sync_failed_record(const char *path, int fd, int err) {
    struct stat st;
    int added = 0;
    pthread_mutex_lock(&g_sync_failed_lock);
    if (fstat(fd, &st) != 0) {
        atomic_store(&g_sync_failed_lost, 1);
    } else if (!sync_failed_find_locked(st.st_dev, st.st_ino)) {
        int n = atomic_load(&g_sync_failed_n);
        if (n == g_sync_failed_cap) {
            int cap = g_sync_failed_cap ? g_sync_failed_cap * 2 : 16;
            SyncFailedFile *grown = realloc(g_sync_failed,
                                            (size_t)cap * sizeof(*grown));
            if (grown) { g_sync_failed = grown; g_sync_failed_cap = cap; }
        }
        char *copy = strdup(path);
        int held = n < g_sync_failed_cap && copy ? dup(fd) : -1;
        if (held >= 0) {
            g_sync_failed[n] = (SyncFailedFile){ st.st_dev, st.st_ino,
                                                 held, copy };
            atomic_store(&g_sync_failed_n, n + 1);
        } else {
            free(copy);
            atomic_store(&g_sync_failed_lost, 1);
        }
        added = 1;
    }
    pthread_mutex_unlock(&g_sync_failed_lock);
    if (added)
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "sync failed for %s: %s; writes to this file are refused "
                  "until restart; reboot the machine before restarting",
                  path, strerror(err));
}

static int sync_failed_any(void) {
    return atomic_load(&g_sync_failed_n) > 0 ||
           atomic_load(&g_sync_failed_lost);
}

static int sync_failed_stat(const struct stat *st) {
    if (atomic_load(&g_sync_failed_lost)) return 1;
    pthread_mutex_lock(&g_sync_failed_lock);
    int found = sync_failed_find_locked(st->st_dev, st->st_ino);
    pthread_mutex_unlock(&g_sync_failed_lock);
    return found;
}

static int sync_failed_fd(int fd) {
    struct stat st;
    if (!sync_failed_any()) return 0;
    return fstat(fd, &st) != 0 || sync_failed_stat(&st);
}

static int sync_failed_path(const char *path) {
    struct stat st;
    if (!sync_failed_any()) return 0;
    return stat(path, &st) != 0 || sync_failed_stat(&st);
}

/* After a sync of a segment through a descriptor with no cache entry. */
static int seg_uncached_sync_end(const char *path, int fd, int rc) {
    if (rc < 0) {
        int err = errno ? errno : EIO;
        sync_failed_record(path, fd, err);
        errno = err;
    } else if (sync_failed_fd(fd)) {
        errno = EIO;
        return -1;
    }
    return rc;
}

/* `dir` is an object's data directory. Records are matched on the part below
   data/, so a file recorded while a rebuild held the tree under another name
   still counts after it is renamed back. */
int slotcask_sync_failed_under(const char *dir) {
    if (atomic_load(&g_sync_failed_lost)) return 1;
    int found = 0;
    pthread_mutex_lock(&g_sync_failed_lock);
    for (int i = 0; i < atomic_load(&g_sync_failed_n); i++) {
        const SyncFailedFile *f = &g_sync_failed[i];
        const char *tail = NULL, *p = f->path;
        while ((p = strstr(p, "/data/")) != NULL) tail = p += 5;
        char now[PATH_MAX];
        struct stat st;
        if (tail && snprintf(now, sizeof(now), "%s%s", dir, tail) <
                        (int)sizeof(now) &&
            stat(now, &st) == 0 && st.st_dev == f->dev && st.st_ino == f->ino)
            found = 1;
    }
    pthread_mutex_unlock(&g_sync_failed_lock);
    return found;
}

#ifdef TEST_BUILD
int slotcask_test_record_sync_failed(const char *path) {
    int fd = open_shed(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -1;
    sync_failed_record(path, fd, EIO);
    close(fd);
    return 0;
}
int slotcask_test_uncached_sync_end(const char *path, int rc) {
    int fd = open_shed(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -2;
    errno = EIO;
    int out = seg_uncached_sync_end(path, fd, rc);
    close(fd);
    return out;
}
void slotcask_test_sync_failed_reset(void) {
    pthread_mutex_lock(&g_sync_failed_lock);
    for (int i = 0; i < atomic_load(&g_sync_failed_n); i++) {
        close(g_sync_failed[i].fd);
        free(g_sync_failed[i].path);
    }
    atomic_store(&g_sync_failed_n, 0);
    atomic_store(&g_sync_failed_lost, 0);
    pthread_mutex_unlock(&g_sync_failed_lock);
}
#endif

/* Every sync through a cached keyfile entry is bracketed by these. The
   caller holds the entry's write lock. A failed sync flags the entry: a later
   sync of the same open file can succeed although pages were lost. */
static void kf_sync_end(KfCacheEntry *e, int rc) {
    if (rc >= 0) return;   /* durability_flush_dirty returns 1 when it saved */
    int err = errno ? errno : EIO;
    atomic_store(&e->sync_failed, 1);
    sync_failed_record(e->path, e->fd, err);
    errno = err;
}

static int kf_sync_begin(KfCacheEntry *e) {
    if (atomic_load(&e->sync_failed) || sync_failed_fd(e->fd)) {
        errno = EIO;
        return -1;
    }
#ifdef TEST_BUILD
    int err = durability_test_sync_take(DUR_SYNC_KF, e->path);
    if (err) {
        errno = err;
        kf_sync_end(e, -1);
        return -1;
    }
#else
    (void)e;
#endif
    return 0;
}

/* Caller holds g_kfcache_lock. Returns with it held. Lock entries before
   re-taking the table mutex so every cache path follows entry -> table and
   nested kf/segment walks cannot form a table -> entry -> table cycle. */
static int kfcache_drop_slot(int slot, CacheDropReason reason, int wait) {
    KfCacheEntry *e = &g_kfcache[slot];
    if (!e->used) return 1;
    uint64_t expected_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
    char expected_path[PATH_MAX];
    snprintf(expected_path, sizeof(expected_path), "%s", e->path);
    /* Exclude any thread still holding this slot's rwlock from an earlier
       kfcache_acquire() (e.g. slotcask_pool_rebuild_worker's long
       rdlock-held walk over kh.map) before munmapping under it — the
       caller only holds g_kfcache_lock, which guards slot-table
       bookkeeping, not live e->base access. Without this, LRU eviction
       or a stale-entry drop can munmap out from under a concurrent
       reader, producing a SEGV. */
    int lock_rc;
    if (wait) {
        pthread_mutex_unlock(&g_kfcache_lock);
        lock_rc = pthread_rwlock_wrlock(&e->rwlock);
        pthread_mutex_lock(&g_kfcache_lock);
    } else {
        lock_rc = pthread_rwlock_trywrlock(&e->rwlock);
    }
    if (lock_rc != 0) return 0;
    if (!e->used ||
        atomic_load_explicit(&e->gen, memory_order_acquire) != expected_gen ||
        strcmp(e->path, expected_path) != 0) {
        pthread_rwlock_unlock(&e->rwlock);
        return 0;
    }
    if (reason == CACHE_DROP_EVICT && atomic_load(&e->sync_failed)) {
        pthread_rwlock_unlock(&e->rwlock);
        errno = EIO;
        return -1;
    }
    /* The entry stays indexed while the table is unlocked: an opener of this
       file finds it, waits for the entry lock, sees it gone and retries. */
    pthread_mutex_unlock(&g_kfcache_lock);
    if (reason == CACHE_DROP_EVICT && e->base && e->map_size > 0 &&
        atomic_load_explicit(&e->dirty, memory_order_acquire)) {
        int rc = kf_sync_begin(e);
        if (rc == 0) {
            rc = durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                                        e->base, e->map_size);
            kf_sync_end(e, rc);
        }
        if (rc < 0) {
            int err = errno;
            pthread_mutex_lock(&g_kfcache_lock);
            pthread_rwlock_unlock(&e->rwlock);
            errno = err;
            return -1;
        }
    }
    if (e->base) munmap(e->base, e->map_size);
    if (e->fd >= 0) close(e->fd);
    pthread_mutex_lock(&g_kfcache_lock);
    e->base = NULL;
    e->fd = -1;
    e->map_size = 0;
    e->capacity = 0;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->used, 0, memory_order_relaxed);
    pathidx_remove(&g_kfcache_tab.ix, slot);
    e->path[0] = '\0';
    /* Increment gen under g_kfcache_lock (caller always holds it).
       Any SlotRef pointing at this slot will fail its gen check after
       this store, forcing the slow-path re-probe. */
    atomic_fetch_add_explicit(&e->gen, 1, memory_order_release);
    __atomic_fetch_sub(&g_kfcache_count, 1, __ATOMIC_RELAXED);
    pthread_rwlock_unlock(&e->rwlock);
    return 1;
}

/* Invalidate one matching slot. Cache table metadata (used/path) is always
   read or written under g_kfcache_lock. Take the entry lock before re-taking
   the table lock: kfcache_acquire_ex can hold an entry lock before retrying
   the table, so waiting entry <- table would deadlock. */
static int kfcache_invalidate_slot_if_prefix(int slot, const char *prefix,
                                             size_t pl) {
    KfCacheEntry *e = &g_kfcache[slot];
    uint64_t expected_gen;
    char expected_path[PATH_MAX];

    pthread_mutex_lock(&g_kfcache_lock);
    if (!atomic_load_explicit(&e->used, memory_order_acquire) ||
        strncmp(e->path, prefix, pl) != 0) {
        pthread_mutex_unlock(&g_kfcache_lock);
        return 0;
    }
    expected_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
    snprintf(expected_path, sizeof(expected_path), "%s", e->path);
    pthread_mutex_unlock(&g_kfcache_lock);

    pthread_rwlock_wrlock(&e->rwlock);
    pthread_mutex_lock(&g_kfcache_lock);
    if (atomic_load_explicit(&e->used, memory_order_acquire) &&
        atomic_load_explicit(&e->gen, memory_order_acquire) == expected_gen &&
        strcmp(e->path, expected_path) == 0 &&
        strncmp(e->path, prefix, pl) == 0) {
            if (g_db && g_kfcache_test_hold_ms > 0) {
                /* Test-only hook (KFCACHE_TEST_HOLD_MS): widens this
                   window deterministically for the shutdown-race
                   regression test. 0 in production. */
                struct timespec hold_ts = { g_kfcache_test_hold_ms / 1000,
                                             (long)(g_kfcache_test_hold_ms % 1000) * 1000000L };
                int ret;
                do {
                    ret = nanosleep(&hold_ts, &hold_ts);
                } while (ret != 0 && errno == EINTR);
            }
            /* Structural discard under the object wrlock: the caller is
               deleting this file or has durably published its replacement. */
            if (e->base) munmap(e->base, e->map_size);
            if (e->fd >= 0) close(e->fd);
            e->base = NULL;
            e->fd = -1;
            e->map_size = 0;
            e->capacity = 0;
            e->path[0] = '\0';
            atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
            atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
            atomic_fetch_add_explicit(&e->gen, 1, memory_order_release);
            atomic_store_explicit(&e->used, 0, memory_order_release);
            pathidx_remove(&g_kfcache_tab.ix, slot);
            __sync_fetch_and_sub(&g_kfcache_count, 1);
        pthread_mutex_unlock(&g_kfcache_lock);
        pthread_rwlock_unlock(&e->rwlock);
        return 1;
    }
    pthread_mutex_unlock(&g_kfcache_lock);
    pthread_rwlock_unlock(&e->rwlock);
    return 0;
}

/* Drop every cached kf shard whose path starts with `prefix`. Used by
   slotcask_registry_invalidate to flush stale mmap regions before the
   on-disk files move (rebuild_object_v2) or vanish (drop-object). */
static void kfcache_invalidate_prefix(const char *prefix) {
    if (!g_kfcache || !prefix || !prefix[0]) return;
    size_t pl = strlen(prefix);
    pthread_mutex_lock(&g_kfcache_lock);
    int slots = g_kfcache_slots;
    pthread_mutex_unlock(&g_kfcache_lock);
    for (int i = 0; i < slots; i++) {
        if (kfcache_invalidate_slot_if_prefix(i, prefix, pl) &&
            g_db && g_kfcache_test_hold_ms > 0)
            break;
    }
}

/* Bounded fallback for the uncoordinated inflight-table-full path. */
#define KF_OPEN_MAGIC_WAIT_ATTEMPTS    100
#define KF_OPEN_MAGIC_WAIT_INTERVAL_MS 2

/* Ask the filesystem for real blocks under [0, size); existing data is kept.
   0 = reserved, 1 = cannot here (EOPNOTSUPP/ENOSYS/EINVAL, or not Linux),
   2 = test builds only: switched off, -1 = failed (errno). Test builds default
   to off (g_shard_test_kf_fallocate — fallocate on tmpfs commits RAM) and can
   inject an errno (g_shard_test_kf_alloc_fail). */
static int kf_reserve_blocks(int fd, size_t size) {
    int e = 0;
#ifdef TEST_BUILD
    e = atomic_load(&g_shard_test_kf_alloc_fail_sticky);
    if (!e) e = atomic_exchange(&g_shard_test_kf_alloc_fail, 0);
    if (!e && !atomic_load(&g_shard_test_kf_fallocate)) return 2;
#endif
    if (!e) {
#ifdef __linux__
        int fr;
        do {
            fr = fallocate(fd, 0, 0, (off_t)size);
        } while (fr != 0 && errno == EINTR);
        if (fr == 0) return 0;
        e = errno;
#else
        (void)fd; (void)size;
        return 1;   /* F_PREALLOCATE is out of scope */
#endif
    }
    if (e == EOPNOTSUPP || e == ENOSYS || e == EINVAL) return 1;
    errno = e;
    return -1;
}

/* Size a new, empty keyfile to `size` bytes and give it blocks: bulk commit
   windows store through the mapping, and a hole there faults with SIGBUS on a
   full disk. Where the filesystem cannot preallocate, zeros are written
   instead. 0 = reserved, 1 = left sparse (test builds only), -1 = failed. */
int kf_alloc_file(int fd, size_t size) {
    if (ftruncate(fd, (off_t)size) != 0) return -1;
    int rc = kf_reserve_blocks(fd, size);
    if (rc == 0) return 0;
    if (rc == 2) return 1;
    if (rc < 0) return -1;
    static const uint8_t zeros[65536];
    size_t done = 0;
    while (done < size) {
        size_t n = size - done < sizeof(zeros) ? size - done : sizeof(zeros);
        ssize_t w = pwrite(fd, zeros, n, (off_t)done);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        done += (size_t)w;
    }
    return 0;
}

/* Before a bulk window stores through the mapping: an existing keyfile may
   have holes (restored, copied, made on a platform that left it sparse). Give
   it blocks once per cache entry. 0 = the mapping is not safe to store into;
   the window then uses pwrite, which fails cleanly. */
static int kf_ensure_reserved(SlotcaskKfHandle *kh) {
    if (kh->slot < 0) return 0;
    KfCacheEntry *e = &g_kfcache[kh->slot];
    if (e->reserved) return 1;
    struct stat st;
    struct statvfs vfs;
    if (fstat(kh->fd, &st) != 0 || fstatvfs(kh->fd, &vfs) != 0) return 0;
    uint64_t have = (uint64_t)st.st_blocks * 512u;
    uint64_t size = kh->map_size;
    uint64_t need = have >= size ? 0 : size - have;
    /* A fallocate that cannot fit still commits part of the space. */
    if (need > (uint64_t)vfs.f_bavail * (uint64_t)vfs.f_frsize) return 0;
    if (kf_reserve_blocks(kh->fd, kh->map_size) != 0) return 0;
    e->reserved = 1;
    return 1;
}

/* Open + size + mmap a keyfile shard. Caller may NOT hold g_kfcache_lock when
   the file system call could block, so we do the heavy lifting outside the
   table mutex (matching bt_open_file's contract in btree.c). */
#ifdef TEST_BUILD
_Atomic int g_shard_test_fail_open;
_Atomic int g_shard_test_fail_open_skip;

static int test_open_fails(int which) {
    if (atomic_load(&g_shard_test_fail_open) == which &&
        atomic_fetch_sub(&g_shard_test_fail_open_skip, 1) > 0)
        return 0;
    if (!atomic_compare_exchange_strong(&g_shard_test_fail_open, &which, 0))
        return 0;
    errno = EMFILE;
    return 1;
}
#define TEST_OPEN_FAILS(which) test_open_fails(which)
#else
#define TEST_OPEN_FAILS(which) 0
#endif

static int kf_open_file(const char *path, size_t slots_capacity, int writer,
                        int *out_fd, uint8_t **out_base, size_t *out_size,
                        dev_t *out_dev, ino_t *out_ino, int *out_reserved) {
    int fd;
    int reserved = 0;
    int created_fresh = 0;  /* track first-time creation for header init */
    if (TEST_OPEN_FAILS(SHARD_FAIL_KF)) return -1;
    if (g_db) __atomic_fetch_add(&g_kf_open_file_call_count, 1, __ATOMIC_RELAXED);
    if (writer) {
        char dir[PATH_MAX];
        snprintf(dir, sizeof(dir), "%s", path);
        char *slash = strrchr(dir, '/');
        if (slash) { *slash = 0; mkdirp_local(dir); }
        /* Race-free first-create detection via O_EXCL: try to create
           exclusively first; on EEXIST the file already existed and we
           reopen without O_CREAT. The previous stat()-then-open()
           pattern had a TOCTOU window (Coverity CID 1693847) where a
           concurrent creator between the two calls would leave us
           treating an existing file as fresh and zeroing its header. */
        fd = open_shed(path, O_RDWR | O_CREAT | O_EXCL, 0644);
        if (fd >= 0) {
            created_fresh = 1;
        } else if (errno == EEXIST) {
            fd = open_shed(path, O_RDWR);
        }
    } else {
        fd = open_shed(path, O_RDWR);
    }
    if (fd < 0) return -1;

    size_t want = SLOTCASK_KF_HDR_SIZE + slots_capacity * sizeof(SlotcaskKfEntry);
    struct stat st;
    if (fstat(fd, &st) < 0) { close(fd); return -1; }

    if (created_fresh || (size_t)st.st_size == 0) {
        /* Brand-new file. Size + reserve blocks + initialise header. */
        if (!writer) { close(fd); return -1; }
        int alloc = kf_alloc_file(fd, want);
        reserved = alloc == 0;
        if (alloc < 0) {
            int e = errno;
            /* Unlink only the file THIS call created. A pre-existing
               zero-size file (a crash before the header was stamped, an
               operator touch) is someone else's state and stays, but the
               size the failed allocation gave it is truncated back to 0
               (only while it still has the size we set, so a racing opener
               that already sized it is not cut under its mapping). */
            if (created_fresh) {
                unlink(path);
            } else {
                struct stat st2;
                if (fstat(fd, &st2) == 0 && (size_t)st2.st_size == want)
                    (void)ftruncate(fd, 0);
            }
            close(fd);
            errno = e;
            return -1;
        }
    } else {
        /* Non-empty file: mapped at its OWN size, by readers and writers
           alike. The tier only sizes an empty or freshly created file —
           capacity always derives from the file size, so a populated file
           smaller than the tier (an older binary's larger tier, a resplit
           product) is never re-sized here: extending it would change the
           slot count and the hash % slots probe, silently hiding every
           record; failing the reader would make "skip this shard" callers
           silently lose the shard's records. A non-empty file whose size
           is not 24 + n*24 with n >= 1 is damage and fails EINVAL. */
        if ((size_t)st.st_size < SLOTCASK_KF_HDR_SIZE + sizeof(SlotcaskKfEntry) ||
            ((size_t)st.st_size - SLOTCASK_KF_HDR_SIZE) %
                sizeof(SlotcaskKfEntry) != 0) {
            /* A damaged shard is never cached, so every acquire retries it:
               rate-limit to the first report and every 1000th after. */
            static _Atomic unsigned long bad_size_reports;
            if (atomic_fetch_add(&bad_size_reports, 1) % 1000 == 0)
                LOG_ERROR(LOG_SUB_SLOTCASK,
                          "KF_BAD_SIZE path=%s size=%lld: not 24 + n*24; the shard is damaged "
                          "(restore from backup or reindex)", path, (long long)st.st_size);
            close(fd);
            errno = EINVAL;
            return -1;
        }
        want = (size_t)st.st_size;
    }

    void *m = mmap_shed(NULL, want, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (m == MAP_FAILED) { close(fd); return -1; }
    SHARD_MADV_HUGEPAGE(m, want);  /* THP hint for kf mmap */

    SlotcaskKfHeader *hdr = (SlotcaskKfHeader *)m;
    if (created_fresh) {
        if (g_db && g_kf_open_create_test_hold_ms > 0) {
            struct timespec hold_ts = {
                g_kf_open_create_test_hold_ms / 1000,
                (long)(g_kf_open_create_test_hold_ms % 1000) * 1000000L
            };
            int hold_rc;
            do {
                hold_rc = nanosleep(&hold_ts, &hold_ts);
            } while (hold_rc != 0 && errno == EINTR);
        }
        /* Stamp version/counters first, magic last, and publish magic with
           release semantics for the bounded fallback reader below. */
        hdr->version = SLOTCASK_KF_VERSION;
        hdr->total = 0;
        hdr->deleted = 0;
        __atomic_store_n(&hdr->magic, SLOTCASK_KF_MAGIC, __ATOMIC_RELEASE);
        msync(m, SLOTCASK_KF_HDR_SIZE, MS_ASYNC);
    } else if (__atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE) != SLOTCASK_KF_MAGIC) {
        int attempt;
        for (attempt = 0; attempt < KF_OPEN_MAGIC_WAIT_ATTEMPTS; attempt++) {
            struct timespec wait_ts = { 0, KF_OPEN_MAGIC_WAIT_INTERVAL_MS * 1000000L };
            int wait_rc;
            do {
                wait_rc = nanosleep(&wait_ts, &wait_ts);
            } while (wait_rc != 0 && errno == EINTR);
            if (__atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE) == SLOTCASK_KF_MAGIC)
                break;
        }
        if (__atomic_load_n(&hdr->magic, __ATOMIC_ACQUIRE) != SLOTCASK_KF_MAGIC) {
            munmap(m, want); close(fd);
            errno = EILSEQ;
            return -1;
        }
    }

    *out_fd = fd;
    *out_base = (uint8_t *)m;
    *out_size = want;
    *out_dev = st.st_dev;
    *out_ino = st.st_ino;
    if (out_reserved) *out_reserved = reserved;
    return 0;
}

/* Populate handle's hdr/map/capacity from the cache entry's stored base. */
static inline void kf_handle_from_entry(SlotcaskKfHandle *h, KfCacheEntry *e) {
    h->fd = e->fd;
    h->hdr = (SlotcaskKfHeader *)e->base;
    h->map = (SlotcaskKfEntry *)(e->base + SLOTCASK_KF_HDR_SIZE);
    h->map_size = e->map_size;
    h->capacity = e->capacity;
    h->map_stores = 0;
}

/* Populate handle's hdr/map/capacity from a freshly-opened uncached mmap. */

static inline void kf_handle_from_uncached(SlotcaskKfHandle *h,
                                            int fd, uint8_t *base, size_t sz) {
    h->slot = -1;
    h->fd = fd;
    h->hdr = (SlotcaskKfHeader *)base;
    h->map = (SlotcaskKfEntry *)(base + SLOTCASK_KF_HDR_SIZE);
    h->map_size = sz;
    h->capacity = (sz - SLOTCASK_KF_HDR_SIZE) / sizeof(SlotcaskKfEntry);
    h->map_stores = 0;
}

static void kf_open_inflight_release(int *slot_ptr) {
    if (*slot_ptr < 0) return;
    pthread_mutex_lock(&g_kfcache_lock);
    g_kf_open_inflight[*slot_ptr].used = 0;
    pthread_cond_broadcast(&g_kf_open_inflight_cond);
    pthread_mutex_unlock(&g_kfcache_lock);
    *slot_ptr = -1;
}

/* ---- C2: identity-stat elision (see shard_db_internal.h) ---- */
_Atomic uint64_t g_cache_identity_epoch = 1;
_Atomic int      g_objlock_excl_active = 0;

void slotcask_bump_identity_epoch(void) {
    atomic_fetch_add_explicit(&g_cache_identity_epoch, 1, memory_order_seq_cst);
}

#ifdef TEST_BUILD
static _Atomic uint64_t g_identity_stat_count;
uint64_t slotcask_test_identity_stat_count(void) {
    return atomic_load_explicit(&g_identity_stat_count, memory_order_relaxed);
}
uint64_t slotcask_test_identity_epoch(void) {
    return atomic_load_explicit(&g_cache_identity_epoch, memory_order_acquire);
}
void slotcask_test_bump_identity_epoch(void) { slotcask_bump_identity_epoch(); }
static _Atomic(slotcask_test_pre_install_fn) g_pre_install_fn;
static _Atomic(void *) g_pre_install_ctx;
void slotcask_test_set_pre_install_hook(slotcask_test_pre_install_fn fn, void *ctx) {
    atomic_store(&g_pre_install_ctx, ctx);
    atomic_store(&g_pre_install_fn, fn);
}
/* One-shot: fires on the next cold install, after the open and before the
   entry is published, on the installing thread. */
static void identity_test_pre_install(void) {
    slotcask_test_pre_install_fn fn = atomic_load(&g_pre_install_fn);
    if (!fn) return;
    if (!atomic_compare_exchange_strong(&g_pre_install_fn, &fn, NULL)) return;
    fn(atomic_load(&g_pre_install_ctx));
}
#define IDENTITY_STAT_COUNT() atomic_fetch_add_explicit(&g_identity_stat_count, 1, memory_order_relaxed)
#else
#define IDENTITY_STAT_COUNT() ((void)0)
static void identity_test_pre_install(void) {}
#endif

/* Warm-hit identity check. Returns 1 when the entry still names the file at
   `path`. Load order matters: counter first, epoch second (a reader that
   sees the counter back at 0 then also sees that window's closing bump). */
static int identity_warm_ok(_Atomic uint64_t *stamp, const char *path,
                            dev_t file_dev, ino_t file_ino) {
    int x = atomic_load_explicit(&g_objlock_excl_active, memory_order_acquire);
    uint64_t ep = atomic_load_explicit(&g_cache_identity_epoch, memory_order_acquire);
    if (x == 0 && atomic_load_explicit(stamp, memory_order_acquire) == ep) return 1;
    struct stat pst;
    IDENTITY_STAT_COUNT();
    if (stat(path, &pst) == 0 && pst.st_dev == file_dev && pst.st_ino == file_ino) {
        if (x == 0) atomic_store_explicit(stamp, ep, memory_order_release);
        return 1;
    }
    return 0;
}

static int kfcache_in_use(int slot) { return g_kfcache[slot].used != 0; }
static uint64_t kfcache_last_access(int slot) { return g_kfcache[slot].last_access; }
static int kfcache_try_evict(int slot) {
    return kfcache_drop_slot(slot, CACHE_DROP_EVICT, 0);
}
static int kfcache_try_lock(int slot) {
    return pthread_rwlock_trywrlock(&g_kfcache[slot].rwlock);
}
static void kfcache_yield_table(void) {
    pthread_mutex_unlock(&g_kfcache_lock);
    sched_yield();
    pthread_mutex_lock(&g_kfcache_lock);
}

static const SlotTabOps g_kfcache_ops = { kfcache_in_use, kfcache_last_access, kfcache_try_evict,
    kfcache_try_lock, kfcache_yield_table };

static int kfcache_shed_one(void) {
    if (!g_db || !g_kfcache) return 0;
    pthread_mutex_lock(&g_kfcache_lock);
    int n = slottab_evict(&g_kfcache_tab, &g_kfcache_count, 0, 1, &g_kfcache_ops);
    pthread_mutex_unlock(&g_kfcache_lock);
    return n > 0;
}

static int kfcache_acquire_ex(SlotcaskKfHandle *h, const char *path,
                              size_t slots_capacity, int writer,
                              int nonblocking) {
    /* nonblocking is currently only exercised with writer=0 (see
       kfcache_try_acquire_rd). A writer=1,nonblocking=1 caller would
       still block on wrlock — not audited/supported; add tryrwlock
       handling here first if a future caller needs it. */
    h->slot = -1;
    h->writer = writer;
    h->fd = -1;
    h->hdr = NULL;
    h->map = NULL;
    h->map_size = 0;
    h->capacity = 0;
    h->map_stores = 0;

    /* A thread that never bound its own g_db (e.g. a raw pthread spawned
       directly by a caller using the low-level SlotcaskDb API, bypassing
       shard_db_open/embedded.c) falls back to the process's one exposed
       instance, mirroring objlock.c's get_lock/objlock_init pattern. */
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }

    /* With a cache every handle is a cached, locked entry: a writer pwrites
       into the file, so an unlocked private mapping could read a torn entry. */
    int lost = 0;   /* retries caused by other threads */
retry_kfcache_acquire:
    if (!g_kfcache) {
        if (nonblocking) { errno = EBUSY; return -1; }
        if (!nonblocking) lockrule_check(LR_KF, path);
        if (writer) {
            errno = ENODEV;
            return -1;
        }
        /* Read-only cache-disabled fallback: direct mmap, no locking. */
        int fd; uint8_t *base; size_t sz; dev_t dev; ino_t ino;
        if (kf_open_file(path, slots_capacity, writer, &fd, &base, &sz, &dev, &ino, NULL) < 0) return -1;
        kf_handle_from_uncached(h, fd, base, sz);
        return 0;
    }

    if (++lost == 1000)
        LOG_WARN(LOG_SUB_SLOTCASK, "kfcache acquire of %s: 1000 retries", path);
    /* Verify-and-retry on cache hit (mirrors bt_acquire). */
    int found = 0, slot = -1;
    pthread_mutex_lock(&g_kfcache_lock);
    while (1) {
        slot = kfcache_probe(path, &found);
        if (!found) break;
        g_kfcache[slot].last_access =
            __atomic_add_fetch(&g_kfcache_clock, 1, __ATOMIC_RELAXED);
        pthread_rwlock_t *lock = &g_kfcache[slot].rwlock;
        pthread_mutex_unlock(&g_kfcache_lock);
        if (!nonblocking) lockrule_check(LR_KF, path);
        if (writer) {
            pthread_rwlock_wrlock(lock);
        } else if (nonblocking) {
            if (pthread_rwlock_tryrdlock(lock) != 0) { errno = EBUSY; return -1; }
        } else {
            pthread_rwlock_rdlock(lock);
        }
        /* coverity[atomicity] CID 1693850: `slot` came from the prior
           locked section, but we re-verify identity below
           (e->used && strcmp(e->path, path) == 0). On mismatch we
           drop the rwlock and retry — the verify is the consistency
           barrier the analyzer can't see. */
        KfCacheEntry *e = &g_kfcache[slot];
        if (e->used && strcmp(e->path, path) == 0) {
            if (identity_warm_ok(&e->identity_epoch, path, e->file_dev, e->file_ino)) {
                h->slot = slot;
                kf_handle_from_entry(h, e);
                /* coverity[missing_unlock] intentional: returning with the
                   per-slot rwlock held; caller releases via kfcache_release. */
                return 0;
            }
            /* Cached entry no longer matches the file currently at
               `path` — e.g. rebuild_object_v2 renamed data/ away and
               recreated it after this entry was installed by a racing
               kfcache_acquire(writer=1) (commonly warmup's
               slotcask_open() fan-out). Evict it so the retry below (or
               the miss path) re-opens the real current file instead of
               aliasing stale pre-rebuild data. */
            pthread_rwlock_unlock(lock);
            if (nonblocking) { errno = EBUSY; return -1; }
            pthread_mutex_lock(&g_kfcache_lock);
            if (g_kfcache[slot].used && strcmp(g_kfcache[slot].path, path) == 0) {
                kfcache_drop_slot(slot, CACHE_DROP_DISCARD, 1);
            }
            continue;
        }
        pthread_rwlock_unlock(lock);
        if (nonblocking) { errno = EBUSY; return -1; }
        pthread_mutex_lock(&g_kfcache_lock);
    }

    /* Miss path: open + install. Drop table lock during open since it can
       block on disk. In nonblocking mode, bail here instead of opening —
       the "try" contract (kfcache_try_acquire_rd / kfcache_try_acquire_direct)
       is fast-path-only: it never touches the filesystem, so a genuine
       cold/evicted shard is treated exactly like lock contention. */
    if (nonblocking) {
        pthread_mutex_unlock(&g_kfcache_lock);
        errno = EBUSY;
        return -1;
    }

    int kf_open_inflight_found = -1;
    for (int i = 0; i < KF_OPEN_INFLIGHT_SLOTS; i++) {
        if (g_kf_open_inflight[i].used &&
            strcmp(g_kf_open_inflight[i].path, path) == 0) {
            kf_open_inflight_found = i;
            break;
        }
    }
    if (kf_open_inflight_found >= 0) {
        /* The condition can wake spuriously. Recheck the matching in-flight
           opener while retaining g_kfcache_lock before proceeding. */
        do {
            int wait_rc = pthread_cond_wait(&g_kf_open_inflight_cond,
                                            &g_kfcache_lock);
            if (wait_rc != 0) {
                pthread_mutex_unlock(&g_kfcache_lock);
                errno = wait_rc;
                return -1;
            }
            kf_open_inflight_found = -1;
            for (int i = 0; i < KF_OPEN_INFLIGHT_SLOTS; i++) {
                if (g_kf_open_inflight[i].used &&
                    strcmp(g_kf_open_inflight[i].path, path) == 0) {
                    kf_open_inflight_found = i;
                    break;
                }
            }
        } while (kf_open_inflight_found >= 0);
        pthread_mutex_unlock(&g_kfcache_lock);
        goto retry_kfcache_acquire;
    }

    int kf_inflight_slot __attribute__((cleanup(kf_open_inflight_release))) = -1;
    for (int i = 0; i < KF_OPEN_INFLIGHT_SLOTS; i++) {
        if (!g_kf_open_inflight[i].used) {
            g_kf_open_inflight[i].used = 1;
            strncpy(g_kf_open_inflight[i].path, path, PATH_MAX - 1);
            g_kf_open_inflight[i].path[PATH_MAX - 1] = '\0';
            kf_inflight_slot = i;
            break;
        }
    }
    pthread_mutex_unlock(&g_kfcache_lock);
    int fd; uint8_t *base; size_t sz; dev_t dev; ino_t ino;
    /* C2: the stamp is the epoch loaded BEFORE the open that proves identity. */
    uint64_t install_epoch = atomic_load_explicit(&g_cache_identity_epoch,
                                                  memory_order_acquire);
    int fresh_reserved = 0;
    if (kf_open_file(path, slots_capacity, writer, &fd, &base, &sz, &dev, &ino,
                     &fresh_reserved) < 0) return -1;
    identity_test_pre_install();
    pthread_mutex_lock(&g_kfcache_lock);

    slot = slottab_admit(&g_kfcache_tab, path_hash(path), path,
                         &g_kfcache_count, &g_kfcache_ops, &found);
    if (found || slot < 0) {
        /* Installed by another thread, or no slot left to reserve. */
        int err = errno;
        pthread_mutex_unlock(&g_kfcache_lock);
        munmap(base, sz);
        close(fd);
        if (slot < 0) { errno = err; return -1; }
        goto retry_kfcache_acquire;
    }

    KfCacheEntry *e = &g_kfcache[slot];
    strncpy(e->path, path, PATH_MAX - 1);
    e->path[PATH_MAX - 1] = '\0';
    e->fd = fd;
    e->base = base;
    e->map_size = sz;
    e->capacity = (sz - SLOTCASK_KF_HDR_SIZE) / sizeof(SlotcaskKfEntry);
    e->reserved = fresh_reserved;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->unbooked_reuse_warned, 0, memory_order_relaxed);
    atomic_store_explicit(&e->cap_reached_warned, 0, memory_order_relaxed);
    atomic_store_explicit(&e->marker_clean_epoch, 0, memory_order_relaxed);
    atomic_store_explicit(&e->sync_failed, sync_failed_fd(e->fd),
                          memory_order_relaxed);
    atomic_store_explicit(&e->used, 1, memory_order_release);
    slottab_insert(&g_kfcache_tab, path_hash(path), slot);
    g_kfcache_slots = g_kfcache_tab.used_hi;
    e->last_access = __atomic_add_fetch(&g_kfcache_clock, 1, __ATOMIC_RELAXED);
    e->file_dev = dev;
    e->file_ino = ino;
    atomic_store_explicit(&e->identity_epoch, install_epoch, memory_order_release);
    __atomic_fetch_add(&g_kfcache_count, 1, __ATOMIC_RELAXED);

    /* Publish under the table mutex, then take the entry lock without holding
       the table mutex. An evictor that wins this race closes the just-opened
       mapping; identity verification detects that and retries safely. */
    pthread_rwlock_t *lock = &e->rwlock;
    pthread_rwlock_unlock(lock);
    pthread_mutex_unlock(&g_kfcache_lock);
    /* The cache entry is now visible to other openers. Release the in-flight
       admission slot before taking the entry lock so the cleanup handler
       cannot acquire g_kfcache_lock while this rwlock is held. */
    kf_open_inflight_release(&kf_inflight_slot);
    /* nonblocking is unreachable here for the same reason as the re-probe
       branch above: the miss-path gate already returned -1 for nonblocking
       before we ever reached the open+install code (CID 1700136, 2 of 2). */
    if (!nonblocking) lockrule_check(LR_KF, path);
    if (writer) {
        pthread_rwlock_wrlock(lock);
    } else {
        pthread_rwlock_rdlock(lock);
    }

    if (!e->used || strcmp(e->path, path) != 0 || e->file_dev != dev ||
        e->file_ino != ino) {
        pthread_rwlock_unlock(lock);
        goto retry_kfcache_acquire;
    }

    h->slot = slot;
    kf_handle_from_entry(h, e);
    /* Open-time visibility: deleted > total can only come from legacy
       unbooked inert tombstones that were since reused — the write side
       books since the counter-booking fix and the reuse guard is
       non-wrapping. Warn once per cache entry (the bit resets at
       install, so an evicted-and-reopened entry re-warns — accepted);
       this runs on every kfcache miss, not once per daemon. No
       mutation: vacuum's kf-compact step and resplit recompute the
       counters from a real scan and heal; reindex does not. */
    if (h->hdr && h->hdr->deleted > h->hdr->total &&
        !atomic_load_explicit(&e->unbooked_reuse_warned,
                              memory_order_relaxed)) {
        atomic_store_explicit(&e->unbooked_reuse_warned, 1,
                              memory_order_relaxed);
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "kf header counters inconsistent (deleted > total) on %s; "
                 "run vacuum to rebuild the shard", path);
    }
    /* coverity[missing_unlock] intentional: returning with the per-slot
       rwlock held; caller releases via kfcache_release. */
    return 0;
}

void kfcache_release(SlotcaskKfHandle *h) {
    if (h->slot >= 0) {
        KfCacheEntry *e = &g_kfcache[h->slot];
        if (h->writer) {
            durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        }
        lockrule_remove(LR_KF, e->path);
        pthread_rwlock_unlock(&g_kfcache[h->slot].rwlock);
    } else if (h->hdr) {
        /* Uncached fallback. */
        munmap((void *)h->hdr, h->map_size);
        if (h->fd >= 0) close(h->fd);
    }
    h->slot = -1;
    h->fd = -1;
    h->hdr = NULL;
    h->map = NULL;
    h->map_size = 0;
    h->capacity = 0;
    h->map_stores = 0;
}

int kfcache_acquire(SlotcaskKfHandle *h, const char *path,
                    size_t slots_capacity, int writer) {
    int rc = kfcache_acquire_ex(h, path, slots_capacity, writer, 0);
    if (rc == 0 && h->slot >= 0) lockrule_add(LR_KF, path);
    return rc;
}

/* Non-blocking reader acquire for callers that must not block while
   holding an unrelated lock (see btree_idx_walk_ordered's use via
   read_record_ref_try / slotcask_lookup_by_hash_try). Returns 0 on
   success, -1 with errno=EBUSY if the rdlock would have blocked, -1 with
   a different errno for a genuine I/O/OOM failure. */
int kfcache_try_acquire_rd(SlotcaskKfHandle *h, const char *path,
                           size_t slots_capacity) {
    int rc = kfcache_acquire_ex(h, path, slots_capacity, 0, 1);
    if (rc == 0 && h->slot >= 0) lockrule_add(LR_KF, path);
    return rc;
}

/* ── Marker file helpers (durability write-ordering intent) ── */

/* Set once by storage.c (via __attribute__((constructor))) before any
   recovery sweep can run. See declaration/rationale in
   shard_db_internal.h. */
RecoveryIndexDiffFn g_recovery_index_diff_fn = NULL;

/* ── Per-kf-shard writer admission gates ────────────────────────────
   A deferred request takes one touched shard's gate around that shard's
   complete pipeline, releases it, then advances in ascending order.
   Ordinary mutating writers lock one target-shard gate around their
   mutation; readers never take it. Gates exist from the moment
   slotcask_open installs them, so no runtime writer can touch an
   uninitialised one. */
/* ── B3b: bounded admission queues for the bulk commit-chain merge ──
   One queue per kf shard, allocated with the writer gates. A pipeline
   task registers itself before taking the gate; the current gate holder
   may admit up to BULK_MERGE_MAX_JOINERS queued same-kind requests into
   one commit chain. Queue mutexes are never held across staging, cache
   locks, the writer gate, or I/O.
   BULK_MERGE_MAX_JOINERS is defined exactly once, here: this block
   precedes both the queue-operations block and the chain-flush region,
   which both rely on it. */
#define BULK_MAPSTORE_DEFAULT_MIN 64   /* windows with at least this many records store through the mapping (Linux) */
#ifdef TEST_BUILD
_Atomic size_t g_shard_test_mapstore_min;       /* 0 = default */
_Atomic long   g_shard_test_mapstore_windows;   /* windows that used mapping stores */
#define BULK_MAPSTORE_MIN (atomic_load(&g_shard_test_mapstore_min) ? atomic_load(&g_shard_test_mapstore_min) : (size_t)BULK_MAPSTORE_DEFAULT_MIN)
#else
#define BULK_MAPSTORE_MIN ((size_t)BULK_MAPSTORE_DEFAULT_MIN)
#endif
#define BULK_MERGE_MAX_JOINERS 4

struct BulkGateWaiter;
typedef struct BulkGateWaiter BulkGateWaiter;

struct BulkGateWaiterQ {
    pthread_mutex_t mu;
    BulkGateWaiter *slot[BULK_MERGE_MAX_JOINERS + 1];
    size_t n;
};

static int bulk_gate_waiters_init(SlotcaskDb *db) {
    db->writer_gate_waiters =
        calloc((size_t)db->num_shards, sizeof(*db->writer_gate_waiters));
    if (!db->writer_gate_waiters) return -1;
    for (int s = 0; s < db->num_shards; s++) {
        int rc = pthread_mutex_init(&db->writer_gate_waiters[s].mu, NULL);
        if (rc != 0) {
            errno = rc;
            while (db->writer_gate_waiters_inited > 0) {
                db->writer_gate_waiters_inited--;
                pthread_mutex_destroy(
                    &db->writer_gate_waiters[
                        db->writer_gate_waiters_inited].mu);
            }
            free(db->writer_gate_waiters);
            db->writer_gate_waiters = NULL;
            return -1;
        }
        db->writer_gate_waiters_inited++;
    }
    return 0;
}

static void bulk_gate_waiters_destroy(SlotcaskDb *db) {
    if (!db->writer_gate_waiters) return;
    while (db->writer_gate_waiters_inited > 0) {
        db->writer_gate_waiters_inited--;
        pthread_mutex_destroy(
            &db->writer_gate_waiters[db->writer_gate_waiters_inited].mu);
    }
    free(db->writer_gate_waiters);
    db->writer_gate_waiters = NULL;
}

static int writer_gates_init(SlotcaskDb *db) {
    db->writer_gates = calloc((size_t)db->num_shards,
                              sizeof(*db->writer_gates));
    if (!db->writer_gates) return -1;
    for (int s = 0; s < db->num_shards; s++) {
        int rc = pthread_mutex_init(&db->writer_gates[s], NULL);
        if (rc != 0) {
            errno = rc;
            while (db->writer_gates_inited > 0) {
                db->writer_gates_inited--;
                pthread_mutex_destroy(
                    &db->writer_gates[db->writer_gates_inited]);
            }
            free(db->writer_gates);
            db->writer_gates = NULL;
            return -1;
        }
        db->writer_gates_inited++;
    }
    if (bulk_gate_waiters_init(db) != 0) {
        while (db->writer_gates_inited > 0) {
            db->writer_gates_inited--;
            pthread_mutex_destroy(&db->writer_gates[db->writer_gates_inited]);
        }
        free(db->writer_gates);
        db->writer_gates = NULL;
        return -1;
    }
    return 0;
}

static void writer_gates_destroy(SlotcaskDb *db) {
    bulk_gate_waiters_destroy(db);
    while (db->writer_gates_inited > 0) {
        db->writer_gates_inited--;
        pthread_mutex_destroy(&db->writer_gates[db->writer_gates_inited]);
    }
    free(db->writer_gates);
    db->writer_gates = NULL;
}

#ifdef TEST_BUILD
/* G1 instrumentation: TLS held-gate count folded into shard_test_ctl's
 * running max. Production builds keep the plain lock (block compiled
 * out; no atomics on the hot path). */
static __thread int t_writer_gates_held;
#endif

/* ── All-shard writer reservation (conditional-writes F2) ──
 *
 * A guarded single write must prove an object-scope predicate (guard) and
 * commit its mutation against one stable view of EVERY shard. It holds the
 * shared objlock (blocks schema/maintenance) and pins its registry handle,
 * then reserves every existing writer gate in ascending order. Ordinary
 * mutations go through writer_gate_lock below, which — on the reserving
 * thread only — borrows the reservation instead of re-locking mutexes.
 * Readers never take writer gates and continue throughout.
 */
static __thread SlotcaskWriteReservation *t_write_reservation;

int slotcask_write_reservation_held(SlotcaskDb *db) {
    return t_write_reservation && t_write_reservation->db == db &&
           t_write_reservation->acquired == (size_t)db->num_shards;
}

int slotcask_write_reservation_begin(SlotcaskDb *db,
                                      SlotcaskWriteReservation *r) {
    if (!db || !r || r->db || r->borrowed || t_write_reservation ||
        db->num_shards <= 0 ||
        db->writer_gates_inited != (size_t)db->num_shards)
        return -1;
    unsigned char *borrowed = calloc((size_t)db->num_shards, 1);
    if (!borrowed) return -1;
    /* Enter BEFORE acquisition; never enqueue work while holding any
       reserved gate, including during recovery or nested mutation. */
    parallel_inline_enter();
    size_t acquired = 0;
    for (;;) {
        int lock_rc = 0;
        for (acquired = 0; acquired < (size_t)db->num_shards; acquired++) {
            lock_rc = pthread_mutex_trylock(&db->writer_gates[acquired]);
            if (lock_rc != 0) break;
        }
        if (acquired == (size_t)db->num_shards) break;
        /* Never wait holding a partial reservation: an older multi-shard
           transaction may need pool workers currently waiting on us. */
        while (acquired) pthread_mutex_unlock(&db->writer_gates[--acquired]);
        if (lock_rc != EBUSY) {
            parallel_inline_leave();
            free(borrowed);
            return -1;
        }
        struct timespec retry = { .tv_sec = 0, .tv_nsec = 1000000 };
        nanosleep(&retry, NULL);
    }
    r->db = db;
    r->acquired = acquired;
    r->borrowed = borrowed;
    t_write_reservation = r;
    return 0;
}

void slotcask_write_reservation_end(SlotcaskWriteReservation *r) {
    if (!r || !r->db) return;
    /* Contract violations must never silently unlock another thread's
       mutex or permit a write outside its reservation. */
    if (t_write_reservation != r) abort();
    for (size_t i = 0; i < r->acquired; i++)
        if (r->borrowed[i]) abort();
    SlotcaskDb *db = r->db;
    t_write_reservation = NULL;
    while (r->acquired)
        pthread_mutex_unlock(&db->writer_gates[--r->acquired]);
    free(r->borrowed);
    *r = (SlotcaskWriteReservation){0};
    parallel_inline_leave();
}

static void writer_gate_lock(SlotcaskDb *db, int kf_shard) {
    if (slotcask_write_reservation_held(db)) {
        if (kf_shard < 0 || kf_shard >= db->num_shards ||
            t_write_reservation->borrowed[kf_shard]) abort();
        t_write_reservation->borrowed[kf_shard] = 1;
        return;
    }
#ifdef TEST_BUILD
    lockrule_gate_wait();
    if (pthread_mutex_trylock(&db->writer_gates[kf_shard]) != 0) {
        SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_GATE_WAIT);
        pthread_mutex_lock(&db->writer_gates[kf_shard]);
    }
#else
    pthread_mutex_lock(&db->writer_gates[kf_shard]);
#endif
#ifdef TEST_BUILD
    t_writer_gates_held++;
    lockrule_gate_held(1);
    long cur = atomic_load(&g_shard_test_gate_held_max);
    while (t_writer_gates_held > cur &&
           !atomic_compare_exchange_weak(&g_shard_test_gate_held_max, &cur,
                                         (long)t_writer_gates_held)) {}
#endif
}
static void writer_gate_unlock(SlotcaskDb *db, int kf_shard) {
    if (slotcask_write_reservation_held(db)) {
        if (kf_shard < 0 || kf_shard >= db->num_shards ||
            !t_write_reservation->borrowed[kf_shard]) abort();
        t_write_reservation->borrowed[kf_shard] = 0;
        return;
    }
#ifdef TEST_BUILD
    t_writer_gates_held--;
    lockrule_gate_held(-1);
#endif
    pthread_mutex_unlock(&db->writer_gates[kf_shard]);
}

/* fsync a directory file itself (not its parent). Shared with the bmfix
   startup repair (embedded.c) and cmd_reindex's repair branch (index.c),
   which durably publish the <obj>/data/kf directory before clearing the
   repair markers. */
int fsync_dir(const char *dir_path) {
    int dfd = open_shed(dir_path, O_RDONLY | O_DIRECTORY);
    if (dfd < 0) return -1;
    int rc = shard_fsync(dfd);
    close(dfd);
    return rc;
}

/* ── Atomic marker publication (Task 3) ──
 *
 * Markers become visible via link() from a uniquely-named temporary: the
 * final name either exists in full (M occurred) or not at all. Temporary
 * names embed pid + process-local counter + clock nonce so two windows on
 * the same shard can never collide; recovery ignores/removes recognised
 * temporaries and never treats them as M. */
static uint64_t g_marker_nonce_seq;
/* C4: bumped by every nonce/legacy-named FILE marker publication (the slot
   marker has a fixed name and is always checked directly). A shard whose
   last scan found nothing and whose recorded epoch still equals this value
   cannot have gained a file marker, so the gate skips the O(splits)
   directory scan. Markers planted by anything other than this process's
   publish path (an operator copying files in) are noticed at startup
   recovery, not by the next write. */
static _Atomic uint64_t g_file_marker_epoch = 1;

static int marker_make_unique_paths(const char *kf_dir, const char *final_name,
                                    char *tmp_path, size_t tmp_len,
                                    char *final_path, size_t final_len) {
    int n = snprintf(final_path, final_len, "%s/%s", kf_dir, final_name);
    if (n < 0 || (size_t)n >= final_len) { errno = ENAMETOOLONG; return -1; }
    uint64_t seq = __atomic_add_fetch(&g_marker_nonce_seq, 1,
                                      __ATOMIC_RELAXED);
    n = snprintf(tmp_path, tmp_len, "%s/%s.tmp.%d.%llu",
                 kf_dir, final_name, (int)getpid(),
                 (unsigned long long)(now_us() ^ (seq << 32)));
    if (n < 0 || (size_t)n >= tmp_len) { errno = ENAMETOOLONG; return -1; }
    return 0;
}

/* 0 after file fsync + atomic no-replace publication; 1 means the final
   path exists but temp cleanup was incomplete; -1 means no final path was
   installed. link() prevents even a nonce collision from overwriting a
   retained marker. Returns the exact installed path via out_path. */
static int marker_publish_file_atomic(const char *kf_dir,
                                      const char *final_name,
                                      const void *bytes, size_t len,
                                      char out_path[PATH_MAX]) {
    char tmp_path[PATH_MAX], final_path[PATH_MAX];
    const uint8_t *p = bytes;
    size_t left = len;
    int fd = -1;
    /* Before the link: a gate that reads the epoch after this bump and
       finds no marker is serialized behind us by the shard gate anyway;
       bumping first keeps a racing reader conservative. */
    atomic_fetch_add_explicit(&g_file_marker_epoch, 1, memory_order_acq_rel);
    if (marker_make_unique_paths(kf_dir, final_name, tmp_path,
                                 sizeof(tmp_path), final_path,
                                 sizeof(final_path)) != 0)
        return -1;
    fd = open_shed(tmp_path, O_WRONLY | O_CREAT | O_EXCL, 0644);
    if (fd < 0) return -1;
    while (left) {
        ssize_t nw = write(fd, p, left);
        if (nw < 0 && errno == EINTR) continue;
        if (nw <= 0) goto fail;
        p += (size_t)nw;
        left -= (size_t)nw;
    }
    if (shard_fsync(fd) != 0) goto fail;
    if (close(fd) != 0) { fd = -1; goto fail; }
    fd = -1;
    int on = snprintf(out_path, PATH_MAX, "%s", final_path);
    if (on < 0 || on >= PATH_MAX) { errno = ENAMETOOLONG; goto fail; }
    if (link(tmp_path, final_path) != 0) goto fail;
    if (unlink(tmp_path) != 0) return 1;
    return 0;
fail:
    if (fd >= 0) close(fd);
    unlink(tmp_path);
    return -1;
}

/* Legacy tri-state: 0 durable, 1 published but dir durability unknown,
   -1 definitely pre-publish. Used by the single-record/legacy coordinator,
   which keeps its immediate per-window directory fsync. */
static int marker_publish_and_sync_dir(const char *kf_dir,
                                       const char *final_name,
                                       const void *bytes, size_t len,
                                       char out_path[PATH_MAX]) {
    int rc = marker_publish_file_atomic(kf_dir, final_name, bytes, len,
                                        out_path);
    if (rc < 0) return -1;
    return fsync_dir(kf_dir) == 0 ? 0 : 1;
}

/* ── KFM2 batch markers (per-Kf-window redo records) ──
 *
 * One file per committed window: <shard>_batch_<begin>_marker.dat, the
 * final name <shard>_batch_<id>_marker.dat. Each entry is the complete redo
 * record — the fixed
 * 32-byte KfMarkerSlot plus identity and typed-value spans — so forward
 * replay can regenerate every secondary-index delta without reading any
 * other state. Serialized as header + entries, each entry followed by
 * key, old_value, new_value. */
enum { KF_BATCH_MARKER_MAGIC = 0x4B464D32u };  /* "KFM2" */
enum { KF_BATCH_MARKER_VERSION = 2 };

typedef struct __attribute__((packed)) {
    uint32_t magic;             /* KF_BATCH_MARKER_MAGIC */
    uint32_t version;
    uint32_t count;
    uint32_t reserved;
} BatchMarkerHeader;

_Static_assert(sizeof(BatchMarkerHeader) == 16, "fixed on-disk header");

/* Marker V2: 16 B header + count × 32 B KfMarkerSlot, exact-size
 * validated, 1 ≤ count ≤ 16384 (window ceiling) → worst case 524,304 B.
 * Replay re-derives key/old/new bytes from the segment records the slots
 * name, so the on-disk marker carries no variable-length spans at all
 * (V1's 54-byte entries + spans and their 64 MiB size ceiling are gone).
 * The V1 disk typedef (BatchMarkerEntry) is deleted; its name survives
 * only as a test-local V1 fixture in test_marker_v2.c. */

/* In-memory planner entry — deliberately not the disk type. `hash` is
 * transient index/K planning data never serialized in V2. */
typedef struct ReqWindow ReqWindow;

typedef struct {
    KfMarkerSlot slot;                 /* the only bytes serialized in V2 */
} BulkPlanEntry;

/* ── Marker slot: one preallocated intent file per kf shard ─────────
 * A single-write (and small bulk) window publishes its KFM2 marker into
 * <kf_dir>/<shard %03x>.mk with pwrite + fdatasync instead of creating,
 * linking, unlinking and directory-fsyncing a marker file (measured 13.1 ms
 * -> 1.4 ms per publish + clear, docs/plans/2026-12-20-marker-slot-design.md).
 *
 * The slot holds at most the ONE in-flight window of its shard (the writer
 * gate allows one at a time); a publish that finds it occupied falls back to
 * the file marker. Format: 32-byte header, then the unchanged KFM2 body.
 * state 1 = active. A record is valid only if magic, version, bounds and the
 * checksum (header with checksum zeroed, chained into the body) all match;
 * anything else — zero-filled, cleared, torn by a crash mid-pwrite — reads as
 * "no marker", which is correct because nothing after M starts until the
 * publish fdatasync has returned. Clear = zero the header + fdatasync. */
enum { KMSL_MAGIC = 0x4C534D4B, KMSL_VERSION = 1,
       KMSL_INIT_SIZE = 4096, KMSL_MAX_SIZE = 1 << 20 };
#define KMSL_NONCE UINT64_MAX     /* MarkerRef nonce of a slot marker */

typedef struct __attribute__((packed)) {
    uint32_t magic;
    uint8_t  version;
    uint8_t  state;               /* 0 empty / cleared, 1 active */
    uint16_t reserved;
    uint32_t batch_id;
    uint32_t body_len;
    uint64_t generation;          /* now_us at publish; diagnostic only */
    uint32_t checksum;
    uint32_t pad;
} MarkerSlotHdr;

_Static_assert(sizeof(MarkerSlotHdr) == 32, "marker slot header is 32 bytes");

static int marker_path_is_slot(const char *path) {
    size_t n = path ? strlen(path) : 0;
    return n > 3 && strcmp(path + n - 3, ".mk") == 0;
}

static uint32_t marker_slot_checksum(const MarkerSlotHdr *h,
                                     const uint8_t *body, size_t len) {
    MarkerSlotHdr c = *h;
    c.checksum = 0;
    return XXH32(body, len, XXH32(&c, sizeof(c), 0));
}

/* 0: valid ACTIVE marker (body malloc'd in *out_body, header in *out_hdr);
   1: no marker (absent, empty, cleared, torn or invalid — inert);
  -1: I/O error reading an existing slot. */
static int marker_slot_read_valid(const char *path, MarkerSlotHdr *out_hdr,
                                  uint8_t **out_body) {
    if (out_body) *out_body = NULL;
    int fd = open_shed(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd < 0) return errno == ENOENT ? 1 : -1;
    struct stat st;
    MarkerSlotHdr h;
    uint8_t *body = NULL;
    int rc = 1;
    if (fstat(fd, &st) != 0) { rc = -1; goto out; }
    if (!S_ISREG(st.st_mode) || st.st_size < (off_t)sizeof(h)) goto out;
    ssize_t n;
    do { n = pread(fd, &h, sizeof(h), 0); } while (n < 0 && errno == EINTR);
    if (n != (ssize_t)sizeof(h)) { rc = n < 0 ? -1 : 1; goto out; }
    if (h.magic != KMSL_MAGIC || h.version != KMSL_VERSION || h.state != 1)
        goto out;
    if (h.body_len == 0 || h.body_len > KMSL_MAX_SIZE - sizeof(h) ||
        (uint64_t)sizeof(h) + h.body_len > (uint64_t)st.st_size)
        goto out;
    body = malloc(h.body_len);
    if (!body) { rc = -1; goto out; }
    size_t got = 0;
    while (got < h.body_len) {
        ssize_t r = pread(fd, body + got, h.body_len - got,
                          (off_t)sizeof(h) + (off_t)got);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) { rc = r < 0 ? -1 : 1; goto out; }
        got += (size_t)r;
    }
    if (h.checksum != marker_slot_checksum(&h, body, h.body_len)) goto out;
    if (out_hdr) *out_hdr = h;
    if (out_body) { *out_body = body; body = NULL; }
    rc = 0;
out:
    free(body);
    close(fd);
    return rc;
}

static int marker_slot_path(const char *kf_dir, int kf_shard,
                            char out[PATH_MAX]) {
    int n = snprintf(out, PATH_MAX, "%s/%03x.mk", kf_dir, (unsigned)kf_shard);
    if (n < 0 || n >= PATH_MAX) { errno = ENAMETOOLONG; return -1; }
    return 0;
}

static int marker_slot_zero_fill(int fd, off_t from, off_t to) {
    static const uint8_t zeros[65536];
    while (from < to) {
        size_t chunk = (size_t)(to - from) < sizeof(zeros)
                     ? (size_t)(to - from) : sizeof(zeros);
        ssize_t w = pwrite(fd, zeros, chunk, from);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) return -1;
        from += w;
    }
    return 0;
}

/* Publish `body` as the shard's active intent.
     0  durable (header + body fdatasync'd)
     1  written but the fdatasync failed: the record MAY be durable, so the
        caller must treat the marker as published with durability unconfirmed
    -1  the write itself failed (record torn or absent; best-effort cleared)
     2  slot not applicable (busy, too large, cannot be created or grown):
        nothing was written; the caller publishes a marker file instead */
#ifdef TEST_BUILD
/* Fail the fdatasync of the Nth marker_slot_publish (1-based, counted from
   arming) after its record is written: the publish reports "written, durability
   unconfirmed" (1). 0 disarms. */
static _Atomic int g_marker_slot_test_fail_sync;
void marker_slot_test_fail_sync_ordinal(int n) {
    atomic_store(&g_marker_slot_test_fail_sync, n > 0 ? n : 0);
}
#endif
static int marker_slot_publish(const char *kf_dir, int kf_shard,
                               uint32_t batch_id, const void *body,
                               size_t len, char out_path[PATH_MAX]) {
    char path[PATH_MAX];
    /* Diagnostic override: SHARD_DB_NO_MARKER_SLOT=1 publishes marker files
       exactly as before (also used by the cases that inspect marker files). */
    { const char *no = getenv("SHARD_DB_NO_MARKER_SLOT"); if (no && *no == '1') return 2; }
    if (len == 0 || sizeof(MarkerSlotHdr) + len > KMSL_MAX_SIZE) return 2;
    if (marker_slot_path(kf_dir, kf_shard, path) != 0) return 2;
    size_t need = sizeof(MarkerSlotHdr) + len;
    int fd = open_shed(path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0 && errno == ENOENT) {
        fd = open_shed(path, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0644);
        if (fd >= 0) {
            /* Safe against a concurrent publisher only because every publish
               on a shard runs under that shard's writer gate/kf handle. */
            /* First use: zero-fill so later publishes never allocate blocks,
               and make the directory entry durable before any marker can
               depend on this file. A crash mid-create leaves a short or
               zero file, which reads as "no marker" and is grown below. */
            if (fsync_dir(kf_dir) != 0 ||
                marker_slot_zero_fill(fd, 0, KMSL_INIT_SIZE) != 0 ||
                shard_fsync(fd) != 0) {
                close(fd);
                unlink(path);
                return 2;
            }
        } else if (errno == EEXIST) {
            fd = open_shed(path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        }
    }
    if (fd < 0) return 2;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) { close(fd); return 2; }
    if ((size_t)st.st_size < need || st.st_size < KMSL_INIT_SIZE) {
        size_t sz = KMSL_INIT_SIZE;
        while (sz < need) sz <<= 1;
        /* A file below the initial size was left by a crash mid-create: its
           directory entry may never have been synced. The entry is synced
           before the file is ever sized to KMSL_INIT_SIZE, so a full-size
           file is already durable. */
        if (st.st_size < KMSL_INIT_SIZE && fsync_dir(kf_dir) != 0) {
            close(fd); return 2;
        }
        if (marker_slot_zero_fill(fd, st.st_size, (off_t)sz) != 0 ||
            shard_fdatasync(fd) != 0) { close(fd); return 2; }
    }
    /* Occupied by a still-valid intent (another window of this request or
       an unreplayed one): use a marker file for this window. */
    MarkerSlotHdr cur;
    uint8_t *cur_body = NULL;
    int vr = marker_slot_read_valid(path, &cur, &cur_body);
    free(cur_body);
    if (vr != 1) { close(fd); return 2; }

    uint8_t *rec = malloc(need);
    if (!rec) { close(fd); return 2; }
    MarkerSlotHdr h = {
        .magic = KMSL_MAGIC, .version = KMSL_VERSION, .state = 1,
        .batch_id = batch_id, .body_len = (uint32_t)len,
        .generation = now_us(),
    };
    h.checksum = marker_slot_checksum(&h, body, len);
    memcpy(rec, &h, sizeof(h));
    memcpy(rec + sizeof(h), body, len);
    size_t done = 0;
    int wrc = 0;
    while (done < need) {
        ssize_t w = pwrite(fd, rec + done, need - done, (off_t)done);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) { wrc = -1; break; }
        done += (size_t)w;
    }
    free(rec);
    if (wrc != 0) {
        int saved = errno ? errno : EIO;
        MarkerSlotHdr z;
        memset(&z, 0, sizeof(z));
        if (pwrite(fd, &z, sizeof(z), 0) < 0) { /* torn record fails its checksum */ }
        close(fd);
        errno = saved;
        return -1;
    }
    snprintf(out_path, PATH_MAX, "%s", path);   /* valid for 0 and 1 */
#ifdef TEST_BUILD
    {
        int left = atomic_load(&g_marker_slot_test_fail_sync);
        if (left > 0) {
            atomic_store(&g_marker_slot_test_fail_sync, left - 1);
            if (left == 1) { close(fd); errno = EIO; return 1; }
        }
    }
#endif
    if (shard_fdatasync(fd) != 0) {
        int saved = errno ? errno : EIO;
        close(fd);
        errno = saved;
        return 1;
    }
    close(fd);
    return 0;
}

/* Retire the active intent: zero the header (state 0, bad magic) and make
   that durable. Idempotent; a missing slot file is already clear. */
static int marker_slot_clear(const char *path) {
    int fd = open_shed(path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return errno == ENOENT ? 0 : -1;
    MarkerSlotHdr z;
    memset(&z, 0, sizeof(z));
    ssize_t w;
    do { w = pwrite(fd, &z, sizeof(z), 0); } while (w < 0 && errno == EINTR);
    int rc = (w == (ssize_t)sizeof(z) && shard_fdatasync(fd) == 0) ? 0 : -1;
    int saved = errno;
    close(fd);
    errno = saved;
    return rc;
}

/* Full parse of a retained KFM2 batch marker for cross-process gate replay
 * (the process that published it died before clearing it, so there is no
 * live BulkMutationTxn/hook context to resume — only this file). Walks the
 * variable-length key/old_value/new_value spans exactly as
 * bulk_publish_window_marker_locked wrote them, verifying each entry's checksum
 * (computed over the entry-with-zeroed-checksum plus its spans) before
 * trusting it. Only the fixed BatchMarkerEntry array is returned — replay
 * itself (kf_marker_replay_entry_locked) re-derives OLD/NEW from the live
 * segment records named by entry->slot, so the spans exist to make the
 * on-disk marker self-checksummed, not as replay's data source.
 * The V2 layout is 16 B header + count × 32 B KfMarkerSlot, validated
 * against the exact file size before any allocation. Returns 0
 * (out_slots/out_count populated, caller frees out_slots), 1 (file
 * absent), -1 (short/corrupt/checksum-mismatched/unsupported version —
 * fail closed). V1 (span-bearing entries) predates this binary and is
 * refused with ENOTSUP per the upgrade policy. */
#ifdef TEST_BUILD
int marker_slot_test_publish(const char *kf_dir, int kf_shard, uint32_t batch_id,
                             const void *body, size_t len, char out_path[PATH_MAX]) {
    return marker_slot_publish(kf_dir, kf_shard, batch_id, body, len, out_path);
}
int marker_slot_test_read(const char *path, uint32_t *batch_id, size_t *body_len) {
    MarkerSlotHdr h;
    uint8_t *b = NULL;
    int rc = marker_slot_read_valid(path, &h, &b);
    free(b);
    if (rc == 0) { if (batch_id) *batch_id = h.batch_id; if (body_len) *body_len = h.body_len; }
    return rc;
}
int marker_slot_test_clear(const char *path) { return marker_slot_clear(path); }
#endif

/* Parse a complete KFM2 marker image held in memory (a marker file's bytes
   or a slot body). Same validation as ever: exact size, version, count
   bound, per-entry XXH32. Returns 0, or -1 (fail closed; errno set). */
static int kfm2_parse_batch_marker(const uint8_t *buf, size_t size,
                                   const char *path,
                                   KfMarkerSlot **out_slots,
                                   size_t *out_count) {
    BatchMarkerHeader hdr;
    KfMarkerSlot *slots = NULL;
    int rc = -1;
    if (size < sizeof(hdr)) { errno = EILSEQ; return -1; }
    memcpy(&hdr, buf, sizeof(hdr));
    if (hdr.magic != KF_BATCH_MARKER_MAGIC) { errno = EILSEQ; return -1; }
    if (hdr.version < KF_BATCH_MARKER_VERSION) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "marker %s: format v%u predates this binary (v%u); "
                  "all writes must be durable before upgrading",
                  path, (unsigned)hdr.version,
                  (unsigned)KF_BATCH_MARKER_VERSION);
        errno = ENOTSUP;
        return -1;
    }
    if (hdr.version != KF_BATCH_MARKER_VERSION || hdr.reserved != 0 ||
        hdr.count == 0 || hdr.count > 16384) {
        errno = EILSEQ;
        return -1;
    }
    uint64_t expect = (uint64_t)sizeof(hdr) +
                      (uint64_t)hdr.count * sizeof(*slots);
    if (expect > (uint64_t)INT64_MAX || (uint64_t)size != expect) {
        errno = EILSEQ;
        return -1;
    }
    slots = calloc((size_t)hdr.count, sizeof(*slots));
    if (!slots) return -1;
    memcpy(slots, buf + sizeof(hdr), (size_t)hdr.count * sizeof(*slots));
    for (uint32_t i = 0; i < hdr.count; i++) {
        KfMarkerSlot check;
        memcpy(&check, &slots[i], sizeof(check));
        uint32_t stored = check.checksum;
        check.checksum = 0;
        if (!kf_marker_op_valid(&check) ||
            stored != XXH32(&check,
                            offsetof(KfMarkerSlot, checksum), 0)) {
            errno = EILSEQ;
            goto out;
        }
    }
    *out_slots = slots;
    *out_count = (size_t)hdr.count;
    slots = NULL;
    rc = 0;
out:
    free(slots);
    return rc;
}

static int kfm2_read_batch_marker(const char *path,
                                  KfMarkerSlot **out_slots,
                                  size_t *out_count) {
    struct stat st;
    uint8_t *buf = NULL;
    int fd = -1, rc = -1;
    if (!path || !out_slots || !out_count) { errno = EINVAL; return -1; }
    *out_slots = NULL;
    *out_count = 0;
    if (marker_path_is_slot(path)) {
        /* Slot marker: validated wrapper, then the same body parser. A slot
           that is empty, cleared or torn is "no marker" (1). */
        MarkerSlotHdr h;
        int vr = marker_slot_read_valid(path, &h, &buf);
        if (vr != 0) return vr;
        rc = kfm2_parse_batch_marker(buf, h.body_len, path, out_slots,
                                     out_count);
        free(buf);
        return rc;
    }
    fd = open_shed(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return errno == ENOENT ? 1 : -1;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
        st.st_size < (off_t)sizeof(BatchMarkerHeader))
        goto out;
    /* A valid marker is 16 B + at most 16384 x 32 B; anything larger is
       rejected by the parser's exact-size check without reading it all. */
    if ((uint64_t)st.st_size > (uint64_t)sizeof(BatchMarkerHeader) +
                               (uint64_t)16384 * sizeof(KfMarkerSlot)) {
        errno = EILSEQ;
        goto out;
    }
    buf = malloc((size_t)st.st_size);
    if (!buf) goto out;
    size_t got = 0;
    while (got < (size_t)st.st_size) {
        ssize_t nr = pread(fd, buf + got, (size_t)st.st_size - got, (off_t)got);
        if (nr < 0 && errno == EINTR) continue;
        if (nr <= 0) { errno = EILSEQ; goto out; }
        got += (size_t)nr;
    }
    rc = kfm2_parse_batch_marker(buf, (size_t)st.st_size, path, out_slots,
                                 out_count);
out:
    free(buf);
    if (fd >= 0) close(fd);
    return rc;
}

/* Test-only accessor: read the entry count and each entry's
 * (checksum-validated) KfMarkerSlot from a marker at an exact path.
 * slots_out must have room for at least max_slots entries; entries beyond
 * max_slots are still counted in *out_count but not copied. Returns 0
 * (found and validated), 1 (file absent), -1 (I/O, parse, or checksum
 * error). The exact-path contract mirrors MarkerRef identity: no test
 * reconstructs a <shard>_<batch> filename. */
int kf_batch_marker_read_path_for_test(const char *path,
                                       KfMarkerSlot *slots_out,
                                       size_t max_slots,
                                       size_t *out_count) {
    if (!path || !out_count) { errno = EINVAL; return -1; }
    KfMarkerSlot *slots = NULL;
    size_t count = 0;
    int rc = kfm2_read_batch_marker(path, &slots, &count);
    if (rc != 0) return rc;
    if (out_count) *out_count = count;
    size_t copy = count < max_slots ? count : max_slots;
    if (copy && !slots_out) { free(slots); errno = EINVAL; return -1; }
    for (size_t i = 0; i < copy; i++) slots_out[i] = slots[i];
    free(slots);
    return 0;
}

/* Test-only accessor: corrupt the first slot's kf_slot in a durable
 * KFM2 v2 marker at an exact path, recomputing that slot's checksum so
 * the file still validates as well-formed KFM2 (magic, version, header,
 * per-slot checksum) with only kf_slot semantically out of range —
 * regression coverage for the kf_slot bounds check in
 * kf_marker_replay_upsert_entry_locked. Returns 0 (patched, *out_has_old
 * set), 1 (file absent), -1 (I/O or parse error). */
int kf_batch_marker_corrupt_first_kf_slot_for_test(
        const char *path, uint32_t bad_kf_slot, int *out_has_old) {
    KfMarkerSlot *slots = NULL;
    size_t count = 0;
    if (!path) { errno = EINVAL; return -1; }
    if (kfm2_read_batch_marker(path, &slots, &count) != 0) return -1;
    if (count == 0) { free(slots); errno = EILSEQ; return -1; }
    KfMarkerSlot slot = slots[0];
    free(slots);
    if (out_has_old) *out_has_old = slot.has_old;
    slot.kf_slot = bad_kf_slot;
    slot.checksum = 0;
    slot.checksum = XXH32(&slot, offsetof(KfMarkerSlot, checksum), 0);
    int fd = open_shed(path, O_WRONLY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return -1;
    ssize_t nw;
    do { nw = pwrite(fd, &slot, sizeof(slot),
                     (off_t)sizeof(BatchMarkerHeader)); }
    while (nw < 0 && errno == EINTR);
    int rc = nw == (ssize_t)sizeof(slot) && shard_fsync(fd) == 0 ? 0 : -1;
    int saved = errno;
    close(fd);
    if (rc != 0) errno = saved ? saved : EIO;
    return rc;
}

/* Accumulate time spent in marker and targeted kf durability barriers. */
static void commit_sync_us_record(uint64_t t0) {
    if (g_db) __atomic_add_fetch(&g_commit_sync_us_total, now_us() - t0, __ATOMIC_RELAXED);
}

/* Accumulate time into one named durability-phase counter (see
   shard_db_internal.h). counter is one of the g_commit_*_us_total lvalues. */
static void commit_phase_us_record(uint64_t *counter, uint64_t t0) {
    if (g_db) __atomic_add_fetch(counter, now_us() - t0, __ATOMIC_RELAXED);
}

/* Sync one page-aligned range spanning the given kf slots while h's writer
   lock remains held. header_changed extends the range through the 24-byte
   shard header. h must be a writer-acquired handle with non-NULL hdr/map. */
#ifdef TEST_BUILD
/* Test seam: fail the (retry of the) post-resplit directory fsync. */
static int kf_dirsync_fault(void) {
    if (atomic_load(&g_shard_test_bmfix_fault_mode) != SHARD_TEST_BMFIX_KF_DIRSYNC) return 0;
    int c = atomic_load(&g_shard_test_bmfix_fault_count);
    while (c > 0)
        if (atomic_compare_exchange_weak(&g_shard_test_bmfix_fault_count, &c, c - 1)) return 1;
    return 0;
}
#else
#define kf_dirsync_fault() 0
#endif

/* Keyfile renames whose directory fsync failed (AUD-KF-DIRSYNC). Kept outside
   the cache entry so no drop, reopen or invalidation forgets them. */
#define KF_DIRSYNC_PENDING_CAP 64
typedef struct { char path[PATH_MAX]; uint64_t gen; int used; } KfDirsyncPending;
static KfDirsyncPending g_kf_dirsync_pending[KF_DIRSYNC_PENDING_CAP];
static pthread_mutex_t g_kf_dirsync_lock = PTHREAD_MUTEX_INITIALIZER;
static _Atomic int g_kf_dirsync_npending;
static _Atomic int g_kf_dirsync_overflow;   /* sticky: every kf sync also syncs its dir */
static uint64_t g_kf_dirsync_gen;           /* under g_kf_dirsync_lock */

static void kf_dirsync_pending_add(const char *kf_path) {
    pthread_mutex_lock(&g_kf_dirsync_lock);
    int free_i = -1;
    for (int i = 0; i < KF_DIRSYNC_PENDING_CAP; i++) {
        KfDirsyncPending *p = &g_kf_dirsync_pending[i];
        if (p->used && strcmp(p->path, kf_path) == 0) {
            p->gen = ++g_kf_dirsync_gen;
            pthread_mutex_unlock(&g_kf_dirsync_lock);
            return;
        }
        if (!p->used && free_i < 0) free_i = i;
    }
    if (free_i >= 0) {
        KfDirsyncPending *p = &g_kf_dirsync_pending[free_i];
        snprintf(p->path, sizeof(p->path), "%s", kf_path);
        p->gen = ++g_kf_dirsync_gen;
        p->used = 1;
        atomic_fetch_add(&g_kf_dirsync_npending, 1);
    } else if (!atomic_exchange(&g_kf_dirsync_overflow, 1)) {
        LOG_ERROR(LOG_SUB_SLOTCASK, "KF_DIRSYNC_PENDING_FULL: every keyfile sync now also "
                  "syncs its directory until restart");
    }
    pthread_mutex_unlock(&g_kf_dirsync_lock);
}

/* 0 = nothing pending for kf_path, or the retried directory fsync succeeded;
   -1 = still not known durable (errno set): the caller must not acknowledge. */
static int kf_dirsync_pending_settle(const char *kf_path) {
    int overflow = atomic_load(&g_kf_dirsync_overflow);
    if (atomic_load(&g_kf_dirsync_npending) == 0 && !overflow) return 0;
    int idx = -1; uint64_t gen = 0;
    pthread_mutex_lock(&g_kf_dirsync_lock);
    for (int i = 0; i < KF_DIRSYNC_PENDING_CAP; i++)
        if (g_kf_dirsync_pending[i].used && strcmp(g_kf_dirsync_pending[i].path, kf_path) == 0) {
            idx = i; gen = g_kf_dirsync_pending[i].gen; break;
        }
    pthread_mutex_unlock(&g_kf_dirsync_lock);
    if (idx < 0 && !overflow) return 0;
    char dir[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s", kf_path);
    char *sl = strrchr(dir, '/');
    if (!sl) { errno = EINVAL; return -1; }
    *sl = '\0';
    if (fsync_dir(dir) != 0) { if (!errno) errno = EIO; return -1; }
    if (kf_dirsync_fault()) { errno = EIO; return -1; }
    if (idx >= 0) {
        pthread_mutex_lock(&g_kf_dirsync_lock);
        KfDirsyncPending *p = &g_kf_dirsync_pending[idx];
        if (p->used && p->gen == gen && strcmp(p->path, kf_path) == 0) {
            p->used = 0;
            p->path[0] = '\0';
            atomic_fetch_sub(&g_kf_dirsync_npending, 1);
        }
        pthread_mutex_unlock(&g_kf_dirsync_lock);
    }
    return 0;
}

#ifdef TEST_BUILD
void slotcask_test_kf_dirsync_reset(void) {
    pthread_mutex_lock(&g_kf_dirsync_lock);
    memset(g_kf_dirsync_pending, 0, sizeof(g_kf_dirsync_pending));
    g_kf_dirsync_gen = 0;
    atomic_store(&g_kf_dirsync_npending, 0);
    atomic_store(&g_kf_dirsync_overflow, 0);
    pthread_mutex_unlock(&g_kf_dirsync_lock);
}
#endif

#ifdef TEST_BUILD
static _Atomic uint64_t g_kf_slot_sync_bytes;
#define KF_SYNC_BYTES_NOTE(n) atomic_fetch_add(&g_kf_slot_sync_bytes, (uint64_t)(n))
void slotcask_test_kf_sync_bytes_reset(void) { atomic_store(&g_kf_slot_sync_bytes, 0); }
uint64_t slotcask_test_kf_sync_bytes(void) { return atomic_load(&g_kf_slot_sync_bytes); }
#else
#define KF_SYNC_BYTES_NOTE(n) ((void)(n))
#endif

/* First pwrite failure of the current thread's K stores (see kf_pwrite_at);
   consumed by the next kf sync. */
static __thread int tls_kf_pwrite_err;

/* Bumped on every failed kf pwrite of this thread. A commit function
   snapshots it at entry and, if it moved, recounts the shard header
   (kf_recount_if_pwrite_failed): a failed pwrite can leave a slot written
   and its counter unbooked, and the idempotent re-run books nothing. */
static __thread unsigned tls_kf_pwrite_fail_seq;

/* Consume and return the parked pwrite errno (0 = none). Every path that
   makes kf stores durable WITHOUT going through kfcache_sync_slots_locked
   (compaction, sync-all) must call this and fail on a non-zero result. */
static int kf_pwrite_take_err(void) {
    int e = tls_kf_pwrite_err;
    tls_kf_pwrite_err = 0;
    return e;
}

#ifdef TEST_BUILD
static __thread int tls_test_kf_pwrite_fail;
static __thread int tls_test_kf_pwrite_countdown;
static __thread int tls_test_kf_pwrite_sticky;
static _Atomic long g_test_kf_pwrites;
long slotcask_test_kf_pwrites(void) { return atomic_load(&g_test_kf_pwrites); }
/* Every kf pwrite of this thread fails until cleared with 0. */
void slotcask_test_kf_pwrite_fail_sticky(int err) { tls_test_kf_pwrite_sticky = err; }
/* The same for every thread, armed through the test control channel. */
static _Atomic int g_test_kf_pwrite_fail_all;
void slotcask_test_kf_pwrite_fail_all(int err) { atomic_store(&g_test_kf_pwrite_fail_all, err); }
/* Durable segment flag writes (only recovery uses them). */
static _Atomic int g_test_seg_flag_durable;
int slotcask_test_seg_flag_durable_count(void) {
    return atomic_load(&g_test_seg_flag_durable);
}
static int g_test_kf_pwrite_surfaced;
static __thread int tls_test_recount_runs;
static __thread int tls_test_recount_writes;
/* Fail the n-th (1-based) kf_pwrite_at call of this thread from now. */
void slotcask_test_kf_pwrite_fail_nth(int n, int err) {
    tls_test_kf_pwrite_fail = err;
    tls_test_kf_pwrite_countdown = n;
}
void slotcask_test_kf_pwrite_fail_next(int err) { slotcask_test_kf_pwrite_fail_nth(1, err); }
int slotcask_test_kf_recount_runs(void) { return tls_test_recount_runs; }
int slotcask_test_kf_recount_writes(void) { return tls_test_recount_writes; }
int slotcask_test_kf_pwrite_parked(void) { return tls_kf_pwrite_err; }
int slotcask_test_kf_pwrite_surfaced(void) {
    return __atomic_load_n(&g_test_kf_pwrite_surfaced, __ATOMIC_RELAXED);
}
#endif

static int kfcache_sync_ranges_locked(SlotcaskKfHandle *h,
                              const size_t *slots, size_t nslots,
                              int header_changed);

static int kfcache_sync_slots_locked_impl(SlotcaskKfHandle *h,
                              const size_t *slots, size_t nslots,
                              int header_changed) {
    /* A parked pwrite failure is reported even when the arguments below are
       rejected, so it can never outlive this sync and fail an unrelated one. */
    int pw_err = kf_pwrite_take_err();
    if (pw_err) {                       /* a window store pwrite failed */
#ifdef TEST_BUILD
        __atomic_add_fetch(&g_test_kf_pwrite_surfaced, 1, __ATOMIC_RELAXED);
#endif
        errno = pw_err;
        return -1;
    }
    return kfcache_sync_ranges_locked(h, slots, nslots, header_changed);
}

/* The system calls of kfcache_sync_ranges_locked. */
static int kf_sync_pages_locked(SlotcaskKfHandle *h, size_t page,
                                size_t aligned_lo, size_t aligned_hi,
                                int hdr_separate);

static int kfcache_sync_ranges_locked(SlotcaskKfHandle *h,
                              const size_t *slots, size_t nslots,
                              int header_changed) {
    if (!h || !h->writer || !h->hdr || (!slots && nslots)) {
        errno = EINVAL;
        return -1;
    }
    size_t lo = SIZE_MAX, hi = 0;
    for (size_t i = 0; i < nslots; i++) {
        if (slots[i] >= h->capacity) { errno = EINVAL; return -1; }
        if (slots[i] < lo) lo = slots[i];
        if (slots[i] > hi) hi = slots[i];
    }
    if (h->slot >= 0 && kf_dirsync_pending_settle(g_kfcache[h->slot].path) != 0)
        return -1;
    if (nslots == 0 && !header_changed) return 0;

    /* The 24-byte header lives on page 0. With header_changed, sync page 0 plus
       the touched-slot range [lo, hi] rather than [0, hi]: callers pass every
       kf slot they wrote in slots[] (invariant: every header_changed=1 caller
       lists each slot it modified), so the pages
       between are untouched by this commit. */
    size_t range_lo = SLOTCASK_KF_HDR_SIZE + lo * sizeof(SlotcaskKfEntry);
    size_t range_hi_excl = nslots
        ? SLOTCASK_KF_HDR_SIZE + (hi + 1) * sizeof(SlotcaskKfEntry)
        : SLOTCASK_KF_HDR_SIZE;
    if (!nslots) range_lo = 0;

    /* Resolve page size per call: request K flushes run concurrently across
       shards, so a lazily-written function-static cache would be a data race. */
    long ps = sysconf(_SC_PAGESIZE);
    if (ps <= 0) return -1;
    size_t page = (size_t)ps;
    size_t aligned_lo = (range_lo / page) * page;
    size_t aligned_hi = ((range_hi_excl + page - 1) / page) * page;
    if (aligned_hi > h->map_size) aligned_hi = h->map_size;
    if (header_changed && aligned_lo <= page) aligned_lo = 0;   /* header page adjoins/overlaps: one call */
    int hdr_separate = header_changed && aligned_lo > 0;
    if (!hdr_separate && aligned_lo >= aligned_hi) return 0;

    KfCacheEntry *e = h->slot >= 0 ? &g_kfcache[h->slot] : NULL;
    if (e && kf_sync_begin(e) != 0) return -1;
    int rc = kf_sync_pages_locked(h, page, aligned_lo, aligned_hi,
                                  hdr_separate);
    if (e) kf_sync_end(e, rc);
    return rc;
}

static int kf_sync_pages_locked(SlotcaskKfHandle *h, size_t page,
                                size_t aligned_lo, size_t aligned_hi,
                                int hdr_separate) {
#ifdef __linux__
    /* One fdatasync covers every dirty page of the keyfile, the header page
       and the slot range alike (see durability_sync_mapped_range): the
       header + slot pair costs one journal commit instead of two. The file
       never changes size here, so the data-sync's metadata is enough. */
    if (h->fd >= 0 && (hdr_separate || aligned_lo < aligned_hi)) {
        if (durability_sync_mapped_range(h->hdr, 0, h->map_size, h->fd) != 0)
            return -1;
        /* Accounting keeps the logical ranges the sync covered (header page,
           touched-slot pages), not the whole-file flush that realises them. */
        if (hdr_separate)
            KF_SYNC_BYTES_NOTE(page < h->map_size ? page : h->map_size);
        if (aligned_lo < aligned_hi)
            KF_SYNC_BYTES_NOTE(aligned_hi - aligned_lo);
        return 0;
    }
#endif
    /* Non-Linux: msync only queues the pages; the F_FULLFSYNC-aware
       shard_fdatasync is what reaches the drive's media on macOS. */
    if (hdr_separate) {
        size_t hdr_hi = page < h->map_size ? page : h->map_size;
        if (msync((uint8_t *)h->hdr, hdr_hi, MS_SYNC) != 0) return -1;
        KF_SYNC_BYTES_NOTE(hdr_hi);
    }
    if (aligned_lo < aligned_hi) {
        if (msync((uint8_t *)h->hdr + aligned_lo,
                  aligned_hi - aligned_lo, MS_SYNC) != 0) return -1;
        KF_SYNC_BYTES_NOTE(aligned_hi - aligned_lo);
    }
    if (h->fd >= 0 && shard_fdatasync(h->fd) != 0) return -1;
    return 0;
}

int kfcache_sync_slots_locked(SlotcaskKfHandle *h,
                              const size_t *slots, size_t nslots,
                              int header_changed) {
    uint64_t t0 = now_us();
    int rc = kfcache_sync_slots_locked_impl(h, slots, nslots, header_changed);
    commit_sync_us_record(t0);
    return rc;
}

/* data_dir is always eff_root/object (tenant dir + object name — see
   AGENTS.md storage model), so both can be recovered by splitting on the
   final path separator rather than threading extra fields through
   SlotcaskDb. Object names are validated via valid_filename() and never
   contain '/', so this split is unambiguous. */
static void split_data_dir(const char *data_dir, char *eff_root, size_t eff_root_len,
                            char *object, size_t object_len) {
    const char *slash = strrchr(data_dir, '/');
    if (!slash) {
        if (eff_root_len) eff_root[0] = '\0';
        snprintf(object, object_len, "%s", data_dir);
        return;
    }
    size_t root_len = (size_t)(slash - data_dir);
    if (root_len >= eff_root_len) root_len = eff_root_len - 1;
    memcpy(eff_root, data_dir, root_len);
    eff_root[root_len] = '\0';
    snprintf(object, object_len, "%s", slash + 1);
}

/* Fast-path kfcache acquire for read-only callers that hold a SlotRef.
 *
 * Warm hit (common case, no lock):
 *   1. Load ref->slot — skip if -1 (not yet populated).
 *   2. Atomic-load e->gen and compare with ref->gen.
 *   3. If equal: take per-slot rdlock, verify identity (path match + used),
 *      fill handle, return 0. Total cost: 1 atomic load + 1 rdlock.
 *
 * Cold/evicted (uncommon):
 *   Fall through to kfcache_acquire (existing slow path). On success,
 *   update ref->slot and ref->gen so the next call is a warm hit.
 *
 * writer must be 0 — this function is for read-only callers only.
 * db and kf_shard_id are accepted but only used to update ref on the
 * slow path (so the caller's stored ref stays current after a miss).
 */
static int kfcache_acquire_direct_ex(SlotcaskKfHandle *h, SlotRef *ref,
                                     const char *path, size_t slots_capacity,
                                     void *db, int kf_shard_id, int nonblocking) {
    (void)db;          /* used only to make the signature future-proof */
    (void)kf_shard_id; /* same */

    /* Warm path touches g_kfcache = g_db->kfcache: a raw thread with an
       unbound TLS g_db must bind here, or it indexes a garbage table
       (the slow path below already binds; objlock.c:41 precedent). */
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }

    if (ref && ref->slot >= 0) {
        int s = ref->slot;
        KfCacheEntry *e = &g_kfcache[s];
        uint64_t cur_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
        if (cur_gen == ref->gen) {
            /* Gen matches — slot should still hold our entry.
               Take rdlock and verify identity before returning. */
            if (nonblocking) {
                if (pthread_rwlock_tryrdlock(&e->rwlock) != 0) {
                    errno = EBUSY;
                    return -1;
                }
            } else {
                lockrule_check(LR_KF, path);
                pthread_rwlock_rdlock(&e->rwlock);
            }
            if (atomic_load_explicit(&e->used, memory_order_acquire) &&
                strcmp(e->path, path) == 0) {
                /* Warm hit confirmed. */
                h->slot = s;
                h->writer = 0;
                kf_handle_from_entry(h, e);
                lockrule_add(LR_KF, path);
                return 0;
            }
            /* Identity check failed (concurrent eviction between gen-check
               and rdlock). Drop lock and fall through to slow path. */
            pthread_rwlock_unlock(&e->rwlock);
        }
    }

    /* Slow path: standard kfcache_acquire, then refresh the SlotRef. */
    int rc = kfcache_acquire_ex(h, path, slots_capacity, 0, nonblocking);
    if (rc == 0 && h->slot >= 0) lockrule_add(LR_KF, path);
    if (rc == 0 && ref && h->slot >= 0) {
        ref->slot = h->slot;
        ref->gen  = atomic_load_explicit(&g_kfcache[h->slot].gen,
                                          memory_order_acquire);
    }
    return rc;
}

int kfcache_acquire_direct(SlotcaskKfHandle *h, SlotRef *ref,
                            const char *path, size_t slots_capacity,
                            void *db, int kf_shard_id) {
    return kfcache_acquire_direct_ex(h, ref, path, slots_capacity,
                                     db, kf_shard_id, 0);
}

/* Non-blocking counterpart. Returns 0 on success, -1 with errno=EBUSY if
   the rdlock would have blocked. See kfcache_try_acquire_rd. */
int kfcache_try_acquire_direct(SlotcaskKfHandle *h, SlotRef *ref,
                                const char *path, size_t slots_capacity,
                                void *db, int kf_shard_id) {
    return kfcache_acquire_direct_ex(h, ref, path, slots_capacity,
                                     db, kf_shard_id, 1);
}

/* ============================================================ segcache */
/* SegCacheEntry moved to shard_db_internal.h; g_segcache* moved to ShardDb struct */

#ifdef TEST_BUILD
static _Atomic int g_segcache_test_identity_mismatches;

void segcache_test_force_identity_mismatches(int count) {
    atomic_store_explicit(&g_segcache_test_identity_mismatches,
                          count > 0 ? count : 0, memory_order_release);
}

int segcache_test_identity_mismatches_remaining(void) {
    return atomic_load_explicit(&g_segcache_test_identity_mismatches,
                                memory_order_acquire);
}

static int segcache_test_consume_identity_mismatch(void) {
    int remaining = atomic_load_explicit(&g_segcache_test_identity_mismatches,
                                         memory_order_acquire);
    while (remaining > 0) {
        if (atomic_compare_exchange_weak_explicit(
                &g_segcache_test_identity_mismatches, &remaining,
                remaining - 1, memory_order_acq_rel, memory_order_acquire)) {
            return 1;
        }
    }
    return 0;
}
#else
static int segcache_test_consume_identity_mismatch(void) { return 0; }
#endif

#ifdef TEST_BUILD
/* One-shot TEST_BUILD pause hook: the invocation atomically takes and
   clears the stored function/context pair before calling it, so at most
   one call site per install fires (mirrors btree_test_set_after_extract_hook,
   plus the consume semantics of segcache_test_consume_identity_mismatch). */
static pthread_mutex_t g_after_old_lock = PTHREAD_MUTEX_INITIALIZER;
static slotcask_test_after_old_fn g_after_old_fn = NULL;
static void *g_after_old_ctx = NULL;

void slotcask_test_set_after_old_hook(slotcask_test_after_old_fn fn, void *ctx) {
    pthread_mutex_lock(&g_after_old_lock);
    g_after_old_fn = fn;
    g_after_old_ctx = ctx;
    pthread_mutex_unlock(&g_after_old_lock);
}

void slotcask_test_after_old(int under_kf_wrlock) {
    slotcask_test_after_old_fn fn;
    void *ctx;
    pthread_mutex_lock(&g_after_old_lock);
    fn = g_after_old_fn;
    ctx = g_after_old_ctx;
    g_after_old_fn = NULL;
    g_after_old_ctx = NULL;
    pthread_mutex_unlock(&g_after_old_lock);
    if (fn) fn(under_kf_wrlock, ctx);
}
#endif

#ifdef TEST_BUILD
static _Atomic size_t g_slotcask_test_seg_max_bytes = 0;

size_t slotcask_seg_max_bytes(void) {
    size_t bytes = atomic_load_explicit(&g_slotcask_test_seg_max_bytes,
                                        memory_order_acquire);
    return bytes ? bytes : SLOTCASK_SEG_MAX_BYTES;
}

void slotcask_test_set_seg_max_bytes(size_t bytes) {
    atomic_store_explicit(&g_slotcask_test_seg_max_bytes, bytes,
                          memory_order_release);
}
#endif

static void segcache_entry_init(void *entry) {
    SegCacheEntry *e = entry;
    rwlock_init_writer_preferring(&e->rwlock);
    e->fd = -1;
}

static void segcache_entry_destroy(void *entry) {
    pthread_rwlock_destroy(&((SegCacheEntry *)entry)->rwlock);
}

int segcache_init(int cap) {
    if (g_segcache) return 0;
    if (cap < 16) cap = 16;
    int n = next_pow2(cap * 2);
    if (slottab_init(&g_segcache_tab, n, sizeof(SegCacheEntry), offsetof(SegCacheEntry, path),
                     segcache_entry_init) != 0)
        return -1;
    g_segcache = (SegCacheEntry *)g_segcache_tab.base;
    g_segcache_slots = n;
    g_segcache_count = 0;
    slottab_register_shed(segcache_shed_one);
    return 0;
}

void segcache_shutdown(void) {
    pthread_mutex_lock(&g_segcache_lock);
    if (g_segcache) {
        for (int i = 0; i < g_segcache_slots; i++) {
            SegCacheEntry *e = &g_segcache[i];
            if (!e->used) continue;
            if (e->map && e->map_size > 0) msync(e->map, e->map_size, MS_SYNC);
            if (e->map) munmap(e->map, e->map_size);
            if (e->fd >= 0) close(e->fd);
            pthread_mutex_destroy(&e->sync_mu);
            pthread_cond_destroy(&e->sync_cv);
        }
        slottab_destroy(&g_segcache_tab, segcache_entry_destroy);
        g_segcache = NULL;
        g_segcache_slots = 0;
        g_segcache_count = 0;
    }
    pthread_mutex_unlock(&g_segcache_lock);
}

/* Every sync through a cached segment entry is bracketed by these, with the
   entry lock held. Syncs of one segment run concurrently under the read lock,
   so each claims sync_in_flight. */
static int seg_sync_injected(SegCacheEntry *e) {
#ifdef TEST_BUILD
    return durability_test_sync_take(DUR_SYNC_SEG, e->path);
#else
    (void)e;
    return 0;
#endif
}

static void seg_sync_mark_failed(SegCacheEntry *e) {
    int err = errno ? errno : EIO;
    atomic_store(&e->sync_failed, 1);
    sync_failed_record(e->path, e->fd, err);
}

static void seg_sync_release(SegCacheEntry *e) {
    pthread_mutex_lock(&e->sync_mu);
    e->sync_in_flight = 0;
    pthread_cond_broadcast(&e->sync_cv);
    pthread_mutex_unlock(&e->sync_mu);
}

static void seg_sync_end(SegCacheEntry *e, int rc) {
    if (rc < 0) {
        int err = errno;
        seg_sync_mark_failed(e);
        errno = err;
    }
    seg_sync_release(e);
}

static int seg_sync_begin(SegCacheEntry *e) {
    pthread_mutex_lock(&e->sync_mu);
    while (e->sync_in_flight)
        pthread_cond_wait(&e->sync_cv, &e->sync_mu);
    if (atomic_load(&e->sync_failed) || sync_failed_fd(e->fd)) {
        pthread_mutex_unlock(&e->sync_mu);
        errno = EIO;
        return -1;
    }
    e->sync_in_flight = 1;
    pthread_mutex_unlock(&e->sync_mu);
    int err = seg_sync_injected(e);
    if (err) {
#ifdef TEST_BUILD
        usleep(200000);   /* hold the claim so a second syncer queues */
#endif
        errno = err;
        seg_sync_end(e, -1);
        return -1;
    }
    return 0;
}

static int segcache_probe(const char *path, int *out_found) {
    return pathidx_probe(&g_segcache_tab.ix, path_hash(path), path, out_found);
}

/* Mirrors kfcache_invalidate_prefix -- drop every cached segment under a
   given path prefix while holding only the matching entry rwlock. */
static int segcache_drop_slot(int slot, CacheDropReason reason, int wait);

static void segcache_invalidate_prefix(const char *prefix) {
    if (!g_segcache || !prefix || !prefix[0]) return;
    size_t pl = strlen(prefix);
    pthread_mutex_lock(&g_segcache_lock);
    for (int i = 0; i < g_segcache_slots; i++) {
        SegCacheEntry *e = &g_segcache[i];
        if (!atomic_load_explicit(&e->used, memory_order_acquire)) continue;
        if (strncmp(e->path, prefix, pl) != 0) continue;
        /* segcache_drop_slot re-verifies identity under the entry wrlock
           and returns with g_segcache_lock held (entry -> table order,
           mirroring kfcache_invalidate_slot_if_prefix). */
        segcache_drop_slot(i, CACHE_DROP_DISCARD, 1);
    }
    pthread_mutex_unlock(&g_segcache_lock);
}

/* Caller holds g_segcache_lock. Returns with it held. See the kf-cache
   equivalent for the entry -> table lock-order invariant. */
static int segcache_drop_slot(int slot, CacheDropReason reason, int wait) {
    SegCacheEntry *e = &g_segcache[slot];
    if (!e->used) return 1;
    uint64_t expected_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
    char expected_path[PATH_MAX];
    snprintf(expected_path, sizeof(expected_path), "%s", e->path);
    /* See kfcache_drop_slot's comment: exclude any thread still holding
       this slot's rwlock from an earlier segcache_acquire() before
       munmapping under it — the caller only holds g_segcache_lock, which
       guards slot-table bookkeeping, not live e->map access. */
    int lock_rc;
    if (wait) {
        pthread_mutex_unlock(&g_segcache_lock);
        lock_rc = pthread_rwlock_wrlock(&e->rwlock);
        pthread_mutex_lock(&g_segcache_lock);
    } else {
        lock_rc = pthread_rwlock_trywrlock(&e->rwlock);
    }
    if (lock_rc != 0) return 0;
    if (!e->used ||
        atomic_load_explicit(&e->gen, memory_order_acquire) != expected_gen ||
        strcmp(e->path, expected_path) != 0) {
        pthread_rwlock_unlock(&e->rwlock);
        return 0;
    }
    if (reason == CACHE_DROP_EVICT && atomic_load(&e->sync_failed)) {
        pthread_rwlock_unlock(&e->rwlock);
        errno = EIO;
        return -1;
    }
    /* The entry stays indexed while the table is unlocked: an opener of this
       file finds it, waits for the entry lock, sees it gone and retries. */
    pthread_mutex_unlock(&g_segcache_lock);
    if (reason == CACHE_DROP_EVICT && e->map && e->map_size > 0 &&
        atomic_load_explicit(&e->dirty, memory_order_acquire)) {
        int rc = seg_sync_begin(e);
        if (rc == 0) {
            rc = durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                                        e->map, e->map_size);
            seg_sync_end(e, rc);
        }
        if (rc < 0) {
            int err = errno;
            pthread_mutex_lock(&g_segcache_lock);
            pthread_rwlock_unlock(&e->rwlock);
            errno = err;
            return -1;
        }
    }
    if (e->map) munmap(e->map, e->map_size);
    if (e->fd >= 0) close(e->fd);
    pthread_mutex_lock(&g_segcache_lock);
    e->map = NULL;
    e->fd = -1;
    e->map_size = 0;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    e->used = 0;
    pathidx_remove(&g_segcache_tab.ix, slot);
    e->path[0] = '\0';
    /* Increment gen under g_segcache_lock (caller always holds it).
       Any SlotRef pointing at this slot will fail its gen check, forcing
       the slow-path re-probe. */
    atomic_fetch_add_explicit(&e->gen, 1, memory_order_release);
    g_segcache_count--;
    pthread_rwlock_unlock(&e->rwlock);
    return 1;
}

/* Open + ftruncate to slotcask_seg_max_bytes() (sparse) + mmap MAP_SHARED. */
/* Shared segment-file creation (create=1 semantics, no mmap): mkdir,
   O_CREAT, the I3 directory fsync whenever the file is empty, then
   ftruncate up to seg_max. Used by seg_open_file and by the pre-extension
   zero-writer, so no path can create a file without the directory fsync
   (a bare open after a failed directory fsync would skip it). Returns the
   descriptor or -1 with errno. */
static int seg_create_open(const char *path) {
    char dir[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s", path);
    char *slash = strrchr(dir, '/');
    if (slash) { *slash = 0; mkdirp_local(dir); }
    int fd = open_shed(path, O_RDWR | O_CREAT, 0644);
    if (fd < 0) return -1;
    /* I3: a freshly created segment file's directory entry must be
       durable before any marker can reference the file. Creation is
       rare (first touch / rotation), so an immediate dir fsync is
       cheap and covers every writer path — single-record, legacy
       bulk, and deferred requests alike. A pre-existing empty file
       is indistinguishable from a new one; the extra fsync is
       harmless. */
    struct stat dst;
    if (fstat(fd, &dst) != 0) {
        int e = errno; close(fd); errno = e;
        return -1;
    }
    if (dst.st_size == 0 && fsync_dir(dir) != 0) {
        int e = errno; close(fd); errno = e;
        return -1;
    }
    size_t seg_max = slotcask_seg_max_bytes();
    if ((size_t)dst.st_size < seg_max && ftruncate(fd, (off_t)seg_max) < 0) {
        int e = errno; close(fd); errno = e;
        return -1;
    }
    return fd;
}

static int seg_open_file(const char *path, int create,
                         int *out_fd, uint8_t **out_map, size_t *out_size,
                         dev_t *out_dev, ino_t *out_ino) {
    if (TEST_OPEN_FAILS(SHARD_FAIL_SEG)) return -1;
    int fd = create ? seg_create_open(path) : open_shed(path, O_RDWR);
    if (fd < 0) return -1;

    size_t seg_max = slotcask_seg_max_bytes();
    struct stat st;
    if (fstat(fd, &st) < 0) { close(fd); return -1; }
    if ((size_t)st.st_size < seg_max) {
        if (!create) { close(fd); return -1; }
        if (ftruncate(fd, (off_t)seg_max) < 0) {
            close(fd); return -1;
        }
    }
    void *m = mmap_shed(NULL, seg_max, PROT_READ | PROT_WRITE,
                   MAP_SHARED, fd, 0);
    if (m == MAP_FAILED) { close(fd); return -1; }
    /* Transparent huge pages hint — segments are 128 MB sparse files
       walked sequentially during scans and randomly during point reads.
       2 MB hugepages (vs 4 KB) cut TLB entries by 500× over the
       working set. Kernel ignores if THP is off; no functional impact. */
    SHARD_MADV_HUGEPAGE(m, seg_max);
    *out_fd = fd;
    *out_map = (uint8_t *)m;
    *out_size = seg_max;
    *out_dev = st.st_dev;
    *out_ino = st.st_ino;
    return 0;
}

static int segcache_in_use(int slot) { return g_segcache[slot].used != 0; }
static uint64_t segcache_last_access(int slot) { return g_segcache[slot].last_access; }
static int segcache_try_evict(int slot) {
    return segcache_drop_slot(slot, CACHE_DROP_EVICT, 0);
}
static int segcache_try_lock(int slot) {
    return pthread_rwlock_trywrlock(&g_segcache[slot].rwlock);
}
static void segcache_yield_table(void) {
    pthread_mutex_unlock(&g_segcache_lock);
    sched_yield();
    pthread_mutex_lock(&g_segcache_lock);
}

static const SlotTabOps g_segcache_ops = { segcache_in_use, segcache_last_access, segcache_try_evict,
    segcache_try_lock, segcache_yield_table };

static int segcache_shed_one(void) {
    if (!g_db || !g_segcache) return 0;
    pthread_mutex_lock(&g_segcache_lock);
    int n = slottab_evict(&g_segcache_tab, &g_segcache_count, 0, 1, &g_segcache_ops);
    pthread_mutex_unlock(&g_segcache_lock);
    return n > 0;
}

static int segcache_acquire_impl(SlotcaskSegHandle *h, const char *path,
                                 int create, int writer) {
    h->slot = -1;
    h->writer = writer;
    h->fd = -1;
    h->map = NULL;
    h->map_size = 0;

    /* See the matching fallback in kfcache_acquire_ex above / objlock.c's
       get_lock: a thread that never bound its own g_db falls back to the
       process's one exposed instance. */
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }

    int lost = 0;   /* retries caused by other threads */
retry_segcache_acquire:
    if (!g_segcache) {
        /* Without a cache there is no lock: read-only private mapping. */
        if (create || writer) {
            errno = ENODEV;
            return -1;
        }
        dev_t dev; ino_t ino;
        if (seg_open_file(path, 0, &h->fd, &h->map, &h->map_size, &dev, &ino) < 0) return -1;
        return 0;
    }

    if (++lost == 1000)
        LOG_WARN(LOG_SUB_SLOTCASK, "segcache acquire of %s: 1000 retries", path);
    int found = 0, slot = -1;
    pthread_mutex_lock(&g_segcache_lock);
    while (1) {
        slot = segcache_probe(path, &found);
        if (!found) break;
        g_segcache[slot].last_access =
            __atomic_add_fetch(&g_segcache_clock, 1, __ATOMIC_RELAXED);
        pthread_rwlock_t *lock = &g_segcache[slot].rwlock;
        pthread_mutex_unlock(&g_segcache_lock);
        lockrule_check(LR_SEG, path);
        if (writer) pthread_rwlock_wrlock(lock);
        else        pthread_rwlock_rdlock(lock);

        /* coverity[atomicity] CID 1693837: `slot` came from the prior
           locked section, but we re-verify identity below
           (e->used && strcmp(e->path, path) == 0). On mismatch we
           drop the rwlock and retry — the verify is the consistency
           barrier the analyzer can't see. */
        SegCacheEntry *e = &g_segcache[slot];
        if (segcache_test_consume_identity_mismatch()) {
            pthread_rwlock_unlock(lock);
            pthread_mutex_lock(&g_segcache_lock);
            continue;
        }
        if (e->used && strcmp(e->path, path) == 0) {
            if (identity_warm_ok(&e->identity_epoch, path, e->file_dev, e->file_ino)) {
                h->slot = slot;
                h->fd = e->fd;
                h->map = e->map;
                h->map_size = e->map_size;
                /* coverity[missing_unlock] intentional: returning with the
                   per-slot rwlock held; caller releases via segcache_release. */
                return 0;
            }
            /* Cached entry no longer matches the file currently at
               `path` — same rebuild-rename staleness class as
               kfcache_acquire. Evict it so the retry below (or the miss
               path) re-opens the real current file. */
            pthread_rwlock_unlock(lock);
            pthread_mutex_lock(&g_segcache_lock);
            if (g_segcache[slot].used && strcmp(g_segcache[slot].path, path) == 0) {
                segcache_drop_slot(slot, CACHE_DROP_DISCARD, 1);
            }
            continue;
        }
        pthread_rwlock_unlock(lock);
        pthread_mutex_lock(&g_segcache_lock);
    }

    pthread_mutex_unlock(&g_segcache_lock);
    int fd; uint8_t *map; size_t sz; dev_t dev; ino_t ino;
    /* C2: the stamp is the epoch loaded BEFORE the open that proves identity. */
    uint64_t install_epoch = atomic_load_explicit(&g_cache_identity_epoch,
                                                  memory_order_acquire);
    if (seg_open_file(path, create, &fd, &map, &sz, &dev, &ino) < 0) return -1;
    identity_test_pre_install();
    pthread_mutex_lock(&g_segcache_lock);

    slot = slottab_admit(&g_segcache_tab, path_hash(path), path,
                         &g_segcache_count, &g_segcache_ops, &found);
    if (found || slot < 0) {
        int err = errno;
        pthread_mutex_unlock(&g_segcache_lock);
        munmap(map, sz);
        close(fd);
        if (slot < 0) { errno = err; return -1; }
        goto retry_segcache_acquire;
    }

    SegCacheEntry *e = &g_segcache[slot];
    strncpy(e->path, path, PATH_MAX - 1);
    e->path[PATH_MAX - 1] = '\0';
    e->fd = fd;
    e->map = map;
    e->map_size = sz;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    pthread_mutex_init(&e->sync_mu, NULL);
    pthread_cond_init(&e->sync_cv, NULL);
    e->sync_in_flight = 0;
    atomic_store_explicit(&e->sync_failed, sync_failed_fd(e->fd),
                          memory_order_relaxed);
    e->used = 1;
    slottab_insert(&g_segcache_tab, path_hash(path), slot);
    g_segcache_slots = g_segcache_tab.used_hi;
    e->last_access = __atomic_add_fetch(&g_segcache_clock, 1, __ATOMIC_RELAXED);
    e->file_dev = dev;
    e->file_ino = ino;
    atomic_store_explicit(&e->identity_epoch, install_epoch, memory_order_release);
    g_segcache_count++;

    pthread_rwlock_t *lock = &e->rwlock;
    pthread_rwlock_unlock(lock);
    pthread_mutex_unlock(&g_segcache_lock);
    lockrule_check(LR_SEG, path);
    if (writer) pthread_rwlock_wrlock(lock);
    else        pthread_rwlock_rdlock(lock);

    /* The entry may have been evicted and refilled for this file meanwhile:
       the handle must be the entry's mapping, not the one opened above. */
    if (segcache_test_consume_identity_mismatch() ||
        !e->used || strcmp(e->path, path) != 0 || e->file_dev != dev ||
        e->file_ino != ino || e->fd != fd || e->map != map ||
        e->map_size != sz) {
        pthread_rwlock_unlock(lock);
        goto retry_segcache_acquire;
    }

    h->slot = slot;
    h->fd = fd;
    h->map = map;
    h->map_size = sz;
    return 0;
}

int segcache_acquire(SlotcaskSegHandle *h, const char *path,
                     int create, int writer) {
    int rc = segcache_acquire_impl(h, path, create, writer);
    if (rc == 0 && h->slot >= 0) lockrule_add(LR_SEG, path);
    return rc;
}

void segcache_release(SlotcaskSegHandle *h) {
    if (h->slot >= 0) {
        lockrule_remove(LR_SEG, g_segcache[h->slot].path);
        pthread_rwlock_unlock(&g_segcache[h->slot].rwlock);
    } else if (h->map) {
        munmap(h->map, h->map_size);
        if (h->fd >= 0) close(h->fd);
    }
    h->slot = -1;
    h->fd = -1;
    h->map = NULL;
    h->map_size = 0;
}

/* Return a pointer to db->seg_slot_refs[stream_id][file_id], growing the
   per-stream array if file_id is past the current capacity.  Returns NULL
   on OOM (caller falls back to slow path).  Guarded by the stream's existing
   pool_lock so concurrent read threads racing on the same stream_id cannot
   race on the realloc. */
static SlotRef *seg_ref_for(SlotcaskDb *db, int stream_id, uint32_t file_id) {
    if (!db->seg_slot_refs || !db->seg_slot_caps) return NULL;
    if (stream_id < 0 || stream_id >= db->num_streams) return NULL;
    pthread_mutex_lock(&db->streams[stream_id].pool_lock);
    int cap = db->seg_slot_caps[stream_id];
    if ((int)file_id >= cap) {
        int new_cap = cap ? cap * 2 : 4;
        while (new_cap <= (int)file_id) new_cap *= 2;
        SlotRef *arr = realloc(db->seg_slot_refs[stream_id],
                                (size_t)new_cap * sizeof(SlotRef));
        if (!arr) {
            pthread_mutex_unlock(&db->streams[stream_id].pool_lock);
            return NULL;
        }
        /* Zero-init the new portion (slot = 0, gen = 0 is NOT "invalid"
           because slot 0 is a valid slot.  We distinguish "not yet populated"
           by initialising slot to -1 in the new entries. */
        for (int i = cap; i < new_cap; i++) arr[i].slot = -1;
        db->seg_slot_refs[stream_id] = arr;
        db->seg_slot_caps[stream_id] = new_cap;
    }
    SlotRef *result = &db->seg_slot_refs[stream_id][file_id];
    pthread_mutex_unlock(&db->streams[stream_id].pool_lock);
    return result;
}

/* For callers that modify or sync bytes through the handle: an uncached
   mapping has no lock and no dirty flag. */
static int segcache_acquire_cached(SlotcaskSegHandle *h, const char *path,
                                   int create, int writer) {
    if (segcache_acquire(h, path, create, writer) != 0) return -1;
    if (h->slot >= 0) return 0;
    segcache_release(h);
    errno = ENODEV;
    return -1;
}

/* Fast-path segcache acquire for read-only callers that hold a SlotRef.
 *
 * Warm hit (common case):
 *   1. Atomic-load e->gen; compare with ref->gen.
 *   2. If equal: take per-slot rdlock, verify identity, fill handle.
 *      No g_segcache_lock touched. Cost: 1 atomic load + 1 rdlock.
 *
 * Cold/evicted: fall through to segcache_acquire(create=0, writer=0),
 * then update *ref.
 *
 * IMPORTANT: ref may be NULL (if the per-stream array is not yet
 * allocated, or if file_id >= seg_slot_caps[stream_id]). In that case
 * we fall straight through to the slow path without crashing.
 */
int segcache_acquire_direct(SlotcaskSegHandle *h, SlotRef *ref,
                             const char *path) {
    /* Warm path touches g_segcache = g_db->segcache: bind an unbound
       TLS g_db here too (same rationale as kfcache_acquire_direct_ex). */
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }
    if (ref && ref->slot >= 0) {
        int s = ref->slot;
        SegCacheEntry *e = &g_segcache[s];
        uint64_t cur_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
        if (cur_gen == ref->gen) {
            lockrule_check(LR_SEG, path);
            pthread_rwlock_rdlock(&e->rwlock);
            if (atomic_load_explicit(&e->used, memory_order_acquire) &&
                strcmp(e->path, path) == 0) {
                /* Warm hit confirmed. */
                h->slot = s;
                h->writer = 0;
                h->fd = e->fd;
                h->map = e->map;
                h->map_size = e->map_size;
                lockrule_add(LR_SEG, path);
                return 0;
            }
            pthread_rwlock_unlock(&e->rwlock);
        }
    }

    /* Slow path. */
    int rc = segcache_acquire(h, path, 0, 0);
    if (rc == 0 && ref && h->slot >= 0) {
        ref->slot = h->slot;
        ref->gen  = atomic_load_explicit(&g_segcache[h->slot].gen,
                                          memory_order_acquire);
    }
    return rc;
}

/* ============================================================ Init / shutdown */

/* Save every dirty keyfile and segment entry. -1 when a save fails or any
   entry carries sync_failed: data may be unsaved, so the caller must not
   record a clean shutdown. */
int slotcask_cache_flush_all(void) {
    int bad = 0;
    pthread_mutex_lock(&g_kfcache_lock);
    for (int i = 0; g_kfcache && i < g_kfcache_slots; i++) {
        KfCacheEntry *e = &g_kfcache[i];
        if (!atomic_load(&e->used)) continue;
        pthread_mutex_unlock(&g_kfcache_lock);
        pthread_rwlock_wrlock(&e->rwlock);
        if (atomic_load(&e->used)) {
            if (atomic_load(&e->sync_failed)) {
                bad = 1;
            } else if (atomic_load(&e->dirty)) {
                int rc = kf_sync_begin(e);
                if (rc == 0) {
                    rc = durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                                                e->base, e->map_size);
                    kf_sync_end(e, rc);
                }
                if (rc < 0) bad = 1;
            }
        }
        pthread_rwlock_unlock(&e->rwlock);
        pthread_mutex_lock(&g_kfcache_lock);
    }
    pthread_mutex_unlock(&g_kfcache_lock);

    pthread_mutex_lock(&g_segcache_lock);
    for (int i = 0; g_segcache && i < g_segcache_slots; i++) {
        SegCacheEntry *e = &g_segcache[i];
        if (!atomic_load(&e->used)) continue;
        pthread_mutex_unlock(&g_segcache_lock);
        pthread_rwlock_wrlock(&e->rwlock);
        if (atomic_load(&e->used)) {
            if (atomic_load(&e->sync_failed)) {
                bad = 1;
            } else if (atomic_load(&e->dirty)) {
                int rc = seg_sync_begin(e);
                if (rc == 0) {
                    rc = durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                                                e->map, e->map_size);
                    seg_sync_end(e, rc);
                }
                if (rc < 0) bad = 1;
            }
        }
        pthread_rwlock_unlock(&e->rwlock);
        pthread_mutex_lock(&g_segcache_lock);
    }
    pthread_mutex_unlock(&g_segcache_lock);
    return bad || sync_failed_any() ? -1 : 0;
}

int slotcask_init(int kfcache_cap, int segcache_cap) {
    int had_kf = g_kfcache != NULL;
    if (kfcache_init(kfcache_cap) != 0) return -1;
    if (segcache_init(segcache_cap) != 0) {
        if (!had_kf) kfcache_shutdown();
        errno = ENOMEM;
        return -1;
    }
    return 0;
}

void slotcask_shutdown(void) {
    /* Close all per-object DBs first — they msync segments through segcache,
       so the caches must still be alive when slotcask_close runs. */
    slotcask_registry_shutdown();
    kfcache_shutdown();
    segcache_shutdown();
}

int slotcask_streams_for_nproc(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    if (n <= 0) return 4;
    if (n <= 8) return (int)n;
    if (n <= 16) return 8;
    return 16;
}

/* Pick kf slots/shard from a tier table keyed on `splits`. Total capacity
   at the 75 % growth trigger is non-decreasing with `splits`; it is equal
   exactly where a tier step halves the slots as the splits double
   (16/32, 256/512, 1024/2048). Auto-resplit handles any tier overshoot.
   See the comment block in slotcask.h for the full table + rationale. */
size_t slotcask_default_slots_for_splits(int splits) {
#ifdef TEST_BUILD
    /* Keep every consumer of the default tier (bitmap sizing included)
       consistent with slotcask_open under the W1 test seam. */
    size_t test_initial = atomic_load(&g_shard_test_kf_initial_slots);
    if (test_initial) return test_initial;
#endif
    if (splits <= 16)   return 512u * 1024;    /* 512K */
    if (splits <= 256)  return 256u * 1024;    /* 256K */
    if (splits <= 1024) return 128u * 1024;    /* 128K */
    return 64u * 1024;                         /* 64K  */
}

/* ============================================================ Keyfile ops
 *
 * All keyfile mutations route through kfcache_acquire(writer=1). The cache
 * entry's rwlock serializes writers per shard; readers go via rdlock + atomic
 * loads. The 24B SlotcaskKfEntry layout keeps the trailing 8B (flag + stream +
 * file_id + offset) 8-byte aligned, so kf_repoint commits via a single
 * __atomic_store_n on that uint64. */

/* Slot-header field accessors — the on-disk slot layout is:
   [0..16) hash  [16..18) klen u16  [18] flag  [19] reserved  [20..24) vlen u32
   [24..24+klen) key bytes  [24+klen..) value bytes.
   These wrappers keep the magic numbers in one place and document intent
   at the read sites. Writes still go through seg_record_emit. */
static inline uint16_t seg_rec_klen(const uint8_t *rec) {
    uint16_t k; memcpy(&k, rec + 16, 2); return k;
}
static inline uint32_t seg_rec_vlen(const uint8_t *rec) {
    uint32_t v; memcpy(&v, rec + 20, 4); return v;
}
/* True iff a record header at `offset` and the key+value bytes its own
   klen/vlen name lie entirely inside a segment mapping of `map_size` bytes.
   Every reader that trusts a kf slot's (stream, file, offset) or a marker's
   address must pass this before touching the record: a damaged slot or a
   truncated/replaced segment would otherwise read past the mapping (SIGSEGV
   or SIGBUS) or copy an attacker/damage-chosen vlen out of it. */
static inline int seg_rec_extent_ok(const uint8_t *map, size_t map_size,
                                    size_t offset) {
    if (offset > map_size || map_size - offset < 24) return 0;
    size_t avail = map_size - offset - 24;
    return (size_t)seg_rec_klen(map + offset) + (size_t)seg_rec_vlen(map + offset) <= avail;
}
/* True iff the slot is live (flag=1) and its 16B hash matches `hash`.
   Common pattern for fast-pruning a probe-walk hit before key-byte verify.
   The flag byte read uses acquire ordering to pair with the writer's
   release-store in seg_record_emit / seg_write_flag — that's what
   makes the rest of the record (hash, key, value) safe to read after
   seeing flag==1. */
static inline int seg_rec_live_with_hash(const uint8_t *rec,
                                          const uint8_t hash[16]) {
    return __atomic_load_n(&rec[18], __ATOMIC_ACQUIRE) == 1 &&
           memcmp(rec, hash, 16) == 0;
}

/* Verify the on-disk record's stored key matches `key`. Returns 1 if match,
   0 if different (hash collision), -1 on I/O error. */
static int verify_stored_key(const char *data_dir, uint8_t stream_id,
                             uint16_t file_id, uint32_t offset,
                             const void *key, size_t klen) {
    char path[PATH_MAX];
    seg_path_for(path, data_dir, stream_id, file_id);
    SlotcaskSegHandle h;
    if (segcache_acquire(&h, path, 0, 0) != 0) return -1;
    if (!seg_rec_extent_ok(h.map, h.map_size, offset)) {
        segcache_release(&h);
        errno = EILSEQ;
        return -1;
    }
    const uint8_t *rec = h.map + offset;
    uint16_t k_stored = seg_rec_klen(rec);
    if (k_stored != klen) { segcache_release(&h); return 0; }
    int match = (memcmp(rec + 24, key, klen) == 0);
    segcache_release(&h);
    return match ? 1 : 0;
}

/* Insert NEW key (no upsert). Returns 0 ok, 1 already exists, -1 error.
   Caller holds the kf shard's wrlock via the kfcache handle.
   First-tombstone strategy: probe the full chain to detect existence,
   remembering the first flag=2 (tombstone) slot we passed. If the key
   isn't found by chain end (flag=0), insert at the first-tombstone slot
   if any, else at the empty slot. This reuses kf tombstones for any new
   key — same shape as the seg pool — so kf doesn't accumulate dead
   entries in delete-heavy workloads.
   Same-key resurrection still gets a hot-path shortcut: when we hit a
   flag=2 slot whose hash matches, we reuse it directly without
   continuing the probe. That's the most-common reuse case (delete-and-
   reinsert) and is one less probe step. */
/* Double a kf shard's on-disk + mmap'd capacity. Caller holds kh's wrlock
   (acquired via kfcache_acquire(writer=1)), so no other thread is touching
   this entry. Crash-safe via kf.new staging + atomic rename + parent-dir
   fsync. After return, kh and the underlying KfCacheEntry both reflect the
   new capacity; the old fd/map are torn down.

   Streaming: walks the old kf in order and writes each flag=1 entry
   directly into kf.new's mmap via linear probing at the new capacity.
   Zero malloc; memory cost stays flat regardless of shard size.
   Tombstones (flag=2) are dropped — the new kf is fully compacted
   (header.total == header.live, header.deleted = 0).
   On error, kh is unchanged (the old kf is the live file). */
/* High-resolution monotonic timer in microseconds. Used by resplit
   instrumentation to break down the cost of each phase. */
static inline uint64_t kf_now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)ts.tv_nsec / 1000ULL;
}

/* F7d: growth back-off interval. Production 5000 ms; TEST_BUILD tests set
   g_shard_test_bmfix_backoff_ms (control selector 7) so fault cases never
   sleep against a hard-coded constant. */
static uint64_t kf_bmfix_backoff_ms(void) {
#ifdef TEST_BUILD
    long ms = atomic_load(&g_shard_test_bmfix_backoff_ms);
    if (ms > 0) return (uint64_t)ms;
#endif
    return 5000ULL;
}

#ifdef TEST_BUILD
static int kf_bmfix_fault(int mode) {
    if (atomic_load(&g_shard_test_bmfix_fault_mode) != mode) return 0;
    int c = atomic_load(&g_shard_test_bmfix_fault_count);
    while (c > 0)
        if (atomic_compare_exchange_weak(&g_shard_test_bmfix_fault_count, &c, c - 1)) return 1;
    return 0;
}
#else
#define kf_bmfix_fault(mode) 0
#endif

/* Cap on bitmap files remapped per kf shard (one per bitmap-indexed field). */
#define KF_BMFIX_MAX_BM_PER_SHARD MAX_FIELDS

/* ── Bitmap remap across a keyfile rebuild ──
   Bitmap bit i == "kf slot i" (bitmap.h). A keyfile rebuild moves entries to
   new slot numbers, so every <obj>/indexes/<field>/<shard>.bm of the rebuilt
   shard is rewritten with its bits renumbered. Sequence (all under the kf
   wrlock the caller holds; lock order kf -> bitmap, docs/concepts/concurrency.md;
   the bitmap write locks are taken in canonical path order, see bm_open_many_ro):
     prepare  - per .bm: writer handle, fsynced "<shard>.bm.remap" image, live
                file extended and the image mapped (bm_slotmap_stage). Any
                failure aborts the whole rebuild with the old kf and bitmaps
                untouched.
     marker   - durable <obj>/indexes/.bmfix-<shard>; from here a crash is
                repaired at startup by rebuilding only the named shard(s)'
                bitmaps (bitmap_rebuild_shards_durable; any other .bmfix-*
                name selects every shard) — and if that repair fails, the
                object is served with bitmap planning disabled until a full
                reindex heals it.
     (kf rename happens in kfcache_resplit_locked)
     commit   - copy each staged image over its live mapping in place and msync
                it (bm_slotmap_apply: nothing in it can fail except the msync).
     finish   - drop the marker once the keyfile mapping was also swapped
                (Phase E); a Phase E failure leaves it for startup. A marker
                that existed before this rebuild, or that covers a skipped
                corrupt bitmap, is never removed here. */
typedef struct {
    BitmapShard   *bm;
    char           tmp[PATH_MAX];
    BmSlotmapStage stage;
} KfBmFixEntry;

typedef struct {
    int           n;
    KfBmFixEntry *e;                    /* n entries, NULL when no bitmaps */
    char          indexes_dir[PATH_MAX];
    char          marker[PATH_MAX];     /* "" until the marker is in place */
    int           marker_preexisting;   /* marker came from an earlier failure: never removed here */
    int           keep_marker;          /* a corrupt bitmap was skipped: only startup or a full reindex may clear it */
    int           skipped;              /* corrupt bitmaps left for the startup rebuild */
} KfBmFix;

typedef struct {
    const SlotcaskKfEntry *old_map; size_t old_cap;
    const SlotcaskKfEntry *new_map; size_t new_cap;
} KfRemapCtx;

/* New slot of the live entry that sat at `old_slot`, found by probing the
   rebuilt table for its hash (Phase B placed every live entry). UINT32_MAX
   drops the bit: the old slot was not live. */
static uint32_t kf_remap_slot(uint32_t old_slot, void *vctx) {
    const KfRemapCtx *c = (const KfRemapCtx *)vctx;
    if ((size_t)old_slot >= c->old_cap) return UINT32_MAX;
    const SlotcaskKfEntry *src = &c->old_map[old_slot];
    if (src->flag != 1) return UINT32_MAX;
    size_t s = kf_slot_for(src->hash, c->new_cap);
    for (size_t j = 0; j < c->new_cap; j++) {
        if (c->new_map[s].flag == 0) break;
        if (memcmp(c->new_map[s].hash, src->hash, 16) == 0) return (uint32_t)s;
        s++;
        if (s == c->new_cap) s = 0;
    }
    return UINT32_MAX;
}

/* "<obj>/data/kf/NNN.kf" -> "<obj>" and the decimal shard number.
   0 = ok; 1 = not an object-layout keyfile (raw slotcask files cannot have
   bitmaps); -1 = object layout but unparseable or too long (fail closed). */
static int kf_bmfix_split_path(const char *kf_path, char *objdir, size_t objlen, int *shard) {
    static const char suffix[] = "/data/kf";
    const char *slash = strrchr(kf_path, '/');
    if (!slash) return 1;
    size_t dlen = (size_t)(slash - kf_path);
    size_t slen = sizeof(suffix) - 1;
    if (dlen <= slen || memcmp(kf_path + dlen - slen, suffix, slen) != 0) return 1;
    char tail = 0;
    if (sscanf(slash + 1, "%d.k%c", shard, &tail) != 2 || tail != 'f' || *shard < 0) return -1;
    size_t olen = dlen - slen;
    if (olen + 1 > objlen) return -1;
    memcpy(objdir, kf_path, olen);
    objdir[olen] = '\0';
    return 0;
}

static void kf_bmfix_release(KfBmFix *fix) {
    for (int i = 0; i < fix->n; i++) {
        KfBmFixEntry *en = &fix->e[i];
        bm_slotmap_stage_release(&en->stage);
        bm_slotmap_discard(en->tmp);
        en->tmp[0] = '\0';
        if (en->bm) bm_close(en->bm);
        en->bm = NULL;
    }
    free(fix->e);
    fix->e = NULL;
    fix->n = 0;
}

/* Rebuild did not happen: drop temps, handles and the marker we created. */
static void kf_bmfix_abort(KfBmFix *fix) {
    kf_bmfix_release(fix);
    if (fix->marker[0] && !fix->marker_preexisting) {
        (void)unlink(fix->marker);
        (void)fsync_dir(fix->indexes_dir);
    }
    fix->marker[0] = '\0';
}

static int kf_bmfix_path_cmp(const void *a, const void *b) {
    return strcmp(*(char *const *)a, *(char *const *)b);
}

/* ENG-13: the remap target must fit the 32-bit slot values the remapped
   bitmaps and every downstream consumer carry; 2^31 is the largest power
   of two that keeps the marker INSERT sentinel (UINT32_MAX) unreachable —
   the same bound as the kf growth ceiling (kf_max_slots). */
static int kf_bmfix_cap_allows(size_t new_cap) {
    return new_cap <= (size_t)1 << 31;
}

#ifdef TEST_BUILD
/* ENG-13: test predicate over kf_bmfix_prepare's bound. */
int slotcask_test_bmfix_cap_allows(size_t new_cap) {
    return kf_bmfix_cap_allows(new_cap);
}
#endif

/* 0 = ready (fix may be empty: no bitmaps), -1 = failed with everything
   released/removed (errno set) -- the caller must abandon the rebuild. */
static int kf_bmfix_prepare(KfBmFix *fix, const char *kf_path, const KfRemapCtx *ctx) {
    memset(fix, 0, sizeof(*fix));
    char objdir[PATH_MAX];
    int shard = 0;
    int sp = kf_bmfix_split_path(kf_path, objdir, sizeof(objdir), &shard);
    if (sp == 1) return 0;
    if (sp != 0) { errno = EINVAL; return -1; }
    int n = snprintf(fix->indexes_dir, sizeof(fix->indexes_dir), "%s/indexes", objdir);
    if (n < 0 || (size_t)n >= sizeof(fix->indexes_dir)) { errno = ENAMETOOLONG; return -1; }
    DIR *d = opendir_shed(fix->indexes_dir);
    if (!d) return errno == ENOENT ? 0 : -1;

    /* Collect this shard's bitmap files, then lock them in canonical order. */
    char **paths = NULL;
    int npaths = 0, rc = 0;
    struct dirent *de;
    for (;;) {
        errno = 0;
        de = readdir(d);
        if (!de) { if (errno) rc = -1; break; }
        if (de->d_name[0] == '.') continue;
        char bm_path[PATH_MAX];
        n = snprintf(bm_path, sizeof(bm_path), "%s/%s/%03x.bm", fix->indexes_dir, de->d_name, shard);
        if (n < 0 || (size_t)n >= sizeof(bm_path)) { errno = ENAMETOOLONG; rc = -1; break; }
        struct stat st;
        if (stat(bm_path, &st) != 0) {
            if (errno == ENOENT || errno == ENOTDIR) continue;   /* btree dir / no file for this shard */
            rc = -1;                                             /* anything else: fail closed */
            break;
        }
        if (!S_ISREG(st.st_mode)) continue;
        if (npaths >= KF_BMFIX_MAX_BM_PER_SHARD || !kf_bmfix_cap_allows(ctx->new_cap)) {
            errno = EOVERFLOW;
            rc = -1;
            break;
        }
        char **np = realloc(paths, (size_t)(npaths + 1) * sizeof(*paths));
        if (!np) { rc = -1; break; }
        paths = np;
        paths[npaths] = strdup(bm_path);
        if (!paths[npaths]) { rc = -1; break; }
        npaths++;
    }
    int saved = errno;
    closedir(d);

    if (rc == 0 && npaths > 0) {
        qsort(paths, (size_t)npaths, sizeof(*paths), kf_bmfix_path_cmp);
        fix->e = calloc((size_t)npaths, sizeof(*fix->e));
        if (!fix->e) { saved = errno; rc = -1; }
    }
    for (int i = 0; rc == 0 && i < npaths; i++) {
        BitmapShard *bm = bm_open(paths[i], 0, 0, 0, 0, 1 /* writer: kf -> bm lock order */);
        if (!bm) {
            /* The open's own errno decides: only a corruption rejection may
               be skipped; the disk probe confirms it but never outranks an
               acquisition error (EDEADLK/EINVAL/EIO/EBUSY/ENOMEM abort). */
            int oe = errno ? errno : EIO;
            if (oe == EUCLEAN && (bm_file_is_corrupt(paths[i]) || bm_path_quarantined(paths[i]))) {
                /* Retire any cached mapping of the damaged file before the
                   skip, so no stale mapping keeps serving it; a retirement
                   failure abandons the rebuild instead. */
                if (bm_cache_invalidate_checked(paths[i]) != 0) {
                    saved = errno ? errno : EIO;
                    rc = -1;
                    break;
                }
                LOG_WARN(LOG_SUB_SLOTCASK,
                         "KF_BMFIX_SKIP path=%s: corrupt or quarantined bitmap left for the runtime heal / startup rebuild (open: %s)",
                         paths[i], strerror(oe));
                fix->skipped++;
                continue;
            }
            saved = oe;
            rc = -1;
            break;
        }
        if (!bm_handle_cached(bm)) {
            /* An uncached handle holds no lock: an in-place rewrite could not
               exclude readers. Abandon (and back off) rather than race them. */
            bm_close(bm);
            saved = EBUSY;
            rc = -1;
            break;
        }
        KfBmFixEntry *en = &fix->e[fix->n++];
        en->bm = bm;
        if (bm_slotmap_prepare(bm, (uint32_t)ctx->new_cap, kf_remap_slot, (void *)ctx,
                               en->tmp, sizeof(en->tmp)) != 0) {
            int pe = errno ? errno : EIO;
            en->tmp[0] = '\0';
            if (pe == EUCLEAN) {
                /* Corrupt bitmap: release this entry's writer handle (checked),
                   drop it from the fix exactly once, then retire the cached
                   entry before accepting the skip. Never invalidate while
                   still holding this entry's writer lock; earlier retained
                   paths precede this one in canonical order, so retiring the
                   current path keeps that order. A close or retirement
                   failure abandons the rebuild instead of skipping. */
                BitmapShard *cur = en->bm;
                en->bm = NULL;
                fix->n--;
                if (bm_close_checked(cur) != 0) {
                    saved = errno ? errno : EIO;
                    rc = -1;
                    break;
                }
                if (bm_cache_invalidate_checked(paths[i]) != 0) {
                    saved = errno ? errno : EIO;
                    rc = -1;
                    break;
                }
                LOG_WARN(LOG_SUB_SLOTCASK,
                         "KF_BMFIX_SKIP path=%s: corrupt or quarantined bitmap left for the runtime heal / startup rebuild (prepare: %s)",
                         paths[i], strerror(pe));
                fix->skipped++;
                continue;
            }
            saved = pe;
            rc = -1;
            break;
        }
        if (kf_bmfix_fault(SHARD_TEST_BMFIX_PREPARE)) { saved = ENOSPC; rc = -1; break; }
        if (bm_slotmap_stage(bm, en->tmp, &en->stage) != 0) {
            saved = errno ? errno : EIO;
            rc = -1;
            break;
        }
    }
    for (int i = 0; i < npaths; i++) free(paths[i]);
    free(paths);

    if (rc == 0 && (fix->n > 0 || fix->skipped > 0)) {
        if (fix->skipped > 0) fix->keep_marker = 1;
        snprintf(fix->marker, sizeof(fix->marker), "%s/.bmfix-%03x", fix->indexes_dir, shard);
        /* O_EXCL creates the marker atomically: no check-then-create window. */
        int fd = open_shed(fix->marker, O_WRONLY | O_CREAT | O_EXCL, 0644);
        if (fd < 0 && errno == EEXIST) {
            fix->marker_preexisting = 1;   /* an earlier unconfirmed commit: keep it durable and in place */
        } else {
            if (fd < 0) {
                saved = errno;
                fix->marker[0] = '\0';
                rc = -1;
            } else {
                if (shard_fsync(fd) != 0) { saved = errno; rc = -1; }
                if (close(fd) != 0 && rc == 0) { saved = errno; rc = -1; }
                if (rc == 0 && fsync_dir(fix->indexes_dir) != 0) { saved = errno; rc = -1; }
            }
        }
    }
    if (rc != 0) {
        kf_bmfix_abort(fix);
        errno = saved ? saved : EIO;
        return -1;
    }
    if (fix->n == 0) { free(fix->e); fix->e = NULL; }
    return 0;
}

/* Called right after the new keyfile is renamed in. The copies cannot fail;
   -1 only means a bitmap msync did not confirm durability. The marker stays
   until kf_bmfix_finish, which skips it when this returned -1. The in-memory
   bitmaps are correct either way. */
static int kf_bmfix_commit(KfBmFix *fix) {
    int rc = 0;
    for (int i = 0; i < fix->n; i++) {
        KfBmFixEntry *en = &fix->e[i];
        if (!en->bm) continue;
        int arc = bm_slotmap_apply(en->bm, &en->stage);
        if (arc != 0 || kf_bmfix_fault(SHARD_TEST_BMFIX_COMMIT_SYNC)) rc = -1;
    }
    kf_bmfix_release(fix);
    return rc;
}

/* Last step of a successful rebuild (after the keyfile mapping was swapped):
   drop the marker unless it must outlive this rebuild. */
static int kf_bmfix_finish(KfBmFix *fix, int commit_rc) {
    int rc = commit_rc;
    if (rc == 0 && fix->marker[0] && !fix->marker_preexisting && !fix->keep_marker) {
        if (unlink(fix->marker) != 0 && errno != ENOENT) rc = -1;
        else if (fsync_dir(fix->indexes_dir) != 0) rc = -1;
    }
    fix->marker[0] = '\0';
    return rc;
}

static size_t kf_max_slots(void);   /* ENG-13 growth ceiling; defined below */

static int kfcache_resplit_locked(SlotcaskKfHandle *kh, size_t new_cap) {
    if (kh->slot < 0 || !kh->writer) return -1;
    /* Allow same-cap rebuild: used by vacuum's kf-compaction path to
       drop tombstones in place without changing capacity. The probe-
       rebuild loop below copies only flag=1 (live) entries, so the
       resulting kf has total = live, deleted = 0. */
    if (new_cap < kh->capacity) return -1;
    /* Growth copies from the mapping, where the kernel may have replaced
       unsaved pages with the older ones on disk. */
    if (atomic_load(&g_kfcache[kh->slot].sync_failed)) { errno = EIO; return -1; }
    /* ENG-13 (D5): central growth-ceiling enforcement at the one choke
       point all five resplit callers share, BEFORE any allocation —
       never inside kf_put_new, where a refusal would strand a durable
       marker mid-replay (replay may fill the table toward 100%).
       Same-cap rebuilds stay allowed even for a shard already above the
       cap (possible under the lowered TEST_BUILD seam). No ERROR log
       here: kf_plan_insert_slot calls this once per replayed insert at
       the cap and ignores the failure, so a log would fire per replay. */
    if (new_cap > kh->capacity && new_cap > kf_max_slots()) {
        errno = ENOSPC;
        return -1;
    }

    KfCacheEntry *e = &g_kfcache[kh->slot];
    size_t old_cap = kh->capacity;
    size_t new_size = SLOTCASK_KF_HDR_SIZE + new_cap * sizeof(SlotcaskKfEntry);

    uint64_t t_start = kf_now_us();
    /* A bitmap-remap prepare failed recently on this shard (see Phase C2):
       do not redo the whole rebuild until the retry time passes. */
    if (new_cap > kh->capacity && e->bmfix_retry_ms > t_start / 1000ULL &&
        e->bmfix_retry_gen == atomic_load_explicit(&e->gen, memory_order_acquire)) {
        errno = EAGAIN;
        return -1;
    }

    /* === Phase A: open + reserve + mmap new file === */
    char new_path[PATH_MAX];
    snprintf(new_path, sizeof(new_path), "%s.new", e->path);
    int new_fd = open_shed(new_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (new_fd < 0) return -1;
    int new_alloc = kf_alloc_file(new_fd, new_size);
    if (new_alloc < 0) {
        close(new_fd); unlink(new_path); return -1;
    }
    /* MAP_POPULATE prefaults every page of the new mapping in one syscall,
       so the probe-rebuild loop below doesn't pay per-page faults inline.
       Without it, each cache-cold write into the 12.6 MB sparse file
       triggers a page allocation + dirty-tracking hook (~30-80 µs amortised).
       With ~3,150 pages and uneven write order, that page-fault tax adds
       up to 50-100 ms per resplit. MAP_POPULATE consolidates it into one
       up-front cost the kernel can batch. */
    uint8_t *new_base = mmap_shed(NULL, new_size, PROT_READ | PROT_WRITE,
                              MAP_SHARED | MAP_POPULATE, new_fd, 0);
    if (new_base == MAP_FAILED) {
        close(new_fd); unlink(new_path); return -1;
    }
    SHARD_MADV_HUGEPAGE(new_base, new_size);  /* THP hint for kf rebuild */

    SlotcaskKfHeader *new_hdr = (SlotcaskKfHeader *)new_base;
    new_hdr->magic = SLOTCASK_KF_MAGIC;
    new_hdr->version = SLOTCASK_KF_VERSION;
    new_hdr->total = 0;
    new_hdr->deleted = 0;
    SlotcaskKfEntry *new_entries =
        (SlotcaskKfEntry *)(new_base + SLOTCASK_KF_HDR_SIZE);
    uint64_t t_after_setup = kf_now_us();

    /* === Phase B: probe-rebuild loop === */
    uint64_t live_copied = 0;
    for (size_t i = 0; i < old_cap; i++) {
        SlotcaskKfEntry *src = &kh->map[i];
        if (src->flag != 1) continue;
        size_t s = kf_slot_for(src->hash, new_cap);
        for (size_t j = 0; j < new_cap; j++) {
            if (new_entries[s].flag == 0) {
                new_entries[s] = *src;
                live_copied++;
                break;
            }
            s++;
            if (s == new_cap) s = 0;
        }
    }
    new_hdr->total = live_copied;
    new_hdr->deleted = 0;
    uint64_t t_after_rebuild = kf_now_us();

    /* === Phase C: msync(MS_SYNC) ===
       The rebuilt table is about to replace the live keyfile: if it cannot be
       made durable the resplit is abandoned with the old keyfile in place
       (AUD-KF-RESPLIT-SYNC), delayed like a failed bitmap prepare. */
    if (msync(new_base, new_size, MS_SYNC) != 0
#ifndef __linux__
        || shard_fdatasync(new_fd) != 0
#endif
#ifdef TEST_BUILD
        || kf_bmfix_fault(SHARD_TEST_BMFIX_KF_MSYNC)
#endif
        ) {
        int perr = errno ? errno : EIO;
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "KF_RESPLIT_SYNC_FAILED path=%s new_cap=%zu: msync of the rebuilt keyfile failed (%s); resplit abandoned, old keyfile kept",
                  e->path, new_cap, strerror(perr));
        munmap(new_base, new_size);
        close(new_fd);
        unlink(new_path);
        if (new_cap > old_cap) {
            e->bmfix_retry_ms = kf_now_us() / 1000ULL + kf_bmfix_backoff_ms();
            e->bmfix_retry_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
        }
        errno = perr;
        return -1;
    }

    /* === Phase C2: prepare slot-remapped bitmaps (abortable) ===
       Entries just moved to new slot numbers and bitmap bits are slot
       numbers. Runs after the keyfile msync so bitmap-only readers are not
       blocked behind it, and while the new table is still mapped (it is
       probed to find each entry's new slot). Failure aborts the whole rebuild
       with the old kf and bitmaps untouched; the next attempt is delayed so a
       persistent error does not redo a full rebuild on every insert. This
       phase's time is counted in msync_us of the KF_RESPLIT log line. */
    KfBmFix bmfix;
    {
        KfRemapCtx rctx = { .old_map = kh->map, .old_cap = old_cap,
                            .new_map = new_entries, .new_cap = new_cap };
        if (kf_bmfix_prepare(&bmfix, e->path, &rctx) != 0) {
            int perr = errno;
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "KF_BMFIX_PREPARE_FAILED path=%s new_cap=%zu: %s (resplit abandoned, nothing changed; retry in 5s)",
                      e->path, new_cap, strerror(perr));
            munmap(new_base, new_size);
            close(new_fd);
            unlink(new_path);
            if (new_cap > old_cap) {   /* growth only: vacuum reports its error and does not retry */
                e->bmfix_retry_ms = kf_now_us() / 1000ULL + kf_bmfix_backoff_ms();
                e->bmfix_retry_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
            }
            errno = perr;
            return -1;
        }
    }
    /* The new table stays mapped and open from here on: after the rename it
       becomes the live mapping (Phase E), so nothing in Phase E can fail. */
    uint64_t t_after_msync = kf_now_us();

    /* === Phase D: rename + parent-dir fsync === */
    if (kf_bmfix_fault(SHARD_TEST_BMFIX_RENAME) || rename(new_path, e->path) != 0) {
        munmap(new_base, new_size);
        close(new_fd);
        unlink(new_path);
        kf_bmfix_abort(&bmfix);   /* kf unchanged: drop temps, marker, bitmap locks */
        if (new_cap > old_cap) {  /* a persistent failure must not redo the rebuild on every insert */
            e->bmfix_retry_ms = kf_now_us() / 1000ULL + kf_bmfix_backoff_ms();
            e->bmfix_retry_gen = atomic_load_explicit(&e->gen, memory_order_acquire);
        }
        return -1;
    }
    /* C2: the keyfile at e->path now names a different inode, under only the
       shared objlock: invalidate every identity stamp (in-flight openers of
       the old inode carry an older epoch and are re-proven on next use). */
    slotcask_bump_identity_epoch();
    char parent[PATH_MAX];
    snprintf(parent, sizeof(parent), "%s", e->path);
    char *slash = strrchr(parent, '/');
    int kf_dir_synced = 1;
    if (slash) {
        *slash = '\0';
        kf_dir_synced = 0;
        int dfd = open_shed(parent, O_RDONLY | O_DIRECTORY);
        if (dfd >= 0) { kf_dir_synced = shard_fsync(dfd) == 0; close(dfd); }
#ifdef TEST_BUILD
        if (kf_bmfix_fault(SHARD_TEST_BMFIX_KF_DIRSYNC)) kf_dir_synced = 0;
#endif
    }
    if (!kf_dir_synced)
        kf_dirsync_pending_add(e->path);
    uint64_t t_after_rename = kf_now_us();

    /* Apply the remapped bitmaps in place now, before Phase E, so disk state
       is consistent even if the remap below fails. Still under the kf wrlock. */
    int bmfix_rc = kf_bmfix_commit(&bmfix);
    /* The bitmaps now describe the new keyfile: if the rename is not durable
       yet, a power loss could bring back the old keyfile with them. Keep the
       marker until a later start repairs it. */
    if (!kf_dir_synced) bmfix_rc = -1;
    if (bmfix_rc != 0) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "KF_BMFIX_FAILED path=%s: remapped bitmaps are applied in memory but a bitmap msync did not "
                  "confirm durability; marker retained, startup rebuilds the object's indexes if the process "
                  "dies before writeback", e->path);
    }

    /* === Phase E: swap in the new mapping (close old) ===
       The file mapped in Phase A is the inode that was just renamed over
       e->path, and its contents were msync'd in Phase C. Using that fd and
       mapping directly, instead of reopening the path, leaves no step after
       the point of no return that can fail: a reopen failure here would have
       left the remapped bitmaps in front of the old keyfile mapping. */
    int reopen_fd = new_fd;
    void *fresh = new_base;

    /* The replacement was MS_SYNC'd and renamed before this old-inode
       mapping is discarded, so no flush of the superseded inode is needed. */
    if (e->base) munmap(e->base, e->map_size);
    if (e->fd >= 0) close(e->fd);

    e->fd = reopen_fd;
    e->base = (uint8_t *)fresh;
    e->map_size = new_size;
    e->capacity = new_cap;
    e->reserved = new_alloc == 0;
    /* Phase E swaps in the renamed inode's fd: record its identity too, or
       the next acquire's identity check sees a mismatch, drops and reopens
       the entry — the drop that used to forget dir_unsynced. */
    struct stat nst;
    /* post-rename epoch, loaded BEFORE the fstat proof (same rule as every stamp) */
    uint64_t proof_epoch = atomic_load_explicit(&g_cache_identity_epoch,
                                                memory_order_acquire);
    if (fstat(reopen_fd, &nst) == 0) {
        e->file_dev = nst.st_dev; e->file_ino = nst.st_ino;
        atomic_store_explicit(&e->identity_epoch, proof_epoch, memory_order_release);
    } else {   /* one benign reopen on the next acquire */
        e->file_dev = 0; e->file_ino = 0;
        atomic_store_explicit(&e->identity_epoch, 0, memory_order_release);
    }
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);

    kh->fd = reopen_fd;
    kh->hdr = (SlotcaskKfHeader *)e->base;
    kh->map = (SlotcaskKfEntry *)(e->base + SLOTCASK_KF_HDR_SIZE);
    kh->map_size = new_size;
    kh->capacity = new_cap;
    uint64_t t_end = kf_now_us();

    /* Phase breakdown: setup / rebuild / msync / rename+fsync / remap.
       `live` is records actually re-inserted at new capacity (= header.total
       on the new kf). Routed through LOG_INFO so it lands in the daemon's
       info log instead of spamming stderr (the bench harness was getting
       hundreds of lines during 25M inserts because raw fprintf bypasses
       LOG_LEVEL filtering). Bench fixture's daemon log is at $DB_ROOT/logs/.
       Suppressed for same-cap rebuilds (vacuum's tombstone-compaction path)
       — those are routine maintenance, not a notable resize event. */
    if (new_cap != old_cap) {
        LOG_INFO(LOG_SUB_SLOTCASK,
            "KF_RESPLIT path=%s old_cap=%zu new_cap=%zu live=%lu "
            "total_us=%lu setup_us=%lu rebuild_us=%lu msync_us=%lu rename_us=%lu remap_us=%lu",
            e->path, old_cap, new_cap, (unsigned long)live_copied,
            (unsigned long)(t_end - t_start),
            (unsigned long)(t_after_setup   - t_start),
            (unsigned long)(t_after_rebuild - t_after_setup),
            (unsigned long)(t_after_msync   - t_after_rebuild),
            (unsigned long)(t_after_rename  - t_after_msync),
            (unsigned long)(t_end           - t_after_rename));
    }
    if (kf_bmfix_finish(&bmfix, bmfix_rc) != 0 && bmfix_rc == 0) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "KF_BMFIX_FAILED path=%s: could not remove the bitmap-remap marker durably; "
                  "the next start rebuilds the object's indexes once and clears it", e->path);
    }
    return 0;
}

/* Forward decl — defined further down with the rest of the free-pool
   primitives. Needed here because the parallel_for workers below
   (slotcask_pool_rebuild_worker) call it before its file position. */
static int pool_push_free_cap(SlotcaskStream *p, uint16_t file_id,
                               uint32_t offset, uint32_t capacity,
                               int max_slot_size);

/* Pre-grow worker: opens one kf shard with wrlock, projects post-insert
   load, resplits in-place until projected load <= 75% (or hits the
   per-shard cap). Called via parallel_for_io from slotcask_pregrow_kf
   so all shards' resplits overlap with each other but not with any
   concurrent inserter. */
static int kf_shard_marker_gate(int kf_shard, SlotcaskKfHandle *kh,
                                const char *data_dir);   /* ENG-12; defined below */
typedef struct {
    SlotcaskDb *db;
    int         kf_shard_id;
    size_t      add_records;
} SlotcaskPregrowArg;

/* W1/ENG-13: effective per-shard growth cap. Production is 2^31 slots
 * (D1, docs/plans/2026-12-02-engine-hardening.md, human-accepted
 * 2026-12-02): the largest power of two that fits every 32-bit slot
 * value (BmHeader.slots on disk, KfMarkerSlot.kf_slot, scan callbacks,
 * bm_set/clear/test) without a format change, keeping the marker INSERT
 * sentinel UINT32_MAX unreachable (max slot 2^31-1). This reverses the
 * 2026-10-07 uncapped-growth decision: past the cap, request-path writes
 * that need a new slot are refused until a reshard (unreachable at
 * normal sizing — the nightly auto-reshard sweep widens splits first).
 * TEST_BUILD tests lower it via the seam to make loop wiring observable. */
static size_t kf_max_slots(void) {
#ifdef TEST_BUILD
    size_t test_max = atomic_load(&g_shard_test_kf_max_slots);
    if (test_max) return test_max;
#endif
    return (size_t)1 << 31;
}

#ifdef TEST_BUILD
/* ENG-13 seam-independent production cap for tests. */
size_t slotcask_test_default_max_slots(void) {
    return (size_t)1 << 31;
}
#endif

/* W1: after a growth event, check whether the OBJECT has outgrown its
 * splits per the sizing table, and log an actionable hint at most
 * once per recommended level, per open. Concurrent shard workers race
 * here with no common lock, so the level is claimed with a single
 * atomic_fetch_or on a bitmask (levels are powers of two, so bit =
 * log2(level)): exactly one worker can claim a level, and a stale or
 * reordered recommendation cannot re-log a claimed level. The header
 * sum is ~1 ms cold, behind a rare event; the nightly sweep acts on
 * the same table. */
static void reshard_hint_check(SlotcaskDb *db) {
    if (!db || db->num_shards <= 0 || db->num_shards >= MAX_SPLITS)
        return;
    uint64_t total = 0, deleted = 0;
    if (slotcask_sum_kf_totals(db, &total, &deleted) != 0) return;
    long long live = (long long)(total - deleted);
    int target = reshard_target_for_count(live);
    if (target <= db->num_shards) return;
    unsigned bit = 0;
    for (unsigned v = (unsigned)target; v > 1; v >>= 1) bit++;
    unsigned mask = 1u << bit;
    unsigned prev = atomic_fetch_or(&db->reshard_hint_logged, mask);
    if (prev & mask) return;      /* this level was already hinted */
    char eff_root[PATH_MAX], object[256];
    split_data_dir(db->data_dir, eff_root, sizeof(eff_root),
                   object, sizeof(object));
    LOG_INFO(LOG_SUB_SLOTCASK,
             "RESHARD-HINT: %s/%s holds ~%llu live records at splits=%d "
             "— the sizing table recommends splits=%d. Run "
             "`vacuum --splits=%d` now, or let the nightly auto-reshard "
             "handle it (AUTO_RESHARD_ENABLE, default on).",
             eff_root, object, (unsigned long long)live,
             db->num_shards, target, target);
}

int slotcask_pregrow_kf_shard(SlotcaskDb *db, int kf_shard_id,
                               size_t add_records) {
    if (!db || add_records == 0 || kf_shard_id < 0 ||
        kf_shard_id >= db->num_shards)
        return 0;
    /* Pre-grow mutates kf shard capacity outside the bulk transaction
       shape, so it owns the same per-shard writer gate the bulk paths
       use. Bulk call sites must invoke this BEFORE the transaction/gates,
       never while a gate is held. */
    writer_gate_lock(db, kf_shard_id);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, kf_shard_id);
    SlotcaskKfHandle kh;
    int rc = 0;
    if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 1) != 0) {
        rc = -1;
        goto out_gate;
    }
    /* ENG-12: the pregrow resplit is a kf-shard writer, so it owns the same
       retained-marker gate as every other writer. A retained KFM2 marker
       names kf slots of the current table layout; resplitting underneath it
       would make the later replay repoint the wrong slot. On failure, skip
       the resplit (the gate logs only when it starts a replay; replay stays
       available to the next writer). */
    if (atomic_load(&g_kfcache[kh.slot].sync_failed) ||
        kf_shard_marker_gate(kf_shard_id, &kh, db->data_dir) != 0) {
        kfcache_release(&kh);
        rc = -1;
        goto out_gate;
    }
    if (kh.hdr) {
        uint64_t cur_total = kh.hdr->total;
        uint64_t projected = cur_total + (uint64_t)add_records;
        /* 75% load trigger matches kf_put_new's inline check. Resplit in
           a loop in case projected load exceeds even the doubled cap. */
        while (kh.capacity < kf_max_slots() &&
               projected * 4 >= (uint64_t)kh.capacity * 3) {
            if (kfcache_resplit_locked(&kh, kh.capacity * 2) != 0) break;
        }
    }
    kfcache_release(&kh);
out_gate:
    writer_gate_unlock(db, kf_shard_id);
    return rc;
}

static void *slotcask_pregrow_worker(void *raw) {
    SlotcaskPregrowArg *a = (SlotcaskPregrowArg *)raw;
    (void)slotcask_pregrow_kf_shard(a->db, a->kf_shard_id, a->add_records);
    reshard_hint_check(a->db);
    return NULL;
}

/* Pre-grow every kf shard to absorb `total_new` upcoming inserts without
   triggering inline resplits during the bulk path. Distributes the count
   uniformly across shards (hash-routing assumption), then resplits each
   shard in parallel. Pays the resplit cost once, up-front, in a "quiet"
   moment — avoids the I/O queue contention we'd otherwise hit when
   resplit msync collides with concurrent segment writes (4-5 sec per
   resplit at 25M scale, vs ~50ms when run pre-insert). */
int slotcask_pregrow_kf(SlotcaskDb *db, size_t total_new) {
    if (!db || total_new == 0 || db->num_shards <= 0) return 0;
    int n = db->num_shards;
    size_t per_shard = (total_new + (size_t)n - 1) / (size_t)n;
    SlotcaskPregrowArg *args = calloc((size_t)n, sizeof(SlotcaskPregrowArg));
    if (!args) return -1;
    for (int s = 0; s < n; s++) {
        args[s].db = db;
        args[s].kf_shard_id = s;
        args[s].add_records = per_shard;
    }
    parallel_for_io(slotcask_pregrow_worker, args, n, sizeof(SlotcaskPregrowArg));
    free(args);
    return 0;
}

#ifdef TEST_BUILD
/* ENG-13: drive kfcache_resplit_locked directly so tests can prove the
   growth-ceiling refusal fires before Phase A (no .new staging file).
   Same locking shape as the pregrow worker: writer gate for the shard,
   writer handle, rc + errno preserved. */
int slotcask_test_resplit(SlotcaskDb *db, int kf_shard_id, size_t new_cap) {
    if (!db || kf_shard_id < 0 || kf_shard_id >= db->num_shards) {
        errno = EINVAL;
        return -1;
    }
    writer_gate_lock(db, kf_shard_id);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, kf_shard_id);
    SlotcaskKfHandle kh;
    int rc;
    if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 1) != 0) {
        writer_gate_unlock(db, kf_shard_id);
        return -1;
    }
    rc = kfcache_resplit_locked(&kh, new_cap);
    int saved = errno;
    kfcache_release(&kh);
    writer_gate_unlock(db, kf_shard_id);
    errno = saved;
    return rc;
}
#endif

/* Per-shard kf-materialise worker for slotcask_open's parallel init.
   Cleans any leftover .new staging file from a prior crashed resplit,
   then opens + mmaps the shard so subsequent accesses hit the cache. */
typedef struct {
    SlotcaskDb *db;
    int         shard_id;
    int         ok;          /* 1 = success, 0 = open failed (any error) */
    int         error;       /* worker-local errno propagated to opener */
    int         needs_pool;  /* 1 if hdr->deleted > 0 (pool-rebuild required) */
} SlotcaskOpenArg;

static void *slotcask_open_kf_worker(void *raw) {
    SlotcaskOpenArg *a = (SlotcaskOpenArg *)raw;
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, a->db->data_dir, a->shard_id);
    char kf_new[PATH_MAX];
    snprintf(kf_new, sizeof(kf_new), "%s.new", kf_path);
    (void)unlink(kf_new);  /* idempotent — ENOENT is fine */
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, a->db->slots_per_shard, 1) != 0) {
        a->ok = 0;
        a->error = errno ? errno : EIO;
        a->needs_pool = 0;
        return NULL;
    }
    a->ok = 1;
    a->needs_pool = (kh.hdr && kh.hdr->deleted > 0) ? 1 : 0;
    kfcache_release(&kh);
    return NULL;
}

/* Per-shard pool-rebuild worker. Walks the kf shard for flag=2 entries
   and pushes each (file_id, offset) onto the right stream's free pool.
   Only invoked for shards whose header reports deleted > 0; clean kf
   shards skip this O(slots_per_shard) memory walk entirely. */
static void *slotcask_pool_rebuild_worker(void *raw) {
    SlotcaskOpenArg *a = (SlotcaskOpenArg *)raw;
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, a->db->data_dir, a->shard_id);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, a->db->slots_per_shard, 0) != 0)
        return NULL;

    size_t count = 0;
    for (size_t i = 0; i < kh.capacity; i++)
        if (kh.map[i].flag == 2 && kh.map[i].stream_id < a->db->num_streams)
            count++;
    SlotcaskKfEntry *candidates = calloc(count, sizeof(*candidates));
    if (!candidates && count != 0) { kfcache_release(&kh); return NULL; }
    size_t n = 0;
    for (size_t i = 0; i < kh.capacity; i++) {
        if (kh.map[i].flag == 2 && kh.map[i].stream_id < a->db->num_streams)
            candidates[n++] = kh.map[i];
    }
    kfcache_release(&kh);

    for (size_t i = 0; i < n; i++) {
        SlotcaskKfEntry *e = &candidates[i];
        char path[PATH_MAX];
        seg_path_for(path, a->db->data_dir, e->stream_id, e->file_id);
        SlotcaskSegHandle h;
        if (segcache_acquire(&h, path, 0, 0) != 0) continue;
        size_t rec_size;
        uint8_t flag;
        uint16_t klen;
        uint32_t vlen;
        int valid = seg_scan_varlen_struct_ok(h.map, h.map_size, e->offset,
                                               (size_t)a->db->slot_size,
                                               &rec_size, &flag, &klen, &vlen,
                                               NULL);
        if (valid && flag == 2)
            valid = memcmp(h.map + e->offset, e->hash, sizeof(e->hash)) == 0 &&
                    seg_scan_varlen_hash_ok(h.map, e->offset, klen);
        if (valid && flag == 2)
            pool_push_free_cap(&a->db->streams[e->stream_id], e->file_id,
                               e->offset, (uint32_t)rec_size,
                               a->db->slot_size);
        segcache_release(&h);
    }
    free(candidates);
    return NULL;
}

/* Non-mutating probe result for a not-yet-committed new-key insert. Produced
   by kf_plan_insert_slot / kf_plan_window_insert_slot, consumed by
   kf_commit_planned_slot. Carries the (hash, key, klen) that produced it so
   window-local duplicate detection can compare in-memory instead of doing
   I/O via verify_stored_key. */
typedef struct {
    size_t      target_slot;
    int         reused_tomb;   /* 1 = target was a tombstone (deleted--), 0 = fresh (total++) */
    uint8_t     hash[16];
    const void *key;           /* borrowed; valid for the caller's window/call lifetime */
    size_t      klen;
} KfInsertPlan;

/* kf_plan_window_insert_slot result: the plan is a NEW-key insert and the
   shard sits at the 2^31-slot growth ceiling (ENG-13 D6) — refused instead
   of silently filling toward 100%, where probing degrades to thousands of
   probes per miss under the kf lock. Distinct from the duplicate-key
   return 1 and the generic -1 (probe/I/O error). Updates of existing keys
   and replay never return this. */
#define KF_PLAN_CAP_REACHED 2

/* Compact planning/window references (kept small to keep per-record
   bookkeeping off the bulk-write peak). */
typedef struct {
    size_t target_slot;
    uint8_t reused_tomb;
} KfPlanResult;                    /* 16 bytes */

typedef struct {
    size_t target_slot;
    uint32_t rec_idx;              /* absolute index into shard->recs/st */
    uint8_t reused_tomb;
} KfPlanRef;                       /* 16 bytes */

/* Cross-window planned-slot reservation (deferred requests). Window N+1
   plans its inserts while window N's K hasn't committed yet; this map
   makes window N's planned slots visible to window N+1's probe exactly
   as the committed table would on the legacy per-window path. Keyed by
   target slot, open-addressed, sized 2x the shard's record count. */
typedef struct {
    uint32_t      slot;            /* kf slot, <= 2^31 */
    uint32_t      tag;             /* hash bytes 8..11 of the reserved key */
    const SlotcaskBulkRec *rec;
} ReqSlotRes;
static inline uint32_t req_res_tag(const uint8_t hash[16]) {
    uint32_t t; memcpy(&t, hash + 8, 4); return t;
}

static size_t req_res_pow2(size_t n) {
    size_t c = 16;
    while (c < n) {
        if (c > SIZE_MAX / 2) return SIZE_MAX;
        c *= 2;
    }
    return c;
}

/* Returns the bucket for `kf_slot` (rec!=NULL) or the first empty bucket. */
static size_t req_res_probe(const ReqSlotRes *map, size_t cap, size_t kf_slot) {
    size_t i = kf_slot & (cap - 1);
    while (map[i].rec && map[i].slot != kf_slot)
        i = (i + 1) & (cap - 1);
    return i;
}

static int req_res_insert(ReqSlotRes *map, size_t cap, size_t slot,
                          const uint8_t hash[16],
                          const SlotcaskBulkRec *rec) {
    if (!map || cap == 0) return 0;
    size_t i = req_res_probe(map, cap, slot);
    if (map[i].rec) return 0;   /* double-insert: caller's bug; ignore */
    map[i].slot = (uint32_t)slot;
    map[i].tag = req_res_tag(hash);
    map[i].rec = rec;
    return 1;
}

static size_t req_res_count(const ReqSlotRes *map, size_t cap) {
    size_t n = 0;
    for (size_t i = 0; map && i < cap; i++) n += map[i].rec != NULL;
    return n;
}

static int req_res_copy(ReqSlotRes *dst, size_t dst_cap,
                        const ReqSlotRes *src, size_t src_cap) {
    for (size_t i = 0; src && i < src_cap; i++) {
        if (!src[i].rec) continue;
        size_t j = req_res_probe(dst, dst_cap, src[i].slot);
        if (dst[j].rec) return -1;
        dst[j] = src[i];
    }
    return 0;
}

#ifdef TEST_BUILD
/* F9: cross-check the running count (and the gate's emptiness answer)
   against a full scan. Called at window starts, after a chain seed and at
   shard release — the only places the count can be observed wrong. */
static void req_res_verify(const ReqSlotRes *map, size_t cap, size_t count,
                           int clear) {
    size_t scanned = req_res_count(map, cap);
    atomic_fetch_add(&g_shard_test_res_checks, 1);
    if (scanned) atomic_fetch_add(&g_shard_test_res_checks_nonempty, 1);
    if (scanned != count || clear != (scanned == 0))
        atomic_fetch_add(&g_shard_test_res_mismatch, 1);
}
#endif

/* Non-mutating probe for a brand-new kf entry. Finds the slot a subsequent
   kf_commit_planned_slot call should write to, without touching the table.
   Returns 0 (planned into *out_plan), 1 (key already live — duplicate), or
   -1 (shard full / error). Triggers the same load-based resplit as the old
   kf_put_new — resplit only grows capacity/reshapes existing entries, it
   never touches this key's own (not-yet-existing) entry, so doing it during
   planning is safe. */
static int kf_plan_insert_slot(SlotcaskDb *db, SlotcaskKfHandle *kh, const uint8_t hash[16],
                                const void *key, size_t klen, const char *data_dir,
                                KfInsertPlan *out_plan) {
    (void)db;  /* db param retained for ABI; per-shard load lives in the header */
    if (kh->hdr) {
        uint64_t total = kh->hdr->total;
        uint64_t cap = (uint64_t)kh->capacity;
        if (cap > 0 && total * 4 >= cap * 3) {
            if (kfcache_resplit_locked(kh, kh->capacity * 2) == 0)
                reshard_hint_check(db);
        }
    }

    size_t cap = kh->capacity;
    if (cap == 0) return -1;
    SlotcaskKfEntry *kf = kh->map;
    size_t start = kf_slot_for(hash, cap);
    size_t first_tomb = (size_t)-1;
    for (size_t i = 0; i < cap; i++) {
        size_t slot = (start + i) % cap;
        SlotcaskKfEntry *e = &kf[slot];
        if (e->flag == 0) {
            out_plan->target_slot = (first_tomb != (size_t)-1) ? first_tomb : slot;
            out_plan->reused_tomb = (first_tomb != (size_t)-1);
            memcpy(out_plan->hash, hash, 16);
            out_plan->key = key;
            out_plan->klen = klen;
            return 0;
        }
        if (e->flag == 1 && memcmp(e->hash, hash, 16) == 0) {
            int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                       e->offset, key, klen);
            if (km < 0) return -1;
            if (km == 1) return 1;
        }
        if (e->flag == 2 && memcmp(e->hash, hash, 16) == 0) {
            /* Same-key resurrection — reuse this exact slot, skip probe. */
            out_plan->target_slot = slot;
            out_plan->reused_tomb = 1;
            memcpy(out_plan->hash, hash, 16);
            out_plan->key = key;
            out_plan->klen = klen;
            return 0;
        }
        if (e->flag == 2 && first_tomb == (size_t)-1) {
            first_tomb = slot;
        }
    }
    if (first_tomb != (size_t)-1) {
        out_plan->target_slot = first_tomb;
        out_plan->reused_tomb = 1;
        memcpy(out_plan->hash, hash, 16);
        out_plan->key = key;
        out_plan->klen = klen;
        return 0;
    }
    return -1;
}

/* Window-scoped variant of kf_plan_insert_slot: `reserved`/`nreserved` are
   plans already produced earlier in the same not-yet-committed bulk window.
   A slot claimed by an earlier plan is treated as occupied (matches the
   post-commit table state those earlier plans will produce), and a
   duplicate key within the window is detected in-memory (no I/O — the
   duplicate's probe necessarily reaches the earlier plan's target_slot
   first, since identical keys share the same hash and probe start).
   Returns 0 (planned), 1 (duplicate), 2 = KF_PLAN_CAP_REACHED (ENG-13 D6:
   a NEW-key plan at the growth ceiling — see the fresh-slot exits below),
   or -1 (probe/I/O error). */
static int kf_plan_window_insert_slot(SlotcaskDb *db, SlotcaskKfHandle *kh,
                                       const uint8_t hash[16],
                                       const void *key, size_t klen,
                                       const char *data_dir,
                                       const KfPlanRef *reserved, size_t nreserved,
                                       const SlotcaskBulkRec *recs,
                                       const ReqSlotRes *res_map, size_t res_cap,
                                       size_t res_count,
                                       KfPlanResult *out_plan) {
    (void)db;
    const int res_clear = (res_count == 0);   /* running |res_map| (F9) */
#ifdef TEST_BUILD
    if (res_map && nreserved == 0)
        req_res_verify(res_map, res_cap, res_count, res_clear);
#endif
    if (kh->hdr) {
        uint64_t total = kh->hdr->total;
        uint64_t cap = (uint64_t)kh->capacity;
        /* Never resplit while this window or request holds planned-but-
           uncommitted slots: they are numbered for the current table and a
           resplit would commit them into the wrong places. res_clear is
           `res_count == 0`, the running |res_map| maintained by
           req_res_insert and the chain seed (F9) — the map is not scanned.
           After a successful stage pre-grow this trigger is unreachable while
           reservations exist (the stage fails closed on under-coverage —
           BULK_STAGE_UNGROWN), so this resplit only ever runs for the first,
           reservation-free plan. The kf_max_slots check keeps the TEST_BUILD
           tier seam coherent: the stage loop and this planner path respect
           the same cap (production kf_max_slots() is 2^31, ENG-13 D1, so
           this only stops a refused final doubling there). */
        if (cap > 0 && total * 4 >= cap * 3 &&
            cap < kf_max_slots() &&
            nreserved == 0 && res_clear) {
            if (kfcache_resplit_locked(kh, kh->capacity * 2) == 0)
                reshard_hint_check(db);
        }
    }

    size_t cap = kh->capacity;
    if (cap == 0) return -1;
    SlotcaskKfEntry *kf = kh->map;
    size_t start = kf_slot_for(hash, cap);
    size_t first_tomb = (size_t)-1;
    for (size_t i = 0; i < cap; i++) {
        size_t slot = (start + i) % cap;

        int reserved_here = 0;
        if (res_map && res_cap > 0) {
            /* Cross-window reservations: slots planned (but not yet
               committed) by earlier windows of this request — exactly the
               table state the legacy per-window path had already
               committed by the time the next window planned. */
            size_t ri = req_res_probe(res_map, res_cap, slot);
            if (res_map[ri].rec && res_map[ri].slot == slot) {
                reserved_here = 1;
                const SlotcaskBulkRec *priv = res_map[ri].rec;
                if (res_map[ri].tag == req_res_tag(hash) && priv->klen == klen &&
                    memcmp(priv->key, key, klen) == 0) {
                    return 1; /* duplicate key within this request */
                }
            }
        }
        /* Deferred requests insert every within-window plan into res_map
           at the call site, so the probes above already cover this
           window's earlier plans; the linear scan is only the safety net
           for the legacy path (txn->req == NULL, res_map NULL) and a
           failed res_map allocation. Scanning reserved[] at every probed
           slot made planning O(records x window) — 47% of all bench
           cycles, and the bulk_commit_window=16384 cliff. */
        if (!res_map || res_cap == 0) {
            for (size_t r = 0; r < nreserved; r++) {
                if (reserved[r].target_slot != slot) continue;
                reserved_here = 1;
                const SlotcaskBulkRec *prev = &recs[reserved[r].rec_idx];
                if (prev->klen == klen &&
                    memcmp(prev->key, key, klen) == 0) {
                    return 1; /* duplicate key within this window */
                }
                break;
            }
        }
        if (reserved_here) continue; /* treat as occupied, keep probing */

        SlotcaskKfEntry *e = &kf[slot];
        if (e->flag == 0) {
            /* ENG-13 (D6): this probe outcome is a NEW key and the shard
               sits at the growth ceiling — refuse the plan (same predicate
               as the stage's cap_reached) instead of ignoring the refused
               resplit and filling toward 100%, where probing degrades
               (~5,000 probes per miss at 99%). Deliberately NOT gated on
               nreserved/res_clear: every new-key plan at the cap is
               refused, including the test-only window>1 path. Updates of
               existing keys (this call site only runs for !old_found, and
               the same-key tombstone exit below is an update) and replay
               (kf_plan_insert_slot) are exempt. */
            /* Account for planned-but-uncommitted new slots too: a bulk
               window can plan many fresh inserts before its header total is
               committed. Without this, a capped shard would accept a window
               that fills past the 75% trigger (or even to 100%). */
            if (kh->hdr) {
                /* With a res_map every planned slot is in it (and may also
                   be in `reserved`), so count one or the other. */
                uint64_t planned_total = kh->hdr->total +
                    (res_map ? (uint64_t)res_count : (uint64_t)nreserved);
                if (planned_total * 4 >= (uint64_t)kh->capacity * 3 &&
                    (uint64_t)kh->capacity * 2 > kf_max_slots())
                    return KF_PLAN_CAP_REACHED;
            }
            out_plan->target_slot = (first_tomb != (size_t)-1) ? first_tomb : slot;
            out_plan->reused_tomb = (first_tomb != (size_t)-1);
            return 0;
        }
        if (e->flag == 1 && memcmp(e->hash, hash, 16) == 0) {
            int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                       e->offset, key, klen);
            if (km < 0) return -1;
            if (km == 1) return 1;
        }
        if (e->flag == 2 && memcmp(e->hash, hash, 16) == 0) {
            out_plan->target_slot = slot;
            out_plan->reused_tomb = 1;
            return 0;
        }
        if (e->flag == 2 && first_tomb == (size_t)-1) {
            first_tomb = slot;
        }
    }
    if (first_tomb != (size_t)-1) {
        /* Tombstone reuse with no same-key hit is still a NEW key: same
           D6 refusal as the empty-slot exit above. */
        if (kh->hdr &&
            kh->hdr->total * 4 >= (uint64_t)kh->capacity * 3 &&
            (uint64_t)kh->capacity * 2 > kf_max_slots())
            return KF_PLAN_CAP_REACHED;
        out_plan->target_slot = first_tomb;
        out_plan->reused_tomb = 1;
        return 0;
    }
    return -1;
}

/* Warn once per cache entry when a reuse commits against a tombstone
   the counters never booked (on-disk state written before tombstones
   were booked). A replayed commit re-entering on the same plan is
   absorbed earlier by kf_commit_planned_slot's already-committed check,
   so it never reaches this fallback. Thread-safe marker: a
   per-KfCacheEntry atomic bit (a bare static array would be a TSan
   finding). The entry is reachable via the handle's cache slot; the
   uncached fallback (-1) stays silent. Cleared at install, so an
   evicted-and-reopened entry re-warns (accepted). */
/* ENG-13: one rate-limited ERROR per shard (per kfcache entry) when a
   stage refuses at the 2^31-slot growth ceiling — the operator signal for
   "vacuum or increase splits", distinct from the transient
   BULK_STAGE_UNGROWN failure (which is suppressed for this case so the
   rate limit means something). Thread-safe claim: a per-KfCacheEntry
   atomic bit, zeroed at install (entry (re)fill), so an
   evicted-and-reopened shard re-warns (accepted). The "KF_SHARD_CAP
   path=%s cap=%zu" prefix is fixed so tests can grep it. */
static void kf_log_cap_reached_once(KfCacheEntry *e, const char *kf_path) {
    if (atomic_exchange_explicit(&e->cap_reached_warned, 1,
                                 memory_order_relaxed))
        return;
    LOG_ERROR(LOG_SUB_SLOTCASK,
              "KF_SHARD_CAP path=%s cap=%zu "
              "(kf shard at the 2^31-slot growth limit; request-path writes "
              "refused until vacuum or increase splits -- vacuum --splits=N)",
              kf_path, e->capacity);
}

static void kf_warn_unbooked_reuse(SlotcaskKfHandle *kh) {
    if (kh->slot < 0) return;
    KfCacheEntry *e = &g_kfcache[kh->slot];
    if (atomic_load_explicit(&e->unbooked_reuse_warned,
                             memory_order_relaxed))
        return;
    atomic_store_explicit(&e->unbooked_reuse_warned, 1,
                          memory_order_relaxed);
    /* No operator action is offered: the fallback leaves live = total -
       deleted exact, and a shard with deleted == 0 is skipped by the
       vacuum kf-compact, which would not rebuild it anyway. */
    LOG_WARN(LOG_SUB_SLOTCASK,
             "reused a tombstone the kf counters never booked "
             "(deleted==0) on %s; live count never wraps (total++ "
             "fallback), no action required",
             e->path);
}

/* ── Keyfile slot writes through pwrite ─────────────────────────────
 * A store through the MAP_SHARED mapping into a page that a sync just
 * cleaned takes a write-protect fault that can stall on the filesystem
 * journal (measured 3 ms vs 0.7 ms for pwrite + fdatasync on warm ext4
 * pages, docs/plans/2026-12-20-kf-pwrite-design.md). The window-commit
 * K stores therefore write the slot (and the shard header counters) with
 * pwrite; the mapping is the same page cache, so locked readers see the
 * bytes immediately, and the single fdatasync in kfcache_sync_slots_locked
 * makes them durable. The writer holds the kf wrlock, so no locked reader
 * observes a partially copied entry. A failed pwrite cannot be returned by
 * the void store sites: it is parked in a thread-local and surfaces as a
 * failed K sync (the marker stays and forward replay redoes the write). */
static inline int kf_pw_ok(const SlotcaskKfHandle *kh) {
    return kh && kh->writer && kh->fd >= 0 && !kh->map_stores;
}

/* Returns 0, or -1 with the failure parked in tls_kf_pwrite_err. Callers
   must not book header counters for a slot write that failed (a retry
   would book them again). */
static int kf_pwrite_at(const SlotcaskKfHandle *kh, off_t off,
                        const void *buf, size_t len) {
    const uint8_t *p = buf;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_test_kf_pwrites, 1);
    int sticky = tls_test_kf_pwrite_sticky ? tls_test_kf_pwrite_sticky
                                           : atomic_load(&g_test_kf_pwrite_fail_all);
    if (sticky) {
        if (!tls_kf_pwrite_err) tls_kf_pwrite_err = sticky;
        tls_kf_pwrite_fail_seq++;
        return -1;
    }
    if (tls_test_kf_pwrite_fail && --tls_test_kf_pwrite_countdown <= 0) {
        if (!tls_kf_pwrite_err) tls_kf_pwrite_err = tls_test_kf_pwrite_fail;
        tls_test_kf_pwrite_fail = 0;
        tls_kf_pwrite_fail_seq++;
        return -1;
    }
#endif
    while (len > 0) {
        ssize_t n = pwrite(kh->fd, p, len, off);
        if (n < 0) {
            if (errno == EINTR) continue;
            if (!tls_kf_pwrite_err) tls_kf_pwrite_err = errno ? errno : EIO;
            tls_kf_pwrite_fail_seq++;
            return -1;
        }
        if (n == 0) {
            if (!tls_kf_pwrite_err) tls_kf_pwrite_err = EIO;
            tls_kf_pwrite_fail_seq++;
            return -1;
        }
        p += n; off += n; len -= (size_t)n;
    }
    return 0;
}

static inline off_t kf_slot_off(size_t slot) {
    return (off_t)SLOTCASK_KF_HDR_SIZE + (off_t)slot * (off_t)sizeof(SlotcaskKfEntry);
}

/* Header counters: read through the mapping (coherent), write with pwrite. */
static void kf_hdr_set_total(SlotcaskKfHandle *kh, uint64_t v) {
    if (kf_pw_ok(kh)) kf_pwrite_at(kh, (off_t)offsetof(SlotcaskKfHeader, total), &v, sizeof v);
    else kh->hdr->total = v;
}
static void kf_hdr_set_deleted(SlotcaskKfHandle *kh, uint64_t v) {
    if (kf_pw_ok(kh)) kf_pwrite_at(kh, (off_t)offsetof(SlotcaskKfHeader, deleted), &v, sizeof v);
    else kh->hdr->deleted = v;
}

/* Rewrite a slot (and with `header` the counters) that already holds the
   wanted bytes, before syncing it. After a failed writeback the kernel can
   leave the page clean, and a later fdatasync then succeeds without writing
   anything, so whoever finds a change already in place must store it again. */
static void kf_redirty_locked(SlotcaskKfHandle *kh, size_t slot, int header) {
    SlotcaskKfEntry e = kh->map[slot];
    if (kf_pw_ok(kh)) {
        (void)kf_pwrite_at(kh, kf_slot_off(slot), &e, sizeof e);
    } else {
        volatile uint8_t *d = (volatile uint8_t *)&kh->map[slot];
        const uint8_t *b = (const uint8_t *)&e;
        for (size_t i = 0; i < sizeof e; i++) d[i] = b[i];
    }
    if (!header || !kh->hdr) return;
    if (kf_pw_ok(kh)) {
        kf_hdr_set_total(kh, kh->hdr->total);
        kf_hdr_set_deleted(kh, kh->hdr->deleted);
    } else {
        volatile SlotcaskKfHeader *h = kh->hdr;
        h->total = h->total;
        h->deleted = h->deleted;
    }
}

/* Recompute the header counters from the slots: total = flag 1 or 2,
   deleted = flag 2. Booking is an increment and the re-run guards skip a
   slot that is already published, so a failed or torn counter store would
   otherwise stay wrong until the next resplit or vacuum. Caller holds the
   shard writer gate (startup sweep: startup exclusivity) and the kf wrlock
   with no window of this shard mid-flight. Writes and syncs page 0 only when
   the header differs. Returns 0, or -1 with errno set (EUCLEAN: a flag
   value outside 0..2). The parked pwrite error is consumed by the sync on
   every return path after a counter store. */
static int kf_recount_header_locked(SlotcaskKfHandle *kh) {
    if (!kh || !kh->writer || !kh->hdr || !kh->map ||
        kh->hdr->magic != SLOTCASK_KF_MAGIC) {
        errno = EINVAL;
        return -1;
    }
    uint64_t t0 = now_us();
    uint64_t total = 0, deleted = 0;
    for (size_t i = 0; i < kh->capacity; i++) {
        uint8_t f = kh->map[i].flag;
        if (f == 0) continue;
        if (f > 2) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "kf slot %zu of %s has flag %u (valid 0..2): keyfile "
                      "damaged; header recount refused, restore the object "
                      "from backup", i,
                      kh->slot >= 0 ? g_kfcache[kh->slot].path : "(uncached shard)",
                      (unsigned)f);
            errno = EUCLEAN;
            return -1;
        }
        total++;
        if (f == 2) deleted++;
    }
#ifdef TEST_BUILD
    tls_test_recount_runs++;
#endif
    if (total == kh->hdr->total && deleted == kh->hdr->deleted) return 0;
    LOG_WARN(LOG_SUB_SLOTCASK,
             "kf header counters drifted on %s: total %llu -> %llu, "
             "deleted %llu -> %llu; recounted from slots in %llu us",
             kh->slot >= 0 ? g_kfcache[kh->slot].path : "(uncached shard)",
             (unsigned long long)kh->hdr->total,
             (unsigned long long)total, (unsigned long long)kh->hdr->deleted,
             (unsigned long long)deleted,
             (unsigned long long)(now_us() - t0));
#ifdef TEST_BUILD
    tls_test_recount_writes++;
#endif
    if (kh->hdr->total != total) kf_hdr_set_total(kh, total);
    if (kh->hdr->deleted != deleted) kf_hdr_set_deleted(kh, deleted);
    return kfcache_sync_slots_locked(kh, NULL, 0, 1);
}

/* Runtime trigger: when a kf pwrite failed on this thread since `seq0`
   (taken at function entry), recount. Best effort: a failure is logged and
   the request outcome is unchanged (a retained marker's replay recounts
   again before it books). */
static void kf_recount_if_pwrite_failed(SlotcaskKfHandle *kh, unsigned seq0) {
    if (tls_kf_pwrite_fail_seq == seq0) return;
    if (kf_recount_header_locked(kh) != 0)
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "kf header recount after a failed pwrite did not complete "
                 "(errno %d); counters may stay off until the next replay, "
                 "resplit or vacuum", errno);
}

/* Mutating write at a slot found by a prior kf_plan_insert_slot /
   kf_plan_window_insert_slot call. Identical bookkeeping to the old
   kf_put_new's write branches (tombstone reclaim vs fresh-slot occupy). */
/* dtot/ddel (both NULL or both set): when set, the header counter changes are accumulated there for the
   caller to write once per window (kf_hdr_flush_deltas) instead of one pwrite per record. */
static void kf_commit_planned_slot_ex(SlotcaskKfHandle *kh, size_t target_slot,
                                    int reused_tomb, const uint8_t hash[16],
                                    uint8_t stream_id, uint16_t file_id, uint32_t offset,
                                    size_t *used_delta, size_t *out_slot,
                                    int64_t *dtot, int64_t *ddel) {
    SlotcaskKfEntry *kf = kh->map;
    SlotcaskKfHeader *hdr = kh->hdr;
    SlotcaskKfEntry *t = &kf[target_slot];
    /* The K phase is re-runnable (the coordinator replays it on the same
       plan after a later-step failure). A slot this exact commit already
       published (live, same hash, same location) must not book the header
       counters or the window size a second time: a repeat would inflate
       total (fresh placement) or deflate deleted (tombstone reuse). */
    if (__atomic_load_n(&t->flag, __ATOMIC_ACQUIRE) == 1 &&
        memcmp(t->hash, hash, 16) == 0 &&
        t->stream_id == stream_id && t->file_id == file_id &&
        t->offset == offset) {
        kf_redirty_locked(kh, target_slot, 1);
        if (out_slot) *out_slot = target_slot;
        return;
    }
    if (kf_pw_ok(kh)) {
        SlotcaskKfEntry ne;
        memcpy(ne.hash, hash, 16);
        ne.flag = 1;
        ne.stream_id = stream_id;
        ne.file_id = file_id;
        ne.offset = offset;
        if (kf_pwrite_at(kh, kf_slot_off(target_slot), &ne, sizeof ne) != 0) {
            /* Parked error fails the K sync; the window retries. Book nothing:
               a retry that finds the slot still empty would book twice. */
            if (out_slot) *out_slot = target_slot;
            return;
        }
    } else {
        memcpy(t->hash, hash, 16);
        t->stream_id = stream_id;
        t->file_id = file_id;
        t->offset = offset;
        __atomic_store_n(&t->flag, 1, __ATOMIC_RELEASE);
    }
    if (hdr && dtot) {
        if (reused_tomb) {
            if ((int64_t)hdr->deleted + *ddel > 0) {
                (*ddel)--;
            } else {
                (*dtot)++;
                kf_warn_unbooked_reuse(kh);
            }
        } else {
            (*dtot)++;
        }
    } else if (hdr) {
        if (reused_tomb) {
            if (hdr->deleted) {
                kf_hdr_set_deleted(kh, hdr->deleted - 1);
            } else {
                /* The tombstone this reuse committed against was never
                   booked (deleted == 0 for a flag==2 slot): on-disk state
                   written before tombstones were booked. Decrementing would wrap
                   deleted to UINT64_MAX and clamp the whole object's
                   live count to 0 (resolve_counts). Count the
                   resurrected slot as a fresh placement instead: live =
                   total - deleted stays exact, only `deleted` under-
                   counts. Warn-once for visibility. */
                kf_hdr_set_total(kh, hdr->total + 1);
                kf_warn_unbooked_reuse(kh);
            }
        } else {
            kf_hdr_set_total(kh, hdr->total + 1);
        }
    }
    (*used_delta)++;
    if (out_slot) *out_slot = target_slot;
}

static void kf_commit_planned_slot(SlotcaskKfHandle *kh, const KfInsertPlan *plan,
                                    uint8_t stream_id, uint16_t file_id, uint32_t offset,
                                    size_t *used_delta, size_t *out_slot) {
    kf_commit_planned_slot_ex(kh, plan->target_slot, plan->reused_tomb,
                              plan->hash, stream_id, file_id, offset,
                              used_delta, out_slot, NULL, NULL);
}

/* Apply the accumulated counter deltas of one window: one pwrite per changed counter. */
static void kf_hdr_flush_deltas(SlotcaskKfHandle *kh, int64_t dtot, int64_t ddel) {
    if (!kh->hdr) return;
    if (dtot) kf_hdr_set_total(kh, (uint64_t)((int64_t)kh->hdr->total + dtot));
    if (ddel) kf_hdr_set_deleted(kh, (uint64_t)((int64_t)kh->hdr->deleted + ddel));
}

/* Writes a tombstone at a kf slot that kf_plan_window_insert_slot reserved
   for a NEW-insert record but that record was ultimately rejected (by
   pre_commit or prepare_window) after the reservation was made. The slot
   is physically still flag==0 at this point -- nothing else in this
   window's commit ever writes it, since the record was excluded from
   plan->active. Left at flag==0, it hard-stops kf_probe_next's chain walk
   (its only stop condition) and can orphan another record in the same
   window whose accepted slot lands further along the same probe chain.
   flag==2 does not stop the walk, so tombstoning restores reachability.
   The tombstone IS booked as lived-and-died (hdr->total++ and
   hdr->deleted++, below) — superseding the earlier no-bookkeeping intent.
   A later insert reusing any flag==2 slot commits with hdr->deleted--
   (kf_commit_planned_slot cannot tell an inert tombstone from a real
   one); without a matching increment that decrement underflows when the
   shard's deleted is 0, wraps deleted to UINT64_MAX, and clamps the
   whole object's live count to 0 (resolve_counts). Booked only on the
   0/1 -> 2 transition (prior_flag) so forward-replay re-entry — which
   re-runs this write on an already-tombstoned slot — cannot
   double-count. */
static void kf_write_tombstone_at_slot(SlotcaskKfHandle *kh, size_t slot,
                                        const uint8_t hash[16],
                                        uint8_t prior_flag) {
    SlotcaskKfEntry *t = &kh->map[slot];
    SlotcaskKfEntry ne = *t;          /* pwrite path edits a local copy */
    memcpy(ne.hash, hash, 16);
    /* A reservation reusing this key's OWN earlier tombstone (prior_flag 2,
       hash already equal) keeps that tombstone's segment location: it still
       names the dead record, and the startup pool rebuild re-validates the
       flag and hash there before pooling it, so a stale pointer is rejected.
       Zeroing it would strand that dead slot until a vacuum. A fresh (empty)
       slot has no location to keep. */
    if (prior_flag != 2) {
        ne.stream_id = 0;
        ne.file_id = 0;
        ne.offset = 0;
    }
    ne.flag = 2;
    if (kf_pw_ok(kh)) {
        if (kf_pwrite_at(kh, kf_slot_off(slot), &ne, sizeof ne) != 0)
            return;                     /* parked; book nothing (see commit_planned_slot) */
    } else {
        memcpy(t->hash, ne.hash, 16);
        t->stream_id = ne.stream_id;
        t->file_id = ne.file_id;
        t->offset = ne.offset;
        __atomic_store_n(&t->flag, 2, __ATOMIC_RELEASE);
    }
    if (kh->hdr && prior_flag != 2) {
        kf_hdr_set_total(kh, kh->hdr->total + 1);
        kf_hdr_set_deleted(kh, kh->hdr->deleted + 1);
    }
}

/* Insert a brand-new kf entry. Probes via linear hashing; on first-tombstone
   reuse, repurposes that slot. Before probing, checks the per-shard
   header.total — when it crosses 75 % of capacity, the shard doubles via
   kfcache_resplit_locked. Header reads/writes are plain mmap loads/stores
   under the kf wrlock — no atomics, no syscalls.

   Implemented as kf_plan_insert_slot (probe) + kf_commit_planned_slot
   (write) so callers that need the two phases split around an index
   prepare/apply boundary can call them separately; this composition keeps
   every other existing caller byte-for-byte unaffected. */
static int kf_put_new(SlotcaskDb *db, SlotcaskKfHandle *kh, const uint8_t hash[16],
                      uint8_t stream_id, uint16_t file_id, uint32_t offset,
                      const void *key, size_t klen, const char *data_dir,
                      size_t *used_delta, size_t *out_slot) {
    KfInsertPlan plan;
    int rc = kf_plan_insert_slot(db, kh, hash, key, klen, data_dir, &plan);
    if (rc != 0) return rc;
    kf_commit_planned_slot(kh, &plan, stream_id, file_id, offset, used_delta, out_slot);
    return 0;
}

/* Probe-chain iterator. Encapsulates the open-addressed walk so callers
   only express their per-match action (verify + commit). Initialise via
   kf_probe_init; each kf_probe_next call returns the slot index of the
   next hash-matching entry along the chain, or (size_t)-1 when the chain
   terminates (flag=0 sentinel hit) or the table is exhausted. Caller
   inspects e->flag at each returned slot to discriminate live (1) vs
   tombstone (2), and continues iterating to walk past true xxh128
   collisions whose verify_stored_key fails. */
typedef struct {
    SlotcaskKfHandle *kh;
    const uint8_t    *hash;
    size_t            cap;
    size_t            start;
    size_t            i;
} KfProbeIter;

static inline void kf_probe_init(KfProbeIter *it, SlotcaskKfHandle *kh,
                                  const uint8_t hash[16]) {
    it->kh    = kh;
    it->hash  = hash;
    it->cap   = kh->capacity;
    it->start = kf_slot_for(hash, it->cap);
    it->i     = 0;
}

static size_t kf_probe_next(KfProbeIter *it) {
    SlotcaskKfEntry *kf = it->kh->map;
    while (it->i < it->cap) {
        size_t slot = (it->start + it->i) % it->cap;
        SlotcaskKfEntry *e = &kf[slot];
        if (e->flag == 0) { it->i = it->cap; return (size_t)-1; }
        it->i++;
        if (memcmp(e->hash, it->hash, 16) == 0) return slot;
    }
    return (size_t)-1;
}

/* Look up. Returns 0 found (writes outputs), -1 not present. */
static int kf_lookup(SlotcaskKfHandle *kh, const uint8_t hash[16],
                     const void *key, size_t klen, const char *data_dir,
                     uint8_t *flag_out, uint8_t *stream_id_out,
                     uint16_t *file_id_out, uint32_t *offset_out) {
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    size_t slot;
    while ((slot = kf_probe_next(&it)) != (size_t)-1) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag == 2) return -1;
        int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                   e->offset, key, klen);
        if (km < 0) return -1;
        if (km == 1) {
            *flag_out = e->flag;
            *stream_id_out = e->stream_id;
            *file_id_out = e->file_id;
            *offset_out = e->offset;
            return 0;
        }
    }
    return -1;
}

/* Probe-only variant — returns the kf entry's location without calling
   verify_stored_key. Used by bulk_lookup / bulk_get which defer the
   verify to a batched seg-read phase keyed by (sid, fid). False
   positives on raw hash match are filtered out by the batched verify;
   on a true match the (sid, fid, off, slot) is authoritative.

   `checked` is a compile-time constant at every call site (each caller is
   itself an always-inline impl instantiated with a literal 0 or 1), so the
   compiler keeps only one branch. Checked mode
   distinguishes a valid missing/tombstoned key (-1) from an invalid flag
   anywhere in the traversed probe chain (-2, errno=EUCLEAN); the caller owns
   the existing keyfile reader for the whole probe. Plain mode returns only
   0 / -1: it stops at the empty-slot sentinel and treats only flag 2 as a
   tombstone, handing back any other flag value as a hit. */
static inline __attribute__((always_inline)) int kf_lookup_no_verify_impl(
        SlotcaskKfHandle *kh, const uint8_t hash[16],
        uint8_t *flag_out, uint8_t *stream_id_out,
        uint16_t *file_id_out, uint32_t *offset_out,
        size_t *slot_out, const int checked) {
    if (checked) {
        size_t start = kf_slot_for(hash, kh->capacity);
        for (size_t i = 0; i < kh->capacity; i++) {
            size_t slot = (start + i) % kh->capacity;
            const SlotcaskKfEntry *entry = &kh->map[slot];
            uint8_t flag = __atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE);
            if (!flag) return -1;
            if (flag != 1 && flag != 2) { errno = EUCLEAN; return -2; }
            if (memcmp(entry->hash, hash, 16)) continue;
            if (flag == 2) return -1;
            *flag_out = flag; *stream_id_out = entry->stream_id;
            *file_id_out = entry->file_id; *offset_out = entry->offset;
            *slot_out = slot; return 0;
        }
        return -1;
    }
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    size_t slot = kf_probe_next(&it);
    if (slot == (size_t)-1) return -1;
    SlotcaskKfEntry *e = &kh->map[slot];
    if (e->flag == 2) return -1;          /* tombstone */
    *flag_out = e->flag;
    *stream_id_out = e->stream_id;
    *file_id_out = e->file_id;
    *offset_out = e->offset;
    *slot_out = slot;
    return 0;
}

/* Variant of kf_lookup that ALSO returns the slot index it found the entry
   at. The bulk primitives use this so Phase 4 (kf_repoint) and Phase 2
   (kf_tombstone) can skip re-probing — under a held kf wrlock the slot
   index from Phase 1a is still authoritative. */
static int kf_lookup_with_slot(SlotcaskKfHandle *kh, const uint8_t hash[16],
                                const void *key, size_t klen,
                                const char *data_dir,
                                uint8_t *flag_out, uint8_t *stream_id_out,
                                uint16_t *file_id_out, uint32_t *offset_out,
                                size_t *slot_out) {
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    size_t slot;
    while ((slot = kf_probe_next(&it)) != (size_t)-1) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag == 2) return -1;
        int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                   e->offset, key, klen);
        if (km < 0) return -2;   /* stored record unreadable */
        if (km == 1) {
            *flag_out = e->flag;
            *stream_id_out = e->stream_id;
            *file_id_out = e->file_id;
            *offset_out = e->offset;
            *slot_out = slot;
            return 0;
        }
    }
    return -1;
}

/* Deferred-verify variant for bulk delete planning: walk the chain and
   collect flag==1 hash-matching candidate slots WITHOUT reading segments
   (hash collisions cannot be resolved until the stored key is compared,
   so candidates are returned in chain order; the caller verifies them in
   batches — one segcache handle per file — and takes the first verified
   candidate per key, which is exactly what the inline walk would pick).
   Empty and tombstone slots stop the walk exactly like
   kf_lookup_with_slot. Returns the candidate count. */
static int kf_collect_live_candidates(SlotcaskKfHandle *kh,
                                      const uint8_t hash[16],
                                      size_t *out_slots, int max) {
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    int n = 0;
    size_t slot;
    while ((slot = kf_probe_next(&it)) != (size_t)-1 && n < max) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag == 0 || e->flag == 2) break;
        if (memcmp(e->hash, hash, sizeof(e->hash)) == 0)
            out_slots[n++] = slot;
    }
    return n;
}

/* Direct kf_repoint at a known slot — skips probe + verify since the
   caller (bulk primitive Phase 4) already holds the wrlock that was
   acquired BEFORE the kf_lookup_with_slot call, so the slot is still
   authoritative. The on-disk state stays self-consistent on crash via
   the same 8-byte store kf_repoint uses (a pwrite on the window-commit
   path; readers are excluded by the kf lock, see kfcache_acquire_ex). */
static inline void kf_repoint_at_slot(SlotcaskKfHandle *kh, size_t slot,
                                       uint8_t new_stream_id,
                                       uint16_t new_file_id,
                                       uint32_t new_offset) {
    SlotcaskKfEntry *e = &kh->map[slot];
    union {
        struct {
            uint8_t  flag;
            uint8_t  stream_id;
            uint16_t file_id;
            uint32_t offset;
        } parts;
        uint64_t u64;
    } combo;
    combo.parts.flag = 1;
    combo.parts.stream_id = new_stream_id;
    combo.parts.file_id = new_file_id;
    combo.parts.offset = new_offset;
    if (kf_pw_ok(kh))
        kf_pwrite_at(kh, kf_slot_off(slot) + 16, &combo.u64, sizeof combo.u64);
    else
        __atomic_store_n((uint64_t *)((uint8_t *)e + 16), combo.u64,
                         __ATOMIC_RELEASE);
}

/* Direct tombstone at a known slot — see kf_repoint_at_slot rationale.
   Bumps the header's deleted counter; total is unchanged (the slot was
   already counted as non-empty when it was inserted). */
static inline void kf_tombstone_at_slot(SlotcaskKfHandle *kh, size_t slot) {
    if (kf_pw_ok(kh)) {
        const uint8_t two = 2;
        if (kf_pwrite_at(kh, kf_slot_off(slot) + 16, &two, 1) != 0) return;
    } else {
        kh->map[slot].flag = 2;
    }
    if (kh->hdr) kf_hdr_set_deleted(kh, kh->hdr->deleted + 1);
}

/* ── Marker record readers (shared by forward and abort recovery) ── */

static int seg_write_flag_durable(const char *data_dir, uint8_t stream_id,
                                  uint16_t file_id, uint32_t offset,
                                  uint8_t flag);

static int kf_marker_replay_upsert_entry_locked(const char *eff_root,
        const char *object, const char *data_dir, int kf_shard,
        void *kh_opaque, const KfMarkerSlot *marker);

/* A private copy of one live segment record. No segment-cache lock is held
   once it is read: replay updates indexes from it, which takes bitmap locks,
   and other paths take a segment lock while holding a bitmap lock. */
typedef struct {
    uint8_t *bytes;     /* key followed by value */
    const uint8_t *key;
    const uint8_t *value;
    uint8_t hash[16];
    uint16_t klen;
    uint32_t vlen;
    uint8_t hdr2;       /* segment header byte 19 (generation) */
} MarkerRecord;

static void marker_record_destroy(MarkerRecord *record) {
    if (record) free(record->bytes);
    if (record) memset(record, 0, sizeof(*record));
}

static int marker_record_read_live(const char *data_dir, uint8_t stream_id,
        uint16_t file_id, uint32_t offset, MarkerRecord *out) {
    char path[PATH_MAX];
    SlotcaskSegHandle handle;
    const uint8_t *record;

    if (!data_dir || !out) { errno = EINVAL; return -1; }
    memset(out, 0, sizeof(*out));
    seg_path_for(path, data_dir, stream_id, file_id);
    if (segcache_acquire(&handle, path, 0, 0) != 0) return -1;
    if (!seg_rec_extent_ok(handle.map, handle.map_size, offset)) {
        segcache_release(&handle);
        errno = EILSEQ;
        return -1;
    }
    record = handle.map + offset;
    if (__atomic_load_n(&record[18], __ATOMIC_ACQUIRE) != 1) {
        segcache_release(&handle);
        errno = EILSEQ;
        return -1;
    }
    memcpy(out->hash, record, sizeof(out->hash));
    out->klen = seg_rec_klen(record);
    out->vlen = seg_rec_vlen(record);
    out->hdr2 = record[19];
    size_t len = (size_t)out->klen + out->vlen;
    out->bytes = malloc(len ? len : 1);
    if (!out->bytes) {
        segcache_release(&handle);
        memset(out, 0, sizeof(*out));
        errno = ENOMEM;
        return -1;
    }
    memcpy(out->bytes, record + 24, len);
    segcache_release(&handle);
    out->key = out->bytes;
    out->value = out->bytes + out->klen;
    return 0;
}

static int read_marker_old_live(const char *data_dir,
        const KfMarkerSlot *marker_in, MarkerRecord *out) {
    if (!marker_in) { errno = EILSEQ; return -1; }
    KfMarkerSlot ms_al;
    memcpy(&ms_al, marker_in, sizeof(ms_al)); /* may be unaligned: KFM2 entry stride is 54B */
    const KfMarkerSlot *marker = &ms_al;
    if (!marker->has_old) { errno = EILSEQ; return -1; }
    return marker_record_read_live(data_dir, marker->old_stream_id,
                                   marker->old_file_id, marker->old_offset,
                                   out);
}

static int read_marker_new_live(const char *data_dir,
        const KfMarkerSlot *marker_in, MarkerRecord *out) {
    if (!marker_in) { errno = EILSEQ; return -1; }
    KfMarkerSlot ms_al;
    memcpy(&ms_al, marker_in, sizeof(ms_al)); /* may be unaligned: KFM2 entry stride is 54B */
    const KfMarkerSlot *marker = &ms_al;
    if (marker->op == KF_MARKER_OP_DELETE) {
        errno = EILSEQ;
        return -1;
    }
    return marker_record_read_live(data_dir, marker->new_stream_id,
                                   marker->new_file_id, marker->new_offset,
                                   out);
}

/* Probe a segment record's flag byte without requiring it to be live.
   Returns 1 if tombstoned (flag==2), 0 if live (flag==1), -1 on I/O error
   or a flag value that means the record was never fully written. Used by
   the idempotent-redo paths: an abort redo or delete forward-replay redo
   can find the segment state already advanced by a prior partial run. */
static int marker_record_tombstoned(const char *data_dir, uint8_t stream_id,
                                    uint16_t file_id, uint32_t offset) {
    char path[PATH_MAX];
    SlotcaskSegHandle h;
    int rc;

    seg_path_for(path, data_dir, stream_id, file_id);
    if (segcache_acquire(&h, path, 0, 0) != 0) return -1;
    if ((size_t)offset + 19 > h.map_size) {
        segcache_release(&h);
        errno = EILSEQ;
        return -1;
    }
    rc = (int)__atomic_load_n(&h.map[offset + 18], __ATOMIC_ACQUIRE);
    segcache_release(&h);
    return rc == 2 ? 1 : (rc == 1 ? 0 : -1);
}

/* Peek a segment record's raw flag byte, distinguishing flag==0 (staged,
   never activated) from a genuine I/O/acquire failure -- unlike
   marker_record_tombstoned, which folds both into -1. The upsert
   forward-replay path needs this distinction to complete a crash that
   landed between marker publication (M) and activation (A): flag==0 there
   is a valid, recoverable state, not corruption. */
static int seg_peek_flag(const char *data_dir, uint8_t stream_id,
                         uint16_t file_id, uint32_t offset) {
    char path[PATH_MAX];
    SlotcaskSegHandle h;
    int rc;

    seg_path_for(path, data_dir, stream_id, file_id);
    if (segcache_acquire(&h, path, 0, 0) != 0) return -1;
    if ((size_t)offset + 19 > h.map_size) {
        segcache_release(&h);
        errno = EILSEQ;
        return -1;
    }
    rc = (int)__atomic_load_n(&h.map[offset + 18], __ATOMIC_ACQUIRE);
    segcache_release(&h);
    return rc;
}

/* Reconcile one index entry to match the durable record state. Pass
   exactly one of OLD/NEW for a forward insert (new only) or forward
   delete (old only); both for a forward update; both, swapped, for an
   abort of an update; new only for an abort of an insert. A NULL record
   is never passed to build_index_key_from_record_into. */
static int kf_marker_apply_recovery_diff(const char *eff_root,
        const char *object, int kf_shard, uint32_t kf_slot,
        const MarkerRecord *old_record, const MarkerRecord *new_record) {
    char err_buf[256] = {0};
    const MarkerRecord *identity = new_record ? new_record : old_record;

    if (!identity) { errno = EINVAL; return -1; }
    if (!g_recovery_index_diff_fn) return 0;
    errno = 0;
    int rc = g_recovery_index_diff_fn(eff_root, object, kf_shard, kf_slot,
        identity->hash,
        old_record ? old_record->value : NULL,
        old_record ? old_record->vlen : 0,
        old_record ? old_record->hdr2 : 0,
        new_record ? new_record->value : NULL,
        new_record ? new_record->vlen : 0,
        new_record ? new_record->hdr2 : 0, err_buf, sizeof(err_buf));
    if (rc != 0) {
        int err = errno ? errno : EIO;
        btheal_quarantine_object(eff_root, object,
                                 "index replay of a committed write failed", err);
        errno = err;
    }
    return rc;
}

/* The kf slot named by a delete marker must still hold the exact OLD
   record the marker describes. Anything else — slot reuse by another key,
   a different record at the slot, a tombstone — is corrupt evidence and
   fails closed (Gap B: only a live exact-match record passes here). */
static int kf_marker_verify_kf_old_at_slot(SlotcaskKfHandle *kh,
        size_t expected_slot, const MarkerRecord *old_record,
        const KfMarkerSlot *marker, const char *data_dir) {
    uint8_t flag, stream_id;
    uint16_t file_id;
    uint32_t offset;
    size_t found_slot;

    if (!kh || !old_record || !marker ||
        kf_lookup_with_slot(kh, old_record->hash, old_record->key,
                            old_record->klen, data_dir, &flag, &stream_id,
                            &file_id, &offset, &found_slot) != 0 ||
        found_slot != expected_slot || flag != 1 ||
        stream_id != marker->old_stream_id || file_id != marker->old_file_id ||
        offset != marker->old_offset) {
        errno = EILSEQ;
        return -1;
    }
    return 0;
}

/* True when the kf entry at `expected_slot` is the live entry for this
   record's key (whatever segment location it currently names). Used by the
   update replay, where the entry may legitimately name either the OLD or the
   already-repointed NEW location. */
static int kf_marker_verify_kf_key_at_slot(SlotcaskKfHandle *kh,
        size_t expected_slot, const MarkerRecord *record,
        const char *data_dir) {
    uint8_t flag, stream_id;
    uint16_t file_id;
    uint32_t offset;
    size_t found_slot;
    if (!kh || !record ||
        kf_lookup_with_slot(kh, record->hash, record->key, record->klen,
                            data_dir, &flag, &stream_id, &file_id, &offset,
                            &found_slot) != 0 ||
        found_slot != expected_slot || flag != 1) {
        errno = EILSEQ;
        return -1;
    }
    return 0;
}

/* Forward delete replay: remove OLD from the indexes, verify then
   durably tombstone its kf slot, durably tombstone the OLD segment
   record, clear the marker. Every step is idempotent, so a crash
   mid-replay can restart safely (Gap B, approved: a prior partial run
   that already tombstoned the kf slot or the segment completes as 0). */
static int kf_marker_replay_delete_entry_locked(const char *eff_root,
        const char *object, const char *data_dir, int kf_shard,
        SlotcaskKfHandle *kh, const KfMarkerSlot *marker_in) {
    MarkerRecord old_rec = {0};
    int rc = -1;
    KfMarkerSlot ms_al;
    memcpy(&ms_al, marker_in, sizeof(ms_al)); /* may be unaligned: KFM2 entry stride is 54B */
    const KfMarkerSlot *marker = &ms_al;

    if (!kf_marker_op_valid(marker) || marker->op != KF_MARKER_OP_DELETE)
        goto out;
    /* The marker is authenticated by its checksum, but its physical slot is
       still untrusted on-disk input.  Validate it before any recovery diff
       can use it as an array index. */
    if (marker->kf_slot >= kh->capacity) {
        errno = EILSEQ;
        goto out;
    }
    if (read_marker_old_live(data_dir, marker, &old_rec) != 0) {
        /* Segment already tombstoned by a prior partial replay: complete
           only if the kf slot is tombstoned too — the forward delete then
           fully committed and only the marker clear remains. */
        int tomb = marker_record_tombstoned(data_dir, marker->old_stream_id,
                                            marker->old_file_id,
                                            marker->old_offset);
        if (tomb == 1 && marker->kf_slot < kh->capacity &&
            kh->map[marker->kf_slot].flag == 2 &&
            seg_write_flag_durable(data_dir, marker->old_stream_id,
                                   marker->old_file_id,
                                   marker->old_offset, 2) == 0)
            rc = 0;
        goto out;
    }
    if (kf_marker_apply_recovery_diff(eff_root, object, kf_shard,
                                      marker->kf_slot, &old_rec, NULL) != 0)
        goto out;
    if (kf_marker_verify_kf_old_at_slot(kh, marker->kf_slot, &old_rec,
                                        marker, data_dir) != 0) {
        /* Gap B (approved): verify failed because a prior partial replay
           already tombstoned the kf slot. Complete the pending segment
           tombstone, then clear. A different live record at the slot
           (slot reuse) or genuine I/O errors still fail closed. */
        if (marker->kf_slot < kh->capacity &&
            kh->map[marker->kf_slot].flag == 2) {
            size_t tomb_slot = marker->kf_slot;
            kf_redirty_locked(kh, tomb_slot, 1);
            if (kfcache_sync_slots_locked(kh, &tomb_slot, 1, 1) != 0 ||
                seg_write_flag_durable(data_dir, marker->old_stream_id,
                                       marker->old_file_id,
                                       marker->old_offset, 2) != 0)
                goto out;
            rc = 0;
        }
        goto out;
    }
    size_t slot = marker->kf_slot;
    kf_tombstone_at_slot(kh, slot);
    if (kfcache_sync_slots_locked(kh, &slot, 1, 1) != 0 ||
        seg_write_flag_durable(data_dir, marker->old_stream_id,
                               marker->old_file_id, marker->old_offset, 2) != 0)
        goto out;
    rc = 0;
out:
    marker_record_destroy(&old_rec);
    return rc;
}

/* Reconcile one marker entry while the shard writer lock is held.  Clearing
   is deliberately owned by the caller: a batch marker contains many entries
   and must never remove the unrelated single-marker filename. */
static int kf_marker_replay_entry_locked(const char *eff_root,
        const char *object, const char *data_dir, int kf_shard,
        void *kh_opaque, const KfMarkerSlot *marker_in) {
    SlotcaskKfHandle *kh = (SlotcaskKfHandle *)kh_opaque;
    KfMarkerSlot ms_al;
    memcpy(&ms_al, marker_in, sizeof(ms_al)); /* may be unaligned: KFM2 entry stride is 54B */
    const KfMarkerSlot *marker = &ms_al;

    if (!kh || !kh->writer || !kf_marker_op_valid(marker)) {
        errno = EILSEQ;
        return -1;
    }
    /* Inserts may carry UINT32_MAX until replay derives the physical slot;
       deletes and updates must always name an existing slot. */
    if (marker->op == KF_MARKER_OP_DELETE ||
        (marker->op == KF_MARKER_OP_UPSERT && marker->has_old)) {
        if (marker->kf_slot >= kh->capacity) {
            errno = EILSEQ;
            return -1;
        }
    } else if (marker->kf_slot != UINT32_MAX &&
               marker->kf_slot >= kh->capacity) {
        errno = EILSEQ;
        return -1;
    }
    if (marker->op == KF_MARKER_OP_DELETE)
        return kf_marker_replay_delete_entry_locked(eff_root, object,
                                                     data_dir, kf_shard, kh,
                                                     marker);
    return kf_marker_replay_upsert_entry_locked(eff_root, object, data_dir,
                                                 kf_shard, kh, marker);
}
static int kf_marker_replay_upsert_entry_locked(const char *eff_root, const char *object,
                                         const char *data_dir, int kf_shard,
                                         void *kh_opaque, const KfMarkerSlot *marker_in) {
    SlotcaskKfHandle *kh = (SlotcaskKfHandle *)kh_opaque;
    MarkerRecord new_rec = {0}, old_rec = {0};
    KfMarkerSlot ms_al;
    memcpy(&ms_al, marker_in, sizeof(ms_al)); /* may be unaligned: KFM2 entry stride is 54B */
    const KfMarkerSlot *marker = &ms_al;
    int rc = -1;

    if (!kh || !kh->writer || !marker || marker->op == KF_MARKER_OP_DELETE ||
        !data_dir) {
        errno = EILSEQ;
        return -1;
    }

    /* Replay never clears a marker on the strength of bytes it did not sync:
       a live flag, a placed slot or a tombstone found already in place may
       exist only in page cache after a failed sync.

       Step 0: a crash between marker publication (M) and activation (A)
       leaves the NEW payload durably written (P) but still flag==0
       (staged, not yet live) -- read_marker_new_live below requires
       flag==1 and would otherwise fail this replay closed permanently on
       a state that is fully recoverable. Complete the interrupted
       activation now, mirroring bulk_activate_new_payloads_locked's
       durable flip+sync, before proceeding as if A had already run. */
    {
        int new_flag = seg_peek_flag(data_dir, marker->new_stream_id,
                                     marker->new_file_id, marker->new_offset);
        if (new_flag == 0 || new_flag == 1) {
            if (seg_write_flag_durable(data_dir, marker->new_stream_id,
                                       marker->new_file_id,
                                       marker->new_offset, 1) != 0)
                return -1;
        } else {
            /* Tombstoned or unreadable -- not a valid forward-replay state
               for the NEW payload; fail closed. */
            errno = EILSEQ;
            return -1;
        }
    }

    /* Step 1: read new record from segment (verifies the live flag). */
    if (read_marker_new_live(data_dir, marker, &new_rec) != 0) return -1;

    /* Step 2: if update, copy the old record; old_value is read by the
       index-diff call in steps 4-5 below. */
    if (marker->has_old && read_marker_old_live(data_dir, marker,
                                                &old_rec) != 0) {
        /* Gap C (approved): the OLD record is already tombstoned because a
           prior run's T phase (tombstone-old) durably completed before
           crashing during the C-phase marker-clear -- the whole update (A,
           I, K, T) already succeeded live, including the index diff in
           steps 4-5 below, and only marker cleanup remains. Confirm via the
           kf slot already repointed to NEW before treating this as done;
           anything else (slot still pointing elsewhere, or a genuinely
           unreadable/corrupt OLD record) still fails closed. */
        int tomb = marker_record_tombstoned(data_dir, marker->old_stream_id,
                                            marker->old_file_id,
                                            marker->old_offset);
        if (tomb == 1 && marker->kf_slot < kh->capacity &&
            kh->map[marker->kf_slot].flag == 1 &&
            kh->map[marker->kf_slot].stream_id == marker->new_stream_id &&
            kh->map[marker->kf_slot].file_id == marker->new_file_id &&
            kh->map[marker->kf_slot].offset == marker->new_offset &&
            seg_write_flag_durable(data_dir, marker->old_stream_id,
                                   marker->old_file_id,
                                   marker->old_offset, 2) == 0)
            rc = 0;
        goto out;
    }

    /* Step 3: establish/sync kf mapping. resolved_kf_slot is the physical
       slot the record now lives at — for updates this is marker->kf_slot
       unchanged; for inserts it's only known after kf_put_new (or after
       the idempotent-replay lookup below finds it already present). Index
       reconciliation (steps 4-5) addresses records by physical slot, same
       as the live-write pre_commit path, so this must be the real slot. */
    int step3_rc = 0;
    size_t resolved_kf_slot = (size_t)marker->kf_slot;
    if (marker->has_old) {
        /* Update: repoint to new record. */
        size_t slot = (size_t)marker->kf_slot;
        if (marker->kf_slot >= kh->capacity ||
            kf_marker_verify_kf_key_at_slot(kh, slot, &new_rec, data_dir) != 0) {
            /* The slot must still hold THIS key (at its old or new
               location); anything else means the marker's slot number is
               stale and must not be written. */
            step3_rc = -1;
        } else {
            kf_repoint_at_slot(kh, slot, marker->new_stream_id,
                              marker->new_file_id, marker->new_offset);
            size_t slots[] = { slot };
            if (kfcache_sync_slots_locked(kh, slots, 1, 0) != 0) step3_rc = -1;
        }
    } else {
        /* Insert: place the new record into kf if it isn't already there
           (idempotent — a prior partial replay may have already inserted
           it before crashing again). Re-derive hash/key from the segment
           record itself rather than trusting a stale kf_slot hint, since
           a resplit between the original write and this replay can move
           slots. */
        uint16_t klen2 = new_rec.klen;
        const uint8_t *key2 = new_rec.key;

        uint8_t flag_out; uint8_t stream_out; uint16_t file_out;
        uint32_t off_out; size_t existing_slot;
        int found = (kf_lookup_with_slot(kh, new_rec.hash, key2, klen2, data_dir,
                                         &flag_out, &stream_out, &file_out,
                                         &off_out, &existing_slot) == 0);
        if (!found) {
            size_t used_delta = 0, out_slot = 0;
            if (marker->kf_slot != UINT32_MAX) {
                /* Bulk markers persist the exact slot selected before
                   index apply.  Do not re-probe here: a recovery-time
                   resplit could otherwise move the kf record while its
                   already-durable bitmap bit still names the old slot. */
                if (marker->kf_slot >= kh->capacity) {
                    step3_rc = -1;
                } else if (kh->map[marker->kf_slot].flag == 1 &&
                           memcmp(kh->map[marker->kf_slot].hash,
                                  new_rec.hash, 16) == 0 &&
                           kh->map[marker->kf_slot].stream_id ==
                               marker->new_stream_id &&
                           kh->map[marker->kf_slot].file_id ==
                               marker->new_file_id &&
                           kh->map[marker->kf_slot].offset ==
                               marker->new_offset) {
                    /* ENG-4: the planned slot already holds THIS record —
                       its K store landed (its probe from the hash start
                       stopped at an earlier flag==0 slot on the chain,
                       so the lookup above never reached it) but the
                       marker was never cleared. Accept it as already
                       committed with the same identity guard
                       kf_commit_planned_slot's re-entry check uses;
                       SlotcaskKfEntry carries no key bytes, so no key
                       I/O is needed or done. Any OTHER live occupant
                       still fails closed below.
                       Header counts: this branch books nothing. A torn
                       writeback (slot page written back, header page 0
                       not, or the mirror case) is healed because both
                       replay drivers recount the shard's header from its
                       slots before replaying the first marker
                       (kf_recount_header_locked), so every branch here
                       books against exact counters.
                       Durability: the slot may still be dirty in the mmap
                       (the K flush that should have synced it failed and
                       retained this marker), and the caller clears the
                       marker right after replay — so sync slot + header
                       here exactly like the branches around this one. */
                    resolved_kf_slot = (size_t)marker->kf_slot;
                    size_t own_slots[] = { resolved_kf_slot };
                    kf_redirty_locked(kh, resolved_kf_slot, 1);
                    if (kfcache_sync_slots_locked(kh, own_slots, 1, 1) != 0)
                        step3_rc = -1;
#ifdef TEST_BUILD
                    else
                        bulk_barrier_seq_log(BULK_BARRIER_SEQ_OWN_SLOT_SYNC);
#endif
                } else if (kh->map[marker->kf_slot].flag == 1) {
                    step3_rc = -1;
                } else {
                    KfInsertPlan replay_plan = {
                        .target_slot = marker->kf_slot,
                        .reused_tomb = kh->map[marker->kf_slot].flag == 2,
                        .key = key2,
                        .klen = klen2,
                    };
                    memcpy(replay_plan.hash, new_rec.hash,
                           sizeof(replay_plan.hash));
                    kf_commit_planned_slot(kh, &replay_plan,
                                           marker->new_stream_id,
                                           marker->new_file_id,
                                           marker->new_offset,
                                           &used_delta, &out_slot);
                    size_t slots[] = { out_slot };
                    if (kfcache_sync_slots_locked(kh, slots, 1, 1) != 0)
                        step3_rc = -1;
                    resolved_kf_slot = out_slot;
                }
            } else {
                char keybuf[1024];
                if (klen2 > sizeof(keybuf)) {
                    step3_rc = -1;
                } else {
                    memcpy(keybuf, key2, klen2);
                    if (kf_put_new(NULL, kh, new_rec.hash, marker->new_stream_id,
                                   marker->new_file_id, marker->new_offset,
                                   keybuf, klen2, data_dir, &used_delta, &out_slot) != 0) {
                        step3_rc = -1;
                    } else {
                        size_t slots[] = { out_slot };
                        if (kfcache_sync_slots_locked(kh, slots, 1, 1) != 0) step3_rc = -1;
                        resolved_kf_slot = out_slot;
                    }
                }
            }
        } else {
            resolved_kf_slot = existing_slot;
            size_t slots[] = { existing_slot };
            kf_redirty_locked(kh, existing_slot, 1);
            if (kfcache_sync_slots_locked(kh, slots, 1, 1) != 0) step3_rc = -1;
        }
    }

    /* Gate/recovery replay of the K-equivalent kf-slot write shares the same
       fault-injection phase as the live coordinator's K barrier: a sticky
       test fault must defeat every path that durably lands a kf slot, not
       just the coordinator's own inline retry, or a "stays pending across
       every subsequent call" scenario would be unreachable in tests. */
    if (step3_rc == 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_K))
        step3_rc = -1;

    if (step3_rc != 0) goto out;

    /* Steps 4-5: reconcile index state via the registered recovery
       callback. slotcask.c stays decoupled from schema/index logic (owned
       by storage.c) — see g_recovery_index_diff_fn in shard_db_internal.h.
       NULL registration is a no-op, for kf-layer-only test builds. Old/new
       records are explicit and nullable, so the recovery callback never
       receives a NULL value buffer. */
    if (kf_marker_apply_recovery_diff(eff_root, object, kf_shard,
                                      (uint32_t)resolved_kf_slot,
                                      marker->has_old ? &old_rec : NULL,
                                      &new_rec) != 0)
        goto out;

    /* T-equivalent: this branch means the crash happened before the live
       coordinator's own T step ran (OLD was still live, not the
       already-tombstoned Gap-C case above) -- replay must still converge
       to the same terminal state the live path would have reached, or the
       OLD record is left permanently live (duplicate-record hazard, and a
       resource leak since its capacity is never returned to the pool).
       Pool reclaim is intentionally NOT done here: this function runs both
       from the live gate (kf_shard_marker_gate, where a SlotcaskDb exists)
       and from the pre-open startup sweep (marker_recovery_sweep_object,
       which runs before slotcask_open and has no live SlotcaskDb/free-pool
       to push into). Durably marking flag=2 is sufficient either way --
       slotcask_open's pool-rebuild scan (slotcask_pool_rebuild_worker)
       unconditionally sweeps every flag==2 kf entry into the free pool on
       next open, and by then every marker has already resolved (the
       startup sweep runs to completion before slotcask_open proceeds), so
       there is no premature-reuse risk in deferring reclaim that far. */
    if (marker->has_old && seg_write_flag_durable(data_dir, marker->old_stream_id,
                                                   marker->old_file_id,
                                                   marker->old_offset, 2) != 0)
        goto out;
    rc = 0;
out:
    marker_record_destroy(&old_rec);
    marker_record_destroy(&new_rec);
    return rc;
}

/* Clean shutdown flag — written at graceful stop, unlinked at startup.
   Presence means previous shutdown was clean; absence means unclean (needs recovery). */
int clean_flag_write(const char *data_dir) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/.shard-db.clean", data_dir);
    int fd = open_shed(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    int sync_rc0 = shard_fsync(fd);
    int close_rc0 = close(fd);
    if (sync_rc0 != 0 || close_rc0 != 0) {
        (void)unlink(path);
        (void)fsync_dir(data_dir);
        return -1;
    }
    fd = open_shed(data_dir, O_RDONLY | O_DIRECTORY);
    if (fd < 0) {
        (void)unlink(path);
        (void)fsync_dir(data_dir);
        return -1;
    }
    int sync_rc = shard_fsync(fd);
    int close_rc = close(fd);
    if (sync_rc != 0 || close_rc != 0) {
        (void)unlink(path);
        (void)fsync_dir(data_dir);
        return -1;
    }
    return 0;
}

int clean_flag_exists(const char *data_dir) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/.shard-db.clean", data_dir);
    return (access(path, F_OK) == 0) ? 1 : 0;
}

int clean_flag_remove(const char *data_dir) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/.shard-db.clean", data_dir);
    if (unlink(path) != 0 && errno != ENOENT) return -1;
    /* Fsync dir after unlink, including the no-op ENOENT case. */
    int fd = open_shed(data_dir, O_RDONLY | O_DIRECTORY);
    if (fd < 0) return -1;
    int sync_rc = shard_fsync(fd);
    int close_rc = close(fd);
    return sync_rc == 0 && close_rc == 0 ? 0 : -1;
}

/* KFM2 marker I/O. */

/* ── Exact marker identity (MarkerRef) ──
 * Nonce-bearing publication names make (shard, batch_id) insufficient
 * identity, so every gate/startup/clear consumer works on the exact path
 * returned by readdir — filenames are never reconstructed from numeric
 * IDs. MarkerRef.nonce is zero only for the legacy (pre-nonce) filename,
 * which remains recognized so a binary upgrade never orphans an older
 * retained intent. */
typedef struct {
    int      kf_shard;
    uint32_t batch_id;
    uint64_t nonce;                 /* zero only for the legacy filename */
    char     path[PATH_MAX];         /* exact path returned by readdir */
} MarkerRef;

static int marker_ref_cmp(const void *ap, const void *bp) {
    const MarkerRef *a = ap, *b = bp;
    if (a->batch_id != b->batch_id)
        return (a->batch_id > b->batch_id) - (a->batch_id < b->batch_id);
    if (a->nonce != b->nonce)
        return (a->nonce > b->nonce) - (a->nonce < b->nonce);
    return strcmp(a->path, b->path);
}

static int marker_ref_from_name(const char *kf_dir, const char *name,
                                MarkerRef *out) {
    int used = 0;
    unsigned shard = 0, batch = 0;
    unsigned long long nonce = 0;
    int ok = sscanf(name, "%x_batch_%u_%16llx_marker.dat%n",
                    &shard, &batch, &nonce, &used) == 3 &&
             used == (int)strlen(name);
    if (!ok) {
        used = 0;
        ok = sscanf(name, "%x_batch_%u_marker.dat%n",
                    &shard, &batch, &used) == 2 &&
             used == (int)strlen(name);
        nonce = 0;
    }
    if (!ok || shard >= MAX_SPLITS) return 1;
    int n = snprintf(out->path, sizeof(out->path), "%s/%s", kf_dir, name);
    if (n < 0 || (size_t)n >= sizeof(out->path)) {
        errno = ENAMETOOLONG;
        return -1;
    }
    out->kf_shard = (int)shard;
    out->batch_id = (uint32_t)batch;
    out->nonce = (uint64_t)nonce;
    return 0;
}

static int marker_tmp_name_valid(const char *name, int *out_shard) {
    int used = 0;
    unsigned shard = 0, batch = 0, pid = 0;
    unsigned long long nonce = 0, tmpnonce = 0;
    if (sscanf(name, "%x_batch_%u_%16llx_marker.dat.tmp.%u.%llu%n",
               &shard, &batch, &nonce, &pid, &tmpnonce, &used) == 5 &&
        used == (int)strlen(name)) {
        if (out_shard) *out_shard = (int)shard;
        return 1;
    }
    used = 0;
    if (sscanf(name, "%x_batch_%u_marker.dat.tmp.%u.%llu%n",
               &shard, &batch, &pid, &tmpnonce, &used) == 4 &&
        used == (int)strlen(name)) {
        if (out_shard) *out_shard = (int)shard;
        return 1;
    }
    return 0;
}

/* Scan kf_dir for final marker files. cleanup_temps also removes
 * recognised publication temporaries (inert pre-M debris) — but only for
 * wanted_shard (or all shards when wanted_shard < 0, i.e. startup): under
 * per-shard pipelining another request may hold a different shard's gate
 * with a publication temp in flight, and sweeping across shards would
 * unlink a live temp and fail its link() with ENOENT. An unlink error
 * fails the scan. Unrecognised marker-namespace files fail closed with
 * EILSEQ. Duplicate identity fails closed. */
/* The shard's slot marker as a ref: 0 = valid active marker (ref filled),
   1 = none (absent, cleared, torn, inert), -1 = error. */
static int marker_slot_ref_load(const char *kf_dir, int shard, MarkerRef *ref) {
    char spath[PATH_MAX];
    MarkerSlotHdr sh_hdr;
    uint8_t *sb = NULL;
    if (marker_slot_path(kf_dir, shard, spath) != 0) return -1;
    int vr = marker_slot_read_valid(spath, &sh_hdr, &sb);
    free(sb);
    if (vr != 0) return vr;
    memset(ref, 0, sizeof(*ref));
    ref->kf_shard = shard;
    ref->batch_id = sh_hdr.batch_id;
    ref->nonce = KMSL_NONCE;
    snprintf(ref->path, sizeof(ref->path), "%s", spath);
    return 0;
}

static int marker_refs_scan(const char *kf_dir, int wanted_shard,
                            int cleanup_temps,
                            MarkerRef **out_refs, size_t *out_n) {
    DIR *d = NULL;
    MarkerRef *refs = NULL;
    size_t n = 0, cap = 0;
    int rc = -1;
    *out_refs = NULL;
    *out_n = 0;
    d = opendir_shed(kf_dir);
    if (!d) return errno == ENOENT ? 0 : -1;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        MarkerRef ref;
        int prc;
        size_t dnl = strlen(de->d_name);
        if (dnl > 3 && strcmp(de->d_name + dnl - 3, ".mk") == 0) {
            /* Per-shard marker slot: a ref only while it holds a valid active
               intent. Empty/cleared/torn slots are inert. */
            unsigned sh = 0;
            int used = 0;
            if (sscanf(de->d_name, "%x.mk%n", &sh, &used) != 1 ||
                used != (int)dnl || sh >= MAX_SPLITS)
                continue;
            if (wanted_shard >= 0 && (int)sh != wanted_shard) continue;
            /* Only the canonical %03x.mk spelling names a slot; aliases
               (A.mk, 0x00a.mk) would duplicate the ref's identity. */
            char canon[32];
            snprintf(canon, sizeof(canon), "%03x.mk", sh);
            if (strcmp(canon, de->d_name) != 0) continue;
            int sr = marker_slot_ref_load(kf_dir, (int)sh, &ref);
            if (sr < 0) goto out;
            if (sr > 0) continue;
            prc = 0;
        } else {
            prc = marker_ref_from_name(kf_dir, de->d_name, &ref);
        }
        if (prc < 0) goto out;
        if (prc > 0) {
            int tmp_shard = -1;
            if (marker_tmp_name_valid(de->d_name, &tmp_shard)) {
                if (!cleanup_temps) continue;
                if (wanted_shard >= 0 && tmp_shard != wanted_shard)
                    continue;
                char tmp_path[PATH_MAX];
                int tn = snprintf(tmp_path, sizeof(tmp_path), "%s/%s",
                                  kf_dir, de->d_name);
                if (tn < 0 || (size_t)tn >= sizeof(tmp_path)) {
                    errno = ENAMETOOLONG;
                    goto out;
                }
                if (unlink(tmp_path) != 0 && errno != ENOENT) goto out;
                continue;
            }
            if (strstr(de->d_name, "_marker.dat") != NULL) {
                errno = EILSEQ;
                goto out;
            }
            continue;
        }
        if (wanted_shard >= 0 && ref.kf_shard != wanted_shard) continue;
        if (n == cap) {
            size_t next = cap ? cap * 2 : 8;
            if (next < cap || next > SIZE_MAX / sizeof(*refs)) {
                errno = EOVERFLOW;
                goto out;
            }
            MarkerRef *grown = realloc(refs, next * sizeof(*refs));
            if (!grown) goto out;
            refs = grown;
            cap = next;
        }
        refs[n++] = ref;
    }
    if (n > 1) qsort(refs, n, sizeof(*refs), marker_ref_cmp);
    for (size_t i = 1; i < n; i++) {
        if (refs[i - 1].kf_shard == refs[i].kf_shard &&
            refs[i - 1].batch_id == refs[i].batch_id &&
            refs[i - 1].nonce == refs[i].nonce) {
            errno = EILSEQ;
            goto out;
        }
    }
    *out_refs = refs;
    *out_n = n;
    refs = NULL;
    rc = 0;
out:
    free(refs);
    closedir(d);
    return rc;
}

static int kfm2_unlink_by_path(const char *path) {
    if (unlink(path) == 0 || errno == ENOENT) return 0;
    return -1;
}

static int kfm2_clear_by_path_sync(const char *path) {
#ifdef TEST_BUILD
    bulk_barrier_seq_log(BULK_BARRIER_SEQ_MARKER_CLEAR_BEGIN);
#endif
    if (marker_path_is_slot(path)) return marker_slot_clear(path);
    char dir[PATH_MAX];
    int n = snprintf(dir, sizeof(dir), "%s", path);
    if (n < 0 || (size_t)n >= sizeof(dir)) {
        errno = ENAMETOOLONG;
        return -1;
    }
    char *slash = strrchr(dir, '/');
    if (!slash) { errno = EINVAL; return -1; }
    *slash = '\0';
    if (kfm2_unlink_by_path(path) != 0) return -1;
    return fsync_dir(dir);
}

static int kfm2_read_batch_marker(const char *path,
                                  KfMarkerSlot **out_slots,
                                  size_t *out_count);

/* A replay applies index edits in place under a marker, and I1 (self-heal)
 * needs that marker to be durable before they start: otherwise a crash after
 * the edits and before the index sync can leave a torn index with no marker
 * to point at it. Marker publication can leave durability unconfirmed
 * (slot fdatasync or kf-directory fsync failed), and a marker read back from
 * the page cache after a process crash was never proven durable either.
 * Re-run both syncs; any failure keeps the marker and refuses the apply.
 * Only reached when a marker exists (failure or replay paths): the normal
 * write path adds no sync. */
#ifdef TEST_BUILD
static _Atomic int g_test_marker_durable_fail;
void slotcask_test_marker_durable_fail(int n) { atomic_store(&g_test_marker_durable_fail, n); }
#endif
static int marker_make_durable(const char *kf_dir, int kf_shard) {
#ifdef TEST_BUILD
    if (atomic_load(&g_test_marker_durable_fail) > 0) {
        atomic_fetch_sub(&g_test_marker_durable_fail, 1);
        errno = EIO;
        return -1;
    }
#endif
    char slot_path[PATH_MAX];
    int rc = 0;
    int saved = 0;
    if (marker_slot_path(kf_dir, kf_shard, slot_path) == 0) {
        int fd = open_shed(slot_path, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
        if (fd >= 0) {
            if (shard_fdatasync(fd) != 0) { rc = -1; saved = errno; }
            close(fd);
        } else if (errno != ENOENT) {
            rc = -1; saved = errno;
        }
    }
    if (fsync_dir(kf_dir) != 0) { rc = -1; if (!saved) saved = errno; }
    if (rc != 0) errno = saved ? saved : EIO;
    return rc;
}

/* Gate/startup replay of every retained marker on one shard, via exact
 * refs. kh must be a writer-acquired handle for that shard. */
static int kf_batch_marker_gate_refs(int kf_shard, SlotcaskKfHandle *kh,
                                     const char *data_dir) {
    char kf_dir[PATH_MAX], eff_root[PATH_MAX], object[256];
    MarkerRef *refs = NULL;
    size_t nrefs = 0;
    snprintf(kf_dir, sizeof(kf_dir), "%s/data/kf", data_dir);
    split_data_dir(data_dir, eff_root, sizeof(eff_root),
                   object, sizeof(object));
    /* C4: when this shard's last scan found nothing and no file marker has
       been published anywhere since (epoch unchanged), only the slot marker
       (fixed name) can exist: check it directly instead of reading the
       whole directory. */
    KfCacheEntry *ce = (kh && kh->slot >= 0) ? &g_kfcache[kh->slot] : NULL;
    uint64_t ep = atomic_load_explicit(&g_file_marker_epoch,
                                       memory_order_acquire);
    if (ce && atomic_load_explicit(&ce->marker_clean_epoch,
                                   memory_order_acquire) == ep) {
        MarkerRef one;
        int sr = marker_slot_ref_load(kf_dir, kf_shard, &one);
        if (sr < 0) return -1;
        if (sr > 0) return 0;
        refs = malloc(sizeof(*refs));
        if (!refs) return -1;
        refs[0] = one;
        nrefs = 1;
    } else if (marker_refs_scan(kf_dir, kf_shard, 1, &refs, &nrefs) != 0) {
        return -1;
    }
    int rc = 0;
    int recounted = 0;
    int made_durable = 0;
    for (size_t i = 0; i < nrefs && rc == 0; i++) {
        KfMarkerSlot *slots = NULL;
        size_t count = 0;
        int mrc = kfm2_read_batch_marker(refs[i].path, &slots, &count);
        if (mrc == 1) continue;
        if (mrc != 0) { rc = -1; break; }
        LOG_ERROR(LOG_SUB_DURABILITY,
                  "kf shard %d: retained commit marker %s; attempting "
                  "synchronous forward replay", kf_shard, refs[i].path);
        /* Counters first: replay books by actual slot state, so exact
           counters make every branch book correctly (see
           kf_recount_header_locked). Once per call. */
        if (!recounted) {
            if (kf_recount_header_locked(kh) != 0) {
                free(slots);
                rc = -1;
                break;
            }
            recounted = 1;
        }
        if (!made_durable) {
            if (marker_make_durable(kf_dir, kf_shard) != 0) {
                LOG_ERROR(LOG_SUB_DURABILITY,
                          "kf shard %d: retained marker %s could not be made "
                          "durable (%s); replay refused, marker kept",
                          kf_shard, refs[i].path, strerror(errno));
                free(slots);
                rc = -1;
                break;
            }
            made_durable = 1;
        }
        for (size_t j = 0; j < count && rc == 0; j++)
            if (kf_marker_replay_entry_locked(eff_root, object, data_dir,
                                              kf_shard, kh,
                                              &slots[j]) != 0)
                rc = -1;
        free(slots);
        if (rc == 0 && kfm2_clear_by_path_sync(refs[i].path) != 0)
            rc = -1;
    }
    free(refs);
    if (rc == 0 && ce)
        atomic_store_explicit(&ce->marker_clean_epoch, ep,
                              memory_order_release);
    return rc;
}

/* Every writer recovers retained KFM2 markers before it plans a slot or
   opens a bitmap writer handle. */
static int kf_shard_marker_gate(int kf_shard, SlotcaskKfHandle *kh,
                                const char *data_dir) {
    return kf_batch_marker_gate_refs(kf_shard, kh, data_dir);
}

/* Marker recovery sweep: scan one object's data/kf/ for retained final
 * markers and replay each to completion, grouped per shard under that
 * shard's writer handle. Recognised publication temporaries are inert
 * pre-M debris and are removed; all other marker-namespace files fail
 * closed because this release only understands KFM2 redo records.
 * Called at startup when unclean shutdown was detected, before the
 * server accepts connections. Locking: startup or an exclusively held
 * objlock (objlock_wrlock) remains valid; LIVE use (conditional-writes
 * F2 guard evaluation) is also valid with the object's SHARED objlock
 * (objlock_rdlock) held, the same registry instance pinned, and every
 * writer gate reserved via slotcask_write_reservation_begin — replay
 * acquires kfcache write handles per affected shard under the
 * reservation. Caller must hold one of those contexts for the duration.
 * Returns 0 if every marker found was replayed/cleared, -1 if any marker
 * is corrupt or fails to replay (fail-closed — operator must investigate;
 * the marker is left on disk so nothing is silently lost).
 * If out_replayed is non-NULL, it is incremented once per marker file
 * this call actually found. */
int marker_recovery_sweep_object(const char *eff_root, const char *data_dir, const char *object_name,
                                  int *out_replayed) {
    char kf_dir[PATH_MAX];
    snprintf(kf_dir, sizeof(kf_dir), "%s/data/kf", data_dir);

    MarkerRef *refs = NULL;
    size_t nrefs = 0;
    if (marker_refs_scan(kf_dir, -1, 1, &refs, &nrefs) != 0) return -1;
    int rc = 0;
    for (size_t i = 0; i < nrefs; ) {
        int shard = refs[i].kf_shard;
        size_t j = i + 1;
        while (j < nrefs && refs[j].kf_shard == shard) j++;
        if (out_replayed) *out_replayed += (int)(j - i);
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, data_dir, shard);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, 0, 1) != 0) { rc = -1; break; }
        int recounted = 0;
        int made_durable = 0;
        for (size_t k = i; k < j && rc == 0; k++) {
            KfMarkerSlot *slots = NULL;
            size_t count = 0;
            int mrc = kfm2_read_batch_marker(refs[k].path, &slots, &count);
            if (mrc == 1) continue;
            if (mrc != 0) { rc = -1; break; }
            LOG_ERROR(LOG_SUB_DURABILITY,
                      "startup: retained commit marker %s; forward replay",
                      refs[k].path);
            if (!recounted) {
                if (kf_recount_header_locked(&kh) != 0) {
                    free(slots);
                    rc = -1;
                    break;
                }
                recounted = 1;
            }
            if (!made_durable) {
                if (marker_make_durable(kf_dir, shard) != 0) {
                    LOG_ERROR(LOG_SUB_DURABILITY,
                              "startup: retained marker %s could not be made "
                              "durable (%s); replay refused, marker kept",
                              refs[k].path, strerror(errno));
                    free(slots);
                    rc = -1;
                    break;
                }
                made_durable = 1;
            }
            for (size_t x = 0; x < count && rc == 0; x++)
                if (kf_marker_replay_entry_locked(eff_root, object_name,
                                                  data_dir, shard, &kh,
                                                  &slots[x]) != 0)
                    rc = -1;
            free(slots);
            if (rc == 0 && kfm2_clear_by_path_sync(refs[k].path) != 0)
                rc = -1;
        }
        kfcache_release(&kh);
        if (rc != 0) break;
        i = j;
    }
    free(refs);
    return rc;
}

/* Non-replaying marker check for graceful shutdown. Deliberately does not
   read/verify marker contents — a corrupt marker still means "not safe to
   skip recovery next time," so mere presence of a matching final-marker
   name (nonce-bearing or legacy) is enough to answer 1. */
int object_has_pending_markers(const char *data_dir) {
    char kf_dir[PATH_MAX];
    snprintf(kf_dir, sizeof(kf_dir), "%s/data/kf", data_dir);
    MarkerRef *refs = NULL;
    size_t nrefs = 0;
    int rc = marker_refs_scan(kf_dir, -1, 0, &refs, &nrefs);
    free(refs);
    return rc == 0 ? (nrefs != 0) : -1;
}

/* Repoint EXISTING key's slot. Atomic 8B store on the trailing group keeps
   the on-disk state self-consistent if we crash mid-flight. */
static int kf_repoint(SlotcaskKfHandle *kh, const uint8_t hash[16],
                      uint8_t new_stream_id, uint16_t new_file_id,
                      uint32_t new_offset, const void *key, size_t klen,
                      const char *data_dir) {
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    size_t slot;
    while ((slot = kf_probe_next(&it)) != (size_t)-1) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag != 1) continue;       /* tombstone or other → keep walking */
        int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                   e->offset, key, klen);
        if (km < 0) return -1;
        if (km == 1) {
            union {
                struct {
                    uint8_t  flag;
                    uint8_t  stream_id;
                    uint16_t file_id;
                    uint32_t offset;
                } parts;
                uint64_t u64;
            } combo;
            combo.parts.flag = 1;
            combo.parts.stream_id = new_stream_id;
            combo.parts.file_id = new_file_id;
            combo.parts.offset = new_offset;
            if (kf_pw_ok(kh))
                kf_pwrite_at(kh, kf_slot_off(slot) + 16, &combo.u64,
                             sizeof combo.u64);
            else
                __atomic_store_n((uint64_t *)((uint8_t *)e + 16), combo.u64,
                                 __ATOMIC_RELEASE);
            return 0;
        }
    }
    return -1;
}

/* Task 4 coordinator's K step for a delete entry — probe-and-verify the
   same way kf_repoint does, then flag=2 + bump the shard's deleted
   counter. Idempotent (AUD-BULK-DEL-K): K is re-run on the same plan after
   a failed K sync, and by then the first run already tombstoned the slot.
   When no live entry matches, an already-tombstoned entry with the same
   hash and stored key means "done by an earlier run" (0, counter untouched);
   only a key with neither a live nor a tombstoned entry is an error. */
static int kf_tombstone_entry_locked(SlotcaskKfHandle *kh,
                                     const uint8_t hash[16],
                                     const void *key, size_t klen,
                                     const char *data_dir) {
    KfProbeIter it; kf_probe_init(&it, kh, hash);
    size_t slot;
    while ((slot = kf_probe_next(&it)) != (size_t)-1) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag != 1) continue;
        int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                   e->offset, key, klen);
        if (km < 0) return -1;
        if (km == 1) {
            kf_tombstone_at_slot(kh, slot);
            return 0;
        }
    }
    /* No live match: the key may already be tombstoned by a prior K run. */
    KfProbeIter it2; kf_probe_init(&it2, kh, hash);
    while ((slot = kf_probe_next(&it2)) != (size_t)-1) {
        SlotcaskKfEntry *e = &kh->map[slot];
        if (e->flag != 2 || memcmp(e->hash, hash, 16) != 0) continue;
        int km = verify_stored_key(data_dir, e->stream_id, e->file_id,
                                   e->offset, key, klen);
        if (km < 0) return -1;
        if (km == 1) {
            kf_redirty_locked(kh, slot, 1);
            return 0;
        }
    }
    return -1;
}

/* ============================================================ Pool bucket helper */

int slotcask_bucket_for(uint32_t capacity, int max_slot_size) {
    if (capacity < 256) return 0;
    if (capacity < 1024) return 1;
    if (capacity < 8192) return 2;
    (void)max_slot_size;
    return 3;
}

/* ============================================================ Free pool */

static int pool_push_free_cap(SlotcaskStream *p, uint16_t file_id,
                               uint32_t offset, uint32_t capacity,
                               int max_slot_size) {
    int b = slotcask_bucket_for(capacity, max_slot_size);
    pthread_mutex_lock(&p->pool_lock);
    if (p->free_count[b] == p->free_cap[b]) {
        size_t new_cap = p->free_cap[b] ? p->free_cap[b] * 2 : 4096;
        SlotcaskFreeSlot *na = realloc(p->free_slots[b],
                                       new_cap * sizeof(SlotcaskFreeSlot));
        if (!na) { pthread_mutex_unlock(&p->pool_lock); return -1; }
        p->free_slots[b] = na;
        p->free_cap[b]   = new_cap;
    }
    p->free_slots[b][p->free_count[b]].file_id  = file_id;
    p->free_slots[b][p->free_count[b]].offset   = offset;
    p->free_slots[b][p->free_count[b]].capacity = capacity;
    p->free_count[b]++;
    pthread_mutex_unlock(&p->pool_lock);
    return 0;
}

/* Batch pop: one trylock fills up to `want` fitting slots. Bucket
   membership is a coarse capacity range (see slotcask_bucket_for), not a
   single fixed size — a bucket can hold entries smaller than needed_size
   (e.g. bucket 0 spans [0,256)) — so each candidate is checked for a real
   fit rather than trusting the top of the stack (smallest bucket first,
   swap-remove each — the element swapped into a vacated position is
   re-examined). Returns the number popped (0 = contested or none
   available; caller falls back to the append path either way). Bulk
   staging refills a per-worker cache from this once per batch instead of
   taking the shared stream lock per record — the per-record trylock on a
   pool shared by every staging worker was ~6.5% of bench cycles in raw
   lock traffic. */
static int pool_try_pop_batch_for_size(SlotcaskStream *p, uint32_t needed_size,
                                       int max_slot_size,
                                       SlotcaskFreeSlot *out, int want) {
    int got = 0;
    if (pthread_mutex_trylock(&p->pool_lock) != 0) return 0;
    int start_b = slotcask_bucket_for(needed_size, max_slot_size);
    for (int b = start_b; b < SLOTCASK_POOL_BUCKETS && got < want; b++) {
        for (size_t i = p->free_count[b]; i > 0 && got < want; ) {
            SlotcaskFreeSlot *cand = &p->free_slots[b][i - 1];
            if (cand->capacity >= needed_size) {
                out[got++] = *cand;
                p->free_slots[b][i - 1] = p->free_slots[b][p->free_count[b] - 1];
                p->free_count[b]--;
                /* The swap moved the former last element into i-1. When
                   the removed slot WAS the last element that is a self-
                   assignment and i-1 now sits past the shrunk end: step
                   over it, or the same slot is handed out twice (two
                   records staged into one offset — corruption). A middle
                   removal re-examines i-1 (no step), which is the point
                   of the batch scan. */
                if (i - 1 == p->free_count[b]) i--;
            } else {
                i--;
            }
        }
    }
    pthread_mutex_unlock(&p->pool_lock);
    return got;
}

/* Whether the pool holds any slot at all. A blocking lock, unlike the batch
   pop: a contested trylock must not read as "empty" when the answer decides
   whether to append a whole block. */
static int pool_has_free(SlotcaskStream *p) {
    size_t n = 0;
    pthread_mutex_lock(&p->pool_lock);
    for (int b = 0; b < SLOTCASK_POOL_BUCKETS; b++) n |= p->free_count[b];
    pthread_mutex_unlock(&p->pool_lock);
    return n != 0;
}

/* ============================================================ Append path */

/* Segment pre-extension (docs/plans/2026-12-26-segment-preextend.md).
   Invariant I1: a returned range never ends above the stream's ready_end
   for the file it names, so every handed-out byte was zero-written (or held
   data) first. All state is under rotation_lock; the zero-write happens
   outside it, on a private descriptor (never the segment cache). */
#define SLOTCASK_EXT_CHUNK ((size_t)32 << 20)
#define SLOTCASK_EXT_MIN   ((size_t)256 << 10)

#ifdef TEST_BUILD
static _Atomic size_t g_seg_ext_chunk_test = 0;
void slotcask_test_set_ext_chunk(size_t bytes) {
    atomic_store(&g_seg_ext_chunk_test, bytes);
}
#endif

static size_t seg_ext_chunk(void) {
#ifdef TEST_BUILD
    size_t t = atomic_load(&g_seg_ext_chunk_test);
    if (t) return t;
#endif
    return SLOTCASK_EXT_CHUNK;
}

/* Ramped chunk: min(chunk, max(256 KiB, reserve_off)) rounded up to a power
   of two, so a stream with little data allocates little. */
static size_t seg_ext_ramped(uint64_t reserve_off) {
    size_t chunk = seg_ext_chunk();
    size_t floor_ = SLOTCASK_EXT_MIN < chunk ? SLOTCASK_EXT_MIN : chunk;
    size_t r = floor_;
    while (r < reserve_off && r < chunk) r <<= 1;
    return r < chunk ? r : chunk;
}

#ifdef __linux__
/* Zero-write [from, to) of one segment file on a private descriptor, then
   (sync != 0) one fdatasync. Returns 0, or an errno value. */
/* A failed sync here is not recorded: the range is not published yet and is
   zeroed again on retry. */
static int seg_ext_zero_write(SlotcaskDb *db, int stream_id, uint32_t fid,
                              size_t from, size_t to, int sync) {
    static const uint8_t zeros[1 << 20];
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, stream_id, fid);
    /* Only the first claim of a file (from == 0) may create it; a later claim
       never recreates a file that compaction removed after a rotation. */
    int fd = from == 0 ? seg_create_open(path) : open_shed(path, O_RDWR);
    if (fd < 0) return errno ? errno : EIO;
    int err = 0;
    size_t o = from;
    while (o < to && !err) {
        size_t n = to - o < sizeof zeros ? to - o : sizeof zeros;
        ssize_t w = pwrite(fd, zeros, n, (off_t)o);
        if (w < 0) { if (errno == EINTR) continue; err = errno ? errno : EIO; }
        else if (w == 0) err = EIO;
        else o += (size_t)w;
    }
    while (!err && sync && fdatasync(fd) != 0) {
        if (errno == EINTR) continue;
        err = errno ? errno : EIO;
    }
    close(fd);
    return err;
}

#ifdef TEST_BUILD
static void seg_ext_seam_wait(int when, long n) {
    if (atomic_load(&g_seg_ext_pause_nth) == n &&
        atomic_load(&g_seg_ext_pause_when) == when &&
        atomic_exchange(&g_seg_ext_pause_nth, 0) == n) {
        atomic_fetch_add(&g_seg_ext_parked, 1);
        while (!atomic_load(&g_seg_ext_release)) usleep(1000);
    }
}
#endif

/* Reserve a single variable-length slot. rec_size includes the header
   + key + value + alignment padding. Rotates if not enough space in the
   active segment, and keeps the zero-written region ahead of the head.
   Returns 0 on success, -1 on error (errno set; ENOSPC etc. from a failed
   extension). */
static int append_reserve_single_varlen(SlotcaskDb *db, SlotcaskStream *p,
                                         size_t rec_size,
                                         uint32_t *file_id_out,
                                         uint32_t *offset_out) {
    size_t seg_max = slotcask_seg_max_bytes();
    if (!file_id_out || !offset_out || rec_size > seg_max) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&p->rotation_lock);
    int no_prefetch = 0;
    for (;;) {
        /* 1. rotate when the record no longer fits */
        if (p->reserve_off > seg_max - rec_size) {
            if (p->active_file_id >= UINT16_MAX) {
                pthread_mutex_unlock(&p->rotation_lock);
                errno = EFBIG;
                return -1;
            }
            p->active_file_id++;
            p->reserve_off = 0;
            p->ready_end = p->claim_end = 0;
            p->ext_done_seq = p->ext_seq;     /* discards any in-flight claim */
            pthread_cond_broadcast(&p->ext_cv);
        }
        uint32_t fid = p->active_file_id;
        size_t chunk = seg_ext_ramped(p->reserve_off);
        int have = 0, claim = 0, step3 = 0;
        uint32_t got_fid = 0, got_off = 0;
        uint64_t seq = 0, c_from = 0, c_to = 0;
        if (p->reserve_off + rec_size <= p->ready_end) {
            /* 2. servable: hand out; maybe prefetch the next chunk */
            got_fid = fid; got_off = (uint32_t)p->reserve_off; have = 1;
            p->reserve_off += rec_size;
#ifdef TEST_BUILD
            if (p->reserve_off > p->ready_end) abort();      /* I1 */
#endif
            if (!no_prefetch && p->claim_end == p->ready_end &&
                p->ready_end < seg_max &&
                p->reserve_off + chunk / 2 >= p->ready_end) {
                c_from = p->ready_end;
                c_to = c_from + chunk < seg_max ? c_from + chunk : seg_max;
                claim = 1;
            }
            if (!claim) {
                pthread_mutex_unlock(&p->rotation_lock);
                *file_id_out = got_fid; *offset_out = got_off;
                return 0;
            }
        } else if (p->claim_end > p->ready_end) {
            /* 3a. a claim is in flight: wait for it, then re-evaluate */
            uint64_t dep = p->ext_seq;
            while (p->ext_done_seq < dep && p->active_file_id == fid &&
                   p->reserve_off + rec_size > p->ready_end)
                pthread_cond_wait(&p->ext_cv, &p->rotation_lock);
            if (p->active_file_id == fid && p->ext_fail_seq == dep &&
                p->reserve_off + rec_size > p->ready_end) {
                int e = p->ext_errno ? p->ext_errno : EIO;
                pthread_mutex_unlock(&p->rotation_lock);
                errno = e;
                return -1;
            }
            continue;
        } else {
            /* 3b. nothing in flight: claim from ready_end ourselves */
            c_from = p->ready_end;
            c_to = c_from + rec_size;
            c_to = ((c_to + chunk - 1) / chunk) * chunk;
            if (c_to > seg_max) c_to = seg_max;
            claim = 1; step3 = 1;
        }
        /* claim [c_from, c_to) */
        seq = ++p->ext_seq;
        p->claim_end = c_to;
        pthread_mutex_unlock(&p->rotation_lock);

        int err = 0;
#ifdef TEST_BUILD
        long n = atomic_fetch_add(&g_seg_ext_claims, 1) + 1;
        seg_ext_seam_wait(1, n);
        if (atomic_load(&g_seg_ext_fail_nth) == n &&
            atomic_exchange(&g_seg_ext_fail_nth, 0) == n)
            err = atomic_load(&g_seg_ext_fail_errno) ? atomic_load(&g_seg_ext_fail_errno) : EIO;
        else
#endif
            err = seg_ext_zero_write(db, p->stream_id, fid, c_from, c_to, 1);
#ifdef TEST_BUILD
        if (!err && atomic_load(&g_seg_ext_crash_after) == n) _exit(77);
        seg_ext_seam_wait(2, n);
#endif

        pthread_mutex_lock(&p->rotation_lock);
        if (p->active_file_id != fid) {
            /* discarded by a rotation: touch no ext_* field */
            if (have) {
                pthread_mutex_unlock(&p->rotation_lock);
                *file_id_out = got_fid; *offset_out = got_off;
                return 0;
            }
            continue;                    /* step-3 claimant restarts */
        }
        if (!err) {
            p->ready_end = c_to;
        } else {
            p->claim_end = p->ready_end;
            p->ext_fail_seq = seq;
            p->ext_errno = err;
        }
        if (seq > p->ext_done_seq) p->ext_done_seq = seq;
        pthread_cond_broadcast(&p->ext_cv);
        if (have) {
            pthread_mutex_unlock(&p->rotation_lock);
            *file_id_out = got_fid; *offset_out = got_off;
            return 0;
        }
        if (err) {
            pthread_mutex_unlock(&p->rotation_lock);
            errno = err;
            return -1;
        }
        (void)step3;
        no_prefetch = 1;   /* served inside this critical section, no prefetch */
    }
}
#else  /* !__linux__: today's reservation, no pre-extension */
static int append_reserve_single_varlen(SlotcaskDb *db, SlotcaskStream *p,
                                         size_t rec_size,
                                         uint32_t *file_id_out,
                                         uint32_t *offset_out) {
    (void)db;
    size_t seg_max = slotcask_seg_max_bytes();
    if (!file_id_out || !offset_out || rec_size > seg_max) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_lock(&p->rotation_lock);
    if (p->reserve_off > seg_max - rec_size) {
        if (p->active_file_id >= UINT16_MAX) {
            pthread_mutex_unlock(&p->rotation_lock);
            errno = EFBIG;
            return -1;
        }
        p->active_file_id++;
        p->reserve_off = 0;
    }
    *file_id_out = p->active_file_id;
    *offset_out = (uint32_t)(p->reserve_off);
    p->reserve_off += rec_size;
    pthread_mutex_unlock(&p->rotation_lock);
    return 0;
}
#endif

#ifdef TEST_BUILD
int slotcask_test_reserve(SlotcaskDb *db, int stream, size_t rec_size,
                          uint32_t *fid, uint32_t *off) {
    return append_reserve_single_varlen(db, &db->streams[stream], rec_size,
                                        fid, off);
}
void slotcask_test_stream_state(SlotcaskDb *db, int stream, uint32_t *fid,
                                uint64_t *reserve_off, uint64_t *ready_end,
                                uint64_t *claim_end) {
    SlotcaskStream *p = &db->streams[stream];
    pthread_mutex_lock(&p->rotation_lock);
    if (fid) *fid = p->active_file_id;
    if (reserve_off) *reserve_off = p->reserve_off;
    if (ready_end) *ready_end = p->ready_end;
    if (claim_end) *claim_end = p->claim_end;
    pthread_mutex_unlock(&p->rotation_lock);
}
#endif

/* Compute the on-disk record size (including 8-byte alignment padding)
   for a variable-length record. */
static inline size_t slotcask_record_size_varlen(size_t klen, size_t vlen) {
    size_t raw = 24 + klen + vlen;
    return (raw + 7) & ~(size_t)7;
}



/* ============================================================ Record I/O */


/* Emit one record into a slot at `dst`: 24-B header (hash, klen, flag=0,
   _, vlen) → key bytes → value bytes → zero pad to slot_size → release
   fence → flag=1. Caller owns dst (a slot offset inside an mmap'd seg
   file) and any lock needed against eviction (segcache rdlock or
   vacuum's exclusive). The fence + flag-byte-last ordering is what
   makes a mid-write crash safe — partial bytes stay flag=0 until the
   final store. */
static inline void seg_record_emit(uint8_t *dst, int slot_size,
                                    const uint8_t hash[16],
                                    const void *key, size_t klen,
                                    const void *value, size_t vlen,
                                    uint8_t hdr2) {
    memcpy(dst, hash, 16);
    uint16_t k16 = (uint16_t)klen;
    memcpy(dst + 16, &k16, 2);
    /* Flag stays 0 until payload is fully in place. Use atomic_store with
       relaxed ordering for the initial 0 — readers that see 0 simply skip
       the record (no acquire needed). */
    __atomic_store_n(&dst[18], 0, __ATOMIC_RELEASE);
    /* Publish the known generation flags with the record payload. The
       object/schema dispatch remains separately gated. */
    dst[19] = hdr2;
    uint32_t v32 = (uint32_t)vlen;
    memcpy(dst + 20, &v32, 4);
    memcpy(dst + 24, key, klen);
    memcpy(dst + 24 + klen, value, vlen);
    size_t used = 24 + klen + vlen;
    if (used < (size_t)slot_size) {
        memset(dst + used, 0, (size_t)slot_size - used);
    }
    /* Release-store on the flag commits all the payload writes above.
       Any reader doing acquire-load on flag==1 (seg_rec_live_with_hash)
       will see the full hash/key/value as a coherent snapshot. */
    __atomic_store_n(&dst[18], 1, __ATOMIC_RELEASE);
}

/* Task 4's P step: identical payload write to seg_record_emit, but the
   flag is left at 0 (relaxed store, already the initial value) instead of
   being release-stored to 1. The record stays invisible to every reader
   (seg_rec_live_with_hash, O_DIRECT scans, kf-validated reads) until the
   coordinator's A step (bulk_activate_new_payloads_locked) performs the
   real release-store to 1 after the window's marker is durably published.
   Caller still owns msync/fdatasync of the payload bytes (the P barrier). */
static inline void seg_record_emit_pending(uint8_t *dst, int slot_size,
                                           const uint8_t hash[16],
                                           const void *key, size_t klen,
                                           const void *value, size_t vlen,
                                           uint8_t hdr2) {
    memcpy(dst, hash, 16);
    uint16_t k16 = (uint16_t)klen;
    memcpy(dst + 16, &k16, 2);
    __atomic_store_n(&dst[18], 0, __ATOMIC_RELEASE);
    /* Generation byte rides the staged payload; the activation flag-flip
       publishes both together. */
    dst[19] = hdr2;
    uint32_t v32 = (uint32_t)vlen;
    memcpy(dst + 20, &v32, 4);
    memcpy(dst + 24, key, klen);
    memcpy(dst + 24 + klen, value, vlen);
    size_t used = 24 + klen + vlen;
    if (used < (size_t)slot_size) {
        memset(dst + used, 0, (size_t)slot_size - used);
    }
}

/* One-byte pwrite of a segment flag at absolute file offset `off`.
   Retries EINTR; a zero-byte write is EIO. */
static int seg_flag_pwrite(int fd, size_t off, uint8_t flag) {
    for (;;) {
        ssize_t w = pwrite(fd, &flag, 1, (off_t)off);
        if (w == 1) return 0;
        if (w < 0 && errno == EINTR) continue;
        if (w >= 0) errno = EIO;
        return -1;
    }
}

/* Absolute-offset pwrite of `len` bytes; retries EINTR and short writes. */
static int seg_pwrite_full(int fd, const uint8_t *buf, size_t len, size_t off) {
    while (len) {
        ssize_t w = pwrite(fd, buf, len, (off_t)off);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (w == 0) { errno = EIO; return -1; }
        buf += (size_t)w; off += (size_t)w; len -= (size_t)w;
    }
    return 0;
}

/* Size of the segment record at `off` in the mapping (24 B header + key + value, rounded up to 8),
   or 0 when it does not fit the mapping. A record rewritten into a larger reused slot is followed by
   zero padding, so its successor is NOT at off + this size and is never merged into a run. */
static size_t seg_rec_span(const uint8_t *map, size_t map_size, size_t off) {
    if (off + 24 > map_size) return 0;
    uint16_t klen; uint32_t vlen;
    memcpy(&klen, map + off + 16, sizeof klen);
    memcpy(&vlen, map + off + 20, sizeof vlen);
    size_t sz = (24 + (size_t)klen + (size_t)vlen + 7) & ~(size_t)7;
    return off + sz <= map_size ? sz : 0;
}

/* Cap on one merged flag write: bounds the scratch buffer. */
#define SEG_FLAG_RUN_MAX ((size_t)1 << 20)

/* Mark an old seg slot dead (flag=2) WITHOUT returning it to its stream
   pool. Pool reclaim is deferred to bulk_reclaim_old_payloads_locked,
   called only after the owning window's marker is durably cleared (C) --
   see that function's comment for why. */
static inline int slotcask_tombstone_mark(SlotcaskDb *db, uint8_t stream_id,
                                          uint16_t file_id, uint32_t offset) {
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, stream_id, file_id);
    SlotcaskSegHandle h;
    if (segcache_acquire_cached(&h, path, 0, 0) != 0) return -1;
    if ((size_t)offset + 19 > h.map_size) {   /* never let pwrite grow a segment */
        segcache_release(&h);
        errno = EILSEQ;
        return -1;
    }
    SegCacheEntry *e = &g_segcache[h.slot];
    if (seg_flag_pwrite(h.fd, (size_t)offset + 18, 2) != 0) {
        int err = errno ? errno : EIO;
        durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        segcache_release(&h);
        errno = err;
        return -1;
    }
    durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
    segcache_release(&h);
    return 0;
}

/* Set the flag byte at slot (file_id, offset) to `flag`, then make it
   durable: msync the touched page and fdatasync the segment. Used by
   recovery paths whose outcome is judged after a restart, where a
   non-durable tombstone is indistinguishable from no tombstone at all. */
static int seg_write_flag_durable(const char *data_dir, uint8_t stream_id,
                                  uint16_t file_id, uint32_t offset,
                                  uint8_t flag) {
    char path[PATH_MAX];
    SlotcaskSegHandle h;
    int rc = -1;

    seg_path_for(path, data_dir, stream_id, file_id);
    if (segcache_acquire_cached(&h, path, 0, 0) != 0) return -1;
    if ((size_t)offset + 19 > h.map_size) {
        segcache_release(&h);
        errno = EILSEQ;
        return -1;
    }
    if (seg_flag_pwrite(h.fd, (size_t)offset + 18, flag) != 0) {
        int err = errno ? errno : EIO;
        segcache_release(&h);
        errno = err;
        return -1;
    }
    SegCacheEntry *entry = &g_segcache[h.slot];
    durability_mark_dirty(&entry->dirty, &entry->dirty_since_ms);
    {
        int src = seg_sync_begin(entry);
        if (src == 0) {
            src = durability_sync_mapped_range(h.map, offset + 18, 1, h.fd);
            seg_sync_end(entry, src);
        }
        if (src == 0) rc = 0;
    }
#ifdef TEST_BUILD
    if (rc == 0) atomic_fetch_add(&g_test_seg_flag_durable, 1);
#endif
    segcache_release(&h);
    return rc;
}

/* ============================================================ Public CRUD */

#define SLOTCASK_GET_MAX_RETRIES 4

int slotcask_get(SlotcaskDb *db,
                 const void *key, size_t klen,
                 void **val_out, size_t *vlen_out) {
    return slotcask_get_ex(db, key, klen, val_out, vlen_out, NULL);
}

int slotcask_get_ex(SlotcaskDb *db,
                    const void *key, size_t klen,
                    void **val_out, size_t *vlen_out,
                    uint8_t *out_hdr2) {
    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, sid_kf);
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[sid_kf] : NULL;

    for (int attempt = 0; attempt < SLOTCASK_GET_MAX_RETRIES; attempt++) {
        SlotcaskKfHandle kh;
        if (kfcache_acquire_direct(&kh, kf_ref, kf_path,
                                   db->slots_per_shard, db, sid_kf) != 0)
            return -1;
        uint8_t flag, stream_id;
        uint16_t file_id;
        uint32_t offset;
        int rc = kf_lookup(&kh, hash, key, klen, db->data_dir,
                           &flag, &stream_id, &file_id, &offset);
        if (rc < 0) { kfcache_release(&kh); return -1; }

        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, stream_id, file_id);
        SlotcaskSegHandle sh;
        SlotRef *seg_ref = seg_ref_for(db, stream_id, file_id);
        if (segcache_acquire_direct(&sh, seg_ref, path) != 0) {
            kfcache_release(&kh);
            return -1;
        }

        /* Kf read handle stays live until the segment record has been
           validated against this lookup and copied into caller memory —
           the Kf entry is the visibility boundary (plan 2026-08-21 T2). */
        if (!seg_rec_extent_ok(sh.map, sh.map_size, offset)) {
            segcache_release(&sh);
            kfcache_release(&kh);
            errno = EILSEQ;
            return -1;
        }
        const uint8_t *rec = sh.map + offset;
        if (!seg_rec_live_with_hash(rec, hash)) {
            segcache_release(&sh);
            kfcache_release(&kh);
            continue;
        }
        uint16_t k_stored = seg_rec_klen(rec);
        uint32_t v_stored = seg_rec_vlen(rec);
        if (k_stored != klen || memcmp(rec + 24, key, klen) != 0) {
            segcache_release(&sh);
            kfcache_release(&kh);
            continue;
        }
        void *vbuf = malloc(v_stored ? v_stored : 1);
        if (!vbuf) {
            segcache_release(&sh);
            kfcache_release(&kh);
            return -1;
        }
        if (v_stored) memcpy(vbuf, rec + 24 + klen, v_stored);
        if (out_hdr2) *out_hdr2 = rec[19];
        segcache_release(&sh);
        kfcache_release(&kh);
        *val_out = vbuf;
        *vlen_out = v_stored;
        return 0;
    }
    return -1;
}

size_t slotcask_value_len(SlotcaskDb *db, const void *key, size_t klen,
                          size_t on_error) {
    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, sid_kf);
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[sid_kf] : NULL;

    for (int attempt = 0; attempt < SLOTCASK_GET_MAX_RETRIES; attempt++) {
        SlotcaskKfHandle kh;
        if (kfcache_acquire_direct(&kh, kf_ref, kf_path,
                                   db->slots_per_shard, db, sid_kf) != 0)
            return on_error;
        uint8_t flag, stream_id;
        uint16_t file_id;
        uint32_t offset;
        if (kf_lookup(&kh, hash, key, klen, db->data_dir,
                      &flag, &stream_id, &file_id, &offset) < 0) {
            kfcache_release(&kh);
            return 0;
        }
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, stream_id, file_id);
        SlotcaskSegHandle sh;
        SlotRef *seg_ref = seg_ref_for(db, stream_id, file_id);
        if (segcache_acquire_direct(&sh, seg_ref, path) != 0) {
            kfcache_release(&kh);
            return on_error;
        }
        if (!seg_rec_extent_ok(sh.map, sh.map_size, offset)) {
            segcache_release(&sh);
            kfcache_release(&kh);
            return on_error;
        }
        const uint8_t *rec = sh.map + offset;
        int match = seg_rec_live_with_hash(rec, hash) &&
                    seg_rec_klen(rec) == klen &&
                    memcmp(rec + 24, key, klen) == 0;
        size_t vlen = match ? seg_rec_vlen(rec) : 0;
        segcache_release(&sh);
        kfcache_release(&kh);
        if (match) return vlen;
    }
    return on_error;
}

/* ============================================================ Open / close */

static int data_file_id_from_name(const char *name) {
    size_t len = strlen(name);
    if (len < 4 || strcmp(name + len - 4, ".dat") != 0) return -1;
    if (len != 10) return -2;
    uint32_t id = 0;
    for (int i = 0; i < 6; i++) {
        if (name[i] < '0' || name[i] > '9') return -2;
        id = id * 10u + (uint32_t)(name[i] - '0');
    }
    return id <= UINT16_MAX ? (int)id : -2;
}

enum StreamSegmentState {
    STREAM_SEGMENTS_ERROR = -1,
    STREAM_SEGMENTS_INVALID = -2,
    STREAM_SEGMENTS_EMPTY = 0,
    STREAM_SEGMENTS_PRESENT = 1
};

static int stream_segment_state(const char *stream_dir) {
    DIR *dir = opendir_shed(stream_dir);
    if (!dir) return STREAM_SEGMENTS_ERROR;
    int has = 0;
    int saved_errno = 0;
    errno = 0;
    for (struct dirent *de = readdir(dir); de; de = readdir(dir)) {
        int parsed = data_file_id_from_name(de->d_name);
        if (parsed == -1) continue;
        if (parsed == -2) {
            closedir(dir);
            return STREAM_SEGMENTS_INVALID;
        }
        has = 1;
    }
    saved_errno = errno;
    int close_rc = closedir(dir);
    if (saved_errno != 0 || close_rc != 0) return STREAM_SEGMENTS_ERROR;
    return has ? STREAM_SEGMENTS_PRESENT : STREAM_SEGMENTS_EMPTY;
}

int slotcask_validate_segment_files(const char *data_dir, int num_streams) {
    if (!data_dir || num_streams <= 0 || num_streams > SLOTCASK_MAX_STREAMS) {
        errno = EINVAL;
        return -1;
    }
    char streams_dir[PATH_MAX];
    snprintf(streams_dir, sizeof(streams_dir), "%s/streams", data_dir);
    for (int stream_id = 0; stream_id < num_streams; stream_id++) {
        char stream_dir[PATH_MAX];
        snprintf(stream_dir, sizeof(stream_dir), "%s/%03d", streams_dir,
                 stream_id);
        errno = 0;
        int state = stream_segment_state(stream_dir);
        if (state == STREAM_SEGMENTS_ERROR && errno == ENOENT) {
            /* schema.conf's declared stream count can legitimately exceed
               what's on disk (hand-edited schema.conf) -- slotcask_open()
               transparently mkdirp's any missing stream directory on the
               next real open, and records keep routing by
               hash[15] % streams. The stream count is fixed at
               create-object (`vacuum` no longer converts it), so a
               missing-directory count mismatch alone isn't corruption and
               must not block startup. */
            continue;
        }
        if (state == STREAM_SEGMENTS_INVALID) {
            errno = EUCLEAN;
            return -1;
        }
        if (state == STREAM_SEGMENTS_ERROR) return -1;
    }
    return 0;
}
static int cmp_int(const void *a, const void *b) {
    int ia = *(const int *)a, ib = *(const int *)b;
    return (ia > ib) - (ia < ib);
}

/* ============================================================ Wide resync
 *
 * Shared tail/desync search for the mmap-based walks (startup recovery,
 * vacuum stat, compaction recipient free-list). Steps over abandoned
 * staged payloads ("graves") — struct-valid flag=0 records with content
 * whose write window died between the durable P phase and activation;
 * docs/plans/2026-11-17-kf-grave-frontier-fix.md. A bounded in-mapping
 * search runs first (no syscalls); on a miss the hole-aware wide search
 * (seg_resync_wide_fd, pread-only) covers the rest of the segment, so a
 * healthy open's sparse tail costs one open + a few lseek + one small
 * pread instead of faulting in up to 128 MiB of zero pages.
 *
 * Returns 1 and *out_off (a mapping offset) when a hash-verified target
 * lies ahead, 0 when the remainder is verified dead (caller may take
 * its ordinary unwritten-tail break), -1 with errno set on failure
 * (open/fstat/search I/O error — callers fail closed). */

#ifdef TEST_BUILD
/* Test seam for frontier scenario 10: make seg_resync_graves_wide's
   open/fstat fail so slotcask_open fails closed (the failure the
   fail-closed rule answers). */
static int g_fail_wide_resync_opens = 0;
void slotcask_test_fail_wide_resync_opens(int on) {
    __atomic_store_n(&g_fail_wide_resync_opens, on, __ATOMIC_SEQ_CST);
}
#endif

static int seg_resync_graves_wide(const char *path, const uint8_t *map,
                                   size_t map_size, size_t pos,
                                   size_t max_slot_size, size_t *out_off) {
    if (pos >= map_size) return 0;
    if (seg_scan_varlen_resync_graves(map, map_size, pos, max_slot_size,
                                       max_slot_size, out_off))
        return 1;                                    /* bounded: no syscalls */
    if (pos + max_slot_size >= map_size) return 0;   /* bounded search covered the rest */
    /* The segment is re-opened by path (not the segcache handle's fd:
       seg_resync_wide_fd calls lseek, which would move a shared fd's
       offset). Segments are never renamed during open or under vacuum's
       exclusive lock, so a path swap is not a concern. */
    int fd;
    struct stat st;
#ifdef TEST_BUILD
    if (__atomic_load_n(&g_fail_wide_resync_opens, __ATOMIC_SEQ_CST)) {
        errno = EIO;   /* seam: make the open/fstat fail */
        fd = -1;
    } else
#endif
    fd = open_shed(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return -1;                           /* errno set by open */
    if (fstat(fd, &st) != 0) {
        int e = errno;
        close(fd);
        errno = e;
        return -1;
    }
    /* A segment larger than the mapping only occurs with the test
       seg-max override; search the covered range only. */
    off_t fsz = ((size_t)st.st_size < map_size) ? st.st_size : (off_t)map_size;
    off_t found = 0;
    int rc = seg_resync_wide_fd(fd, path, fsz, max_slot_size,
                                 (off_t)(pos + max_slot_size), &found);
    close(fd);
    if (rc == 1) { *out_off = (size_t)found; return 1; }
    if (rc == 0) return 0;
    errno = EIO;
    return -1;
}

/* Per-stream recovery worker arg. Used by recover_streams to fan out
   independent per-stream I/O via parallel_for_io. */
typedef struct {
    SlotcaskDb *db;
    int         sid;
    int         rc;  /* 0 = success, -1 = error */
    int         error;
} RecoverStreamArg;

/* Walk every segment for a single stream, populate the in-memory free-slot
   pool from flag=2 slots, and position reserve_off past the last live slot
   in the highest-numbered segment. Returns 0 on success, -1 on error. */
static int recover_one_stream(SlotcaskDb *db, int sid) {
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }
    char dir[PATH_MAX];
    stream_dir_for(dir, db->data_dir, sid);
    DIR *d = opendir_shed(dir);
    if (!d) {
        if (errno == ENOENT) return 0;
        return -1;
    }
    int *ids = NULL; size_t n_ids = 0, cap_ids = 0;
    struct dirent *de;
    errno = 0;
    while ((de = readdir(d)) != NULL) {
        int id = data_file_id_from_name(de->d_name);
        if (id == -1) continue;
        if (id == -2) {
            free(ids);
            closedir(d);
            errno = EUCLEAN;
            return -1;
        }
        if (n_ids == cap_ids) {
            cap_ids = cap_ids ? cap_ids * 2 : 64;
            int *nids = realloc(ids, cap_ids * sizeof(int));
            if (!nids) { free(ids); closedir(d); return -1; }
            ids = nids;
        }
        ids[n_ids++] = id;
    }
    int read_errno = errno;
    int close_rc = closedir(d);
    if (read_errno != 0 || close_rc != 0) {
        free(ids);
        return -1;
    }
    if (n_ids == 0) { free(ids); return 0; }
    qsort(ids, n_ids, sizeof(int), cmp_int);

    int last_id = ids[n_ids - 1];
    off_t last_offset = 0;

    /* Abandoned staged payloads ("graves") stepped over while walking the
       active segment — declared before the segment loop so the final
       LOG_WARN sees the per-stream total. */
    uint64_t graves = 0;

    for (size_t fi = 0; fi < n_ids; fi++) {
        int file_id = ids[fi];
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, sid, (uint32_t)file_id);

        if (file_id != last_id)
            continue;

        /* Active (last) segment: mmap via segcache so the first post-startup
           insert doesn't take a cold segcache miss and locate the reserve
           frontier. Free-pool reconstruction is KF-driven after this walk. */
        SlotcaskSegHandle h;
        if (segcache_acquire(&h, path, 0, 0) != 0) { free(ids); return -1; }
        size_t pos = 0;
        size_t lim = h.map_size;
        while (pos + 24 <= lim) {
            size_t rec_size;
            uint8_t flag;
            uint16_t klen;
            uint32_t vlen;
            /* Structural validity, the hash result and base's `valid` are
               kept as separate variables (plan Task 2): a flag=0 content
               header whose hash FAILS is structurally valid (it takes the
               wide-resync -> flag==0 break path), NOT !valid. */
            int struct_ok = seg_scan_varlen_struct_ok(h.map, lim, pos,
                                                       (size_t)db->slot_size,
                                                       &rec_size, &flag,
                                                       &klen, &vlen, NULL);
            int valid = struct_ok;
            if (struct_ok && flag != 0)
                valid = seg_scan_varlen_hash_ok(h.map, pos, klen);

            if (valid && flag != 0) {           /* hash-verified live/tombstone */
                pos += rec_size;
                continue;
            }
            if (struct_ok && flag == 0 && (klen != 0 || vlen != 0) &&
                seg_scan_varlen_hash_ok(h.map, pos, klen)) {
                /* Abandoned staged payload ("grave"; may also be
                   live-pending until its KFM2 marker replays): dead space,
                   stepped over by its declared size — no later record can
                   start inside it. A torn pending payload with an intact
                   header lands here too; its declared size is
                   authoritative and the region is dead. Hash failure on a
                   flag=0 content header is NOT a grave (fall through to
                   the desync handling below) — never a blind step.
                   Behaviour deltas vs the pre-2026.11.2 scan: graves break
                   -> stepped over (this fix); every gap/desync resync is
                   no longer limited to slot_size — bounded first, then
                   hole-aware over the whole remainder via
                   seg_resync_graves_wide, and the tail break happens only
                   after that search finds no hash-valid record ahead;
                   hash-corrupted live/tombstone records keep base's
                   resync-else-fail-closed treatment, with the wider search
                   making "step to the next target" the outcome in more
                   cases (deliberate). Regression case:
                   test-slotcask-grave-run-frontier. */
                pos += rec_size;
                graves++;
                continue;
            }
            /* Everything else — zero-fill/tail header, flag=0 content
               header whose hash failed, live/tombstone header whose hash
               failed, or an unparseable header — is a gap/desync. */
            size_t next;
            int wrc = seg_resync_graves_wide(path, h.map, lim, pos,
                                              (size_t)db->slot_size, &next);
            if (wrc == 1) {
                pos = next;
                continue;
            }
            if (wrc == 0) {
                if (struct_ok && flag == 0)
                    break; /* ordinary unwritten tail: nothing hash-valid lies ahead */
                segcache_release(&h);
                free(ids);
                errno = EUCLEAN;
                return -1;
            }
            /* wrc < 0: open/fstat/search I/O failure — fail closed with
               the search's errno (Task 10; segcache_release may clobber
               errno, so save it). */
            {
                int saved = errno;
                segcache_release(&h);
                free(ids);
                errno = saved ? saved : EIO;
                return -1;
            }
        }
        last_offset = (off_t)pos;
        segcache_release(&h);
    }
    /* Every writer of active_file_id/reserve_off follows the rotation lock:
       every writer of active_file_id/reserve_off holds rotation_lock
       (CID 1696416, CID 1696410). rotation_lock for this stream was already
       pthread_mutex_init'd earlier in slotcask_open, so this is always safe
       to take here. */
    pthread_mutex_lock(&db->streams[sid].rotation_lock);
    db->streams[sid].active_file_id = (uint32_t)last_id;
    db->streams[sid].reserve_off = (uint64_t)last_offset;
    db->streams[sid].ready_end = db->streams[sid].claim_end = (uint64_t)last_offset;
    pthread_mutex_unlock(&db->streams[sid].rotation_lock);
    if (graves > 0)
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "recovery: %llu staged, not-activated record(s) (skipped as dead "
                 "space; vacuum reclaims the inert ones once the segment rotates) in active segment of stream %03d under %s",
                 (unsigned long long)graves, sid, db->data_dir);
    free(ids);
    return 0;
}

static void *recover_stream_worker(void *raw) {
    RecoverStreamArg *a = (RecoverStreamArg *)raw;
    a->rc = recover_one_stream(a->db, a->sid);
    if (a->rc != 0) a->error = errno ? errno : EIO;
    return NULL;
}

/* Walk every segment for every stream, populate the in-memory free-slot pool
   from flag=2 slots, and position each stream's reserve_off past the last
   live slot in the highest-numbered segment.
   Streams are independent — dispatched in parallel via parallel_for_io. */
static int recover_streams(SlotcaskDb *db) {
    if (db->num_streams <= 1) {
        if (db->num_streams == 1) {
            return recover_one_stream(db, 0);
        }
        return 0;
    }

    RecoverStreamArg *args = calloc((size_t)db->num_streams, sizeof(RecoverStreamArg));
    if (!args) return -1;
    for (int i = 0; i < db->num_streams; i++) {
        args[i].db = db;
        args[i].sid = i;
        args[i].rc = 0;
    }
    parallel_for_io(recover_stream_worker, args, db->num_streams, sizeof(RecoverStreamArg));
    for (int i = 0; i < db->num_streams; i++) {
        if (args[i].rc != 0) {
            errno = args[i].error ? args[i].error : EIO;
            free(args);
            return -1;
        }
    }
    free(args);
    return 0;
}

int slotcask_open(SlotcaskDb *db, const char *data_dir,
                  int num_shards, int num_streams, int slot_size) {
    memset(db, 0, sizeof(*db));
    if (num_shards < 1 || num_shards > SLOTCASK_MAX_SHARDS) return -1;
    if (num_streams < 1 || num_streams > SLOTCASK_MAX_STREAMS) return -1;
    if (slot_size < 32) return -1;
    snprintf(db->data_dir, sizeof(db->data_dir), "%s", data_dir);
    db->num_shards = num_shards;
    db->num_streams = num_streams;
    db->slot_size = slot_size;
    db->slots_per_shard = slotcask_default_slots_for_splits(num_shards);
#ifdef TEST_BUILD
    size_t test_initial = atomic_load(&g_shard_test_kf_initial_slots);
    if (test_initial)
        db->slots_per_shard = test_initial;
#endif
    /* bulk_commit_window lives on ShardDb (config.c/db.env-facing); this
       SlotcaskDb is a separate struct with its own copy that every window-
       chunking read site falls back to 4096 for when zero. slotcask_open()
       runs on whatever thread first touches the object (registry_get,
       create-object, reindex), not necessarily the one that set its own
       thread-local g_db, so use the same process-wide fallback already
       used elsewhere in this file. */
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) { errno = ENODEV; return -1; }
    db->bulk_commit_window = g_db ? g_db->bulk_commit_window : 0;

    if (mkdirp_local(data_dir) != 0) return -1;

    pthread_mutex_init(&db->trim_init_lock, NULL);
    if (writer_gates_init(db) != 0) {
        pthread_mutex_destroy(&db->trim_init_lock);
        return -1;
    }
    db->streams = calloc(num_streams, sizeof(SlotcaskStream));
    if (!db->streams) goto fail;
    for (int i = 0; i < num_streams; i++) {
        SlotcaskStream *s = &db->streams[i];
        s->stream_id = i;
        stream_dir_for(s->stream_dir, data_dir, i);
        if (mkdirp_local(s->stream_dir) != 0) goto fail;
        pthread_mutex_init(&s->rotation_lock, NULL);
        pthread_cond_init(&s->ext_cv, NULL);
        pthread_mutex_init(&s->pool_lock, NULL);
        s->active_file_id = 0;
        s->reserve_off = 0;
        /* free_slots[b], free_count[b], free_cap[b] zeroed by calloc */
    }

    /* Eagerly materialize every keyfile shard on disk. Mirrors the prototype's
       pb_open behavior (shard_init opens + ftruncates each kf upfront). Costs
       splits * 12 MB of sparse-file address space but gives operators a fully
       formed on-disk shape that's safe to inspect with `ls`/`du` immediately
       after create-object. The mmaps drop out of memory under cache pressure
       just like any other kfcache entry.
       Also clean up any leftover .new staging files from a prior crashed
       resplit — kf.new is only valid mid-rebuild, never persistent.
       Parallelised: at splits=256 on slow shared CI disks the serial
       open + ftruncate + mmap + madvise(HUGEPAGE) loop ran 30+ s and
       blocked every concurrent registry_get behind g_reg_lock. Per-shard
       work is independent (distinct kf paths); kfcache's internal mutex
       still serialises the actual cache-table install. */
    SlotcaskOpenArg *open_args = calloc((size_t)num_shards, sizeof(SlotcaskOpenArg));
    if (!open_args) goto fail;
    for (int i = 0; i < num_shards; i++) {
        open_args[i].db = db;
        open_args[i].shard_id = i;
    }
    parallel_for_io(slotcask_open_kf_worker, open_args, num_shards,
                     sizeof(SlotcaskOpenArg));
    for (int i = 0; i < num_shards; i++) {
        if (!open_args[i].ok) {
            errno = open_args[i].error ? open_args[i].error : EIO;
            free(open_args);
            goto fail;
        }
    }

    /* Populate per-shard kf slot refs so the hot read path can skip the
       table mutex on cache hits. The kfcache already has all shards
       installed from the parallel init above; we re-acquire each one as
       a reader (rdlock, no table mutation) solely to record (slot, gen). */
    db->kf_slot_refs = calloc((size_t)num_shards, sizeof(SlotRef));
    if (!db->kf_slot_refs) { free(open_args); goto fail; }
    for (int i = 0; i < num_shards; i++) db->kf_slot_refs[i].slot = -1;
    for (int i = 0; i < num_shards; i++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, data_dir, i);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) == 0) {
            if (kh.slot >= 0) {
                db->kf_slot_refs[i].slot = kh.slot;
                db->kf_slot_refs[i].gen  =
                    atomic_load_explicit(&g_kfcache[kh.slot].gen,
                                         memory_order_acquire);
            }
            kfcache_release(&kh);
        }
    }

    /* Allocate per-stream segment slot ref arrays (all start NULL / cap 0). */
    db->seg_slot_refs = calloc((size_t)num_streams, sizeof(SlotRef *));
    db->seg_slot_caps = calloc((size_t)num_streams, sizeof(int));
    if (!db->seg_slot_refs || !db->seg_slot_caps) { free(open_args); goto fail; }

    int *segment_states = calloc((size_t)num_streams, sizeof(int));
    if (!segment_states) { free(open_args); goto fail; }
    for (int i = 0; i < num_streams; i++) {
        segment_states[i] = stream_segment_state(db->streams[i].stream_dir);
        if (segment_states[i] < 0) {
            errno = segment_states[i] == STREAM_SEGMENTS_INVALID ? EUCLEAN : errno;
            free(segment_states);
            free(open_args);
            goto fail;
        }
    }

    /* Always run recover_streams — reserve_off / active_file_id aren't
       persisted, so a clean close + reopen would otherwise leave them
       at 0 and the next write would clobber a live record at the head
       of the active segment. No-op when the directory is empty. */
    if (recover_streams(db) != 0) {
        free(segment_states);
        free(open_args);
        goto fail;
    }
    for (int i = 0; i < num_streams; i++) {
        if (segment_states[i] != STREAM_SEGMENTS_EMPTY) continue;
        char path[PATH_MAX];
        seg_path_for(path, data_dir, i, 0);
        SlotcaskSegHandle h;
        if (segcache_acquire(&h, path, 1, 1) != 0) {
            free(segment_states);
            free(open_args);
            goto fail;
        }
        if (h.slot >= 0) {
            SlotRef *ref = seg_ref_for(db, i, 0);
            if (ref) {
                ref->slot = h.slot;
                ref->gen = atomic_load_explicit(&g_segcache[h.slot].gen,
                                                memory_order_acquire);
            }
        }
        segcache_release(&h);
    }
    free(segment_states);
    /* Rebuild the per-stream free-slot pool from kf state. The pool is
       in-memory only — every daemon start would otherwise lose track of
       tombstoned seg slots, leaving them unreusable until the next
       vacuum compaction. Walking each kf shard's flag=2 entries and
       pushing (file_id, offset) to the right stream's pool restores the
       snake-game property across restarts.
       Skip shards with hdr->deleted == 0 — clean kf shards have no
       tombstones to harvest, so the O(slots_per_shard) walk is wasted.
       Parallelise the rest using the same per-shard arg array as the
       open loop above. */
    int needs_pool_count = 0;
    for (int s = 0; s < num_shards; s++) {
        if (open_args[s].needs_pool) needs_pool_count++;
    }
    if (needs_pool_count > 0) {
        SlotcaskOpenArg *pool_args = calloc((size_t)needs_pool_count,
                                              sizeof(SlotcaskOpenArg));
        if (!pool_args) { free(open_args); goto fail; }
        int p = 0;
        for (int s = 0; s < num_shards; s++) {
            if (!open_args[s].needs_pool) continue;
            pool_args[p].db = db;
            pool_args[p].shard_id = s;
            p++;
        }
        parallel_for_io(slotcask_pool_rebuild_worker, pool_args,
                         needs_pool_count, sizeof(SlotcaskOpenArg));
        free(pool_args);
    }
    free(open_args);

    return 0;

fail:
    if (errno == 0) errno = EIO;
    writer_gates_destroy(db);
    pthread_mutex_destroy(&db->trim_init_lock);
    /* slotcask_registry_get frees the outer SlotcaskDb after this return.
       Release every auxiliary allocation made before a failed open too;
       otherwise a deliberately refused reopen leaks its shard/segment
       reference arrays on each request. */
    free(db->kf_slot_refs);
    db->kf_slot_refs = NULL;
    free(db->seg_slot_refs);
    db->seg_slot_refs = NULL;
    free(db->seg_slot_caps);
    db->seg_slot_caps = NULL;
    if (db->streams) {
        for (int i = 0; i < num_streams; i++) {
            pthread_cond_destroy(&db->streams[i].ext_cv);
            pthread_mutex_destroy(&db->streams[i].rotation_lock);
            pthread_mutex_destroy(&db->streams[i].pool_lock);
            for (int _b = 0; _b < SLOTCASK_POOL_BUCKETS; _b++)
                free(db->streams[i].free_slots[_b]);
        }
        free(db->streams);
        db->streams = NULL;
    }
    return -1;
}

void slotcask_close(SlotcaskDb *db) {
    /* C2: a closed handle's cached kf/seg entries stay in the process caches;
       invalidate their identity stamps so a delete-and-recreate of the same
       paths followed by a reopen re-proves them (no objlock window needed). */
    slotcask_bump_identity_epoch();
    writer_gates_destroy(db);
    pthread_mutex_destroy(&db->trim_init_lock);
    if (db->streams) {
        for (int i = 0; i < db->num_streams; i++) {
            pthread_cond_destroy(&db->streams[i].ext_cv);
            pthread_mutex_destroy(&db->streams[i].rotation_lock);
            pthread_mutex_destroy(&db->streams[i].pool_lock);
            for (int _b = 0; _b < SLOTCASK_POOL_BUCKETS; _b++)
                free(db->streams[i].free_slots[_b]);
        }
        free(db->streams);
    }
    free(db->kf_slot_refs);
    if (db->seg_slot_refs) {
        for (int i = 0; i < db->num_streams; i++)
            free(db->seg_slot_refs[i]);
        free(db->seg_slot_refs);
    }
    free(db->seg_slot_caps);
    memset(db, 0, sizeof(*db));
}

/* Sum the per-shard kf headers into total/deleted. Single source of truth
   for record counts — kf header is updated atomically inside slotcask_put /
   slotcask_delete under the kf shard's wrlock, so it cannot go stale across
   ungraceful shutdowns the way a separate text counts file can.

   Reads the 24-byte header of each shard via direct pread() rather than
   kfcache_acquire to avoid evicting hot shards from the kf cache when an
   object has more shards than FCACHE_MAX/4 (e.g. splits=4096 against a
   1024-entry cache would churn). The header is updated under the kf
   wrlock and is a power-of-2 aligned 8-byte field — pread is not torn at
   this granularity on x86_64. Worst case we read a slightly stale header
   (off by an in-flight insert) which is fine for sizing decisions.

   Cost at splits=4096: 4096 × pread(24B) ≈ 1-3ms cold, sub-ms warm.
   Returns 0 on success, -1 if any shard header cannot be read or validated. */
int slotcask_sum_kf_totals(SlotcaskDb *db,
                           uint64_t *out_total, uint64_t *out_deleted) {
    if (out_total) *out_total = 0;
    if (out_deleted) *out_deleted = 0;
    if (!db || db->num_shards <= 0) return -1;
    uint64_t total = 0, deleted = 0;
    for (int s = 0; s < db->num_shards; s++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, s);
        /* Primary path — deliberately LOCK-FREE: read the 24-byte header
         * straight from the OS page cache via pread(2), never through
         * kfcache.
         *
         * An earlier revision took each shard's kf reader here "because
         * the rwlock is the visibility boundary for the counters" — but
         * a mutation window holds one shard's WRLOCK for its entire
         * M..C span (up to BULK_COMMIT_WINDOW records of fsyncs and
         * index applies), which stalled every object-wide counter —
         * bare counts, find-total hints — for the whole window
         * (liveness regression found 2026-08-27 via the
         * bt-kf-inversion test's mid-window probe matrix).
         *
         * Tolerance contract: header counters are advisory metadata.
         * Each shard contributes an internally-consistent pair captured
         * at some instant during this call; concurrent windows mean the
         * object-level result can mix one shard's pre-window value with
         * another's post-window value — indistinguishable from the
         * interleaving a plain concurrent write already produced before
         * windowed commits existed. Dirty mmap pages back pread().
         */
        int hdr_ok = 0;
        SlotcaskKfHeader h;
        int fd = open_shed(kf_path, O_RDONLY);
        if (fd >= 0) {
            uint8_t raw[SLOTCASK_KF_HDR_SIZE], prev[SLOTCASK_KF_HDR_SIZE];
            size_t got = 0;
            /* Window commits write the counters with pwrite (not an atomic
               store), so a lock-free read can catch one half-copied (a u64
               torn across a carry). Accept a header only when two
               consecutive reads agree; a writer finishes its 8-byte copy in
               far less than a read round-trip, so this converges at once. */
            for (int attempt = 0; attempt < 4; attempt++) {
                got = 0;
                while (got < sizeof(raw)) {
                    ssize_t r = pread(fd, raw + got, sizeof(raw) - got,
                                      (off_t)got);
                    if (r < 0 && errno == EINTR) continue;
                    if (r <= 0) break;
                    got += (size_t)r;
                }
                if (got != sizeof(raw)) break;
                if (attempt > 0 && memcmp(raw, prev, sizeof(raw)) == 0) break;
                memcpy(prev, raw, sizeof(raw));
            }
            close(fd);
            if (got == sizeof(raw)) {
                memcpy(&h, raw, sizeof(h));
                hdr_ok = (h.magic == SLOTCASK_KF_MAGIC);
            }
        }
        if (!hdr_ok) {
            /* Direct read unavailable (e.g. permissions revoked after
             * first open, or a torn partial header mid-resize): fall back
             * to the ALREADY-MAPPED cached entry, which survives both.
             * Non-blocking on purpose — under contention the caller gets
             * an error instead of stalling behind a mutation window. */
            SlotcaskKfHandle kh;
            if (kfcache_try_acquire_rd(&kh, kf_path,
                                       db->slots_per_shard) != 0)
                return -1;
            if (!kh.hdr || kh.hdr->magic != SLOTCASK_KF_MAGIC) {
                kfcache_release(&kh);
                return -1;
            }
            total   += kh.hdr->total;
            deleted += kh.hdr->deleted;
            kfcache_release(&kh);
            continue;
        }
        total   += h.total;
        deleted += h.deleted;
    }
    if (out_total)   *out_total   = total;
    if (out_deleted) *out_deleted = deleted;
    return 0;
}

/* TEST-ONLY: write synthetic counters into a kf shard's header. Used by
   the resplit stress test to trip the 75 % trigger without inserting
   millions of records. Acquires the kf wrlock briefly, mutates the
   header's `total` and `deleted` fields, releases. NOT for production. */
int slotcask_test_set_kf_total(SlotcaskDb *db, int shard_id,
                               uint64_t total, uint64_t deleted) {
    if (!db || shard_id < 0 || shard_id >= db->num_shards) return -1;
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, shard_id);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 1) != 0) return -1;
    if (kh.hdr) {
        kh.hdr->total = total;
        kh.hdr->deleted = deleted;
    }
    kfcache_release(&kh);
    return 0;
}

int slotcask_exists(SlotcaskDb *db, const void *key, size_t klen) {
    if (klen > UINT16_MAX) return -1;
    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, sid_kf);
    SlotcaskKfHandle kh;
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[sid_kf] : NULL;
    if (kfcache_acquire_direct(&kh, kf_ref, kf_path,
                                db->slots_per_shard, db, sid_kf) != 0) return -1;
    uint8_t flag, sid;
    uint16_t fid;
    uint32_t off;
    int rc = kf_lookup(&kh, hash, key, klen, db->data_dir,
                       &flag, &sid, &fid, &off);
    kfcache_release(&kh);
    return (rc == 0) ? 1 : 0;
}


/* ============================================================ Bulk upsert
 *
 * Whole batch under one kfcache wrlock. The savings vs calling
 * slotcask_upsert_with_hooks per record:
 *
 *     N=78K records / shard
 *     before: 78K × 2 lock ops (wrlock acquire + release) = 156K ops
 *     after:  2 lock ops (one acquire, one release) for the whole shard
 *
 * Per-record cost still pays:
 *  - kf_lookup (linear-probe inside the held mmap, no syscall)
 *  - read_record_value if upsert (reads OLD record from segment cache)
 *  - per-stream rotation_lock + segcache wrlock for the seg_write
 *  - kf_put_new / kf_repoint (mmap atomic store, no syscall)
 *
 * Tombstoning of old slots (for upserts) happens AFTER kfcache_release
 * so segcache wrlocks for old segments don't hold the kf lock too.
 */
/* Per-record state carried across the four phases of bulk_upsert. Computed
   in Phase 1 (kf lookup), populated in Phase 3 (slot reservation), consumed
   in Phase 4 (kf commit) and Phase 5 (old-slot tombstoning). */
typedef struct {
    uint8_t  hash[16];
    size_t   old_kf_slot;
    uint8_t *old_buf;
    size_t   old_vlen;
    KfPlanResult plan;
    uint32_t old_off;
    uint32_t target_off;
    uint16_t old_fid;
    uint16_t target_fid;
    uint8_t  old_sid;
    uint8_t  old_hdr2;
    uint8_t  old_found;
    uint8_t  needs_write;
    uint8_t  target_stream;
    uint8_t  got_pool;
    uint8_t  has_plan;
    uint8_t  staged_in_wave;
} SlotcaskBulkState;

/* ============================================================ Task 4:
 * single window coordinator for every mutation path (single-record and
 * bulk, upsert and delete). See docs/plans/2026-08-21-main-durability-and-window.md
 * Task 4. Runs each Kf shard's window through P (stage payload) -> M
 * (publish marker) -> A (activate) -> I (index) -> K (kf commit) ->
 * T (tombstone OLD) -> C (clear marker), replaying forward on any
 * post-M failure instead of rolling back. */

struct SlotcaskBulkRequest;      /* request coordinator state (below) */

typedef enum {
    BULK_MUTATION_UPSERT,
    BULK_MUTATION_DELETE,
} BulkMutationKind;

typedef struct {
    int kf_shard_id;
    SlotcaskBulkRec *recs;
    SlotcaskBulkState *st;      /* per-record scratch; parallel to recs */
    size_t nrecs;
    size_t cursor;
    BulkMutationKind kind;
    const SlotcaskBulkOpts *upsert_opts;
    const SlotcaskBulkDeleteOpts *delete_opts;
    int rc;
} BulkMutationShard;

typedef struct {
    SlotcaskDb *db;
    BulkMutationShard *shards;
    size_t nshards;
    size_t window_cap;
    const SlotcaskBulkOpts *upsert_opts;
    const SlotcaskBulkDeleteOpts *delete_opts;
    _Atomic int cancelled;
    struct SlotcaskBulkRequest *req;   /* non-NULL inside a deferred
                                          request: A/I/K/P/T deferral and
                                          the request flushes key off it */
} BulkMutationTxn;

typedef struct { uint8_t sid; uint16_t fid; uint32_t off; } SegLoc;

static int segloc_cmp(const void *a, const void *b) {
    const SegLoc *x = a, *y = b;
    if (x->sid != y->sid) return x->sid < y->sid ? -1 : 1;
    if (x->fid != y->fid) return x->fid < y->fid ? -1 : 1;
    if (x->off != y->off) return x->off < y->off ? -1 : 1;
    return 0;
}

/* O(n) sortedness probe: stage builds these vectors stream-major with
   sequential append reservations, so the fresh-insert case is already
   sorted by construction and the qsort before dedup is pure overhead
   (comparator cycles were ~5% of bench profiles). Reuse-heavy patterns
   scatter fids via pool pops and fall back to the sort. */
static int segloc_is_sorted(const SegLoc *a, size_t n) {
    for (size_t i = 1; i < n; i++)
        if (segloc_cmp(&a[i - 1], &a[i]) > 0) return 0;
    return 1;
}

static int segloc_vec_append(SegLoc **dst, size_t *n, size_t *cap,
                             const SegLoc *src, size_t add) {
    if (add == 0) return 0;
    if (*n > SIZE_MAX - add) { errno = EOVERFLOW; return -1; }
    size_t need = *n + add;
    if (need > *cap) {
        size_t nc = *cap ? *cap : 16;
        while (nc < need) {
            if (nc > SIZE_MAX / 2) { errno = EOVERFLOW; return -1; }
            nc *= 2;
        }
        if (nc > SIZE_MAX / sizeof(**dst)) { errno = EOVERFLOW; return -1; }
        if (*cap) BULK_ENG_SUB(*cap * sizeof(**dst));
        BULK_ENG_ADD(nc * sizeof(**dst));
        SegLoc *v = realloc(*dst, nc * sizeof(*v));
        if (!v) {
            if (*cap) BULK_ENG_ADD(*cap * sizeof(**dst));
            BULK_ENG_SUB(nc * sizeof(**dst));
            return -1;
        }
        *dst = v;
        *cap = nc;
    }
    memcpy(*dst + *n, src, add * sizeof(*src));
    *n = need;
    return 0;
}

static int size_add_checked(size_t *total, size_t add) {
    if (*total > SIZE_MAX - add) { errno = EOVERFLOW; return -1; }
    *total += add;
    return 0;
}

static int size_vec_append(size_t **dst, size_t *n, size_t *cap,
                           const size_t *src, size_t add) {
    if (add == 0) return 0;
    if (*n > SIZE_MAX - add) { errno = EOVERFLOW; return -1; }
    size_t need = *n + add;
    if (need > *cap) {
        size_t nc = *cap ? *cap : 16;
        while (nc < need) {
            if (nc > SIZE_MAX / 2) { errno = EOVERFLOW; return -1; }
            nc *= 2;
        }
        if (nc > SIZE_MAX / sizeof(**dst)) { errno = EOVERFLOW; return -1; }
        if (*cap) BULK_ENG_SUB(*cap * sizeof(**dst));
        BULK_ENG_ADD(nc * sizeof(**dst));
        size_t *v = realloc(*dst, nc * sizeof(*v));
        if (!v) {
            if (*cap) BULK_ENG_ADD(*cap * sizeof(**dst));
            BULK_ENG_SUB(nc * sizeof(**dst));
            return -1;
        }
        *dst = v;
        *cap = nc;
    }
    memcpy(*dst + *n, src, add * sizeof(*src));
    *n = need;
    return 0;
}

/* Apply segment flags without a durability wait. `locs` is sorted.
   The request commit barrier performs the merged sync pass. Every flag
   store marks the file dirty (ENG-1): the barrier's sync-only passes
   skip clean files, so a store without the mark would never reach
   disk — the marker could be cleared with the activation bytes still
   volatile. */
static int bulk_seg_apply_flags(SlotcaskDb *db, const SegLoc *locs,
                                size_t n, uint8_t flag) {
#ifdef __linux__
    const int map_stores = n >= BULK_MAPSTORE_MIN;
#else
    const int map_stores = 0;
#endif
    size_t i = 0;
    while (i < n) {
        size_t j = i + 1;
        while (j < n && locs[j].sid == locs[i].sid &&
               locs[j].fid == locs[i].fid) j++;
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, locs[i].sid, locs[i].fid);
        SlotcaskSegHandle h;
        if (segcache_acquire_cached(&h, path, 0, 0) != 0) return -1;
        size_t hi = locs[j - 1].off + 1;
        if (hi + 18 > h.map_size) {
            segcache_release(&h);
            errno = EINVAL;
            return -1;
        }
        uint8_t *runbuf = NULL; size_t runcap = 0;
        for (size_t k = i; k < j; ) {
            /* pwrite, not a store through the mapping: a mapping store
               into a warm clean page stalls the following sync on the
               filesystem journal. Locations whose records sit back to back
               (the common bulk case: one window's payloads are reserved as
               one block) are flipped with ONE pwrite of the run, copied from
               the coherent mapping with each flag byte set; a lone record
               keeps the 1-byte write. A run only ever spans records named by
               this call, so no other writer's bytes are rewritten. */
            size_t m = k + 1, span = 0;
            if (m < j) {
                size_t first = seg_rec_span(h.map, h.map_size, locs[k].off);
                size_t end = first ? locs[k].off + first : 0;
                while (first && m < j && locs[m].off == end &&
                       end - locs[k].off < SEG_FLAG_RUN_MAX) {
                    size_t sz = seg_rec_span(h.map, h.map_size, locs[m].off);
                    if (!sz || end + sz - locs[k].off > SEG_FLAG_RUN_MAX) break;
                    end += sz; m++;
                }
                if (m > k + 1) span = end - locs[k].off;
            }
            int prc;
            if (map_stores) {
                /* Mapping stores: the segment is pre-extended and written,
                   so the page is already allocated; marked dirty below. */
                for (size_t q = k; q < j; q++)
                    __atomic_store_n(&h.map[locs[q].off + 18], flag,
                                     __ATOMIC_RELEASE);
                m = j; prc = 0;
            } else
            if (span) {
                if (span > runcap) {
                    uint8_t *nb = realloc(runbuf, span);
                    if (!nb) { prc = -1; errno = ENOMEM; goto run_done; }
                    runbuf = nb; runcap = span;
                }
                memcpy(runbuf, h.map + locs[k].off, span);
                for (size_t q = k; q < m; q++)
                    runbuf[locs[q].off - locs[k].off + 18] = flag;
                prc = seg_pwrite_full(h.fd, runbuf, span, locs[k].off);
            } else {
                m = k + 1;
                prc = seg_flag_pwrite(h.fd, locs[k].off + 18, flag);
            }
        run_done:
            if (prc != 0) {
                int err = errno ? errno : EIO;
                SegCacheEntry *e = &g_segcache[h.slot];
                durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
                free(runbuf);
                segcache_release(&h);
                errno = err;
                return -1;
            }
            k = m;
        }
        free(runbuf);
        SegCacheEntry *e = &g_segcache[h.slot];
        durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        segcache_release(&h);
        i = j;
    }
    return 0;
}

/* One (field, idx_shard, type) index flush owed by the current window;
   deduped and flushed once per unique triple after apply_window returns. */
typedef struct {
    char     field[256];        /* full index name: legal index names reach
                                   255 bytes (composite of two 127-byte
                                   fields); a truncated name would fsync a
                                   path that was never written. Bitmap
                                   sources only carry single fields
                                   (BitmapPrepareEntry.field is 128 wide and
                                   composites are btree-only), so no bitmap
                                   producer overflows this. */
    int      idx_shard;
    int      type;              /* enum IndexType */
    uint8_t  hash16[16];        /* representative hash for the flush call */
} IdxTouch;

typedef struct {
    IdxTouch *v;
    size_t n, cap;
    int failed;    /* sticky: a lost touch (overflow/OOM) is a durability
                      error — the window must fail before its marker can
                      be cleared, on both the legacy and deferred paths */
} IdxTouchSet;

/* Installed by bulk_apply_indexes_locked for the duration of the caller's
   apply_window hook (bulk windows, deferred requests and overlapped single
   writes) so the index hooks record what they touched instead of syncing.
   NULL otherwise: recovery and hooks outside a window sync directly. */
static _Thread_local IdxTouchSet *tls_idx_touch;

int idx_touch_active(void) { return tls_idx_touch != NULL; }

static int idx_touch_cmp(const void *a, const void *b);

void idx_touch_record(const char *field, int idx_shard, int type,
                      const uint8_t hash16[16]) {
    IdxTouchSet *s = tls_idx_touch;
    if (!s) return;
    /* ENG-7: never retain a truncated index name — every flush seam
       rebuilds the file path from the retained name, so a truncated
       entry would fsync a path that was never written (and quietly
       create a stray directory). Names of 256+ bytes cannot reach here
       from create-object (index specs are refused at 256), but a
       defensive fail is cheaper than a silent durability hole. */
    if (strlen(field) >= sizeof(s->v[0].field)) { s->failed = 1; return; }
    int need_grow = (s->n == s->cap);
    if (need_grow && s->cap >= 1024) {
        /* Touches arrive once per (record, index op); distinct targets are
           bounded by index fields x shards. Compact in place before
           growing so the retained set tracks distinct targets, not the
           window's record count. If compaction still leaves the buffer at
           least half full, grow anyway (no re-sort on every append). */
        qsort(s->v, s->n, sizeof(IdxTouch), idx_touch_cmp);
        size_t w = 0;
        for (size_t i = 0; i < s->n; i++)
            if (!w || idx_touch_cmp(&s->v[w - 1], &s->v[i]) != 0)
                s->v[w++] = s->v[i];
        s->n = w;
        need_grow = (s->n >= s->cap / 2);
    }
    if (need_grow) {
        IdxTouch *nv;
        /* Guard BEFORE doubling: s->cap * 2 itself must not overflow. */
        if (s->cap > SIZE_MAX / (2 * sizeof(IdxTouch))) { s->failed = 1; return; }
        size_t ncap = s->cap ? s->cap * 2 : 16;
        nv = realloc(s->v, ncap * sizeof(IdxTouch));
        if (!nv) { s->failed = 1; return; }
        s->v = nv; s->cap = ncap;
    }
    snprintf(s->v[s->n].field, sizeof(s->v[0].field), "%s", field);
    s->v[s->n].idx_shard = idx_shard;
    s->v[s->n].type = type;
    if (hash16) memcpy(s->v[s->n].hash16, hash16, 16);
    else memset(s->v[s->n].hash16, 0, 16);
    s->n++;
}

typedef struct {
    uint32_t           batch_id;
    int                kf_shard_id;
    BulkMutationShard *shard;
    BulkPlanEntry     *entries;
    size_t            *active;
    size_t             nactive;
    size_t            *kf_slots;
    size_t             nkf_slots;
    int                kf_header_changed;
    IdxTouchSet        touch;
    KfPlanRef         *abandoned;   /* reserved-but-rejected NEW-insert slots */
    size_t             nabandoned;
    /* Single-record window committed by bulk_commit_single_overlapped: the
       hooks record their index files instead of syncing them. */
    int                overlap;
    /* Deferred-request owner: set before finalize/retry so every A/I/K/T
       step can route its durability waits into the request window. */
    ReqWindow         *req_window;
    /* Exact installed marker path (publication's output buffer). The
       legacy clear uses it via kfm2_clear_by_path_sync — never a
       reconstructed ID-only name. A caller must never pass marker_path
       as a final_name. */
    char               marker_path[PATH_MAX];
    /* prepare_window ran OK: the caller's bulk_hook_ctx now owns staged
       state that exactly one of {commit_done, abort_window, release_window}
       must release at this window's exit (see bulk_commit_one_kf_window).
       hook_state is the opaque per-window hook state handed back by
       prepare_window; the move into ReqWindow transfers ownership so
       exactly one terminal callback consumes it. */
    void              *hook_state;
    int                hooks_staged;
    /* ENG-2: the index-apply hook (bulk_apply_and_sync_indexes_locked)
       consumes its staged state on first entry — a bitmap/btree failure
       leaves nothing staged, so re-running the hook on the in-place
       retry silently "succeeds" with index ops missing. Once entered,
       the hook is never re-entered in-process: retries get the stored
       outcome (a failure is the pending outcome owned by the retained
       marker's replay; a success lets the retry proceed to K without
       re-running I). */
    int                i_entered;
    int                i_rc;
    size_t             alloc_span;  /* TEST_BUILD accounting: entry/active/abandoned span */
} BulkWindowPlan;

static void bulk_window_plan_destroy(BulkWindowPlan *plan) {
    if (!plan) return;
    if (plan->alloc_span) {
        BULK_ENG_SUB(plan->alloc_span * (sizeof(BulkPlanEntry) + sizeof(size_t) + sizeof(KfPlanRef)));
    }
    free(plan->entries); free(plan->active); free(plan->kf_slots);
    free(plan->touch.v); free(plan->abandoned);
    memset(plan, 0, sizeof(*plan));
}

/* ── Deferred request state (per-shard commit pipelines) ─────────────
 * One deferred bulk request spans an entire cmd_bulk_* call. Its caller
 * processes touched shards in ascending order, holding only the current
 * shard's writer gate through replay, stage, publish, finalize, commit,
 * and terminal cleanup. Readers never take the gate. */
struct ReqWindow {
    BulkWindowPlan  plan;              /* owned; moved from the stack      */
    char            marker_path[PATH_MAX];   /* exact path, preserved     */
    SegLoc         *a_locs; size_t na, cap_a; /* activation bytes (defer) */
    SegLoc         *t_locs; size_t nt, cap_t; /* tombstone bytes (defer)  */
    size_t         *kf_slots; size_t nkf, cap_kf;
    int             kf_header_changed;
    void           *hook_state;        /* opaque per-window hook state     */
    int             published;         /* marker file exists               */
    int             marker_slot;       /* ...and it is the shard's slot    */
    int             converged;         /* A/I/K/T completed                */
    int             unlink_succeeded;  /* unlink/ENOENT completed          */
    int             cleared;           /* unlink made durable by dir fsync */
    int             hooks_staged;
    int             holes_unresolved;  /* unpublished window whose kf
                                          reservations could not be
                                          tombstoned durably: no later
                                          window of the shard may commit */
    struct {
        slotcask_bulk_terminal_window_fn commit_done;
        slotcask_bulk_terminal_window_fn release_window;
        slotcask_bulk_terminal_window_fn abort_window;
        void *ctx;
    } hooks;
};

typedef struct {
    int        used;
    int        kf_shard_id;
    int        stage_failed;
    /* Request-owned options (by value — worker-stack opts would dangle). */
    BulkMutationKind        kind;
    union {
        SlotcaskBulkOpts       upsert;
        SlotcaskBulkDeleteOpts delete_;
    } opts;
    BulkMutationShard shard;                  /* persisted executor state */
    BulkMutationTxn  txn;                     /* persisted across waves    */
    int              has_txn;
    SlotcaskBulkRec *recs; size_t nrecs;      /* caller-owned batch slice  */
    SegLoc    *p_locs; size_t np, cap_p;      /* payload bytes (epoch 1)   */
    ReqWindow *windows; size_t nwindows, cap_windows;
    ReqSlotRes *res_map; size_t res_cap;     /* cross-window planned slots */
    size_t res_count;                        /* F9: running number of used buckets in res_map (I1) */
    int        failed;                 /* EINPROGRESS / unreplayed         */
    /* ENG-13: the stage refused this shard at the 2^31-slot growth
       ceiling (capacity state, not a transient growth failure); folded
       into the caller's SlotcaskBulkShardInput.cap_reached next to
       error_no. */
    int        cap_reached;
    /* B1 per-shard pipeline outcome (folded before this shard's gate
       release; supersedes the request-wide payload_rc / publish_rc /
       marker_dir_rc / finalize_rc / commit_rc fold). */
    int        payload_failed;         /* this shard's P barrier failed    */
    int        marker_dir_failed;      /* post-publish kf-dir fsync failed */
    int        step_failed;            /* any pipeline step errored (hard) */
    int        step_errno;             /* first failing step's errno       */
    int        retained;               /* a window published && !cleared   */
} ReqShard;

typedef struct SlotcaskBulkRequest SlotcaskBulkRequest;

struct SlotcaskBulkRequest {
    SlotcaskDb *db;
    ReqShard   *shards;                /* [num_shards], indexed by kf id   */
    int         num_shards;
    char        kf_dir[PATH_MAX];
    uint64_t    nonce;                 /* per-request marker uniqueness    */
    int        *touched;               /* [ntouched] ascending, deduped    */
    size_t      ntouched;
    /* B3b: per-shard outcomes are folded into each SlotcaskBulkShardInput
       (rc / error_no) inside that shard's own pipeline; the request
       object no longer aggregates across pipeline tasks (the old
       any_pending/any_failed/saved_errno writes raced between tasks and
       are read post-join from inputs[] instead). */
};

/* ----- Phase helpers shared by the slow and fast bulk-upsert paths.
   The two paths differ only in Phase 1 (kf lookup vs skip) and Phase 4
   (per-record commit shape). Phase 2 (bucket-by-stream), Phase 3 (per-
   stream batched reserve + seg write), and Phase 5 (tombstone OLD slots)
   are byte-identical between them — extracted here so future tuning to
   either phase lands in one place. */

/* Free the stream_counts/stream_idx pair allocated by Phase 2. Safe for
   NULL inputs (cleanup-after-OOM is the common case). */
static void bulk_stream_arrays_free(SlotcaskDb *db,
                                     int *stream_counts, int **stream_idx) {
    if (stream_idx) {
        for (int s = 0; s < db->num_streams; s++) free(stream_idx[s]);
        free(stream_idx);
    }
    free(stream_counts);
}

/* Phase 2 — bucket records-needing-write by target stream. Outputs
   stream_counts (size db->num_streams) and stream_idx (array of
   pointers; NULL slot means that stream has no records). On OOM the
   helper releases its partial allocations, sets *out_counts /
   *out_idx to NULL, and returns -1. */
/* Free a bucket set produced by bulk_phase2_bucket_by_stream: the outer
 * array plus every per-stream index array it owns. */
static void bulk_free_stream_buckets(SlotcaskDb *db, int **stream_idx) {
    if (!stream_idx || !db) return;
    for (int s = 0; s < db->num_streams; s++) free(stream_idx[s]);
}

static int bulk_phase2_bucket_by_stream(SlotcaskDb *db,
                                         SlotcaskBulkState *st, size_t n,
                                         int **out_counts, int ***out_idx) {
    int *stream_counts = calloc(db->num_streams, sizeof(int));
    int **stream_idx   = calloc(db->num_streams, sizeof(int *));
    int *stream_pos    = calloc(db->num_streams, sizeof(int));
    if (!stream_counts || !stream_idx || !stream_pos) goto oom;

    for (size_t i = 0; i < n; i++) {
        if (st[i].needs_write) stream_counts[st[i].target_stream]++;
    }
    for (int s = 0; s < db->num_streams; s++) {
        if (stream_counts[s] > 0) {
            stream_idx[s] = malloc(stream_counts[s] * sizeof(int));
            if (!stream_idx[s]) goto oom;
        }
    }
    for (size_t i = 0; i < n; i++) {
        if (st[i].needs_write) {
            int s = st[i].target_stream;
            stream_idx[s][stream_pos[s]++] = (int)i;
        }
    }

    free(stream_pos);
    *out_counts = stream_counts;
    *out_idx    = stream_idx;
    return 0;

oom:
    free(stream_pos);
    bulk_stream_arrays_free(db, stream_counts, stream_idx);
    *out_counts = NULL;
    *out_idx    = NULL;
    return -1;
}

/* Task 4's P wave — reserve + write staged via seg_record_emit_pending
   (flag left at 0). The window coordinator's A step activates these once
   the marker is durable. */
#ifdef TEST_BUILD
_Atomic int g_shard_test_leftover_splits;
#endif

static void bulk_phase3_stage_pending(SlotcaskDb *db,
                                      SlotcaskBulkRec *recs, SlotcaskBulkState *st,
                                      int *stream_counts, int **stream_idx) {
    for (int s = 0; s < db->num_streams; s++) {
        int cnt = stream_counts[s];
        if (cnt == 0) continue;
        SlotcaskStream *pool = &db->streams[s];

        /* Segcache handle reuse: append reservations land in the same
           file for long consecutive runs, so hold the entry writer lock
           across the run instead of paying a path snprintf + cache
           lookup + lock pair per record. Re-acquire only when the target
           fid changes (pool pops can scatter fids); a failed acquire is
           remembered per fid so the failure path stays cheap. Holding
           the lock across a run matches the long kf-wrlock holds the
           commit path already takes. */
        SlotcaskSegHandle h;
        int have_handle = 0, cur_attempted = 0, cur_acquired = 0;
        uint16_t cur_fid = 0;
        /* Per-run free-slot cache: one batch pop per lock hold instead of
           one trylock per record against the shared stream pool. Unused
           entries return to the pool when the stream's pass ends. */
        SlotcaskFreeSlot cache[32];
        int ncache = 0;
        /* Empty-pool streak (outside a block): a fresh object's pools are empty, and the
           per-record batch pop would still pay the trylock just to learn
           that every time. After 64 consecutive empty results, stop
           probing for the rest of this stream's pass; slots pushed
           meanwhile stay pooled for later requests. */
        int empty_streak = 0;
        /* One contiguous reservation carved into the next `blk` records, taken
           only while the pool is empty. Each of them consumes exactly its own
           rec_size, failed ones included, so a block is always used up. A
           non-empty pool defers the next attempt by 64 appends. */
        int blk = 0, blk_wait = 0;
        uint32_t blk_fid = 0, blk_off = 0;
        for (int k = 0; k < cnt; k++) {
            int i = stream_idx[s][k];
            SlotcaskBulkRec *r = &recs[i];
            size_t needed = 24 + r->klen + r->vlen;
            size_t rec_size = slotcask_record_size_varlen(r->klen, r->vlen);
            int pick = -1;
            for (int c = 0; blk == 0 && c < ncache; c++)
                if (cache[c].capacity >= needed) { pick = c; break; }
            if (blk == 0 && pick < 0 && empty_streak < 64) {
                int base = ncache;
                int got = pool_try_pop_batch_for_size(pool, (uint32_t)needed,
                                                      db->slot_size,
                                                      cache + ncache,
                                                      (int)(32 - ncache));
                ncache += got;
                /* every batch entry fits `needed` by construction */
                if (got > 0) {
                    pick = base;
                    empty_streak = 0;
                } else {
                    empty_streak++;
                }
            }
            /* Rest of a larger reused slot, zeroed through this run's
               handle below: a second acquire could need the file already
               held. */
            uint32_t rest_off = 0, rest_len = 0;
            if (pick >= 0) {
                SlotcaskFreeSlot fs = cache[pick];
                cache[pick] = cache[ncache - 1];
                ncache--;
                st[i].target_fid = fs.file_id;
                st[i].target_off = fs.offset;
                st[i].got_pool = 1;
                r->slot_capacity = (uint32_t)rec_size;
                if (fs.capacity > (uint32_t)rec_size) {
                    rest_off = fs.offset + (uint32_t)rec_size;
                    rest_len = fs.capacity - (uint32_t)rec_size;
                }
            } else {
                uint32_t fid = 0, off = 0;
                r->stage_errno = 0;
                if (blk_wait > 0) {
                    blk_wait--;
                } else if (blk == 0 && ncache == 0 && empty_streak > 0 &&
                           pool_has_free(pool)) {
                    blk_wait = 64;
                } else if (blk == 0 && ncache == 0 && empty_streak > 0) {
                    size_t total = 0, seg_max = slotcask_seg_max_bytes();
                    size_t lim = seg_max < 65536 ? seg_max : 65536;
                    int m = 0;
                    while (m < 64 && k + m < cnt) {
                        const SlotcaskBulkRec *q = &recs[stream_idx[s][k + m]];
                        size_t sz = slotcask_record_size_varlen(q->klen, q->vlen);
                        if (sz > lim - total) break;
                        total += sz; m++;
                    }
                    if (m > 1 && append_reserve_single_varlen(db, pool, total,
                                                              &blk_fid, &blk_off) == 0)
                        blk = m;
                }
                if (blk > 0) {
                    fid = blk_fid; off = blk_off;
                    blk_off += (uint32_t)rec_size; blk--;
                } else if (append_reserve_single_varlen(db, pool, rec_size,
                                                        &fid, &off) != 0) {
                    r->stage_errno = errno ? errno : EIO;
                    r->status = -1;
                    continue;
                }
                st[i].target_fid = (uint16_t)fid;
                st[i].target_off = off;
                st[i].got_pool = 0;
                r->slot_capacity = (uint32_t)rec_size;
            }
            if (!cur_attempted || st[i].target_fid != cur_fid) {
                if (have_handle) segcache_release(&h);
                have_handle = 0;
                cur_fid = st[i].target_fid;
                cur_attempted = 1;
                char path[PATH_MAX];
                seg_path_for(path, db->data_dir, (uint8_t)s, cur_fid);
                cur_acquired = segcache_acquire(&h, path, 1, 0) == 0;
                have_handle = cur_acquired;
            }
            if (!cur_acquired) {
                /* Same failure the per-record path hit: release the
                   reserved capacity and fail just this record. */
                if (st[i].got_pool)
                    pool_push_free_cap(pool, st[i].target_fid,
                                       st[i].target_off,
                                       r->slot_capacity + rest_len,
                                       db->slot_size);
                r->status = -1;
                continue;
            }
            if (rest_len) {
                /* A sequential scan advances by each record's own size, so
                   the rest must read as empty and be its own free slot. */
                memset(h.map + rest_off, 0, rest_len);
#ifdef TEST_BUILD
                atomic_fetch_add(&g_shard_test_leftover_splits, 1);
#endif
                pool_push_free_cap(pool, cur_fid, rest_off, rest_len,
                                   db->slot_size);
            }
            seg_record_emit_pending(h.map + st[i].target_off, (int)rec_size,
                                    st[i].hash, r->key, r->klen,
                                    r->value, r->vlen, r->hdr2);
            SegCacheEntry *e = &g_segcache[h.slot];
            durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        }
        if (have_handle) segcache_release(&h);
        /* Return unused cached capacity — dropping it would strand the
           on-disk space outside the pool until vacuum. */
        for (int c = 0; c < ncache; c++)
            pool_push_free_cap(pool, cache[c].file_id, cache[c].offset,
                               cache[c].capacity, db->slot_size);
    }
}

/* Single-record staging for OLD-derived Task 4 records that skipped the
   parallel P wave (value_compute/require_existing/pre_commit_needs_old
   need OLD before the payload can be computed). Reserve + emit-pending +
   durable sync inline, mirroring slotcask_insert's allocation shape. */
/* Bulk-update fallback staging, batched. Records whose NEW bytes depend
   on OLD (value_rewrites_payload) cannot ride the P wave — staging needs
   the post-plan value — but they must not pay per-record pool/segcache
   traffic either. Grouped by stream, reserved with batched pool pops
   (empty-streak guarded, mirroring bulk_phase3_stage_pending), then
   emitted in (fid, offset) runs: one segcache handle per run, and for
   legacy windows (sync_now) one msync+fdatasync per run instead of per
   record. Deferred requests leave the bytes dirty — the window's batched
   D5 pass (bulk_sync_fallback_payloads) makes them durable before the
   marker (invariant I2). Per-record failures mirror the old
   single-record path: status=-1 plus pool push-back, siblings unaffected. */

typedef struct { int i; uint32_t cap; uint64_t key; } BulkFbRunEnt;

/* One collected kf-chain candidate for a bulk-delete record: gkey packs
   (stream_id, file_id, collection seq) so the batch verify can group by
   segment file with qsort while chain order within a record survives. */
typedef struct { int li; size_t slot; uint64_t gkey; } BulkDelCand;

static int bulk_del_cand_cmp(const void *a, const void *b) {
    uint64_t x = ((const BulkDelCand *)a)->gkey;
    uint64_t y = ((const BulkDelCand *)b)->gkey;
    return x < y ? -1 : x > y ? 1 : 0;
}

static int bulk_fb_run_cmp(const void *a, const void *b) {
    uint64_t x = ((const BulkFbRunEnt *)a)->key;
    uint64_t y = ((const BulkFbRunEnt *)b)->key;
    return x < y ? -1 : x > y ? 1 : 0;
}

static void bulk_stage_fallback_batch(SlotcaskDb *db, SlotcaskBulkRec *recs,
                                      SlotcaskBulkState *st,
                                      const int *idx, int n, int sync_now) {
    BulkFbRunEnt *run = malloc((size_t)n * sizeof(*run));
    if (!run) {
        /* Allocation failure fails this window's fallback records
           cleanly. The shard pipeline reports a hard pre-marker failure;
           its publish path aborts any staged hook state. */
        for (int j = 0; j < n; j++) recs[idx[j]].status = -1;
        return;
    }
    for (int s = 0; s < db->num_streams; s++) {
        SlotcaskStream *pool = &db->streams[s];
        SlotcaskFreeSlot cache[32];
        int ncache = 0, empty_streak = 0;
        int cnt = 0;
        for (int j = 0; j < n; j++) {
            int i = idx[j];
            SlotcaskBulkRec *r = &recs[i];
            if (r->status != 0 || st[i].target_stream != (uint8_t)s) continue;
            size_t needed = 24 + r->klen + r->vlen;
            size_t rec_size = slotcask_record_size_varlen(r->klen, r->vlen);
            int pick = -1;
            for (int c = 0; c < ncache; c++)
                if (cache[c].capacity >= needed) { pick = c; break; }
            if (pick < 0 && empty_streak < 64) {
                int base = ncache;
                int got = pool_try_pop_batch_for_size(pool, (uint32_t)needed,
                                                      db->slot_size,
                                                      cache + ncache,
                                                      (int)(32 - ncache));
                ncache += got;
                if (got > 0) { pick = base; empty_streak = 0; }
                else empty_streak++;
            }
            uint16_t fid; uint32_t off; uint32_t cap;
            if (pick >= 0) {
                fid = cache[pick].file_id;
                off = cache[pick].offset;
                cap = cache[pick].capacity;
                st[i].got_pool = 1;
                cache[pick] = cache[ncache - 1];
                ncache--;
            } else {
                uint32_t f32, o32;
                r->stage_errno = 0;
                if (append_reserve_single_varlen(db, pool, rec_size,
                                                 &f32, &o32) != 0) {
                    r->stage_errno = errno ? errno : EIO;
                    r->status = -1;
                    continue;
                }
                fid = (uint16_t)f32; off = o32; cap = (uint32_t)rec_size;
                st[i].got_pool = 0;
            }
            st[i].target_fid = fid;
            st[i].target_off = off;
            r->slot_capacity = (uint32_t)rec_size;
            run[cnt].i = i;
            run[cnt].cap = cap;
            run[cnt].key = ((uint64_t)fid << 32) | off;
            cnt++;
        }
        if (!cnt) {
            for (int c = 0; c < ncache; c++)
                pool_push_free_cap(pool, cache[c].file_id, cache[c].offset,
                                   cache[c].capacity, db->slot_size);
            continue;
        }
        qsort(run, (size_t)cnt, sizeof(*run), bulk_fb_run_cmp);

        int j = 0;
        while (j < cnt) {
            uint16_t fid = (uint16_t)(run[j].key >> 32);
            int jend = j;
            while (jend < cnt && (uint16_t)(run[jend].key >> 32) == fid) jend++;
            char path[PATH_MAX];
            seg_path_for(path, db->data_dir, (uint8_t)s, fid);
            SlotcaskSegHandle h;
            if (segcache_acquire(&h, path, 1, 0) != 0) {
                for (int k = j; k < jend; k++) {
                    int i = run[k].i;
                    recs[i].status = -1;
                    if (st[i].got_pool)
                        pool_push_free_cap(pool, fid, st[i].target_off,
                                           recs[i].slot_capacity,
                                           db->slot_size);
                }
                j = jend;
                continue;
            }
            for (int k = j; k < jend; k++) {
                int i = run[k].i;
                uint32_t off = (uint32_t)(run[k].key & 0xffffffffu);
                uint32_t cap = run[k].cap;
                seg_record_emit_pending(h.map + off,
                    (int)slotcask_record_size_varlen(recs[i].klen,
                                                     recs[i].vlen),
                    st[i].hash, recs[i].key, recs[i].klen, recs[i].value,
                    recs[i].vlen, recs[i].hdr2);
                /* Same invariant the P wave enforces when it reuses a larger slot
                   a reused slot larger than the record must not
                   leave stale bytes past the record header, or readers
                   that stride by header size misparse what follows. */
                if (cap > (uint32_t)slotcask_record_size_varlen(recs[i].klen,
                                                                recs[i].vlen)) {
                    uint32_t rs = (uint32_t)slotcask_record_size_varlen(
                        recs[i].klen, recs[i].vlen);
                    memset(h.map + off + rs, 0, cap - rs);
                    pool_push_free_cap(pool, fid, off + rs, cap - rs,
                                       db->slot_size);
                }
                st[i].needs_write = 1;
            }
            if (sync_now) {
                uint32_t lo = (uint32_t)(run[j].key & 0xffffffffu);
                int last = run[jend - 1].i;
                uint32_t hi = st[last].target_off + run[jend - 1].cap;
                SegCacheEntry *se = &g_segcache[h.slot];
                int rc = seg_sync_begin(se);
                if (rc == 0) {
                    rc = durability_sync_mapped_range(h.map, lo, hi - lo,
                                                      h.fd);
                    seg_sync_end(se, rc);
                }
                if (rc != 0) {
                    for (int k = j; k < jend; k++) {
                        int i = run[k].i;
                        recs[i].status = -1;
                        st[i].needs_write = 0;
                        if (st[i].got_pool)
                            pool_push_free_cap(pool, fid, st[i].target_off,
                                               recs[i].slot_capacity,
                                               db->slot_size);
                    }
                }
            } else {
                durability_mark_dirty(&g_segcache[h.slot].dirty,
                                      &g_segcache[h.slot].dirty_since_ms);
            }
            segcache_release(&h);
            j = jend;
        }
        for (int c = 0; c < ncache; c++)
            pool_push_free_cap(pool, cache[c].file_id, cache[c].offset,
                               cache[c].capacity, db->slot_size);
    }
    free(run);
}

/* ============================================================ Task 4:
 * window coordinator step functions (P/A/I/K/T/C + replay), built on the
 * Phase 2/3 helpers above and the marker/kf primitives earlier in this
 * file. See docs/plans/2026-08-21-main-durability-and-window.md Task 4. */

static int kf_shard_acquire(SlotcaskKfHandle *kh, const SlotcaskDb *db,
                            int kf_shard_id, int writer);

/* Grouped OLD reads under the writer — same file-run discipline as the
   Phase 1b grouping above (sort by (sid,fid,off), one segcache rdlock
   per file). */
static int bulk_read_old_values(SlotcaskDb *db, SlotcaskBulkRec *recs,
                                SlotcaskBulkState *st,
                                int *idx, int nidx) {
    SLOTCASK_SORT_IDX_BY_SEG_LOC(idx, nidx, st);
    int k = 0;
    while (k < nidx) {
        int run_end = k + 1;
        uint8_t sid = st[idx[k]].old_sid;
        uint16_t fid = st[idx[k]].old_fid;
        while (run_end < nidx &&
               st[idx[run_end]].old_sid == sid && st[idx[run_end]].old_fid == fid)
            run_end++;
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, sid, fid);
        SlotcaskSegHandle h;
        if (segcache_acquire(&h, path, 0, 0) != 0) {
            for (int j = k; j < run_end; j++) recs[idx[j]].status = -1;
            k = run_end;
            continue;
        }
        for (int j = k; j < run_end; j++) {
            SlotcaskBulkRec *r = &recs[idx[j]];
            SlotcaskBulkState *s = &st[idx[j]];
            const uint8_t *rec = h.map + s->old_off;
            if (__atomic_load_n(&rec[18], __ATOMIC_ACQUIRE) != 1) { r->status = -1; continue; }
            uint16_t klen = seg_rec_klen(rec);
            uint32_t vlen = seg_rec_vlen(rec);
            if (klen != r->klen || memcmp(rec + 24, r->key, r->klen) != 0) { r->status = -1; continue; }
            uint8_t *buf = malloc(vlen ? vlen : 1);
            if (!buf) { r->status = -1; continue; }
            BULK_ENG_ADD(vlen ? vlen : 1);
            if (vlen) memcpy(buf, rec + 24 + r->klen, vlen);
            s->old_buf = buf;
            s->old_vlen = vlen;
            s->old_hdr2 = rec[19];
            /* Echo back onto the public rec so a caller-supplied
               apply_window (query_bulk.c) can see OLD too -- it reads
               r->old_value directly and has no access to this file's
               internal st[] array, unlike value_compute/pre_commit/marker
               composition which already fall back to s->old_buf. Freed by
               the s->old_buf cleanup loop at the end of
               bulk_commit_one_kf_window, after every consumer (including
               apply_window) has run. */
            r->old_value = buf;
            r->old_vlen = vlen;
            r->old_hdr2 = rec[19];
        }
        segcache_release(&h);
        k = run_end;
    }
    return 0;
}

static int bulk_plan_window_locked(BulkMutationTxn *txn,
                                   BulkMutationShard *shard,
                                   size_t begin, size_t end,
                                   SlotcaskKfHandle *kh,
                                   BulkWindowPlan *plan) {
    SlotcaskBulkRec *recs = shard->recs;
    SlotcaskBulkState *st = shard->st;
    const SlotcaskBulkOpts *uo = shard->kind == BULK_MUTATION_UPSERT
                                 ? txn->upsert_opts : NULL;
    size_t span = end - begin;
    int *old_idx = NULL;
    KfPlanRef *reserved_plans = NULL;
    BulkDelCand *cands = NULL;
    int *cand_base = NULL, *cand_cnt = NULL, *cand_done = NULL;
    size_t nreserved = 0;

    /* Refused before the marker: a write that cannot be synced would leave
       one pending, and the marker blocks the whole keyfile. */
    if (kh->slot >= 0 && atomic_load(&g_kfcache[kh->slot].sync_failed)) {
        errno = EIO;
        return -1;
    }

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_P);
    durability_test_pause(txn->db->data_dir, "win-P");

    plan->batch_id = (uint32_t)begin;
    plan->kf_shard_id = shard->kf_shard_id;
    plan->shard = shard;
    plan->entries = calloc(span, sizeof(*plan->entries));
    plan->active = calloc(span, sizeof(*plan->active));
    plan->abandoned = calloc(span, sizeof(*plan->abandoned));
    plan->alloc_span = span;
    if (plan->entries && plan->active && plan->abandoned)
        BULK_ENG_ADD(span * (sizeof(BulkPlanEntry) + sizeof(size_t) + sizeof(KfPlanRef)));
    old_idx = malloc(span * sizeof(int));
    reserved_plans = calloc(span, sizeof(*reserved_plans));
    if (old_idx) BULK_ENG_ADD(span * sizeof(int));
    if (reserved_plans) BULK_ENG_ADD(span * sizeof(*reserved_plans));
    if (!plan->entries || !plan->active || !plan->abandoned || !old_idx ||
        !reserved_plans) goto oom;
    int nold = 0;
    /* Bulk-delete key verification is batched: candidates are collected
       per record during planning (no segment I/O), then verified with one
       segcache handle per (stream, file) run after the loop. The
       per-record verify round trips dominated bulk-delete planning. */
    int delete_kind = (shard->kind == BULK_MUTATION_DELETE);
    int ncand = 0;
    if (delete_kind) {
        cands     = malloc(span * 4 * sizeof(*cands));
        cand_base = calloc(span, sizeof(*cand_base));
        cand_cnt  = calloc(span, sizeof(*cand_cnt));
        cand_done = calloc(span, sizeof(*cand_done));
        if (!cands || !cand_base || !cand_cnt || !cand_done) goto oom;
        BULK_ENG_ADD(span * (4 * sizeof(*cands) + 3 * sizeof(int)));
    }

    for (size_t i = begin; i < end; i++) {
        SlotcaskBulkRec *r = &recs[i];
        SlotcaskBulkState *s = &st[i];
        uint8_t old_flag = 0;
        int found;

        r->status = 0;
        r->stage_errno = 0;
        r->was_update = 0;
        if (r->klen > UINT16_MAX || r->vlen > UINT32_MAX ||
            (size_t)24 + r->klen + r->vlen > (size_t)txn->db->slot_size) {
            r->status = -1;
            continue;               /* staged payload (if any) stays flag=0 */
        }
        bulk_rec_hash(r, s->hash);
        s->target_stream = (uint8_t)((unsigned)s->hash[15] %
                                     (unsigned)txn->db->num_streams);

        if (delete_kind) {
            /* Deferred key verification: collect this record's live
               hash-match candidates from the kf chain without touching
               segments; the whole window's candidates are verified per
               segment file after the loop. Cap 4: >4 live 128-bit-hash
               matches for one key is not a reachable chain. */
            int li = (int)(i - begin);
            int base = ncand;
            size_t slots4[4];
            int got = kf_collect_live_candidates(kh, s->hash, slots4, 4);
            cand_base[li] = base;
            cand_cnt[li] = got;
            for (int c2 = 0; c2 < got; c2++) {
                SlotcaskKfEntry *e = &kh->map[slots4[c2]];
                cands[base + c2].li = li;
                cands[base + c2].slot = slots4[c2];
                cands[base + c2].gkey = ((uint64_t)e->stream_id << 40) |
                                        ((uint64_t)e->file_id << 24) |
                                        (uint64_t)((base + c2) & 0xffffffu);
            }
            ncand += got;
            s->needs_write = 1;
            continue;
        }

        int lrc = kf_lookup_with_slot(kh, s->hash, r->key, r->klen,
                                      txn->db->data_dir, &old_flag,
                                      &s->old_sid, &s->old_fid,
                                      &s->old_off, &s->old_kf_slot);
        if (lrc == -2) { r->status = -1; continue; }
        found = (lrc == 0);
        s->old_found = (uint8_t)(found ? 1 : 0);

        if (found && uo && (uo->if_not_exists || r->if_not_exists)) {
            r->status = -2; r->was_update = 1;
            continue;               /* CAS reject: retire staged payload */
        }
        if (!found && uo && uo->require_existing) { r->status = -2; continue; }

        if (uo && uo->value_compute && !found) {
            /* No OLD to fetch for a fresh insert: call straight away with
               old=NULL (mirrors upsert_slow_path's check_fn(NULL, ...) for
               the not-found case). */
            if (uo->value_compute(NULL, r) != 0) { r->status = -2; continue; }
        } else if (uo && (uo->value_compute || uo->pre_commit_needs_old)) {
            if (found && r->old_value == NULL) old_idx[nold++] = (int)i;
        }
        r->was_update = found ? 1 : 0;
        s->needs_write = 1;
    }

    if (delete_kind && ncand > 0) {
        /* Verify all candidates grouped by segment file: first verified
           candidate (chain order within a record) wins. */
        qsort(cands, (size_t)ncand, sizeof(*cands), bulk_del_cand_cmp);
        int j = 0;
        while (j < ncand) {
            uint64_t g = cands[j].gkey;
            int jend = j;
            while (jend < ncand && cands[jend].gkey == g) jend++;
            char path[PATH_MAX];
            seg_path_for(path, txn->db->data_dir, (uint8_t)(g >> 40),
                         (uint16_t)((g >> 24) & 0xffffu));
            SlotcaskSegHandle h;
            if (segcache_acquire(&h, path, 0, 0) != 0) {
                /* I/O error, not "not found": fail the affected records
                   (status=-1) unless another file already verified them. */
                for (int k = j; k < jend; k++) {
                    int li = cands[k].li;
                    if (cand_done[li] || recs[begin + li].status != 0) continue;
                    recs[begin + li].status = -1;
                    st[begin + li].needs_write = 0;
                }
                j = jend;
                continue;
            }
            for (int k = j; k < jend; k++) {
                int li = cands[k].li;
                if (cand_done[li]) continue;
                SlotcaskBulkRec *r = &recs[begin + li];
                if (r->status != 0) continue;
                SlotcaskKfEntry *e = &kh->map[cands[k].slot];
                const uint8_t *rec = h.map + e->offset;
                if (seg_rec_klen(rec) != r->klen ||
                    memcmp(rec + 24, r->key, r->klen) != 0)
                    continue;
                SlotcaskBulkState *s = &st[begin + li];
                s->old_found = 1;
                s->old_sid = e->stream_id;
                s->old_fid = e->file_id;
                s->old_off = e->offset;
                s->old_kf_slot = cands[k].slot;
                cand_done[li] = 1;
            }
            segcache_release(&h);
            j = jend;
        }
    }
    if (delete_kind) {
        /* Old-value fetch gating (indexed/CAS deletes) for verified
           records; not-found post pass fails the rest. Runs for EVERY
           delete window — including ncand==0 (nothing found), where the
           missing pass would let a delete of a missing key succeed. */
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkRec *r = &recs[i];
            SlotcaskBulkState *s = &st[i];
            if (r->status != 0) continue;
            if (s->old_found) {
                if (txn->delete_opts &&
                    (txn->delete_opts->pre_commit_needs_old ||
                     txn->delete_opts->prepare_window ||
                     txn->delete_opts->apply_window) &&
                    r->old_value == NULL)
                    old_idx[nold++] = (int)i;
            } else {
                r->status = -2;         /* not found */
                s->needs_write = 0;
            }
        }
        BULK_ENG_SUB(span * (4 * sizeof(*cands) + 3 * sizeof(int)));
        free(cands); free(cand_base); free(cand_cnt); free(cand_done);
        cands = NULL; cand_base = NULL; cand_cnt = NULL; cand_done = NULL;
    }

    /* Marking the old record dead comes after the marker; on a segment with
       a failed sync it can never succeed. */
    if (sync_failed_any()) {
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkRec *r = &recs[i];
            SlotcaskBulkState *s = &st[i];
            if (r->status != 0 || !s->needs_write || !s->old_found) continue;
            char path[PATH_MAX];
            seg_path_for(path, txn->db->data_dir, s->old_sid, s->old_fid);
            if (!sync_failed_path(path)) continue;
            r->status = -1;
            r->stage_errno = EIO;
            s->needs_write = 0;
        }
    }

    if (nold > 0) {
        bulk_read_old_values(txn->db, recs, st, old_idx, nold);
        for (int j = 0; j < nold; j++) {
            int i = old_idx[j];
            if (recs[i].status != 0) continue;
            const void *ov = recs[i].old_value ? recs[i].old_value : st[i].old_buf;
            size_t ol = recs[i].old_value ? recs[i].old_vlen : st[i].old_vlen;
            SlotcaskOldRecord old_rec = { (const uint8_t *)ov, ol,
                                          recs[i].old_hdr2 };
            if (uo && uo->value_compute &&
                uo->value_compute(st[i].old_found ? &old_rec : NULL,
                                  &recs[i]) != 0) {
                recs[i].status = -2;
                st[i].needs_write = 0;
            }
        }
    }

    if (shard->kind == BULK_MUTATION_UPSERT) {
        /* value_compute can replace NEW metadata after entry validation.
           Reject its invalid generation before fallback payload emission. */
        for (size_t i = begin; i < end; i++) {
            if (recs[i].status == 0 && !srec_flags_valid(recs[i].hdr2)) {
                recs[i].status = -1;
                st[i].needs_write = 0;
                errno = EINVAL;
                goto hard_fail;
            }
        }
        /* Fallback staging is batched after the planning loop: these
           records could not ride the P wave (their NEW bytes depend on
           OLD), but they stage exactly like it — grouped by stream,
           batched pool pops, fid-run emission (see
           bulk_stage_fallback_batch). */
        int *fb_idx = malloc((size_t)(end - begin) * sizeof(*fb_idx));
        int fb_n = 0;
        if (fb_idx) BULK_ENG_ADD((size_t)(end - begin) * sizeof(*fb_idx));
        if (!fb_idx) {
            for (size_t i = begin; i < end; i++) recs[i].status = -1;
            errno = ENOMEM;
            goto oom;
        }
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkRec *r = &recs[i];
            SlotcaskBulkState *s = &st[i];
            if (r->status != 0 || !s->needs_write) continue;

            if (!s->old_found) {
                const ReqSlotRes *res_map = NULL;
                size_t res_cap = 0;
                size_t res_count = 0;
                if (txn->req) {
                    ReqShard *rs = &txn->req->shards[shard->kf_shard_id];
                    res_map = rs->res_map;
                    res_cap = rs->res_cap;
                    res_count = rs->res_count;
                    /* ENG-6 defence in depth: a deferred upsert window
                       never plans without the cross-window reservation
                       map. Unreachable while the stage fails closed on
                       the alloc (the map is allocated before staging);
                       if some future caller reached here without one,
                       the window would double-book another window's
                       still-flag-0 slot. Same unwind as any other plan
                       failure: no has_plan, no reserved_plans entry. */
                    if (!res_map && shard->kind == BULK_MUTATION_UPSERT) {
                        r->status = -1;
                        continue;
                    }
                }
                int prc = kf_plan_window_insert_slot(txn->db, kh, s->hash,
                                                     r->key, r->klen,
                                                     txn->db->data_dir,
                                                     reserved_plans, nreserved,
                                                     recs,
                                                     res_map, res_cap,
                                                     res_count,
                                                     &s->plan);
                if (prc != 0) {
                    /* ENG-13 D6: a growth-ceiling refusal rides the record
                       so single-write callers can map it to KF_ECAP and
                       request callers to the shard-full why; every other
                       plan failure stays a faceless per-record -1. */
                    if (prc == KF_PLAN_CAP_REACHED) r->cap_reached = 1;
                    r->status = -1;
                    continue;
                }
                s->has_plan = 1;
                reserved_plans[nreserved++] = (KfPlanRef){
                    .target_slot = s->plan.target_slot,
                    .rec_idx = (uint32_t)i,
                    .reused_tomb = s->plan.reused_tomb,
                };
                if (txn->req) {
                    ReqShard *rs = &txn->req->shards[shard->kf_shard_id];
                    if (req_res_insert(rs->res_map, rs->res_cap,
                                       s->plan.target_slot, s->hash, r))
                        rs->res_count++;
                }
            }
            /* OLD-derived records never went through the P wave (their
               NEW bytes depend on OLD): collected here, staged in one
               batched pass below. Legacy windows (txn->req == NULL) sync
               each emitted run inline — durability lands before the ack;
               deferred requests leave the bytes dirty for the window's
               batched D5 pass before the marker. */
            if (!s->staged_in_wave)
                fb_idx[fb_n++] = (int)i;
        }
        if (fb_n > 0)
            bulk_stage_fallback_batch(txn->db, recs, st, fb_idx, fb_n,
                                      txn->req == NULL);
        BULK_ENG_SUB((size_t)(end - begin) * sizeof(*fb_idx));
        free(fb_idx);
    }

    /* Physical kf location + pre_commit: fired under the held kf wrlock,
       after the target slot (existing or freshly planned) is known and the
       NEW payload is staged, before the window marker is published — same
       ordering guarantee slotcask_upsert_with_hooks / bulk_upsert_in_kfshard
       give today. kf_shard/kf_slot are written unconditionally (even on a
       pre_commit rejection) so a caller that already captured them via an
       earlier hook sees a consistent value, matching the struct's "written
       BEFORE pre_commit fires" contract. */
    if (shard->kind == BULK_MUTATION_UPSERT) {
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkRec *r = &recs[i];
            SlotcaskBulkState *s = &st[i];
            if (r->status != 0 || !s->needs_write) continue;
            r->kf_shard = shard->kf_shard_id;
            r->kf_slot = s->old_found ? (uint32_t)s->old_kf_slot
                                       : (uint32_t)s->plan.target_slot;
            if (uo && uo->pre_commit) {
                const void *ov = r->old_value ? r->old_value : s->old_buf;
                size_t ol = r->old_value ? r->old_vlen : s->old_vlen;
                SlotcaskOldRecord old_rec = { (const uint8_t *)ov, ol, r->old_hdr2 };
                if (uo->pre_commit(s->old_found ? &old_rec : NULL, r,
                                   s->old_found) != 0) {
                    r->status = -1;
                    s->needs_write = 0;
                }
            }
        }
    } else if (shard->kind == BULK_MUTATION_DELETE) {
        const SlotcaskBulkDeleteOpts *dopt = txn->delete_opts;
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkRec *r = &recs[i];
            SlotcaskBulkState *s = &st[i];
            if (r->status != 0 || !s->needs_write) continue;
            r->kf_shard = shard->kf_shard_id;
            r->kf_slot = (uint32_t)s->old_kf_slot;
            if (dopt && dopt->pre_commit) {
                const void *ov = r->old_value ? r->old_value : s->old_buf;
                size_t ol = r->old_value ? r->old_vlen : s->old_vlen;
                SlotcaskOldRecord old_rec = { (const uint8_t *)ov, ol, r->old_hdr2 };
                if (dopt->pre_commit(&old_rec, r) != 0) {
                    r->status = -2;
                    s->needs_write = 0;
                }
            }
        }
    }

    if (shard->kind == BULK_MUTATION_UPSERT && uo && uo->prepare_window && uo->apply_window) {
        size_t n = 0;
        for (size_t i = begin; i < end; i++)
            if (recs[i].status == 0 && st[i].needs_write)
                plan->active[n++] = i;
        void *window_state = NULL;
        if (uo->prepare_window(recs, plan->active, n, uo->bulk_hook_ctx,
                               &window_state) != 0)
            goto hard_fail;                 /* failed prepare self-cleans */
        plan->hook_state = window_state;
        plan->hooks_staged = 1;
        /* hook may have set status=-1/-2 (policy); rebuild below */
    } else if (shard->kind == BULK_MUTATION_DELETE && txn->delete_opts &&
              txn->delete_opts->prepare_window) {
        size_t n = 0;
        for (size_t i = begin; i < end; i++)
            if (recs[i].status == 0 && st[i].needs_write)
                plan->active[n++] = i;
        void *window_state = NULL;
        if (txn->delete_opts->prepare_window(recs, plan->active, n,
                               txn->delete_opts->bulk_hook_ctx,
                               &window_state) != 0) goto hard_fail;
        plan->hook_state = window_state;
        plan->hooks_staged = 1;
    }

    plan->nactive = 0;
    plan->nabandoned = 0;
    for (size_t i = begin; i < end; i++) {
        SlotcaskBulkState *s = &st[i];
        if (recs[i].status != 0) {
            /* A NEW-insert's kf slot was reserved by kf_plan_window_insert_
               slot above (s->has_plan) but the record never made it into
               plan->active -- rejected by pre_commit or prepare_window
               after the reservation. Nothing else in this window's commit
               writes that slot, so it stays flag==0 and can hard-stop the
               probe chain for another record in the same window whose
               accepted slot lands further along it. Queue it for
               tombstoning in the K phase. */
            if (shard->kind == BULK_MUTATION_UPSERT && s->has_plan)
                plan->abandoned[plan->nabandoned++] = (KfPlanRef){
                    .target_slot = s->plan.target_slot,
                    .rec_idx = (uint32_t)i,
                    .reused_tomb = s->plan.reused_tomb,
                };
            continue;
        }
        if (!s->needs_write) continue;
        BulkPlanEntry *e = &plan->entries[plan->nactive];
        memset(e, 0, sizeof(*e));
        e->slot.magic = KF_BATCH_MARKER_ENTRY_MAGIC;
        e->slot.op = shard->kind == BULK_MUTATION_DELETE
                     ? KF_MARKER_OP_DELETE : KF_MARKER_OP_UPSERT;
        /* Inserts must persist their pre-selected target slot: replay's
           idempotent-insert path (kf_marker_replay_upsert_entry_locked)
           trusts marker->kf_slot verbatim for a bulk marker and refuses to
           re-probe it, to avoid a recovery-time resplit relocating the
           record out from under an already-durable bitmap bit. */
        e->slot.kf_slot = s->old_found ? (uint32_t)s->old_kf_slot
                                        : (uint32_t)s->plan.target_slot;
        e->slot.has_old = s->old_found;
        e->slot.old_stream_id = s->old_sid;
        e->slot.old_file_id = s->old_fid;
        e->slot.old_offset = s->old_off;
        /* A delete never has a NEW payload -- kf_marker_op_valid() requires
           new_stream_id/new_file_id/new_offset to stay exactly 0 for
           op==DELETE. s->target_stream is computed unconditionally above
           (from the key hash, before the delete/upsert split) even though
           delete never stages or consumes a NEW location; copying it here
           regardless of shard->kind produced a marker with a nonzero
           new_stream_id that kfm2_read_batch_marker's op_valid check
           rejects as corrupt on replay -- only reachable once something
           (a crash) leaves the marker on disk long enough to be read back,
           since a normal run always clears it first. */
        if (shard->kind != BULK_MUTATION_DELETE) {
            e->slot.new_stream_id = s->target_stream;
            e->slot.new_file_id = s->target_fid;
            e->slot.new_offset = s->target_off;
        }
        plan->active[plan->nactive++] = i;
    }
    BULK_ENG_SUB(span * sizeof(int));
    BULK_ENG_SUB(span * sizeof(*reserved_plans));
    free(old_idx);
    free(reserved_plans);
    return 0;

oom:
hard_fail:
    free(cands);
    free(cand_base);
    free(cand_cnt);
    free(cand_done);
    BULK_ENG_SUB(span * sizeof(int));
    BULK_ENG_SUB(span * sizeof(*reserved_plans));
    free(old_idx);
    free(reserved_plans);
    return -1;
}

/* ── Marker V2 serializer: header + nactive slots, checksums patched.
   No variable-length spans — replay re-derives bytes from the segment
   records each slot names. Both the legacy publisher and the deferred
   publish half serialize through this one function. */
static int bulk_build_window_marker_v2(const BulkWindowPlan *plan,
                                       uint8_t **out_buf,
                                       size_t *out_len) {
    *out_buf = NULL;
    *out_len = 0;
    if (!plan || plan->nactive == 0 || plan->nactive > 16384) {
        errno = EINVAL;
        return -1;
    }
    BatchMarkerHeader hdr = {
        .magic = KF_BATCH_MARKER_MAGIC,
        .version = KF_BATCH_MARKER_VERSION,
        .count = (uint32_t)plan->nactive,
        .reserved = 0,
    };
    size_t len = sizeof(hdr) + (size_t)plan->nactive * sizeof(KfMarkerSlot);
    uint8_t *buf = malloc(len);
    if (!buf) return -1;
    memcpy(buf, &hdr, sizeof(hdr));
    for (size_t i = 0; i < plan->nactive; i++) {
        KfMarkerSlot slot = plan->entries[i].slot;
        slot.checksum = 0;
        slot.checksum = XXH32(&slot, offsetof(KfMarkerSlot, checksum), 0);
        memcpy(buf + sizeof(hdr) + i * sizeof(slot), &slot, sizeof(slot));
    }
    *out_buf = buf;
    *out_len = len;
    return 0;
}

static int bulk_publish_window_marker_locked(BulkMutationTxn *txn,
                                             SlotcaskKfHandle *kh,
                                             BulkWindowPlan *plan) {
    char kf_dir[PATH_MAX], final[128];
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc;

    (void)kh;
    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_M);
    durability_test_pause(txn->db->data_dir, "win-M");
    durability_test_pause(txn->db->data_dir, "bulk-window-prepared");
    if (plan->nactive == 0) return 0;
    if (bulk_build_window_marker_v2(plan, &buf, &len) != 0) return -1;
    snprintf(kf_dir, sizeof(kf_dir), "%s/data/kf", txn->db->data_dir);
    /* Legacy/single windows keep the nonce-less final name; the MarkerRef
       scan recognizes it (nonce 0). The gate replayed and cleared any
       retained marker for this (shard, batch) before planning, so the
       no-replace link below can never collide with a live intent. */
    snprintf(final, sizeof(final), "%03x_batch_%u_marker.dat",
             (unsigned)plan->kf_shard_id, plan->batch_id);
    {
        int fail_now = SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_M);
        if (fail_now && !SHARD_TEST_FAIL_POSTLINK) {
            free(buf);
            return -1;
        }
        /* Slot first (one pwrite + fdatasync); a busy/unusable slot
           (rc 2) falls back to the marker file. rc 0/1/-1 mean the same
           as for marker_publish_and_sync_dir. */
        rc = marker_slot_publish(kf_dir, plan->kf_shard_id, plan->batch_id,
                                 buf, len, plan->marker_path);
        if (rc == 2)
            rc = marker_publish_and_sync_dir(kf_dir, final, buf, len,
                                             plan->marker_path);
        free(buf);
        if (fail_now && SHARD_TEST_FAIL_POSTLINK && rc == 0) rc = 1;
    }
    return rc;
}

#ifdef TEST_BUILD
/* ENG-1 red-proof counter: segment file groups that ACTUALLY performed
   their msync+fdatasync (not skipped as clean) while syncing the commit
   barrier's A pass (activation). 0 after every deferred fresh-insert
   request on the unfixed tree; >= 1 once bulk_seg_apply_flags marks the
   activation stores dirty. Reset via slotcask_test_seg_sync_a_pass_reset. */
static _Atomic long g_slotcask_test_seg_sync_a_pass;
long slotcask_test_seg_sync_groups_a_pass(void) {
    return atomic_load(&g_slotcask_test_seg_sync_a_pass);
}
void slotcask_test_seg_sync_a_pass_reset(void) {
    atomic_store(&g_slotcask_test_seg_sync_a_pass, 0);
}
int slotcask_test_seg_dirty(SlotcaskDb *db, uint8_t sid, uint16_t fid) {
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, sid, fid);
    SlotcaskSegHandle h;
    if (segcache_acquire(&h, path, 0, 0) != 0) return -1;
    int dirty = 0;
    if (h.slot >= 0)
        dirty = atomic_load_explicit(&g_segcache[h.slot].dirty,
                                     memory_order_acquire);
    segcache_release(&h);
    return dirty;
}
#endif

/* store=0: sync-only pass (P barrier and T after tombstone_and_push_back).
   store=1: atomic-store `flag` at each offset first. One msync and one
   fdatasync per file. a_pass: the caller is the commit barrier's A pass
   (activation sync); TEST_BUILD counts actually-synced groups per call. */
static int bulk_seg_sync_one_group(SlotcaskDb *db, const SegLoc *locs,
                                   size_t n, int store, uint8_t flag,
                                   int a_pass) {
    size_t i = 0;
    while (i < n) {
        size_t j = i + 1;
        while (j < n && locs[j].sid == locs[i].sid && locs[j].fid == locs[i].fid)
            j++;
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, locs[i].sid, locs[i].fid);
        SlotcaskSegHandle h;
        if (segcache_acquire_cached(&h, path, 0, 0) != 0) return -1;
        SegCacheEntry *e = &g_segcache[h.slot];
        for (size_t k = i; k < j; k++) {
            if (store)
                __atomic_store_n(&h.map[locs[k].off + 18], flag,
                                 __ATOMIC_RELEASE);
        }
        if (store)
            durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        /* B2 coalescing: concurrent pipelines (and concurrent requests)
           sync the same shared stream files. Serialize per file and skip
           when a completed sync provably covered our bytes. The claim
           (dirty → 0) happens BEFORE the IO so a writer marking during
           the sync re-sets dirty=1 and gets its own sync; a failed IO
           restores dirty=1, so no skipper proceeds on unconfirmed
           bytes. Our own flag stores mark dirty before the claim, so a
           group never skips its own bytes. */
        int skip = 0;
        pthread_mutex_lock(&e->sync_mu);
        /* Wait out any in-flight sync BEFORE trusting a clean flag: a
           concurrent claimer clears dirty first and only then does its
           IO, so a clean flag with a sync in flight does not yet mean
           our bytes are durable (and a failed IO restores dirty=1). */
        while (e->sync_in_flight)
            pthread_cond_wait(&e->sync_cv, &e->sync_mu);
        if (atomic_load(&e->sync_failed) || sync_failed_fd(e->fd)) {
            pthread_mutex_unlock(&e->sync_mu);
            segcache_release(&h);
            errno = EIO;
            return -1;
        }
        if (!atomic_load_explicit(&e->dirty, memory_order_acquire)) {
            skip = 1;
        } else {
            e->sync_in_flight = 1;
            atomic_store_explicit(&e->dirty, 0, memory_order_release);
        }
        pthread_mutex_unlock(&e->sync_mu);
        if (!skip) {
            size_t lo = locs[i].off, hi = locs[j - 1].off + 1;
#ifndef __linux__
            /* The coalescing above lets another request clear this file's
               dirty flag after msyncing only ITS range. Linux fdatasync
               writes back every dirty page-cache page of the file, mmap
               stores included; other kernels do not promise that for
               pages never msynced, so cover the whole mapping here. */
            lo = 0;
            hi = h.map_size;
#endif
            int rc, injected = seg_sync_injected(e);
            if (injected) {
                errno = injected;
                rc = -1;
            } else {
                rc = durability_sync_mapped_range(h.map, lo, hi - lo, h.fd);
            }
#ifdef TEST_BUILD
            if (rc == 0 && a_pass)
                atomic_fetch_add(&g_slotcask_test_seg_sync_a_pass, 1);
#endif
            if (rc != 0)
                atomic_store_explicit(&e->dirty, 1, memory_order_release);
            seg_sync_end(e, rc);
            if (rc != 0) {
                segcache_release(&h);
                return -1;
            }
        }
        segcache_release(&h);
        i = j;
    }
    return 0;
}

/* One file-group's sync as a parallel_for_io work item. Groups are
   independent (distinct files, own segcache handles, flag stores complete
   within the group before that group's sync), so failure isolation is
   per-group: rc/err are captured per worker instead of aborting siblings
   mid-flight, and the caller reports the first failure after the join.
   errno is thread-local and still live immediately after the failing
   group body returns, so the worker snapshot is exact. */
typedef struct {
    SlotcaskDb   *db;
    const SegLoc *locs;
    size_t        n;
    int           store;
    uint8_t       flag;
    int           a_pass;   /* carried, not thread-local: IO-pool workers
                               never see the caller's thread-local state */
    int           rc;
    int           err;
} SegSyncGroupWork;

static void *bulk_seg_sync_group_worker(void *raw) {
    SegSyncGroupWork *w = raw;
    w->rc = bulk_seg_sync_one_group(w->db, w->locs, w->n, w->store, w->flag,
                                    w->a_pass);
    if (w->rc != 0) w->err = errno;
    return NULL;
}

static int bulk_seg_apply_and_sync(SlotcaskDb *db, const SegLoc *locs,
                                   size_t n, int store, uint8_t flag,
                                   int a_pass) {
    /* Group callers' sorted locs into per-file runs. Syncs dominate the
       cost and each file's msync+fdatasync is an independent wait, so
       fan the groups out across the IO pool (same machinery as the K
       barrier): the serial chain was one blocking round trip per touched
       segment file, twice for insert-only requests (P wave, then A). */
    size_t i = 0, ngroups = 0;
    while (i < n) {
        size_t j = i + 1;
        while (j < n && locs[j].sid == locs[i].sid && locs[j].fid == locs[i].fid)
            j++;
        i = j;
        ngroups++;
    }
    if (ngroups <= 1)
        return bulk_seg_sync_one_group(db, locs, n, store, flag, a_pass);
    if (ngroups > (size_t)INT_MAX)
        return bulk_seg_sync_one_group(db, locs, n, store, flag, a_pass);

    SegSyncGroupWork *works = calloc(ngroups, sizeof(*works));
    if (!works)
        return bulk_seg_sync_one_group(db, locs, n, store, flag, a_pass);
    i = 0;
    for (size_t g = 0; g < ngroups; g++) {
        size_t j = i + 1;
        while (j < n && locs[j].sid == locs[i].sid && locs[j].fid == locs[i].fid)
            j++;
        works[g] = (SegSyncGroupWork){ .db = db, .locs = locs + i,
                                       .n = j - i, .store = store,
                                       .flag = flag, .a_pass = a_pass,
                                       .rc = 0, .err = 0 };
        i = j;
    }
    parallel_for_locked(bulk_seg_sync_group_worker, works, (int)ngroups,
                    sizeof(*works));
    int rc = 0, saved_err = 0;
    for (size_t g = 0; g < ngroups; g++) {
        if (works[g].rc == 0) continue;
        if (rc == 0) { rc = -1; saved_err = works[g].err; }
    }
    free(works);
    if (rc != 0) errno = saved_err;
    return rc;
}

static int bulk_activate_new_payloads_locked(BulkMutationTxn *txn,
                                             BulkWindowPlan *plan) {
    SegLoc *locs;
    size_t n = 0;
    int rc;

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_A);
    durability_test_pause(txn->db->data_dir, "win-A");

    if (plan->shard->kind == BULK_MUTATION_DELETE) return 0;
    locs = calloc(plan->nactive, sizeof(*locs));
    if (!locs) return -1;
    for (size_t i = 0; i < plan->nactive; i++) {
        const BulkPlanEntry *e = &plan->entries[i];
        if (e->slot.op != KF_MARKER_OP_UPSERT) continue;
        locs[n].sid = e->slot.new_stream_id;
        locs[n].fid = e->slot.new_file_id;
        locs[n].off = e->slot.new_offset;
        n++;
    }
    if (n > 1 && !segloc_is_sorted(locs, n))
        qsort(locs, n, sizeof(*locs), segloc_cmp);
    if (txn->req) {
        ReqWindow *rw = plan->req_window;
        if (!rw || bulk_seg_apply_flags(txn->db, locs, n, 1) != 0 ||
            segloc_vec_append(&rw->a_locs, &rw->na, &rw->cap_a,
                              locs, n) != 0)
            rc = -1;
        else
            rc = 0;
    } else {
        uint64_t t0a = now_us();
        rc = bulk_seg_apply_and_sync(txn->db, locs, n, 1, 1, 0);
        commit_phase_us_record(&g_commit_segment_sync_us_total, t0a);
        commit_phase_us_record(&g_commit_segment_post_us_total, t0a);
        if (rc == 0 && n > 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_A))
            rc = -1;
    }
    free(locs);
    return rc;
}

static int idx_touch_cmp(const void *a, const void *b) {
    const IdxTouch *x = a, *y = b;
    int c = strcmp(x->field, y->field);
    if (c) return c;
    if (x->idx_shard != y->idx_shard)
        return x->idx_shard < y->idx_shard ? -1 : 1;
    /* ENG-16: a field may carry several index types (btree + trigram, or
       btree + bitmap) whose (field, idx_shard) pair is identical; each
       type backs a different file, so collapsing them here would leave
       one of the files unsynced before the marker clear. */
    if (x->type != y->type)
        return x->type < y->type ? -1 : 1;
    return 0;
}

/* A committed window that cannot be applied leaves the indexes wrong. */
static void bulk_quarantine_indexes(const BulkMutationTxn *txn,
                                    const char *reason, int err) {
    char eff_root[PATH_MAX], object[256];
    int saved = errno;
    split_data_dir(txn->db->data_dir, eff_root, sizeof(eff_root),
                   object, sizeof(object));
    btheal_quarantine_object(eff_root, object, reason, err ? err : EIO);
    errno = saved;
}

static int bulk_apply_indexes_locked(BulkMutationTxn *txn,
                                     BulkWindowPlan *plan) {
    BulkMutationShard *shard = plan->shard;
    int rc = 0;

    /* ENG-2: the apply hook consumes its staged state on first entry, so
       it runs at most once per window; later calls reuse its stored
       outcome. Everything AFTER the hook (touch checks, dedupe, the
       legacy path's bitmap/index fsyncs) is idempotent and re-runs on a
       retry, so a transient flush failure still converges in-process. */
    if (!plan->i_entered) {
        plan->i_entered = 1;
        plan->i_rc = 0;

        SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_I);
        durability_test_pause(txn->db->data_dir, "win-I");
        errno = 0;

        /* Record instead of syncing whenever something syncs the set
           afterwards: the bulk flush, the request commit barrier (every
           window's targets), or an overlapped single write. */
        int record_touches = txn->req != NULL || txn->window_cap > 1 ||
                             plan->overlap;
        if (shard->kind == BULK_MUTATION_DELETE) {
            if (txn->delete_opts && txn->delete_opts->apply_window) {
                if (record_touches) tls_idx_touch = &plan->touch;
                void *window_state = plan->req_window
                                   ? plan->req_window->hook_state
                                   : plan->hook_state;
                rc = txn->delete_opts->apply_window(shard->recs, plan->active,
                                                    plan->nactive,
                                                    txn->delete_opts->bulk_hook_ctx,
                                                    window_state);
                tls_idx_touch = NULL;
            }
        } else {
            if (txn->upsert_opts && txn->upsert_opts->apply_window) {
                if (record_touches) tls_idx_touch = &plan->touch;
                void *window_state = plan->req_window
                                   ? plan->req_window->hook_state
                                   : plan->hook_state;
                rc = txn->upsert_opts->apply_window(shard->recs, plan->active,
                                                    plan->nactive,
                                                    txn->upsert_opts->bulk_hook_ctx,
                                                    window_state);
                tls_idx_touch = NULL;
            }
        }
        if (rc != 0) {
            plan->i_rc = -1;
            bulk_quarantine_indexes(txn, "index apply of a committed write failed",
                                    errno);
        }
    }
    if (plan->i_rc != 0) return -1;

    /* A lost touch (overflow/OOM inside a hook's idx_touch_record) is a
       durability error on BOTH paths: fail the window before declaring it
       converged, so its marker can never be cleared while a touched index
       file may be unsynced. */
    if (plan->touch.failed) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "window flush: touch set lost entries (OOM); failing "
                  "window before marker clear");
        return -1;
    }
    return 0;
}

static int bulk_sync_indexes_locked(BulkMutationTxn *txn,
                                    BulkWindowPlan *plan) {
    char eff_root[PATH_MAX], object[256];

    if (txn->req != NULL) {
        /* Deferred request: sort, dedupe, and shrink this window's touch
           set (ENG-7/D4) — touches arrive per record, so the retained set
           would otherwise hold one entry per (record, index op) and the
           chain barrier's merged copy would grow with the window. After
           this, at most nidx × idx_n entries per window survive; the
           barrier dedupes across windows once more. Growing again later
           is safe: idx_touch_record doubles from cap. The shrink is an
           optimisation only — a failed realloc keeps the old buffer. */
        if (plan->touch.n > 0)
            qsort(plan->touch.v, plan->touch.n, sizeof(IdxTouch),
                  idx_touch_cmp);
        size_t w = 0;
        for (size_t i = 0; i < plan->touch.n; i++)
            if (!w || idx_touch_cmp(&plan->touch.v[w - 1],
                                    &plan->touch.v[i]) != 0)
                plan->touch.v[w++] = plan->touch.v[i];
        plan->touch.n = w;
        if (plan->touch.v && plan->touch.n == 0) {
            free(plan->touch.v);
            plan->touch.v = NULL;
            plan->touch.cap = 0;
        } else if (plan->touch.v && plan->touch.n > 0 &&
                   plan->touch.n < plan->touch.cap) {
            IdxTouch *nv = realloc(plan->touch.v,
                                   plan->touch.n * sizeof(IdxTouch));
            if (nv) {
                plan->touch.v = nv;
                plan->touch.cap = plan->touch.n;
            }
        }
        return 0;
    }

    /* one durable sync per touched (field, idx shard): dedupe, then flush
       via the existing per-record flush seam with one representative hash */
    if (plan->touch.n > 0)     /* empty unless an apply_window recorded touches */
        qsort(plan->touch.v, plan->touch.n, sizeof(IdxTouch), idx_touch_cmp);
    size_t w = 0;
    for (size_t i = 0; i < plan->touch.n; i++)
        if (!w || idx_touch_cmp(&plan->touch.v[w - 1], &plan->touch.v[i]) != 0)
            plan->touch.v[w++] = plan->touch.v[i];
    plan->touch.n = w;

    split_data_dir(txn->db->data_dir, eff_root, sizeof(eff_root),
                   object, sizeof(object));
    {
        uint64_t t0i = now_us();
        /* Bitmap files: cache-handle sync, serial (bounded by bitmap
           fields × kf shards; the bm cache serialises writers per file). */
        for (size_t i = 0; i < plan->touch.n; i++) {
            const IdxTouch *t = &plan->touch.v[i];
            if (t->type != IT_BITMAP) continue;
            if (bitmap_sync_shard_path(eff_root, object, t->field,
                                       t->idx_shard,
                                       txn->db->num_shards) != 0) {
                return -1;
            }
            __atomic_add_fetch(&g_commit_index_sync_ops_total, 1,
                               __ATOMIC_RELAXED);
        }
        /* btree/trigram pairs: distinct files → parallel issue. */
        size_t npaths = 0;
        for (size_t i = 0; i < plan->touch.n; i++)
            if (plan->touch.v[i].type != IT_BITMAP) npaths++;
        if (npaths > 0) {
            char *path_buf = malloc(npaths * PATH_MAX);
            const char **paths = malloc(npaths * sizeof(*paths));
            if (!path_buf || !paths) {
                free(path_buf); free(paths);
                errno = ENOMEM;
                return -1;
            }
            size_t w = 0;
            for (size_t i = 0; i < plan->touch.n; i++) {
                const IdxTouch *t = &plan->touch.v[i];
                if (t->type == IT_BITMAP) continue;
                int shard = idx_shard_for_hash(t->hash16,
                                               txn->db->num_shards);
                if (t->type == IT_TRIGRAM)
                    tg_build_path(path_buf + w * PATH_MAX, PATH_MAX,
                                  eff_root, object, t->field, shard);
                else
                    build_idx_path(path_buf + w * PATH_MAX, PATH_MAX,
                                   eff_root, object, t->field, shard);
                paths[w] = path_buf + w * PATH_MAX;
                w++;
            }
            int frc = index_sync_path_set(paths, w);
            free(path_buf);
            free(paths);
            if (frc != 0) {
                return -1;
            }
            __atomic_add_fetch(&g_commit_index_sync_ops_total,
                               (uint64_t)w, __ATOMIC_RELAXED);
        }
        commit_phase_us_record(&g_commit_index_sync_us_total, t0i);
    }
    if (plan->touch.n > 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_I)) {
        return -1;
    }
    return 0;
}

static int bulk_apply_and_sync_indexes_locked(BulkMutationTxn *txn,
                                              BulkWindowPlan *plan) {
    if (bulk_apply_indexes_locked(txn, plan) != 0) return -1;
    return bulk_sync_indexes_locked(txn, plan);
}

static int size_cmp(const void *a, const void *b) {
    size_t x = *(const size_t *)a, y = *(const size_t *)b;
    return x < y ? -1 : x > y ? 1 : 0;
}

/* LSD radix sort for kf slot indices. Per-shard growth reaches at most
   the ENG-13 ceiling of 2^31 slots per shard, but that bound is far past
   any fixed pass count's sweet spot — the pass count still adapts to the
   largest value (the old fixed three-pass/2^24 assumption silently
   mis-sorted past 16M slots in one shard). No comparator calls; the
   final memcpy handles odd pass parity. qsort's function-pointer
   comparator over hash-scattered slot vectors was ~2% of bench cycles.
   Scratch must hold n elements; caller falls back to qsort on OOM. */
static void radix_sort_sizes(size_t *a, size_t *scratch, size_t n) {
    if (n < 2) return;
    size_t maxv = 0;
    for (size_t i = 0; i < n; i++)
        if (a[i] > maxv) maxv = a[i];
    int npasses = 1;
    while (maxv >= 0x100) { maxv >>= 8; npasses++; }
    size_t *src = a, *dst = scratch;
    for (int pass = 0; pass < npasses; pass++) {
        size_t count[256] = {0};
        int shift = pass * 8;
        for (size_t i = 0; i < n; i++)
            count[(src[i] >> shift) & 0xff]++;
        size_t sum = 0;
        for (int b = 0; b < 256; b++) {
            size_t c = count[b];
            count[b] = sum;
            sum += c;
        }
        for (size_t i = 0; i < n; i++)
            dst[count[(src[i] >> shift) & 0xff]++] = src[i];
        size_t *t = src;
        src = dst;
        dst = t;
    }
    if (src != a) memcpy(a, src, n * sizeof(*a));
}

/* TEST-ONLY: direct access to the kf slot radix sort so the unit test
   can exercise the >2^24 pass-count behavior without materializing
   16M+ real entries. */
void slotcask_test_radix_sort_sizes(size_t *a, size_t *scratch, size_t n) {
    radix_sort_sizes(a, scratch, n);
}

/* Tombstone every reservation this window abandoned (rejected after its kf
   slot was reserved). An abandoned slot left at flag==0 hard-stops
   kf_probe_next's chain walk, so any record committed past it becomes
   unreachable. Only a slot that is still empty or already holds this key's
   own tombstone is written: a live foreign entry means the reservation was
   consumed and no hole exists. The counter booking in
   kf_write_tombstone_at_slot must reach disk with the slot bytes, so the
   header is marked changed on the booking transition (re-entry rewrites
   identical bytes and does not re-mark it). Written slots are appended to
   slots_out (capacity >= plan->nabandoned) and counted in *nout. Caller
   holds the kf writer handle and owns the msync. */
static void bulk_tombstone_abandoned_locked(SlotcaskKfHandle *kh,
                                            BulkWindowPlan *plan,
                                            size_t *slots_out,
                                            size_t *nout) {
    for (size_t i = 0; i < plan->nabandoned; i++) {
        const KfPlanRef *ap = &plan->abandoned[i];
        const uint8_t *hash = plan->shard->st[ap->rec_idx].hash;
        SlotcaskKfEntry *t = &kh->map[ap->target_slot];
        uint8_t tflag = __atomic_load_n(&t->flag, __ATOMIC_ACQUIRE);
        if (tflag == 0 ||
            (tflag == 2 && memcmp(t->hash, hash, 16) == 0)) {
            kf_write_tombstone_at_slot(kh, ap->target_slot, hash, tflag);
            if (tflag != 2)
                plan->kf_header_changed = 1;
            slots_out[(*nout)++] = ap->target_slot;
        }
    }
}

/* Write one reservation's tombstone if the slot is still ours to resolve
   (empty, or this key's own tombstone). Returns 1 when the slot was
   written (booked = 1 when the header counters moved), 0 when nothing was
   needed (a live or foreign entry consumed the reservation). */
static int kf_tombstone_reservation_locked(SlotcaskKfHandle *kh,
                                           size_t slot, const uint8_t hash[16],
                                           int *booked) {
    SlotcaskKfEntry *t = &kh->map[slot];
    uint8_t tflag = __atomic_load_n(&t->flag, __ATOMIC_ACQUIRE);
    if (tflag == 0 ||
        (tflag == 2 && memcmp(t->hash, hash, 16) == 0)) {
        kf_write_tombstone_at_slot(kh, slot, hash, tflag);
        if (tflag != 2) *booked = 1;
        return 1;
    }
    return 0;
}

#define KF_RESOLVE_CHUNK 128

/* Resolve every reservation of an UNPUBLISHED window durably.
   A window that never publishes a marker (all records rejected, a hard
   plan failure, or any pre-marker error) leaves the kf slots it reserved at
   flag==0 — the probe walk's only stop condition — while later windows of
   the same request have been placed beyond them through the request's
   reservation map. Tombstone each reserved slot (active and abandoned
   alike: nothing of this window commits) and msync them before the next
   window can publish. Chunked with a stack vector so there is no
   allocation to fail. Returns 0, or -1 (errno set) when a sync failed —
   the holes are then not durable and the caller must stop later windows.
   The header is always synced with the slots: a re-entry after a failed
   earlier attempt finds the slots already tombstoned (booked == 0) while
   the earlier booking may not have reached disk. */
static int bulk_resolve_unpublished_reservations_locked(
        SlotcaskKfHandle *kh, BulkMutationShard *shard,
        size_t begin, size_t end) {
    if (shard->kind != BULK_MUTATION_UPSERT) return 0;
    size_t slots[KF_RESOLVE_CHUNK];
    size_t n = 0;
    int booked = 0;
    for (size_t i = begin; i < end; i++) {
        SlotcaskBulkState *s = &shard->st[i];
        if (!s->has_plan) continue;
        if (kf_tombstone_reservation_locked(kh, s->plan.target_slot, s->hash, &booked))
            slots[n++] = s->plan.target_slot;
        if (n == KF_RESOLVE_CHUNK) {
            qsort(slots, n, sizeof(*slots), size_cmp);
            if (kfcache_sync_slots_locked(kh, slots, n, 1) != 0)
                return -1;
            n = 0;
            booked = 0;
        }
    }
    if (n > 0) {
        if (n > 1) qsort(slots, n, sizeof(*slots), size_cmp);
        if (kfcache_sync_slots_locked(kh, slots, n, 1) != 0) return -1;
    }
    return 0;
}

/* Tombstone a PUBLISHING window's abandoned reservations and make them
   durable BEFORE its marker is published. The K phase tombstones them too
   (idempotently), but its msync waits for the commit barrier — a crash
   between marker durability and that barrier would forward-replay the
   active entries and leave the abandoned slots at flag==0 ahead of the
   records replay commits beyond them. */
static int bulk_tombstone_abandoned_durable_locked(SlotcaskKfHandle *kh,
                                                   BulkWindowPlan *plan) {
    size_t slots[KF_RESOLVE_CHUNK];
    size_t n = 0;
    int booked = 0;
    for (size_t i = 0; i < plan->nabandoned; i++) {
        const KfPlanRef *ap = &plan->abandoned[i];
        if (kf_tombstone_reservation_locked(kh, ap->target_slot,
                                            plan->shard->st[ap->rec_idx].hash, &booked))
            slots[n++] = ap->target_slot;
        if (n == KF_RESOLVE_CHUNK) {
            qsort(slots, n, sizeof(*slots), size_cmp);
            if (kfcache_sync_slots_locked(kh, slots, n, 1) != 0)
                return -1;
            n = 0;
            booked = 0;
        }
    }
    if (n > 0) {
        if (n > 1) qsort(slots, n, sizeof(*slots), size_cmp);
        if (kfcache_sync_slots_locked(kh, slots, n, 1) != 0) return -1;
    }
    if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_ABANDONED)) {   /* TEST_BUILD */
        errno = EIO;
        return -1;
    }
    return 0;
}

static int bulk_apply_and_sync_kf_locked_impl(BulkMutationTxn *txn,
                                              SlotcaskKfHandle *kh,
                                              BulkWindowPlan *plan,
                                              int apply_only) {
    BulkMutationShard *shard = plan->shard;
    size_t used_delta = 0;
    int64_t dtot = 0, ddel = 0;   /* header counter deltas, written once after the loop */

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_K);
    durability_test_pause(txn->db->data_dir, "win-K");
    durability_test_pause(txn->db->data_dir, "bulk-window-applied");

    /* K is re-runnable by contract (forward replay may re-enter this step
     * on the SAME plan after a post-M failure). Reset the slot vector
     * rather than appending onto a prior run's count/pointer — reusing a
     * stale nkf_slots here overflowed the buffer under ASan
     * (test-win-gate-pending-then-success / -replay-no-deadlock /
     *  -window16-two-windows). */
    free(plan->kf_slots);
    plan->kf_slots = NULL;
    plan->nkf_slots = 0;
    plan->kf_slots = calloc(plan->nactive + plan->nabandoned, sizeof(size_t));
    if (!plan->kf_slots) return -1;
    bulk_tombstone_abandoned_locked(kh, plan, plan->kf_slots,
                                    &plan->nkf_slots);
    for (size_t i = 0; i < plan->nactive; i++) {
        SlotcaskBulkRec *r = &shard->recs[plan->active[i]];
        SlotcaskBulkState *s = &shard->st[plan->active[i]];
        BulkPlanEntry *e = &plan->entries[i];
        size_t out_slot;

        if (e->slot.op == KF_MARKER_OP_DELETE) {
            if (kf_tombstone_entry_locked(kh, s->hash, r->key, r->klen,
                                          txn->db->data_dir) != 0) return -1;
            out_slot = s->old_kf_slot;
            plan->kf_header_changed = 1;
        } else if (s->old_found) {
            if (kf_repoint(kh, s->hash, s->target_stream, s->target_fid,
                           s->target_off, r->key, r->klen,
                           txn->db->data_dir) != 0) return -1;
            out_slot = s->old_kf_slot;
        } else {
            /* Request and chain reservation maps make this physical slot
               immutable before marker publication. Index/bitmap hooks,
               KFM2 replay, and the keyfile all use this exact address. */
            kf_commit_planned_slot_ex(kh, s->plan.target_slot,
                                      s->plan.reused_tomb, s->hash,
                                      s->target_stream, s->target_fid, s->target_off,
                                      &used_delta, &out_slot, &dtot, &ddel);
            plan->kf_header_changed = 1;
        }
        plan->kf_slots[plan->nkf_slots++] = out_slot;
    }

    kf_hdr_flush_deltas(kh, dtot, ddel);
    if (plan->nkf_slots > 0)   /* zero-record windows leave kf_slots NULL */
        qsort(plan->kf_slots, plan->nkf_slots, sizeof(size_t), size_cmp);
    size_t w = 0;
    for (size_t i = 0; i < plan->nkf_slots; i++)
        if (!w || plan->kf_slots[w - 1] != plan->kf_slots[i])
            plan->kf_slots[w++] = plan->kf_slots[i];
    plan->nkf_slots = w;
    if (txn->req) {
        /* Deferred request: retain every kf mutation, defer the sync into
           the request window; the commit barrier merges the slot vectors
           and performs one kf sync per dirty shard. */
        ReqWindow *rw = plan->req_window;
        if (!rw) { errno = EINVAL; return -1; }
        /* A failed K-store pwrite is parked per thread and the sync that
           would surface it is deferred to the chain barrier; a different
           window's sync on this thread could consume it first and let THIS
           window converge with its keyfile stores missing. Fail the window
           now, while the error is still ours. */
        {
            int pw_err = kf_pwrite_take_err();
            if (pw_err) {
#ifdef TEST_BUILD
                __atomic_add_fetch(&g_test_kf_pwrite_surfaced, 1,
                                   __ATOMIC_RELAXED);
#endif
                errno = pw_err;
                return -1;
            }
        }
        if (size_vec_append(&rw->kf_slots, &rw->nkf, &rw->cap_kf,
                            plan->kf_slots, plan->nkf_slots) != 0)
            return -1;
        rw->kf_header_changed |= plan->kf_header_changed;
        return 0;
    }
    if (apply_only) {
        /* The sync runs on a job thread, which cannot see this thread's
           parked K-store error: take it here. */
        int pw_err = kf_pwrite_take_err();
        if (pw_err) {
#ifdef TEST_BUILD
            __atomic_add_fetch(&g_test_kf_pwrite_surfaced, 1,
                               __ATOMIC_RELAXED);
#endif
            errno = pw_err;
            return -1;
        }
        return 0;
    }
    {
        int rc = kfcache_sync_slots_locked(kh, plan->kf_slots, plan->nkf_slots,
                                           plan->kf_header_changed);
        if (rc == 0 && plan->nactive > 0 &&
            SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_K)) rc = -1;
        return rc;
    }
}

/* A failed window must not leave a K-store pwrite error parked on this
   thread: an early return (verify failure, allocation) after a failed store
   would otherwise fail an unrelated later sync on the same pool thread. */
static int bulk_apply_and_sync_kf_locked(BulkMutationTxn *txn,
                                         SlotcaskKfHandle *kh,
                                         BulkWindowPlan *plan,
                                         int apply_only) {
    /* A window with enough records stores its keyfile slots and counters
       through the mapping (no per-record syscall); the pages are made
       durable by the same fdatasync. Pre-extended segments make the
       segment side safe (no first-touch allocation); the keyfile needs its
       blocks reserved first (kf_ensure_reserved). */
#ifdef __linux__
    kh->map_stores = plan->nactive >= BULK_MAPSTORE_MIN && kf_ensure_reserved(kh);
#ifdef TEST_BUILD
    if (kh->map_stores) atomic_fetch_add(&g_shard_test_mapstore_windows, 1);
#endif
#endif
    int rc = bulk_apply_and_sync_kf_locked_impl(txn, kh, plan, apply_only);
    kh->map_stores = 0;
    if (rc != 0) {
        int saved = errno;
        (void)kf_pwrite_take_err();
        errno = saved;
    }
    return rc;
}

static int bulk_tombstone_old_payloads_locked(BulkMutationTxn *txn,
                                              BulkWindowPlan *plan) {
    SegLoc *locs = calloc(plan->nactive, sizeof(*locs));
    size_t n = 0;
    int rc;

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_T);
    durability_test_pause(txn->db->data_dir, "win-T");

    if (!locs) return -1;
    for (size_t i = 0; i < plan->nactive; i++) {
        const BulkPlanEntry *e = &plan->entries[i];
        if (!e->slot.has_old) continue;      /* fresh insert: nothing dead */
        locs[n].sid = e->slot.old_stream_id;
        locs[n].fid = e->slot.old_file_id;
        locs[n].off = e->slot.old_offset;
        n++;
    }
    for (size_t i = 0; i < n; i++) {
        char path[PATH_MAX];
        SlotcaskSegHandle h;
        int dead;
        seg_path_for(path, txn->db->data_dir, locs[i].sid, locs[i].fid);
        if (segcache_acquire(&h, path, 0, 0) != 0) { free(locs); return -1; }
        dead = __atomic_load_n(&h.map[locs[i].off + 18], __ATOMIC_ACQUIRE) == 2;
        segcache_release(&h);
        if (dead) continue;                  /* idempotent re-run */
        if (txn->req) {
            /* ENG-5: the deferred path only RECORDS the OLD location
               below; the request commit barrier stores flag=2 after the
               index flush (step 1), the K flush (step 2) and the
               activation sync. Storing during finalize would let T
               become durable ahead of K/I — another request syncing the shared stream file could then
               persist T alone, breaking the replay shortcuts that read
               "OLD already tombstoned" as "the whole update converged". */
        } else if (slotcask_tombstone_mark(txn->db, locs[i].sid,
                                           locs[i].fid,
                                           locs[i].off) != 0) {
            free(locs);
            return -1;
        }
    }
    if (n > 1 && !segloc_is_sorted(locs, n))
        qsort(locs, n, sizeof(*locs), segloc_cmp);
    if (txn->req) {
        ReqWindow *rw = plan->req_window;
        rc = rw ? segloc_vec_append(&rw->t_locs, &rw->nt, &rw->cap_t,
                                    locs, n) : -1;
    } else {
        rc = bulk_seg_apply_and_sync(txn->db, locs, n, 0, 0, 0);
        if (rc == 0 && n > 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_T))
            rc = -1;
    }
    free(locs);
    return rc;
}

/* Returns OLD payload capacity to the free pool. Must only be called after
   the window's marker is durably cleared (bulk_clear_window_marker_locked
   succeeded) -- reclaiming any earlier (e.g. right after T, alongside the
   flag=2 write) would let a *different* transaction's P-phase pop and
   overwrite that slot while this window's marker is still retained, so a
   later Gap-C replay reading the slot for "was OLD already tombstoned?"
   would see garbage/a foreign record instead of flag==2. Deferring the
   push (not the flag=2 write itself, which the legacy path performs in T and
   the deferred path stores in the commit barrier)
   costs nothing on the fault-free path -- T and C already run back-to-back
   with no other work between them -- and only delays reclaiming a
   transaction's OLD capacity while its marker is genuinely unresolved,
   which is rare and self-limiting. Re-reads klen/vlen from the segment
   header rather than caching them, since tombstoning only touches the
   flag byte at offset+18. */
static void bulk_reclaim_old_payloads_locked(BulkMutationTxn *txn,
                                             BulkWindowPlan *plan) {
    for (size_t i = 0; i < plan->nactive; i++) {
        const BulkPlanEntry *e = &plan->entries[i];
        if (!e->slot.has_old) continue;
        char path[PATH_MAX];
        SlotcaskSegHandle h;
        seg_path_for(path, txn->db->data_dir, e->slot.old_stream_id,
                    e->slot.old_file_id);
        if (segcache_acquire(&h, path, 0, 0) != 0) continue;
        if (!seg_rec_extent_ok(h.map, h.map_size, e->slot.old_offset)) {
            segcache_release(&h);   /* damaged old record: do not pool its bytes */
            continue;
        }
        uint16_t klen = seg_rec_klen(h.map + e->slot.old_offset);
        uint32_t vlen = seg_rec_vlen(h.map + e->slot.old_offset);
        uint32_t cap = (uint32_t)slotcask_record_size_varlen(klen, vlen);
        segcache_release(&h);
        pool_push_free_cap(&txn->db->streams[e->slot.old_stream_id],
                           e->slot.old_file_id, e->slot.old_offset, cap,
                           txn->db->slot_size);
    }
}

static int bulk_clear_window_marker_locked(BulkMutationTxn *txn,
                                           BulkWindowPlan *plan) {
    char kf_dir[PATH_MAX], path[PATH_MAX];
    int rc;

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_C);
    durability_test_pause(txn->db->data_dir, "win-C");

    if (plan->nactive == 0) return 0;
    (void)kf_dir; (void)path;
    /* Clear through the exact installed path — never a reconstructed
       ID-only name (nonce-bearing publication made that lossy). */
    {
        uint64_t t0c = now_us();
        rc = kfm2_clear_by_path_sync(plan->marker_path);
        commit_phase_us_record(&g_commit_marker_clear_us_total, t0c);
    }
    if (rc == 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_C)) rc = -1;
    return rc;
}

static int bulk_replay_window_forward_locked(BulkMutationTxn *txn,
                                             SlotcaskKfHandle *kh,
                                             BulkWindowPlan *plan) {
    /* Forward-only idempotent convergence to C; every step verifies
       identity before acting, so re-running a partial failure is safe. */
    if (bulk_activate_new_payloads_locked(txn, plan) != 0) return -1;
    if (bulk_apply_and_sync_indexes_locked(txn, plan) != 0) return -1;
    if (bulk_apply_and_sync_kf_locked(txn, kh, plan, 0) != 0) return -1;
    if (bulk_tombstone_old_payloads_locked(txn, plan) != 0) return -1;
    if (bulk_clear_window_marker_locked(txn, plan) != 0) return -1;
    bulk_reclaim_old_payloads_locked(txn, plan);
    return 0;
}

/* Surfaces the same "your write's durability outcome is unresolved" signal
   the legacy bulk paths set on every EINPROGRESS-shaped exit; the window
   coordinator itself only ever produced rc=-2/errno=EINPROGRESS without
   flipping this caller-visible flag. */
static void bulk_mark_durability_degraded(BulkMutationShard *shard) {
    int *out = shard->kind == BULK_MUTATION_DELETE
             ? (shard->delete_opts ? shard->delete_opts->out_durability_degraded : NULL)
             : (shard->upsert_opts ? shard->upsert_opts->out_durability_degraded : NULL);
    if (out) *out = 1;
}

/* Single-write caller flag: this window's own marker was published and
   replay could not converge it. Never set on the marker-gate path (that
   marker belongs to another write and this write was never applied). */
static void bulk_mark_own_published(BulkMutationShard *shard) {
    int *out = shard->kind == BULK_MUTATION_DELETE
             ? (shard->delete_opts ? shard->delete_opts->out_published : NULL)
             : (shard->upsert_opts ? shard->upsert_opts->out_published : NULL);
    if (out) *out = 1;
}

/* Single-record window, after the marker: the segment and keyfile syncs run
   as IO-pool jobs while this thread syncs the indexes. Apply order is
   unchanged (segment flag, indexes, keyfile); only the waits overlap, and
   nothing is tombstoned or cleared until all three succeeded. Both jobs are
   joined on every return: their arguments live on this stack. */
typedef struct {
    SlotcaskDb *db;
    SegLoc      loc;
    int         rc, err;
} SegSyncJob;

static void *seg_sync_job(void *raw) {
    SegSyncJob *j = raw;
    uint64_t t0 = now_us();
    j->rc = bulk_seg_apply_and_sync(j->db, &j->loc, 1, 0, 1, 0);
    if (j->rc != 0) j->err = errno;
    commit_phase_us_record(&g_commit_segment_sync_us_total, t0);
    commit_phase_us_record(&g_commit_segment_post_us_total, t0);
    return NULL;
}

typedef struct {
    SlotcaskKfHandle     *kh;
    const BulkWindowPlan *plan;
    int                   rc, err;
} KfSyncJob;

static void *kf_sync_job(void *raw) {
    KfSyncJob *j = raw;
    uint64_t t0 = now_us();
    j->rc = kfcache_sync_ranges_locked(j->kh, j->plan->kf_slots,
                                       j->plan->nkf_slots,
                                       j->plan->kf_header_changed);
    if (j->rc != 0) j->err = errno;
    commit_sync_us_record(t0);
    return NULL;
}

#ifdef TEST_BUILD
static _Atomic int g_test_overlap_jobs = -1;
int slotcask_test_overlap_jobs(void) {
    return atomic_exchange(&g_test_overlap_jobs, -1);
}
#endif

static int bulk_commit_single_overlapped(BulkMutationTxn *txn,
                                         SlotcaskKfHandle *kh,
                                         BulkWindowPlan *plan) {
    SegSyncJob seg = { .db = txn->db };
    KfSyncJob ks = { .kh = kh, .plan = plan };
    struct IoJob *seg_job = NULL, *kf_job = NULL;
    int rc = -1, saved = 0, seg_started = 0, kf_started = 0;

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_A);
    durability_test_pause(txn->db->data_dir, "win-A");
    if (plan->shard->kind != BULK_MUTATION_DELETE) {
        const BulkPlanEntry *e = &plan->entries[0];
        seg.loc.sid = e->slot.new_stream_id;
        seg.loc.fid = e->slot.new_file_id;
        seg.loc.off = e->slot.new_offset;
        if (bulk_seg_apply_flags(txn->db, &seg.loc, 1, 1) != 0) return -1;
        seg_job = parallel_io_start(seg_sync_job, &seg);
        seg_started = 1;
    }
    if (bulk_apply_indexes_locked(txn, plan) != 0) goto join;
    if (bulk_apply_and_sync_kf_locked(txn, kh, plan, 1) != 0) goto join;
    kf_job = parallel_io_start(kf_sync_job, &ks);
    kf_started = 1;
#ifdef TEST_BUILD
    atomic_store(&g_test_overlap_jobs, seg_started + kf_started);
#endif
    if (bulk_sync_indexes_locked(txn, plan) != 0) {
        /* Sticky for this window: a repeated fdatasync can report success
           after the kernel dropped the pages. */
        plan->i_rc = -1;
        saved = errno;
        goto join;
    }
    rc = 0;
join:
    parallel_io_finish(kf_job);
    parallel_io_finish(seg_job);
    if (seg_started) {
        if (seg.rc != 0) { rc = -1; saved = seg.err; }
        else if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_A)) rc = -1;
    }
    if (kf_started) {
        if (ks.rc != 0) { rc = -1; saved = ks.err; }
        else if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_K)) rc = -1;
    }
    if (saved) errno = saved;
    return rc;
}

/* The production single-write engine (window_cap == 1: every
 * slotcask_upsert_with_hooks / slotcask_insert_with_hooks /
 * slotcask_delete_with_hooks window) and the monolithic legacy bulk
 * commit shape. ENG-11 and the ENG-15 abandoned-reservation gap
 * (the resplit guard here ignores earlier update records of the same
 * window, and abandoned window reservations are not durably
 * tombstoned) are reachable only through the window>1 entry points
 * slotcask_bulk_upsert_in_kfshard / slotcask_bulk_delete_in_kfshard
 * (D3, docs/plans/2026-12-02-engine-hardening.md). The one production
 * caller of the upsert is the rebuild batch, which reaches neither gap:
 * it only inserts new keys (if_not_exists) into a private tree, and any
 * rejected record aborts the whole rebuild. Keep it that way. Other
 * production deletes and upserts arrive one record per window.
 *
 * Terminal routes (out: block below) consume the window hooks' staged
 * state exactly once, sourced from the shard: upsert options from
 * shard->upsert_opts, delete options from shard->delete_opts — equal
 * to txn->delete_opts for every current caller (the prepare/apply
 * hooks are read from txn->delete_opts during planning). */
static int bulk_commit_one_kf_window(BulkMutationTxn *txn,
                                     BulkMutationShard *shard,
                                     size_t begin, size_t end) {
    SlotcaskKfHandle kh;
    unsigned pwfail_seq0 = tls_kf_pwrite_fail_seq;
    BulkWindowPlan plan = {0};
    int prc, rc = -1;
    int published = 0;   /* a marker file was actually created (M reached
                            with nactive > 0): durable evidence may exist */

    if (kf_shard_acquire(&kh, txn->db, shard->kf_shard_id, 1) != 0)
        return -1;
    if (atomic_load(&g_kfcache[kh.slot].sync_failed)) {
        errno = EIO;             /* a replay could not be synced either */
        goto out;
    }
    if (kf_shard_marker_gate(shard->kf_shard_id, &kh, txn->db->data_dir) != 0) {
        rc = -2;                 /* retained marker; replay did not converge */
        errno = EINPROGRESS;
        bulk_mark_durability_degraded(shard);
        goto out;
    }
    if (bulk_plan_window_locked(txn, shard, begin, end, &kh, &plan) != 0)
        goto out;
    {
        uint64_t t0m = now_us();
        prc = bulk_publish_window_marker_locked(txn, &kh, &plan);
        commit_phase_us_record(&g_commit_marker_publish_us_total, t0m);
        if (prc >= 0 && plan.nactive > 0) {
            /* prc < 0: pre-M publish failure — no marker exists, so this
               window must not count as published. */
            __atomic_add_fetch(&g_commit_marker_publish_count, 1,
                               __ATOMIC_RELAXED);
            __atomic_add_fetch(&g_commit_windows_total, 1, __ATOMIC_RELAXED);
        }
    }
    /* publish returns 0 WITHOUT creating any marker when the window
       planned zero active records (all records policy-rejected) — that is
       not a commit point. Only nactive > 0 with prc >= 0 means durable
       marker evidence exists (prc > 0: created but durability
       unconfirmed). */
    if (prc >= 0 && plan.nactive > 0) published = 1;
    if (prc < 0) goto out;        /* pre-M: nothing was published */
    plan.overlap = txn->req == NULL && txn->window_cap == 1 &&
                   plan.nactive == 1;
    if (prc > 0) goto replay;     /* published, durability unconfirmed */
    if (plan.overlap) {
        if (bulk_commit_single_overlapped(txn, &kh, &plan) != 0) goto replay;
    } else {
        if (bulk_activate_new_payloads_locked(txn, &plan) != 0) goto replay;
        if (bulk_apply_and_sync_indexes_locked(txn, &plan) != 0) goto replay;
        if (bulk_apply_and_sync_kf_locked(txn, &kh, &plan, 0) != 0) goto replay;
    }
    if (bulk_tombstone_old_payloads_locked(txn, &plan) != 0) goto replay;
    if (bulk_clear_window_marker_locked(txn, &plan) != 0) goto replay;
    bulk_reclaim_old_payloads_locked(txn, &plan);
    durability_test_pause(txn->db->data_dir, "bulk-window-cleared");
    rc = 0;
    goto out;

replay:
    /* prc > 0: the marker is published but its durability is unconfirmed.
       Confirm it before any in-place index edit (I1); if that fails the
       marker stays, nothing is applied, and the gate retries later. */
    if (prc > 0) {
        char kfd[PATH_MAX];
        snprintf(kfd, sizeof(kfd), "%s/data/kf", txn->db->data_dir);
        if (marker_make_durable(kfd, (int)plan.kf_shard_id) != 0)
            goto replay_refused;
    }
    if (bulk_replay_window_forward_locked(txn, &kh, &plan) == 0)
        rc = 0;
replay_refused:
    if (rc != 0) {
        if (published && plan.i_entered)
            bulk_quarantine_indexes(txn, "committed write did not converge", errno);
        errno = EINPROGRESS;
        bulk_mark_durability_degraded(shard);
        if (published) bulk_mark_own_published(shard);
        rc = -2;  /* outcome pending */
    }
out:
    /* Exactly one release route per staged window. No marker evidence →
       abort_window (publish failed pre-M, or the window planned zero
       active records and M was skipped: nothing was ever committed, even
       when the batch rc is 0; v2's prepare already self-released the
       all-rejected case, so this is an idempotent no-op there). Marker
       evidence + rc==0 → commit_done (durable; no further hook re-entry).
       Marker evidence + failure → release_window (the marker owns
       recovery; gate and startup replay re-derive from disk and never
       re-enter these hooks). Pointers stay const: BulkMutationShard
       members are const-qualified. All routes NULL-guarded. */
    if (plan.hooks_staged) {
        const SlotcaskBulkOpts *uo = shard->upsert_opts;
        const SlotcaskBulkDeleteOpts *dopt = shard->delete_opts;
        void *window_state = plan.hook_state;
        if (!published) {
            if (uo && uo->abort_window)
                uo->abort_window(uo->bulk_hook_ctx, window_state);
            else if (dopt && dopt->abort_window)
                dopt->abort_window(dopt->bulk_hook_ctx, window_state);
        } else if (rc == 0) {
            /* ENG-15 (D3): delete windows get the same terminal routes as
               upserts. Production effect is nil — slotcask_delete_with_hooks
               sets only abort_window (its adapter never sets commit_done /
               release_window) — but the window>1 test caller stages through
               prepare_window and needs the terminal consumption. */
            if (uo && uo->commit_done)
                uo->commit_done(uo->bulk_hook_ctx, window_state);
            else if (dopt && dopt->commit_done)
                dopt->commit_done(dopt->bulk_hook_ctx, window_state);
        } else {
            if (uo && uo->release_window)
                uo->release_window(uo->bulk_hook_ctx, window_state);
            else if (dopt && dopt->release_window)
                dopt->release_window(dopt->bulk_hook_ctx, window_state);
        }
        /* Exactly one terminal callback consumed the state. */
        plan.hook_state = NULL;
        plan.hooks_staged = 0;
    }
    bulk_window_plan_destroy(&plan);
    kf_recount_if_pwrite_failed(&kh, pwfail_seq0);
    kfcache_release(&kh);
    /* Phase-1b OLD-read scratch (bulk_read_old_values) is window-private:
       every consumer (value_compute, pre_commit, marker composition) has
       already run by this point, success or failure. */
    for (size_t i = begin; i < end; i++) {
        if (shard->st[i].old_buf)
            BULK_ENG_SUB(shard->st[i].old_vlen ? shard->st[i].old_vlen : 1);
        free(shard->st[i].old_buf);
        shard->st[i].old_buf = NULL;
    }
    return rc;
}

/* ── Deferred window leaves (request-only; txn->req != NULL) ─────────
 * The monolithic legacy bulk_commit_one_kf_window above keeps its
 * per-window immediate durability behavior for single-record and legacy
 * callers. These leaves split it into a publish pass (plan → D5 sync →
 * M via marker_publish_file_atomic; marker retained) and a finalize pass
 * (A → I(apply) → K → T with every sync deferred into the request-owned
 * collections; failure is retried idempotently but NEVER clears here —
 * a converged retry joins the common request durability barrier). */
static int bulk_publish_one_kf_window(BulkMutationTxn *txn,
                                      BulkMutationShard *shard,
                                      SlotcaskKfHandle *kh,
                                      size_t begin, size_t end,
                                      ReqWindow *rw);
static int bulk_finalize_one_kf_window(BulkMutationTxn *txn,
                                       BulkMutationShard *shard,
                                       SlotcaskKfHandle *kh,
                                       ReqWindow *rw,
                                       int window_ordinal);

/* D5: OLD-derived records never went through the P wave — their fallback
 * staged bytes owe an immediate pre-marker sync (invariant I2). Marks
 * staged_in_wave only after the sync succeeds, so a failed sync can be
 * retried and can never precede a durable marker. */
static int bulk_sync_fallback_payloads(BulkMutationTxn *txn,
                                       BulkMutationShard *shard,
                                       size_t begin, size_t end) {
    SlotcaskBulkRec *recs = shard->recs;
    SegLoc *locs = calloc(end - begin, sizeof(*locs));
    size_t n = 0;
    if (!locs) return -1;
    for (size_t i = begin; i < end; i++) {
        SlotcaskBulkState *st = &shard->st[i];
        if (recs[i].status != 0 || st->staged_in_wave || !st->needs_write)
            continue;
        locs[n++] = (SegLoc){ .sid = st->target_stream,
                             .fid = st->target_fid,
                             .off = st->target_off };
    }
    if (n > 1 && !segloc_is_sorted(locs, n))
        qsort(locs, n, sizeof(*locs), segloc_cmp);
    uint64_t t0d5 = now_us();
    int rc = n ? bulk_seg_apply_and_sync(txn->db, locs, n, 0, 0, 0) : 0;
    commit_phase_us_record(&g_commit_segment_p_us_total, t0d5);
    if (rc == 0)
        for (size_t i = begin; i < end; i++) {
            SlotcaskBulkState *st = &shard->st[i];
            if (recs[i].status == 0 && !st->staged_in_wave && st->needs_write)
                st->staged_in_wave = 1;
        }
    free(locs);
    return rc;
}

static void req_window_abort_pre_marker(ReqWindow *rw) {
    if (rw->hooks_staged && rw->hooks.abort_window)
        rw->hooks.abort_window(rw->hooks.ctx, rw->hook_state);
    rw->hooks_staged = 0;
    rw->hook_state = NULL;
}

static void req_window_capture_hooks(ReqWindow *rw,
                                     const BulkMutationShard *shard) {
    if (shard->kind == BULK_MUTATION_UPSERT && shard->upsert_opts) {
        rw->hooks.commit_done = shard->upsert_opts->commit_done;
        rw->hooks.release_window = shard->upsert_opts->release_window;
        rw->hooks.abort_window = shard->upsert_opts->abort_window;
        rw->hooks.ctx = shard->upsert_opts->bulk_hook_ctx;
    } else if (shard->delete_opts) {
        rw->hooks.commit_done = shard->delete_opts->commit_done;
        rw->hooks.release_window = shard->delete_opts->release_window;
        rw->hooks.abort_window = shard->delete_opts->abort_window;
        rw->hooks.ctx = shard->delete_opts->bulk_hook_ctx;
    }
}

static ReqWindow *req_window_append(ReqShard *rs) {
    if (rs->nwindows == rs->cap_windows) {
        size_t cap = rs->cap_windows ? rs->cap_windows * 2 : 4;
        if (cap < rs->cap_windows || cap > SIZE_MAX / sizeof(*rs->windows)) {
            errno = EOVERFLOW;
            return NULL;
        }
        if (rs->cap_windows) BULK_ENG_SUB(rs->cap_windows * sizeof(*rs->windows));
        BULK_ENG_ADD(cap * sizeof(*rs->windows));
        ReqWindow *v = realloc(rs->windows, cap * sizeof(*v));
        if (!v) {
            if (rs->cap_windows) BULK_ENG_ADD(rs->cap_windows * sizeof(*rs->windows));
            BULK_ENG_SUB(cap * sizeof(*rs->windows));
            return NULL;
        }
        rs->windows = v;
        rs->cap_windows = cap;
    }
    ReqWindow *rw = &rs->windows[rs->nwindows++];
    memset(rw, 0, sizeof(*rw));
    return rw;
}

static void bulk_window_plan_move(BulkWindowPlan *dst,
                                  BulkWindowPlan *src) {
    *dst = *src;
    memset(src, 0, sizeof(*src));
}

static int bulk_publish_one_kf_window(BulkMutationTxn *txn,
                                      BulkMutationShard *shard,
                                      SlotcaskKfHandle *kh,
                                      size_t begin, size_t end,
                                      ReqWindow *rw) {
    BulkWindowPlan plan = {0};
    uint8_t *buf = NULL;
    size_t len = 0;
    int rc = -1;
    if (bulk_plan_window_locked(txn, shard, begin, end, kh, &plan) != 0) {
        req_window_capture_hooks(rw, shard);
        rw->hook_state = plan.hook_state;
        rw->hooks_staged = plan.hooks_staged;
        plan.hook_state = NULL;
        plan.hooks_staged = 0;
        req_window_abort_pre_marker(rw);
        goto out;
    }
    bulk_window_plan_move(&rw->plan, &plan);
    req_window_capture_hooks(rw, shard);
    rw->hook_state = rw->plan.hook_state;
    rw->hooks_staged = rw->plan.hooks_staged;
    rw->plan.hook_state = NULL;
    rw->plan.hooks_staged = 0;
    if (rw->plan.nactive == 0) {
        /* Nothing to commit: no marker, no K phase. The reservations the
           rejected records made are resolved at out: below. */
        req_window_abort_pre_marker(rw);
        rc = 0;
        goto out;
    }
    /* Same deterministic pause surface the legacy M phase offered
       cross-process crash tests (marker not yet on disk). */
    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_M);
    durability_test_pause(txn->db->data_dir, "win-M");
    durability_test_pause(txn->db->data_dir, "bulk-window-prepared");
    if (bulk_sync_fallback_payloads(txn, shard, begin, end) != 0)
        goto out;
    if (rw->plan.nabandoned > 0 &&
        bulk_tombstone_abandoned_durable_locked(kh, &rw->plan) != 0)
        goto out;
    if (bulk_build_window_marker_v2(&rw->plan, &buf, &len) != 0)
        goto out;
    if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_M)) {   /* TEST_BUILD fault */
        errno = EIO;
        goto out;
    }
    {
        char final_name[128];
        int nn = snprintf(final_name, sizeof(final_name),
                          "%03x_batch_%u_%016llx_marker.dat",
                          (unsigned)shard->kf_shard_id,
                          (unsigned)rw->plan.batch_id,
                          (unsigned long long)txn->req->nonce);
        if (nn < 0 || (size_t)nn >= sizeof(final_name)) {
            errno = ENAMETOOLONG;
            goto out;
        }
        uint64_t t0m = now_us();
        /* Slot first (durable on return; no directory fsync needed); a busy
           or unusable slot (2) falls back to the marker file. */
        int prc = marker_slot_publish(txn->req->kf_dir,
                                      (int)shard->kf_shard_id,
                                      rw->plan.batch_id, buf, len,
                                      rw->marker_path);
        if (prc == 2) {
            prc = marker_publish_file_atomic(txn->req->kf_dir, final_name,
                                             buf, len, rw->marker_path);
        } else if (prc == 0 || prc == 1) {
            rw->marker_slot = 1;
            if (prc == 1) {
                /* Slot written but its fdatasync failed: the intent MAY be
                   durable. Same outcome as a failed directory fsync of a
                   marker file: published, durability unconfirmed, finalize
                   skipped, marker retained for the gate's replay. */
                snprintf(rw->marker_path, sizeof(rw->marker_path), "%s/%03x.mk",
                         txn->req->kf_dir, (unsigned)shard->kf_shard_id);
                ReqShard *urs = &txn->req->shards[shard->kf_shard_id];
                urs->marker_dir_failed = 1;
                urs->step_failed = 1;
                if (!urs->step_errno) urs->step_errno = errno ? errno : EIO;
                prc = 0;
            } else {
                prc = 0;
            }
        }
        commit_phase_us_record(&g_commit_marker_publish_us_total, t0m);
        if (prc < 0) goto out;
        rw->published = 1;
        __atomic_add_fetch(&g_commit_marker_publish_count, 1,
                           __ATOMIC_RELAXED);
        __atomic_add_fetch(&g_commit_windows_total, 1, __ATOMIC_RELAXED);
        rc = 0;                         /* prc==1 is installed and retained */
    }
out:
    free(buf);
    bulk_window_plan_destroy(&plan); /* moved source is zero */
    if (!rw->published) {
        /* Every exit without a marker — all-rejected window, plan hard
           failure, payload/marker I/O error — must leave no flag==0 hole
           behind. If the tombstones cannot be made durable, report the
           failure and let the publish loop stop later windows. */
        int saved = errno;
        if (bulk_resolve_unpublished_reservations_locked(kh, shard, begin,
                                                         end) != 0) {
            rw->holes_unresolved = 1;
            if (rc == 0) rc = -1;
            saved = errno ? errno : EIO;
        }
        errno = saved;
    }
    if (rc != 0 && !rw->published) {
        req_window_abort_pre_marker(rw);
        for (size_t i = begin; i < end; i++)
            if (shard->recs[i].status == 0) shard->recs[i].status = -1;
    }
    return rc;
}

#ifdef TEST_BUILD
/* Fails the next n finalize attempts AFTER the kf apply succeeded, so the
   forward retry re-enters an already-applied commit (AUD-QRY-11). */
static _Atomic int g_finalize_fail_after_kf;
void slotcask_test_finalize_fail_after_kf(int n) { atomic_store(&g_finalize_fail_after_kf, n); }
/* ENG-6: one-shot — the next deferred stage's rs->res_map calloc fails
   (allocation-failure fault for the cross-window reservation map). */
static _Atomic int g_slotcask_test_res_map_fail_next;
void slotcask_test_res_map_fail_next(int n) {
    atomic_store(&g_slotcask_test_res_map_fail_next, n > 0 ? n : 0);
}
/* ENG-3: fail EVERY finalize attempt of the Nth published window (1-based
   ordinal within one shard's finalize loop) before K. The window's marker
   stays retained and its records stay staged (flag==0). Armed per request
   from the test. */
static _Atomic int g_bulk_test_fail_window_ordinal;
void bulk_test_fail_window_finalize_ordinal(int n) {
    atomic_store(&g_bulk_test_fail_window_ordinal, n > 0 ? n : 0);
}
/* ENG-3 chain variant: fail every finalize attempt of chain member N
   (1-based; member 1 is the committer) before K. */
static _Atomic int g_bulk_test_fail_member_ordinal;
void bulk_test_fail_member_finalize_ordinal(int n) {
    atomic_store(&g_bulk_test_fail_member_ordinal, n > 0 ? n : 0);
}
#endif

static int bulk_finalize_one_kf_window(BulkMutationTxn *txn,
                                       BulkMutationShard *shard,
                                       SlotcaskKfHandle *kh,
                                       ReqWindow *rw,
                                       int window_ordinal) {
    (void)shard;
#ifdef TEST_BUILD
    /* ENG-3 fault: every finalize attempt of the targeted window fails
       before A/K — nothing is applied, the marker stays retained. */
    if (atomic_load(&g_bulk_test_fail_window_ordinal) == window_ordinal) {
        errno = EIO;
        return -1;
    }
#endif
    rw->plan.req_window = rw;
    if (bulk_activate_new_payloads_locked(txn, &rw->plan) != 0) return -1;
    if (bulk_apply_and_sync_indexes_locked(txn, &rw->plan) != 0) return -1;
    if (bulk_apply_and_sync_kf_locked(txn, kh, &rw->plan, 0) != 0) return -1;
#ifdef TEST_BUILD
    if (atomic_load(&g_finalize_fail_after_kf) > 0) {
        atomic_fetch_sub(&g_finalize_fail_after_kf, 1);
        errno = EIO;
        return -1;
    }
#endif
    if (bulk_tombstone_old_payloads_locked(txn, &rw->plan) != 0) return -1;
    rw->converged = 1;
    return 0;
}

typedef struct { BulkMutationTxn *txn; size_t shard_idx; } BulkStageWork;

static void *bulk_stage_one_shard(void *raw) {
    BulkStageWork *w = raw;
    BulkMutationTxn *txn = w->txn;
    BulkMutationShard *shard = &txn->shards[w->shard_idx];
    SlotcaskBulkRec *recs = shard->recs;
    SlotcaskBulkState *st = shard->st;
    int *stream_counts = NULL;
    int **stream_idx = NULL;

    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_P);
    durability_test_pause(txn->db->data_dir, "win-P");

    if (shard->kind == BULK_MUTATION_DELETE) return NULL;
    /* value_rewrites_payload means the real NEW bytes are only known after
       value_compute runs against OLD, which happens in the M phase (the
       kf lookup hasn't happened yet here in the P wave). Staging here
       would durably write whatever placeholder rec->value the caller
       passed up front (partial-update callers pass NULL/0, relying
       entirely on value_compute to fill it in) and then the M-phase's
       `!s->staged_in_wave` fallback would skip re-staging because
       staged_in_wave was already (wrongly) set here, silently committing
       the placeholder instead of the real NEW value. Skip the P wave
       entirely for these records — bulk_commit_one_kf_window already
       stages the correct NEW value synchronously once value_compute has
       run, via that same fallback. Plain check-only callers (value_compute
       non-NULL but value_rewrites_payload == 0) keep the normal P-wave
       staging of their already-final payload. */
    if (shard->upsert_opts && shard->upsert_opts->value_rewrites_payload)
        return NULL;
    for (size_t i = 0; i < shard->nrecs; i++) {
        SlotcaskBulkRec *r = &recs[i];
        SlotcaskBulkState *s = &st[i];
        r->status = 0;
        r->stage_errno = 0;
        s->needs_write = 0;
        if (r->klen > UINT16_MAX || r->vlen > UINT32_MAX ||
            (size_t)24 + r->klen + r->vlen > (size_t)txn->db->slot_size) {
            r->status = -1;
            continue;
        }
        bulk_rec_hash(r, s->hash);
        s->target_stream = (uint8_t)((unsigned)s->hash[15] %
                                     (unsigned)txn->db->num_streams);
        s->needs_write = 1;
        s->staged_in_wave = 0;
    }
    if (bulk_phase2_bucket_by_stream(txn->db, st, shard->nrecs,
                                     &stream_counts, &stream_idx) != 0)
        goto fail;
    bulk_phase3_stage_pending(txn->db, recs, st, stream_counts, stream_idx);
    free(stream_counts);
    bulk_free_stream_buckets(txn->db, stream_idx);
    free(stream_idx);
    stream_counts = NULL; stream_idx = NULL;

    /* P barrier: every surviving flag=0 payload durable — one msync pass +
       one fdatasync per touched file. Records phase3 failed carry
       status=-1 and are excluded. */
    {
        SegLoc *locs = calloc(shard->nrecs, sizeof(*locs));
        size_t n = 0;
        if (!locs) goto fail;
        for (size_t i = 0; i < shard->nrecs; i++) {
            if (recs[i].status != 0 || !st[i].needs_write) continue;
            locs[n].sid = st[i].target_stream;
            locs[n].fid = st[i].target_fid;
            locs[n].off = st[i].target_off;
            n++;
        }
        if (n > 1 && !segloc_is_sorted(locs, n))
        qsort(locs, n, sizeof(*locs), segloc_cmp);
        if (txn->req) {
            ReqShard *rs = &txn->req->shards[shard->kf_shard_id];
            if (segloc_vec_append(&rs->p_locs, &rs->np, &rs->cap_p,
                                  locs, n) != 0) {
                free(locs);
                goto fail;
            }
            for (size_t i = 0; i < shard->nrecs; i++)
                if (recs[i].status == 0 && st[i].needs_write) {
                    st[i].staged_in_wave = 1;
#ifdef TEST_BUILD
                    atomic_fetch_add(&g_shard_test_staged_in_wave, 1);
#endif
                }
        } else {
            if (n > 0 && bulk_seg_apply_and_sync(txn->db, locs, n, 0, 0, 0) != 0) {
                free(locs);
                goto fail;
            }
            for (size_t i = 0; i < shard->nrecs; i++)
                if (recs[i].status == 0 && st[i].needs_write)
                    st[i].staged_in_wave = 1;
            if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_P)) {
                free(locs);
                goto fail;
            }
        }
        free(locs);
    }
    return NULL;

fail:
    free(stream_counts);
    bulk_free_stream_buckets(txn->db, stream_idx);
    free(stream_idx);
    shard->rc = -1;
    atomic_store_explicit(&txn->cancelled, 1, memory_order_release);
    return NULL;
}

static int bulk_stage_payload_wave(BulkMutationTxn *txn) {
    BulkStageWork *works;
    int any_upsert = 0;

    for (size_t s = 0; s < txn->nshards; s++) {
        BulkMutationShard *shard = &txn->shards[s];
        if (shard->kind != BULK_MUTATION_DELETE) any_upsert = 1;
        shard->st = calloc(shard->nrecs, sizeof(*shard->st));
        if (!shard->st) return -1;
        BULK_ENG_ADD(shard->nrecs * sizeof(*shard->st));
    }
    if (!any_upsert) return 0;           /* deletes have no P phase */
    works = calloc(txn->nshards, sizeof(*works));
    if (!works) return -1;
    for (size_t s = 0; s < txn->nshards; s++) {
        works[s].txn = txn;
        works[s].shard_idx = s;
    }
    parallel_for_io(bulk_stage_one_shard, works, (int)txn->nshards,
                    sizeof(*works));
    free(works);
    return atomic_load_explicit(&txn->cancelled,
                                memory_order_acquire) ? -1 : 0;
}

typedef struct { BulkMutationTxn *txn; BulkMutationShard *shard; }
    BulkShardCommitWork;

static void *bulk_commit_one_shard(void *raw) {
    BulkShardCommitWork *w = raw;

    while (w->shard->cursor < w->shard->nrecs &&
           !atomic_load_explicit(&w->txn->cancelled, memory_order_acquire)) {
        size_t begin = w->shard->cursor;
        size_t end = begin + w->txn->window_cap;
        if (end > w->shard->nrecs) end = w->shard->nrecs;
        int rc = bulk_commit_one_kf_window(w->txn, w->shard, begin, end);
        if (rc != 0) {
            atomic_store_explicit(&w->txn->cancelled, 1,
                                  memory_order_release);
            w->shard->rc = rc;
            return NULL;
        }
        w->shard->cursor = end;
    }
    w->shard->rc = 0;
    return NULL;
}

static int bulk_commit_kf_windows_wave(BulkMutationTxn *txn) {
    BulkShardCommitWork *works = calloc(txn->nshards, sizeof(*works));
    if (!works) return -1;
    for (size_t s = 0; s < txn->nshards; s++) {
        works[s].txn = txn;
        works[s].shard = &txn->shards[s];
    }
    parallel_for_io(bulk_commit_one_shard, works, (int)txn->nshards,
                    sizeof(*works));
    free(works);
    return 0;
}

static int bulk_finish_status(BulkMutationTxn *txn) {
    int pending = 0, failed = 0;

    for (size_t s = 0; s < txn->nshards; s++) {
        if (txn->shards[s].rc == 0) continue;
        failed = 1;
        if (txn->shards[s].rc == -2) pending = 1;
    }
    if (!failed) return 0;
    if (pending) errno = EINPROGRESS;
    return -1;
}

/* bulk_stage_payload_wave() callocs shard->st for every shard up front
   (including delete-only shards, which never touch it); nothing else in
   the coordinator owns that array, so every exit path must free it here. */
static void bulk_mutation_txn_free_state(BulkMutationTxn *txn) {
    for (size_t s = 0; s < txn->nshards; s++) {
        if (txn->shards[s].st)
            BULK_ENG_SUB(txn->shards[s].nrecs * sizeof(*txn->shards[s].st));
        free(txn->shards[s].st);
        txn->shards[s].st = NULL;
    }
}

/* ── Request coordinator: begin/end, phase entry points, flushes ───── */

static SlotcaskBulkRequest *slotcask_bulk_request_begin(
        SlotcaskDb *db, const int *touched_shards, size_t ntouched) {
    if (!db || !touched_shards || ntouched == 0) return NULL;
#ifdef TEST_BUILD
    if (atomic_exchange(&g_shard_test_fail_request_begin, 0)) {
        errno = ENOMEM;
        return NULL;
    }
#endif
    SlotcaskBulkRequest *req = calloc(1, sizeof(*req));
    if (!req) return NULL;
    BULK_ENG_ADD(sizeof(*req));
    req->db = db;
    req->num_shards = db->num_shards;
    req->nonce = now_us() ^
                 (__atomic_add_fetch(&g_marker_nonce_seq, 1,
                                     __ATOMIC_RELAXED) << 32);
    req->shards = calloc((size_t)db->num_shards, sizeof(*req->shards));
    if (!req->shards) { BULK_ENG_SUB(sizeof(*req)); free(req); return NULL; }
    BULK_ENG_ADD((size_t)db->num_shards * sizeof(*req->shards));
    if (ntouched > SIZE_MAX / sizeof(*req->touched)) {
        BULK_ENG_SUB((size_t)db->num_shards * sizeof(*req->shards));
        BULK_ENG_SUB(sizeof(*req));
        free(req->shards); free(req); errno = EOVERFLOW; return NULL;
    }
    req->touched = malloc(ntouched * sizeof(*req->touched));
    if (!req->touched) {
        BULK_ENG_SUB((size_t)db->num_shards * sizeof(*req->shards));
        BULK_ENG_SUB(sizeof(*req));
        free(req->shards); free(req); return NULL;
    }
    BULK_ENG_ADD(ntouched * sizeof(*req->touched));
    /* Ascending touched-shard copy (dedup: the caller's map is already
       per-shard, but be defensive). Gates are taken one per pipeline
       task and held start-to-finish — a task never waits on another
       gate while holding one (G1′ hold-and-wait freedom). */
    for (size_t i = 0; i < ntouched; i++) {
        int s = touched_shards[i];
        if (s < 0 || s >= db->num_shards) {
            free(req->touched); free(req->shards); free(req);
            errno = EINVAL;
            return NULL;
        }
        int dup = 0;
        for (size_t k = 0; k < req->ntouched; k++)
            if (req->touched[k] == s) { dup = 1; break; }
        if (dup) continue;
        /* Insertion into the sorted prefix (standard insertion step). */
        size_t pos = req->ntouched++;
        while (pos > 0 && req->touched[pos - 1] > s) {
            req->touched[pos] = req->touched[pos - 1];
            pos--;
        }
        req->touched[pos] = s;
    }

    int kn = snprintf(req->kf_dir, sizeof(req->kf_dir),
                      "%s/data/kf", db->data_dir);
    if (kn < 0 || (size_t)kn >= sizeof(req->kf_dir)) {
        BULK_ENG_SUB(ntouched * sizeof(*req->touched));
        BULK_ENG_SUB((size_t)db->num_shards * sizeof(*req->shards));
        BULK_ENG_SUB(sizeof(*req));
        free(req->touched); free(req->shards); free(req);
        errno = ENAMETOOLONG;
        return NULL;
    }
    /* Gates are acquired per shard inside the pipeline loop
       (slotcask_bulk_shard_pipeline): at most one held per request at
       any instant. */
    return req;
}

/* Terminal per-shard cleanup — runs inside the pipeline while shard
   kf_shard_id's writer gate is still held, before release (G4):
   retained (published, uncleared) windows fire release_window so the
   next gate holder never encounters hook state owned by this request,
   and every per-shard resource (windows, plans, loc vectors, txn state)
   is freed here. Per-shard body of the former
   slotcask_bulk_request_end. */
static void slotcask_bulk_shard_release(SlotcaskBulkRequest *req,
                                        int kf_shard_id) {
    ReqShard *rs = &req->shards[kf_shard_id];
    if (rs->has_txn && rs->shard.st) {
        for (size_t i = 0; i < rs->shard.nrecs; i++) {
            if (rs->shard.st[i].old_buf)
                BULK_ENG_SUB(rs->shard.st[i].old_vlen ? rs->shard.st[i].old_vlen : 1);
            free(rs->shard.st[i].old_buf);
            rs->shard.st[i].old_buf = NULL;
        }
    }
    if (rs->has_txn)
        bulk_mutation_txn_free_state(&rs->txn);
    for (size_t i = 0; i < rs->nwindows; i++) {
        ReqWindow *rw = &rs->windows[i];
        /* Retained (EINPROGRESS) windows keep their marker for
           gate/startup replay; their opaque hook state is released
           through the path's release hook. */
        if (rw->hooks_staged) {
            if (rw->hooks.release_window)
                rw->hooks.release_window(rw->hooks.ctx, rw->hook_state);
            rw->hooks_staged = 0;
            rw->hook_state = NULL;
        }
        bulk_window_plan_destroy(&rw->plan);
        if (rw->cap_a) BULK_ENG_SUB(rw->cap_a * sizeof(*rw->a_locs));
        if (rw->cap_t) BULK_ENG_SUB(rw->cap_t * sizeof(*rw->t_locs));
        if (rw->cap_kf) BULK_ENG_SUB(rw->cap_kf * sizeof(*rw->kf_slots));
        free(rw->a_locs); free(rw->t_locs); free(rw->kf_slots);
    }
    if (rs->cap_windows) BULK_ENG_SUB(rs->cap_windows * sizeof(*rs->windows));
    free(rs->windows);
    rs->windows = NULL; rs->nwindows = 0; rs->cap_windows = 0;
    if (rs->cap_p) BULK_ENG_SUB(rs->cap_p * sizeof(*rs->p_locs));
    free(rs->p_locs);
    rs->p_locs = NULL; rs->np = 0; rs->cap_p = 0;
#ifdef TEST_BUILD
    if (rs->res_map)
        req_res_verify(rs->res_map, rs->res_cap, rs->res_count, rs->res_count == 0);
#endif
    if (rs->res_map && rs->res_cap) BULK_ENG_SUB(rs->res_cap * sizeof(*rs->res_map));
    free(rs->res_map);
    rs->res_map = NULL;
    rs->res_count = 0;
}

/* Frees the request container. Since B1 every shard's terminal cleanup
   and gate release happen inside its own pipeline (under its gate), so
   nothing per-shard is left here. */
static void slotcask_bulk_request_end(SlotcaskBulkRequest *req) {
    if (!req) return;
    BULK_ENG_SUB((size_t)req->num_shards * sizeof(*req->shards));
    BULK_ENG_SUB(req->ntouched * sizeof(*req->touched));
    BULK_ENG_SUB(sizeof(*req));
    free(req->shards);
    free(req->touched);
    free(req);
}

static int request_owns_shard(const SlotcaskBulkRequest *req, int shard) {
    size_t lo = 0, hi = req->ntouched;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        int cur = req->touched[mid];
        if (cur == shard) return 1;
        if (cur < shard) lo = mid + 1;
        else hi = mid;
    }
    return 0;
}

/* Pipeline stage step for one shard: gate replay + stage; the P sync
   follows inside the same shard pipeline. */
static int slotcask_bulk_stage_shard(SlotcaskBulkRequest *req,
                                     int kf_shard_id,
                                     SlotcaskBulkRec *recs, size_t n,
                                     const SlotcaskBulkOpts *ups,
                                     const SlotcaskBulkDeleteOpts *dels,
                                     uint64_t chain_pending) {
    if (!req || kf_shard_id < 0 || kf_shard_id >= req->num_shards ||
        !request_owns_shard(req, kf_shard_id) || !recs || n == 0 ||
        (!!ups == !!dels)) {
        errno = EINVAL;
        return -1;
    }
    ReqShard *rs = &req->shards[kf_shard_id];
    if (rs->used) { errno = EALREADY; return -1; }
    rs->used = 1;
    rs->kf_shard_id = kf_shard_id;
    rs->recs = recs;
    rs->nrecs = n;
    rs->kind = ups ? BULK_MUTATION_UPSERT : BULK_MUTATION_DELETE;
    if (ups)  rs->opts.upsert  = *ups;
    if (dels) rs->opts.delete_ = *dels;

    memset(&rs->shard, 0, sizeof(rs->shard));
    rs->shard.kf_shard_id = kf_shard_id;
    rs->shard.recs = recs;
    rs->shard.nrecs = n;
    rs->shard.kind = rs->kind;
    if (ups) rs->shard.upsert_opts = &rs->opts.upsert;
    else rs->shard.delete_opts = &rs->opts.delete_;

    /* Phase-local kf handle: acquired and released within this task (a
       POSIX rwlock must not cross threads). ReqShard never stores it. */
    SlotcaskKfHandle kh;
    if (kf_shard_acquire(&kh, req->db, kf_shard_id, 1) != 0) {
        rs->stage_failed = 1;
        for (size_t i = 0; i < n; i++) recs[i].status = -1;
        return -1;
    }

    /* Gate retained markers once, before staging: replay converges any
       prior request's retained state; v1/corrupt markers fail closed.
       Preserve the gate's errno: EILSEQ for corrupt/v1 markers is not
       retryable, I/O errors are. Overwriting with EINPROGRESS would
       misreport corruption as retryable. */
    int flagged = atomic_load(&g_kfcache[kh.slot].sync_failed);
    if (flagged) errno = EIO;    /* refuse before staging payloads */
    if (flagged || kf_batch_marker_gate_refs(kf_shard_id, &kh,
                                             req->db->data_dir) != 0) {
        kfcache_release(&kh);
        rs->stage_failed = 1;
        for (size_t i = 0; i < n; i++) recs[i].status = -1;
        return -1;
    }

    /* Pre-grow is folded into this shard's pipeline stage. The caller
       already holds this shard's writer gate, so resplit is exclusive
       against every writer and no gate-blocked pre-grow task occupies an
       IO-pool worker. The 75% trigger matches kf_put_new's inline check;
       loop because one doubling may still be insufficient. */
    if (kh.hdr) {
        /* chain_pending: records of earlier chain members that are staged but
           not yet planned into the table. Their slots are planned later, at
           publish, where no resplit is allowed, so this stage must size the
           table for the whole chain. */
        uint64_t projected = kh.hdr->total + chain_pending + (uint64_t)n;
        int grow_errno = 0;
        while (kh.capacity < kf_max_slots() &&
               projected * 4 >= (uint64_t)kh.capacity * 3) {
            if (kfcache_resplit_locked(&kh, kh.capacity * 2) != 0) {
                grow_errno = errno ? errno : EIO;
                break;
            }
        }
        /* F2: coverage must be established before publish. Planning refuses
           to resplit once this window or request holds planned-but-uncommitted
           slots, and no other writer can resize this shard between stage and
           publish (the pipeline holds the writer gate throughout; vacuum is
           excluded by the object lock), so an under-sized table would fail
           records mid-request with faceless per-record errors and a partial
           success. Fail the stage atomically instead: every record of this
           shard errors, the request reports it, and the client retries the
           failed records (bulk-insert is an upsert). Reachable when a
           bitmap-remap prepare failure put this shard's growth on its 5 s
           back-off, on a resplit I/O error, or under the TEST_BUILD
           kf_max_slots seam — but NOT at the ENG-13 growth ceiling, which is
           its own fail-closed case below. Deletes need no insertion slots,
           so only upsert stages take this failure path. */
        if (ups && projected * 4 >= (uint64_t)kh.capacity * 3) {
            char kf_path[PATH_MAX];
            kf_path_for(kf_path, req->db->data_dir, kf_shard_id);
            /* ENG-13 (D1): at the growth ceiling the refusal is a capacity
               state the operator resolves (vacuum or reshard), not a
               transient growth failure — a different, rate-limited signal,
               with BULK_STAGE_UNGROWN suppressed so the rate limit means
               something. Robust under a lowered seam whose capacity is not
               initial x 2^k: in production capacity is a power of two, so
               this fires exactly at the cap. */
            int cap_reached =
                (uint64_t)kh.capacity * 2 > kf_max_slots();
            if (cap_reached) {
                kf_log_cap_reached_once(&g_kfcache[kh.slot], kf_path);
            } else {
                LOG_ERROR(LOG_SUB_SLOTCASK,
                          "BULK_STAGE_UNGROWN path=%s projected=%llu cap=%llu chain_pending=%llu errno=%s "
                          "(pre-grow could not size the table; failing this shard's stage, retry the request)",
                          kf_path, (unsigned long long)projected,
                          (unsigned long long)kh.capacity,
                          (unsigned long long)chain_pending,
                          strerror(grow_errno ? grow_errno : EAGAIN));
            }
            kfcache_release(&kh);
            reshard_hint_check(req->db);
            rs->stage_failed = 1;
            rs->cap_reached = cap_reached;
            for (size_t i = 0; i < n; i++) recs[i].status = -1;
            errno = grow_errno ? grow_errno : EAGAIN;
            return -1;
        }
    }
    kfcache_release(&kh);
    reshard_hint_check(req->db);

    /* Per-shard transaction assembly — the verified preludes of
       slotcask_bulk_upsert_in_kfshard / slotcask_bulk_delete_in_kfshard,
       with the transaction PERSISTED in the ReqShard so the coordinator's
       phase waves operate on it across joins. */
    memset(&rs->txn, 0, sizeof(rs->txn));
    rs->txn.db = req->db;
    rs->txn.shards = &rs->shard;
    rs->txn.nshards = 1;
    rs->txn.window_cap = req->db->bulk_commit_window > 0
                       ? (size_t)req->db->bulk_commit_window
                       : (size_t)4096;
    if (rs->kind == BULK_MUTATION_UPSERT) {
        rs->txn.upsert_opts = &rs->opts.upsert;
    } else {
        rs->txn.delete_opts = &rs->opts.delete_;
    }
    rs->txn.req = req;
    atomic_init(&rs->txn.cancelled, 0);
    rs->has_txn = 1;

    /* This function runs inline on the request's caller thread inside the
       shard pipeline. Do not call bulk_stage_payload_wave (that would
       nest the executor). Allocate the one shard's state and invoke its
       leaf worker directly. */
    rs->shard.st = calloc(n, sizeof(*rs->shard.st));
    if (!rs->shard.st) {
        rs->stage_failed = 1;
        for (size_t i = 0; i < n; i++) recs[i].status = -1;
        return -1;
    }
    BULK_ENG_ADD(n * sizeof(*rs->shard.st));
    rs->res_cap = 0;
    rs->res_count = 0;
    /* Deletes never consult the reservation map (ENG-6: planning for a
       delete stage continues before any insert planning and the K phase's
       kf_commit_planned_slot runs on the upsert path only), so skip the
       allocation instead of carrying a degraded-but-unused table. */
    if (rs->kind == BULK_MUTATION_UPSERT) {
        rs->res_cap = req_res_pow2(n * 2);
#ifdef TEST_BUILD
        /* ENG-6 fault knob (one-shot): emulate the allocation failure. */
        int res_map_fail = atomic_exchange(&g_slotcask_test_res_map_fail_next, 0);
#else
        enum { res_map_fail = 0 };
#endif
        int res_errno = 0;
        if (rs->res_cap == SIZE_MAX) {
            res_errno = EOVERFLOW;
        } else if (res_map_fail) {
            res_errno = ENOMEM;
        } else {
            rs->res_map = calloc(rs->res_cap, sizeof(*rs->res_map));
            if (!rs->res_map) res_errno = ENOMEM;
            else BULK_ENG_ADD(rs->res_cap * sizeof(*rs->res_map));
#ifdef TEST_BUILD
            if (rs->res_map) atomic_fetch_add(&g_shard_test_bulk_res_map_allocs, 1);
#endif
        }
        if (res_errno) {
            /* ENG-6: a missing reservation map silently disables cross-window
               and cross-member slot reservations — two keys can then plan the
               same still-flag-0 slot and kf_commit_planned_slot overwrites
               one of them (unreachable key, header double-booked). Fail the
               stage closed exactly like the shard.st calloc failure above:
               every record of this shard errors, the request reports it, and
               the client retries (bulk-insert is an upsert). */
            rs->stage_failed = 1;
            for (size_t i = 0; i < n; i++) recs[i].status = -1;
            errno = res_errno;
            return -1;
        }
    }
    BulkStageWork work = { .txn = &rs->txn, .shard_idx = 0 };
    errno = 0;
    bulk_stage_one_shard(&work);
    int rc = atomic_load_explicit(&rs->txn.cancelled,
                                  memory_order_acquire) || rs->shard.rc != 0
           ? -1 : 0;
    if (rc != 0) {
        int saved_errno = errno ? errno : EIO;
        rs->stage_failed = 1;
        for (size_t i = 0; i < n; i++)
            if (recs[i].status == 0) recs[i].status = -1;
        errno = saved_errno;
    }
    return rc;
}

static int slotcask_bulk_publish_shard(SlotcaskBulkRequest *req,
                                       int kf_shard_id) {
    if (!req || kf_shard_id < 0 || kf_shard_id >= req->num_shards ||
        !request_owns_shard(req, kf_shard_id)) {
        errno = EINVAL;
        return -1;
    }
    ReqShard *rs = &req->shards[kf_shard_id];
    if (!rs->has_txn || rs->stage_failed || rs->payload_failed) return 0;
#ifdef TEST_BUILD
    if (atomic_load(&g_shard_test_bulk_publish_fail_shard) == kf_shard_id + 1) {
        errno = EIO;
        return -1;
    }
#endif
    SlotcaskKfHandle kh;
    if (kf_shard_acquire(&kh, req->db, kf_shard_id, 1) != 0) return -1;
    int rc = 0, saved_errno = 0;
    while (rs->shard.cursor < rs->shard.nrecs) {
        size_t begin = rs->shard.cursor;
        size_t end = begin + rs->txn.window_cap;
        if (end > rs->shard.nrecs) end = rs->shard.nrecs;
        ReqWindow *rw = req_window_append(rs);
        if (!rw) {
            rc = -1;
            saved_errno = errno ? errno : ENOMEM;
            break;
        }
        if (bulk_publish_one_kf_window(&rs->txn, &rs->shard, &kh,
                                       begin, end, rw) != 0) {
            rc = -1; /* this window aborted pre-M */
            if (!saved_errno) saved_errno = errno ? errno : EIO;
            if (rw->holes_unresolved) {
                /* Its reservations are still flag==0: a later window would
                   probe past them (the request's reservation map) and
                   commit records behind a hole. Fail the rest of the
                   shard's records instead of committing them. */
                for (size_t i = end; i < rs->shard.nrecs; i++)
                    if (rs->shard.recs[i].status == 0)
                        rs->shard.recs[i].status = -1;
                rs->shard.cursor = rs->shard.nrecs;
                break;
            }
        }
        rs->shard.cursor = end;
        if (rs->marker_dir_failed) {
            /* This window's slot intent MAY not be durable (fdatasync
               failed). A later window would publish a marker file whose
               directory fsync succeeds; after a crash only the later
               marker would replay, committing behind this window's
               never-activated flag==0 slots. Fail the rest (retryable). */
            for (size_t i = end; i < rs->shard.nrecs; i++)
                if (rs->shard.recs[i].status == 0)
                    rs->shard.recs[i].status = -1;
            rs->shard.cursor = rs->shard.nrecs;
            break;
        }
    }
    kfcache_release(&kh);
    if (rc != 0) errno = saved_errno ? saved_errno : EIO;
    return rc;
}

static int slotcask_bulk_finalize_shard(SlotcaskBulkRequest *req,
                                        int kf_shard_id) {
    if (!req || kf_shard_id < 0 || kf_shard_id >= req->num_shards ||
        !request_owns_shard(req, kf_shard_id)) {
        errno = EINVAL;
        return -1;
    }
    ReqShard *rs = &req->shards[kf_shard_id];
    if (!rs->has_txn || rs->marker_dir_failed) return 0;
    SlotcaskKfHandle kh;
    if (kf_shard_acquire(&kh, req->db, kf_shard_id, 1) != 0) return -1;
    int rc = 0, saved_errno = 0;
    size_t pub_ordinal = 0;
    for (size_t i = 0; i < rs->nwindows; i++) {
        ReqWindow *rw = &rs->windows[i];
        if (!rw->published) continue;
        pub_ordinal++;
        if (bulk_finalize_one_kf_window(&rs->txn, &rs->shard,
                                        &kh, rw, (int)pub_ordinal) != 0) {
            /* Forward retry remains deferred. It may make mutations
               idempotently, but it never clears before the common barrier. */
            if (bulk_finalize_one_kf_window(&rs->txn, &rs->shard,
                                            &kh, rw,
                                            (int)pub_ordinal) != 0) {
                rs->failed = 1;
                rc = -1;
                if (!saved_errno) saved_errno = errno ? errno : EIO;
                if (rw->plan.i_entered)
                    bulk_quarantine_indexes(&rs->txn,
                                            "committed write did not converge",
                                            saved_errno);
                /* ENG-3: stop here. This window's planned slots are still
                   staged flag==0 holes; finalizing later windows behind
                   them would commit their records unreachable on probe
                   while acking them. The skipped windows keep their
                   markers (published, never cleared), so the request fold
                   reports them pending and gate/startup replay converges
                   everything in marker order. */
                break;
            }
        }
    }
    kfcache_release(&kh);
    if (rc != 0) errno = saved_errno ? saved_errno : EIO;
    return rc;
}

/* ── B3b chain flushes (generalize the B1 per-shard flushes) ────────
   Each runs inside the committer's single gate hold and merges every
   member's contribution into one pass per durability barrier. A solo
   chain (one member) performs exactly the passes the superseded
   per-shard helpers performed. */

typedef struct {
    SlotcaskBulkRequest    *req;
    SlotcaskBulkShardInput *in;
    ReqShard               *rs;
    BulkGateWaiter         *waiter; /* NULL for the committer */
} BulkChainMember;

typedef struct {
    SlotcaskDb      *db;
    int              kf_shard_id;
    char             kf_dir[PATH_MAX]; /* shared by all members (same db) */
    BulkChainMember  members[BULK_MERGE_MAX_JOINERS + 1];
    size_t            nmembers;
} BulkCommitChain;

/* Bitmap file path for the chain commit flush. Delegates to bm_build_path so the
   shard spelling (%03x, hex) can never drift from the creators/readers. */
void req_bitmap_file_path(char *out, size_t outlen,
                          const char *db_root, const char *object,
                          const char *field, int shard_idx) {
    bm_build_path(out, outlen, db_root, object, field, shard_idx);
}

/* fdatasync a file by path without touching any cache. B3a: routed
   through the path-keyed epoch so concurrent commit flushes syncing
   the same bitmap file coalesce. The raw op converts ENOENT to success
   (missing file = nothing ever written), so this returns 0 for a
   missing file. */
static int fdatasync_path(const char *path) {
    return durability_epoch_fdatasync_path_ex(path, NULL);
}

/* Mark every non-stage-failed member holding staged payload locations as
   payload-failed. Used by the P flush's early failure exits (slot-count
   overflow, allocation), before any np reset — with the sync-failure
   marking below, every failure exit of the flush marks exactly the
   contributing members, so no record or input can report success after
   a hard P failure. */
static void bulk_chain_mark_payload_failed(BulkCommitChain *chain) {
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
        if (mem->rs->stage_failed || mem->rs->np == 0) continue;
        mem->rs->payload_failed = 1;
        mem->rs->step_failed = 1;
        if (!mem->rs->step_errno)
            mem->rs->step_errno = errno ? errno : EIO;
    }
}

/* Chain P barrier: one merged, sorted, deduplicated sync pass over every
   non-stage-failed member's staged payload locations. Contributors are
   the members with rs->np > 0; on failure exactly the contributors are
   marked payload_failed (their records report -1 and publish is
   skipped) — non-contributing members are untouched. Mirrors the B1
   flush's stage_failed skip, note-sync position, and unconditional
   np reset on the sync path. */
static int bulk_commit_chain_flush_payloads(BulkCommitChain *chain) {
    size_t total = 0;
    for (size_t m = 0; m < chain->nmembers; m++) {
        ReqShard *rs = chain->members[m].rs;
        if (rs->stage_failed) continue;
        if (size_add_checked(&total, rs->np) != 0) {
            bulk_chain_mark_payload_failed(chain);
            return -1;
        }
    }
    if (total == 0) return 0;
    SegLoc *all = malloc(total * sizeof(*all));
    if (!all) {
        bulk_chain_mark_payload_failed(chain);
        return -1;
    }
    size_t n = 0;
    for (size_t m = 0; m < chain->nmembers; m++) {
        ReqShard *rs = chain->members[m].rs;
        if (rs->stage_failed) continue;
        if (rs->np) {
            memcpy(all + n, rs->p_locs, rs->np * sizeof(*all));
            n += rs->np;
        }
    }
    if (n > 1 && !segloc_is_sorted(all, n))
        qsort(all, n, sizeof(*all), segloc_cmp);
    size_t w = 0;
    for (size_t i = 0; i < n; i++)
        if (w == 0 || segloc_cmp(&all[w - 1], &all[i]) != 0) all[w++] = all[i];
    uint64_t t0 = now_us();
    int rc = bulk_seg_apply_and_sync(chain->db, all, w, 0, 0, 0);
    int saved_errno = rc != 0 ? (errno ? errno : EIO) : 0;
    commit_phase_us_record(&g_commit_segment_sync_us_total, t0);
    commit_phase_us_record(&g_commit_segment_p_us_total, t0);
    free(all);
    if (rc == 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_P)) {
        errno = EIO;
        rc = -1;
        saved_errno = EIO;
    }
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
        if (mem->rs->stage_failed) continue;
        if (rc != 0 && mem->rs->np > 0) {
            mem->rs->payload_failed = 1;
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno) mem->rs->step_errno = saved_errno;
        }
        mem->rs->np = 0;
    }
    if (rc != 0) errno = saved_errno ? saved_errno : EIO;
    return rc;
}

/* Chain M barrier: ONE fsync of the shared kf directory (every member of
   a chain targets the same object, so req->kf_dir is identical) after
   every member's windows' markers are link-published. On failure every
   member with published windows is marked marker_dir_failed — its
   finalize is skipped and its markers stay retained (rc -2,
   EINPROGRESS); members that published nothing are unaffected. */
static int bulk_commit_chain_flush_marker_dir(BulkCommitChain *chain) {
    int any = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            const ReqWindow *w = &chain->members[m].rs->windows[i];
            /* a slot marker was fdatasync'd at publish: no directory entry */
            any |= w->published && !w->marker_slot;
        }
    if (!any) return 0;
    int rc = durability_epoch_fsync_dir(chain->kf_dir);
    if (rc == 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_M)) {
        errno = EIO;
        rc = -1;
    }
    if (rc != 0) {
        for (size_t m = 0; m < chain->nmembers; m++) {
            ReqShard *rs = chain->members[m].rs;
            int pub = 0;
            for (size_t i = 0; i < rs->nwindows; i++)
                pub |= rs->windows[i].published;
            if (!pub) continue;
            rs->marker_dir_failed = 1;
            rs->step_failed = 1;
            if (!rs->step_errno) rs->step_errno = errno ? errno : EIO;
        }
    }
    return rc;
}

/* Chain K barrier: one mmap durability wait for the chain's merged kf
   slot vector (all members are windows of the same kf shard). */
static int bulk_commit_chain_flush_kf(BulkCommitChain *chain) {
    size_t total = 0;
    int header_changed = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (!rw->converged) continue;
            if (size_add_checked(&total, rw->nkf) != 0) return -1;
            header_changed |= rw->kf_header_changed;
        }
    if (total == 0 && !header_changed) return 0;
    if (total > SIZE_MAX / sizeof(size_t)) { errno = EOVERFLOW; return -1; }
    size_t *slots = total ? malloc(total * sizeof(*slots)) : NULL;
    if (total && !slots) { errno = ENOMEM; return -1; }
    size_t n = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (!rw->converged) continue;
            if (rw->nkf > 0) {
                memcpy(slots + n, rw->kf_slots, rw->nkf * sizeof(*slots));
                n += rw->nkf;
            }
        }
    if (n > 1) {
        size_t *scratch = malloc(n * sizeof(*scratch));
        if (scratch) {
            radix_sort_sizes(slots, scratch, n);
            free(scratch);
        } else {
            qsort(slots, n, sizeof(*slots), size_cmp);
        }
    }
    size_t w = 0;
    for (size_t i = 0; i < n; i++)
        if (w == 0 || slots[w - 1] != slots[i]) slots[w++] = slots[i];
    SlotcaskKfHandle kh;
    if (kf_shard_acquire(&kh, chain->db, chain->kf_shard_id, 1) != 0) {
        free(slots);
        return -1;
    }
    int rc = kfcache_sync_slots_locked(&kh, slots, w, header_changed);
    kfcache_release(&kh);
    free(slots);
    if (rc == 0 && SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_K)) {
        errno = EIO;
        rc = -1;
    }
    return rc;
}

/* Chain commit barriers + clear: merged index flush [I] → chain K sync →
   merged A/T segment syncs → batched marker unlink + ONE fsync of the
   shared kf dir → reclaim + commit_done per window. Per-window
   predicates (published/converged/cleared) make ineligible windows
   no-ops, so the helper is safe to run after any earlier member's phase
   failure. */
/* Gathers the chain's segment locations, sorted and deduped, into a fresh
   buffer. which=0: every window's activation locs (a_locs); which=1: the
   tombstone locs (t_locs) of CONVERGED windows only. *out is NULL and
   *nout 0 when there is nothing; -1 with errno on overflow/OOM. Caller
   frees *out. */
static int bulk_chain_collect_locs(BulkCommitChain *chain, int which,
                                   SegLoc **out, size_t *nout) {
    *out = NULL;
    *nout = 0;
    size_t total = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (which == 1 && !rw->converged) continue;
            if (size_add_checked(&total, which == 0 ? rw->na : rw->nt) != 0)
                return -1;
        }
    if (total == 0) return 0;
    if (total > SIZE_MAX / sizeof(SegLoc)) {
        errno = EOVERFLOW;
        return -1;
    }
    SegLoc *all = malloc(total * sizeof(*all));
    if (!all) return -1;
    size_t n = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (which == 1 && !rw->converged) continue;
            size_t cnt = which == 0 ? rw->na : rw->nt;
            const SegLoc *src = which == 0 ? rw->a_locs : rw->t_locs;
            if (cnt) memcpy(all + n, src, cnt * sizeof(*all));
            n += cnt;
        }
    if (n > 1 && !segloc_is_sorted(all, n))
        qsort(all, n, sizeof(*all), segloc_cmp);
    size_t w = 0;
    for (size_t i = 0; i < n; i++)
        if (w == 0 || segloc_cmp(&all[w - 1], &all[i]) != 0)
            all[w++] = all[i];
    *out = all;
    *nout = w;
    return 0;
}

static int bulk_commit_chain_flush_commit(BulkCommitChain *chain) {
    /* 1. Index flush: merge every member's converged windows' touch
          sets, dedupe, issue through the parallel issuer; bitmaps
          serial. */
    size_t total = 0;
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++)
            if (chain->members[m].rs->windows[i].converged)
                if (size_add_checked(&total,
                        chain->members[m].rs->windows[i].plan.touch.n) != 0)
                    return -1;
    if (total > 0) {
        uint64_t t0i = now_us();
        if (total > SIZE_MAX / sizeof(IdxTouch)) {
            errno = EOVERFLOW;
            return -1;
        }
        IdxTouch *all = malloc(total * sizeof(*all));
        if (!all) return -1;
        size_t n = 0;
        char eff_root[PATH_MAX], object[256];
        split_data_dir(chain->db->data_dir, eff_root, sizeof(eff_root),
                       object, sizeof(object));
        for (size_t m = 0; m < chain->nmembers; m++)
            for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
                ReqWindow *rw = &chain->members[m].rs->windows[i];
                if (!rw->converged) continue;
                if (rw->plan.touch.n)
                    memcpy(all + n, rw->plan.touch.v,
                           rw->plan.touch.n * sizeof(*all));
                n += rw->plan.touch.n;
            }
        qsort(all, n, sizeof(*all), idx_touch_cmp);
        size_t w = 0;
        for (size_t i = 0; i < n; i++)
            if (w == 0 || idx_touch_cmp(&all[w - 1], &all[i]) != 0)
                all[w++] = all[i];
        n = w;   /* deduplicated count drives everything below */
        size_t npaths = 0;
        for (size_t i = 0; i < n; i++)
            if (all[i].type != IT_BITMAP) npaths++;
        if (npaths > 0) {
            char *path_buf = malloc(npaths * PATH_MAX);
            const char **paths = calloc(npaths, sizeof(*paths));
            if (!path_buf || !paths) {
                free(all); free(path_buf); free(paths);
                return -1;
            }
            size_t w2 = 0;
            for (size_t i = 0; i < n; i++) {
                if (all[i].type == IT_BITMAP) continue;
                int shard = idx_shard_for_hash(all[i].hash16,
                                               chain->db->num_shards);
                if (all[i].type == IT_TRIGRAM)
                    tg_build_path(path_buf + w2 * PATH_MAX, PATH_MAX,
                                  eff_root, object, all[i].field, shard);
                else
                    build_idx_path(path_buf + w2 * PATH_MAX, PATH_MAX,
                                   eff_root, object, all[i].field, shard);
                paths[w2] = path_buf + w2 * PATH_MAX;
                w2++;
            }
            if (w2 != npaths) {
                free(all); free(path_buf); free(paths);
                errno = EINVAL;
                return -1;
            }
            int frc = index_sync_path_set(paths, npaths);
            free(path_buf); free(paths);
            if (frc != 0) { free(all); return -1; }
            __atomic_add_fetch(&g_commit_index_sync_ops_total,
                               (uint64_t)npaths, __ATOMIC_RELAXED);
        }
        for (size_t i = 0; i < n; i++) {
            if (all[i].type != IT_BITMAP) continue;
            /* Plain-fd fdatasync: the dirty bitmap pages belong to the
               inode (written via the bm cache's mmap), so syncing any fd
               of the file is equivalent — without re-entering the bm
               cache, whose entry wrlocks are parked by each member's own
               prepare-staged handles until finalize. A missing file means
               nothing was ever written — not an error. */
            char bpath[1024];
            req_bitmap_file_path(bpath, sizeof(bpath), eff_root, object,
                                 all[i].field, all[i].idx_shard);
            index_sync_test_log_path(bpath);   /* TEST_BUILD: no-op else */
            if (fdatasync_path(bpath) != 0) {
                if (errno != ENOENT) { free(all); return -1; }
                continue;
            }
            __atomic_add_fetch(&g_commit_index_sync_ops_total, 1,
                               __ATOMIC_RELAXED);
        }
        free(all);
        commit_phase_us_record(&g_commit_index_sync_us_total, t0i);
    }
#ifdef TEST_BUILD
    /* Step-boundary tag: logged once step 1 completes, whether or not
       this chain had index touches to flush (an index-less object skips
       the body above). The ordering assertion compares step boundaries. */
    bulk_barrier_seq_log(BULK_BARRIER_SEQ_INDEX_FLUSH);
#endif

    /* 2. K barrier: one mmap durability wait for this dirty kf shard. */
    if (bulk_commit_chain_flush_kf(chain) != 0) return -1;
#ifdef TEST_BUILD
    bulk_barrier_seq_log(BULK_BARRIER_SEQ_K_FLUSH);
#endif

    /* 3. Segment barriers: activation + tombstone bytes across every
          member's windows, one pass each. */
    for (int pass = 0; pass < 2; pass++) {
        SegLoc *all = NULL;
        size_t w = 0;
        if (pass == 1) {
#ifdef TEST_BUILD
            bulk_barrier_seq_log(BULK_BARRIER_SEQ_A_SYNC);   /* pass 0 done */
#endif
            /* ENG-5: store the OLD-record tombstones (T) HERE — after the
               index flush (1), the K flush (2) AND the activation sync
               (pass 0), so the durable order is I, K, A, T — never during
               finalize. Storing T earlier would let another request's
               sync of the shared stream file make T durable ahead of
               K/I/A, and the replay shortcuts read "OLD already
               tombstoned" as "the whole update converged". CONVERGED
               windows only: a window skipped by the ENG-3 finalize rule
               keeps OLD live, which is exactly the state its retained
               marker's replay expects. Storing 2 over an already-2 flag
               is a no-op, so re-runs stay idempotent. The same location
               set is then synced below (the T pass). */
            if (bulk_chain_collect_locs(chain, 1, &all, &w) != 0) return -1;
            if (w > 0) {
                int trc = bulk_seg_apply_flags(chain->db, all, w, 2);
                if (trc != 0) { free(all); return -1; }
#ifdef TEST_BUILD
                bulk_barrier_seq_log(BULK_BARRIER_SEQ_T_STORE);
#endif
            }
        } else if (bulk_chain_collect_locs(chain, 0, &all, &w) != 0) {
            return -1;
        }
        if (w == 0) continue;
        uint64_t t0s = now_us();
        int rc = bulk_seg_apply_and_sync(chain->db, all, w, 0, 0, pass == 0);
        int saved_errno = rc != 0 ? (errno ? errno : EIO) : 0;
        commit_phase_us_record(&g_commit_segment_sync_us_total, t0s);
        commit_phase_us_record(&g_commit_segment_post_us_total, t0s);
        free(all);
        if (rc != 0) {
            errno = saved_errno;
            return -1;
        }
    }
    if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_A)) {
        errno = EIO;
        return -1;
    }
    if (SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_T)) {
        errno = EIO;
        return -1;
    }

    /* 4. Batched clear: unlink every member's converged window's marker
          via its preserved path, then ONE dir fsync. Failed
          (non-converged) windows stay retained. */
    int any_unlinked = 0;       /* marker FILES unlinked: need one dir fsync */
    int any_slot_cleared = 0;
    int unlink_rc = 0;
    int unlink_errno = 0;
    uint64_t t0c = now_us();
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (!rw->published || !rw->converged || rw->cleared) continue;
            if (rw->marker_slot) {
                /* Slot clear is durable on return (header zeroed + fdatasync) */
                if (marker_slot_clear(rw->marker_path) != 0) {
                    if (!unlink_errno) unlink_errno = errno;
                    unlink_rc = -1;
                    continue;
                }
                rw->unlink_succeeded = 1;
                any_slot_cleared = 1;
                continue;
            }
            if (kfm2_unlink_by_path(rw->marker_path) != 0) {
                if (!unlink_errno) unlink_errno = errno;
                unlink_rc = -1;
                continue; /* still fsync every successful unlink */
            }
            rw->unlink_succeeded = 1;
            any_unlinked = 1;
        }
    int dir_rc = 0;
    if (any_unlinked &&
        durability_epoch_fsync_dir(chain->kf_dir) != 0) dir_rc = -1;
    if (any_unlinked || any_slot_cleared)
        commit_phase_us_record(&g_commit_marker_clear_us_total, t0c);
    if ((any_unlinked || any_slot_cleared) && dir_rc == 0 &&
        SHARD_TEST_NOTE_SYNC(SHARD_TEST_PHASE_C)) {
        errno = EIO;
        dir_rc = -1;
    }
    if (dir_rc != 0) return -1; /* no reclaim: a marker may survive crash */

    /* 5. Directory-durable clears: reclaim OLD capacity, then transfer
          terminal ownership. Each window's reclaim uses its own member's
          transaction. This is the only deferred commit_done site. */
    for (size_t m = 0; m < chain->nmembers; m++)
        for (size_t i = 0; i < chain->members[m].rs->nwindows; i++) {
            ReqWindow *rw = &chain->members[m].rs->windows[i];
            if (!rw->unlink_succeeded || rw->cleared) continue;
            rw->cleared = 1;
            bulk_reclaim_old_payloads_locked(&chain->members[m].rs->txn,
                                             &rw->plan);
            if (rw->hooks_staged && rw->hooks.commit_done)
                rw->hooks.commit_done(rw->hooks.ctx, rw->hook_state);
            rw->hooks_staged = 0;
            rw->hook_state = NULL;
        }
    /* Deterministic pause surface for cross-process crash tests (once
       per chain: the same point the per-shard pass offered, scoped to
       this chain's cleared windows). */
    durability_test_pause(chain->db->data_dir, "bulk-window-cleared");
    if (unlink_rc != 0) errno = unlink_errno ? unlink_errno : EIO;
    return unlink_rc;
}

static void bulk_commit_chain_init(BulkCommitChain *chain, SlotcaskDb *db,
                                   int kf_shard_id) {
    memset(chain, 0, sizeof(*chain));
    chain->db = db;
    chain->kf_shard_id = kf_shard_id;
}

static void bulk_commit_chain_add(BulkCommitChain *chain,
                                  SlotcaskBulkRequest *req,
                                  SlotcaskBulkShardInput *in,
                                  ReqShard *rs,
                                  BulkGateWaiter *waiter) {
    assert(chain && req && in && rs);
    assert(chain->nmembers < BULK_MERGE_MAX_JOINERS + 1);
    assert(in->kf_shard_id == chain->kf_shard_id);
    assert(chain->nmembers == 0 ||
           in->kind == chain->members[0].in->kind);
    if (chain->nmembers == 0)
        snprintf(chain->kf_dir, sizeof(chain->kf_dir), "%s", req->kf_dir);
    chain->members[chain->nmembers++] =
        (BulkChainMember){ .req = req, .in = in, .rs = rs,
                           .waiter = waiter };
}

/* Before a later chain member plans/publishes its windows, seed its
   request reservation map with every physical slot already planned by
   earlier members. Leave enough room for this member's own records so the
   normal publish-time inserts cannot exhaust the map. */
static int req_shard_seed_chain_reservations(ReqShard *dst,
                                              const ReqSlotRes *src,
                                              size_t src_cap) {
    size_t src_n = req_res_count(src, src_cap);
    if (src_n == 0) return 0;
    size_t dst_n = req_res_count(dst->res_map, dst->res_cap);
    if (src_n > SIZE_MAX - dst_n ||
        src_n + dst_n > SIZE_MAX - dst->nrecs ||
        src_n + dst_n + dst->nrecs > SIZE_MAX / 2) {
        errno = ENOMEM;
        return -1;
    }
    size_t cap = req_res_pow2((src_n + dst_n + dst->nrecs) * 2);
    if (cap == SIZE_MAX) { errno = ENOMEM; return -1; }
    ReqSlotRes *map = calloc(cap, sizeof(*map));
    if (!map) return -1;
    if (req_res_copy(map, cap, src, src_cap) != 0 ||
        req_res_copy(map, cap, dst->res_map, dst->res_cap) != 0) {
        free(map);
        errno = EINVAL;
        return -1;
    }
    free(dst->res_map);
    dst->res_map = map;
    dst->res_cap = cap;
    dst->res_count = src_n + dst_n;
#ifdef TEST_BUILD
    req_res_verify(dst->res_map, dst->res_cap, dst->res_count, dst->res_count == 0);
#endif
    return 0;
}

/* Per-member outcome fold (the pipeline's former pre-release block):
   retained windows own the terminal state (degraded flag, rc -2);
   hard-failed members report rc -1 plus their first step errno; clean
   members rc 0. Writes in->rc / in->error_no, then runs that member's
   own terminal release — exactly once, under the chain's single gate
   hold, before any waiter is signalled. */
static void bulk_commit_chain_fold_member(BulkChainMember *mem) {
    ReqShard *rs = mem->rs;
    rs->retained = 0;
    for (size_t i = 0; i < rs->nwindows; i++)
        rs->retained |= rs->windows[i].published && !rs->windows[i].cleared;
    if (rs->retained) {
        int *out = rs->kind == BULK_MUTATION_UPSERT
                 ? rs->opts.upsert.out_durability_degraded
                 : rs->opts.delete_.out_durability_degraded;
        if (out) *out = 1;
        mem->in->rc = -2;
    } else if (rs->step_failed) {
        mem->in->rc = -1;
        if (!mem->in->error_no) mem->in->error_no = rs->step_errno;
    }
    /* ENG-13: surface the growth-ceiling refusal (leader and joiners) so
       the caller maps failed rows to the shard-full why, not a retryable
       commit error. */
    if (rs->cap_reached) mem->in->cap_reached = 1;
    slotcask_bulk_shard_release(mem->req, rs->kf_shard_id);
}

/* One owner-preserving commit chain over every member's windows of one
   kf shard, under the committer's single writer-gate hold:
   P (merged) → publish per member → ONE M dir fsync → per-member
   published seam → finalize per member → merged I/K/A/T/clear →
   per-member fold + terminal release. Every step runs even after an
   earlier failure; the per-member and per-window predicates make
   ineligible work no-ops (the same rule the B1 pipeline applied via its
   phase joins). Returns 0 only when every member folded clean; the
   per-member outcomes are read from each member's in->rc. */
static int bulk_commit_chain_run(BulkCommitChain *chain) {
#ifdef TEST_BUILD
    /* stdatomic (2-arg) form: portable across GCC and AppleClang. The
     * __atomic builtins reject _Atomic-qualified addresses on clang. */
    atomic_fetch_add(&g_shard_test_bulk_chains, 1);
#endif
    int rc = 0;
    unsigned pwfail_seq0 = tls_kf_pwrite_fail_seq;

    /* 1. P flush for all members; a failure marks only the affected
          (contributing) member's records -1. */
    if (bulk_commit_chain_flush_payloads(chain) != 0) rc = -1;
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
        if (mem->rs->stage_failed || mem->rs->payload_failed)
            for (size_t i = 0; i < mem->in->nrecs; i++)
                if (mem->in->recs[i].status == 0)
                    mem->in->recs[i].status = -1;
    }

    /* 2. Publish each member's windows, then one M directory fsync for
          the chain. */
    const ReqSlotRes *chain_res_map = NULL;
    size_t chain_res_cap = 0;
    int chain_holes = 0; /* an earlier member left unresolved flag==0 holes */
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
        if (mem->rs->stage_failed || mem->rs->payload_failed) continue;
        if (chain_holes) {
            /* Seeding from that member's reservation map would make this
               member's planner skip the holes and commit records behind
               them (unreachable on probe). Fail its records instead. */
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno) mem->rs->step_errno = EIO;
            for (size_t i = 0; i < mem->in->nrecs; i++)
                if (mem->in->recs[i].status == 0)
                    mem->in->recs[i].status = -1;
            rc = -1;
            continue;
        }
        if (req_shard_seed_chain_reservations(mem->rs, chain_res_map,
                                               chain_res_cap) != 0) {
            mem->rs->stage_failed = 1;
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno)
                mem->rs->step_errno = errno ? errno : ENOMEM;
            for (size_t i = 0; i < mem->in->nrecs; i++)
                if (mem->in->recs[i].status == 0)
                    mem->in->recs[i].status = -1;
            rc = -1;
            continue;
        }
        if (slotcask_bulk_publish_shard(mem->req,
                                        chain->kf_shard_id) != 0) {
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno)
                mem->rs->step_errno = errno ? errno : EIO;
        }
        chain_res_map = mem->rs->res_map;
        chain_res_cap = mem->rs->res_cap;
        for (size_t w = 0; w < mem->rs->nwindows; w++)
            if (mem->rs->windows[w].holes_unresolved) chain_holes = 1;
        /* Unconfirmed slot intent: later members must not publish durable
           markers ahead of it (see slotcask_bulk_publish_shard). */
        if (mem->rs->marker_dir_failed) chain_holes = 1;
    }
    if (bulk_commit_chain_flush_marker_dir(chain) != 0) rc = -1;

    /* Per-member published seam: this member's markers are published and
       dir-durable; its finalize has not run. Same surface the B1
       pipeline offered, per member. */
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
        ReqShard *rs = mem->rs;
        int any_pub = 0;
        for (size_t i = 0; i < rs->nwindows; i++)
            any_pub |= rs->windows[i].published;
        if (any_pub && !rs->marker_dir_failed) {
            char pause_phase[64];
            snprintf(pause_phase, sizeof(pause_phase),
                     "shard-published-%03x", (unsigned)chain->kf_shard_id);
            SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_SHARD_PUBLISHED);
            durability_test_pause(chain->db->data_dir, pause_phase);
        }
    }

    /* 3. Finalize each member's published windows with that member's
          transaction and shard (its idempotent forward retry runs
          inside). Once one member's finalize fails, later members are
          skipped: their records would otherwise be planned behind the
          failed member's staged flag==0 holes and committed unreachable
          on probe while acked. Skipped members that hold at least one
          published window fold to the pending outcome (the retained
          windows own recovery); members with nothing published keep the
          existing handling — finalize is a no-op for them. */
    int member_finalize_failed = 0;
    for (size_t m = 0; m < chain->nmembers; m++) {
        BulkChainMember *mem = &chain->members[m];
#ifdef TEST_BUILD
        if (atomic_load(&g_bulk_test_fail_member_ordinal) == (int)(m + 1)) {
            /* ENG-3 fault: this member's finalize fails before K; its
               windows stay published and uncleared. */
            errno = EIO;
            mem->rs->failed = 1;
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno) mem->rs->step_errno = errno;
            member_finalize_failed = 1;
            continue;
        }
#endif
        if (member_finalize_failed) {
            int any_pub = 0;
            for (size_t i = 0; i < mem->rs->nwindows; i++)
                any_pub |= mem->rs->windows[i].published;
            if (any_pub) {
                errno = EINPROGRESS;
                mem->rs->failed = 1;
                mem->rs->step_failed = 1;
                if (!mem->rs->step_errno) mem->rs->step_errno = errno;
                continue;
            }
        }
        if (slotcask_bulk_finalize_shard(mem->req,
                                         chain->kf_shard_id) != 0) {
            mem->rs->step_failed = 1;
            if (!mem->rs->step_errno)
                mem->rs->step_errno = errno ? errno : EIO;
            member_finalize_failed = 1;
        } else if (mem->rs->marker_dir_failed) {
            /* A slot publish whose fdatasync failed (or a failed dir sync)
               skips this member's finalize, which returns 0. Its planned
               slots stay flag==0 holes, so later members must be held back
               exactly as for a failed finalize (ENG-3). */
            int any_pub = 0;
            for (size_t i = 0; i < mem->rs->nwindows; i++)
                any_pub |= mem->rs->windows[i].published;
            if (any_pub) member_finalize_failed = 1;
        }
    }

    /* ENG-5 seam: every member's finalize has run (T recorded, never
       stored on the deferred path) and the merged durability barrier has
       not. Tests park here to observe the pre-barrier state. */
    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_BEFORE_BARRIER);

    /* 4. One chain K/index/A/T/clear flush over aggregate temporary
          touch/location sets; each window keeps its own marker path and
          hook state throughout. */
    if (bulk_commit_chain_flush_commit(chain) != 0) rc = -1;
    if (tls_kf_pwrite_fail_seq != pwfail_seq0) {
        /* A kf pwrite failed somewhere in this chain (publish, K, or an
           abandoned-reservation tombstone): the idempotent re-runs book
           nothing, so recount the shard header now. No window of this
           shard is mid-flight (the writer gate is held, every member has
           finished or stopped). */
        SlotcaskKfHandle rkh;
        if (kf_shard_acquire(&rkh, chain->db, chain->kf_shard_id, 1) == 0) {
            kf_recount_if_pwrite_failed(&rkh, pwfail_seq0);
            kfcache_release(&rkh);
        } else {
            LOG_WARN(LOG_SUB_SLOTCASK,
                     "kf header recount after a failed pwrite skipped: "
                     "cannot reacquire shard %d", chain->kf_shard_id);
        }
    }

    /* 5. Fold each member's outcome independently and release every
          member before the writer gate is unlocked (the pipeline
          signals waiters only after this returns). */
    for (size_t m = 0; m < chain->nmembers; m++)
        bulk_commit_chain_fold_member(&chain->members[m]);
    return rc;
}

static void bulk_commit_chain_destroy(BulkCommitChain *chain) {
    if (!chain) return;
    memset(chain, 0, sizeof(*chain));
}

enum { BGW_WAITING = 0, BGW_ADMITTED = 1 };

struct BulkGateWaiter {
    SlotcaskBulkRequest    *req;
    SlotcaskBulkShardInput *in;
    pthread_mutex_t         mu;
    pthread_cond_t          cv;
    int                     state;     /* WAITING or ADMITTED */
    int                     in_queue;
    int                     done;
};

static int bulk_gate_waiter_push(SlotcaskDb *db, int shard,
                                 BulkGateWaiter *w) {
    BulkGateWaiterQ *q = &db->writer_gate_waiters[shard];
    pthread_mutex_lock(&q->mu);
    if (q->n >= BULK_MERGE_MAX_JOINERS + 1) {
        w->in_queue = 0;
        pthread_mutex_unlock(&q->mu);
        return 0;
    }
    q->slot[q->n++] = w;
    w->in_queue = 1;
    pthread_mutex_unlock(&q->mu);
    return 1;
}

static void bulk_gate_waiter_unpush(SlotcaskDb *db, int shard,
                                    BulkGateWaiter *w) {
    BulkGateWaiterQ *q = &db->writer_gate_waiters[shard];
    pthread_mutex_lock(&q->mu);
    if (w->in_queue) {
        for (size_t i = 0; i < q->n; i++) {
            if (q->slot[i] != w) continue;
            memmove(&q->slot[i], &q->slot[i + 1],
                    (q->n - i - 1) * sizeof(q->slot[0]));
            q->n--;
            break;
        }
        w->in_queue = 0;
    }
    pthread_mutex_unlock(&q->mu);
}

/* B3b rev 3: chain admissibility. Only plain full-payload unindexed
   upsert inputs may share a chain. Anything whose outcome or payload
   depends on OLD — bulk-update value_compute (which folds criteria and
   CAS `if` re-verification), if_not_exists / require_existing
   conditions, indexed pre_commit diffs — and all delete-kind inputs
   plan against pre-commit state, which a merged chain does not give
   them (every member publishes before any member finalizes; a merged
   pair would both evaluate conditions against the pre-A OLD — the
   lost update CI's coverage run caught). Excluded waiters stay queued
   and serialize on the gate exactly as pre-B3b.

   Chain assembly additionally rejects any waiter whose key hash overlaps
   an earlier member. Those requests serialize so each upsert evaluates
   against committed OLD state. Disjoint members inherit a union of all
   earlier slot reservations before publication, making their marker/index kf
   slots immutable through commit and replay. */
static int bulk_input_chain_admissible(const SlotcaskBulkShardInput *in) {
    if (in->kind != SLOTCASK_BULK_INPUT_UPSERT) return 0;
    const SlotcaskBulkOpts *o = &in->opts.upsert;
    return !o->if_not_exists && !o->require_existing &&
           o->value_compute == NULL && o->pre_commit == NULL;
}

typedef struct {
    uint8_t hash[16];
    int used;
} BulkChainSeenKey;

static size_t bulk_chain_seen_probe(const BulkChainSeenKey *set, size_t cap,
                                    const uint8_t hash[16]) {
    uint64_t h;
    memcpy(&h, hash, sizeof(h));
    size_t i = (size_t)h & (cap - 1);
    while (set[i].used && memcmp(set[i].hash, hash, 16) != 0)
        i = (i + 1) & (cap - 1);
    return i;
}

static int bulk_chain_keys_conflict(const BulkChainSeenKey *set, size_t cap,
                                    const SlotcaskBulkShardInput *in) {
    for (size_t i = 0; i < in->nrecs; i++) {
        uint8_t hash[16];
        bulk_rec_hash(&in->recs[i], hash);
        size_t j = bulk_chain_seen_probe(set, cap, hash);
        if (set[j].used) return 1;
    }
    return 0;
}

static void bulk_chain_keys_add(BulkChainSeenKey *set, size_t cap,
                                const SlotcaskBulkShardInput *in) {
    for (size_t i = 0; i < in->nrecs; i++) {
        uint8_t hash[16];
        bulk_rec_hash(&in->recs[i], hash);
        size_t j = bulk_chain_seen_probe(set, cap, hash);
        if (!set[j].used) {
            memcpy(set[j].hash, hash, 16);
            set[j].used = 1;
        }
    }
}

/* Admit up to `cap` queued waiters whose input targets `shard` with
   input kind `in_kind` (SLOTCASK_BULK_INPUT_*) and is
   chain-admissible (bulk_input_chain_admissible). FIFO order
   preserved; retained nodes compacted by forward copying. Runs under
   the caller's writer-gate hold; the queue mutex is taken inside it,
   never the reverse. `in_kind` is intentionally the
   SlotcaskBulkShardInput enum, NOT BulkMutationKind — the two enums'
   values differ. */
static size_t bulk_gate_waiter_take_matching(
        SlotcaskDb *db, int shard, int in_kind,
        const SlotcaskBulkShardInput *owner,
        size_t max_chain_records,
        BulkGateWaiter **out, size_t cap) {
    if (!bulk_input_chain_admissible(owner)) return 0;
    BulkGateWaiterQ *q = &db->writer_gate_waiters[shard];
    size_t taken = 0, kept = 0;
    pthread_mutex_lock(&q->mu);

    size_t total = owner->nrecs;
    for (size_t i = 0; i < q->n; i++) {
        BulkGateWaiter *w = q->slot[i];
        if (w->in && w->in->kf_shard_id == shard &&
            (int)w->in->kind == in_kind &&
            bulk_input_chain_admissible(w->in)) {
            if (w->in->nrecs > SIZE_MAX - total) {
                total = SIZE_MAX;
                break;
            }
            total += w->in->nrecs;
        }
    }
    size_t set_cap = total <= SIZE_MAX / 2 ? req_res_pow2(total * 2)
                                           : SIZE_MAX;
    BulkChainSeenKey *seen = set_cap != SIZE_MAX
                           ? calloc(set_cap, sizeof(*seen)) : NULL;
    if (!seen) {
        pthread_mutex_unlock(&q->mu);
        return 0; /* allocation pressure degrades safely to serialization */
    }
    bulk_chain_keys_add(seen, set_cap, owner);
    size_t admitted_records = owner->nrecs;
    for (size_t i = 0; i < q->n; i++) {
        BulkGateWaiter *w = q->slot[i];
        if (taken < cap && w->in && w->in->kf_shard_id == shard &&
            (int)w->in->kind == in_kind &&
            bulk_input_chain_admissible(w->in) &&
            admitted_records <= max_chain_records &&
            w->in->nrecs <= max_chain_records - admitted_records &&
            !bulk_chain_keys_conflict(seen, set_cap, w->in)) {
            pthread_mutex_lock(&w->mu);
            w->state = BGW_ADMITTED;
            w->in_queue = 0;
            pthread_mutex_unlock(&w->mu);
            out[taken++] = w;
            bulk_chain_keys_add(seen, set_cap, w->in);
            admitted_records += w->in->nrecs;
        } else {
            q->slot[kept++] = w;
        }
    }
    q->n = kept;
    free(seen);
    pthread_mutex_unlock(&q->mu);
    return taken;
}

/* Order input pointers by kf_shard_id so the task set matches
   req->touched's ascending order. */
static int bulk_input_shard_cmp(const void *ap, const void *bp) {
    const SlotcaskBulkShardInput *a = *(SlotcaskBulkShardInput *const *)ap;
    const SlotcaskBulkShardInput *b = *(SlotcaskBulkShardInput *const *)bp;
    return (a->kf_shard_id > b->kf_shard_id) -
           (a->kf_shard_id < b->kf_shard_id);
}

/* One shard's full commit pipeline, run by the request's caller thread
   while holding exactly this shard's writer gate (G1, G3):
   gate → replay+stage → P → publish (M) → [shard-published seam] →
   finalize (A/I/K/T) → commit barriers (I/K/A/T, clear + dir fsync,
   reclaim, commit_done) → per-shard outcome fold → terminal release →
   gate release. Every step runs even after an earlier step failed; the
   per-shard predicates in the phase helpers make ineligible steps
   no-ops (the same rule the wave coordinator applied via its phase
   joins). */
static void slotcask_bulk_shard_pipeline(SlotcaskBulkRequest *req,
                                         SlotcaskBulkShardInput *in) {
    SlotcaskDb *db = req->db;
    int s = in->kf_shard_id;
    ReqShard *rs = &req->shards[s];

    /* B3b: register as a chain candidate BEFORE taking the gate, so the
       current holder can admit this request at its take seam. push
       precedes writer_gate_lock, so a waiter parked at the GATE_WAIT
       test pause is already queued — the tests' barrier. */
    BulkGateWaiter w;
    memset(&w, 0, sizeof(w));
    w.req = req;
    w.in = in;
    w.state = BGW_WAITING;
    pthread_mutex_init(&w.mu, NULL);
    pthread_cond_init(&w.cv, NULL);
    int queued = bulk_gate_waiter_push(db, s, &w);

    writer_gate_lock(db, s);

    if (queued) {
        pthread_mutex_lock(&w.mu);
        int admitted = w.state == BGW_ADMITTED;
        int done = w.done;
        while (admitted && !done) {
            /* Unreachable while the committer signals before its gate
               unlock, but the persistent done flag makes the wakeup
               lossless if scheduling ever interleaves differently. */
            pthread_cond_wait(&w.cv, &w.mu);
            done = w.done;
        }
        pthread_mutex_unlock(&w.mu);
        if (admitted) {
            /* The committer staged, committed, folded, and released this
               shard under its own gate hold; only the gate is left to
               us. Never stage again, run another chain, or touch this
               request's state. */
            writer_gate_unlock(db, s);
            pthread_mutex_destroy(&w.mu);
            pthread_cond_destroy(&w.cv);
            return;
        }
        /* We hold the gate and no holder was at the take seam while we
           waited for it (only a gate holder admits), so the node is
           stale; retire it and run the normal path. */
        bulk_gate_waiter_unpush(db, s, &w);
        pthread_mutex_destroy(&w.mu);
        pthread_cond_destroy(&w.cv);
    }

    /* Stage (gate replay + folded pre-grow + staging). A stage failure
       has already marked every record -1 inside
       slotcask_bulk_stage_shard. */
    uint64_t t0st = now_us();
    if (slotcask_bulk_stage_shard(req, s, in->recs, in->nrecs,
            in->kind == SLOTCASK_BULK_INPUT_UPSERT ? &in->opts.upsert : NULL,
            in->kind == SLOTCASK_BULK_INPUT_DELETE ? &in->opts.delete_
                                                   : NULL, 0) != 0) {
        rs->step_failed = 1;
        if (!rs->step_errno) rs->step_errno = errno ? errno : EIO;
    }
    commit_phase_us_record(&g_bulk_stage_us_total, t0st);

    /* B3b take seam: park surface for the merge tests, then admit queued
       same-kind requests, stage each once under this gate, and run ONE
       owner-preserving chain over all members. The complete member set
       is installed before any joiner is staged; admission already
       happened under the queue mutex with the capacity check, so
       chain_add cannot fail. */
    BulkCommitChain chain;
    bulk_commit_chain_init(&chain, db, s);
    SHARD_TEST_PHASE_PAUSE(SHARD_TEST_PHASE_PRE_MERGE);
    BulkGateWaiter *joiners[BULK_MERGE_MAX_JOINERS];
    size_t max_chain_records = in->nrecs;
    if (!rs->stage_failed) {
        SlotcaskKfHandle cap_kh;
        if (kf_shard_acquire(&cap_kh, db, s, 0) == 0) {
            uint64_t total = cap_kh.hdr ? cap_kh.hdr->total : 0;
            max_chain_records = total < cap_kh.capacity
                              ? cap_kh.capacity - (size_t)total : 0;
            kfcache_release(&cap_kh);
        }
    }
    size_t njoiners = bulk_gate_waiter_take_matching(db, s, (int)in->kind, in,
                                                     max_chain_records,
                                                     joiners,
                                                     BULK_MERGE_MAX_JOINERS);
    bulk_commit_chain_add(&chain, req, in, rs, NULL);
    for (size_t j = 0; j < njoiners; j++) {
        BulkGateWaiter *jd = joiners[j];
        bulk_commit_chain_add(&chain, jd->req, jd->in,
                              &jd->req->shards[s], jd);
    }
    uint64_t chain_pending = (uint64_t)in->nrecs;
    for (size_t j = 0; j < njoiners; j++) {
        BulkGateWaiter *jd = joiners[j];
        uint64_t t0js = now_us();
        int jrc = slotcask_bulk_stage_shard(jd->req, s, jd->in->recs,
                jd->in->nrecs,
                jd->in->kind == SLOTCASK_BULK_INPUT_UPSERT
                    ? &jd->in->opts.upsert : NULL,
                jd->in->kind == SLOTCASK_BULK_INPUT_DELETE
                    ? &jd->in->opts.delete_ : NULL,
                chain_pending);
        chain_pending += (uint64_t)jd->in->nrecs;
        if (jrc != 0) {
            ReqShard *jrs = &jd->req->shards[s];
            jrs->step_failed = 1;
            if (!jrs->step_errno) jrs->step_errno = errno ? errno : EIO;
        }
        commit_phase_us_record(&g_bulk_stage_us_total, t0js);
    }
    (void)bulk_commit_chain_run(&chain);
    bulk_commit_chain_destroy(&chain);

    /* Signal each admitted waiter only after every member's fold and
       release: gate held → waiter mu → done=1 → broadcast → unlock the
       waiter mutex, and only then the writer gate. The waiter checks
       state and done under mu; the persistent done flag prevents a lost
       wakeup. The committer never destroys another thread's waiter
       mutex or condition variable. */
    for (size_t j = 0; j < njoiners; j++) {
        BulkGateWaiter *jd = joiners[j];
        pthread_mutex_lock(&jd->mu);
        jd->done = 1;
        pthread_cond_broadcast(&jd->cv);
        pthread_mutex_unlock(&jd->mu);
    }
    writer_gate_unlock(db, s);
}

typedef struct {
    SlotcaskBulkRequest    *req;
    SlotcaskBulkShardInput *in;
} BulkPipelineTask;

static size_t bulk_need_pow2(size_t need, size_t start) {
    size_t cap = start;
    while (cap < need) {
        if (cap > SIZE_MAX / 2) return SIZE_MAX;
        cap *= 2;
    }
    return cap;
}
static size_t bulk_need_add(size_t a, size_t b) {
    return a > SIZE_MAX - b ? SIZE_MAX : a + b;
}
static size_t bulk_need_mul(size_t a, size_t b) {
    if (a && b > SIZE_MAX / a) return SIZE_MAX;
    return a * b;
}
size_t slotcask_bulk_request_bytes(int num_shards, size_t ninputs) {
    size_t total = sizeof(SlotcaskBulkRequest);
    total = bulk_need_add(total, bulk_need_mul((size_t)(num_shards > 0 ? num_shards : 0),
                                               sizeof(ReqShard)));
    total = bulk_need_add(total, bulk_need_mul(ninputs, sizeof(int)));      /* req->touched */
    total = bulk_need_add(total, bulk_need_mul(ninputs, sizeof(void *)));   /* touched/order */
    total = bulk_need_add(total, bulk_need_mul(ninputs, sizeof(BulkPipelineTask)));
    return total;
}
size_t slotcask_bulk_commit_bytes(const SlotcaskDb *db, size_t nrecs) {
    if (!db || nrecs == 0) return 0;
    size_t win = db->bulk_commit_window > 0 ? (size_t)db->bulk_commit_window : 4096;
    size_t nwin = (nrecs + win - 1) / win;
    size_t capw = bulk_need_pow2(nwin, 4);
    size_t span = nrecs < win ? nrecs : win;
    size_t capvec = bulk_need_pow2(span, 16);
    size_t pcap = bulk_need_pow2(nrecs, 16);
    size_t total = 0;
    /* per-record state and reservation map */
    total = bulk_need_add(total, bulk_need_mul(nrecs, sizeof(SlotcaskBulkState)));
    size_t res_cap = bulk_need_pow2(nrecs * 2, 1);
    if (res_cap < nrecs && nrecs > SIZE_MAX / 2) res_cap = SIZE_MAX;
    total = bulk_need_add(total, bulk_need_mul(res_cap, sizeof(ReqSlotRes)));
    /* per-shard payload location vector */
    total = bulk_need_add(total, bulk_need_mul(pcap, sizeof(SegLoc)));
    /* persistent window records and per-window plan arrays */
    total = bulk_need_add(total, bulk_need_mul(capw, sizeof(ReqWindow)));
    total = bulk_need_add(total, bulk_need_mul(nrecs, sizeof(BulkPlanEntry)));
    total = bulk_need_add(total, bulk_need_mul(nrecs, sizeof(size_t)));
    total = bulk_need_add(total, bulk_need_mul(nrecs, sizeof(KfPlanRef)));
    /* one window's temporary planning arrays */
    total = bulk_need_add(total, bulk_need_mul(span, sizeof(KfPlanRef)));
    total = bulk_need_add(total, bulk_need_mul(span, sizeof(int) * 2 + sizeof(size_t)));
    /* per-window loc/slot vectors (append growth) */
    total = bulk_need_add(total, bulk_need_mul(nwin, bulk_need_mul(capvec,
                               sizeof(SegLoc) * 2 + sizeof(size_t))));
    total = bulk_need_add(total, 4096);
    return total;
}

static void *bulk_pipeline_task(void *raw) {
    BulkPipelineTask *t = raw;
    slotcask_bulk_shard_pipeline(t->req, t->in);
    return NULL;
}

int slotcask_bulk_request_execute(SlotcaskDb *db,
                                  SlotcaskBulkShardInput *inputs,
                                  size_t ninputs) {
    if (!db || !inputs || ninputs == 0 || ninputs > (size_t)INT_MAX) {
        errno = EINVAL;
        return -1;
    }
    int *touched = malloc(ninputs * sizeof(*touched));
    if (!touched) return -1;
    BULK_ENG_ADD(ninputs * sizeof(*touched));
    for (size_t i = 0; i < ninputs; i++) {
        if (inputs[i].kf_shard_id < 0 ||
            inputs[i].kf_shard_id >= db->num_shards ||
            !inputs[i].recs || inputs[i].nrecs == 0 ||
            (inputs[i].kind != SLOTCASK_BULK_INPUT_UPSERT &&
             inputs[i].kind != SLOTCASK_BULK_INPUT_DELETE)) {
            BULK_ENG_SUB(ninputs * sizeof(*touched));
            free(touched);
            errno = EINVAL;
            return -1;
        }
        if (inputs[i].kind == SLOTCASK_BULK_INPUT_UPSERT) {
            for (size_t j = 0; j < inputs[i].nrecs; j++) {
                if (!srec_flags_valid(inputs[i].recs[j].hdr2)) {
                    BULK_ENG_SUB(ninputs * sizeof(*touched));
                    free(touched);
                    errno = EINVAL;
                    return -1;
                }
            }
        }
        inputs[i].rc = 0;
        inputs[i].error_no = 0;
        inputs[i].cap_reached = 0;
        int *degraded = inputs[i].kind == SLOTCASK_BULK_INPUT_UPSERT
                      ? inputs[i].opts.upsert.out_durability_degraded
                      : inputs[i].opts.delete_.out_durability_degraded;
        if (degraded) *degraded = 0;
        touched[i] = inputs[i].kf_shard_id;
        for (size_t j = 0; j < i; j++) {
            if (inputs[j].kf_shard_id == inputs[i].kf_shard_id) {
                BULK_ENG_SUB(ninputs * sizeof(*touched));
                free(touched);
                errno = EINVAL;
                return -1;
            }
        }
    }
    SlotcaskBulkRequest *req =
        slotcask_bulk_request_begin(db, touched, ninputs);
    BULK_ENG_SUB(ninputs * sizeof(*touched));
    free(touched);
    if (!req) return -1;

    /* Pipelined execution (B2): each touched shard's pipeline runs as
       one IO-pool task, so a request keeps the waves' cross-shard
       parallelism while per-shard gates admit concurrent requests
       shard-by-shard. Deadlock-free (G1'): a task holds exactly its own
       writer gate start-to-finish and never waits on another gate while
       holding it; cross-request, a task waiting for a gate holds
       nothing. Pool capacity: gates are held only by running tasks, so
       with workers ≥ distinct shards a holder always has a worker; a
       queued task holds no gate and cannot deadlock the holder. A
       request issued from inside a pool task runs its pipelines inline
       (parallel_for_io's nesting rule) — scenario 7a unchanged. */
    SlotcaskBulkShardInput **order = malloc(ninputs * sizeof(*order));
    if (!order) {
        slotcask_bulk_request_end(req);
        errno = ENOMEM;
        return -1;
    }
    BULK_ENG_ADD(ninputs * sizeof(*order));
    for (size_t i = 0; i < ninputs; i++) order[i] = &inputs[i];
    qsort(order, ninputs, sizeof(*order), bulk_input_shard_cmp);

    /* execute() validated the inputs unique, so order[] matches
       req->touched[k] exactly. */
    BulkPipelineTask *tasks = malloc(ninputs * sizeof(*tasks));
    if (!tasks) {
        BULK_ENG_SUB(ninputs * sizeof(*order));
        free(order);
        slotcask_bulk_request_end(req);
        errno = ENOMEM;
        return -1;
    }
    BULK_ENG_ADD(ninputs * sizeof(*tasks));
    for (size_t i = 0; i < ninputs; i++) {
        tasks[i].req = req;
        tasks[i].in = order[i];
    }
    parallel_for_io(bulk_pipeline_task, tasks, (int)ninputs,
                    sizeof(*tasks));
    BULK_ENG_SUB(ninputs * sizeof(*tasks));
    BULK_ENG_SUB(ninputs * sizeof(*order));
    free(tasks);
    free(order);

    /* B3b: per-shard outcomes live in inputs[]; the request object no
       longer aggregates across tasks. */
    int pending = 0, failed = 0, first_errno = 0;
    for (size_t i = 0; i < ninputs; i++) {
        if (inputs[i].rc == -2) pending = 1;
        else if (inputs[i].rc == -1) {
            failed = 1;
            if (!first_errno && inputs[i].error_no)
                first_errno = inputs[i].error_no;
        }
    }
    slotcask_bulk_request_end(req);
    if (pending) { errno = EINPROGRESS; return -1; }
    if (failed) { errno = first_errno ? first_errno : EIO; return -1; }
    return 0;
}

static int int_cmp(const void *ap, const void *bp) {
    int a = *(const int *)ap, b = *(const int *)bp;
    return (a > b) - (a < b);
}

/* All non-request mutation modes take the writer gates here, centrally —
   single upsert/insert/delete adapters and the legacy per-shard bulk
   entry points all route through this transaction (the deferred
   coordinator never calls it, so it cannot self-deadlock). Ascending
   acquire, reverse release; ordinary writers hold exactly one gate. */
static int slotcask_bulk_mutation_transaction(BulkMutationTxn *txn) {
    int *ids = NULL;
    size_t nids = 0;
    int rc = -1;
    if (!txn || !txn->db || !txn->shards || txn->nshards == 0) {
        errno = EINVAL;
        return -1;
    }
    /* Validate every generation before any shard can stage payloads. */
    for (size_t i = 0; i < txn->nshards; i++) {
        const BulkMutationShard *shard = &txn->shards[i];
        if (shard->kind != BULK_MUTATION_UPSERT) continue;
        if (!shard->recs) { errno = EINVAL; return -1; }
        for (size_t j = 0; j < shard->nrecs; j++) {
            if (!srec_flags_valid(shard->recs[j].hdr2)) {
                errno = EINVAL;
                return -1;
            }
        }
    }
    ids = malloc(txn->nshards * sizeof(*ids));
    if (!ids) return -1;
    for (size_t i = 0; i < txn->nshards; i++)
        ids[nids++] = txn->shards[i].kf_shard_id;
    qsort(ids, nids, sizeof(*ids), int_cmp);
    size_t w = 0;
    for (size_t i = 0; i < nids; i++)
        if (w == 0 || ids[w - 1] != ids[i]) ids[w++] = ids[i];
    nids = w;
    for (size_t i = 0; i < nids; i++) writer_gate_lock(txn->db, ids[i]);

    if (bulk_stage_payload_wave(txn) != 0) goto out;
    if (bulk_commit_kf_windows_wave(txn) != 0) goto out;
    rc = bulk_finish_status(txn);
out:
    bulk_mutation_txn_free_state(txn);
    for (size_t i = nids; i > 0; i--)
        writer_gate_unlock(txn->db, ids[i - 1]);
    free(ids);
    return rc;
}

/* ============================================================ Task 4:
 * SlotcaskUpsertOpts -> SlotcaskBulkOpts adapter.
 *
 * slotcask_upsert_with_hooks is the primary indexed single-record write
 * path; the plan (Task 4) names it as a thin adapter over the bulk window
 * coordinator. Its opts (SlotcaskUpsertOpts) predate the bulk hook contract
 * and use a richer single-record hook shape (check / new_from_old /
 * pre_commit / prepare_commit / apply_commit / abort_commit) than
 * SlotcaskBulkOpts's array-shaped hooks. This section translates one onto
 * the other for a one-record, one-shard, window_cap=1 transaction — every
 * adapter closure below operates on exactly one active record. External
 * signature, external return-value contract (0/-1/-2), and
 * SlotcaskUpsertResult's fields are preserved; only the internal wiring
 * changes. */

typedef struct {
    const SlotcaskUpsertOpts *uo;
    SlotcaskDb *db;
    uint8_t *callback_buf;      /* new_from_old scratch; freed after the txn */
    /* Set when new_from_old rejects the record (e.g. varchar-overflow,
       malformed-escape) rather than check_fn rejecting on a CAS mismatch.
       Both paths return -1 from value_compute and collapse to
       rec.status == -2 in the generic bulk framework, but callers must
       still tell a hard validation failure (has a message in
       uo->new_from_old_ctx's err_buf) apart from a soft condition_not_met
       — see slotcask_upsert_with_hooks/slotcask_insert_with_hooks. */
    int hard_error;
    /* Only owning-constructor failures pin errno across transaction cleanup. */
    int owned_errno;
} UpsertAdapterCtx;

/* Folds check_fn + new_from_old into the bulk value_compute slot. Fires once
   per record (found or not), before segment reservation — same ordering
   upsert_slow_path gave check_fn/new_from_old. */
static int upsert_adapter_value_compute(const SlotcaskOldRecord *old,
                                        SlotcaskBulkRec *rec) {
    UpsertAdapterCtx *actx = (UpsertAdapterCtx *)rec->user_ctx;
    const SlotcaskUpsertOpts *uo = actx->uo;

    if (uo->check && uo->check(old, uo->check_ctx) == 0) return -1;
    if (!uo->new_from_old && !uo->new_from_old_alloc) return 0;
    if (!old && !(uo->new_from_old_alloc && uo->new_from_old_alloc_on_insert))
        return -1;

    if (uo->new_from_old_alloc) {
        uint8_t *buf = NULL;
        size_t out_vlen = 0;
        errno = 0;
        int rc = uo->new_from_old_alloc(old, &buf, &out_vlen,
                                         uo->new_from_old_alloc_ctx);
        int cause = 0;
        if (rc != 0) cause = errno ? errno : EINVAL;
        else if (!buf) cause = EINVAL;
        else if (out_vlen > UINT32_MAX ||
                 out_vlen > SIZE_MAX - 24 - rec->klen - 7) cause = EFBIG;
        else {
            size_t physical = slotcask_record_size_varlen(rec->klen, out_vlen);
            if (actx->db->slot_size < 0 ||
                physical > (size_t)actx->db->slot_size ||
                physical > slotcask_seg_max_bytes()) cause = EFBIG;
        }
        if (cause) {
            free(buf);
            actx->hard_error = 1;
            actx->owned_errno = cause;
            errno = cause;
            return -1;
        }
        actx->callback_buf = buf;
        rec->value = buf;
        rec->vlen = out_vlen;
        return 0;
    }

    size_t out_capacity = (size_t)actx->db->slot_size - 24 - rec->klen;
    uint8_t *buf = malloc(out_capacity ? out_capacity : 1);
    if (!buf) return -1;
    size_t out_vlen = 0;
    if (uo->new_from_old(old, buf, out_capacity, &out_vlen,
                         uo->new_from_old_ctx) != 0 ||
        out_vlen > out_capacity) {
        free(buf);
        actx->hard_error = 1;
        return -1;
    }
    SlotcaskTrimFn trim_fn = atomic_load_explicit(&actx->db->trim_fn,
                                                  memory_order_acquire);
    if (trim_fn) out_vlen = trim_fn(buf, out_vlen, actx->db->trim_ctx);
    if ((size_t)24 + rec->klen + out_vlen > (size_t)actx->db->slot_size) {
        free(buf);
        actx->hard_error = 1;
        return -1;
    }
    actx->callback_buf = buf;
    rec->value = buf;
    rec->vlen = out_vlen;
    return 0;
}

static int upsert_adapter_pre_commit(const SlotcaskOldRecord *old,
                                     SlotcaskBulkRec *rec, int is_update) {
    UpsertAdapterCtx *actx = (UpsertAdapterCtx *)rec->user_ctx;
    const SlotcaskUpsertOpts *uo = actx->uo;
    if (!uo->pre_commit) return 0;
    return uo->pre_commit(old, rec->value, rec->vlen, is_update,
                          uo->pre_commit_ctx) != 0 ? -1 : 0;
}

/* prepare_commit/apply_commit fire for both fresh-insert and update-resolved
   records — it is up to the wired hook implementation to branch on
   rec->was_update (mirrored into the ctx by pre_commit) if its durable work
   differs between the two. Gating on was_update here would silently skip
   the post-marker apply half for any caller that DOES implement the update
   branch (e.g. cmd_update_v2's v2_update_apply_commit), leaving its durable
   index writes with no home but the pre-marker pre_commit hook. */
static int upsert_adapter_prepare_window(SlotcaskBulkRec *recs,
                                         const size_t *active, size_t nactive,
                                         void *ctx, void **out_window_state) {
    *out_window_state = NULL;   /* single record: scratch stays in actx */
    if (nactive == 0) return 0;
    SlotcaskBulkRec *rec = &recs[active[0]];
    UpsertAdapterCtx *actx = (UpsertAdapterCtx *)ctx;
    const SlotcaskUpsertOpts *uo = actx->uo;
    if (!uo->prepare_commit) return 0;
    if (uo->prepare_commit(rec->value, rec->vlen, rec->kf_slot,
                           uo->pre_commit_ctx) != 0) {
        /* Self-clean contract (slotcask.h): a failed prepare_window must
           release its staging before returning non-zero. Inner two-phase
           hooks express that release as abort_commit, and the primitive
           frees are idempotent (free+zero), so running it here is safe
           even when prepare_commit already cleaned itself up. The
           coordinator fires no route for this window — hooks_staged is
           only set after a successful prepare. */
        if (uo->abort_commit) uo->abort_commit(uo->pre_commit_ctx);
        return -1;
    }
    return 0;
}

static int upsert_adapter_apply_window(SlotcaskBulkRec *recs,
                                       const size_t *active, size_t nactive,
                                       void *ctx, void *window_state) {
    (void)window_state;
    if (nactive == 0) return 0;
    SlotcaskBulkRec *rec = &recs[active[0]];
    UpsertAdapterCtx *actx = (UpsertAdapterCtx *)ctx;
    const SlotcaskUpsertOpts *uo = actx->uo;
    if (!uo->apply_commit) return 0;
    return uo->apply_commit(rec->value, rec->vlen, rec->kf_slot,
                            uo->pre_commit_ctx) != 0 ? -1 : 0;
}

static void upsert_adapter_abort_window(void *ctx, void *window_state) {
    (void)window_state;
    UpsertAdapterCtx *actx = (UpsertAdapterCtx *)ctx;
    const SlotcaskUpsertOpts *uo = actx->uo;
    if (uo->prepare_commit && uo->abort_commit) uo->abort_commit(uo->pre_commit_ctx);
}

int slotcask_upsert_with_hooks(SlotcaskDb *db, int stream_id_hint,
                                const void *key, size_t klen,
                                const void *value, size_t vlen,
                                const SlotcaskUpsertOpts *opts,
                                SlotcaskUpsertResult *result) {
    if (result) {
        result->was_update = 0;
        result->condition_not_met = 0;
        result->current_value = NULL;
        result->current_vlen = 0;
        result->current_hdr2 = 0;
        result->current_hdr2 = 0;
    }
    if (opts && opts->new_from_old_alloc) {
        value = NULL;
        vlen = 0;
    }
    if (klen > UINT16_MAX || vlen > UINT32_MAX) return -1;

    /* Trim value to field boundary for compact varlen storage. */
    SlotcaskTrimFn trim_fn = atomic_load_explicit(&db->trim_fn, memory_order_acquire);
    if (trim_fn && !(opts && opts->new_from_old_alloc))
        vlen = trim_fn(value, vlen, db->trim_ctx);
    if ((size_t)24 + klen + vlen > (size_t)db->slot_size) return -1;

    SlotcaskUpsertOpts blank = {0};
    if (!opts) opts = &blank;
    if (opts->out_durability_degraded)
        *opts->out_durability_degraded = 0;
    if (opts->out_published)
        *opts->out_published = 0;
    if ((opts->new_from_old && opts->new_from_old_alloc) ||
        (opts->new_from_old_alloc_on_insert && !opts->new_from_old_alloc)) {
        errno = EINVAL;
        return -1;
    }

    /* Fail loud on a missed two-phase migration: an indexed object with a
       legacy pre_commit alongside only one half of the prepare/apply pair
       (or with prepare/apply set but the other missing) would silently run
       with an incomplete hook set. This applies to require_existing=1
       (update-only) callers too — an update-resolved record's durable
       index write is just as pre-marker if it lives in a bare pre_commit
       instead of being staged there and applied post-marker by
       prepare/apply. */
    if (opts->has_indexed_fields &&
        ((!!opts->prepare_commit != !!opts->apply_commit) ||
         (opts->pre_commit && (!opts->prepare_commit || !opts->apply_commit)))) {
        errno = EINVAL;
        return -1;
    }

    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    /* kf_shard is a pure hash-routing constant — known before the
       transaction starts, unlike kf_slot which segment reservation only
       resolves mid-transaction. Publish it now so any caller hook that
       reads it via a ctx struct (e.g. pre_commit, which fires before slot
       resolution) sees the real value instead of a stale/zero default. */
    if (opts->out_kf_shard) *opts->out_kf_shard = sid_kf;

    UpsertAdapterCtx actx = { .uo = opts, .db = db, .callback_buf = NULL };
    SlotcaskBulkOpts bopts = {0};
    bopts.if_not_exists = opts->if_not_exists;
    bopts.require_existing = opts->require_existing;
    bopts.pre_commit = upsert_adapter_pre_commit;
    /* Single-record call: always fetch OLD when the key is found, so
       check/pre_commit/new_from_old (any of which may dereference it) always
       see it — the batch-amortised skip this flag otherwise enables doesn't
       apply to a window_cap=1 transaction. */
    bopts.pre_commit_needs_old = 1;
    bopts.value_compute = (opts->check || opts->new_from_old || opts->new_from_old_alloc)
                          ? upsert_adapter_value_compute : NULL;
    bopts.value_rewrites_payload = opts->new_from_old != NULL ||
                                   opts->new_from_old_alloc != NULL;
    bopts.abort_window = upsert_adapter_abort_window;
    bopts.bulk_hook_ctx = &actx;
    bopts.has_indexed_fields = opts->has_indexed_fields;
    bopts.out_durability_degraded = opts->out_durability_degraded;
    bopts.out_published = opts->out_published;
    /* prepare_window/apply_window are only meaningful together (two-phase);
       the coordinator only runs the window-hook path when both are
       non-NULL. Applies to both fresh-insert and update-resolved records —
       see the doc comment on upsert_adapter_prepare_window/apply_window. */
    if (opts->prepare_commit && opts->apply_commit) {
        bopts.prepare_window = upsert_adapter_prepare_window;
        bopts.apply_window = upsert_adapter_apply_window;
    }

    SlotcaskBulkRec rec = {0};
    rec.key = key; rec.klen = klen; rec.value = value; rec.vlen = vlen;
    rec.hdr2 = opts->record_hdr2;
    rec.user_ctx = &actx;

    SlotcaskBulkState st = {0};
    BulkMutationShard shard = {0};
    shard.kf_shard_id = sid_kf;
    shard.recs = &rec; shard.st = &st; shard.nrecs = 1;
    shard.kind = BULK_MUTATION_UPSERT;
    shard.upsert_opts = &bopts;

    BulkMutationTxn txn = {0};
    txn.db = db; txn.shards = &shard; txn.nshards = 1; txn.window_cap = 1;
    txn.upsert_opts = &bopts;

    int rc = slotcask_bulk_mutation_transaction(&txn);
    free(actx.callback_buf);

    if (opts->out_kf_shard) *opts->out_kf_shard = rec.kf_shard;
    if (opts->out_kf_slot)  *opts->out_kf_slot  = rec.kf_slot;

    if (rc != 0 || shard.rc != 0) {
        /* Hard failure: kf_acquire, staging I/O, or a post-marker window
           that didn't converge synchronously (coordinator already set
           errno=EINPROGRESS for that case). */
        return -1;
    }
    if (rec.status == -2 && !actx.hard_error) {
        if (result) {
            result->was_update = rec.was_update;
            result->condition_not_met = 1;
            void *cv = NULL; size_t cvl = 0;
            uint8_t cv_hdr2 = 0;
            if (slotcask_get_ex(db, key, klen, &cv, &cvl, &cv_hdr2) == 0) {
                result->current_value = cv;
                result->current_vlen = cvl;
                result->current_hdr2 = cv_hdr2;
            }
        }
        return -2;
    }
    if (rec.status != 0) {
        /* ENG-13 D6: the growth-ceiling refusal rides the record, not
           errno, so no hook or cleanup between the engine call and here
           can clobber the carrier — set it immediately before returning. */
        if (rec.cap_reached)
            errno = KF_ECAP;
        else if (actx.owned_errno)
            errno = actx.owned_errno;
        else if (rec.stage_errno)
            errno = rec.stage_errno;
        return -1;
    }

    if (result) {
        result->was_update = rec.was_update;
        result->condition_not_met = 0;
    }
    return 0;
}

/* INSERT-only with hooks. See slotcask.h for semantics. Routes through the
   same bulk-mutation coordinator as slotcask_upsert_with_hooks, forcing
   if_not_exists so an existing key always rejects instead of overwriting. */
int slotcask_insert_with_hooks(SlotcaskDb *db, int stream_id_hint,
                                const void *key, size_t klen,
                                const void *value, size_t vlen,
                                const SlotcaskUpsertOpts *opts,
                                SlotcaskUpsertResult *result) {
    if (result) {
        result->was_update = 0;
        result->condition_not_met = 0;
        result->current_value = NULL;
        result->current_vlen = 0;
        result->current_hdr2 = 0;
        result->current_hdr2 = 0;
    }
    if (opts && opts->new_from_old_alloc) {
        value = NULL;
        vlen = 0;
    }
    if (klen > UINT16_MAX || vlen > UINT32_MAX) return -1;

    SlotcaskTrimFn trim_fn = atomic_load_explicit(&db->trim_fn, memory_order_acquire);
    if (trim_fn && !(opts && opts->new_from_old_alloc))
        vlen = trim_fn(value, vlen, db->trim_ctx);
    if ((size_t)24 + klen + vlen > (size_t)db->slot_size) return -1;

    SlotcaskUpsertOpts blank = {0};
    if (!opts) opts = &blank;
    if (opts->out_durability_degraded)
        *opts->out_durability_degraded = 0;
    if (opts->out_published)
        *opts->out_published = 0;
    if ((opts->new_from_old && opts->new_from_old_alloc) ||
        (opts->new_from_old_alloc_on_insert && !opts->new_from_old_alloc)) {
        errno = EINVAL;
        return -1;
    }

    /* require_existing is incompatible with INSERT-only semantics; the
       caller should route through slotcask_upsert_with_hooks for that. */
    if (opts->require_existing) return -1;

    if (opts->has_indexed_fields &&
        ((!!opts->prepare_commit != !!opts->apply_commit) ||
         (opts->pre_commit && (!opts->prepare_commit || !opts->apply_commit)))) {
        errno = EINVAL;
        return -1;
    }

    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    /* See slotcask_upsert_with_hooks's identical comment: kf_shard is known
       before the transaction starts, so publish it now for hooks (e.g.
       pre_commit) that fire before slot resolution. */
    if (opts->out_kf_shard) *opts->out_kf_shard = sid_kf;

    UpsertAdapterCtx actx = { .uo = opts, .db = db, .callback_buf = NULL };
    SlotcaskBulkOpts bopts = {0};
    /* Insert-only: always reject an existing key regardless of what the
       caller passed — the one contract difference from the upsert path. */
    bopts.if_not_exists = 1;
    bopts.pre_commit = upsert_adapter_pre_commit;
    bopts.pre_commit_needs_old = 1;
    bopts.value_compute = (opts->check || opts->new_from_old || opts->new_from_old_alloc)
                          ? upsert_adapter_value_compute : NULL;
    bopts.value_rewrites_payload = opts->new_from_old != NULL ||
                                   opts->new_from_old_alloc != NULL;
    bopts.abort_window = upsert_adapter_abort_window;
    bopts.bulk_hook_ctx = &actx;
    bopts.has_indexed_fields = opts->has_indexed_fields;
    bopts.out_durability_degraded = opts->out_durability_degraded;
    bopts.out_published = opts->out_published;
    if (opts->prepare_commit && opts->apply_commit) {
        bopts.prepare_window = upsert_adapter_prepare_window;
        bopts.apply_window = upsert_adapter_apply_window;
    }

    SlotcaskBulkRec rec = {0};
    rec.key = key; rec.klen = klen; rec.value = value; rec.vlen = vlen;
    rec.hdr2 = opts->record_hdr2;
    rec.user_ctx = &actx;

    SlotcaskBulkState st = {0};
    BulkMutationShard shard = {0};
    shard.kf_shard_id = sid_kf;
    shard.recs = &rec; shard.st = &st; shard.nrecs = 1;
    shard.kind = BULK_MUTATION_UPSERT;
    shard.upsert_opts = &bopts;

    BulkMutationTxn txn = {0};
    txn.db = db; txn.shards = &shard; txn.nshards = 1; txn.window_cap = 1;
    txn.upsert_opts = &bopts;

    int rc = slotcask_bulk_mutation_transaction(&txn);
    free(actx.callback_buf);

    if (opts->out_kf_shard) *opts->out_kf_shard = rec.kf_shard;
    if (opts->out_kf_slot)  *opts->out_kf_slot  = rec.kf_slot;

    if (rc != 0 || shard.rc != 0) {
        /* Hard failure: kf_acquire, staging I/O, or a post-marker window
           that didn't converge synchronously (coordinator already set
           errno=EINPROGRESS for that case). */
        return -1;
    }
    if (rec.status == -2 && !actx.hard_error) {
        if (result) {
            result->was_update = rec.was_update;
            result->condition_not_met = 1;
            void *cv = NULL; size_t cvl = 0;
            uint8_t cv_hdr2 = 0;
            if (slotcask_get_ex(db, key, klen, &cv, &cvl, &cv_hdr2) == 0) {
                result->current_value = cv;
                result->current_vlen = cvl;
                result->current_hdr2 = cv_hdr2;
            }
        }
        return -2;
    }
    if (rec.status != 0) {
        /* ENG-13 D6: see slotcask_upsert_with_hooks's identical comment —
           the refusal rides rec.cap_reached, set as errno immediately
           before returning. */
        if (rec.cap_reached)
            errno = KF_ECAP;
        else if (actx.owned_errno)
            errno = actx.owned_errno;
        else if (rec.stage_errno)
            errno = rec.stage_errno;
        return -1;
    }

    if (result) {
        result->was_update = rec.was_update;
        result->condition_not_met = 0;
    }
    return 0;
}

int slotcask_bulk_upsert_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                     SlotcaskBulkRec *recs, size_t n,
                                     const SlotcaskBulkOpts *opts) {
    if (n == 0) return 0;
    SlotcaskBulkOpts blank = {0};
    if (!opts) opts = &blank;
    if (opts->out_durability_degraded)
        *opts->out_durability_degraded = 0;
    if (opts->out_published)
        *opts->out_published = 0;

    /* Bulk equivalent of the single-record guard: fail loud rather than
       silently run an indexed window with half of the prepare_window/
       apply_window pair missing, or a legacy pre_commit alongside only
       one of them. require_existing=1 callers are the bulk-update-only
       sites and do not create fresh keyfile slots. */
    if (opts->has_indexed_fields && !opts->require_existing &&
        ((!!opts->prepare_window != !!opts->apply_window) ||
         (opts->pre_commit && (!opts->prepare_window || !opts->apply_window)))) {
        errno = EINVAL;
        return -1;
    }

    BulkMutationShard shard = {0};
    shard.kf_shard_id = kf_shard_id;
    shard.recs = recs; shard.nrecs = n;
    shard.kind = BULK_MUTATION_UPSERT;
    shard.upsert_opts = opts;

    BulkMutationTxn txn = {0};
    txn.db = db; txn.shards = &shard; txn.nshards = 1;
    txn.window_cap = db->bulk_commit_window > 0
                    ? (size_t)db->bulk_commit_window : 4096;
    txn.upsert_opts = opts;

    int rc = slotcask_bulk_mutation_transaction(&txn);
    return (rc != 0 || shard.rc != 0) ? -1 : 0;
}

int slotcask_bulk_delete_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                     SlotcaskBulkRec *recs, size_t n,
                                     const SlotcaskBulkDeleteOpts *opts) {
    if (n == 0) return 0;
    SlotcaskBulkDeleteOpts blank = {0};
    if (!opts) opts = &blank;
    if (opts->out_durability_degraded)
        *opts->out_durability_degraded = 0;
    if (opts->out_published)
        *opts->out_published = 0;

    BulkMutationShard shard = {0};
    shard.kf_shard_id = kf_shard_id;
    shard.recs = recs; shard.nrecs = n;
    shard.kind = BULK_MUTATION_DELETE;
    shard.delete_opts = opts;

    BulkMutationTxn txn = {0};
    txn.db = db; txn.shards = &shard; txn.nshards = 1;
    txn.window_cap = db->bulk_commit_window > 0
                    ? (size_t)db->bulk_commit_window : 4096;
    txn.delete_opts = opts;

    int rc = slotcask_bulk_mutation_transaction(&txn);
    return (rc != 0 || shard.rc != 0) ? -1 : 0;
}

/* ============================================================ Bulk lookup
 *
 * For multi-exists / multi-get on slotcask. Mirror of bulk_upsert /
 * bulk_delete: one kf rdlock per call (vs per-record in
 * slotcask_exists / slotcask_get), batched verify_stored_key sorted by
 * (sid, fid) so the segcache rdlock is held once per unique seg file
 * instead of once per record.
 *
 * Per-record state for both lookup and get phases. */
typedef struct {
    uint8_t  hash[16];
    uint8_t  sid;
    uint16_t fid;
    uint32_t off;
    uint8_t  kf_found;          /* 1 = kf_lookup_no_verify_impl hit, 0 = miss */
    uint8_t  verified;          /* 1 = batched verify confirmed */
} SlotcaskBulkLookupState;

typedef struct { uint8_t sid; uint16_t fid; size_t i; } LookupOrder;

static int lookup_order_cmp(const void *a, const void *b) {
    const LookupOrder *x = a, *y = b;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_lookup_sort_cmps, 1);
#endif
    if (x->sid != y->sid) return x->sid < y->sid ? -1 : 1;
    if (x->fid != y->fid) return x->fid < y->fid ? -1 : 1;
    if (x->i != y->i) return x->i < y->i ? -1 : 1;
    return 0;
}

size_t slotcask_bulk_lookup_bytes_per_rec(void) {
    return sizeof(SlotcaskBulkLookupState) + sizeof(LookupOrder);
}

/* For each rec: sets rec->status = 0 if found+verified, -2 if not found,
   -1 on hard error. Reads no value bytes. */
static inline __attribute__((always_inline)) int
bulk_lookup_in_kfshard_impl(SlotcaskDb *db, int kf_shard_id,
                            SlotcaskBulkRec *recs, size_t n, const int checked) {
    if (n == 0) return 0;
    if (checked && (!db || !recs || n > INT_MAX || kf_shard_id < 0 ||
                    kf_shard_id >= db->num_shards)) {
        errno = EINVAL;
        return -1;
    }
    int failed = 0;

    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, kf_shard_id);
    SlotcaskKfHandle kh;
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[kf_shard_id] : NULL;
    if (kfcache_acquire_direct(&kh, kf_ref, kf_path,
                                db->slots_per_shard, db, kf_shard_id) != 0) return -1;

    SlotcaskBulkLookupState *st = calloc(n, sizeof(SlotcaskBulkLookupState));
    if (!st) { kfcache_release(&kh); return -1; }

    /* Phase 1: probe-only lookup under one rdlock. */
    for (size_t i = 0; i < n; i++) {
        SlotcaskBulkRec *r = &recs[i];
        r->status = 0;
        r->was_update = 0;
        if (r->klen > UINT16_MAX) { r->status = -1; continue; }
        compute_hash(r->key, r->klen, st[i].hash);
        uint8_t flag = 0;
        size_t slot;
        int rc = kf_lookup_no_verify_impl(&kh, st[i].hash, &flag,
                                           &st[i].sid, &st[i].fid, &st[i].off,
                                           &slot, checked);
        if (checked && rc == -2) { r->status = -1; failed = EUCLEAN; continue; }
        if (rc < 0) { r->status = -2; continue; }
        st[i].kf_found = 1;
    }
    /* The kf reader stays held through phase 2: the window contract
       ("Kf read handle stays live until the segment record has been
       checked against its hash/key and copied into caller-owned
       memory") requires it. Released here, a window could tombstone
       (T) and re-emit (P) this slot while phase 2 reads it under an
       independent segcache rdlock — plain-vs-plain, zero common lock.
       Same discipline as slotcask_get and kf_reval_fetch_impl. */
#ifdef TEST_BUILD
    /* Regression hook (docs/plans/2026-08-28-eliminate-tsan-supp.md
       Task B1): parks the caller after the probe phase so a test can
       run a full window's worth of slot churn in the gap. Post-fix the
       kf reader is still held here, so any window T step in the gap
       blocks — which is exactly the assertion the test makes. */
    if (atomic_load(&g_shard_test_bulk_lookup_gap) &&
        atomic_fetch_add(&g_shard_test_bulk_lookup_gap_hit, 1) == 0) {
        while (!atomic_load(&g_shard_test_bulk_lookup_gap_release))
            nanosleep(&(struct timespec){0, 1000000L}, NULL);
    }
#endif

    /* Phase 2: batched verify_stored_key — sort kf-hits by (sid, fid),
       take segcache rdlock once per unique file, verify each record
       under the held handle. Records that fail verify (hash collision
       on a different stored key) get status=-2. */
    LookupOrder *ord = n > SIZE_MAX / sizeof(*ord) ? NULL : malloc(n * sizeof(*ord));
    if (ord) {
        int vcount = 0;
        for (size_t i = 0; i < n; i++) {
            if (recs[i].status == 0 && st[i].kf_found) {
                ord[vcount].sid = st[i].sid; ord[vcount].fid = st[i].fid;
                ord[vcount].i = i; vcount++;
            }
        }
        qsort(ord, (size_t)vcount, sizeof(*ord), lookup_order_cmp);
        int k = 0;
        while (k < vcount) {
            int run_end = k + 1;
            uint8_t  sid = ord[k].sid;
            uint16_t fid = ord[k].fid;
            while (run_end < vcount &&
                   ord[run_end].sid == sid &&
                   ord[run_end].fid == fid)
                run_end++;
            char path[PATH_MAX];
            if (checked && sid >= db->num_streams) {
                failed = EILSEQ;
                for (int j = k; j < run_end; j++) recs[ord[j].i].status = -1;
                k = run_end;
                continue;
            }
            seg_path_for(path, db->data_dir, sid, fid);
            SlotcaskSegHandle h;
            SlotRef *seg_ref = seg_ref_for(db, (int)sid, (uint32_t)fid);
            errno = 0;
            if (segcache_acquire_direct(&h, seg_ref, path) != 0) {
                if (checked) failed = errno && errno != ENOENT ? errno : EIO;
                for (int j = k; j < run_end; j++) recs[ord[j].i].status = -1;
                k = run_end;
                continue;
            }
            for (int j = k; j < run_end; j++) {
                size_t i = ord[j].i;
                SlotcaskBulkRec *r = &recs[i];
                if (checked && (st[i].sid >= db->num_streams ||
                                st[i].off > h.map_size ||
                                h.map_size - st[i].off < 24)) {
                    r->status = -1; failed = EILSEQ; continue;
                }
                const uint8_t *rec = h.map + st[i].off;
                if (checked) {
                    size_t physical = slotcask_record_size_varlen(
                        seg_rec_klen(rec), seg_rec_vlen(rec));
                    if (physical > (size_t)db->slot_size ||
                        physical > h.map_size - st[i].off ||
                        !seg_rec_live_with_hash(rec, st[i].hash)) {
                        r->status = -1; failed = EILSEQ; continue;
                    }
                }
                if (__atomic_load_n(&rec[18], __ATOMIC_ACQUIRE) != 1) { r->status = -2; continue; }
                uint16_t k_stored = seg_rec_klen(rec);
                if (k_stored != r->klen) { r->status = -2; continue; }
                if (memcmp(rec + 24, r->key, r->klen) != 0) { r->status = -2; continue; }
                st[i].verified = 1;
            }
            segcache_release(&h);
            k = run_end;
        }
        free(ord);
    } else if (checked) {
        failed = ENOMEM;
    } else {
        /* OOM fallback — per-record verify via the existing helper. */
        for (size_t i = 0; i < n; i++) {
            if (recs[i].status != 0 || !st[i].kf_found) continue;
            int km = verify_stored_key(db->data_dir, st[i].sid, st[i].fid,
                                        st[i].off, recs[i].key, recs[i].klen);
            if (km == 1) st[i].verified = 1;
            else recs[i].status = -2;
        }
    }

    kfcache_release(&kh);
    free(st);
    if (failed) { errno = failed; return -1; }
    return 0;
}

int slotcask_bulk_lookup_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                      SlotcaskBulkRec *recs, size_t n) {
    return bulk_lookup_in_kfshard_impl(db, kf_shard_id, recs, n, 0);
}

int slotcask_bulk_lookup_in_kfshard_checked(SlotcaskDb *db, int kf_shard_id,
                                      SlotcaskBulkRec *recs, size_t n) {
    return bulk_lookup_in_kfshard_impl(db, kf_shard_id, recs, n, 1);
}

/* ============================================================ Two-phase bulk fetch */

/* Phase 1: resolve hashes to segment locations.
   Buckets by shard, probes each KF shard sequentially. */
/* `checked` is a compile-time constant (see the two wrappers below). Checked
   mode reports an unreadable shard or an invalid keyfile flag as NULL with
   errno set (EUCLEAN / the acquire errno) and *out_n = 0, and clears errno on
   entry so a NULL result with errno 0 means "nothing resolved" (see
   slotcask_bulk_resolve_and_fetch_checked); plain mode skips an unreadable
   shard and ignores flags it does not understand. */
static inline __attribute__((always_inline)) SlotcaskResolvedRec *
bulk_resolve_hashes_impl(SlotcaskDb *db, const uint8_t (*hashes)[16],
                         size_t n, size_t *out_n, const int checked) {
    errno = 0;
    if (n == 0 || !out_n) { if (out_n) *out_n = 0; return NULL; }

    SlotcaskResolvedRec *resolved = calloc(n, sizeof(SlotcaskResolvedRec));
    if (!resolved) { *out_n = 0; return NULL; }

    size_t resolved_n = 0;
    int failure = 0;
    int nshards = db->num_shards;

    /* Pass 1: count hashes per KF shard */
    size_t *per_shard_count = calloc((size_t)nshards, sizeof(size_t));
    if (!per_shard_count) { free(resolved); *out_n = 0; return NULL; }

    for (size_t i = 0; i < n; i++) {
        int sid = shard_for_hash(hashes[i], nshards);
        per_shard_count[sid]++;
    }

    /* Pass 2: allocate per-shard index arrays */
    size_t **per_shard_idxs = calloc((size_t)nshards, sizeof(size_t *));
    size_t *per_shard_pos   = calloc((size_t)nshards, sizeof(size_t));
    if (!per_shard_idxs || !per_shard_pos) {
        free(per_shard_count);
        free(per_shard_idxs);
        free(per_shard_pos);
        free(resolved);
        *out_n = 0;
        return NULL;
    }

    int alloc_ok = 1;
    for (int s = 0; s < nshards; s++) {
        if (per_shard_count[s] > 0) {
            per_shard_idxs[s] = malloc(per_shard_count[s] * sizeof(size_t));
            if (!per_shard_idxs[s]) { alloc_ok = 0; break; }
        }
    }
    if (!alloc_ok) {
        for (int s = 0; s < nshards; s++) free(per_shard_idxs[s]);
        free(per_shard_idxs);
        free(per_shard_pos);
        free(per_shard_count);
        free(resolved);
        *out_n = 0;
        return NULL;
    }

    /* Pass 3: fill per-shard index arrays */
    for (size_t i = 0; i < n; i++) {
        int sid = shard_for_hash(hashes[i], nshards);
        per_shard_idxs[sid][per_shard_pos[sid]++] = i;
    }

    /* Pass 4: for each non-empty shard, acquire KF, probe all its hashes */
    char kf_path[PATH_MAX];
    for (int s = 0; s < nshards; s++) {
        size_t cnt = per_shard_count[s];
        if (cnt == 0) continue;

        kf_path_for(kf_path, db->data_dir, s);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0) {
            failure = errno ? errno : EIO; break;
        }

        for (size_t j = 0; j < cnt; j++) {
            size_t hash_idx = per_shard_idxs[s][j];
            uint8_t flag = 0;
            uint8_t sid;
            uint16_t fid;
            uint32_t off;
            size_t slot;
            int rc = kf_lookup_no_verify_impl(&kh, hashes[hash_idx], &flag,
                                               &sid, &fid, &off, &slot, checked);
            if (checked && rc == -2) { failure = EUCLEAN; break; }
            if (rc == 0) {
                SlotcaskResolvedRec *rr = &resolved[resolved_n++];
                memcpy(rr->hash, hashes[hash_idx], 16);
                rr->sid = sid;
                rr->fid = fid;
                rr->off = off;
            }
        }
        kfcache_release(&kh);
        if (failure) break;
    }

    /* Cleanup per-shard structures */
    for (int s = 0; s < nshards; s++) free(per_shard_idxs[s]);
    free(per_shard_idxs);
    free(per_shard_pos);
    free(per_shard_count);

    if (failure) { free(resolved); *out_n = 0; errno = failure; return NULL; }
    *out_n = resolved_n;
    if (resolved_n == 0) { free(resolved); errno = 0; return NULL; }
    return resolved;
}

static SlotcaskResolvedRec *slotcask_bulk_resolve_hashes(SlotcaskDb *db,
                                                    const uint8_t (*hashes)[16],
                                                    size_t n,
                                                    size_t *out_n) {
    return bulk_resolve_hashes_impl(db, hashes, n, out_n, 0);
}

static SlotcaskResolvedRec *slotcask_bulk_resolve_hashes_checked(SlotcaskDb *db,
                                                    const uint8_t (*hashes)[16],
                                                    size_t n,
                                                    size_t *out_n) {
    return bulk_resolve_hashes_impl(db, hashes, n, out_n, 1);
}

/* Per-kf-shard partition pipeline for slotcask_bulk_fetch_resolved:
 * revalidates every resolved address and copies the referenced segment
 * bytes while ONE kf reader handle stays live for the whole shard
 * (2026-08-21 window plan L214-217: "the Kf read handle stays live until
 * the selected segment record has been checked against its hash/key and
 * copied into caller-owned memory"). While the reader is held, no mutation
 * window on this shard can run its apply/publish steps, so a validated
 * address cannot change between check and copy — the per-shard pre-or-post
 * contract. Runs on parallel_for_io workers; a worker holds at most one kf
 * handle at any time (plan L75-76). Segment handles nest freely under a kf
 * reader: writers acquire seg locks before or while holding their own kf
 * lock, never after releasing it, so this nesting adds no cycle. */
typedef struct {
    SlotcaskDb          *db;
    SlotcaskResolvedRec *recs;
    size_t               start;
    size_t               count;
    int                  kf_shard;
    SlotcaskScanCb       cb;
    void                *ctx;
    int                  error;   /* errno of the first damaged record, 0 = none */
    SlotcaskMatchFn match;      /* NULL: leave a rewritten record out */
    void *match_arg;
} KfRevalFetchArg;

/* qsort comparison: order a shard slice by segment location. A single
 * kf shard's records span MANY segment files (stream_id routes by
 * hash[15], independently of the kf shard), so the group key is the full
 * (sid, fid) pair with off as tiebreak — never fid alone. */
static int compare_sid_fid_off(const void *a, const void *b) {
    const SlotcaskResolvedRec *ra = (const SlotcaskResolvedRec *)a;
    const SlotcaskResolvedRec *rb = (const SlotcaskResolvedRec *)b;
    if (ra->sid != rb->sid) return (int)ra->sid - (int)rb->sid;
    if (ra->fid != rb->fid) return (int)ra->fid - (int)rb->fid;
    if (ra->off != rb->off) return (int)ra->off - (int)rb->off;
    return memcmp(ra->hash, rb->hash, 16);
}

/* `checked` is a compile-time constant (the two workers / wrappers below).
   Checked mode additionally turns an invalid keyfile flag (EUCLEAN), a
   bad stream id, an oversize or hash-mismatched segment record (EILSEQ)
   into fa->error; an unreadable keyfile shard sets the acquire errno and
   still retires the partition's records. A record rewritten
   since resolve is read at its new place; one tombstoned since is skipped. */
static inline __attribute__((always_inline)) void
kf_reval_fetch_impl(KfRevalFetchArg *fa, const int checked) {
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, fa->db->data_dir, fa->kf_shard);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, fa->db->slots_per_shard, 0) != 0) {
        fa->error = errno ? errno : EIO;
        /* Whole partition unreadable — retire every record in it. */
        for (size_t i = 0; i < fa->count; i++)
            fa->recs[fa->start + i].sid = 0xFF;
        return;
    }

    for (size_t i = 0; i < fa->count; i++) {
        SlotcaskResolvedRec *r = &fa->recs[fa->start + i];
        uint8_t flag = 0, sid = 0;
        uint16_t fid = 0;
        uint32_t off = 0;
        size_t slot = 0;
        int rc = kf_lookup_no_verify_impl(&kh, r->hash, &flag, &sid, &fid,
                                          &off, &slot, checked);
        if (checked && rc == -2) { fa->error = EUCLEAN; break; }
        if (rc != 0 || flag != 1) {
            r->sid = 0xFF;  /* gone since resolve */
            continue;
        }
        /* Rewritten since resolve: read it where it is now. */
        r->moved = sid != r->sid || fid != r->fid || off != r->off;
        r->sid = sid;
        r->fid = fid;
        r->off = off;
    }
    if (checked && fa->error) { kfcache_release(&kh); return; }

    /* Compact survivors within the slice (disjoint per partition). */
    size_t live_n = 0;
    for (size_t i = 0; i < fa->count; i++) {
        SlotcaskResolvedRec *r = &fa->recs[fa->start + i];
        if (r->sid != 0xFF) fa->recs[fa->start + live_n++] = *r;
    }

    if (live_n > 0) {
        qsort(&fa->recs[fa->start], live_n, sizeof(SlotcaskResolvedRec),
              compare_sid_fid_off);
        /* Copy every survivor's bytes under the STILL-HELD reader. */
        size_t run_start = 0;
        for (size_t i = 0; i < live_n; i++) {
            int last = (i == live_n - 1);
            if (!last &&
                fa->recs[fa->start + i].sid ==
                    fa->recs[fa->start + i + 1].sid &&
                fa->recs[fa->start + i].fid ==
                    fa->recs[fa->start + i + 1].fid)
                continue;
            char seg_path[PATH_MAX];
            SlotcaskSegHandle h;
            if (checked && fa->recs[fa->start + run_start].sid >=
                               fa->db->num_streams) {
                fa->error = EILSEQ;
                break;
            }
            seg_path_for(seg_path, fa->db->data_dir,
                         fa->recs[fa->start + run_start].sid,
                         fa->recs[fa->start + run_start].fid);
            if (segcache_acquire(&h, seg_path, 0, 0) == 0) {
                for (size_t j = run_start; j <= i; j++) {
                    const SlotcaskResolvedRec *r =
                        &fa->recs[fa->start + j];
                    if (checked) {
                        if (r->sid >= fa->db->num_streams ||
                            r->off > h.map_size ||
                            h.map_size - r->off < 24) {
                            fa->error = EILSEQ;
                            break;
                        }
                    } else if (!seg_rec_extent_ok(h.map, h.map_size, r->off)) {
                        fa->error = EILSEQ;
                        break;
                    }
                    const uint8_t *rec = h.map + r->off;
                    if (checked) {
                        size_t physical = slotcask_record_size_varlen(
                            seg_rec_klen(rec), seg_rec_vlen(rec));
                        if (physical > (size_t)fa->db->slot_size ||
                            physical > h.map_size - r->off ||
                            !seg_rec_live_with_hash(rec, r->hash)) {
                            fa->error = EILSEQ;
                            break;
                        }
                    } else if (!seg_rec_live_with_hash(rec, r->hash)) continue;
                    uint16_t klen = seg_rec_klen(rec);
                    uint32_t vlen = seg_rec_vlen(rec);
                    if (r->moved &&
                        (!fa->match || !fa->match(r->hash, rec + 24 + klen, vlen,
                                                  rec[19], fa->match_arg)))
                        continue;
                    if (fa->cb(r->hash, rec + 24, klen,
                               rec + 24 + klen, vlen, rec[19], fa->ctx) != 0)
                        break;
                }
                segcache_release(&h);
            } else if (!fa->error) {
                fa->error = errno ? errno : EIO;
            }
            if (fa->error) break;
            run_start = i + 1;
        }
    }

    kfcache_release(&kh);
}

/* parallel_for_io entries — pthread-style fns returning void*. */
static void *kf_reval_fetch_worker(void *arg) {
    kf_reval_fetch_impl((KfRevalFetchArg *)arg, 0);
    return NULL;
}
static void *checked_reval_fetch_worker(void *arg) {
    kf_reval_fetch_impl((KfRevalFetchArg *)arg, 1);
    return NULL;
}


/* Phase 2: fetch records from pre-resolved locations.
 * Partitions by Kf shard, then revalidates and copies each partition
 * entirely under one continuously-held Kf reader (see kf_reval_fetch_impl).
 * NOTE on callback context: cb fires under a held kf reader and must not
 * re-enter slotcask/btree APIs. Callback arrival order is per-shard-grouped
 * rather than globally (sid,fid)-sorted; every caller keys results by
 * hash16 or serialises emits itself, so no consumer depends on the old
 * global ordering. */
static inline __attribute__((always_inline)) int
bulk_fetch_resolved_impl(SlotcaskDb *db, SlotcaskResolvedRec *recs, size_t n,
                         void *ctx, SlotcaskScanCb cb, const int checked,
                         SlotcaskMatchFn match, void *match_arg) {
    if (n == 0 || !cb) return 0;

    /* Partition in place by KF shard: single pass with an index-keyed
       bucket layout (avoids a comparator that needs db->num_shards). */
    int nshards = db->num_shards;
    size_t *part_start = calloc((size_t)nshards, sizeof(size_t));
    size_t *part_count = calloc((size_t)nshards, sizeof(size_t));
    if (!part_start || !part_count) {
        free(part_start); free(part_count); return -1;
    }
    for (size_t i = 0; i < n; i++)
        part_count[shard_for_hash(recs[i].hash, nshards)]++;
    size_t acc = 0;
    for (int s = 0; s < nshards; s++) {
        part_start[s] = acc;
        acc += part_count[s];
    }
    SlotcaskResolvedRec *sorted = malloc(n * sizeof(SlotcaskResolvedRec));
    size_t *fill = calloc((size_t)nshards, sizeof(size_t));
    if (!sorted || !fill) {
        free(part_start); free(part_count); free(fill); free(sorted);
        return -1;
    }
    for (size_t i = 0; i < n; i++) {
        int s = shard_for_hash(recs[i].hash, nshards);
        sorted[part_start[s] + fill[s]++] = recs[i];
    }
    free(fill);

    /* Dispatch one reval+fetch pipeline per non-empty partition. */
    int nparts = 0;
    int failure = 0;
    for (int s = 0; s < nshards; s++)
        if (part_count[s] > 0) nparts++;
    if (nparts > 0) {
        KfRevalFetchArg *fargs = calloc((size_t)nparts, sizeof(KfRevalFetchArg));
        if (!fargs) {
            free(part_start); free(part_count); free(sorted);
            return -1;
        }
        int fi = 0;
        for (int s = 0; s < nshards; s++) {
            if (part_count[s] == 0) continue;
            fargs[fi].db = db;
            fargs[fi].recs = sorted;
            fargs[fi].start = part_start[s];
            fargs[fi].count = part_count[s];
            fargs[fi].kf_shard = s;
            fargs[fi].cb = cb;
            fargs[fi].match = match;
            fargs[fi].match_arg = match_arg;
            fargs[fi].ctx = ctx;
            fi++;
        }
        if (nparts <= 3) {
            for (int i = 0; i < nparts; i++) kf_reval_fetch_impl(&fargs[i], checked);
        } else {
            parallel_for_io(checked ? checked_reval_fetch_worker
                                    : kf_reval_fetch_worker,
                            fargs, nparts,
                            sizeof(KfRevalFetchArg));
        }
        for (int i = 0; i < nparts && !failure; i++)
            if (fargs[i].error) failure = fargs[i].error;
        free(fargs);
    }
    free(part_start);
    free(part_count);
    free(sorted);
    if (failure) { errno = failure; return -1; }
    return 0;
}

int slotcask_bulk_fetch_resolved_match(SlotcaskDb *db,
        SlotcaskResolvedRec *recs, size_t n, void *ctx, SlotcaskScanCb cb,
        SlotcaskMatchFn match, void *match_arg) {
    return bulk_fetch_resolved_impl(db, recs, n, ctx, cb, 0, match, match_arg);
}

int slotcask_bulk_fetch_resolved(SlotcaskDb *db,
                                  SlotcaskResolvedRec *recs,
                                  size_t n,
                                  void *ctx,
                                  SlotcaskScanCb cb) {
    return bulk_fetch_resolved_impl(db, recs, n, ctx, cb, 0, NULL, NULL);
}

int slotcask_bulk_fetch_resolved_checked(SlotcaskDb *db,
                                  SlotcaskResolvedRec *recs,
                                  size_t n,
                                  void *ctx,
                                  SlotcaskScanCb cb) {
    return bulk_fetch_resolved_impl(db, recs, n, ctx, cb, 1, NULL, NULL);
}

#ifdef TEST_BUILD
static _Atomic(void (*)(void *)) g_resolve_gap_fn;
static void *g_resolve_gap_ctx;

void shard_db_test_set_resolve_gap_hook(void (*fn)(void *), void *ctx) {
    g_resolve_gap_ctx = ctx;
    atomic_store(&g_resolve_gap_fn, fn);
}

static void resolve_gap(void) {
    void (*fn)(void *) = atomic_exchange(&g_resolve_gap_fn, NULL);
    if (fn) fn(g_resolve_gap_ctx);
}
#else
#define resolve_gap() ((void)0)
#endif

/* Combined resolve + fetch. */
int slotcask_bulk_resolve_and_fetch(SlotcaskDb *db,
                                     const uint8_t (*hashes)[16],
                                     size_t n,
                                     void *ctx,
                                     SlotcaskScanCb cb) {
    size_t resolved_n = 0;
    SlotcaskResolvedRec *resolved = slotcask_bulk_resolve_hashes(db, hashes, n, &resolved_n);
    if (!resolved) return errno ? -1 : 0;
    resolve_gap();
    int rc = slotcask_bulk_fetch_resolved(db, resolved, resolved_n, ctx, cb);
    free(resolved);
    return rc;
}

int slotcask_bulk_resolve_and_fetch_match(SlotcaskDb *db,
                                     const uint8_t (*hashes)[16],
                                     size_t n,
                                     void *ctx,
                                     SlotcaskScanCb cb,
        SlotcaskMatchFn match, void *match_arg) {
    size_t resolved_n = 0;
    SlotcaskResolvedRec *resolved = slotcask_bulk_resolve_hashes(db, hashes, n, &resolved_n);
    if (!resolved) return errno ? -1 : 0;
    resolve_gap();
    int rc = slotcask_bulk_fetch_resolved_match(db, resolved, resolved_n, ctx, cb,
                                               match, match_arg);
    free(resolved);
    return rc;
}

/* ============================================================ Task 4:
 * SlotcaskDeleteOpts -> SlotcaskBulkDeleteOpts adapter.
 *
 * Same rationale as the upsert adapter above: slotcask_delete_with_hooks is
 * a thin adapter over a one-record, one-shard, window_cap=1 delete
 * transaction. SlotcaskDeleteOpts's prepare_commit/apply_commit both take
 * `old` directly; the bulk delete window hooks don't (only pre_commit does,
 * per-record). old is stashed in the ctx during the pre_commit-shaped
 * closure and handed to prepare_window/apply_window from there — the same
 * "capture during pre_commit, dispatch from *_window" pattern query_bulk.c's
 * own hook implementations already use. The pointer stays valid: it
 * addresses shard->st[0].old_buf, which lives for the whole window-commit
 * call (freed only after bulk_commit_one_kf_window's window finishes). */

typedef struct {
    const SlotcaskDeleteOpts *dopt;
    int pre_commit_ran;
    const uint8_t *old_ptr;
    size_t old_len;
    uint8_t old_hdr2;
    int has_old;
} DeleteAdapterCtx;

static int delete_adapter_pre_commit(const SlotcaskOldRecord *old,
                                     SlotcaskBulkRec *rec) {
    DeleteAdapterCtx *actx = (DeleteAdapterCtx *)rec->user_ctx;
    const SlotcaskDeleteOpts *dopt = actx->dopt;
    actx->pre_commit_ran = 1;
    if (dopt->check && dopt->check(old, dopt->check_ctx) == 0) return -1;
    actx->has_old = old != NULL;
    actx->old_ptr = old ? old->value : NULL;
    actx->old_len = old ? old->vlen : 0;
    actx->old_hdr2 = old ? old->hdr2 : 0;
    if (dopt->has_indexed_fields) return 0;   /* prepare/apply_commit handle it */
    if (dopt->pre_commit && dopt->pre_commit(old, dopt->pre_commit_ctx) != 0)
        return -1;
    return 0;
}

static int delete_adapter_prepare_window(SlotcaskBulkRec *recs,
                                         const size_t *active, size_t nactive,
                                         void *ctx, void **out_window_state) {
    (void)recs;
    *out_window_state = NULL;   /* single record: scratch stays in actx */
    if (nactive == 0) return 0;
    DeleteAdapterCtx *actx = (DeleteAdapterCtx *)ctx;
    const SlotcaskDeleteOpts *dopt = actx->dopt;
    if (!dopt->prepare_commit) return 0;
    SlotcaskBulkRec *rec = &recs[active[0]];
    SlotcaskOldRecord old_rec = { actx->old_ptr, actx->old_len, actx->old_hdr2 };
    return dopt->prepare_commit(actx->has_old ? &old_rec : NULL, rec->kf_slot,
                                dopt->pre_commit_ctx) != 0 ? -1 : 0;
}

static int delete_adapter_apply_window(SlotcaskBulkRec *recs,
                                       const size_t *active, size_t nactive,
                                       void *ctx, void *window_state) {
    (void)window_state;
    if (nactive == 0) return 0;
    DeleteAdapterCtx *actx = (DeleteAdapterCtx *)ctx;
    const SlotcaskDeleteOpts *dopt = actx->dopt;
    if (!dopt->apply_commit) return 0;
    SlotcaskBulkRec *rec = &recs[active[0]];
    SlotcaskOldRecord old_rec = { actx->old_ptr, actx->old_len, actx->old_hdr2 };
    return dopt->apply_commit(actx->has_old ? &old_rec : NULL, rec->kf_slot,
                              dopt->pre_commit_ctx) != 0 ? -1 : 0;
}

static void delete_adapter_abort_window(void *ctx, void *window_state) {
    (void)window_state;
    DeleteAdapterCtx *actx = (DeleteAdapterCtx *)ctx;
    const SlotcaskDeleteOpts *dopt = actx->dopt;
    if (dopt->abort_commit) dopt->abort_commit(dopt->pre_commit_ctx);
}

int slotcask_delete_with_hooks(SlotcaskDb *db,
                                const void *key, size_t klen,
                                const SlotcaskDeleteOpts *opts,
                                SlotcaskDeleteResult *result) {
    if (result) {
        result->not_found = 0;
        result->condition_not_met = 0;
        result->current_value = NULL;
        result->current_vlen = 0;
        result->current_hdr2 = 0;
        result->current_hdr2 = 0;
    }
    if (klen > UINT16_MAX) return -1;
    SlotcaskDeleteOpts blank = {0};
    if (!opts) opts = &blank;
    if (opts->out_durability_degraded)
        *opts->out_durability_degraded = 0;
    if (opts->out_published)
        *opts->out_published = 0;
    /* When has_indexed_fields is set, apply_commit is mandatory and there is
       no legacy single-phase (pre_commit) path — same guard as before. */
    if (opts->has_indexed_fields &&
        (!opts->apply_commit || opts->pre_commit)) {
        errno = EINVAL;
        return -1;
    }

    uint8_t hash[16];
    compute_hash(key, klen, hash);
    int sid_kf = shard_for_hash(hash, db->num_shards);
    /* See slotcask_upsert_with_hooks's identical comment: kf_shard is known
       before the transaction starts, so publish it now for hooks (e.g.
       apply_commit, which otherwise only sees the ctx-cached value written
       after the whole transaction returns). */
    if (opts->out_kf_shard) *opts->out_kf_shard = sid_kf;

    DeleteAdapterCtx actx = { .dopt = opts };
    SlotcaskBulkDeleteOpts bopts = {0};
    bopts.pre_commit = delete_adapter_pre_commit;
    /* check needs OLD by definition; pre_commit needs it unless the caller
       opted out; the indexed state machine always needs it for the forward
       diff — same needs_old computation the legacy body used. */
    bopts.pre_commit_needs_old = (opts->check != NULL) ||
                                 (opts->pre_commit != NULL && !opts->skip_old_read) ||
                                 opts->has_indexed_fields;
    if (opts->prepare_commit || opts->apply_commit) {
        bopts.prepare_window = delete_adapter_prepare_window;
        bopts.apply_window = delete_adapter_apply_window;
    }
    bopts.abort_window = delete_adapter_abort_window;
    bopts.bulk_hook_ctx = &actx;
    bopts.has_indexed_fields = opts->has_indexed_fields;
    bopts.out_durability_degraded = opts->out_durability_degraded;
    bopts.out_published = opts->out_published;

    SlotcaskBulkRec rec = {0};
    rec.key = key; rec.klen = klen;
    rec.user_ctx = &actx;

    SlotcaskBulkState st = {0};
    BulkMutationShard shard = {0};
    shard.kf_shard_id = sid_kf;
    shard.recs = &rec; shard.st = &st; shard.nrecs = 1;
    shard.kind = BULK_MUTATION_DELETE;
    shard.delete_opts = &bopts;

    BulkMutationTxn txn = {0};
    txn.db = db; txn.shards = &shard; txn.nshards = 1; txn.window_cap = 1;
    txn.delete_opts = &bopts;

    int rc = slotcask_bulk_mutation_transaction(&txn);

    if (opts->out_kf_shard) *opts->out_kf_shard = rec.kf_shard;
    if (opts->out_kf_slot)  *opts->out_kf_slot  = rec.kf_slot;

    if (rc != 0 || shard.rc != 0) return -1;

    if (rec.status == -2) {
        if (!actx.pre_commit_ran) {
            if (result) result->not_found = 1;
            return -2;
        }
        if (result) {
            result->condition_not_met = 1;
            void *cv = NULL; size_t cvl = 0;
            uint8_t cv_hdr2 = 0;
            if (slotcask_get_ex(db, key, klen, &cv, &cvl, &cv_hdr2) == 0) {
                result->current_value = cv;
                result->current_vlen = cvl;
                result->current_hdr2 = cv_hdr2;
            }
        }
        return -2;
    }
    if (rec.status != 0) {
        if (rec.stage_errno) errno = rec.stage_errno;
        return -1;
    }
    return 0;
}

/* ============================================================ Registry */
/* RegEntry + SLOTCASK_REG_BUCKETS moved to shard_db_internal.h; g_reg* moved to ShardDb struct */

static void reg_key(char out[PATH_MAX], const char *effective_root,
                    const char *object) {
    snprintf(out, PATH_MAX, "%s:%s", effective_root, object);
}

/* Linear probe from path_hash. Slot states: EMPTY (!used && !opening &&
   !tomb), LIVE (used), OPENING (opening, key set, !used), TOMB (tomb, key
   cleared). Returns the slot whose key matches and is LIVE or OPENING;
   passes over TOMB slots and over LIVE/OPENING slots of other keys; stops
   only at an EMPTY slot. When no key matched, returns the FIRST TOMB seen
   (insertion reuses it), else the EMPTY slot at which it stopped, else -1
   (no EMPTY and no TOMB: table full). At most SLOTCASK_REG_BUCKETS probes.
   A freed slot inside a chain is a TOMB, never EMPTY, so entries stored
   behind it stay reachable for lookup AND invalidation (D21). */
/* The registry table, lock, and cond live in the g_db ShardDb, which is
   THREAD-LOCAL (embedded.c __thread g_db). Threads spawned outside the
   embedded/server bind paths (direct API callers, test pthreads) start with
   TLS g_db == NULL and would otherwise lock/cond-wait on garbage addresses —
   silently bypassing the registry protocol. Bind lazily from the process
   instance, same precedent as objlock.c's g_db guard. */
static void registry_bind_g_db(void) {
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
}

static int reg_probe(const char *key) {
    uint32_t h = path_hash(key);
    int idx = (int)(h % SLOTCASK_REG_BUCKETS);
    int first_tomb = -1;
    for (int i = 0; i < SLOTCASK_REG_BUCKETS; i++) {
        int s = (idx + i) % SLOTCASK_REG_BUCKETS;
        if (g_reg[s].used || g_reg[s].opening) {
            if (strcmp(g_reg[s].key, key) == 0) return s;
            continue;
        }
        if (g_reg[s].tomb) {
            if (first_tomb < 0) first_tomb = s;
            continue;
        }
        return first_tomb >= 0 ? first_tomb : s;   /* EMPTY: end of chain */
    }
    return first_tomb;
}

/* Turn a slot freed inside a probe chain into a TOMB (caller holds
   g_reg_lock). If the NEXT slot is EMPTY no chain continues past this
   slot, so the trailing run of TOMBs ending here is converted back to
   EMPTY (backward cleanup; LIVE and OPENING slots are never touched), so
   churn through many distinct keys cannot exhaust the EMPTY slots. */
static void reg_free_slot(int slot) {
    g_reg[slot].used = 0;
    g_reg[slot].opening = 0;
    g_reg[slot].db = NULL;
    g_reg[slot].key[0] = '\0';
    g_reg[slot].tomb = 1;
    int next = (slot + 1) % SLOTCASK_REG_BUCKETS;
    if (g_reg[next].used || g_reg[next].opening || g_reg[next].tomb) return;
    int s = slot;
    for (int i = 0; i < SLOTCASK_REG_BUCKETS; i++) {
        if (!g_reg[s].tomb || g_reg[s].used || g_reg[s].opening) break;
        g_reg[s].tomb = 0;
        s = (s + SLOTCASK_REG_BUCKETS - 1) % SLOTCASK_REG_BUCKETS;
    }
}

SlotcaskDb *slotcask_registry_get(const char *effective_root,
                                  const char *object,
                                  const SlotcaskSchemaInfo *info) {
    if (!info) return NULL;
    if (info->splits <= 0 || info->slot_size <= 0 || info->streams <= 0)
        return NULL;
    registry_bind_g_db();

    char key[PATH_MAX];
    reg_key(key, effective_root, object);

    /* Fast path: probe under the lock; hit returns immediately.  On a
       miss, this thread either becomes the sole opener for `key` (and
       reserves its slot before releasing the lock) or, if another
       thread is already opening the same key, waits on g_reg_cond
       instead of redundantly repeating slotcask_open — which itself
       fans out up to three parallel_for_io() waves across the shared
       IO pool.  Concurrent misses on the same key used to each pay
       that cost independently; on a cold restart with several callers
       missing on the same hot object at once, that duplicated,
       wasted work is what inflated query latency to minutes (2026-07-03
       hn-explorer incident) even though nothing was truly deadlocked. */
    pthread_mutex_lock(&g_reg_lock);
    for (;;) {
        int slot = reg_probe(key);
        if (slot < 0) {
            pthread_mutex_unlock(&g_reg_lock);
            fprintf(stderr, "slotcask_registry: table full (%d buckets)\n",
                    SLOTCASK_REG_BUCKETS);
            return NULL;
        }
        if (g_reg[slot].used) {
            SlotcaskDb *db = g_reg[slot].db;
            __atomic_add_fetch(&db->reg_refs, 1, __ATOMIC_ACQ_REL);
            pthread_mutex_unlock(&g_reg_lock);
            return db;
        }
        if (g_reg[slot].opening) {
            /* Someone else is opening this SAME key (reg_probe returns an
               OPENING slot only on a key match; openings of other keys are
               passed over) — wait for them to finish, then re-probe from
               scratch. Every opener broadcasts g_reg_cond on both success
               and failure, under g_reg_lock. */
            pthread_cond_wait(&g_reg_cond, &g_reg_lock);
            continue;
        }

        /* We are the sole opener. Reserve the slot by index — do NOT
           re-probe after opening (see plan invariant 5): a concurrent
           slotcask_registry_invalidate() of an unrelated, earlier-in-chain
           key could free a slot that a fresh reg_probe() would stop at
           first, orphaning this reservation. */
        int reserved = slot;
        snprintf(g_reg[reserved].key, sizeof(g_reg[reserved].key), "%s", key);
        g_reg[reserved].tomb = 0;
        g_reg[reserved].opening = 1;
        pthread_mutex_unlock(&g_reg_lock);

        char data_dir[PATH_MAX];
        snprintf(data_dir, sizeof(data_dir), "%s/%s", effective_root, object);

        SlotcaskDb *db = calloc(1, sizeof(SlotcaskDb));
        int open_rc;
        if (db) {
            open_rc = slotcask_open(db, data_dir, info->splits,
                                    info->streams, info->slot_size);
        } else {
            errno = ENOMEM;
            open_rc = -1;
        }
        int open_errno = errno;

        pthread_mutex_lock(&g_reg_lock);
        if (open_rc != 0 || !db) {
            if (db) free(db);
            /* TOMB, never EMPTY: other keys may have been inserted beyond
               this slot while it was reserved. */
            reg_free_slot(reserved);
            pthread_cond_broadcast(&g_reg_cond);
            pthread_mutex_unlock(&g_reg_lock);
            fprintf(stderr, "slotcask_registry: open failed for %s/%s: %s\n",
                    effective_root, object, strerror(open_errno));
            errno = open_errno;
            return NULL;
        }
        g_reg[reserved].db = db;
        /* Table reference plus the opener's caller reference. */
        __atomic_store_n(&db->reg_refs, 2, __ATOMIC_RELAXED);
        g_reg[reserved].used = 1;
        g_reg[reserved].opening = 0;
        pthread_cond_broadcast(&g_reg_cond);
        pthread_mutex_unlock(&g_reg_lock);
        return db;
    }
}

void slotcask_registry_put(SlotcaskDb *db) {
    if (!db) return;
    if (__atomic_sub_fetch(&db->reg_refs, 1, __ATOMIC_ACQ_REL) == 0) {
        slotcask_close(db);
        free(db);
    }
}

void slotcask_registry_invalidate(const char *effective_root,
                                  const char *object) {
    registry_bind_g_db();

    char key[PATH_MAX];
    reg_key(key, effective_root, object);

    /* Drop cached kf + seg mmaps for this object's data_dir. Without this
       flush, rebuild_object_v2 (which renames the data files into
       .legacy/) would have a fresh slotcask_open hit a cached path entry
       and keep writing into the moved-away inodes. */
    char data_dir[PATH_MAX];
    snprintf(data_dir, sizeof(data_dir), "%s/%s/", effective_root, object);

    pthread_mutex_lock(&g_reg_lock);
    int slot = reg_probe(key);
    SlotcaskDb *db = NULL;
    if (slot >= 0 && g_reg[slot].used) {
        db = g_reg[slot].db;
        reg_free_slot(slot);
    }
    pthread_mutex_unlock(&g_reg_lock);

    kfcache_invalidate_prefix(data_dir);
    segcache_invalidate_prefix(data_dir);

    /* Drop the table reference after unlinking and cache invalidation. */
    if (db) slotcask_registry_put(db);
}

void slotcask_registry_shutdown(void) {
    registry_bind_g_db();
    pthread_mutex_lock(&g_reg_lock);
    for (int i = 0; i < SLOTCASK_REG_BUCKETS; i++) {
        if (g_reg[i].used && g_reg[i].db) {
            SlotcaskDb *db = g_reg[i].db;
            g_reg[i].db = NULL;
            g_reg[i].used = 0;
            g_reg[i].key[0] = '\0';
            g_reg[i].tomb = 1;
            pthread_mutex_unlock(&g_reg_lock);
            slotcask_registry_put(db);
            pthread_mutex_lock(&g_reg_lock);
        }
    }
    /* TOMBs may become EMPTY only when no probe chain remains: no OPENING
       slot and no LIVE one. The loop above drops g_reg_lock around each
       put, so a concurrent open can publish a new LIVE entry (or start an
       OPENING one) behind a TOMB after the loop passed it; clearing that
       TOMB would strand the entry (lookups stop at the EMPTY before it and
       a second open would insert a duplicate). Leave the TOMBs then. */
    int chain_in_use = 0;
    for (int i = 0; i < SLOTCASK_REG_BUCKETS; i++)
        if (g_reg[i].opening || g_reg[i].used) { chain_in_use = 1; break; }
    if (!chain_in_use)
        for (int i = 0; i < SLOTCASK_REG_BUCKETS; i++) g_reg[i].tomb = 0;
    pthread_mutex_unlock(&g_reg_lock);
}

#ifdef TEST_BUILD
int slotcask_test_reg_home_slot(const char *effective_root, const char *object) {
    char key[PATH_MAX];
    reg_key(key, effective_root, object);
    return (int)(path_hash(key) % SLOTCASK_REG_BUCKETS);
}

int slotcask_test_registry_contains(const char *effective_root,
                                    const char *object) {
    registry_bind_g_db();
    char key[PATH_MAX];
    reg_key(key, effective_root, object);
    int n = 0;
    pthread_mutex_lock(&g_reg_lock);
    for (int s = 0; s < SLOTCASK_REG_BUCKETS; s++)
        if (g_reg[s].used && strcmp(g_reg[s].key, key) == 0) n++;
    pthread_mutex_unlock(&g_reg_lock);
    return n;
}

int slotcask_test_registry_slot_of(const char *effective_root,
                                   const char *object) {
    registry_bind_g_db();
    char key[PATH_MAX];
    reg_key(key, effective_root, object);
    int found = -1;
    pthread_mutex_lock(&g_reg_lock);
    for (int s = 0; s < SLOTCASK_REG_BUCKETS; s++)
        if (g_reg[s].used && strcmp(g_reg[s].key, key) == 0) { found = s; break; }
    pthread_mutex_unlock(&g_reg_lock);
    return found;
}

int slotcask_test_reg_slot_state(int slot) {
    if (slot < 0) return -1;
    registry_bind_g_db();
    int s = slot % SLOTCASK_REG_BUCKETS;
    int st;
    pthread_mutex_lock(&g_reg_lock);
    if (g_reg[s].used) st = 1;
    else if (g_reg[s].opening) st = 2;
    else if (g_reg[s].tomb) st = 3;
    else st = 0;
    pthread_mutex_unlock(&g_reg_lock);
    return st;
}
#endif

/* Contract: caller holds objlock_wrlock, or the reserved live context
   (shared objlock + pinned registry instance + all writer gates) — see
   the header comment. A failed check cannot be a concurrent repoint race
   in either context. */
int slotcask_walk_live_strict(SlotcaskDb *db, SlotcaskScanCb cb, void *ctx) {
    if (!db || !cb) return -1;
    for (int shard = 0; shard < db->num_shards; shard++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, shard);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0)
            return -1;
        int result = 0;
        for (size_t slot = 0; slot < kh.capacity; slot++) {
            SlotcaskKfEntry *entry = &kh.map[slot];
            uint8_t flag = __atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE);
            if (flag == 0 || flag == 2) continue;
            /* Any other byte is corruption, not absence — fail closed so a
               strict walk can never prove an entry is gone (guards, the
               :not_null audit). Valid values are only 0/1/2. */
            if (flag != 1) { result = -1; break; }
            if (entry->stream_id >= db->num_streams) { result = -1; break; }
            char seg_path[PATH_MAX];
            seg_path_for(seg_path, db->data_dir, entry->stream_id, entry->file_id);
            SlotcaskSegHandle sh = { .slot = -1, .fd = -1 };
            if (segcache_acquire(&sh, seg_path, 0, 0) != 0) {
                result = -1;
                break;
            }
            if (entry->offset > sh.map_size || sh.map_size - entry->offset < 24) {
                result = -1;
            } else {
                const uint8_t *rec = sh.map + entry->offset;
                uint16_t klen = seg_rec_klen(rec);
                uint32_t vlen = seg_rec_vlen(rec);
                size_t encoded = 24u + (size_t)klen + (size_t)vlen;
                size_t padded = slotcask_record_size_varlen(klen, vlen);
                if (encoded > (size_t)db->slot_size ||
                    padded > (size_t)db->slot_size ||
                    padded > sh.map_size - entry->offset ||
                    !seg_rec_live_with_hash(rec, entry->hash)) {
                    result = -1;
                } else if (cb(entry->hash, rec + 24, klen,
                              rec + 24 + klen, vlen, rec[19], ctx) != 0) {
                    result = 1;
                }
            }
            segcache_release(&sh);
            if (result) break;
        }
        kfcache_release(&kh);
        if (result) return result;
    }
    return 0;
}

typedef struct {
    uint32_t kf_idx;
    uint8_t  sid;
    uint16_t fid;
    uint32_t off;
} ValidateRef;

static int validate_ref_cmp(const void *ap, const void *bp) {
    const ValidateRef *a = ap, *b = bp;
    if (a->sid != b->sid) return (int)a->sid - (int)b->sid;
    if (a->fid != b->fid) return (int)a->fid - (int)b->fid;
    if (a->off < b->off) return -1;
    if (a->off > b->off) return 1;
    return 0;
}

static int validate_live_ref_at(SlotcaskDb *db, SlotcaskSegHandle *sh,
                                const SlotcaskKfEntry *entry) {
    if (!sh || sh->map == NULL || entry->offset > sh->map_size ||
        sh->map_size - entry->offset < 24)
        return 0;
    const uint8_t *record = sh->map + entry->offset;
    uint16_t klen = seg_rec_klen(record);
    uint32_t vlen = seg_rec_vlen(record);
    size_t record_size = slotcask_record_size_varlen((size_t)klen, (size_t)vlen);
    size_t encoded_size = 24u + (size_t)klen + (size_t)vlen;
    if (record_size > (size_t)db->slot_size ||
        encoded_size > (size_t)db->slot_size ||
        record_size > sh->map_size - entry->offset)
        return 0;
    return seg_rec_live_with_hash(record, entry->hash);
}

int slotcask_validate_live_refs(SlotcaskDb *db, uint64_t *out_invalid) {
    if (!db || !out_invalid) return -1;
    *out_invalid = 0;

    for (int shard = 0; shard < db->num_shards; shard++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, shard);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0)
            return -1;

        /* Batch by (segment file, offset) like the live walker so each
           segment cache handle is acquired once per run rather than once
           per record (heavy rebuilds validate every live record first). */
        ValidateRef *refs = NULL;
        size_t nrefs = 0, rcap = 0;
        uint64_t invalid = 0;
        int oom = 0;
        for (size_t slot = 0; slot < kh.capacity; slot++) {
            SlotcaskKfEntry *entry = &kh.map[slot];
            if (__atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE) != 1)
                continue;
            if (entry->stream_id >= db->num_streams) {
                invalid++;
                continue;
            }
            if (nrefs == rcap) {
                size_t nc = rcap ? rcap * 2 : 256;
                ValidateRef *nr = realloc(refs, nc * sizeof(*nr));
                if (!nr) { oom = 1; break; }
                refs = nr;
                rcap = nc;
            }
            refs[nrefs++] = (ValidateRef){
                .kf_idx = (uint32_t)slot,
                .sid = entry->stream_id,
                .fid = entry->file_id,
                .off = entry->offset,
            };
        }
        if (oom) {
            free(refs);
            /* Fallback to the old per-record path on allocation failure. */
            invalid = 0;
            for (size_t slot = 0; slot < kh.capacity; slot++) {
                SlotcaskKfEntry *entry = &kh.map[slot];
                if (__atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE) != 1)
                    continue;
                int bad = entry->stream_id >= db->num_streams;
                SlotcaskSegHandle sh = { .slot = -1, .fd = -1 };
                if (!bad) {
                    char seg_path[PATH_MAX];
                    seg_path_for(seg_path, db->data_dir, entry->stream_id,
                                 entry->file_id);
                    if (segcache_acquire(&sh, seg_path, 0, 0) != 0)
                        bad = 1;
                    else if (!validate_live_ref_at(db, &sh, entry))
                        bad = 1;
                }
                if (sh.slot >= 0 || sh.fd >= 0) segcache_release(&sh);
                if (bad) invalid++;
            }
            kfcache_release(&kh);
            *out_invalid += invalid;
            continue;
        }
        if (nrefs > 1)
            qsort(refs, nrefs, sizeof(*refs), validate_ref_cmp);
        SlotcaskSegHandle sh = { .slot = -1, .fd = -1 };
        int held_sid = -1, held_fid = -1, seg_ok = 0;
        for (size_t i = 0; i < nrefs; i++) {
            ValidateRef *r = &refs[i];
            if ((int)r->sid != held_sid || (int)r->fid != held_fid) {
                if (sh.slot >= 0 || sh.fd >= 0) segcache_release(&sh);
                sh.slot = -1; sh.fd = -1; sh.map = NULL; sh.map_size = 0;
                char seg_path[PATH_MAX];
                seg_path_for(seg_path, db->data_dir, r->sid, r->fid);
                seg_ok = (segcache_acquire(&sh, seg_path, 0, 0) == 0);
                held_sid = (int)r->sid;
                held_fid = (int)r->fid;
            }
            if (!seg_ok || !validate_live_ref_at(db, &sh,
                                                 &kh.map[r->kf_idx]))
                invalid++;
        }
        if (sh.slot >= 0 || sh.fd >= 0) segcache_release(&sh);
        free(refs);
        kfcache_release(&kh);
        *out_invalid += invalid;
    }
    return *out_invalid == 0 ? 0 : 1;
}

/* ============================================================ Query primitives
 *
 * Phase 3A: walk_live + lookup_by_hash. Both feed the query layer's scan
 * primitives (find/count/aggregate/keys/fetch + index-driven access).
 */

/* Walk one keyfile shard. For each flag=1 entry, follow the pointer to the
   segment, hold the segcache rdlock, invoke cb. cb returning 1 stops. */
/* Per-record reference used by walk_one_shard's batched scan. */
typedef struct {
    uint32_t kf_idx;     /* index into kf array (for hash + flag verify) */
    uint8_t  sid;
    uint16_t fid;
    uint32_t offset;
} WalkRecRef;

static int walk_recref_cmp(const void *a, const void *b) {
    const WalkRecRef *ra = a, *rb = b;
    if (ra->sid != rb->sid) return (int)ra->sid - (int)rb->sid;
    if (ra->fid != rb->fid) return (int)ra->fid - (int)rb->fid;
    if (ra->offset < rb->offset) return -1;
    if (ra->offset > rb->offset) return 1;
    return 0;
}

static int walk_one_shard_inner(SlotcaskDb *db, int kf_shard_id,
                                 SlotcaskScanCb cb, void *ctx,
                                 int *stop_flag);

static int walk_one_shard(SlotcaskDb *db, int kf_shard_id,
                          SlotcaskScanCb cb, void *ctx) {
    return walk_one_shard_inner(db, kf_shard_id, cb, ctx, NULL);
}

static int walk_one_shard_inner(SlotcaskDb *db, int kf_shard_id,
                                 SlotcaskScanCb cb, void *ctx,
                                 int *stop_flag) {
    /* Cheap stop check before any allocation — early-exit queries
       (limit-bounded find, etc.) win the most from this. */
    if (stop_flag && __atomic_load_n(stop_flag, __ATOMIC_ACQUIRE)) return 0;

    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, kf_shard_id);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0) return -1;

    /* Cold-walk readahead hint: pass 1 reads the entire kf shard
       sequentially (slot 0..cap). The default kernel heuristic faults
       4-8 KB at a time; MADV_SEQUENTIAL switches to 128 KB+ readahead
       I/Os so a cold 100-300 MB kf shard streams in instead of stalling
       on per-page disk seeks. Restored to MADV_NORMAL on every exit so
       concurrent point lookups against the same cached kf (via the kf
       cache LRU) don't pay readahead they don't want. Mirrors the btree
       MADV_SEQUENTIAL fix that won 10× cold on sum/avg in PR #33. */
    int kf_set_seq = (kh.hdr && kh.map_size > 0 &&
                      madvise(kh.hdr, kh.map_size, MADV_SEQUENTIAL) == 0);

    size_t cap = kh.capacity;
    SlotcaskKfEntry *kf = kh.map;

    /* Size the refs buffer by live count (= header.total - header.deleted),
       not full slot capacity. For typical data the live count is tiny
       compared to cap (e.g., 15K live in a 256K-slot shard at low load),
       so this saves ~16× memory + the kernel page-fault tail. */
    size_t alloc_n = cap;
    if (kh.hdr) {
        uint64_t live = kh.hdr->total > kh.hdr->deleted
                          ? kh.hdr->total - kh.hdr->deleted : 0;
        if (live > 0 && live < (uint64_t)cap) alloc_n = (size_t)live;
    }

    /* Pass 1: collect live entries' (sid, fid, offset) refs. */
    WalkRecRef *refs = malloc(alloc_n * sizeof(WalkRecRef));
    if (!refs) {
        /* Allocation failure → fall back to per-record acquire. Slower
           but correct. */
        int stop = 0;
        for (size_t i = 0; i < cap && !stop; i++) {
            SlotcaskKfEntry *e = &kf[i];
            uint8_t flag = __atomic_load_n(&e->flag, __ATOMIC_ACQUIRE);
            if (flag != 1) continue;
            char seg_path[PATH_MAX];
            seg_path_for(seg_path, db->data_dir, e->stream_id, e->file_id);
            SlotcaskSegHandle sh;
            errno = 0;
            if (segcache_acquire(&sh, seg_path, 0, 0) != 0) {
                /* Never a shorter walk: the caller would take it as data. */
                if (!errno) errno = EIO;
                stop = -1;
                break;
            }
            const uint8_t *rec = sh.map + e->offset;
            if (seg_rec_live_with_hash(rec, e->hash)) {
                uint16_t klen = seg_rec_klen(rec);
                uint32_t vlen = seg_rec_vlen(rec);
                if (cb(e->hash, rec + 24, klen, rec + 24 + klen, vlen, rec[19], ctx) != 0)
                    stop = 1;
            }
            segcache_release(&sh);
        }
        int err = errno;
        if (kf_set_seq) madvise(kh.hdr, kh.map_size, MADV_NORMAL);
        kfcache_release(&kh);
        errno = err;
        return stop;
    }
    size_t nrefs = 0;
    int sf_check = 0;
    for (size_t i = 0; i < cap; i++) {
        /* Periodic stop_flag check so concurrent workers' early-exit
           propagates: another shard finds enough matches and sets the
           shared flag, this worker bails without finishing pass 1.
           Check every 256 iterations (was 4096) — at 256K-slot kf shards
           the old cadence let a worker finish 4096 wasted slot-probes
           after another shard already collected the limit, adding ~5-7ms
           to limit-bound queries (KEYS first 100, FIND limit 10). The
           atomic_load is cheap (~1ns) and amortised across 256 iters. */
        if (stop_flag && (++sf_check & 0xFF) == 0 &&
            __atomic_load_n(stop_flag, __ATOMIC_ACQUIRE)) {
            free(refs);
            if (kf_set_seq) madvise(kh.hdr, kh.map_size, MADV_NORMAL);
            kfcache_release(&kh);
            return 0;
        }
        SlotcaskKfEntry *e = &kf[i];
        uint8_t flag = __atomic_load_n(&e->flag, __ATOMIC_ACQUIRE);
        if (flag != 1) continue;
        /* live count is a stat snapshot; concurrent inserts can grow it
           past alloc_n. Bound writes to alloc_n; surplus entries fall
           back to the un-batched per-record acquire loop below. */
        if (nrefs >= alloc_n) {
            /* Edge case: more live entries than the header reported.
               Walk the remaining slots inline (slow path) so correctness
               isn't tied to the live-count snapshot. */
            for (; i < cap; i++) {
                e = &kf[i];
                flag = __atomic_load_n(&e->flag, __ATOMIC_ACQUIRE);
                if (flag != 1) continue;
                /* Grow BEFORE writing — entering this slow path means
                   nrefs == alloc_n already, so the previous "write
                   then check" order overran refs[alloc_n] by one
                   element on the first iteration (Coverity CID 1693842).
                   Bound = max(nrefs+1, alloc_n + remaining slots) so
                   we can comfortably hold every remaining live entry
                   without re-growing. */
                if (nrefs >= alloc_n) {
                    size_t new_n = alloc_n + (cap - i) + 1;
                    WalkRecRef *grown = realloc(refs, new_n * sizeof(WalkRecRef));
                    if (!grown) goto done_collect;
                    refs = grown;
                    alloc_n = new_n;
                }
                refs[nrefs].kf_idx = (uint32_t)i;
                refs[nrefs].sid    = e->stream_id;
                refs[nrefs].fid    = e->file_id;
                refs[nrefs].offset = e->offset;
                nrefs++;
            }
            break;
        }
        refs[nrefs].kf_idx = (uint32_t)i;
        refs[nrefs].sid    = e->stream_id;
        refs[nrefs].fid    = e->file_id;
        refs[nrefs].offset = e->offset;
        nrefs++;
    }
done_collect:
    ;

    /* Pass 2: sort by (sid, fid, offset). Same-segment entries become
       consecutive so we acquire/release each segment once instead of N
       times — replaces ~N calls into the segcache (each contending on
       g_segcache_lock) with ~num_segments calls. The sort cost
       (n log n × ~30 ns) is dwarfed by the lock-acquire savings. */
    qsort(refs, nrefs, sizeof(WalkRecRef), walk_recref_cmp);

    /* Pass 3: walk sorted refs, holding one segment handle across runs
       of records sharing (sid, fid). */
    int stop = 0;
    SlotcaskSegHandle sh = { .slot = -1 };
    int held_sid = -1, held_fid = -1;
    int sf_check2 = 0;
    for (size_t i = 0; i < nrefs && !stop; i++) {
        /* Periodic shared-stop check propagates one worker's early-exit
           (e.g., limit-bounded find finding its 10th match) to siblings. */
        if (stop_flag && (++sf_check2 & 0xFF) == 0 &&
            __atomic_load_n(stop_flag, __ATOMIC_ACQUIRE)) {
            stop = 1; break;
        }
        WalkRecRef *r = &refs[i];
        if ((int)r->sid != held_sid || (int)r->fid != held_fid) {
            if (sh.slot >= 0 || sh.fd >= 0) segcache_release(&sh);
            sh.slot = -1; sh.fd = -1;
            char seg_path[PATH_MAX];
            seg_path_for(seg_path, db->data_dir, r->sid, r->fid);
            errno = 0;
            if (segcache_acquire(&sh, seg_path, 0, 0) != 0) {
                if (!errno) errno = EIO;
                sh.slot = -1; sh.fd = -1;
                stop = -1;
                break;
            }
            held_sid = r->sid;
            held_fid = r->fid;
            /* Prefetch hint for the run we're about to walk: refs are
               sorted by (sid, fid, offset), so the next consecutive
               refs with the same (sid, fid) cover a known byte range
               in this segment. madvise(WILLNEED) tells the kernel to
               start reading those pages from disk before we touch
               them — turns synchronous page faults during the walk
               into background prefetches. Cold-cache full scans at
               25M+ benefit most (3-10× win in our bench when the
               working set exceeds page cache). */
            uint32_t lo = r->offset;
            uint32_t hi = r->offset;
            for (size_t j = i + 1; j < nrefs; j++) {
                if (refs[j].sid != r->sid || refs[j].fid != r->fid) break;
                if (refs[j].offset > hi) hi = refs[j].offset;
            }
            /* Round to page boundary at the low end; pad slot_size at
               the high end so the last record's bytes are included. */
            size_t pg = 4096;
            uintptr_t lo_aligned = (uintptr_t)(sh.map + lo) & ~(uintptr_t)(pg - 1);
            uintptr_t hi_aligned = ((uintptr_t)(sh.map + hi) + (size_t)db->slot_size + pg - 1)
                                    & ~(uintptr_t)(pg - 1);
            if (hi_aligned > lo_aligned)
                madvise((void *)lo_aligned, hi_aligned - lo_aligned, MADV_WILLNEED);
        }
        SlotcaskKfEntry *e = &kf[r->kf_idx];
        const uint8_t *rec = sh.map + r->offset;
        if (!seg_rec_live_with_hash(rec, e->hash)) {
            /* Stale-pointer race: another writer repointed mid-walk. */
            continue;
        }
        uint16_t klen = seg_rec_klen(rec);
        uint32_t vlen = seg_rec_vlen(rec);
        if (cb(e->hash, rec + 24, klen, rec + 24 + klen, vlen, rec[19], ctx) != 0)
            stop = 1;
    }
    int err = errno;
    if (sh.slot >= 0 || sh.fd >= 0) segcache_release(&sh);
    free(refs);
    if (kf_set_seq) madvise(kh.hdr, kh.map_size, MADV_NORMAL);
    kfcache_release(&kh);
    errno = err;
    return stop;
}

int slotcask_walk_live(SlotcaskDb *db, SlotcaskScanCb cb, void *ctx) {
    if (!db || !cb) return -1;
    /* Sequential walk. Parallelism is the engine's job (it knows about
       thread-local output streams and other engine-side state); the
       storage primitive just exposes a per-shard walker. See
       slotcask_walk_one_shard for the per-shard entry point used by the
       engine's parallel scan_shards_v2. */
    for (int s = 0; s < db->num_shards; s++) {
        int rc = walk_one_shard(db, s, cb, ctx);
        if (rc < 0) return -1;
        if (rc > 0) break;
    }
    return 0;
}

/* Walk one kf shard's live entries into `cb`. Same semantics as
   slotcask_walk_live but scoped to a single shard so the engine can
   parallelise across shards (with g_out propagation, etc.). The shared
   `stop_flag` (uint8_t in caller's scope) preserves the early-cb-return
   semantics across parallel workers. */
int slotcask_walk_one_shard(SlotcaskDb *db, int kf_shard_id,
                             SlotcaskScanCb cb, void *ctx,
                             int *stop_flag) {
    if (!db || !cb || kf_shard_id < 0 || kf_shard_id >= db->num_shards)
        return -1;
    return walk_one_shard_inner(db, kf_shard_id, cb, ctx, stop_flag);
}

/* ============================================================ Kf-driven live scan
 *
 * Query-side full-scan bridge: one worker owns one Kf shard read handle,
 * snapshots that shard's live (stream,file,offset,hash) addresses, then
 * fetches/validates exactly those frozen locations before releasing the
 * handle. While the reader is held no mutation window on the shard can
 * run its apply/publish steps, so the fetched bytes cannot change under
 * the scan — the per-shard pre-or-post contract. This replaces raw
 * segment-flag enumeration as the source of truth for queries; raw
 * segment O_DIRECT scans remain maintenance-only under objlock_wrlock.
 */
static int kf_shard_acquire(SlotcaskKfHandle *kh, const SlotcaskDb *db,
                            int kf_shard_id, int writer) {
    char path[PATH_MAX];
    slotcask_kf_path(path, sizeof(path), db->data_dir, kf_shard_id);
    return kfcache_acquire(kh, path, db->slots_per_shard, writer);
}

typedef struct {
    uint8_t  stream_id;
    uint16_t file_id;
    uint32_t offset;
    uint8_t  hash[16];
} KfLiveAddress;

static int collect_live_kf_addresses_locked(SlotcaskDb *db,
                                            const SlotcaskKfHandle *kh,
                                            KfLiveAddress **out,
                                            size_t *nout) {
    KfLiveAddress *v = NULL;
    size_t n = 0, cap = 0;
    (void)db;

    for (size_t s = 0; s < kh->capacity; s++) {
        const SlotcaskKfEntry *e = &kh->map[s];
        if (__atomic_load_n(&e->flag, __ATOMIC_ACQUIRE) != 1) continue;
        if (n == cap) {
            size_t ncap = cap ? cap * 2 : 256;
            KfLiveAddress *nv = realloc(v, ncap * sizeof(*nv));
            if (!nv) { free(v); return -1; }
            v = nv; cap = ncap;
        }
        memcpy(v[n].hash, e->hash, 16);
        v[n].stream_id = e->stream_id;
        v[n].file_id   = e->file_id;
        v[n].offset    = e->offset;
        n++;
    }
    *out = v;
    *nout = n;
    return 0;
}

static int kf_live_addr_cmp(const void *a, const void *b) {
    const KfLiveAddress *x = a, *y = b;
    if (x->stream_id != y->stream_id) return x->stream_id < y->stream_id ? -1 : 1;
    if (x->file_id   != y->file_id)   return x->file_id   < y->file_id   ? -1 : 1;
    if (x->offset    != y->offset)    return x->offset    < y->offset    ? -1 : 1;
    return 0;
}

#ifdef TEST_BUILD
static void (*g_walk_pause_fn)(void *);
static void *g_walk_pause_ctx;
_Atomic int g_shard_test_fail_walk_list;   /* one-shot */

void shard_db_test_set_walk_pause_hook(void (*fn)(void *), void *ctx) {
    g_walk_pause_fn = fn;
    g_walk_pause_ctx = ctx;
}
#endif

/* One kf shard of a paced walk. Returns 0 done, 1 stopped by cb, -1 error. */
static int walk_shard_paced(SlotcaskDb *db, int kf_shard, SlotcaskScanCb cb,
                            int (*flush)(void *), void *ctx) {
    SlotcaskKfHandle kh;
    if (kf_shard_acquire(&kh, db, kf_shard, 0) != 0) return -1;

    /* The shard's addresses in segment order; without memory for the list,
       walk the slots themselves. Both stay valid across a pause because the
       old files do not change. */
    KfLiveAddress *live = NULL;
    size_t nlive = 0;
    int listed = collect_live_kf_addresses_locked(db, &kh, &live, &nlive) == 0;
#ifdef TEST_BUILD
    if (atomic_exchange(&g_shard_test_fail_walk_list, 0)) {
        free(live);
        live = NULL;
        listed = 0;
    }
#endif
    if (listed && nlive > 0) qsort(live, nlive, sizeof(*live), kf_live_addr_cmp);

    SlotcaskSegHandle sh;
    int held = 0, held_sid = 0, held_fid = 0, rc = 0, err = 0;
    size_t count = listed ? nlive : kh.capacity;
    for (size_t i = 0; i < count; i++) {
        KfLiveAddress a;
        if (listed) {
            a = live[i];
        } else {
            const SlotcaskKfEntry *e = &kh.map[i];
            if (__atomic_load_n(&e->flag, __ATOMIC_ACQUIRE) != 1) continue;
            memcpy(a.hash, e->hash, 16);
            a.stream_id = e->stream_id;
            a.file_id = e->file_id;
            a.offset = e->offset;
        }
        if (!held || held_sid != a.stream_id || held_fid != a.file_id) {
            if (held) segcache_release(&sh);
            held = 0;
            char path[PATH_MAX];
            seg_path_for(path, db->data_dir, a.stream_id, a.file_id);
            if (segcache_acquire(&sh, path, 0, 0) != 0) {
                rc = -1;
                err = errno ? errno : EIO;
                break;
            }
            held = 1;
            held_sid = a.stream_id;
            held_fid = a.file_id;
        }
        if (!seg_rec_extent_ok(sh.map, sh.map_size, a.offset)) {
            rc = -1;
            err = EILSEQ;
            break;
        }
        const uint8_t *rec = sh.map + a.offset;
        if (!seg_rec_live_with_hash(rec, a.hash)) continue;
        uint16_t klen = seg_rec_klen(rec);
        uint32_t vlen = seg_rec_vlen(rec);
        int r = cb(a.hash, rec + 24, klen, rec + 24 + klen, vlen, rec[19], ctx);
        if (r == 0) continue;
        if (r != 2) { rc = 1; break; }

        /* Write out with nothing held, then take the shard again. */
        segcache_release(&sh);
        held = 0;
        kfcache_release(&kh);
#ifdef TEST_BUILD
        if (g_walk_pause_fn) g_walk_pause_fn(g_walk_pause_ctx);
#endif
        if (flush(ctx) != 0) {
            err = errno ? errno : EIO;
            free(live);
            errno = err;
            return -1;
        }
        if (kf_shard_acquire(&kh, db, kf_shard, 0) != 0) {
            err = errno ? errno : EIO;
            free(live);
            errno = err;
            return -1;
        }
    }
    if (held) segcache_release(&sh);
    kfcache_release(&kh);
    free(live);
    if (rc < 0) errno = err;
    return rc;
}

int slotcask_walk_live_paced(SlotcaskDb *db, SlotcaskScanCb cb,
                             int (*flush)(void *ctx), void *ctx) {
    if (!db || !cb || !flush) { errno = EINVAL; return -1; }
    for (int s = 0; s < db->num_shards; s++) {
        int rc = walk_shard_paced(db, s, cb, flush, ctx);
        if (rc < 0) return -1;
        if (rc == 1) break;
    }
    return 0;
}

int slotcask_kf_shard_live_hashes(SlotcaskDb *db, int kf_shard,
                                  uint8_t (**hashes)[16], size_t *n) {
    SlotcaskKfHandle kh;
    KfLiveAddress *live = NULL;
    size_t nlive = 0;
    *hashes = NULL;
    *n = 0;
    if (kf_shard_acquire(&kh, db, kf_shard, 0) != 0) return -1;
    int rc = collect_live_kf_addresses_locked(db, &kh, &live, &nlive);
    kfcache_release(&kh);
    if (rc != 0) { errno = ENOMEM; return -1; }
    if (nlive == 0) { free(live); return 0; }
    qsort(live, nlive, sizeof(*live), kf_live_addr_cmp);   /* segment order */
    uint8_t (*v)[16] = malloc(nlive * sizeof(*v));
    if (!v) { free(live); errno = ENOMEM; return -1; }
    for (size_t i = 0; i < nlive; i++) memcpy(v[i], live[i].hash, 16);
    free(live);
    *hashes = v;
    *n = nlive;
    return 0;
}

/* Accepts a segment record only when its header hash matches the live Kf
   address that named it; anything else (torn/stale/reused slot) is skipped.
   Runs entirely under the shard read handle plus one segcache handle per
   segment file. */
static int fetch_live_addresses_grouped_locked(SlotcaskDb *db,
                                               const SlotcaskKfHandle *kh,
                                               KfLiveAddress *live, size_t nlive,
                                               SlotcaskScanCb cb, void *ctx,
                                               _Atomic int *stop) {
    (void)kh;
    if (nlive > 0)             /* zero-live shards have a NULL vector */
        qsort(live, nlive, sizeof(*live), kf_live_addr_cmp);

    size_t i = 0;
    while (i < nlive) {
        if (stop && atomic_load_explicit(stop, memory_order_acquire)) return 0;
        size_t j = i + 1;
        while (j < nlive && live[j].stream_id == live[i].stream_id &&
               live[j].file_id == live[i].file_id)
            j++;
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, live[i].stream_id, live[i].file_id);
        SlotcaskSegHandle h;
        if (segcache_acquire(&h, path, 0, 0) != 0) return -1;
        for (size_t k = i; k < j; k++) {
            if (!seg_rec_extent_ok(h.map, h.map_size, live[k].offset)) {
                segcache_release(&h);
                errno = EILSEQ;
                return -1;
            }
            const uint8_t *rec = h.map + live[k].offset;
            if (__atomic_load_n(&rec[18], __ATOMIC_ACQUIRE) != 1) continue;
            if (memcmp(rec, live[k].hash, 16) != 0) continue;
            uint16_t klen = seg_rec_klen(rec);
            uint32_t vlen = seg_rec_vlen(rec);
            if (cb(live[k].hash, rec + 24, klen,
                   rec + 24 + klen, vlen, rec[19], ctx) != 0) {
                segcache_release(&h);
                if (stop) atomic_store_explicit(stop, 1, memory_order_release);
                return 0;
            }
        }
        segcache_release(&h);
        i = j;
    }
    return 0;
}

typedef struct {
    SlotcaskDb *db;
    int kf_shard_id;
    SlotcaskScanCb cb;
    void *ctx;
    _Atomic int *stop;
    int rc;
} KfLiveScanWork;

static void *slotcask_scan_live_kf_worker(void *raw) {
    KfLiveScanWork *w = raw;
    SlotcaskKfHandle kh;
    KfLiveAddress *live = NULL;
    size_t nlive = 0;

    if (kf_shard_acquire(&kh, w->db, w->kf_shard_id, 0) != 0)
        goto failed;
    if (collect_live_kf_addresses_locked(w->db, &kh, &live, &nlive) != 0)
        goto release_kf;
    if (fetch_live_addresses_grouped_locked(w->db, &kh, live, nlive,
                                            w->cb, w->ctx, w->stop) != 0)
        goto release_kf;
    kfcache_release(&kh);
    free(live);
    return NULL;

release_kf:
    kfcache_release(&kh);
failed:
    free(live);
    w->rc = -1;
    if (w->stop) atomic_store_explicit(w->stop, 1, memory_order_release);
    return NULL;
}

/* Single-shard form: the caller (query bridge) owns the parallel fan-out
   so it can also set per-worker thread state (g_out). Returns 0 on
   success, -1 on failure (and sets *stop_flag when non-NULL). */
int slotcask_scan_live_kf_one(SlotcaskDb *db, int kf_shard_id,
                              SlotcaskScanCb cb, void *ctx,
                              int *stop_flag) {
    if (!db || !cb || kf_shard_id < 0 || kf_shard_id >= db->num_shards)
        return -1;
    KfLiveScanWork w = {
        .db = db, .kf_shard_id = kf_shard_id, .cb = cb, .ctx = ctx,
        .stop = (_Atomic int *)stop_flag, .rc = 0,
    };
    slotcask_scan_live_kf_worker(&w);
    return w.rc;
}

/* 1 = the segment is gone or shorter than a segment, so its records are lost
   for good. 0 = anything else, including a failed stat. Decided from the file,
   not from the open's errno. */
static int seg_file_lost(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return errno == ENOENT;
    return S_ISREG(st.st_mode) && (size_t)st.st_size < slotcask_seg_max_bytes();
}

#define SEG_LOST_LOGGED_MAX 8

/* Slot-aware walker: iterates kf entries in slot order, calling cb per
   live entry with the slot index alongside the usual (hash, key, value).
   Used by the bitmap-index reindex path. Single-threaded — no fan-out;
   reindex callers typically already parallel_for over shards externally. */
int slotcask_walk_one_shard_slots_locked(SlotcaskDb *db, int kf_shard_id,
                                          const SlotcaskKfHandle *kh,
                                          SlotcaskScanSlotCb cb, void *ctx) {
    if (!db || !kh || !kh->map || !cb ||
        kf_shard_id < 0 || kf_shard_id >= db->num_shards)
        return -1;

    int rc = 0;
    uint64_t lost[SEG_LOST_LOGGED_MAX];
    int n_lost = 0;
    for (size_t s = 0; s < kh->capacity; s++) {
        SlotcaskKfEntry *e = &kh->map[s];
        if (e->flag != 1) continue;
        /* read_record_value verifies the key matches; for reindex we
           trust the kf entry's pointer (kf is authoritative), so pass
           the kf entry's known-good record header. We need the key to
           call read_record_value, so we read the seg's key-prefix
           first via a small inline buffer. */
        uint8_t *vbuf = NULL;
        size_t   vlen = 0;
        /* The seg record header is 24B: 16B hash + 2B klen + 1B flag +
           1B reserved + 4B vlen. The key starts at offset+24. We read
           klen first, then call read_record_value with the in-seg key
           bytes. To avoid that two-step, lean on segcache_acquire +
           direct mmap read for simplicity. */
        char path[PATH_MAX];
        seg_path_for(path, db->data_dir, e->stream_id, e->file_id);
        SlotcaskSegHandle h;
        errno = 0;
        if (segcache_acquire(&h, path, 0, 0) != 0) {
            int err = errno ? errno : EIO;
            if (seg_file_lost(path)) {
                /* Failing here would refuse startup over records that can
                   never come back. Say so once per segment and go on. */
                uint64_t id = ((uint64_t)e->stream_id << 32) | e->file_id;
                int seen = 0;
                for (int i = 0; i < n_lost; i++) seen |= lost[i] == id;
                if (!seen && n_lost < SEG_LOST_LOGGED_MAX) {
                    lost[n_lost++] = id;
                    LOG_ERROR(LOG_SUB_SLOTCASK, "SEG_RECORDS_LOST path=%s "
                              "kf_shard=%d errno=%d: left out of the bitmap",
                              path, kf_shard_id, err);
                }
                continue;
            }
            errno = err;
            rc = -1;
            break;
        }
        const uint8_t *base = (const uint8_t *)h.map + (size_t)e->offset;
        if ((size_t)e->offset + 24 > h.map_size) { segcache_release(&h); continue; }
        uint16_t klen_be = (uint16_t)base[16] | ((uint16_t)base[17] << 8);
        uint32_t vlen_be = (uint32_t)base[20] | ((uint32_t)base[21] << 8)
                         | ((uint32_t)base[22] << 16) | ((uint32_t)base[23] << 24);
        if ((size_t)e->offset + 24 + klen_be + vlen_be > h.map_size) {
            segcache_release(&h); continue;
        }
        const uint8_t *key_p = base + 24;
        const uint8_t *val_p = base + 24 + klen_be;
        int crc = cb((uint32_t)s, e->hash, key_p, klen_be, val_p, vlen_be,
                     base[19], ctx);
        segcache_release(&h);
        (void)vbuf; (void)vlen;
        if (crc != 0) { rc = crc; break; }
    }

    return rc;
}

/* Count-only variant — sums live kf entries (flag=1) across every kf
   shard without touching the segcache. Pure mmap reads of 24-byte kf
   entries. Avoids a segcache_acquire + value memcpy per record (1M
   records: ~5ms instead of ~270ms with a full walk). */
int64_t slotcask_count_live(SlotcaskDb *db) {
    if (!db) return 0;
    int64_t total = 0;
    for (int s = 0; s < db->num_shards; s++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, s);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0) continue;
        size_t cap = kh.capacity;
        SlotcaskKfEntry *kf = kh.map;
        for (size_t i = 0; i < cap; i++) {
            uint8_t flag = __atomic_load_n(&kf[i].flag, __ATOMIC_ACQUIRE);
            if (flag == 1) total++;
        }
        kfcache_release(&kh);
    }
    return total;
}

/* Shared scan body for slotcask_lookup_by_hash / _try — kh must already
   be acquired (reader) by the caller, who also releases it. segcache
   stays blocking in both callers: segcache_acquire call sites are
   confined to slotcask.c/storage.c and never nest under a btree_* call,
   so it isn't part of the kfcache<->bt_cache inversion this function's
   nonblocking sibling exists to avoid. */
static int slotcask_lookup_scan_kf(SlotcaskDb *db, const uint8_t hash16[16],
                                    SlotcaskKfHandle *kh,
                                    SlotcaskScanCb cb, void *ctx) {
    size_t cap = kh->capacity;
    SlotcaskKfEntry *kf = kh->map;
    size_t start = kf_slot_for(hash16, cap);
    int stop = 0;
    for (size_t i = 0; i < cap && !stop; i++) {
        size_t slot = (start + i) % cap;
        SlotcaskKfEntry *e = &kf[slot];
        uint8_t flag = __atomic_load_n(&e->flag, __ATOMIC_ACQUIRE);
        if (flag == 0) break;                      /* probe end */
        if (flag != 1) continue;                    /* tombstone */
        if (memcmp(e->hash, hash16, 16) != 0) continue;

        char seg_path[PATH_MAX];
        seg_path_for(seg_path, db->data_dir, e->stream_id, e->file_id);
        SlotcaskSegHandle sh;
        errno = 0;
        if (segcache_acquire(&sh, seg_path, 0, 0) != 0) {
            if (!errno) errno = EIO;
            return -1;
        }
        if (!seg_rec_extent_ok(sh.map, sh.map_size, e->offset)) {
            segcache_release(&sh);
            errno = EILSEQ;
            return -1;
        }
        const uint8_t *rec = sh.map + e->offset;
        if (!seg_rec_live_with_hash(rec, hash16)) {
            segcache_release(&sh);
            continue;
        }
        uint16_t klen = seg_rec_klen(rec);
        uint32_t vlen = seg_rec_vlen(rec);
        const uint8_t *key   = rec + 24;
        const uint8_t *value = rec + 24 + klen;
        if (cb(e->hash, key, klen, value, vlen, rec[19], ctx) != 0) stop = 1;
        segcache_release(&sh);
    }
    return 0;
}

/* -1 error, 0 probe complete, 1 callback requested stop. */
int slotcask_guard_lookup(SlotcaskDb *db, const uint8_t hash16[16],
                          SlotcaskScanCb cb, void *ctx) {
    int sid = shard_for_hash(hash16, db->num_shards);
    char path[PATH_MAX]; kf_path_for(path, db->data_dir, sid);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, path, db->slots_per_shard, 0) != 0) return -1;
    int rc = 0;
    size_t start = kf_slot_for(hash16, kh.capacity);
    for (size_t i = 0; i < kh.capacity; i++) {
        SlotcaskKfEntry *e = &kh.map[(start + i) % kh.capacity];
        uint8_t flag = __atomic_load_n(&e->flag, __ATOMIC_ACQUIRE);
        if (!flag) break;
        if (flag == 2) continue;
        if (flag != 1) { rc = -1; break; }
        if (memcmp(e->hash, hash16, 16)) continue;
        if (e->stream_id >= db->num_streams) { rc = -1; break; }
        char segpath[PATH_MAX];
        seg_path_for(segpath, db->data_dir, e->stream_id, e->file_id);
        SlotcaskSegHandle sh = { .slot = -1, .fd = -1 };
        if (segcache_acquire(&sh, segpath, 0, 0) != 0) { rc = -1; break; }
        if (e->offset > sh.map_size || sh.map_size - e->offset < 24) rc = -1;
        else {
            const uint8_t *rec = sh.map + e->offset;
            uint16_t klen = seg_rec_klen(rec);
            uint32_t vlen = seg_rec_vlen(rec);
            size_t padded = slotcask_record_size_varlen(klen, vlen);
            if (24u + (size_t)klen + vlen > (size_t)db->slot_size ||
                padded > (size_t)db->slot_size ||
                padded > sh.map_size - e->offset ||
                !seg_rec_live_with_hash(rec, hash16)) rc = -1;
            else if (cb(hash16, rec + 24, klen, rec + 24 + klen,
                         vlen, rec[19], ctx)) rc = 1;
        }
        segcache_release(&sh);
        if (rc) break;
    }
    kfcache_release(&kh);
    return rc;
}

int slotcask_lookup_by_hash(SlotcaskDb *db, const uint8_t hash16[16],
                            SlotcaskScanCb cb, void *ctx) {
    if (!db || !cb) return -1;
    int sid_kf = shard_for_hash(hash16, db->num_shards);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, sid_kf);
    SlotcaskKfHandle kh;
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[sid_kf] : NULL;
    if (kfcache_acquire_direct(&kh, kf_ref, kf_path, db->slots_per_shard,
                               db, sid_kf) != 0) return -1;
    int src = slotcask_lookup_scan_kf(db, hash16, &kh, cb, ctx);
    int serr = errno;
    kfcache_release(&kh);
    if (src != 0) { errno = serr; return -1; }
    return 0;
}

/* Non-blocking counterpart used by btree_idx_walk_ordered's vulnerable
   callbacks (order_index_walk_cb, composite_prefix_cb, cursor_find_cb):
   they hold every open index shard's bt_cache rdlock for the k-way
   merge's lifetime and must not then block on this hash's kfcache rdlock.
   Returns 0 (scan ran), 1 (kf acquire failed), or 2 (would block). */
int slotcask_lookup_by_hash_try(SlotcaskDb *db, const uint8_t hash16[16],
                                SlotcaskScanCb cb, void *ctx) {
    if (!db || !cb) return 1;
    int sid_kf = shard_for_hash(hash16, db->num_shards);
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, sid_kf);
    SlotcaskKfHandle kh;
    SlotRef *kf_ref = (db->kf_slot_refs) ? &db->kf_slot_refs[sid_kf] : NULL;
    if (kfcache_try_acquire_direct(&kh, kf_ref, kf_path, db->slots_per_shard,
                                   db, sid_kf) != 0)
        return (errno == EBUSY) ? 2 : -1;
    errno = 0;
    int src = slotcask_lookup_scan_kf(db, hash16, &kh, cb, ctx);
    int serr = errno;
    kfcache_release(&kh);
    errno = serr;
    if (src != 0) return -1;
    return 0;
}

/* ============================================================ Compaction
 *
 * Direction-C seg compaction. Pair-merges sparse non-active seg files within
 * a stream. Donor's live records get migrated into recipient's tombstone
 * holes (or post-watermark unused slots), kf entries are repointed at the
 * commit boundary, and the donor file is unlinked. The active seg of each
 * stream is never touched.
 *
 * Migration protocol, per batch of COMPACT_BATCH_RECORDS donor records
 * (the caller holds the object lock exclusively):
 *   1. kf lookup: keep the keys the keyfile still places in the donor, and
 *      the donor offset it names.
 *   2. copy those records into recipient holes large enough for them, then
 *      sync the recipient once. Crash here = flag=1 copies in the recipient
 *      that no kf entry names.
 *   3. kf_repoint_at_slot for each — 8B store (pwrite), the commit point.
 * After the last batch the touched kf shards are synced, then the donor is
 * unlinked. Each record takes the tightest hole that holds it; if one has
 * none, the donor is kept and its old copies are tombstoned instead.
 */

typedef struct {
    int      stream_id;
    uint32_t file_id;
    uint32_t total_slots;
    uint32_t live_count;
} SegStat;

static int seg_stat_cmp_live_asc(const void *a, const void *b) {
    const SegStat *x = (const SegStat *)a;
    const SegStat *y = (const SegStat *)b;
    if (x->live_count != y->live_count)
        return (x->live_count < y->live_count) ? -1 : 1;
    return 0;
}

/* Walk a non-active seg file; count flag==1 slots and capacity. */
/* Variable-length variant: walk records by reading headers sequentially.
   Returns -1 (leaving the output counters unset) if the scan hits an
   unrecoverable desync. The caller treats that as unknown stats and
   preserves the file rather than deleting it as empty. */
static int seg_stat_one_varlen(SlotcaskDb *db, int stream_id, uint32_t file_id,
                               uint32_t *out_live, uint32_t *out_total) {
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, stream_id, file_id);
    SlotcaskSegHandle h;
    if (segcache_acquire(&h, path, 0, 0) != 0) return -1;

    size_t file_size = h.map_size;
    uint32_t live = 0, total = 0;
    size_t off = 0;

    while (off + 24 <= file_size) {
        size_t rec_size;
        uint8_t flag;
        uint16_t klen;
        uint32_t vlen;
        int ok = seg_scan_varlen_struct_ok(h.map, file_size, off,
                                            db->slot_size, &rec_size,
                                            &flag, &klen, &vlen, NULL);
        if (ok && flag == 0 && (klen != 0 || vlen != 0) &&
            seg_scan_varlen_hash_ok(h.map, off, klen)) {
            /* Hash-verified content grave (abandoned staged payload):
               written and occupiable, so it counts toward total exactly
               like a flag=2 tombstone, but never toward live. Stepped
               over by its declared size; a failed hash is a desync and
               falls through to the resync below — never a blind step
               (uniform rule across all four scans;
               docs/plans/2026-11-17-kf-grave-frontier-fix.md, Task 3). */
            total++;
            off += rec_size;
            continue;
        }
        if (ok && flag != 0)
            ok = seg_scan_varlen_hash_ok(h.map, off, klen);
        if (!ok || flag == 0) {
            /* Zero-fill/tail header, failed hash (live/tombstone or
               content grave), or unparseable header: desync. Resync is
               bounded first, then hole-aware over the whole remainder. */
            size_t next;
            int wrc = seg_resync_graves_wide(path, h.map, file_size, off,
                                              db->slot_size, &next);
            if (wrc == 1) {
                off = next;
                continue;
            }
            if (wrc == 0) {
                if (ok && flag == 0)
                    break; /* ordinary sparse tail: nothing hash-valid ahead */
                segcache_release(&h);
                return -1;
            }
            segcache_release(&h);   /* wrc < 0: fail closed, errno preserved */
            return -1;
        }
        total++;
        if (flag == 1) live++;
        off += rec_size;
    }

    segcache_release(&h);
    *out_live = live;
    *out_total = total;
    return 0;
}

/* Filter a stream's free-pool: drop entries whose file_id matches `fid`.
   Called immediately after the donor file is unlinked so popping callers
   never see stale (file_id, offset) pairs. */
static void pool_drop_for_file(SlotcaskStream *p, uint16_t fid) {
    pthread_mutex_lock(&p->pool_lock);
    for (int b = 0; b < SLOTCASK_POOL_BUCKETS; b++) {
        size_t w = 0;
        for (size_t r = 0; r < p->free_count[b]; r++) {
            if (p->free_slots[b][r].file_id != fid)
                p->free_slots[b][w++] = p->free_slots[b][r];
        }
        p->free_count[b] = w;
    }
    pthread_mutex_unlock(&p->pool_lock);
}


/* Drop every pool entry for `fid` that overlaps one of the consumed
   ranges. Vacuum holds the exclusive object lock, so the pool is quiescent
   and can be cleaned once after a donor: a per-record scan of the full pool
   made delete-heavy compaction O(live * pool_size). Consumed ranges are
   disjoint; `rg` is sorted in place. This must not fail: the records are
   already migrated, and a range left in the pool would be handed to the
   next insert, overwriting a live record. */
typedef struct { uint32_t off, len; } PoolDropRange;   /* consumed recipient range */

static int pool_drop_range_cmp(const void *ap, const void *bp) {
    const PoolDropRange *a = ap, *b = bp;
    return (a->off > b->off) - (a->off < b->off);
}

static void pool_drop_ranges(SlotcaskStream *p, uint16_t fid,
                             PoolDropRange *rg, size_t n) {
    if (n == 0) return;
    qsort(rg, n, sizeof(*rg), pool_drop_range_cmp);
    pthread_mutex_lock(&p->pool_lock);
    for (int b = 0; b < SLOTCASK_POOL_BUCKETS; b++) {
        size_t w = 0;
        for (size_t r = 0; r < p->free_count[b]; r++) {
            SlotcaskFreeSlot *s = &p->free_slots[b][r];
            int drop = 0;
            if (s->file_id == fid) {
                size_t lo = 0, hi = n;
                while (lo < hi) {
                    size_t mid = lo + (hi - lo) / 2;
                    if (rg[mid].off < s->offset) lo = mid + 1;
                    else hi = mid;
                }
                size_t k = lo;
                if (k < n && rg[k].off < s->offset + s->capacity &&
                    s->offset < rg[k].off + rg[k].len)
                    drop = 1;
                if (!drop && k > 0 &&
                    rg[k - 1].off < s->offset + s->capacity &&
                    s->offset < rg[k - 1].off + rg[k - 1].len)
                    drop = 1;
            }
            if (drop) continue;
            p->free_slots[b][w++] = *s;
        }
        p->free_count[b] = w;
    }
    pthread_mutex_unlock(&p->pool_lock);
}

#ifdef TEST_BUILD
static _Atomic int g_test_fail_compact_range_alloc;
void slotcask_test_fail_compact_range_alloc(int from) {
    atomic_store(&g_test_fail_compact_range_alloc, from);
}
#endif

/* Free slots of the recipient currently being filled. Collected once and
   reused for every donor merged into it. Sorted by capacity so each record
   takes the tightest slot that holds it; `next` skips slots already taken
   (union-find with path halving). */
typedef struct { uint32_t cap, off; } CompactSlot;

typedef struct {
    uint32_t     fid;
    int          valid;
    CompactSlot *slots;
    uint32_t    *next;   /* count + 1 entries */
    size_t       count;
} CompactRecipient;

static int compact_slot_cmp(const void *ap, const void *bp) {
    const CompactSlot *a = ap, *b = bp;
    if (a->cap != b->cap) return a->cap < b->cap ? -1 : 1;
    return (a->off > b->off) - (a->off < b->off);
}

/* Index of the tightest free slot of at least `need` bytes, or r->count. */
static size_t compact_recipient_take(CompactRecipient *r, size_t need) {
    size_t lo = 0, hi = r->count;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        if ((size_t)r->slots[mid].cap < need) lo = mid + 1;
        else hi = mid;
    }
    while (r->next[lo] != lo) {
        r->next[lo] = r->next[r->next[lo]];
        lo = r->next[lo];
    }
    if (lo < r->count) r->next[lo] = (uint32_t)lo + 1;
    return lo;
}

static void compact_recipient_reset(CompactRecipient *r) {
    free(r->slots);
    free(r->next);
    memset(r, 0, sizeof(*r));
}

/* Records migrated per recipient sync. The order stays: record durable in
   the recipient, then keyfile repoint, then keyfile sync, then donor drop. */
#define COMPACT_BATCH_RECORDS 1024u

typedef struct {
    uint8_t  hash[16];
    size_t   key_off;     /* into VarlenCompactCtx.keys */
    size_t   kf_slot;
    uint32_t src_off;     /* donor offset the keyfile names */
    uint32_t target_off;
    uint32_t tail_len;
    uint32_t rec_size;
    uint8_t  emitted;     /* a copy is in the recipient */
    uint8_t  attempted;   /* its keyfile repoint was issued */
    uint16_t klen;
    uint16_t kfshard;
    uint8_t  live;
} CompactItem;

/* Context for varlen compact_cb. */
typedef struct {
    SlotcaskDb *db;
    int         stream_id;
    uint32_t    donor_fid;
    uint32_t    recipient_fid;
    char        recipient_path[PATH_MAX];
    const uint8_t *donor_map;
    size_t      donor_size;
    CompactRecipient *rcp;
    int         rc;
    int         err;         /* errno of the first failure */
    int         nofit;       /* some record is larger than every free slot */
    uint32_t    kf_lookup_failed; /* live records where kf lookup returned -1 */
    uint8_t    *touched_shards; /* per-kf-shard flag: a repoint landed there */
    PoolDropRange *used;     /* recipient slots consumed by this migration */
    size_t      used_count, used_cap;
    CompactItem *items;
    uint32_t   *order;       /* item indexes sorted by (kf shard, hash) */
    size_t      nitems;
    uint8_t    *keys;
    size_t      keys_len, keys_cap;
} VarlenCompactCtx;

static void varlen_compact_fail(VarlenCompactCtx *c, int e) {
    if (c->rc == 0) { c->rc = -1; c->err = e ? e : EIO; }
}

static _Thread_local const CompactItem *tls_compact_sort_items;

static int compact_order_cmp(const void *ap, const void *bp) {
    uint32_t ia = *(const uint32_t *)ap, ib = *(const uint32_t *)bp;
    const CompactItem *a = &tls_compact_sort_items[ia];
    const CompactItem *b = &tls_compact_sort_items[ib];
    if (a->kfshard != b->kfshard) return a->kfshard < b->kfshard ? -1 : 1;
    int r = memcmp(a->hash, b->hash, 16);
    if (r) return r;
    return (ia > ib) - (ia < ib);
}

/* Which batched records does the keyfile still place in the donor, and
   where? The scanned record is only the discovery key: a donor can hold a
   stale flag=1 copy of a key (an orphan of an interrupted compaction), so
   the bytes to migrate are the ones the keyfile names. */
static void varlen_compact_lookup(VarlenCompactCtx *c) {
    size_t i = 0;
    while (i < c->nitems && c->rc == 0) {
        int kfshard = c->items[c->order[i]].kfshard;
        char kfp[PATH_MAX];
        kf_path_for(kfp, c->db->data_dir, kfshard);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kfp, c->db->slots_per_shard, 1) != 0) {
            varlen_compact_fail(c, errno);
            return;
        }
        const CompactItem *prev = NULL;
        for (; i < c->nitems && c->items[c->order[i]].kfshard == kfshard; i++) {
            CompactItem *it = &c->items[c->order[i]];
            const uint8_t *key = c->keys + it->key_off;
            uint8_t cur_flag, cur_sid;
            uint16_t cur_fid;
            uint32_t cur_off;
            size_t kf_slot_idx;
            it->live = 0;
            int lr = kf_lookup_with_slot(&kh, it->hash, key, it->klen,
                                         c->db->data_dir, &cur_flag, &cur_sid,
                                         &cur_fid, &cur_off, &kf_slot_idx);
            if (lr != 0) {
                /* Lookup failed: check whether a live kf entry exists for this
                   hash. If yes, the entry's stored segment location is
                   inaccessible (file missing or corrupt) — count this as a
                   failed update so the donor is not deleted. If the hash has
                   no live entry (deleted or unknown), it is a legitimate
                   orphan and we skip silently. */
                size_t cap = kh.capacity;
                size_t kslot = kf_slot_for(it->hash, cap);
                for (size_t ki = 0; ki < cap; ki++) {
                    SlotcaskKfEntry *ke = &kh.map[kslot];
                    if (ke->flag == 0) break;
                    if (memcmp(ke->hash, it->hash, 16) == 0) {
                        if (ke->flag == 1) c->kf_lookup_failed++;
                        break;
                    }
                    kslot++;
                    if (kslot == cap) kslot = 0;
                }
                continue;
            }
            if ((int)cur_sid != c->stream_id || (uint32_t)cur_fid != c->donor_fid) {
                /* Already repointed elsewhere (legitimate orphan). That
                   repoint may be a page-cache-only one left by an earlier
                   migration of this donor that failed before its kf sync:
                   mark the shard so this run syncs it before the donor file
                   is dropped. */
                if (c->touched_shards) c->touched_shards[kfshard] = 1;
                continue;
            }
            if (prev && prev->kf_slot == kf_slot_idx) continue;  /* second copy */
            it->kf_slot = kf_slot_idx;
            it->src_off = cur_off;
            it->live = 1;
            prev = it;
        }
        kfcache_release(&kh);
    }
}

/* Copy each live item into a recipient slot, then sync the recipient once. */
static void varlen_compact_copy(VarlenCompactCtx *c) {
    CompactRecipient *r = c->rcp;
    SlotcaskSegHandle rh;
    if (segcache_acquire_cached(&rh, c->recipient_path, 0, 0) != 0) {
        varlen_compact_fail(c, errno);
        return;
    }
    size_t lo = SIZE_MAX, hi = 0;
    for (size_t i = 0; i < c->nitems; i++) {
        CompactItem *it = &c->items[i];
        if (!it->live) continue;

        size_t off = it->src_off;
        const uint8_t *src = c->donor_map + off;
        if (off > c->donor_size || c->donor_size - off < 24) {
            it->live = 0; c->kf_lookup_failed++; continue;
        }
        uint16_t klen = seg_rec_klen(src);
        uint32_t vlen = seg_rec_vlen(src);
        size_t rec_size = slotcask_record_size_varlen(klen, vlen);
        if (rec_size > (size_t)c->db->slot_size ||
            rec_size > c->donor_size - off || klen != it->klen ||
            !seg_rec_live_with_hash(src, it->hash) ||
            memcmp(src + 24, c->keys + it->key_off, klen) != 0) {
            it->live = 0; c->kf_lookup_failed++; continue;
        }

        size_t slot_idx = compact_recipient_take(r, rec_size);
        if (slot_idx == r->count) {
            /* Slot counts matched but sizes do not: this record stays in
               the donor. */
            c->nofit = 1;
            it->live = 0;
            continue;
        }
        uint32_t target_off = r->slots[slot_idx].off;
        uint32_t slot_cap = r->slots[slot_idx].cap;

        /* Record the consumed range before writing into it, so the pool
           cleanup cannot miss a slot that holds a record. */
        if (c->used_count == c->used_cap) {
            size_t nc = c->used_cap ? c->used_cap * 2 : 64;
            PoolDropRange *nu = NULL;
#ifdef TEST_BUILD
            int from = atomic_load(&g_test_fail_compact_range_alloc);
            if (!from || c->used_count + 1 < (size_t)from)
#endif
                nu = realloc(c->used, nc * sizeof(*nu));
            if (!nu) { varlen_compact_fail(c, ENOMEM); break; }
            c->used = nu;
            c->used_cap = nc;
        }
        c->used[c->used_count].off = target_off;
        c->used[c->used_count].len = (uint32_t)rec_size;
        c->used_count++;

        seg_record_emit(rh.map + target_off, (int)rec_size, it->hash,
                        src + 24, (size_t)klen, src + 24 + klen, vlen,
                        src[19]); /* preserve the donor record's generation */
        /* M-1: the consumed slot can be larger than the migrated record. Zero
           its tail (the same invariant the insert reuse path keeps: no stale
           bytes of the old tombstone past the record header) and return the
           remainder to the stream's free pool later, or that space would leak
           until a rebuild. The tail is synced with the record. */
        size_t end = (size_t)target_off + rec_size;
        it->target_off = target_off;
        it->rec_size = (uint32_t)rec_size;
        it->emitted = 1;
        it->tail_len = 0;
        if (slot_cap > (uint32_t)rec_size) {
            it->tail_len = slot_cap - (uint32_t)rec_size;
            memset(rh.map + end, 0, it->tail_len);
            end = (size_t)target_off + slot_cap;
        }
        if (target_off < lo) lo = target_off;
        if (end > hi) hi = end;
    }
    if (c->rc == 0 && hi > 0) {
        SegCacheEntry *se = &g_segcache[rh.slot];
        int src = seg_sync_begin(se);
        if (src == 0) {
            src = (durability_msync_range(rh.map, lo, hi - lo) != 0
#ifndef __linux__
                   || shard_fdatasync(rh.fd) != 0  /* msync alone does not reach the drive on macOS */
#endif
                   ) ? -1 : 0;
            seg_sync_end(se, src);
        }
        if (src != 0) varlen_compact_fail(c, errno);
    }
    segcache_release(&rh);
}

/* Point the keyfile at the (now durable) recipient copies. */
static void varlen_compact_repoint(VarlenCompactCtx *c) {
    size_t i = 0;
    while (i < c->nitems && c->rc == 0) {
        int kfshard = c->items[c->order[i]].kfshard;
        size_t end = i;
        int any = 0;
        for (; end < c->nitems && c->items[c->order[end]].kfshard == kfshard; end++)
            any |= c->items[c->order[end]].live;
        if (!any) { i = end; continue; }
        char kfp[PATH_MAX];
        kf_path_for(kfp, c->db->data_dir, kfshard);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kfp, c->db->slots_per_shard, 1) != 0) {
            varlen_compact_fail(c, errno);
            return;
        }
        for (; i < end; i++) {
            CompactItem *it = &c->items[c->order[i]];
            if (!it->live) continue;
            it->attempted = 1;
            kf_repoint_at_slot(&kh, it->kf_slot, (uint8_t)c->stream_id,
                               (uint16_t)c->recipient_fid, it->target_off);
            /* A failed pwrite left the slot naming the donor: abort before
               the donor file can be dropped. */
            int pw_err = kf_pwrite_take_err();
            if (pw_err) { varlen_compact_fail(c, pw_err); break; }
            if (c->touched_shards) c->touched_shards[kfshard] = 1;
            if (it->tail_len > 0)
                (void)pool_push_free_cap(&c->db->streams[c->stream_id],
                                         (uint16_t)c->recipient_fid,
                                         it->target_off + it->rec_size,
                                         it->tail_len, c->db->slot_size);
        }
        kfcache_release(&kh);
    }
}

/* After a failure, tombstone the recipient copies the keyfile was never
   pointed at, so they are not left looking live. Best effort: the donor is
   kept and the vacuum fails either way. */
static void varlen_compact_retire_copies(VarlenCompactCtx *c) {
    SlotcaskSegHandle rh;
    if (segcache_acquire_cached(&rh, c->recipient_path, 0, 0) != 0) return;
    for (size_t i = 0; i < c->nitems; i++) {
        const CompactItem *it = &c->items[i];
        if (!it->emitted || it->attempted) continue;
        rh.map[it->target_off + 18] = 2;
        SegCacheEntry *se = &g_segcache[rh.slot];
        if (seg_sync_begin(se) != 0) continue;
        seg_sync_end(se, durability_msync_range(rh.map, it->target_off, 24));
    }
    segcache_release(&rh);
}

static void varlen_compact_flush(VarlenCompactCtx *c) {
    if (c->rc != 0 || c->nitems == 0) return;
    for (size_t i = 0; i < c->nitems; i++) c->order[i] = (uint32_t)i;
    tls_compact_sort_items = c->items;
    qsort(c->order, c->nitems, sizeof(*c->order), compact_order_cmp);

    /* The cache lock order is kfcache then segcache: never hold the
       recipient handle across a kf acquire. */
    varlen_compact_lookup(c);
    if (c->rc == 0) varlen_compact_copy(c);
    if (c->rc == 0) {
        durability_test_pause(c->db->data_dir, "compact-after-recipient-sync");
        varlen_compact_repoint(c);
        if (c->rc == 0)
            durability_test_pause(c->db->data_dir, "compact-after-kf-repoint");
    }
    if (c->rc != 0) varlen_compact_retire_copies(c);
    c->nitems = 0;
    c->keys_len = 0;
}

/* Callback for varlen compaction: queue the donor record's key. */
static int varlen_compact_cb(const uint8_t *rec, size_t vlen,
                              const uint8_t hash16[16], void *raw) {
    (void)vlen;
    VarlenCompactCtx *c = (VarlenCompactCtx *)raw;
    if (c->rc != 0) return 1;

    uint16_t klen;
    memcpy(&klen, rec + 16, 2);
    if (c->keys_len + klen > c->keys_cap) {
        size_t nc = c->keys_cap ? c->keys_cap * 2 : 16384;
        while (nc < c->keys_len + klen) nc *= 2;
        uint8_t *nk = realloc(c->keys, nc);
        if (!nk) { varlen_compact_fail(c, ENOMEM); return 1; }
        c->keys = nk;
        c->keys_cap = nc;
    }
    CompactItem *it = &c->items[c->nitems++];
    memset(it, 0, sizeof(*it));
    memcpy(it->hash, hash16, 16);
    it->klen = klen;
    it->key_off = c->keys_len;
    it->kfshard = (uint16_t)shard_for_hash(hash16, c->db->num_shards);
    memcpy(c->keys + c->keys_len, rec + 24, klen);
    c->keys_len += klen;

    if (c->nitems == COMPACT_BATCH_RECORDS) varlen_compact_flush(c);
    return c->rc != 0;
}

/* Walk every hash-verified record of a mapped segment: flag 1 live, 2
   tombstone, 0 abandoned staged payload. Stops at the sparse tail. Returns
   0, or -1 with errno set on damage or when `visit` fails. */
typedef int (*CompactVisit)(size_t off, size_t rec_size, uint8_t flag,
                            uint16_t klen, void *ctx);

static int compact_walk_records(SlotcaskDb *db, const char *path,
                                uint8_t *map, size_t size,
                                CompactVisit visit, void *ctx) {
    size_t off = 0;
    while (off + 24 <= size) {
        size_t rec_size = 0;
        uint8_t flag = 0;
        uint16_t klen = 0;
        uint32_t vlen = 0;
        int struct_ok = seg_scan_varlen_struct_ok(map, size, off, db->slot_size,
                                                  &rec_size, &flag, &klen,
                                                  &vlen, NULL);
        /* A flag=0 record with content is a grave (abandoned staged
           payload): stepped over at its declared extent only once its hash
           verifies, like any other record. */
        if (struct_ok && (flag != 0 || klen != 0 || vlen != 0) &&
            seg_scan_varlen_hash_ok(map, off, klen)) {
            if (visit(off, rec_size, flag, klen, ctx) != 0) return -1;
            off += rec_size;
            continue;
        }
        /* Zero-fill/tail header, failed hash, or unparseable header:
           desync. */
        size_t next;
        int wrc = seg_resync_graves_wide(path, map, size, off, db->slot_size,
                                         &next);
        if (wrc == 1) {
            off = next;
            continue;
        }
        if (wrc == 0 && struct_ok && flag == 0)
            break;                      /* ordinary sparse tail */
        if (wrc == 0) errno = EUCLEAN;
        return -1;                      /* fail closed */
    }
    return 0;
}

typedef struct {
    CompactSlot *slots;
    size_t       count, cap;
} CompactFreeList;

/* Tombstones and graves are free space; zeros-only padding and sparse tail
   bytes are not records and never are. */
static int compact_free_visit(size_t off, size_t rec_size, uint8_t flag,
                              uint16_t klen, void *ctx) {
    (void)klen;
    CompactFreeList *l = ctx;
    if (flag != 0 && flag != 2) return 0;
    if (l->count == l->cap) {
        size_t nc = l->cap ? l->cap * 2 : 256;
        CompactSlot *ns = realloc(l->slots, nc * sizeof(*ns));
        if (!ns) { errno = ENOMEM; return -1; }
        l->slots = ns;
        l->cap = nc;
    }
    l->slots[l->count].cap = (uint32_t)rec_size;
    l->slots[l->count].off = (uint32_t)off;
    l->count++;
    return 0;
}

/* Collect the recipient's free slots into `out`. */
static int compact_collect_free(SlotcaskDb *db, const char *recipient_path,
                                CompactRecipient *out) {
    SlotcaskSegHandle rh;
    if (segcache_acquire(&rh, recipient_path, 0, 0) != 0) return -1;
    CompactFreeList l = {0};
    int rc = compact_walk_records(db, recipient_path, rh.map, rh.map_size,
                                  compact_free_visit, &l);
    int saved = errno;
    segcache_release(&rh);
    uint32_t *next = NULL;
    if (rc == 0) {
        next = malloc((l.count + 1) * sizeof(*next));
        if (!next) { rc = -1; saved = ENOMEM; }
    }
    if (rc != 0) {
        free(l.slots);
        errno = saved ? saved : EIO;
        return -1;
    }
    qsort(l.slots, l.count, sizeof(*l.slots), compact_slot_cmp);
    for (size_t i = 0; i <= l.count; i++) next[i] = (uint32_t)i;
    out->slots = l.slots;
    out->next = next;
    out->count = l.count;
    return 0;
}

typedef struct {
    SlotcaskDb *db;
    int         stream_id;
    uint32_t    donor_fid;
    uint8_t    *map;
} CompactStale;

/* A donor record still flagged live that the keyfile does not name at this
   exact place is an old copy: tombstone it, or a later reindex (which trusts
   the flag) would index it. When the key has a live entry that cannot be
   read, leave the record alone. */
static int compact_stale_visit(size_t off, size_t rec_size, uint8_t flag,
                               uint16_t klen, void *ctx) {
    CompactStale *c = ctx;
    if (flag != 1) return 0;
    const uint8_t *hash = c->map + off;
    char kfp[PATH_MAX];
    kf_path_for(kfp, c->db->data_dir,
                shard_for_hash(hash, c->db->num_shards));
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kfp, c->db->slots_per_shard, 1) != 0) return -1;
    uint8_t cur_flag, cur_sid;
    uint16_t cur_fid;
    uint32_t cur_off;
    size_t kf_slot_idx;
    int stale;
    if (kf_lookup_with_slot(&kh, hash, c->map + off + 24, klen,
                            c->db->data_dir, &cur_flag, &cur_sid, &cur_fid,
                            &cur_off, &kf_slot_idx) == 0) {
        stale = (int)cur_sid != c->stream_id ||
                (uint32_t)cur_fid != c->donor_fid || (size_t)cur_off != off;
    } else {
        stale = 1;
        size_t cap = kh.capacity;
        size_t kslot = kf_slot_for(hash, cap);
        for (size_t ki = 0; ki < cap; ki++) {
            const SlotcaskKfEntry *ke = &kh.map[kslot];
            if (ke->flag == 0) break;
            if (ke->flag == 1 && memcmp(ke->hash, hash, 16) == 0) {
                stale = 0;
                break;
            }
            if (++kslot == cap) kslot = 0;
        }
    }
    kfcache_release(&kh);
    if (stale) {
        c->map[off + 18] = 2;
        (void)pool_push_free_cap(&c->db->streams[c->stream_id],
                                 (uint16_t)c->donor_fid, (uint32_t)off,
                                 (uint32_t)rec_size, c->db->slot_size);
    }
    return 0;
}

/* Tombstone the old copies in a donor that is being kept. Call only after the
   repoints are durable. Uses its own mapping: the walk takes kf locks, and
   the cache lock order is kfcache before segcache. */
static int compact_retire_stale_copies(SlotcaskDb *db, int stream_id,
                                       uint32_t donor_fid) {
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, stream_id, donor_fid);
    int fd = open_shed(path, O_RDWR | O_CLOEXEC);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) != 0) { int e = errno; close(fd); errno = e; return -1; }
    size_t size = (size_t)st.st_size;
    uint8_t *map = mmap_shed(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (map == MAP_FAILED) { int e = errno; close(fd); errno = e; return -1; }
    CompactStale c = { db, stream_id, donor_fid, map };
    int rc = compact_walk_records(db, path, map, size, compact_stale_visit, &c);
    int saved = errno;
    if (rc == 0) {
        int src = (durability_msync_range(map, 0, size) != 0
#ifndef __linux__
                   || shard_fdatasync(fd) != 0
#endif
                   ) ? -1 : 0;
        if (seg_uncached_sync_end(path, fd, src) != 0) { rc = -1; saved = errno; }
    }
    munmap(map, size);
    close(fd);
    errno = saved;
    return rc;
}

/* Migrate donor → recipient for varlen streams. Returns 0 when every record
   moved, 1 when some did not fit (the donor must be kept), -1 on error. The
   donor is O_DIRECT-scanned to discover keys and mmap'd to copy the records
   the keyfile names. After return the donor still holds (now stale) flag=1
   records bytewise; the caller invokes compact_drop_seg_file to evict +
   unlink it. */
static int compact_migrate_records_varlen(SlotcaskDb *db, int stream_id,
                                           uint32_t donor_fid,
                                           uint32_t recipient_fid,
                                           CompactRecipient *rcp,
                                           uint32_t *out_kf_failed,
                                           uint8_t *touched_shards,
                                           uint32_t *out_moved) {
    char donor_path[PATH_MAX], recipient_path[PATH_MAX];
    seg_path_for(donor_path, db->data_dir, stream_id, donor_fid);
    seg_path_for(recipient_path, db->data_dir, stream_id, recipient_fid);

    if (!rcp->valid || rcp->fid != recipient_fid) {
        compact_recipient_reset(rcp);
        if (compact_collect_free(db, recipient_path, rcp) != 0) return -1;
        rcp->fid = recipient_fid;
        rcp->valid = 1;
    }

    int dfd = open_shed(donor_path, O_RDONLY | O_CLOEXEC);
    if (dfd < 0) return -1;
    struct stat dst;
    if (fstat(dfd, &dst) != 0) { int e = errno; close(dfd); errno = e; return -1; }
    void *dmap = mmap_shed(NULL, (size_t)dst.st_size, PROT_READ, MAP_SHARED, dfd, 0);
    int map_err = errno;
    close(dfd);
    if (dmap == MAP_FAILED) { errno = map_err; return -1; }

    VarlenCompactCtx ctx = {
        .db = db, .stream_id = stream_id,
        .donor_fid = donor_fid, .recipient_fid = recipient_fid,
        .donor_map = dmap, .donor_size = (size_t)dst.st_size,
        .rcp = rcp, .touched_shards = touched_shards,
    };
    snprintf(ctx.recipient_path, sizeof(ctx.recipient_path), "%s",
             recipient_path);
    ctx.items = malloc(COMPACT_BATCH_RECORDS * sizeof(*ctx.items));
    ctx.order = malloc(COMPACT_BATCH_RECORDS * sizeof(*ctx.order));
    if (!ctx.items || !ctx.order) varlen_compact_fail(&ctx, ENOMEM);

    /* Donor is read-only, so use the hardened VARLEN scanner. It validates
       headers and resynchronizes across reused-slot zero-padding gaps. */
    if (ctx.rc == 0) {
        int drc = seg_scan_o_direct(donor_path, db->slot_size,
                                    varlen_compact_cb, &ctx);
        if (drc < 0)
            varlen_compact_fail(&ctx, -drc);
        else
            varlen_compact_flush(&ctx);
    }

    pool_drop_ranges(&db->streams[stream_id], (uint16_t)recipient_fid,
                     ctx.used, ctx.used_count);
    munmap(dmap, (size_t)dst.st_size);
    int result = (ctx.rc == 0 && ctx.nofit) ? 1 : ctx.rc;
    *out_moved = (uint32_t)ctx.used_count;
    free(ctx.used);
    free(ctx.items);
    free(ctx.order);
    free(ctx.keys);
    if (out_kf_failed) *out_kf_failed = ctx.kf_lookup_failed;
    if (ctx.rc != 0) errno = ctx.err;
    return result;
}

/* Evict from segcache (msync + munmap + close under entry wrlock), unlink,
   fsync parent dir, drop pool entries pointing at this file_id. */
#ifdef TEST_BUILD
static _Atomic uint64_t g_compact_kf_shard_syncs;
void slotcask_test_compact_kf_syncs_reset(void) { atomic_store(&g_compact_kf_shard_syncs, 0); }
uint64_t slotcask_test_compact_kf_syncs(void) { return atomic_load(&g_compact_kf_shard_syncs); }
#endif

static int kf_sync_whole_locked(SlotcaskKfHandle *kh) {
    if (!kh->hdr) return 0;
    KfCacheEntry *e = kh->slot >= 0 ? &g_kfcache[kh->slot] : NULL;
    if (e && kf_sync_begin(e) != 0) return -1;
    int rc = (msync(kh->hdr, kh->map_size, MS_SYNC) != 0
#ifndef __linux__
              || (kh->fd >= 0 && shard_fdatasync(kh->fd) != 0)
#endif
              ) ? -1 : 0;
    if (e) kf_sync_end(e, rc);
    return rc;
}

/* Make the keyfile shards a donor's migration repointed durable (touched_shards,
   one flag per shard; NULL = every shard). Compaction moved
   records out of a donor file by repointing kf entries in the mapping (page
   cache only); the donor is about to be unlinked, so a power loss before
   keyfile writeback would leave on-disk entries naming a deleted file
   (AUD-COMPACT-ORDER). Returns 0, or -1 with errno set. */
static int compact_sync_all_kf(SlotcaskDb *db, const uint8_t *touched_shards) {
    { int pw_err = kf_pwrite_take_err(); if (pw_err) { errno = pw_err; return -1; } }
    for (int s = 0; s < db->num_shards; s++) {
        if (touched_shards && !touched_shards[s]) continue;
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, s);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 1) != 0) return -1;
        int rc = kf_sync_whole_locked(&kh);
        int saved = errno;
        kfcache_release(&kh);
#ifdef TEST_BUILD
        if (rc == 0) atomic_fetch_add(&g_compact_kf_shard_syncs, 1);
#endif
        if (rc == 0 && kf_bmfix_fault(SHARD_TEST_BMFIX_COMPACT_KFSYNC)) { rc = -1; saved = EIO; }
        if (rc != 0) { errno = saved ? saved : EIO; return -1; }
    }
    return 0;
}

/* Make every keyfile shard of an open handle durable through its kfcache
   mapping (msync; a raw fsync is not enough on macOS for MAP_SHARED pages).
   Same loop as compact_sync_all_kf(db, NULL) without its compaction-only
   test counter and fault. Returns 0, or -1 with errno set. */
int slotcask_sync_all_kf(SlotcaskDb *db) {
    if (!db) { errno = EINVAL; return -1; }
    { int pw_err = kf_pwrite_take_err(); if (pw_err) { errno = pw_err; return -1; } }
    for (int s = 0; s < db->num_shards; s++) {
        char kf_path[PATH_MAX];
        kf_path_for(kf_path, db->data_dir, s);
        SlotcaskKfHandle kh;
        if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 1) != 0) return -1;
        int rc = kf_sync_whole_locked(&kh);
        int saved = errno;
        kfcache_release(&kh);
        if (rc != 0) { errno = saved ? saved : EIO; return -1; }
    }
    return 0;
}

static int compact_drop_seg_file(SlotcaskDb *db, int stream_id,
                                  uint32_t file_id) {
    char path[PATH_MAX];
    seg_path_for(path, db->data_dir, stream_id, file_id);

    /* Eviction is keyed by exact path here (prefix-match on a full path is
       an exact match). The wrlock inside ensures every reader has finished
       its mmap-protected read before we close the fd. */
    segcache_invalidate_prefix(path);

    if (unlink(path) != 0 && errno != ENOENT) return -1;

    char parent[PATH_MAX];
    snprintf(parent, sizeof(parent), "%s", path);
    char *slash = strrchr(parent, '/');
    int dir_rc = 0;
    if (slash) {
        *slash = '\0';
        int dfd = open_shed(parent, O_RDONLY | O_DIRECTORY);
        if (dfd < 0 || shard_fsync(dfd) != 0) dir_rc = -1;
        if (dfd >= 0) close(dfd);
    }

    pool_drop_for_file(&db->streams[stream_id], (uint16_t)file_id);
    return dir_rc;   /* unlink not known durable: report it, vacuum surfaces the error */
}

/* Direction-C compaction for one stream. Returns # of files dropped. */
static int compact_one_stream(SlotcaskDb *db, int stream_id) {
    uint8_t touched[MAX_SPLITS];   /* kf shards one donor's migration repointed */
    if (db->num_shards <= 0 || db->num_shards > MAX_SPLITS) { errno = EINVAL; return -1; }
    char dir[PATH_MAX];
    stream_dir_for(dir, db->data_dir, stream_id);

    SlotcaskStream *p = &db->streams[stream_id];
    pthread_mutex_lock(&p->rotation_lock);
    uint32_t active = p->active_file_id;
    pthread_mutex_unlock(&p->rotation_lock);

    DIR *dh = opendir_shed(dir);
    if (!dh) return -1;

    SegStat *files = NULL;
    size_t nfiles = 0, fcap = 0;
    int read_errno = 0;
    for (;;) {
        errno = 0;
        struct dirent *de = readdir(dh);
        if (!de) {
            read_errno = errno;
            break;
        }
        int parsed = data_file_id_from_name(de->d_name);
        if (parsed == -1) continue;
        if (parsed < 0) {
            free(files);
            closedir(dh);
            return -1;
        }
        uint32_t fid = (uint32_t)parsed;
        if (fid == active) continue;
        if (nfiles == fcap) {
            size_t nc = fcap ? fcap * 2 : 16;
            SegStat *next = realloc(files, nc * sizeof(*files));
            if (!next) {
                free(files);
                closedir(dh);
                return -1;
            }
            files = next;
            fcap = nc;
        }
        files[nfiles++] = (SegStat){
            .stream_id = stream_id,
            .file_id = fid,
            .live_count = 0,
            .total_slots = 0
        };
    }
    int close_rc = closedir(dh);
    if (read_errno != 0 || close_rc != 0) {
        free(files);
        return -1;
    }
    if (nfiles == 0) {
        free(files);
        return 0;
    }

    for (size_t k = 0; k < nfiles; k++) {
        if (seg_stat_one_varlen(db, stream_id, files[k].file_id,
                                &files[k].live_count,
                                &files[k].total_slots) != 0) {
            free(files);
            return -1;
        }
    }
    qsort(files, nfiles, sizeof(*files), seg_stat_cmp_live_asc);

    int dropped = 0;
    size_t i = 0, j = nfiles - 1;
    CompactRecipient rcp = {0};
    while (i < j) {
        if (files[i].total_slots == 0) {
            i++;
            continue;
        }
        if (files[i].live_count == 0) {
            if (compact_drop_seg_file(db, stream_id, files[i].file_id) != 0) {
                compact_recipient_reset(&rcp);
                free(files);
                return -1;
            }
            dropped++;
            i++;
            continue;
        }
        uint32_t recipient_free =
            files[j].total_slots - files[j].live_count;
        if (recipient_free >= files[i].live_count) {
            uint32_t kf_failed = 0;
            memset(touched, 0, (size_t)db->num_shards);
            uint32_t moved = 0;
            int mrc = compact_migrate_records_varlen(db, stream_id,
                                                     files[i].file_id,
                                                     files[j].file_id, &rcp,
                                                     &kf_failed, touched,
                                                     &moved);
            if (mrc < 0 || kf_failed != 0 ||
                compact_sync_all_kf(db, touched) != 0 ||
                (mrc == 1 &&
                 compact_retire_stale_copies(db, stream_id,
                                             files[i].file_id) != 0) ||
                (mrc == 0 &&
                 compact_drop_seg_file(db, stream_id, files[i].file_id) != 0)) {
                compact_recipient_reset(&rcp);
                free(files);
                return -1;
            }
            if (mrc == 0) {
                dropped++;
                files[j].live_count += files[i].live_count;
            } else {
                files[j].live_count += moved;
            }
            i++;
        } else {
            if (j == i + 1) break;
            j--;
        }
    }
    compact_recipient_reset(&rcp);
    free(files);
    return dropped;
}

/* Public entry point. Caller must hold objlock_wrlock for the object. */
/* A flag=0 record can be live-pending: its KFM2 marker (left on disk
   after a failed post-publish kf-dir fsync) is replayed later from
   exactly that segment slot. Migration reuses hash-verified flag=0
   space, so with any marker pending (or the marker directory
   unreadable) skip segment compaction for the whole object — the next
   replay or startup clears the marker and a later vacuum compacts.
   Vacuum holds the object lock exclusively, so no marker can appear
   between this check and the migration. *out_skipped is 1 when skipped. */
int slotcask_compact_segs_ex(SlotcaskDb *db, int *out_dropped,
                             int *out_skipped) {
    if (!db) return -1;
    if (out_skipped) *out_skipped = 0;
    int pend = object_has_pending_markers(db->data_dir);
    if (pend != 0) {
        if (pend < 0)
            LOG_WARN(LOG_SUB_SLOTCASK,
                     "segment compaction skipped: marker directory unreadable (%s)",
                     strerror(errno));
        else
            LOG_WARN(LOG_SUB_SLOTCASK,
                     "segment compaction skipped: pending KFM2 markers");
        if (out_dropped) *out_dropped = 0;
        if (out_skipped) *out_skipped = 1;
        return 0;
    }
    int total = 0;
    for (int s = 0; s < db->num_streams; s++) {
        int rc = compact_one_stream(db, s);
        if (rc < 0) return -1;
        total += rc;
    }
    if (out_dropped) *out_dropped = total;
    return 0;
}

int slotcask_compact_segs(SlotcaskDb *db, int *out_dropped) {
    return slotcask_compact_segs_ex(db, out_dropped, NULL);
}

/* Shard named by a marker suffix (the part after ".bmfix-"): a resplit
   marker (1-8 lowercase hex digits) or a heal marker ("q" + exactly three
   lowercase hex digits) below `splits` names one shard; every other name
   (".bmfix-qall", stray, out-of-range) returns -1, meaning every shard. */
static int bmfix_name_shard(const char *sfx, int splits) {
    size_t sl = strlen(sfx);
    unsigned long v = 0;
    int strict = (sl >= 1 && sl <= 8);
    for (size_t i = 0; strict && i < sl; i++) {
        char c = sfx[i];
        if (c < '0' || (c > '9' && c < 'a') || c > 'f') { strict = 0; break; }
        v = v * 16 + (unsigned long)(c <= '9' ? c - '0' : c - 'a' + 10);
    }
    if (!strict && sl == 4 && sfx[0] == 'q') {
        unsigned long qv = 0;
        int qok = 1;
        for (int i = 1; i < 4; i++) {
            char c = sfx[i];
            if (c < '0' || (c > '9' && c < 'a') || c > 'f') { qok = 0; break; }
            qv = qv * 16 + (unsigned long)(c <= '9' ? c - '0' : c - 'a' + 10);
        }
        if (qok && splits > 0 && qv < (unsigned long)splits) return (int)qv;
        return -1;
    }
    if (strict && splits > 0 && v < (unsigned long)splits) return (int)v;
    return -1;
}

/* Count the pending bitmap-remap repair markers under <data_dir>/indexes,
   optionally filling a per-shard selection mask. `.bmfix-disabled` (the
   escape flag) is never a marker. A marker whose suffix is 1-8 lowercase
   hex digits naming a shard below `splits` selects that one shard; any
   other `.bmfix-*` name (stray, hand-created, or out-of-range) selects
   every shard — a stray file must not recreate the startup trap, and
   rebuilding all bitmaps is still correct. out_mask == NULL (any splits)
   only counts. Returns the marker count (0 = none), or -1 on
   opendir/readdir error (ENOENT of indexes/ = 0 markers). */
int slotcask_bmfix_marked_shards(const char *data_dir, int splits,
                                 uint8_t *out_mask) {
    char idx[PATH_MAX];
    int n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return -1;
    DIR *d = opendir_shed(idx);
    if (!d) return errno == ENOENT ? 0 : -1;
    int found = 0;
    int scan_ok = 1;
    for (;;) {
        errno = 0;
        struct dirent *de = readdir(d);
        if (!de) {
            if (errno != 0) scan_ok = 0;
            break;
        }
        if (strncmp(de->d_name, ".bmfix-", 7) != 0) continue;
        if (strcmp(de->d_name, ".bmfix-disabled") == 0) continue;
        found++;
        if (!out_mask) continue;
        int one = bmfix_name_shard(de->d_name + 7, splits);
        if (one >= 0) out_mask[one] = 1;
        else for (int s = 0; s < splits; s++) out_mask[s] = 1;
    }
    closedir(d);
    if (!scan_ok) return -1;
    return found;
}

#ifdef TEST_BUILD
static _Atomic int g_test_fail_heal_marker_n;
static char g_test_fail_heal_marker_substr[200];
static pthread_mutex_t g_test_fail_heal_marker_mu = PTHREAD_MUTEX_INITIALIZER;
void slotcask_test_fail_heal_marker_n(int n, const char *path_substr) {
    pthread_mutex_lock(&g_test_fail_heal_marker_mu);
    snprintf(g_test_fail_heal_marker_substr, sizeof g_test_fail_heal_marker_substr, "%s",
             path_substr ? path_substr : "");
    atomic_store(&g_test_fail_heal_marker_n, n > 0 ? n : 0);
    pthread_mutex_unlock(&g_test_fail_heal_marker_mu);
}
static int test_heal_marker_fails(const char *path) {
    if (atomic_load(&g_test_fail_heal_marker_n) <= 0) return 0;
    int hit = 0;
    pthread_mutex_lock(&g_test_fail_heal_marker_mu);
    if (atomic_load(&g_test_fail_heal_marker_n) > 0 &&
        (!g_test_fail_heal_marker_substr[0] || strstr(path, g_test_fail_heal_marker_substr))) {
        atomic_fetch_sub(&g_test_fail_heal_marker_n, 1);
        hit = 1;
    }
    pthread_mutex_unlock(&g_test_fail_heal_marker_mu);
    return hit;
}
static _Atomic int g_test_fail_bmclear_n;
void slotcask_test_fail_bmclear_n(int n) { atomic_store(&g_test_fail_bmclear_n, n > 0 ? n : 0); }
static int test_bmclear_fails(void) {
    int v = atomic_load(&g_test_fail_bmclear_n);
    while (v > 0)
        if (atomic_compare_exchange_weak(&g_test_fail_bmclear_n, &v, v - 1)) return 1;
    return 0;
}
#endif

/* Durable heal marker (stage 3b): <data_dir>/indexes/.bmfix-q%03x for one kf
   shard, or .bmfix-qall for shard < 0. Idempotent (an existing file is
   success) but always fsynced, file then indexes/. 0 / -1 with errno. The
   name is separate from the resplit's .bmfix-%03x on purpose: resplit's
   finish/abort unlink the marker they created and must never reach this one. */
int slotcask_bmfix_heal_marker_write(const char *data_dir, int shard) {
    char p[PATH_MAX], idx[PATH_MAX];
    int n;
    if (shard >= 0 && shard < 4096)
        n = snprintf(p, sizeof(p), "%s/indexes/.bmfix-q%03x", data_dir, (unsigned)shard);
    else
        n = snprintf(p, sizeof(p), "%s/indexes/.bmfix-qall", data_dir);
    if (n < 0 || (size_t)n >= sizeof(p)) { errno = ENAMETOOLONG; return -1; }
    n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) { errno = ENAMETOOLONG; return -1; }
#ifdef TEST_BUILD
    if (test_heal_marker_fails(p)) { errno = EIO; return -1; }
#endif
    int fd = open_shed(p, O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (fd < 0) return -1;
    if (fsync(fd) != 0) { int e = errno; close(fd); errno = e; return -1; }
    close(fd);
    return fsync_dir(idx);
}

/* kf shards named by the object's pending KFM2 commit markers (read-only):
   out_mask[s] = 1 for each shard s < splits. 0 ok, -1 on a scan failure
   (the caller must then treat every shard as touched). */
int slotcask_marker_pending_kf_shards(const char *data_dir, int splits,
                                      uint8_t *out_mask) {
    char kf_dir[PATH_MAX];
    snprintf(kf_dir, sizeof(kf_dir), "%s/data/kf", data_dir);
    MarkerRef *refs = NULL;
    size_t nrefs = 0;
    if (marker_refs_scan(kf_dir, -1, 0, &refs, &nrefs) != 0) return -1;
    for (size_t i = 0; i < nrefs; i++)
        if (refs[i].kf_shard >= 0 && refs[i].kf_shard < splits && out_mask)
            out_mask[refs[i].kf_shard] = 1;
    free(refs);
    return 0;
}

/* ---- Escape flag (.bmfix-disabled) helpers ------------------------------
   When the startup bitmap repair fails and no KFM2 commit marker is
   pending, startup writes this flag and serves the object with bitmap
   planning disabled until `reindex` repairs it. Empty regular file at
   <data_dir>/indexes/.bmfix-disabled. */

int slotcask_bmfix_disabled_exists(const char *data_dir) {
    char p[PATH_MAX];
    int n = snprintf(p, sizeof(p), "%s/indexes/.bmfix-disabled", data_dir);
    if (n < 0 || (size_t)n >= sizeof(p)) return -1;
    if (access(p, F_OK) == 0) return 1;
    return errno == ENOENT ? 0 : -1;
}

int slotcask_bmfix_disabled_write(const char *data_dir) {
    char p[PATH_MAX], idx[PATH_MAX];
    int n = snprintf(p, sizeof(p), "%s/indexes/.bmfix-disabled", data_dir);
    if (n < 0 || (size_t)n >= sizeof(p)) return -1;
    n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return -1;
    int fd = open_shed(p, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    int rc = 0;
    if (shard_fsync(fd) != 0 && rc == 0) rc = -1;
    if (close(fd) != 0 && rc == 0) rc = -1;
    if (rc == 0 && fsync_dir(idx) != 0) rc = -1;
    return rc;
}

int slotcask_bmfix_disabled_remove(const char *data_dir, int *removed) {
    char p[PATH_MAX], idx[PATH_MAX];
    if (removed) *removed = 0;
    int n = snprintf(p, sizeof(p), "%s/indexes/.bmfix-disabled", data_dir);
    if (n < 0 || (size_t)n >= sizeof(p)) return -1;
    n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return -1;
    if (unlink(p) != 0) {
        if (errno == ENOENT) return 0;      /* nothing to remove: *removed stays 0 */
        return -1;
    }
    if (removed) *removed = 1;
    if (fsync_dir(idx) != 0) return -1;
    return 0;
}

/* Process-wide sticky "some object has bitmap planning disabled" gate,
   set by bmfix_recover_all at startup and by cmd_restore when a restored
   backup carries the flag. Never cleared within a process: while 0,
   slotcask_bmfix_object_disabled is one relaxed load with no disk access. */
_Atomic int g_bmfix_any_disabled;

int slotcask_bmfix_object_disabled(const char *eff_root, const char *object) {
    if (atomic_load_explicit(&g_bmfix_any_disabled, memory_order_relaxed) == 0)
        return 0;
    char data_dir[PATH_MAX];
    int n = snprintf(data_dir, sizeof(data_dir), "%s/%s", eff_root, object);
    if (n < 0 || (size_t)n >= sizeof(data_dir)) return 1;
    /* Never change errno for callers using `errno ? errno : EIO` or
       `errno = 0; ...; if (errno)` conventions around their own syscalls. */
    int saved = errno;
    int f = slotcask_bmfix_disabled_exists(data_dir);
    errno = saved;
    return f < 0 ? 1 : f;
}

static int bmfix_unlink_remaps(const char *idx) {
    DIR *d = opendir_shed(idx);
    if (!d) return errno == ENOENT ? 0 : -1;
    int rc = 0;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        if (de->d_name[0] == '.') continue;
        char fdir[PATH_MAX];
        int n = snprintf(fdir, sizeof(fdir), "%s/%s", idx, de->d_name);
        if (n < 0 || (size_t)n >= sizeof(fdir)) { rc = -1; continue; }
        DIR *fd = opendir_shed(fdir);
        if (!fd) continue;                         /* not a field directory */
        struct dirent *fe;
        while ((fe = readdir(fd)) != NULL) {
            size_t len = strlen(fe->d_name);
            if (len > 9 && strcmp(fe->d_name + len - 9, ".bm.remap") == 0) {
                char p[PATH_MAX];
                n = snprintf(p, sizeof(p), "%s/%s", fdir, fe->d_name);
                if (n < 0 || (size_t)n >= sizeof(p)) { rc = -1; continue; }
                if (unlink(p) != 0 && errno != ENOENT) rc = -1;
            }
        }
        closedir(fd);
    }
    closedir(d);
    return rc;
}

/* Remove leftover "<NNN>.bm.remap" temporaries (a crash during prepare, before
   any marker existed). Safe at startup only. */
int slotcask_bmfix_sweep(const char *data_dir) {
    char idx[PATH_MAX];
    int n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return -1;
    return bmfix_unlink_remaps(idx);
}

int slotcask_bmfix_clear(const char *data_dir) {
    char idx[PATH_MAX];
    int n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return -1;
    DIR *d = opendir_shed(idx);
    if (!d) return errno == ENOENT ? 0 : -1;
    int rc = 0;
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        if (strncmp(de->d_name, ".bmfix-", 7) != 0) continue;
        if (strcmp(de->d_name, ".bmfix-disabled") == 0) continue;
        char p[PATH_MAX];
        n = snprintf(p, sizeof(p), "%s/%s", idx, de->d_name);
        if (n < 0 || (size_t)n >= sizeof(p)) { rc = -1; continue; }
        if (unlink(p) != 0 && errno != ENOENT) rc = -1;
    }
    closedir(d);
    if (bmfix_unlink_remaps(idx) != 0) rc = -1;
    if (fsync_dir(idx) != 0) rc = -1;
#ifdef TEST_BUILD
    if (rc == 0 && test_bmclear_fails()) { errno = EIO; rc = -1; }   /* fails after the unlink */
#endif
    return rc;
}

/* Like slotcask_bmfix_clear, but removes only the markers whose every named
   shard is flagged in `covered` (the shards the caller just rebuilt durably).
   A marker written meanwhile for another shard (a failed cache-eviction flush
   outside the object lock) is kept, so its durable evidence survives. */
int slotcask_bmfix_clear_covered(const char *data_dir, int splits,
                                 const uint8_t *covered) {
    char idx[PATH_MAX];
    int n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx) || !covered || splits <= 0) return -1;
    DIR *d = opendir_shed(idx);
    if (!d) return errno == ENOENT ? 0 : -1;
    int rc = 0;
    struct dirent *de;
    for (;;) {
        errno = 0;
        de = readdir(d);
        if (!de) { if (errno != 0) rc = -1; break; }
        if (strncmp(de->d_name, ".bmfix-", 7) != 0) continue;
        if (strcmp(de->d_name, ".bmfix-disabled") == 0) continue;
        int one = bmfix_name_shard(de->d_name + 7, splits);
        int ok = 1;
        if (one >= 0) ok = covered[one] != 0;
        else for (int s = 0; s < splits; s++) if (!covered[s]) { ok = 0; break; }
        if (!ok) continue;
        char p[PATH_MAX];
        n = snprintf(p, sizeof(p), "%s/%s", idx, de->d_name);
        if (n < 0 || (size_t)n >= sizeof(p)) { rc = -1; continue; }
        if (unlink(p) != 0 && errno != ENOENT) rc = -1;
    }
    closedir(d);
    if (bmfix_unlink_remaps(idx) != 0) rc = -1;
    if (fsync_dir(idx) != 0) rc = -1;
#ifdef TEST_BUILD
    if (rc == 0 && test_bmclear_fails()) { errno = EIO; rc = -1; }
#endif
    return rc;
}

typedef struct {
    SlotcaskDb *db;
    int shard, rc, err;
} CompactKfArg;

static void *compact_kf_worker(void *raw) {
    CompactKfArg *a = raw;
    char kf_path[PATH_MAX];
    kf_path_for(kf_path, a->db->data_dir, a->shard);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, a->db->slots_per_shard, 1) != 0) {
        a->rc = -1;
        a->err = errno;
        return NULL;
    }
    if (kh.hdr && kh.hdr->deleted > 0 &&
        kfcache_resplit_locked(&kh, kh.capacity) != 0) {
        a->rc = -1;
        a->err = errno;
    }
    kfcache_release(&kh);
    return NULL;
}

/* 1 if any <data_dir>/indexes/<field>/ holds a bitmap file, or on any
   doubt. */
static int compact_has_bitmaps(const char *data_dir) {
    char idx[PATH_MAX];
    int n = snprintf(idx, sizeof(idx), "%s/indexes", data_dir);
    if (n < 0 || (size_t)n >= sizeof(idx)) return 1;
    DIR *d = opendir_shed(idx);
    if (!d) return errno != ENOENT;
    int found = 0;
    struct dirent *de;
    while (!found && (errno = 0, de = readdir(d)) != NULL) {
        if (de->d_name[0] == '.') continue;
        char fdir[PATH_MAX];
        n = snprintf(fdir, sizeof(fdir), "%s/%s", idx, de->d_name);
        if (n < 0 || (size_t)n >= sizeof(fdir)) { found = 1; break; }
        DIR *f = opendir_shed(fdir);
        if (!f) { if (errno != ENOTDIR) found = 1; continue; }
        struct dirent *fe;
        while (!found && (errno = 0, fe = readdir(f)) != NULL) {
            size_t len = strlen(fe->d_name);
            if (len > 3 && strcmp(fe->d_name + len - 3, ".bm") == 0) found = 1;
        }
        if (!found && errno != 0) found = 1;
        closedir(f);
    }
    if (!found && errno != 0) found = 1;
    closedir(d);
    return found;
}

/* Rebuild every kf shard in place to drop tombstones (flag=2 entries).
   Reuses the resplit machinery with new_cap = current_cap, so the rebuilt
   kf has total = live count and deleted = 0. Holds each shard's wrlock
   for the rebuild duration; bypassed (silently) for shards that fail to
   acquire. Used by cmd_vacuum so the user-visible "orphaned" count drops
   to 0 after vacuum (matching pre-kf-derived-counts behavior). Objects
   without bitmap indexes rebuild their shards in parallel. */
int slotcask_compact_kf(SlotcaskDb *db, int *out_skipped) {
    if (out_skipped) *out_skipped = 0;
    if (!db || db->num_shards <= 0) return -1;
    /* A retained KFM2 marker names kf slot numbers; compaction moves live
       entries to new slots, so replaying the marker afterwards would repoint
       the wrong slot (AUD-VAC-KF-MARKER). Skip until the markers resolve:
       the next write to the shard or a restart replays them. An unreadable
       marker directory also skips (fail closed). */
    int pend = object_has_pending_markers(db->data_dir);
    if (pend != 0) {
        LOG_WARN(LOG_SUB_SLOTCASK, pend < 0
                 ? "kf compaction skipped: marker directory unreadable (%s)"
                 : "kf compaction skipped: pending KFM2 markers%s",
                 pend < 0 ? strerror(errno) : "");
        if (out_skipped) *out_skipped = 1;
        return 0;
    }
    CompactKfArg *args = calloc((size_t)db->num_shards, sizeof(*args));
    if (!args) return -1;
    for (int i = 0; i < db->num_shards; i++) {
        args[i].db = db;
        args[i].shard = i;
    }
    /* A rebuild of a bitmap-indexed shard holds one bitmap cache entry per
       bitmap field at once. Several at a time can fill the cache and wait on
       each other forever (one thread instead gets EDEADLK and refuses), so
       only objects without bitmaps run in parallel. */
    if (compact_has_bitmaps(db->data_dir)) {
        for (int i = 0; i < db->num_shards; i++) {
            compact_kf_worker(&args[i]);
            if (args[i].rc != 0) break;
        }
    } else {
        parallel_for_io(compact_kf_worker, args, db->num_shards, sizeof(*args));
    }
    int rc = 0;
    for (int i = 0; i < db->num_shards && rc == 0; i++)
        if (args[i].rc != 0) { rc = -1; errno = args[i].err; }
    free(args);
    return rc;
}

/* Ordinary checked reads use exactly the existing keyfile -> segment cache
 * read-handle order. The caller already holds the matching object read lock;
 * no writer gate/reservation is acquired and no global snapshot is promised. */
static int slotcask_emit_checked(SlotcaskDb *db,const SlotcaskKfEntry *entry,
    SlotcaskScanCb callback,void *ctx){
    if(entry->stream_id>=db->num_streams){errno=EUCLEAN;return -1;}
    char path[PATH_MAX];seg_path_for(path,db->data_dir,entry->stream_id,entry->file_id);
    SlotcaskSegHandle segment={.slot=-1,.fd=-1};
    errno=0;
    if(segcache_acquire(&segment,path,0,0)){
        if(!errno||errno==ENOENT)errno=EIO;   /* a live record's file is gone */
        return -1;
    }
    int rc=0;
    if(entry->offset>segment.map_size||segment.map_size-entry->offset<24){errno=EUCLEAN;rc=-1;}
    else{
        const uint8_t *record=segment.map+entry->offset;
        uint16_t keylen=seg_rec_klen(record);uint32_t value_len=seg_rec_vlen(record);
        size_t encoded=24u+(size_t)keylen+(size_t)value_len;
        size_t padded=slotcask_record_size_varlen(keylen,value_len);
        if(encoded>(size_t)db->slot_size||padded>(size_t)db->slot_size||
           padded>segment.map_size-entry->offset||!seg_rec_live_with_hash(record,entry->hash)){
            errno=EUCLEAN;rc=-1;
        }else if(callback(entry->hash,record+24,keylen,record+24+keylen,value_len,record[19],ctx))rc=1;
    }
    int saved=errno;segcache_release(&segment);errno=saved;return rc;
}
int slotcask_walk_live_skip_checked(SlotcaskDb *db, int64_t skip_n,
    SlotcaskScanCb callback, void *ctx) {
    if (!db || !callback || db->num_shards < 1) { errno = EINVAL; return -1; }
    for (int shard = 0; shard < db->num_shards; shard++) {
        char path[PATH_MAX];
        kf_path_for(path, db->data_dir, shard);
        SlotcaskKfHandle keyfile;
        if (kfcache_acquire(&keyfile, path, db->slots_per_shard, 0)) return -1;
        int rc = 0;
        for (size_t slot = 0; slot < keyfile.capacity; slot++) {
            const SlotcaskKfEntry *entry = &keyfile.map[slot];
            uint8_t flag = __atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE);
            if (!flag || flag == 2) continue;
            if (flag != 1) { errno = EUCLEAN; rc = -1; break; }
            if (skip_n > 0) { skip_n--; continue; }
            rc = slotcask_emit_checked(db, entry, callback, ctx);
            if (rc) break;
        }
        int saved = errno;
        kfcache_release(&keyfile);
        errno = saved;
        if (rc) return rc;
    }
    return 0;
}

int slotcask_walk_live_checked(SlotcaskDb *db, SlotcaskScanCb callback, void *ctx) {
    return slotcask_walk_live_skip_checked(db, 0, callback, ctx);
}

/* Keyset (shard, hash16) selection state. The heap is a max-heap on hash
   holding the `want` smallest entries seen so far; capacity is charged to
   *retained_bytes and released on every exit path. */
typedef struct {
    SlotcaskKfEntry *heap;
    size_t len, cap, charge;
    size_t budget;
    size_t *retained;
} WalkAfterHeap;

static int kf_entry_hash_cmp(const void *a, const void *b) {
    return memcmp(((const SlotcaskKfEntry *)a)->hash,
                  ((const SlotcaskKfEntry *)b)->hash, 16);
}
static void walk_heap_sift_up(WalkAfterHeap *h, size_t i) {
    while (i > 0) {
        size_t parent = (i - 1) / 2;
        if (memcmp(h->heap[parent].hash, h->heap[i].hash, 16) >= 0) break;
        SlotcaskKfEntry tmp = h->heap[parent];
        h->heap[parent] = h->heap[i];
        h->heap[i] = tmp;
        i = parent;
    }
}
static void walk_heap_sift_down(WalkAfterHeap *h, size_t i) {
    for (;;) {
        size_t left = i * 2 + 1, right = left + 1, largest = i;
        if (left < h->len &&
            memcmp(h->heap[left].hash, h->heap[largest].hash, 16) > 0)
            largest = left;
        if (right < h->len &&
            memcmp(h->heap[right].hash, h->heap[largest].hash, 16) > 0)
            largest = right;
        if (largest == i) break;
        SlotcaskKfEntry tmp = h->heap[largest];
        h->heap[largest] = h->heap[i];
        h->heap[i] = tmp;
        i = largest;
    }
}
static int walk_heap_grow(WalkAfterHeap *h, size_t want, size_t need_cap) {
    size_t newcap = h->cap ? h->cap : 1;
    while (newcap < need_cap) {
        if (newcap > SIZE_MAX / 2) { newcap = need_cap; break; }
        newcap *= 2;
    }
    if (newcap > want) newcap = want;
    if (newcap < need_cap || newcap > SIZE_MAX / sizeof(SlotcaskKfEntry)) {
        errno = ENOMEM;
        return -1;
    }
    size_t old_bytes = h->cap * sizeof(SlotcaskKfEntry);
    size_t new_bytes = newcap * sizeof(SlotcaskKfEntry);
    size_t delta = new_bytes - old_bytes;
    if (*h->retained > h->budget || delta > h->budget - *h->retained) {
        errno = ENOMEM;
        return -1;
    }
    SlotcaskKfEntry *grown = realloc(h->heap, new_bytes);
    if (!grown) { errno = ENOMEM; return -1; }
    h->heap = grown;
    h->cap = newcap;
    h->charge += delta;
    *h->retained += delta;
    return 0;
}
static int walk_heap_insert(WalkAfterHeap *h, const SlotcaskKfEntry *entry,
                            size_t want) {
    if (h->len < want) {
        if (h->len == h->cap && walk_heap_grow(h, want, h->len + 1) != 0)
            return -1;
        h->heap[h->len] = *entry;
        walk_heap_sift_up(h, h->len);
        h->len++;
        return 0;
    }
    if (want > 0 && memcmp(entry->hash, h->heap[0].hash, 16) < 0) {
        h->heap[0] = *entry;
        walk_heap_sift_down(h, 0);
    }
    return 0;
}

int slotcask_walk_live_after_checked(SlotcaskDb *db,
    const SlotcaskCursorPos *after, int64_t offset, size_t limit,
    size_t budget_bytes, size_t *retained_bytes,
    SlotcaskScanCb callback, void *ctx, SlotcaskCursorPos *last) {
    if (!db || !callback || !retained_bytes || db->num_shards < 1 ||
        offset < 0 || limit == 0) {
        errno = EINVAL;
        return -1;
    }
    if (after && offset > 0) { errno = EINVAL; return -1; }
    int start_shard = after ? after->shard : 0;
    if (start_shard < 0 || start_shard >= db->num_shards) {
        errno = EINVAL;
        return -1;
    }
    uint64_t remaining_offset = (uint64_t)offset;
    size_t emitted = 0;

    for (int shard = start_shard;
         shard < db->num_shards && emitted < limit; shard++) {
        char path[PATH_MAX];
        kf_path_for(path, db->data_dir, shard);
        SlotcaskKfHandle keyfile;
        if (kfcache_acquire(&keyfile, path, db->slots_per_shard, 0) != 0)
            return -1;

        if (remaining_offset > 0) {
            uint64_t live = 0;
            int bad = 0;
            for (size_t slot = 0; slot < keyfile.capacity; slot++) {
                const SlotcaskKfEntry *entry = &keyfile.map[slot];
                uint8_t flag = __atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE);
                if (!flag || flag == 2) continue;
                if (flag != 1) { errno = EUCLEAN; bad = 1; break; }
                live++;
            }
            if (bad) {
                int saved = errno;
                kfcache_release(&keyfile);
                errno = saved;
                return -1;
            }
            if (live <= remaining_offset) {
                remaining_offset -= live;
                kfcache_release(&keyfile);
                continue;
            }
        }

        int bound = after && shard == after->shard;
        uint64_t want64 = remaining_offset + (uint64_t)(limit - emitted);
        if (want64 < remaining_offset) want64 = UINT64_MAX;
        size_t want = want64 > (uint64_t)SIZE_MAX ? SIZE_MAX : (size_t)want64;
        WalkAfterHeap heap = { .budget = budget_bytes, .retained = retained_bytes };
        int result = 0;
        for (size_t slot = 0; slot < keyfile.capacity; slot++) {
            const SlotcaskKfEntry *entry = &keyfile.map[slot];
            uint8_t flag = __atomic_load_n(&entry->flag, __ATOMIC_ACQUIRE);
            if (!flag || flag == 2) continue;
            if (flag != 1) { errno = EUCLEAN; result = -1; break; }
            if (bound && memcmp(entry->hash, after->hash, 16) <= 0) continue;
            if (walk_heap_insert(&heap, entry, want) != 0) {
                result = -1;
                break;
            }
        }
        if (result == 0 && heap.len > 1)
            qsort(heap.heap, heap.len, sizeof(SlotcaskKfEntry), kf_entry_hash_cmp);
        if (result == 0) {
            size_t start_idx = 0;
            if (remaining_offset > 0) {
                start_idx = remaining_offset > (uint64_t)heap.len
                            ? heap.len : (size_t)remaining_offset;
            }
            for (size_t i = start_idx; i < heap.len; i++) {
                if (last) {
                    last->shard = shard;
                    memcpy(last->hash, heap.heap[i].hash, 16);
                }
                int erc = slotcask_emit_checked(db, &heap.heap[i], callback, ctx);
                if (erc) { result = erc; break; }
                emitted++;
                if (emitted >= limit) break;
            }
        }
        if (heap.charge) *retained_bytes -= heap.charge;
        free(heap.heap);
        int saved = errno;
        kfcache_release(&keyfile);
        errno = saved;
        if (result) return result;
        remaining_offset = 0;
    }
    return 0;
}
int slotcask_lookup_by_hash_checked(SlotcaskDb *db,const uint8_t hash[16],
    SlotcaskScanCb callback,void *ctx){
    if(!db||!hash||!callback||db->num_shards<1){errno=EINVAL;return -1;}
    int shard=shard_for_hash(hash,db->num_shards);char path[PATH_MAX];
    kf_path_for(path,db->data_dir,shard);SlotcaskKfHandle keyfile;
    SlotRef *ref=db->kf_slot_refs?&db->kf_slot_refs[shard]:NULL;
    errno=0;
    if(kfcache_acquire_direct(&keyfile,ref,path,db->slots_per_shard,db,shard)){
        if(!errno||errno==ENOENT)errno=EIO;
        return -1;
    }
    int rc=0;size_t start=kf_slot_for(hash,keyfile.capacity);
    for(size_t i=0;i<keyfile.capacity;i++){
        const SlotcaskKfEntry *entry=&keyfile.map[(start+i)%keyfile.capacity];
        uint8_t flag=__atomic_load_n(&entry->flag,__ATOMIC_ACQUIRE);
        if(!flag)break;
        if(flag==2)continue;
        if(flag!=1){errno=EUCLEAN;rc=-1;break;}
        if(memcmp(entry->hash,hash,16))continue;
        rc=slotcask_emit_checked(db,entry,callback,ctx);if(rc)break;
    }
    int saved=errno;kfcache_release(&keyfile);errno=saved;return rc;
}


int slotcask_bulk_resolve_and_fetch_checked(SlotcaskDb *db,const uint8_t (*hashes)[16],size_t n,void *ctx,SlotcaskScanCb cb){
    if(!db||(!hashes&&n)||!cb){errno=EINVAL;return -1;}
    size_t count=0;errno=0;
    SlotcaskResolvedRec *resolved=slotcask_bulk_resolve_hashes_checked(db,hashes,n,&count);
    if(!resolved){int error=errno;return error?-1:0;}
    resolve_gap();
    int rc=slotcask_bulk_fetch_resolved_checked(db,resolved,count,ctx,cb);int error=errno;
    free(resolved);errno=error;return rc;
}

typedef struct { uint8_t hash[16]; size_t idx; uint32_t off; uint16_t fid; uint8_t sid; } KfShardFetchRec;

static int kf_shard_fetch_cmp(const void *a, const void *b) {
    const KfShardFetchRec *x = a, *y = b;
    if (x->sid != y->sid) return x->sid < y->sid ? -1 : 1;
    if (x->fid != y->fid) return x->fid < y->fid ? -1 : 1;
    if (x->off != y->off) return x->off < y->off ? -1 : 1;
    if (x->idx != y->idx) return x->idx < y->idx ? -1 : 1;
    return 0;
}

size_t slotcask_kf_shard_fetch_bytes_per_hash(void) { return sizeof(KfShardFetchRec); }

int slotcask_kf_shard_fetch_checked(SlotcaskDb *db, int kf_shard,
        const uint8_t (*hashes)[16], size_t n, SlotcaskIndexedScanCb cb, void *ctx) {
    if (!db || !cb || kf_shard < 0 || kf_shard >= db->num_shards) { errno = EINVAL; return -1; }
    if (n == 0) return 0;
    if (!hashes) { errno = EINVAL; return -1; }
    for (size_t i = 0; i < n; i++)
        if (shard_for_hash(hashes[i], db->num_shards) != kf_shard) { errno = EINVAL; return -1; }
    if (n > SIZE_MAX / sizeof(KfShardFetchRec)) { errno = ENOMEM; return -1; }
    KfShardFetchRec *hits = malloc(n * sizeof(KfShardFetchRec));
    if (!hits) { errno = ENOMEM; return -1; }

    char kf_path[PATH_MAX];
    kf_path_for(kf_path, db->data_dir, kf_shard);
    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, db->slots_per_shard, 0) != 0) {
        int e = errno ? errno : EIO;
        free(hits);
        errno = e;
        return -1;
    }

    size_t nhits = 0;
    int error = 0;
    for (size_t i = 0; i < n; i++) {
        uint8_t flag = 0, sid = 0;
        uint16_t fid = 0;
        uint32_t off = 0;
        size_t slot = 0;
        int rc = kf_lookup_no_verify_impl(&kh, hashes[i], &flag, &sid, &fid, &off, &slot, 1);
        if (rc == -2) { error = EUCLEAN; break; }
        if (rc != 0) continue;
        KfShardFetchRec *h = &hits[nhits++];
        memcpy(h->hash, hashes[i], 16);
        h->idx = i; h->off = off; h->fid = fid; h->sid = sid;
    }
#ifdef TEST_BUILD
    if (!error && nhits) get_multi_gap_park();
#endif
    if (!error && nhits) {
        qsort(hits, nhits, sizeof(KfShardFetchRec), kf_shard_fetch_cmp);
        size_t i = 0;
        int stopped = 0;
        while (i < nhits && !error && !stopped) {
            size_t run_end = i + 1;
            while (run_end < nhits && hits[run_end].sid == hits[i].sid &&
                   hits[run_end].fid == hits[i].fid)
                run_end++;
            if (hits[i].sid >= db->num_streams) { error = EILSEQ; break; }
            char seg_path[PATH_MAX];
            SlotcaskSegHandle h;
            seg_path_for(seg_path, db->data_dir, hits[i].sid, hits[i].fid);
            errno = 0;
            if (segcache_acquire(&h, seg_path, 0, 0) != 0) {
                error = errno && errno != ENOENT ? errno : EIO;
                break;
            }
            for (size_t j = i; j < run_end; j++) {
                const KfShardFetchRec *r = &hits[j];
                if (r->off > h.map_size || h.map_size - r->off < 24) { error = EILSEQ; break; }
                const uint8_t *rec = h.map + r->off;
                size_t physical = slotcask_record_size_varlen(seg_rec_klen(rec), seg_rec_vlen(rec));
                if (physical > (size_t)db->slot_size || physical > h.map_size - r->off ||
                    !seg_rec_live_with_hash(rec, r->hash)) { error = EILSEQ; break; }
                uint16_t klen = seg_rec_klen(rec);
                uint32_t vlen = seg_rec_vlen(rec);
                if (cb(r->idx, r->hash, rec + 24, klen, rec + 24 + klen, vlen, rec[19], ctx) != 0) {
                    stopped = 1;
                    break;
                }
            }
            segcache_release(&h);
            i = run_end;
        }
    }
    kfcache_release(&kh);
    free(hits);
    if (error) { errno = error; return -1; }
    return 0;
}

#ifdef TEST_BUILD
size_t shard_test_slotcask_bulk_state_size(void){return sizeof(SlotcaskBulkState);}
size_t shard_test_req_slot_res_size(void){return sizeof(ReqSlotRes);}
#endif
