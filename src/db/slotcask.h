/* slotcask.h — Bitcask-style storage engine with snake-game free-slot reuse.
 *
 * Replaces probe-into-slot Zone A / Zone B layout. Per object:
 *   keyfile_NNN.kf — mmap'd hash table, 24B slots, atomic 8B repoint, MAP_SHARED
 *   stream_NNN/data_NNNNNN.dat — append-only fixed-slot segments, rotated at 128 MB
 *
 * Design lock + prototype validation: see memory `engine_design_locked_2026_05_07`
 * and `proto_bitcask_v2.c`. This file ports that prototype with two production
 * adaptations:
 *   1. Keyfile shards live in a global `kfcache` (path-keyed, per-entry rwlock,
 *      LRU). Modeled on `bt_cache` in btree.c.
 *   2. Data segments live in a global `segcache` (same model). Active-segment
 *      append still goes through the per-stream rotation lock; the cache only
 *      provides the mmap pointer + fd, not the rotation primitive.
 *
 * Public API mirrors the prototype: open / close / insert / update / get /
 * delete / bulk_update. Phase-1 standalone; Phase-2 wires this into
 * cmd_insert / cmd_get / cmd_delete in storage.c.
 */
#ifndef SLOTCASK_H
#define SLOTCASK_H

#include <stddef.h>
#include <stdint.h>
#include <stdatomic.h>
#include <pthread.h>
/* PATH_MAX: portable across Linux + macOS via <limits.h> + <sys/param.h>. */
#include <limits.h>
#include <sys/param.h>

typedef struct SlotRef SlotRef;   /* full definition in types.h; only the
                                      tag is needed here so slotcask.h can
                                      declare SlotRef-typed fields before
                                      types.h is necessarily included
                                      (slotcask.c includes this header
                                      before types.h) */

/* ============================================================ Tunables */

/* Segment file rotation point. Chosen to keep individual files small enough for
   `cp` / `du` / `tar` to stream comfortably while leaving plenty of records per
   segment (with slot_size=760, ~177K records per 128 MB segment). */
#define SLOTCASK_SEG_MAX_BYTES   (128ull * 1024 * 1024)

/* Streams per object — hardcoded by nproc per locked design.
   nproc <= 8  -> nproc;  nproc <= 16 -> 8;  else 16.
   On-disk (stream_id is in the keyfile entry) so changing this at runtime
   would orphan existing data. */
#define SLOTCASK_MAX_STREAMS     16

/* Keyfile shard count cap mirrors splits ceiling for the engine. */
#define SLOTCASK_MAX_SHARDS      4096

/* Per-shard slot ceiling: 2^31 (ENG-13, docs/plans/2026-12-02-engine-
   hardening.md D1). kf shards double via auto-resplit up to this cap —
   the largest power of two every 32-bit slot value (bitmap header slots,
   marker kf_slot, scan callbacks, bm_set/clear/test) holds without a
   format change, keeping the marker INSERT sentinel (UINT32_MAX)
   unreachable. At the cap, request-path writes that need a new slot on
   the shard are refused until the operator reshards (`vacuum
   --splits=N`; unreachable at normal sizing — the nightly auto-reshard
   sweep widens splits first, see kf_max_slots in slotcask.c). */

/* On-disk kf header (24 bytes, prefixes every kf file). `total` counts
   non-empty slots (live + tombstoned) — the resplit trigger metric, since
   tombstones still create lookup probe-chain pressure. `deleted` counts
   tombstones; live = total - deleted, computed when callers need it.
   Updates happen under the kf shard's wrlock (acquired via kfcache_acquire(
   writer=1)) — no atomics required. */
#define SLOTCASK_KF_MAGIC      0x31464B53u  /* 'SKF1' little-endian */
#define SLOTCASK_KF_VERSION    1u
#define SLOTCASK_KF_HDR_SIZE   24

typedef struct __attribute__((packed)) {
    uint32_t magic;          /* SLOTCASK_KF_MAGIC */
    uint32_t version;        /* SLOTCASK_KF_VERSION */
    uint64_t total;          /* non-empty slots (live + tombstoned) */
    uint64_t deleted;        /* tombstoned slots */
} SlotcaskKfHeader;

/* Per-shard slot count is chosen by tier, parameterised on `splits`:
     splits ≤ 16     → 512K slots/shard   (12 MB/shard — small DBs)
     splits ≤ 256    → 256K slots/shard   (6 MB/shard — medium)
     splits ≤ 1024   → 128K slots/shard   (3 MB/shard — large)
     splits ≤ 4096   → 64K  slots/shard   (1.5 MB/shard — very large)
   The tier only sizes an empty or freshly created file. A non-empty
   keyfile is always mapped at its own size (`kf_open_file`, readers and
   writers alike), so a shard's slot count always derives from its file
   size — never from this table. Total capacity at the 75 % growth
   trigger is non-decreasing as splits double; it is equal exactly where
   a tier step halves the slots (16/32, 256/512, 1024/2048). Per-shard
   auto-resplit at 75-80 % load doubles slots in place (no global rehash)
   up to the 2^31-slot per-shard growth ceiling (ENG-13 D1 — the
   2026-10-07 "no ceiling" decision is reversed; see the per-shard
   ceiling comment above and kf_max_slots in slotcask.c); the nightly
   auto-reshard sweep rebalances big objects into more splits. Resplit
   cost scales with the shard's entry count (~4-5 s at ~25M entries).
   Tuning history: started at 2M flat, dropped to 512K, then 128K flat,
   then per-tier (1M floor), now per-tier with a 512K floor.
   Public via slotcask_default_slots_for_splits(). */
size_t slotcask_default_slots_for_splits(int splits);

/* Keyfile entry header (24 B, packed). hash16 + 1B flag + 1B stream_id +
   2B file_id + 4B offset. The trailing 8 bytes (flag/stream/file/offset) are
   rewritten as one 8-byte group on repoint (a pwrite on window commits;
   readers are excluded by the kf cache lock); see kf_repoint. */
typedef struct __attribute__((packed)) {
    uint8_t  hash[16];
    uint8_t  flag;       /* 0=empty, 1=live, 2=tombstone */
    uint8_t  stream_id;
    uint16_t file_id;
    uint32_t offset;
} SlotcaskKfEntry;

/* On-disk record header (24 B, prefix of every slot): 16B hash + 2B klen +
   1B flag + 1B reserved + 4B vlen. flag at offset 18 mirrors the keyfile flag
   so a pwrite of one byte tombstones a slot. Layout matches the prototype so
   recovery code can scan segments byte-for-byte. */

/* ============================================================ kfcache */

/* Path-keyed cache of mmap'd keyfile shards. Entry holds (fd, mmap, size,
   slots_capacity, rwlock). Capacity from slotcask_init(). LRU eviction once
   half-full; rwlock-handoff to caller on get; release() drops the rwlock. */
typedef struct {
    int     slot;            /* cache slot index, or -1 if uncached fallback */
    int     writer;          /* 1 = held wrlock, 0 = held rdlock */
    int     fd;
    SlotcaskKfHeader *hdr;   /* points at byte 0 of the mmap (24-byte header) */
    SlotcaskKfEntry  *map;   /* points at byte 24 of the mmap (slot array) */
    size_t  map_size;        /* total mmap bytes (header + slots) */
    size_t  capacity;        /* slots in this shard = (map_size - 24) / 24 */
    int     map_stores;      /* window K stores go through the mapping (bulk windows
                                with >= BULK_MAPSTORE_MIN records, Linux); set and
                                cleared by bulk_apply_and_sync_kf_locked */
} SlotcaskKfHandle;

int  kfcache_init(int cap);    /* -1 with errno: nothing allocated */
void kfcache_shutdown(void);
/* Acquire (open or hit) a keyfile shard. writer=1 takes wrlock + creates if
   absent (sized to slots_capacity * 24B). writer=0 takes rdlock; fails if
   absent. Returns 0 on success, -1 on error. */
int  kfcache_acquire(SlotcaskKfHandle *h, const char *path,
                     size_t slots_capacity, int writer);
int  kfcache_try_acquire_rd(SlotcaskKfHandle *h, const char *path,
                            size_t slots_capacity);
void kfcache_release(SlotcaskKfHandle *h);
int  kfcache_sync_slots_locked(SlotcaskKfHandle *h,
                               const size_t *slots, size_t nslots,
                               int header_changed);

/* Fast-path acquire for read-only callers that hold a SlotRef.
   On gen match: takes rdlock and returns 0 without touching the table mutex.
   On gen mismatch (eviction since last open): falls through to kfcache_acquire,
   then updates *ref with the new (slot, gen). Always passes writer=0.
   db and kf_shard_id are used only on the slow path to refresh *ref.
   Note: void *db avoids a C scoping issue — struct SlotcaskDb is not yet
   visible at this point in the header. The definition in .c casts to the
   full type. */
int  kfcache_acquire_direct(SlotcaskKfHandle *h, SlotRef *ref,
                             const char *path, size_t slots_capacity,
                             void *db, int kf_shard_id);
int  kfcache_try_acquire_direct(SlotcaskKfHandle *h, SlotRef *ref,
                                const char *path, size_t slots_capacity,
                                void *db, int kf_shard_id);

/* Build the canonical kf shard path under a slotcask data_dir. Public
   wrapper around the internal kf_path_for so query.c (bitmap index path)
   can construct kf paths without duplicating the layout convention. */
void slotcask_kf_path(char *out, size_t outlen,
                      const char *data_dir, int shard_id);

/* ============================================================ segcache */

typedef struct {
    int     slot;
    int     writer;
    int     fd;
    uint8_t *map;            /* mmap'd region, full SLOTCASK_SEG_MAX_BYTES */
    size_t  map_size;        /* always SLOTCASK_SEG_MAX_BYTES on success */
} SlotcaskSegHandle;

int  segcache_init(int cap);   /* -1 with errno: nothing allocated */
void segcache_shutdown(void);
/* writer=1: create+mmap MAP_SHARED. writer=0: open+mmap, fail if absent. */
/* `create` controls O_CREAT + ftruncate-to-max in seg_open_file (set on
   write paths so the first write to a freshly-rotated segment file
   materialises it). `writer` controls the entry rwlock mode: 1 = wrlock
   (exclusive — used by callers that mutate cache state, e.g. recovery).
   Routine record writes use create=1, writer=0: rdlock is sufficient
   because each caller owns a unique reserved offset, and rdlock still
   serialises against eviction (which takes wrlock). */
int  segcache_acquire(SlotcaskSegHandle *h, const char *path,
                      int create, int writer);
void segcache_release(SlotcaskSegHandle *h);

/* Fast-path acquire for read-only callers that hold a SlotRef.
   On gen match: takes rdlock and returns 0 without touching g_segcache_lock.
   On gen mismatch: falls through to segcache_acquire and updates *ref.
   create must be 0 (read paths only). writer must be 0. */
int  segcache_acquire_direct(SlotcaskSegHandle *h, SlotRef *ref,
                              const char *path);

/* Deterministic TEST_BUILD-only pause hook for the single-partial-update
   regression seam. Installed by the daemon's test-control thread on an
   INSTALL message; fires at most once per install (the invocation takes and
   clears the stored pair atomically). `under_kf_wrlock` distinguishes the
   pre-fix stale-snapshot site (0) from the fixed under-lock callback site
   (1) so the test never relies on timing. Never present in production
   builds; no production code calls it. */
#ifdef TEST_BUILD
typedef void (*slotcask_test_after_old_fn)(int under_kf_wrlock, void *ctx);
void slotcask_test_set_after_old_hook(slotcask_test_after_old_fn fn, void *ctx);
void slotcask_test_after_old(int under_kf_wrlock);
#endif

#ifdef TEST_BUILD
/* C2 identity-epoch test seams. */
uint64_t slotcask_test_identity_stat_count(void);
uint64_t slotcask_test_identity_epoch(void);
void     slotcask_test_bump_identity_epoch(void);
typedef void (*slotcask_test_pre_install_fn)(void *ctx);
void slotcask_test_set_pre_install_hook(slotcask_test_pre_install_fn fn, void *ctx);
#endif

#ifdef TEST_BUILD
void segcache_test_force_identity_mismatches(int count);
int  segcache_test_identity_mismatches_remaining(void);
#endif

/* Test-only override for the segment rotation/allocation threshold. */
#ifdef TEST_BUILD
size_t slotcask_seg_max_bytes(void);
void slotcask_test_set_seg_max_bytes(size_t bytes);
void slotcask_test_set_ext_chunk(size_t bytes);   /* 0 = production chunk */
#else
#define slotcask_seg_max_bytes() SLOTCASK_SEG_MAX_BYTES
#endif

/* Test-only direct access to the per-shard marker slot (see slotcask.c,
   "Marker slot"): publish returns 0 durable / 1 unconfirmed / -1 failed /
   2 not applicable (busy, too large, unusable); read returns 0 valid active
   (batch id and body length out) / 1 inert / -1 I/O error. */
#ifdef TEST_BUILD
int marker_slot_test_publish(const char *kf_dir, int kf_shard, uint32_t batch_id,
                             const void *body, size_t len, char out_path[PATH_MAX]);
int marker_slot_test_read(const char *path, uint32_t *batch_id, size_t *body_len);
int marker_slot_test_clear(const char *path);
void marker_slot_test_fail_sync_ordinal(int n);
#endif

/* Test-only: make the next kf window-commit pwrite fail with errno `err`
   (nothing is written); the next kf sync then reports it. `surfaced()` is the
   number of pwrite failures a kf sync has reported since process start. */
#ifdef TEST_BUILD
void slotcask_test_kf_pwrite_fail_next(int err);
void slotcask_test_kf_pwrite_fail_nth(int n, int err);   /* fail the n-th kf pwrite of this thread */
int  slotcask_test_kf_recount_runs(void);                /* this thread: scans run */
int  slotcask_test_kf_recount_writes(void);              /* this thread: header rewrites */
void slotcask_test_marker_durable_fail(int n);          /* fail the next n marker durability confirmations */
int  slotcask_test_kf_pwrite_parked(void);   /* parked errno on this thread, 0 = none */
int  slotcask_test_kf_pwrite_surfaced(void);
#endif

/* Test-only: make seg_resync_graves_wide's open/fstat fail so
   slotcask_open fails closed (frontier scenario 10 pins the
   fail-closed behaviour of the wide resync; Task 10 of
   docs/plans/2026-11-17-kf-grave-frontier-fix.md). */
#ifdef TEST_BUILD
void slotcask_test_fail_wide_resync_opens(int on);
#endif

/* ============================================================ Per-stream pool */

/* Number of size-class buckets in the per-stream free pool.
   Bucket 0: capacity < 256B
   Bucket 1: capacity < 1024B
   Bucket 2: capacity < 8192B
   Bucket 3: capacity <= max_slot_size (catch-all) */
#define SLOTCASK_POOL_BUCKETS 4

typedef struct {
    uint16_t file_id;
    uint32_t offset;
    uint32_t capacity; /* actual slot size in bytes (24 + klen + vlen) */
} SlotcaskFreeSlot;

typedef struct {
    int             stream_id;
    char            stream_dir[PATH_MAX];

    /* Append path */
    pthread_mutex_t rotation_lock;
    uint32_t        active_file_id;
    uint64_t        reserve_off;
    /* Pre-extension state (docs/plans/2026-12-26-segment-preextend.md), all
       protected by rotation_lock. ready_end: bytes of active_file_id that
       are zero-written or hold data; claim_end >= ready_end (a claim is in
       flight while they differ); ext_* are claim sequence numbers. */
    uint64_t        ready_end;
    uint64_t        claim_end;
    uint64_t        ext_seq;
    uint64_t        ext_done_seq;
    uint64_t        ext_fail_seq;
    int             ext_errno;
    pthread_cond_t  ext_cv;

    /* Free pool — try_lock pattern; only one consumer at a time.
       Bucketed by slot capacity for variable-length format:
       bucket 0 < 256B, 1 < 1024B, 2 < 8192B, 3 = catch-all.
       All segments use variable-length records. */
    pthread_mutex_t   pool_lock;
    SlotcaskFreeSlot *free_slots[SLOTCASK_POOL_BUCKETS];
    size_t            free_count[SLOTCASK_POOL_BUCKETS];
    size_t            free_cap[SLOTCASK_POOL_BUCKETS];
} SlotcaskStream;

/* ============================================================ DB handle */

/* Callback for trimming record values before writing (VARIABLE format only).
   Returns the number of bytes of val that should be stored; must be ≤ vlen.
   Set db->trim_fn = NULL to disable. */
typedef size_t (*SlotcaskTrimFn)(const void *val, size_t vlen, void *ctx);

/* B3b: per-shard bounded admission queues for the bulk commit-chain
   merge. Opaque here; the definition lives in slotcask.c. */
typedef struct BulkGateWaiterQ BulkGateWaiterQ;

typedef struct SlotcaskDb {
    char    data_dir[PATH_MAX];
    int     num_shards;
    int     num_streams;
    int     slot_size;       /* max slot size; for varlen = 24 + max_key + max_value */
    size_t  slots_per_shard; /* per-shard kf capacity floor; individual
                                shards may have grown larger via auto-resplit */
    int     bulk_commit_window; /* records per commit window; 0 = default
                                      (16384, the KFM2 marker entry ceiling).
                                      db.env BULK_COMMIT_WINDOW. */
    /* Registry reference count; see slotcask_registry_get/put. */
    uint64_t reg_refs;

    /* W1: bitmask of recommended levels already logged by the reshard
       hint (reshard_hint_check). Levels are powers of two (8..4096),
       so bit = log2(level) — bits 3..12. 0 = nothing logged yet for
       this open. _Atomic: the check runs from parallel shard workers
       and per-shard insert paths with no common lock; fetch_or claims
       a level exactly once. The registry path callocs the struct
       (zero-init); slotcask_open memsets the whole struct. Resets on
       daemon restart — fine for a hint. */
    _Atomic unsigned reshard_hint_logged;

    SlotcaskStream *streams;

    /* Per-shard kf slot refs — populated at slotcask_open time, updated
       on gen mismatch. Array of num_shards entries; slot==-1 means not
       yet cached (safe initial value since the array is calloc'd). */
    SlotRef *kf_slot_refs;

    /* Per-stream segment slot refs. seg_slot_refs[stream_id] is an array
       of seg_slot_caps[stream_id] entries indexed by file_id.
       Allocated lazily (NULL until first segcache hit for that stream).
       seg_slot_caps[stream_id] is the allocated capacity of that array. */
    SlotRef **seg_slot_refs;
    int      *seg_slot_caps;

    /* Optional value trim callback. Called in insert_with_hooks / upsert_with_hooks
       to shorten vlen before writing. Lazily published on first use by any
       request thread (all publishers write the same (trim_fn, trim_ctx) pair
       for a given object, so a plain double-checked-locking init is safe);
       trim_init_lock serializes the publish, and trim_fn's atomic
       release/acquire pair ensures trim_ctx is visible to any thread that
       observes trim_fn != NULL. Readers must atomic-load trim_fn — never
       read the field directly. */
    _Atomic(SlotcaskTrimFn) trim_fn;
    void                   *trim_ctx;
    pthread_mutex_t         trim_init_lock;
    /* Per-kf-shard writer admission gates. Deferred requests take one gate
       at a time around that shard's complete pipeline; ordinary writers
       take exactly one around their mutation. Readers never take them. */
    pthread_mutex_t        *writer_gates;
    size_t                  writer_gates_inited;
    BulkGateWaiterQ        *writer_gate_waiters;
    size_t                  writer_gate_waiters_inited;
} SlotcaskDb;

/* Internal, request-thread-only scope; zero-initialize before begin.
 * Caller holds shared objlock and a registry pin through end.
 * Begin/end must run on the same thread. No nested reservation. */
typedef struct {
    SlotcaskDb *db;
    size_t acquired;
    unsigned char *borrowed;
} SlotcaskWriteReservation;
int slotcask_write_reservation_begin(SlotcaskDb *db,
                                      SlotcaskWriteReservation *r);
void slotcask_write_reservation_end(SlotcaskWriteReservation *r);
int slotcask_write_reservation_held(SlotcaskDb *db);

/* Test-only: write a synthetic `total` (and matching `deleted`) into a kf
   shard's header. Used by resplit tests to trip the 75 % trigger without
   inserting millions of records. Must be called between slotcask_open and
   the next kf-touching op; takes the kf wrlock internally. Returns 0 on
   success. NOT for production use. */
int slotcask_test_set_kf_total(SlotcaskDb *db, int shard_id,
                               uint64_t total, uint64_t deleted);
/* W1: TEST access to the kf slot radix sort (static in slotcask.c) —
   unit-tests the adaptive pass count above 2^24. */
void slotcask_test_radix_sort_sizes(size_t *a, size_t *scratch, size_t n);

#ifdef TEST_BUILD
/* ENG-13: the seam-independent production growth cap (the TEST_BUILD
   seam never affects this value). */
size_t slotcask_test_default_max_slots(void);
/* ENG-13: the kf_bmfix_prepare remap bound (2^31 allowed, larger refused). */
int slotcask_test_bmfix_cap_allows(size_t new_cap);
/* ENG-13: drive kfcache_resplit_locked directly (writer gate held for the
   duration, handle released before returning). Returns its rc with errno
   preserved. */
int slotcask_test_resplit(SlotcaskDb *db, int kf_shard_id, size_t new_cap);
/* 1 when `path` has a resident kfcache entry (read-only probe). */
int slotcask_test_kfcache_resident(const char *path);
/* Clear the process-wide pending-directory-sync table (AUD-KF-DIRSYNC). */
void slotcask_test_kf_dirsync_reset(void);
/* Bytes msync'd by kfcache_sync_slots_locked since the last reset. */
void slotcask_test_kf_sync_bytes_reset(void);
uint64_t slotcask_test_kf_sync_bytes(void);
/* Sync jobs outstanding at the last single write's index sync; -1 = none. */
int slotcask_test_overlap_jobs(void);
void slotcask_test_kf_pwrite_fail_sticky(int err);
void slotcask_test_kf_pwrite_fail_all(int err);
int slotcask_test_seg_flag_durable_count(void);
long slotcask_test_kf_pwrites(void);
/* kf shards msync'd by segment compaction since the last reset. */
void slotcask_test_compact_kf_syncs_reset(void);
/* Make light vacuum's consumed-range allocation fail once `from` - 1 slots
   have been consumed; 0 = off. */
void slotcask_test_fail_compact_range_alloc(int from);
uint64_t slotcask_test_compact_kf_syncs(void);
/* Fail the next n deferred finalize attempts after the kf apply succeeded. */
void slotcask_test_finalize_fail_after_kf(int n);
/* ENG-6: one-shot — the next deferred stage's rs->res_map calloc fails. */
void slotcask_test_res_map_fail_next(int n);
/* ENG-3: fail every finalize attempt of the Nth published window (1-based
   ordinal within one shard's finalize loop) before K. 0 disarms. */
void bulk_test_fail_window_finalize_ordinal(int n);
/* ENG-3 chain variant: fail every finalize attempt of chain member N
   (1-based; member 1 is the committer) before K. 0 disarms. */
void bulk_test_fail_member_finalize_ordinal(int n);
/* ENG-5 barrier-order tags (see bulk_barrier_seq_log in slotcask.c). */
enum {
    BULK_BARRIER_SEQ_INDEX_FLUSH = 1,
    BULK_BARRIER_SEQ_K_FLUSH     = 2,
    BULK_BARRIER_SEQ_T_STORE     = 3,
    BULK_BARRIER_SEQ_OWN_SLOT_SYNC = 4,  /* ENG-4 accept branch synced */
    /* a replay/legacy marker clear began (kfm2_clear_by_path_sync, logged
       on entry, not on success); the request barrier's batched unlink
       (kfm2_unlink_by_path) does not log it */
    BULK_BARRIER_SEQ_MARKER_CLEAR_BEGIN = 5,
    BULK_BARRIER_SEQ_A_SYNC = 6   /* activation sync pass finished */
};
void bulk_barrier_seq_log(uint64_t tag);
long bulk_barrier_seq_log_count(void);
uint64_t bulk_barrier_seq_log_at(int i);
void bulk_barrier_seq_log_reset(void);
/* ENG-1: dirty flag of the segcache entry for (sid, fid) — 0 clean,
   1 dirty, 0 when not cached, -1 on acquire failure. */
int slotcask_test_seg_dirty(SlotcaskDb *db, uint8_t sid, uint16_t fid);
/* ENG-1 red-proof counter: segment file groups that actually synced
   (were not skipped as clean) during the commit barrier's A pass. */
long slotcask_test_seg_sync_groups_a_pass(void);
void slotcask_test_seg_sync_a_pass_reset(void);
#endif

/* Sum the per-shard kf headers into total/deleted. live = total - deleted.
   Reads the 24-byte header of each kf shard under the rdlock — at splits=4096
   that's 4096 × 24B = 96 KB read, sub-millisecond once mmap'd. Returns 0 on
   success, non-zero if any shard fails to acquire. The kf header is updated
   atomically by slotcask_put / slotcask_delete and is the single source of
   truth for record counts; callers should prefer this over a separate counts
   file (which can go stale on ungraceful shutdown). */
int slotcask_sum_kf_totals(SlotcaskDb *db,
                           uint64_t *out_total, uint64_t *out_deleted);

/* Initialize global caches. Call once at process startup, after db.env load. */
int  slotcask_init(int kfcache_cap, int segcache_cap);
/* Save every dirty keyfile and segment entry; -1 when data may be unsaved. */
int  slotcask_cache_flush_all(void);
/* 1 when a keyfile or segment below `dir` has had a sync fail. */
int  slotcask_sync_failed_under(const char *dir);
#ifdef TEST_BUILD
void slotcask_test_sync_failed_reset(void);
int  slotcask_test_record_sync_failed(const char *path);
int  slotcask_test_uncached_sync_end(const char *path, int rc);
#endif
void slotcask_shutdown(void);

/* Compute the recommended stream count for this host. Public so callers can
   pass it to slotcask_open(); the engine's create-object path uses this. */
int  slotcask_streams_for_nproc(void);

/* Open (or create) an object's slotcask state. data_dir is the per-object root
   (e.g., $DB_ROOT/<dir>/<obj>). num_shards must be a power of 2 in
   [1, SLOTCASK_MAX_SHARDS]. slot_size is the schema-derived maximum record
   width (header + max key + max value, rounded to 8). Performs crash recovery
   if `.dirty` marker is present. */
/* Read-only validation of every stream directory and segment filename.
   Does not create, recover, select, truncate, or open a segment for write. */
int  slotcask_validate_segment_files(const char *data_dir, int num_streams);

int  slotcask_open(SlotcaskDb *db, const char *data_dir,
                   int num_shards, int num_streams, int slot_size);
void slotcask_close(SlotcaskDb *db);
/* msync every keyfile shard of an open handle through its kfcache mapping
   (truncate's empty tree). 0, or -1 with errno set. */
int slotcask_sync_all_kf(SlotcaskDb *db);

/* Direction-C seg compaction. For each stream, pair-merges sparse non-active
   seg files into denser ones — donor's live records are migrated into
   recipient's tombstone holes via kf_repoint_at_slot, then the donor file
   is unlinked. Active seg of each stream is never touched. Caller must hold
   objlock_wrlock for the object. *out_dropped (optional) receives the total
   number of seg files unlinked across all streams. Returns 0 on success. */
int  slotcask_compact_segs(SlotcaskDb *db, int *out_dropped);
/* As slotcask_compact_segs, plus *out_skipped = 1 when compaction was
   skipped because KFM2 markers are pending (or unreadable). */
int  slotcask_compact_segs_ex(SlotcaskDb *db, int *out_dropped,
                              int *out_skipped);

/* Returns the pool bucket index (0-3) for a slot of given capacity.
   max_slot_size is db->slot_size (the object's schema max). */
int  slotcask_bucket_for(uint32_t capacity, int max_slot_size);

/* Rebuild every kf shard in place, dropping flag=2 (tombstone) entries.
   After this, kf->total = live count and kf->deleted = 0 across all
   shards. Used by cmd_vacuum so the kf-derived "orphaned" counter drops
   to 0 (matching the pre-kf-derived behavior of the legacy text counts
   file). Holds each shard's wrlock for the rebuild duration. */
int  slotcask_compact_kf(SlotcaskDb *db, int *out_skipped);

/* Path of the bitmap file for (object, field, kf shard) as used by the bulk chain commit flush.
   Must equal bm_build_path() for the same inputs. Exposed for tests. */
void req_bitmap_file_path(char *out, size_t outlen,
                          const char *db_root, const char *object,
                          const char *field, int shard_idx);

/* Bitmap-remap crash markers (<data_dir>/indexes/.bmfix-NNN, see slotcask.c).
   marked_shards: count the pending markers, optionally filling a per-shard
   selection mask (out_mask NULL = count only; splits <= 0 with a mask set
   leaves the mask untouched). `.bmfix-disabled` is never a marker.
   A 1-8-lowercase-hex suffix below splits selects that shard; any other
   `.bmfix-*` name selects every shard. Returns the count (0 = none),
   -1 on opendir/readdir error, 0 for a missing indexes/ dir.
   clear: remove every marker (never the escape flag) and every leftover
   "<NNN>.bm.remap" temporary (call only after the object's indexes were
   rebuilt). 0 / -1. */
int  slotcask_bmfix_marked_shards(const char *data_dir, int splits,
                                  uint8_t *out_mask);
int  slotcask_bmfix_clear(const char *data_dir);
int  slotcask_bmfix_clear_covered(const char *data_dir, int splits, const uint8_t *covered);
/* Stage 3b heal marker `.bmfix-q<shard>` / `.bmfix-qall` (see slotcask.c):
   durable create (file + indexes/ fsync), idempotent; shard < 0 = all. */
int  slotcask_bmfix_heal_marker_write(const char *data_dir, int shard);
/* kf shards named by the object's pending KFM2 markers; -1 on scan failure. */
int  slotcask_marker_pending_kf_shards(const char *data_dir, int splits,
                                       uint8_t *out_mask);
#ifdef TEST_BUILD
void slotcask_test_fail_heal_marker_n(int n, const char *path_substr);
void slotcask_test_fail_bmclear_n(int n);
#endif
/* Remove leftover "<NNN>.bm.remap" temporaries only (startup, no marker). 0 / -1. */
int  slotcask_bmfix_sweep(const char *data_dir);

/* Escape flag (<data_dir>/indexes/.bmfix-disabled, empty file): written by
   startup when the bitmap repair failed and no KFM2 commit marker is
   pending; while present the object serves with bitmap planning disabled
   and record mutations refused until `reindex` heals it.
   exists: 1 / 0 / -1 on error. write: create/truncate + fsync file and
   indexes/ dir, 0 / -1 (errno preserved). remove: unlink + fsync dir;
   ENOENT is 0 with *removed = 0; *removed = 1 when a file was unlinked
   (removed may be NULL). */
int  slotcask_bmfix_disabled_exists(const char *data_dir);
int  slotcask_bmfix_disabled_write(const char *data_dir);
int  slotcask_bmfix_disabled_remove(const char *data_dir, int *removed);
/* Sticky process-wide gate (never cleared within a process): 0 = no object
   anywhere is disabled, so the check is one relaxed load with no disk
   access; otherwise the per-object flag's existence. -1 (unreadable flag)
   counts as disabled — a stuck flag only keeps the object read-only with
   bitmaps off, which is always correct. Saves/restores errno. */
extern _Atomic int g_bmfix_any_disabled;
int  slotcask_bmfix_object_disabled(const char *eff_root, const char *object);
/* fsync a directory file itself (open O_RDONLY|O_DIRECTORY, fsync).
   0 / -1 with errno preserved. */
int  fsync_dir(const char *dir_path);

/* ============================================================ Two-phase bulk fetch
 *
 * Resolved record location — output of phase 1 KF probe.
 * 24 bytes: 16B hash + 1B sid + 2B fid + 4B off + 1B padding.
 * Phase 2 (fetch) reads segment files at these locations. */
typedef struct __attribute__((packed)) {
    uint8_t  hash[16];
    uint8_t  sid;          /* stream id */
    uint16_t fid;          /* file id */
    uint32_t off;          /* byte offset in segment file */
    uint8_t  moved;        /* set by the fetch: rewritten since resolve */
} SlotcaskResolvedRec;

/* Whether a record that was rewritten between a lookup and its fetch is still
   wanted. Returns nonzero to deliver it. Called from IO pool threads. */
typedef int (*SlotcaskMatchFn)(const uint8_t hash16[16],
                               const void *value, size_t vlen, uint8_t hdr2,
                               void *arg);

/* ============================================================ Public CRUD */

/* Read. *val_out is malloc'd on success; caller frees. Returns 0 on success,
   -1 if missing or error. */
int slotcask_get(SlotcaskDb *db,
                 const void *key, size_t klen,
                 void **val_out, size_t *vlen_out);

/* Same read, also surfacing the record's generation byte (segment header
   byte 19: 0, NULLMAP, or PACKED|NULLMAP). out_hdr2 may be NULL. */
int slotcask_get_ex(SlotcaskDb *db,
                    const void *key, size_t klen,
                    void **val_out, size_t *vlen_out,
                    uint8_t *out_hdr2);

/* Stored value length of `key`, for sizing only: 0 when the lookup finds no
 * verified entry (absent, or its key could not be verified, in which case the
 * delete engine cannot read the value either), `on_error` when a handle or the
 * record cannot be read. */
size_t slotcask_value_len(SlotcaskDb *db, const void *key, size_t klen,
                          size_t on_error);

/* Stripped-down lookup. Returns 1 if the key exists (not tombstoned), 0 if
   missing, -1 on I/O error. No value copy. */
int slotcask_exists(SlotcaskDb *db, const void *key, size_t klen);

/* ============================================================ CAS hooks
 *
 * The plain slotcask_insert / _update / _delete are straight-line — no CAS,
 * no index hooks. The hook variants below give callers two callbacks that
 * fire at well-defined points under the kf-shard wrlock:
 *
 *   check_fn      — fires AFTER lookup (so it sees the current old record,
 *                   if any) but BEFORE any data is written. Caller validates
 *                   if_not_exists, criteria, etc.
 *
 *   pre_commit_fn — fires AFTER the new record is written to a segment but
 *                   BEFORE the kf entry is repointed/inserted (commit point).
 *                   Caller updates secondary indexes here. Returning non-zero
 *                   aborts: the freshly-written slot is tombstoned and
 *                   pushed to the free pool, no kf change happens.
 *
 * The kf-shard wrlock is held across both callbacks for the upsert path
 * (and the lookup → kf-mutation window for delete). Reads to the same shard
 * block while a CAS path is running. Phase-1-prototype-style fine-grained
 * lock acquisition can be reintroduced in the perf phase.
 */

typedef struct {
    /* NULL when key doesn't exist (fresh insert). Otherwise points to the
       OLD on-disk value bytes — caller must copy if it wants to retain
       past pre_commit return. */
    const uint8_t *value;
    size_t         vlen;
    /* Segment record header byte 19 for the OLD record (SREC_FLAG_NULLMAP
       generation flag). 0 = legacy record. Filled by slotcask whenever it
       materializes OLD. */
    uint8_t        hdr2;
} SlotcaskOldRecord;

/* Defined in types.h; slotcask.h may be included before types.h
   (SlotRef pattern above), so the update helpers below forward-declare it. */
struct TypedSchema;

/* §2.7 NEW-from-OLD composition core, shared by single update and every
   bulk-update form. Composes NEW (always the current nullmap layout) into
   out_buf — caller guarantees ts->total_size writable bytes — from OLD
   plus dense per-field patches. Per field i (out_null ordering rule:
   explicit null beats a value; field_vals[i] is NULL whenever
   field_null[i] is set):
     field_null && field_null[i]  → NULL: bit set, field bytes zero
     field_vals && field_vals[i]  → encode at prefix+offset (bit clear)
     neither                      → carry OLD forward: OLD nullmap bit
                                    ⇒ NULL; else bounded copy.
   Returns 0, or -1 when OLD's view is structurally invalid (fail closed;
   the caller must reject the write). Implemented in storage.c. */
int update_compose_new_from_old(const struct TypedSchema *ts,
                                const SlotcaskOldRecord *old,
                                uint8_t *out_buf,
                                char *const *field_vals,
                                const uint8_t *field_null,
                                char *err, size_t errsz);
/* Return 1 to proceed; 0 to abort with condition_not_met. NULL = always proceed. */
typedef int (*slotcask_check_fn)(const SlotcaskOldRecord *old, void *ctx);

/* Opt-in NEW-from-OLD constructor for the upsert path. When
   SlotcaskUpsertOpts.new_from_old is non-NULL, the slow upsert path builds
   the replacement record from the OLD bytes it reads while holding the
   kf-shard write lock, instead of trusting the caller's earlier snapshot.
   The callback runs after the built-in if_not_exists / require_existing /
   check gates have accepted the current OLD, and before segment
   reservation, segment writing, or pre_commit. The caller's earlier
   'value'/'vlen' are ignored in this mode. Output contract: '*out_vlen'
   must be 0 unless the callback sets it, and '*out_vlen <= out_capacity'
   is mandatory (the upsert path re-checks the final record-header/key/
   value size before reservation). Return 0 to commit the produced bytes;
   any non-zero return aborts the update without reserving a segment or
   tombstoning anything. The callback must not perform network I/O or
   re-enter the database. */
typedef int (*slotcask_new_from_old_fn)(const SlotcaskOldRecord *old,
                                         uint8_t *out_value,
                                         size_t out_capacity,
                                         size_t *out_vlen,
                                         void *ctx);

/* Optional owning alternative to new_from_old. The callback executes once
   against lock-protected OLD, after the existing condition gates and before
   segment reservation. It must not perform network I/O or database reentry.
   Slotcask initializes *out_value=NULL and *out_vlen=0. On success return 0
   with a non-NULL malloc/free-compatible buffer, including a zero-length value.
   On every return Slotcask owns any non-NULL *out_value: it frees rejected
   partial output and retains accepted output until the transaction and all
   hooks finish. Output must not alias OLD, schema storage or caller input.
   The buffer contains final actual bytes: neither input nor output is passed
   to trim_fn in this mode. The supplied value/vlen are ignored. Generation
   remains opts.record_hdr2; a constructor cannot change it.
   Nonzero return is a hard error, not condition_not_met. Set errno for a
   specific cause; zero errno falls back to EINVAL. Invalid success output is
   EINVAL; physical slot/uint32/segment overflow is EFBIG, checked before write.
   Missing OLD does not invoke the constructor unless the explicit
   new_from_old_alloc_on_insert option is set. Conditions always run first.
   new_from_old and new_from_old_alloc are mutually exclusive.
   This internal hook does not activate packed schemas or convert consumers. */
typedef int (*slotcask_new_from_old_alloc_fn)(const SlotcaskOldRecord *old,
                                             uint8_t **out_value,
                                             size_t *out_vlen, void *ctx);

/* Return 0 to commit; non-zero to abort. NULL = always commit. */
typedef int (*slotcask_pre_commit_fn)(const SlotcaskOldRecord *old,
                                       const uint8_t *new_value, size_t new_vlen,
                                       int is_update, void *ctx);

/* Two-phase hooks for indexed new-key inserts only (single-record and bulk
 * windowed paths).
 *
 * prepare_commit — fires AFTER the segment write, BEFORE the commit-intent
 *   marker exists. Must perform every check that can legitimately reject
 *   the write (e.g. bitmap distinct-value cap) and MUST NOT durably mutate
 *   index state. planned_kf_slot is the physical slot this record will
 *   commit to (see kf_plan_insert_slot). Returning non-zero rejects: no
 *   marker is ever written, the speculative segment slot is tombstoned,
 *   caller gets an ordinary error — never routed through fail-closed.
 *
 * apply_commit — fires AFTER the marker is durable, BEFORE kf is committed.
 *   Performs the actual index mutation. Returning non-zero here is always a
 *   genuine failure (I/O/OOM), never a policy rejection — per the
 *   commit-intent rule this is never rolled back; replayed (idempotent) or
 *   fails closed exactly like every other post-marker-fsync failure today.
 *
 * Return 0 to proceed, non-zero to reject/fail. These hooks are required
 * for an indexed fresh insert that also supplies pre_commit; slotcask must
 * reject a partial/missing pair with EINVAL rather than silently falling
 * back to the unsafe single-phase ordering. */
typedef int (*slotcask_prepare_commit_fn)(const uint8_t *new_value, size_t new_vlen,
                                           uint32_t planned_kf_slot, void *ctx);
typedef int (*slotcask_apply_commit_fn)(const uint8_t *new_value, size_t new_vlen,
                                         uint32_t planned_kf_slot, void *ctx);
/* Releases whatever prepare_commit staged (e.g. retained bitmap writer
 * handles), without applying it. Only reachable if prepare_commit
 * succeeded but something else (currently: the marker write itself)
 * failed before apply_commit could run — a narrow, rare I/O-failure
 * window. Optional: NULL is fine when prepare_commit stages nothing
 * that needs releasing. */
typedef void (*slotcask_abort_commit_fn)(void *ctx);

typedef struct {
    int                       if_not_exists;     /* fail if key exists (insert path) */
    int                       require_existing;  /* fail if key missing (update path) */
    /* Set to 1 if `check` may inspect OLD even on the INSERT path (i.e. it
       returns 0 when old is NULL — typical CAS-on-insert semantics). When
       0 (default), the fast path calls check(NULL) for new keys; check
       only sees OLD on the upgrade-to-update branch. When 1, the slow
       path is forced so OLD is loaded before check is called for both
       insert and update branches. */
    int                       check_needs_old;
    slotcask_check_fn         check;
    void                     *check_ctx;
    /* Opt-in NEW-from-OLD constructor (see slotcask_new_from_old_fn). When
       set, the slow upsert path is forced and the supplied 'value'/'vlen'
       are ignored — the callback produces the replacement from the OLD the
       upsert reads under the kf-shard wrlock. NULL = existing behavior. */
    slotcask_new_from_old_fn  new_from_old;
    void                     *new_from_old_ctx;
    /* Owning actual-sized alternative; see slotcask_new_from_old_alloc_fn.
       Existing callers leave both fields NULL. No persisted layout change. */
    slotcask_new_from_old_alloc_fn new_from_old_alloc;
    void                         *new_from_old_alloc_ctx;
    /* Allow this owning callback on a fresh key with old == NULL. Built-in
       if_not_exists/require_existing/check gates still run first. Invalid
       without new_from_old_alloc. Zero preserves the OLD-required contract. */
    int                           new_from_old_alloc_on_insert;
    slotcask_pre_commit_fn    pre_commit;
    void                     *pre_commit_ctx;
    /* Two-phase hooks — required together for a fresh indexed insert that
       also needs pre_commit-style index application (has_indexed_fields=1
       and pre_commit != NULL); slotcask rejects a partial/missing pair with
       EINVAL rather than silently falling back to the unsafe single-phase
       ordering. See slotcask_prepare_commit_fn / slotcask_apply_commit_fn
       above. Both share pre_commit_ctx. */
    slotcask_prepare_commit_fn prepare_commit;
    slotcask_apply_commit_fn   apply_commit;
    slotcask_abort_commit_fn   abort_commit;
    /* Optional out-params: when non-NULL, slotcask writes the target kf
       shard index + kf slot index here BEFORE invoking pre_commit. The
       pre_commit ctx can read them via its own pointer to the same
       storage. Used by bitmap-index updates which key by (shard, slot)
       rather than by hash. Existing callers leave these NULL and the
       fields are ignored — no behaviour change. */
    int                      *out_kf_shard;
    uint32_t                 *out_kf_slot;
    /* Set to 1 when the object has at least one indexed field. Gates the
       marker-write / index-sync / marker-clear sequence. Zero-index objects
       skip the entire marker path — segment-write + kf-repoint is already
       crash-safe without a third structure to reconcile. */
    int                       has_indexed_fields;
    /* When non-NULL, set to 1 only when a published marker could not be
       converged synchronously. The caller must return the distinct pending
       outcome; it must not report a successful mutation. */
    int                      *out_durability_degraded;
    /* Single-write plumbing: set to 1 only when THIS call's own commit marker
       was published and could not be converged or cleared (replay failed).
       Distinct from out_durability_degraded, which is also raised on a
       marker-gate failure where another write's marker is retained and this
       write was never applied. */
    int                      *out_published;
    /* Segment header byte 19 for the NEW record: 0 for legacy, NULLMAP
       for current typed encoders, NULLMAP|PACKED only for validated packed
       payloads. The codec is inactive in public object creation; recognizing
       transport flags does not publish or activate a packed schema. */
    uint8_t                   record_hdr2;
} SlotcaskUpsertOpts;

/* ============================================================ Bulk upsert
 *
 * Per-record kfcache_acquire/release pairs were the dominant cost in
 * bulk-insert-via-slotcask_upsert_with_hooks (the per-record kf-wrlock
 * acquisitions add up). The bulk primitive amortises that lock by
 * accepting a batch where every record hashes to the SAME kf-shard,
 * acquiring the wrlock once for the whole batch. Caller pre-buckets
 * records by kf_shard_id (the engine's bulk_insert_shard_worker_v2
 * already does so via compute_record_shard).
 */
typedef struct {
    /* input: caller fills */
    const void *key;
    size_t      klen;
    const void *value;
    size_t      vlen;
    void       *user_ctx;              /* passed to pre_commit per record */
    /* Per-record CAS: when set, this record is strict-insert regardless
       of the per-batch opts.if_not_exists. Used by auto-key bulk-insert
       to mark omit-key records (generated UUIDv4 / seq.next) as
       strict-insert while provided-key records in the same batch
       remain upsert. The primitive OR-combines this with opts->if_not_exists.
       Zero-init = today's behaviour (per-batch opts only). */
    int         if_not_exists;
    /* Optional: caller-provided OLD value. If old_value != NULL the bulk
       primitive uses it for pre_commit and skips its own segcache read
       — useful when the caller already has OLD in hand (bulk-update
       computes new_value from old_value, so it must read OLD anyway).
       Lifetime: caller owns the buffer; must outlive the bulk call. */
    const void *old_value;
    size_t      old_vlen;
    /* Segment header byte 19 for the NEW record (0, NULLMAP, or PACKED|NULLMAP)
       and for a caller-provided old_value. Zero-init = legacy. */
    uint8_t     hdr2;
    uint8_t     old_hdr2;
    /* Optional: the key's hash when the caller already computed it (bulk
     * insert/update). has_hash == 0 means the engine computes it; a set hash
     * must be that of exactly key/klen. */
    uint8_t     has_hash;
    uint8_t     hash[16];
    /* output: callee fills */
    int         status;                /* 0=ok, -2=cond_not_met, -1=error */
    int         was_update;
    /* ENG-13/D6: set with status=-1 when the record is a NEW key and its
       shard sits at the 2^31-slot growth ceiling (KF_PLAN_CAP_REACHED).
       Single-write callers map it to the KF_ECAP errno carrier. The bulk
       path reads the shard-level SlotcaskBulkShardInput.cap_reached
       instead (its stage refuses before per-record planning). */
    int         cap_reached;
    /* errno of a failed segment reservation (status=-1 from the append
       path, e.g. ENOSPC from a failed pre-extension); 0 otherwise. */
    int         stage_errno;
    uint32_t    slot_capacity;         /* on-disk capacity for this slot (varlen) */
    /* Physical location of the kf entry (insert: slot kf_put_new chose;
       update: slot kf_lookup found). Written BEFORE pre_commit fires so
       per-record bitmap updates can address the slot. */
    int         kf_shard;
    uint32_t    kf_slot;
} SlotcaskBulkRec;

typedef int (*slotcask_bulk_pre_commit_fn)(const SlotcaskOldRecord *old,
                                            SlotcaskBulkRec *rec,
                                            int is_update);

/* Compute the NEW record value from the OLD record per-record. Fires
   AFTER the batched OLD reads (Phase 1b) and BEFORE the seg writes
   (Phase 3). Used by bulk-update workers that derive each record's new
   value from its existing one (memcpy old → patch fields → return).
   Must populate rec->value and rec->vlen with the new bytes — the
   pointer must outlive the bulk call (typically a worker-allocated
   scratch slab keyed off rec->user_ctx).
   Return 0 to write, non-zero to skip (e.g. CAS rejection); skipped
   records get rec.status=-2 and the seg slot is never written. */
typedef int (*slotcask_bulk_value_fn)(const SlotcaskOldRecord *old,
                                       SlotcaskBulkRec *rec);

/* Two-phase, window-scoped hooks for indexed bulk-insert windows
 * (db->bulk_commit_window records per commit window; 0 = default 16384).
 *
 * prepare_window — fires once per window, on the bulk worker thread,
 *   BEFORE the window's batch marker exists. active[] lists indices into
 *   recs[] that still have a valid segment write and planned kf target.
 *   May reject an individual record for a legitimate policy condition
 *   (e.g. bitmap cap) by setting recs[active[i]].status = -1; must not
 *   durably mutate index state for any record, accepted or rejected.
 *   Returns 0 (window may proceed with whatever active[] holds after
 *   rejections) or non-zero for a hard staging failure (aborts the whole
 *   window, no marker written).
 *
 * apply_window — fires once per window, AFTER the batch marker is durable,
 *   BEFORE kf is committed for the window's surviving records. Performs
 *   the actual index mutations for every record in active[]. A non-zero
 *   return is always a genuine failure (I/O/OOM), never a policy
 *   rejection. MUST be safe to call more than once for the same window:
 *   forward replay after a post-marker failure may invoke it again on the
 *   same active[]. It must not free or otherwise consume any state it
 *   needs to redo the mutations on a subsequent call — that release is
 *   commit_done's job, not apply_window's. It never publishes Kf for a
 *   window whose apply never converges, and never reports
 *   durability_degraded on its own.
 *
 * commit_done — fires at most once per window, AFTER the window is fully
 *   durable (Kf published, old payloads tombstoned, marker cleared).
 *   Releases whatever prepare_window/apply_window staged (open bitmap
 *   writer handles, tracked buffers, queued index ops) now that no further
 *   replay of apply_window can occur for this window. Optional; NULL is
 *   fine for hooks that stage nothing apply_window needs to keep alive
 *   across a possible replay.
 *
 * abort_window — fires instead of apply_window when the window's batch
 *   marker never became durable (marker alloc/open/fsync failed, or every
 *   staged record was individually rejected before or during marker
 *   write). Releases whatever prepare_window staged (open bitmap writer
 *   handles, tracked buffers, queued index ops) without performing any
 *   index mutation — apply_window will never be called for this window,
 *   and neither will commit_done.
 *   Optional; NULL is fine for hooks that stage nothing durable-adjacent
 *   in prepare_window.
 *
 * Exactly one of {commit_done, abort_window, release_window} fires per
 * window whose prepare_window ran, after the coordinator's last possible
 * re-entry into apply_window for that window: commit_done on success
 * (direct or via forward replay), abort_window whenever no durable marker
 * evidence exists (a pre-M publication failure, or a window that planned
 * zero active records so M was skipped entirely — such a window was never
 * committed, even though the batch call may report success), release_window
 * on a post-M unresolved (EINPROGRESS) exit. A window that planned zero
 * active records routes to abort_window, never commit_done.
 *
 * A non-zero return from prepare_window is self-cleaning: the hook must
 * have fully released everything it staged before returning non-zero (and
 * after rejecting every active record). The coordinator fires no release
 * route after a failed prepare_window. */
/* Window hooks carry an opaque per-window state pointer owned by the hook
 * implementation: prepare allocates it via *out_window_state on success
 * (NULL is fine), apply receives it back, and exactly one terminal hook
 * (commit_done / release_window / abort_window) consumes it. slotcask
 * stores and returns the pointer opaquely — with deferred request
 * batching, several windows of one shard are prepared before any of them
 * is applied, so per-window staging cannot live in the shared ctx. */
typedef int (*slotcask_bulk_prepare_window_fn)(SlotcaskBulkRec *recs,
                                                const size_t *active,
                                                size_t nactive, void *ctx,
                                                void **out_window_state);
typedef int (*slotcask_bulk_apply_window_fn)(SlotcaskBulkRec *recs,
                                              const size_t *active,
                                              size_t nactive, void *ctx,
                                              void *window_state);
typedef void (*slotcask_bulk_terminal_window_fn)(void *ctx,
                                                  void *window_state);
typedef void (*slotcask_bulk_commit_done_fn)(void *ctx,
                                              void *window_state);
typedef void (*slotcask_bulk_abort_window_fn)(void *ctx,
                                               void *window_state);

typedef struct {
    int                          if_not_exists;     /* skip if key exists */
    int                          require_existing;  /* skip if key missing (bulk-update use) */
    slotcask_bulk_pre_commit_fn  pre_commit;        /* fired per record under kf wrlock; NULL = no-op */
    /* Set to 1 iff pre_commit will dereference the SlotcaskOldRecord *old
       arg. When 0 (e.g. non-indexed bulk-insert), the primitive skips the
       per-record read_record_value on UPDATE — that's the dominant per-
       record cost on update-heavy workloads. Hook still fires with
       old=NULL. Forced to 1 internally when value_compute is set. */
    int                          pre_commit_needs_old;
    /* Optional NEW-from-OLD compute hook — see slotcask_bulk_value_fn. */
    slotcask_bulk_value_fn       value_compute;
    /* Set to 1 iff value_compute actually overwrites rec->value/vlen (i.e.
       the caller's adapter wired a real new_from_old constructor, not just
       a check predicate). When 1, the P wave cannot durably stage a payload
       up front — the real NEW bytes aren't known until OLD is read under
       the kf-shard wrlock — so staging is deferred entirely to the M
       phase's per-record fallback. When 0 (check-only; value_compute is
       still non-NULL but never touches rec->value), the caller-supplied
       payload is already final and the P wave stages it as usual. */
    int                          value_rewrites_payload;
    /* Two-phase window hooks — required together for a fresh indexed bulk
       insert window (has_indexed_fields=1 and pre_commit != NULL); see
       slotcask_bulk_prepare_window_fn / slotcask_bulk_apply_window_fn
       above. Both share bulk_hook_ctx (not pre_commit's per-record ctx —
       the window hooks operate on the whole window at once). */
    slotcask_bulk_prepare_window_fn prepare_window;
    slotcask_bulk_apply_window_fn   apply_window;
    /* Fires at most once, after the window is fully durable (Kf published,
       old payloads tombstoned, marker cleared); see
       slotcask_bulk_commit_done_fn above. NULL if apply_window/prepare_window
       stage nothing that needs releasing after commit. */
    slotcask_bulk_terminal_window_fn commit_done;
    /* Fires at most once, on the post-M UNRESOLVED exit: the window's marker
       is (or may be) durable but the coordinator's in-process forward replay
       failed to converge, so the outcome is pending (EINPROGRESS). Durable
       recovery is owned by the on-disk marker from here on —
       kf_shard_marker_gate and startup replay re-derive every index mutation
       from marker + segment bytes and never re-enter this process's hooks —
       so the caller's process-local staging must be released now, exactly as
       commit_done would, without claiming the window reached durability.
       Distinct from abort_window: that name is contractually reserved for
       the pre-M case where no durable evidence exists. Optional; NULL is
       fine for hooks that stage nothing. */
    slotcask_bulk_terminal_window_fn release_window;
    slotcask_bulk_terminal_window_fn abort_window;
    void                            *bulk_hook_ctx;
    /* Gate: when 0, skip marker path entirely. Set from load_index_fields()
       same as the single-record path. */
    int                          has_indexed_fields;
    /* When non-NULL, set to 1 if kf+index converged but marker clear failed
       (safe degraded state). Caller propagates to wire response. */
    int                         *out_durability_degraded;
    /* Single-write plumbing: set to 1 only when THIS call's own commit marker
       was published and could not be converged or cleared (replay failed).
       Distinct from out_durability_degraded, which is also raised on a
       marker-gate failure where another write's marker is retained and this
       write was never applied. */
    int                         *out_published;
} SlotcaskBulkOpts;

/* 1 while this thread's index hooks must record files instead of syncing. */
int idx_touch_active(void);
/* Record one (field, idx shard) index file the current bulk window mutated,
   so bulk_apply_and_sync_indexes_locked can fdatasync each unique file once
   before the marker is cleared instead of every mutation syncing inline.
   No-op when no bulk apply_window is in flight (single-record paths keep
   their own sync contract). For IT_BITMAP, idx_shard is the kf shard and
   hash16 may be NULL. */
void idx_touch_record(const char *field, int idx_shard, int type,
                      const uint8_t hash16[16]);

/* Returns 0 if the batch ran (per-record results in recs[].status), -1 on
   hard error (kf_acquire failed). Records that hit if_not_exists,
   require_existing, or pre_commit returning non-zero get rec.status=-2
   with rec.was_update set from the existing key. */
int slotcask_bulk_upsert_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                     SlotcaskBulkRec *recs, size_t n,
                                     const SlotcaskBulkOpts *opts);

/* ============================================================ Bulk delete
 *
 * Same shape as bulk_upsert_in_kfshard but for deletes — no NEW value, no
 * seg writes, just indexed forward-diff + kf tombstones + batched seg
 * flag-flips.
 * 4 phases under one held kf wrlock:
 *   1a. kf_lookup per record. Records not found get status=-2.
 *   1b. Batched OLD reads (sorted by old_sid/old_fid) iff
 *       pre_commit_needs_old=1; otherwise skipped entirely.
 *   2.  Indexed windows: marker -> forward index diff -> kf tombstone;
 *       non-indexed callers: per-record pre_commit hook + kf_tombstone.
 *   3.  Post-kf-release: batched seg flag-flips, sorted by (old_sid,
 *       old_fid) — one segcache rdlock per unique seg file.
 *
 * Crash safety: indexed windows write a delete marker before the forward
 * index diff. An apply failure writes a durable abort sidecar and applies
 * the inverse, so OLD remains visible. A crash after the Kf tombstone but
 * before segment cleanup is recovered from the marker; non-indexed deletes
 * retain the simpler kf-tombstone commit point.
 */
typedef int (*slotcask_bulk_del_pre_commit_fn)(const SlotcaskOldRecord *old,
                                                SlotcaskBulkRec *rec);

/* Two-phase, window-scoped hooks for indexed bulk deletes, mirroring the
 * bulk-upsert window contract exactly. prepare_window — fires once per
 * window BEFORE the batch delete marker is durable; performs the forward
 * index diffs (old=OLD, new=NULL) for every active record but must NOT
 * tombstone kf slots (the primitive does that synchronously after a
 * successful apply). On apply_window failure the primitive writes the
 * batch abort sidecar, performs every inverse (old=NULL, new=OLD) while
 * the kf wrlock is held, rejects the records, and returns the original
 * apply error only after the sidecar was fsynced. abort_window frees
 * staging without writing. */
/* Delete windows use the same state-bearing hook contract as upserts —
 * the five fields below mirror SlotcaskBulkOpts's, including the terminal
 * trio (commit_done / release_window / abort_window). */
typedef int (*slotcask_bulk_del_prepare_window_fn)(
    SlotcaskBulkRec *recs, const size_t *active, size_t nactive, void *ctx,
    void **out_window_state);
typedef int (*slotcask_bulk_del_apply_window_fn)(
    SlotcaskBulkRec *recs, const size_t *active, size_t nactive, void *ctx,
    void *window_state);
typedef void (*slotcask_bulk_del_abort_window_fn)(void *ctx,
                                                   void *window_state);

typedef struct {
    slotcask_bulk_del_pre_commit_fn       pre_commit;
    int                                    pre_commit_needs_old;
    slotcask_bulk_del_prepare_window_fn   prepare_window;
    slotcask_bulk_del_apply_window_fn     apply_window;
    slotcask_bulk_terminal_window_fn      commit_done;
    slotcask_bulk_terminal_window_fn      release_window;
    slotcask_bulk_del_abort_window_fn     abort_window;
    void                                  *bulk_hook_ctx;
    int                                    has_indexed_fields;
    int                                   *out_durability_degraded;
    /* Single-write plumbing: set to 1 only when THIS call's own commit marker
       was published and could not be converged or cleared (replay failed).
       Distinct from out_durability_degraded, which is also raised on a
       marker-gate failure where another write's marker is retained and this
       write was never applied. */
    int                                   *out_published;
} SlotcaskBulkDeleteOpts;

int slotcask_bulk_delete_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                     SlotcaskBulkRec *recs, size_t n,
                                     const SlotcaskBulkDeleteOpts *opts);

/* ============================================================ Deferred
 * bulk request (per-shard commit pipelines).
 *
 * One synchronous request spans an entire cmd_bulk_* call: the caller
 * bucket-ises its records per kf shard and hands over one input per
 * touched shard. The coordinator dispatches one pipeline task per
 * touched shard to the IO pool — they run concurrently; per shard a
 * task takes that shard's writer gate and holds it for the shard's
 * full commit pipeline (gate replay → stage → payload flush → publish
 * → kf-dir fsync → finalize → commit barriers → marker clear →
 * terminal cleanup), never waiting on another gate while holding one.
 * Requests sharing a shard serialize only while each request runs that
 * shard's pipeline; readers never take the gate.
 *
 * Ownership: input records, option pointer targets, hook contexts, and
 * arenas remain owned by the caller and MUST stay valid until this call
 * returns (the per-window hook states flow through it opaquely).
 * Duplicate kf_shard_id inputs are rejected. */
typedef struct {
    int               kf_shard_id;
    SlotcaskBulkRec  *recs;
    size_t            nrecs;
    enum { SLOTCASK_BULK_INPUT_UPSERT = 1,
           SLOTCASK_BULK_INPUT_DELETE = 2 } kind;
    union {
        SlotcaskBulkOpts       upsert;
        SlotcaskBulkDeleteOpts delete_;
    } opts;                         /* copied by value by query_bulk */
    int rc;                         /* 0 ok, -1 failed, -2 pending */
    int error_no;                   /* first hard error for this shard */
    /* ENG-13: the stage refused this shard at the 2^31-slot growth ceiling
       (a capacity state, not a transient growth failure). Callers surface
       it as the per-record shard-full why rather than a retryable stage
       error. */
    int cap_reached;
} SlotcaskBulkShardInput;

/* The only new public operation. Synchronous. */
int slotcask_bulk_request_execute(SlotcaskDb *db,
                                  SlotcaskBulkShardInput *inputs,
                                  size_t ninputs);
/* Up-front memory-need helpers for bulk reserve-upfront (Task 4). */
size_t slotcask_bulk_request_bytes(int num_shards, size_t ninputs);
size_t slotcask_bulk_commit_bytes(const SlotcaskDb *db, size_t nrecs);

/* ============================================================ Bulk lookup
 *
 * For multi-exists / multi-get on slotcask. Same lock-amortisation
 * pattern as bulk_upsert / bulk_delete: one kf rdlock per call (not per
 * record), batched verify_stored_key sorted by (sid, fid) so the
 * segcache rdlock is held once per unique seg file. Caller pre-buckets
 * records so all hash to `kf_shard_id` (use compute_record_shard).
 *
 * bulk_lookup: rec.status = 0 (found+verified), -2 (not found / hash
 * collision miss), -1 (hard error). Reads no value bytes. */
int slotcask_bulk_lookup_in_kfshard(SlotcaskDb *db, int kf_shard_id,
                                      SlotcaskBulkRec *recs, size_t n);

/* For shard-id mapping use compute_record_shard(hash, splits) from
   types.h — the single version-aware helper that slotcask itself
   delegates to. */

typedef struct {
    int     was_update;             /* 1 if existing key was updated, 0 if created */
    int     condition_not_met;      /* 1 if check_fn or if_not_exists/require_existing rejected */
    /* On condition_not_met=1, malloc'd copy of the OLD record's value (NULL if
       no old record). Caller frees. */
    uint8_t *current_value;
    size_t   current_vlen;
    uint8_t  current_hdr2;   /* generation of current_value (segment byte 19) */
} SlotcaskUpsertResult;

/* ENG-13/D6 single-write errno carrier: the write was refused because its
 * shard sits at the 2^31-slot growth ceiling (a NEW-key insert at >= 75%
 * load). Deliberately OUTSIDE the system errno range and NOT ENOSPC
 * (real disk-full also reports ENOSPC); set immediately before the
 * single-write entry points return -1, mapped by storage.c to the
 * operator text below. */
#define KF_ECAP 100000

/* Operator text for the growth-ceiling refusal — shared verbatim by the
 * single-write mapping (storage.c, via KF_ECAP) and the per-record bulk
 * why (typed_bulk_insert.c, W_SHARD_FULL). */
#define SHARD_FULL_MSG \
    "kf shard full: 2^31 slot limit reached; vacuum or increase splits (vacuum --splits=N)"

/* Returns 0 on success (record written), -1 on hard error, -2 on
   condition_not_met. result->was_update / current_value are populated
   regardless of return code (current_value present only on -2 with old). */
int slotcask_upsert_with_hooks(SlotcaskDb *db, int stream_id_hint,
                                const void *key, size_t klen,
                                const void *value, size_t vlen,
                                const SlotcaskUpsertOpts *opts,
                                SlotcaskUpsertResult *result);

/* INSERT-only fast path with hooks. Skips the kf_lookup-with-verify pass
   that slotcask_upsert_with_hooks pays before deciding insert-vs-update —
   for INSERT semantics the lookup is wasted (we always insert, never
   update). Detection of an existing key happens implicitly via kf_put_new's
   probe: returns -2 with result->was_update=1 if the key already exists.

   Order: seg write → kf_put_new → pre_commit. Running pre_commit AFTER
   kf commit means a duplicate-key rejection (kf_put_new returns 1) bails
   cleanly without leaving stale index entries. The trade-off: if pre_commit
   fails AFTER kf success, the kf entry is committed but the indexes are
   incomplete — caller responsibility, matches existing behavior on rare
   pre_commit failures.

   Use only when the caller intends INSERT (not upsert) — typically when
   if_not_exists=true is set on cmd_insert/cmd_bulk_insert. opts.check and
   opts.if_not_exists/require_existing are honored. opts.pre_commit_needs_old
   is ignored (no OLD record on INSERT). */
int slotcask_insert_with_hooks(SlotcaskDb *db, int stream_id_hint,
                                const void *key, size_t klen,
                                const void *value, size_t vlen,
                                const SlotcaskUpsertOpts *opts,
                                SlotcaskUpsertResult *result);

/* Two-phase, single-record hooks for indexed deletes, mirroring the upsert
   window contract. prepare_commit fires after the delete marker is durable,
   before the kf tombstone, and performs the forward index diff
   (old=OLD, new=NULL); it must not tombstone the kf slot — the primitive
   does that synchronously after a successful apply. On apply failure the
   primitive writes the abort sidecar, performs the inverse (old=NULL,
   new=OLD) while the kf wrlock is held, rejects the record, and returns the
   original apply error only after the sidecar was fsynced. abort_commit
   frees staged resources without writing (optional). Both share
   pre_commit_ctx. */
typedef int (*slotcask_delete_prepare_fn)(const SlotcaskOldRecord *old,
                                          uint32_t kf_slot, void *ctx);
typedef int (*slotcask_delete_apply_fn)(const SlotcaskOldRecord *old,
                                        uint32_t kf_slot, void *ctx);
typedef void (*slotcask_delete_abort_fn)(void *ctx);

typedef struct {
    slotcask_check_fn   check;
    void               *check_ctx;
    /* Fires with the old record under the kf wrlock, after kf_lookup but
       before kf flag=2. Caller removes index entries. Return 0 to commit
       the deletion; non-zero to abort (kf untouched, no tombstone). */
    int (*pre_commit)(const SlotcaskOldRecord *old, void *ctx);
    void               *pre_commit_ctx;
    /* Set to 1 to opt OUT of the per-record read_record_value when
       neither `check` nor `pre_commit` will dereference the OLD record
       (e.g. non-indexed delete with no CAS). Default 0 = preserve the
       original behavior (always read OLD when a hook is set). pre_commit
       still fires; old is passed as NULL when this flag is on. */
    int                 skip_old_read;
    /* Optional out-params: when non-NULL, slotcask writes the kf shard
       index + the slot of the record being deleted here BEFORE invoking
       pre_commit. Used by bitmap-index updates which key by (shard,
       slot). Existing callers leave these NULL — no behaviour change. */
    int                *out_kf_shard;
    uint32_t           *out_kf_slot;
    /* Two-phase hooks for indexed deletes, mirroring the upsert window
       contract. prepare_commit — fires after OLD lookup but BEFORE the
       delete marker is durable, and may reject/stage policy checks without
       mutating indexes. apply_commit fires after the marker is durable and
       performs the forward index diff (old=OLD, new=NULL). It must not
       tombstone the kf slot; the primitive does that synchronously after a
       successful apply. On apply failure the primitive writes the abort
       sidecar, performs the inverse (old=NULL, new=OLD) while holding the
       kf wrlock, rejects the record, and only then returns the original
       apply error. abort_commit mirrors slotcask_abort_commit_fn (optional).
       When has_indexed_fields is set, apply_commit is mandatory and there is
       no legacy single-phase path. */
    slotcask_delete_prepare_fn prepare_commit;
    slotcask_delete_apply_fn   apply_commit;
    slotcask_delete_abort_fn   abort_commit;
    int                        has_indexed_fields;
    int                       *out_durability_degraded;
    /* Single-write plumbing: set to 1 only when THIS call's own commit marker
       was published and could not be converged or cleared (replay failed).
       Distinct from out_durability_degraded, which is also raised on a
       marker-gate failure where another write's marker is retained and this
       write was never applied. */
    int                       *out_published;
} SlotcaskDeleteOpts;

typedef struct {
    int      not_found;
    int      condition_not_met;
    uint8_t *current_value;
    size_t   current_vlen;
    uint8_t  current_hdr2;
} SlotcaskDeleteResult;

int slotcask_delete_with_hooks(SlotcaskDb *db,
                                const void *key, size_t klen,
                                const SlotcaskDeleteOpts *opts,
                                SlotcaskDeleteResult *result);

/* ============================================================ Registry
 *
 * Process-wide cache of per-object SlotcaskDb handles. Lazy-opened on first
 * slotcask_registry_get() call; remains alive until shutdown or explicit
 * invalidate (drop-object, schema mutation that changes splits/streams/
 * slot_size). Footprint per entry is small (per-stream rotation lock + free
 * pool — keyfile/segment mmaps live in kfcache/segcache, not here).
 *
 * Keyed by (effective_root, object) where effective_root = "$DB_ROOT/<dir>".
 * That matches how the engine's cmd_* functions receive db-root context
 * (server.c builds the effective root once at dispatch time).
 *
 * Returns NULL on open failure (logged via fprintf to stderr).
 *
 * The pointer is REFCOUNTED: each slotcask_registry_get() call takes one
 * reference that the caller MUST release exactly once with
 * slotcask_registry_put() (or the SDB_REG_REF scoped guard below) when
 * the pointer is no longer needed — including on early-return paths.
 * slotcask_registry_invalidate() unlinks the entry and flushes the
 * kfcache/segcache prefixes immediately; the struct itself is closed and
 * freed by the last put(). Only pointers obtained from
 * slotcask_registry_get() are put()-able: a SlotcaskDb opened directly
 * via slotcask_open() keeps its existing open/close pairing.
 */
typedef struct {
    int splits;            /* num_shards for the keyfile */
    int slot_size;         /* max per-record byte width (slot_size for fixed, max for variable) */
    int streams;           /* persisted at create time, hardcoded by nproc */
} SlotcaskSchemaInfo;

SlotcaskDb *slotcask_registry_get(const char *effective_root,
                                  const char *object,
                                  const SlotcaskSchemaInfo *info);

/* Release one reference taken by slotcask_registry_get(). NULL tolerated.
   The last put() (transition 1→0) runs slotcask_close + free. */
void slotcask_registry_put(SlotcaskDb *db);

static inline void slotcask_registry_ref_release(SlotcaskDb **pp) {
    if (pp) slotcask_registry_put(*pp);
}

/* Scoped guard for a confined registry reference. */
#define SDB_REG_REF __attribute__((cleanup(slotcask_registry_ref_release)))

void slotcask_registry_invalidate(const char *effective_root,
                                  const char *object);

void slotcask_registry_shutdown(void);

#ifdef TEST_BUILD
/* Registry probe-chain introspection for test-slotcask-registry-tombstone.
   All three scan under the registry lock. */
/* Home bucket of <effective_root>:<object>. */
int slotcask_test_reg_home_slot(const char *effective_root, const char *object);
/* FULL-table scan (never the probe): number of LIVE entries whose key is
   <effective_root>:<object> (0 = not registered; >1 = duplicate). */
int slotcask_test_registry_contains(const char *effective_root,
                                    const char *object);
/* Slot of the first LIVE entry for the key (full-table scan), or -1. */
int slotcask_test_registry_slot_of(const char *effective_root,
                                   const char *object);
/* Slot state: 0 EMPTY, 1 LIVE, 2 OPENING, 3 TOMB; -1 for an out-of-range
   slot. Slot index is reduced modulo the bucket count. */
int slotcask_test_reg_slot_state(int slot);
#endif

/* ============================================================ Query primitives
 *
 * Below APIs feed the query layer (find/count/aggregate/keys/fetch). Both
 * exist because the engine needs to:
 *   1. Walk every live record across all keyfile shards (full-table scan).
 *   2. Look up records by hash16 alone (index-driven access — the btree
 *      stores hashes, not keys).
 *
 * Both callbacks receive raw payload pointers backed by the segment mmap. The
 * pointers are valid only for the duration of the cb invocation — the
 * underlying segcache rdlock is dropped on return. Callers that need the
 * data past the cb (collecting keys for later emit) must copy it.
 */

/* cb returns 0 to continue, 1 to stop the walk early. hdr2 = segment
   record header byte 19 (generation flags: 0, NULLMAP, or PACKED|NULLMAP). */
typedef int (*SlotcaskScanCb)(const uint8_t hash16[16],
                               const void *key, size_t klen,
                               const void *value, size_t vlen,
                               uint8_t hdr2, void *ctx);

/* Like SlotcaskScanCb, plus the caller's input position. Runs under the
   shard's kf reader: it must not re-enter slotcask or btree APIs.
   Nonzero stops the whole call. */
typedef int (*SlotcaskIndexedScanCb)(size_t idx, const uint8_t hash16[16],
    const void *key, size_t klen, const void *value, size_t vlen,
    uint8_t hdr2, void *ctx);
/* Probe each hash (all must route to kf_shard) once and deliver every live
   record under ONE kf reader, ordered by segment location. 0 = done or
   stopped by cb; -1 with errno: EINVAL, ENOMEM, EUCLEAN, EILSEQ, or the
   kf/segment acquire errno. Absent hashes get no callback. Keys are not
   compared: the caller checks them. */
int slotcask_kf_shard_fetch_checked(SlotcaskDb *db, int kf_shard,
    const uint8_t (*hashes)[16], size_t n, SlotcaskIndexedScanCb cb, void *ctx);
size_t slotcask_kf_shard_fetch_bytes_per_hash(void);
/* Hashes of every live record in one kf shard, in segment order, copied under
   the shard's read lock. The caller frees *hashes (NULL when there are none). */
int slotcask_kf_shard_live_hashes(SlotcaskDb *db, int kf_shard,
                                  uint8_t (**hashes)[16], size_t *n);
/* Bytes per record the exists/not-exists lookup allocates beyond SlotcaskBulkRec. */
size_t slotcask_bulk_lookup_bytes_per_rec(void);

/* Strictly validate every flag=1 kf entry against its backing segment.
   Caller must hold objlock_wrlock, so a failed check cannot be a concurrent
   repoint race. Returns 0 when all entries are valid, 1 when one or more
   entries are invalid, and -1 when the kf itself cannot be read. */
int slotcask_validate_live_refs(SlotcaskDb *db, uint64_t *out_invalid);

/* Sequential, fail-closed live walk. Caller holds objlock_wrlock, or —
   live guarded-write use (conditional-writes F2) — the object's shared
   objlock with the same registry instance pinned and every writer gate
   reserved. Returns 0 for a complete walk, 1 for callback-requested
   stop, -1 on any unreadable or invalid live reference. Does not
   silently skip. */
int slotcask_walk_live_strict(SlotcaskDb *db, SlotcaskScanCb cb, void *ctx);
/* Checked ordinary-reader counterparts. Use the existing per-shard cache read
 * handles (no writer gate/reservation, no new lock/order/global snapshot).
 * Caller pins matching registry/schema and holds the object read lock.
 * Callbacks borrow the current record while KF/segment handles remain live;
 * validate/render bounded owned output only, never perform client I/O or
 * nested storage/pool work. Returns 0 complete/miss, 1 callback stop, -1 invalid
 * or unreadable reference. Cache handles are released on every return path. */
int slotcask_walk_live_checked(SlotcaskDb *db,SlotcaskScanCb cb,void *ctx);
/* Slot-order skip walk (kept for `keys`, which has no cursor); skips live
   keyfile entries before accessing segments and validates emitted records. */
int slotcask_walk_live_skip_checked(SlotcaskDb *db, int64_t skip_n,
    SlotcaskScanCb cb, void *ctx);
/* Stable keyset cursor position: (kf shard id, hash16 memcmp order). */
typedef struct { int shard; uint8_t hash[16]; } SlotcaskCursorPos;
/* Keyset walk in (shard, hash16) order. `after` resumes strictly after the
   given position (NULL = start); `offset` skips exactly `offset` live entries
   in the same order (mutually exclusive with `after`). Selects the next
   `limit` entries with a lazily grown bounded heap (capacity charged to
   *retained_bytes against budget_bytes; ENOMEM when exceeded), then emits
   them ascending through the checked checked-record path while holding one
   keyfile read handle per shard from scan through emission. *last is updated
   to each entry's position before its callback runs. Returns 0 complete,
   1 callback stop, -1 error. */
int slotcask_walk_live_after_checked(SlotcaskDb *db,
    const SlotcaskCursorPos *after, int64_t offset, size_t limit,
    size_t budget_bytes, size_t *retained_bytes,
    SlotcaskScanCb cb, void *ctx, SlotcaskCursorPos *last);
int slotcask_lookup_by_hash_checked(SlotcaskDb *db,const uint8_t hash[16],SlotcaskScanCb cb,void *ctx);


/* Walk every live (flag=1) record. Parallelized across keyfile shards
   internally; cb may run on multiple threads — caller's ctx is responsible
   for its own synchronization. */
int slotcask_walk_live(SlotcaskDb *db, SlotcaskScanCb cb, void *ctx);
/* For a rebuild, whose old files do not change: like the walk above, but `cb`
   may return 2 to have `flush` run with no keyfile or segment held before the
   walk goes on. 1 stops the walk. Returns -1 with errno when a handle cannot be
   taken or `flush` fails. */
int slotcask_walk_live_paced(SlotcaskDb *db, SlotcaskScanCb cb,
                             int (*flush)(void *ctx), void *ctx);

/* Same as slotcask_walk_one_shard but the callback also receives the
   kf slot index. Used by the bitmap-index reindex path which needs to
   key bit positions by (kf_shard, kf_slot).

   Caller must hold `kh` for `kf_shard_id` for the entire call. This
   function neither acquires nor releases it; making ownership explicit
   lets callers establish any outer cross-cache lock order before walking. */
typedef int (*SlotcaskScanSlotCb)(uint32_t slot, const uint8_t hash16[16],
                                   const void *key, size_t klen,
                                   const void *value, size_t vlen,
                                   uint8_t hdr2, void *ctx);
int slotcask_walk_one_shard_slots_locked(SlotcaskDb *db, int kf_shard_id,
                                          const SlotcaskKfHandle *kh,
                                          SlotcaskScanSlotCb cb, void *ctx);

/* Pre-grow all kf shards to absorb `total_new` upcoming inserts without
   triggering inline resplits mid-insert. Bulk-insert dispatchers should
   call this once per request, before workers start writing segments. */
int slotcask_pregrow_kf(SlotcaskDb *db, size_t total_new);
/* Pre-grow one specific kf shard for `add_records` upcoming inserts. */
int slotcask_pregrow_kf_shard(SlotcaskDb *db, int kf_shard_id,
                              size_t add_records);

/* Per-shard walker, used by the engine to parallelise scans across kf
   shards while keeping engine-side state (thread-local output streams,
   etc.) under the engine's own per-worker control. `stop_flag` is a
   shared int (caller's scope, atomic 0/1) that any worker can flip to
   abort the run; pass NULL to disable. Returns 0 on success or normal
   stop, -1 on bad args. */
int slotcask_walk_one_shard(SlotcaskDb *db, int kf_shard_id,
                             SlotcaskScanCb cb, void *ctx,
                             int *stop_flag);

/* Single-shard form for callers that own the parallel fan-out (the
   query bridge needs per-worker thread state such as g_out). */
int slotcask_scan_live_kf_one(SlotcaskDb *db, int kf_shard_id,
                              SlotcaskScanCb cb, void *ctx,
                              int *stop_flag);

/* Count live records by walking kf entries only — no seg I/O.
   For callers (diagnostics, tests) that only need the total count,
   not the values; `count` itself sums the kf headers instead
   (slotcask_sum_kf_totals). ~50× faster than slotcask_walk_live on a counter
   workload at 1M records. */
int64_t slotcask_count_live(SlotcaskDb *db);

/* Look up by hash16 only (index-driven access). Walks the keyfile shard for
 * `hash16`, invokes cb for each live entry whose hash matches. Almost
 * always 0 or 1 invocation per call (hash collisions are rare). cb returning
 * 1 stops further probing. */
/* Guard-only strict single-hash lookup (conditional-writes F2). Unlike
   slotcask_lookup_by_hash, never skips an unreadable live reference:
   any validation failure is -1 (unproven), never a miss. Caller holds
   the shared object lock and every writer gate (Task 4). Sole caller is
   query.c's guard_has_other and the private packed CSV multi-read backend. */
int slotcask_guard_lookup(SlotcaskDb *db, const uint8_t hash16[16],
                          SlotcaskScanCb cb, void *ctx);

int slotcask_lookup_by_hash(SlotcaskDb *db, const uint8_t hash16[16],
                             SlotcaskScanCb cb, void *ctx);
int slotcask_lookup_by_hash_try(SlotcaskDb *db, const uint8_t hash16[16],
                                SlotcaskScanCb cb, void *ctx);

/* ============================================================ Two-phase bulk fetch */

/* The bulk fetches below follow a record that was rewritten since it was
   looked up only through these forms, and deliver it if `match` accepts its
   new value. The plain forms leave such a record out. */
int slotcask_bulk_fetch_resolved_match(SlotcaskDb *db,
        SlotcaskResolvedRec *recs, size_t n, void *ctx, SlotcaskScanCb cb,
        SlotcaskMatchFn match, void *match_arg);
int slotcask_bulk_resolve_and_fetch_match(SlotcaskDb *db,
        const uint8_t (*hashes)[16], size_t n, void *ctx, SlotcaskScanCb cb,
        SlotcaskMatchFn match, void *match_arg);

/* Fetch records from pre-resolved locations.
   Partitions input by KF shard and revalidates each record's KF entry
   under one reader per partition (a concurrent repoint between resolve
   and fetch retires the record instead of reading a stale segment slot),
   then groups survivors by (sid, fid) and dispatches parallel_for_io
   across unique segment files. Each segment file is opened once via
   segcache. Records are verified via seg_rec_live_with_hash before
   callback. Callback signature matches existing SlotcaskScanCb.
   Returns 0 on success, -1 on error. */
int slotcask_bulk_fetch_resolved(SlotcaskDb *db,
                                  SlotcaskResolvedRec *recs,
                                  size_t n,
                                  void *ctx,
                                  SlotcaskScanCb cb);

/* Resolve + fetch in one call (wraps both phases above).
   Same callback signature as slotcask_bulk_fetch_resolved.
   This is the primary entry point for callers with hashes. */
int slotcask_bulk_resolve_and_fetch(SlotcaskDb *db,
                                     const uint8_t (*hashes)[16],
                                     size_t n,
                                     void *ctx,
                                     SlotcaskScanCb cb);

/* Compute the starting slot index for hash in a KF of capacity `cap`.
 * Public so hot loops can inline the probe without per-hash acquire. */
size_t kf_slot_for(const uint8_t hash[16], size_t cap);

/* Size `fd` to `size` bytes (ftruncate) and, on Linux, reserve the blocks
 * with fallocate(2) — a kf mapping store into a sparse hole faults with
 * SIGBUS on a full disk, the reservation fails here with ENOSPC instead.
 * Unsupported filesystems (and macOS, which has no fallocate) fall back to
 * the sparse extend with one log line per process; test builds default to
 * the sparse path (see shard_test_ctl.h). Public so tests can drive it
 * directly. */
int kf_alloc_file(int fd, size_t size);

/* Build the canonical kf shard path under a data_dir.
 * Public so query workers can pre-open KF handles. */
void kf_path_for(char out[PATH_MAX], const char *data_dir, int shard_id);

#ifdef TEST_BUILD
int  slotcask_test_reserve(SlotcaskDb *db, int stream, size_t rec_size,
                           uint32_t *fid, uint32_t *off);
void slotcask_test_stream_state(SlotcaskDb *db, int stream, uint32_t *fid,
                                uint64_t *reserve_off, uint64_t *ready_end,
                                uint64_t *claim_end);
#endif

#endif

/* Checked bulk counterparts keep existing shard/segment batching and pool
 * dispatch, with explicit allocation/unreadable-reference failure status. */
int slotcask_bulk_lookup_in_kfshard_checked(SlotcaskDb*,int,SlotcaskBulkRec*,size_t);
int slotcask_bulk_resolve_and_fetch_checked(SlotcaskDb*,const uint8_t (*)[16],size_t,void*,SlotcaskScanCb);
