#include "typed_index.h"
#include "types.h"
#include "typed_bulk_insert.h"
#include "slotcask.h"
#include "query_internal.h"
#include "shard_test_ctl.h"
#include <stdatomic.h>
#include <dirent.h>
#include <pthread.h>
#include <sys/mman.h>
#include <unistd.h>

#ifdef TEST_BUILD
/* Deterministic OOM injection for bulk_upd_json_run (precedent:
   index.c's g_index_spill_open_fail_errno). Armed with the number of
   allocations to fail: each checked allocation site decrements and the
   site that reaches 0 behaves as if malloc returned NULL. 0 = never. */
static int g_bulk_upd_test_fail_alloc;

void bulk_upd_json_test_set_fail_alloc(int fail_n) {
    g_bulk_upd_test_fail_alloc = fail_n;
}
#endif

#ifdef TEST_BUILD
/* Deterministic injection for the v2 bulk-insert bitmap/trigram staging
   allocation (same precedent as g_bulk_upd_test_fail_alloc): armed N
   fails the Nth staging allocation; 0 = never. */
static int g_bulk_ins_payload_test_fail_alloc;

void bulk_ins_payload_test_set_fail_alloc(int fail_n) {
    g_bulk_ins_payload_test_fail_alloc = fail_n;
}
#endif

/* ========== BULK INSERT ========== */

/* Bulk ops use the v2 slotcask storage backend (registry-cached SlotcaskDb handles). */

/* ---- Shared worker types for parallel index builds ---- */
typedef struct {
    char ipath[PATH_MAX];
    BtEntry *pairs;
    size_t pair_count;
    int out_error;
    int out_errno;
} IdxBuildArg;
static void *idx_build_worker(void *arg) __attribute__((unused));
static void *idx_build_worker(void *arg) {
    IdxBuildArg *ib = (IdxBuildArg *)arg;
    /* Merge-rebuild: sort new entries, merge with existing tree, rebuild from scratch.
       Much faster than btree_insert_batch for large datasets because it uses sequential
       I/O (leaf scan + bulk_build) instead of random B+ tree insertions. */
    ib->out_error = btree_bulk_merge(ib->ipath, ib->pairs, ib->pair_count);
    ib->out_errno = ib->out_error ? errno : 0;
    return NULL;
}

/* Per-field bulk-merge that runs all idx_n shards' merges serially inside one
   worker. Trades shard-level parallelism for thread-pool dispatch efficiency:
   the prior layout dispatched nfields × idx_n tiny tasks (e.g. 14 × 16 = 224)
   into the 16-thread pool, paying full task-dispatch + parallel_for queue
   overhead per shard. The bench showed insert-with-pre-existing-indexes
   ~30 % slower than the pre-2026.05.1 single-file layout for that reason —
   bulk_merge's actual work-per-call is tiny (a few ms once warm), so the
   per-task overhead dominates. With nfields workers (≤16 in practice) the
   pool dispatches in one wave; each worker streams the 16 per-shard merges
   sequentially using its own thread, which the kernel page-cache handles
   well because consecutive shards of the same field share access patterns. */
typedef struct {
    const char *db_root;
    const char *object;
    const char *field;
    int splits;
    BtEntry *new_entries;     /* not owned; values freed by caller */
    size_t   new_count;
    int      out_error;
    int      out_errno;
    void *memory; /* packed bridge only */
} IdxFieldArg;

static void *idx_build_field_worker(void *arg) {
    IdxFieldArg *fa = (IdxFieldArg *)arg;
    fa->out_error = 0;
    fa->out_errno = 0;
    if (fa->new_count == 0) return NULL;
    int idx_n = index_splits_for(fa->splits);

    size_t allocation_bytes=(size_t)idx_n*3*sizeof(size_t)+fa->new_count*sizeof(BtEntry);
    if(typed_bulk_index_memory_take(fa->memory,allocation_bytes)){
        fa->out_error=-1;fa->out_errno=ENOMEM;return NULL;
    }
    /* Bucket-sort new_entries by idx_shard. */
    size_t *counts  = calloc((size_t)idx_n, sizeof(size_t));
    size_t *offsets = calloc((size_t)idx_n, sizeof(size_t));
    BtEntry *parted = malloc(fa->new_count * sizeof(BtEntry));
    if (!counts || !offsets || !parted) {
        LOG_ERROR(LOG_SUB_QUERY, "idx_build_field_worker: alloc failed for field %s (new_count=%zu)", fa->field, fa->new_count);
        free(counts); free(offsets); free(parted);
        fa->out_error = -1;
        fa->out_errno = ENOMEM;
        typed_bulk_index_memory_release(fa->memory,allocation_bytes);
        return NULL;
    }
    for (size_t i = 0; i < fa->new_count; i++)
        counts[idx_shard_for_hash(fa->new_entries[i].hash, fa->splits)]++;
    size_t acc = 0;
    for (int s = 0; s < idx_n; s++) { offsets[s] = acc; acc += counts[s]; }
    size_t *cursor = calloc((size_t)idx_n, sizeof(size_t));
    if (!cursor) {
        LOG_ERROR(LOG_SUB_QUERY, "idx_build_field_worker: calloc cursor failed (idx_n=%d)", idx_n);
        free(counts); free(offsets); free(parted);
        fa->out_error = -1;
        fa->out_errno = ENOMEM;
        typed_bulk_index_memory_release(fa->memory,allocation_bytes);
        return NULL;
    }
    for (size_t i = 0; i < fa->new_count; i++) {
        int s = idx_shard_for_hash(fa->new_entries[i].hash, fa->splits);
        parted[offsets[s] + cursor[s]++] = fa->new_entries[i];
    }
    free(cursor);

    /* Serial per-shard bulk_merge — same ops as before, just in one thread. */
    for (int s = 0; s < idx_n; s++) {
        if (counts[s] == 0) continue;
        char path[PATH_MAX];
        build_idx_path(path, sizeof(path), fa->db_root, fa->object, fa->field, s);
        if (btree_bulk_merge(path, parted + offsets[s], counts[s]) != 0) {
            fa->out_error = -1;
            fa->out_errno = errno;
            bt_publish_result publish = btree_bulk_merge_publish_result();
            const char *state = publish == BT_PUBLISH_PRE_RENAME_FAILED
                              ? "pre-rename-failed"
                              : publish == BT_PUBLISH_POST_RENAME_FSYNC_FAILED
                              ? "post-rename-durability-unconfirmed"
                              : "bulk-merge-failed";
            LOG_ERROR(LOG_SUB_QUERY,
                      "idx_build_field_worker: field=%s shard=%d target=%s state=%s errno=%d (%s)",
                      fa->field, s, path, state, fa->out_errno,
                      strerror(fa->out_errno));
            break;
        }
    }

    free(parted);
    free(counts);
    free(offsets);
    typed_bulk_index_memory_release(fa->memory,allocation_bytes);
    return NULL;
}

/* Partition `pairs` (of total `count`) by idx_shard and append per-shard
   IdxBuildArg slices to `out_args` (which must have room for at least
   index_splits_for(splits) entries). Returns the number of non-empty
   shard buckets appended. The pairs array is reordered in place; on
   return pairs[offset .. offset+counts[s]] holds shard s's entries. The
   caller still owns the BtEntry value strings (one allocation per pair,
   freed exactly once after the build). */
static int partition_pairs_by_idx_shard(BtEntry *pairs, size_t count,
                                        const char *db_root, const char *object,
                                        const char *field, int splits,
                                        IdxBuildArg *out_args) __attribute__((unused));
static int partition_pairs_by_idx_shard(BtEntry *pairs, size_t count,
                                        const char *db_root, const char *object,
                                        const char *field, int splits,
                                        IdxBuildArg *out_args) {
    int n = index_splits_for(splits);
    /* First pass: tally per-shard sizes. */
    size_t *counts = calloc((size_t)n, sizeof(size_t));
    if (!counts) return 0;
    for (size_t i = 0; i < count; i++) {
        int s = idx_shard_for_hash(pairs[i].hash, splits);
        counts[s]++;
    }
    /* Compute prefix-sum offsets. */
    size_t *offsets = calloc((size_t)n, sizeof(size_t));
    if (!offsets) { free(counts); return 0; }
    size_t acc = 0;
    for (int s = 0; s < n; s++) { offsets[s] = acc; acc += counts[s]; }
    /* Second pass: scatter pairs into a temporary array. */
    BtEntry *tmp = malloc(count * sizeof(BtEntry));
    if (!tmp) { free(counts); free(offsets); return 0; }
    size_t *cursor = calloc((size_t)n, sizeof(size_t));
    if (!cursor) { free(counts); free(offsets); free(tmp); return 0; }
    for (size_t i = 0; i < count; i++) {
        int s = idx_shard_for_hash(pairs[i].hash, splits);
        tmp[offsets[s] + cursor[s]++] = pairs[i];
    }
    memcpy(pairs, tmp, count * sizeof(BtEntry));
    free(tmp);
    free(cursor);

    int out_count = 0;
    for (int s = 0; s < n; s++) {
        if (counts[s] == 0) continue;
        build_idx_path(out_args[out_count].ipath, sizeof(out_args[out_count].ipath),
                       db_root, object, field, s);
        out_args[out_count].pairs = pairs + offsets[s];
        out_args[out_count].pair_count = counts[s];
        out_count++;
    }
    free(counts);
    free(offsets);
    return out_count;
}

/* ---- Fast bulk insert using mmap ---- */

/* Bump/arena allocator for phase-1 record buffers. Replaces 2 mallocs per
   record (id + typed payload) with O(1) pointer-advance into pre-allocated
   slabs. Freed as a whole after phase-2 workers join — arena pointers must
   not outlive arena_free(). Chain grows by doubling when the current slab
   fills; initial slab is 256 KB so tiny inputs don't over-reserve and big
   inputs reach ~1 GB in ~12 doublings (≪ the malloc count avoided). */
typedef struct BulkArena {
    struct BulkArena *next;
    uint8_t *base;
    size_t used;
    size_t cap;
} BulkArena;

#ifdef TEST_BUILD
/* Deterministic OOM injection (like bulk_upd_json_test_set_fail_alloc):
   the Nth arena_new call after arming fails (N=1 is the next call). */
static _Atomic int g_arena_fail_n = 0;
void bulk_arena_test_set_fail(int n) { atomic_store(&g_arena_fail_n, n); }
#else
#define arena_test_should_fail() 0
#endif





typedef struct BulkInsShardWork BulkInsShardWork;
/* Slim bridge record: only the hash, the bridge's shard context and the
   original per-row user pointer (restored before bridge free). */
typedef struct {
    uint8_t hash[16];
    void *original_user;
    BulkInsShardWork *sw;
} BulkInsRecord;

/* A B-tree old-entry deletion staged in prepare_window for real dispatch
   in apply_window, once the window's marker is durable. `key` may point
   into the worker's per-record arena (stable for the worker's lifetime)
   or into a buffer tracked via bw_track_buf — either way it outlives the
   window's apply call. */
typedef struct {
    int            fi;
    const uint8_t *key;
    size_t         klen;
    uint8_t        hash[16];
} BtDeleteOp;

/* Per-shard bucket + worker arguments. Each bucket targets exactly one
   shard so the worker can take the kf-shard wrlock **once**, write every
   record in the bucket, and release **once** — avoiding per-record
   acquire/release churn. Idx entries are collected into per-worker arrays
   and merged into the caller's global arrays after the worker returns
   (same shape bulk-delete's bulk_del_shard_worker uses). */
struct BulkInsShardWork {
    const char     *db_root;
    const char     *object;
    const Schema   *sch;
    const TypedSchema *ts;
    int             shard_id;
    /* Per-record data — all records target sw->shard_id */
    BulkInsRecord  *records;
    size_t          count;
    /* Index metadata (read-only, shared across workers) */
    int             nidx;
    const char    (*idx_fields)[256];
    const int     (*idx_field_indices)[16];
    const int      *idx_field_counts;
    const int      *idx_is_composite;
    const enum IndexType *idx_types;  /* [nidx] — IT_BTREE / IT_BITMAP / IT_TRIGRAM */
    const TypedIndexSpec *specs;      /* [nidx] resolved once at bridge create */
    /* Two-phase window state for indexed bulk inserts. Populated by
       v2_bulk_ins_prepare_window (before the window's kf marker exists),
       consumed (possibly more than once, on replay) by
       v2_bulk_ins_apply_window (after the marker is durable, before kf is
       committed for surviving records), and torn down exactly once by
       v2_bulk_ins_commit_done (after the window is fully durable).
       Bitmap cap rejection happens inside bitmap_prepare_window_add,
       synchronously, so it can reject an individual record before any
       marker exists — closing both the daemon-abort bug (rejection after
       fsync) and the silent-cap-bypass bug (old post-return bm_pairs
       flush that ignored bm_set's return value). */
    BitmapPrepareWindow bw_window;
    void               **bw_bufs;       /* malloc'd key buffers kept alive
                                            until apply/abort closes bw_window */
    size_t               bw_nbufs, bw_bufs_cap;
    /* Trigram mutations deferred from prepare_window to apply_window — a
       real on-disk write must not happen before the window's marker is
       durable (a sibling bitmap field's cap rejection must not leave a
       half-written record). */
    UpdateIdxArg        *tg_ops;
    size_t                tg_nops, tg_cap;
    /* B-tree old-entry deletions deferred from prepare_window to
       apply_window — same rationale as tg_ops: a durable btree delete
       must not happen before the window's marker is durable. New-entry
       inserts still accumulate in idx_pairs[]/idx_pair_counts[] below,
       but apply_window now flushes (merges to disk) and resets them once
       per window instead of the caller deferring the merge until after
       every kf-shard worker in the whole bulk op has finished — that gap
       let a crash between this window's marker-clear and the old
       post-join Phase 4 merge lose btree entries for records already
       durable in kf. */
    BtDeleteOp          *bt_del_ops;
    size_t                bt_del_nops, bt_del_cap;
    /* Results (written by worker) */
    int             inserted;   /* new keys — updates do NOT increment */
    int             errors;
    /* CAS: when if_not_exists is set, an existing-key probe match is treated
       as a no-op and counted in `skipped` instead of overwriting. */
    int             if_not_exists;
    int             skipped;
    /* Phase-2 profiling: total worker wall time and time spent inside
       time spent growing a shard. Aggregated post-join to show "of this much
       Phase 2 time, X ms was grow." Helps isolate rehash cost. */
    uint64_t        wall_ms;
    uint64_t        grow_ms;
    int             grow_count;
    /* Per-worker index entry collection; merged post-phase into caller's
       global arrays. Each BtEntry.value is an owned malloc'd string. */
    BtEntry       **idx_pairs;        /* [nidx] */
    size_t         *idx_pair_counts;  /* [nidx] */
    size_t         *idx_pair_caps;    /* [nidx] */
    /* Deferred-request input. The worker prepares it (batch, per-record
       ctxs, arenas, hook context — all owned HERE and alive until
       bulk_ins_finish_request); the command thread executes one request
       over every worker's input and only then folds results and frees. */
    SlotcaskBulkShardInput input;
    int             prepared;
    SlotcaskBulkRec *batch;
    void            *ctxs;      /* V2BulkInsCtx[], freed opaque here */
    int             *kf_shard_of;
    int             *kf_counts;
    int             *kf_offsets;
    int             *kf_cursors;
    void *index_memory; /* packed bridge only: existing BulkMemory owner */
    int (*original_compute)(const SlotcaskOldRecord *, SlotcaskBulkRec *);
};

/* === Slotcask bulk-insert worker ===
 *
 * Each parent worker's records all hash to one kf-shard, so successive
 * slotcask_upsert_with_hooks calls all touch the same kfcache rwlock —
 * uncontended across workers (different shards). Stream-lock contention
 * across workers is per-stream try_lock; brief enough not to need the
 * prototype's all-or-nothing batching for the first cut.
 *
 * Per-record pre_commit hook fires under the kf-shard wrlock and accumulates
 * idx entries into sw->idx_pairs[fi]. The downstream per-field btree merge
 * phase (idx_build_field_worker) is reused unchanged. */

/* value_compute hook: corrects :auto_create fields before the segment
   write happens (Phase 1c of slotcask_bulk_upsert_in_kfshard — strictly
   before the record is persisted, unlike pre_commit which fires after).
   Only installed when the schema actually declares an auto_create field
   (see has_ac gate in bulk_insert_shard_worker_v2), so ordinary bulk
   inserts never pay for this.

   rec->value already holds the fully-encoded payload from phase 1
   (typed_encode_defaults for the JSON path; direct encode_field_len for
   the delimited/CSV path) — that encode had no way to know whether this
   key already exists, so any auto_create field in it is either a fresh
   now() stamp (client omitted it) or whatever the client explicitly
   supplied. This hook is the only place that corrects it:
     - key already existed (old->value != NULL): the field must NOT change
       on an upsert — restore the original bytes from the old record.
     - key is a genuine fresh insert (old == NULL): re-stamp now()
       unconditionally, even though phase 1 may already have stamped it,
       to overwrite any client-supplied override, matching cmd_insert_v2. */

/* Per-window staged index state. With deferred request batching the
 * coordinator's publish pass prepares EVERY window of a shard before any
 * finalize pass applies one, so per-window staging can no longer live in
 * the shared worker struct — prepare_window allocates one of these, the
 * coordinator carries it opaquely, apply_window consumes it, and exactly
 * one terminal hook frees it. */
typedef struct {
    BitmapPrepareWindow bw_window;
    void               **bw_bufs;       /* malloc'd key buffers kept alive
                                            until apply/abort closes
                                            bw_window */
    size_t               bw_nbufs, bw_bufs_cap;
    UpdateIdxArg        *tg_ops;
    size_t                tg_nops, tg_cap;
    int                   nidx;
    void *memory;
    size_t bitmap_charge;
} BulkInsWindowState;

/* Packed windows charge actual allocation requests through the adapter's
 * existing atomic BulkMemory. Legacy windows keep their prior allocation policy. */
typedef union {max_align_t align;size_t size;} BwAllocationHeader;
static void *bw_alloc(BulkInsWindowState *ws,size_t n){
    if(!ws->memory)return malloc(n);
    if(n>SIZE_MAX-sizeof(BwAllocationHeader)){errno=ENOMEM;return NULL;}
    size_t charge=n+sizeof(BwAllocationHeader);
    if(typed_bulk_index_memory_take(ws->memory,charge))return NULL;
    BwAllocationHeader *h=malloc(charge);
    if(!h){typed_bulk_index_memory_release(ws->memory,charge);return NULL;}
    h->size=n;return h+1;
}
static void bw_dealloc(BulkInsWindowState *ws,void *ptr){
    if(!ptr)return;
    if(!ws->memory){free(ptr);return;}
    BwAllocationHeader *h=(BwAllocationHeader*)ptr-1;
    typed_bulk_index_memory_release(ws->memory,h->size+sizeof(*h));free(h);
}
static void *bw_calloc(BulkInsWindowState *ws,size_t count,size_t size){
    if(size&&count>SIZE_MAX/size){errno=ENOMEM;return NULL;}
    size_t n=count*size;void *p=bw_alloc(ws,n);if(p)memset(p,0,n);return p;
}
static void *bw_realloc(BulkInsWindowState *ws,void *ptr,size_t n){
    if(!ws->memory)return realloc(ptr,n);
    void *p=bw_alloc(ws,n);if(!p)return NULL;
    if(ptr){size_t old=((BwAllocationHeader*)ptr-1)->size;memcpy(p,ptr,old<n?old:n);bw_dealloc(ws,ptr);}
    return p;
}
static size_t bulk_est_add(size_t a,size_t b){return a>SIZE_MAX-b?SIZE_MAX:a+b;}
static size_t bulk_est_mul(size_t a,size_t b){
    if(a&&b>SIZE_MAX/a)return SIZE_MAX;
    return a*b;
}
static size_t bulk_est_pow2(size_t need,size_t start){
    size_t cap=start;while(cap<need){if(cap>SIZE_MAX/2)return SIZE_MAX;cap*=2;}return cap;}
static int bulk_est_field_index(const TypedSchema *ts,const char *spec,size_t len){
    for(int i=0;i<ts->nfields;i++){
        const TypedField *f=&ts->fields[i];
        if(f->removed)continue;
        if((size_t)f->name_len==len&&!memcmp(f->name,spec,len))return i;
    }
    return -1;
}
static size_t bulk_est_field_bytes(const TypedSchema *ts,
    const char *field,size_t n,size_t total_value,int raw){
    /* raw: bitmap/trigram payloads are not capped at the btree key limit. */
    size_t total=0;const char *p=field;
    while(*p){
        const char *plus=strchr(p,'+');
        size_t len=plus?(size_t)(plus-p):strlen(p);
        int is_final=!plus;
        int idx=bulk_est_field_index(ts,p,len);
        if(idx<0){
            /* Unknown/removed: conservative varchar-like bound. */
            size_t bytes=bulk_est_add(n,total_value);
            if(bytes>bulk_est_mul(n,544))bytes=bulk_est_mul(n,544);
            total=bulk_est_add(total,bytes);
        }else{
            const PkrField *pf=&ts->packed.fields[idx];
            if(pf->kind==PKR_FIXED){
                total=bulk_est_add(total,bulk_est_mul(n,1+(size_t)pf->width));
            }else if(pf->kind==PKR_VARCHAR){
                size_t width=pf->payload_max?pf->payload_max:544;
                size_t per=1+width;if(!raw&&per>544)per=544;
                size_t bytes=bulk_est_mul(n,per);
                size_t byval=bulk_est_add(n,total_value);
                if(byval<bytes)bytes=byval;
                total=bulk_est_add(total,bytes);
                if(!is_final)
                    total=bulk_est_add(total,bulk_est_add(bulk_est_mul(n,2),total_value));
            }else{ /* PKR_NUMERIC */
                size_t digits=pf->precision>0?(size_t)pf->precision:0;
                if(digits) total=bulk_est_add(total,bulk_est_mul(n,7+2*digits));
                else total=bulk_est_add(total,bulk_est_add(bulk_est_mul(n,7),
                                                          bulk_est_mul(2,total_value)));
            }
        }
        if(!plus)break;
        p=plus+1;
    }
    return total;
}
struct TypedBulkIndexProbe {
    int nidx;
    int idx_n;
    uint64_t touched_mask; /* bit s: idx shard s can receive a new entry */
    size_t *existing;   /* nidx * idx_n; only touched IT_BTREE slots populated */
    uint64_t *fingerprint; /* nidx; field name + index type identity */
};
uint64_t typed_bulk_index_touched_mask_add(const Schema *sc, uint64_t mask,
                                           const uint8_t hash[16]) {
    if (!sc || !hash) return UINT64_MAX;
    int idx_n = index_splits_for(sc->splits);
    if (idx_n < 1 || idx_n > 64 || sc->splits < 1) return UINT64_MAX;
    int is = idx_shard_for_hash(hash, sc->splits);
    if (is < 0 || is >= idx_n) return UINT64_MAX;
    return mask | (UINT64_C(1) << is);
}
static uint64_t probe_field_fingerprint(const char *field,
                                        enum IndexType it) {
    uint64_t h = UINT64_C(14695981039346656037);
    if (field) {
        for (const unsigned char *p = (const unsigned char *)field; *p; p++) {
            h ^= *p;
            h *= UINT64_C(1099511628211);
        }
    }
    h ^= (uint64_t)it + UINT64_C(0x9e3779b97f4a7c15);
    h *= UINT64_C(1099511628211);
    return h;
}
TypedBulkIndexProbe *typed_bulk_index_probe_create(const char *db_root,
    const char *object, const Schema *sc, const char fields[][256],
    const enum IndexType *types, int nidx, uint64_t touched_idx_mask) {
    if (!sc || nidx < 0) { errno = EINVAL; return NULL; }
    int saved_errno = errno;
    int idx_n = index_splits_for(sc->splits);
    if (idx_n < 1) idx_n = 1;
    uint64_t mask;
    if (idx_n > 64) {
        mask = UINT64_MAX;
    } else {
        uint64_t all = idx_n == 64 ? UINT64_MAX
                                   : (UINT64_C(1) << idx_n) - 1;
        mask = touched_idx_mask ? (touched_idx_mask & all) : all;
        if (!mask) mask = all;
    }
    TypedBulkIndexProbe *p = calloc(1, sizeof(*p));
    if (!p) { errno = ENOMEM; return NULL; }
    p->nidx = nidx;
    p->idx_n = idx_n;
    p->touched_mask = mask;
    size_t count = nidx > 0 ? (size_t)nidx * (size_t)idx_n : 1;
    p->existing = calloc(count, sizeof(*p->existing));
    if (!p->existing) { free(p); errno = ENOMEM; return NULL; }
    if (nidx > 0) {
        p->fingerprint = calloc((size_t)nidx, sizeof(*p->fingerprint));
        if (!p->fingerprint) {
            free(p->existing); free(p); errno = ENOMEM; return NULL;
        }
    }
    for (int fi = 0; fi < nidx; fi++) {
        enum IndexType it = types ? types[fi] : IT_BTREE;
        p->fingerprint[fi] = probe_field_fingerprint(
            fields ? fields[fi] : "", it);
        if (it != IT_BTREE || !fields) continue;
        for (int s = 0; s < idx_n; s++) {
            if (idx_n <= 64 && !(mask & (UINT64_C(1) << s))) continue;
            char path[PATH_MAX];
            build_idx_path(path, sizeof(path), db_root, object, fields[fi], s);
            p->existing[(size_t)fi * (size_t)idx_n + (size_t)s] =
                btree_bulk_merge_existing_entries(path);
        }
    }
    /* Successful probe creation must not leak a failed open()'s errno into
       later error mapping by the caller. */
    errno = saved_errno;
    return p;
}
void typed_bulk_index_probe_free(TypedBulkIndexProbe *p) {
    if (!p) return;
    free(p->existing);
    free(p->fingerprint);
    free(p);
}
size_t typed_bulk_index_merge_peak_bytes(const TypedBulkIndexProbe *probe,
    const Schema *sc, const TypedSchema *ts, const char fields[][256],
    const enum IndexType *types, int nidx, size_t request_records,
    int request_old_possible, size_t window_cap) {
    (void)ts;
    if (!sc || request_records == 0 || nidx <= 0) return 0;
    if (window_cap == 0) window_cap = 4096;
    size_t span_req = request_records < window_cap ? request_records : window_cap;
    int deletes_possible = request_old_possible ? 1 : 0;
    int idx_n = index_splits_for(sc->splits);
    if (idx_n < 1) idx_n = 1;
    int has_btree = 0;
    for (int fi = 0; fi < nidx; fi++) {
        enum IndexType it = types ? types[fi] : IT_BTREE;
        if (it == IT_BTREE) { has_btree = 1; break; }
    }
    if (has_btree) {
        /* An index-list change between probe creation and this call
           invalidates the snapshot; fail safe with the saturation value
           instead of reading past the probed array or pairing counts with
           the wrong field. Validated once, outside the per-field loop. */
        if (!probe || !probe->existing || !probe->fingerprint ||
            probe->nidx != nidx || probe->idx_n != idx_n)
            return SIZE_MAX;
        for (int k = 0; k < nidx; k++) {
            enum IndexType kit = types ? types[k] : IT_BTREE;
            uint64_t fp = probe_field_fingerprint(
                fields ? fields[k] : "", kit);
            if (probe->fingerprint[k] != fp) return SIZE_MAX;
        }
    }
    size_t ratio = btree_bulk_merge_ratio();
    size_t peak = 0;
    for (int fi = 0; fi < nidx; fi++) {
        enum IndexType it = types ? types[fi] : IT_BTREE;
        if (it == IT_BITMAP) continue;
        size_t b = 0;
        if (it == IT_TRIGRAM) {
            b = btree_inplace_scratch_bytes();
        } else {
            for (int s = 0; s < idx_n; s++) {
                if (s < 64 && !(probe->touched_mask & (UINT64_C(1) << s)))
                    continue;
                size_t e = probe->existing[(size_t)fi * (size_t)idx_n + (size_t)s];
                size_t v = btree_bulk_merge_peak_bytes_ratio(e, request_records,
                    span_req, deletes_possible, ratio);
                if (v > b) b = v;
            }
        }
        if (b > peak) peak = b;
    }
    return peak;
}

size_t typed_bulk_index_commit_bytes(const Schema *sc,const TypedSchema *ts,
    const char fields[][256],const enum IndexType *types,int nidx,
    size_t n,size_t total_new,size_t total_old,size_t window_cap,
    size_t merge_peak){
    if(n==0||nidx<=0||!sc||!ts)return 0;
    if(window_cap==0)window_cap=4096;
    size_t nwin=(n+window_cap-1)/window_cap;
    size_t span=n<window_cap?n:window_cap;
    size_t cap_pairs=bulk_est_pow2(span,64);
    size_t total=0;
    int nbm=0;
    for(int fi=0;fi<nidx;fi++){
        enum IndexType it=types?types[fi]:IT_BTREE;
        if(it==IT_BITMAP)nbm++;
    }
    /* Per-window state and per-field staging arrays. B-tree keys are no
       longer staged for every window: apply derives them one field/window at
       a time and charges a single window's temporary. */
    total=bulk_est_add(total,bulk_est_mul(nwin,sizeof(BulkInsWindowState)));
    size_t max_field_new=0;
    int has_btree=0;
    for(int fi=0;fi<nidx;fi++){
        enum IndexType it=types?types[fi]:IT_BTREE;
        if(it==IT_BTREE) has_btree=1;
        if(it==IT_BTREE) continue;
        int raw=it==IT_BITMAP||it==IT_TRIGRAM;
        size_t keybytes=bulk_est_field_bytes(ts,fields[fi],n,total_new,raw);
        if(total_old)keybytes=bulk_est_add(keybytes,
            bulk_est_field_bytes(ts,fields[fi],n,total_old,raw));
        total=bulk_est_add(total,keybytes);
        total=bulk_est_add(total,bulk_est_mul(n,2*(sizeof(BwAllocationHeader)+8)));
        total=bulk_est_add(total,bulk_est_mul(nwin,cap_pairs*sizeof(void*)));
        total=bulk_est_add(total,bulk_est_mul(nwin,2*sizeof(BwAllocationHeader)));
        if(it==IT_TRIGRAM){
            total=bulk_est_add(total,bulk_est_mul(nwin,cap_pairs*sizeof(UpdateIdxArg)));
            total=bulk_est_add(total,bulk_est_mul(nwin,sizeof(BwAllocationHeader)));
        }
    }
    if(has_btree){
        size_t per_row_max=(size_t)(sc->max_value>0?sc->max_value:0);
        size_t val_bound=bulk_est_mul(span,per_row_max);
        for(int fi=0;fi<nidx;fi++){
            enum IndexType it=types?types[fi]:IT_BTREE;
            if(it!=IT_BTREE) continue;
            size_t kb=bulk_est_field_bytes(ts,fields[fi],span,val_bound,0);
            kb=bulk_est_add(kb,bulk_est_mul(span,sizeof(BwAllocationHeader)));
            if(kb>max_field_new)max_field_new=kb;
        }
        size_t apply=bulk_est_add(max_field_new,
            total_old?(BT_MAX_VAL_LEN+1+sizeof(BwAllocationHeader)):0);
        size_t temp_pairs=bulk_est_add(bulk_est_mul(span,sizeof(BtEntry)),
                                       2*sizeof(BwAllocationHeader));
        total=bulk_est_add(total,bulk_est_add(apply,temp_pairs));
        /* apply's NEW/OLD row views and their status bytes */
        total=bulk_est_add(total,
                           bulk_est_mul(span,2*(sizeof(TypedRowView)+1)));
    }
    if(nbm){
        size_t bfields=(size_t)nbm;
        total=bulk_est_add(total,bulk_est_mul(nwin,bulk_est_mul(bfields,sizeof(BitmapWindowEntry))));
        total=bulk_est_add(total,bulk_est_mul(nwin,bulk_est_mul(span,bulk_est_mul(bfields,sizeof(BitmapWindowOp)))));
        size_t pcap=bulk_est_pow2(span,8);
        total=bulk_est_add(total,bulk_est_mul(nwin,bulk_est_mul(bfields,
                                 bulk_est_add(bulk_est_mul(pcap,sizeof(BitmapPendingValue)),
                                              bulk_est_mul(2*sizeof(BwAllocationHeader),8)))));
    }else{
        /* bitmap_prepare_window_init always allocates at least one field/op slot */
        total=bulk_est_add(total,bulk_est_mul(nwin,sizeof(BitmapWindowEntry)));
        total=bulk_est_add(total,bulk_est_mul(nwin,span*sizeof(BitmapWindowOp)));
    }
    /* largest field's merge scratch (idx_build_field_worker, at window span) */
    int idx_n=index_splits_for(sc->splits);
    size_t scratch=bulk_est_add(bulk_est_mul((size_t)(idx_n>0?idx_n:1),3*sizeof(size_t)),
                                bulk_est_mul(span,sizeof(BtEntry)));
    total=bulk_est_add(total,scratch);
    /* per-window touch sets (initial 16 entries; entry <= 288 bytes) */
    total=bulk_est_add(total,bulk_est_mul(nwin,16*288));
    /* request-wide merge peak (precomputed once per estimate invocation) */
    total=bulk_est_add(total,merge_peak);
    return total;
}

static int bw_record_key(BulkInsWindowState *ws,const TypedSchema *ts,
    const uint8_t *value,size_t n,uint8_t flags,const char *field,int payload,
    int old,uint8_t **out,size_t *len){
    *out=NULL;*len=0;
    int rc=payload?typed_index_record_payload_into(ts,value,n,flags,field,NULL,0,len):
        old?typed_index_old_record_key_into(ts,value,n,flags,field,NULL,0,len):
        typed_index_record_key_into(ts,value,n,flags,field,NULL,0,len);
    if(rc!=1)return rc;
    size_t need=*len;uint8_t *p=bw_alloc(ws,need?need:1);if(!p){*len=0;return -1;}
    rc=payload?typed_index_record_payload_into(ts,value,n,flags,field,p,need,len):
        old?typed_index_old_record_key_into(ts,value,n,flags,field,p,need,len):
        typed_index_record_key_into(ts,value,n,flags,field,p,need,len);
    if(rc!=1){bw_dealloc(ws,p);*len=0;return rc;}
    *out=p;return 1;
}

typedef struct {
    void *memory;uint8_t *buffers[MAX_FIELDS];size_t lengths[MAX_FIELDS];
    int have[MAX_FIELDS],owned[MAX_FIELDS];
} BwOldKeys;
static void bw_old_keys_free(BwOldKeys *keys){
    BulkInsWindowState temporary={.memory=keys->memory};
    for(int i=0;i<MAX_FIELDS;i++)if(keys->owned[i]==1)bw_dealloc(&temporary,keys->buffers[i]);
}

/* The worker-ctx variants of the staging helpers, re-keyed onto the
   per-window state. */
static int bw_track_buf(BulkInsWindowState *ws, void *buf) {
    if (!buf) return 0;
    if (ws->bw_nbufs >= ws->bw_bufs_cap) {
        size_t ncap = ws->bw_bufs_cap ? ws->bw_bufs_cap * 2 : 32;
        void **t = bw_realloc(ws,ws->bw_bufs, ncap * sizeof(void *));
        if (!t) return -1;
        ws->bw_bufs = t;
        ws->bw_bufs_cap = ncap;
    }
    ws->bw_bufs[ws->bw_nbufs++] = buf;
    return 0;
}

static void bw_free_bufs(BulkInsWindowState *ws) {
    for (size_t i = 0; i < ws->bw_nbufs; i++) bw_dealloc(ws,ws->bw_bufs[i]);
    bw_dealloc(ws,ws->bw_bufs);
    ws->bw_bufs = NULL;
    ws->bw_nbufs = 0;
    ws->bw_bufs_cap = 0;
}

static uint8_t *bw_stage_old_key(BulkInsWindowState *ws, uint8_t *buf,
                                  size_t len, int owned, int *err) {
    if (owned) {
        if (bw_track_buf(ws, buf) != 0) { bw_dealloc(ws,buf); *err = -1; return NULL; }
        return buf;
    }
    uint8_t *copy = bw_alloc(ws,len);
    if (!copy) { *err = -1; return NULL; }
    memcpy(copy, buf, len);
    if (bw_track_buf(ws, copy) != 0) { bw_dealloc(ws,copy); *err = -1; return NULL; }
    return copy;
}

static int tg_track_op(BulkInsWindowState *ws, const UpdateIdxArg *a) {
    if (ws->tg_nops >= ws->tg_cap) {
        size_t ncap = ws->tg_cap ? ws->tg_cap * 2 : 32;
        UpdateIdxArg *t = bw_realloc(ws,ws->tg_ops, ncap * sizeof(UpdateIdxArg));
        if (!t) return -1;
        ws->tg_ops = t;
        ws->tg_cap = ncap;
    }
    ws->tg_ops[ws->tg_nops++] = *a;
    return 0;
}

/* Releases every resource a window's prepare_window staged, and the
 * window-state object itself. Used by all three terminal routes
 * (commit_done / release_window / abort_window) and by prepare's own
 * all-rejected teardown. NULL state is a no-op (prepare staged nothing). */
static void v2_bulk_ins_window_release_state(void *ctx, void *window_state) {
    BulkInsShardWork *sw = ctx;
    BulkInsWindowState *ws = window_state;
    (void)sw;
    if (!ws) return;
    bitmap_prepare_window_free(&ws->bw_window);
    bw_free_bufs(ws);
    bw_dealloc(ws,ws->tg_ops); ws->tg_ops = NULL; ws->tg_nops = ws->tg_cap = 0;
    typed_bulk_index_memory_release(ws->memory,ws->bitmap_charge+sizeof(*ws));
    free(ws);
}

/* Two-phase replacement for the old single-phase bulk index hook.
 *
 * prepare_window fires once per commit window, on the bulk worker thread,
 * BEFORE the window's kf marker exists. For every active record it builds
 * the new/old index keys (same logic the old single-phase hook used) and:
 *   - IT_BTREE: old-entry deletes are queued into sw->bt_del_ops and
 *     new-entry inserts accumulate into sw->idx_pairs[fi] — both are
 *     dispatched for real only by apply_window, once this window's
 *     marker is durable (deleting/merging during prepare would be a
 *     durable mutation for a record that might still be rejected).
 *   - IT_TRIGRAM: queue into sw->tg_ops for apply_window instead of
 *     dispatching immediately — a sibling bitmap field's cap rejection
 *     must not leave a real trigram mutation for a rejected record.
 *   - IT_BITMAP: bitmap_prepare_window_add both validates the cap AND
 *     queues the real set/clear for apply_window. A per-record cap
 *     rejection here happens before any marker exists, so it can never
 *     reach the post-fsync fail-closed/abort() path.
 *
 * A record can have index diffs queued for one field and then hit a
 * rejection on a later field; since fields for one record are processed
 * back-to-back, any partially-queued state for that record is unwound
 * before moving to the next record: tg_ops and bt_del_ops are truncated
 * back to this record's start, idx_pairs[fi] counts are truncated back
 * per field (freeing the now-orphaned key buffers), and the bitmap
 * window's ops/pending-value bookkeeping is rolled back to a checkpoint
 * taken before this record's first field — so a rejected record leaves
 * zero staged index side effects across every field type. */
static int bw_view_key(BulkInsWindowState *ws, const TypedSchema *ts,
                       const TypedRowView *view, const TypedIndexSpec *spec,
                       int old_rule, uint8_t **out, size_t *len);
static int bw_view_payload_key(BulkInsWindowState *ws, const TypedSchema *ts,
                               const TypedRowView *view,
                               const TypedIndexSpec *spec,
                               uint8_t **out, size_t *len);
static int v2_bulk_ins_prepare_window(SlotcaskBulkRec *recs, const size_t *active,
                                       size_t nactive, void *ctx,
                                       void **out_window_state) {
    BulkInsShardWork *sw = (BulkInsShardWork *)ctx;
    *out_window_state = NULL;
    if (sw->nidx == 0 || nactive == 0) return 0;

    if(typed_bulk_index_memory_take(sw->index_memory,sizeof(BulkInsWindowState)))return -1;
    BulkInsWindowState *ws = calloc(1, sizeof(*ws));
    if (!ws){typed_bulk_index_memory_release(sw->index_memory,sizeof(*ws));return -1;}
    ws->memory=sw->index_memory;
    ws->nidx = sw->nidx;

    size_t nbitmap=0;
    for (int fi=0;fi<sw->nidx;fi++)
        if (!sw->idx_types||sw->idx_types[fi]==IT_BITMAP) nbitmap++;
    size_t bfields=nbitmap?nbitmap:1;
    size_t bitmap_bytes=bfields*sizeof(BitmapWindowEntry)+
        nactive*bfields*sizeof(BitmapWindowOp);
    if(typed_bulk_index_memory_take(ws->memory,bitmap_bytes)){
        v2_bulk_ins_window_release_state(sw,ws);return -1;
    }
    ws->bitmap_charge=bitmap_bytes;
    if (bitmap_prepare_window_init(&ws->bw_window, bfields,
                                    nactive * bfields) != 0) {
        v2_bulk_ins_window_release_state(sw, ws);
        return -1;
    }
    snprintf(ws->bw_window.db_root, sizeof(ws->bw_window.db_root),
             "%s", sw->db_root);
    snprintf(ws->bw_window.object, sizeof(ws->bw_window.object),
             "%s", sw->object);
    ws->bw_window.splits = sw->sch->splits;

    /* F1: preopen every bitmap field's handle for this window's shard in
       canonical lock order before any record is processed. The old lazy
       first-use open could pin kind while later opening flag and deadlock
       against canonical readers / the keyfile-rebuild remap. */
    {
        BitmapPreopenField pre[MAX_FIELDS];
        size_t npre = 0;
        for (int fi = 0; fi < sw->nidx && npre < MAX_FIELDS; fi++) {
            if (!sw->idx_types || sw->idx_types[fi] != IT_BITMAP) continue;
            int fi_t = typed_field_index(sw->ts, sw->idx_fields[fi]);
            pre[npre].field = sw->idx_fields[fi];
            pre[npre].bool_fastpath = (fi_t >= 0 && sw->ts->fields[fi_t].type == FT_BOOL);
            npre++;
        }
        char pre_err[128];
        if (bitmap_prepare_window_preopen(&ws->bw_window, sw->shard_id,
                                          pre, npre, pre_err, sizeof(pre_err)) != 0) {
            v2_bulk_ins_window_release_state(sw, ws);
            return -1;
        }
    }

    size_t nsurvive = 0;

    for (size_t a = 0; a < nactive; a++) {
        size_t j = active[a];
        SlotcaskBulkRec *rec = &recs[j];
        BulkInsRecord *r = (BulkInsRecord *)rec->user_ctx;
        int is_update = rec->was_update;
        SlotcaskOldRecord old_rec;
        const SlotcaskOldRecord *old = NULL;
        if (is_update && rec->old_value) {
            old_rec.value = (const uint8_t *)rec->old_value;
            old_rec.vlen  = (uint32_t)rec->old_vlen;
            old_rec.hdr2  = rec->old_hdr2;
            old = &old_rec;
        }
        TypedRowView old_view, new_view;
        int have_old_view = 0, have_new_view = 0;
        if (old) {
            if (typed_row_open(sw->ts, old->value, old->vlen, old->hdr2,
                               &old_view) != 0) {
                v2_bulk_ins_window_release_state(sw, ws); return -1;
            }
            have_old_view = 1;
        }
        if (rec->value) {
            if (typed_row_open(sw->ts, (const uint8_t *)rec->value,
                               rec->vlen, rec->hdr2, &new_view) != 0) {
                v2_bulk_ins_window_release_state(sw, ws); return -1;
            }
            have_new_view = 1;
        }

        BwOldKeys old_keys __attribute__((cleanup(bw_old_keys_free)))={.memory=ws->memory};
        uint8_t **old_idx_bufs=old_keys.buffers;
        size_t *old_idx_lens=old_keys.lengths;
        int *old_idx_have=old_keys.have,*old_idx_owned=old_keys.owned;
        if (is_update && old) {
            for (int fi = 0; fi < sw->nidx; fi++) {
                /* Old-key encoding must match the new-key encoding for
                   this index type: tiered BTRI keys for btree, raw
                   payloads for bitmap/trigram (§2.11) — otherwise the
                   unchanged-compare misses and deletes target keys that
                   were never written. */
                enum IndexType old_ity =
                    sw->idx_types ? sw->idx_types[fi] : IT_BTREE;
                if(old_ity==IT_BTREE){
                    size_t need=0;
                    int vrc = (sw->specs && sw->specs[fi].ok && have_old_view)
                        ? typed_index_view_key_into(sw->ts,&old_view,
                              &sw->specs[fi],1,NULL,0,&need)
                        : typed_index_old_record_key_into(sw->ts,old->value,
                              old->vlen,old->hdr2,sw->idx_fields[fi],NULL,0,&need);
                    if(vrc<0){
                        v2_bulk_ins_window_release_state(sw,ws);return -1;
                    }
                    continue;
                }
                if(ws->memory){
                    old_idx_have[fi] = (sw->specs && sw->specs[fi].ok && have_old_view)
                        ? bw_view_payload_key(ws,sw->ts,&old_view,&sw->specs[fi],
                              &old_idx_bufs[fi],&old_idx_lens[fi])
                        : bw_record_key(ws,sw->ts,old->value,old->vlen,
                              old->hdr2,sw->idx_fields[fi],1,1,
                              &old_idx_bufs[fi],&old_idx_lens[fi]);
                    old_idx_owned[fi]=old_idx_have[fi];continue;
                }
                old_idx_have[fi] = build_index_payload_from_record(
                    sw->ts, old->value, old->vlen, old->hdr2, sw->idx_fields[fi],
                    &old_idx_bufs[fi], &old_idx_lens[fi]);
                old_idx_owned[fi] = old_idx_have[fi];
            }
        }

        for(int fi=0;fi<sw->nidx;fi++)if(old_idx_have[fi]<0){
            v2_bulk_ins_window_release_state(sw,ws);return -1;
        }

        const uint8_t *new_value = (const uint8_t *)rec->value;
        int record_rejected = 0;
        size_t tg_start = ws->tg_nops;
        BitmapWindowCheckpoint bm_cp;
        bitmap_prepare_window_checkpoint(&ws->bw_window, &bm_cp);

        for (int fi = 0; fi < sw->nidx; fi++) {
            enum IndexType itype = sw->idx_types ? sw->idx_types[fi] : IT_BTREE;
            uint8_t *key_buf = NULL;
            size_t   key_len = 0;

            /* BTRI (§2.11): tiered key from the validated record view —
               build_index_key_from_record_into handles composite specs,
               the [tier][payload] layout, and NULL fields. Capacity is
               checked inside; ENOBUFS is an error, never a missing key. */
            if (itype == IT_BTREE) {
                size_t need=0;
                int vrc = (sw->specs && sw->specs[fi].ok && have_new_view)
                    ? typed_index_view_key_into(sw->ts,&new_view,
                          &sw->specs[fi],0,NULL,0,&need)
                    : typed_index_record_key_into(sw->ts,new_value,rec->vlen,
                          rec->hdr2,sw->idx_fields[fi],NULL,0,&need);
                if(vrc<0){
                    v2_bulk_ins_window_release_state(sw,ws);return -1;
                }
                continue;
            } else if(ws->memory){
                int rc=(sw->specs && sw->specs[fi].ok && have_new_view)
                    ? bw_view_payload_key(ws,sw->ts,&new_view,&sw->specs[fi],
                          &key_buf,&key_len)
                    : bw_record_key(ws,sw->ts,new_value,rec->vlen,rec->hdr2,
                          sw->idx_fields[fi],1,0,&key_buf,&key_len);
                if(rc<0){v2_bulk_ins_window_release_state(sw,ws);return -1;}
            } else {
                /* Bitmap/trigram payloads keep the raw untiered layout.
                   build_index_payload_from_record_into resolves the
                   field base through the record's own generation view —
                   the field region sits nullmap_prefix into the record
                   for nullmap records. NULL fields produce no key. */
                size_t cap = BT_MAX_VAL_LEN;
                key_buf = malloc(cap);
#ifdef TEST_BUILD
                if (g_bulk_ins_payload_test_fail_alloc > 0 &&
                    --g_bulk_ins_payload_test_fail_alloc == 0) {
                    free(key_buf);
                    key_buf = NULL;
                    errno = ENOMEM;
                }
#endif
                if (!key_buf) {
                    /* Staging allocation failure: abort preparation, never
                       treat the missing buffer as an absent key. */
                    v2_bulk_ins_window_release_state(sw,ws);return -1;
                }
                int rc = build_index_payload_from_record_into(
                    sw->ts, new_value, rec->vlen, rec->hdr2,
                    sw->idx_fields[fi], key_buf, cap, &key_len);
                if (rc == -1) {
                    /* Payload beyond the staging cap (a trigram varchar
                       past ~542 content bytes): the key exists — rebuild
                       through the allocating wrapper, never skip it (a
                       skipped NEW key drops the index update silently,
                       §2.11). A wrapper allocation or decoding failure
                       also aborts preparation. */
                    bw_dealloc(ws,key_buf); key_buf = NULL; key_len = 0;
                    int prc = build_index_payload_from_record(
                        sw->ts, new_value, rec->vlen, rec->hdr2,
                        sw->idx_fields[fi], &key_buf, &key_len);
                    if (prc < 0) {
                        v2_bulk_ins_window_release_state(sw,ws);return -1;
                    }
                    if (prc == 0) { key_buf = NULL; key_len = 0; }
                } else if (rc != 1) {
                    /* 0 = NULL/empty field: a legitimately absent key. */
                    bw_dealloc(ws,key_buf); key_buf = NULL; key_len = 0;
                }
            }

            int have_new  = (key_buf != NULL && key_len > 0);
            int unchanged = old_idx_have[fi] && have_new &&
                            key_len == old_idx_lens[fi] &&
                            memcmp(key_buf, old_idx_bufs[fi], key_len) == 0;

            int tg_bm_change = !unchanged && (have_new || old_idx_have[fi]);

            if (itype == IT_TRIGRAM) {
                if (tg_bm_change) {
                    int err = 0;
                    uint8_t *staged_old = old_idx_have[fi]
                        ? bw_stage_old_key(ws, old_idx_bufs[fi], old_idx_lens[fi],
                                          old_idx_owned[fi], &err)
                        : NULL;
                    if(old_idx_owned[fi]==1)old_idx_owned[fi]=0;
                    if (err) {
                        bw_dealloc(ws,key_buf);
                        v2_bulk_ins_window_release_state(sw, ws);
                        return -1;
                    }
                    UpdateIdxArg ta = {0};
                    ta.db_root = sw->db_root; ta.object = sw->object;
                    ta.field = sw->idx_fields[fi]; ta.splits = sw->sch->splits;
                    ta.new_key = have_new ? key_buf : NULL;
                    ta.new_len = have_new ? key_len : 0;
                    ta.old_key = staged_old;
                    ta.old_len = staged_old ? old_idx_lens[fi] : 0;
                    ta.hash = r->hash; ta.type = IT_TRIGRAM;
                    ta.sync_after = 0;  /* flush seam syncs once per touched
                                           (field, idx shard) after apply */
                    int tracked = !have_new || (bw_track_buf(ws, key_buf) == 0);
                    if (!tracked || tg_track_op(ws, &ta) != 0) {
                        if (!tracked) bw_dealloc(ws,key_buf);
                        v2_bulk_ins_window_release_state(sw, ws);
                        return -1;
                    }
                } else {
                    bw_dealloc(ws,key_buf);
                    if (old_idx_have[fi] && old_idx_owned[fi]){bw_dealloc(ws,old_idx_bufs[fi]);old_idx_owned[fi]=0;}
                }
                continue;
            }

            if (itype == IT_BITMAP) {
                if (tg_bm_change) {
                    int err = 0;
                    uint8_t *staged_old = old_idx_have[fi]
                        ? bw_stage_old_key(ws, old_idx_bufs[fi], old_idx_lens[fi],
                                          old_idx_owned[fi], &err)
                        : NULL;
                    if(old_idx_owned[fi]==1)old_idx_owned[fi]=0;
                    if (err) {
                        bw_dealloc(ws,key_buf);
                        v2_bulk_ins_window_release_state(sw, ws);
                        return -1;
                    }
                    UpdateIdxArg ba = {0};
                    ba.db_root = sw->db_root; ba.object = sw->object;
                    ba.field = sw->idx_fields[fi]; ba.splits = sw->sch->splits;
                    ba.new_key = have_new ? key_buf : NULL;
                    ba.new_len = have_new ? key_len : 0;
                    ba.old_key = staged_old;
                    ba.old_len = staged_old ? old_idx_lens[fi] : 0;
                    ba.hash = r->hash; ba.type = IT_BITMAP;
                    ba.kf_shard = rec->kf_shard; ba.kf_slot = rec->kf_slot;
                    char errf[128];
                    size_t old_pending_cap=0,pending_reserved=0;
                    if(ws->memory){
                        for(size_t k=0;k<ws->bw_window.n_entries;k++){
                            BitmapWindowEntry *e=&ws->bw_window.entries[k];
                            if(e->kf_shard==ba.kf_shard&&!strcmp(e->field,ba.field)){
                                if(e->npending==e->pending_cap)old_pending_cap=e->pending_cap;
                                else old_pending_cap=SIZE_MAX;
                                break;
                            }
                        }
                        if(have_new&&old_pending_cap!=SIZE_MAX){
                            pending_reserved=(old_pending_cap?2*old_pending_cap:8)*sizeof(BitmapPendingValue);
                            if(typed_bulk_index_memory_take(ws->memory,pending_reserved)){
                                bw_dealloc(ws,key_buf);v2_bulk_ins_window_release_state(sw,ws);return -1;
                            }
                        }
                    }
                    int rc = bitmap_prepare_window_add(&ws->bw_window, &ba,
                                                        errf, sizeof(errf));
                    if(pending_reserved){
                        size_t newcap=old_pending_cap;
                        for(size_t k=0;k<ws->bw_window.n_entries;k++){
                            BitmapWindowEntry *e=&ws->bw_window.entries[k];
                            if(e->kf_shard==ba.kf_shard&&!strcmp(e->field,ba.field)){newcap=e->pending_cap;break;}
                        }
                        if(newcap>old_pending_cap){
                            size_t oldbytes=old_pending_cap*sizeof(BitmapPendingValue);
                            typed_bulk_index_memory_release(ws->memory,oldbytes);
                            ws->bitmap_charge+=newcap*sizeof(BitmapPendingValue)-oldbytes;
                        }else typed_bulk_index_memory_release(ws->memory,pending_reserved);
                    }
                    if (rc == 0) {
                        if (have_new && bw_track_buf(ws, key_buf) != 0) {
                            bw_dealloc(ws,key_buf);
                            v2_bulk_ins_window_release_state(sw, ws);
                            return -1;
                        }
                    } else if (rc == 1) {
                        bw_dealloc(ws,key_buf);
                        record_rejected = 1;
                    } else {
                        bw_dealloc(ws,key_buf);
                        v2_bulk_ins_window_release_state(sw, ws);
                        return -1;
                    }
                } else {
                    bw_dealloc(ws,key_buf);
                    if (old_idx_have[fi] && old_idx_owned[fi]){bw_dealloc(ws,old_idx_bufs[fi]);old_idx_owned[fi]=0;}
                }
                if (record_rejected) break;
                continue;
            }

            continue;
        }

        if (record_rejected) {
            /* Undo every index diff this record staged so far, across all
               field types, so a rejected record leaves zero side effects. */
            ws->tg_nops = tg_start;
            bitmap_prepare_window_rollback(&ws->bw_window, &bm_cp);
            recs[j].status = -1;
            continue;
        }
        nsurvive++;
    }

    /* Release the parked bitmap writer handles before this call returns:
       cache-entry locks must never span the deferred request's wave
       boundaries (publish → finalize). apply_window reopens each handle
       within its own call stack, serialized by the request's writer gate.
       The staged ops/pending bookkeeping is untouched. */
    bitmap_prepare_window_unpark(&ws->bw_window);

    if (nsurvive == 0) {
        /* Every active record in this window was individually rejected;
           apply_window will never be invoked for an empty active set, so
           release the window's staged resources here instead. */
        v2_bulk_ins_window_release_state(sw, ws);
        ws = NULL;
    }
    *out_window_state = ws;
    return 0;
}

/* apply_window fires once the window's kf marker is durable, before kf is
 * committed for the surviving records. Performs the real trigram, B-tree,
 * and bitmap mutations staged by prepare_window, in that order, always
 * running every staged op even if an earlier one fails (mirrors
 * bitmap_prepare_window_apply's own "keep going, report at the end"
 * pattern) so a partial apply doesn't leave some of this window's
 * surviving records indexed and others not. A non-zero return is always
 * a genuine I/O/OOM failure and is routed by the caller through the
 * existing degraded/replay path — the marker is retained, never a
 * policy rejection (those are handled entirely in prepare_window).
 *
 * MUST be safe to call more than once: forward replay after a post-marker
 * failure re-invokes this on the same staged state, so it never frees or
 * resets ws->tg_ops / ws->bt_del_ops / ws->idx_pairs / ws->bw_window —
 * re-running update_idx_fn/delete_index_entry/idx_build_field_worker on
 * already-converged entries is a no-op by construction of those
 * primitives. Release of the staged state happens once, later, in the
 * terminal hook — never here. */
#ifdef TEST_BUILD
/* ENG-2 fault knob (one-shot): the next v2_bulk_ins_apply_window call
   consumes its staged state and then reports failure. Armed via the
   APPLY_WINDOW_TEST_FAIL_NEXT db.env knob. */
static _Atomic int g_bulk_ins_apply_window_fail_next;
#endif

static int v2_bulk_ins_apply_window(SlotcaskBulkRec *recs, const size_t *active,
                                     size_t nactive, void *ctx,
                                     void *window_state) {
    BulkInsShardWork *sw = (BulkInsShardWork *)ctx;
    BulkInsWindowState *ws = window_state;
    if (sw->nidx == 0 || nactive == 0 || !ws) return 0;

    /* ENG-2 fault knob (one-shot): the FIRST armed call runs its whole
       body — trigram/btree/bitmap dispatch consumes the window's staged
       state — and then reports failure, exactly like a bitmap/btree
       fault would. The coordinator's retry re-enters a hook whose
       staged state is gone. */
#ifdef TEST_BUILD
    int eng2_fail = atomic_exchange(&g_bulk_ins_apply_window_fail_next, 0) > 0;
    int rc = eng2_fail ? -1 : 0;
#else
    int rc = 0;
#endif

    /* Trigram first (as before). */
    for (size_t i = 0; i < ws->tg_nops; i++) {
        update_idx_fn(&ws->tg_ops[i]);
        if (ws->tg_ops[i].out_error) rc = -1;
    }

    /* B-tree: keys are derived here from the record's surviving NEW/OLD
       bytes instead of being staged for every window in prepare_window. */
    int has_btree = 0;
    for (int fi = 0; fi < sw->nidx; fi++)
        if ((sw->idx_types ? sw->idx_types[fi] : IT_BTREE) == IT_BTREE) {
            has_btree = 1;
            break;
        }
    BtEntry *tmp = NULL;
    if (has_btree && nactive) {
        if ((size_t)nactive > SIZE_MAX / sizeof(BtEntry)) rc = -1;
        else tmp = bw_alloc(ws, (size_t)nactive * sizeof(BtEntry));
        if (!tmp) rc = -1;
    }
    if (tmp) {
        TypedRowView *views = NULL;
        uint8_t *vok = NULL;
        int have_views = 0;
        size_t views_charge = 0;
        if (nactive) {
            size_t vbytes = 0, okbytes = 0;
            int bytes_ok = 0;
            if ((size_t)nactive <= SIZE_MAX / (2 * sizeof(*views))) {
                vbytes = (size_t)nactive * 2 * sizeof(*views);
                okbytes = (size_t)nactive * 2;
                bytes_ok = vbytes <= SIZE_MAX - okbytes;
            }
            if (bytes_ok) {
                if (!ws->memory ||
                    typed_bulk_index_memory_take(ws->memory,
                                                 vbytes + okbytes) == 0) {
                    if (ws->memory) views_charge = vbytes + okbytes;
                    views = calloc((size_t)nactive, 2 * sizeof(*views));
                    vok = calloc((size_t)nactive, 2);
                    if (views && vok) {
                        have_views = 1;
                        for (size_t a = 0; a < nactive; a++) {
                            SlotcaskBulkRec *rec = &recs[active[a]];
                            if (rec->status != 0) continue;
                            if (rec->value) {
                                if (typed_row_open(sw->ts,
                                                   (const uint8_t *)rec->value,
                                                   (size_t)rec->vlen, rec->hdr2,
                                                   &views[2 * a]) != 0)
                                    vok[2 * a] = 2;
                                else vok[2 * a] = 1;
                            }
                            if (rec->was_update && rec->old_value) {
                                if (typed_row_open(sw->ts,
                                                   (const uint8_t *)rec->old_value,
                                                   (size_t)rec->old_vlen,
                                                   rec->old_hdr2,
                                                   &views[2 * a + 1]) != 0)
                                    vok[2 * a + 1] = 2;
                                else vok[2 * a + 1] = 1;
                            }
                        }
                    } else {
                        /* Fallback to per-field bw_record_key; not a window
                           failure. */
                        free(views); free(vok); views = NULL; vok = NULL;
                        if (views_charge)
                            typed_bulk_index_memory_release(ws->memory,
                                                            views_charge);
                        views_charge = 0;
                    }
                }
            }
        }
        for (int fi = 0; fi < sw->nidx; fi++) {
            enum IndexType itype = sw->idx_types ? sw->idx_types[fi] : IT_BTREE;
            if (itype != IT_BTREE) continue;
            size_t count = 0;
            for (size_t a = 0; a < nactive; a++) {
                size_t j = active[a];
                SlotcaskBulkRec *rec = &recs[j];
                if (rec->status != 0) continue;
                BulkInsRecord *r = (BulkInsRecord *)rec->user_ctx;
                if (!r) { rc = -1; continue; }
                uint8_t *oldbuf = NULL; size_t oldlen = 0; int oldhave = 0;
                if (rec->was_update && rec->old_value) {
                    int vuse = have_views ? vok[2 * a + 1] : 0;
                    if (vuse == 2) { rc = -1; continue; }
                    int krc;
                    if (vuse == 1 && sw->specs && sw->specs[fi].ok)
                        krc = bw_view_key(ws, sw->ts, &views[2 * a + 1],
                                          &sw->specs[fi], 1, &oldbuf, &oldlen);
                    else
                        krc = bw_record_key(ws, sw->ts,
                            (const uint8_t *)rec->old_value, (size_t)rec->old_vlen,
                            rec->old_hdr2, sw->idx_fields[fi], 0, 1, &oldbuf, &oldlen);
                    if (krc < 0) { rc = -1; continue; }
                    oldhave = krc;
                }
                uint8_t *newbuf = NULL; size_t newlen = 0; int newhave = 0;
                if (rec->value) {
                    int vuse = have_views ? vok[2 * a] : 0;
                    if (vuse == 2) {
                        if (oldbuf) bw_dealloc(ws, oldbuf);
                        rc = -1;
                        continue;
                    }
                    int krc;
                    if (vuse == 1 && sw->specs && sw->specs[fi].ok)
                        krc = bw_view_key(ws, sw->ts, &views[2 * a],
                                          &sw->specs[fi], 0, &newbuf, &newlen);
                    else
                        krc = bw_record_key(ws, sw->ts,
                            (const uint8_t *)rec->value, (size_t)rec->vlen,
                            rec->hdr2, sw->idx_fields[fi], 0, 0, &newbuf, &newlen);
                    if (krc < 0) {
                        if (oldbuf) bw_dealloc(ws, oldbuf);
                        rc = -1;
                        continue;
                    }
                    newhave = krc;
                }
                int unchanged = oldhave && newhave && oldlen == newlen &&
                                memcmp(oldbuf, newbuf, newlen) == 0;
                if (oldhave && !unchanged) {
                    if (delete_index_entry(sw->db_root, sw->object,
                                           sw->idx_fields[fi], sw->sch->splits,
                                           oldbuf, oldlen, r->hash) != 0)
                        rc = -1;
                    idx_touch_record(sw->idx_fields[fi],
                        idx_shard_for_hash(r->hash, sw->sch->splits),
                        IT_BTREE, r->hash);
                }
                if (newhave && !unchanged) {
                    tmp[count].value = (const char *)newbuf;
                    tmp[count].vlen = newlen;
                    memcpy(tmp[count].hash, r->hash, 16);
                    count++;
                    newbuf = NULL; /* ownership moved into tmp */
                }
                if (newbuf) bw_dealloc(ws, newbuf);
                if (oldbuf) bw_dealloc(ws, oldbuf);
            }
            if (count > 0) {
                IdxFieldArg fa = {0};
                fa.db_root = sw->db_root; fa.object = sw->object;
                fa.field = sw->idx_fields[fi]; fa.splits = sw->sch->splits;
                fa.new_entries = tmp; fa.new_count = count;
                fa.memory = sw->index_memory;
                idx_build_field_worker(&fa);
                if (fa.out_error) rc = -1;
                for (size_t pi = 0; pi < count; pi++)
                    idx_touch_record(sw->idx_fields[fi],
                        idx_shard_for_hash(tmp[pi].hash, sw->sch->splits),
                        IT_BTREE, tmp[pi].hash);
            }
            for (size_t k = 0; k < count; k++)
                bw_dealloc(ws, (void *)tmp[k].value);
        }
        free(views);
        free(vok);
        if (views_charge)
            typed_bulk_index_memory_release(ws->memory, views_charge);
        bw_dealloc(ws, tmp);
    }

    /* Bitmap touches MUST be recorded here, not in prepare_window: the
       coordinator installs the TLS touch collector only around apply_window,
       so a prepare-time idx_touch_record is a silent no-op and the window
       would clear its marker with dirty bitmap pages (finding-1 regression).
       Entries are 1:1 with staged (field, kf shard) pairs. */
    for (size_t i = 0; i < ws->bw_window.n_entries; i++)
        idx_touch_record(ws->bw_window.entries[i].field,
                         ws->bw_window.entries[i].kf_shard,
                         IT_BITMAP, NULL);
    if (bitmap_prepare_window_apply(&ws->bw_window) != 0) rc = -1;
    return rc;
}

#ifdef TEST_BUILD
void bulk_ins_test_apply_window_fail_next(int n) {
    atomic_store(&g_bulk_ins_apply_window_fail_next, n > 0 ? n : 0);
}
#endif

/* Releases every resource prepare_window staged for a window that will
 * never reach apply — the window's marker failed to become durable, so
 * none of its staged index mutations may run (that would index records
 * whose kf entry was never committed). Mirrors v2_bulk_ins_window_release
 * exactly; kept as a separate name for the SlotcaskBulkOpts.abort_window
 * wiring so the call site reads as "abort", not "release". */
static void v2_bulk_ins_abort_window(void *ctx, void *window_state) {
    v2_bulk_ins_window_release_state(ctx, window_state);
}

/* Fires at most once, after the window is fully durable (kf published, old
 * payloads tombstoned, marker cleared) — no further apply_window replay can
 * occur for this window past this point, so it is now safe to release what
 * prepare_window/apply_window staged. Mirrors v2_bulk_ins_window_release
 * exactly; kept as a separate name for the SlotcaskBulkOpts.commit_done
 * wiring so the call site reads as "commit done", not "release". */
static void v2_bulk_ins_commit_done(void *ctx, void *window_state) {
    v2_bulk_ins_window_release_state(ctx, window_state);
}

/* Post-M unresolved exit (EINPROGRESS): identical release body to
   commit_done/abort_window. The retained marker now owns durable recovery
   and gate/startup replay re-derives every mutation from disk, so the
   staged state must be released now even though durability never
   confirmed. Kept as a distinct name so the SlotcaskBulkOpts.release_window
   wiring reads honestly. */
static void v2_bulk_ins_release_window(void *ctx, void *window_state) {
    v2_bulk_ins_window_release_state(ctx, window_state);
}

typedef struct {
    BulkInsShardWork sw;
    BulkInsRecord *records;
    SlotcaskBulkRec *batch;
    size_t count;
    TypedIndexSpec *specs;
} TypedBulkIndexBridge;
size_t typed_bulk_index_bridge_bytes(size_t count,int nidx){
    size_t unit=sizeof(BulkInsRecord);
    size_t base=sizeof(TypedBulkIndexBridge)+
        (nidx>0?(size_t)nidx*sizeof(TypedIndexSpec):0);
    return count>(SIZE_MAX-base)/unit?SIZE_MAX:base+count*unit;
}
static int bw_view_key(BulkInsWindowState *ws, const TypedSchema *ts,
                       const TypedRowView *view, const TypedIndexSpec *spec,
                       int old_rule, uint8_t **out, size_t *len) {
    *out = NULL; *len = 0;
    uint8_t stack[544];
    int rc = typed_index_view_key_into(ts, view, spec, old_rule,
                                       stack, sizeof stack, len);
    if (rc != 1) {
        if (rc < 0 && errno == ENOBUFS && !old_rule) errno = E2BIG;
        return rc;
    }
    if (*len == 0) return 1;
    uint8_t *p = bw_alloc(ws, *len);
    if (!p) { *len = 0; return -1; }
    memcpy(p, stack, *len);
    *out = p;
    return 1;
}
static int bw_view_payload_key(BulkInsWindowState *ws, const TypedSchema *ts,
                               const TypedRowView *view,
                               const TypedIndexSpec *spec,
                               uint8_t **out, size_t *len) {
    *out = NULL; *len = 0;
    int rc = typed_index_view_payload_into(ts, view, spec, NULL, 0, len);
    if (rc != 1) return rc;
    size_t need = *len;
    uint8_t *p = bw_alloc(ws, need ? need : 1);
    if (!p) { *len = 0; return -1; }
    rc = typed_index_view_payload_into(ts, view, spec, p, need, len);
    if (rc != 1) { bw_dealloc(ws, p); *len = 0; return rc; }
    *out = p;
    return 1;
}
static int typed_bulk_index_compute(const SlotcaskOldRecord *old,SlotcaskBulkRec *rec){
    BulkInsRecord *r=(BulkInsRecord *)rec->user_ctx;
    if(!r||!r->sw||!r->sw->original_compute)return 0;
    rec->user_ctx=r->original_user;
    int rc=r->sw->original_compute(old,rec);
    rec->user_ctx=r;
    return rc;
}
void *typed_bulk_index_bridge_create(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,const char fields[][256],
    const enum IndexType *types,int nidx,SlotcaskBulkShardInput *input,void *memory){
    size_t charge=typed_bulk_index_bridge_bytes(input->nrecs,nidx);
    if(typed_bulk_index_memory_take(memory,charge))return NULL;
    TypedBulkIndexBridge *b=calloc(1,sizeof(*b));
    if(!b){typed_bulk_index_memory_release(memory,charge);return NULL;}
    b->count=input->nrecs;b->batch=input->recs;
    b->records=calloc(b->count,sizeof(*b->records));
    if(!b->records){free(b);typed_bulk_index_memory_release(memory,charge);return NULL;}
    if(nidx>0){
        b->specs=calloc((size_t)nidx,sizeof(*b->specs));
        if(!b->specs){free(b->records);free(b);typed_bulk_index_memory_release(memory,charge);return NULL;}
        for(int fi=0;fi<nidx;fi++)
            typed_index_spec_resolve(ts,fields[fi],&b->specs[fi]);
    }
    b->sw=(BulkInsShardWork){.db_root=root,.object=object,.sch=sc,.ts=ts,
        .shard_id=input->kf_shard_id,.nidx=nidx,.idx_fields=fields,.idx_types=types,
        .specs=b->specs,
        .index_memory=memory,.original_compute=input->opts.upsert.value_compute};
    for(size_t i=0;i<b->count;i++){
        if(input->recs[i].has_hash)memcpy(b->records[i].hash,input->recs[i].hash,16);
        else{
#ifdef TEST_BUILD
            atomic_fetch_add(&g_shard_test_bulk_key_hashes,1);
#endif
            compute_hash_raw(input->recs[i].key,input->recs[i].klen,b->records[i].hash);
        }
        b->records[i].sw=&b->sw;
        b->records[i].original_user=input->recs[i].user_ctx;
        input->recs[i].user_ctx=&b->records[i];
    }
    SlotcaskBulkOpts *o=&input->opts.upsert;
    o->value_compute=typed_bulk_index_compute;
    o->prepare_window=v2_bulk_ins_prepare_window;o->apply_window=v2_bulk_ins_apply_window;
    o->commit_done=v2_bulk_ins_commit_done;o->abort_window=v2_bulk_ins_abort_window;
    o->release_window=v2_bulk_ins_release_window;o->bulk_hook_ctx=&b->sw;
    o->pre_commit_needs_old=1;o->has_indexed_fields=1;
    return b;
}
void typed_bulk_index_bridge_free(void *ptr){
    TypedBulkIndexBridge *b=ptr;if(!b)return;
    for(size_t i=0;i<b->count;i++)b->batch[i].user_ctx=b->records[i].original_user;
    typed_bulk_index_memory_release(b->sw.index_memory,typed_bulk_index_bridge_bytes(b->count,b->sw.nidx));
    free(b->specs);free(b->records);free(b);
}

/* Command-thread compaction: gather every prepared worker's input into
   one contiguous heap array (workers arrive one-per-shard in ascending
   shard order; the coordinator re-validates). Returns NULL when nothing
   is prepared or on OOM — check ninputs. */


/* Shared tail for every bulk command: exactly one synchronous deferred
   request over the compacted per-shard inputs. Pre-grow is NOT run here:
   it is folded into the request's own stage wave (under the coordinator's
   writer gates). A parallel pre-grow outside the request would let
   gate-blocked pregrow tasks from concurrent requests occupy every
   IO-pool worker, starving the running request's waves — a circular
   wait. pregrow_count is retained in the signature for call-site
   stability; slotcask_pregrow_kf remains for standalone (non-request)
   callers only. */
static int bulk_execute_prepared(SlotcaskDb *sdb,
                                 SlotcaskBulkShardInput *inputs,
                                 size_t ninputs, size_t pregrow_count) {
    (void)pregrow_count;
    if (ninputs == 0) return 0;
    return slotcask_bulk_request_execute(sdb, inputs, ninputs);
}


/* Command-thread tail for the insert trio: fold the request outcome into
   the worker counters, then release the worker-owned scratch. */

/* Probe + write every record in one shard's bucket under a single
   kf-shard wrlock held from start to finish. On shard-full, release the
   lock, grow the shard, reacquire, and retry the **same** record index —
   avoids per-record churn. Collects index entries into sw->idx_pairs for
   later merge/bulk-build. pthread-compatible signature: workers in
   different shard buckets never touch each other's shards, so the
   wrlocks are disjoint and no cross-worker coordination is needed. */

/* Internal: bulk insert from a json string already in memory (no file I/O) */
int cmd_bulk_insert_string(const char *db_root, const char *object, char *json_str, int if_not_exists);

/* ---- bulk_ins_run: shared parser + write body --------------------------
   Caller owns `data` (null-terminated, len bytes). This helper never
   frees or munmaps it — all cleanup of the buffer belongs to the caller.
   Returns 0 on success, 1 on parse/insert error (JSON error already
   written via OUT() before returning). */
static int bulk_ins_run(const char *db_root, const char *object,
                        const char *data, size_t len, int if_not_exists, int dry) {
    Schema sc = load_schema(db_root, object);
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        /* Missing/untyped/unparseable fields.conf (including the fail-closed
           over-long-line refusal) — there is no record layout to encode
           against, so the batch cannot proceed. */
        fprintf(stderr, "Error: object [%s] has no typed schema; cannot bulk-insert\n",
                object);
        return 1;
    }
    return typed_bulk_insert_command_ex(db_root, object, &sc, ts, NULL, data, len,
                                        0, 0, if_not_exists, dry);
}

int cmd_bulk_insert_ex(const char *db_root, const char *object, const char *input,
                       int if_not_exists, int dry) {
    Schema schema = load_schema(db_root, object);
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        fprintf(stderr, "Error: object [%s] has no typed schema; cannot bulk-insert\n",
                object);
        return 1;
    }
    return typed_bulk_insert_source_ex(db_root, object, &schema, ts, input, 0, 0,
                                       if_not_exists, dry);
}
int cmd_bulk_insert(const char *db_root, const char *object, const char *input,
                    int if_not_exists) {
    return cmd_bulk_insert_ex(db_root, object, input, if_not_exists, 0);
}

/* Bulk insert from a string already in memory — calls bulk_ins_run directly,
   no memfd/mmap dance needed. */
int cmd_bulk_insert_string_ex(const char *db_root, const char *object, char *json_str,
                              int if_not_exists, int dry) {
    return bulk_ins_run(db_root, object, json_str, strlen(json_str), if_not_exists, dry);
}
int cmd_bulk_insert_span_ex(const char *db_root, const char *object, const char *json,
                            size_t len, int if_not_exists, int dry) {
    return bulk_ins_run(db_root, object, json, len, if_not_exists, dry);
}
int cmd_bulk_insert_string(const char *db_root, const char *object, char *json_str,
                           int if_not_exists) {
    return cmd_bulk_insert_string_ex(db_root, object, json_str, if_not_exists, 0);
}

/* ========== BULK INSERT (DELIMITED TEXT FILE) ========== */

/* Shared body for bulk-insert-delimited (file + inline string entry points).
   Caller owns `data`/`size` lifetime — this helper doesn't free them, just
   parses CSV/TSV rows and dispatches workers. Returns 0 on success, 1 on
   error (after writing the appropriate JSON response). */
static int bulk_ins_delim_run(const char *db_root, const char *object,
                               const char *data, size_t size,
                               char delimiter, int if_not_exists, int dry) {
    /* Must have typed schema — delimited values map to fields.conf order */
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"Delimited import requires typed fields (fields.conf)\"}\n");
        return 1;
    }
    if (!data || size == 0) {
        OUT("{\"error\":\"Empty input\"}\n");
        return 1;
    }
    Schema sc = load_schema(db_root, object);
    return typed_bulk_insert_command_ex(db_root, object, &sc, ts, NULL, data, size,
                                        1, delimiter, if_not_exists, dry);
}

int cmd_bulk_insert_delimited_ex(const char *db_root, const char *object,
                                  const char *filepath, char delimiter,
                                  int if_not_exists, int dry) {
    if (!filepath) { OUT("{\"error\":\"file is required\"}\n"); return 1; }
    Schema schema = load_schema(db_root, object);
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"Delimited import requires typed fields (fields.conf)\"}\n");
        return 1;
    }
    return typed_bulk_insert_source_ex(db_root, object, &schema, ts, filepath, 1,
                                       delimiter, if_not_exists, dry);
}
/* In-memory variant — wire dispatch uses this for inline `data` so the
   request body doesn't round-trip through /tmp. Caller (wire dispatch)
   keeps ownership of the buffer and frees after this returns. */
int cmd_bulk_insert_delimited_string_ex(const char *db_root, const char *object,
                                          const char *data, size_t size,
                                          char delimiter, int if_not_exists, int dry) {
    return bulk_ins_delim_run(db_root, object, data, size, delimiter, if_not_exists, dry);
}
/* ========== BULK DELETE ========== */


/* === v2 bulk-delete (key-list) worker ===
 *
 * Indexed deletes use the two-phase window callbacks below. Non-indexed
 * deletes need no callback: the slotcask primitive tombstones the captured
 * Kf entries directly. */
/* Builds a fully-populated UpdateIdxArg for one field's forward index diff
   (old_key -> new_key), including kf_shard/kf_slot/bm_max_values/sync_after
   — required whenever type==IT_BITMAP (index.c's update_idx_fn dispatches
   IT_BITMAP straight into bitmap_update using these raw). Callers either
   dispatch immediately via update_idx_fn() or batch several into a
   parallel_for() array; either way out_error must be checked afterward.
   sync_after is 0: during a bulk window, update_idx_fn records an
   idx_touch_record instead of syncing, and the window's flush seam does
   one fdatasync per unique (field, idx shard) before marker clear. */
static UpdateIdxArg make_index_diff_arg(const char *db_root, const char *object,
                                         const char *field, int splits,
                                         enum IndexType itype,
                                         uint8_t *new_key, size_t new_len,
                                         uint8_t *old_key, size_t old_len,
                                         const uint8_t *hash,
                                         int kf_shard, uint32_t kf_slot) {
    UpdateIdxArg a = {0};
    a.db_root = db_root; a.object = object;
    a.field = field; a.splits = splits;
    a.new_key = new_key; a.new_len = new_len;
    a.old_key = old_key; a.old_len = old_len;
    a.hash = hash; a.type = itype;
    a.kf_shard = kf_shard; a.kf_slot = kf_slot;
    a.bm_max_values = 0;  /* default cap — header wins on existing */
    /* Bulk windows record touched (field, shard) files instead of syncing
       per mutation; bulk_apply_and_sync_indexes_locked flushes each unique
       file once before the marker is cleared (invariant I1). All five call
       sites are bulk apply_window callbacks (key-list delete, structured /
       delimited / JSON update, criteria delete) — no single-record caller. */
    a.sync_after = 0;
    return a;
}

/* ===== bulk delete (key list and criteria) =====
   Both forms sort their keys by (kf shard, key) and run them in chunks that
   fit what QUERY_BUFFER_MB leaves beside the key set. Each chunk is one
   deferred request with one worker per shard run; the record, context, worker
   and input arrays are allocated once and reused. */
typedef struct {
    SlotcaskDb     *sdb;
    const char     *db_root;
    const char     *object;
    const Schema   *sch;
    TypedSchema    *ts;
    char          (*idx_fields)[256];
    const enum IndexType *idx_types;  /* [nidx] — NULL = all btree */
    int             nidx;
    /* criteria form only; tree == NULL for a key list */
    CriteriaNode   *tree;
    FieldSchema    *fs;
    CriteriaNode   *cas_tree;
    FieldSchema    *cas_fs;
} BulkDelPlan;

typedef struct {
    const BulkDelPlan *plan;
    int             durability_degraded;
} BulkDelShardWork;

typedef struct {
    const BulkDelPlan *plan;
    int             error;
} V2BulkDelCritCtx;

typedef struct {
    size_t deleted, skipped, errors;
    int    durability_degraded;
} BulkDelResult;

/* Batch apply_window for indexed bulk deletes: fires once per window after
   the batch delete marker is durable, performs the forward index diff
   (old=OLD, new=NULL) for every active record. BulkDelShardWork* is passed
   via ctx. Returns 0 on success, non-zero on I/O/OOM (triggers batch
   abort sidecar + inverse in the primitive). */
static int v2_bulk_del_apply_window(SlotcaskBulkRec *recs,
                                     const size_t *active, size_t nactive,
                                     void *ctx, void *window_state) {
    (void)window_state;
    const BulkDelShardWork *sw = (const BulkDelShardWork *)ctx;
    const BulkDelPlan *p = sw ? sw->plan : NULL;
    if (!p || p->nidx == 0 || !p->ts) return 0;

    int idx_failed = 0;
    for (size_t a = 0; a < nactive; a++) {
        size_t j = active[a];
        SlotcaskBulkRec *r = &recs[j];
        if (r->status != 0) continue;
        if (!r->old_value) continue;

        uint8_t hash[16];
        compute_hash_raw(r->key, r->klen, hash);

        for (int fi = 0; fi < p->nidx; fi++) {
            enum IndexType itype = p->idx_types ? p->idx_types[fi] : IT_BTREE;
            /* tg/bm consumers index the RAW payload (no tier byte) —
               see v2_bulk_upd_delim_pre_commit_bulk. */
            int raw_payload = (itype == IT_BITMAP || itype == IT_TRIGRAM);
            uint8_t *buf = NULL; size_t blen = 0;
            int have = raw_payload
                ? build_index_payload_from_record(p->ts, r->old_value, r->old_vlen, r->old_hdr2,
                                                  p->idx_fields[fi], &buf, &blen)
                : typed_index_old_record_key(p->ts, r->old_value, r->old_vlen, r->old_hdr2,
                                              p->idx_fields[fi], &buf, &blen);
            if(have<0){idx_failed=1;free(buf);continue;}
            if (!have)
                continue;
#ifdef TEST_BUILD
            shard_test_bulk_index_add(blen);
#endif
            UpdateIdxArg a2 = make_index_diff_arg(p->db_root, p->object,
                                                   p->idx_fields[fi], p->sch->splits,
                                                   itype, NULL, 0, buf, blen, hash,
                                                   r->kf_shard, r->kf_slot);
            update_idx_fn(&a2);
            if (a2.out_error) idx_failed = 1;
#ifdef TEST_BUILD
            shard_test_bulk_index_sub(blen);
#endif
            free(buf);
        }
    }
    return idx_failed ? -1 : 0;
}

/* Legacy per-record hook for criteria-based bulk delete (no indexes).
   Only does criteria + CAS check; index drops are handled by the
   windowed apply_window path when nidx > 0. */
static int bulk_del_crit_check(V2BulkDelCritCtx *ctx,const uint8_t *value,
    size_t len,uint8_t flags){
    const BulkDelPlan *w=ctx->plan;int matched=0;
    if(criteria_match_tree_checked(value,len,w->tree,w->fs,flags,&matched)){
        ctx->error=errno?errno:EILSEQ;return -1;
    }
    if(!matched)return -1;
    if(w->cas_tree){
        int result=cas_match_tree_checked(value,len,w->cas_tree,w->cas_fs,flags);
        if(result<0)ctx->error=errno?errno:EILSEQ;
        if(result<=0)return -1;
    }
    return 0;
}

static int v2_bulk_del_crit_pre_commit_bulk(const SlotcaskOldRecord *old,
    SlotcaskBulkRec *rec){
    V2BulkDelCritCtx *ctx=rec->user_ctx;
    if(!old)return -1;
    return bulk_del_crit_check(ctx,old->value,old->vlen,old->hdr2);
}

/* Batch prepare_window for criteria-based indexed bulk deletes: fires once
   per window BEFORE the batch marker, rejects records that fail criteria
   match or CAS check. The shard work is passed via ctx. Returns 0
   (some records survived) or -1 (all rejected — the primitive will skip
   the marker for this window). */
static int v2_bulk_del_crit_prepare_window(SlotcaskBulkRec *recs,
    const size_t *active,size_t nactive,void *ctx,void **out_window_state){
    (void)ctx;*out_window_state=NULL;
    for(size_t a=0;a<nactive;a++){
        SlotcaskBulkRec *r=&recs[active[a]];
        if(r->status!=0)continue;
        if(!r->old_value){r->status=-1;continue;}
        if(bulk_del_crit_check(r->user_ctx,r->old_value,r->old_vlen,r->old_hdr2))
            r->status=-1;
    }
    return 0;
}

static int bulk_match_cmp(const void *a, const void *b) {
    const BulkMatch *x = a, *y = b;
    if (x->shard != y->shard) return x->shard < y->shard ? -1 : 1;
    if (x->klen != y->klen) return x->klen < y->klen ? -1 : 1;
    return memcmp(x->key, y->key, x->klen);
}

static int bulk_del_run_chunk(const BulkDelPlan *p, const BulkMatch *m, size_t n,
                              SlotcaskBulkRec *recs, V2BulkDelCritCtx *ctxs,
                              BulkDelShardWork *works, SlotcaskBulkShardInput *inputs,
                              const char *db_root, BulkDelResult *res) {
    size_t groups = 0;
    for (size_t i = 0; i < n; i++)
        if (i == 0 || m[i].shard != m[i - 1].shard) groups++;
    /* The engine leaves old_value pointing at freed memory and skips the OLD
       read when it is set, so every reused slot starts from zero. */
    memset(recs, 0, n * sizeof(*recs));
    if (ctxs) memset(ctxs, 0, n * sizeof(*ctxs));
    memset(works, 0, groups * sizeof(*works));
    memset(inputs, 0, groups * sizeof(*inputs));

    for (size_t i = 0; i < n; i++) {
        recs[i].key = m[i].key;
        recs[i].klen = m[i].klen;
        if (ctxs) { ctxs[i].plan = p; recs[i].user_ctx = &ctxs[i]; }
    }
    size_t g = 0;
    for (size_t from = 0, i = 1; i <= n; i++) {
        if (i < n && m[i].shard == m[from].shard) continue;
        works[g].plan = p;
        SlotcaskBulkDeleteOpts opts = {
            .has_indexed_fields = (p->nidx > 0),
            .out_durability_degraded = &works[g].durability_degraded,
        };
        if (p->nidx > 0) {
            if (p->tree) opts.prepare_window = v2_bulk_del_crit_prepare_window;
            opts.apply_window = v2_bulk_del_apply_window;
            opts.bulk_hook_ctx = &works[g];
        } else if (p->tree) {
            opts.pre_commit = v2_bulk_del_crit_pre_commit_bulk;
            /* CAS re-verification needs OLD even if there are no indexes;
               force the batched read regardless of nidx. */
            opts.pre_commit_needs_old = 1;
        }
        inputs[g].kf_shard_id = m[from].shard;
        inputs[g].recs = &recs[from];
        inputs[g].nrecs = i - from;
        inputs[g].kind = SLOTCASK_BULK_INPUT_DELETE;
        inputs[g].opts.delete_ = opts;
        g++;
        from = i;
    }

    uint64_t t0 = now_us();
    int xrc = bulk_execute_prepared(p->sdb, inputs, groups, 0);
    commit_lock_hold_record(t0, db_root, p->object);
    if (xrc != 0) {
        /* A request that failed before any shard ran leaves every rc and
           record status at 0: nothing was deleted. */
        size_t set = 0;
        for (size_t k = 0; k < groups; k++) set += inputs[k].rc != 0;
        if (!set)
            for (size_t k = 0; k < groups; k++) inputs[k].rc = -1;
    }
    for (size_t k = 0; k < groups; k++) {
        res->durability_degraded |= works[k].durability_degraded;
        for (size_t r = 0; r < inputs[k].nrecs; r++) {
            SlotcaskBulkRec *rec = &inputs[k].recs[r];
            V2BulkDelCritCtx *c = rec->user_ctx;
            if (inputs[k].rc != 0 && rec->status == 0) rec->status = -1;
            if (c && c->error) res->errors++;
            else if (rec->status == 0) res->deleted++;
            else res->skipped++;
        }
    }
    return 0;
}

enum { BULK_DEL_OK = 0, BULK_DEL_BUDGET = -1, BULK_DEL_OOM = -2, BULK_DEL_TIMEOUT = -3 };

/* Delete m[0..n) (sorted by shard, key). `held` is what the command already
 * retains. `sized` = vlen already holds the value lengths (criteria match);
 * otherwise they are filled here, only when the engine will read old values.
 * Every chunk runs, whatever earlier ones returned. Returns BULK_DEL_OK, or a
 * failure with nothing mutated. */
static int bulk_delete_chunks(const BulkDelPlan *p, const BulkMatch *m, size_t n,
                              size_t held, int sized, const char *db_root,
                              BulkDelResult *res, const QueryDeadline *gate) {
    size_t budget = g_query_buffer_max_bytes;
    size_t per_array = n * (sizeof(int) + sizeof(size_t));
    /* criteria delete's per-match charge already covers these two arrays */
    if (!sized) held += per_array;
    if (held > budget) return BULK_DEL_BUDGET;

    int *shards = NULL; size_t *old_lens = NULL;
    SlotcaskBulkRec *recs = NULL; V2BulkDelCritCtx *ctxs = NULL;
    BulkDelShardWork *works = NULL; SlotcaskBulkShardInput *inputs = NULL;
    int rc = BULK_DEL_OOM;
    shards = malloc(n * sizeof(*shards));
    old_lens = malloc(n * sizeof(*old_lens));
    if (!shards || !old_lens) goto done;

    int raw_payload = 0;
    for (int i = 0; i < p->nidx; i++)
        if (p->idx_types[i] == IT_BITMAP || p->idx_types[i] == IT_TRIGRAM) raw_payload = 1;
    size_t max_value = p->sch->max_value > 0 ? (size_t)p->sch->max_value : 0;
    int lookup = !sized && p->nidx > 0;
    for (size_t i = 0; i < n; i++) {
        shards[i] = m[i].shard;
        old_lens[i] = sized ? m[i].vlen : lookup ? max_value : 0;
    }

    size_t rec_size = sizeof(*recs) + (p->tree ? sizeof(*ctxs) : 0);
    size_t max_records = (budget - held) / 4 / rec_size;
    if (max_records < 1) max_records = 1;
    if (max_records > n) max_records = n;
    size_t max_groups, avail, fixed;
    for (;;) {
        max_groups = max_records < (size_t)p->sch->splits ? max_records : (size_t)p->sch->splits;
        fixed = max_records * rec_size +
                max_groups * (sizeof(*works) + sizeof(*inputs));
        int fits = fixed <= budget - held;
        avail = fits ? budget - held - fixed : 0;
        size_t end = 0, need = 0;
        if (fits && lookup) {
            /* The schema bound is enough when everything fits in one chunk
               under it; otherwise read the stored lengths. */
            if (!max_value ||
                typed_bulk_delete_chunk_end(p->sdb, shards, old_lens, n, 0, max_records,
                                            p->nidx, raw_payload, avail, &end, &need) ||
                end != n) {
                for (size_t i = 0; i < n; i++)
                    old_lens[i] = slotcask_value_len(p->sdb, m[i].key, m[i].klen, max_value);
#ifdef TEST_BUILD
                atomic_fetch_add(&g_shard_test_bulk_del_lookups, n);
#endif
            }
            lookup = 0;
        }
        /* Validate every boundary before the first write. */
        for (size_t pos = 0; fits && pos < n; pos = end)
            if (typed_bulk_delete_chunk_end(p->sdb, shards, old_lens, n, pos, max_records,
                                            p->nidx, raw_payload, avail, &end, &need))
                fits = 0;
        if (fits) break;
        if (max_records == 1) { rc = BULK_DEL_BUDGET; goto done; }
        max_records /= 2;   /* smaller fixed arrays leave more for a record */
    }

    recs = malloc(max_records * sizeof(*recs));
    if (p->tree) ctxs = malloc(max_records * sizeof(*ctxs));
    works = malloc(max_groups * sizeof(*works));
    inputs = malloc(max_groups * sizeof(*inputs));
    if (!recs || (p->tree && !ctxs) || !works || !inputs) goto done;

#ifdef TEST_BUILD
    atomic_store(&g_shard_test_bulk_del_held, held + fixed);
#endif
    /* Last chance to time out: every chunk below runs. */
    if (bulk_write_gate_expired(gate)) { rc = BULK_DEL_TIMEOUT; goto done; }
    for (size_t pos = 0, end = 0; pos < n; pos = end) {
        size_t need = 0;
        /* Same inputs as the validating walk, so it cannot fail here. */
        if (typed_bulk_delete_chunk_end(p->sdb, shards, old_lens, n, pos, max_records,
                                        p->nidx, raw_payload, avail, &end, &need))
            break;
#ifdef TEST_BUILD
        atomic_fetch_add(&g_shard_test_bulk_del_chunks, 1);
        if (need > atomic_load(&g_shard_test_bulk_del_need))
            atomic_store(&g_shard_test_bulk_del_need, need);
#endif
        bulk_del_run_chunk(p, m + pos, end - pos, recs, ctxs, works, inputs, db_root, res);
    }
    rc = BULK_DEL_OK;
done:
    free(shards); free(old_lens);
    free(recs); free(ctxs); free(works); free(inputs);
    return rc;
}

/* A wire key -> stored key bytes. Plain objects store the text as given; auto-key
   objects store the 16-byte UUID / 8-byte BE seq value. Returns 0, or -1 for a
   key that does not parse (caller replies `invalid key`). `text` is NUL-terminated
   and may not contain an interior NUL. */
static int bulk_key_to_storage(const Schema *sc, const char *text, size_t len,
                               uint8_t out[16], size_t *outlen) {
    if (sc->auto_key == AK_NONE || strlen(text) != len) return -1;
    if (sc->auto_key == AK_UUID) {
        if (parse_uuid_string(text, out)) return -1;
        *outlen = 16;
        return 0;
    }
    int64_t n;
    if (parse_seq_key(text, &n)) return -1;
    for (int j = 7; j >= 0; j--) { out[j] = (uint8_t)(uint64_t)n; n = (int64_t)((uint64_t)n >> 8); }
    *outlen = 8;
    return 0;
}

static void bulk_delete_dry_reply(size_t matched, size_t skipped) {
    OUT("{\"matched\":%zu,\"deleted\":0,\"skipped\":%zu,\"dry_run\":true}\n", matched, skipped);
}

#define BULK_DEL_KEYS_ERR \
    "{\"error\":\"query memory buffer exceeded; split the key list or raise QUERY_BUFFER_MB\"}\n"

/* Internal: takes a malloc'd buffer of keys and runs parse + chunked delete.
   `source` 0 = inline `keys` (must be a JSON array of strings), 1 = file body
   (JSON array of strings, or newline-separated). Always frees `raw`. Both
   cmd_bulk_delete (file/stdin path) and cmd_bulk_delete_string (in-memory path
   from wire dispatch) call this. */
static int bulk_delete_run(const char *db_root, const char *object,
                            char *raw, size_t len, int source, int dry) {
    if (!raw) { OUT("{\"error\":\"cannot read file\"}\n"); return 1; }
    QueryDeadline dl = { now_ms_coarse(), resolve_timeout_ms(), 0 };

    BulkMatch *dk = NULL;
    size_t key_count = 0, key_cap = 0;
    Schema sch = load_schema(db_root, object);
    const char *err = NULL;
    int over_budget = 0;
    /* What this command retains: the source while parsing, the key array and
       every key copy. Releases use the decoded length, so they never release
       more than was charged. */
    size_t budget = g_query_buffer_max_bytes, held = len + 1;
    if (held > budget) { over_budget = 1; goto parse_fail; }

#define BD_CHARGE(N) do { \
        size_t n_ = (N); \
        if (n_ > budget - held) { over_budget = 1; goto parse_fail; } \
        held += n_; \
    } while (0)
#define BD_PUSH(KEY, LEN) do { \
        if (key_count == key_cap) { \
            size_t nc = key_cap ? key_cap * 2 : 1024; \
            if (nc * sizeof(*dk) > budget - held) { free(KEY); over_budget = 1; goto parse_fail; } \
            BulkMatch *t = realloc(dk, nc * sizeof(*dk)); \
            if (!t) { free(KEY); err = "out of memory"; goto parse_fail; } \
            held += (nc - key_cap) * sizeof(*dk); \
            dk = t; key_cap = nc; \
        } \
        dk[key_count] = (BulkMatch){ (KEY), (LEN), 0, 0 }; key_count++; \
    } while (0)

    const char *p = json_skip(raw);
    if (*p == '[') {
        p++;
        p = json_skip(p);
        while (*p != ']') {
            if (*p != '"') { err = "invalid key"; goto parse_fail; }
            p++;
            const char *start = p;
            while (*p && *p != '"') { if (*p == '\\' && p[1]) p++; p++; }
            if (*p != '"') { err = "invalid key"; goto parse_fail; }
            BD_CHARGE((size_t)(p - start) + 1);   /* json_unescape_key's allocation */
            char *dkey = NULL; size_t dklen = 0;
            int drc = json_unescape_key(start, (size_t)(p - start), &dkey, &dklen, 1);
            if (drc || !dklen) { free(dkey); err = drc == -2 ? "out of memory" : "invalid key"; goto parse_fail; }
            p++;
            BD_PUSH(dkey, dklen);
            p = json_skip(p);
            if (*p == ',') { p = json_skip(p + 1); if (*p == ']') { err = "invalid key"; goto parse_fail; } }
            else if (*p != ']') { err = "invalid key"; goto parse_fail; }
        }
        if (*json_skip(p + 1)) { err = "invalid key"; goto parse_fail; }   /* trailing garbage */
    } else if (source == 0) {
        err = "keys must be an array";
        goto parse_fail;
    } else {
        /* File form, newline separated: raw bytes (documented escape hatch). */
        char *save = NULL; char *line = strtok_r(raw, "\n", &save);
        while (line) {
            if (line[0] != '\0') {
                size_t ll = strlen(line);
                BD_CHARGE(ll + 1);
                char *c = strdup(line); if (!c) { err = "out of memory"; goto parse_fail; }
                BD_PUSH(c, ll);
            }
            line = strtok_r(NULL, "\n", &save);
        }
    }
    free(raw); raw = NULL;
    held -= len + 1;

    /* Wire -> stored form (auto-key objects), BEFORE dedupe so spelling variants merge. */
    if (sch.auto_key != AK_NONE) {
        for (size_t i = 0; i < key_count; i++) {
            uint8_t sb[16]; size_t sl = 0;
            if (bulk_key_to_storage(&sch, dk[i].key, dk[i].klen, sb, &sl)) { err = "invalid key"; goto parse_fail; }
            BD_CHARGE(sl + 1);
            char *nk = malloc(sl + 1);
            if (!nk) { err = "out of memory"; goto parse_fail; }
            memcpy(nk, sb, sl); nk[sl] = '\0';
            held -= dk[i].klen + 1;
            free(dk[i].key); dk[i].key = nk; dk[i].klen = sl;
        }
    }
#undef BD_PUSH
#undef BD_CHARGE
    for (size_t i = 0; i < key_count; i++) {
        uint8_t h[16];
        compute_hash_raw(dk[i].key, dk[i].klen, h);
        dk[i].shard = compute_record_shard(h, sch.splits);
    }
    /* Dedupe: a key listed twice is deleted and counted once. Equal keys share
       a shard, so the (shard, key) order also serves the chunks. */
    if (key_count > 1) {
        qsort(dk, key_count, sizeof(*dk), bulk_match_cmp);
        size_t w = 1;
        for (size_t i = 1; i < key_count; i++) {
            if (!bulk_match_cmp(&dk[w - 1], &dk[i])) { held -= dk[i].klen + 1; free(dk[i].key); continue; }
            dk[w++] = dk[i];
        }
        key_count = w;
    }

    int ret = 0;
    if (key_count == 0) {
        if (dry) bulk_delete_dry_reply(0, 0); else OUT("{\"deleted\":0}\n");
        goto done;
    }

    SlotcaskSchemaInfo info = { .splits = sch.splits, .slot_size = sch.slot_size, .streams = sch.streams };
    if (dry) {
        SlotcaskDb *dsdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
        size_t found = 0;
        int bad = !dsdb;
        for (size_t i = 0; !bad && i < key_count; i++) {
            int ex = slotcask_exists(dsdb, dk[i].key, dk[i].klen);
            if (ex < 0) bad = 1; else found += (size_t)ex;
        }
        if (bad) OUT("{\"error\":\"storage read failed\"}\n");
        else bulk_delete_dry_reply(found, key_count - found);
        ret = bad ? 1 : 0;
        goto done;
    }
    if (key_count > (size_t)INT_MAX) { err = "out of memory"; goto parse_fail; }

    char idx_fields[MAX_FIELDS][256];
    enum IndexType idx_types[MAX_FIELDS];
    int nidx = load_index_specs(db_root, object, idx_fields, idx_types,
                                MAX_FIELDS);
    if (nidx < 0) {
        /* D16: fail before any mutation rather than skip index upkeep. */
        int e = errno ? errno : EIO;
        OUT("{\"error\":\"cannot read index.conf: %s\"}\n", strerror(e));
        ret = 1;
        goto done;
    }
    for (int _i = 0; _i < nidx; _i++) idx_fields[_i][255] = '\0';  /* re-term for static analyzer; see storage.c:991 comment */

    BulkDelResult res = {0};
    {   /* scope: the registry ref must not be live across the labels below */
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    if (sdb) {
        BulkDelPlan plan = {
            .sdb = sdb, .db_root = db_root, .object = object, .sch = &sch,
            .ts = load_typed_schema(db_root, object),
            .idx_fields = idx_fields, .idx_types = idx_types, .nidx = nidx,
        };
        int brc = bulk_delete_chunks(&plan, dk, key_count, held, 0, db_root, &res, &dl);
        if (brc != BULK_DEL_OK) {
            if (brc == BULK_DEL_TIMEOUT) OUT("{\"error\":\"query_timeout\"}\n");
            else if (brc == BULK_DEL_BUDGET) OUT(BULK_DEL_KEYS_ERR);
            else OUT("{\"error\":\"out of memory\"}\n");
            ret = 1;
            goto done;
        }
    } else {
        LOG_WARN(LOG_SUB_SLOTCASK, "bulk-delete: slotcask_registry_get failed for %s/%s", db_root, object);
    }
    }

    if (res.deleted > 0) {
        update_count(db_root, object, -(int)res.deleted);
        update_deleted_count(db_root, object, (int)res.deleted);
    }
    if (res.durability_degraded)
        OUT("{\"error\":\"durability outcome pending; do not retry blindly\"}\n");
    else
        OUT("{\"deleted\":%zu}\n", res.deleted);
    ret = res.durability_degraded ? 1 : 0;
    goto done;

parse_fail:
    if (over_budget) OUT(BULK_DEL_KEYS_ERR);
    else OUT("{\"error\":\"%s\"}\n", err ? err : "invalid key");
    ret = 1;
done:
    for (size_t i = 0; i < key_count; i++) free(dk[i].key);
    free(dk); free(raw);
    return ret;
}

int cmd_bulk_delete_ex(const char *db_root, const char *object, const char *input, int dry) {
    size_t len = 0;
    char *raw = NULL;
    if (typed_bulk_read_source(input, &raw, &len) && errno == ENOMEM) {
        OUT(BULK_DEL_KEYS_ERR);
        return 1;
    }
    return bulk_delete_run(db_root, object, raw, len, 1, dry);
}
int cmd_bulk_delete(const char *db_root, const char *object, const char *input) {
    return cmd_bulk_delete_ex(db_root, object, input, 0);
}

/* In-memory variant — wire dispatch uses this for inline `keys` to avoid
   the /tmp round-trip. Takes ownership of `keys_str` (freed inside
   bulk_delete_run). */
int cmd_bulk_delete_string_ex(const char *db_root, const char *object,
                               char *keys_str, int dry) {
    size_t len = keys_str ? strlen(keys_str) : 0;
    return bulk_delete_run(db_root, object, keys_str, len, 0, dry);
}
int cmd_bulk_delete_string(const char *db_root, const char *object, char *keys_str) {
    return cmd_bulk_delete_string_ex(db_root, object, keys_str, 0);
}

/* ========== BULK-UPDATE / BULK-DELETE WITH CRITERIA ========== */

static int bulk_criteria_scan_cb(const SlotHeader *hdr, const uint8_t *block, void *ctx) {
    BulkCriteriaCtx *bc = (BulkCriteriaCtx *)ctx;
    /* coverity[lock_evasion] coverity[missing_lock] intentional fast-skip in
       the per-record hot path — `_Atomic int` gives torn-read-free visibility
       against the writers under bc->lock; staleness here just costs one
       extra iteration before the locked re-check at line 2232 catches the
       budget overflow. Taking the mutex per record would gate every callback
       through a kernel call. */
    if (bc->budget_exceeded) return 1;
    /* coverity[lock_evasion] coverity[missing_lock] same rationale — count is _Atomic. */
    if (bc->limit > 0 && bc->count >= bc->limit) return 1;
    if (query_deadline_tick(bc->deadline, &bc->dl_counter)) return 1;

    const uint8_t *raw = block + hdr->key_len;

    int matched=0;
    if(criteria_match_tree_checked(raw,hdr->value_len,bc->tree,bc->fs,(uint8_t)(hdr->flag>>8),&matched)){
        int error=errno?errno:EILSEQ;pthread_mutex_lock(&bc->lock);bc->predicate_error=error;pthread_mutex_unlock(&bc->lock);return 1;}
    if(!matched)return 0;

    return bulk_criteria_append(bc, block, hdr->key_len, hdr->value_len);
}


/* Shared body for bulk-update-delimited (file + inline string entry points).
   Caller owns `data`/`size` lifetime — this helper doesn't free them, just
   parses and dispatches workers. Returns 0 on success / 1 on validation
   error after writing the appropriate JSON response. */
static int bulk_upd_delim_run(const char *db_root, const char *object,
                               const char *data, size_t size,
                               char delimiter, int dry) {
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"Delimited update requires typed fields (fields.conf)\"}\n");
        return 1;
    }
    if (!data || size == 0) {
        OUT("{\"error\":\"Empty input\"}\n");
        return 1;
    }
    Schema sc = load_schema(db_root, object);
    return typed_bulk_update_command_ex(db_root, object, &sc, ts, NULL, data, size,
                                        1, delimiter, NULL, NULL, dry);
}

int cmd_bulk_update_delimited_ex(const char *db_root, const char *object,
                               const char *filepath, char delimiter, int dry) {
    if (!filepath) { OUT("{\"error\":\"file is required\"}\n"); return 1; }

    int ifd = open(filepath, O_RDONLY);
    if (ifd < 0) { OUT("{\"error\":\"Cannot open file\"}\n"); return 1; }
    struct stat st;
    if (fstat(ifd, &st) < 0) { close(ifd); OUT("{\"error\":\"Cannot stat file\"}\n"); return 1; }
    if (st.st_size == 0) { close(ifd); OUT("{\"error\":\"Empty file\"}\n"); return 1; }
    const char *data = mmap(NULL, st.st_size, PROT_READ, MAP_SHARED, ifd, 0);
    int data_mmaped = 1;
    if (data == MAP_FAILED) {
        char *buf = malloc(st.st_size);
        if (!buf) { close(ifd); return 1; }
        lseek(ifd, 0, SEEK_SET);
        size_t rd = 0;
        while (rd < (size_t)st.st_size) {
            ssize_t n = read(ifd, buf + rd, st.st_size - rd);
            if (n <= 0) break;
            rd += n;
        }
        data = buf;
        data_mmaped = 0;
    } else {
        madvise((void *)data, st.st_size, MADV_SEQUENTIAL);
    }
    close(ifd);

    int rc = bulk_upd_delim_run(db_root, object, data, (size_t)st.st_size, delimiter, dry);

    if (data_mmaped) munmap((void *)data, st.st_size);
    else free((void *)data);
    return rc;
}

int cmd_bulk_update_delimited_string_ex(const char *db_root, const char *object,
                                          const char *data, size_t size,
                                          char delimiter, int dry) {
    return bulk_upd_delim_run(db_root, object, data, size, delimiter, dry);
}
/* ===== bulk-update JSON form =====
   Shape: [{"key":"k","value":{...}}, ...]
   Semantics: update-only, key must exist; only fields present in `data`
   are overwritten, fields absent from `data` keep their existing value.
   Same shard-grouped parallel pattern as bulk-update-delimited; the worker
   patches each touched field in place at its known offset and applies the
   drop-old/insert-new index delta only where the indexed value changed. */





static int bulk_upd_json_run(const char *db_root, const char *object,
                              const char *input, int input_is_file,
                              const char *if_json, const char *if_by_key, int dry) {
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"bulk-update-json requires typed fields (fields.conf)\"}\n");
        return 1;
    }
    Schema sc = load_schema(db_root, object);
    return typed_bulk_update_source_ex(db_root, object, &sc, ts, NULL, input,
                                       input_is_file, if_json, if_by_key, dry);
}

int cmd_bulk_update_json_ex(const char *db_root, const char *object, const char *input,
                            const char *if_json, const char *if_by_key, int dry) {
    return bulk_upd_json_run(db_root, object, input, 1, if_json, if_by_key, dry);
}
int cmd_bulk_update_json_string_ex(const char *db_root, const char *object, char *json_str,
                                    const char *if_json, const char *if_by_key, int dry) {
    return bulk_upd_json_run(db_root, object, json_str, 0, if_json, if_by_key, dry);
}
int cmd_bulk_update_json_span_ex(const char *db_root, const char *object, const char *json,
                                 size_t len, const char *if_json, const char *if_by_key, int dry) {
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"bulk-update-json requires typed fields (fields.conf)\"}\n");
        return 1;
    }
    Schema sc = load_schema(db_root, object);
    return typed_bulk_update_command_ex(db_root, object, &sc, ts, NULL, json, len,
                                        0, 0, if_json, if_by_key, dry);
}
int cmd_bulk_update_json(const char *db_root, const char *object, const char *input) {
    return bulk_upd_json_run(db_root, object, input, 1, NULL, NULL, 0);
}

int cmd_bulk_update_json_string(const char *db_root, const char *object, char *json_str) {
    return bulk_upd_json_run(db_root, object, json_str, 0, NULL, NULL, 0);
}

static void bulk_criteria_free(BulkCriteriaCtx *c) {
    for (int i = 0; i < c->count; i++) free(c->keys[i]);
    free(c->keys); free(c->klens); free(c->vlens);
    c->keys = NULL; c->klens = NULL; c->vlens = NULL; c->count = 0; c->cap = 0;
}

/* Shared phase 1 of criteria bulk-delete and bulk-update, in two steps so
   bulk-update can validate its patch between them. Prepare: parse, validate the
   field names exactly like `find`, compile. Error order: bad criteria, Missing
   criteria, unknown field, invalid criteria value. On failure a reply has been
   printed and nothing is left allocated (return 1). */
static int bulk_criteria_prepare(const char *db_root, const char *object,
                                 const char *criteria_json, FieldSchema *fs,
                                 CriteriaNode **tree_out) {
    const char *perr = NULL;
    CriteriaNode *tree = parse_criteria_tree(criteria_json, &perr);
    *tree_out = NULL;
    if (perr) {
        OUT_ERR_ESC("{\"error\":\"bad criteria: %s\"}\n", perr);
        free_criteria_tree(tree);
        return 1;
    }
    if (!tree) {
        OUT("{\"error\":\"Missing criteria\"}\n");
        return 1;
    }
    init_field_schema(fs, db_root, object);
    {
        char verr[256];
        if (validate_criteria_tree_fields(tree, fs->ts, verr, sizeof(verr)) < 0) {
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", verr);
            free_criteria_tree(tree);
            return 1;
        }
    }
    if (compile_criteria_tree_checked(tree, fs->ts, NULL, 0)) {
        free_criteria_tree(tree);
        OUT("{\"error\":\"invalid criteria value\"}\n");
        return 1;
    }
    *tree_out = tree;
    return 0;
}

/* Run: collect the matching keys (indexed path first, full scan fallback). On
   failure a reply has been printed and BOTH ctx and tree are released (return 1);
   on success the caller frees both. */
static int bulk_criteria_run(const char *db_root, const char *object,
                             const Schema *sch, CriteriaNode *tree, FieldSchema *fs,
                             int limit, const char *what, QueryDeadline *dl,
                             size_t extra_per_match, BulkCriteriaCtx *ctx) {
    char data_dir[PATH_MAX];
    snprintf(data_dir, sizeof(data_dir), "%s/%s/data", db_root, object);
    *dl = (QueryDeadline){ now_ms_coarse(), resolve_timeout_ms(), 0 };
    *ctx = (BulkCriteriaCtx){ .tree = tree, .fs = fs, .limit = limit, .deadline = dl,
                              .lock = PTHREAD_MUTEX_INITIALIZER,
                              .extra_per_match = extra_per_match };
    int scan_failed = 0, scan_errno = 0;
    if (!bulk_delete_phase1_indexed(db_root, object, sch, fs, tree, limit, dl, ctx) &&
        scan_dispatch(db_root, object, sch, data_dir, bulk_criteria_scan_cb, ctx) != 0) {
        scan_failed = 1;
        scan_errno = errno ? errno : EIO;
    }
    pthread_mutex_destroy(&ctx->lock);
    if (scan_failed && !ctx->predicate_error) {
        /* A shard scan failed: the candidate set is incomplete, so acting on it
           (delete/update) would silently skip records. Fail before any write. */
        bulk_criteria_free(ctx); free_criteria_tree(tree);
        OUT("{\"error\":\"corrupt record or storage read failed\"}\n"); errno = scan_errno;
        return 1;
    }
    if (ctx->predicate_error) {
        int error = ctx->predicate_error;
        bulk_criteria_free(ctx); free_criteria_tree(tree);
        OUT("{\"error\":\"invalid typed record\"}\n"); errno = error;
        return 1;
    }
    if (dl->timed_out) {
        LOG_WARN(LOG_SUB_QUERY, "%s: query deadline exceeded while matching criteria", what);
        OUT("{\"error\":\"query_timeout\"}\n");
        bulk_criteria_free(ctx); free_criteria_tree(tree);
        return 1;
    }
    if (ctx->budget_exceeded) {
        LOG_WARN(LOG_SUB_QUERY, "%s: query buffer cap exceeded while matching criteria", what);
        OUT(QUERY_BUFFER_ERR);
        bulk_criteria_free(ctx); free_criteria_tree(tree);
        return 1;
    }
    return 0;
}

int cmd_bulk_delete_criteria(const char *db_root, const char *object,
                             const char *criteria_json, const char *if_json,
                             int limit, int dry_run) {
    Schema sch = load_schema(db_root, object);
    FieldSchema fs;
    CriteriaNode *tree = NULL;
    QueryDeadline dl;
    BulkCriteriaCtx ctx;
    if (bulk_criteria_prepare(db_root, object, criteria_json, &fs, &tree)) return 1;

    /* Optional `if` for per-record CAS, re-verified under wrlock in phase 2.
       Validated before the scan so a bad condition costs nothing. */
    FieldSchema cas_fs;
    init_field_schema(&cas_fs, db_root, object);
    char cas_err[256];
    cas_err[0] = 0;
    CriteriaNode *cas_tree = NULL;
    if (if_json && if_json[0]) {
        cas_tree = cas_prepare_tree(if_json, cas_fs.ts, 1, cas_err, sizeof(cas_err));
        if (!cas_tree && cas_err[0]) {
            OUT("{\"error\":\"invalid if condition\"}\n");
            free_criteria_tree(tree);
            return 1;
        }
    }
    if (bulk_criteria_run(db_root, object, &sch, tree, &fs, limit, "bulk-delete", &dl, 0, &ctx)) {
        free_criteria_tree(cas_tree);
        return 1;
    }
    int matched = ctx.count;

    if (dry_run) {
        OUT("{\"matched\":%d,\"deleted\":0,\"skipped\":0,\"dry_run\":true}\n", matched);
        free_criteria_tree(cas_tree);
        bulk_criteria_free(&ctx); free_criteria_tree(tree);
        return 0;
    }

    /* Phase 2: delete in chunks; the hooks re-verify criteria + CAS under the
       kf wrlock and drop index entries for each deleted record. */
    TypedSchema *ts = load_typed_schema(db_root, object);
    BulkDelResult res = {0};
    SlotcaskSchemaInfo info = {
        .splits = sch.splits, .slot_size = sch.slot_size,
        .streams = sch.streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(db_root, object, &info);
    char idx_fields[MAX_FIELDS][256];
    enum IndexType idx_types[MAX_FIELDS];
    int nidx = load_index_specs(db_root, object, idx_fields, idx_types,
                                MAX_FIELDS);
    if (nidx < 0) {
        /* D16: fail before any mutation rather than skip index upkeep. */
        int e = errno ? errno : EIO;
        OUT("{\"error\":\"cannot read index.conf: %s\"}\n", strerror(e));
        free_criteria_tree(cas_tree);
        bulk_criteria_free(&ctx); free_criteria_tree(tree);
        return 1;
    }
    for (int _i = 0; _i < nidx; _i++) idx_fields[_i][255] = '\0';

    if (!sdb || matched == 0) {
        LOG_INFO(LOG_SUB_QUERY, "BULK-DELETE %s matched=%d deleted=0 skipped=%d (v2)",
                 object, matched, sdb ? 0 : matched);
        OUT("{\"matched\":%d,\"deleted\":0,\"skipped\":%d}\n",
            matched, sdb ? 0 : matched);
        free_criteria_tree(cas_tree);
        bulk_criteria_free(&ctx); free_criteria_tree(tree);
        return 0;
    }

    BulkDelPlan plan = {
        .sdb = sdb, .db_root = db_root, .object = object, .sch = &sch, .ts = ts,
        .idx_fields = idx_fields, .idx_types = idx_types, .nidx = nidx,
        .tree = tree, .fs = &fs, .cas_tree = cas_tree, .cas_fs = &cas_fs,
    };
    BulkMatch *m = malloc((size_t)matched * sizeof(*m));
    int brc = m ? BULK_DEL_OK : BULK_DEL_OOM;
    if (m) {
        for (int i = 0; i < matched; i++) {
            uint8_t h[16];
            compute_hash_raw(ctx.keys[i], ctx.klens[i], h);
            m[i] = (BulkMatch){ ctx.keys[i], ctx.klens[i], ctx.vlens[i],
                                compute_record_shard(h, sch.splits) };
        }
        /* No dedupe: a repeated match is found once and then skipped. */
        qsort(m, (size_t)matched, sizeof(*m), bulk_match_cmp);
        brc = bulk_delete_chunks(&plan, m, (size_t)matched, ctx.buffer_bytes, 1,
                                 db_root, &res, &dl);
    }
    free(m);
    if (brc != BULK_DEL_OK) {
        if (brc == BULK_DEL_TIMEOUT) OUT("{\"error\":\"query_timeout\"}\n");
        else if (brc == BULK_DEL_BUDGET) OUT(QUERY_BUFFER_ERR);
        else OUT("{\"error\":\"out of memory\"}\n");
        free_criteria_tree(cas_tree);
        bulk_criteria_free(&ctx); free_criteria_tree(tree);
        return 1;
    }
    int deleted = (int)res.deleted, skipped = (int)res.skipped, errors = (int)res.errors;
    int any_durability_degraded = res.durability_degraded;

    if (deleted > 0) {
        update_count(db_root, object, -deleted);
        update_deleted_count(db_root, object, deleted);
    }
    LOG_INFO(LOG_SUB_QUERY, "BULK-DELETE %s matched=%d deleted=%d skipped=%d (v2)",
             object, matched, deleted, skipped);
    if (any_durability_degraded)
        OUT("{\"error\":\"durability outcome pending; do not retry blindly\"}\n");
    else if(errors)
        OUT("{\"error\":\"typed condition evaluation failed\",\"matched\":%d,\"deleted\":%d,\"skipped\":%d,\"errors\":%d}\n",
            matched,deleted,skipped,errors);
    else
        OUT("{\"matched\":%d,\"deleted\":%d,\"skipped\":%d}\n",
            matched, deleted, skipped);

    free_criteria_tree(cas_tree);
    bulk_criteria_free(&ctx); free_criteria_tree(tree);
    return any_durability_degraded || errors ? 1 : 0;
}

/* ===== criteria-driven bulk-update =====
   Phase 1 matches keys exactly like criteria bulk-delete. Phase 2 patches them in
   chunks sized to the query memory budget (typed_bulk_update_matched): every row is
   re-checked against the criteria and `if` under the kf-shard lock, so a record that
   changed since matching is skipped. Replies aggregate over chunks. */

int cmd_bulk_update(const char *db_root, const char *object,
                    const char *criteria_json, const char *value_json,
                    const char *if_json, int limit, int dry_run) {
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        OUT("{\"error\":\"Object [%s] not found. Use create-object first.\"}\n", object);
        return 1;
    }
    Schema sch = load_schema(db_root, object);
    FieldSchema fs;
    CriteriaNode *tree = NULL;
    if (bulk_criteria_prepare(db_root, object, criteria_json, &fs, &tree)) return 1;
    {
        char perr[256];
        if (typed_update_patch_check(ts, value_json, perr, sizeof(perr))) {
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", perr);
            free_criteria_tree(tree);
            return 1;
        }
    }
    FieldSchema cas_fs;
    init_field_schema(&cas_fs, db_root, object);
    CriteriaNode *cas = NULL;
    if (if_json && if_json[0]) {
        char cas_err[256]; cas_err[0] = 0;
        cas = cas_prepare_tree(if_json, ts, 1, cas_err, sizeof(cas_err));
        if (!cas && cas_err[0]) {
            OUT("{\"error\":\"invalid if condition\"}\n");
            free_criteria_tree(tree);
            return 1;
        }
    }
    QueryDeadline dl;
    BulkCriteriaCtx ctx;
    if (bulk_criteria_run(db_root, object, &sch, tree, &fs, limit, "bulk-update", &dl, sizeof(BulkUpdMatch) - sizeof(BulkMatch) + 16, &ctx)) {
        free_criteria_tree(cas);
        return 1;
    }
    size_t n = (size_t)ctx.count;

    /* One sort by (shard, key) over the whole matched set: chunks then touch a
       contiguous run of shards, and any duplicate is dropped before chunking. */
    BulkUpdMatch *m = n ? malloc(n * sizeof(*m)) : NULL;
    BulkUpdAgg agg;
    memset(&agg, 0, sizeof(agg));
    agg.dry = dry_run;
    int rc = 0;
    if (n && !m) {
        OUT("{\"error\":\"out of memory\"}\n");
        bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
        return 1;
    }
    for (size_t i = 0; i < n; i++) {
        compute_hash_raw(ctx.keys[i], ctx.klens[i], m[i].hash);
#ifdef TEST_BUILD
        atomic_fetch_add(&g_shard_test_bulk_key_hashes, 1);
#endif
        m[i].m = (BulkMatch){ ctx.keys[i], ctx.klens[i], ctx.vlens[i],
                              compute_record_shard(m[i].hash, sch.splits) };
    }
    if (n > 1) {
        qsort(m, n, sizeof(*m), bulk_match_cmp);
        size_t w = 1;
        for (size_t i = 1; i < n; i++) {
            if (!bulk_match_cmp(&m[i - 1], &m[i])) continue;   /* duplicate: keep the first */
            m[w++] = m[i];
        }
        n = w;
    }
    char **keys = n ? malloc(n * sizeof(char *)) : NULL;
    size_t *klens = n ? malloc(n * sizeof(size_t)) : NULL;
    size_t *mvlens = n ? malloc(n * sizeof(size_t)) : NULL;
    int *mshards = n ? malloc(n * sizeof(int)) : NULL;
    uint8_t *mhashes = n ? malloc(n * 16) : NULL;
    if (n && (!keys || !klens || !mvlens || !mshards || !mhashes)) {
        free(mhashes);
        free(keys); free(klens); free(mvlens); free(mshards); free(m);
        OUT("{\"error\":\"out of memory\"}\n");
        bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
        return 1;
    }
    for (size_t i = 0; i < n; i++) {
        mvlens[i] = m[i].m.vlen;
        mshards[i] = m[i].m.shard;
        memcpy(mhashes + 16 * i, m[i].hash, 16);
    }
    char idx_fields[MAX_FIELDS][256];
    enum IndexType idx_types[MAX_FIELDS];
    int nidx = load_index_specs(db_root, object, idx_fields, idx_types, MAX_FIELDS);
    if (nidx < 0) {
        /* D16: fail before any mutation rather than skip index upkeep. */
        int e = errno ? errno : EIO;
        OUT("{\"error\":\"cannot read index.conf: %s\"}\n", strerror(e));
        free(mhashes); free(keys); free(klens); free(mvlens); free(mshards); free(m);
        bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
        return 1;
    }
    uint64_t touched_mask = 0;
    if (nidx > 0 && n > 0) {
        for (size_t i = 0; i < n; i++) {
            touched_mask = typed_bulk_index_touched_mask_add(
                &sch, touched_mask, mhashes + 16 * i);
            if (touched_mask == UINT64_MAX) break;
        }
        if (!touched_mask) touched_mask = UINT64_MAX;
    }
    TypedBulkIndexProbe *probe = (nidx > 0 && n > 0 && !dry_run)
        ? typed_bulk_index_probe_create(db_root, object, &sch, idx_fields,
                                        idx_types, nidx, touched_mask)
        : NULL;
    if (nidx > 0 && n > 0 && !dry_run && !probe) {
        OUT("{\"error\":\"out of memory\"}\n");
        free(mhashes); free(keys); free(klens); free(mvlens); free(mshards); free(m);
        bulk_upd_agg_free(&agg);
        bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
        return 1;
    }
    size_t patch_len = strlen(value_json);
    size_t qlimit = g_query_buffer_max_bytes;
    /* Validate every chunk boundary before the first write (dry run skips the
       refusal check). Bound selection is recomputed as chunks execute below;
       no boundary array is kept. */
    if (!dry_run && n) {
        size_t vpos = 0;
        while (vpos < n) {
            size_t vend = 0, vneed = 0;
            char verr[256] = {0};
            if (typed_bulk_update_matched_chunk_boundary(&sch, ts, idx_fields, idx_types,
                    nidx, NULL, NULL, mvlens + vpos, mshards + vpos, n - vpos,
                    value_json, patch_len, qlimit, ctx.buffer_bytes,
                    &vend, &vneed, verr, sizeof(verr), probe, n, 0)) {
                OUT("{\"error\":\"%s\"}\n", verr[0] ? verr : "out of memory");
                typed_bulk_index_probe_free(probe);
                free(mhashes); free(keys); free(klens); free(mvlens); free(mshards); free(m);
                bulk_upd_agg_free(&agg);
                bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
                return 1;
            }
            if (!vend) break;
            vpos += vend;
        }
    }
    size_t pos = 0, start_of_last = 0;
    while (pos < n) {
        size_t end = 0, need = 0;
        char berr[256] = {0};
        int br = typed_bulk_update_matched_chunk_boundary(&sch, ts, idx_fields, idx_types,
                nidx, NULL, NULL, mvlens + pos, mshards + pos, n - pos,
                value_json, patch_len, qlimit, ctx.buffer_bytes,
                &end, &need, berr, sizeof(berr), probe, n, dry_run);
        if (br) {
            if (dry_run) end = 1;
            else {
                OUT("{\"error\":\"%s\"}\n", berr[0] ? berr : "out of memory");
                typed_bulk_index_probe_free(probe);
                free(mhashes); free(keys); free(klens); free(mvlens); free(mshards); free(m);
                bulk_upd_agg_free(&agg);
                bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
                return 1;
            }
        }
        if (!end) end = 1;
        size_t start = pos;
        start_of_last = start;
        for (size_t i = pos; i < pos + end; i++) { keys[i] = m[i].m.key; klens[i] = m[i].m.klen; }
        rc = typed_bulk_update_matched(db_root, object, &sch, ts, NULL, keys + pos, klens + pos,
                                       end, value_json, tree, &fs, cas, &cas_fs,
                                       mvlens + pos, dry_run, &agg, probe, n,
                                       br || dry_run ? 0 : qlimit - ctx.buffer_bytes,
                                       mhashes + 16 * pos,
                                       start ? NULL : &dl);
#ifdef TEST_BUILD
        {
            size_t peak = ctx.buffer_bytes +
                          atomic_load(&g_shard_test_bulk_used_at_check) +
                          atomic_load(&g_shard_test_bulk_need);
            if (peak > atomic_load(&g_shard_test_bulk_upd_peak))
                atomic_store(&g_shard_test_bulk_upd_peak, peak);
        }
#endif
        pos += end;
        if (agg.pending || agg.global_error || rc) {
            agg.global_error |= !agg.pending;
            /* A chunk that failed before reaching the engine ran no row: its keys
               are unattempted, so they must show up in not_attempted_keys. */
            if (agg.fatal && !agg.pending) pos = start;
            break;
        }
    }
    int exit_rc;
    /* Only the first chunk is gated: nothing was written. */
    if (!pos && agg.fatal && !strcmp(agg.fatal, "query_timeout")) {
        OUT("{\"error\":\"query_timeout\"}\n");
        exit_rc = 1;
        goto update_done;
    }
    /* Unreached keys are reported on every outcome, pending included: they were
       never sent to the engine, so they are safe to resend. A pending chunk's own
       rows are unknown (counted in pending_rows) and must not be resent blindly. */
    for (size_t i = pos; i < n; i++)
        bulk_upd_agg_not_attempted(&agg, &sch, m[i].m.key, m[i].m.klen);
    if (agg.pending) agg.pending_rows = pos - start_of_last;
    else agg.matched = n;
    exit_rc = bulk_upd_agg_print(&agg);
    LOG_INFO(LOG_SUB_QUERY, "BULK-UPDATE %s matched=%zu updated=%zu skipped=%zu errors=%zu",
             object, agg.matched, agg.updated, agg.skipped, agg.errors);
update_done:
    typed_bulk_index_probe_free(probe);
    bulk_upd_agg_free(&agg);
    free(mhashes); free(keys); free(klens); free(mvlens); free(mshards); free(m);
    bulk_criteria_free(&ctx); free_criteria_tree(tree); free_criteria_tree(cas);
    return exit_rc;
}

/* ========== VACUUM ========== */

/* ========== rebuild_object ==========
   Full rewrite of an object's data files. Used by vacuum --compact,
   vacuum --splits, and add-field (task #6). Creates data.new/ with
   live records re-slotted according to the new schema/splits, then
   atomically swaps it in for data/.

   Same-splits, same-layout rebuild preserves hash16 → (shard, slot)
   mapping, so existing index files survive the swap intact.

   Caller must hold objlock_wrlock on the object. */

/* Update the splits field for one object's line in $g_db_root/schema.conf.
   Format: dir:object:splits:max_key. Serialised by locking
   schema.conf itself via flock since this file is shared by all objects. */
/* Update the splits and/or streams field on the schema.conf line for
   <dir>/<object>. Pass new_splits<=0 to keep existing splits;
   new_streams<=0 to keep existing streams. */
