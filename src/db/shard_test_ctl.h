/* src/db/shard_test_ctl.h
 *
 * TEST_BUILD-only window-coordinator instrumentation for the per-Kf-window
 * durability regression suite (docs/plans/2026-08-21-main-durability-and-
 * window.md, Task 1). Production builds never include this header; the
 * definitions live in slotcask.c under the same guard and are inert unless
 * a test arms them. The coordinator barriers call shard_test_note_sync()
 * once per durable-sync barrier and shard_test_phase_pause() at each phase
 * boundary; both are compiled out entirely in non-TEST_BUILD builds via
 * the guard at the call sites.
 */
#ifndef SHARD_DB_SHARD_TEST_CTL_H
#define SHARD_DB_SHARD_TEST_CTL_H

#ifdef TEST_BUILD

#include <stdatomic.h>
#include <time.h>

typedef enum {
    SHARD_TEST_PHASE_P = 0,   /* payload staging barrier */
    SHARD_TEST_PHASE_M,       /* marker publication barrier */
    SHARD_TEST_PHASE_A,       /* activation barrier */
    SHARD_TEST_PHASE_I,       /* secondary-index barrier */
    SHARD_TEST_PHASE_K,       /* kf slot/header barrier */
    SHARD_TEST_PHASE_T,       /* old-payload tombstone barrier */
    SHARD_TEST_PHASE_C,       /* marker clear barrier */
    SHARD_TEST_PHASE_SHARD_PUBLISHED, /* per shard: this shard's windows'
                                       markers published + kf dir fsync
                                       done, before this shard's finalize
                                       (B1 pipeline; supersedes the
                                       request-wide REQ_PUBLISHED seam) */
    SHARD_TEST_PHASE_PRE_MERGE,       /* B3b: parks a shard-pipeline gate
                                       holder immediately before it takes
                                       matching waiters from the merge
                                       queue (red-run position: pipeline
                                       entry; final position: the take
                                       seam). */
    SHARD_TEST_PHASE_GATE_WAIT,       /* B3b: fires in writer_gate_lock on
                                       try-lock contention, after the
                                       caller's queue push and before the
                                       blocking lock — a hit proves the
                                       caller is queued. */
    SHARD_TEST_PHASE_ABANDONED,       /* the durable abandoned-reservation
                                       tombstone sync that runs BEFORE a
                                       publishing window's marker; a fault
                                       here must leave the window
                                       unpublished. */
    SHARD_TEST_PHASE_BEFORE_BARRIER,  /* ENG-5: parks the chain between
                                       per-member finalize and the merged
                                       request durability barrier, where
                                       the OLD-record tombstone (T) must
                                       not be stored yet. */
    SHARD_TEST_PHASE_COUNT
} ShardTestPhase;

extern long g_shard_test_sync_counts[SHARD_TEST_PHASE_COUNT];
/* _Atomic: the control-channel thread re-arms these while request threads
 * are inside shard_test_note_sync — plain globals are a data race TSan
 * correctly flags (test controls, not engine state). Plain lvalue
 * reads/writes of an _Atomic long/int are seq_cst atomic operations, so
 * existing call sites stay valid unchanged. */
extern _Atomic long g_shard_test_fail_phase;       /* -1 = disabled */
extern _Atomic long g_shard_test_fail_occurrence;  /* 1-based */
extern int  g_shard_test_fail_postlink;    /* M: fail after link() (pending) */
extern _Atomic int  g_shard_test_fail_sticky; /* fail every hit >= occurrence,
                                             * not just the one exact match --
                                             * simulates a persistent fault
                                             * (e.g. disk full) that also
                                             * defeats the coordinator's own
                                             * inline forward-replay retry. */
/* _Atomic: tests re-arm these while worker threads are inside
 * shard_test_phase_pause — plain ints are a data race TSan correctly
 * flags (test controls, not engine state). Plain lvalue reads/writes of
 * an _Atomic int are seq_cst atomic operations, so all existing call
 * sites stay valid unchanged. */
/* Bitmap candidate KeySet race barrier (query.c, TEST_BUILD daemon only):
 * stage>0 arms a one-shot barrier for that builder stage on any thread;
 * 0 releases the gate and disarms. Pair with the existing find-flush gate
 * (bm_defer_gate_park) for synchronized milestones. */
extern _Atomic int g_shard_test_bmks_stage;
extern _Atomic int g_shard_test_bmks_gate;

extern _Atomic int g_shard_test_pause_phase;      /* -1 = disabled */
extern _Atomic int g_shard_test_pause_occurrence; /* 1-based */
extern _Atomic int g_shard_test_pause_hits;
extern _Atomic int g_shard_test_pause_release;
/* Task B1 regression hook (docs/plans/2026-08-28-eliminate-tsan-supp.md):
   parks slotcask_bulk_lookup_in_kfshard between its probe and verify
   phases so a test can run kf-slot churn in the gap. */
extern _Atomic int g_shard_test_bulk_lookup_gap;
extern _Atomic int g_shard_test_bulk_lookup_gap_hit;
extern _Atomic int g_shard_test_bulk_lookup_gap_release;
/* Multi-key get / exists regression instrumentation (docs/plans/2026-12-29-
   get-multi-matching.md): entry-matching steps in the get-multi callback,
   comparator calls in the exists ordering sort, the admission charge
   `core` of read_keys_json, and a park between a get-multi shard's key
   probe and its record copy. */
extern _Atomic size_t g_shard_test_get_multi_match_steps;
extern _Atomic size_t g_shard_test_lookup_sort_cmps;
extern _Atomic size_t g_shard_test_read_core_charge;
extern _Atomic int g_shard_test_get_multi_gap;
extern _Atomic int g_shard_test_get_multi_gap_hit;
extern _Atomic int g_shard_test_get_multi_gap_release;
/* B1 G1 instrumentation: running max, per thread, of simultaneously
 * held writer gates. writer_gate_lock/unlock (slotcask.c) maintain a
 * TLS count under TEST_BUILD and fold it into this atomic; a thread
 * respecting G1 never drives it above 1. */
extern _Atomic long g_shard_test_gate_held_max;
/* B3b: count of bulk commit-chain coordinator invocations. A solo
   request is 1; a merged pair is 1. */
extern _Atomic long g_shard_test_bulk_chains;
extern _Atomic long g_shard_test_staged_in_wave;
/* Bulk windows store keyfile slots/segment flags through the mapping at >= this many records (0 = 64). */
extern _Atomic size_t g_shard_test_mapstore_min;
extern _Atomic long   g_shard_test_mapstore_windows;
/* Segment pre-extension seams (slotcask.c, TEST_BUILD; one-shot, process-global).
   n-th claim since the counter was last reset: pause (when 1 = before the
   zero-write, 2 = after it) until g_seg_ext_release, fail with
   g_seg_ext_fail_errno, or _exit after the zero-write. */
extern _Atomic long g_seg_ext_claims;
extern _Atomic long g_seg_ext_pause_nth;
extern _Atomic int  g_seg_ext_pause_when;
extern _Atomic long g_seg_ext_parked;
extern _Atomic int  g_seg_ext_release;
extern _Atomic long g_seg_ext_fail_nth;
extern _Atomic int  g_seg_ext_fail_errno;
extern _Atomic long g_seg_ext_crash_after;
/* F9 drift detector (slotcask.c, TEST_BUILD): how often the reservation count
   was cross-checked against a full scan, how many of those saw a non-empty
   map, and how many disagreed (count != scan, or the gate's `clear` != scan
   emptiness). Production builds do not have these. */
extern _Atomic long g_shard_test_res_checks;
extern _Atomic long g_shard_test_res_checks_nonempty;
extern _Atomic long g_shard_test_res_mismatch;
/* Count-worker pass-1 gap hook (docs/plans/2026-08-27-shard-count-worker-
   nested-kf-read.md Task 1): parks shard_count_worker after pass-1's
   inline KF probe — while the probe reader is still held — so the
   cross-process test control channel can queue a mutation writer on the
   same shard before the batch fetch re-acquires the same kfcache entry.
   Armed by test_control.c on INSTALL kind 1; the daemon-side park itself
   waits on the control-channel condvar (see test_control.c), so unlike
   the B1 gap there is no release atomic here. */
extern _Atomic int g_shard_test_count_gap;
extern _Atomic int g_shard_test_count_gap_hit;
/* The blocking park body lives behind a runtime hook (mirrors
   slotcask_test_set_after_old_hook): query.c calls slotcask_test_count_gap_park(),
   which is defined in slotcask.c and therefore resolves in every TEST_BUILD
   link (runner and test-server alike); only the test-server links
   test_control.c, which installs the hook that talks to the runner. */
typedef void (*shard_db_test_count_gap_fn)(void *ctx);
void shard_db_test_set_count_gap_hook(shard_db_test_count_gap_fn fn, void *ctx);

/* query.c: fail the next index leaf-scan allocation. */
extern _Atomic int g_shard_test_fail_od_alloc;
/* One-shot: an open of that kind of file fails with EMFILE, after letting
   g_shard_test_fail_open_skip of them succeed. */
enum { SHARD_FAIL_KF = 1, SHARD_FAIL_SEG = 2 };
extern _Atomic int g_shard_test_fail_open;
extern _Atomic int g_shard_test_fail_open_skip;

/* query_find.c: runs after each chunk of a scan-driven join is fetched, with
   no handle held. */
void shard_db_test_set_join_chunk_hook(void (*fn)(void *), void *ctx);

/* slotcask.c, slotcask_walk_live_paced: the hook runs while the walk holds no
   handle; the flag makes the next walk go without its address list. */
void shard_db_test_set_walk_pause_hook(void (*fn)(void *), void *ctx);
extern _Atomic int g_shard_test_fail_walk_list;

/* slotcask.c: runs once between the next lookup's resolve and fetch steps. */
void shard_db_test_set_resolve_gap_hook(void (*fn)(void *), void *ctx);

/* slotcask.c: reused slots whose unused rest was returned to the pool. */
extern _Atomic int g_shard_test_leftover_splits;
/* site 1 = after pass-1 with the probe reader held (INSTALL kind 1);
   site 2 = after the probe reader is released, before the pass-2 batch
   fetch (INSTALL kind 4). g_shard_test_count_gap holds the armed site. */
void slotcask_test_count_gap_park(int site);
/* Guard-check park hook (conditional-writes F2, control-channel kind 3 /
   REACHED phase 4): parks a guarded write AFTER its guard check passed —
   the caller holds shared objlock and every writer gate there — so a
   second guarded writer can be queued behind the reservation before the
   first commits. Setter + park body live in query.c (TEST_BUILD). */
typedef void (*shard_db_test_guard_fn)(void *ctx);
void shard_db_test_set_guard_hook(shard_db_test_guard_fn fn, void *ctx);
/* Find-flush gate hook (docs/plans/2026-08-27-bitmap-inline-flush-
   hazard.md Task 1): parks a streaming-find worker immediately before
   its blocking batch fetch. On the legacy collector that point sits
   inside batch_buf_flush_copy with the walk's kf+bitmap handles still
   held; on the deferred collector it sits in bm_defer_drain_if_armed
   with no handles held. Armed by test_control.c on INSTALL kind 2; the
   park waits on the control-channel condvar (see test_control.c). */
extern _Atomic int g_shard_test_find_flush_gate;
extern _Atomic int g_shard_test_find_flush_gate_hit;
/* W1: per-shard kf slot tier seams (defined in slotcask.c under
 * TEST_BUILD). _Atomic: control-thread writes, request-thread reads. */
extern _Atomic size_t g_shard_test_kf_initial_slots;
extern _Atomic size_t g_shard_test_kf_max_slots;
/* kf allocation seams (kf_alloc_file; defined in slotcask.c under
 * TEST_BUILD). g_shard_test_kf_alloc_fail: errno to inject into the next
 * kf_alloc_file call, ONE-SHOT (0 = disarmed); an injected
 * EOPNOTSUPP/ENOSYS/EINVAL exercises the sparse-ftruncate fallback instead
 * of a failure. g_shard_test_kf_fallocate: 0 (default) = test builds
 * behave like an unsupported filesystem and keep keyfiles sparse
 * (ftruncate); 1 = the real fallocate runs (only tests that assert
 * allocation enable it, at splits 4/8 — fallocate on tmpfs commits RAM). */
extern _Atomic int g_shard_test_kf_alloc_fail;
extern _Atomic int g_shard_test_kf_alloc_fail_sticky;   /* until set to 0 */
extern _Atomic int g_shard_test_kf_fallocate;
/* Bitmap-remap fault points (g_shard_test_bmfix_fault_mode values; 0 = disarmed). */
enum {
    SHARD_TEST_BMFIX_PREPARE = 1,      /* fail bitmap prepare/stage */
    SHARD_TEST_BMFIX_COMMIT_SYNC = 2,  /* unconfirmed commit msync */
    SHARD_TEST_BMFIX_RENAME = 3,       /* fail the keyfile rename */
    SHARD_TEST_BMFIX_KF_MSYNC = 4,     /* fail the rebuilt keyfile's msync (resplit) */
    SHARD_TEST_BMFIX_KF_DIRSYNC = 5,   /* fail the post-rename directory fsync */
    SHARD_TEST_BMFIX_COMPACT_KFSYNC = 6 /* fail the keyfile sync before a compaction donor is dropped */
};
extern _Atomic int g_shard_test_bmfix_fault_mode;
extern _Atomic int g_shard_test_bmfix_fault_count;
/* Growth back-off interval in ms after a bitmap-remap prepare/rename
   failure (kfcache_resplit_locked's bmfix_retry window). 0 = the
   production 5000 ms; set via the control channel's SET_GLOBALS
   selector 7 so fault tests never sleep against a hard-coded
   constant. */
extern _Atomic long g_shard_test_bmfix_backoff_ms;
/* Bitmap lock-order trace (F7b): 1 = cached writer acquire/release
   events log BMLOCK-ORDER lines (bitmap.c). Inert when 0. */
extern _Atomic int g_shard_test_bmlock_log;
/* Fault injection: force the update-error JSON escape to fail so tests
 * can exercise the static-fallback emission (defined in storage.c under
 * TEST_BUILD, set via the control channel's SET_GLOBALS phase 1). */
extern _Atomic int g_shard_test_json_escape_fail;
/* One-shot: the next single delete return_record render fails (storage.c;
 * SET_GLOBALS phase 15). */
extern _Atomic int g_shard_test_delete_render_fail;
typedef void (*shard_db_test_gate_fn)(void *ctx);
void shard_db_test_set_find_flush_gate_hook(shard_db_test_gate_fn fn, void *ctx);

/* Bulk write budget accounting (typed_bulk_insert.c bulk_take /
 * typed_bulk_command; slotcask.c slotcask_bulk_stage_shard).
 * hwm: max b.memory.used observed after a successful bulk_take CAS.
 * resident: b.memory.used at the insert success return (immediately
 *   before bulk_collect_groups / bulk_insert_response; the !b.count,
 *   dry-run and update returns are not measured).
 * released_json: bytes released by the post-prebuild value-copy frees.
 * res_map_allocs: res_map allocations in slotcask_bulk_stage_shard
 *   (0 for delete-only requests, >0 for upserts).
 * All are reset by shard_test_ctl_reset(). */
extern _Atomic size_t g_shard_test_bulk_mem_hwm;
extern _Atomic size_t g_shard_test_bulk_mem_resident;
extern _Atomic size_t g_shard_test_bulk_mem_released_json;
/* Budget used by a JSON bulk parse: from before the record scan to just after the row table charge. */
extern _Atomic size_t g_shard_test_bulk_scan_charge;
/* The same difference once the parse has released its scan table. */
extern _Atomic size_t g_shard_test_bulk_parsed_charge;
extern _Atomic size_t g_shard_test_bulk_res_map_allocs;
extern _Atomic size_t g_shard_test_bulk_records_copy_bytes;
#ifdef TEST_BUILD
size_t shard_test_bulk_row_size(void);
size_t shard_test_bulk_cell_size(void);
size_t shard_test_slotcask_bulk_state_size(void);
size_t shard_test_req_slot_res_size(void);
#endif
/* Bulk reserve-upfront instrumentation (typed_bulk_insert.c / query_bulk.c /
 * slotcask.c; all reset by shard_test_ctl_reset()).  samples counts sampling
 * passes; need/est_* are the final estimate and its engine/index parts;
 * hwm_* are the live commit-time high-water marks (engine includes old_buf
 * plus slotcask allocations, index covers typed_bulk_index_memory_take). */
extern _Atomic size_t g_shard_test_bulk_samples;
extern _Atomic size_t g_shard_test_bulk_need;
extern _Atomic size_t g_shard_test_bulk_est_index;
extern _Atomic size_t g_shard_test_bulk_est_engine;
extern _Atomic size_t g_shard_test_bulk_hwm_index;
extern _Atomic size_t g_shard_test_bulk_hwm_engine;
extern _Atomic size_t g_shard_test_bt_merge_hwm;
extern _Atomic size_t g_shard_test_bt_merge_probe_opens;
extern _Atomic size_t g_shard_test_bt_merge_peak_calls;
extern _Atomic size_t g_shard_test_bulk_used_at_check;
/* Bulk preparation: key hashes computed on the bulk paths; one-shot first
 * build failure with ENOMEM for input ordinals < 64; publish failure of kf
 * shard (value - 1), 0 = off. */
extern _Atomic size_t g_shard_test_bulk_key_hashes;
extern _Atomic unsigned long long g_shard_test_bulk_build_enomem_mask;
extern _Atomic int g_shard_test_bulk_publish_fail_shard;
/* Non-zero: prepare on the pool with chunks of this many bytes, whatever the input size. */
extern size_t g_typed_bulk_chunk_bytes;
extern _Atomic size_t g_shard_test_bulk_par_parses;
extern _Atomic int g_typed_bulk_preparing;
/* Requests counted in g_typed_bulk_preparing; non-zero expire = chunk tasks see a passed deadline. */
extern _Atomic size_t g_shard_test_bulk_turns;
extern _Atomic int g_shard_test_bulk_worker_expire;
/* Bulk write gates see an expired deadline (only for requests with a timeout). */
extern _Atomic int g_shard_test_bulk_gate_expire;
extern _Atomic int g_shard_test_bulk_hold;
/* Budgeted bulk delete / criteria update (query_bulk.c): chunks executed,
 * the largest per-chunk need, the bytes held beside the chunks, value-size
 * lookups, the largest held+used+estimate of any criteria-update chunk, and a
 * one-shot failure of the next bulk request setup. */
extern _Atomic size_t g_shard_test_bulk_del_chunks;
extern _Atomic size_t g_shard_test_bulk_del_need;
extern _Atomic size_t g_shard_test_bulk_del_held;
extern _Atomic size_t g_shard_test_bulk_del_lookups;
extern _Atomic size_t g_shard_test_bulk_upd_peak;
extern _Atomic int g_shard_test_fail_request_begin;
void shard_test_bulk_engine_add(size_t n);
void shard_test_bulk_engine_sub(size_t n);
void shard_test_bulk_index_add(size_t n);
void shard_test_bulk_index_sub(size_t n);
void shard_test_bulk_live_reset(void);
void shard_db_test_set_bulk_check_gate_hook(shard_db_test_gate_fn fn, void *ctx);
void shard_db_test_bulk_check_gate(void);

/* Restore fault seams (query_maint.c); one-shot per bit. */
enum {
    SHARD_TEST_RF_COMMIT_DIRSYNC   = 1,   /* commit: dir syncs after the renames */
    SHARD_TEST_RF_UNSWAP_DIRSYNC   = 2,   /* commit: fsync_dir(stage) after unlink(SWAP) */
    SHARD_TEST_RF_SWAP_RECREATE    = 4,   /* re-creating SWAP after 2 failed */
    SHARD_TEST_RF_ROLLBACK_RENAME  = 8,   /* rollback: rename(old/<name>, live) */
    SHARD_TEST_RF_ROLLBACK_DIRSYNC = 16,  /* rollback: closing dir syncs */
    SHARD_TEST_RF_SWAP_RENAME      = 32,  /* forward swap: rename(new/<name>, live) at index */
    SHARD_TEST_RF_STAGE_COPY       = 64,  /* staging copy fails before any copy */
    SHARD_TEST_RF_SCHEMA_INSTALL   = 128  /* schema.conf line install fails */
};
enum { SHARD_TEST_RESTORE_PARK_SWAPPED = 1, SHARD_TEST_RESTORE_PARK_COMMITTED = 2 };
extern _Atomic int g_restore_test_fault_mask;
extern _Atomic int g_restore_test_swap_rename_at;   /* 0-based swap-name index */
void shard_db_test_set_restore_park_hook(int site, shard_db_test_gate_fn fn, void *ctx);

static inline void shard_test_ctl_reset(void) {
    for (int i = 0; i < SHARD_TEST_PHASE_COUNT; i++)
        g_shard_test_sync_counts[i] = 0;
    g_shard_test_fail_phase = -1;
    g_shard_test_fail_occurrence = 0;
    g_shard_test_fail_postlink = 0;
    g_shard_test_fail_sticky = 0;
    g_shard_test_pause_phase = -1;
    g_shard_test_pause_occurrence = 1;
    atomic_store(&g_shard_test_pause_hits, 0);
    atomic_store(&g_shard_test_pause_release, 0);
    atomic_store(&g_shard_test_bulk_lookup_gap, 0);
    atomic_store(&g_shard_test_bulk_lookup_gap_hit, 0);
    atomic_store(&g_shard_test_bulk_lookup_gap_release, 0);
    atomic_store(&g_shard_test_get_multi_match_steps, 0);
    atomic_store(&g_shard_test_lookup_sort_cmps, 0);
    atomic_store(&g_shard_test_read_core_charge, 0);
    atomic_store(&g_shard_test_get_multi_gap, 0);
    atomic_store(&g_shard_test_get_multi_gap_hit, 0);
    atomic_store(&g_shard_test_get_multi_gap_release, 0);
    atomic_store(&g_shard_test_count_gap, 0);
    atomic_store(&g_shard_test_count_gap_hit, 0);
    atomic_store(&g_shard_test_kf_initial_slots, 0);
    atomic_store(&g_shard_test_kf_alloc_fail, 0);
    atomic_store(&g_shard_test_kf_alloc_fail_sticky, 0);
    atomic_store(&g_shard_test_kf_fallocate, 0);
    atomic_store(&g_shard_test_mapstore_min, 0);
    atomic_store(&g_seg_ext_claims, 0);
    atomic_store(&g_seg_ext_pause_nth, 0);
    atomic_store(&g_seg_ext_pause_when, 1);
    atomic_store(&g_seg_ext_parked, 0);
    atomic_store(&g_seg_ext_release, 0);
    atomic_store(&g_seg_ext_fail_nth, 0);
    atomic_store(&g_seg_ext_fail_errno, 0);
    atomic_store(&g_seg_ext_crash_after, 0);
    atomic_store(&g_shard_test_kf_max_slots, 0);
    atomic_store(&g_shard_test_bmfix_fault_mode, 0);
    atomic_store(&g_shard_test_bmfix_fault_count, 0);
    atomic_store(&g_shard_test_bmfix_backoff_ms, 0);
    atomic_store(&g_shard_test_bmlock_log, 0);
    atomic_store(&g_shard_test_json_escape_fail, 0);
    atomic_store(&g_shard_test_delete_render_fail, 0);
    atomic_store(&g_restore_test_fault_mask, 0);
    atomic_store(&g_restore_test_swap_rename_at, 0);
    atomic_store(&g_shard_test_gate_held_max, 0);
    atomic_store(&g_shard_test_bulk_chains, 0);
    atomic_store(&g_shard_test_res_checks, 0);
    atomic_store(&g_shard_test_res_checks_nonempty, 0);
    atomic_store(&g_shard_test_res_mismatch, 0);
    atomic_store(&g_shard_test_bulk_mem_hwm, 0);
    atomic_store(&g_shard_test_bulk_mem_resident, 0);
    atomic_store(&g_shard_test_bulk_mem_released_json, 0);
    atomic_store(&g_shard_test_bulk_scan_charge, 0);
    atomic_store(&g_shard_test_bulk_parsed_charge, 0);
    atomic_store(&g_shard_test_bulk_res_map_allocs, 0);
    atomic_store(&g_shard_test_bulk_records_copy_bytes, 0);
    atomic_store(&g_shard_test_bulk_samples, 0);
    atomic_store(&g_shard_test_bulk_need, 0);
    atomic_store(&g_shard_test_bulk_est_index, 0);
    atomic_store(&g_shard_test_bulk_est_engine, 0);
    atomic_store(&g_shard_test_bulk_hwm_index, 0);
    atomic_store(&g_shard_test_bulk_hwm_engine, 0);
    atomic_store(&g_shard_test_bt_merge_hwm, 0);
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    atomic_store(&g_shard_test_bt_merge_peak_calls, 0);
    atomic_store(&g_shard_test_bulk_used_at_check, 0);
    atomic_store(&g_shard_test_bulk_key_hashes, 0);
    atomic_store(&g_shard_test_bulk_build_enomem_mask, 0);
    atomic_store(&g_shard_test_bulk_publish_fail_shard, 0);
    g_typed_bulk_chunk_bytes = 0;
    atomic_store(&g_shard_test_bulk_par_parses, 0);
    atomic_store(&g_shard_test_bulk_turns, 0);
    atomic_store(&g_shard_test_bulk_worker_expire, 0);
    atomic_store(&g_shard_test_bulk_gate_expire, 0);
    atomic_store(&g_shard_test_bulk_hold, 0);
    atomic_store(&g_shard_test_bulk_del_chunks, 0);
    atomic_store(&g_shard_test_bulk_del_need, 0);
    atomic_store(&g_shard_test_bulk_del_held, 0);
    atomic_store(&g_shard_test_bulk_del_lookups, 0);
    atomic_store(&g_shard_test_bulk_upd_peak, 0);
    atomic_store(&g_shard_test_fail_request_begin, 0);
    shard_test_bulk_live_reset();
}

/* Barrier call: count the sync in `phase`; return 1 when this attempt is
 * the armed failure (the barrier must then fail and return -1). */
static inline int shard_test_note_sync(int phase) {
    if (phase < 0 || phase >= SHARD_TEST_PHASE_COUNT) return 0;
    /* concurrent Kf windows on different shards note-sync in parallel */
    long n = __atomic_add_fetch(&g_shard_test_sync_counts[phase], 1,
                                __ATOMIC_RELAXED);
    long armed_phase = atomic_load(&g_shard_test_fail_phase);
    long armed_occ = atomic_load(&g_shard_test_fail_occurrence);
    if (armed_phase == (long)phase && armed_occ > 0) {
        if (n == armed_occ)
            return 1;
        if (atomic_load(&g_shard_test_fail_sticky) &&
            n > armed_occ)
            return 1;
    }
    return 0;
}

/* Phase-boundary call: block the coordinator thread when armed, until the
 * test releases (or a 30 s safety cap expires). */
static inline void shard_test_phase_pause(int phase) {
    if (phase < 0 || phase >= SHARD_TEST_PHASE_COUNT) return;
    if (g_shard_test_pause_phase != phase) return;
    int hit = atomic_fetch_add(&g_shard_test_pause_hits, 1) + 1;
    if (hit != g_shard_test_pause_occurrence) return;
    for (int i = 0; i < 30000; i++) {
        if (atomic_load(&g_shard_test_pause_release)) return;
        struct timespec ts = { 0, 1000000L };
        nanosleep(&ts, NULL);
    }
}

#endif /* TEST_BUILD */
#endif /* SHARD_DB_SHARD_TEST_CTL_H */
