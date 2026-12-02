# Engine chunk audit: window commit, KFM2 replay, growth gates, index ingest, memory cap

Branch `fix/engine-audit` (from `main` 4133233). Read-only audit by three
independent reviewers, then spot-verified by the planner. Nothing is fixed yet.

Verification key: **V** = planner re-read the cited code and the defect is
there; **T** = traced by one reviewer only (not yet re-read, not yet
reproduced). No finding is reproduced by a failing test yet; that is the
first step of the fix plan.

## Findings

| ID | Sev | Tag | Area | Verified |
|---|---|---|---|---|
| AUD-ENG-1 | **blocker** | silent-damage | fresh-insert activation (flag=1) never fsynced before the marker is cleared | V |
| AUD-ENG-2 | major | silent-damage | finalize retry re-runs index hooks whose staged state the first try consumed; retry "succeeds" with index ops missing | T |
| AUD-ENG-3 | major | silent-damage | an earlier chain member's published-but-unfinalized window leaves flag==0 holes in front of later members' committed records (acknowledged writes invisible) | T (two reviewers) |
| AUD-ENG-4 | major | silent-damage | KFM2 replay order ignores chain planning order (every member's first window has batch_id 0); replay can fail closed and refuse startup | T |
| AUD-ENG-5 | major | silent-damage | deferred path stores T (old flag=2) before the K/I barrier; another request's fsync of the shared stream file can make T durable without K/I, breaking the Gap-B/Gap-C shortcuts | T (ordering), PLAUSIBLE (needs power loss) |
| AUD-ENG-6 | major | silent-damage | failed `res_map` calloc silently disables cross-window and cross-member slot reservations; double-booked slot overwrites another key | V |
| AUD-ENG-7 | major | silent-damage | `IdxTouch.field` is `char[128]`; index names are legal up to 255, so bulk windows fsync a truncated path (and create a stray empty dir) and never sync long composite indexes | V |
| AUD-ENG-16 | major | silent-damage | `idx_touch_cmp` compares field and idx_shard but not index type: a field with btree + trigram (or bitmap) indexes collapses to one touch in the legacy dedupe, the chain merge and any new dedupe, so the other file is never fsynced before the marker clear. Pre-existing on `main`. Found by plan review round 2 | V |
| AUD-ENG-8 | minor | clarity | macOS: `sem_init` unsupported, query concurrency cap silently disabled | V (CI log) |
| AUD-ENG-9 | minor | clarity | `bulk_criteria_append` `int new_cap` doubling can overflow at huge `QUERY_BUFFER_MB` | T |
| AUD-ENG-10 | minor | clarity | aggregate hash-table head arrays not charged to the budget (10-25 % overrun) | T |
| AUD-ENG-11 | minor | latent | legacy multi-record window: resplit guard ignores earlier update records, stale `old_kf_slot`; reachable only from tests | T |
| AUD-ENG-12 | minor | latent | `slotcask_pregrow_worker` resplits without the marker gate; no production caller | T |
| AUD-ENG-13 | minor | latent | slot numbers are 32-bit; growth uncapped, a bitmap-less shard can pass 2^32 slots (about 96 GiB keyfile) | T |
| AUD-ENG-14 | minor | docs | AGENTS.md says inline resplit at 80 % (code: 75 %) and 3-hex-digit kf names (code: `%03d` decimal) | T |
| AUD-ENG-15 | minor | latent | legacy `bulk_commit_one_kf_window` never calls delete-kind `commit_done`/`release_window`; legacy window>1 skips durable abandoned-reservation tombstoning; test-only callers | T |

## Detail

### AUD-ENG-1 (blocker)
`bulk_seg_apply_flags` (slotcask.c) stores flag=1 into the segment mmap but
never calls `durability_mark_dirty`. The request commit barrier
(`bulk_commit_chain_flush_commit`, step 3, pass 0) calls
`bulk_seg_apply_and_sync(..., store=0)`; `bulk_seg_sync_one_group` skips a
file whose `dirty` is 0. The earlier P-wave sync already cleared `dirty`, so
the activation pass syncs nothing. The marker is then cleared and the client
told success. A power loss leaves the kf entry pointing at a segment record
with flag 0: the acknowledged insert is gone. Updates usually escape (the
OLD tombstone marks the file dirty). Reviewer's strace of a 3-window insert
request showed no segment `msync`/`fdatasync` after the markers were linked.
Existing SIGKILL crash tests keep the page cache and cannot see this.
Suggested fix (unverified): mark dirty in `bulk_seg_apply_flags`.

### AUD-ENG-2
Retry sites: `slotcask_bulk_finalize_shard` (retry of A to K to T) and
`bulk_replay_window_forward_locked` (single-record path). First try consumes
staged index state (`bitmap_prepare_window_apply` ends with
`n_entries = n_ops = 0`; `storage.c` `v2_insert_apply_commit` frees
`upd_args`/`bm_prep` before returning -1). Retry returns 0, window counts as
converged, marker cleared, bitmap/btree entries missing. Existing
`test-deferred-finalize-retry-booked-once[-indexed]` injects after apply
succeeds, so it does not exercise this.

### AUD-ENG-3
`bulk_commit_chain_run` seeds member B's reservation map from member A's, so
B plans past A's reserved slots. If A publishes and both finalize attempts
fail before K, A's slots stay flag 0 while B converges and is cleared with
rc=0. `kf_probe_next` stops at A's hole, so `get`/`exists`/CAS for B's keys
miss until the next writer's marker gate replays A (or a restart). The same
mechanism spans windows of one request, but there the request gets -2.
`chain_holes` covers only unpublished windows.

### AUD-ENG-4
`marker_ref_cmp` sorts by `batch_id` then nonce; every member's first window
has `batch_id = begin = 0`, so order across members is effectively random.
`kf_marker_replay_upsert_entry_locked`: lookup misses and slot flag==1 gives
`step3_rc = -1` without checking whether the slot already holds this record.
With B's kf slot on disk and A's not (torn writeback, or ENG-3 then crash),
B's marker sorting first fails closed and startup is refused.

### AUD-ENG-5
`bulk_finalize_one_kf_window` stores T in memory before the barrier syncs I
and K. Another request's `bulk_seg_sync_one_group` on the shared stream file
can make T durable first. After a crash: Gap C (update) sees OLD tombstoned
but kf not pointing to NEW and returns -1 (startup refused); Gap B (delete)
likewise; if T and K are durable but index pages are not, Gap B/C return 0
and skip the index diff (stale index entries). The legacy path ran T after
I and K were synced, which is why the shortcuts were safe there.

### AUD-ENG-6
`slotcask_bulk_stage_shard`: `rs->res_map = calloc(...); if (!res_map)
rs->res_cap = 0;` and carries on. `req_res_insert` is then a silent no-op
and `req_shard_seed_chain_reservations` returns early for a NULL source. The
`reserved[]` scan in `kf_plan_window_insert_slot` covers only the current
window. Window 2 (or a chain joiner) can plan the same still-flag-0 slot as
window 1. At finalize `kf_commit_planned_slot` overwrites without checking
emptiness: window 1's key becomes unreachable, header `total` double-booked,
the bitmap bit carries both records. Needs more than `bulk_commit_window`
(4096) records for a shard, or a chain, plus an allocation failure.

### AUD-ENG-7
`idx_touch_record` does `snprintf(field[128], "%s", field)`. Index names may
be up to 255 bytes (`ilen >= 256` refused in `query_schema.c`; field names
up to 127). Both flush seams rebuild the path from the truncated name
(`bulk_apply_and_sync_indexes_locked`, `bulk_commit_chain_flush_commit`).
`btree_sync_path` then creates `indexes/<first 127 bytes>/NNN.idx`, fsyncs
that empty file and reports success, while the real shard's pages stay dirty
in mmap. If the truncated name equals another real index, `idx_touch_cmp`
dedupes the two and the composite is never synced. Single-record writes use
full names and are unaffected; bitmap/trigram single-field names stay under
128.

### AUD-ENG-8..15
See table. ENG-8: `config.c` `slot_init` prints a stderr line (lost after
daemonizing) and sets the cap to 0; documented RAM bound
`MAX_CONCURRENT_QUERIES x QUERY_BUFFER_MB` becomes
`THREADS x QUERY_BUFFER_MB` on macOS. An `_Atomic int` try-acquire counter
works everywhere.

## Checked, nothing wrong found
V2 marker parse (exact size, count 1..16384, per-slot checksum, pre-V2
rejected); `BULK_COMMIT_WINDOW` clamp [16, 16384]; marker publish (temp,
fsync, no-replace link); hook exactly-once (abort / commit_done /
release_window) on the deferred path; unpublished-reservation resolution;
pool reclaim only after durable clear; K idempotence; resplit phases A to E
and their error paths; lock order gate, keyfile, bitmaps (canonical path
order), no inversion found; stage pre-grow and `BULK_STAGE_UNGROWN`;
touch-set overflow/OOM handling; duplicate keys in a window; changed indexed
field on update; memory-cap accounting at all ten collection sites; slot
release on every path via cleanup attribute.

## Open items for the fix plan
- Reproducing ENG-1 and ENG-5 needs a power-loss simulation (drop unsynced
  mmap pages), not SIGKILL. `src/test/audit/` has a fault-injection
  interposer; check whether it can model "unsynced pages lost".
- ENG-2, 3, 4, 6 need fault seams (fail `apply_window` once, fail `calloc`
  for the map, fail finalize before K). Existing seams cover only some.
- Decide ENG-3/ENG-4 policy: stop finalizing later members once an earlier
  one is unresolved (simple, loses throughput) versus order replay by chain
  order and accept a slot that already holds its own record (more code).
- Decide ENG-8: atomic counter (recommended) versus fail startup.
