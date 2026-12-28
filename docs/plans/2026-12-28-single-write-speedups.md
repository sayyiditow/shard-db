# Faster single writes: sequence blocks and overlapped syncs

Status: draft. Owner decisions taken 2026-12-28; review converged, awaiting approval.

## Brief

### Problem and root cause

1. Every server-generated sequence value costs a durable counter write (temp
   file, fdatasync, rename, directory fsync) in `seq_apply`. A sequence insert
   takes 17.4 ms against 8.4 ms without one.
2. A single write waits for its segment, index and keyfile syncs one after
   another, although all of them happen after the marker is durable and before
   the old record is tombstoned.

### Logical flow

Part 1: `seq_apply` reserves a block of 100 on disk and hands values out from
memory. The disk value is always at or above every value issued. Unused values
are written back on clean shutdown and before a backup.

Part 2, single writes only. The order of writes stays marker → set record live →
indexes → keyfile → tombstone old → clear marker. Only the three waits change:

1. marker (commit point) — unchanged
2. set the new record live, start its segment sync on the IO pool
3. apply indexes, collecting what needs syncing instead of syncing in place
4. apply the keyfile, start its sync on the IO pool
5. sync the indexes on the caller, wait for both jobs
6. tombstone old, clear marker — unchanged

### Decisions

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Blocks of 100, handed back on clean shutdown and backup; a crash skips at most 99 | 1000; 32 (PostgreSQL's pre-log count) | Owner's choice. About 0.09 ms per insert | DECIDED |
| All allocations use the block, including `sequence next` and `default=seq` | Cache only `auto_key` | Owner's choice: one allocator, values stay in order | DECIDED |
| Keep today's write order and overlap only the waits | Update the keyfile before indexes | Owner's choice: no change in what is visible during or after a failed write | DECIDED |
| A changed counter file drops the block, detected by `stat` | Invalidation calls at each site | One check covers every writer | DEFAULT |
| `current` reports the last value handed out while running | Report the file | No visible change | DEFAULT |
| A failed index sync is not retried in-process | Let replay retry it | A repeated fdatasync can succeed after losing data; same as today | DEFAULT |
| Bitmap files still sync one after another | Parallel | Same as today; no measured gain | DEFAULT |
| Bulk windows are unchanged | Apply part 2 to bulk | Measured no gain | DEFAULT |

### Blast radius

- `seq_apply` callers: `seq_next_val` (server `auto_key`, `generate_default`),
  `seq_next_val_batch` (bulk insert, add-field backfill), `cmd_sequence`.
  Also `seq_current`, `seq_state_set`, `truncate_reset_sequences`, `cmd_backup`,
  server and embedded shutdown.
- Behaviour change: while running, the counter file holds the reserved value. A
  crash leaves a gap of up to 99 per sequence. A `byte` sequence is a poor fit
  (document it). Downgrade is safe. No format change.
- Part 2: no wire, on-disk or ordering change. If an index **sync** fails, the
  whole write is visible but reported pending (today: a partly visible mix).
  Acknowledgement still needs all syncs.
- Existing replay holes fixed on the way: replay can clear a marker without
  syncing the keyfile (two branches), the new record's live flag, or the old
  record's tombstone.

### Expected gain (scratch A/B, not power-safe tests)

Sequence insert about 51% faster. Single writes with indexes 4–16% faster;
without indexes 0–10%.

### Out of scope

Bulk commit windows, marker format, group commit, payload+marker parallel sync,
deferred sync, WAL.

### Review log

Round 1 (Opus, fresh): 1 blocker (replay skipped a keyfile sync), 2 silent-damage
majors (sequence gaps on narrow fields; visibility after a failed index apply),
4 clarity majors, minors. Owner then dropped the keyfile reorder and chose blocks
of 100 with hand-back; the plan was rewritten for both.

Round 2 (Opus, fresh): no blockers; 1 silent-damage major (replay trusted an
unsynced live flag), 2 clarity majors (bitmap touch recording; sequence entry
lifetime), 5 minors. All fixed below.

Round 3 (Opus, fresh): converged. No blockers or silent-damage majors; 1 clarity
major (a wrong test expectation) and 4 minors, fixed in place. Nothing open.

## Plan

Execution: branch `perf/single-write-speedups` off `main`; leave uncommitted.
Build `SKIP_TESTS=1 ./build.sh`; tests `./build/bin/shard-db-test run-all --jobs 8`;
then ASan+UBSan (`--jobs 6`) and TSan (`--jobs 3`), three runs each (threads and
shared state). If the code does not match what is described here, write
`PLAN_NOTES.md` and halt. For a decision not covered here, stop and ask.

### Task 1: sequence block allocation (`src/db/config.c`)

Test first, in `src/test/cases/test_sequence_durability.c`:

- 100 `sequence next` calls perform one durable counter write (a `TEST_BUILD`
  counter in `seq_state_write`). Fails today with 100.
- values are consecutive across single and batch calls while running, including a
  batch larger than what is left and larger than 100;
- after a clean restart the next value is exactly the last issued + 1; after a
  kill it is above every issued value and at most 100 further;
- backup then restore continues at last issued + 1;
- `current` equals the last issued value while running;
- `set`, `reset` (also backwards), `truncate`, drop + recreate, and restore each
  take effect on the very next allocation;
- clean shutdown after dropping an object does not recreate any of its files;
- 8 threads allocating 1000 values each get no duplicates;
- a counter near `LLONG_MAX - 1` issues every remaining value, then reports
  exhausted;
- a failed durable write issues nothing;
- `next`, `current` and `set` racing `truncate` and drop/recreate run clean under
  ASan and TSan.

Behaviour:

- One process-wide table keyed by the full counter path. Each entry has a mutex,
  `next`, `hi` (the value on disk) and the counter file's `stat` identity (dev,
  ino, size, mtime and ctime in ns, through a macro: macOS names them
  differently). Capped at 1024 entries; past the cap, allocate as today. At the cap, do not scan
  every entry for a missing file on each uncached allocation: bound the eviction
  scan. If the post-write `stat` fails, still issue the values and leave the
  block invalid.
- Lock order everywhere: entry mutex, then the existing flock. A changed or
  missing file drops the block. No entry is created for an unknown name by
  `current`. `seq_state_set` drops the block.
- Entry lifetime: a table mutex guards lookup. Order: table mutex → pin the
  entry → release the table → entry mutex → flock → unpin on exit. "Drop" only
  clears a `valid` flag under the entry mutex. An entry is freed or reused only
  at zero pins (eviction of a missing file, under the table mutex) or at
  shutdown.
- Take the `stat` identity **after** `seq_state_write`'s rename (rename changes
  ctime).
- Serve from the block if `n` fits. Otherwise, if the block is still valid, keep
  values contiguous: start at `next` and write `hi = next - 1 + n + 99`. If not
  valid, start at file value + 1. Compare against the room left before adding, so
  nothing overflows; clamp `hi` to `LLONG_MAX - 1`.
- Advance the entry only after `seq_state_write` succeeded; a failed write drops
  the block.
- `seq_current` returns `next - 1` when the entry is valid, else the file value.
  It can now wait behind a durable write; update docs that call it lock-free.
- Hand-back, `seq_release(object_prefix or all)`: per entry, skip it if nothing
  is unused (`next - 1 == hi`), so shutdown stays well inside the stop timeout.
  Otherwise check the file identity **before** opening the lock file, open it
  without `O_CREAT` or `mkdirp` (never recreate anything after a drop or
  truncate), take the flock, recheck identity, durably write `next - 1`, drop the
  block. A failure is logged and only leaves a gap. Call for all entries in server shutdown and
  embedded close, after request and background threads are joined and before
  `parallel_pool_shutdown`; call for one object in `cmd_backup` under its
  exclusive object lock, before copying.
- The table is freed by hand-back of all entries; embedded open/close must not
  leak (ASan).
- The only existing expectation that changes: "state file holds 1" in
  `test_sequence_durability.c` becomes 100. The `test_truncate_txn.c` crash tests
  stay unchanged (their clean stop hands the block back first).

Docs: `docs/query-protocol/schema-mutations.md` (sequence section and backup),
changelog.

### Task 2: an IO-pool job the caller can take back (`src/db/parallel.c`, `types.h`)

`parallel_io_start(fn, arg)` returns a handle; `parallel_io_finish(handle)`
waits. Whoever claims the job first runs it: a pool worker, or the caller inside
`finish` if none has. A waiter therefore never depends on a free worker (bulk
delete workers take writer gates on the IO pool, so depending on one would
deadlock). Runs inline, returning NULL, when the pool is down, the caller is a
pool worker or in an inline-dispatch scope, the queue is full, or allocation
fails. The job carries `g_db`.

The handle is heap-allocated with two references (queue and caller) and an atomic
claim. A worker popping an already claimed job only drops its reference and never
touches `arg`, which may be gone. The queued entry has no `PoolTask.group`, so
`io_pool_worker` must not call `run_task_finish` for it. Pool-running is checked
under `g_io_q_lock`. `finish(NULL)` does nothing.

Test first: with every IO worker blocked, `finish` returns; each job runs exactly
once over many iterations; inline cases run on the calling thread.

### Task 3: overlap the single-write syncs (`slotcask.c`, `storage.c`)

Applies only in `bulk_commit_one_kf_window` when `txn->req == NULL`,
`window_cap == 1` and `plan.nactive == 1`. All other windows keep today's code.

**3a. Collect index syncs in single writes (`storage.c`).** When a touch set is
installed, record instead of syncing; otherwise sync as today.

- Sites: the three `index_sync_record_fields` calls in `v2_insert_apply_commit`,
  and one each in `apply_index_diff` and `v2_delete_apply_commit`. Replace all
  five with one helper. The helper takes `kf_shard`: btree and trigram record
  `(field, idx_shard_for_hash(hash), type)`; bitmap records
  `(field, kf_shard, IT_BITMAP)`. `index_sync_record_fields` skips `IT_BITMAP`,
  so bitmaps must be recorded explicitly. Pass the record's `hash16` with every
  btree and trigram touch: the sync step builds the path from `hash16`, not
  `idx_shard`, so a NULL hash would sync shard 0. `tls_idx_touch` is static in
  `slotcask.c`: add an accessor `idx_touch_active()` for `storage.c` and
  `index.c`. A wrong bitmap shard is silent:
  `bitmap_sync_shard_path` returns success for a missing file.
- Fresh-insert bitmaps go through `bitmap_prepare_set_apply`, which is not one of
  the five sites: when a touch set is installed it records each entry, on the
  caller, as well as skipping its sync. Update and delete bitmap work runs in
  `update_idx_fn` on workers: record after the fan-out, on the caller.
- Bitmaps: `sync_after = 1` is set in `v2_insert_pre_commit`,
  `v2_insert_prepare_commit`, `apply_index_diff` and `v2_delete_apply_commit`,
  and executed in `bitmap_update` / `bitmap_prepare_set_apply`. These are set
  before the touch set exists, so override at apply time.
- `tls_idx_touch` is thread-local and hooks fan out through `parallel_for`:
  record on the caller after the fan-out returns. A touch recorded in a worker is
  silently lost and the file is never synced.
- Recovery calls `apply_index_diff` with no touch set and keeps syncing itself.
- `record_touches` in `bulk_apply_and_sync_indexes_locked` becomes true for the
  single path; split that function into an apply step (hooks) and a sync step
  (dedupe, bitmaps serially, `index_sync_path_set`).

**3b. Coordinator order** after the marker is durable:

1. `bulk_seg_apply_flags` on the caller; start `bulk_seg_apply_and_sync` with
   `store = 0` as a job (none for delete).
2. Index apply step.
3. Keyfile apply on the caller (memory half of `bulk_apply_and_sync_kf_locked`).
4. Start the keyfile sync as a job. `kfcache_sync_slots_locked` first consumes a
   thread-local parked pwrite error (`kf_pwrite_take_err`): split it so that
   happens **on the caller** and the job only syncs ranges. A helper thread would
   report a failed store as durable.
5. Index sync step on the caller.
6. Join both jobs.
7. Tombstone and marker clear only if 1–6 all succeeded.

Failure flow: a failed flag store, index apply or keyfile apply joins any started
job and goes to `replay` without running later steps, leaving the same state as
today. Sync failures are collected at the join.

An index apply **or sync** failure is sticky (`plan->i_rc`): **this window's**
in-process replay must not call fdatasync on those files again, because a repeat
can succeed after the data was dropped. Later paths (the next write's
`kf_shard_marker_gate`, the self-healer) may sync again as they do today. Segment and keyfile failures keep today's replay retry.
`bulk_replay_window_forward_locked` stays synchronous.

**3c. Replay fix.** Replay must never clear a marker on the strength of bytes it
did not sync.

- `kf_marker_replay_upsert_entry_locked` step 0: call
  `seg_write_flag_durable(..., 1)` when the peeked flag is 0 **or 1**, before any
  index, keyfile or tombstone step. Flag 1 may exist only in page cache.
- Its insert `found` branch, and `kf_marker_replay_delete_entry_locked` "Gap B":
  `kfcache_sync_slots_locked` the slot and header before returning success.
- The "already tombstoned" success exits (update "Gap C", and delete with the
  segment already dead): `seg_write_flag_durable(..., 2)` again before success.
- Tests use `slotcask_test_kf_sync_bytes` and a segment-sync counter on replay
  with flags already set; a SIGKILL test cannot catch any of these.

Invariants:

- Both jobs are joined on every path before `goto replay`, `goto out` or return;
  their arguments live on the caller's stack.
- The kf shard write lock is held until after the join.
- Nothing is tombstoned or cleared before all syncs succeeded.
- `errno` from a failed job is restored on the caller.
- Pause points and `SHARD_TEST_NOTE_SYNC` keep their names and run on the caller.

Tests first:

- A single insert, update and delete with btree, bitmap, trigram and composite
  indexes syncs every file it touched (compare the set of synced paths with
  today's).
- Segment and keyfile syncs are in flight while indexes sync (`TEST_BUILD`
  probe). Fails today.
- A one-shot kf pwrite failure is surfaced (`slotcask_test_kf_pwrite_surfaced`)
  and converges through replay. A sticky one (new test seam) is not acknowledged
  and the marker remains.
- Sticky segment or keyfile sync failure, and a one-shot index sync failure: not
  acknowledged, marker remains; after restart, record and indexes agree. Hold
  the self-healer and do no further write to the shard while asserting that the
  marker remains.
- `test_single_op_index_sync.c` bitmap sync counts for insert, update and delete
  stay unchanged.
- While an index sync failure is pending, `get`, `count` and an indexed find all
  show the new state.
- Existing `test_win_crash_matrix` passes unchanged; extend it to bitmap and
  trigram.
- Single writes still complete while the IO pool is saturated by bulk work.

Docs: `docs/concepts/concurrency.md` and the storage model page if they describe
the syncs as sequential.

### Verification

Re-time with `~/junk-system/scratch-shard-db-ab/timing.py` (optional; the user
runs benches).
