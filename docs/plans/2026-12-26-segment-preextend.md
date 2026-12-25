# Segment pre-extension (zero-written space ahead of the append head) and mapping stores for bulk windows

Date: 2026-12-26 (written 2026-12-25 late). Branch: continues `perf/bulk-insert-prepare-cost`
(uncommitted Task B, serial-phase trims and parallel JSON decode are already in the tree).
Linux only: on other kernels the code keeps today's `pwrite` path (`#ifdef __linux__`).

## Brief

**Problem.** After the front half was trimmed, a 1M-row bulk insert spends about 1.2 of 2.2 s in
execute, and system CPU is 30 s against 6 s at `1dd1888`. Two costs: (1) the first store into a
never-written page of a sparse segment file forces a block allocation the next `fdatasync` waits on
(journal commit); (2) since #439 the 1-byte segment flag and the keyfile slot/counter stores are
`pwrite` calls (about 2 syscalls per record), chosen because mapping stores into clean pages stall the
following sync.

**Measured** (1M rows, M rows/s, single JSON / single CSV / parallel JSON / parallel CSV; "mapping"
replaces the commit-path `pwrite` with stores through the mapping):

| Variant | Single JSON | Single CSV | Parallel JSON | Parallel CSV | Sys CPU |
|---|---|---|---|---|---|
| `pwrite`, sparse segments (today) | 0.41-0.44 | 0.54-0.56 | 0.58-0.60 | 0.52-0.62 | about 30 s |
| mapping stores, sparse segments | 0.50-0.53 | 0.69-0.74 | 0.15-0.36 | 0.29-0.39 | about 8 s |
| mapping stores, first 192 MiB of each segment zero-written at creation | 0.47-0.50 | 0.65-0.68 | 0.36-0.51 | 0.34-0.65 | about 8 s |

Zero-written keyfiles made no difference. Threads blocked in `fdatasync` were about 5x more common
with sparse-segment mapping stores. The 192 MiB experiment is not shippable (a segment file is 128 MiB,
`SLOTCASK_SEG_MAX_BYTES`, one per stream per rotation).

**Root cause.** Lazy block allocation in a sparse segment file; with mapping stores it happens at
write-protect-fault time inside the journal and the sync waits for the commit; `pwrite` pays per-record
syscalls and shared-inode lock contention (`osq_lock`, `rwsem`) instead.

**Design (no new mutex; one condition variable on the existing `rotation_lock`).** Per stream, plain
fields protected by `rotation_lock`: `ready_end` (bytes of `active_file_id` already zero-written, or
holding data at startup), `claim_end` (`>= ready_end`; at most one claim in flight per stream when they
differ), the claim sequence fields `ext_seq`, `ext_done_seq`, `ext_fail_seq` and `ext_errno`, plus one `pthread_cond_t ext_cv` that waits on
`rotation_lock`. **Invariant I1: `append_reserve_single_varlen` never returns a range ending above
`ready_end` of the file it names.** Every range handed out was therefore zero-written, or held data,
before it was handed out. A zero-write only covers `[ready_end, claim_end)`, which no reservation has
received, so a store and a zero-write can never overlap; this also holds for a request whose file has
since rotated (a retired file hands out no more space, and a late zero-write of it touches only unowned
bytes). Callers are unchanged apart from the errno (Task 3); no store-time check exists, which also covers
both callers (`bulk_phase3_stage_pending`, `bulk_stage_fallback_batch`) by construction.

`append_reserve_single_varlen`, under `rotation_lock`. State adds `ext_seq` (claim sequence number, incremented
when a claim is made), `ext_done_seq` (last finished claim) and `ext_fail_seq`/`ext_errno` (the last failed
claim and its errno); there is no single shared "last result":
1. Rotate as today. On rotation set `ready_end = claim_end = 0`, mark any in-flight claim as discarded
   (`ext_done_seq = ext_seq`) and `pthread_cond_broadcast(&ext_cv)` so waiters re-evaluate on
   the new file.
2. If `reserve_off + rec_size <= ready_end`: hand out the range. If no claim is in flight,
   `reserve_off + chunk/2 >= ready_end` (`reserve_off` taken after this hand-out's increment; `chunk` is the ramped value of decision 8; written so it cannot underflow) and `ready_end < seg_max`, also
   claim `[ready_end, min(ready_end + chunk, seg_max))` (a prefetch).
3. Otherwise: if a claim is in flight, remember its `ext_seq` as `dep` and `pthread_cond_wait(&ext_cv)` until
   `ext_done_seq >= dep`; then go back to step 1 (re-evaluate from scratch; a spurious or unrelated wakeup
   re-checks the loop condition). The call fails with `ext_errno` only if claim `dep` itself failed
   (`ext_fail_seq == dep`) AND the range still cannot be served after re-evaluation (a prefetch that failed
   while the range was already covered never fails a waiter). If no claim is in flight, claim
   `[ready_end, min(roundup(ready_end + rec_size, chunk), seg_max))` (from `ready_end`, because
   `reserve_off <= ready_end` always holds, so service at publish is guaranteed unless the file rotated),
   set `dep` to the new `ext_seq`.
4. Unlock. If this call made a claim, zero-write it outside the lock WITHOUT the segment cache: the
   zero-writer must not call `segcache_acquire` at all (cache hits take a blocking read lock on a
   writer-preferring rwlock, so a queued evictor plus the P-wave thread's own held handle or a waiter's
   handle deadlock). It uses a private descriptor: `open(path, O_RDWR)`; if the file does not exist yet,
   it always goes through one shared helper with `create=1` semantics, factored out of `seg_open_file`
   without the mmap (mkdir, `O_CREAT`, directory fsync whenever `st_size == 0`, `ftruncate` when shorter than
   `slotcask_seg_max_bytes()`), never a bare `open` branch: a bare open after a failed directory fsync would skip the
   I3 directory fsync, and openers with `create=0` refuse a file shorter than seg_max. `pwrite` zeros in 1 MiB pieces with `EINTR`/short-write
   handling, then (per Task 1's sync policy) one `fdatasync`, capture `errno` BEFORE `close` (map an `errno` of 0 to `EIO`; retry `EINTR` on `pwrite` and `fdatasync`), close. The target
   is clamped to `slotcask_seg_max_bytes()`.
5. Lock again. **If the file id no longer matches (the claim was discarded by a rotation) touch no `ext_*`
   field at all. A step-3 claimant restarts the call on the new file (bounded: one restart per rotation, so no livelock); a step-2 prefetch claimant already holds a valid range on the old file, so it just returns that range.** Otherwise: success sets `ready_end = claim_end`;
   failure sets `claim_end = ready_end`, `ext_fail_seq = seq` and `ext_errno`. Set
   `ext_done_seq = max(ext_done_seq, seq)` (monotonic, so a late publish can never move it backwards), and
   broadcast. The wait predicate in step 3 also exits when `active_file_id` changed or the range is now
   servable. **Only a step-3 claimant is served inside this publish critical section**: it re-runs step 2's
   hand-out (not the prefetch claim) before unlocking, so no other reserver can consume the new chunk first
   and it makes at most one attempt per call. A step-2 prefetch claimant publishes and returns the range it
   already got; no second prefetch is taken in the publish section. A failed claim fails only reservations that depended on it (step 3); a failed prefetch is dropped
   and the next reserver near the boundary claims again.

Nothing does IO while holding `rotation_lock`; the zero-writer uses no segment cache handle and no
blocking slot lock; the condition variable uses default attributes and waits are unbounded by the request
timeout while the zero-writer is in `fdatasync` (accepted); each reservation makes at most one attempt (no livelock). At startup
(inside `recover_one_stream` under `rotation_lock`, next to the `reserve_off` assignment; empty streams
already get 0; startup KFM2 replay runs later and never writes above the recovered head) `ready_end = claim_end = reserve_off` (no page rounding); data lies below that, bytes above are unreferenced and the first
zero-write starts exactly there. Free-pool reuse (`pool_split_leftover`) writes only into slots that
already held records, below `ready_end` or in retired files. `compact_one_stream` writes recipient
files with `seg_record_emit` outside the reservation function: the executor must confirm (and a test must
pin) that a recipient is never the active file or only receives writes below the head (it takes only grave or tombstone slots from the recipient scan, and vacuum/compaction hold the exclusive object lock, so a late discarded zero-write into a retired file's tail touches bytes nobody owns). The zero-write and its sync run on the claiming request thread, which may hold the shard's kf
write lock and writer gate (`bulk_stage_fallback_batch` runs under both): the half-chunk prefetch makes that
rare, and Task 1 measures it under parallel load. The extension sync policy (`fdatasync` per claim or none)
is set by Task 1. Cost: one or two
integer compares per reservation under the lock it already takes; one thread per chunk pays the
zero-write outside the lock; reservers stall only when appends outrun the half-chunk prefetch, or once
per new file (first chunk, together with the file creation and directory fsync paid today).

**Why this is safe (I2).** The extension's `fdatasync` also flushes other requests' dirty pages in the
same file early. Every segment store already tolerates becoming durable at any moment (ENG-5, B2
coalescing); the commit marker is the commit point and a record is visible only once its flag is 1.

**Failure semantics.** Extension failure refuses the reservation before any store. A new field
`int stage_errno` on `SlotcaskBulkRec` carries the errno (the existing path only sets `status = -1`);
the typed layer maps `ENOSPC` to a row error "storage full" (new `W_STORAGE` group text) and other
errnos to `commit failed`. Bulk windows using mapping stores cannot report a failed store; ENOSPC on a
sparse kf page would raise SIGBUS (decision 4). On filesystems that allocate on overwrite (btrfs,
reflinked XFS, ZFS) a store into an already-written page can still allocate; the plan does not claim
more than "no SIGBUS from never-written segment pages on ext4/XFS-like filesystems".

**Decisions made**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| 1 | Chunk size from Task 1 numbers (4, 16, 32 MiB) | Whole file | Bounds disk ahead of the head per active file (128 MiB x streams too much) | NEEDS YOU after numbers |
| 2 | Extension done by the reserving request thread, `pwrite` zeros + one `fdatasync` per chunk | Background thread; `fallocate` | `fallocate` unwritten extents measured no gain (kf audit); a thread adds lifecycle and shutdown work | NEEDS YOU |
| 3 | Mapping stores only in windows with at least 64 records (`BULK_MAPSTORE_MIN`); smaller windows, single writes, recovery, replay and recount keep `pwrite` | By entry point | Single writes and bulk both run the same window coordinator, so the window size is the only available selector; single writes were measured faster with `pwrite` | DEFAULT |
| 4 | Keyfile slot/counter stores in qualifying windows also use the mapping, and the keyfiles stay sparse (default). Alternative: first `fallocate` the kf pages a qualifying window will touch so ENOSPC is a clean error instead of SIGBUS | Segments only; add the kf `fallocate` | The measured +25-30% included both. With sparse kf pages an ENOSPC during a mapping store raises SIGBUS (marker replay recovers the data) where today `kf_pwrite_at` fails the window cleanly: a robustness regression. **Human decided 2026-12-25: keyfiles stay sparse, no kf `fallocate` (pre-zeroing kf showed no win); the SIGBUS-on-ENOSPC risk is accepted.** | DECIDED (user) |
| 5 | Extension failure is a row error (decision above), never a request abort | Abort request | Matches today's reservation failure | DEFAULT |
| 6 | No on-disk format change; zeros beyond the head equal a sparse hole | Header marker | Recovery treats zero headers as empty. `seg_resync_graves_wide`/`seg_resync_wide_fd` treat the zero-written chunk as data, so startup and compaction scans read up to one chunk per active stream per object (a performance cost, bounded by decision 8's ramp; re-run `test-od-scan-healthy-tail`) | DEFAULT |
| 8 | Extension is ramped and gated: chunk = `min(chunk, max(256 KiB, reserve_off))`, and only a stream whose active file has received a reservation extends (no work for idle streams); test objects are sized so `--jobs 8` on tmpfs stays within memory | Fixed chunk for every write | Streams default to `slotcask_streams_for_nproc()`; an unramped chunk would allocate chunk x streams (512 MiB at 32 MiB, 16 streams) for every object that sees one write, hurting many-small-object installs and tmpfs test scratch | DEFAULT |
| 7 | `size`, `rebuild_space_check` and backup account `st_blocks`, so they grow by up to one chunk per active file: documented as a visible change | Hide it | Real allocation | DEFAULT |

**Blast radius.** `src/db/slotcask.c` / `slotcask.h` (`SlotcaskStream`, `SlotcaskBulkRec.stage_errno`,
`append_reserve_single_varlen`, the segment-handle open path, `slotcask_open`, `recover_one_stream`,
`bulk_seg_apply_flags` (bulk callers only: the A step and the T store), `kf_commit_planned_slot_ex`,
`kf_repoint`, `kf_tombstone_entry_locked`, `kf_write_tombstone_at_slot`, `kf_hdr_flush_deltas`,
`bulk_tombstone_abandoned_locked`), `src/db/typed_bulk_insert.c` (row error text), `query_maint.c`
(backup sparse copy, `size`, `rebuild_space_check`), tests that inject `pwrite` failures
(`slotcask_test_kf_pwrite_fail_nth`, `test_kf_counter_recount`, `test_kf_pwrite_window`,
`test_bulk_insert_dry_run`, `test_bulk_cas_packed` which assert `size` stays unchanged and must never
reach the helper). Wire format unchanged.

**Test strategy.** (a) I1: a TEST_BUILD assertion inside `append_reserve_single_varlen` that no returned range ends above
`ready_end`; plus pinning `compact_one_stream` recipients; a stress test with `slotcask_test_set_seg_max_bytes`
set to a few MiB, concurrent multi-shard bulk inserts, an OLD-dependent bulk update (the
`bulk_stage_fallback_batch` path) and single inserts, crossing chunk boundaries and several rotations,
then read back every record and restart-scan (this is the test that fails if the zero-write ever clobbers
data). (b) Extension failure: a process-global atomic seam (extensions run on IO-pool threads, so a
thread-local seam never fires) fails the n-th extension with `ENOSPC`; rows get the "storage full" error,
counts unchanged, nothing staged. (c) Restart: kill after an extension, restart, `reindex`, scanner and
recovery find no phantom records; also an assertion that startup initialises `ready_end` to the recovered
head (a hole alone would pass without the change, so this asserts the state, not the zeros).
(d) Mapping equivalence: with the TEST_BUILD switch on and off, bulk insert/update/delete on one shard and
one stream give byte-identical files; with several shards compare logical contents (reservation interleaving
is nondeterministic). (e) Failure injection: the K-store seam is retargeted so a failed K sync still fails
the window and `kf_recount_if_pwrite_failed` stays covered by tests that exercise the `pwrite` path for
small windows (`BULK_MAPSTORE_MIN`). (f) The human reruns `bench-kv-parallel` and `bench-bulk-update`;
accept only if single-request rates rise and the parallel phases do not fall below today's.

**Out of scope.** The front half of bulk requests; the update patch split (3% of update CPU, dropped);
keyfile pre-zero; btree page stores; non-Linux behaviour.

**Review log.** Round 5 (fresh Opus, delta): 0 blockers, 0 silent-damage majors; both round 4 fixes verified against the code (monotonic `ext_done_seq`, I3 directory fsync via the shared helper), no deadlock or lost wakeup found; 1 clarity major (a discarded step-2 prefetch claimant must return its range, only step-3 restarts) and 4 minors (prefetch test terms, pause seam value, restart bound, retired-tail safety reasons), all folded in. Round 4 (fresh Opus, delta): 1 blocker (a late stale publish could move `ext_done_seq` backwards so a waiter sleeps forever holding the kf write lock: fixed by a monotonic `max` and by touching no `ext_*` field on a discarded claim), 1 silent-damage major (a bare `open` branch could skip the I3 directory fsync: always the shared create helper), 4 clarity majors (claim target from `ready_end`, only a step-3 claimant is served at publish, test seams one-shot with a parked counter, in-process vs daemon tests), 6 minors, all folded in; this was the fourth round, the loop cap was reached and the human asked for one more short delta round (round 5, see below) and decided decision 4 (kf sparse). **Earlier rounds.** Opus design advice (no new mutex): ruled out the lock-free claim, the segcache entry's sync mutex and per-chunk state bytes (stale-file data loss after rotation, evicted state, ABA); adopted zero-before-handing-out under `rotation_lock` with one condvar; found a self-deadlock in the earlier plan (a second `must_cache=1` handle while the P wave holds one). Round 2 (extend_mu design): 0 blockers, 0 silent-damage; clarity items folded. Round 3 (the new zero-before-handing-out design, fresh Opus): 1 blocker (deadlock: `segcache_acquire` takes a blocking read lock on a writer-preferring rwlock even with `must_cache=0`, so the zero-writer must not use the segment cache at all: private descriptor), 0 silent-damage majors, 3 clarity majors (per-claim sequence numbers and wakeup rules, claimant served in the publish critical section, named test seams), 8 minors; all folded in. Round 1 (fresh Opus, full): 2 blockers (silent-damage: zero-write over a rotated file
because one shared end marker was reset on rotation; missing caller `bulk_stage_fallback_batch` and no stated
invariant), 8 majors, 9 minors. Folded in: state keyed by `(fid, end)` with rule for stale fids; helper
called inside the reservation function so every caller is covered; invariants I1 and I2 stated; lock order
and sync context spelled out; `SlotcaskBulkRec.stage_errno`; Task 4 reworked around the window-size selector
and the real callers; SIGBUS/btrfs decision added (decision 4); disk accounting corrected (decision 7); tests
rewritten around I1; seam made process-global; Task 1 restructured.

## Plan

### Execution rules
Branch `perf/bulk-insert-prepare-cost`; tasks in order; build `SKIP_TESTS=1 ./build.sh`; test
`./build/bin/shard-db-test run-all --jobs 8`; leave work uncommitted. Remove `/tmp/shard-db-*` after each
run and never rebuild while a suite runs (a leftover `shard-db-test-server` makes `cp` fail with "Text file
busy" and silently benches a stale binary: check `ps` before every bench). If an assumption about the code
is wrong, write `PLAN_NOTES.md` and halt. Benchmarks are run by the human; the user has allowed the
executor to run `bench-kv-parallel` for Task 1 in this session.

### Task 1: measure chunk size and sync policy (throwaway prototype)
Prototype the claim/zero-write step (Task 2) with env gates `SHARD_PREEXT_MB` (4, 16, 32) and `SHARD_PREEXT_SYNC`
(0/1) plus a throwaway env switch that makes the segment flag stores use the mapping (this is not Task 4
code). Run `bench-kv-parallel` (1M, `SHARD_BENCH_SPLITS=16`) 3 times per setting and record the four rates
and sys CPU in this file. Output: the chosen chunk size (decision 1). Remove the gates afterwards.

### Task 2: stream state and the reservation change
Add `ready_end`, `claim_end`, `ext_seq`, `ext_done_seq`, `ext_fail_seq`, `ext_errno`, `ext_cv`
(default attributes, destroyed with the stream) to `SlotcaskStream`; initialise the fields and `ext_cv` in `slotcask_open`'s per-stream loop next to the `rotation_lock` init (destroy at both existing destroy sites; `recover_one_stream` returns early for missing/empty stream directories), and set `ready_end = claim_end =
reserve_off` in `recover_one_stream`; implement steps 1-5 inside `append_reserve_single_varlen`; factor the
segment-file creation steps of `seg_open_file` into one shared helper used by both. **TEST_BUILD seams (process-global atomics in the process that runs the engine; extensions run on request/IO threads):** `g_seg_ext_pause_nth` (the n-th claim, one-shot, parks until released, before its zero-write when the seam value is 1 and after it when 2) with a `g_seg_ext_parked` counter the test polls before issuing its next reservation, `g_seg_ext_fail_nth` (the n-th claim fails with a given errno) and `g_seg_ext_crash_after` (`_exit` after the zero-write and before publish). A TEST_BUILD wrapper `slotcask_test_reserve(db, stream, rec_size, &fid, &off)` calls the static `append_reserve_single_varlen`, and `slotcask_test_stream_state(...)` exposes `ready_end`/`claim_end`. **Which tests run where:** the bounds, rotation, pause and fail-nth tests are in-process slotcask unit tests (like `test_varlen_compact_*`); the "storage full" row-error test and the crash/restart test need the daemon, so they use new `test_control.c` opcodes that set the same seams in the server process, and the crash test runs against the daemon (never in the runner process, which `_exit` would kill). Tests first: `test-seg-preextend-bounds` (chunk boundary exactly at the
end, last chunk clamped to `slotcask_seg_max_bytes()` (including the `slotcask_test_set_seg_max_bytes` override), prefetch fires at
the half-chunk mark, rotation while a claim is in flight discards its result, waiters stall then proceed,
a failed claim fails only reservations that depended on it, a stale `ext_errno` never fails a later waiter, a discarded claim after rotation wakes waiters, the claimant is served in the publish critical section), and a TEST_BUILD assertion inside
the reservation function that no returned range ends above `ready_end`.

### Task 3: failure semantics (all callers)
`SlotcaskBulkRec.stage_errno`; the two callers of the reservation function set `status = -1` and
`stage_errno`; `typed_bulk_insert.c` maps `ENOSPC` to a "storage full" row group text for inserts; the bulk-update fallback (`bulk_stage_fallback_batch`) reports the same text per row, and single writes surface it through their existing error path (`commit failed` with the errno text). Tests first:
`test-seg-preextend-enospc` (process-global atomic seam fails the n-th extension).

### Task 4: mapping stores in qualifying windows
**Selector:** a `map_stores` flag on `BulkWindowPlan`, set when `plan->nactive >= BULK_MAPSTORE_MIN` (64), copied onto the `SlotcaskKfHandle` for the duration of the window's K step; `kf_pw_ok(kh)` returns 0 when it is set, so every K store and `kf_hdr_set_total`/`_deleted` follow it. Runtime re-entry of K on the same plan makes the same choice (mapping, same bytes); startup KFM2 replay uses a fresh handle and so keeps `pwrite`. The T store in the chain barrier (`bulk_seg_apply_flags(chain->db, all, w, 2)`) has only the chain-wide location count `w`, and uses the mapping when `w >= 64`. Windows with at least `BULK_MAPSTORE_MIN` (64) active records store through the mapping: the A-step and
T-store flag bytes in `bulk_seg_apply_flags`, and the K-step stores in `kf_commit_planned_slot_ex`,
`kf_repoint`, `kf_tombstone_entry_locked`, `kf_write_tombstone_at_slot`, `kf_hdr_flush_deltas`. Recovery,
replay, recount and windows below the threshold stay on `pwrite`. A failed durability sync surfaces from
the sync step as today. Tests first: `test-bulk-mapping-equivalence` (on/off switch), retargeted K-seam
tests, plus the Task 2-3 stress test (a) from the test strategy.

### Task 5: docs
`docs/concepts/storage-model.md` (extended region, ENOSPC, filesystems), `docs/operations/tuning.md` and
`docs/reference/limits.md` (disk use, `size`), changelog (visible change: `size` and backup grow by up to
one chunk per active file).

### Definition of done
Full suite passes (`--jobs 8`); Opus blind review of the raw diff, no findings left; ASan+UBSan
(`--jobs 6`) and TSan (`--jobs 3`), three consecutive runs each (new shared stream state and locks);
the human reruns both benches and accepts per test (f); docs updated; no new warnings.

## Task 1 results (2026-12-25, executor; throwaway gates removed)
`bench-kv-parallel` 1M, `SHARD_BENCH_SPLITS=16`, 3 runs each; M rows/s as single JSON / single CSV / parallel JSON / parallel CSV; sys CPU in seconds. Noise is large (disk stalls give single outliers of 0.15-0.25).

| Setting | Run 1 | Run 2 | Run 3 | sys |
|---|---|---|---|---|
| base (pwrite, no extension) | .43/.41/.52/.68 | .43/.51/.23/.67 | .45/.55/.55/.17 | 26-28 |
| pwrite + 4 MiB ext + sync | .40/.47/.18/.60 | .37/.45/.57/.64 | .16/.45/.53/.64 | 27-29 |
| mapping, no extension | .53/.72/.34/.18 | .50/.66/.37/.37 | .33/.72/.25/.47 | 7 |
| mapping + 4 MiB + sync | .45/.58/.54/.71 | .16/.59/.56/.68 | .44/.57/.17/.74 | 9 |
| mapping + 16 MiB + sync | .46/.62/.59/.31 | .48/.60/.18/.74 | .46/.63/.55/.82 | 9 |
| mapping + 32 MiB + sync | .24/.57/.68/.86 | .45/.61/.75/.87 | .19/.61/.68/.82 | 9-10 |
| mapping + 16 MiB, no sync | .47/.62/.35/.67 | .26/.63/.34/.67 | .47/.62/.35/.45 | 9 |

Reading: mapping stores cut sys CPU from about 27 s to 9 s; without extension the parallel phases stay weak. With extension the parallel phases recover, steadiest at 32 MiB; the extension `fdatasync` matters (no sync: parallel JSON stays at 0.35). Single JSON dips at 32 MiB (the prototype zero-writes and syncs synchronously under the stream lock, so one request pays a whole chunk). Prototype caveat: it also mapped the kf stores (`SHARD_MAPKF=2`), as Task 4 will.
