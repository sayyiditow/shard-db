# Engine audit fixes: ENG-1 to ENG-8, ENG-16 (+ ENG-14 docs)

Findings: `docs/plans/2026-12-01-audit-engine.md`. Branch `fix/engine-audit`
off `main` 4133233. Execution mode: leave uncommitted (AGENTS.md).

## Brief

**Problem.** The write engine's deferred (request/chain) commit path
acknowledges writes whose durability or visibility is not guaranteed:

1. **ENG-1 (blocker).** Fresh-insert activation (segment flag 0 to 1) is
   stored through the mmap without marking the file dirty, so the barrier's
   A pass skips the fsync. The marker is cleared and the client told
   success; after a power loss the kf entry points at a flag-0 record.
2. **ENG-7.** `IdxTouch.field` is 128 bytes; index names go to 255. Bulk
   windows fsync a truncated path (creating a stray directory) and never
   sync long composite indexes.
3. **ENG-6.** A failed reservation-map `calloc` silently turns reservations
   off; two keys can plan the same slot and one becomes unreachable.
4. **ENG-2.** A finalize retry re-enters the index apply hook after the
   first try consumed its staged state, so the retry "succeeds" with index
   ops missing.
5. **ENG-3.** After an earlier window/member is published but fails to
   finalize, later windows/members still finalize behind its flag-0 holes;
   their keys are unreachable and they are acknowledged.
6. **ENG-4.** Replay of a marker whose own record is already in its planned
   slot fails closed if a probe from the hash stops at another marker's
   hole, which can refuse startup.
7. **ENG-16 (found by review round 2, pre-existing).** `idx_touch_cmp`
   ignores the index type, so a field with both a btree and a trigram (or a
   bitmap) index collapses to one touch per shard in every dedupe, and the
   other file is never fsynced before the marker clear.
8. **ENG-8.** On macOS the query concurrency cap is silently disabled
   (`sem_init` unsupported); the documented RAM bound does not hold.
9. **ENG-5.** The deferred path stores the old record's tombstone (T)
   before the K/I barrier; another request's fsync of the shared stream
   file can make T durable alone, breaking the replay shortcuts.

**Logical flow of the change** (all in the deferred path unless noted):

1. `bulk_seg_apply_flags` marks the segment file dirty (ENG-1).
2. `idx_touch_record` stores the full index name, and fails the touch set on
   truncation (ENG-7).
3. `slotcask_bulk_stage_shard` fails the whole stage closed when the
   reservation map cannot be allocated (ENG-6).
4. The finalize retry never re-enters the index apply hook once it has been
   entered; a failure there is a pending (-2) outcome owned by replay
   (ENG-2).
5. `slotcask_bulk_finalize_shard` stops finalizing a request's later
   windows, and `bulk_commit_chain_run` stops finalizing later members,
   after the first failure; the skipped ones get the same pending outcome
   (ENG-3).
6. KFM2 upsert replay accepts a planned slot that already holds this
   record (hash and key match) as committed (ENG-4).
7. Deferred finalize records T locations but does not store flag=2; the
   chain barrier stores T after the K and I flushes and then syncs it
   (ENG-5).
8. `idx_touch_cmp` adds `type` as a third key (ENG-16).
9. The query-slot semaphore becomes an atomic try-acquire counter (ENG-8).
10. AGENTS.md: inline resplit is at 75 % and kf shard files are decimal
   `%03d` (ENG-14).

**Decisions**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| D1 | ENG-3: stop finalizing later windows/members after the first failure; they become pending (-2) | Order replay strictly by chain order and keep finalizing | Simple; a later member cannot commit behind an unresolved hole by construction. Cost: one failed member delays the rest of that chain to the next gate replay, only in a failure path. ENG-4's identity check still covers the torn-writeback case | NEEDS YOU |
| D2 | ENG-5: move the T store behind the K and I flushes (T stored at the barrier) | Keep T early and make Gap B/C verify kf/index before shortcutting | Restores the legacy ordering "T durable implies K and I durable", so the existing replay shortcuts stay valid without new verification code | DEFAULT |
| D3 | ENG-2: never re-enter `apply_window`/`apply_commit` in-process after it was entered; failure is -2 and the marker-owned replay converges | Make the hooks re-runnable (keep staged ops until commit_done) | Replay already re-derives from disk and never re-enters hooks; much smaller than re-engineering four hook implementations | DEFAULT |
| D4 | ENG-7: widen `IdxTouch.field` to 256 (152 to 280 bytes); truncation sets `touch.failed`; to offset the growth, sort-and-unique each window's touch set right after the apply hook returns (deferred branch of `bulk_apply_and_sync_indexes_locked`), bounding it to about nidx x idx_n entries per window | Pointer into `sw->idx_fields`; consecutive-duplicate suppression at record time | Lifetime of `sw->idx_fields` versus the barrier is not proven, so copy. Consecutive suppression barely helps (touches alternate fields and hash-scatter across shards; review round 1 measured about 1.84x peak, roughly 490 MB per shard pipeline outside `QUERY_BUFFER_MB`); window-level sort+unique makes peak smaller than base | DEFAULT |
| D5 | ENG-1: mark dirty inside `bulk_seg_apply_flags` | Pass `store=1` in the barrier A pass | The flag store and the dirty mark must stay together for every caller | DEFAULT |
| D6 | ENG-6: fail the stage closed (all of that shard's records -1, nothing published) | Fall back to a degraded slower planning path | Matches the existing `st` calloc failure handling; allocation failure is not a hot path | DEFAULT |
| D7 | ENG-8 (macOS cap) is IN this plan as Task 8 (atomic try-acquire counter, same semantics); ENG-9 to ENG-13 and ENG-15 stay out and go to a follow-up hardening slice | Fold all minors in | User decided ENG-8 in (2026-12-01); the remaining minors are unrelated latent or test-only items and would widen the diff | DECIDED |

**Blast radius.** No on-disk format change (marker V2 layout, kf, segment
and index files are unchanged; T's timing moves later in memory only). No
wire change. Observable changes, all on failure edges: a later chain member
or window that previously got success behind an unresolved earlier one now
gets the pending outcome (`EINPROGRESS`, rc -2); a failed reservation-map
allocation now fails the stage instead of proceeding; no more stray
`indexes/<127-byte prefix>/` directories; `ShardDb` loses its `sem_t
query_slots` field for an atomic counter (`shard_db_internal.h`, `embedded.c`,
`config.c`); btree+trigram fields now sync both files. Consumers of `IdxTouch`: only
`slotcask.c` (`idx_touch_record`, `bulk_apply_and_sync_indexes_locked`,
`bulk_commit_chain_flush_commit`) and `idx_touch_record` callers in
`index.c` and `query_bulk.c` (signature unchanged). Not breaking.

**Test strategy** (every behaviour has a test that is red on base):
- ENG-1: after a deferred fresh-insert request, the activation (A) pass
  performed at least one segment sync (the A-pass counter is the red proof;
  the dirty-state check is a post-fix invariant only).
- ENG-7: bulk-insert into an object with a >127-byte composite index; no
  truncated-prefix directory exists; the real shard path is in the sync set.
- ENG-16: bulk-insert into a field with both btree and trigram indexes (and a
  bitmap-vs-btree variant pinned to kf shard 0); the sync path log contains
  the `.idx`, `.tg` (and `.bm`) shard paths.
- ENG-8: counter semantics test; honestly red only on macOS CI, Linux is
  pinned by the existing `test_query_slot_all_grammars.c`.
- ENG-6: fault knob fails the reservation-map allocation; the request
  fails closed with no marker and no data.
- ENG-2: fault knob fails the first `apply_window`; the outcome is pending,
  not success; after gate replay index and scan counts agree.
- ENG-3: failing finalize of an earlier window/member; later ones are not
  finalized and are pending; keys are reachable after gate replay.
- ENG-4: replay of a marker whose slot already holds its record with another
  marker's hole earlier on the probe chain succeeds.
- ENG-5: before the barrier, the old record's flag is still 1; after the
  request completes it is 2; K and I syncs precede the T store.
- Honest limit: no case simulates power loss (dropping unsynced pages);
  ENG-1 and ENG-5 are pinned by sync/ordering assertions, not by a
  crash that loses the page cache.

**Out of scope.** ENG-9 to ENG-13 and ENG-15 (see D7). Legacy window path
(`slotcask_bulk_upsert_in_kfshard`, test-only callers). Any change to marker
format, batch_id assignment, or the V2 header. Power-loss simulation
infrastructure.

**Review log.** Round 1 (fresh Opus, full): 0 blockers, 0 silent-damage majors; all findings folded in. Round 2 (fresh Opus, delta): 0 blockers, 1 silent-damage major (ENG-16, pre-existing `idx_touch_cmp` ignores index type), 2 other majors, 7 minors; all folded in, including ENG-16 as a new fix in Task 2. Round 3 (delta): 0 blockers, 0 silent-damage majors (converged); 1 clarity major (no path-level sync seam; plan now specifies a TEST_BUILD path log) and 5 minors, folded in. Approved by the human 2026-12-01; executor: GLM 5.3 Flash (designated by the human; planning and review stay with Claude). No review files are kept.

## Plan

### Execution rules
Branch `fix/engine-audit` (already created). Do tasks in order. Build
`SKIP_TESTS=1 ./build.sh`; run `./build/bin/shard-db-test run <case>` per
task, then the full suite once at the end
(`./build/bin/shard-db-test run-all --jobs 8`, then remove `/tmp/shard-db-*`).
Leave everything uncommitted. Do NOT run the sanitizer gate between tasks;
it runs once, after all fixes and clean blind reviews (it is mandatory for
this diff: locks, shared state, durability). Each bug-fix task: write the
failing test first, show it red on the unfixed tree, apply the fix, show it
green, then temporarily revert the fix to re-prove red and re-apply.
Never weaken a test. If the plan's assumption about the code is wrong, write
`PLAN_NOTES.md` describing the mismatch and halt; do not guess. If a decision
is not covered, stop and ask. New test cases register via `TEST_REGISTER`,
must not use fixed ports or paths, and must not depend on process-wide state
(the runner uses `--jobs`). Repo files `docs/reference/error-codes.md`
and `scripts/check-error-docs.sh` apply if an error string changes.

### Task 0: diagnostics (halt conditions)
Confirm, by reading and printing, each premise below; halt on mismatch:
a. `bulk_seg_apply_flags` (slotcask.c) does not call
   `durability_mark_dirty` and `bulk_seg_sync_one_group` skips a file whose
   `dirty` is 0 (so the barrier A pass can sync nothing).
b. `slotcask_bulk_finalize_shard` loops all windows and does not break on
   failure; `bulk_commit_chain_run` step 3 finalizes every member
   unconditionally.
c. `bulk_finalize_one_kf_window` stores the T flags (calls
   `slotcask_tombstone_mark`) before the chain barrier.
d. Where a pending (-2) outcome for a published, unconverged window is
   folded into per-record status (`bulk_commit_chain_fold_member`,
   `req_window` `converged`): record the exact rule, because Tasks 4 and 5
   rely on it.
e. Existing seams usable for tests: `SHARD_TEST_NOTE_SYNC` phases,
   `durability_test_pause` phase names (`win-A`, `win-K`, `win-T`,
   `bulk-window-prepared`, `shard-published-%03x`), `g_test_btree_sync_count`,
   `FINALIZE_TEST_FAIL_AFTER_KF`, `test_deferred_window_faults.c` fixtures.
Record findings in the task notes; no code change.

### Task 1: ENG-1 activation durability
Test first: `test-bulk-activation-synced` (new, `src/test/cases/`). Add a
TEST_BUILD-only accessor in slotcask.c, `slotcask_test_seg_dirty(db, sid,
fid)` returning the segcache entry's dirty flag (0 if not cached), and a
TEST_BUILD counter `slotcask_test_seg_sync_groups()` incremented in
`bulk_seg_sync_one_group` each time a group actually performs
msync+fdatasync (not on skip). The test runs a deferred bulk-insert of fresh
keys (multi-window: set the window below the record count) and asserts:
(1) the A pass performed at least one segment sync group. Count only pass 0
of `bulk_commit_chain_flush_commit` (the activation pass): add ONE TEST_BUILD
counter (`slotcask_test_seg_sync_groups_a_pass()`, replacing the all-groups
counter mentioned above) incremented in `bulk_seg_sync_one_group` only when a
group actually syncs AND the caller is the A pass. The tag must survive the
`parallel_for_io` hand-off in `bulk_seg_apply_and_sync` (2 or more file
groups run on IO workers that never see a thread-local): carry it in
`SegSyncGroupWork` (add an `a_pass` field set from a parameter), not in a
thread-local. Alternatively run the test with `streams=1` and a single
segment file (the mv2 fixture does: `test_marker_v2.c`), but carrying the tag
in the work struct is required so the test stays valid with streams > 1.
Read the counter after the request returns.
This is the red assertion (base: the mv2 fixture's live segcache has
`e != NULL` and the A pass skips on `dirty == 0`, so the count is 0). (2) no segment file touched by the request is dirty
after the request returns; this is green on base too (base never sets dirty)
and is kept only as a post-fix invariant, not as proof. Plumbing: run the
test in-process through `slotcask_bulk_request_execute` (pattern:
`test_marker_v2.c:mv2_retain_one_marker`), so the process-local accessors
are visible; if a daemon-based case is used instead, add
`test_control.c` `TEST_HOOK_GET_GLOBALS` selectors and `fixtures.c`
wrappers for them.
Fix: in `bulk_seg_apply_flags`, after the flag stores for a file group, call
`durability_mark_dirty(&e->dirty, &e->dirty_since_ms)` with `e` the
segcache entry (same pattern as `bulk_seg_sync_one_group` store path). Keep
the function's contract: no sync, only the mark.
Edge cases: a group whose segcache slot is negative (`h.slot < 0`) has no
entry to mark; the sync pass must then not skip (it already treats `e ==
NULL` as no-skip).

### Task 2: ENG-7 touch name truncation
Test first: `test-idx-touch-long-name` (new). Create an object with two
fields whose names are 64 bytes each and a composite index `a+b` (name 129
bytes), plus a plain single-field index; bulk-insert, bulk-update and
bulk-delete through the deferred path. Assert: (1) no directory named by
the first 127 bytes of the composite exists under `indexes/`; (2) the real
`indexes/<a+b>/NNN.idx` shards were included in the index sync set (use
`g_test_btree_sync_count` or the durability-epoch sync log); (3) an index
lookup through the composite returns the rows. Red on base.
Plumbing: Task 2 needs a daemon (composite index through `query_bulk`).
No path-level sync seam exists (review round 3: `g_test_btree_sync_count` is
an integer that counts `.idx` and `.tg` alike; `durability_epoch.c` has only
file/dir counts; bitmap `fdatasync_path` is not counted by the btree
counter). Add a TEST_BUILD path log: a fixed-size ring of PATH_MAX strings
appended in `index_sync_path_set` (once per path synced) and in the bitmap
`fdatasync_path` loop of `bulk_commit_chain_flush_commit` and of the legacy
branch; expose it through a `test_control.c` `TEST_HOOK_GET_GLOBALS` selector
(length plus entries) with a `fixtures.c` wrapper and a reset selector.
Tests clear it before the request and assert on exact path strings
(`indexes/<field>/NNN.idx`, `.tg`, `.bm`), which also covers the ENG-7
real-shard-path assertion.
ENG-16 test (same case or a second case `test-idx-touch-type-collapse`): a
field declared both btree and `:trigram`; and a bool field with both
`flag:bitmap` and `flag:btree` (confirm create-object accepts both on one
field in Task 0; if it does not, drop the bitmap variant and say so). The
bitmap/btree collapse needs the kf shard number to be below
`index_splits_for(splits)` (with splits=8 that is 2 idx shards), so pin the
test records to kf shard 0 (choose keys by hash) or the variant is green on
base. Bulk-insert and bulk-update;
assert the sync set contains both the `.idx` and the `.tg` shard path (and
the `.bm` path) for the field. Red on base: `idx_touch_cmp` collapses them.
Fix (ENG-16): `idx_touch_cmp` adds `type` as a third key after field and
`idx_shard` (compare ints). All three users (legacy branch sort+unique,
the new deferred-branch unique, the chain merge in
`bulk_commit_chain_flush_commit`) use the same comparator, so one change
covers them; no other code compares touches.
Fix: `IdxTouch.field` becomes `char field[256]`; `idx_touch_record` checks
`strlen(field) < sizeof(field)` and sets `s->failed = 1` and returns when
not (the window then fails before its marker clear, existing behaviour).
Memory: in the deferred branch of `bulk_apply_and_sync_indexes_locked`,
immediately after the hook returns and the `touch.failed` check, sort
`plan->touch.v` with `idx_touch_cmp` and unique it in place (the legacy
branch already does this), so each window's retained set is at most
nidx x idx_n entries and the chain barrier's merged copy shrinks with it.
The unique lowers `touch.n` but not `touch.cap`, and `plan->touch.v` lives
until `bulk_window_plan_destroy`, so after the unique shrink the buffer:
shrink only when `v != NULL && n > 0 && n < cap`: `realloc(v,
n * sizeof(IdxTouch))` and set `cap = n` (keep the old buffer and cap if
realloc fails; the shrink is an optimisation only); when `v != NULL` and
`n == 0`, `free(v)`, `v = NULL`, `cap = 0` (never allocate for an empty
set). Growing again later is safe: `idx_touch_record` doubles from `cap`.
Facts verified in review: `sizeof(IdxTouch)` is used only in `slotcask.c`;
composite indexes are btree-only, so the 128-byte bitmap sources
(`BitmapPrepareEntry.field`) cannot overflow the wider field; field names are
capped at 127 and recovery already uses `idx_fields[256]`.
Edge cases: name exactly 255 bytes must work; 256 or more cannot reach here
(refused at create-object) and must set `failed`.

### Task 3: ENG-6 reservation map allocation
Test first: `test-bulk-res-map-alloc-fail` (new). Add a TEST_BUILD fault
knob (pattern: existing `*_TEST_FAIL_NEXT` env/db.env knobs, one-shot) that
makes the `rs->res_map` `calloc` in `slotcask_bulk_stage_shard` fail. Run a
deferred upsert with more records than `bulk_commit_window` for one shard
(window forced small via db.env) and, separately, a two-member chain. Assert
all of that shard's records return failure, no kf marker file exists, no
record is readable, and a subsequent identical request (knob consumed)
succeeds with correct counts. Red on base (base proceeds and double-books).
Fix: in `slotcask_bulk_stage_shard`, when `req_res_pow2` returns SIZE_MAX or
the `calloc` fails, behave exactly like the `rs->shard.st` calloc failure
just above it: `rs->stage_failed = 1`, set every record status -1, return
-1 (errno ENOMEM / EOVERFLOW). Remove the `rs->res_cap = 0` degrade path.
`req_res_insert` keeps its return convention (0 for both no-op and ignored
double insert; the caller increments `res_count` only on nonzero), so do not
make it return -1. Instead, at the `txn->req` call sites that rely on the map
(`kf_plan_window_insert_slot` callers in the deferred planner), add a
precondition: if `txn->req` is set, the shard kind is UPSERT, and
`res_map == NULL`, fail the plan (unwind `has_plan`/`reserved_plans` exactly
as for other plan failures). With the stage now failing closed this is
defence in depth and should be unreachable. Deletes do not use `res_map`:
do not fail a delete stage on this allocation (only the UPSERT branch gets
the new failure). `req_shard_seed_chain_reservations` still returns 0 only
for a genuinely empty source.
Chain variant plumbing: forcing a two-member chain needs the
`SHARD_TEST_PHASE_PRE_MERGE` / `SHARD_TEST_PHASE_GATE_WAIT` seams and
`g_shard_test_bulk_chains` (see `test_deferred_window_faults.c` and the B3b
chain tests); use them.

### Task 4: ENG-2 no in-process re-entry of apply hooks
Test first: `test-finalize-index-apply-fail-once` (new). Add a TEST_BUILD
one-shot knob that makes the first `apply_window` (upsert adapter) return
failure after consuming its staged state (simulating a bitmap/btree failure);
also one for the single-record `v2_insert_apply_commit`. Assert: the request
outcome is pending (not success); after the next gate replay (issue any
write to the shard, or restart), index counts equal scan counts for every
indexed field including a bitmap field. Red on base (base reports success
with missing bitmap bits).
Fix: put the guard inside `bulk_apply_and_sync_indexes_locked` itself (it is
the one function both `bulk_finalize_one_kf_window` and
`bulk_replay_window_forward_locked` reach). Add `int i_entered` and
`int i_rc` to the window plan (`BulkWindowPlan`). On first entry set
`i_entered = 1`, run the hook, store `i_rc` (-1 if the hook failed OR
`plan->touch.failed` OR a later index sync in that function failed, 0 only
when the whole function succeeded). On any later call with `i_entered` set,
return the stored `i_rc` without calling the hook again: a stored failure is
pending (-2 owned by marker replay), a stored success lets the retry proceed
to K without re-running I. The pre-I steps (A) still retry because they are
idempotent. The window keeps its marker; gate/startup replay
(`storage_recovery_index_diff` -> `apply_index_diff`, which recomputes from
old/new values and syncs every changed field) converges the index from disk
and is idempotent for a partially applied index (verified in review).
Edge cases: single-record path `goto replay` after a failure at A or
earlier retries (hook not entered yet); failure at K after I succeeded
retries K only (`FINALIZE_TEST_FAIL_AFTER_KF` and
`test-deferred-finalize-retry-booked-once[-indexed]` exercise exactly this and
must stay green). Behaviour change to record in the changelog: a
single-record write with a transient index error now returns the pending
outcome where before the in-place replay could return success.

### Task 5: ENG-3 stop finalizing behind a failed window/member
Test first: `test-finalize-stops-after-failure` (new). TEST_BUILD knob:
fail every finalize attempt of a chosen window (or member) BEFORE the K step
(at A or I; a failure after K leaves no flag-0 holes and would not be red).
(a) One request, at least three windows for one shard, window 1 failing.
The request is already pending on base, so the red assertion is: after the
request returns, the markers of windows 2..n are still present and their
records are not yet in the keyfile (base finalizes and clears them). After
gate replay every key is readable. (b) A chain of two members where member
A's finalize fails: B's keys must be chosen so B's probe starts at or before
A's planned slot (compute with `kf_slot_for(hash, capacity)` after the stage
pre-grow; keep the generated key list in the test). Red on base: B returns
success and `get` for B's keys is not found; green after: B is pending and
after gate replay every key of A and B is readable via `get`, `exists` and a
find. Chain plumbing: `SHARD_TEST_PHASE_PRE_MERGE`/`GATE_WAIT` and
`g_shard_test_bulk_chains`.
Fix: in `slotcask_bulk_finalize_shard`, after the first window whose second
attempt fails, stop the loop; later published windows keep `converged = 0`
so the barrier retains their markers and the fold reports them pending (use
the rule recorded in Task 0d). In `bulk_commit_chain_run` step 3, once a
member's finalize fails, skip finalize for later members of the chain and
set `step_failed`/`step_errno = EINPROGRESS` only on skipped members that
have at least one published window (a member with nothing published folds
to rc -1 with a misleading `EINPROGRESS` otherwise; for those keep the
existing handling). Per review, the fold turns a retained
(`published && !cleared`) window into rc -2 plus the degraded flag without
touching per-record status, and `slotcask_bulk_request_execute` turns any -2
into a request-level `EINPROGRESS`, so no extra status rewriting is needed.
No change to publish ordering.
Edge cases: the chain committer owns the gate throughout, so the skipped
members need their hooks released through the existing
`slotcask_bulk_shard_release` path exactly once; verify with the
abort/commit_done/release counters the existing tests use.

### Task 6: ENG-4 replay accepts own record in planned slot
Test first: `test-kfm2-replay-own-slot` (new). Craft the state: object with
a small shard; two V2 markers (members A and B, both `batch_id` 0), B's
record already committed (flag 1, correct hash and key) at B's planned slot,
A's planned slot earlier on B's probe chain and still flag 0. Start the
daemon (or call replay through the existing test hook if one exists:
check `test_win_gate*`/`test_kfm2*` fixtures). Assert startup succeeds, both
records readable, both markers cleared, kf header counts consistent. Order
the marker names so B's sorts first. Red on base (startup refused or gate
wedged with `step3_rc = -1`).
Fix: in `kf_marker_replay_upsert_entry_locked`, in the `!found` branch with
`marker->kf_slot != UINT32_MAX`, when `kh->map[marker->kf_slot].flag == 1`,
accept the slot as already committed only when `flag == 1`, the 16-byte
hash equals `new_rec.hash`, AND `(stream_id, file_id, offset)` equals
`marker->new_stream_id/new_file_id/new_offset` (the same guard
`kf_commit_planned_slot` already uses; `SlotcaskKfEntry` carries no key bytes,
so no key I/O is needed or done). Then set `resolved_kf_slot =
marker->kf_slot`, skip `kf_commit_planned_slot`, and keep the later
index/bitmap steps identical to the `found` path. Any other state fails closed
as today. Do not weaken the other fail-closed conditions
(`kf_slot >= capacity`). This is insert-branch only: an update or delete
cannot sit beyond an empty slot on its own probe chain.
Edge cases: slot holds a different live key or a different location for the
same hash (would orphan NEW): still -1.

### Task 7: ENG-5 T after the K and I barrier
Test first: `test-deferred-tombstone-after-barrier` (new). Deferred bulk
update of existing keys whose OLD payloads sit in a shared segment file.
Using `durability_test_pause` at the seam after finalize and before the
barrier (add a named pause `bulk-before-barrier` if none exists), assert OLD
flag is still 1 and NEW flag is 1; release; after the request returns assert
OLD flag is 2, and via the sync-count seam that the K flush and index flush
happened before the T store. Also concurrent variant: a second request on a
different kf shard syncs the shared stream file during the pause, then
assert OLD is still not 2 on disk. Red on base (OLD already 2 at the pause).
Observation limits: reads go through the page cache, so "on disk" cannot be
observed directly; assert flags through the mapped file only and assert
ordering through a new TEST_BUILD sync-sequence log (append a tag at the K
flush, the index flush and the T store; assert K and I precede T). Add the
named pause `bulk-before-barrier` if none exists (it is a
`durability_test_pause`, so the case runs against a daemon: add the
`TEST_HOOK_GET_GLOBALS` selector and `fixtures.c` wrapper for the
sync-sequence log, as Task 2 does, or run it in-process through
`slotcask_bulk_request_execute` where the log is directly readable; pick
one and say which in the test header).
Fix: `bulk_tombstone_old_payloads_locked` (deferred branch, `txn->req`)
stops calling `slotcask_tombstone_mark` and only records the old locations
in `rw->t_locs` (already the case for the vector). The barrier stores T only
for CONVERGED windows (today `t_locs` are appended only for converged
windows, but step 3 sums `nt` across all windows: make the T store skip
non-converged windows explicitly). `bulk_commit_chain_flush_commit`
stores flag=2 for the merged t_locs after step 2 (K barrier) and the index
flush (step 1), through `bulk_seg_apply_flags(..., 2)` (now dirty-marking,
Task 1) and then runs the existing pass 1 sync (`store=0`). Idempotence on
re-run keeps the existing `dead` check semantics: storing 2 over 2 is a
no-op. The legacy (non-req) path is unchanged.
Blast-radius note (record in the changelog): a barrier failure at I or K
now leaves OLD flag 1 while the kf entry already points to NEW until the next
gate replay; `reindex` (`seg_scan_o_direct`, no pending-marker check) could
index both values in that window. The same class of state already exists on
base after an I failure, so this is not a new class of state.
Edge cases: a T location whose segment was compacted away since staging
(`segcache_acquire` failure) fails the barrier as today; pool reclaim still
happens only after the durable marker clear.

### Task 8: ENG-8 portable query-slot cap
Test first: `test-query-slot-counter` (new, in-process). The runner's
process-local ShardDb already has `slots_inited == 1` with 32 slots
(`embedded.c`, TEST_BUILD), and `slot_init` returns early when it is set, so
the test must: save `g_max_concurrent_queries`, set `g_slots_inited = 0`, set
`g_max_concurrent_queries = N`, call `slot_init`, run the assertions below,
then restore the saved `g_max_concurrent_queries` the same way
(`g_slots_inited = 0`, saved value, `slot_init`). Note for the task log: on
base this re-runs `sem_init` over a semaphore that was never destroyed, which
POSIX leaves undefined (harmless on glibc); the new atomic implementation has
no such issue. It must compile on base (sem_t) so it must not call
`sem_destroy` itself. Assert N successful
`slot_try_acquire()` calls, the (N+1)th returns -1, one `slot_release()`
makes exactly one more acquire succeed, and `slot_cleanup` releases only when
the held flag is set. Add a second assertion that `slot_init` never leaves
the cap disabled (`g_slots_inited == 1` and `g_max_concurrent_queries == N`)
so the test is red on any platform where `sem_init` fails; on Linux base the
counter assertions pass, so keep the existing
`test_query_slot_all_grammars.c` as the Linux behavioural pin and note in the
task log that red-on-base is only provable on macOS CI (state this honestly;
do not fake it).
Fix: `shard_db_internal.h`: replace `sem_t query_slots` with
`_Atomic int query_slots_free` (keep the `g_query_slots` macro name or rename
consistently; update the macro list). `config.c` `slot_init`: set
`atomic_store(&query_slots_free, n)`, never fail, set `slots_inited = 1`.
`slot_try_acquire`: `int v = load; for (;;) { if (v <= 0) return -1; if
(compare_exchange_weak(&free, &v, v - 1)) return 0; }` (a failed weak CAS
refreshes `v` and loops back to the `<= 0` check; only `<= 0` may return -1,
never a CAS failure). `slot_release`:
`atomic_fetch_add(...,1)`. Remove the `sem_destroy` calls (`embedded.c` at the three sites
`g_db` teardown ~179-184, ~228, ~1282) but KEEP `g_db->slots_inited = 0`
there (the TEST_BUILD reset to 32 depends on it). Remove the
`<semaphore.h>` include from `types.h` and `embedded.c` only if nothing else
uses `sem_*` (grep shows no other use in `src/`). Semantics preserved:
non-blocking, "server at capacity" when exhausted, release on every path via
the existing cleanup attribute, no change to the default (auto) slot count.
Edge cases: `slot_init` called twice (guarded by `g_slots_inited`); a
`slot_release` without a prior acquire (cannot happen via cleanup; do not add
a clamp that hides bugs).
Docs: no macOS caveat exists to remove. Update `AGENTS.md` ("Implemented via
a sem_trywait semaphore" in the Per-query memory cap section) and the
"Semaphore-based slot allocator" comment above `slot_init` in `config.c`.
Do not rewrite historical release notes. Changelog line for the new
behaviour on macOS (cap now enforced).

### Task 9: ENG-14 docs, and doc sync
Update AGENTS.md: "inline resplit fires at 75 %" (and the 80 % mention in
the Dynamic growth bullet), kf shard file names are `%03d` decimal (the
`3 hex digits` wording) and note bitmap files and `.bmfix` markers use hex.
Add a changelog entry under the current unreleased section in
`docs/reference/changelog.md` summarising ENG-1/2/3/4/5/6/7 and ENG-16 as fixes, and
`docs/concepts/concurrency.md`/`storage-model.md` only if they state the old
T-before-barrier ordering (grep for it; update if so). If any error string
changed, update `docs/reference/error-codes.md` and run
`scripts/check-error-docs.sh`.

### Task 10: full verification
`SKIP_TESTS=1 ./build.sh`; `./build/bin/shard-db-test run-all --jobs 8`
(expect baseline 768 plus the new cases, 0 failed); `rm -rf /tmp/shard-db-*`.
Report: new case list with red-on-base proof outputs, the mutation
re-proofs, and the full-suite total. Do not run sanitizers (human gates
that after the blind reviews). Leave the tree uncommitted.
