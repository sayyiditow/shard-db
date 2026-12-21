# C2: skip the per-acquire identity `stat` in bulk update/delete

Status: revision 3, review converged (3 rounds), awaiting human approval. No engine
code changed. Branch `perf/bulk-stat-hoist`.

## Brief

**Problem and root cause.** `segcache_acquire` and `kfcache_acquire_ex` call
`stat(path)` on every warm hit to confirm the cached entry still names the file
at `path` (`st_dev`/`st_ino` vs `e->file_dev`/`e->file_ino`). Bulk update and
delete acquire a segment several times per record, so a 5000-record indexed bulk
update issued ~21 400 `newfstatat` on `*.dat` (strace, 4.3 per record; callers by
`strace -k`: `bulk_plan_window_locked` 2.2/rec, `bulk_seg_sync_group_worker`
2.0/rec, tombstone, reclaim, kf-apply and the pipeline 1/rec each). The profile
put `fstatat64` at 7–12 % of daemon CPU. The check guards one race class: a
cache entry installed lock-free (warmup's `slotcask_open` fan-out in
`warmup_kf_task_fn`, which drops its objlock read lock *before* `kfcache_acquire`)
for the old inode while a rebuild swaps the directory
(`test_kfcache_staleness.c`, `test_segcache_staleness.c` document it). The warm
`*_acquire_direct` paths already skip `stat` (they validate via `gen`) and are
untouched.

**Logical flow (after).**
1. A process-global `g_cache_identity_epoch` (atomic u64, starts 1) and a process-global
   `g_objlock_excl_active` (atomic int, count of object-exclusive holders system-wide).
2. Each `KfCacheEntry`/`SegCacheEntry` gets `identity_epoch`: the epoch value that
   was **loaded before** the open/`stat` that proved the entry's identity.
3. Warm hit, **exact load order**: first `x = g_objlock_excl_active` (acquire,
   signed int), then `ep = g_cache_identity_epoch` (acquire). If `x == 0 &&
   e->identity_epoch == ep`: skip `stat`. Otherwise `stat`; on match store
   `identity_epoch = ep` (loaded before the stat) only when `x == 0`. The test is
   `!= 0` on a signed int. An unpaired `objlock_wrunlock` would drive the counter
   negative, which weakens the gate on the next real window, so `objlock_wrunlock`
   aborts under `TEST_BUILD` (and logs `LOG_ERROR` otherwise) if the decrement
   result is negative.
   Mismatch handling is unchanged. In `segcache_acquire` the skip sits after
   `segcache_test_consume_identity_mismatch()` in both the warm loop and the
   re-probe branch (`test_durability_sync_cache_paths.c` depends on that hook).
4. Install / re-probe paths stamp `identity_epoch` with the epoch loaded before
   `kf_open_file`/`seg_open_file`; never reloaded after the proof. The stamp is
   stored under `g_kfcache_lock`/`g_segcache_lock` next to `file_dev`/`file_ino`,
   never after the mutex is released. Resplit Phase E is exempt (it runs under the
   entry wrlock): after a successful `fstat` it stamps the post-bump epoch.
   The kfcache re-probe branch gets the same skip as the warm loop, in the same order.
5. Bumps (seq_cst `fetch_add`): `objlock_wrlock` success (after the lock is held,
   then `excl_active++`); `objlock_wrunlock` (`excl_active--` after bump, **both
   before** `pthread_rwlock_unlock`); the kf resplit Phase D rename in
   `kfcache_resplit_locked`.
6. Cold open / miss path otherwise unchanged.

Perf caveat for reading the A/B: the counter is global, so a long reindex,
auto-vacuum or auto-reshard of any object disables the skip for all objects, and
every growth resplit bumps the epoch (one bounded re-stat per cached entry).

Why this closes the races found in review: while any exclusive holder is active,
every acquire still stats (so the holder reopening in its own window, and warmup
installs during the window, are caught). An entry whose proof straddled a bump
carries an older epoch and is re-proven. Resplit renames under the *shared*
objlock, so it bumps itself.

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Epoch skip + "no exclusive holder active" gate + stamp-before-proof | (a) hold handles across a window (invasive); (b) bump at ~49 rename sites; (c) make warmup hold its rdlock across the acquire (conflicts with the IO-pool no-park rule, `test_warmup_add_field_deadlock.c`) | Few choke points, same pattern as the merged C4 marker epoch | DEFAULT |
| An operator `mv`ing files under a live daemon is no longer caught on every acquire, only after the next bump | Keep `stat` always | That race was never closed (stat-then-use is TOCTOU); unsupported operation | **NEEDS YOU** |
| `test_kfcache_staleness` / `test_segcache_staleness` rename a file with no lock cycle and expect to see the new file; they will now run the rename-and-reacquire inside a real `objlock_wrlock`/`objlock_wrunlock` pair with no explicit bump (what a rebuild does; it exercises the excl-active gate), rather than being weakened or deleted | Delete them; leave them red | The assertions are unchanged; only the precondition is made explicit. They pin the excl-active gate; the bump itself is pinned by `epoch-bump-evicts` (objlock-cycle variant) | **NEEDS YOU** |
| Apply to kfcache and segcache | segcache only | Same shape | DEFAULT |
| Epoch and counter are true process globals | `ShardDb` fields | Safe with several instances; over-conservative only | DEFAULT |

**Blast radius.** Internal only: `slotcask.c` (the two acquire functions, entry
install paths, `kfcache_resplit_locked`), `shard_db_internal.h` (two entry
structs + two globals), `objlock.c` (`objlock_wrlock`, `objlock_wrunlock` only;
not `objlock_entry_release`, which returns early on NULL `g_db`/long keys), two
existing test files. No wire, on-disk, config or API change.
Not breaking.

**Test strategy.**
- `epoch-skips-stat`: N warm acquires with a stable epoch and no exclusive holder
  add 0 to a test-only stat counter (`#ifdef TEST_BUILD`, like
  `g_segcache_test_identity_mismatches`). Fails on base (always stats).
- `epoch-excl-active-stats`: with `g_objlock_excl_active > 0`, every acquire stats.
- `epoch-bump-evicts`: two variants. (1) swap the file inode, run a real exclusive
  objlock cycle, acquire: new file served (pins the bumps in `objlock_wrlock`/
  `objlock_wrunlock`). (2) swap, call `slotcask_test_bump_identity_epoch()`, acquire
  (pins the epoch compare).
- `epoch-stamp-before-proof` (race): a test hook pauses an installer after its
  epoch load/open, a full exclusive cycle with a swap completes, the installer
  resumes; the next acquire must see the new file (`WARMUP_TEST_PRELOCK_DELAY_MS`
  / `test_warmup_vacuum_race.c` style).
- `resplit-concurrent-install`: an unregistered opener (fill `KF_OPEN_INFLIGHT_SLOTS`
  via the existing test knob) racing `kfcache_resplit_locked`; no stale alias after.
- Existing staleness, rebuild-txn, vacuum, truncate, restore, reshard, warmup-race
  suites stay green; full suite, then sanitizers.
- Perf: bench is written by the executor and **run by the user** (AGENTS.md); keep
  only if the user's A/B shows ≥5 %.

**Out of scope.** Hoisting the acquires, `typed_row_open` /
`typed_update_computed_alloc_ex`, any sync or marker change.

**Review log.** Round 1 (Opus, full): 3 silent-damage blockers (exclusive holder
and warmup stale install; epoch read after proof; resplit identity change under
shared lock), 4 clarity majors (existing staleness tests; test strategy; bump
ordering; AGENTS.md bench/sanitizer rules), minors. All resolved in this revision.
Round 2 (delta, Opus): 0 blockers; 1 latent silent-damage major (warm-hit load
order: load `excl` before `ep`), 1 clarity major (staleness tests must exercise the
excl gate), 5 minors; all applied. Round 3 (delta, Opus): 0 blockers, 0 silent-damage majors; 4 minors fixed in place
(negative-counter abort, test/bump pinning, resplit stamp rule, scope gaps). Converged.

## Plan

### Task 0 (diagnostic, halt on mismatch)
Confirm the invariant: every path that can change what a cached kf/seg path
names either (a) runs inside an objlock-exclusive window, (b) bumps the epoch
(resplit), or (c) is covered by the stamp-before-proof rule. Check and record in
`PLAN_NOTES.md`: `rebuild_txn_*` begin/commit/abort (invalidate-then-rename),
`kfcache_resplit_locked`, `slotcask_compact_kf`, `slotcask_compact_segs_ex`,
vacuum/reindex, truncate, restore install, drop-object runtime and
`drop_recover_all`, reshard commit, `slotcask_registry_invalidate`,
`warmup_kf_task_fn`, grep for wrlock/unlock pairing mismatches (wrlock released via
`objlock_rdunlock`, or `objlock_wrunlock` without a successful wrlock), in-process
tests that replace kf/seg files without objlock (`rm -rf` + recreate under the
shared `ShardDb`; they relied on `stat`), startup recovery (`recover_transaction_layout`,
`bmfix_recover_all`; caches cold, expected safe), and the direct acquire paths'
reliance on registry invalidate dropping SlotRefs. Any production path fitting none: halt. In-process tests that replace files without
objlock are not a halt: the executor wraps them in an objlock cycle (as the staleness
tests) and lists them in `PLAN_NOTES.md`.

### Task 1 (bench, user runs)
Add `src/bench/bench_bulk_update.c` (`bench-bulk-update`): object with btree on
two fields, 16 splits, bulk-insert N, then timed bulk-update and bulk-delete in
10k chunks, µs/op. Executor only builds it and smoke-runs at tiny N for
correctness; baseline and A/B are run by the user via `scripts/bench-ab.py`.

### Task 2 (tests first)
Add `src/test/cases/test_cache_identity_epoch.c` with the five cases above, plus
the `#ifdef TEST_BUILD` stat counter and the `slotcask_test_bump_identity_epoch()`
hook (compile first; cases fail for the right reason before Task 3). Wrap the
two staleness tests' rename-and-reacquire in an objlock wrlock/wrunlock as decided;
`epoch-bump-evicts` covers the bump mechanism via the test hook.

### Task 3 (implement)
- `shard_db_internal.h`: `_Atomic uint64_t identity_epoch` in both entry structs;
  declare `g_cache_identity_epoch`, `g_objlock_excl_active`.
- `slotcask.c`: warm-hit skip logic exactly as Logical flow steps 3–4, in
  `kfcache_acquire_ex` and `segcache_acquire`; stamp at every install/re-probe
  using the pre-open epoch; resplit Phase D bumps the epoch after the rename
  and before the entry refresh; resplit `fstat`-failure (dev/ino 0) leaves the
  stamp at 0 so the next hit re-stats.
- `objlock.c`: in `objlock_wrlock` (on success) and `objlock_wrunlock` (before
  `pthread_rwlock_unlock`): `fetch_add` epoch seq_cst; counter inc/dec.
  Memory order: warm-hit loads acquire.

### Task 4 (verify)
Full suite (`run-all --jobs 8`). Blind Opus review before sanitizers. Then
ASan+UBSan (`--jobs 6`) and TSan (`--jobs 3`), **three consecutive runs of each**
(atomics and shared cache state). Changelog entry under Unreleased. The user then
runs the A/B; revert if <5 %.

### Edge cases
- u64 epoch wrap: unreachable. Counter underflow: dec only after a successful
  inc, paired in `objlock_wrlock`/`objlock_wrunlock`.
- Several exclusive holders on different objects: counter handles overlap.
- If a plan assumption about the code is wrong write `PLAN_NOTES.md` and halt;
  uncovered decision: stop and ask.
