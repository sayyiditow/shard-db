# Keyfile header counters: exact after any interrupted or failed commit window

Status: revision 3, review converged (3 rounds), awaiting human approval. No engine code changed. Branch `fix/kf-counter-drift`.

## Brief

**Problem and root cause.** Each kf shard header holds two derived counters, `total`
(slots with flag 1 or 2) and `deleted` (flag 2); `live = total - deleted` feeds `count`,
the find-total hint, the 75 % growth trigger and reshard sizing. A commit window writes
the slot and then books the counters as two further stores to a different page (page 0).
Two things can leave them off by one per event, permanently, until the next resplit or
vacuum recomputes them:

1. **A counter `pwrite` fails after the slot `pwrite` succeeded** (the #439 limitation).
   The error is parked, the K sync fails, the marker stays, and forward replay re-runs K.
   `kf_commit_planned_slot` sees the slot already published (identity guard) and books
   nothing, so `total` stays short. `kf_write_tombstone_at_slot` and
   `kf_tombstone_at_slot` behave the same.
2. **Torn writeback in a crash window** (pre-dates #439, documented in the replay
   comment "Header counts (known, accepted)"): the kernel wrote back the slot page but not
   page 0 (short), or page 0 but not the slot (the mirror case, which double-counts on
   replay).

The invariant that is violated: the counters equal what a scan of the slots would give.
Booking is an increment, so it cannot be made retry-safe without knowing whether the
previous attempt booked.

**Logical flow (after).** (Revision 1's "every failure retains the marker and reaches the
replay gate" was wrong: review round 1 showed the single-write and deferred-bulk paths
re-run K in-process and clear the marker, and unpublished windows have no marker at all.)
1. New `kf_recount_header_locked(kh)`: under the shard writer gate (startup sweep: startup exclusivity, no gate) and kf wrlock, scan
   `kh->capacity` slots, `total` = flag 1 or 2, `deleted` = flag 2 (any other flag value:
   fail closed, -1, `EUCLEAN`); if the header differs, `LOG_WARN` (old/new), store both
   counters and make page 0 durable (`kfcache_sync_slots_locked(kh, NULL, 0, 1)`). If it
   matches: no write, no sync.
2. **Replay trigger (crash and torn writeback).** Both marker replay drivers call it once per
   call/shard group, after the first marker is read OK (`kfm2_read_batch_marker` == 0, not
   the `== 1` skip) and before its first `kf_marker_replay_entry_locked`:
   `kf_batch_marker_gate_refs` and `marker_recovery_sweep_object` (the latter also runs live
   for the conditional-writes F2 guard, so that path pays the scan too).
3. **Failure trigger (runtime), recount where the failure happens.** `kf_pwrite_at` bumps an
   unsigned thread-local `tls_kf_pwrite_fail_seq` on every failure (also in the TEST_BUILD
   early return). Two sites snapshot it **at function entry** and compare with `!=` before
   returning; when it changed they call `kf_recount_header_locked` while still holding the
   shard writer gate and kf wrlock: (a) `bulk_commit_one_kf_window` (single writes and the
   monolithic path), snapshot at entry, recount at the end of the function (success or
   failure path, before the handle is released); (b) `bulk_commit_chain_run` (deferred
   bulk), snapshot at entry (before the P flush and the publish loop, so publish-phase
   failures such as `bulk_tombstone_abandoned_durable_locked` count), recount after
   `bulk_commit_chain_flush_commit`, acquiring the shard writer handle as
   `bulk_commit_chain_flush_kf` does. `bulk_resolve_unpublished_reservations_locked` runs
   inside a chain on the same thread, so it needs no site of its own. A failed recount at
   these sites is logged and returns without failing the request. No per-entry state, so
   no eviction loss. A recount while a failed window's marker is retained is safe: it counts
   the slots as they are, and the later replay recounts again before it books.
4. Nothing else changes on the hot path (one thread-local load and compare per window). No
   on-disk format, wire or lock change.

Why this is exact. After a recount the counters equal the scan for the shard's current
slots, and no window of this shard is mid-flight (the writer gate is held and every window
has finished or stopped). Every replay branch then books correctly: empty slot `total+1`;
reused tombstone `deleted-1`; already-published slot nothing; delete `deleted+1` only on a
verified live slot. The mirror case and legacy unbooked tombstones are also healed.

**Accepted residuals (bounded, healed by the next resplit or vacuum):** (1) a failed recount at a runtime site after the window converged and cleared its marker (two faults in one request; logged); (2) a gate or sweep replay whose own counter pwrite fails: the write is refused and the marker kept, so `count` stays off until the next writer or startup replays it (which recounts first); (3) a crash in a window
that never published a marker (abandoned-reservation tombstones in an unpublished window)
with torn writeback of page 0 only; at most the slots of that one window (residual 3).

Cost. A scan is O(capacity) of one shard under its writer lock: about 0.1 to 2.4 GB of
mmap reads at 1 to 100 M slots, up to ~51 GB at the 2^31-slot growth ceiling. It runs
only after a marker replay or a failed K pwrite (on the failing request). The WARN line includes the elapsed time.

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Recount (full shard scan) at marker replay and, after a failed K pwrite, at the failing request itself | (a) fold counters into the slot write: impossible, different pages, header has no spare room without a format change; (b) write counters first: a failed slot write double-books on retry; (c) book counters in the marker/replay protocol: marker format change; (d) status quo, doc only; (e) recount lazily at the next writer's gate via an in-memory flag: wrong count for an unbounded time and lost on cache eviction | Exact when the request returns (except residuals 1 and 2), no per-entry state, hot path unchanged | **NEEDS YOU** |
| Pay O(capacity) of one shard under its writer lock, only after replay or a failed pwrite | Bound the scan to the window's slots: cannot be exact without knowing prior booking | Rare event; correctness over latency | **NEEDS YOU** |
| Accept the residual above | A persisted dirty flag (format change) or a recount of every shard after an unclean start | One window, needs a coincident crash | **NEEDS YOU** |
| Failure detection by a thread-local sequence snapshotted per function | Per-entry atomic flag | Nothing to lose on eviction; thread-local is enough because windows run on one thread under the gate | DEFAULT |
| Do not merge the `total`/`deleted` stores into one `pwrite` | Merge | Does not remove the window; recount makes it moot | DEFAULT |
| Correct the "Header counts (known, accepted)" replay comment | Leave | It would be false | DEFAULT |

**Blast radius.** Internal: `slotcask.c` (gate, sweep, `kf_pwrite_at`, two failure sites, one new static function,
the replay comment), `kf_pwrite_at` and the three failure sites, one TEST_BUILD fault-injection extension. No wire, on-disk,
config or API change. Not breaking. Behaviour change: after a failed or interrupted
commit window the shard's counters are exact, so `count` may move by the drift (down or
up by the number of events), which is the point.

**Test strategy.** Each case must fail on base for the stated reason.
- `recount-short-total`: slot published, `total` short, marker planted; gate replay: counters equal a scan.
- `recount-mirror-double`: header booked, slot not; replay: exact (base double counts).
- `recount-delete-tombstone`: slot tombstoned, `deleted` unbooked; delete replay: exact.
- `recount-marker-present-exact` (guard test, passes on base too): marker present, header already exact: recount runs, header-write counter stays 0.
- `recount-startup-sweep`: the short-total case through `marker_recovery_sweep_object`.
- `recount-single-insert-counter-fail` (in-process, thread-local hook): single insert with the counter `pwrite` failing; the inline replay converges and clears the marker (insert returns success); `count` is exact immediately on return (no further write). Same for a single delete (`deleted`).
- `recount-deferred-bulk-retry`: deferred bulk request, first finalize fails on the counter `pwrite`, retry converges; `count` exact on return.
- `recount-unpublished-window`: all-rejected window, counter `pwrite` fails during reservation tombstoning (slot tombstoned and `deleted` booked but `total` not, live off by 1); `holes_unresolved` fails the chain; `count` exact on return.
- `recount-abandoned-durable-counter-fail`: a publishing deferred window with an abandoned reservation (a `pre_commit` hook rejects one NEW record) and `fail_nth(2)` on the first `kf_write_tombstone_at_slot`; `bulk_resolve_unpublished_reservations_locked` then rewrites it with prior_flag 2 and books nothing; `count` exact on return (fails on base).
- `recount-bad-flag`: a slot flag outside 0..2: recount fails closed, replay not started, marker kept.
- Mechanics: the deferred case uses a single-shard input with no concurrent requests (finalize runs on the caller's thread, so the thread-local sequence and hook apply); each test asserts `count` on return, never after another write.
- Hook: extend the existing `slotcask_test_kf_pwrite_fail_next(err)` with `slotcask_test_kf_pwrite_fail_nth(n, err)` (thread-local; counts `kf_pwrite_at` calls from now: fresh insert 1=slot 2=total; tombstone reuse 2=deleted; `kf_tombstone_at_slot` 1=flag byte 2=deleted; `kf_repoint` 1; `kf_write_tombstone_at_slot` 1=slot 2=total 3=deleted). All injection cases run in-process (the hook is thread-local; no daemon).
- Grep the tests that plant counters with `slotcask_test_set_kf_total` (resplit, saturation, uncapped growth, auto-reshard): none may retain a marker or fail a pwrite, else the recount would repair their planted values.
- Existing kf pwrite, marker replay, durability, bitmap, resplit suites stay green; full suite; blind Opus review of the raw diff; then ASan+UBSan `--jobs 6` and TSan `--jobs 3`, three runs each (replay under locks, new thread-local).
- Perf: none claimed (hot path unchanged), so no A/B.

**Out of scope.** Changing how counters are booked on the hot path, merging the two
counter stores, a persisted dirty flag (format change), recount outside replay (resplit
and vacuum already recompute), the btree and C5 items.

**Review log.** Round 1 (Opus, full): 2 silent-damage blockers (in-process K re-run clears the marker, so the replay gate is never reached; unpublished windows book counters with no marker), 1 silent-damage major (tests did not cover either), clarity majors (test hook spec, fail-closed on bad flag, recount placement and the live sweep caller), minors (`kf_put_new` is replay-only, 2^31 ceiling cost, marker-present noop test, tests planting counters). All addressed in revision 2. Round 2 (Opus, delta): 0 blockers, 0 silent-damage majors; 2 clarity majors (add the recount-at-failure-site alternative to the decision table as NEEDS YOU, with residual (iii); `bulk_resolve_unpublished_reservations_locked` has no re-entry) and 8 minors fixed in place. Converged. Round 3 (Opus, delta, after the human chose recount-at-failure): 0 blockers; 1 silent-damage major (snapshot location unspecified; publish-phase abandoned-tombstone failure missed) fixed in place by naming snapshot-at-entry and adding `recount-abandoned-durable-counter-fail`, which only changes the snapshot location and adds a test, so no further round; site (c) dropped as redundant; 5 minors fixed (residuals listed, parked-error rule, stale wording, drift arithmetic, exactness qualifier). Converged.

## Plan

### Task 0 (diagnostic, halt on mismatch)
Record in `PLAN_NOTES.md`: (a) the exact paths that re-run K in-process (`bulk_replay_window_forward_locked`, the deferred finalize retry; `bulk_resolve_unpublished_reservations_locked` has no re-entry: on failure it sets `holes_unresolved`) and that they all hold the shard writer gate + wrlock; (b) every writer reaches `kf_shard_marker_gate` or `kf_batch_marker_gate_refs` before planning (list the entry points; `kf_put_new` is replay-only); (c) at each of the two failure sites the writer gate and kf wrlock are held and no window of the shard is mid-flight; (d) no other production code books counters (vacuum, resplit and compaction recompute and are exempt). A writer that skips the gate: halt, it needs its own trigger.

### Task 1 (tests first)
Add `src/test/cases/test_kf_counter_recount.c` with the cases above, the `slotcask_test_kf_pwrite_fail_nth` hook and a TEST_BUILD recount counter (recounts run, header writes done).

### Task 2 (implement)
- `slotcask.c`: `kf_recount_header_locked` as in Logical flow 1 (requires `kh->writer` and a valid header; invalid magic/capacity 0: return -1, caller fails closed). `tls_kf_pwrite_fail_seq` bumped in `kf_pwrite_at` (including the TEST_BUILD early return); a helper `kf_recount_if_pwrite_failed(kh, seq0)` used by the two sites in Logical flow 3. Replay: in `kf_batch_marker_gate_refs`, after the first marker read OK (`mrc == 0`, not the `== 1` skip) recount once per call, before its first `kf_marker_replay_entry_locked`; in `marker_recovery_sweep_object` once per shard group likewise. A bad flag value or invalid header fails closed with the marker retained: vacuum skips a shard with pending markers, so the operator remedy is `reindex`/restore from backup; add an entry to `docs/reference/error-codes.md`.
- Update the "Header counts (known, accepted)" comment, `docs/concepts/storage-model.md` (counters section) and the changelog.
- Memory: scan reads plain flag bytes under the wrlock; the sequence is thread-local, no new atomics.

### Task 3 (verify)
Full suite (`run-all --jobs 8`); blind Opus review of the raw diff; then ASan+UBSan
(`--jobs 6`) and TSan (`--jobs 3`), three runs each; changelog under Unreleased.

### Edge cases
- Recount found no drift: no write, no sync, no log. Bad flag value: fail closed.
- `kf_recount_header_locked` calls `kfcache_sync_slots_locked(kh, NULL, 0, 1)` (or `kf_pwrite_take_err()`) on every return path after any counter store, including a failed store, so its own parked error never leaks into a later sync. Recount sync or pwrite failure: return -1 (replay sites: marker kept; runtime sites: logged, see residual 1).
- Concurrent lock-free header readers (`slotcask_sum_kf_totals`): see an intermediate
  value for the duration of two stores, as with every window today.
- A second marker for the same shard in the same gate call: no second scan needed
  (counters stay exact while replay books deltas); recount runs once per call.
- If a plan assumption about the code is wrong write `PLAN_NOTES.md` and halt; an
  uncovered decision: stop and ask.
