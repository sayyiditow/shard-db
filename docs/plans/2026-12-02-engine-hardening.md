# Engine hardening slice: ENG-9, 10, 12, 13, 15 (and 11)

Branch `fix/engine-hardening` (from `main` 08f4077, after PR #405). Follow-up
to `docs/plans/2026-12-01-audit-engine-fixes.md` decision D7. All items are
minor/latent: none is reachable on a default production path today; each is a
hardening of a limit or an ordering gate.

## Brief

**Problem and root cause.** Five engine edges rely on an unstated assumption:
(9) `bulk_criteria_append` doubles an `int cap`, which wraps for a very large
`QUERY_BUFFER_MB`; (10) aggregate hash-table head arrays (`AggCtx.ht`, 8 B per
slot) sit outside the `QUERY_BUFFER_MB` accounting that charges only bucket
contents (about 6% of bucket bytes, 12% transiently during a resize: a small
overrun, not 128 MB); (12) `slotcask_pregrow_worker` resplits a kf shard
without running `kf_shard_marker_gate`, unlike every other writer; (13) kf
growth is uncapped (`kf_max_slots()` returns `SIZE_MAX`) while slot values
are `uint32_t` in markers (`KfMarkerSlot.kf_slot`), scan callbacks, the
bitmap header (`BmHeader.slots`, on-disk) and `bm_set/clear/test`, with
`UINT32_MAX` as the marker INSERT sentinel; a shard past 2^32 slots would
truncate slot numbers (a non-bitmap shard: replay repoints the wrong slot).
Bitmap shards are currently refused above 2^31-1 by `kf_bmfix_prepare`
(`EOVERFLOW`) only after `kfcache_resplit_locked` has built a multi-GiB `.new`
keyfile, retried on a 5 s back-off forever; and `bm_open` takes `int slots`
(plus `(int)` casts in `index.c`), which is negative at 2^31;
(15) the
single-window commit `bulk_commit_one_kf_window` calls `commit_done` /
`release_window` only for upsert hooks, never delete hooks. That function is
the production single-write engine (`window_cap == 1`), not a test-only
path; only the window>1 callers (`slotcask_bulk_upsert_in_kfshard` /
`slotcask_bulk_delete_in_kfshard`) are test-only.

**Logical flow.**
1. T1 (ENG-9): an overflow-checked capacity helper bounded by `INT_MAX`;
   overflow sets `budget_exceeded`. `count`/`cap`/`limit` stay `int`.
2. T2 (ENG-10): head arrays are charged to `shared_buffer_bytes` at lazy
   init, resize and the Phase-3 main-table allocation; over budget sets
   `budget_exceeded`.
3. T3 (ENG-12): `slotcask_pregrow_worker` runs `kf_shard_marker_gate` first
   and skips the resplit if it fails.
4. T4 (ENG-13): production `kf_max_slots()` = 2^31 slots; the cap is enforced
   centrally at the top of `kfcache_resplit_locked`, before any allocation; the request path refuses with a
   `cap_reached` flag and an operator message ("increase splits"); new-key single
   inserts at the cap are refused at 75% load like bulk (D6).
5. T5 (ENG-15): delete-hook terminal routes in `bulk_commit_one_kf_window`;
   ENG-11 and the window>1 gaps documented as test-only.

**Decisions.**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| D1 | ENG-13: cap kf growth at **2^31** slots (about 1.6 billion records per shard at 75%, 48 GiB keyfile; at the minimum 8 splits about 12.9 billion records per object). Reverses the 2026-10-07 "uncapped" decision to a ceiling that exists only for correctness. Consequence: at the cap every request-path bulk write (insert or update) that touches the shard is refused until a reshard, because the stage counts every upsert record as new (refusal begins once `total + n >= 75%` of the cap); new-key single inserts are also refused at >= 75% load (D6); updates of existing keys and marker replay continue (replay may fill toward 100%); a delete-heavy shard clears via same-cap compaction (`vacuum`), since `total` counts tombstones | Widen slot numbers to 64-bit everywhere; leave as a documented limit | 2^31 is the largest power of two that fits every 32-bit slot value (header `slots`, marker, callbacks) without a format change; 2^32 would need a bitmap header format bump and a sentinel change (separate slice). Unreachable at normal sizing (auto-reshard widens splits first). Human accepted 2^31 / 12.9B at min splits on 2026-12-02 | DEFAULT (human accepted 2^31 on 2026-12-02) |
| D2 | ENG-10: a failed charge sets `budget_exceeded` (query aborts with the existing buffer-exceeded error) | Skip the resize | Matches bucket charging | DEFAULT |
| D3 | ENG-11 and the window>1 abandoned-reservation gap: only test callers reach them. Fix just the delete-hook routes (T5) and document the rest | (a) fix them; (b) remove window>1 entry points and port tests | (b) cannot delete `bulk_commit_one_kf_window` itself: production single writes use it | DEFAULT (human chose option c on 2026-12-02) |
| D4 | ENG-9 test: pure helper unit test | Real 2^31-entry append | Needs ~170 GB; the red proof is the helper (compile-red on base) | DEFAULT |
| D5 | ENG-13 cap enforced in `kfcache_resplit_locked` (all five resplit callers), NOT in `kf_put_new` | Refuse in `kf_put_new` | `kf_put_new` is only called by KFM2 marker replay; refusing there would make a durable marker non-converging. Replay may fill the table to 100% | DEFAULT |
| D6 | At the cap, refuse NEW-key single inserts under the same rule bulk already uses: when the insert would take the shard to >= 75% load and the resplit is refused by the cap, return the cap failure (same `W_SHARD_FULL` text) instead of ignoring the refused resplit and filling toward 100% (where probing degrades: about 5,000 probes per miss at 99%, a full 2^31-slot scan under the kf lock at 100%). Updates of existing keys and marker replay stay exempt | Document that single inserts keep filling past 75% at the cap | Consistent with the request-path stage rule (`projected * 4 >= cap * 3`); one check in `kf_plan_window_insert_slot` where the resplit result is currently ignored, plus one test. Reachable only with auto-reshard off and splits never raised | DEFAULT (human chose 75% like bulk on 2026-12-02) |

**Blast radius.** No wire framing, on-disk or marker change. Observable at
extremes only: a query whose head arrays push it over budget aborts with the
existing buffer-exceeded error (T2); at 2^31 slots a shard refuses
request-path writes with a clear error (T4); bitmap objects at 2^30 can now
grow to 2^31 (guard relaxed, `bm_open` widened; no on-disk change) and are
refused cleanly beyond it, instead of a doomed rebuild retried forever;
delete hooks now get terminal callbacks in the single-window path, a no-op in
production because `slotcask_delete_with_hooks` sets only `abort_window` (T5).
Consumers: `bulk_criteria_append` (`query.c`, `query_bulk.c`); `agg_ht_*`
private to `query_aggregate.c`; `kf_max_slots()` (stage, pregrow,
`kf_plan_window_insert_slot`, resplit); `slotcask_pregrow_kf` (tests only).
Not breaking.

**Test strategy.**
- T1: helper unit test (compile-red on base) incl. `INT_MAX` boundary.
- T2: TEST_BUILD wrapper builds a minimal ctx with a counter; asserts the counter includes `ht_cap * 8` after lazy init and after each resize, and that a limit between "buckets only" and "buckets plus table" yields `budget_exceeded`. Red on base (counter excludes the table).
- T3: retained marker whose gate fails; `slotcask_pregrow_kf`; capacity unchanged (red on base). Converging-marker case is a guard (green on base too).
- T4: a TEST_BUILD wrapper `slotcask_test_resplit(db, shard, new_cap)` refuses `new_cap > kf_max_slots()` with the lowered seam (red on base); request-path bulk insert at the seam cap fails with the "increase splits" text; single update on that shard succeeds; marker replay at the cap still converges.
- T4 (D6): at the seam cap a new-key single insert at >= 75% load fails with the text, a single update succeeds, an insert below 75% succeeds (red on base).
- T5: delete hooks through the single-window path: success -> `commit_done` once; sticky K failure -> `release_window` once (red on base).

**Out of scope.** 64-bit slot widening; removing window>1 entry points;
marker format; the per-query-mode audit.

**Review log.** Round 1 (fresh Opus, full): 2 blockers (silent-damage: 2^32 cap truncates in `bm_slotmap_prepare`; `cap` widening vs `int count` out-of-bounds write), 5 majors incl. 2 silent-damage (unaccounted Phase-3 `ht` allocation; refusal in `kf_put_new` breaks marker replay), 7 minors; all folded in above. Round 2 (fresh Opus, delta): 1 blocker (existing `kf_bmfix_prepare` EOVERFLOW guard at 2^31-1 and `int` casts contradict a 2^31 cap; resolved by relaxing the guard and widening `bm_open`, not by lowering the cap), majors X2 (ENOSPC is also real disk-full: dedicated flag), X3 (name the carrier and the update text path), X4 (static `kfcache_resplit_locked` needs a TEST_BUILD wrapper), X5 (T3 must assert the marker shard), plus minors; all folded in. Round 3 (fresh Opus, delta): converged (0 blockers, 0 silent-damage majors); clarity majors M1 (stale 2^30 test/title), M2 (doc/comment site list), M3 (shard-full latency regime: now D6, NEEDS YOU) and minors m1-m8 folded in. Round 4 (fresh Opus, delta, covering D6): converged (0 blockers, 0 silent-damage majors); clarity majors M1 (existing `test_bulk_stage_ungrown_seam` goes red; listed, log line named), M2 (single-write carrier: `KF_ECAP` errno + `cap_reached` rec field), M3 (D1 and "Known behaviour" contradicted D6; rewritten) and minors m1-m6 (accepted abandoned payload, shared predicate, no `nreserved` gating, rebuild path noted, "vacuum or increase splits" text, D6 fixture) folded in without a further round (clarity-only). Ready for approval.

## Plan

### Execution rules
Branch `fix/engine-hardening` (exists). Tasks in order. Build
`SKIP_TESTS=1 ./build.sh`; run `./build/bin/shard-db-test run <case>` per
task, then the full suite once (`run-all --jobs 8`, then `rm -rf
/tmp/shard-db-*`). Leave work uncommitted. No sanitizer run until the human
says the review is clean (then ASan+UBSan x3 `--jobs 6`, TSan x3 `--jobs 3`
per `AGENTS.md`). If the plan's assumption about the code is wrong, write
`PLAN_NOTES.md` and halt. If a decision is not covered, stop and ask.

### Task 1: ENG-9 criteria capacity overflow
- File/symbol: `src/db/query.c` `bulk_criteria_append`; `BulkCriteriaCtx` in
  `query_internal.h` keeps `_Atomic int count; int cap; int limit` unchanged
  (`count++` and downstream `int` consumers in `query_bulk.c` depend on int).
- Add non-static `int bulk_criteria_next_cap(int cap, int *out)` in
  `query.c`, declared in `query_internal.h` (definition prefixed `#ifndef TEST_BUILD` / `static` / `#endif`, prototype in
  `query_internal.h` under `#ifdef TEST_BUILD`): returns -1 if `cap > INT_MAX / 2`; else 0 with `*out = cap ? cap*2
  : 1024`. Use it in place of `int new_cap = ... * 2`; on -1 set
  `bc->budget_exceeded = 1`, unlock, free `k`, return 1.
- Compare types stay `int` vs `int`: no `-Wsign-compare` warnings.
- Test first: `test_bulk_criteria_cap_overflow.c`: -1 for `INT_MAX/2 + 1` and
  `INT_MAX`; 0 and 1024 for 0; 2048 for 1024; boundary `INT_MAX/2` -> 0. Red on
  base by compile failure (symbol missing), by design (D4); it does not drive
  `bulk_criteria_append` itself.

### Task 2: ENG-10 aggregate head-array accounting
- File/symbols: `src/db/query_aggregate.c` `agg_ht_lazy_init`,
  `agg_ht_resize`, and the Phase-3 main-table allocation (`ctx.ht =
  calloc(new_cap, sizeof(AggBucket *))` in the partition merge, plus its
  `free(pc->ht)` of partition tables).
- Charge `AGG_HT_INIT * sizeof(AggBucket *)` at lazy init and `(new_cap -
  ht_cap) * sizeof(AggBucket *)` at resize, and `new_cap * sizeof(AggBucket
  *)` at the Phase-3 allocation, to `*ctx->shared_buffer_bytes` when non-NULL,
  with the `atomic_fetch_add` + compare to `g_query_buffer_max_bytes` + refund
  pattern of `agg_find_or_create`. Over budget: refund, `ctx->budget_exceeded
  = 1`, return -1 (lazy init); at the Phase-3 inline allocation set `aborted = 1; budget_exceeded = 1` and refund (inline code in the partition merge, not a function) / table unchanged AND
  `budget_exceeded = 1` (resize; D2). Partition head arrays freed at the
  merge (`free(pc->ht)`) are refunded by `pc->ht_cap * sizeof(AggBucket *)`
  so the merged main table is not double counted; no other refunds on free.
- `agg_find_or_create`'s lazy-init failure log says "(OOM)": change to
  "(OOM or query buffer cap)".
- The Phase-3 charge is taken while partition head arrays are still charged (the true peak), so borderline queries may now abort: intended, state in the changelog.
- Test first: TEST_BUILD wrapper `agg_test_ht_charge(size_t nslots,
  _Atomic size_t *counter, size_t limit)` in `query_aggregate.c` (declared
  under `TEST_BUILD`) builds a minimal `AggCtx`, runs lazy init then resizes
  to `nslots`, returns 0 or -1, leaves the counter, reports its local `budget_exceeded` through an out-param, and saves/restores `g_query_buffer_max_bytes` around `limit`. Test
  `test_agg_ht_budget.c`: counter after init == 256*8; after growth to 4096
  == 4096*8; with `limit` = 4096*8 - 1 the call returns -1 with
  `budget_exceeded` set. Red on base (counter stays 0).

### Task 3: ENG-12 pregrow gate
- File/symbol: `src/db/slotcask.c` `slotcask_pregrow_worker`.
- After the successful `kfcache_acquire`, call `kf_shard_marker_gate(
  a->kf_shard_id, &kh, a->db->data_dir)` (handle is writer-acquired and the
  writer gate is held); if nonzero, skip the resplit loop (release, unlock,
  return); no extra ERROR log (the gate logs).
- Test first: `test_pregrow_marker_gate.c`, template
  `test_window_release_routes.c` route 3 (retained marker via the sticky K
  fault knob `g_shard_test_fail_phase = SHARD_TEST_PHASE_K` +
  `g_shard_test_fail_sticky`) so the gate cannot converge; call
  `slotcask_pregrow_kf` with enough records to force a double; assert the
  MARKER shard's capacity is unchanged (route 3's key 4242 is on
  `compute_record_shard(h, 8)`, not necessarily 0: copy `shard0_capacity` from
  `test_kf_uncapped_growth.c` parameterised by shard id) and that at least one
  other shard did grow. Red on base (it resplits). A second case
  with a converging marker grows normally: label it a guard (green on base).

### Task 4: ENG-13 kf growth ceiling at 2^31 slots
- `kf_max_slots()` production value: `(size_t)1 << 31`. Rationale: every slot
  value is `uint32_t` (header `BmHeader.slots`, `KfMarkerSlot.kf_slot`,
  scan callbacks, `bm_set/clear/test`), 2^31 fits all without a format change,
  and the marker sentinel `UINT32_MAX` stays unreachable (max slot 2^31-1).
  Required companion changes (verified: `BmHeader.slots` and
  `bm_stride_for` are `uint32_t`, file sizes are computed in `size_t`):
  (a) relax `kf_bmfix_prepare` (`slotcask.c`, `ctx->new_cap > (size_t)
  (UINT32_MAX / 2)`) to `> (size_t)1 << 31`; (b) change `bm_open` /
  `bm_open_impl` `int slots` to `uint32_t slots` (`bitmap.h`, `bitmap.c`;
  `bm_write_initial` already takes `uint32_t`), and replace `(int)kh.capacity`
  (`index.c` ~2859) and `(int)kf[s].cap` (`index.c` ~4001) with `(uint32_t)`;
  check the other capacity-passing callers (`index.c` ~447, 661, 1194,
  `query_schema.c` ~1054) pass values that are not stored in `int` variables
  upstream, and widen those if so; the reader calls passing 0 are unaffected.
  Update the stale comments: `kf_max_slots`, `kf_plan_window_insert_slot`
  ("production ... SIZE_MAX"), the `slotcask.h` top comment ("No per-shard
  slot ceiling"), and `test_kf_uncapped_growth.c` Part 2 comments.
- Central enforcement: at the top of `kfcache_resplit_locked`, before Phase A
  (no allocation, no 5 s back-off), reject `new_cap > kh->capacity && new_cap > kf_max_slots()` with
  errno `ENOSPC`, return -1 (same-cap rebuilds, i.e. compaction, stay allowed
  even if a shard already exceeds the cap, e.g. under a lowered seam). The early
  refusal must not log at ERROR: `kf_plan_insert_slot` calls it once per
  replayed insert at the cap and ignores the failure. Five callers:
  `slotcask_pregrow_worker`, the stage loop in `slotcask_bulk_stage_shard`,
  `kf_plan_window_insert_slot`, `kf_plan_insert_slot` (replay-only via
  `kf_put_new`) and compaction. Do NOT add a refusal to `kf_put_new` (D5):
  replay fills the table to 100%.
- Operator signal (NOT errno: real disk-full also yields ENOSPC): add
  `int cap_reached` to `ReqShard` and `SlotcaskBulkShardInput`, set only in
  `slotcask_bulk_stage_shard` when the stage fails closed with
  `kh.capacity * 2 > kf_max_slots()` (robust when the lowered test seam is not
  `initial x 2^k`; in production capacity is a power of two so it fires exactly
  at the cap). Copy it from `ReqShard` to `SlotcaskBulkShardInput` in
  `bulk_commit_chain_fold_member` next to `error_no`, for leader and joiners. In `typed_bulk_insert.c`'s result loop
  (after `slotcask_bulk_request_execute`), a failed row of a `cap_reached`
  shard gets a new `W_SHARD_FULL` why (insert) and for updates the row gets
  `error = EIO` plus `why = W_SHARD_FULL` (`bulk_upd_text` prefers `why`);
  append the text to `bulk_why_text[]`; text: `kf shard full: 2^31 slot
  limit reached; vacuum or increase splits (vacuum --splits=N)`. Add it to
  `docs/reference/error-codes.md` by hand (`check-error-docs.sh` scans only
  `{"error":"` literals).
- One rate-limited ERROR log per shard when `cap_reached` is set: claim state
  is a per-shard atomic flag on `KfCacheEntry`, zeroed whenever the entry is
  (re)filled (cache slots are reused across paths by LRU). The existing
  `BULK_STAGE_UNGROWN` ERROR line must be suppressed for `cap_reached`
  refusals (otherwise the new rate limit does nothing).
- Single-insert refusal (D6): in `kf_plan_window_insert_slot`, where the
  inline growth currently reads `total * 4 >= cap * 3 && cap <
  kf_max_slots() && nreserved == 0 && res_clear`, add the cap case: when
  `total * 4 >= cap * 3` and `cap * 2 > kf_max_slots()` (same predicate as
  `cap_reached`) and the record is a NEW key, return a new status
  `KF_PLAN_CAP_REACHED` (distinct from the duplicate-key return 1 and the
  generic -1). Do NOT gate on `nreserved == 0 && res_clear`: every new-key
  plan at the cap is refused (also the test-only window>1 path). Updates of
  existing keys (the call site is inside `if (!s->old_found)`) and
  `kf_plan_insert_slot` (replay) are exempt. The single call site,
  `bulk_plan_window_locked`, currently collapses every non-zero result to
  `r->status = -1`; set `r->cap_reached = 1` there (new `SlotcaskBulkRec`
  field).
- Single-write carrier (D6): `slotcask_upsert_with_hooks` /
  `slotcask_insert_with_hooks` set a dedicated engine-private errno `KF_ECAP`
  (defined in `slotcask.h`, outside the system errno range, e.g. 100000)
  immediately before `return -1` when any record had `cap_reached`;
  `storage.c` `cmd_insert_v2_impl` (the `if (rc != 0)` block after the call)
  maps it to the `kf shard full ...` text, sharing one string constant with
  `W_SHARD_FULL`. Halt and ask if abort hooks clobber errno before the
  return. Not ENOSPC (real disk-full).
- D6 test fixture: seam (64, 64) with splits 8; put at least 48 records into
  one kf shard by single inserts below 75%; choose the new key with
  `compute_record_shard`. Test: at the seam cap with the shard at >= 75%, a
  single new-key insert fails with the text, a single update of an existing
  key succeeds, a single insert below 75% succeeds (red on base: base fills
  to 100%).
- Known behaviour (D1, document it): at the cap, request-path bulk writes
  touching that shard are refused, including pure updates of existing keys;
  new-key single inserts are refused at >= 75% load (D6); updates of existing
  keys continue; marker replay may fill toward 100%; a refused single insert
  still stages (and leaves) one abandoned segment payload until vacuum
  (accepted: a retry loop at the cap grows segment files, unlike the bulk
  refusal which happens before staging); same-splits rebuilds (edit-field,
  add-field, via `slotcask_insert_with_hooks` into the new db) of a shard above
  75% of 2^31 live records now fail (accepted: unreachable at normal sizing;
  reshard to more splits works).
- Docs and comment sites (all must change; DoD docs-sync). Wording
  (human request 2026-12-02): a shard holds at most 2^31 slots, about 1.6
  billion records at the 75% trigger; at the minimum `splits = 8` an object
  holds at most about 12.9 billion records, after which the operator must
  reshard (`vacuum --splits=N`; the ceiling scales as splits x 1.6 billion) or
  use a new object. Sites: `AGENTS.md` (Dynamic growth bullet incl. "inserts
  never refuse for capacity" -> refuse only at the cap); `docs/concepts/
  storage-model.md` ("no per-shard slot cap"); `docs/query-protocol/bulk.md`
  (stage-failure response: add the cap refusal and the new per-record text);
  `docs/concepts/concurrency.md` (BULK_STAGE_UNGROWN causes); `docs/operations/
  tuning.md` ("growth itself never refuses", "Uncapped growth", Recommended
  splits); `docs/getting-started/configuration.md` (`AUTO_RESHARD_ENABLE`
  row, data/kf bullet); `docs/reference/limits.md` ("unbounded ... no capacity
  ceiling" and the stale "Resplit ceiling x 80%" row); `docs/reference/
  error-codes.md`; changelog (flag the new observable per-record error: this
  is a production-visible refusal, not "no change"); comments in `slotcask.h`
  (top comment and "NO ceiling" near line 82), `slotcask.c` (seam comment near
  161, radix-sort "growth is uncapped" near 7598, the `slotcask_bulk_stage_
  shard` F2 "Reachable when" list), `test_kf_uncapped_growth.c` Part 2.
- `bm_walk` (`bitmap.c`) counts in `int n`: change to `uint32_t` (a capped
  shard filled to 100% with one bitmap value reaches n = 2^31, signed
  overflow). Callers ignore the return value.
- Existing test that goes red and must be updated: `test_bulk_stage_ungrown.c`
  `test_bulk_stage_ungrown_seam` (seam (64,64): `cap_reached` suppresses the
  `BULK_STAGE_UNGROWN` ERROR line); assert instead the new rate-limited cap
  log line `KF_SHARD_CAP path=%s cap=%zu` (name fixed so tests can grep it)
  and the per-record `increase splits` text; this case can host test (2).
  Fix its stale "uncapped tier" comment/message (seam value 0 now means 2^31).
- Tests first: (1) `test_kf_resplit_cap.c` via TEST_BUILD wrapper
  `slotcask_test_resplit(db, shard, new_cap)`: with the seam lowered, growth
  past the cap returns -1/ENOSPC before Phase A (no `.new` file) (red on
  base); (2) request-path bulk insert and bulk update at the seam cap fail per
  record with text containing `increase splits`; single `update` of an
  existing key on that shard succeeds; (3) marker replay at the cap converges;
  (4) guard via TEST_BUILD accessor `slotcask_test_default_max_slots()`
  (bypasses the seam) asserts `(size_t)1 << 31`; (5) a bitmap-indexed object at the
  seam cap refuses cleanly with no `.new` file; (6) a TEST_BUILD predicate
  for the `kf_bmfix_prepare` bound asserts 2^31 allowed and 2^31+1 refused
  (red on base); (7) guard: `bm_open` writer with `slots = 1u << 31` on a
  non-bool bitmap (n_values 0, tiny sparse file; needs `g_bm_cache`
  initialised) round-trips the header and stride arithmetic. Tests (2) must
  choose seam = initial x 2^k.

### Task 5: ENG-15 delete-hook terminal routes (D3 option c)
- File/symbol: `src/db/slotcask.c` `bulk_commit_one_kf_window` `out:`.
- Add `else if (dopt && dopt->commit_done) ...` (rc == 0, published) and
  `else if (dopt && dopt->release_window) ...` (failure, published)
  alongside the upsert routes; confirm both fields exist on
  `SlotcaskBulkDeleteOpts`. Source `dopt` the same way as today
  (`shard->delete_opts`; the prepare hook is read from `txn->delete_opts`;
  equal for every current caller, note it in a comment). Production effect is
  nil (`slotcask_delete_with_hooks` sets only `abort_window`).
- Comment above the function: it is the production single-write engine; the
  window>1 reachable gaps (ENG-11 resplit guard ignoring earlier update
  records; ENG-15 no durable abandoned-reservation tombstoning) are exercised
  only by `slotcask_bulk_upsert_in_kfshard` / `slotcask_bulk_delete_in_kfshard`
  test callers.
- Test first: `test_legacy_window_delete_terminal_hooks.c`, template
  `test_window_release_routes.c` (`RouteCounts`, `route_db_open`, sticky K
  knob). Seed records first (else `nactive == 0` and abort runs), set both
  `prepare_window` and `apply_window`, clear the retained marker between
  cases. Success -> commit_done once; sticky-K failure -> release_window once.
  Red on base.

### Docs and changelog
`docs/reference/changelog.md` entry; `docs/reference/limits.md` for T4;
`AGENTS.md` Dynamic growth bullet for T4.

### Definition of done
Full suite green fresh, no new warnings, uncommitted diff reviewed, docs
synced, sanitizer gate only after the review is clean.
