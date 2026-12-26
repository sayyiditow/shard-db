# Bulk write budget accounting and trivial duplicate-copy removal

## Brief

**Problem and root cause.** The per-request `QUERY_BUFFER_MB` budget (`BulkMemory`, `bulk_take`/`bulk_release` in
src/db/typed_bulk_insert.c) is the only guard against a huge bulk write exhausting RAM, and it is wrong in both
directions. Over-charging: `bulk_add` charges the **full new capacity** of the row array on every doubling and never
refunds the old one (4.03 GB charged for a 2.0 GB array at 10M rows); the same bug is in `bulk_track_key` and
`bulk_ifmap_parse`; the JSON body is charged twice (`typed_bulk_command` takes `len+1`, then `bulk_copy_b` takes
`len+1` again); `dseen`, `uuids`, name charges and rejected-row charges are never released. This is why a single
10M-row JSON bulk-insert is refused at `QUERY_BUFFER_MB=7500` (charge reaches 7.79 GB, the next doubling adds
2.0 GB). Under-charging: slotcask's per-record state (`SlotcaskBulkState` per record plus the `res_map`) is never charged. Separately, two per-row copies
are carried to the end of the request although nothing reads them again (the JSON body copy and each row's value
JSON copy).

**Logical flow (what changes, in order).**
1. Row/key/ifmap arrays charge only the growth delta (`(cap-old)*size`), matching `bulk_drop_ord`.
2. The JSON body is charged once (and, if the diagnostic allows, not copied at all).
3. After a successful prebuild, each row's value-JSON copy is freed and its charge released.
4. Leaked charges are released (`dseen`, `uuids`, replaced auto-keys, rejected rows, member names).
5. Slotcask skips its `res_map` for delete inputs (never consulted).
6. (If the human agrees, see decision 3) typed bulk charges a computed estimate (`st` + `res_map`) for slotcask
   per-record state around the commit, so the budget reflects real memory.
7. A TEST_BUILD high-water hook proves the budget numbers.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Delta charge on every growing array (rows, keys, ifm) | pre-size arrays exactly | one-line, zero risk; pre-sizing is a separate plan (needs span scan and CSV line count) | DEFAULT |
| Drop the JSON body copy in `typed_bulk_command` only if Task 0 proves `data[len]==0`, read-only, and outlives `b` for every caller; otherwise keep the copy and fix only the double charge | always keep copy | saves ~1.7 GB at 10M; correctness depends on caller contract | DEFAULT (gated by Task 0) |
| Charge slotcask's own per-record state, **computed** by a new `slotcask_bulk_state_bytes(n_in_shard, is_delete)` next to the allocations (`sizeof()` of `SlotcaskBulkState`, `ReqSlotRes` x `pow2(2n)` unless delete, plan entry/slot arrays, locations); NOT the already-charged `SlotcaskBulkRec`+`BulkCell` metadata; NOT `old_buf` (slotcask-diet plan) | flat constant (drifts, overcharges deletes); schema-derived (state is fixed-size structs, schema does not drive it); leave uncharged | honest budget that tracks struct changes; but requests near the limit that succeeded before are refused earlier | **NEEDS YOU** (default: include) |
| Bitmap-op charge (`nactive*nidx*48`) NOT touched here | size by bitmap fields | it is part of the index-staging redesign (different plan) | DEFAULT |
| bulk-delete (no budget at all), criteria-update 2x budget, pre-sizing, struct slimming, slotcask diet, index staging, chunked pipeline | include | each is its own design; listed in the audit | out of scope |

**Blast radius.** Internal to src/db/typed_bulk_insert.c, one site in src/db/slotcask.c (`res_map` for deletes), and
the test hook (src/db/shard_test_ctl.h, test_control.c). No wire/on-disk/config change. Behavior change visible to
operators: requests are refused later (less phantom charge) and, with decision 3, earlier for the slotcask estimate;
changelog note required. Callers of `typed_bulk_command` (insert, update, bulk-update-matched, criteria paths) all
go through the same budget, so every write mode that uses it benefits.

**Test strategy.** Hooks are TEST_BUILD only. `g_shard_test_bulk_mem_hwm` = max `b.memory.used` seen in `bulk_take`;
`g_shard_test_bulk_mem_resident` = `used` read at the one success return that serves the insert response (name it in
PLAN_NOTES.md; the `!b.count`, dry-run and update returns are not measured). Tests assert exact deltas, not "returns to 0" (many request-lifetime charges are intentionally
held until `bulk_free`, which never releases and then `memset`s `b`, so a post-free read is always 0 and proves
nothing).
- All hwm assertions for Tasks 2-5 are measured with Task 7's take disabled or before it: add a TEST_BUILD
  snapshot `g_shard_test_bulk_mem_hwm_pre_commit` (hwm at the moment just before the Task 7 take) and assert on that;
  the final hwm after Task 7 is asserted separately (`>= pre_commit` and equal to `pre_commit + estimate` at its peak).
  hwm records `used+n` after a successful CAS. Add a daemon-side reset selector (or use a fresh daemon per measurement).
- Task 2 test: a bulk-insert of N=200000 JSON rows (key 12 B, value ~60 B, no indexes) sets hwm. Assert
  the executor runs the base build once and records `hwm_base` for this exact N; the test pins
  `hwm <= hwm_base - 25 MiB` (the phantom rows-array charge is ~31 MB at N=200k, minus rounding). Pin the measured
  numbers as named constants with a comment on how they were derived.
- Task 3 test: JSON body of L bytes: `hwm` drops by about L (Task 3a) and by 2L if 3b applies; assert >= 0.9 L.
- Task 4 test: with a hook counter of released bytes (`g_shard_test_bulk_mem_released_json`), assert it equals the
  sum of `strlen(json)+1` over every prebuilt row whose `json` was non-NULL (success or failure).
- Task 5 test: `resident` equals the known residents formula only for the *released* items: run twice, once with
  auto-key uuid objects and once with a dict form; assert the charges for `dseen`, `uuids`, replaced keys,
  rejected rows and names are no longer in `resident` (compare `resident` before/after the fix against recorded
  base-branch values, pinned as constants).
- Limit test (insert, JSON, N=200000, no indexes): with decision 3 = include, compute `need_new` and `need_old`
  on the base/new builds with the hwm hook and set the daemon limit (whole MB, `test_env_start_ex(&env,"N")`) to a
  value strictly between them; the pass predicate is named explicitly: the old build at that limit returns an error
  object, `errors>0`, or per-row `W_NOMEM` drops (`inserted < N`); the new build returns `inserted == N`, or **if no value exists, state that in PLAN_NOTES.md and drop the test** (the
  hwm tests above are the proof). Run once without Task 7 to prove the delta fixes alone move the boundary.
- Same hwm assertions for CSV, array-form, dict-form, bulk-update.
- Task 6: bulk-delete of 100k keys deletes exactly those keys (functional guard, passes on base) plus a new
  TEST_BUILD counter `g_shard_test_bulk_res_map_allocs` (reset in `shard_test_ctl_reset`, read via a new
  `TEST_HOOK_GET_GLOBALS`-style selector in test_control.c) that is 0 for delete requests and >0 for upserts; the
  counter assertion fails on the base.
- In-process tests that change `g_query_buffer_max_bytes` save and restore it; daemon tests use whole MB.
- Full suite `--jobs 8`. The sanitizer gate in AGENTS.md (ASan+UBSan and TSan, three runs each because this diff
  frees buffers earlier and touches object lifetimes) is mandatory once, immediately before the PR is opened; the
  human triggers it.

**Out of scope.** `bulk_json` `spans` (32 B/record, uncharged), freeing `b->keys` copies after duplicate checking, the server holding both the request buffer and the `records` strdup, `old_buf`, pre-sizing the row array, `BulkSpan`/`BulkDec` removal, struct slimming, slotcask diet, index
staging, chunked pipeline, bulk-delete budget, criteria-update 2x budget, line-buffer shrink, `bulk_build`
reservation size, deadline in prebuild. (All in the audit; separate plans.)

**Review log.** Round 1 (fresh Opus, full): 0 blockers, 6 majors (1 silent-damage: Task 5 release amounts could
over-release escaped JSON keys and underflow the unsigned budget → release rule and success-path-only rule added;
5 clarity: leak test read after `bulk_free` is vacuous → exact-delta tests, limit test conflicts with Task 7 →
concrete rule, 377 B figure double-counted metadata → computed `slotcask_bulk_state_bytes`, Task 7 placement →
after prebuild, whole-request refusal, test hooks under-specified → named hooks), 8 minors folded in (free json
inside the prebuild worker, fallback free of the body copy, move the body take into the CSV branch, sanitizer
gate wording, missed under-charges listed out of scope). Round 2 (delta, fresh Opus): 0 blockers, 0 silent-damage; 5 clarity majors fixed in place (Task 7 would break the
Task 2-4 hwm tests → pre-commit snapshot hook; formula scope → `st` + `res_map` only; Task 3b double free → separate
`json_owned`; Task 4 NULL guard for CSV rows; limit-test pass predicate) and the minors (stale Brief wording,
reset selector, resident read point, release placement, duplicate-key leak, Task 0 item 3 wording). Converged.
 **After execution:** Task 7 (decision 3) was dropped with the human's approval. Held through the commit, the
slotcask-state charge starved index staging (`INDEX_OOM`, 143 of 1000 rows dropped at `QUERY_BUFFER_MB=1`,
`test-topn-stream-bitmap-postfilter-bounded`); it moves to the slotcask-diet work, together with reserving index
memory up front. Task 3 also changed: the JSON body is charged once (`len+1`), not zero times.

---

## Plan

Execution rules: branch `perf/bulk-budget-accounting` off the default branch after PR #459 merges (or off the
current default if it already has); tasks in order; build `SKIP_TESTS=1 ./build.sh`; tests
`./build/bin/shard-db-test run-all --jobs 8`; remove `/tmp/shard-db-*` after runs; check for leftover daemons
(`pgrep -a -f "shard-db-(test|bench)"`) before every rebuild; leave everything **uncommitted**. If the plan's
assumption about the code is wrong, write `PLAN_NOTES.md` and halt; if a decision is not covered, stop and ask.
Never weaken a test. Tests build strings with `tu_appendf` (src/test/fixtures.h), never a `snprintf` return as an
offset. Linux-only tests are `#ifdef __linux__`. Do not run benchmarks or edit benchmark numbers.

### Task 0 — diagnostic (halt on mismatch; record in PLAN_NOTES.md)
1. `bulk_add`, `bulk_track_key`, `bulk_ifmap_parse` (typed_bulk_insert.c) each call `bulk_take(&b->memory,cap*sizeof)`
   on the full new capacity. `bulk_drop_ord`/urej use `(cap-old)*size`. Confirm and list every other
   `bulk_take` that precedes a `realloc` of an array that is not refunded.
2. `typed_bulk_command`: the `!format` path does `bulk_take(&b.memory,len+1)` and then `bulk_copy_b(&b,data,len)`
   (which takes `len+1` again). Find where, if anywhere, the first take is released. Do the same for the CSV
   (`format`) path: charged once, aliased? Report exactly what is charged and released for each.
3. For each caller of `typed_bulk_command` (the insert and update wrappers at the end of the file; the matched path
   passes `data=NULL` and never reaches the body code) and for the server path that builds `data`: is `data[len]` always `'\0'`; is the buffer writable by anyone
   during the request; does it outlive `b`? Does `bulk_json` and everything after it only read `json`? Decision for
   Task 3: proceed only if all three hold for every caller.
4. After `bulk_prebuild_rows`, is `r->json` read again for rows with `owned!=NULL` and `!r->error`? (Update path,
   `if_not_exists`, and rows whose key exists use `bulk_value`; list which read `r->json`.) Free-after-prebuild is
   only valid where nothing later reads it.
5. Slotcask `res_map`: confirm for DELETE bulk inputs nothing consults it (`slotcask_bulk_stage_shard` and every
   function reading `res_map`).
6. Locate where `dseen`, `uuids` are freed in `bulk_normalize` without `bulk_release`, where the old key is replaced
   in the auto-key branch without releasing its charge, where `bulk_add` frees a rejected row's key/json without
   releasing their charge (note: CAS charge is already released), and `bulk_decode_one`'s array-form member-name
   `name` (bulk_key charged `end-p-1`, freed without release).
7. Existing TEST_BUILD hooks: how do tests read/set `g_query_buffer_max_bytes` in-process and over a daemon?

### Task 1 — hooks and failing tests first
Add the TEST_BUILD atomics named in the Test strategy to `src/db/shard_test_ctl.h`, reset in
`shard_test_ctl_reset()`. In-process tests read them directly. For daemon tests add a read selector in
`test_control.c` modelled on an existing getter such as `TEST_HOOK_GET_CURSOR_PREFILTER_SKIPS` (the
`g_shard_test_kf_initial_slots` plumbing is set-only and is not the model). Write `test_bulk_budget_accounting.c`
(registered in build.sh's explicit list), run on the base: each test must fail for the stated reason (paste
output). Record the base `hwm` numbers used as constants.

### Task 2 — delta charges
`bulk_add`, `bulk_track_key`, `bulk_ifmap_parse`: charge `(cap-old_cap)*sizeof` (check `cap>SIZE_MAX/size` first as
today). If realloc fails after the charge, release the delta. Re-run the Task 1 tests.

### Task 3 — body double charge, then the body copy
a. Move the `bulk_take(&b.memory,len+1)` that precedes `if(!format)` into the CSV (`format`) `else` branch, so the
   JSON path is charged once, by `bulk_copy_b`; keep the `len==SIZE_MAX` overflow check on both paths.
b. If Task 0 item 3 passed for every caller: do not copy the JSON body. Use a separate pointer `json_owned` (NULL on
   this path) for all ~10 `free(json)` exits (if_by_key error, unused-ifm, `!b.count`, dry, update, pending,
   response, fail), and read through `json=data`; never free `data`. Nothing is charged. Decision recorded here: the caller-owned body stays resident but uncounted for JSON, while CSV
   still charges `len+1` for the same kind of caller buffer; the asymmetry is deliberate (the budget counts
   request-owned memory only) and is documented in the changelog.
c. If item 3 failed, keep the copy but free it, set `json=NULL`, and release `len+1` right after `bulk_json` and the
   `if_by_key` check complete (the copy is dead after them); every later `free(json)` is then `free(NULL)`.

### Task 4 — free the value copy after prebuild
In `bulk_prebuild_worker`, right after `bulk_build` returns for a row (success or failure), when
`value_compute` is NULL (prebuild only runs then; Task 0 item 4 confirms) free `r->json` **only when it is non-NULL** (CSV rows keep `line`, `json` is NULL), set it NULL and
`bulk_release(r->memory, ...)` the exact charge `strlen(json)+1` (equal to the `bulk_copy_b` charge because NUL
bytes are rejected earlier). Each row belongs to one worker and the release is atomic, so no lock is needed;
spans are already gone, so the length comes from `strlen`. `bulk_free` already tolerates NULL `json`.

### Task 5 — release the leaks (success paths only)
All error exits go to `fail` and discard `b`, so release only on the success path; never release on an error exit
that precedes or fails its own `bulk_take` (over-release would underflow the unsigned atomic).
- `bulk_normalize`: after the key loop and before `free(uuids);free(dseen)` on the success path release exactly
  what was taken (`16*missing`, `cap*sizeof(*dseen)`). When an auto-key replaces `r->key`, release the old key's
  charge only if the old `key` was non-NULL and charged: `klen_old+1` for keys from `bulk_copy_b`/CSV; keys decoded
  by `bulk_key` were charged `escaped_len+1` (`end-p-1`), which is >= `klen+1`, so releasing `klen+1` under-releases
  (safe). The new key's `width+1` charge stays resident (it is the new key).
- `bulk_add` rejection: release `klen+1` for a non-NULL key and `strlen(json)+1` for a non-NULL json, by the same
  rule (CAS already released).
- `bulk_decode_one` array form, duplicate `"key"` member: when `free(d->key)` replaces an earlier decoded key,
  release that key's charge by the same under-release rule.
- `bulk_decode_one` array form: after `free(name)` release `(ke-q-1)` only when `name!=NULL` (`bulk_key` already
  released on its own invalid path).
Rule for every release: never release more than the matching take charged; when unsure use the smaller number.

### Task 6 — slotcask res_map for deletes
In `slotcask_bulk_stage_shard` skip allocating `res_map` when the input is a DELETE (guard exactly as Task 0
item 5 found; keep it allocated for insert/update). Functional test: bulk-delete of 100k keys deletes exactly
them and the object count matches.

### Task 7 — slotcask state charge (only if decision 3 stays "include")
Add `size_t slotcask_bulk_state_bytes(size_t n,int is_delete)` in slotcask.c/.h, computed from `sizeof()` of
`SlotcaskBulkState` (n of them) and `ReqSlotRes` times the `res_cap` `slotcask_bulk_stage_shard` allocates
(`pow2(2n)`; zero for deletes after Task 6) — **only these two allocations** (`rs->shard.st` and `res_map`). Window-
and chain-scoped arrays (`plan->entries/active/kf_slots`, `rs->windows`/`p_locs`, chain-flush `SegLoc`/slots/scratch,
and `req_shard_seed_chain_reservations`'s larger `res_map`) are left out and named in the comment as uncharged;
the formula also excludes `SlotcaskBulkRec`+`BulkCell` (already charged as `metadata`) and `old_buf`. Task 0 adds:
list those allocations with their size formulas in PLAN_NOTES.md. In
`typed_bulk_command`, after the prebuild classify loop (so `nrec` is final) sum it over the shard groups and
`bulk_take` the total once; refusal returns the existing budget error for the whole request (never per-row drops);
release it unconditionally right after `slotcask_bulk_request_execute` returns, before `bulk_collect_groups`. Applies to insert, update and matched/criteria
paths that go through `typed_bulk_command`. `is_delete` is never true from this caller (bulk-delete does not go through it); keep the parameter for the delete
path of the later plan. Task 0 computes `query_bulk.c` `per_row` (criteria-update chunk sizing, cap = budget/2)
against the new per-record charge; halt if `per_row + estimate` can exceed the chunk's half budget (reviewer
estimate: ~600 B + vlen per row vs 2 x (768 + patch + vlen), so it should fit).

### Task 8 — docs
Changelog (Unreleased): bulk write budget now charges deltas, JSON bodies once, slotcask state estimated; requests
near the limit may be refused earlier or later than before; 10M-row JSON needs `QUERY_BUFFER_MB` sized by the new
formula. Update `docs/reference/limits.md` and `docs/query-protocol/bulk.md` where the budget is described. Do not
edit benchmark numbers.

### Definition of done
Full suite fresh and green, no new warnings, no leftover debug output, diff limited to the above, docs synced,
`/tmp/shard-db-*` cleaned. Report per task with pasted output; for each bug-fix task paste the base-branch failure
(revert the fix, run the test, re-apply) and the passing run.
