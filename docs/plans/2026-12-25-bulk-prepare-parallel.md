# Parallel prepare for typed bulk insert and update

Date: 2026-12-25. Branch: `perf/bulk-insert-prepare-cost` (continues
`2026-12-25-bulk-insert-prepare-cost.md`; Task B and the serial-phase trims in that
file are already in the working tree, uncommitted).

## Brief

**Problem.** A typed bulk request does its whole front half on one thread before any shard lock is
taken. Measured on a 1M-row JSON request (3.0 s total, `execute` 1.2 s): boundary/scan 0.45 s,
normalize 0.09 s, sort 0.13 s, row build 0.38 s (already parallel). The scan, key decode, value copy,
hash/shard assignment, duplicate check and shard grouping are single-threaded; at `1dd1888` the
whole request took 0.8 s. Row build for plain inserts is already parallel (Task B); updates still
build inside the locked window.

**Root cause.** `typed_bulk_command` was written as a linear pipeline over `BulkRows`: one
thread appends rows (`bulk_add`), then runs duplicate detection, normalization, sort, and only then
fans out. Nothing in the front half depends on other rows except (a) duplicate detection and
(b) auto-key generation, both of which can be done per shard / per batch after a parallel parse.

**Logical flow (after).**
1. Serial boundary pass: split the input into record spans (JSON dict form, JSON array form, or
   delimited lines). No decoding. Output: an array of `{start,end,ordinal}`.
2. Parallel parse (CPU pool, `parallel_for`): chunks of records; each worker decodes the key, finds
   the value span, validates, copies, charges memory, and writes the row into its slot of a pre-sized
   row array (rejects get a marker). Updates (Phase 2): also parse the supplied patch cells.
3. Serial merge (linear, small): concatenate chunk results in chunk order (= ordinal order); merge
   rejection groups in ordinal order so `error_groups`/`dropped` match the single-threaded output.
4. Serial normalisation: auto-key generation (needs the global missing count) and final key/shard
   assignment, as `bulk_normalize` does today. Per-shard counts are taken here, after final keys.
5. Placement by shard (stable counting sort, as `bulk_sort_rows`), then a parallel per-shard step:
   insert duplicate detection over each shard's rows (equal final keys share a shard).
5b. Parallel row build for eligible inserts (Task B's prebuild pass, unchanged).
6. Execute (unchanged): per-shard pipeline tasks on the IO pool. For updates the window overlays the
   prepared cells on the OLD record read under the shard lock (cheap memcpy-level work; no JSON
   parsing under the lock).

**What is shared by insert and update.** Steps 1–5 are one code path with the existing `update`
flag. Only the build differs: insert composes final bytes in step 5b; update composes in the window
because it needs OLD.

**OLD reads are not moved.** Update OLD records are still fetched inside `bulk_plan_window_locked`
under the shard writer lock (per-record `kf_lookup_with_slot`, then `bulk_read_old_values`), one
pipeline task per shard via `parallel_for_io(bulk_pipeline_task, ...)`; shards already run in
parallel. This plan neither serialises nor reorders that. The *dry-run* update path reads OLD in a
serial loop today; it stays serial (dry run is not a hot path) and is not changed.

**Decisions made**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| 1 | Phase 1 = shared parallel front half + insert build; Phase 2 = update patch-cell split | One phase for both | Phase 1 carries the insert speedup the bench measures; Phase 2 changes the update path (riskier, its own review) | NEEDS YOU |
| 2 | Update OLD is never prefetched or cached across the lock | Optimistic prefetch + validate | No per-record version exists, another writer can change the record; correctness | DEFAULT |
| 3 | Chunk = max(2048, ceil(spans / (4 x pool size))) records; per-shard steps are one `parallel_for` over the non-empty shards (the pool bounds concurrency) | By bytes; fixed 2048 | Bounded task count at any size | DEFAULT |
| 4 | CPU pool (`parallel_for`), never the IO pool | IO pool | Pure CPU work must not occupy threads that block in `fdatasync` | DEFAULT |
| 5 | Duplicate detection per shard, not global | Keep global table | Equal keys share a shard; removes the cross-thread table and the later sort | DEFAULT |
| 6 | Error and deadline semantics stay those of the single-threaded code: lowest-ordinal failure wins, group text and caps unchanged | Faster nondeterministic errors | Observable contract | DEFAULT |
| 7 | Serial path when fewer than 4096 records (`parallel_for` already runs inline when the pool is busy or absent) | Always parallel | Fixed fan-out cost dominates small requests | DEFAULT |
| 8 | The row build stays a separate parallel pass after placement (Task B's prebuild), not fused into the parse | Build in the parse worker | Needs the final key length (auto-keys) and the shard groups for the index-bridge budget reserve; fusing saves only cache warmth | DEFAULT |
| 9 | Raw-key duplicate check (`bulk_track_key` + `bulk_check_duplicates`, global, before normalisation) is kept exactly as today for every update row (including rejected ones) and for inserts on auto-key objects; a second, per-shard check on FINAL keys runs for inserts and updates (not matched/stored mode) | Per-shard only | Update tracks keys before validation; update and auto-key inserts also need the canonical-key check (UUID case, `"0"`/`"-0"`), and a raw duplicate must still fail before sequence values are consumed | DEFAULT |
| 10 | No serial reference path is kept. Correctness is pinned by golden outputs captured from the base binary plus a chunk-size invariance check (the same pipeline at chunk sizes 1, 7, 2048 must give identical results); speed is judged by the bench. Small requests (fewer than 4096 records) run the same pipeline as one chunk. Budget accounting differences from today (row array charged once for the span count; mostly-rejected requests can hit the memory limit earlier; duplicate tables charged after normalisation) are deliberate | Keep the old loop as a second path | One code path; the human decided speed is the acceptance test and goldens are the correctness reference | DEFAULT (user decision 2026-12-25) |

**Blast radius.** One function family in `src/db/typed_bulk_insert.c` (`typed_bulk_command`,
`bulk_json`, `bulk_delimited`, `bulk_add`, `bulk_normalize`, `bulk_sort_rows`, `bulk_prebuild_*`).
Entry points that call it: `typed_bulk_insert_command(_ex)`, `typed_bulk_insert_source_ex`, the
update entry (`typed_bulk_update_*`), `cmd_bulk_insert_ex`, `cmd_bulk_insert_delimited_ex`,
`cmd_bulk_update*`. Phase 2 also changes `src/db/typed_row.c` / `typed_row.h` (`prepare_json`,
`typed_prepared_*`, `row_compute_*` gain a patch-holder API) and their tests. Wire protocol, on-disk formats and error strings are unchanged. Not breaking.

**Test strategy.** (a) Differential: same request through the serial path and the parallel path
yields byte-identical stored records, counts, `error_groups`, `errors`/`skipped`, and ordering of
dropped ordinals. (b) Duplicate keys across chunks and within a shard fail with `EEXIST` exactly as
before; equal keys that differ only after auto-key canonicalisation are still duplicates. (c) Mixed
rejects (bad key, long key, not-an-object, constructor failure) spread over several chunks produce the
same groups. (d) Deadline: expiry mid-parse (each worker checks `bulk_expired` per record) returns `ETIMEDOUT`.
(e) Memory budget: see Task 3 (`g_typed_bulk_budget_used`); an 80%-of-`QUERY_BUFFER_MB` request still
succeeds with the same counts. (f) Update: partial patches, NULL patches, `$incr`/`$copy`, `if`, `if_by_key`,
`auto_update`, `invalid OLD`, member-order and deferred-error cases (Task 6) behave identically. (g) ASan/UBSan/TSan once at the end of the branch.

**Out of scope.** Execute phase (`pwrite` vs mapping stores, segment pre-extension; a separate plan);
the update dry-run OLD loop; bulk-delete; the CSV request-size limit; changing any wire format.

**Review log.** Round 1 (fresh Opus, full): 3 blockers, 8 majors, 7 minors, all folded in below:
auto-key length known only after normalisation (build no longer fused: decision 8); shard counts
taken after final keys (Task 4); update duplicate check covers rejected rows (decision 9, Task 2);
error precedence made explicit (Task 3); ordinals, `cas_charge`, `urej`, `ifm` use made explicit
(Tasks 1-3); budget accounting and test seams specified (Tasks 3 and 7); Phase 2 order-of-operations,
deferred patch errors, `typed_row.c` blast radius and pinning tests added (Task 6); instrumentation
removal moved to Task 0.
Round 2 (delta, fresh Opus): 1 blocker, 5 clarity majors, 6 minors, all folded in: update also gets the
final-key duplicate check; raw check kept for auto-key inserts (sequence values never burned on a raw
duplicate); failure position uses ordinals; "serial path" defined (decision 10, NEEDS YOU);
budget mechanism weakened to what is deterministic; span array and shard tables charged; replay
failure and `bulk_expired` added to the precedence list; `g_typed_bulk_budget_used` made atomic.
Round 3 (delta, fresh Opus): 0 blockers, 1 silent-damage major (Task 3 tracked rejected auto-key insert rows, contradicting decision 9 and today's `bulk_add`; fixed by a one-clause correction that restores decision 9, plus a test), 2 clarity majors (dry-run check mechanism, matched-mode contradiction), 1 test-quality major (comparison against the one-chunk run is circular: golden outputs from the base added in Task 1), 6 minors (table charge order and which ENOMEM wins, `EOVERFLOW` scope, `budget_used` naming and timing, preamble ordering): all fixed in place. The silent-damage item was a text error against decision 9, not a behaviour change, so no further round.

## Plan

### Execution rules
Branch `perf/bulk-insert-prepare-cost`; do tasks in order; build `SKIP_TESTS=1 ./build.sh`; test
`./build/bin/shard-db-test run-all --jobs 8`; leave work uncommitted. If an assumption below about the
code is wrong, write `PLAN_NOTES.md` and halt. If a decision is not covered, stop and ask.

### Task 0: remove instrumentation, baseline (human)
First remove the `tb_log`/`tb_now`/`TBI` timing code from `typed_bulk_insert.c` (it opens a path under
the author's home directory and would crash elsewhere). Then the human runs `bench-kv-parallel`
(1M, chunk 200k, `SHARD_BENCH_SPLITS=16`, `SHARD_TEST_QUERY_BUFFER_MB=1500`) and records the four
rates; reruns after each phase. Reference phase timings (measured with the instrumentation):
scan 0.45 s, normalize 0.09 s, sort 0.13 s, prebuild 0.38 s, execute 1.2 s.

### Task 1: golden outputs, test seams, then the record boundary pass
**Golden outputs first.** Before any code change, capture from the unmodified base (the Task B binary) the byte output (`error_groups`, `dropped`/`keys`, `urej` errors, final error text) of the mixed-reject, duplicate, auto-key and update inputs the tests below use, and keep them as test fixtures; every differential test compares the new code to these goldens as well as to the one-chunk run (decision 10 would otherwise make the comparison circular).
**Seams (TEST_BUILD, process-wide, defined in `typed_bulk_insert.c`, declared in `shard_test_ctl.h`):**
`g_typed_bulk_force_serial` (1 = always the serial path), `g_typed_bulk_chunk_records` (0 = default
rule from decision 3, else the exact chunk size, so tests use 1, 7, 2048 and bypass the 4096 minimum),
`g_typed_bulk_fail_chunk` (-1 = off; else the chunk index whose worker fails with ENOMEM after parsing
half its records), and `g_typed_bulk_budget_used` (written once at request end with `memory.used`).
Each test case sets what it needs and restores it before returning; the test runner gives each case
its own worker process under `run-all`, and tests do not assume `--jobs 1` ordering.
**Boundary pass.** Ordering kept from today: `bulk_ifmap_parse` (and its `typed_json_validate` of the map) runs before the records are validated, and `bulk_delimited`'s preamble checks (`!len`, bad delimiter, EINVAL) run before any span work.
New `bulk_split(text, len, format, update, spans, nspans, deadline)`. JSON: after
`typed_json_validate` (kept; a trailing comma or other syntax error is rejected there with today's
error, and the test asserts that error), walk top-level members with `json_skip_value` only to find
each record's end. Delimited: line boundaries (`\n`, `\r`, `\r\n`), blank lines skipped. **Ordinals**
are the serial `b->seen` values: one per record that reaches `bulk_add`, so in update mode a
`key_only` line (`bulk_delimited` does `continue` before `bulk_add`) consumes none; in insert mode it
consumes one and is rejected `too few cells`. The span carries its ordinal and a position index. The span array is charged (24 B per record) and released after the parse. The deadline is computed
once on the request thread (`resolve_timeout_ms()` is thread-local) and passed read-only; the pass
checks `bulk_expired` every 4096 records. Tests first: `test-bulk-split-spans` (dict, array, empty
object, CRLF, blank lines, key-only line in insert and update mode, ordinal values).

### Task 2: per-record parse worker (shared by insert and update)
The row array is allocated once at `nspans` rows (one budget charge, released/kept exactly as the
serial `bulk_add` growth charge is accounted) and each worker writes `rows[span_index]`; a rejected
record is marked and compacted out serially in Task 3 (linear `memmove`, no second copy).
`bulk_json`'s and `bulk_delimited`'s per-record bodies become `bulk_parse_record(ctx, span, out)` with
a worker-local context holding: its slice of `seen`/ordinal counters, `cas_charge`, a reject vector
(for inserts: `(ordinal, why, text, key)` replayed in Task 3; for updates: `urej` entries), a tracked-key
vector (update only: every decoded key including ones later rejected, as `bulk_track_key` does today),
and an `ifm_used` byte vector of size `nifm` (OR-merged in Task 3; workers never write `hit->used`).
Shared read-only: schema, `ifm`, deadline, `ts`. Shared atomic: the `BulkMemory` budget. Workers do
not call `bulk_note`, `bulk_reject*`, or touch `BulkRows` scalars. `r->x`/`r->memory` are set by the
merge, as `bulk_normalize` and the later loop set them today. Tests first: `test-bulk-parse-chunks`
runs one mixed input (valid, bad key, long key, not-an-object, key-only, invalid `if`, constructor
failure) at chunk sizes 1, 7 and 2048 and requires identical rows, rejects and counters.

### Task 3: merge, ordering and error precedence
`bulk_merge_chunks` (serial, linear) compacts the row array, replays rejects **in ascending ordinal
order through the same functions the serial path used** (`bulk_reject`, `bulk_reject_text`,
`bulk_note`, the update `urej` branch, `bulk_drop_ord`), so `error_groups` (first `BULK_GROUPS`
groups, `BULK_GROUP_KEYS` keys each), `b->errors`, `b->dropped` (sorted, relied on by
`bulk_insert_response`) and `urej` (ascending, relied on by `bulk_agg_collect`) match the serial run.
Tracked keys (every update row, rejected or not; every insert row on an auto-key object that passed all of `bulk_add`'s reject checks; rejected insert rows are never tracked, so two rejected rows sharing a key stay two row errors) of all chunks are concatenated in ordinal order and `bulk_check_duplicates` runs as today, before normalisation.
**Error precedence (unchanged from serial):** (1) the lowest-ordinal parse error across chunks
(ENOMEM, ETIMEDOUT, EINVAL, EOVERFLOW), where a failure while replaying rejects at ordinal R (the
charges in `bulk_note`, `bulk_drop_ord`, `urej` growth) competes by ordinal and only rejects below the
lowest worker error are replayed; (2) unused `if_by_key` key; (3) the post-parse `bulk_expired`
check; (4) the raw-key `bulk_check_duplicates` EEXIST; (5) `bulk_normalize` and final-key duplicates,
where the winner is the lowest **row position in ordinal order**: normalisation runs serially and
records its first failing position `f` (a failure before the row loop is `f = 0`); if it failed, a
serial inline-table duplicate scan over positions `[0, f)` runs (no placement) and the smaller of the
two positions wins, exactly as the old inline table did; if it succeeded, Task 4's per-shard check
runs after placement and any duplicate is EEXIST (one error kind, so which duplicate is irrelevant).
Budget: the span array (24 B per record) and the row array are charged up front and the span array is
released after the parse; workers charge keys/values/`cas` as `bulk_add` does; worker-local reject and
tracked-key vectors are charged and freed by a per-chunk cleanup that also frees held keys/json/`cas`
on every failure path. Asserted through `g_typed_bulk_budget_used` (the request's `memory.used`, written once at the end of the request after the response, on success and on every failure path; the merged tracked-key array is one exact-size charge; an `_Atomic` in TEST_BUILD, since
daemon-mode tests run bulk requests concurrently): with no failure it equals the one-chunk run for
every chunk size; with an injected worker failure the error is identical and the value is `<=` the
limit (a real ENOMEM depends on which worker reaches the budget first, so only the seam case is exact
on the error). Tests first:
`test-bulk-merge-errors` (rejects spread over chunks give identical `error_groups`/`dropped`/`urej`;
`g_typed_bulk_fail_chunk` ENOMEM reports the lowest-ordinal error and the same `budget_used` as the one-chunk run;
precedence cases: EINVAL at row 10 vs EEXIST at row 5 and the reverse, update duplicate with a
rejected row `{"k":...,"k":5}` still fails the request).

### Task 4: normalise, place by shard, per-shard duplicate detection
Order: (a) serial `bulk_normalize` (key generation in ordinal order, final key and `r->shard`);
(b) per-shard counts from the FINAL shards, stable counting sort and in-place permutation exactly as
`bulk_sort_rows` (including its fallbacks); (c) parallel per-shard duplicate detection on FINAL keys (inserts and updates; matched/`stored` mode
skips it as today; rows with omitted keys in dry run excluded). The per-shard tables are charged by one serial charge before the `parallel_for` (sum of capacities, released afterwards), so a budget failure is deterministic and wins over any EEXIST; the `[0, f)` scan charges its own table the same way and an ENOMEM there wins over the normalise error. Dry run keeps today's order and does not place rows: after normalisation it runs the serial inline-table scan over all rows, excluding rows with `dry && generated`, then its own response; the same exclusion applies to the `[0, f)` failure scan. Matched mode (`bulk_from_matched`) skips Tasks 1-3, has no duplicate check today (`dseen` only when `!stored`, and `nkeys == 0`), and keeps that: it reuses only normalise and placement. Range checks stay: an out-of-range shard or ordinals out of order fall back to the comparison sort. `count >= UINT32_MAX` is refused with `EOVERFLOW` wherever a duplicate table is set up (the per-shard tables and the `[0, f)` scan; set `errno` explicitly: today's `dseen` setup returns -1 without it). Tests first: `test-bulk-dup-shards`
(duplicate across chunks and inside one; UUID canonical-form duplicates and `"0"`/`"-0"` seq keys for BOTH insert and update; a raw duplicate on a seq object fails before any sequence value is consumed; omitted-key rows never duplicates; two not-an-object rows sharing one UUID key on an auto-key object give two row errors, not EEXIST; table unit test for two keys sharing an 8-byte hash prefix).

### Task 5: keep the parallel prebuild pass
No fusion into the parse (decision 8). `bulk_prebuild_rows` runs after placement and after the bridge
budget reserve exactly as today; it is the pass already pinned by `test-typed-bulk-prebuild-*`, which
must pass unchanged. Auto-key objects keep today's behaviour (build after final keys).

### Task 6 (Phase 2): update patch cells (gated)
Gate: proceed only if the human confirms Phase 1's measured gain and that update parse time matters.
Split the update build into (i) `bulk_parse_patch(row)`, OLD-independent, in the parallel parse, and
(ii) `bulk_apply_patch(old, patch)` in `bulk_value` under the shard lock. Constraints from review:
(a) **order of operations**: the patch holder stores the member operations in JSON member order
(literal sets and computed operators as one ordered list); apply replays that list on the OLD cells so
a repeated member name resolves last-wins exactly as `prepare_json` does, and `auto_update` stamping
stays last. (b) **error timing**: patch parse errors are held on the row (code + text) and surfaced only
in the window, after the OLD-absent skip and the `bulk_recheck`/`if` outcome, so a row skipped today
is still skipped and the first error text for a row with several bad members is unchanged.
(c) New APIs in `typed_row.c`/`typed_row.h`; tests in `test_typed_row*`. Memory: the holder (cells +
owned buffers) is charged to the request budget and released with the row. Computed operators
(`$incr`, `$copy`) read the OLD view, never the patched cells, as `row_compute_apply` does. Tests
first (each must fail on a naive "copy seen cells then run operators" implementation): repeated member
with a literal then `$incr` and the reverse; a bad patch on an absent record (skipped, not error); a
bad patch on a record whose `if` fails (skipped); first-error text with two bad members; plus the
existing `test_typed_bulk_update*` assertions unchanged.

### Task 7: docs and changelog
`docs/query-protocol/bulk.md` (no behaviour change; note request-level memory), changelog entry
under "bulk-insert throughput", this plan's Review log.

### Definition of done
Full suite passes (`--jobs 8`); Opus blind review of the raw diff with no findings left;
sanitizers: ASan+UBSan (`--jobs 6`) and TSan (`--jobs 3`), three consecutive runs each (the diff adds
threads and shared budget), once at the end of the branch; no new warnings; timing instrumentation
removed from `typed_bulk_insert.c`; docs updated.
