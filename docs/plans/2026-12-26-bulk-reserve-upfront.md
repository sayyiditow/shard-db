# Bulk writes check their memory need once, before writing

## Brief

**Problem and root cause.** `QUERY_BUFFER_MB` is taken piece by piece while a bulk write runs, some of it after
rows are committed, so running out drops rows (`commit failed`, `INDEX_OOM`) or returns `durability outcome
pending`. During prebuild it drops single rows and reports partial success. The storage engine's per-record
memory and old-value copies are never counted.

**Goal (agreed).** A request that does not fit gets one error before any record is written. **This must not slow
writes down.**

**What is guaranteed.** No budget refusal after the first write. Not covered: `malloc` returning NULL; the
criteria/`if` evaluator's own working limit; the per-row constructor checks, which can still fail a single unusually
large row after a sample or after concurrent growth, or on a single-row request (where a failure has written
nothing).

**Logical flow.**
1. Parse and prebuild as today. A row that fails prebuild for memory is retried alone; if it still fails, the
   whole request fails.
2. Add up per-shard totals in the loop that already walks the rows.
3. Compute the need by arithmetic. For old values, assume the schema's largest record.
4. Only if that does not fit and old values matter: read about 512 sample rows and recompute.
5. Still does not fit: one error with the size needed. Nothing written.
6. Otherwise commit **with no memory accounting at all**, and therefore no refusals.

**Expected speed** (from code reading, not measured): plain and most indexed writes add only arithmetic; the
per-index-key atomic counting done today during commit disappears, so writes may get faster. Benchmarks decide.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Old-value size: schema maximum, then a sample of ~512 rows | look up every row's old size: exact, but a key probe per row (also for new keys on indexed objects) and waiting on shard locks | no cost on most writes. **Costs honesty:** a few unusually large old records can be missed and RAM goes over for that request; a high sample can refuse a request that would just fit | DECIDED: sample (human) |
| Commit neither counts nor refuses | keep counting: costs atomics per key and nobody reads the number; keep a hard cap: rows drop mid-commit again | the check is up front | **NEEDS YOU** (default: no counting) |
| Estimate the largest K shards at once, K = number of IO workers | add all shards: a ~4,000-row insert on a 4096-split, 14-index object would ask for ≈500 MB | only K shards hold commit memory together; decides how big a request users can send | **NEEDS YOU** (default: top K) |
| Criteria-update chunks get what the key list leaves, never less than half the budget | keep half; or remainder only (shrinks to one row per chunk on huge match sets) | chunks are never smaller than the half-budget they get today | DEFAULT |
| Conservative numeric constructor pre-check only on multi-row requests; single-row requests let the constructor decide | run the conservative pre-check on one-row requests too, or keep a schema-bound OLD numeric test | a single-row constructor failure writes nothing; this keeps one-row writes that work today (e.g. JSON of about `limit/12`) successful; exact OLD sizes are covered by the OLD-inclusive transient | DEFAULT |
| Dry run does not predict memory refusals | make dry run do the full sizing | it never reaches the commit path | DEFAULT (documented) |
| Stop charging bitmap memory for indexes that are not bitmaps | leave | today it charges ~48 bytes × rows × every index; under an up-front check that refuses requests for memory never used | DEFAULT |
| `bulk-delete`, btree merge memory | include | separate work | DEFAULT (out of scope) |
| Merge gate: you run the bulk benchmarks before and after | ship unmeasured | the speed claim is unmeasured | DEFAULT |

**Blast radius.** `typed_bulk_insert.c`/`.h`, `query_bulk.c`, `slotcask.c`/`.h` (one read-only size function),
test hooks. No wire shape, on-disk or config change. **Behaviour change:** engine memory (roughly 350–500 bytes
per row) is now counted, so some requests near the limit that succeed today are refused; memory-caused partial
success becomes whole-request refusal; the largest record a one-row update accepts drops from about limit/8 to
about limit/9, because the old-value copy is now counted; the error text changes after `out of memory (`. Tests that bulk-write with
a 1 MiB budget may need smaller chunks with identical assertions; each is shown to you.

**Test strategy.** In named cases, real commit memory stays within the estimate (insert, upsert, update, every
index kind) and the estimate is within 3x on a fixed-width case; a limit that shows partial success on `main`
gives one clean refusal with nothing written; a limit above the need commits every row; records grown by another
writer after the check lose no row.

**Out of scope.** Using less memory (audit items 2–7), `bulk-delete` and criteria-update's double budget (8–9),
streaming btree merge, single-record writes, surviving `malloc` failure.

**Review log.** Round 1: 2 blockers, 9 majors (commit accounting wrong on failed takes; estimate far too loose).
Round 2: 0 blockers, 6 majors, one silent-damage (an unreadable old record would refuse every request holding its
key). Write-speed review: rejected the per-row old-size lookup and commit-time counting; found the bitmap
over-charge. All folded in here. Round 3: 1 blocker, 3 majors (criteria chunks sized with exact
old sizes but checked with inflated ones; per-shard constructor transient multiplied; chunks could shrink;
later chunk could still fail). Fixed. Sampling kept (human). Round 4 (last allowed): 0 blockers, 3 majors, one silent-damage
(the constructor test could permanently refuse wide-`varchar` objects). All three fixed in text; those fixes were then reviewed by an extra round (human-requested): F2 and F3 hold; one
silent-damage major (single-row test and transient stricter than today, refusing one-row writes that work),
fixed by the reviewer's proposal. **That last fix is not reviewed**. Executor watch-out check then rejected that
last fix against `typed_row.c` and `bulk_build`: the transient omitted `bulk_build`'s `old->vlen` factor; the
numeric guard double-counted the whole row and refused working one-row `limit/12` writes; the schema-bound OLD
numeric test was off by 2 bytes and refused every one-row update on a bare-`numeric` schema below ~590 KB.
Amended in Task 4/5/6: transient is bulk_build's OLD-inclusive `8×base+4096` and replaces the largest row's
projected `r->owned`; the conservative numeric pre-check runs only on multi-row requests; the schema-bound OLD
numeric test is removed because exact OLD sizes are covered by the transient and partial-sample misses are the
stated constructor exception. Planner review of the amendment: all three findings confirmed against the code; one test size corrected
(limit/9 could not pass). **Awaiting human approval; execution has not resumed.**

---

## Plan

Execution rules: branch `perf/bulk-reserve-upfront` off `main` after sayyiditow/shard-db#460 merges; tasks in
order; `SKIP_TESTS=1 ./build.sh`; `./build/bin/shard-db-test run-all --jobs 8`; remove `/tmp/shard-db-*` after
runs; check `pgrep -a -f "shard-db-(test|bench)"` before rebuilding; leave everything uncommitted. If the code
does not match an assumption here, write `PLAN_NOTES.md` and halt. If a decision is not covered, stop and ask.
Never weaken a test. No benchmarks.

### Facts the design relies on (Task 0 confirms; halt on mismatch)
- OLD is read when the key exists and `value_compute` or `pre_commit_needs_old` is set
  (`bulk_plan_window_locked`); the index bridge sets both. Not for `if_not_exists` rows or generated keys.
- `old_buf` and index staging live for the whole shard and are freed by `slotcask_bulk_shard_release`;
  `idx_build_field_worker` scratch is one field at a time.
- One shard pipeline occupies one `parallel_for_io` worker, so at most K shards of one request are live.
- No in-window charge is released after `slotcask_bulk_request_execute` returns.
- `typed_bulk_command` is the only bulk insert/update path into `slotcask_bulk_request_execute`.

### Task 0 — inventory, into PLAN_NOTES.md
1. Every allocation reachable from `slotcask_bulk_request_execute` for an upsert, with size formula and lifetime,
   including the request-wide ones (`ReqShard[num_shards]`, `touched`, `order`, `tasks`).
2. Every place a bulk write can refuse a row for memory after the first write. Expected: `bw_*` and direct
   `typed_bulk_index_memory_take` calls, `idx_build_field_worker`, `bulk_build`, `bulk_set_errtext`, the
   constructor checks in `typed_row.c`, `match_typed_checked`'s workspace budget. Halt on any other.

### Task 1 — hooks and failing tests
TEST_BUILD only, reset in `shard_test_ctl_reset()`: `g_shard_test_bulk_samples` (times sampling ran; assert 0
for unindexed inserts and fixed-width cases that fit), `g_shard_test_bulk_need`, two estimate parts
(`..._est_index`, `..._est_engine`, each its own top-K), and matching live high-water marks `..._hwm_index`,
`..._hwm_engine` (engine allocations plus `old_buf`). `g_shard_test_bulk_mem_hwm` stops
moving while `committing`; `test_bulk_budget_accounting.c` must stay green. New `src/test/cases/test_bulk_reserve.c` in `build.sh`, in-process
with `pdb->query_buffer_max_bytes`. Assert hwm ≤ estimate only in the named cases without concurrent growth. The
red run on `main` uses a fixed limit, found by a sweep, at which `main` reports partial success; paste it.
Concurrent-growth case: a test gate between the check and execute, another thread grows records, every row commits.

### Task 2 — prebuild memory failure
`bulk_prebuild_worker` keeps `r->json` for a row whose `error` is `ENOMEM` or `ENOBUFS`. After the parallel pass, rebuild those
rows one at a time (before the bridge `reserve` is released), freeing `r->json` and its charge as the worker does;
if any still fails, `errno=ENOMEM; goto fail`, freeing as neighbouring exits do. `ENOBUFS` from a default
generator counts as the same failure.

### Task 3 — no accounting during commit
`TypedBulkMemory` gains `int committing`. While set, `typed_bulk_index_memory_take/release` and the takes and
releases in `bulk_build`, `bulk_set_errtext` and `bulk_clear_errtext` return immediately (under TEST_BUILD they only move the hwm
counters). Set after the check passes, cleared right after execute and before the bridges are freed (their charge
was taken before and is released normally). Written before the pool dispatch and after the join, so a plain int
is enough. No per-row flags.

### Task 4 — the estimate
An accumulator in `typed_bulk_insert.c`, used by Task 5 and Task 6:
`bulk_need_init(acc, schema, index specs, index types, K)` (Task 6 passes the IO pool size), `bulk_need_add(acc, shard, klen, new_len, old_len, incoming)`
(rows arrive grouped by shard, so only the current shard changes; finished shards go in a K-sized min-heap; `incoming` is the row's `source` byte length from `bulk_build`),
`bulk_need_total(acc)`. `K = max(1, min(groups, parallel_io_pool_size()))`.
Total = one request-wide engine term + in-window `r->owned` for all rows + the K largest shard totals.
Per shard from row count `n`, total value bytes and largest value (no per-row × per-index loop):
- engine: `slotcask_bulk_commit_bytes` in `slotcask.c`, calling the allocations' own rounding helpers
  (`req_res_pow2`, the append helpers' growth, `db->bulk_commit_window`, fallback 4096);
- old values: sum of the per-row OLD sizes (`n × old_len` when uniform);
- index: `typed_bulk_index_commit_bytes` in `query_bulk.c`: window state, per-field arrays (old and new live
  during one `bw_realloc`), delete/trigram/buffer lists, bitmap entries, ops and pending values for bitmap
  indexes only, the largest field's merge scratch, and keys, each plus `BwAllocationHeader`:
  fixed field `n×(1+width)`; varchar `min(n×min(544,1+width), n+total bytes)`; a non-final varchar part of a
  composite adds 2 terminators plus at most 1 per byte; numeric sortable form `7+2×digits`, digits bounded by P or
  by value length; trigram/bitmap payload = the field bytes, not capped at 544; updates and upserts stage old and
  new keys.
- in-window rows: `base` (moved from `bulk_build` into a shared helper; its schema-constant part computed once in
  `bulk_need_init`): schema constant + OLD size when OLD is read + incoming bytes, plus the old size per `$copy`
  target (count `$copy` by substring, once for a shared criteria patch; no extra JSON parse). Per shard one
  transient for the row with the largest `base`: `8×base + 4096`, matching `bulk_build`'s own
  `reservation=8*base+4096`. **`base` includes `old->vlen` whenever OLD is read**: `typed_prepared_old` borrows
  OLD spans, but `bulk_build` still adds `old->vlen` to `base` before multiplying by 8, so the transient must
  include the OLD term too. At the moment that reservation is held the largest row's own output is not allocated
  yet: count the projected `r->owned` value of every other in-window row in full and add the transient instead of
  the largest-base row's projected `r->owned` (equivalently, subtract that row's projected new-value length from
  the in-window `r->owned` sum). New value length is `r->vlen` when prebuilt, else `base`, capped at
  `sc->max_value`.
- separate constructor pre-check, not part of the sum, only for rows that are not prebuilt: when the schema has
  numeric fields, a multi-row request (more than one row) conservatively refuses if
  `largest incoming + schema constant + 12×min(largest incoming, 160 KiB) + 1024 > limit`, where incoming is the
  row's source bytes. This upper-bounds `typed_prepared_set`'s numeric check
  (`heap_before + 1024 + 12×cell_text <= limit`): `largest incoming + schema constant` bounds the already-retained
  heap, and accepted numeric text is bounded by `DEC_TEXT_MAX` (~144 KiB, below 160 KiB). A one-row request skips
  this conservative test: the constructor itself decides, and on failure nothing has been written. Do **not** add
  a schema-bound OLD numeric test: with the OLD-inclusive transient, the first estimate (`old_len =
  sc->max_value`) and the exact-size recompute both include `8×old_len + 4096`, which already exceeds
  `typed_packed_render_allowance`'s `8×largest actual numeric payload + 129` and nonzero allowance floor; after a
  partial sample, a missed unusually large OLD is the Brief's stated constructor-check exception. No
  multiple-of-JSON-length test: the sum already implies `prepare_json`'s limit/8 rule. A numeric `$incr` can need
  more at budgets of a few MiB: list it as an exception in the docs. Multi-row criteria chunks share one patch:
  test it once in the validation pass.
Store each JSON row's length in `BulkRow.line_len` at parse time so neither the estimate nor `bulk_build` calls
`strlen` again.

### Task 5 — the check
In `typed_bulk_command`, after the classify loop and bridge creation: feed the accumulator with
`old_len = sc->max_value` when OLD can be read, else 0. In matched (criteria) mode use the matched sizes, passed
as a new `const size_t *mvlens` in `BulkOpts` and `typed_bulk_update_matched`; no maximum, no sampling. If `used + total > limit` and OLD can be read, sample up
to 512 evenly spaced rows drawn from up to 4 shards with `slotcask_get_ex` (value freed at once; a miss or error
counts as absent — it is only an estimate; stop after 64 MiB read), take
`old_len = min(sc->max_value, 1.25 × mean size of the rows found × fraction found)` (if the sample read every row
that can have an OLD, use each row's exact old size, no 1.25 margin, so the per-row OLD term and largest-base
transient are exact), and recompute. If it still exceeds the limit, format
`out of memory (query memory budget exceeded: needs about N MB, raise QUERY_BUFFER_MB or reduce the request size)`
(N = `used + total` rounded up to MiB) into a `static __thread` buffer, free every bridge, `bridges` and its array charge, `inputs`, `cells` and
`recs`, and go to `fail` with this text overriding the `errno` string.
Otherwise set `committing` and execute. The dry-run path is unchanged.

### Task 6 — criteria update chunks
One helper in `typed_bulk_insert.c` (where `BulkRow`/`BulkCell` are private), `bulk_matched_need(acc, n, groups,
nidx)`: every fixed charge `typed_bulk_command` takes in matched mode (rows, recs, cells, shard inputs, bridge
pointers, bridge structs and their per-row part) plus `bulk_need_total`. Task 5 in matched mode and Task 6 both
call it, with `mvlens[r->ordinal]` as old sizes (rows are re-sorted); a TEST_BUILD assertion checks the two agree
for every chunk, comparing `used + bulk_need_total` in
`typed_bulk_command` with `bulk_matched_need`. In `cmd_bulk_update`, load index types; a multi-row chunk is bounded by
`max(limit - ctx.buffer_bytes, limit / 2)`; a one-row chunk is refused only if its need exceeds `limit` (it skips
the conservative multi-row numeric pre-check; the constructor decides and a failure writes nothing). Make one
validation pass over all boundaries before the first chunk, recomputing them as chunks
run (no uncharged boundary array; keep running per-index sums). A refusal is the bare `{"error":...}` with nothing
written; dry run skips it. Test records of at least 2 KB over several chunks, and about one large row per shard. At a fixed budget also test
that these succeed: a one-row update and a one-row `auto_create` insert with JSON of about limit/12, and a one-row
update by key of a record of about limit/10 (not limit/9: `old_buf` plus the `8×old` transient alone is
then the whole budget).
Report any test whose fault counts depend on chunk boundaries (`test_bulk_update_faults`) before changing it.

### Task 7 — bitmap charge
In `v2_bulk_ins_prepare_window`, size and charge the bitmap ops by the number of bitmap indexes, not `nidx`
(pass at least 1 to `bitmap_prepare_window_init`, which treats a NULL `calloc` as failure).

### Task 8 — docs
Changelog, `docs/reference/limits.md`, `docs/query-protocol/bulk.md`, error codes: what is refused and when; the
new error text; the two exceptions; sampling can let RAM exceed the setting; dry run does not predict it;
`bulk-delete` and btree merge are not covered; a refused insert may still consume auto-key sequence numbers.

### Definition of done
Full suite green; new tests shown failing without the change; no new warnings; docs synced. ASan+UBSan and TSan
per AGENTS.md before push. Benchmarks by the human before merge: plain insert, indexed insert (single and
parallel), indexed upsert, update by key, criteria update including a very large match set (chunks may hold fewer rows
than today), one object with a large `varchar`.
