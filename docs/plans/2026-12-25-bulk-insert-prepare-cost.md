# Plan: bring bulk-insert throughput back (packed prepare cost + per-record pwrites)

Date: 2026-12-25. Branch: `perf/bulk-insert-prepare-cost` off `main` (after #456).
Status: DRAFT for review. Nothing implemented.

## Brief

**Problem.** `bench-kv-parallel` (1M rows, 5 x 200k, splits=16, same machine, same disk) fell
from about **1.3 M rows/s** (single JSON) to **0.29 M rows/s**. A first-parent bisect
(115 merges, one build and one run each) puts the first slow merge at **#385** (`136bd59`,
packed layout default): 1.29 -> 0.36 M rows/s. A second, smaller effect starts at **#439**
(`14717a1`): system CPU goes from 5-7 s to 41 s per run for about the same rate (0.36 -> 0.29).

**Root cause (measured, not guessed).** Profile of `136bd59` vs `1dd1888` (unstripped build,
`perf record -g`, daemon process only):

| Function | 1dd1888 | 136bd59 |
|---|---|---|
| `bulk_value` inclusive | not present | 36% |
| `typed_insert_alloc` inclusive | not present | 18% |
| `typed_prepared_zero` self | not present | 8.3% |
| `cfree` self | below 1% | 8.4% |
| `typed_insert_alloc` self | not present | 4.1% |
| `bulk_plan_window_locked` inclusive | about 25% | 57% (contains `bulk_value`) |

Mechanism, from the code: for **every record** the packed path (`bulk_value` -> `typed_insert_alloc_ex`
-> `prepare_json`) (a) zero-initialises a `TypedPrepared` of about 8.4 KB (`cells[256]` at 24 B,
`owned[256]`, `seen[256]`) and then memsets it again in `typed_prepared_free`, (b) zero-initialises
`RowCompute computes[MAX_FIELDS]` (about 10 KB) in `prepare_json`, (c) validates the JSON twice
(`row_json_value` over the whole text, then the field parse), (d) `calloc`s a buffer per scalar
field and frees it, and all of this runs **inside `bulk_plan_window_locked`, i.e. while the shard's
writer gate is held**, so the cost is paid serially per shard. The pre-#385 path
(`typed_encode_defaults`) encoded straight into the destination buffer with no per-record heap
traffic. So the answer to "did we do these checks before?": the same per-field validation existed
(`encode_field_len`), but it wrote in place; the new strict-grammar path allocates and zeroes per
field and per record.

**Measured #439 effect** (481ca4a vs 14717a1, same machine, 1M rows, 2 runs each; rate in M rows/s, single JSON / single CSV / parallel JSON / parallel CSV): 481ca4a 0.33,0.32 / 0.41,0.41 / 0.30,0.19 / 0.13,0.14, system CPU 5-6 s; 14717a1 0.27,0.28 / 0.33,0.33 / 0.39,0.40 / 0.15,0.16, system CPU 41-42 s. So #439 raises system CPU about 7x, costs the single-request phases about 16-20%, and helps the parallel phases (the redundant-msync removal it targeted; parallel JSON is noisy). It is a trade-off, not a clean regression, and it is NOT the main cause: 481ca4a is already slow (0.33) because of #385.

The #439 mechanism: that PR replaced mapping stores with `pwrite` for the 1-byte segment flag, the
24-byte kf slot and the 8-byte kf header counter (3 `pwrite` per record, about 3.6M calls per
300k-row run under `strace -c`). Its code comment says a store into a warm clean page stalls the
following sync; that was a single-write finding. In a bulk window the same stores are followed by
one sync per window, so the trade is different, and has not been measured for bulk.

**Prototype results (Task P and C diagnostics, done; patch kept outside the repo).** 1M rows, same
machine, 2 runs each; single JSON / single CSV in M rows/s; user/system CPU in seconds. FAST = single-pass
JSON insert encoder; NOPW = mapping stores instead of per-record `pwrite` for the segment flag, kf slot and
kf header counter.

| Config | Single JSON | Single CSV | CPU user / sys |
|---|---|---|---|
| baseline (current main) | 0.26, 0.28 | 0.33, 0.33 | 29 / 41-43 |
| NOPW | 0.34, 0.34 | 0.42, 0.41 | 27 / 5-6 |
| FAST | 0.23, 0.28 | 0.32, 0.33 | 24 / 44-45 |
| FAST + NOPW | 0.35, 0.36 | 0.42, 0.42 | 22-23 / 6 |

NOPW alone gives +25% and cuts system CPU 7x (the per-file write lock on ext4 serialises the tiny
`pwrite`s from the parallel shard workers: `osq_lock`, `rwsem_spin_on_owner`, `ext4_block_write_begin`
dominate the profile). FAST alone cuts user CPU 17% and does not raise the rate. Together they reach
0.35 against 1.3 at `1dd1888`, so neither is the main cause.

**Main cause (found from the counters and the code).** `typed_bulk_command` sets
`value_compute=bulk_value, value_rewrites_payload=1` for every typed bulk insert. At `1dd1888`
(`query_bulk.c`) a plain insert set `value_rewrites_payload = has_ac` (only schemas with an
`auto_create` field) and encoded each value in the parallel stage phase. With the flag set, a record skips
the **P wave** (`bulk_stage_payload_wave`: parallel payload staging plus one batched sync per file across
all shards, merged across requests) and is instead staged after `value_compute` runs inside the locked
`bulk_plan_window_locked`, then made durable by the per-window D5 pass (`bulk_sync_fallback_payloads`).
Evidence: `fdatasync` calls rose from 86 to 338 for the same 300k-row run, and the pre-marker payload
step took 2.9 s against 0.5 s (counters, `1dd1888` vs `136bd59`). Consequences: the row build runs
serially per shard under the gate, and the payload syncs are no longer batched.

**Logical flow of the change.**
1. Task 0 baseline (the table above is the current-main baseline on this machine; the human reruns it
   on the final branch).
2. **Task B (main fix):** for plain inserts, build every row in a parallel pre-pass before
   `slotcask_bulk_request_execute`, set `rec->value/vlen/hdr2` from it, and hand slotcask records that
   ride the P wave again (`value_compute=NULL`, `value_rewrites_payload=0`), unless the schema has an
   `auto_create` or `seq` default (those keep today's in-window path).
3. Task C (independent, measured +25% on its own): per-record `pwrite` -> mapping stores in bulk
   windows only.
4. Tasks A / E (user-CPU trims; A and E are not needed to restore the P wave): reconsider after B and C
   are measured; A is also the fallback for the in-window path and for updates.

**Decisions.**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| 1 | Task B is the main fix and goes first | Encoder first (Task P/E), or Task A first | measured: FAST alone gives no rate gain; the cause is staging under the lock | DEFAULT |
| 2 | Plain upserts only: schemas with an `auto_create` or `seq` default, requests with `if_not_exists`, and dry runs keep today's in-window path | Also prebuild those | `auto_create` copies from OLD; a prebuilt `seq` value is burned on a row later rejected; on the P wave a row rejected by `if_not_exists` has already been staged and synced, leaving an untracked abandoned record on disk (the kf `deleted` counter, `orphaned` and auto-vacuum do not see it), so an idempotent retry of a loaded batch would silently grow the files. The same class already exists today for single writes (`slotcask_insert_with_hooks` forces `if_not_exists` on the P wave) and for per-record generated-key collisions; those stay, and are documented | DEFAULT |
| 3 | Indexed requests stay on the non-chainable path: `typed_bulk_index_compute` (`query_bulk.c`) gets a NULL guard for `original_compute` and keeps installing itself | Drop the wrapper so indexed inputs become chain-admissible (the `1dd1888` behaviour; the comment above `bulk_input_chain_admissible` says indexed diffs must not chain) | smallest change, keeps today's chaining rules | NEEDS YOU |
| 4 | Task C scoped to bulk windows, adopted only if the targeted re-measure holds (+25% single-request, no tail stalls) | Revert #439 everywhere | #439 helps parallel phases and single writes | NEEDS YOU |
| 5 | Benches and `perf` runs by the human; executor prints commands and waits | Executor runs them | repo rule (this investigation was run by the agent at the user's request) | DEFAULT |
| 6 | Tasks A and E decided after B and C are measured; A's reviewed text is kept below as the fallback | Do A now | B removes the cost from the lock, A only shrinks it | DEFAULT |
| 7 | `TYPED_PREP_PREVALIDATED` etc. only inside Task A (unchanged) | n/a | n/a | DEFAULT |

**Blast radius.** Task B: `typed_bulk_insert.c` (`typed_bulk_command`, `bulk_value`, response loop, two
`BulkRow` fields), `query_bulk.c` (`typed_bulk_index_compute` NULL guard), `slotcask.c` (one TEST_BUILD
counter only), docs (`bulk.md`, changelog); no format or protocol change. Task C: `slotcask.c`
(`bulk_seg_apply_flags`, `kf_commit_planned_slot`, `kf_hdr_set_*`, switch `kf_pw_ok`). Task A: as listed
under Task A. Not breaking. User-visible differences, all documented: a stored record that fails `typed_row_open`
is overwritten by a plain upsert instead of failing the row with `invalid OLD record`; the per-row
memory reservation no longer includes `old->vlen`, so a borderline row refused with `ENOMEM` today may
be accepted; `auto_update` is stamped at pre-pass time instead of window time. The multi-request
chain path (`bulk_input_chain_admissible`), idle in production today because typed bulk is the only
source of upsert inputs and always sets `value_compute`, becomes live for unindexed plain upserts.

**Test strategy.** Existing suite stays green. Task B: a test that a bulk insert of N plain rows takes the
P wave (the `commit phases` counters show `pre_marker_p` batched: `fdatasync` count per request does not
grow with the number of windows) and results are identical to the in-window path (same stored bytes,
same response, same error groups and ordering) over a mixed batch of valid rows, malformed rows, duplicate
keys, `if_not_exists`, generated keys, indexed fields; auto_create and seq schemas still use the in-window
path; memory-budget refusal behaves as before. Performance guard: the human-run bench.

**Out of scope.** Changing the packed format, the durability protocol or sync counts; benchmark
documentation numbers; the `bench-kv-parallel` change (in #456).

**Review log.** Rounds 1-3 reviewed Task A (all findings resolved; the reviewed Task A text is unchanged).
Round 5 (fresh Opus delta, Task B): 0 blockers, 1 silent-damage major (pre-pass compaction vs bridge position binding: bridges bind `count`/`batch`/`user_ctx`/hashes at creation) -> steps reordered (pre-pass over `b.rows`, build recs from survivors, then bridges, bridge reservation up front); clarity majors (generated keys and cancelled-request abandoned records documented; chain test must assert a chain formed; differential exclusions and indexed `find` comparison; peak-memory instrumentation) and minors (`rc=0` on zero groups, global test knobs reset) folded in. Round 4 (fresh Opus reviewer on the re-plan, Task B): 1 blocker (index bridge calls a NULL `value_compute` -> NULL guard, decision 3), 1 silent-damage major (`if_not_exists` re-sends leave abandoned staged records -> excluded from eligibility; old decision 3 removed), clarity majors (chain path becomes live; zero-group case; P-wave test instrumentation; differential test knob) and minors (undeclared user-visible changes, charge order, response-loop group data, docs) -> all folded in. Round 6 (final delta): 0 blockers, 0 silent-damage majors; 1 clarity major whose wrong guess is silent (group-boundary rule during compaction) fixed in place plus a test row, minors folded in. Exit.

## Plan

Execution rules: continue on the existing branch `perf/bulk-insert-prepare-cost` (rebase onto
`main` once #456 is merged); tasks in order; build with `SKIP_TESTS=1 ./build.sh`; tests with
`./build/bin/shard-db-test run[-all]`; full suite `run-all --jobs 8`; leave work uncommitted. Bench
and `perf` steps are run by the human: print the exact command, wait for the pasted output. If an
assumption about the code is wrong, write `PLAN_NOTES.md` and halt. If a decision is not covered,
stop and ask.

### Task 0: baseline (diagnostic, no code change)

Human runs `bench-kv-parallel` (`SHARD_BENCH_SPLITS=16 SHARD_BENCH_TOTAL=1000000
SHARD_BENCH_CHUNK=200000 SHARD_TEST_TMPDIR=$HOME/.cache/shard-bench-tmp`) three times and
`perf record -g -e cpu-clock` on one run of an unstripped build (`DO_STRIP=0`). Executor records the
medians and the daemon top-12. Halt condition: if `bulk_value` inclusive is below 20% of the daemon
profile, the root cause above is wrong: write `PLAN_NOTES.md` and stop.

### Task P (done): single-pass encoder and no-pwrite prototypes

Throwaway patch (not in the repo) measured as in the Brief: FAST alone no rate gain, NOPW +25%,
both 0.35 M rows/s. Conclusion recorded above; Task E is shelved unless B and C leave user CPU as the
limit.

### Task B (main fix): build plain-insert rows before the shard locks

Symbols: `typed_bulk_command` (inputs construction and the `value_compute=bulk_value,
value_rewrites_payload=1` initialiser), `bulk_value`, the response loop that walks `inputs[g].recs`,
`BulkRow`/`BulkCell`/`BulkShared`, `bulk_stage_payload_wave` and `bulk_sync_fallback_payloads` in
`slotcask.c` (read only).

Eligibility, computed once per request in `typed_bulk_command` before any row is built: insert mode
(`!update`), not dry-run, `!if_not_exists`, and no live field of the schema has `default_kind` of
`DK_AUTO_CREATE` or `DK_SEQ` (the same `has_ac` idea as `1dd1888` plus `seq`). Otherwise the current code path runs
unchanged.

Eligible path (order matters: the index bridge binds to record positions when created):
0. The metadata charge (`recs`/`cells`/`inputs`) is taken where it is today. The pre-pass never reaches a
   row through `rec->user_ctx` (it iterates `b.rows` directly), so it is independent of the bridges. Before
   the pre-pass, reserve `groups*sizeof(void*) + sum over groups of typed_bulk_index_bridge_bytes(n_g)`
   for the bridges (an upper bound computed from the pre-compaction group sizes); release that reservation
   before the existing `bridge_array_bytes` take (the reservation already includes the bridge array), and
   the bridges then take their own charge. The reservation applies only when `nidx>0`; its sums use
   saturating addition. There is no deadline check in the pre-pass (none exists in today's in-window path). This keeps today's
   behaviour that a bridge charge failure surfaces before per-row `W_NOMEM` drops.
1. Run a parallel pre-pass over `b.rows` (the compute pool, `parallel_for`-style chunks; each row is
   independent: its own `r->owned`, `r->error`, `r->charged`; `BulkMemory` is atomic) that does exactly what
   `bulk_value` does for the `old==NULL` insert case today: the reservation charge, the constructor
   (`typed_insert_alloc_ex`/`typed_insert_inputs_alloc_ex`), `pkr_record_fits`, `typed_index_validate_new`,
   and the release down to `len`. Factor that body out of `bulk_value` into one function taking the row, the
   delimiter and the flags directly (not a `SlotcaskBulkRec` whose `user_ctx` is a cell), used by both paths
   so the bytes and error texts cannot diverge.
2. Build `recs`, `cells` and `inputs` from the surviving rows only, allocated at the pre-compaction
   `b.count`/`groups` upper bound (the retained metadata charge is unchanged). Use a survivor counter `j`
   that drives `recs+j`, `cells[j]` and `BulkRow.rec`. A new group starts when a survivor's shard differs
   from the CURRENT group's `kf_shard_id` (never from `b.rows[i-1]`: if the first row of a shard failed, its
   survivors would otherwise compare equal to the failed row and be appended to the previous shard's
   input and written to the wrong kf shard). Set `r->x=&shared` on every row before the pre-pass. Each
   survivor rec keeps `.status=-1`, `.if_not_exists=r->generated`, `.key/.klen`, and gets
   `rec->value=r->owned, vlen, hdr2=PKR_FLAGS`; `BulkRow.rec` and `BulkRow.group` are assigned to the final
   indices; failed rows get `rec=NULL` and `group=SIZE_MAX`, and the response loop reads `inputs[group]`
   only when `rec!=NULL`. `cells` are kept (they are the bridge's `original_user` pointer; do not remove
   them as dead). Everything downstream uses the one compacted group count (`bridge_array_bytes`, the
   `bridges` loops, `pending`, execute's `ninputs`, `inputs[g].nrecs`).
3. Inputs: `value_compute=NULL` and `value_rewrites_payload=0` (so the records ride the P wave). When the
   request is indexed, `typed_bulk_index_bridge_create` runs after step 2, on the compacted groups, and
   still installs `typed_bulk_index_compute`, which returns 0 without swapping `user_ctx` when
   `original_compute` is NULL (decision 3). The bridge is created, freed and charged exactly as today.
4. The response/accounting loop iterates `b.rows` in their sorted order, reads each row's result from
   `BulkRow.rec` (or its `error`) and each group's `inputs[g].rc` / `cap_reached` through `BulkRow.group`,
   so error groups and ordering are unchanged. If every row failed there are zero groups: skip the bridge
   block and `slotcask_bulk_request_execute`, set `rc=0` explicitly, and go straight to the response (no
   `calloc(0)`, no `EINVAL` from execute). `BulkRow.rec` is not read after `free(recs)`. The two new
   `BulkRow` fields are plain row-array growth (the row array is not separately charged today; no change).
5. Docs: `docs/query-protocol/bulk.md` (record-level behaviour of an existing key whose record is corrupt;
   the memory-limit text; that on the batched path rows are staged before the key lookup, so a generated
   key that collides with a stored key, or a request cancelled by one window's hard failure, leaves
   abandoned staged records, a class that already exists for single writes) and the changelog.

Invariants: stored bytes identical to the in-window path; memory: the final retained charge is unchanged (rows already hold `r->owned` until `bulk_free`);
the pre-pass adds only the transient per-row reservations in flight. Measured with a TEST_BUILD
high-water atomic in `bulk_take` on a request sized to 80% of `QUERY_BUFFER_MB`: the request must still
succeed with the same inserted count as the in-window path; halt if it fails; `if_not_exists` and generated-key semantics unchanged except
decision 3; the index bridges (`typed_bulk_index_bridge_create(&inputs[g])`) see the same records.

Steps (test first): (1) a TEST_BUILD global `g_typed_bulk_force_inwindow` (declared in
`typed_bulk_insert.c`, set by tests, reset on every exit path; safe because cases run in separate
processes or sequentially under `--jobs 1`) that forces the in-window path; a pinning differential test
runs the same mixed batch (valid rows, constructor failures, duplicate keys, an existing-key overwrite,
an indexed twin schema, and a failed row that is the first row (by ordinal) of a shard with survivors
behind it and a non-empty earlier shard, which catches a group-boundary misroute) through both paths and compares stored records by key, response text and error
ordering, and for the indexed twin also the results of indexed `find` queries on every index (this is
what catches a bridge/compaction mix-up). Generated keys, `auto_update` stamps, a corrupt-OLD row and a
borderline-`ENOMEM` row are excluded from the byte comparison (they differ by design); generated keys
are compared by count and shape. It passes before the change because both paths are the same then; it
pins behaviour; (2) the fail-first test: a TEST_BUILD counter in `slotcask.c`
(`slotcask_test_staged_in_wave()`, incremented where `st[i].staged_in_wave=1` is set in the
`txn->req` branch of `bulk_stage_one_shard`) must equal the number of built rows for an eligible
request and 0 for an `auto_create`, `if_not_exists` or dry-run request; (3) concurrent requests with
disjoint keys, with `g_shard_test_bulk_chains > 0` asserted (as `test_bulk_res_count` does) so the test
cannot pass vacuously, and with overlapping keys (which never chain: `bulk_chain_keys_conflict`),
return the same final state as sequential requests;
(4) implement; (5) full suite; (6) because the diff touches shared state and concurrency, the
ASan+UBSan and TSan runs are three consecutive times each at the end of the branch; (7) the human
reruns Task 0's bench.

### Task A (fallback / updates): prepare cost proportional to the schema

Symbols: `typed_prepared_init/free/zero/old`, `prepare_json`, `typed_insert_alloc_ex`,
`typed_insert_inputs_alloc_ex`, `bulk_value`.

Invariants: `cells[i]`, `owned[i]`, `seen[i]` are only touched for `i < schema->nfields` (verified for
`typed_row.c` and `query_find.c`; the executor re-greps every use as the first diagnostic step and
halts if any index can exceed `nfields`). `typed_prepared_init` and `typed_prepared_free` keep their
present behaviour for every existing caller (including `schema==NULL`, double free, and the
`query_find.c` sites). Memory accounting (`p->heap`, `g_query_buffer_max_bytes`) is unchanged; every
error path leaves no owned pointer behind.

Steps (test first for each; none fails before the change, they pin behaviour):
1. Golden test `test-typed-prepare-golden`. Entry points: `typed_insert_alloc_ex` (JSON insert),
   `typed_insert_inputs_alloc_ex` (CSV positional insert), `typed_update_alloc` and
   `typed_update_computed_alloc_ex` (`$incr`, `$copy`). Schema covers every type, NULLs and literal
   defaults. The schema must include an omitted `numeric` field with a non-zero literal default (guards the `seen` constraint in step 2). Fields whose defaults are non-deterministic (`random(N)`, `uuid()`, `auto_create`,
   `auto_update` (stamped by both update constructors), real `seq(...)`) are checked for
   length/shape only; the test passes a temp root/object, and `seq` fields run with
   `TYPED_PREP_DRY_DEFAULTS` or are left out. Expected bytes are produced on the base commit by the
   test itself before any code change: the first change, made on the unmodified tree and left uncommitted, is
   the test with the expected hex pasted from a one-off run printed by the test in a `PRINT_GOLDEN`
   mode (the executor runs it once, pastes the hex, then removes the mode).
2. Prepared-row lifecycle. Declared in `typed_row.h` (public, so tests can call them):
   - `typed_prepared_begin(p)`: cheap header init, no big memset: `schema=NULL, heap=0, bytes=0,
     checked=0`. Called at the top of each of the four entry points, before any early return.
   - `typed_prepared_release(p)`: if `p->schema==NULL` owns nothing and returns; otherwise frees
     `owned[0..schema->nfields)`, clears that range of `owned` and `seen`, sets `schema=NULL`,
     `heap=0`. (Deliberately differs from `typed_prepared_free`, which loops `MAX_FIELDS` for
     `schema==NULL` because `query_find.c` and tests rely on that.)
   - `typed_prepared_reset(p, ts)`: `typed_prepared_release(p)` (under the prior schema's
     `nfields`), then `schema=ts, checked=1, bytes=prefix+directory, heap=0` and zero `owned` and
     `seen` over `[0, ts->nfields)`. `cells[i<nfields]` are overwritten by `typed_prepared_zero` /
     `typed_prepared_old` and need no clearing.
   - `typed_prepared_zero`, `typed_prepared_old` and `prepare_json` call `reset`/`begin` instead of
     the whole-struct memset paths; every final cleanup at the four entry points uses
     `typed_prepared_release`, never `typed_prepared_free`. `typed_prepared_old` must call
     `begin`/`release` semantics before it reads `p->schema` / `p->heap` (it reads them for
     `retained`; with `begin` they are zero on a fresh variable).
   - `typed_prepared_zero` keeps its trailing clear of `seen` (sized to `nfields`), after its loop: the
     numeric zero cells are built through `typed_prepared_set`, which sets `seen[i]=1`, and a stale
     `seen` makes `prepared_defaults_mode` skip the field's default. `reset`'s clear does not replace
     it. `typed_prepared_old` relies on the caller's `begin`/`init` (it reads `p->schema`/`p->heap`
     for `retained` first, then `reset`s); it does not call `release` first. `prepare_json` never
     calls `begin` itself; its `fail:` cleanup may be `release` (schema is set there).
   - `typed_prepared_init/free`, `typed_encode_alloc` (used by `index.c` and tests; keeps
     `init`/`free`) and the `query_find.c` sites are untouched.
   Test `test-typed-prepare-reuse`: same schema, same variable: row A supplies field F (which has a
   literal default), row B omits F; assert B gets F's default (which differs from the type's zero value) and B's bytes equal a
   fresh-variable build; plus assert `p.seen[0..nfields)==0` immediately after `typed_prepared_old` on
   a reused variable (so `reset`'s clear is load-bearing). Plus early-return paths (`!json`, an
   oversize request, malformed JSON, a schema that fails `packed_schema_ok`, an OLD that fails
   `typed_row_open`) leave nothing leaked or double freed under ASan (run once at the end of the
   branch).
3. `prepare_json`: `RowCompute computes[MAX_FIELDS]` (8 KB) is zeroed lazily, before the first `row_compute_parse(&computes[i])` of a `$`-computed
   value (never after: that would wipe the entry just parsed), and an `any_computed` flag gates the final copy-source loop (that loop reads
   `computes[i].op`/`.source` and must not run on unzeroed memory). The per-computed-field
   `RowCompute one[MAX_FIELDS]={0}` zeroing is sized to `nfields`. `typed_update_computed_alloc_ex` passes
   `computed=1` for every update (`typed_update_alloc` does not reach `prepare_json`), so the saving
   applies to inserts (`computed=0`) only; updates still
   zero once per row when any `$` value appears, never otherwise. Test: golden set, existing
   computed-update tests, and a case where a `$copy` source is itself computed and a case with no `$`
   value on an update (documentation only: uninitialised reads are not reliably detectable, so this
   is not counted as the guard; the gate is verified by code review).
4. `prepare_json`: add `TYPED_PREP_PREVALIDATED`; `bulk_value` passes it on both the insert call and the
   bulk update call (every document it receives has already passed `typed_json_validate`: per-row
   `r->json` via `bulk_json`, criteria-update `r->x->patch` via `typed_update_patch_check`), and the
   `row_json_value` pre-pass is skipped only when set. Single writes keep today's order. Test: a corpus
   combining a field error with a later syntax error (`{"intfield":"abc",`, `{"typo":1,`) returns
   today's text on the single path; the bulk path can never see a malformed document, so its
   assertion is only the field-error text.
5. `bulk_value` constants: size the CSV branches' `TypedInput inputs[MAX_FIELDS]={0}` zeroing to
   `nfields`. The per-field default `extra` sum (the `strlen`/`strtoul` loop) is computed eagerly once,
   in the `BulkShared` initialiser in `typed_bulk_command` before any pipeline task starts (read-only
   afterwards, so no data race); `bulk_value` still adds the per-record `old->vlen` and source length
   and keeps the overflow checks (`S > SIZE_MAX-base` after each add, and the existing
   `2*(size_t)strtoul(...)` arithmetic including wrap, identical to today). The precomputed sum saturates to `SIZE_MAX` on overflow and the single `E > SIZE_MAX-base` check is
   made once per record (equivalent to today's interleaved checks since `base >= 2` and addends are
   non-negative; a plain wrapping sum would not be, for a hand-edited huge `random(N)`). Test: in-process,
   set `g_query_buffer_max_bytes` at byte granularity (restore afterwards; run with `--jobs 1`
   semantics or a case-local process), find on the base commit by bisection the smallest limit that
   accepts one record for a schema with every default kind (fixed widths, literal, `random(N)`,
   generator defaults), hard-code it, and assert accepted at L and refused at L-1 after the change.

After each step: build; golden test; `run-all --filter typed`. After step 5: full suite; the human
reruns Task 0's bench; paste before/after.

### Task C: bulk-window store method (independent of B/A)

Diagnostic first, run by the human: a harness (extend `bench-write-path` or a variant of
`bench_bulk_insert.c`) that commits a 20k-record bulk window with (i) the current per-record
`pwrite` for the segment flag (`bulk_seg_apply_flags`), kf slot (`kf_commit_planned_slot`) and header
counter (`kf_hdr_set_*`), and (ii) mapping stores plus one sync. The existing switch is `kf_pw_ok(kh)`;
bulk-only selection means passing a flag from the bulk window callers, not changing the single-write
callers. Report syscall count, system CPU and request latency. Adopt (ii) for bulk windows only if
system CPU drops at least 30% with no latency loss and the 2-3.6 s tail stalls recorded in
`docs/plans/2026-12-25-durability-waits-audit.md` (finding 4) do not reappear. If (ii) is adopted, the
`kf_pwrite_fail` fault seam does not cover that path: add an equivalent seam and test for the mapping
store (injected failure leaves the marker in place and replays), or do not adopt. Crash-safety order
(payload sync, marker publish, flag activate, kf slot, counter) must not change; KFM2 replay tests
must pass.


## Execution note (Task B)

`BulkRow.rec`/`.group` were not added: the response loop keeps walking `inputs[g].recs` and counts pre-pass failures separately (`errors += failed`). `BulkRow` gained only `vlen`. Tests: `src/test/cases/test_typed_bulk_prebuild.c` (equivalence against the forced in-window path via `g_typed_bulk_force_inwindow`; P-wave counter `g_shard_test_staged_in_wave`; `auto_create` ineligible). Not yet written: indexed-twin comparison, concurrent-chain test and 80%-budget test.
