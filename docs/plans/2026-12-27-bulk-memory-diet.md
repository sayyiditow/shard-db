# Bulk write memory diet (audit items 2–7)

Base: `main` after PR #462 merged (`80283eb`).

## Brief

**Problem and root cause.** Bulk insert/update/upsert now reserve their peak
memory up front, including btree bulk-merge memory, but the reserve is built
on structures that still waste a large amount of real RAM. The remaining
audit items 2–7 are structural: duplicate per-row bookkeeping structs, a
per-row JSON value copy, whole-request btree index staging, un-slimmed
slotcask per-record state and reservation map, intermediate JSON parse arrays,
and the inline `records` copy held by the server. Fixing accounting (already
landed in #460/#461) did not remove those bytes; it only made the budget
honest about them.

**Goal.** Reduce peak RAM for bulk writes across audit items 2–7 with no new
setting, no wire/on-disk format change and no throughput regression. For each
item run an A/B benchmark before and after: a memory reduction is the required
outcome; a speed gain is welcome but not required. If an item reduces RAM and
does not regress any benchmark phase beyond noise, keep it even if speed is
flat.

**Logical flow.** Six code tasks, in this order, each with its own A/B gate:

1. **Item 4 — alias JSON value spans.** Decode each record's value as a span
   into the request buffer instead of `bulk_copy_b`-ing it per row; construct
   rows through length-bounded JSON APIs. Removes one allocation + copy per
   JSON row and the per-row value charge.
2. **Item 6 — slim per-row structs and the index bridge.** Move request-wide
   constants into `BulkShared`, drop duplicate pointers/estimate fields from
   `BulkRow`, shrink `BulkCell` to a row pointer, and replace the per-row
   `V2BulkInsCtx` + fat `BulkInsRecord` bridge with one per-shard context plus
   a 32-byte record carrying only hash/context/original user.
3. **Item 7 — pre-size rows and decode JSON directly into them.** Remove the
   `BulkSpan`/`BulkDec` intermediate arrays (keep a compact span table),
   pre-size `BulkRow` to the exact record count, decode workers write rows
   directly, and a serial compacting pass preserves today's validation,
   duplicate, ordinal and error-group behaviour.
4. **Item 3 — remove the server's inline `records` copy.** Pass the raw
   `records` span from the parsed request into a length-bounded bulk JSON path;
   no `json_obj_strdup_raw` copy for inline `bulk-insert` and `bulk-update`.
5. **Item 2 — slotcask state and reservation-map diet.** Drop unused
   `plan_slot`/`plan_reused_tomb` and duplicated hash/key copies from
   `SlotcaskBulkState`/plan entries; shrink `ReqSlotRes` from 48 bytes to a
   16-byte `{slot, record pointer}` map, deriving key bytes from the record;
   update the engine estimate and actual `BULK_ENG_ADD` charges together.
6. **Item 5 — defer btree key materialization to apply.** Prepare no longer
   builds/stores btree new keys or old-key delete ops for every window; apply
   derives old/new keys from `rec->value`/`rec->old_value` per window, keeping
   old deletes before new merges per field. Bitmaps and trigrams keep their
   existing staging.

Then update docs/changelog and run the final full suite + sanitizer gate.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Per-item A/B gate is mandatory; keep a change when RAM drops and no benchmark phase regresses >5%; a flat-speed change with lower RAM is accepted | require a speed gain per item | human explicitly asked for A/B to prove gain or at least no regression while RAM is reduced | **DECIDED (human)** |
| Benchmark gate: snapshot the pre-task `shard-db-bench`, build post-task binary, run `scripts/bench-ab.py` with 5 interleaved rounds, record the table and memory diagnostics in `PLAN_NOTES.md`; one-off `/tmp/opencode` harnesses are allowed for physical RSS when the bench does not expose it | compare only against `main` | isolates each item's effect on top of prior tasks; a cumulative regression would hide an item that gains here and loses there | DEFAULT |
| Item 3 uses a length-bounded JSON parser (`typed_json_validate_span`, bounded `bulk_json`) and passes the `records` span from the parsed request | temporarily NUL-terminate the request buffer at the records end | mutating the caller's request buffer is unsafe for const callers and can corrupt trailing fields; bounded parsing is reusable for item 4's value spans | DEFAULT |
| Item 4 aliases JSON values into the request buffer and marks them non-owned; owned JSON stays supported by an ownership flag | always copy today's way or mutate input | removes the per-row copy without changing the request lifetime contract (`typed_bulk_command` already requires the JSON buffer to outlive the call) | DEFAULT |
| Item 6 keeps one `BulkShared *x` per row (constants/memory/estimate flags moved into `BulkShared`), replaces `cas`/`errtext` with a lazily allocated `BulkRowExtra`, drops `memory`, `charged` and all `est_*` fields except one `size_t sampled_old` used by old-size sampling, and targets `sizeof(BulkRow) <= 80` | drop `x` too via a new callback context; use a temporary old-size array | `bulk_value` / `value_compute` receive only `(old, rec)` and need a way back to request constants; one shared pointer is the smallest safe bridge without changing `slotcask_bulk_value_fn`; `sampled_old` is the only sampled dynamic value that cannot be recomputed | DEFAULT |
| Item 7 keeps a compact span table (shrunk to exact count) and removes `BulkDec`; rows are pre-sized to exact count and decoded directly | decode serially without spans; remove parallel decode | serial decode would likely regress large-request parse speed; keeping exact-size spans retains parallelism while removing the 80 B/row `BulkDec` array and row-array doubling slack | DEFAULT |
| Item 2 `ReqSlotRes` becomes `{size_t slot; const SlotcaskBulkRec *rec;}` (16 B, empty = `rec == NULL`), capacity formula stays `req_res_pow2(2n)`; duplicate compare reads key bytes from `rec` (key-bytes compare only) | 1.5× load factor; keep copied hash/key | lower risk and still cuts the map ~3×; chain seed copies record pointers, which outlive the request commit chain; key bytes are unique so hash-first filtering is not required | DEFAULT |
| Item 5 apply recomputes btree keys from `rec->value`/`rec->old_value`; prepare keeps a measure-only old-key validation for updates to preserve pre-marker failure on corrupt OLD records (it may transiently allocate inside numeric `dec_unpack`; it must preserve the same pre-marker errors including ENOMEM and retains no staged key buffers); new-key errors are already ruled out by `typed_index_validate_new` in `bulk_build` (Task 0 confirms) | defer all key errors to apply; keep staging old-key bytes | preserves pre-marker failure semantics without holding key buffers; NEW keys also get a pre-marker measure-only extraction validation because numeric `dec_unpack` can transiently ENOMEM even after `typed_index_validate_new`; if Task 0 finds another pre-marker failure class the task halts and asks | DEFAULT |
| Bitmaps, trigrams, `old_buf`, bulk-delete, criteria-update 2× budget, line-buffer shrink, duplicate detection, prebuild reservation and streaming merge are out of scope | include them | audit items 2–7 are scoped to these six changes; 8–9 and 10–16 remain separate work | DEFAULT |

**Blast radius.** Internal memory layouts and function signatures only; no
wire, on-disk, config or public JSON changes. Files: `src/db/typed_row.c/.h`
(bounded JSON parse/construct), `src/db/typed_bulk_insert.c/.h` (JSON decode,
row/struct layout, value spans, bulk JSON length), `src/db/query_bulk.c`
(server/API span entry points, btree apply staging, estimates, bridge),
`src/db/slotcask.c` (state/res_map/plan structures and estimates),
`src/db/server.c` (inline `records` span dispatch), `src/db/types.h` (new
command span declarations), `src/db/shard_test_ctl.h` and `src/db/util.c`
(TEST_BUILD copy counter/size helpers), test files and docs.
Public wrappers (`cmd_bulk_insert_string_ex`, `typed_bulk_insert_command_ex`,
`typed_insert_alloc_ex`, etc.) keep their signatures; new `_span` variants
are additive. **Behaviour change:** budget estimates/charges drop with real
memory use, so requests near the limit may now fit; error/refusal timing and
messages for over-limit requests stay unchanged. **No behavioural change to
stored records, indexes, counters or errors.**

**Test strategy.**
- New `src/test/cases/test_bulk_memory_diet.c` (registered in `build.sh`) with
  one focused test per item: memory high-water/estimate assertions that fail
  when that item's optimisation is temporarily reverted (red proof pasted),
  plus a zero-copy/counter assertion where the allocation is uncharged.
- Per-item existing regressions: JSON parse/error/duplicate/order tests,
  prebuild and in-window paths, bulk-update JSON/delimited/matched,
  slotcask res-map/chain/durability/crash suites, slotcask/bulk indexes types,
  and the budget/reserve suites updated only by measured constants.
- Per item, one A/B benchmark record in `PLAN_NOTES.md` (5 interleaved rounds)
  plus the memory diagnostic that proves the RAM drop; no phase slower than
  noise (>5%); no full-suite failures.

**Out of scope.** Audit items 8–9 (`bulk-delete` budget, criteria-update 2×
budget), audit items 10–16 (update old values, duplicate detection,
accounting leaks already fixed, `bulk_build` reservation, connection line
buffer shrink, per-field malloc churn, prebuild deadline), bitmap/trigram
staging changes, streaming btree merge, new settings, wire/on-disk format
changes, and single-record writes.

**Review log.** Round 1 (full): 0 blockers, 11 majors (clarity/test-quality:
sampled-old storage, BulkShared contents, `line_len`/`vlen` union lifetime,
numeric `dec_unpack` allocation in measure-only validation, apply order,
bench env names/multi-window setup, committed copy hook, decode-state/cleanup
gaps, concrete slotcask types/targets/signatures, corrupt-OLD test, exact span
APIs) and 8 minors; all fixed in the plan. Round 2 (delta): 0 blockers, 1
silent-damage major (the `json`/`line` union had no input-kind discriminator),
2 clarity majors (`sampled_old` three-state representation; new-key extraction
transient ENOMEM pre-marker validation) and 10 minors; fixed in the plan by
adding an explicit `BulkInputKind` discriminator and branch rewrite,
`sampled_old_set`/bounded-path fills, pre-marker measure-only validation for
both old and new btree keys with the apply-time residual documented, and the
minor test-name/field-order/cleanup/hook-location/estimate corrections.
Round 3 (delta): 0 blockers, 0 silent-damage majors, 3 clarity majors
(pre-marker fault-test assertions must not require unchanged segment
reserve/total counters; new-key fault seam must be prepare-specific, not
inside the shared key builder; `BULK_INPUT_NONE` + shared `x->patch` must use
the JSON/patch constructor path) and 9 minors (CAS `cas_taken` wording, key
copy ownership, max/worker-scratch wording, `KfPlanRef.rec_idx` assignment and
estimate terms, unsigned `shard` check, `BulkRowExtra` empty test fields,
decode-error storage in row flags, `typed_encode_alloc` bounded delegation,
bounded span skip); all fixed in place without a behaviour change.
**Converged for human approval.**

---

## Plan

Execution rules: branch `perf/bulk-memory-diet` off `main` after PR #462;
tasks in order; leave all changes uncommitted. Build with
`SKIP_TESTS=1 ./build.sh`; targeted tests with
`./build/bin/shard-db-test run <name>`; full suite with
`./build/bin/shard-db-test run-all --jobs 8`; remove `/tmp/shard-db-*` after
runs; check `pgrep -a -f "shard-db-(test|bench)"` before rebuilding. If the
code contradicts an assumption here, write `PLAN_NOTES.md` and halt; if a
decision is not covered, stop and ask. Never weaken an existing test.

The human explicitly requested per-item A/B for this plan, so the executor
may run `scripts/bench-ab.py` and `shard-db-bench` here (no other bench runs
are authorized). Benchmark binaries are copied outside the repo under
`/tmp/opencode/ab/<task>/A` (before editing the task) and `B` (after the task
builds). Run `scripts/bench-ab.py A B <bench> 5` with the same environment for
both and record the table in `PLAN_NOTES.md`. Record the RAM diagnostic
(TEST_BUILD high-water/estimate diagnostic or a one-off `/tmp/opencode` RSS
harness) next to it. Gate: memory reduced and no benchmark phase median
slower by more than 5%; if a phase exceeds that, stop and fix before moving
on. A speed gain is not required.

### Task 0 — inventory and baseline facts (write to `PLAN_NOTES.md`; halt on mismatch)

1. Record current `sizeof` values for `BulkRow`, `SlotcaskBulkRec`, `BulkCell`,
   `V2BulkInsCtx`, `BulkInsRecord`, `SlotcaskBulkState`, `ReqSlotRes`,
   `BulkPlanEntry`, `KfInsertPlan`, `BulkSpan`, `BulkDec` (temporary
   TEST_BUILD diagnostic or throwaway TU; do not commit throwaway code).
2. Confirm: `SlotcaskBulkRec.old_value`/`old_vlen` are populated for updates
   and upserts before `prepare_window`/`apply_window` and stay valid until
   `slotcask_bulk_shard_release`; `plan->active` is rebuilt after
   `prepare_window` from `status == 0` records before `apply_window`; a
   btree key-build admission for a NEW record is checked by
   `typed_index_validate_new` inside `bulk_build`, but extraction can still
   fail transiently on numeric `dec_unpack` ENOMEM; old-key extraction can
   fail on corrupt OLD data; `typed_index_old_record_key_into(..., NULL, 0,
   ...)` and `typed_index_record_key_into(..., NULL, 0, ...)` are measure-only
   validations but still transiently allocate in `dec_unpack` for `FT_NUMERIC`
   and can return ENOMEM, which must remain a pre-marker failure; the old-key
   predicate is `rec->was_update && rec->old_value`.
3. Confirm: `req_res_map` entries can point at `SlotcaskBulkRec` records
   that remain allocated through `bulk_commit_chain_run` (including chain
   seeded entries from earlier members); no code frees a member's `recs`
   before the chain ends.
4. Confirm all inline callers of `bulk-insert` and `bulk-update` `records`
   in `server.c` go through `json_obj_strdup_raw`; list any other callers of
   `json_obj_strdup_raw` for `records` that this plan does not touch.
   Confirm the default `bulk_commit_window` is 16384 per shard
   (`ShardDb.bulk_commit_window`, `BULK_COMMIT_WINDOW` in `db.env`) and that
   the embedded bench loads `db.env` from CWD; record the exact bench env
   names (`SHARD_BENCH_COUNT`, `SHARD_BENCH_CHUNK`).
5. Record baseline test results for the relevant cases (`test-bulk-reserve`,
   `test-bulk-budget-accounting`, `test-bulk-update-chunking`,
   `test-bulk-update-faults`, `test-typed-bulk-insert`,
   `test-typed-bulk-update`, `test-typed-bulk-prebuild-equivalence, test-typed-bulk-prebuild-ineligible`,
   `test-bulk-upsert`, `test-bulk-res-map-alloc-fail`, `test-bulk-res-count-chain`, `test-bulk-res-count-chain-shard300`, `test-bulk-res-count-single-windows`,
   `test-slotcask-v2-crash`, `test-bulk-chain-bitmap-path`).

### Task 1 — Item 4: alias JSON value spans (no per-row value copy)

**Test first.** Add `test_bulk_memory_diet.c` to `build.sh` with
`t_json_value_alias`:

- bulk-insert N JSON rows into a small object; assert the charged high-water
  (`g_shard_test_bulk_mem_hwm`) is at or below the new measured bound and
  `g_shard_test_bulk_mem_released_json == 0` for aliased JSON (no value copy
  charge to release); redirect/paste output when the value copy is
  temporarily restored (expected failure: hwm higher, released json > 0).
- direct `typed_insert_alloc_span_ex` / `typed_update_computed_alloc_span_ex`
  test over a slice that has non-whitespace bytes after its end (no NUL
  terminator) succeeds and ignores trailing bytes; reject `len == 0`,
  `len == SIZE_MAX`, pointer-overflow `json + len`, and embedded NULs.
- assert `bulk_free`, rejection paths, prebuild success/OOM retry and dry run
  never free or release an aliased value span (ASan run covers).
- register the new file's cases as exact names:
  `test-bulk-json-value-alias`, `test-bulk-struct-slim`,
  `test-bulk-json-direct-decode`, `test-bulk-inline-records-nocopy`,
  `test-bulk-slotcask-diet`, `test-bulk-btree-apply-staging`.

**Implementation.**

- `src/db/typed_row.c/.h`: add end-bounded JSON scanning helpers used by
  `prepare_json` (`row_json_space_n`, `row_json_string_n`,
  `row_json_value_n`, with `end` checks before every dereference) and expose
  `int typed_json_validate_span(const char *json, size_t len)` (`NULL`,
  `len == 0`, `len == SIZE_MAX`, pointer-overflow `json + len`, embedded NUL
  or trailing non-whitespace within `len` is invalid; `typed_json_validate`
  delegates with `strlen`). Add exactly these additive constructors:
  - `int typed_insert_alloc_span_ex(const TypedSchema *ts, const
    SlotcaskOldRecord *old, const char *json, size_t len, const char *root,
    const char *object, unsigned flags, uint8_t **out, size_t *out_len,
    char *err, size_t cap);`
  - `int typed_update_computed_alloc_span_ex(const TypedSchema *ts, const
    SlotcaskOldRecord *old, const char *patch, size_t len, unsigned flags,
    uint8_t **out, size_t *out_len, char *err, size_t cap);`
  There is no separate strict update function: `flags` carries
  `TYPED_PREP_STRICT`; existing `typed_insert_alloc_ex` and
  `typed_update_computed_alloc_ex` delegate with `strlen`. Keep
  `typed_encode_alloc`'s direct `prepare_json` call working by passing
  `strlen(json)` as the bounded length so its existing
  `g_query_buffer_max_bytes/8` guard is preserved. Both span constructors
  enforce the same length/null/overflow checks and the existing
  `len >= g_query_buffer_max_bytes/8` guard, and replace the current
  `strnlen` scan in `prepare_json` with bounded scanning over `end` (no
  read past `json + len`).
- `src/db/typed_bulk_insert.c`:
  - `BulkDec` value becomes `const char *value; size_t vlen;` (no
    `bulk_copy_b` in `bulk_decode_one`); `bulk_dec_free` does not free it.
  - `bulk_add` accepts value pointer + explicit length + ownership flag (or
    add `bulk_add_span` called by JSON merge and keep `bulk_add` wrapper for
    delimited); for aliases set `r->json = value`, `r->line_len = vlen`,
    `r->line = NULL`, and mark the row's JSON non-owned (`json_alias` bit;
    pack flags cleanly). Delimited rows keep `line`/`line_len`.
  - `bulk_free`, `bulk_add` rejection, `bulk_prebuild_release_json` and the
    dry-run path only `free`/`bulk_release` JSON when owned; for an alias
    clear the pointer/flag with no free/release. `bulk_prebuild_release_json`
    keeps the existing `g_shard_test_bulk_mem_released_json` hook for owned
    JSON only.
  - `bulk_build` passes the effective patch span + length (`r->json` alias or
    shared `x->patch`) to the new span constructors; `bulk_recheck` and all
    other uses keep working. Do not change estimate behavior except removing
    the removed copy charge; update `bulk_row_prepare_est` only if it relies
    on the value being owned.
- Update `src/test/cases/test_bulk_budget_accounting.c` expected constants
  and the released-JSON assertion (measured values recorded with comments).

**A/B.** `bench-bulk-insert` (flat and indexed phases; default
`SHARD_BENCH_COUNT=100000 SHARD_BENCH_CHUNK=5000`, plus
`SHARD_BENCH_CHUNK=500`). Memory: `t_json_value_alias` hwm bound/trace
showing the removed value-copy bytes.

**Verification.** Build; run `test-bulk-json-value-alias`,
`test-bulk-budget-accounting`, `test-typed-bulk-insert`,
`test-typed-bulk-update`, `test-typed-bulk-prebuild-equivalence, test-typed-bulk-prebuild-ineligible`,
`test-bulk-update-json-packed`, `test-json-escape`,
`test-null-bulk-mixed-insert`, `test-null-bulk-update-semantics`,
`test-null-bulk-null-to-value`, plus `test-bulk-update-chunking` and full
suite before moving on.

### Task 2 — Item 6: slim per-row structs, bridge context and row bookkeeping

**Test first.** Add `t_bulk_row_struct_size` and `t_bulk_engine_hwm_drops`
(registered as `test-bulk-struct-slim`) with TEST_BUILD size helpers declared
in `src/db/shard_test_ctl.h` and implemented under `TEST_BUILD` next to the
types: `size_t shard_test_bulk_row_size(void);`, `size_t
shard_test_bulk_cell_size(void);` (in `typed_bulk_insert.c`).

- assert `sizeof(BulkRow) <= 80`, `sizeof(BulkCell) == 8` (if the row-pointer
  cell remains), `typed_bulk_index_bridge_bytes(n)` is at most
  `sizeof(TypedBulkIndexBridge) + n * 32` plus fixed bridge bytes, and no
  per-row `V2BulkInsCtx` array is allocated.
- bulk-insert, update and indexed upsert/matched cases assert the charged
  request high-water (`g_shard_test_bulk_mem_hwm` for `BulkRow`/`BulkCell`)
  and index high-water/estimate (`g_shard_test_bulk_hwm_index` /
  `g_shard_test_bulk_est_index` for bridge bytes) drop below measured new
  bounds; slotcask engine hwm/estimate (`..._engine`) is unchanged by this
  task. Reverting the struct changes (keeping the test/hooks) makes the
  assertions fail on the old higher hwm/estimate (paste red output).

**Implementation.**

- `src/db/typed_bulk_insert.c`:
  - Extend `BulkShared` with all request-wide values needed by rows and by
    the on-the-fly estimate helpers: `BulkMemory *memory`, `char delimiter`,
    `uint8_t update, dry, prebuild, if_not_exists`, `int nidx`,
    `int matched`, `const size_t *mvlens`. Set these before any row is
    constructed or handed to prebuild/estimate (`prebuild` is known before
    the prebuild loop; `matched`/`mvlens` from `o->nm`/`o->mvlens`); assert
    in tests that a row's `x` points at the fully populated shared struct.
    Keep one shared pointer on `BulkRow` (`x`); remove `BulkRow.memory` and
    replace every `r->memory` with `r->x->memory`.
  - `BulkCell` becomes `{ BulkRow *row; }` (8 bytes); all delimiter/update/dry
    reads go through `r->x`. Keep the `cells` pointer array so bridge context
    swaps and `bulk_active_row` keep working.
  - `BulkRow` layout: union `json`/`line`; union `line_len`/`vlen` with this
    exact lifetime rule:
    * While the row carries input text (owned or aliased JSON or CSV line),
      the union holds the input length (`line_len`). `bulk_build` reads it
      before any write to the union.
    * Prebuild uses a local `size_t built = 0` and calls
      `bulk_build(NULL, &cell, &built)` without touching `r->vlen` first;
      after `bulk_build` returns, release/clear the JSON while `line_len` is
      still intact (on OOM failure keep JSON and `line_len` for retry), then
      on success store `r->vlen = built`. Dry-run/retry call sites use the
      same local `built`/release order; `bulk_prebuild_worker` and
      `bulk_prebuild_rows` no longer zero `r->vlen` before the call.
    Keep `key`, `klen`, `ordinal`, `owned`, and one `size_t sampled_old`
    plus a `sampled_old_set` flag bit (see below); pack `shard` as
    `uint16_t` (splits <= 4096), `error` as `int32_t`, one `uint8_t` flags
    byte (`generated`, `borrowed`, `sampled_old_set`, input-kind bits) and one
    `uint8_t why` so the layout can fit `sizeof(BulkRow) <= 80` with 9
    pointer/size_t members (reorder fields explicitly). Update
    `bulk_sort_rows` to drop/replace its current `shard < 0` test (shard is
    now unsigned and always 0..splits-1); `compute_record_shard` values are
    stored as `uint16_t` only after the existing range assumptions. Update
    `bulk_row_is_line`/`bulk_row_is_json` call sites explicitly. Add an explicit input
    discriminator in the flags/field: enum `BulkInputKind { BULK_INPUT_NONE,
    BULK_INPUT_JSON_OWNED, BULK_INPUT_JSON_ALIAS, BULK_INPUT_LINE }` (2 bits).
    Replace every `r->json`/`r->line` branch with helpers
    `bulk_row_is_json(r)` / `bulk_row_is_line(r)` and `bulk_row_uses_patch(r)`
    (`r->x && r->x->patch`): `bulk_build` chooses the JSON constructors for
    owned/aliased JSON **and** for `BULK_INPUT_NONE` rows whose shared
    `x->patch` is non-NULL (matched/criteria-update rows use the shared patch
    with no per-row input), and positional constructors only for
    `BULK_INPUT_LINE`; `bulk_prebuild_release_json` frees/releases only
    `BULK_INPUT_JSON_OWNED` and clears `json`/kind otherwise; `bulk_free`/
    cleanup free the union pointer only for `BULK_INPUT_JSON_OWNED`;
    `bulk_add` sets the union and kind once (never writes both members);
    estimate helpers compute incoming/copy scanning only for JSON kinds (or
    the shared patch path), so a CSV `line` is never treated as JSON or
    `$copy` text.
    Drop `est_old` (replaced by `sampled_old`/`sampled_old_set`),
    `est_incoming`, `est_copy`, `est_old_can`, `est_inwindow`; add helpers
    `bulk_row_old_can(const BulkRow *r, const BulkShared *x)` and
    `bulk_row_incoming(const BulkRow *r, const BulkShared *x)` (plus copy
    count) used by `bulk_need_feed`, `bulk_sample_old`, and
    `request_old_possible`; use `matched`/`mvlens` from `x` for ordinal
    lookup. Sampling has three states: before sampling
    `bulk_need_feed` uses `old_can ? max_value : 0` when `sampled_old_set ==
    0`; `bulk_sample_old` sets `sampled_old = ovl; sampled_old_set = 1` on
    the exact path (including 0 for missing/empty OLD); on the
    bounded/stopped path `bulk_sample_old` itself writes `sampled_old =
    uniform; sampled_old_set = 1` into every old-capable row (moving the
    current caller fill there); matched mode ignores both and uses
    `mvlens[ordinal]`. Estimate formula and sampling results must be
    byte-identical to today for the same request (pin with budget tests). Drop `charged` from
    `BulkRow`: `bulk_build` holds its reservation in a local, releases the
    unneeded tail on success and releases the whole reservation on failure;
    `bulk_value` sets `rec->vlen`; dry run releases the owned value using
    `rec->vlen`; prebuild retry releases the previous owned value using
    `r->vlen`.
  - Replace `cas` and `errtext` on `BulkRow` with `BulkRowExtra *extra`
    allocated lazily when a row has a per-row `if` tree, error text or
    decode-only metadata (Task 3 extends this struct with `hit`, `ctext`,
    `cas_charge`). Keep the existing budget charges for CAS text/tree and
    errtext and charge the extra struct itself through
    `bulk_take`/`bulk_release`; `bulk_clear_errtext` frees only the errtext
    field and frees the extra struct only when all fields are empty
    (`errtext == NULL`, `cas == NULL`, `hit == NULL`, `ctext == NULL`,
    `cas_charge == 0`, no decode metadata), so a live `cas`/`hit` never
    dangles; rejection/free/dry/prebuild-retry paths release exactly once.
    `BulkRow.x` is only guaranteed set after the rows are attached to
    `BulkShared` (existing assignment before prebuild/estimate); all cleanup
    called from `bulk_free`/early errors (which can run before that, e.g.
    missing `if_by_key`, duplicate/key checks, metadata budget failure) must
    use `b->memory`/an explicit `BulkMemory *` argument, never `r->x->memory`,
    or set `x` at row creation.
- `src/db/query_bulk.c`:
  - Remove `V2BulkInsCtx` per-record array and `TypedBulkIndexBridge.contexts`;
    put `int (*original_compute)(const SlotcaskOldRecord *, SlotcaskBulkRec *)`
    on `BulkInsShardWork` (one per shard bridge). Slim `BulkInsRecord` to
    exactly `{ uint8_t hash[16]; void *original_user; BulkInsShardWork *sw; }`
    (32 bytes; drop unused `id`, `payload`, `klen`, `start_slot`, `shard_id`,
    `if_not_exists` from the bridge record; keep `BulkInsShardWork`/bridge API
    behavior). `typed_bulk_index_bridge_create` sets each
    `input->recs[i].user_ctx = &b->records[i]` and stores
    `original_user = input->recs[i].user_ctx` before overwriting;
    `typed_bulk_index_compute` reads/writes through the slim record and
    restores `rec->user_ctx`; `typed_bulk_index_bridge_free` restores every
    `user_ctx` from `records[i].original_user` before freeing. The bridge
    hook ctx remains `&b->sw`; prepare/apply already receive it as `ctx`.
    `v2_bulk_ins_prepare_window` gets hash via the slim record; remove dead
    `old_arena`/`old_arena_slot` paths if Task 0 confirms no writer allocates
    them.
  - Update `typed_bulk_index_bridge_bytes` to
    `sizeof(TypedBulkIndexBridge) + count * sizeof(BulkInsRecord)`,
    `bulk_matched_fixed_charges` and metadata charges (`sizeof(BulkRow)`,
    `sizeof(SlotcaskBulkRec)`, `sizeof(BulkCell)`, bridge bytes) to the new
    structs/layout and charge `BulkRowExtra` when allocated.
- Update measured constants in `test_bulk_budget_accounting.c` and
  `test_bulk_reserve.c` (including the TEST_BUILD fixed-charge equality
  check); do not weaken any hwm <= estimate assertion.

**A/B.** `bench-bulk-insert` (flat/ind), `bench-bulk-update`
(`bupdate_ind`), and optionally `bench-kv-parallel` (upsert/parallel check).
Use `SHARD_BENCH_COUNT`/`SHARD_BENCH_CHUNK` names. Memory diagnostic: new
size helpers and hwm deltas.

**Verification.** Build; `test-bulk-struct-slim`; `test-bulk-reserve`,
`test-bulk-budget-accounting`, `test-bulk-upsert`, `test-typed-bulk-insert`,
`test-typed-bulk-update`, `test-typed-bulk-prebuild-equivalence, test-typed-bulk-prebuild-ineligible`,
`test-bulk-update-if-by-key`, `test-bulk-cas-packed`,
`test-bulk-insert-error-groups`, `test-bulk-update-chunking`,
`test-bulk-update-faults`, and full suite.

### Task 3 — Item 7: pre-size rows, decode JSON directly, drop `BulkDec`

**Test first.** Add `t_json_direct_decode_memory` (registered as
`test-bulk-json-direct-decode`):

- JSON insert with N large rows (array and dict forms) asserts charged
  high-water drops below the new measured bound (the old `BulkDec` charge +
  rows-doubling slack is gone); the raw `spans` realloc is uncharged, so its
  shrinkage is verified by the code/optional TEST_BUILD span-cap counter, not
  by `g_shard_test_bulk_mem_hwm`. Temporarily restoring `BulkDec`/rows
  doubling (keeping the test hook) makes the hwm assertion fail.
- equivalence cases for malformed JSON, duplicate keys, invalid
  keys/missing keys/key-too-long, non-object array entries, dict-form value
  not object, `if` compile errors, update records, rejected-row counts,
  error groups, ordinal order, `if_by_key` hit marking, duplicate `"key"`
  member replacement, prebuild OOM retry, timeout/decode failure cleanup, and
  dry run; compare responses/row ordering against unchanged expected values.

**Implementation.**

- `src/db/typed_bulk_insert.c`:
  - `bulk_json` keeps the serial span scan but shrinks `spans` down to the
    exact record count after scanning (a failed shrink keeps the existing
    allocation; no correctness change). Remove `BulkDec`, its `bulk_take`,
    `calloc`, `bulk_dec_free`, and the decode-time value copy path.
  - Pre-size `b->rows` to `n` with a zero-initialised allocation
    (`calloc(n, sizeof(BulkRow))`; charge `n * sizeof(BulkRow)` before
    allocating; reject on budget failure before any decode; preserve
    overflow checks and set `b->cap = n`). Because `b->count` is still 0,
    `bulk_free` alone would only see finalised rows, so every early error
    path (`ETIMEDOUT`, allocation/decode/`ENOMEM`, missing `if_by_key`
    validation, later merge failure) must call a cleanup helper that walks
    `rows[0..n)` and frees/releases every allocated key, extra/CAS/errtext,
    owned JSON (aliases are not freed), and clears the pointers
    idempotently, before falling back to `bulk_free`.
  - Workers decode their range directly into `b->rows[i]`: fill key
    (malloc/charge, honouring duplicate-`"key"` replacement and releasing the
    replaced key's charge exactly as today), aliased value pointer/length,
    `ordinal = i`, `invalid` flag, and into `BulkRowExtra` when needed: CAS
    tree + `cas_charge`, static `ctext`, and `BulkIfEnt *hit` (marking
    `b->ifm[hit].used` in the serial pass, not in workers). Workers touch
    only their own row and the atomic budget. Decode failures
    (`ETIMEDOUT`/`ENOMEM`) are recorded in the row's `error` plus a
    `decode_err` flag bit in the row flags byte (the flags byte has spare
    bits; no `BulkRowExtra` is required, so a failure before extra allocation
    still records it), and the serial finalize pass treats any non-zero decode
    error as a whole-request failure (exactly like today's `d->err` merge
    loop: abort, run the row cleanup helper, return error), never as a
    per-row rejection/error group. Track an explicit per-row `cas_taken` flag
    (in flags or extra): set it only when the serial pass successfully
    `bulk_take`s `cas_charge`; the cleanup helper releases `cas_charge` only
    when `cas_taken` is set and clears both, never double-releasing rejected
    rows that already released it or releasing never-taken charges. Do not
    zero the amount while it is still releaseable.
  - Replace the merge loop's `bulk_add` calls with a serial finalize/compact
    pass over decoded rows that performs the exact validation, auto-key key
    checks, `bulk_track_key`/duplicate checks, error-group/rejected-row
    accounting, CAS charge timing (`b->cas_charge = extra->cas_charge;
    bulk_take(...)`), `if_by_key` hit marking, ordinal assignment and
    in-place compaction that `bulk_add` did, freeing/releasing rejected rows
    exactly as `bulk_add` does and clearing their slots so cleanup/free is
    idempotent. Delimited rows continue through the existing `bulk_add` path
    unchanged. If a shared helper is extracted, both paths must produce
    identical counters, ordering and grouping.
  - Keep `spans` alive only through decode; free before commit/prebuild as
    today. No new persistent allocation after decode.
- Tests: update `test_bulk_budget_accounting` expected hwm constants and any
  released-json assertion; keep all existing parse/error behavior tests
  green.

**A/B.** `bench-bulk-insert` with default `SHARD_BENCH_COUNT=100000
SHARD_BENCH_CHUNK=5000` and a large-chunk run (`SHARD_BENCH_COUNT=100000
SHARD_BENCH_CHUNK=50000`) to exercise per-request parse peak; flat and
indexed. Memory: new hwm bound/trace.

**Verification.** Build; `test-bulk-json-direct-decode`; `test-typed-bulk-insert`,
`test-bulk-insert-error-groups`, `test-bulk-insert-response-shape`,
`test-bulk-insert-dry-run`, `test-bulk-update-json-packed`,
`test-bulk-update-if-by-key`, `test-json-escape`,
`test-null-bulk-mixed-insert`, `test-null-bulk-update-semantics`,
`test-null-bulk-null-to-value`, `test-bulk-update-chunking`,
`test-bulk-update-faults`, `test-bulk-budget-accounting`, and full suite.

### Task 4 — Item 3: remove inline `records` copy in server dispatch

**Test first.** Add `t_inline_records_no_copy` (registered as
`test-bulk-inline-records-nocopy`):

- In `src/db/util.c` under `TEST_BUILD`, instrument `json_obj_strdup_raw`
  itself to add `vl + 1` to `g_shard_test_bulk_records_copy_bytes` whenever
  `strcmp(key, "records") == 0`; define the atomic in `src/db/util.c` under
  `#ifdef TEST_BUILD` (include `shard_test_ctl.h` there), declare it in
  `src/db/shard_test_ctl.h`, and reset it in `shard_test_ctl_reset()`; the
  instrumentation stays committed, so any future reintroduction of a
  `json_obj_strdup_raw(&req, "records")` fails the test. Dispatch a
  bulk-insert and bulk-update request through `dispatch_json_query` /
  `shard_db_query` with a large inline `records` body and assert the counter
  is 0 and the operation succeeds. Re-applying the old
  `json_obj_strdup_raw(&req, "records")` call temporarily in `server.c` makes
  the counter nonzero (paste red).
- add a span test where the `records` array is followed immediately by the
  enclosing request's next member (no NUL at the records end); insert/update
  succeeds and parses exactly the same rows. Exercise embedded and daemon
  dispatch paths if existing tests cover both.

**Implementation.**

- `src/db/typed_row.c/.h` + `src/db/typed_bulk_insert.c`:
  - `bulk_json` takes an explicit `len`; validates with
    `typed_json_validate_span`, requires the top-level array/object to close
    within `len`, and scans only within `[text, text+len)`. Add an
    end-bounded `json_skip_value_span(const char *p, const char *end)` helper
    in `src/db/util.c` (the existing `json_skip_value` uses its NUL walker;
    keep it as a wrapper or unchanged) and use the bounded form for the
    top-level span scan and decode spans so scanning never depends on a NUL
    beyond the records slice. Keep the existing embedded-NUL rejection and the
    `len` overflow/pointer-overflow guards from Task 1. `typed_bulk_command`'s
    JSON path passes the caller's `len`; existing string/file wrappers pass
    `strlen`/file length as before.
  - Add exactly these additive command declarations in `src/db/types.h`:
    - `int cmd_bulk_insert_span_ex(const char *db_root, const char *object,
      const char *records, size_t len, int if_not_exists, int dry);`
    - `int cmd_bulk_update_json_span_ex(const char *db_root, const char
      *object, const char *records, size_t len, const char *if_json, const
      char *if_by_key, int dry);`
    Implement them in `src/db/query_bulk.c`; existing
    `cmd_bulk_insert_string_ex` and `cmd_bulk_update_json_string_ex` delegate
    with `strlen`. Split `bulk_upd_json_run` into a length-aware helper
    (inline span path uses `records`/`len`; file path keeps reading into a
    NUL-terminated buffer and calling the helper with `len`), keeping the
    current missing-schema/empty-file/error behavior.
- `src/db/server.c` (`dispatch_json_query` bulk-insert and bulk-update inline
  branches):
  - Use `json_obj_get(&req, "records", &records, &records_len)` and pass the
    span directly to the new `_span_ex` entry points; remove the
    `json_obj_strdup_raw` allocation and its `free`. Do not mutate the request
    buffer. File-path branches unchanged. `if`/`if_by_key`/`value` metadata
    copies remain out of scope (small compared with `records`).
- Physical memory proof: in addition to the counter test, run a one-off
  `/tmp/opencode` harness (or daemon with `/usr/bin/time -v`/VmHWM) comparing
  the pre-task binary against the post-task binary on one large inline JSON
  request; record the RSS drop (expected at least the `records` byte length)
  in `PLAN_NOTES.md`.

**A/B.** `bench-bulk-insert` (default `SHARD_BENCH_COUNT=100000
SHARD_BENCH_CHUNK=5000`, plus `SHARD_BENCH_CHUNK=50000`) and
`bench-bulk-update` (`bupdate_ind`); flat/ind phases. Memory: copy counter 0 +
one-off RSS drop.

**Verification.** Build; `test-bulk-inline-records-nocopy`;
`test-bulk-insert-response-shape`, `test-bulk-insert-dry-run`,
`test-bulk-update-slice3`, `test-bulk-update-json-packed`,
`test-bulk-update-chunking`, `test-bulk-update-faults`,
`test-bulk-budget-accounting`, `test-query-error-contracts`, and full suite.

### Task 5 — Item 2: slotcask state and reservation-map diet

**Test first.** Add `t_slotcask_state_diet` (registered as
`test-bulk-slotcask-diet`) with TEST_BUILD size helpers declared in
`src/db/shard_test_ctl.h` and implemented in `src/db/slotcask.c`:
`size_t shard_test_slotcask_bulk_state_size(void);` and
`size_t shard_test_req_slot_res_size(void);`.

- assert `sizeof(ReqSlotRes) <= 16`, `sizeof(SlotcaskBulkState) <= 80`,
  `sizeof(BulkPlanEntry) == sizeof(KfMarkerSlot)` (32), and
  `sizeof(KfPlanRef) <= 16`; assert `slotcask_bulk_commit_bytes(db, n)` and
  engine high-water drop below measured bounds for a seeded upsert;
  temporarily restoring the old layouts fails the bound/hwm assertions
  (paste red).
- add a same-request multi-window duplicate-key test (duplicate key in a
  later window is still detected as before) and a chain-seed test with
  distinct keys in earlier/later chained request members (reservations seeded
  from the earlier member remain visible and do not false-positive; F9
  `req_res_verify` counters stay consistent and mismatches remain 0). Chain
  admission requires disjoint key hashes, so do not try to chain duplicate
  keys.
- keep/extend `test-bulk-res-map-alloc-fail`, `test-bulk-res-count-chain`, `test-bulk-res-count-chain-shard300`, `test-bulk-res-count-single-windows`,
  `test-slotcask-v2-crash`, `test-slotcask-v2-parity`,
  `test-slotcask-v2-concurrent`, `test-bulk-chain-bitmap-path`,
  `test-bulk-chain-pregrow` coverage.

**Implementation.**

- `src/db/slotcask.c` concrete types/signatures:
  - `typedef struct { size_t slot; const SlotcaskBulkRec *rec; } ReqSlotRes;`
    (16 bytes; empty = `rec == NULL`).
    `static int req_res_insert(ReqSlotRes *map, size_t cap, size_t slot,
    const SlotcaskBulkRec *rec);` (returns 1 when inserted, 0 on duplicate).
    Update `req_res_probe`, `req_res_count` (`rec != NULL`), `req_res_copy`,
    `req_res_verify`. In `kf_plan_window_insert_slot` duplicate detection
    compares `res_map[ri].rec->klen` and `memcmp(res_map[ri].rec->key, key,
    klen)` only (no hash field, no optional design choice).
    `req_shard_seed_chain_reservations` copies the 16-byte entries; Task 0
    confirms chain members' `recs` arrays outlive the whole chain. Keep
    capacity `req_res_pow2(n*2)` and all fail-closed paths.
  - Define `typedef struct { size_t target_slot; uint32_t rec_idx; uint8_t
    reused_tomb; } KfPlanRef;` (16 bytes) as the planning-only/reserved
    entry: `rec_idx` is the absolute index into `shard->recs`/`shard->st`
    for this window/request (both arrays are parallel and alive through the
    window; abandoned entries use the same absolute `i` before any
    compaction). `SlotcaskBulkState` keeps `s->hash` plus a compact
    `typedef struct { size_t target_slot; uint8_t reused_tomb; } KfPlanResult;`
    (16 bytes) and drops unused `plan_slot`, `plan_reused_tomb`, and the
    duplicated `KfInsertPlan` hash/key/klen fields. Reorder `SlotcaskBulkState`
    fields explicitly (place `KfPlanResult` before the small scalar fields)
    so `sizeof(SlotcaskBulkState) <= 80` is actually achieved; an in-place
    replacement without reordering is 88 bytes. `BulkPlanEntry` becomes
    exactly `{ KfMarkerSlot slot; }` (32 bytes); where K-phase/delete replay
    needs the hash, read `shard->st[plan->active[i]].hash` (active entries are
    live); abandoned entries read `shard->st[ref.rec_idx].hash`.
  - Update the planning/apply call sites to the concrete types:
    `kf_plan_window_insert_slot(..., const KfPlanRef *reserved, size_t
    nreserved, const SlotcaskBulkRec *recs, const SlotcaskBulkState *st,
    size_t rec_idx, const ReqSlotRes *res_map, size_t res_cap, size_t
    res_count, KfPlanResult *out_plan)`; `reserved_plans` is `KfPlanRef[span]`
    with `reserved[r].rec_idx` read for duplicate compare;
    `plan->abandoned` is `KfPlanRef[span]`; both assignment sites set
    `rec_idx = i` explicitly (`reserved_plans[nreserved++] = (KfPlanRef){
    .target_slot = ..., .rec_idx = i, .reused_tomb = ... }` in the plan loop,
    and `plan->abandoned[plan->nabandoned++] = (KfPlanRef){ ..., .rec_idx = i
    }` for rejected records); `kf_commit_planned_slot_ex` takes
    `(SlotcaskKfHandle *kh, size_t target_slot, int reused_tomb, const
    uint8_t hash[16], uint8_t stream_id, uint16_t file_id, uint32_t offset,
    ...)`; `kf_tombstone_reservation_locked` takes `(kh, size_t slot, const
    uint8_t hash[16], int *booked)`; `bulk_tombstone_abandoned_locked` uses
    `shard->st[ref.rec_idx].hash` (and its durable/publish callers get the
    shard pointer or pass the abandoned array plus `st`). `KfInsertPlan` may
    remain only as a stack/local planning value if still needed, never in
    `SlotcaskBulkState`, `BulkPlanEntry`, `reserved_plans`, or `abandoned`;
    delete it if unused after conversion.
  - Do not change on-disk marker `KfMarkerSlot` layout (32 bytes stays
    fixed) or replay semantics.
  - Update `slotcask_bulk_commit_bytes`, `bulk_window_plan_destroy`'s
    `BULK_ENG_SUB(span * (sizeof(BulkPlanEntry)+sizeof(size_t)+sizeof(KfPlanRef)))`,
    and every matching `BULK_ENG_ADD` in `slotcask.c` (including
    `reserved_plans`/`abandoned`/entries/active/res_map); convert both former
    `KfInsertPlan` estimate terms in `slotcask_bulk_commit_bytes`
    (`nrecs * sizeof(KfInsertPlan)` and `span * sizeof(KfInsertPlan) * 2`) to
    the new `KfPlanRef`/`KfPlanResult` sizes. Keep estimate honest, no
    undercount (`hwm <= estimate` tests).
- Update measured constants in `test_bulk_budget_accounting.c` /
  `test_bulk_reserve.c` and any diag counts touched by struct sizes.

**A/B.** `bench-bulk-insert` (flat/ind), `bench-bulk-update`
(`bupdate_ind`), and a parallel/upsert run if available (`bench-kv-parallel`
with small count). Use `SHARD_BENCH_COUNT`/`SHARD_BENCH_CHUNK`/`SHARD_BENCH_TOTAL`
names. Memory: size/estimate/hwm deltas.

**Verification.** Build; `test-bulk-slotcask-diet`; `test-bulk-res-map-alloc-fail`,
`test-bulk-res-count-chain`, `test-bulk-res-count-chain-shard300`, `test-bulk-res-count-single-windows`, `test-bulk-upsert`, `test-bulk-chain-bitmap-path`,
`test-bulk-chain-pregrow`, `test-slotcask-v2-crash`,
`test-slotcask-v2-parity`, `test-slotcask-v2-concurrent`,
`test-slotcask-api`, `test-bulk-budget-accounting`, `test-bulk-reserve`, and
full suite.

### Task 6 — Item 5: defer btree key materialization to apply

**Test first.** Add `t_btree_staging_deferred` (registered as
`test-bulk-btree-apply-staging`):

- create an object with btree indexes and set `pdb->bulk_commit_window` to a
  small value (pattern from `test_bulk_merge_budget.c`) so a request spans
  multiple windows per shard; insert/update/upsert records and assert the
  index high-water (`g_shard_test_bulk_hwm_index` / estimate) drops below the
  new measured bound (no per-window `idx_pairs`/`BtDeleteOp` staging);
  restoring prepare-time staging fails the bound (paste red).
- add cases covering: inserts (new keys), updates changing an indexed field
  (old delete + new insert), unchanged indexed field (no delete/insert
  diff), composite and multi-btree-index records, old key equals another
  record's new key (old deletes happen before new merges per field), trigram
  + bitmap alongside btree, and `ENG-2` apply retry/replay (apply safe to
  call again; no consumed state).
- add a corrupt-OLD/transient-failure pre-marker test that actually reaches
  the new measure-only extraction (a legacy/raw OLD seed fails earlier in
  `typed_prepared_old`, so it is not enough): add prepare-specific TEST_BUILD
  one-shot fault hooks around the two validation call sites in
  `v2_bulk_ins_prepare_window` (not inside the shared key builder, where a
  new-key hook would be consumed earlier by `typed_index_validate_new` in
  `bulk_build`), armed separately for old-key and new-key cases. Assert only
  what a failed prepare actually guarantees: no marker, no index mutation,
  unchanged live count and OLD physical bytes, and an error response. Do not
  assert unchanged raw `total`/`deleted` or segment reserve positions:
  P-wave/fallback payload staging and kf-slot planning happen before
  `prepare_window`, and an unpublished window's reserved slot is tombstoned
  (booking `total++`/`deleted++`) when the window resolves. Keep a legacy/raw
  OLD rejection case too as an end-to-end guard.
- existing touch/flush tests (`test-bulk-idx-types-batching`,
  `test-bulk-idx-sync-batching`, `test-bulk-activation-synced`,
  `test-durability-bulk-window-boundary`, `test-durability-bulk-window-boundary-mixed-indexes`, `test-win-window16-two-windows`, `test-bulk-update-faults`) and the
  admission/abort/bitmap/trigram suites stay green.

**Implementation.**

- `src/db/query_bulk.c`:
  - `BulkInsWindowState`: remove `idx_pairs`, `idx_pair_counts`,
    `idx_pair_caps`, `bt_del_ops` and the `BtDeleteOp` type if no other
    caller uses it; keep trigram/bitmap staging, `tg_ops`, `bw_*` and window
    lifetime hooks. Update `v2_bulk_ins_window_release_state` and
    `v2_bulk_ins_abort_window`/`commit_done`/`release_window` paths
    accordingly (no staged btree keys to free).
  - `v2_bulk_ins_prepare_window`: process only non-btree fields
    (`IT_TRIGRAM`/`IT_BITMAP`) as today; skip btree old/new key extraction
    and storage; preserve bitmap cap rejection rollback for trigram/bitmap.
    For updates with btree fields (`rec->was_update && rec->old_value`), run
    a pre-marker measure-only old-key validation
    (`typed_index_old_record_key_into(..., NULL, 0, ...)` / the
    payload-equivalent path), and for every active btree record run the same
    pre-marker measure-only new-key validation
    (`typed_index_record_key_into(..., NULL, 0, ...)` on `rec->value`). Both
    preserve today's pre-marker failure on corrupt OLD/schema errors and
    transient ENOMEM from numeric `dec_unpack` allocation; keep no staged
    old/new key buffers. The apply-time extraction can still transiently
    ENOMEM on a second numeric decode/`bw_alloc` under memory pressure; that
    is an apply failure routed through the retained-marker/replay path like
    apply's other allocations (documented residual, not a silent change). No
    btree staged side effects on record rejection remain.
  - `v2_bulk_ins_apply_window`: preserve the current apply order explicitly:
    1. `tg_ops` (trigram) loop first;
    2. then, for each btree field `fi` in ascending index order:
       allocate per-call temporary new-entry array (`BtEntry`) and key
       buffers through the window's `index_memory` accounting; each appended
       `BtEntry.value` owns the single `bw_alloc` key buffer (move the pointer
       into the temporary array, no second key copy); pass 1 over
       `active[0..nactive)` derives old key from
       `rec->old_value`/`old_vlen`/`old_hdr2` only when `rec->was_update &&
       rec->old_value` (using the same btree old-key API as today) and new
       key from `rec->value`/`rec->vlen`/`rec->hdr2`; skip if both exist and
       are byte-identical; otherwise delete the old key via
       `delete_index_entry` and record its touch (`idx_touch_record` for the
       btree idx shard), freeing the temporary old key; append the owned new
       key buffer + hash (via the slim bridge record hash helper) to the
       temporary new-entry array when new exists. After all old deletes for
       that field, call `idx_build_field_worker` with the temporary entries
       (memory wired as today), then record touches for inserted entries;
       free/release temporary keys/array on every exit before returning
       (apply may be re-entered on replay);
    3. then bitmap touches + `bitmap_prepare_window_apply`.
    Per-field deletes still precede that field's inserts; index files for
    different fields are independent so per-field ordering preserves the
    required delete-before-insert invariant. Keep the existing "run all ops
    even after one fails, report rc=-1" behavior where possible; an apply
    failure is a genuine I/O/OOM failure routed through the
    marker-retained/replay path.
  - `typed_bulk_index_commit_bytes`: drop btree per-window `idx_pairs`
    `BtEntry` arrays, btree `void*` staging lists and `BtDeleteOp` charges,
    and drop the no-longer-needed `nwin * 3 * nidx * sizeof(size_t)`
    counts/caps term if those arrays are removed with `idx_pairs`; keep
    bitmap/trigram terms and `merge_peak` unchanged. Concrete new btree
    temporary charge (per shard, `span = min(n, window_cap)`):
    - `K_new(fi) = bulk_est_field_bytes(ts, fields[fi], span,
      bulk_est_mul(span, (size_t)(sc->max_value > 0 ? sc->max_value : 0)),
      0) + bulk_est_mul(span, sizeof(BwAllocationHeader))`;
    - `K_old = total_old ? (BT_MAX_VAL_LEN + 1 +
      sizeof(BwAllocationHeader)) : 0` (one transient old key);
    - `temp_pairs = bulk_est_add(bulk_est_mul(span, sizeof(BtEntry)),
      2 * sizeof(BwAllocationHeader))`;
    - `apply_btree = bulk_est_add(max_fi(K_new(fi)), K_old) + temp_pairs`
      (compute the maximum inline over btree fields; one field at a time; if
      no btree fields, 0);
    - `worker_scratch = idx_n * 3 * sizeof(size_t) + span * sizeof(BtEntry)`
      (`idx_build_field_worker`'s `counts`/`offsets`/`cursor` + `parted`;
      this is an upper bound using `span`; the worker charges `fa->new_count`
      entries, which is <= span).
    Match the actual `index_memory` takes/releases made in apply (same
    `bw_alloc` header overhead); `worker_scratch` is additive to
    `apply_btree` (they are live simultaneously during
    `idx_build_field_worker`). Keep the `BulkNeedAcc` total semantics;
    update tests' measured constants only.
- No changes to bitmap/trigram prepare semantics, marker format, recovery
  replay, or `btree_bulk_merge`.

**A/B.** `bench-bulk-insert` (flat/ind) and `bench-bulk-update`
(`bupdate_ind`), using `SHARD_BENCH_COUNT`/`SHARD_BENCH_CHUNK` (not
`COUNT`/`CHUNK`). Because `bench-bulk-insert` has `splits:16` and the default
`bulk_commit_window` is 16384 per shard, run the multi-window A/B from a
temporary CWD containing `db.env` with `BULK_COMMIT_WINDOW=512` (embedded
`shard_db_open` loads `db.env` from CWD) and `SHARD_BENCH_COUNT=16000
SHARD_BENCH_CHUNK=16000` (~1000 records/shard → two windows per shard), plus
the default single-window run for regression. Memory: index hwm/estimate drop
on the multi-window test. Gate: no phase slower than 5%; if apply
recomputation causes a regression, record the numbers and fix before
proceeding (do not trade write speed for this memory win).

**Verification.** Build; `test-bulk-btree-apply-staging`;
`test-bulk-idx-types-batching`, `test-bulk-idx-sync-batching`,
`test-bulk-activation-synced`, `test-durability-bulk-window-boundary`, `test-durability-bulk-window-boundary-mixed-indexes`, `test-win-window16-two-windows`,
`test-bulk-update-faults`, `test-bulk-update-chunking`, `test-bulk-upsert`,
`test-bulk-budget-accounting`, `test-bulk-reserve`, `test-bulk-merge-budget-boundary` (and the other `test-bulk-merge-*` cases),
`test-null-bulk-mixed-insert`, `test-null-bulk-update-semantics`,
`test-null-bulk-null-to-value`, `test-bulk-cas-packed`,
`test-abort-pre-marker-holes`, `test-unpublished-window-holes`,
`test-publishing-window-abandoned-sync`, `test-bitmap-index`,
`test-bitmap-window-duplicates`, `test-bitmap-window-lock-order`,
`test-typed-bulk-insert`, `test-typed-bulk-index-admission`, and full suite.

### Task 7 — docs, final full suite, sanitizer gate

- Update `docs/reference/changelog.md` with the memory-diet changes and any
  observable budget-boundary shifts; update `docs/query-protocol/bulk.md` /
  `docs/reference/limits.md` only if documented budget/refusal wording or
  measured per-record figures change. No new config or wire documentation.
- Run `SKIP_TESTS=1 ./build.sh` and `./build/bin/shard-db-test run-all --jobs 8`;
  clean `/tmp/shard-db-*`. Paste the full-suite total into `PLAN_NOTES.md`.
- Because these changes touch object lifetimes, shared request state and
  index staging, run the mandatory sanitizer gate once after all fixes (three
  consecutive fresh runs each, per `AGENTS.md`):
  - `BUILD_MODE=asan SKIP_TESTS=1 ./build.sh` then fresh
    `./build/bin/shard-db-test run-all --jobs 6` three times;
  - `BUILD_MODE=tsan SKIP_TESTS=1 ./build.sh` then fresh
    `TSAN_OPTIONS="second_deadlock_stack=1:print_stacktrace=1"
    ./build/bin/shard-db-test run-all --jobs 3` three times.
  Remove `/tmp/shard-db-*` after each. If a sanitizer finding appears,
  root-cause/fix before hand-back; record any deferred finding per AGENTS.
- Leave all changes uncommitted for the reviewing agent + human; do not
  commit, push or open a PR without explicit instruction. Record per-task
  A/B tables, memory diagnostics, red-proof outputs and final suite totals in
  `PLAN_NOTES.md` (ignored, not committed).
