# Audit slice (walkthrough #9) — cursor pagination fixes + IDX-1

Status: DRAFT, blind review round 2 applied; round 3 converged (0 blockers, 0 silent-damage majors); clarity fixes applied in place. Findings: `docs/plans/2026-12-17-audit-cursor.md`. Branch: `fix/audit-cursor-pagination`.

# Brief

## Problem and root cause
1. **CUR-1** `excludedKeys` is silently ignored on every cursor page: `CursorFindCtx` (src/db/query.c) has no `excluded` field, so `cursor_find_cb` and the small-prefilter shortcut never call `is_excluded` (all non-cursor paths do).
2. **CUR-2** `-0.0` and `+0.0` encode to different btree keys (the IEEE total-order transform in `encode_idx_key`-style code in `config.c` and `typed_index.c`) but every read/token renders both as `"0"`. A cursor resuming from a `-0.0` row therefore lands on `+0.0` (ASC loses rows, DESC loops forever), and indexed `eq 0` / `gte 0` miss the `-0.0` rows that a scan matches.
3. **CUR-3** `total:true` returns `null` for criteria that are not cheaply countable (e.g. `not_exists`); docs promise the complete count.
4. **CUR-4** `offset` with `cursor` is silently ignored.
5. **CUR-5** cursor tokens are stateless and lenient; verbatim tokens always work. Documentation only.
6. **IDX-1** `SpillRunReader.value` (src/db/index.c) is 256 bytes while indexed values may be up to `BT_MAX_VAL_LEN` = 544, so `reindex` and `add-index` fail on any object holding an indexed value over 255 bytes. Reindex is the documented repair path.

## Logical flow
1. Tests first (red): excludedKeys on cursor pages, signed-zero walks and counts, total fallback, offset rejection, long-varchar reindex/add-index.
2. IDX-1: size the spill reader value buffer from `BT_MAX_VAL_LEN`.
3. CUR-2: canonicalise `-0.0` to `+0.0` in every double/float index-key encoder (insert, delete and query sides share the same transform, so they stay consistent).
4. CUR-1: add `excluded` to `CursorFindCtx`, set at the two cursor construction sites, check it right after the record fetch (before offset/criteria/capture/emit).
5. CUR-3/CUR-4: total falls back to a counting pass; positive `offset` with `cursor` is rejected.
6. Docs/changelog/error-codes; CUR-5 documented.

## Decisions
| # | Decision | Alternatives | Tag |
|---|---|---|---|
| D1 | CUR-2: canonicalise `-0.0`→`+0.0` in index keys (fixes cursor AND indexed eq/range counts). No migration and no legacy-key handling: no existing index data is assumed to hold `-0.0` (decided by you). | (b) emit/parse `"-0"` in the token only: leaves indexed `eq 0` wrong. | decided by you |
| D2 | CUR-1 with `total:true`: subtract excluded keys via the existing `count_excluded_adjust(db_root, object, sch, tree, fs, excluded, base, &out, &err)` (query_find.c; same helper `count_emit_adjusted` uses). | Reject the combination. | **DEFAULT** |
| D3 | CUR-3: when the cheap count is unavailable, compute `total` with `count_full_record_checked(db_root, object, tree, fs, sch, dl, &total)` (query.c; the helper `fp_compute_total` already uses), in the shared `cursor_total_ready` block (once). Opt-in (`total:true`), so the cost is the caller's choice. | Keep `null` and document it. | **DEFAULT** |
| D4 | CUR-4: reject `offset` > 0 with `cursor` (`offset cannot be combined with cursor`); `offset:0`/absent unchanged. | Honor offset on the first page only; keep ignoring. | **DEFAULT** (loud beats silent; small breaking change for callers that sent a useless offset) |
| D5 | CUR-5: documentation only. | Bind tokens to order_by/criteria hash. | **DEFAULT** |
| D6 | IDX-1 rides in this branch (one PR) as the user chose; it touches `index.c` only, independent of the cursor change. | Separate branch. | decided by you |

## Blast radius
- IDX-1: `SpillRunReader` (src/db/index.c) users only: `spill_run_advance`, `mh_advance_top`, the verification loop in the spill reader; struct grows by 288 bytes per reader. No format change.
- D1: key encoders `encode_idx_key`-equivalents in `src/db/config.c` (FT_DOUBLE/FT_FLOAT, two sites each) and `src/db/typed_index.c` (FT_DOUBLE/FT_FLOAT). On-disk index content changes only for `-0.0` values (no migration: no existing `-0.0` index data is assumed; no `BTRI` magic bump). Index-driven aggregate group-by decodes keys (`agg_exact.c` `key_d`, `query_aggregate.c`) so it now shows one `0` group instead of separate `-0`/`0`, matching the scan path.
- D4 also affects NQL (`src/db/nql.c` accepts `--offset` with `--cursor`: now the new error). Scope strictly to `find` + cursor; `mode:"fetch"` offset+cursor (integer-count cursor) is unchanged (`test_r1_routes`, `test_packed_csv_commands`). `mode:"fetch"` `total` stays `null` (`test_find_with_total`).
- D2/D4: wire behavior of `find` with `cursor`: two new explicit errors; no change otherwise. Python/npm/CLI clients: grep shows no caller sending offset with cursor (executor re-greps `docs/`, `npm/`, `src/cli`).

## Test strategy
- `test-cursor-excluded-keys`: walk with excludedKeys over ASC/DESC, composite, small-prefilter shortcut shape; union equals match set minus excluded, no excluded row, no dup.
- `test-cursor-signed-zero`: double and float order field containing ±0.0 in many rows; full ASC and DESC walks return every row exactly once and terminate; indexed `eq 0`/`gte 0`/`lte 0` counts equal scan counts.
- `test-cursor-total-and-offset`: `not_exists` criteria returns numeric `total`; `total` with `excludedKeys` equals matches minus existing matching excluded keys; `offset>0` with cursor errors (walk and C1-shortcut shapes); `offset:0` works.
- `test-reindex-long-varchar`: indexed varchar at 255/256/257/300/543 bytes (largest indexable content is 543: key = tier byte + payload ≤ `ORDERED_KEY_CAP` 544; also assert 544 is refused at insert): `reindex`, `add-index` (on pre-existing data), then `eq`, `starts`, and a cursor walk all return the full set.
- Each new test fails on the base branch (executor proves by revert/re-apply per CORE-PROCESS).

## Out of scope
Token binding (CUR-5), NaN canonicalisation, reworking `total` for non-cursor find, other bitmap/index paths. Alert #299 dismissal.

## Review log
Round 1 (opus, blind): 1 silent-damage major (legacy -0 entries after upgrade) — withdrawn by you: no migration, no legacy handling, 3 clarity majors (D2 false premise → count_excluded_adjust; CUR-3 helper/sites/deadline specified; impossible 544-byte test → 543) and 11 minors (five construction sites, shortcut ambiguity, offset claim corrected, aggregate group-by change documented, real encoder list, build.sh, PLAN_NOTES, shortcut-coverage, docs line) — all applied. Round 2 (delta): M1/M2/M5 (legacy -0 handling) moot after the no-migration decision; M3 (D3 total could be partial/null/after-emission) → total precomputed before emission, timeout/error = one error document; M4 stale excludedKeys+total lines fixed; minors applied (plan_filter_kind_for_test, find.md notes). Round 3 (delta, opus): CONVERGED, 0 blockers / 0 silent-damage majors. 2 clarity majors (Task 4 total order omitted fp_compute_total cheap path; error mapping unspecified) and 6 minors (single shared block, stale Task 2 conditional, NQL/fetch blast radius, total scope, auto_key test) fixed in place. Open: none.

# Plan (executor-facing)

Execution rules: branch `fix/audit-cursor-pagination` (already cut from merged main; untracked audit docs stay untracked). Do tasks in order. Build `SKIP_TESTS=1 ./build.sh`, test `./build/bin/shard-db-test run <name>` then full `./build/bin/shard-db-test run-all --jobs 8` at the end (remove `/tmp/shard-db-*` after). No sanitizer run (gates come after diff review). Leave work uncommitted. If an assumption below is wrong, write `PLAN_NOTES.md` and halt; if a decision is not covered, stop and ask.

## Task 1 — IDX-1: spill reader value buffer
- Test first: `src/test/cases/test_reindex_long_varchar.c`. Create an object with an indexed `varchar` field (`max` large enough, ≥544), insert one row for each length in {255,256,257,300,543} (distinct content, e.g. repeated letter + unique suffix) plus short rows. Assert `reindex` succeeds; assert `eq` on each long value returns exactly its key; assert `add-index` on a second varchar field (created un-indexed, same values) succeeds and `eq` works; assert a cursor walk on the indexed field returns all rows once. Confirm it fails on base with `spill_run_advance: corrupt spill entry` (reindex) — and record the add-index failure text.
- Fix: in `src/db/index.c`, `SpillRunReader.value` becomes `uint8_t value[BT_MAX_VAL_LEN];` (btree.h already included). All users use `sizeof(r->value)` (`spill_run_advance`, `mh_advance_top` `previous_value`, the verification loop `previous_value`), verify no other literal 256 relates to it.
- Diagnostic with halt: the earlier add-index failure was `index build failed ... No such file or directory`; after the buffer fix confirm add-index passes. If it still fails, write `PLAN_NOTES.md` with the exact error and halt (different root cause).
- Also check the spill *writer* side: `spill_writer_write_run` writes `entries[i].vlen` (uint16) of whatever `BtEntry` holds; confirm `BtEntry.value` capacity ≥ `BT_MAX_VAL_LEN` (grep `BtEntry` in btree.h/index.c). If any smaller fixed buffer exists on the build path, halt with PLAN_NOTES.

## Task 2 — CUR-2: canonicalise signed zero in index keys
- Test first: `src/test/cases/test_cursor_signed_zero.c`. Object with indexed `double` field `d` and `float` field `f` (btree), ~60 rows: a third value `-0.0`, a third `0.0`, a third other values (negative/positive). Insert `-0.0` as the JSON text `-0.0`. Asserts: ASC and DESC cursor walks (limit 7) return each key exactly once and terminate (cap iterations at 200 to avoid hangs); `count` with indexed `eq 0`, `gte 0`, `lte 0`, `lt 0`, `gt 0` equals a forced-scan count (same criteria on an un-indexed twin object or via `explain`-free comparison against a field copy without index). Fails on base (ASC loses rows; DESC hits the iteration cap).
- Fix: every double/float key encoder maps `-0.0` to `+0.0` before the total-order transform: `src/db/config.c` FT_DOUBLE and FT_FLOAT in the string-encoding function (`strtod`/`strtof` site; use `if (v == 0) v = 0;`-style assignment of `+0.0`, written so the compiler cannot fold it away, e.g. `if (v == 0.0) { bits = 0; }` after the memcpy) and the binary-source function near `config.c` "host-byte-order memcpy of the double"; `src/db/typed_index.c` FT_DOUBLE/FT_FLOAT. Executor greps for any other producer of double/float index keys (`FT_DOUBLE` + `^ (1ULL << 63)` / `0x80000000u`, including range-bound encoders in query planning and `agg_exact.c` key construction) and canonicalises each; list them in `PLAN_NOTES.md` notes even if none beyond the above.
- Real producers to change (verified by review): `config.c` `encode_field_text_for_index` and `typed_field_to_index_key` (FT_DOUBLE/FT_FLOAT), `typed_index.c` `fixed_payload` (covers record keys, bitmap payloads, text probes, cursor bytes; `small_row_build` goes through `typed_index_field_key_into`). `query.c` `guard_eq_key` already declines ±0: no change. Grep also the `UINT64_C(0x8000000000000000)`/`UINT32_C` forms. `strtod`/`strtof` keep the sign of `"-0.0"`.
- Index-driven aggregate group-by over such a field now shows one `0` group instead of separate `-0`/`0` (matches the scan path); `agg_exact.c` `key_d` and `query_aggregate.c` key-to-text decode keys. Add a test assertion and a changelog line.
- CUR-2 test comparison: use an un-indexed twin object (same rows, no index) for the scan count. Note: on base only `eq 0` and `gte 0` diverge (`lt/lte` re-check records); revert-proof expectations must say so.

## Task 3 — CUR-1: excludedKeys on cursor pages
- Test first: `src/test/cases/test_cursor_excluded_keys.c`. Objects: single-field index with criteria shapes (none, btree range, bitmap eq → exercises prefilter KeySet), plus a selective criteria shape that hits the small-prefilter shortcut (few matches), and a composite order_by. For each: walk with `excludedKeys` containing several keys including the exact boundary key of a page; assert the union of pages equals the match set minus excluded, no excluded key appears, no duplicates, correct order, termination; both directions. Fails on base (excluded keys appear).
- Fix in `src/db/query.c`: add `ExcludedKeys *excluded;` to `CursorFindCtx`; set `cc.excluded = &excluded` at the two CURSOR construction sites (C1 shortcut and btree walk). `CursorFindCtx` is built at five sites; the three non-cursor sites (find_via_fetch_sort and the two ordered-walk sites) leave `excluded` NULL, so the new check MUST use the guarded form `if (c->excluded && c->excluded->count > 0)` as at the existing check (~`is_excluded` block near the ordered callback). In `cursor_find_cb` insert the same check used by the non-cursor ordered callback (excluded-keys check block that formats the wire key via `format_query_wire_key` and calls `is_excluded`) immediately after the record fetch and before criteria/skip/`cursor_capture`/emit, so an excluded row neither counts toward `limit` nor becomes the resume point. The shortcut emits through `cursor_find_cb`, so the callback check covers it; make NO edits in the shortcut fetch loops. To confirm the shortcut shape is exercised use `plan_filter_kind_for_test` as `test_cursor_sparse_prefetch` does (not `g_order_walk_scanned`, which the shortcut also increments and which lives in the daemon process).
- Total with excludedKeys (D2): subtract via `count_excluded_adjust` at both total sites. Test: `total` equals match count minus existing matching excluded keys (excluded keys that don't exist or don't match criteria are not subtracted).

## Task 4 — CUR-3 / CUR-4: total fallback and offset rejection
- Test first: `src/test/cases/test_cursor_total_and_offset.c` (see Test strategy). Asserts `total` numeric and equal to the scan count for `not_exists`, `or` shape, and `neq` criteria; `offset:3` + cursor → `{"error":"offset cannot be combined with cursor"}` on page 1 and later pages, for a walk shape AND a C1-shortcut shape (the shortcut currently honors offset via `cc.skip_remaining`; the walk ignores it); `offset:0` OK.
- Fix: in `src/db/query.c` cursor entry (where `parse_cursor_object` is invoked; ~`cursor_json` handling) reject `offset > 0`. For `total`: locate where the cursor path computes `total` and emits `null` when the cheap count is unavailable; move ALL total computation into the single shared `cursor_total_ready` block (it sits after `cursor_prefilter_ks` is built and before the empty-KeySet early return, the C1/walk split, and any `find_envelope_open_once`/`OUT`; extend it ONCE, not per path). For every `want_total`: (1) build `pre_fp`; (2) call `fp_compute_total(&pre_fp, ..., &cdl, &null, cursor_prefilter_ks)` for ALL plans (not only bitmap plans: keeps today's cheap index/KeySet totals); (3) on `SIZE_MAX` return an error; (4) if `null`: `cursor_N_live` when `tree==NULL`, else `count_full_record_checked(db_root, object, tree, fs, sch, dl, &total)`; (5) check `cdl.timed_out` (the call returns 0 with a partial count on deadline); (6) if `excludedKeys` non-empty, `count_excluded_adjust(...)` (also applies to the empty-KeySet early return's literal `total:0`, which stays correct); (7) set `cursor_total_ready=1`. The two tail `want_total` blocks then only print `cursor_total`; delete their `tnull`/`"total":null` lines. Error mapping (single `{"error":...}`, nothing emitted yet): timeout → `find_timeout_finish(env,0)` (`query_timeout`); ENOBUFS → `QUERY_BUFFER_ERR`; bitmap-plan `SIZE_MAX` → keep the existing `prepared_find_report` (text `bitmap index unavailable`, relied on by find.md and `test_bitmap_open_failures`); `count_full_record_checked` failure or non-bitmap `SIZE_MAX` → `sort_request_error(err)`; `count_excluded_adjust` errors mirror `count_emit_adjusted` (`query_timeout` / `out of memory` / `invalid typed record`). Every early return frees `cursor_prefilter_ks`, joins (`free_joins`) and `free_excluded` (no `cc` exists yet). `count_excluded_adjust` starts its own deadline: acceptable, note in hand-back. Tests: numeric total for `not_exists`/or/neq; total with excludedKeys (also on an `auto_key` object to cover wire-key formatting); a tiny-`timeout_ms` request yields an error document, never a numeric total (this test does not prove the `timed_out` check — the post-walk `cdl.timed_out` already yields `query_timeout`; keep the check anyway). `test_keyset_intersect_envelope` and `test_find_with_total` (`mode:"fetch"` still `total:null`) must keep passing.

## Task 5 — docs
- `docs/query-protocol/find.md`: cursor sections: `offset` not allowed with `cursor`; `excludedKeys` honored on cursor pages (and subtracted from `total`); find+cursor `total` always numeric (fetch unchanged); tokens are opaque/stateless (CUR-5: hand back verbatim; not validated against the request).
- `docs/concepts/indexes.md` (or typed-records): indexed `double`/`float` treat `-0.0` as `0.0`.
- `docs/reference/error-codes.md`: two new errors; `docs/reference/changelog.md` entry (breaking-notes: offset+cursor rejection, reindex note); `docs/reference/limits.md` only if it mentions the spill/value limit; npm typings if `offset` + cursor appear (grep).
- Update `docs/plans/2026-12-17-audit-cursor.md` status to fixed-on-branch.

## Cross-cutting notes
- Add each new test file to the explicit shard-db-test source list in `build.sh`.
- `PLAN_NOTES.md`: a stale slice-9 `PLAN_NOTES.md` exists at the repo root; replace it. Write it ONLY to halt; put non-halt notes in the hand-back message.
- `docs/query-protocol/find.md`: note that `total:true` on every page repeats a count (can be a full scan) — request it once. Also says `total` is "negligible cost (O(1) metadata read)": update to say it can be a full count.

## Task 6 — full run
`SKIP_TESTS=1 ./build.sh`, `./build/bin/shard-db-test run-all --jobs 8`, then `rm -rf /tmp/shard-db-*`. Paste real output. Report `git status` and `git diff --stat`. Do not commit.
