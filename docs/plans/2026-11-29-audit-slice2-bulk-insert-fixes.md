# Slice 2 fixes: bulk-insert audit findings (plan)

Status: DRAFT (round 1 review folded in), waiting on four NEEDS YOU decisions.
Findings: `2026-11-29-audit-bulk-insert.md` (AUD-P3-11..17, AUD-P3-7 bulk side).

## Brief

**Problem and root cause.** Bulk insert was built separately from the single-write path and
diverges from it in five observable ways: (1) `dry_run` is never read, so a "dry run" writes
(`server.c` bulk-insert handlers pass no flag; `typed_bulk_command` has no dry mode); (2)
delimited rows are positional with no cell-count check, and `bulk_value` marks an empty
fixed-width cell `present` with value zero and a missing trailing cell as present-empty, which
satisfies `not_null` and beats defaults; a key-only line is skipped by `bulk_delimited` before it
is counted; (3) keys are JSON-unescaped by `bulk_key` but the single-key handlers use
`json_obj_strdup` (raw text), so the same key has two spellings depending on the mode;
`get-multi` already unescapes (`typed_read_command.c`), single `get` does not; a `\u0000` key
becomes a real NUL byte that no single-key mode can address; (4) `prepare_json` is called with the
lenient flags from `typed_insert_alloc` (the bulk entry point), so unknown fields are ignored;
(5) response accounting (`inserted` excludes overwrites; `keys` omits parse-dropped rows).

**Logical flow.**
1. Keys: a new `json_obj_key_unescaped` (wraps `json_obj_strdup_unescaped`, rejects NUL and
   control bytes < 0x20) replaces `json_obj_strdup(&req,"key")` at every single-key handler and
   the `keys` array parsers; `bulk_key` applies the same rejection. Output paths are checked so a
   key round-trips (find/keys/fetch/get-multi escape exactly once).
2. Bulk strictness: `bulk_value` calls the strict constructors added in slice 1
   (`typed_insert_alloc_ex` with `TYPED_PREP_STRICT`) so unknown/removed field names become row
   errors. Delimited rows: the cell count must equal the number of non-removed fields; short
   rows, long rows and key-only lines count as `errors`; an empty cell follows the single-insert
   rule (absent -> default/NULL -> `not_null` error), not "present zero".
3. Dry run: `typed_bulk_command` gets a `dry` mode. It runs the same parse, normalize and
   duplicate check, then for each row reads OLD read-only and calls `bulk_value` (the real
   constructor plus ordered-index validation) without staging or commit, and replies
   `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E,"error"...}`.
   `default=seq` uses the slice-1 placeholder; auto-key omitted keys use placeholders and no
   generator is advanced.
4. Responses: add `updated` (overwrites) to the live response; `keys` stays one entry per input
   record by emitting `null` for parse-dropped rows.
5. Docs: `bulk.md` (dry_run, delimiter default and rules, duplicate keys, key encoding),
   `overview.md`, `error-codes.md`, changelog (breaking entries).

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Reject unknown/removed fields in bulk with single-write rule and text; the rejected unit is the row (bad rows count in `errors`, good rows insert) | leave lenient; fail whole request | user 2026-11-29 "reject like single writes" | DEFAULT (row vs whole request: override if you meant whole) |
| Implement `dry_run` for bulk-insert and bulk-insert-delimited following single writes | reject flag | user decision | decided |
| Unescape keys in every mode; invalid escape / NUL is a request error `invalid key` (tri-state helper, never "absent") | raw everywhere; reject specials | user decision (read as: single writes adopt bulk's unescaping) | decided |
| Reject NUL and every byte < 0x20 in keys on every path (create and read); keys already stored with such bytes become unaddressable by single-key modes | allow on reads | user decision 2026-11-29 ("all paths") | decided |
| Existing stored keys containing a raw backslash/quote keep working only under their decoded spelling; no migration is planned (none in this release), documented in the changelog | migration | no on-disk change | DEFAULT |
| bulk-delete JSON key list adopts the same unescaping (replace its hand-rolled scanner); newline-separated file form stays raw | leave | review M1 | DEFAULT |
| Output: every single-write status line that echoes a key escapes it once (storage.c insert/update/delete statuses, `print_record_json`, cursor `last_key_str`) | narrow test to inputs | else invalid JSON after T1 (review M4) | DEFAULT, pulls part of AUD-P3-4 into this slice |
| Delimited: cell count must equal non-removed field count; violations are `errors` | tolerate | silent damage today | DEFAULT |
| Delimited empty cell for insert is "absent": default if declared, else NULL if nullable, else `""` if the field is a not_null varchar, else a row error (not_null non-varchar). Cell-count rule unchanged | varchar always `""`, others NULL | user suggestion; reverses D3 in `test_scalar_grammar_routes`; CSV cannot write NULL in a varchar or `""` in a nullable varchar | DEFAULT (confirm) |
| Bulk insert reports rejected rows grouped by cause: `"errors":[{"error":"unknown field 'x'","keys":["k1","k2"]}]` (keys escaped, wire form for auto-key, capped per group at a stated limit with `"more":N`) | per-row list | user decision: avoid repeating the same error | decided |
| Auto-key `keys` array: `null` for rows rejected before the engine, so index i maps to input record i | leave misaligned | review M9; breaking for clients that expect strings | decided (user 2026-11-29: null marks the position) |
| Delimiter: JSON-unescaped, exactly one byte, empty string = default `,`; docs corrected to `,` | code default `|`; multi-char | shipped default | DEFAULT |
| Dry response `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E}` (+ `errors:[...]` as above) | `{matched,...}` shape of bulk-update | self-describing; no existing bulk-insert dry shape | DEFAULT |
| `bulk_key` change also affects bulk-update (shared); bulk-update-delimited delimiter parsing stays raw (slice 3) | split | unavoidable sharing | DEFAULT |

**Blast radius.** Wire (breaking): single `insert/get/update/delete/exists/get-file...` key
spelling for keys containing `\` or `"`; bulk-insert now fails rows it used to accept (unknown
fields, ragged delimited rows, `\t`-style delimiters now work); `dry_run` on bulk-insert changes
from "writes" to "does not write"; responses gain `updated`/`null` key entries. Consumers: CLI
`src/cli/` (key entry, bulk import), JS/other clients through the docs, `docs/` and tests that
send keys with escapes. No on-disk format change.

**Test strategy.** One red-first test per finding (names in the plan below); full suite
(`--jobs 8`); ASan+UBSan x1 and TSan x1 at the end (parse/response paths only, no new locks).

**Out of scope.** Engine window/apply chunk and markers (slice 2 chunk 3, separate audit);
bulk-update-delimited (slice 3); `find` output escaping beyond confirming round-trip
(AUD-P3-4, slice 8); AUD-P3-8; workflow fixes.

**Review log.** Round 1 (Opus blind): 2 blockers, 10 majors, 9 minors, all folded in; four decisions now tagged NEEDS YOU. Round 2 pending.

## Plan

Execution rules: branch `fix/bulk-insert-audit-slice2`, tasks in order, uncommitted until review,
build `SKIP_TESTS=1 ./build.sh`, test `./build/bin/shard-db-test run <case>` then `run-all --jobs 8`.
If the code differs from a task's description write `PLAN_NOTES.md` and halt. Each task: failing
test first, prove red by reverting, then green. Existing tests that pin the old behaviour
(`test_scalar_grammar_routes.c` D3 rows incl. `cv2,,,,,,,,,`; `test_auto_create.c` `bk3|q|`;
`test_remove_field.c`; any test sending escaped keys) are updated in the same task with the
reason recorded; none is deleted or loosened without a note in PLAN_NOTES.

**T1 key encoding.** `util.c`: `json_obj_key_unescaped(const JsonObj*, key, char **out, size_t *len,
int create)` returns 1 present+ok, 0 absent, -1 invalid (bad escape, NUL, or any byte < 0x20).
Every handler maps -1 to `{"error":"invalid key"}` BEFORE the auto-key branch (insert on an
auto-key object must not treat -1 as "key omitted") and the guard block (`key_present`/`gkey`)
decodes with the same helper. Replace `json_obj_strdup(&req,"key")` at all six single-key sites in
`server.c` (grep; record the list in PLAN_NOTES). `read_keys_json` (typed_read_command.c) keeps
its decoder and gains the same byte validator (no JsonObj helper). `bulk_key`
(typed_bulk_insert.c): invalid key is a ROW error (counted), not a request failure; `bulk_delimited`
and inline `data` keys: reject NUL/control. bulk-delete (`query_bulk.c`
`bulk_delete_run`): replace the hand-rolled scanner for the JSON form with the shared decoder;
newline file form stays raw. Output: escape once in `storage.c` status lines (insert, update,
delete, would_*, not_found), `print_record_json` (query_find.c) and cursor `last_key_str`
(query.c); `typed_read_command.c` is already correct. CLI (`src/cli/main.c`): escape keys when
building JSON requests. Text protocol stays raw (decoded bytes), no check. Tests
`test-key-escape-roundtrip` (keys `q"1`, `a\b`, `\u00e9`: single and bulk insert, then get,
exists, update, delete, bulk-delete, keys, fetch, get-multi, find, cursor page; output escaped
once and parses as JSON), `test-key-invalid-escape` (`\u0000`, `\ud800`, truncated escape: single
and bulk; on an auto-key object the single insert errors instead of generating a key), and a
control-byte key stored before the change stays gettable/deletable (inserted via bulk).
**T2 strict bulk rows + per-row errors.** `bulk_value` -> `typed_insert_alloc_ex(...STRICT)`;
pass an error buffer; `bulk_insert_response` gains grouped `errors:[{error,keys:[...]}]` (decision table) with the single-write error text; update the `TYPED_PREP_STRICT` comment in
typed_row.h. Do not touch the update branch (`cell->update`). Test `test-bulk-insert-unknown-field`.
**T3 delimited strictness.** New constructor `typed_insert_inputs_alloc_ex(ts, old, inputs,
flags, ...)` in typed_row.c that runs `prepared_defaults_mode(defer_ac=1, flags)` and
`prepared_check` (so defaults, NULL and not_null apply and `TYPED_PREP_DRY_DEFAULTS` is honoured);
the old `typed_insert_inputs_alloc` stays for other callers. `bulk_value` delimited insert branch:
count cells (mismatch -> row error), empty cell -> `present=0`. `bulk_delimited`: key-only line ->
counted `errors`. The update branch keeps `n!=0`. Trailing delimiter: `k|a|` is cells `a`,`` (valid
for two fields, an error for one). Test `test-bulk-insert-delimited-shape`.
**T4 delimiter.** Handler (server.c bulk-insert-delimited): unescape `delimiter`; `""` = `,`; more
than one byte -> `{"error":"delimiter must be a single character"}`. Test in T3's file; bulk-update-
delimited untouched.
**T5 dry run.** Call chain: server.c handlers -> `cmd_bulk_insert{,_string,_delimited,_delimited_string}`
(query_bulk.c, types.h) -> `bulk_ins_run`/`bulk_ins_delim_run`/`typed_bulk_insert_source` ->
`typed_bulk_insert_command` -> `typed_bulk_command`: add a `dry` parameter through all of them and
update every caller (text-protocol `cmd_bulk_insert(eff_root,...)` in server.c, and the tests
`test_composite_in_multishard_duplicate.c`, `test_ordered_walk_kfcache_deadlock.c`,
`test_ordered_walk_multishard_skip.c`). `BulkCell` gains `dry` so `bulk_value` passes
`TYPED_PREP_DRY_DEFAULTS`. In dry mode `bulk_normalize` assigns unique in-memory placeholder keys
to omitted auto-keys (counter-derived bytes, no generator call) so duplicate detection passes;
those rows count as `would_insert`; `keys` is not emitted in dry mode. After parse + normalize,
each row's OLD is read with `slotcask_get_ex` without the kf lock (same race-tolerant precedent
as `cmd_insert_ex`; stated in docs), then `bulk_value` runs (constructor + ordered-index
validation), `if_not_exists` yields `skipped`, nothing is staged. The `!b.count` shape is
`{"dry_run":true,"would_insert":0,"would_update":0,"skipped":0,"errors":E}`; return 0 unless
`errors`; error rows add `"error":"some_records_dropped"` like the live response. On a
bmfix-disabled object writes are refused up front and so is dry run. Test
`test-bulk-insert-dry-run` (counts, nothing written incl. count/get/sequence value, `if_not_exists`,
omitted auto-keys x2, seq defaults, error rows, oversize ordered-index key, delimited form).
**T6 response accounting.** `bulk_add` records an ordinal-only placeholder for rows rejected
before the engine (extend `BulkRows` with a parallel `dropped` ordinal list, charged to the memory
cap) so `keys` has one entry per input record with `null` for dropped rows; rows rejected later
(`bulk_value`, engine error, `if_not_exists` skip) still emit their key. All-errors (`!b.count`)
path: `keys` emitted as `[null,...]` for auto-key objects. Live response gains `"updated":N`
whenever N>0. Test `test-bulk-insert-response-shape`.
**T7 docs.** `bulk.md` (dry_run, delimiter default and rules, cell rules, duplicate keys, key
encoding, `errors` list, `updated`, null keys), `cas.md`/`overview.md` key-encoding note,
`error-codes.md`, `changelog.md` (breaking entries), `docs/plans/2026-11-19-audit-index.md`.

## Review ledger

Round 1 (Opus, blind): B1 tri-state key helper (fixed T1), B2 `typed_insert_inputs_alloc` cannot
apply defaults (fixed T3, new constructor), M1 bulk-delete scanner (T1), M2 delimited NUL keys
(T1), M3 control bytes lock out stored keys (decision, create-only rule), M4 output escaping
(T1, in scope), M5 D3 reversal (decision), M6 error text unobservable (decision, T2), M7 dry
placeholders (T5), M8 call chain (T5), M9 null keys (decision, T6), M10 CLI (T1), minors m1-m9
folded into the tasks and decision table. Round 2 pending (delta) after the NEEDS YOU decisions.
