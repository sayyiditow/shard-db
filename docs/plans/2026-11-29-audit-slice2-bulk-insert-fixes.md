# Slice 2 fixes: bulk-insert audit findings (plan)

Status: DRAFT (rounds 1 and 2 folded in; all decisions made), round 3 delta review pending.
Findings: `2026-11-29-audit-bulk-insert.md` (AUD-P3-11..17, AUD-P3-7 bulk side).

## Brief

**Problem and root cause.** Bulk insert was built separately from the single-write path and
diverges from it in five observable ways: (1) `dry_run` is never read, so a "dry run" writes
(the bulk-insert handlers in `server.c` pass no flag; `typed_bulk_command` has no dry mode); (2)
delimited rows are positional with no cell-count check, and `bulk_value` marks an empty
fixed-width cell present-zero and a missing trailing cell present-empty, which satisfies
`not_null` and beats defaults; a key-only line is skipped by `bulk_delimited` before it is
counted; (3) keys are JSON-unescaped by `bulk_key` but the single-key handlers use
`json_obj_strdup` (raw text), so one key has two spellings depending on the mode (`get-multi`
already unescapes, single `get` does not); a `\u0000` key becomes a real NUL byte no single-key
mode can address; (4) `bulk_value` calls `typed_insert_alloc`, which is lenient, so unknown fields
are ignored; (5) response accounting (`inserted` excludes overwrites; `keys` omits rows dropped at
parse).

**Logical flow.**
1. Keys: one decoder (`json_unescape_key`, util.c) used by every request-key site; invalid keys
   (bad escape, lone surrogate, NUL, any byte < 0x20) are rejected with `invalid key`; output
   paths escape keys exactly once.
2. Bulk strictness: JSON rows use `typed_insert_alloc_ex(STRICT)`; delimited rows must have exactly
   one cell per non-removed field; an empty cell is "absent" (default, else NULL if nullable,
   else `""` for a not_null varchar, else a row error).
3. Dry run: a `dry` mode threaded through the bulk-insert entry points: same parse, normalize
   and constructors, OLD read-only, nothing staged; replies with would-counts.
4. Responses: `errors` stays the integer count; a new `error_groups` list groups rejected rows
   by cause; `updated` counts overwrites; `keys` has one entry per input record, `null` where the
   record never reached the engine.
5. Docs.

**Decisions made.** (`DEFAULT (user)` = the human chose it on 2026-11-29; they may still override.)

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Reject unknown/removed fields in bulk with the single-write rule and text; the rejected unit is the row (counted in `errors`, good rows still insert) | leave lenient; fail whole request | user: "reject like single writes" | DEFAULT (user); override if you meant whole request |
| Implement `dry_run` for bulk-insert and bulk-insert-delimited, following single writes | reject the flag | user | DEFAULT (user) |
| Unescape keys in every mode (single-key handlers, cursor resume key, `excludedKeys`, bulk-delete JSON list, bulk keys); invalid key = `invalid key` | raw everywhere | user | DEFAULT (user) |
| Key validity: JSON escapes decoded; a lone surrogate is invalid, a valid surrogate pair is decoded to UTF-8 (so `😀` and the raw emoji are the same key); NUL and every byte < 0x20 are invalid on all JSON paths (create and read); keys already stored with such bytes become unaddressable by JSON single-key modes. The text protocol and the newline-separated bulk-delete file stay raw and are the documented escape hatch for removing such keys | allow on reads; CESU decode | user ("all paths"); surrogate rule avoids a second two-spellings bug | DEFAULT (user) + DEFAULT |
| Cursor resume key and `excludedKeys` use the decoder WITHOUT the control-byte rule (they echo or compare stored keys) | validate | a page ending on a stored control-byte key must stay resumable | DEFAULT |
| Existing stored keys containing a raw backslash/quote keep working only under their decoded spelling; no migration (none in this release); changelog note | migration | no on-disk change | DEFAULT |
| Delimited: cell count must equal the non-removed field count; violations (short, long, key-only) are row errors. Empty cell for insert = absent: default if declared, else NULL if nullable, else `""` if not_null varchar, else row error | tolerate; varchar always `""` | user suggestion; reverses D3 in `test_scalar_grammar_routes` | DEFAULT (user) |
| Response: `errors` stays the integer count (existing contract and ~8 tests parse it). New `error_groups:[{"error":"unknown field 'x'","keys":["k1","k2"],"more":N}]`: at most 32 groups, at most 8 keys per group (`more` = rest); rows past the group cap count only in `errors` and `"error_groups_truncated":true` | reuse `errors` as a list; per-row list | user wants grouped output; avoids the type collision | DEFAULT (user) + DEFAULT |
| Auto-key `keys` array has one entry per input record; `null` for records rejected before the engine | leave misaligned | user | DEFAULT (user) |
| Delimiter: JSON-unescaped, exactly one byte, `""` = default `,`; docs corrected to `,` | code default `|`; multi-char | shipped default | DEFAULT |
| Dry response `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E[,"error_groups":[...],"error":"some_records_dropped"]}` | bulk-update `{matched,...}` shape | self-describing | DEFAULT |
| `bulk_key` / `bulk_add` are shared with bulk-update: invalid keys there stay counted as `skipped` (existing); bulk-update-delimited delimiter parsing stays raw (slice 3) | split | unavoidable sharing | DEFAULT |
| Keep existing function signatures; add `_ex` variants carrying `dry` (`cmd_bulk_insert_ex` etc., `typed_bulk_insert_command_ex`, `typed_bulk_insert_source_ex`) | change signatures | fewer caller edits | DEFAULT |

**Blast radius.** Wire (breaking): key spelling for keys containing `\` or `"` (and control
bytes) in single-key modes, cursor and `excludedKeys`; bulk-insert rejects rows it used to accept
(unknown fields, ragged delimited rows); `"delimiter":"\t"` starts working; `dry_run` on
bulk-insert stops writing; responses gain `updated`, `error_groups` and `null` key entries.
Consumers: `src/cli/main.c` request builders (insert, get/exists via `query_single_key`, delete,
update: escape keys); JSON clients; docs. Tests that change: `test_typed_bulk_insert.c`
(`b_delimited`: surplus cell, empty scalar, empty numeric cases), `test_scalar_grammar_routes.c`
(D3 rows), `test_auto_create.c` (`bk3|q|`), `test_remove_field.c`, any test sending escaped keys;
tests parsing `"errors":` keep working (count unchanged). No on-disk change.

**Test strategy.** One red-first test per finding (below); full suite `--jobs 8`; ASan+UBSan x1
and TSan x1 at the end (parse/response paths, no new locks).

**Out of scope.** Engine window/apply chunk and markers; bulk-update-delimited (slice 3); `find`
output escaping beyond the paths listed in T1 (`typed_read_command.c` already escapes once);
dead helpers `print_record_json`/`print_record_dict`/`print_record_row` (no callers; note for a
cleanup); CLI `"data"` field bug at `src/cli/main.c` insert; AUD-P3-8; workflow fixes.

**Review log.** Round 1 (Opus blind): 2 blockers, 10 majors, 9 minors, all folded. Round 2 (Opus
blind delta): 1 blocker (`errors` type collision), 8 majors, minors, all folded in this version.
Round 3 pending.

## Plan

Execution rules: branch `fix/bulk-insert-audit-slice2`, tasks in order, uncommitted until review;
build `SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run <case>` then
`run-all --jobs 8`. If the code differs from a task's description write `PLAN_NOTES.md` and halt;
if a decision is not covered, stop and ask. Each task: failing test first, prove red by reverting,
then green. Tests pinning old behaviour are updated in the same task with the reason in
PLAN_NOTES; none is deleted or loosened silently.

**T1 key encoding.**
- `util.c`: `json_unescape_key(const char *in, size_t n, char **out, size_t *len, int validate)`:
  decodes JSON escapes like `json_unescape_string` but (a) a high surrogate followed by a low
  surrogate escape becomes one 4-byte UTF-8 sequence, (b) a lone surrogate is an error, (c) when
  `validate`, NUL or any byte < 0x20 (decoded or raw) is an error. Returns 0 ok, -1 invalid,
  -2 out of memory (errno ENOMEM). `json_obj_key_unescaped(const JsonObj*, const char *name,
  char **out, size_t *len, int validate)` built on `json_obj_unquoted` + `json_unescape_key`
  (NOT on `json_obj_strdup_unescaped`, which cannot tell absent from invalid); returns 1 present,
  0 absent, -1 invalid, -2 OOM. Declare in `types.h`.
- `server.c`: the six single-key sites (guard `gkey`/`key_present`, get, insert, update, delete,
  exists; grep and record in PLAN_NOTES) use `json_obj_key_unescaped(...,1)`. -1 replies
  `{"error":"invalid key"}` and returns BEFORE the insert auto-key branch (a bad key must not be
  treated as omitted) and before guard evaluation (guard decodes with the same helper, so the
  guard and the write address the same record). `get` with an invalid `key` fails even when valid
  `keys` is present.
- `typed_read_command.c` `read_keys_json`: keep its decoder, switch to `json_unescape_key(...,1)`.
- Cursor resume key (`query.c`, the `cursor` parse function reading `json_obj_strdup(&c,"key")`):
  decode with `json_unescape_key(...,0)`; `excludedKeys` (`query_find.c` `parse_excluded_keys`/
  `is_excluded`, via `json_obj_string_or_array`): decode each element with `(...,0)` before the
  `strcmp` (a comma inside a key must no longer split it: parse the JSON array, not a CSV).
- Bulk: `bulk_key` decodes via `json_unescape_key(...,1)`; a decode that is merely invalid
  (control byte, lone surrogate) yields `*key=NULL,*len=0` so `bulk_add` counts a row error
  (missing-key rule); only -2 returns -1 (request failure). Bad escapes in the JSON text already
  fail the whole request in `typed_json_validate`; the delimited path (`bulk_delimited`, inline
  `data`, file) rejects NUL/control in keys as row errors via the same validator on the raw key.
  Shared with bulk-update (invalid -> `skipped`).
- bulk-delete (`query_bulk.c` `bulk_delete_run`): JSON key-list form replaces the hand-rolled
  scanner with `json_unescape_key(...,1)`; an invalid key is a request error `invalid key`. The
  newline-separated file form stays raw.
- Output escaping once: `storage.c` insert/update/delete status lines (inserted, updated, deleted,
  not_found, would_insert, would_update, would_delete, condition_not_met echoes) and `single_write_error`
  callers; resize the `wire_key[1100]` buffers to `6*MAX_KEY_CEILING+8`; `query.c` cursor
  `last_key_str` (2 sites). `typed_read_command.c` is already correct.
- CLI `src/cli/main.c`: escape keys in the insert/get/exists (`query_single_key`)/delete/update
  request builders. Text protocol unchanged (raw bytes, no check).
- Tests: `test-key-escape-roundtrip` (keys `q"1`, `a\b`, `é`, `😀`; inserted by
  single and by bulk; then get, exists, update, delete, bulk-delete, keys, fetch, get-multi, find,
  a cursor page whose boundary key contains `\`, `excludedKeys`; every key output is valid JSON
  and escaped once; the surrogate-pair and raw-emoji spellings are one key);
  `test-key-invalid-escape` (single insert/get/delete with `\u0000`, `\ud800`, `\u0001`:
  `invalid key`; on an auto-key object the single insert errors rather than generating a key;
  bulk JSON with a control-byte key counts one row error and inserts the others; truncated escape
  in bulk fails the whole request; bulk-delete JSON with `\u0000` -> `invalid key`);
  `test-key-control-byte-hatch` (seed a control-byte key via the text protocol; JSON get/delete
  refuse it; the newline-file bulk-delete removes it; vacuum then reports a clean object).
**T2 strict bulk rows + grouped errors.**
- `typed_bulk_insert.c`: `bulk_value` insert branch calls `typed_insert_alloc_ex(..., STRICT |
  (dry?DRY_DEFAULTS:0), err, cap)` with a 288-byte buffer; update the `TYPED_PREP_STRICT` comment in
  typed_row.h. The update branch (`cell->update`) is unchanged.
- Error causes and texts (the `error` string of a group): constructor error text verbatim
  (`unknown field 'x'`, not-null, bad value, ...); `invalid key`; `missing key`; `key too long`;
  `value is not an object`; `row has N cells, expected M` (use `row has too few cells` /
  `row has too many cells` without numbers so groups merge); `record exceeds storage bound`
  (E2BIG/EOVERFLOW); `out of memory`; `invalid OLD record`; `commit failed` (engine status).
  `BulkRow` gains `uint8_t why` (cause code) plus a per-request `BulkErrGroup groups[32]
  {char text[320]; size_t n; char *keys[8]; size_t more}` in `BulkRows`; text is JSON-escaped on
  output with the same escaper as `bulk_quote`; keys are escaped (wire form for auto-key);
  a record with no key renders `null`. Group storage is bounded and charged once to `b.memory`.
  Rows dropped in `bulk_add` are recorded here too (cause code, no BulkRow kept).
- `bulk_insert_response` and the `!b.count` early return both emit `error_groups` (and
  `error_groups_truncated`) after `errors`. `errors` remains the integer.
- Tests `test-bulk-insert-unknown-field` and `test-bulk-insert-error-groups` (many rows with the
  same cause -> one group with <= 8 keys and `more`; > 32 distinct causes -> truncated flag;
  escaping of a field name containing `"`; all-rows-dropped path).
**T3 delimited strictness.**
- `typed_row.c/.h`: replace `typed_insert_inputs_alloc` (no other callers) with
  `typed_insert_inputs_alloc_ex(ts, old, inputs, flags, out, n, err, cap)`: for each field
  `present=0` -> before defaults, if the field is `not_null`, FT_VARCHAR and has no default, supply
  an empty-string input; then `prepared_defaults_mode(defer_ac=1, flags)`; not-null/NULL rules
  come from `typed_prepared_set`/`prepared_valid` (not `prepared_check`, which only validates the
  schema); `DRY_DEFAULTS` honoured.
- `bulk_value` delimited insert branch: split the line into exactly `nfields_nonremoved` cells
  (count delimiters; fewer or more -> row error `too few/many cells`); cell empty -> `present=0`
  for every type (including numeric and varchar); `bulk_delimited`: a key-only line is counted as
  a row error (cause `too few cells`) instead of skipped; blank lines are still skipped. The
  update branch keeps `n!=0`. Trailing delimiter: `k|a|` is cells `a` and an empty cell (valid
  for two fields, `too many cells` for one).
- Update the pinned tests: `test_typed_bulk_insert.c` `b_delimited` (`c|3|text|4|5|1|ignored` is
  now an error; `b|2.5||0|` empty scalar takes the default 7; `a||bad|5|6` no longer rejects,
  f0 becomes NULL), `test_scalar_grammar_routes.c` D3 (`cv2,,,,,,,,,`), `test_auto_create.c`
  (`bk3|q|`), `test_remove_field.c`; each with a PLAN_NOTES line. Test
  `test-bulk-insert-delimited-shape`: short, long, key-only, empty int with default, empty
  not-null varchar (`""`), empty not-null int (error), empty nullable int (NULL), trailing
  delimiter, blank lines.
**T4 delimiter.** `server.c` bulk-insert-delimited handler: decode `delimiter` with
`json_unescape_string`; `""` or absent = `,`; more than one byte ->
`{"error":"delimiter must be a single character"}`; `\n`/`\r` stay rejected by `bulk_delimited`.
Tests in T3's file (`\t` as JSON escape and as a real tab, `||`, `""`). bulk-update-delimited
untouched (slice 3).
**T5 dry run.**
- Entry points: add `typed_bulk_insert_command_ex(..., dry)`, `typed_bulk_insert_source_ex(...,
  dry)`, `cmd_bulk_insert_ex`, `cmd_bulk_insert_string_ex`, `cmd_bulk_insert_delimited_ex`,
  `cmd_bulk_insert_delimited_string_ex` (types.h, query_bulk.c); the originals call the `_ex` form
  with 0 so the text-protocol caller and tests (`test_composite_in_multishard_duplicate.c`,
  `test_ordered_walk_kfcache_deadlock.c`, `test_ordered_walk_multishard_skip.c`, `test_r1_routes.c`,
  `test_typed_bulk_insert.c` `b_call`, `test_typed_bulk_update.c`) stay unchanged. The two
  `server.c` handlers read `dry_run` and call the `_ex` forms. `typed_bulk_command` gets `dry`.
- Dry path (after parse + normalize + duplicate check, replacing slotcask staging/execute): for
  every row set `r->ts/sc/root/object/indexes/index_types/nidx/memory` (as the live rec-building
  loop does), apply the request `if_not_exists` before the constructor (existing key -> `skipped`),
  read OLD with `slotcask_get_ex` without the kf lock (race-tolerant, same precedent as
  `cmd_insert_ex`; documented), run `bulk_value` with `BulkCell.dry=1` (so `TYPED_PREP_DRY_DEFAULTS`
  is passed and `default=seq` uses the placeholder), count `would_insert`/`would_update`, free
  `r->owned` per row, never open a window, marker, sequence or index file.
- Omitted auto-keys in dry mode: `bulk_normalize` assigns placeholder keys that exist only in
  memory, flagged `generated`; generated rows skip the OLD read and the request `if_not_exists`
  check and are excluded from the duplicate check against provided keys (they count as
  `would_insert`); placeholders are never rendered (error groups show `null`); `keys` is not
  emitted in dry mode; no UUID/seq generator is called.
- Responses: `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E[,
  "error_groups":[...],"error":"some_records_dropped"]}\n`; the `!b.count` shape is the same with
  zeros; process return 0 unless `errors`. On a bmfix-disabled object the up-front write refusal
  applies to dry run too (mode is a write mode).
- Test `test-bulk-insert-dry-run`: counts; nothing written (count, get, sequence value, no new
  files); `if_not_exists`; two omitted auto-keys plus a provided key (no false duplicate, no false
  would_update); seq defaults unchanged; error rows grouped; oversize ordered-index key; delimited
  form; rerun without `dry_run` produces exactly the predicted counts.
**T6 response accounting.**
- `BulkRows` gains `size_t seen` (input ordinal counter): `bulk_add` increments it for every
  record including dropped ones and sets `BulkRow.ordinal = seen` (input ordinal, not accepted-row
  index); dropped ordinals are kept in a bounded array charged to `b.memory`. `bulk_insert_response`
  emits `keys` with one entry per input ordinal: the wire key for rows that reached the engine
  (including rows later rejected by `bulk_value`/engine/`if_not_exists`) and `null` for rows
  dropped in `bulk_add` or at key decode. The `!b.count` path emits `"keys":[null,...]` for
  auto-key objects. Live response gains `"updated":N` (overwrites) when N > 0. Breaking only for
  clients that assumed `keys` holds strings.
- Test `test-bulk-insert-response-shape`: overwrite batch, `updated`; auto-key batch with a
  dropped first, middle and last record; all-dropped batch.
**T7 docs.** `bulk.md` (dry_run, delimiter default and rules, cell rules, duplicate keys,
key encoding and the control-byte rule and escape hatch, `error_groups`, `updated`, null keys),
`cas.md`/`overview.md` key-encoding note, `error-codes.md` (`invalid key`, delimiter error, cell
errors), `changelog.md` (breaking entries incl. no-migration note), audit index rows.

## Review ledger

Round 1 (Opus, blind): B1 tri-state key helper (T1), B2 `typed_insert_inputs_alloc` cannot apply
defaults (T3), M1 bulk-delete scanner (T1), M2 delimited NUL keys (T1), M3 control bytes (decision),
M4 output escaping (T1), M5 D3 reversal (decision), M6 error text unobservable (T2), M7 dry
placeholders (T5), M8 call chain (T5), M9 null keys (T6), M10 CLI (T1), minors folded.
Round 2 (Opus, blind delta): B1 `errors` collision -> `error_groups` (decision table, T2);
M1 cursor key input (T1); M2 `excludedKeys` (T1); M3 surrogates (decision, T1 decoder);
M4 dry placeholders vs OLD/duplicates (T5); M5 empty-cell mechanism, `""` branch explicit (T3);
M6 grouped-errors spec: cap, storage, texts, escaping, null keys, `!b.count` (T2); M7 control-byte
rule contradiction -> one rule + documented hatch + test (T1); M8 callers/pinned tests -> `_ex`
variants and updated-tests list (T3, T5); minors: dead print helpers dropped, wire_key sizing,
helper built on `json_obj_unquoted`, OOM vs invalid split, ordinal semantics, dry ctx fields,
tags normalised. Round 3 pending.
