# Slice 2 fixes: bulk-insert audit findings (plan)

Status: DRAFT (rounds 1 and 2 folded in; all decisions made), rounds 4-6 amendments applied; round 6 fixes NOT re-reviewed; awaiting human approval.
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
| Unescape keys in every mode (single-key handlers, get-multi/exists-multi, bulk-delete JSON list, bulk keys; cursor resume key and `excludedKeys` decode too but are exempt from the control-byte rule, next row); invalid key = `invalid key` | raw everywhere | user | DEFAULT (user) |
| Key validity: JSON escapes decoded; a lone surrogate is invalid, a valid surrogate pair is decoded to UTF-8 (so `😀` and the raw emoji are the same key); NUL and every byte < 0x20 are invalid on all JSON paths (create and read); keys already stored with such bytes, and keys stored earlier as two-escape (CESU-8) surrogate pairs, become unaddressable by JSON key modes (documented, changelog). The text protocol and the newline-separated bulk-delete file stay raw and are the documented escape hatch for removing such keys, except NUL-byte keys, which have none (strlen based) and are removable only by `drop`/`truncate`; the file form needs `server_paths_allowed` (trusted IP or global admin) and bulk-delete picks JSON vs newline by a leading `[`, not by file vs inline | allow on reads; CESU decode | user ("all paths"); surrogate rule avoids a second two-spellings bug | DEFAULT (user) + DEFAULT |
| Cursor resume key and `excludedKeys`: array form decoded element by element (raw JSON via `json_obj_strdup_raw`); plain-string form split on commas first, then each piece decoded; both use the decoder with `validate=0` and carry decoded lengths (no `strlen`), so stored control-byte or NUL keys still page and exclude (Round 5 amendments B1-B3) | validate | a page ending on a stored control-byte key must stay resumable | DEFAULT |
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
Rounds 3-6 are recorded in the amendment sections at the end.

## Plan

Execution rules (the "Round 4/5/6 amendments" sections at the end are binding and overrides any earlier text it conflicts with): branch `fix/bulk-insert-audit-slice2`, tasks in order, uncommitted until review;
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
  -2 out of memory (errno ENOMEM); `*out=NULL` on -1/-2. `json_obj_key_unescaped(const JsonObj*, const char *name,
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
  decode with `json_unescape_key(...,0)`; `excludedKeys` (`server.c` find handler -> `cmd_find(..., excluded_csv, ...)` -> `parse_excluded_keys`/
  `is_excluded` in `query_find.c`): the array form is passed as raw JSON (`json_obj_strdup_raw`,
  new `excluded_is_json` flag on `parse_excluded_keys`, callers in query.c and `cmd_find` callers
  incl. tests updated) and each element decoded with `(...,0)` and compared by length+`memcmp`;
  the plain-string form stays comma-split. The cursor parser is the function in query.c containing
  `json_obj_strdup(&c,"key")`; it keeps the decoded length instead of `strlen`.
- Bulk: `bulk_key` decodes via `json_unescape_key(...,1)` and gets an extra out-parameter
  `int *invalid`; an invalid decode (control byte, lone surrogate, NUL) sets `*invalid=1`, key NULL.
  `bulk_add` gains an `invalid` argument and drops such rows with cause `invalid key` on EVERY
  object including auto-key ones (the missing-key rule would otherwise generate a key for them);
  only -2 returns -1 (request failure). Bad escapes in the JSON text already
  fail the whole request in `typed_json_validate`; the delimited path (`bulk_delimited`, inline
  `data`, file) keys are NOT unescaped (raw cell bytes): they are byte-checked for NUL/control only
  (separate `key_bytes_valid`), as row errors passed to `bulk_add` with `invalid`.
  Shared with bulk-update (invalid -> `skipped`).
- bulk-delete (`query_bulk.c` `bulk_delete_run`): JSON key-list form replaces the hand-rolled
  scanner with `json_unescape_key(...,1)`; an invalid key is a request error `invalid key`. The
  newline-separated file form stays raw.
- Output escaping once: `storage.c` insert/update/delete status lines (inserted, updated, deleted,
  not_found, would_insert, would_update, would_delete, condition_not_met echoes) and `single_write_error`
  callers; resize the `wire_key[1100]` buffers to `6*MAX_KEY_CEILING+8`; `query.c` cursor
  `last_key_str` (2 sites) and the other `wire_key[1100]` in the query.c ordered emit (confirm
  `typed_query_emit_row` escapes it; resize in any case). `typed_read_command.c` is already correct.
- CLI `src/cli/main.c`: escape keys in the insert/get/exists (`query_single_key`)/delete/update
  request builders (the CLI links no daemon source: use its own escaper, extending the ad-hoc one
  near the insert builder). Text protocol unchanged (raw bytes, no check).
- Tests: `test-key-escape-roundtrip` (keys `q"1`, `a\b`, `é`, `😀`; inserted by
  single and by bulk; then get, exists, update, delete, bulk-delete, keys, fetch, get-multi, find,
  a cursor page whose boundary key contains `\`, `excludedKeys`; every key output is valid JSON
  and escaped once; the surrogate-pair and raw-emoji spellings are one key);
  `test-key-invalid-escape` (single insert/get/delete with `\u0000`, `\ud800`, `\u0001`:
  `invalid key`; get-multi/exists-multi with such an element answers `{"error":"invalid key"}`; bulk JSON control-byte key on an AUTO-KEY object counts one `invalid key` row error, generates no key and shows `null` in `keys`; on an auto-key object the single insert errors rather than generating a key;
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
  `value is not an object`; `row has too few cells` / `row has too many cells` (exact strings); `record exceeds storage bound`
  (E2BIG/EOVERFLOW); `out of memory`; `invalid OLD record`; `commit failed` (engine status).
  Concurrency: `bulk_value` runs in the parallel per-shard wave and may re-run per row, so it only
  records the outcome in its own row: `BulkRow` gains `uint8_t why` and `char errtext[288]`
  (constructor text, fixed array, no allocation). Groups are built ONLY in the single-threaded
  loop after `slotcask_bulk_request_execute` (and at parse time for `bulk_add` drops), never from
  `bulk_value`. `BulkRows` holds `BulkErrGroup groups[32] {char text[320]; size_t n; char *keys[8];
  size_t more}`; text is JSON-escaped on
  output with the same escaper as `bulk_quote`; keys are escaped (wire form for auto-key);
  a record with no key renders `null`; a key longer than 64 bytes (cause `key too long`, which can be megabytes) is stored/rendered truncated to 64 bytes plus `...` so group storage stays bounded. Group storage is bounded and charged once to `b.memory`.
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
  an empty-string input; then `prepared_defaults_mode(defer_ac=1, flags)` starting from `typed_prepared_zero` (a bare
  `typed_prepared_init` leaves `p->schema` NULL); not-null/NULL rules
  come from `typed_prepared_set`/`prepared_valid` (not `prepared_check`, which only validates the
  schema); `DRY_DEFAULTS` honoured.
- `bulk_value` delimited insert branch: split the line into exactly `nfields_nonremoved` cells
  (count delimiters; fewer or more -> row error `too few/many cells`); cell empty -> `present=0`
  for every type (including numeric and varchar); `bulk_delimited`: a key-only line goes through `bulk_add` as a normal row with no value line (so
  it is key-tracked, advances `seen`/ordinal, appears in `keys` and fails in `bulk_value` with
  cause `too few cells`) instead of being skipped; the delimited branch passes an error buffer
  instead of `NULL,0`; blank lines are still skipped. The
  update branch keeps `n!=0`. Trailing delimiter: `k|a|` is cells `a` and an empty cell (valid
  for two fields, `too many cells` for one).
- Update the pinned tests against the exact-cell-count rule (the executor re-derives each from the
  fixture field count and records the new expectation): `test_typed_bulk_insert.c` `b_open` (5
  fields: `c|3|text|4|5|1|ignored` too many cells; `b|2.5||0|` and `a||bad|5|6` have 4 cells so
  they are `too few cells`; the `binary` row `a|4|x\0y|5|6` has 4 cells and now fails), `b_maximum`
  (`key_only`, now errors; `explicit_empty` is 1 cell for 256 fields and its `"f0":""` becomes
  NULL), `test_scalar_grammar_routes.c` D3 (`cv2,,,,,,,,,` has 9 cells for 10 fields -> cell-count
  error; `"inserted":2` changes), `test_remove_field.c`; `test_auto_create.c` (`bk3|q|`) and
  `test_bulk_cas_packed.c`, `test_auto_key.c`, `test_csv_export.c`,
  `test_index_oversized_varchar_packed.c` are expected to stay green (verify); each with a PLAN_NOTES line. Docs state outright that an empty cell for a nullable varchar becomes NULL (delimited input
  cannot express `""` for it). Test
  `test-bulk-insert-delimited-shape`: short, long, key-only, empty int with default, empty
  not-null varchar (`""`), empty not-null int (error), empty nullable int (NULL), trailing
  delimiter, blank lines.
**T4 delimiter.** `server.c` bulk-insert-delimited handler: decode `delimiter` with
`json_unescape_string` (a bad escape or an unexpected decode failure -> `{"error":"delimiter must be a single character"}`); `""` or absent = `,`; more than one byte ->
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
  `r->owned` and release `r->charged` per row, never open a window, marker, sequence or index file.
- Omitted auto-keys in dry mode: `bulk_normalize` assigns placeholder keys that exist only in
  memory, flagged `generated`; generated rows skip the OLD read and the request `if_not_exists`
  check and are excluded from the duplicate check against provided keys (they count as
  `would_insert`); placeholders are never rendered (error groups show `null`); `keys` is not
  emitted in dry mode; no UUID/seq generator is called.
- Responses: `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E[,
  "error_groups":[...],"error":"some_records_dropped"]}\n`; the `!b.count` shape is the same with
  zeros; process return 0 unless `errors`. On a bmfix-disabled object the up-front write refusal
  applies to dry run too (mode is a write mode).
- Documented limit: dry run cannot predict a generated-seq collision with a provided key (live
  returns EEXIST) or a generated key colliding with an existing record (live counts it skipped);
  the "rerun matches the prediction" check avoids these.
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
Round 3 (Opus, blind delta): 0 blockers, 6 majors. Silent-damage: invalid bulk key on an auto-key
object would get a generated key (`bulk_key` now returns an `invalid` flag, `bulk_add` drops with
cause `invalid key` on every object); CESU-8 stored keys unreachable (documented, decision row,
changelog). Clarity: `excludedKeys` array vs CSV plumbing (raw JSON + `excluded_is_json`, string
form stays CSV); pinned-test predictions recomputed against the exact-cell-count rule (executor
re-derives, `b_open`/`b_maximum`/D3 listed); group filling moved to the single-threaded
post-execute loop with a per-row fixed `errtext`; `key too long` rendering truncated. Minors folded
(typed_prepared_zero start, key-only line through `bulk_add`, delimited keys byte-checked only,
cursor decoded length, escape-hatch limits, get-multi `invalid key`, wire_key sizing, CLI escaper,
dry-run `charged` release and documented limits, exact strings, delimiter bad-escape).
Round 4 (final) pending.

## Round 4 amendments (binding)

Round 4 (Opus, blind delta): 0 blockers, 2 silent-damage majors, 2 clarity majors, minors. The
4-round cap is reached, so these fixes were applied without a further review round; the human
decides whether to approve as is or request another round.

- **A1 (silent-damage, T3): key-only lines apply to insert only.** `bulk_delimited` keeps
  `if(key_end==end)continue;` when `b->update` (bulk-update-delimited, slice 3, unchanged: a bare
  key must not rewrite a record or bump `auto_update`).
- **A2 (silent-damage, T3): key-only vs `k|`.** In insert mode a key-only line is marked
  explicitly: `BulkRow` gets `uint8_t key_only`; `bulk_add` accepts a row with `line==NULL` when
  `key_only` is set (exemption in its `(!json&&!line)` drop); `bulk_value` checks `key_only` first
  and fails with cause `too few cells` before any cell splitting. `k|` (line empty, not key_only)
  is one empty cell and is valid for a 1-field object. `test-bulk-insert-delimited-shape` adds a
  1-field object: `k` -> `too few cells`, `k|` -> inserted per the empty-cell rule.
- **A3 (clarity, T2): no fixed `errtext[288]` in `BulkRow`.** `BulkRow` gains only `uint8_t why`
  and `uint8_t key_only` (plus the existing `int error`). The constructor text is allocated only
  for failed rows (`char *errtext`, malloc'd with `bulk_take` accounting, freed on a re-run of
  `bulk_value` like `owned` and in `bulk_free`); groups copy it in the post-execute loop.
- **A4 (clarity, T1): `excludedKeys` mechanics.** `ExcludedKeys` (types.h) gains per-entry lengths;
  `is_excluded(const ExcludedKeys*, const char *key, size_t klen)` compares length then `memcmp`;
  update every caller (`query.c` around the 8 `format_wire_key` sites, `query_join.c`). The
  `excluded_is_json` flag is threaded through `cmd_find` (types.h, both `server.c` callers, the
  three test files calling it), `cmd_find_do` and `keyset_emit_find_for_test` (query_internal.h,
  the parse near query.c:6480). Array form: JSON array decoded element by element
  (`validate=0`). String form: the plain CSV text is split on commas FIRST and each piece used
  as raw bytes (no unescaping), exactly as `find.md` documents.
- **A5 (minor, T1 get-multi):** `read_keys_json` sets `c->error=EKEYREJECTED` for an invalid key
  (EINVAL stays for malformed JSON); `read_error` renders `EKEYREJECTED` as `invalid key`.
- **A6 (minor, T1 bulk):** the `invalid` flag from decoding object member NAMES (`key`, `value`,
  `if`) in `bulk_json` is ignored; a repeated `"key"` member resets it (last one wins).
- **A7 (minor, cursor):** a NUL byte in a resume key is a documented limitation: `last_key_str`
  is a C string, so a page ending on a NUL-byte key cannot be resumed (no data is lost; the page
  ends there). Control bytes 0x01-0x1f are escaped and resume fine.
- **A8 (minor, T2):** truncate the rendered `key too long` text on a UTF-8 code-point boundary.
- **A9 (minor, T3):** `typed_insert_inputs_alloc_ex(ts, old, inputs, flags, root, object, out, n,
  err, cap)`: `root` and `object` are required by `prepared_defaults_mode` for seq defaults;
  `bulk_value` passes `r->root`/`r->object`.
- **A10 (minor, T3 tests):** the pinned rows live in `test_typed_bulk_insert.c` `b_delimited`
  (fixture `b_open`); `b_maximum` `explicit_empty` becomes a `too few cells` error (no record
  written), not a NULL row; D3 `cv2` (9 cells, 10 fields) -> `inserted` 1, `errors` 2.

## Round 5 amendments (binding; override A4 and A7 where they conflict)

Round 5 (Opus, blind delta on A1-A10): 0 blockers, 2 silent-damage majors, 2 clarity majors.

- **B1 (silent-damage; replaces A7): NUL keys resume correctly.** `query.c` `cursor_capture`
  keeps the resume key with its length (`last_key_len`) and both emit sites (the two
  `last_key_str` `OUT` calls) write it with `json_escape_into` over that length (bytes < 0x20,
  including NUL, come out as `\u00XX`) instead of `%s`. The cursor parser decodes with
  `validate=0` and keeps the decoded length, so the resume hash is computed over the full key. A7's
  "documented limitation" is removed. Test: a page boundary on a NUL-byte key (seeded through the
  text protocol) resumes with no skipped or repeated rows.
- **B2 (silent-damage; replaces the A4 string-form rule, aligns with the Brief): `excludedKeys`
  string form is split on commas first, then each piece is decoded** with
  `json_unescape_key(...,0)`; a `,` inside a piece is therefore only expressible as `\u002c`. A
  piece that fails to decode answers `{"error":"invalid key"}` (as does a non-string array element
  or a -2 OOM -> `out of memory`); `parse_excluded_keys` gains an error return and callers
  propagate it. `test-key-escape-roundtrip` covers both forms with `q"1` and `a\b`.
- **B3 (clarity, silent if guessed): exact lengths at every `is_excluded` site.** Change
  `format_query_wire_key` (query.c) to return `int` (length, -1 on failure) and change the
  `format_wire_key` call sites that ignore the return value (the two near the `is_excluded` calls
  at the start and end of query.c's find paths) to check it. At every `is_excluded` call site in
  query.c (the nine sites incl. `query_join.c`) pass that length; `n < 0` means "not excluded and
  the row is emitted as an error row" exactly as the neighbouring `EILSEQ` sites do. Test: a NUL
  key sent in `excludedKeys` array form is excluded in find, count and join.
- **B4 (clarity, loud): `EKEYREJECTED` portability.** In `typed_read_command.c` (and wherever
  used) add `#ifndef EKEYREJECTED` / `#define EKEYREJECTED 129` / `#endif` following the existing
  `#ifndef EUCLEAN` pattern in `slotcask.c`/`bitmap.c`; nothing may rely on the numeric value.
- **Minors folded:**
  - `bulk_add` gains `invalid` and `key_only` parameters; bulk-update call sites pass 0; for a
    key-only line `bulk_delimited` passes `line=NULL` deliberately.
  - `bulk_value` resets `error` and frees `errtext` (releasing its `bulk_take` charge, `strlen+1`,
    tracked in its own field, not `r->charged`) BEFORE the `key_only` early return and sets a
    nonzero `r->error` so the post-execute loop counts the row. If the `errtext` allocation fails
    the row keeps its cause code and the group shows the fixed cause text (no `ENOMEM` row).
    `BulkRow` gains `why`, `key_only` and the `errtext` pointer.
  - Duplicates: key-only lines are key-tracked, so a payload with both `k` and `k|...` now fails
    as `duplicate key in records` (was: bare line skipped); document in `bulk.md` and the changelog.
  - Callers: `keyset_emit_find_for_test` caller `test_kef_batches.c`; the parse lives in
    `cmd_find_do_impl` (not `cmd_find_do`); `cmd_find_with_schema_for_test` and `cmd_find_tree`
    pass 0 for `excluded_is_json`. Drop the line-number reference in A4.
  - Groups are filled in shard order; sort each group's keys by input ordinal before rendering.

## Round 6 amendments (binding; override B1, B3 and A4 where they conflict)

Round 6 (Opus, blind delta on B1-B4): 0 blockers, 1 silent-damage major, 2 clarity majors, minors.
Making NUL-byte keys fully addressable needs a length (not `strlen`) on every find emit site
(`stream_find_record_cb`, the prefix/composite callbacks, both keyset emitters, the sort emit,
`cursor_find_cb`), which is a large change for a key class that only exists because of the bug
this slice closes. **Scope decision (DEFAULT, override if you want full NUL support):** NUL-byte
keys are unsupported everywhere, loudly, instead of half-supported. Stored NUL keys (only
creatable through the old bulk-insert JSON `\u0000` path) stay unreachable by every JSON key mode
and are removable only by `drop-object`/`truncate`; changelog says so.

- **C1 (replaces B1's length plumbing and B3's lengths; silent-damage fix):** the decoder gets
  `validate` levels: 0 none, 1 reject NUL and bytes < 0x20, 2 reject NUL only. Single-key modes,
  get-multi/exists-multi, bulk keys and bulk-delete JSON use level 1; cursor resume key and
  `excludedKeys` use level 2 (stored control-byte keys still page and exclude; NUL is rejected:
  `{"error":"invalid key"}` / invalid cursor). `ExcludedKeys` gets NO lengths and `is_excluded`
  stays NUL-string based. `cursor_find_cb` (query.c): if the stored key contains a NUL
  (`memchr(key_start,0,rr.klen)`) the query fails loudly with
  `{"error":"cursor pagination does not support keys containing NUL"}` instead of emitting a cut-off
  token. Cursor emit (both `last_key_str` OUT sites) uses `json_escape_into` over `strlen` so bytes
  1-31 come out escaped and resume correctly; `parse_cursor_object` keeps the `!kv[0]` check.
  Size the escape buffer to `6*MAX_KEY_CEILING+1` and treat a `-1` return as an error.
- **C2 (clarity, replaces B3's n<0 text):** every `format_wire_key`/`format_query_wire_key` call
  site that ignores its return value (`stream_find_record_cb`, the ordered callback) checks it:
  `n < 0` sets the query error `EILSEQ` and stops the walk, exactly like the keyset emitters and
  `query_join.c` `adv_search_cb` (`predicate_error=EILSEQ`). No `format_query_wire_key` signature
  change is required.
- **C3 (clarity, tests):** NUL-key seeding is dropped from every test (no route exists after T1).
  Cursor test: page boundary on a key with control byte 0x01 (seeded through the text protocol;
  `test-key-control-byte-hatch` keys avoid 0x09, 0x0a and 0x0d) resumes with no skipped or repeated
  rows when several rows tie on the order value; `excludedKeys` with `\u0000` and a cursor key with
  `\u0000` answer `invalid key`; a NUL key already stored (seeded in-process via
  `cmd_insert(root,obj,key,klen_with_nul,...)` in a setup case) makes a cursor query fail loudly.
  `excludedKeys` is a `find` option only: the exclusion test covers `find`, `find` with
  `total:true` and join, not `count`.
- **C4 (minor interfaces):** `parse_excluded_keys` returns an int and fills an `ExcludedKeys *`
  out-parameter; callers `cmd_find_do_impl` (prints `{"error":"invalid key"}`, frees joins,
  returns -1) and `keyset_emit_find_for_test` propagate it; `server.c` passes raw JSON via
  `json_obj_strdup_raw` when the value starts with `[`, else the string form; empty pieces and
  empty elements are dropped (as `strtok_r` does today). T7 adds `docs/query-protocol/find.md`
  (`excludedKeys` decoding and commas via `\u002c`, `invalid key`, cursor key escaping).
- **C5 (minor, bulk):** `bulk_add` has exactly two callers (`bulk_json`, `bulk_delimited`), both
  shared with update. For bulk-update-delimited a raw control-byte key passes `invalid=0` (slice 3
  is untouched: such a key simply does not match and is `skipped`); the JSON update path reports
  `skipped` as before. `BulkRow` members added: `why`, `key_only`, `errtext` and its charge size;
  `bulk_free` frees `errtext`. Groups are built by iterating rows in input-ordinal order (so the
  kept 8 keys are the first 8 by input order); copy each row's engine status into the `BulkRow`
  before `recs`/`cells` are freed because `bulk_insert_response` re-sorts `b->rows`.
- **C6 (minor, text):** T1's "plain-string form stays comma-split" means "split on commas, then
  each piece decoded (B2)". Blast radius adds: `find` answers `invalid key` for a malformed
  `excludedKeys`; a delimited payload with both `k` and `k|...` fails as `duplicate key in records`.

## Execution notes (2026-11-29)

Status: EXECUTED and BLIND-REVIEWED on `fix/bulk-insert-audit-slice2`, uncommitted pending the human's go. Final run:
normal `run-all --jobs 8`, ASan+UBSan `--jobs 6` and TSan `--jobs 3` (one run each): 739 cases, 0 failed, no sanitizer reports.

Deviations from the plan (all behaviour-equivalent unless stated):
- **excludedKeys plumbing:** instead of an `excluded_is_json` flag through `cmd_find`, `server.c`
  (`excluded_keys_csv`) turns the array form into a comma-joined escaped string (commas inside
  elements re-escaped as `\u002c`, a non-string element becomes a bad escape) and
  `parse_excluded_keys` splits then decodes each piece; `ExcludedKeys` gained `int invalid`, which
  `cmd_find_do_impl` and `keyset_emit_find_for_test` turn into `{"error":"invalid key"}`.
- **Cursor NUL guard:** `cursor_find_cb` fails with `predicate_error=EILSEQ` (generic read error) on
  a plain key containing NUL; the cursor token key is stored JSON-escaped at capture time.
  `format_query_wire_key` now returns the length and the two call sites that ignored
  `format_wire_key` failure check it.
- **Memory margin:** `test-topn-stream-bitmap-postfilter-bounded` (QUERY_BUFFER_MB=1, 1000-row
  chunks) failed when `BulkRow` grew; the request-wide constants moved into a shared `BulkShared`
  block and `BulkCell` was packed. Bulk-insert fixed memory per row is now smaller than before.
- **Tests:** `test-bulk-insert-unknown-field` is folded into `test-bulk-insert-error-groups`;
  `test-key-control-byte-hatch` was not written (no in-process route to seed a control-byte key
  was found; the escape hatch is documented but untested).
- **Pinned tests updated (reason: slice 2 behaviour):** `test_typed_bulk_insert.c` (`b_delimited`:
  exact cell counts, empty cell -> default/NULL, `b_maximum` key-only lines are errors, short row
  on a wide schema is an error); `test_scalar_grammar_routes.c` (D3 empty CSV cells: now NULL);
  `test_single_write_unknown_field.c` (bulk now rejects unknown members);
  `test_r1_routes.c` (get-multi with a `\u0000` key is `invalid key`);
  `test_wfc_chunk_open_fail.c` (fixture sent fields the object did not declare).
- **Red proof:** the two key tests passed on first run; pre-change behaviour is recorded in
  `audit-artifacts/AUD-P3-s2-probe*.out`. A revert-and-rerun red proof was not done for T2-T6.

Blind Opus review of the raw diff (post-execution): 1 blocker, 2 majors, minors; all fixed:
- B1 double free in `bulk_add` reject path when `bulk_drop_ord` failed (callers also free): ownership
  now transfers only on success.
- M1 `qsort(NULL,0)` on the all-rejected auto-key path (UBSan aborted `test-bulk-insert-response-shape`
  in the first ASan run): guarded.
- M2 a present non-string, null or empty `key` on an auto-key object was treated as omitted and got a
  generated key: now `invalid key` (row error).
- Minors fixed on the human's call: `packed_csv_get_multi` (dead outside tests) and its test cases
  removed; `excludedKeys` allocation failure answers `out of memory` (was fail-open); dry run
  distinguishes a storage read error from "missing" (row error `storage read failed`); duplicate
  invalid delimited keys and an unparseable provided auto-key are row errors (rejected rows no longer
  take part in duplicate detection; update keeps up-front tracking); weak count assertions made exact.
  `test_auto_key.c` updated (a bad provided auto-key is now a row error, not a whole-batch failure).
- Remaining minors, also fixed on the human's call ("do not skip any minor issue"): the cursor token
  charge now covers the 6x escaped key; `error_groups` key copies are charged to the request budget
  (a copy that does not fit shows `null`); the `bulk_key` charge is released on an invalid decode;
  the stored constructor text is trimmed to a UTF-8 boundary; `bulk_insert_response` emits `null`
  (and returns 1) for a key that cannot be formatted instead of leaving the reply unterminated;
  a bare key (key-only line) is rejected at parse time as `row has too few cells`, so it can never
  be `skipped` by `if_not_exists` and no longer takes part in duplicate detection. New tests:
  `test-bulk-insert-budget-reject` (near-budget all-rejected requests: clean reply, no crash) and an
  indexed dry run that must leave the object's on-disk size unchanged.
- Unexplained: `test-bitmap-cache-selfhold-vacuum` failed once (insert/update/delete step, no response
  captured) in one full run; 24 parallel stress runs and every later full run passed. Not root-caused.

