# Slice 3 fixes: bulk-delete / bulk-update audit findings (plan)

Status: DRAFT, blind review pending. Branch `fix/bulk-delete-update-audit-slice3`.
Findings: `2026-11-29-audit-bulk-delete-update.md` (AUD-P3-18..27).

## Brief

**Problem and root cause.** The three bulk write modes that remove or patch existing records were built
before the single-write and bulk-insert hardening and diverge from it: (1) `cmd_bulk_delete_criteria`
parses criteria and compiles them but never calls `validate_criteria_tree_fields` (which `find` runs), so a
typo'd field with `not_exists` matches every record and deletes all of them; (2) the `server.c` handlers
only forward `dry_run` to the criteria-delete path, so key-list delete, per-key update and delimited
update write for real; (3) `limit` is `atoi`'d (negative/garbage = unlimited); (4) the inline `data` of
`bulk-update-delimited` is read with `json_obj_strdup_raw` (quotes and escapes kept), so every inline
row misses its key; (5) per-key patches use the lenient constructor, so unknown fields are ignored;
(6) small shape/response bugs: `keys:[]` replies nothing, a non-array `keys` is parsed as a file body,
`criteria` silently beats `keys`/`records`, duplicate delete keys are counted twice.

**Logical flow.**
1. `bulk-delete` criteria: validate fields exactly like `find` before compiling (same error text).
2. Request validation shared by the three handlers: `limit` must be a non-negative integer (JSON number or
   digit string), `keys`/`records` must be arrays/objects of the documented shape, conflicting selectors
   (`criteria` with `keys`/`file`/`records`) are an error, `limit` is only valid with `criteria`.
3. `dry_run` for key-list delete, per-key update (inline and file) and delimited update: same parse and
   validation as the live run, OLD read without the write lock, nothing staged, would-counts returned.
4. Inline delimited update: JSON-decode `data` (length-aware) and `delimiter` exactly as bulk-insert-delimited.
5. Per-key update patches use the strict constructor (unknown/removed field = row error with the
   field-specific text, replacing the generic `invalid packed update`).
6. Key-list delete: dedupe keys, reply `{"deleted":0}` for an empty list, error for a non-array.
7. Docs and changelog; criteria-driven `bulk-update` and array-form per-record `if` stay unsupported on
   packed objects (see decision) with a clear, documented refusal.

**Decisions made.** (`DEFAULT (user)` = the human chose it on 2026-11-29; they may still override.)

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Implement `dry_run` for key-list delete, per-key update (inline + file) and delimited update | reject the flag | user: "implement dry run of course" | DEFAULT (user) |
| Validate criteria field names in bulk-delete (and any bulk form that takes `criteria`) exactly like `find` | leave | user: same behaviour across modes | DEFAULT (user) |
| Reject unknown/removed field names in per-key update patches, per row, like insert/delete | ignore | user: follow what we did for insert | DEFAULT (user) |
| Criteria-driven `bulk-update` and array-form per-record `if` remain unsupported on packed objects: docs corrected, refusal text made explicit (`bulk-update with criteria is not supported on this object layout`; `per-record if is not supported`) | implement both (large feature: criteria scan + per-record typed update + index delta + CAS under window locks) | not answered yet by the human | NEEDS YOU |
| `limit`: non-negative integer only (number or digit string); 0 or absent = default; anything else = `invalid limit`; rejected on non-criteria forms | keep atoi | silent unlimited delete on bad input | DEFAULT |
| Selector conflicts (`criteria` + `keys`/`file`/`records`, `keys` + `file`) are request errors `conflicting selectors` | criteria wins silently | silent ignore of the caller's keys | DEFAULT |
| Key-list `dry_run` reply `{"matched":N,"deleted":0,"skipped":M,"dry_run":true}` (N distinct existing keys, M absent); live reply stays `{"deleted":N}` (N = distinct keys actually deleted) | `would_delete` names | matches the criteria dry-run shape | DEFAULT |
| Per-key / delimited update dry_run reply `{"dry_run":true,"matched":N,"would_update":U,"skipped":S}` + existing `errors:[{key,error}]` array (now field-specific text) | grouped `error_groups` as in bulk-insert | keeps the documented `errors` array compatible | DEFAULT (override if you want insert-style `errors` count + `error_groups` here too) |

**Blast radius.** Wire (breaking): requests that used to "work" now error (`conflicting selectors`,
`invalid limit`, `keys` not an array, unknown criteria field, unknown field in a patch); `dry_run` on
three forms stops writing; inline `bulk-update-delimited` starts working (and `data` escapes now decode).
Consumers: `src/cli/` (bulk import menus use bulk-insert/-delete; verify they send arrays), docs, tests
that pin the old behaviour (list in tasks). No on-disk change.

**Test strategy.** One red-first test per finding; full suite `--jobs 8`; ASan+UBSan and TSan once at
the end (touches parallel bulk paths but adds no locks).

**Out of scope.** Engine workers/windows/markers (separate walk); implementing criteria update (pending
decision); auth/caps under load; the macOS CI hang (deferred to the pre-release workflow pass).

**Review log.** none yet.

## Plan

Execution rules: branch `fix/bulk-delete-update-audit-slice3`, tasks in order, uncommitted until review;
build `SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run <case>` then `run-all --jobs 8`. If the
code differs from a task's description write `PLAN_NOTES.md` and halt; if a decision is not covered, stop
and ask. Each task: failing test first, prove red by reverting, then green. Tests that pin old behaviour
are updated with the reason recorded.

**T1 criteria field validation.** `query_bulk.c` `cmd_bulk_delete_criteria`: after `init_field_schema`/before
`compile_criteria_tree_checked`, call `validate_criteria_tree_fields(tree, fs.ts, verr, sizeof verr)` and
emit its error the way `cmd_find` does (`unknown field '<f>' in criteria`, nothing deleted). Same check
inside `cmd_bulk_update` before it refuses. Test `test-bulk-delete-criteria-validation`: unknown field with
`not_exists`, `neq`, `not_in`, `eq`; object unchanged each time; a valid criteria still deletes.
**T2 request validation.** `server.c` handlers for `bulk-delete`, `bulk-update`, `bulk-update-delimited`: a
shared static helper parses `limit` (absent -> 0; JSON number or digit-only string -> value; else
`{"error":"invalid limit"}`), rejects `limit` when no `criteria` is present, and rejects conflicting
selectors. `bulk_delete_run` (query_bulk.c): `keys` must start with `[` when it arrives via `keys` (the
newline form stays for `file` only); `key_count==0` replies `{"deleted":0}` (or the dry shape) instead of
nothing; duplicate keys are dropped before counting (sort + unique over the decoded keys). Tests
`test-bulk-delete-request-shape` (limit -1/"abc"/"5"/5/0, keys string, keys+criteria, keys+file,
empty array, duplicates with exact `deleted` and count/orphaned) and `test-bulk-update-request-shape`
(limit with records, criteria+records).
**T3 dry run.**
- Key-list delete: `cmd_bulk_delete_ex`/`cmd_bulk_delete_string_ex(…, dry)` (originals call with 0); `bulk_delete_run`
  gets `dry`: after dedupe, each key is tested with `slotcask_exists` (-1 = row error `storage read
  failed`), reply `{"matched":N,"deleted":0,"skipped":M,"dry_run":true}`, no deletion machinery runs.
- Per-key update: `typed_bulk_update_command_ex`/`typed_bulk_update_source_ex(…, dry)`; `typed_bulk_command`
  (typed_bulk_insert.c) in update mode with `dry`: after parse and the existing duplicate check, for each
  row read OLD (`slotcask_exists` then `slotcask_get_ex`), missing = `skipped`, run `bulk_value` with
  `BulkCell.dry=1` (update branch), count `would_update`, collect per-row errors, free per-row buffers,
  stage nothing. Reply `{"dry_run":true,"matched":N,"would_update":U,"skipped":S[,"errors":[...]]}`.
- Delimited update: same path (`format=1`); `cmd_bulk_update_delimited{,_string}_ex`, `bulk_upd_delim_run`
  carry `dry`. `server.c` handlers read `dry_run` for all three modes (criteria update keeps today's refusal).
Tests `test-bulk-delete-dry-run`, `test-bulk-update-dry-run` (inline records, array form, file, delimited
file + inline): reply counts, nothing written (get, count, `size` after warming shards, index `find`),
the same request without `dry_run` produces the predicted counts, errors reported.
**T4 inline delimited update decoding.** `server.c` `bulk-update-delimited`: `data` via
`json_obj_strdup_unescaped` (use the returned length, not `strlen`), `delimiter` JSON-decoded, exactly
one byte, `""`/absent = `,`, else `{"error":"delimiter must be a single character"}` (same code as the
insert handler: factor one static helper used by both). Test `test-bulk-update-delimited-inline`: multi-row
inline with `\n`, tab delimiter, default delimiter, partial cells, missing key skipped, multi-char
delimiter rejected.
**T5 strict patches.** `typed_row.c/.h`: `typed_update_json_alloc_ex(ts,old,json,flags,out,len,err,cap)` calling
`prepare_json` with `TYPED_PREP_STRICT`; `typed_bulk_insert.c` `bulk_value` update JSON branch uses it
with an error buffer and stores the text on the row (`bulk_set_errtext`); `bulk_update_response` prints
the stored constructor text for `W_CTOR` rows instead of the generic string (other causes keep today's
texts). Tests: unknown/removed field and NOT NULL violation texts in `test-bulk-update-request-shape`.
**T6 criteria update and per-record `if` refusal text.** `cmd_bulk_update` and the `typed_bulk_command`
`ENOTSUP` path: replace `packed criteria updates await query integration` / `packed bulk conditions
await integration` with the explicit texts from the decision row (update `test-packed-bulk-update-
criteria-refused` and any test asserting the old strings).
**T7 docs.** `bulk.md` (dry_run for every form and reply shapes, `limit` rule, selector conflicts, unknown
fields, criteria update and per-record `if` unsupported with their texts, key-list `keys` must be an
array), `error-codes.md`, `changelog.md` (breaking entries), audit index rows.

## Review ledger

(empty)
