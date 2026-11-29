# Slice 3 fixes: bulk-delete / bulk-update audit findings (plan)

Status: DRAFT, converged (round 2: 0 blockers, 0 silent-damage majors; its clarity items are folded in the
"Round 2 amendments" section, which is binding and overrides earlier text). Awaiting human approval; one
decision is `NEEDS YOU`. Branch `fix/bulk-delete-update-audit-slice3`.
Findings: `2026-11-29-audit-bulk-delete-update.md` (AUD-P3-18..31).

## Brief

**Problem and root cause.** The bulk write modes that remove or patch existing records predate the
single-write and bulk-insert hardening and diverge from it:
(1) `cmd_bulk_delete_criteria` never calls `validate_criteria_tree_fields` (which `cmd_find` runs), so a
typo'd field with `not_exists` matches and deletes everything; (2) the `server.c` handlers forward
`dry_run` and `if` only on the criteria branches, so key-list delete, per-key update and delimited update
write for real and a top-level `if` next to `keys`/`records` is ignored; (3) `limit` is `atoi`'d
(negative/garbage = unlimited); (4) the inline `data` of `bulk-update-delimited` is read with
`json_obj_strdup_raw` (quotes and escapes kept), so every inline row misses its key; (5) per-key patches
use the lenient constructor, and rows rejected at parse are counted as plain `skipped`; (6) the key-list
parser skips non-string elements and keeps scanning (so `[{"key":"a"}]` deletes `key` and `a`), replies
nothing for `[]`, treats a non-array as a file body, and counts duplicates twice; (7) key-list delete and
criteria delete treat stored keys as C strings (`strlen`, text hashing), so they cannot delete on
`auto_key` objects (wire keys are never normalised; 8-byte seq keys contain 0x00 and uuid keys sometimes do).

**Logical flow.**
1. Criteria bulk-delete validates fields exactly like `find`.
2. One request-validation helper for the three handlers: strict `limit`, selector conflicts, stray
   `if`/`value`, element validation of the key list.
3. `dry_run` for key-list delete, per-key update (inline + file) and delimited update; same parse and
   validation as live, OLD read without the write lock, nothing staged.
4. Inline delimited update decodes `data` and `delimiter` exactly like bulk-insert-delimited.
5. Per-key patches use the strict constructor; every parse-time rejection is a reported row error.
6. Key-list delete: wire keys normalised for `auto_key` objects, length-aware keys end to end, deduped.
7. Docs and changelog.

**Decisions made.** (`DEFAULT (user)` = the human chose it on 2026-11-29; they may still override.)

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| `dry_run` for key-list delete, per-key update (inline + file) and delimited update | reject the flag | user | DEFAULT (user) |
| Criteria field names validated like `find` in every bulk form that takes `criteria` | leave | user: same behaviour across modes | DEFAULT (user) |
| Unknown/removed field names in per-key update patches rejected per row, like insert/delete | ignore | user | DEFAULT (user) |
| Criteria-driven `bulk-update` and array-form per-record `if` stay unsupported on packed objects: docs corrected, explicit refusal texts | implement both (large: criteria scan + per-record typed update + index delta + CAS under window locks) | not answered yet by the human | NEEDS YOU |
| `limit`: absent = unlimited (as today and as the CLI labels it, `0 = all`, never `GLOBAL_LIMIT`); a JSON integer or a digit-only string in `[0, INT_MAX]` is accepted (`5` and `"5"` are the same after reading, intended); anything else (negative, fractional, exponent, `null`, `true`, blank, overflow) is `invalid limit`; rejected when no `criteria` is present | keep atoi | silent unlimited delete on bad input | DEFAULT |
| Selector conflicts are request errors `conflicting selectors`: `criteria` with `keys`/`file`/`records`/`data`, `keys` with `file`, `records` with `file`, `data` with `file`; a present member counts even when `null`; `if` and `value`/`limit` without `criteria` are `unexpected member 'if'` etc. | criteria wins silently | silent ignore of caller input | DEFAULT |
| Key list elements must all be JSON strings; otherwise `{"error":"invalid key"}` and nothing is deleted (inline `keys` and the JSON array file). The newline-separated `file` form stays (documented) | tolerate | non-string elements delete other records | DEFAULT |
| `keys` given inline must be a JSON array (`keys must be an array`) | parse as newline text | silent no-op | DEFAULT |
| Key-list delete: wire keys on `auto_key` objects normalised with the same decoder as get-multi/bulk-insert; keys carried with lengths (no `strlen`) through key-list and criteria delete workers; duplicate keys deleted/counted once | leave | key-list delete is dead on auto-key objects; seq/uuid keys truncated | DEFAULT |
| Key-list `dry_run` reply `{"matched":N,"deleted":0,"skipped":M,"dry_run":true}` (N distinct existing keys, M absent); a `slotcask_exists` storage error is a whole-request `{"error":"storage read failed"}`, exit code 1; live reply stays `{"deleted":N}` (distinct keys actually deleted) | `would_delete` names | matches the criteria dry-run shape | DEFAULT |
| Per-key / delimited update: parse-time rejections (missing/invalid/over-long key, non-object value, old `id`/`data` shape, extra cells) become reported row errors in the existing `errors:[{key,error}]` array (key `null` when none), counted in `skipped` as today for compatibility; dry run replies `{"dry_run":true,"matched":N,"would_update":U,"skipped":S[,"errors":[...]]}` (`matched` = rows parsed, as live; `skipped` = parse-time rejects + keys not found), exit code 1 when `errors` is non-empty | grouped `error_groups` like bulk-insert | keeps the documented array compatible | DEFAULT (override if you want insert-style `errors` count + `error_groups` here too) |
| Error text from constructors is JSON-escaped when printed (`bulk_quote`) | print raw | field names are caller-controlled | DEFAULT |
| Empty criteria (`[]`/`{}`) on bulk-delete already answers `Missing criteria` and deletes nothing (probe D9); keep | allow | safe | DEFAULT |

**Blast radius.** Wire (breaking): requests that used to "work" now error (`conflicting selectors`,
`unexpected member`, `invalid limit`, `keys must be an array`, non-string key element, unknown criteria
field, unknown field in a patch); `dry_run` on three forms stops writing; a top-level `if` now applies
(or errors) instead of being ignored; inline `bulk-update-delimited` starts working and its `delimiter`
semantics change for the file form too (`"||"` was silently `|`, `"\\t"` was a backslash). Key-list and
criteria delete start working on auto-key objects. Consumers: text protocol `bulk-delete\tobj\tfile`
(`server.c`, `cmd_bulk_delete`: unchanged file semantics), `src/cli/` (bulk menus; the CLI builds
`"delimiter":"%c"` without escaping a typed `\` or `"`: pre-existing, noted), tests pinning old strings
(named in tasks). No on-disk change.

**Test strategy.** One red-first test per finding; full suite `--jobs 8`; ASan+UBSan and TSan once at
the end (touches parallel bulk paths, adds no locks).

**Out of scope.** Engine workers/windows/markers beyond the key-length change; implementing criteria
update (pending decision); auth/caps under load; the macOS CI hang (deferred to the pre-release workflow pass).

**Review log.** Round 1 (Opus blind): 0 blockers, 10 majors, ~10 minors, folded here. Round 2 (Opus, blind delta): 0 blockers, 0 silent-damage majors, 3 clarity majors + minors, see amendments.

## Plan

Execution rules: branch `fix/bulk-delete-update-audit-slice3`, tasks in order, uncommitted until review;
build `SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run <case>` then `run-all --jobs 8`. If the
code differs from a task's description write `PLAN_NOTES.md` and halt; if a decision is not covered, stop
and ask. Each task: failing test first, prove red by reverting, then green. Tests pinning old behaviour are
updated with the reason recorded; none deleted or loosened silently.

**T1 criteria validation.** `query_bulk.c` `cmd_bulk_delete_criteria`: after `init_field_schema`, before
`compile_criteria_tree_checked`, call `validate_criteria_tree_fields(tree, fs.ts, verr, sizeof verr)` and
reply `{"error":"<verr>"}` exactly as `cmd_find` does (nothing deleted; free what was allocated).
`cmd_bulk_update`: replicate the parse then validate then refuse order (parse error `bad criteria: …`,
then unknown field, then the refusal of T6); server.c's `Missing value` check still runs first. Test
`test-bulk-delete-criteria-validation`: unknown field with `not_exists`/`neq`/`not_in`/`eq` (object
unchanged each time), an escaped quote in a criteria field name (reply is valid JSON), a valid criteria
still deletes.
**T2 request validation.** `server.c`: one static helper `bulk_req_check(req, mode_kind, &limit)` used by the
three handlers: strict `limit` (above), selector conflicts, stray `if`/`value`/`limit`. In `bulk_delete_run`
(query_bulk.c) add a `source` parameter (inline string vs file): inline requires a JSON array and every
element a string (error `invalid key`, nothing deleted); the file form keeps both the JSON array
(elements must be strings too) and the newline form. `key_count==0` replies `{"deleted":0}` (dry shape when
dry); a failed `malloc`/`realloc` replies `{"error":"out of memory"}` and an unreadable file replies
`{"error":"cannot read file"}` (today stderr only / false `deleted:0`). Duplicate keys are removed
(sort by (length, bytes) + unique) before counting. Tests `test-bulk-delete-request-shape`: limit forms
(`-1`, `"abc"`, `"5"`, `5`, `0`, absent, 2^31, `5.0`, `null`), keys string, `keys:null`, keys+criteria,
keys+file, `[{"key":"a"}]` and `[["a"]]` (nothing deleted, `invalid key`), `[1]`, empty array, duplicates
(exact `deleted`, count and orphaned), top-level `if`/`value`; `test-bulk-update-request-shape`
(limit/`if`/`value` stray, criteria+records, records+file).
**T3 dry run.**
- Key-list delete: `cmd_bulk_delete_ex`/`cmd_bulk_delete_string_ex(…, dry)` (originals call with 0, so the
  text-protocol caller and tests keep compiling); `bulk_delete_run(…, dry)`: after normalise+dedupe, test
  each key with `slotcask_exists` (-1 → whole-request error `storage read failed`), reply the dry shape, run
  no deletion machinery.
- Per-key update: `typed_bulk_update_command_ex`/`typed_bulk_update_source_ex(…, dry)` (originals wrap with 0;
  `test_typed_bulk_update.c` keeps calling them). `typed_bulk_command` (typed_bulk_insert.c) gains a SEPARATE
  update dry branch (the insert dry branch stays untouched): after parse, duplicate check and normalise,
  for each row `slotcask_exists` (-1 → whole-request `storage read failed`; 0 → missing key, counted
  `skipped`), `slotcask_get_ex` for OLD, `bulk_value` with `BulkCell{r,delimiter,update=1,dry=1}`, count
  `would_update`, collect per-row errors, free per-row buffers and release `charged`, stage nothing. The
  `!b.count` early return emits the dry shape when `dry`. `typed_bulk_command` is the single place for the
  inline, file and delimited forms (`format` 0/1), so one branch covers all three.
- `server.c` handlers read `dry_run` for `bulk-delete` keys/file, `bulk-update` records/file and
  `bulk-update-delimited`; criteria update keeps the refusal. A dry run on a bmfix-disabled object stays
  refused by the write gate (documented).
Tests `test-bulk-delete-dry-run`, `test-bulk-update-dry-run` (inline dict + array records, file, delimited
file + inline): reply counts, nothing written (get, count, `size` after warming every shard with an
`exists`, indexed `find`), the same request without `dry_run` yields exactly the predicted counts, row
errors reported, storage-error path not testable (documented).
**T4 inline delimited update decoding.** `server.c` `bulk-update-delimited`: `data` via
`json_obj_strdup_unescaped` (length-aware; a decode failure is `{"error":"invalid data"}`, never a fall-through
to `file`), `delimiter` JSON-decoded, exactly one byte, `""`/absent = `,`, else `{"error":"delimiter must
be a single character"}`: factor ONE static helper shared with the `bulk-insert-delimited` handler (which gets
the same `invalid data` fix). Applies to the file form's `delimiter` too. Test
`test-bulk-update-delimited-inline`: multi-row inline with `\n`, tab delimiter, default delimiter, partial
cells, missing key skipped, multi-char delimiter rejected, undecodable data.
**T5 strict patches and reported row errors.** `typed_row.c/.h`: `typed_update_json_alloc_ex(ts,old,json,flags,out,len,err,cap)`
(flags `TYPED_PREP_STRICT`; the old function stays a lenient wrapper). `typed_bulk_insert.c`: `bulk_value`
update JSON branch uses it with the `eb` buffer and stores the text (`bulk_set_errtext`, `W_CTOR`);
`bulk_update_response` prints the stored text through `bulk_quote` for `W_CTOR` rows (constructor text wins
over an errno mapping; other causes keep today's fixed texts; note: rows rejected by the ordered-index
limit now report their own text in update mode too). `bulk_reject` in update mode records the row in the
`errors` array (cause text from `bulk_why_text`, key escaped or `null`) while still incrementing `skipped`;
`bulk_delimited`/`bulk_value` update branch reject cells beyond the schema (`row has too many cells`).
Tests (in `test-bulk-update-request-shape`): unknown/removed field text with a quote in the name
(valid JSON reply), NOT NULL text, `{"key":"k","data":{}}`, dict `{"k":5}`, missing `key` member, extra
cells; update `test_not_null_updates_packed.c` (asserts the old generic `invalid packed update`).
**T6 refusal texts.** `cmd_bulk_update` and the update-with-`if` path: replace `packed criteria updates await
query integration` / `packed bulk conditions await integration` with `bulk-update with criteria is not
supported on this object layout` / `per-record if is not supported on this object layout`. Key the
second text to the update+`if` cause with a flag set in `bulk_json` (not to any `ENOTSUP` errno on the
shared `fail:` label). Update `test-packed-bulk-update-criteria-refused`, comments in
`test_bulk_update_json_packed.c`/`test_cas_tree_if_packed.c`, and any assertion on the old strings.
**T7 auto-key keys in delete.** `query_bulk.c`: key-list delete normalises wire keys for `auto_key` objects
(`auto_key_normalize`-equivalent used by `get-multi`/`bulk-insert`; an unparseable key is `invalid key`) and
carries keys as (pointer, length) through `bulk_delete_run`, `BulkDelShardWork`, `bulk_del_shard_worker_v2`;
criteria delete: `BulkCriteriaCtx.keys` gains a parallel length array filled by `bulk_criteria_scan_cb` /
`bulk_delete_phase1_indexed`, and phase 2 (`compute_hash_raw`, worker key arrays,
`BulkDelCritShardWork`) uses the length. The executor greps every `strlen(` over a key in these paths,
records the list in PLAN_NOTES and halts if a consumer outside query_bulk.c depends on NUL-terminated keys.
Tests `test-bulk-delete-auto-key`: uuid and seq objects, key list (wire spellings, duplicate spelling
variants such as upper/lower case uuid dedupe to one), criteria delete including a seq key (0x00 in its
bytes) and many uuid keys; counts and `find` agree afterwards.
**T8 docs.** `bulk.md` (dry_run for every form and reply shapes, `limit` rule, selector conflicts, stray
`if`/`value`, key list must be an array of strings, newline file form, unknown fields, criteria update and
per-record `if` unsupported with their texts, auto-key keys), `docs/concepts/ordinary-type-integration.md` (quotes
the old refusal text), `error-codes.md`, `changelog.md` (breaking entries), audit index rows.

## Review ledger

Round 1 (Opus, blind): 0 blockers, 10 majors. Silent-damage: non-string key elements delete other records
(T2), top-level `if` ignored on non-criteria forms (T2), parse-time rejects counted as `skipped` in update
(T5), constructor text must be JSON-escaped (T5), auto-key keys not normalised / `strlen` on binary keys
(T7, probes A2/S1/S2). Clarity: `limit` rule and overflow (decision row), key-list dry-run error channel
and per-key dry-run branch details (T3), home of the `keys`-must-be-array check (T2 `source` parameter),
incomplete list of pinned tests (T5, T6, T8). Minors folded: `cmd_bulk_update` parse order (T1),
selector-conflict matrix, T4 decode failure, delimiter semantics in blast radius, `bulk_delete_run` OOM and
unreadable-file replies, bmfix note, text precedence, newline file form documented.
Round 2 (Opus, blind delta): 0 blockers, 0 silent-damage majors, 3 clarity majors + minors, see amendments.

## Round 2 amendments (binding)

- **A1 (T5, update reject storage and exit code).** `BulkRows` gains a bounded update-reject list
  `BulkUpdReject{size_t ordinal; char *key; const char *why_text}` charged to `b->memory` (copy of the key,
  `bulk_quote`-escaped at print time, `null` when there is none), appended by `bulk_reject` in update mode
  (which still does `skipped++`). `bulk_update_response` prints the `errors` array as the union of these
  parse-time rejects and the engine-time `b->rows[i].error` rows, ordered by input ordinal (engine rows use
  their `ordinal`). Exit code, live and dry: non-zero whenever the printed `errors` array is non-empty or the
  request failed globally.
- **A2 (T5, extra cells and texts).** Extra cells in positional update are rejected in `bulk_value`'s update
  branch (it has the `TypedSchema`) with `why=W_MANY`, `r->error=EINVAL`; such rows are NOT counted in
  `skipped` (engine-time errors never are today). `bulk_update_response` prints `bulk_why_text[why]` for every
  row with `why != W_NONE` and `why != W_CTOR`, the stored `errtext` for `W_CTOR`, and today's errno texts
  otherwise. The delimited update branch (`typed_update_alloc`) also gets an `eb` buffer, sets `W_CTOR` and
  stores the text, so NOT NULL / bad-scalar texts are field-specific for delimited rows too. Key-only
  delimited update lines stay skipped (`test_typed_bulk_update.c:146` keeps asserting it). Rejecting extra
  cells is breaking (trailing-delimiter CSVs used to work): add it to the blast radius and changelog.
- **A3 (T7 naming, overrides the halt rule).** Edits are expected in `query.c` `bulk_criteria_indexed_cb` (the
  indexed-path key producer: `memcpy` + NUL + `realloc` of `bc->keys`) and `query_bulk.c`
  `bulk_criteria_scan_cb` (`xrealloc_or_free`); the halt rule applies only to NUL-dependent consumers
  OTHER than these producers. `BulkCriteriaCtx` (query_internal.h): append `size_t *klens;` as the LAST field
  and build the context in `cmd_bulk_delete_criteria` with a designated initializer; both producers grow
  `keys` and `klens` in step, charge `sizeof(char*)+sizeof(size_t)+klen+1` per key to the budget, and fix the
  pre-existing leak in `xrealloc_or_free`; `klens` is freed on every exit of `cmd_bulk_delete_criteria`
  (predicate error, timeout, budget, dry, `!sdb || matched==0`, the three OOM exits, normal end). Complete
  `strlen`/NUL list to convert: `bulk_delete_run` (`compute_hash_raw(keys[i],strlen…)`),
  `bulk_del_shard_worker_v2` (`batch[ki].klen=strlen…`), `cmd_bulk_delete_criteria` phase 2
  (`compute_hash_raw(ctx.keys[i],strlen…)`), `bulk_del_crit_shard_worker` (`batch[i].klen=strlen…`);
  `BulkDelShardWork.keys` and `BulkDelCritShardWork.keys` gain length arrays. Already length-aware (no change):
  `v2_bulk_del_apply_window`, `v2_bulk_del_crit_apply_window`, `v2_bulk_del_crit_prepare_window`,
  `v2_bulk_del_crit_pre_commit_bulk`, `make_index_diff_arg`, `SlotcaskBulkRec`.
- **A4 (ordering, helper, newline form).** The auto-key normalisation of T7 runs BEFORE T2's dedupe (so upper-
  and lower-case uuid spellings merge); it applies to the newline `file` form too. query_bulk.c gets its own
  helper (`bulk_key_to_storage(sc, text, len, out, &outlen)`, no `OUT`, caller replies `invalid key`); it
  does not reuse server.c's static `auto_key_normalize`.
- **A5 (T1).** Print the field-validation error through `bulk_quote`-style escaping (or an escaping helper) so a
  long or quoted field name cannot produce invalid JSON; add a test with a 300-byte field name.
  `cmd_bulk_update` with empty criteria `[]`/`{}` answers `Missing criteria`, like delete.
- **A6 (T4).** `data` must be a JSON string (use `json_obj_get` for presence and type): a non-string `data`
  (`5`, `null`, array) is `{"error":"invalid data"}`; absence falls through to `file`; `json_obj_strdup_unescaped`
  failure (NULL) with `data` present is `invalid data`, never a fall-through.
- **A7 (T2 matrix).** Complete matrix (anything else present => `unexpected member '<name>'`):
  `bulk-delete` criteria form allows `criteria`, `if`, `limit`, `dry_run`; key form allows `keys` XOR `file`, `dry_run`.
  `bulk-update` criteria form allows `criteria`, `value`, `if`, `limit`, `dry_run`; per-key form allows `records` XOR
  `file`, `dry_run`. `bulk-update-delimited` allows `data` XOR `file`, `delimiter`, `dry_run`. `bulk_req_check`
  runs before server.c's `Missing value` check. `data` alone on bulk-delete/bulk-update is `unexpected member`.
- **A8 (blast radius and docs).** `cmd_bulk_delete` callers (including the text protocol `bulk-delete\tobj\tfile`)
  also get: an error for non-string elements in a JSON-array file, a reply for an empty file (today none),
  `cannot read file`, and deduped `deleted` counts. T3 documents that a key longer than `max_key` is simply
  not found (no error) in the dry run, as live. Adjust the comment in `test_computed_update_packed.c`.

