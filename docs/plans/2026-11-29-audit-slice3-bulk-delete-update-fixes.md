# Slice 3 fixes: bulk-delete / bulk-update audit findings (plan)

Status: DRAFT, converged (round 2: 0 blockers, 0 silent-damage majors; its clarity items are folded in the
"Round 2 amendments" section, which is binding and overrides earlier text). Human decided 2026-11-29: IMPLEMENT criteria-driven bulk-update and per-record `if` (amendment A9 replaces T6; the refusal-text approach is withdrawn). Amendment A9 needs a blind delta review round before execution. Branch `fix/bulk-delete-update-audit-slice3`.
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
| Criteria-driven `bulk-update` and array-form per-record `if` are IMPLEMENTED on packed objects (A9); nothing is removed or refused | docs-only fix | human decision 2026-11-29 | DEFAULT (user) |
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

**Out of scope.** Engine workers/windows/markers beyond the key-length change; auth/caps under load; the macOS CI hang (deferred to the pre-release workflow pass).

**Review log.** Round 1 (Opus blind): 0 blockers, 10 majors, ~10 minors, folded here. Round 2 (Opus, blind delta): 0 blockers, 0 silent-damage majors, 3 clarity majors + minors, see amendments. Round 3 (Opus, A9): 0 blockers, 1 silent-damage major (race test), 4 clarity majors, ~10 minors, folded in A10.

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
then unknown field, then `value must be an object`, then `invalid if condition`; A10 fixes this order); server.c's `Missing value` check still runs first. Test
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
  `bulk-update-delimited`; criteria update (A9) reads `dry_run` too. A dry run on a bmfix-disabled object stays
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
**T6 (WITHDRAWN, replaced by A9; do not add refusal texts).** `cmd_bulk_update` and the update-with-`if` path: replace `packed criteria updates await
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
per-record `if` (supported, A9/A10: reply shapes, `limit` order, memory/chunking), auto-key keys), `docs/concepts/ordinary-type-integration.md` (quotes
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


## Amendment A9 (binding; replaces T6): implement criteria update and per-record `if`

Nothing is removed. Both documented forms work on packed objects, sharing the existing update pipeline
(`typed_bulk_command`, update mode).

- **Phase 1 (matching).** Factor the match collection of `cmd_bulk_delete_criteria` (parse, T1 validation,
  compile, `bulk_delete_phase1_indexed` else `scan_dispatch`, predicate-error / timeout / budget replies, `limit`)
  into one static helper used by delete and update, so both behave identically (including T7 key lengths).
  `cmd_bulk_update(criteria, value, if, limit, dry)`: `value` must be a JSON object (`value must be an object`),
  `if` via `cas_prepare_tree(allow_empty=1)` (`invalid if condition`), empty criteria `Missing criteria`.
- **Phase 2 (patch).** New `typed_bulk_update_matched(root,object,sc,ts,keys,klens,n,patch,crit,crit_fs,cas,cas_fs,dry)`
  in typed_bulk_insert.c. Split `typed_bulk_command` into a parse stage and a shared run stage (normalize/dedupe,
  dry branch, engine, response); the matched form builds `BulkRow`s straight from the key array (stored key bytes,
  so `bulk_normalize` skips auto-key text parsing via a `stored_keys` flag; keys are already unique). The shared
  patch lives once in `BulkShared.patch` (rows keep `json==NULL`; `bulk_value` reads `r->json?r->json:x->patch`;
  `bulk_free` never frees it). The patch goes through the strict constructor, so unknown fields, NOT NULL
  violations and `$incr/$copy` behave exactly as in per-key update.
- **Re-verify under the kf lock.** `BulkShared` gains `crit`, `crit_fs`, `cas`, `cas_fs` (shared, read-only, same
  pattern as the delete workers). In `bulk_value`'s update branch, after OLD is typed-opened and before the
  constructor: `criteria_match_tree_checked(old, ...)` then the `if` trees via `cas_match_tree_checked`; an
  evaluation error is a row error (`r->error`, `W_CTOR` text `typed condition evaluation failed`); a non-match
  returns non-zero with `r->error==0`, which the engine records as `status -2` and the response counts as
  `skipped` (verified in slotcask.c: value_compute != 0 gives -2). The executor confirms
  `typed_bulk_index_compute` propagates a non-zero return with no error set; if not, halt per the plan rules.
- **Per-record `if` (array form).** `bulk_json` update branch: replace the `ENOTSUP` failure by compiling the row's
  `if` array with `cas_prepare_tree`; a compile failure is a reported row error (`invalid if condition`, key kept);
  the compiled tree is owned by the row (`BulkRow.cas`, freed in `bulk_free`) and evaluated in `bulk_value`
  with the shared `cas_fs`. A top-level `if` next to `records`/`file` (A7 matrix: now allowed there) is compiled
  once into `BulkShared.cas` and ANDed with the row's own `if`. Delimited update and key-list delete take no `if`
  (`unexpected member 'if'`).
- **Dry run and replies.** Criteria update dry run flows through the update dry branch (T3): phase 1 + OLD read +
  constructors + re-verify, reply `{"dry_run":true,"matched":N,"would_update":U,"skipped":S[,"errors":[...]]}`;
  live reply `{"matched":N,"updated":U,"skipped":S[,"errors":[...]]}`; exit code 1 if `errors` is non-empty.
  `limit` applies in phase 1 (first N matches), as for delete.
- **Memory.** Phase 1 key buffer and the update row array are each bounded by `QUERY_BUFFER_MB`; the executor
  frees the phase-1 buffer as soon as rows own copies (worst case 2x briefly; documented in limits.md).
- **Tests (red first).** `test-bulk-update-criteria`: eq / range / indexed field criteria update (indexes agree via
  `find` afterwards), `limit`, `dry_run` (nothing written, counts equal live run), top-level `if`, empty criteria,
  unknown criteria field, `value` not an object, unknown field in `value`, `$incr`, auto-key uuid and seq objects,
  patch violating NOT NULL (row errors listed), 0 matches. `test-bulk-update-record-if`: per-record `if` pass/fail
  (skipped counted), invalid `if` (row error, others proceed), `if` + top-level `if` AND, concurrent change between
  phase 1 and phase 2 (record changed to no longer match is skipped; create via a hook-free test by running
  update twice in sequence with a criteria that the first run invalidates). Update `test-packed-bulk-update-
  criteria-refused` (rename to a positive test), the comments in `test_bulk_update_json_packed.c` /
  `test_cas_tree_if_packed.c`, and `docs` (bulk.md becomes accurate as written; add reply shapes, error texts,
  `limit`, memory note; `ordinary-type-integration.md`, `error-codes.md`, changelog entry "criteria bulk-update and
  per-record `if` now work on packed objects"; audit index AUD-PACKED-BULKUPDATE closed).

## Amendment A10 (binding; round 3 findings on A9)

- **Brief/matrix consistency.** A7's matrix is amended: the per-key `bulk-update` form allows `records` XOR `file`,
  `dry_run` and `if` (top-level). `test-bulk-update-request-shape` drops "`if` stray" for the per-key form (it stays
  stray for key-list delete, delimited update, and criteria-less `value`/`limit`). Blast radius adds: criteria
  update and `if` now WRITE where they used to refuse; new `_ex` signatures below.
- **M1 race test.** Test the re-check directly: call `typed_bulk_update_matched` with keys whose stored record does
  not match `crit` (and one whose `if` fails): expect `skipped`, record unchanged. Prove red by disabling the
  re-check, then restore. The two-sequential-runs test stays only as a smoke test.
- **M2 dry branch.** The update dry branch treats `vrc!=0 && r->error==0 && r->why==0` as `skipped++` (no error
  entry), never as an error (do not copy the insert branch). On a non-match `bulk_value` releases `r->charged`, frees
  `r->owned`, and leaves `rec->value` untouched.
- **M3 memory (DEFAULT, no refusal).** Rows are processed in chunks: the matched key array is split into chunks
  whose row metadata plus worst-case NEW record reservation fit half of `QUERY_BUFFER_MB`; each chunk is its own
  engine request, its rows (incl. `r->owned`) freed before the next. Replies aggregate `matched/updated/skipped/errors`
  over chunks (errors array capped, see M4); a failed chunk stops the loop and the reply states `error` with the
  counts so far (`"error":"bulk update failed; outcome may be partial"`, as today). limits.md documents the bound. A
  single record that cannot fit one chunk is a row error as today.
- **M4 patch validation.** Before phase 1, validate `value` once: it must be an object, field names must exist and not
  be removed, `$incr/$copy` shape is checked with the strict constructor against an empty-defaults dummy where
  possible; failure is a whole-request error (same text the per-key form gives) with nothing matched. Checks needing
  OLD (NOT NULL, overflow) stay per row. The criteria-form `errors` array lists at most 100 entries, then
  `"errors_more":N`; `errors` count is exact. Zero matches with a valid patch = `matched:0`.
- **M5 plumbing.** New `_ex` variants with an `if_json` (raw top-level `if`, NULL = none): `cmd_bulk_update_json_ex`,
  `cmd_bulk_update_json_string_ex` (types.h, query_bulk.c), `typed_bulk_update_source_ex`,
  `typed_bulk_update_command_ex` (typed_bulk_insert.h/.c); originals wrap with NULL so `test_typed_bulk_update.c`
  keeps compiling. `typed_bulk_command` gains a request-options struct (`BulkOpts{ if_not_exists, update, dry,
  if_json, matched mode }`) instead of more int parameters. `bulk_json` receives the `TypedSchema*` and a
  `FieldSchema*` (created once in the parse stage with `init_field_schema`, owned by the request); each row `if` is
  copied to a NUL-terminated buffer before `cas_prepare_tree`.
- **Minors folded.** (1) `bulk_value` computes `source` and branch selection from ONE `effective_patch` variable.
  (2) Per-row CAS trees and top-level trees are counted by a fixed per-tree charge to `b->memory`. (3) `bulk_json`:
  `if` may precede `key`, so the row error is decided at object end; a duplicate `if` frees the earlier tree;
  `bulk_add` takes the `cas` pointer and frees it on reject; the error goes through A1's reject list.
  (4) matched rows get `ordinal=i`. (5) rows take ownership of the phase-1 key pointers (no copy);
  `bulk_normalize`'s stored-keys path still sets shard/`r->memory` and keeps the EEXIST check as an assertion.
  (6) the deadline covers matching only; documented. (7) `limit` selects an arbitrary N in scan order; documented.
  (8) stale text edited (done above). (9) restore the dropped criteria/`if` blocks in `test_bulk_cas_packed.c`,
  and update comments in `test_not_null_updates_packed.c`, `test_regex_packed.c`, `test_or_logic_packed.c`.
  (10) `cmd_bulk_update` error order: `bad criteria`, `Missing criteria`, unknown criteria field, `invalid criteria
  value`, `value must be an object`/patch validation, `invalid if condition`.

## Amendment A11 (binding; round 4 findings on A9/A10; round cap reached)

- **Pending chunk.** A chunk whose engine request reports durability pending stops the loop and the reply is
  `{"error":"durability outcome pending; do not retry blindly"}` plus `"completed":{"matched":..,"updated":..,"skipped":..}`
  for earlier (final) chunks; the pending chunk's rows are never counted. Any other chunk failure stops the loop and
  replies with the counts so far, `"not_attempted":K` (matched keys never sent), and
  `"error":"bulk update failed; outcome may be partial"`. `matched` = phase-1 N, so
  `updated+skipped+errors+not_attempted = matched` on every reply. Exit code 1.
- **Chunk sizing.** Phase 1 records each match's stored value length next to `klens` (`hdr->value_len` in
  `bulk_criteria_scan_cb`, fetched vlen in `bulk_criteria_indexed_cb`). Chunks are sized from the real
  `8*(base+vlen)+4096` per row plus row metadata, index-bridge bytes and per-shard input arrays, up to half
  `QUERY_BUFFER_MB`. Keys are sorted by shard before chunking. A record that grew between phases falls back to
  the ordinary per-row `out of memory` error. A single record too large for one chunk is a row error only when its
  real size exceeds the budget (never an estimate from `max_value`).
- **Duplicates.** One sort+unique over the whole matched array before chunking (scan path included).
- **Ownership.** `cmd_bulk_update` runs the chunk loop and owns `keys/klens/vlens`; `typed_bulk_update_matched`
  handles ONE chunk, copies nothing it does not need, and never frees caller arrays (rows reference slices;
  `bulk_free` skips them via a `borrowed_key` flag). It takes the optional `borrowed SlotcaskDb*` like the other
  entry points. The phase-1 buffer stays alive for the whole loop (peak ~1.5x, sustained; limits.md says so,
  replacing the "2x briefly" wording).
- **Patch validation (replaces M4's dummy-OLD wording).** A dedicated OLD-free validator `typed_update_patch_check`
  checks: the value is a JSON object; every member names an existing, non-removed field; member values are
  well-formed JSON scalars/null. NOT NULL, NULL target, overflow and scalar decode errors stay per row.
  Whole-request error on failure, nothing matched. `errors` array cap 100 entries across all chunks, exact count in
  `"error_count":N`, remainder `"errors_more":N`.
- **Computed patches (`$incr`/`$copy`): NEEDS YOU.** Per-key bulk update rejects them today (cas.md:189; single
  `update` only). DEFAULT: criteria update behaves the same (a patch containing `$incr`/`$copy` is the
  whole-request error `computed updates are not supported in bulk-update`; every other behaviour of the form is
  implemented). Reason: a chunked mass `$incr` is not safe to retry after a partial failure. The `$incr` bullet in
  A9's test list becomes this rejection test. Override = support computed patches via
  `typed_update_computed_alloc_ex` with retry guidance in bulk.md.
- **Edge cases.** `if:[]` (per-record or top-level) is a vacuous pass (`cas_err[0]=0` before the call; only a
  non-empty `cas_err` is `invalid if condition`). Per-key form has `crit==NULL`: the criteria re-check is skipped.
- **Tests added.** M1 also on an indexed object (index entry unchanged for the skipped key); chunking test with a
  small `QUERY_BUFFER_MB` in an isolated daemon (>= 2 chunks, combined counts, indexes agree, the identity
  `updated+skipped+errors+not_attempted = matched`); pending/failed-chunk replies documented as not testable
  without fault injection (reply builder unit-tested directly).

## Amendment A12 (binding; human decision 2026-11-29; overrides the A11 computed-patch default)

`$incr` / `$copy` are SUPPORTED in every `bulk-update` form (criteria `value`, `records` dict/array, `file`), with
the single-update semantics of cas.md (exactly one operator, numeric types, exact scaling, overflow-checked, NULL
target/source rejected per row, `$copy` same type and non-computed source, evaluated from OLD under the kf lock, `if`
sees the pre-image, `auto_update` stamps after). Nothing is removed or refused.
- `bulk_value` update branch uses `typed_update_computed_alloc_ex` (the constructor `storage.c` uses for single
  update) when the patch contains a computed member; the strict literal path is used otherwise. Per-row failures
  (NULL target, overflow, bad `$copy` source) are reported row errors with the constructor text, not whole-request
  errors (rows are independent in bulk; single update stays whole-request).
- `typed_update_patch_check` (A11) additionally validates computed members OLD-free: exactly one of `$incr`/`$copy`,
  `$incr` literal is a JSON number, `$copy` names an existing non-removed sibling of matching type, target field is a
  supported numeric type; failures are whole-request errors before matching.
- The T5 `cas.md` sentence "bulk forms reject or skip the offending record" and the D8 note are updated to the new
  behaviour; `test_computed_update_packed.c`'s "dropped gap" comment and any assertion on the old rejection are
  converted to positive tests.
- Tests: criteria `$incr` (many records, indexed numeric field, index agrees), `$copy`, `$incr` with `if`
  (pre-image; non-matching skipped), NULL target row error while other rows update, overflow row error,
  per-key records form with `$incr`, dry run (counts, nothing written), duplicates-free retry note.
- Docs (bulk.md, cas.md): partial-failure retry guidance: a reply with `error` "outcome may be partial" plus
  `not_attempted` must not be retried blindly for computed patches (already-committed records would apply again);
  literal patches are idempotent and safe to retry.

## Amendment A13 (binding; human question 2026-11-29: retry must not redo finished work)

The database never retries or restarts by itself; a re-send is the client's. To make a resend touch only unfinished
records, a partial or failed bulk-update reply names them: `errors` already lists failed keys (per-row status is
exact for every non-pending record); add `"not_attempted_keys":[...]` (capped at 100, remainder in
`"not_attempted_more":N`) for keys never sent to the engine after a stopped chunk loop. The client retries by sending
just those keys with the same patch in the `records` form (computed patches included). A pending chunk
("durability outcome pending") is the one case with no per-record answer; it is completed exactly once by startup
forward-replay (replay re-applies the recorded NEW bytes, it does not re-evaluate `$incr`), so the client must wait
and re-read, never resend. bulk.md documents this recipe. Test: reply builder unit test for the capped key lists.
