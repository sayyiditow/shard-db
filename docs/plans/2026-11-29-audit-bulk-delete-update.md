# Phase 3 slice 3: bulk delete / bulk update (bulk-delete, bulk-update, bulk-update-delimited)

Status: FRONT-END PROBED AND FIXED on `fix/bulk-delete-update-audit-slice3` (plan 2026-11-29-audit-slice3-bulk-delete-update-fixes.md; uncommitted until review) (AUD-P3-18..31) (request parsing, validation, response shapes, dry_run, limit, `if`).
Engine chunk (`bulk_del_shard_worker_v2`, `bulk_del_crit_*` workers, `v2_bulk_del_*` windows,
`typed_bulk_update_command` commit path) NOT yet walked; Phase 2 area 1 covered K re-entry and
markers (`2026-11-25-audit-storage-k-reentry.md`, AUD-BULK-DEL-K). No source edits yet.
Probes: `audit-artifacts/AUD-P3-s3-probe.sh` … `-probe5.sh` (+ `.out`), throwaway
daemon, object `t` (`name:varchar:8`, `age:int:default=7` indexed, `req:varchar:8:not_null`).

## Feature checklist

- [x] bulk-delete: `keys` inline, `file` (JSON array and newline-separated), `criteria` (+ `limit`, `if`, `dry_run`)
- [x] bulk-update: criteria + `value` (`limit`, `if`, `dry_run`), `records` dict and array form, per-record `if`, `file`
- [x] bulk-update-delimited: inline `data`, `file`, `delimiter`, partial cells
- [x] response shapes and request-level errors
- [ ] engine workers, windows, markers, index maintenance under failure (engine chunk)
- [ ] auth gate, caps (`QUERY_BUFFER_MB`, `MAX_REQUEST_SIZE`) under real load, text protocol `bulk-delete`

## Findings (live-confirmed)

| ID | Sev | Finding |
|---|---|---|
| AUD-P3-18 | **major (data loss)** | `bulk-delete` by `criteria` does not validate field names (`find` answers `unknown field 'nofield' in criteria`). With an unknown/typo field and op `not_exists`, every record matches and **all 6 records were deleted** (`N1`). `neq`/`not_in`/`not_like` on an unknown field matched 0 (safe by luck). A typo plus a negative op must never be able to wipe the object. |
| AUD-P3-19 | **major (data loss)** | `dry_run:true` is ignored by `bulk-delete` with `keys`/`file` (`D1`: 2 keys deleted, count 6 -> 4), by `bulk-update` with `records`/`file` (`U3`: record changed) and by `bulk-update-delimited` (`F3`: record changed). `bulk.md` says bulk ops support `dry_run`; a client that adds the flag believes nothing is written. (Same class as bulk-insert, fixed in slice 2.) |
| AUD-P3-20 | **major (silent no-op)** | `bulk-update-delimited` with inline `data` never updates anything: `server.c` reads `data` with `json_obj_strdup_raw`, so the value still carries its JSON quotes and escapes (`"k6|inl6"` -> key `"k6`; a JSON `\n` stays two characters). Every inline row is reported `skipped` (`I1`, `L1`-`L5`). The `file` form works (`F1`, `F2`). Slice 2 fixed the identical bug for `bulk-insert-delimited` (`json_obj_strdup_unescaped`). `delimiter` is also taken raw (no JSON decoding, no length check). |
| AUD-P3-21 | major (docs vs behavior; product gap) | `bulk-update` with `criteria`+`value` answers `packed criteria updates await query integration` for every request (criteria update, `dry_run`, `limit`, empty/computed `value`); array-form per-record `if` fails the whole request with `packed bulk conditions await integration` (`U1`, `U6`, `U9`-`U13`). `bulk.md` documents both as working. This is AUD-PACKED-BULKUPDATE in the audit index. |
| AUD-P3-22 | major (silent) | `limit` is parsed with `atoi`: `limit:-1` and `limit:"abc"` become 0 = no limit, so a "defensive" limit silently deletes everything (`D5`, `D6`: 6/6 deleted). A non-numeric or negative `limit` must be an error. |
| AUD-P3-23 | minor (no reply) | `bulk-delete` with `keys:[]` returns an empty response (nothing written to the socket); `bulk_delete_run` returns on `key_count==0` without a reply (`D12`). Same class as AUD-P3-3. |
| AUD-P3-24 | minor | A `keys` value that is not an array (`"keys":"k1"`) is parsed as a newline-separated file body and answers `{"deleted":0}` (`D10`); when both `keys` and `criteria` are present, `criteria` wins and `keys` is silently ignored (`D11`). Both should be request errors. |
| AUD-P3-25 | minor | Duplicate keys in a key list inflate `deleted`: `["k1","k1"]` replies `{"deleted":2}` while one record was removed (count 6 -> 5, orphaned 1; `X1`). |
| AUD-P3-26 | minor | `bulk-update` records with an unknown field name in the patch answer `updated:1` and ignore the field (`U4`), like the typo-drop fixed for single writes (slice 1) and bulk insert (slice 2). A NOT NULL violation is reported as the generic `invalid packed update` (`U5`) instead of the field-specific message. `limit` is silently ignored on the `records`/`file` forms (`U8`; docs only promise it for criteria). |
| AUD-P3-27 | minor (docs) | Behaviour to document: criteria wins over `keys`/`records`; `bulk-delete` accepts a JSON array file or a newline-separated file (picked by a leading `[`); `bulk-update` per-key forms count missing keys as `skipped`. |

| AUD-P3-28 | **major (data loss)** | `bulk-delete` key-list parsing skips anything that is not a quoted string and keeps scanning, so non-string elements delete OTHER records: `keys:[{"key":"a"}]` deleted the records `key` and `a`; `[["a"]]` deleted `a` (`E1`, `E2`). Applies to the inline list and to a JSON array file. |
| AUD-P3-29 | **major (data loss)** | A top-level `if` is read only on the criteria branch: `{"keys":["k1"],"if":[...mismatch...]}` deleted `k1` anyway (`E3`), `{"records":{...},"if":[...]}` updated anyway (`E4`); a top-level `value` next to `records` is silently ignored (`E5`). |
| AUD-P3-30 | **major (functional + intermittent)** | Key-list `bulk-delete` cannot delete anything on `auto_key` objects: wire keys are hashed as text, never normalised to the stored 8/16-byte form (`A2`: `deleted:0` for uuid keys; `S2` for seq keys). Criteria `bulk-delete` NUL-terminates stored keys and later uses `strlen`, so an 8-byte BE seq key (which contains 0x00) is truncated: `{"matched":2,"deleted":0,"skipped":2}` (`S1`); uuid keys only fail when a random byte happens to be 0x00 (about 6% of keys), i.e. intermittently. `bulk-update` with wire keys works (`A3`). |
| AUD-P3-31 | major (silent) | `bulk-update` rows rejected at parse (no `key` member, old `id`/`data` member names, non-object `value`, over-long or invalid key) are counted as plain `skipped`, indistinguishable from "key not found" (`E6`, `E6b`). Positional update silently ignores cells beyond the schema. Bulk insert reports these as row errors. |

## Confirmed OK (live)

`bulk-delete` by key list (missing keys ignored), by criteria with `limit` (matched/deleted),
`if` (`matched 6, deleted 1, skipped 5`), `dry_run` on criteria (counts, nothing written), OR trees,
empty `criteria:[]` rejected (`Missing criteria`, nothing deleted), bad op / non-array criteria /
wrong-typed value rejected, invalid key escape rejected (`invalid key`), delete via an indexed
field leaves the index consistent (`find` agrees); `bulk-update` dict form (missing key skipped),
array form without `if`, duplicate keys rejected as a request error; `bulk-update-delimited` file form
(partial cells, key-only line skipped, missing key skipped) and default delimiter `,`.

## Not covered

Engine workers and windows under failure, markers, index maintenance with errors, auth, caps under
load, text protocol. Needs the engine chunk and fault-injection repros.

## Decisions needed before a fix plan

1. AUD-P3-21: implement criteria-driven `bulk-update` (and per-record `if`) for packed objects, or
   remove them from the docs and make every form fail with a clear permanent error? (Large feature vs doc fix.)
2. AUD-P3-19: implement `dry_run` for key-list delete, per-key update and delimited update (like
   slice 2's bulk-insert dry run), or reject the flag with an error on those forms?
3. AUD-P3-18: validate criteria fields in `bulk-delete`/`bulk-update` exactly like `find` (unknown field =
   request error). Any reason not to?
4. AUD-P3-26: reject unknown field names in per-key update patches (consistent with slices 1 and 2)?
