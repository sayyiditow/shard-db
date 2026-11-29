# Phase 3 slice 2: bulk insert (bulk-insert, bulk-insert-delimited)

Status: FRONT-END WALKTHROUGH COMPLETE (parse, validation, response). AUD-P3-11..17, AUD-P3-7
(bulk side) and AUD-P3-3 (bulk side) FIXED on `fix/bulk-insert-audit-slice2` (plan
`2026-11-29-audit-slice2-bulk-insert-fixes.md`, uncommitted until review). The window/engine chunk
(`v2_bulk_ins_prepare_window`/`apply_window`, slotcask bulk request) is NOT yet walked; Phase 2
area 1 covered K re-entry and markers (`2026-11-25-audit-storage-k-reentry.md`).

## Feature checklist

- [x] dict form and array form (`key`/`value`) of `records`; `file` source; inline `records`
- [x] `if_not_exists` (skipped counter); upsert overwrite
- [x] auto-key (uuid, seq): omitted keys generated in batch, `keys` array in response
- [x] delimited: `file` / inline `data`, `delimiter`, CRLF, blank lines, positional fields
- [x] typed validation per row (not-null, bounds, ordered-index key limit), row errors vs request errors
- [x] duplicate keys inside one request
- [x] response shapes (`inserted`, `skipped`, `errors`, `error: some_records_dropped`, `keys`)
- [x] request-level errors (missing object, bad records, missing file/data)
- [ ] window prepare/apply, index batch ingest, growth gates, KFM2 markers, BULK_STAGE_UNGROWN (engine chunk)
- [ ] caps: `QUERY_BUFFER_MB` rejection shape, `MAX_REQUEST_SIZE` (only code-read: `bulk_take`)
- [ ] auth gate (mode is in the write-mode list at `server.c`; not re-probed here)
- [ ] text-protocol `bulk-insert` (CLI `file` path)

## Walked

- Chunk 1: `server.c` bulk-insert / bulk-insert-delimited handlers; `cmd_bulk_insert*`,
  `bulk_ins_run`, `bulk_ins_delim_run` (`query_bulk.c`).
- Chunk 2: `typed_bulk_command` and its parsers `bulk_json`, `bulk_delimited`, `bulk_add`,
  `bulk_normalize`, `bulk_value`, `bulk_insert_response`, `bulk_read_source`
  (`typed_bulk_insert.c`). Probes: `audit-artifacts/AUD-P3-s2-probe.sh` (+ `.out`),
  `AUD-P3-s2-probe3.sh` (+ `.out`).
- Chunk 3 (engine) still to walk; started reading `v2_bulk_ins_prepare_window`, nothing found yet.

## Findings (live-confirmed)

| ID | Sev | Finding |
|---|---|---|
| AUD-P3-11 | major | `dry_run:true` on `bulk-insert` and `bulk-insert-delimited` is silently ignored and the data is WRITTEN (probe: count 0 -> 1 on `bulk-insert`, `dd` readable after a delimited dry run). `bulk.md` says "All support `dry_run` (for update / delete)", so a client reading that will believe a dry run happened. Fix: reject `dry_run` on bulk-insert (or implement it); docs say which. |
| AUD-P3-12 | major | Delimited rows are accepted when truncated or with empty cells: `s1|n|3` stores `req:""` and `n2:0` although both are `not_null`; an empty int cell stores `0` (defeating `default=7` and `not_null`). A line with no delimiter (`k1`) is dropped with no counter at all; extra trailing cells are ignored. The single-insert and JSON bulk paths reject the missing not-null. A broken/partial line becomes a valid-looking record silently. Fix: reject (count as `errors`) rows with fewer or more cells than fields, and empty cells for not-null/default-bearing fields per documented rule; count key-only lines. |
| AUD-P3-13 | major | Bulk and single writes disagree on key encoding. `bulk-insert` JSON-unescapes keys (`"q\"1"` is stored as `q"1`, `"a\u0000b"` as `a<NUL>b`); single `insert`/`get`/`delete`/`update` keep the raw text (`q\"2` stored literally). A bulk-inserted key containing `"`, `\` or an escape cannot be read, updated or deleted by `get`/`delete` (they take the raw spelling), and a NUL key is unreachable by any single-key mode and survives `vacuum`. Also explains AUD-P3-4 (slice 1: `find` double-escapes such keys). Needs a contract decision (NEEDS YOU). |
| AUD-P3-14 | minor | Delimiter is the first byte of the JSON string with no unescaping: `"delimiter":"\t"` (the natural JSON way to say tab) becomes a backslash, every line is a key-only line and is dropped, response `{"inserted":0}` with no error. A multi-character delimiter (`"||"`) silently uses the first byte. Default delimiter in code is `,`; `bulk.md` says default `|` (probe: pipe data with no delimiter inserted 0). |
| AUD-P3-15 | minor | Upsert overwrites are invisible in the response: a batch that only overwrites existing keys returns `{"inserted":0}` (no `updated` counter), so a client cannot distinguish "nothing happened" from "all overwritten". |
| AUD-P3-16 | minor | With `auto_key`, the `keys` array holds one entry per row that reached the engine, in input order, but rows rejected at parse (`bulk_add`: non-object value, over-long key) are absent: input 3 records with one dropped returns 2 keys, so the client cannot map keys back to records (docs promise "in input order so the failed records can be resent"). |
| AUD-P3-7 (bulk side) | minor | Unknown field names in a bulk record are silently ignored (`{"nmae":"x"}` -> `inserted`, field stays NULL), the same typo-drop slice 1 fixed for single writes (bulk left lenient on purpose then). Decision: reject per row (counted in `errors`) for consistency, or leave. NEEDS YOU. |
| AUD-P3-3 (bulk side) | minor | `cmd_bulk_insert`/`bulk_ins_run`: an object with no typed schema prints to stderr and returns with no JSON reply (empty response). Probe showed the normal missing-object case is answered (`Object [nope] not found`) by the dispatcher, so this is reachable only on a half-created or unparsable `fields.conf`; low risk. |
| AUD-P3-17 | minor (docs) | Duplicate keys inside one request fail the whole request (`duplicate key in records`, nothing written). Not documented in `bulk.md`. Also `file` open failures say "within query memory limit" for every cause (missing path, permission). |

## Confirmed OK (live)

dict and array forms; missing object answered; `if_not_exists` skips and keeps the old value;
too-long key, old `id`/`data` shape and non-object value counted as `errors` while good rows in
the same request are inserted; request-level errors (`records` not a container, neither
`records` nor `file`) answered; auto-key generation. CRLF with a literal tab delimiter was not
verified (the JSON `\t` spelling hit AUD-P3-14 first).

## Not covered

Engine window/apply path, index batch ingest and growth gates, KFM2 marker lifecycle for bulk,
memory-cap rejection shape under real load, auth, text protocol. These need the engine chunk and
fault-injection repros (see AUD-P3-8 for the single-write analogue).

## Next

Decisions needed before a fix plan: AUD-P3-13 (key encoding contract), AUD-P3-7 bulk side, and
AUD-P3-11 (reject vs implement dry run for bulk-insert).
