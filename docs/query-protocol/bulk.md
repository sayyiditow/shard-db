# Bulk operations

Single round-trip operations for inserting, updating, or deleting many records at once. All support `dry_run` and respect CAS. Parallel index build on bulk-insert.

## bulk-insert

### Shape

`records` (or the file contents) accepts either of two shapes — pick whichever round-trips with the producer:

**Dict form** (round-trips with `get-multi`):

```json
{
  "mode": "bulk-insert",
  "dir": "<dir>",
  "object": "<obj>",
  "records": {
    "<key1>": {...},
    "<key2>": {...}
  }
}
```

**Array form** (one record per element):

```json
{
  "mode": "bulk-insert",
  "dir": "<dir>",
  "object": "<obj>",
  "records": [
    {"key":"<key>","value":{...}},
    {"key":"<key>","value":{...}}
  ]
}
```

Or from a file:

```json
{"mode":"bulk-insert","dir":"<dir>","object":"<obj>","file":"/path/to/data.json"}
```

A `file` source (JSON or CSV) is read whole and the parsed batch is held alongside it, all inside `QUERY_BUFFER_MB` (default 256). The budget counts the source once (JSON is parsed in place, without a second copy), the row arrays (96 bytes per record plus the engine's record, including a 16-byte key hash in each), the storage for escaped, converted, generated and update keys (plain insert keys are read from the source in place), built values, the storage engine's per-record commit state, old-value buffers, index staging and btree bulk-merge memory (estimated from one header probe per touched btree index file per request (index files reachable by the request rows’ record-key routing; fallback to all files if routing is unknown); trigram uses the in-place btree scratch bound). The need is checked **once, before any record is written**: the estimate uses the schema's largest old record, and only when that does not fit does it sample up to 512 old rows from up to 4 shards (reading at most 64 MiB) before recomputing. If it still does not fit, the whole request is refused with one error (nothing written): `out of memory (query memory budget exceeded: needs about N MB, raise QUERY_BUFFER_MB or reduce the request size)`. There are no memory-budget refusals after the first write. Budget several × the file size, more with indexes (the `bench-kv-parallel` single-request phases use 10×); split the load into chunks (see [bulk loading](../operations/bulk-loading.md)) or raise `QUERY_BUFFER_MB`. Exceptions: sampling can let RAM exceed the setting when unsampled old records are unusually large (or refuse a request that would just fit); numeric `$incr` and per-row constructor checks have their own budget limits; a refused insert may still consume `auto_key` sequence numbers; `dry_run` does not predict these refusals (it skips the commit-path check); `bulk-delete` has its own rule (see [bulk-delete](#bulk-delete)). Very small budgets have a floor: one record needs about 50 KiB on an 8-split object, and every write also costs about 400 bytes per split plus about 40 KiB per kf shard it touches, so keep batches small below a few MiB.

File content is the same JSON (either shape — one big object or one big array, not NDJSON).

### Record shape (array form)

- `"key"` — the record key.
- `"value"` — an object whose fields match the typed schema.

> **Breaking change in 2026.05.1**: array-form record fields renamed from `"id"` / `"data"` to `"key"` / `"value"` for consistency with single-`insert` and the dict shape. Update existing payloads.

### Upsert semantics

`bulk-insert` is a **true upsert**: if a key already exists, its record is overwritten and any stale index entries pointing at the old value are dropped before the new entry is written. Pass `"if_not_exists": true` to make it idempotent (existing keys are skipped, response includes `"skipped":N`).

A plain upsert never reads the old record to build the new one, so a corrupt stored record is simply overwritten rather than failing the row. Requests with `if_not_exists`, `auto_create`/`seq` defaults, or partial updates still read the old record.

An ordered index key must fit the B+ tree's 544-byte encoded-key limit,
including NULL tiers and every composite component. A standalone varchar
therefore permits at most 543 content bytes in an ordered index. Insert and
update validate all affected NEW keys before segment staging. An oversized key
counts as a failed row; an existing row, its indexes and counts stay unchanged.
Every object is packed, so this applies uniformly; a historical oversized
value can still be deleted or updated to an admissible value.
Unindexed values and bitmap/trigram payloads do not inherit this ordered-key
limit. Existing durable commit-intent recovery still applies to failures after
staging; this validation does not add whole-request rollback.

### Keys

Keys are JSON strings and are decoded like every other key in the protocol: `"q\"1"` is the key
`q"1`, `\u00e9` and the raw character are one key, and a surrogate-pair escape is one UTF-8
character. A key containing NUL or a byte below 0x20 (or an undecodable escape) is rejected: the
row is counted in `errors` under the cause `invalid key`, and with `auto_key` it never receives a
generated key. Two records with the same key in one request fail the whole request
(`duplicate key in records`, nothing written). Delimited keys are raw cell bytes (not unescaped).

### Dry run

`dry_run` accepts only `true`, `false`, `"true"` or `"false"` (anything else is `{"error":"invalid dry_run"}`, on every write mode, so a mistyped value never turns a dry run into a write). `"dry_run":true` validates and counts without writing anything (no records, indexes, markers or
sequence values): the reply is
`{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E}`, plus `error_groups` when
`E > 0`. It uses the same constructors as a real run and reads existing records without the
write lock (a concurrent write can change the answer); it cannot predict storage I/O errors or an
auto-generated key colliding with a stored record. Omitted `auto_key` keys count as `would_insert`
and no `keys` array is returned.

### Response

```json
{"inserted": 10000}
```

Overwrites of existing keys are reported as `"updated":N` when N > 0 (`{"inserted":1,"updated":2}`).

With `if_not_exists` and pre-existing keys:
```json
{"inserted": 9997, "skipped": 3}
```

If any records were rejected (type mismatch, unknown field name, missing required field, bad key, etc.):
```json
{"inserted": 9997, "skipped": 0, "errors": 3, "error": "some_records_dropped",
 "error_groups": [{"error": "unknown field 'nmae'", "keys": ["u1", "u2"]},
                  {"error": "key too long", "keys": ["123456789"]}]}
```

`errors` is the integer count. `error_groups` groups rejected rows by cause (at most 32 groups, at most
8 keys per group with `"more":N` for the rest, `"error_groups_truncated":true` past 32 groups; a
record without a key shows `null`). With `auto_key`, `keys` has one entry per input record in
input order, `null` where the record was rejected before it reached the engine, so the failed
records can be found and resent.

A bulk-insert shard stage whose keyfile table cannot be grown fails closed: nothing from that stage is committed, other shards' stages are unaffected, and every record of that shard's stage errors (with `auto_key`, the `keys` array is still appended, in input order, so the failed records can be resent under their keys); bulk-insert is an upsert, so re-sending the request or just the failed records is harmless. Two distinct causes:

- **At the per-shard growth ceiling (2^31 slots, ENG-13)**: a capacity state, not a transient fault. The daemon logs the rate-limited `KF_SHARD_CAP` line (once per shard), and every failed record of that shard carries the operator text `kf shard full: 2^31 slot limit reached; vacuum or increase splits (vacuum --splits=N)` — including pure updates of existing keys on that shard (bulk writes count every upsert row as needing a new slot). The fix is operator-side: `vacuum --splits=N` to widen the object (or a new object); re-sending the same request refuses again. Single `update` of an existing key still works (no new slot needed); single new-key inserts are refused at ≥75% load of the capped shard with the same text.
- **Transient growth failure (below the cap)** — a failed bitmap remap puts that shard's growth on a 5 s back-off, or a resplit hit an I/O error: the daemon logs `BULK_STAGE_UNGROWN` and the client retries (bulk-insert is an upsert, so the retry is idempotent).

### Performance

- **Single-request bulk loads** — ~117 k records/sec single-thread on the invoice schema (1 M records, 14 indexes, splits=64). Add-indexes-from-scratch ≈ 350 k records/sec equivalent. See the README performance tables for the full set.
- **Parallel index build** — one worker per indexed field, each streaming the per-shard merges sequentially within the worker (per-shard btree layout, 2026.05.1+). 14 fields × `index_splits_for(splits)` shards run as 14 dispatched tasks.
- **Indexed bulk-insert chunk-size guidance** — single-connection is the new default. Pre-grow (post-2026.05.1) eliminated the in-loop shard-grow stall that previously made multi-connection inserts useful, so multiple connections now cost more than they save. **For non-indexed loads**, use one bulk-insert call. **For indexed loads**, prefer **load-then-index** — a single bulk-insert + a single `add-index` is faster than inserting with pre-existing indexes. Pre-existing-indexes parallel inserts (5 conns × 200 K per call) are still a small win for *streaming* workloads where add-index isn't an option, but each call still triggers a sequential `bulk_merge` per (field, shard) — cumulative work scales `O(R²)` in request count `R`, so keep R small. See [docs/operations/benchmarks.md §5](../operations/benchmarks.md#3-invoice-1m-records-64-fields-14-indexes) for the full numbers.

### Pattern: load + index in one go

Create the object with indexes listed, then bulk-insert. Indexes are built as part of the load:

```json
{"mode":"create-object","dir":"default","object":"users","splits":16,"max_key":128,
 "fields":["email:varchar:200","name:varchar:100","age:int"],
 "indexes":["email","age"]}
```

## bulk-insert-delimited

CSV-style flat files. Faster to generate than JSON for large exports.

```json
{
  "mode": "bulk-insert-delimited",
  "dir": "<dir>",
  "object": "<obj>",
  "file": "/path/to/data.csv",
  "delimiter": "|"
}
```

### Wire format

- Every line is a record. **No header row.**
- First column = key.
- Remaining columns = field values in `fields.conf` order (skipping tombstoned fields), exactly one
  cell per live field. A short row, a long row, or a key-only line is a row error
  (`row has too few cells` / `row has too many cells`).
- An empty cell is "absent": the field takes its declared default; else NULL if the field is
  nullable; else `""` if it is a `not_null` varchar; else the row is rejected. Delimited input cannot
  express `""` for a nullable varchar.
- `dry_run` is supported (see above).
- Default delimiter: `,`. `"delimiter"` is JSON-decoded (`"\t"` is a tab), exactly one byte and not NUL, `\n` or `\r`; `""` means the default.

Example file (delimiter `|`):
```
u1|Alice|alice@x.com|30|true
u2|Bob|b@x.com|22|true
u3|Carol|c@x.com|45|false
```

For an object with fields `name:varchar:100|email:varchar:200|age:int|active:bool`.

Use `|` (default) or `,` for CSV — any byte that isn't present in your data works.

### Value encoding

- **varchar** — raw bytes (no quoting).
- **int / long / short** — ASCII digits, optional `-` prefix.
- **bool** — `true` / `false`.
- **date** — `yyyyMMdd`.
- **datetime** — `yyyyMMddHHmmss`.
- **numeric** — decimal matching the scale.

No escaping. Pick a delimiter your data doesn't contain.

## bulk-delete

A delete stays within `QUERY_BUFFER_MB` in both forms:

- The key list (request text or `file` while parsing, then the keys) must fit, as must a criteria
  match set. Otherwise the reply is `query memory buffer exceeded` and nothing is deleted. At the
  256 MB default a key file of very roughly 45 MB (10-character keys) to 75 MB (36-character keys) fits;
  split larger ones.
- The deletes run in internal chunks sized to what the key set leaves. Every chunk boundary is checked
  before the first write, so a record too large for the remaining budget refuses the whole request.
  Every chunk runs even if an earlier one fails, and the reply is one aggregate. `dry_run` skips
  this check, so it can report matches for a delete that the real run refuses.
- Very small budgets have a floor on high-split objects (about 400 bytes per split per chunk), which can
  refuse even a one-key delete. A match set close to the budget runs in many small chunks and is slower.

### By key list

```json
{
  "mode": "bulk-delete",
  "dir": "<dir>",
  "object": "<obj>",
  "keys": ["k1", "k2", "k3"]
}
```

Or from file:

```json
{"mode":"bulk-delete","dir":"<dir>","object":"<obj>","file":"/path/to/keys.json"}
```

File = JSON array of keys, or newline-separated keys (a leading `[` selects the JSON form).

- `keys` must be a JSON array of strings (`keys must be an array` otherwise). Every element must
  be a string: a number, object, array or `null` element is `{"error":"invalid key"}` and nothing is
  deleted. The newline-separated file form takes raw lines, split on `\n` only (a trailing `\r` is part of the key; the escape hatch for keys with control bytes).
- Keys are JSON-decoded like every other key (see [bulk-insert keys](#keys)); `auto_key` objects
  take the wire spelling (36-character UUID or decimal sequence number), which is normalised to the
  stored key, so upper- and lower-case UUID spellings of one key are the same key.
- Duplicate keys are deleted and counted once. `keys: []` replies `{"deleted":0}`.
- Response: `{"deleted": <N>}` (keys that weren't present are silently skipped; `N` is the number
  of distinct keys actually deleted).
- `dry_run:true` reads but never writes: `{"matched":N,"deleted":0,"skipped":M,"dry_run":true}`
  (`N` distinct existing keys, `M` absent). A storage read error is `{"error":"storage read failed"}`.
- Exactly one selector: `keys`, `file` or `criteria`; more than one is `{"error":"conflicting selectors"}`
  (a present member counts even when `null`). A `limit` or `if` without `criteria`, and a `value` on any bulk-delete, is
  `{"error":"unexpected member '<name>'"}`.

### By criteria

```json
{
  "mode": "bulk-delete",
  "dir": "<dir>",
  "object": "<obj>",
  "criteria": [{"field":"status","op":"eq","value":"cancelled"}],
  "limit": 1000,
  "dry_run": true
}
```

Response (dry run):
```json
{"matched":437,"deleted":0,"skipped":0,"dry_run":true}
```
A dry run reports the records the criteria match; the optional `if` is validated but, like every `if`, evaluated per record only at write time, so `skipped` is always 0 here.

Response (actual):
```json
{"matched":437,"deleted":437,"skipped":0}
```

- Criteria field names are validated exactly like `find`: an unknown field is
  `{"error":"unknown field '<name>'"}` and nothing is deleted (a typo with `not_exists` can no longer
  match every record).
- `limit` caps the number of deletions (defensive — prevents runaway deletes). It is a JSON integer or a
  digit-only string in `[0, 2147483647]`; `0`/absent = unlimited. Anything else (negative, fractional,
  `null`, overflow, text) is `{"error":"invalid limit"}`. Which records a limit selects is arbitrary
  (scan order).
- Works on `auto_key` objects (stored keys are handled as bytes, including 0x00 bytes).
- `skipped` counts records that matched the criteria but failed an `if` check (not shown above, but possible when combined).
- Always dry-run first for criteria-based deletes in production.

## bulk-update

`bulk-update` has three sub-shapes — dispatched by which field is set in the request.

### Criteria-driven mass update

```json
{
  "mode": "bulk-update",
  "dir": "<dir>",
  "object": "<obj>",
  "criteria": [{"field":"status","op":"eq","value":"pending"}],
  "value": {"status":"expired"},
  "limit": 10000,
  "dry_run": true
}
```

- Updates every record matching `criteria` by merging `value` into the existing record.
  `value` must be a JSON object naming live fields (`value must be an object`, `unknown field 'x'`
  otherwise, before anything is matched). Computed members work as in single `update`:
  `{"balance":{"$incr":-50}}` adds to the current value, `{"copy":{"$copy":"other"}}` copies a sibling
  (same type; the source may not itself be computed in the same patch).
- Criteria field names are validated like `find`; an optional top-level `if` (criteria grammar) is
  evaluated against each record's current value.
- Every matched record is **re-checked under the kf-shard lock** against the criteria and `if`: a record
  that changed since matching is `skipped`. `auto_update` fields bump, indexes stay in sync.
- `limit` caps the update (same rules as bulk-delete; arbitrary selection).
- Very large updates run in several internal chunks bounded by
  `QUERY_BUFFER_MB - already-held match set`; every chunk boundary is validated
  before the first chunk is written, so an over-budget request is refused with one `{"error":...}` and
  nothing written (including a row that cannot fit beside the match set). Dry run skips the
  refusal check. Chunks use the same estimate as bulk insert, described above; the reply is one aggregate.
  The query timeout covers matching and the work before the first write (see
  [Timeouts](#timeouts)); later chunks always run. A match set close to the budget
  runs in many small chunks and is slower.
- `dry_run:true` runs matching, the constructors and the re-checks without writing:
  `{"dry_run":true,"matched":2450,"would_update":2450,"skipped":0}`.

Response: `{"matched":2450, "updated":2450, "skipped":0}`; `errors`: see below.

**Failure and retry.** Rows are independent (there is no batch-wide transaction). A row error (NOT NULL
violation, `$incr` on a NULL, overflow, ...) is reported in `errors` and the other rows proceed. If the
request itself fails part-way (a storage error), the reply carries `"error":"bulk update failed; outcome
may be partial"`, `not_attempted` (+ `not_attempted_keys`, first 100) for keys never sent to the engine, and
the failed keys in `errors`. The key lists show at most 100 keys (the counts are exact); when more remain, a literal patch is safe to re-run with the same criteria, a computed one is not. Resend only the listed keys with the same `value` using the `records` form;
re-sending the whole criteria request would apply a computed patch (`$incr`) again to records already
updated. `{"error":"durability outcome pending; do not retry blindly"}` means one chunk's commit is
durable but unconfirmed and is being completed by startup replay: wait and re-read; never resend that
chunk. The reply carries `completed` (`matched`/`updated`/`skipped` of the chunks finished before it),
`pending_rows` (the size of the unconfirmed chunk) and, for keys never sent to the engine because the
request stopped, `not_attempted` / `not_attempted_keys` / `not_attempted_more`. Those not-attempted keys
are safe to resend (with the `records` form for a computed patch); the pending chunk's own keys are not.

`errors` (all update forms): `"errors":[{"key":"k","error":"..."}]` lists at most 100 entries, with the exact
count in `error_count` and the remainder in `errors_more`. The exit code is non-zero whenever `errors` is
non-empty.

### Per-key partial update — inline records

```json
{
  "mode": "bulk-update",
  "dir": "<dir>",
  "object": "<obj>",
  "records": {
    "<key1>": {"<field>":"<new value>"},
    "<key2>": {"<field>":"<new value>"}
  }
}
```

Or the array form:

```json
{
  "mode": "bulk-update",
  "dir": "<dir>",
  "object": "<obj>",
  "records": [
    {"key":"<key1>","value":{"<field>":"<new value>"}},
    {"key":"<key2>","value":{"<field>":"<new value>"}}
  ]
}
```

- Updates each named key by merging the inner object into the existing record. **Only fields present overwrite**; absent fields are kept as-is.
- Unknown or removed field names in a patch are row errors (`unknown field 'x'`), like single writes. Computed
  members (`$incr`/`$copy`) are supported.
- Missing keys count toward `skipped`, not `updated`. Rows rejected at parse time (missing/invalid/over-long key,
  non-object value, the old `id`/`data` shape) are also counted in `skipped` and reported in `errors`
  (`key` is `null` when there is none). `matched` counts only records that parsed, so `skipped` can exceed
  `matched` (`[{"id":"k"}]` replies `matched` 0, `skipped` 1).
- A top-level `"if":[...]` applies to every record (ANDed with a record's own `if`). `dry_run:true` replies
  `{"dry_run":true,"matched":N,"would_update":U,"skipped":S}` and writes nothing.
- Exactly one of `records` / `file` / `criteria`; stray `limit`/`value` are `unexpected member`.
- Indexes stay in sync.

#### Per-record CAS (array form)

Each array record may include an `if` condition using the standard criteria grammar. The condition is evaluated against the key's current record while the kf-shard write lock is held. If the condition fails, that record is skipped; other records continue.

```json
{
  "mode": "bulk-update",
  "dir": "<dir>",
  "object": "<obj>",
  "records": [
    {
      "key": "<key1>",
      "value": {"<field>": "<new value>"},
      "if": [{"field": "<field>", "op": "eq", "value": "<expected>"}]
    }
  ]
}
```

- A matching CAS commits the update; a non-matching CAS skips the record (included in `skipped`).
- A syntactically invalid per-record `if` rejects only that record (`invalid if condition`): it is counted in `skipped` and reported in `errors`, so the caller can distinguish malformed input from a valid CAS miss. `"if":[]` is a vacuous pass.
- Duplicate keys in the array form are rejected as a request-level input error before any write starts.
- The delimited form does not support per-record CAS. The dictionary form uses `if_by_key` (below).

#### Per-key CAS (dictionary form: `if_by_key`)

The dictionary form's values are the patches themselves, so a per-record `if` cannot live inside them (a field may be
called `if`). The optional top-level `if_by_key` object maps a record key to the same `if` condition the array form takes:

```json
{
  "mode": "bulk-update", "dir": "<dir>", "object": "<obj>",
  "records": {"<key1>": {"<field>": "<new>"}, "<key2>": {"<field>": "<new>"}},
  "if_by_key": {"<key1>": [{"field": "<field>", "op": "eq", "value": "<expected>"}]}
}
```

- A key with no entry updates unconditionally. A failing condition skips only that record (counted in `skipped`).
  A syntactically invalid condition rejects only that record (`invalid if condition`, in `errors`). `"if":[]`-style
  empty conditions pass.
- A top-level `if` still applies to every record and is ANDed with the key's own condition.
- `dry_run` honours it. Keys are matched on the decoded key, so `"a\u0062"` and `"ab"` are the same key.
- Request-level errors (nothing is written): `if_by_key must be an object`, `duplicate key in if_by_key`,
  `invalid key in if_by_key`, `if_by_key is not valid JSON`, `if_by_key key not in records: <key>`, and
  `if_by_key requires the dict form of records` (array-form `records`, or a `file` holding an array). On `criteria`
  updates, `bulk-delete` and `bulk-update-delimited` it is `unexpected member 'if_by_key'`; other modes ignore it.
- A server older than this release ignores `if_by_key` and applies the updates unconditionally; check the daemon
  version before relying on it.
- There is no batch-wide transaction across keys.
- The `errors` member is a new optional response field; existing clients that only read `matched`/`updated`/`skipped` remain compatible.

### Delimited partial update (`bulk-update-delimited`)

`{"mode":"bulk-update-delimited","dir":"<dir>","object":"<obj>","data":"k1|a|3\nk2||5\n","delimiter":"|"}`
(or `"file":"/path"`). Row = key, then cells in `fields.conf` order; a blank or missing cell leaves the field
alone. `data` must be a JSON string (decoded like `bulk-insert-delimited`: `\n`, `\t`, `\"`; otherwise
`{"error":"invalid data"}`), `delimiter` is JSON-decoded and exactly one byte, never NUL, `\n` or `\r` (default `,`). More cells than
live fields is a row error (`row has too many cells`). `dry_run:true` replies like the per-key form.
`data` with `file` is `conflicting selectors`.

### Per-key partial update — from a file

```json
{"mode":"bulk-update","dir":"<dir>","object":"<obj>","file":"/path/to/patches.json"}
```

File contents are the same shape (dict or array). Same semantics as the inline form.

> **Breaking change in 2026.05.1**: the array form's record fields renamed from `"id"` / `"data"` to `"key"` / `"value"`. Match the single-`insert` and dict-shape conventions.

## Timeouts

One rule for every bulk write (`TIMEOUT` in db.env, or `timeout_ms` on the request): the time is
checked for the last time just before the first write.

- Time up: `{"error":"query_timeout"}` and no record or index entry is written. `auto_key:
  seq(...)` numbers drawn for a refused insert are skipped.
- Time left: the request runs to completion and returns its normal reply, however long it takes.

A request cannot opt out: `timeout_ms: 0` means "use `TIMEOUT`". JSON callers can send a larger
`timeout_ms`; text-protocol callers can only raise `TIMEOUT` or split the load. Reading a source
file is not counted.

The clock starts when the command does, so waiting for an object lock is not counted; after the
check, a request can still wait for other writers. Dry runs skip the last check, but can still
answer `query_timeout` while reading the request or matching.

## Dry-run workflow

For `bulk-update` and `bulk-delete` on criteria, **always** run `dry_run:true` first in production:

```json
// 1. Dry run — check blast radius
{..., "dry_run":true}

// 2. Execute — same criteria, drop dry_run
{..., "limit":10000}
```

## Crash safety

- Each record commits atomically — per-slot flag flip, same as a single `insert`/`update`/`delete`. A mid-batch crash leaves the records written up to that point in place; nothing is half-written.
- The batch as a whole is **not** transactional — there's no all-or-nothing across records. `bulk-insert` dispatches records to per-shard workers in parallel; the per-shard btree merge runs once per `(field, shard)` at the end of the batch under the per-shard rwlock.
- For atomicity across multiple records, stage intent in a control record and reconcile in the app.

## Performance tips

- **Bulk-insert over many singles** — amortizes connection setup, schema lookup, and (critically) enables the parallel index build.
- **Create indexes before the bulk load** — so the load builds them inline. Adding indexes on a loaded object re-scans everything.
- **Delimited (`|`-separated) over JSON** for huge CSV ingest — parses ~10–20% faster.
- **Tune `MAX_REQUEST_SIZE`** if sending multi-million-record bulk loads in one request. 32 MB default holds ~300 k records at typical sizes.
- **Pipeline many moderate bulk-inserts** rather than one huge one — keeps each request under the size limit and lets the server progress-log in info logs.

## What bulk ops don't support

- **Per-record error recovery in JSON** — if record #50 fails type validation, records 1–49 are committed and the record is skipped. Invalid per-record CAS conditions are returned in the optional `errors` array; other validation failures do not currently include detailed record errors in the response.
- **Per-record CAS in delimited form** — the `if` condition is available in the array form, and in the dictionary form via `if_by_key`.
- **Batch-wide transactionality** — each key update is atomic, but there is no all-or-nothing across keys.
- **Heterogeneous objects in one call** — a bulk operation is scoped to one `(dir, object)` pair.
