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

File content is the same JSON (either shape — one big object or one big array, not NDJSON).

### Record shape (array form)

- `"key"` — the record key.
- `"value"` — an object whose fields match the typed schema.

> **Breaking change in 2026.05.1**: array-form record fields renamed from `"id"` / `"data"` to `"key"` / `"value"` for consistency with single-`insert` and the dict shape. Update existing payloads.

### Upsert semantics

`bulk-insert` is a **true upsert**: if a key already exists, its record is overwritten and any stale index entries pointing at the old value are dropped before the new entry is written. Pass `"if_not_exists": true` to make it idempotent (existing keys are skipped, response includes `"skipped":N`).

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

`"dry_run":true` validates and counts without writing anything (no records, indexes, markers or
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

A bulk-insert shard stage whose keyfile table cannot be grown (a transient condition — a failed bitmap remap puts that shard's growth on a 5 s back-off, or a resplit hit an I/O error) fails closed: nothing from that stage is committed, other shards' stages are unaffected, and the daemon logs `BULK_STAGE_UNGROWN`. The response carries `errors` and `"error":"some_records_dropped"` for every record of that shard's stage (with `auto_key`, the `keys` array is still appended, in input order, so the failed records can be resent under their keys); bulk-insert is an upsert, so re-sending the request or just the failed records is harmless.

### Performance

- **Single-request bulk loads** — ~117 k records/sec single-thread on the invoice schema (1 M records, 14 indexes, splits=64). Add-indexes-from-scratch ≈ 350 k records/sec equivalent. See the README performance tables for the full set.
- **Parallel index build** — one worker per indexed field, each streaming the per-shard merges sequentially within the worker (per-shard btree layout, 2026.05.1+). 14 fields × `index_splits_for(splits)` shards run as 14 dispatched tasks.
- **Indexed bulk-insert chunk-size guidance** — single-connection is the new default. Pre-grow (post-2026.05.1) eliminated the in-loop shard-grow stall that previously made multi-connection inserts useful, so multiple connections now cost more than they save. **For non-indexed loads**, use one bulk-insert call. **For indexed loads**, prefer **load-then-index** — a single bulk-insert + a single `add-index` is faster than inserting with pre-existing indexes. Pre-existing-indexes parallel inserts (5 conns × 200 K per call) are still a small win for *streaming* workloads where add-index isn't an option, but each call still triggers a sequential `bulk_merge` per (field, shard) — cumulative work scales `O(R²)` in request count `R`, so keep R small. See [docs/operations/benchmarks.md §5](../operations/benchmarks.md#5-invoice-multi-threaded--1m-records-64-fields-14-indexes) for the full numbers.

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
- Default delimiter: `,`. `"delimiter"` is JSON-decoded (`"\t"` is a tab), exactly one byte; `""` means the default.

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

File = JSON array of keys.

Response: `{"deleted": <N>}` (keys that weren't present are silently skipped).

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

Response (actual):
```json
{"matched":437,"deleted":437,"skipped":0}
```

- `limit` caps the number of deletions (defensive — prevents runaway deletes).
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
- Per-record CAS applies: `auto_update` fields bump, indexes stay in sync.
- `dry_run:true` returns the match count without writing.
- `limit` caps the update.

Response: `{"matched":2450, "updated":2450, "skipped":0}`.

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
- Missing keys count toward `skipped`, not `updated`.
- Indexes stay in sync.

#### Per-record CAS (array form only)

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
- A syntactically invalid per-record `if` also rejects only that record: it is included in `matched` and `skipped`, and reported in an `errors` array so the caller can distinguish malformed input from a valid CAS miss.
- Duplicate keys in the array form are rejected as a request-level input error before any write starts.
- The dictionary form and delimited form do not support per-record CAS.
- There is no batch-wide transaction across keys.
- The `errors` member is a new optional response field; existing clients that only read `matched`/`updated`/`skipped` remain compatible.

### Per-key partial update — from a file

```json
{"mode":"bulk-update","dir":"<dir>","object":"<obj>","file":"/path/to/patches.json"}
```

File contents are the same shape (dict or array). Same semantics as the inline form.

> **Breaking change in 2026.05.1**: the array form's record fields renamed from `"id"` / `"data"` to `"key"` / `"value"`. Match the single-`insert` and dict-shape conventions.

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
- **Per-record CAS in dictionary or delimited form** — the `if` condition is only available in the array form.
- **Batch-wide transactionality** — each key update is atomic, but there is no all-or-nothing across keys.
- **Heterogeneous objects in one call** — a bulk operation is scoped to one `(dir, object)` pair.
