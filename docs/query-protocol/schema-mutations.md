# Schema mutations

Evolve object schemas without downtime. All mutations are atomic at the object level — a per-object write-lock blocks normal ops briefly during the rebuild.

## create-object

Create a new typed object. See [Quick start](../getting-started/quickstart.md) for a full example.

**Field names** (new names in `create-object`, `add-field` and the `rename-field` target): ASCII letters, digits, `_`, `-` and `.`, first character a letter, digit or `_`, at most 127 bytes, not `index.conf` or `index.conf.*`, and unique ignoring ASCII case (`Name` and `name` share one index directory on case-insensitive filesystems). Existing fields with other names keep loading. `indexes` must be a JSON array of strings; negative `max_key` / `splits` are errors (0 or absent uses the default). A refused `create-object` leaves nothing on disk, so the name can be created again. `if_not_exists:true` answers `exists` without comparing the requested schema to the existing object.

```json
{
  "mode": "create-object",
  "dir": "<dir>",
  "object": "<obj>",
  "splits": 16,
  "max_key": 128,
  "fields": [
    "name:varchar:100",
    "age:int",
    "balance:numeric:12,2",
    "active:bool"
  ],
  "indexes": ["name","age"]
}
```

| Param | Required | Default | Meaning |
|---|---|---|---|
| `dir` | yes | — | Tenant dir. Auto-registered if new. Must be a plain tenant name (no `/`, `\`, `:`, control characters or `..`, no leading dot, at most 64 bytes); a leading dot is reserved for `$DB_ROOT/.trash`. |
| `object` | yes | — | Object name. |
| `splits` | no | `4` (`DEFAULT_SPLITS`) | Initial shard count. Must be a power of 2 in `[4, 4096]` (`MIN_SPLITS`–`MAX_SPLITS`). The default is tuned for sub-1M-row objects; pass `splits` explicitly for larger workloads. |
| `max_key` | no | `64` | Max key length in bytes. Hard ceiling 1024 (`MAX_KEY_CEILING`). |
| `fields` | yes | — | Array of typed field specs. See [Concepts → Typed records](../concepts/typed-records.md). |
| `indexes` | no | `[]` | Fields to index at creation. Single or composite (`"a+b"`). |
| `auto_key` | no | (none) | Opt into server-generated keys at insert time. `"uuid"` → 16-byte UUIDv4 binary, rendered as 36-char dashed string on read (requires `max_key >= 16`). `"seq(<name>)"` → 8-byte int64 BE from a named sequence, rendered as decimal string on read (requires `max_key >= 8`; sequence is pre-initialised to 0 if absent, first `next` returns 1). Set once at create-object and immutable for the object's life — there is no `set-auto-key` mutation. See [Auto-generated keys](#auto-generated-keys) below. |

`value_size` (the per-record payload size, stored in segment files) is **always computed** as the sum of typed-field sizes — not user-configurable. Returned in `create-object` and `describe-object` responses; recorded internally for slot-size accounting.

Response: `{"status":"created","object":"...","splits":N,"max_key":N,"value_size":N,"fields":N}`.

### Auto-generated keys

Declare `"auto_key":"uuid"` or `"auto_key":"seq(<name>)"` at create-object to turn on server-generated keys.

```json
{
  "mode":"create-object","dir":"<d>","object":"users",
  "splits":16,"max_key":16,
  "fields":["name:varchar:64"],
  "auto_key":"uuid"
}
```

**Insert with the key omitted** → server generates per the object's mode, returns the rendered key:

```json
// request
{"mode":"insert","dir":"<d>","object":"users","value":{"name":"Alice"}}

// response
{"status":"inserted","key":"7a8c2f12-9d31-4abc-9c4a-1a2b3c4d5e6f"}
```

**Insert with a key provided** → upsert (exists → update, else → insert). The provided key must parse in the rendered form (36-char dashed UUID or decimal int).

```json
// request
{"mode":"insert","dir":"<d>","object":"orders","key":"42","value":{"amount":99}}

// response
{"status":"inserted","key":"42"}
```

CAS modifiers (`if_not_exists`, `if`) apply to provided-key inserts as usual. Omit-key + `if:{...}` is rejected at parse time (the predicate applies to a specific record; auto-gen doesn't compose).

**Storage shape** — keys are stored in their on-disk binary form: 16 bytes for `uuid`, 8 bytes BE int64 for `seq`. Wire I/O always renders as the canonical string form (UUID dashed, seq decimal). `get` / `delete` / `find` / `keys` / `fetch` all accept and emit the rendered form.

**bulk-insert** — per-record omit-key gets auto-generated; per-record provided-key upserts. The whole batch is refused up front if any provided key is malformed. Generated keys for the batch are allocated in one shot (single `/dev/urandom` read for UUID; single seq flock for seq) so per-record overhead stays low. **Per-record CAS** is enforced: omit-key records take the strict-insert path (collision → that single record is `condition_not_met` and counted in `skipped`, the other records still write) while provided-key records remain upsert. The check piggybacks on the existing kf-lookup pass — zero extra lookups, zero added latency for non-auto-key bulk-insert.

```json
// request
{"mode":"bulk-insert","dir":"<d>","object":"orders",
 "records":[{"value":{"amount":1}},
            {"key":"500","value":{"amount":500}},
            {"value":{"amount":2}}]}

// response — keys[] preserves input order
{"status":"bulk-inserted","count":3,"skipped":0,"keys":["4","500","5"]}
```

The dict form (`{"k1":{...},"k2":{...}}`) has keys baked into the wire shape — every entry is treated as provided-key.

**bulk-insert-delimited** (CSV / TSV / pipe / etc.) also supports auto-key: per row, an **empty first column** means "auto-generate" and a non-empty first column is parsed as a wire-form key (upsert). Response shape matches the JSON form (`{"status":"bulk-inserted","count":N,"skipped":M,"keys":[...]}` for auto-key objects). When using inline `data` in a JSON request, the standard JSON escapes (`\n`, `\r`, `\t`, `\"`, `\\`, `\uXXXX`) are decoded before parsing — so newline-separated records work as expected.

```json
{"mode":"bulk-insert-delimited","dir":"<d>","object":"orders",
 "delimiter":",",
 "data":",100\n42,42\n,200\n"}

// response (seq watermark was at 5):
{"status":"bulk-inserted","count":3,"skipped":0,"keys":["6","42","7"]}
```

**update / delete** require a key as today. `auto_key` only fires on insert; update with no key errors with the usual "Missing key" message.

**Constraints**:

- `uuid` mode → `max_key` must be at least 16.
- `seq(<name>)` mode → `max_key` must be at least 8.
- The sequence name must be valid (`valid_field_name()` rules — no `:`, `+`, `/`, spaces, parens). The sequence file lives at `<obj>/metadata/sequences/<name>` and is shared with any field that also uses `:default=seq(<name>)`.
- `auto_key` is persisted as the trailing token on the schema.conf line: `dir:object:splits:max_key:2:streams:auto_key=...`.
- **No retroactive enable** — auto_key can only be set at create-object. There is no schema mutation to add or change auto_key later. Revisit only if customers need it.
- **Seq collisions** — for `seq` mode, if you manually insert records with numeric keys at or above the current sequence value, the next auto-generated insert can collide. Single insert returns `{"error":"condition_not_met"}` for that record; bulk-insert (JSON + delimited) skips just the colliding record (`skipped:N` in the response) and inserts every other auto-gen normally — the manual record's data is never silently overwritten. UUID collisions are effectively impossible at any realistic scale.

## drop-object

Remove an object entirely: data, indexes, metadata, files, `backup/` (every backup of the object), `fields.conf` and its `schema.conf` line. There is no confirmation parameter, and auto-key sequences are deleted with the object (a recreated object restarts them at 1).

```json
{"mode":"drop-object","dir":"<dir>","object":"<obj>","if_exists":true}
```

Response: `{"status":"dropped","dir":"…","object":"…"}`, or `{"status":"not_found",…}` with `if_exists:true` when the object is already gone.

The drop is **journalled** so a crash at any point either leaves the object whole or completes the drop:
a durable intent file is written to `$DB_ROOT/.trash/<nonce>.drop` first (it records the object tree's
identity), the `schema.conf` line is stripped **before** any data is removed, the tree is renamed into
`.trash/` and removed, and the intent is deleted. A failure to record the intent or to update
`schema.conf` aborts the drop with the object untouched (`drop failed: cannot record intent` /
`drop failed: cannot update schema.conf`). At startup, before any other recovery, a leftover intent is
replayed forward; it acts only on the tree it recorded, never on a same-named object created later. An
intent left for a name is also removed by the next `create-object` of that name. Concurrent
`create-object`, `restore`, `vacuum --splits` and drops all edit `schema.conf` through one locked,
atomically-published writer (`$DB_ROOT/schema.conf.lock`), so none can lose another's line. Held under
the object's `objlock_wrlock`; `create-object` takes the same lock for its name.

## add-field

Append new fields to an existing object. Each spec line is limited to 65,535 bytes (see [limits](../reference/limits.md)); requests containing a longer spec fail with an explicit error.

```json
{
  "mode": "add-field",
  "dir": "<dir>",
  "object": "<obj>",
  "fields": [
    "phone:varchar:20",
    "verified:bool:default=false",
    "rowid:long:default=seq(rowid)",
    "trace_id:varchar:36:default=uuid()",
    "nonce:varchar:18:default=random(8)"
  ]
}
```

### What happens

1. Takes the object's **write lock** (`objlock_wrlock`).
2. Builds a new shard layout with the extra fields appended.
3. **Backfill pass** — re-encodes every existing record: prior field values preserved, new fields stamped with their computed default (see table below).
4. Atomically swaps (`.new` → original rename).
5. Rebuilds indexes (none referencing the new field yet; existing indexes are preserved).
6. Releases the write lock.

### Computed defaults on backfill

When the new field's spec includes a default modifier, the rebuild walk applies it to every existing record:

| Modifier | Backfill behaviour |
|---|---|
| `:default=<literal>` | Stamped verbatim on every existing record. Goes through the same type-aware encoder used at insert time (int BE, varchar length prefix, numeric scaling, etc.). |
| `:default=seq(<name>)` | The server **reserves a contiguous range** `[start, start+live_count)` from the named sequence in one flock, then assigns the values sequentially as the walk progresses. After the rebuild, the next insert-time `seq(<name>)` call resumes from `start+live_count`. |
| `:default=uuid()` | Fresh UUIDv4 generated per record (`/dev/urandom`). For `varchar:36` fields the canonical 36-char dashed string is stored; for the native `uuid` type the raw 16 bytes are stored. |
| `:default=random(<N>)` | Fresh `N` random bytes per record (`/dev/urandom`), hex-encoded to `2N` characters. The request is **refused pre-flight** if `2N` exceeds the field's storage cap — no rebuild is started in that case. |
| `:auto_create` / `:auto_update` | **Inert during backfill.** These are insert/update-time generators — the original record's creation timestamp is unknown, so stamping `now()` on every row would lie about history. Existing records keep zero bytes for this field; future inserts/updates fire the generator as normal. |
| (no modifier) | Existing records' bytes for the new field are zero. Decoders render that as the type's "absent" form (empty string for varchar, `0` for int, etc.). |

### Notes

- Existing record count and hash routing are preserved.
- Full object rebuild — scales with object size. Not instantaneous on millions of records.
- Sequence allocation is exact at walk start: the live count is read from the kf-header summary, the authoritative source of record counts in v2.
- **Every object is packed** (2026.12.1 removed the legacy layout). Existing rows get the field's declared `:default=` (literal or computed) if there is one; otherwise NULL for a nullable field. A `:not_null` field with no default is refused while the object has any record (`Field 'x' is NOT NULL and has no default; existing rows cannot be backfilled`). The new field list may use the packed grammar (`varchar` bare or `varchar:N` up to 4194304, `numeric`, `numeric:P[,S]`, `currency`). A default that cannot be stored in the field (`random(4)` into an `int`, `uuid()` into `varchar:20`, `random(N)` outside 1..256, a `seq(...)` range whose last value does not fit, an unparsable literal) is **refused before any row is written**, and the failed request is rolled back: `fields.conf`, rows and indexes are left unchanged (a `seq` range that was already reserved is not returned — the sequence just skips it). A `:not_null` field with no default is refused up front, before the rebuild starts.
- `seq(<name>)` backfill assigns values in **shard-scan order** (kf shard 0, 1, … and, within a shard, keyfile slot order — i.e. hash order, **not** insertion or key order). The set of values is exactly `[start, start+live_count)`.
- The number of fields (tombstoned included) is capped at 256; `vacuum compact` reclaims tombstoned slots.

## edit-field

Edit one or more existing fields in place — same-type only. Used to grow/shrink a `varchar`, widen/narrow an integer family field, change a `numeric`'s scale, widen `float → double`, or append / rename / widen an `enum`. Each spec line is limited to 65,535 bytes (see [limits](../reference/limits.md)); requests containing a longer spec fail with an explicit error.

```json
{
  "mode": "edit-field",
  "dir": "<dir>",
  "object": "<obj>",
  "fields": [
    "name:varchar:200",
    "age:long",
    "balance:numeric:18,4"
  ]
}
```

For enum renames, set `"allow_rename": true` at the top level — without it, any change at an existing enum position is rejected (renames are easy to typo and would silently relabel every existing record):

```json
{
  "mode": "edit-field",
  "dir": "acme", "object": "items",
  "fields": ["color:enum(crimson,green,blue,yellow)"],
  "allow_rename": true
}
```

CLI shortcut (single-field — JSON form covers batch):

```bash
./shard-db edit-field <dir> <obj> 'name:varchar:200'
```

### What changes are allowed

| Edit | Rule |
|---|---|
| `varchar:N → varchar:M` | Grow always allowed. Shrink refused **pre-flight** if any live record's content length exceeds `M`. |
| Integer family (`short ↔ int ↔ long`) | Widen always allowed (sign-extension preserves negatives). Narrow refused **pre-flight** if any live record's value falls outside the new type's `[-2^(N×8-1), 2^(N×8-1) − 1]` range. |
| `numeric:P,S1 → numeric:P,S2` | Scale-up multiplies the stored `int64` by `10^(S2−S1)`; refused pre-flight if any value would overflow `int64`. Scale-down divides and **truncates toward zero** (matches Postgres). |
| `float → double` | Always allowed; IEEE 754 widen, no validation needed. |
| `enum(a,b,c) → enum(a,b,c,d,…)` (append) | Always allowed. Existing records keep their byte index; new value gets the next index. No rebuild needed; only `fields.conf` is updated. |
| `enum(a,b,c) → enum(a,b,c,…257+ values)` (auto-widen 1B → 2B) | Allowed. Triggers a full record rebuild (zero-extends each record's byte index) and, when the field has a bitmap index, rewrites it with the wider encoding. |
| `enum(a,b,c) → enum(x,b,c)` (rename at position) | Requires `"allow_rename": true` in the request body. Existing records keep their byte index; the displayed value changes. Without the flag, refused. |
| `enum(a,b,c) → enum(a,b)` (remove) | **Always refused.** Records reference values by position; removing would corrupt every record using the dropped value. |
| `enum(a,b,c) → enum(c,a,b)` (reorder) | **Refused** (caught by the position-by-position diff — same shape as remove). |
| `enum(…) → enum(…)` narrow 2B → 1B | **Refused.** Records that hold an index ≥ 256 would lose data. |

**Packed-layout objects (2026.11.1).** The same edits are supported, with these rules:

| Edit | Rule on packed objects |
|---|---|
| `varchar:N ↔ varchar:M ↔ varchar` (bare) | Every direction is allowed. Every existing row is validated first; the edit is refused (no change) if any value is longer than the new cap. |
| `numeric:P,S ↔ numeric:P2,S2 ↔ numeric ↔ currency` | Every direction is allowed. Reducing the scale **rounds half away from zero** (`1.0050 → 1.01`, `-1.0050 → -1.01`). The edit is refused (no row changes) only when a rounded value's integer part no longer fits `P−S` digits (`99999999.9999 → numeric:10,2` is refused). |
| Integer family, `float → double`, enum append/rename/1B→2B widen | As in the table above, validated per row. |

All-or-nothing: the pre-flight and `dry_run:true` run the same per-row conversion as the rebuild, so a refusal means nothing changed. An edit that changes no stored encoding (default, `:not_null`, enum append/rename within the same width) rewrites `fields.conf` only (`"rebuilt":false`).

**Other cross-type edits are hard-refused** with the hint: use `add-field <new> + remove-field <old> + bulk-update` and migrate the data explicitly.

### What happens

1. Takes the object's **write lock** (`objlock_wrlock`).
2. Refuses immediately if the `schema.conf` storage-version slot is not `2` (only v2 slotcask objects exist; a pre-2026.05.5 v1 root must be upgraded through that historical release's `./migrate`).
3. Parses every edit spec; refuses on unknown field name, tombstoned field, duplicate edit in the same request, invalid type, or cross-type change.
4. Builds the new packed `TypedSchema` from the kept declarations with the edits applied (field positions unchanged).
5. **No-op fast path** — if no field's encoding actually changed (a varchar staying the same size with only `:default=...` modifier shift, say), skip the data rebuild and rewrite `fields.conf` only.
6. Otherwise **pre-flight scan**: walks every live record across all keyfile shards and verifies each edited field's value fits the new shape. First violation aborts with `{"error":"Pre-flight failed on field [<name>]: <reason>"}` — no data or schema change.
7. **Rebuild**: runs the same v2 rebuild path used by `add-field` / `vacuum --compact`, but with `transform_field_value()` re-encoding the edited fields per record. Atomic — the original data tree is preserved until the rebuild succeeds. The per-field conversion is the packed converter (decimal re-encode, width change).
8. Rewrites `fields.conf` to lock in the new spec.
9. **Smart reindex**: walks `index.conf` and only rebuilds indexes whose referenced fields actually changed encoding. Indexes referencing untouched fields are skipped — the response carries `indexes_skipped:N` alongside `indexes_rebuilt:N` so operators can verify.
10. Releases the write lock.

### Response

```json
{"status":"edited","fields":N,"rebuilt":true,"slot_size":N,"indexes_rebuilt":R,"indexes_skipped":S}
```

No-op fast path returns `{"status":"edited","fields":N,"rebuilt":false}` — fields.conf updated but no data rebuild ran.

### dry_run

Pass `"dry_run":true` to run every validation step (cross-type refusal, FT_ENUM prefix check, per-record varchar overflow + integer narrowing pre-flight) without writing anything.

```json
{"status":"ok","dry_run":true,"fields":N,"would_rebuild":true}
```

`would_rebuild:false` means every edit is encoding-equivalent — the change would only touch `fields.conf` (e.g. carrying through a new default modifier on an unchanged type). Useful before running a same-type narrow on a large object.

### Notes

- **Default modifier carry-through**: when a new edit spec OMITS `:default=...` / `:auto_create` / `:auto_update`, the modifier from the OLD `fields.conf` line is preserved — `edit-field age:long` against an existing `age:int:default=42` keeps `:default=42`.
- **Changing a default**: include the new modifier on the edit spec, e.g. `edit-field age:int:default=99`. Supported forms: `:default=<literal>`, `:default=seq(<name>)`, `:default=uuid()`, `:default=random(N)`, `:auto_create`, `:auto_update`. The new modifier affects **future inserts only** — existing records keep their stored values. For a one-shot backfill of existing records, use `add-field <new-name>` with the modifier, then `bulk-update` and `remove-field <old-name>`.
- **Indexed fields**: a varchar grow that doesn't shrink content, an integer widen, or any encoding-changing edit on an indexed field rebuilds only that index (smart reindex). Queries on the indexed field continue to resolve to the same records post-edit.
- Full object rebuild — scales with object size, not slot count. Not instantaneous on millions of records. Holds the wrlock for the duration.

### NOT NULL constraints on edit-field

`edit-field` resolves nullability with the same carry convention as
defaults:

- **Omission carries the constraint forward** — `edit-field age:long`
  against `age:int:not_null` keeps `:not_null` (emitted canonically as
  `age:long:not_null`). An edit never silently drops the constraint.
- **Default and nullability resolve independently, emitted canonically** —
  the rewritten line is always `base + exactly one default modifier + at
  most one trailing nullability token`. `edit-field m:varchar:40:not_null`
  against `m:varchar:20:default=zz` writes `m:varchar:40:default=zz:not_null`;
  swapping the default keeps the flag; both ride along through type
  resizes.
- **Removal is the explicit trailing token `:nullable`** —
  `edit-field m:varchar:40:nullable` drops the constraint and the token
  itself is never persisted (it is a directive, not a stored modifier).
  Removing `:not_null` is always legal — no scan. A fresh
  create-object/add-field line may also carry `:nullable` verbatim; it
  loads as unconstrained.
- **Adding `:not_null` requires a zero-NULL proof.** Before the edit is
  applied (and before `dry_run` reports — a dry run predicts the
  refusal), the engine runs one read-only, strict, generation-aware scan
  of the object's live records and counts NULLs in that field:
  - `{"error":"cannot add :not_null to field 'm': 1 record(s) have NULL"}`
    — nonzero NULLs; the schema is untouched.
  - `{"error":"cannot add :not_null to field 'c': record scan failed
    (unreadable record?) — run vacuum-check/reindex first"}` — the scan
    itself failed (unreadable record, invalid live reference, unopenable
    object). Fail-closed: the edit is refused, never applied on partial
    evidence.
  The scan validates every live keyfile reference against its segment
  record in a single pass — nothing is silently skipped. Legacy-generation
  records (pre-2026.10.2 encodings) count as NULL exactly when their next
  rewrite would convert them to NULL. Existing NULLs are never rewritten
  by the gate — backfill them first (e.g. `bulk-update` the field to a
  real value), then re-run the edit.
- `create-object` and `add-field` accept `:not_null` freely — new fields
  are never NULL (add-field backfills/rebuilds existing records).

## rename-field

Metadata-only; no data rewrite.

```json
{
  "mode": "rename-field",
  "dir": "<dir>",
  "object": "<obj>",
  "old": "email_addr",
  "new": "email"
}
```

### What happens

Forward-only order, so a failure or crash at any step leaves a correct (at worst unindexed) field and never a live index spec over missing files:

1. Index specs naming the old field (plain, typed `:bitmap` / `:trigram` / `bitmap(N)`, and composite parts) are taken off `index.conf` (queries scan meanwhile, results stay correct).
2. `fields.conf` is rewritten with the new name (checked write, durable publish).
3. The per-shard index directories are moved (`indexes/<old>/` to `indexes/<new>/`, composites such as `a+b` included): a directory rename, no rebuild.
4. The new-name specs (type suffix kept) are published to `index.conf`; caches are invalidated.

Stale index specs or directories still naming the new name are removed first. If a step fails after `fields.conf` changed, nothing is renamed back: the reply says which specs to restore with `add-index`. A publish whose parent-directory sync is unconfirmed continues and the reply carries `"warning":"directory sync unconfirmed"`.

### Constraints

- `new` must satisfy the field-name rule (see [create-object](#create-object)) and must not equal any active field ignoring case: a case-only rename (`name` to `Name`) is refused.
- `old` is only looked up, so fields whose names predate the rule stay renamable.

Response: `{"status":"renamed","old":"...","new":"..."}`.

## remove-field

Tombstones one or more fields. Bytes stay reserved in every record's payload until [`vacuum --compact`](#vacuum) runs.

```json
{
  "mode": "remove-field",
  "dir": "<dir>",
  "object": "<obj>",
  "fields": ["legacy_status","deprecated_flag"]
}
```

### What happens

1. Appends `:removed` to each field's line in `fields.conf`.
2. **Auto-drops** any index referencing a removed field (plain, `:bitmap` / `:trigram` / `bitmap(N)`, and composites; `indexes_dropped` counts the removed `index.conf` lines). Order: the specs come off `index.conf` first, then `fields.conf` is tombstoned (checked, durable publish; on failure the original `index.conf` is restored), then the index files are unlinked, so a crash leaves the field unindexed (scan, correct), never a live spec over missing files.
3. Queries treating those fields return empty values. Single `insert`/`update` reject a removed field's name as an unknown field (`unknown field '<name>'`); `bulk-insert` and `bulk-update` still ignore it. After `vacuum compact` purges the tombstone the name is unknown everywhere.

### Why tombstone vs delete

- **Cheap**: no data rewrite until vacuum.
- **Reversible (soft)**: re-adding the same field via `add-field` creates a new column; the old tombstoned bytes stay reserved until compact.

### Reclaiming the bytes

```json
{"mode":"vacuum","dir":"<dir>","object":"<obj>","compact":true}
```

Response from remove-field: `{"status":"removed","fields":N,"indexes_dropped":N}`.

## vacuum

Maintenance — reclaim deleted-record slots, drop tombstoned fields, or reshard.

### Flavors

| Call | What it does |
|---|---|
| `{"mode":"vacuum",...}` | Light, in-place compaction: sparse non-active seg files are pair-merged into denser ones via kf-repoint, then unlinked (a migrated record that lands in a larger free slot has the rest of that slot zeroed and returned to the free pool), and keyfile shards are compacted. Active seg of each stream is never touched. Never rebuilds: since 2026.12.1 a stream count that differs from what this host would pick today (`slotcask_streams_for_nproc()`) no longer promotes the call to a full rebuild — the stream count is fixed at `create-object` and a mismatch is not a correctness issue. Idempotent. |
| `{"mode":"vacuum","compact":true}` | Full rebuild. Drops tombstoned fields, shrinks `slot_size`, reclaims deleted-record space (runs even when there is nothing to drop). Indexes preserved. Supported on packed-layout objects; an object whose every field is tombstoned is refused. |
| `{"mode":"vacuum","splits":N}` | Full rebuild with a new shard count. Re-hashes data; hash routing identity is preserved. **Triggers a full reindex** — see below. `splits` equal to the current value (and no `compact`) answers `{"status":"noop","reason":"no change requested"}`. |
| `{"mode":"vacuum","compact":true,"splits":N}` | Both — compact schema and reshard in one pass. |

### Why `splits` triggers reindex (2026.05.1+)

Each indexed field is sharded into `index_splits_for(splits)` btree files (`<obj>/indexes/<field>/<NNN>.idx`). Changing `splits` changes the per-field shard count, so the on-disk `NNN.idx` files for the old layout become unreachable orphans. `vacuum --splits` runs the strict durable reindex after the data rebuild (since 2026.12.1: an index set whose publication cannot be confirmed durable rolls the reshard back with `Failed to rebuild indexes; original data restored` instead of committing), which:

1. Wipes every per-field idx directory (`indexes/<field>/`).
2. Rebuilds each indexed field at the new `index_splits_for(splits)` shard count.
3. Preserves the index list (`index.conf`) — same indexes, fresh layout.

Plain `vacuum --compact` (no `splits`) leaves indexes alone — the per-field shard count doesn't change.

### What triggers the need

- Many deletes → `vacuum-check` flags objects where tombstoned ≥10% and total ≥1000.
- Removed fields → `compact` to reclaim their bytes.
- Shard skew from growth → `splits:N` to even out load. See [`shard-stats`](diagnostics.md).
- A CPU upgrade or container resize does **not** need a vacuum: the stream count is fixed at `create-object` and a different host CPU count is harmless (2026.12.1 removed the automatic streams conversion from `vacuum` and the auto-vacuum thread).

### Parameters

- `splits`: absent or `null` = no reshard. Otherwise a bare JSON integer or a quoted string of digits, ≥ 1; anything else (`"abc"`, `0`, `-16`, `16.5`, `true`) is refused with `splits must be a positive integer` and nothing runs (2026.12.1; it used to fall back to a light vacuum). A positive value that is not a power of 2 in [4, 4096] is refused with `splits=<n> invalid; must be a power of 2 in {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}`.
- `compact`: absent/`null` = false; `true`, `false`, `"true"`, `"false"` accepted; anything else (`1`, `"yes"`) is refused with `compact must be true or false`.

### Free-space preflight and failures

A full rebuild (`compact`, `splits`, add-field, edit-field) first checks the object's filesystem for about `du(data/) + du(indexes/)` plus 5% plus 64 MiB of free space and refuses with `insufficient free space for rebuild: need about <N> bytes, <M> available` before anything is staged. A rebuild that fails rolls back (`<reason>; original data restored`); a record that cannot be written into the new object names its errno (`Rebuild walk failed: insert into the rebuilt object failed: <strerror>`). If the rollback itself fails, the process stops (see [Crash safety](../concepts/storage-model.md)); the next start completes the rollback or refuses to start. A committed rebuild whose cleanup failed leaves `<obj>/.rebuild_txn.done` (the whole pre-rebuild `data/`) until the next rebuild of that object or the next start removes it; `size` counts it meanwhile.

### Locks

All vacuum flavors take the object's write lock. Normal ops block for the duration of the rebuild.

Response (v2 light path): `{"status":"vacuumed","cleaned":<seg-files-dropped>}`, plus `"segments_skipped":"pending-markers"` and/or `"kf_skipped":"pending-markers"` when segment or keyfile compaction was skipped because commit markers are pending (run `vacuum` again later).
Response (heavy path — `compact` or `splits`): `{"status":"rebuilt","live":N,"splits":N,"streams":N,"slot_size":N,"compact":true|false,"indexes_rebuilt":N}`.
Response (`splits` unchanged, no `compact`): `{"status":"noop","reason":"no change requested"}`.

A full rebuild (`vacuum` with `compact` or `splits`; field add/edit/remove rebuilds) validates every live kf reference before it copies anything. If any live kf entry points to a missing or unreadable segment record, the rebuild aborts with `{"error":"Rebuild aborted: N invalid live kf reference(s); original data restored"}` and leaves the pre-rebuild object intact. Operators should restore from backup or use the previous release's repair tool (2026.07.1 `rebuild-kf`) against a backup copy.

## truncate

Delete all records; schema and index declarations survive.

```json
{"mode":"truncate","dir":"<dir>","object":"<obj>"}
```

- Runs as a rebuild transaction (since 2026.12.1), like `vacuum compact`: the old `data/` is staged aside, a valid empty object is created (an empty keyfile shard per `splits`, one empty segment file per stream), every index in `index.conf` is republished empty with the strict durable reindex, and the transaction commits. `schema.conf`, `fields.conf` (tombstones included), `index.conf`, `tokens.conf`, `files/` and `backup/` are untouched.
- **Stored files are not truncated.** `truncate` removes records only; every file under `<obj>/files/` remains (use `delete-file` / `drop-object` to remove files). A subsequent `restore` sees the live `files/` as non-empty and refuses without `force:true`.
- **Sequences are reset** (like SQL `RESTART IDENTITY`): every `metadata/sequences/*` value — including the `auto_key=seq(...)` sequence and `default=seq(...)` field sequences — starts again from 0. The reset runs only after the commit is proven durable; an interruption after the commit but before the reset leaves the old sequence values until `truncate` is re-run.
- **Crash/failure safety:** a failure or crash before the commit rolls back to the untouched object (old records, valid indexes, old sequences) — at runtime with `truncate failed: <why>; original data restored`, after a crash through startup recovery. A runtime rollback that itself fails stops the process; the next start completes the rollback or refuses to start (see [Crash safety](../concepts/storage-model.md)). After the commit the object is empty and consistent and a restart is accepted (before 2026.12.1 a restart after `truncate` was refused because `data/kf` and `data/streams` were missing, and index files under `indexes/<field>/` survived so indexed aggregates returned phantom groups).
- If the commit's directory sync fails, the reply is `truncate committed (all records and index entries removed) but the commit could not be made durable (directory sync failed: …); the object is already truncated, but a power loss before the storage error is resolved can roll it back, losing writes made after this truncate, until it is re-run successfully; sequences were not reset; …`. The object is empty and keeps accepting writes, but a power loss before the storage error is resolved can still roll the truncate back to the old data, discarding writes accepted since; re-run `truncate` once the storage error is resolved.
- Refused (`truncate refused: …`) while an unfinished rebuild transaction, an interrupted restore stage or a legacy rebuild state exists (restart the daemon to recover it, then truncate), or when `<obj>/data` is not a directory.
- Because `data/` now holds an empty tree, a later `restore` without `force` refuses with `data/ is not empty (use force=true to overwrite)`.
- Takes the object's exclusive lock for the duration (like `vacuum`).

Response: `{"status":"truncated","object":"..."}`.

`recount` was removed in 2026.12.1: record counts live in the keyfile headers and are always current, so it only duplicated `count`. Use `count` (live) and `orphaned` (tombstoned).

## backup

Copies the object's `data/`, `indexes/`, `metadata/`, and `files/` directories plus its `tokens.conf` into a timestamped snapshot under the same root (the backup's `tokens.conf` copy is created `0600`). Restore rules — including the `files/` replace semantics and the live token merge — are documented in [docs/operations/backup.md](../operations/backup.md).

```json
{"mode":"backup","dir":"<dir>","object":"<obj>"}
```

Response: `{"status":"backed_up","path":"<db_root>/<dir>/<obj>/backup/<timestamp>"}` (e.g. `.../t/backup/20260418_153012`).

Backup holds the object's exclusive lock for the whole copy — every request on that object (reads and writes) waits until it finishes, so the copy cannot observe a write, resplit, bitmap-repair marker or `sequence` update in flight.

## Lock model summary

| Mutation | Lock | Blocks |
|---|---|---|
| `add-field`, `remove-field`, `vacuum --compact`, `vacuum --splits` | `objlock_wrlock` | All other ops on this object (reads + writes). |
| `rename-field` | `objlock_wrlock` | Same. |
| `truncate` | `objlock_wrlock` | Same (runs as a rebuild transaction). |
| `add-index`, `remove-index` | `objlock_wrlock` | Same — both unlink()+rebuild index files in place; needs exclusivity against concurrent on-the-fly index writes (2026.07.1). |
| `backup` | `objlock_wrlock` | All other ops on this object (reads + writes). |
| `create-object`, `drop-object` | `objlock_wrlock` (own name) | All other ops on that object name. |
| Normal CRUD / queries | `objlock_rdlock` | Only schema mutations. |

Held only for the rebuild duration. For multi-second rebuilds, clients see temporarily-blocked queries; consider running these in a maintenance window.

See [Concepts → Concurrency](../concepts/concurrency.md) for the full locking story.

## sequence

Named counters per object, stored under `<obj>/metadata/sequences/<name>`. Also the engine behind `auto_key=seq(<name>)` and `:default=seq(<name>)`.

```json
{"mode":"sequence","dir":"acme","object":"invoices","name":"invoice_no","action":"next"}
{"mode":"sequence","dir":"acme","object":"invoices","name":"invoice_no","action":"next-batch","batch":100}
{"mode":"sequence","dir":"acme","object":"invoices","name":"invoice_no","action":"current"}
{"mode":"sequence","dir":"acme","object":"invoices","name":"invoice_no","action":"reset"}
{"mode":"sequence","dir":"acme","object":"invoices","name":"invoice_no","action":"set","value":5000}
```

- `next` → `{"sequence":"invoice_no","value":N}`. `next-batch` with `batch` > 1 → `{"sequence":...,"start":S,"end":E,"count":B}`; absent or `1` keeps the single `value` shape. `batch` must be digits in 1..2147483647 (`invalid batch size` otherwise).
- `name`: 1-128 bytes; no `/ \ : + "`, no control characters, no leading `.`, no `.lock` suffix, no `.tmp.` (`invalid sequence name`). The same rule applies to `auto_key=seq(...)` and `default=seq(...)` when an object or field is created or edited; existing objects with older names keep working.
- Allocation is durable and serialized per sequence. The server reserves values in blocks of 100 (one temp file, fdatasync, rename per block) and hands them out from memory, so while it runs the counter file holds the reserved upper bound, not the last value issued. Clean shutdown and `backup` write the unused values back; a crash or kill skips at most 99 values. A value is never issued twice. A batch larger than what is left in the block stays contiguous.
- `current` reports the last value issued and creates nothing (a never-used sequence reports 0); it can wait behind a block reservation in progress. After a crash it reports the reserved bound.
- A `byte` sequence field is a poor fit: one crash can skip most of its range.
- A counter file that is empty, non-numeric, negative or at the maximum makes `next`, auto-key inserts and `default=seq()` inserts fail with `sequence state corrupt or exhausted`. Repair it with `set` to the highest value already handed out. `reset` is `set` to 0 and is only safe for a sequence nothing has used, otherwise later inserts reissue existing keys.
- `set` takes `value` (digits only, 0 to 9223372036854775806; `invalid value` otherwise) and, like PostgreSQL's `setval`, may move the counter backwards. On an `auto_key=seq` object an insert of an existing key is an upsert, so a backwards `set` overwrites those records: check the highest key in use first. `sequence` is a data-write mode, so any `rw` token for the object can `set`, exactly as it can `reset`.
