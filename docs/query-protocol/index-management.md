# Index management

Create and drop btree, bitmap, and trigram indexes. For the conceptual model and type trade-offs, see [Concepts → Indexes](../concepts/indexes.md).

## add-index

### Single field

```json
{"mode":"add-index","dir":"<dir>","object":"<obj>","field":"email"}
```

Optional `"force":true` rebuilds even if the index already exists (useful after suspected corruption).

### Explicit type suffix

Suffix the field name to pick a non-default index type:

```json
{"mode":"add-index","dir":"<dir>","object":"<obj>","field":"status:bitmap"}
{"mode":"add-index","dir":"<dir>","object":"<obj>","field":"status:bitmap(32)"}
{"mode":"add-index","dir":"<dir>","object":"<obj>","field":"body:trigram"}
```

| spec | type | files written | use for |
|---|---|---|---|
| `field` | btree (bitmap for a declared bare bool/enum name — promote rule) | `<field>/<NNN>.idx`; `<field>/<NNN>.bm` shards when a bare bool/enum name promotes | default — every field type |
| `field:btree` | btree (explicit) | same | force btree on bool/enum (bare name would promote to bitmap) |
| `field:bitmap` | bitmap, cap=256 | `<field>/<NNN>.bm` (1:1 with data shards) | low-cardinality varchar, fast eq/in/neq |
| `field:bitmap(N)` | bitmap, cap=`N` | same | override default cap (`N ∈ [2, 65535]`) |
| `field:trigram` | trigram | `<field>/<NNN>.tg` (btree fan-out curve) | varchar substring search (`contains` / `i_contains`) |

A field may have multiple index types simultaneously (e.g. both `username` and `username:trigram`). The planner picks per-query.

**Spec contract (`create-object`, `add-index`, `add-indexes`):** the field must exist and be active (a missing or tombstoned field answers `index field [x] not found`), `:bitmap` needs a `bool`, `varchar` or `enum` field, `:trigram` needs a `varchar` field, composites (`a+b`) are btree-only with distinct, non-empty parts, and an explicit bitmap cap is in `[2, 65535]`. A spec naming the same canonical index twice in one `create-object` is refused. Lines already in `index.conf` are never re-validated, so objects created by older releases (for example an `age:bitmap` on an `int`) keep rebuilding through `add-field`, `edit-field`, `vacuum` and `reindex`.

### Multiple fields (parallel build)

```json
{"mode":"add-index","dir":"<dir>","object":"<obj>",
 "fields":["email","status","city+country"]}
```

Builds all listed indexes in a **single shard scan** — much faster than calling `add-index` once per field on large objects.

### Composite

Concatenate field names with `+`:

```json
{"mode":"add-index","dir":"<dir>","object":"<obj>","field":"country+zip"}
```

Stores the concatenation of `country` + `zip` as the index key. Accelerates queries filtering on `country` alone (leading prefix) or on `country AND zip`. Does **not** help queries filtering on `zip` alone.

### Behavior

- If the index already exists and `force:true` is not set: `{"status":"exists","field":"..."}`.
- A spec (or `fields[]` element) longer than 255 bytes, or whose canonical `index.conf` line would be (e.g. an auto-promoted `:bitmap` suffix on a long bool name), is refused with `index spec too long (max 255 bytes)` — the same limit `create-object` enforces (2026.11.3; `fields[]` entries used to be dropped silently).
- Build pipeline by type:
    - **btree** — external-merge sort: per-kf-shard parallel walks spill sorted runs to temp files; per-output-shard k-way merge feeds a streaming `bulk_build`. Bounded per-worker memory (`INDEX_BUILD_BUDGET_MB`), tight prefix-compressed leaves. Files: `<obj>/indexes/<field>/<NNN>.idx` (`index_splits_for(splits)` shards).
    - **bitmap** — parallel kf-shard walks write `bm_set` directly into mmap'd `.bm` files. No accumulation (mmap is the durable store). Files: `<obj>/indexes/<field>/<NNN>.bm` (1:1 with data shards).
    - **trigram** — same external-merge pipeline as btree, but each record contributes one entry per distinct trigram. Files: `<obj>/indexes/<field>/<NNN>.tg` (BTRH btree format, `index_splits_for(splits)` shards).
- Updates `<obj>/indexes/index.conf`.
- Invalidates `g_idx_cache` for the object.

Response (single): `{"status":"indexed","field":"email","records":N,"duration_ms":T}`.
Response (multi): `{"status":"indexed","count":3,"records":N,"duration_ms":T}` (or `{"status":"ok",...}` if all fields were typed and no btree work happened).

## estimate-index

Projects the on-disk size and per-record trigram count for a hypothetical trigram index before committing to the build. Useful for capacity planning on large objects.

```json
{"mode":"estimate-index","dir":"<dir>","object":"<obj>","spec":"body:trigram"}
```

Samples up to 1024 live records, extracts distinct trigrams per record, returns aggregated stats:

```json
{"records":N,"sample_size":S,"avg_distinct_trigrams":A,"estimated_entries":E,"estimated_disk_bytes":B}
```

`records` is the live record count (64-bit); `estimated_entries` is `floor(records × avg_distinct_trigrams)`. Records whose field is NULL (or unreadable) are skipped and do not count toward `sample_size`. Since 2026.11.3 the field is read from the packed record layout (earlier releases decoded it with the removed legacy layout and reported garbage averages).

Only `:trigram` specs are supported today (btree and bitmap sizes are derivable from `live × per_entry` directly). See [Concepts → Indexes](../concepts/indexes.md#trigram-cost-notes) for the cost model.

## remove-index

### Single field

```json
{"mode":"remove-index","dir":"<dir>","object":"<obj>","field":"email"}
```

**`field` is the index name as stored in `index.conf`** — bare (`"email"`) for a plain btree index, or with the type suffix (`"email:trigram"`, `"status:bitmap"`) for a typed one. An exact line match always wins. A request WITHOUT a suffix that matches no line exactly removes the single line whose field name equals it (`remove-index tag` removes `tag:bitmap`); when several lines match (`name:bitmap` and `name:trigram`) the request is refused with `ambiguous index [...]` and the lines are listed. A request WITH a suffix matches exactly only (`tag:btree` never removes `tag:bitmap`).

```json
{"mode":"remove-index","dir":"<dir>","object":"<obj>","field":"body:trigram"}
```

### Multiple

```json
{"mode":"remove-index","dir":"<dir>","object":"<obj>","fields":["email","body:trigram","city+country"]}
```

Same resolution rule applies per entry; every entry is resolved first, so one ambiguous entry refuses the whole batch with nothing changed, and `index.conf` is published once for the whole batch. Entries longer than 255 bytes are ignored in the array form; use the single-`field` form to remove an over-long line.

### Behavior

- Matches the `field`/`fields` value **exactly** against a line in `index.conf`, then unlinks the appropriate files by that line's type:
    - **btree** → `<NNN>.idx` files + the `<field>/` directory
    - **bitmap** → `<NNN>.bm` files + bm_cache invalidation + the `<field>/` directory
    - **trigram** → `<NNN>.tg` files + btree_cache invalidation + the `<field>/` directory
- No match (wrong name, wrong/missing type suffix, or already removed) → `{"status":"not_indexed","field":"..."}`, not an error.
- Rewrites `index.conf` without the removed entry. Every other line is copied through unchanged, however long; a read or write error aborts the rewrite and leaves the original file untouched (`Failed to rewrite index.conf: <strerror>`).
- An `index.conf` line longer than 255 bytes (only possible by hand-editing, or from an `add-index` of a 256-299-byte spec before 2026.11.3) is never built or maintained — every reader skips it and logs it. Remove it with the single-`field` form and its exact text: the line is deleted and no index files are touched.
- Invalidates `g_idx_cache` for the object.
- Idempotent: removing an already-removed (or never-existent) index is safe and returns `not_indexed`, not an error.

Response (single): `{"status":"removed","field":"email"}` or `{"status":"not_indexed","field":"..."}`.
Response (multi): `{"status":"removed","count":N,"not_indexed":M}`.

### Post-removal behavior

Queries referencing the dropped field fall back to full-shard scan. Re-add the index if the workload is query-heavy on that field.

## Composite naming rules

- Fields joined with `+`: `"status+created"`, `"country+zip+city"`.
- Name must match **exactly** when removing — no spaces, no alternate orderings.
- Up to 16 fields per composite.
- Don't use `+` in regular field names.

## What `add-field` / `remove-field` / `vacuum --splits` do to indexes

- `remove-field` **automatically drops** any index referencing the removed field (including composites). You don't need to call `remove-index` separately.
- `add-field` doesn't create indexes for the new field. Call `add-index` if you want one.
- `rename-field` renames the `indexes/<field>/` directory (all `NNN.idx` files travel with the rename) and updates composite references.
- `vacuum --splits` triggers a **full reindex** because the per-field idx-shard count is `index_splits_for(splits)` — changing splits changes the layout. See [Schema mutations → vacuum](schema-mutations.md#vacuum).

## CLI shortcuts

```bash
./shard-db add-index <dir> <obj> <field> [-f]      # -f forces rebuild
./shard-db remove-index <dir> <obj> <field>
```

For batch adds/removes, use the JSON mode above.

## Inspection

```bash
cat $DB_ROOT/<dir>/<obj>/indexes/index.conf      # registered indexes (one per line, canonical form)
ls  $DB_ROOT/<dir>/<obj>/indexes/                # one directory per indexed field
ls  $DB_ROOT/<dir>/<obj>/indexes/<field>/        # per-shard files: NNN.idx (btree), NNN.bm (bitmap), NNN.tg (trigram)
```

`index.conf` lines are canonical specs: bare `field` for btree, `field:bitmap`, `field:bitmap(N)`, or `field:trigram`. A field with multiple index types appears on multiple lines. Use [`stats`](diagnostics.md) to see the B+ tree mmap cache hit rate (`bt_cache.hits / misses`) which covers both `.idx` and `.tg` files; bitmap cache stats appear under `bm_cache.*`.

Stale orphan files from a previous, higher `splits` value would survive `add-index` (it only writes `0..index_splits_for(splits)-1`); use `./shard-db reindex <dir> <obj>` to wipe and rebuild every per-field idx directory cleanly.

## reindex

```json
{"mode":"reindex"}
{"mode":"reindex","dir":"<dir>"}
{"mode":"reindex","dir":"<dir>","object":"<obj>"}
```

Rebuilds every index of every matching object from the data shards. Since 2026.11.3 every object uses the strict durable build: an object whose new index files cannot all be confirmed durably published counts as failed (`{"error":"reindex failed",...}`) instead of reindexed. An `object` that matches no `schema.conf` line answers `Object [<obj>] not found`; a `dir` alone that is not registered answers `Unknown dir: <dir>`.

Response: `{"status":"reindexed","objects":N,"skipped":N,"indexes":N,"duration_ms":T}`. When `index.conf` lines longer than 255 bytes were skipped, both this reply and the `reindex failed` error carry `"skipped_invalid_specs":N` (the log names each file and line number). A line that names a field `fields.conf` does not declare (a hand-edited, stale spec) is skipped the same way — logged as a `WARN` and counted in `skipped_invalid_specs` — and the object's valid indexes are still rebuilt. Such a line makes `vacuum compact`/`splits`, add-field, edit-field and `truncate` refuse up front (`index.conf names unknown field <f> (index spec <spec>); remove that spec with remove-index first`); remove it with `remove-index` and the exact spec text (for a composite, the whole `a+b` spec).

## When to force-rebuild

`force:true` on `add-index` drops and re-creates the index from a fresh shard scan. Reasons:

- You suspect `.idx` corruption (rare — the server refuses to read corrupt trees on open).
- You added/removed many records in ways that could have skewed leaf layout (the tree is self-rebalancing, but a one-shot rebuild yields optimal page layout).
- You're migrating / resharding and want a known-good state.

Force-rebuild has the same cost as initial build — O(N) scan, B+ tree bulk-load. Normal index maintenance is incremental (updated on every write) and doesn't need rebuilds.
