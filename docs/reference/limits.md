# Limits

Hard caps and practical bounds. Everything here is enforced at compile time unless noted.

## Hard-coded constants (`src/db/types.h`)

| Constant | Value | Meaning |
|---|---|---|
| `MIN_SPLITS` | 4 | Minimum kf-shards per object at `create-object`. At the floor, `index_splits_for(4) = 1` per-field idx shard — a small object keeps a single idx file per indexed field while giving tiny deployments the smallest useful shard count. |
| `DEFAULT_SPLITS` | 4 | Used by `create-object` when `splits` is omitted or 0. Tuned for the common sub-1M-row case (4 shards × 512K-slot shards ≈ 1.5 M records at the 75 % trigger); specify `splits` explicitly for larger workloads. |
| `MAX_SPLITS` | 4096 | Maximum shards per object. Filename is `NNN.kf` (3 hex digits), so this is structural — not a policy knob. |
| Allowed `splits` set | `{4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}` | `splits` must be a power of 2 in this set. Other values are rejected at `create-object` and `vacuum --splits`. |
| `MAX_KEY_CEILING` | 1024 bytes | Hard upper limit on per-object `max_key`. Keys are stored raw inside each segment record (length-prefixed by `klen` in the 24B seg header). |
| `MAX_FIELDS` | 256 | Max fields per typed schema (bumped from 64 in 2026.04.2). |
| `MAX_LINE` | 65 536 bytes | Internal buffer size for queries and intermediate strings. |
| `MAX_AGG_SPECS` | 32 | Max aggregate specs in one `aggregate` query; more answers `too many aggregates (max 32)` (JSON and NQL). |
| `MAX_CRITERIA_DEPTH` | 16 | Maximum nesting depth of AND/OR criteria trees. |
| `MAX_INTERSECT_LEAVES` | 8 | Maximum number of indexed AND-leaves the planner will intersect via `PRIMARY_INTERSECT`. Trees with more eligible leaves fall back to `PRIMARY_LEAF`. |
| Per-kf-shard slot growth | 2^31 slots | Auto-resplit doubles a shard's slots at ~75–80 % load up to the ENG-13 growth ceiling of 2^31 slots (≈1.6 billion records per shard at the 75% trigger; at the minimum `splits = 4` an object holds at most ≈6.4 billion records, and the ceiling scales as splits × 1.6 billion). At the cap, request-path writes needing a new slot on the shard are refused until `vacuum --splits=N`: bulk stages fail closed with a rate-limited `KF_SHARD_CAP` log line and a per-record "kf shard full" error; single new-key inserts are refused at ≥75% load; single-write updates of existing keys and marker replay continue (bulk stages refuse every write to the shard, updates included). Below the cap the only transient refusal is a bulk-insert shard stage that fails closed while that shard's growth is temporarily impossible (`BULK_STAGE_UNGROWN`; retry). When the sizing table says the object outgrew its splits, a `RESHARD-HINT` log line fires and the nightly auto-reshard sweep (default on) widens it — at normal sizing the ceiling is never reached. |
| `SLOTCASK_MAX_STREAMS` | 16 | Maximum streams per object (segment-write lanes). Actual count picked from nproc at `create-object` time. |
| `SLOTCASK_SEG_MAX_BYTES` | 128 MB | Segment file rotation point. |
| kf resplit trigger | 75 % (inline) / 50 % (pre-grow) | Shard doubles in place when `header.total × 4 ≥ capacity × 3` (75 %, inline path). Bulk-insert pre-grow triggers at 50 % (`count × 2 ≥ slots`). |
| `SLOW_QUERY_RING` | 64 | Recent-slow-queries ring buffer size (memory-resident). |
| `DIRS_BUCKETS` | 2048 | Hash bucket count for the in-memory `dirs.conf` cache. |

Changing these requires recompiling. Most don't need to change.

## Record-level limits

| Thing | Limit | Notes |
|---|---|---|
| Key length | `max_key` bytes (per-object, max 1024) | Set at `create-object`. Keys longer than this error on insert. |
| varchar content | 4 194 304 bytes (4 MiB) | Bare `varchar` and `varchar:N` up to 4 MiB; ceiling+1 is rejected with no record written. (The removed legacy layout capped content at 65 535 bytes via a uint16 length prefix.) |
| numeric precision / scale | P ≤ 1000, S −1000..1000 | `numeric:P,S` on packed objects. Legacy: S ≤ 18, value must fit a scaled int64. |
| bare numeric digits | 131 072 integer + 16 383 fractional | Bare `numeric` on packed objects; one more digit in either part is rejected. |
| Total record payload | derived | Sum of typed-field sizes (`value_size` in `describe-object`). Not user-configurable. Stored in segment files; the 24-byte seg header + `klen` bytes of key precede it. |
| Per-kf-shard live records (default tier) | 6.3M | Resplit ceiling × 80 % load. The 2^31-slot growth ceiling is the hard limit above this; a `splits=4096` object can hold tens of billions of live records before any single shard approaches it. |
| Fields per object | 256 | `MAX_FIELDS`. Includes tombstoned fields until compact. |
| New field name | 127 bytes, ASCII `[A-Za-z0-9_.-]` | First character a letter, digit or `_`; not `index.conf` / `index.conf.*` (ignoring case); unique ignoring case. Existing names are not re-validated. |
| Loaded objects per process | 65 536 | The typed-schema cache holds one entry per object that has been loaded, grown on demand (it used to be 256 fixed slots, so the 257th object in a process could not load at all). Entries are allocated when first used. A load past the cap fails with a logged `typed schema cache cannot store the schema (No space left on device)`; dropping objects frees entries for reuse. |
| Field-definition length | 65 535 bytes | One `fields.conf` line — the same string in `create-object` / `add-field` / `edit-field` `fields[]`. Bounds the enum value list (≈13k four-char values; the 65,535-value enum ceiling is storage-side — the line cap binds first for longer values). Enforced identically on the wire and on reload, so an accepted schema re-reads faithfully. **Downgrade hazard:** binaries older than 2026.10 truncate `fields.conf` lines at 511 bytes at load — objects with field definitions above the old limit must not be opened by older binaries. |
| Default-literal length | 255 bytes | A `:default=<literal>` is carried in a 256-byte `TypedField.default_val`. `create-object` / `add-field` / `edit-field` reject longer literals with an explicit error (previously they were accepted and silently truncated). Lines on disk with longer literals — older binaries or hand edits — load with a logged truncation warning, and `edit-field` refuses a rewrite that would silently drop one. |

## Query-level limits

| Thing | Limit | Notes |
|---|---|---|
| `limit` per query | `GLOBAL_LIMIT` (default 100 000) | Default applied when `limit` is omitted or ≤ 0. Per-query `limit` overrides without clamp — there is no server-side ceiling. |
| Aggregates per query | 32 | `MAX_AGG_SPECS`; above the cap answers `too many aggregates (max 32)`. |
| `criteria` length | bounded by `MAX_REQUEST_SIZE` | No hard count cap, just the request-size ceiling. |
| AND/OR criteria depth | 16 | `MAX_CRITERIA_DEPTH`. Empty `or:[]` / `and:[]` rejected. |
| AND-intersection leaves | 8 | `MAX_INTERSECT_LEAVES` — beyond this the planner picks single-leaf primary. |
| `join` chain length | 16 | Hard cap for JSON and NQL (`--join`); a 17th entry answers `too many joins (max 16)`. Each join adds a per-record lookup; keep it short. |
| Composite index arity | 16 fields | Hard-coded in `IndexScanCtx`. |
| Per-query intermediate buffers | `QUERY_BUFFER_MB` MB (default 256) | Enforced at every collection site (collect-hash, KeySet, aggregate buckets, sort buffers, trigram intersect, bitmap deferred candidate batches, unordered indexed-find record batches, criteria `bulk-update` / `bulk-delete` match sets and their write chunks, within one budget). Exceeded → `query memory buffer exceeded` error and the server keeps serving. Bulk writes use the reserve-upfront check described in the bulk-insert row below (criteria update and bulk-delete chunks use what the retained keys leave and validate all chunk boundaries before the first write). The bitmap deferred collector (bitmap-primary streaming finds holds candidate hashes per walk thread until the walk's locks drop) is bounded by the same budget and treats exceed as a hard error (not a truncated partial result). A btree-driven single-leaf `count` whose candidates exceed the budget falls back to a full-record count and returns the true number. An indexed-find record batch that does not fit is retried at half size; a single record larger than the budget fails the query (raise `QUERY_BUFFER_MB` if such records must be returned) — after the response has started, so it does not produce the `query memory buffer exceeded` object: the response is left unterminated, like other mid-stream record errors. This batch budget is separate from the candidate (KeySet) budget and from the per-row join/emit allowance, each up to `QUERY_BUFFER_MB`, so one such query can hold several allowances at once. The `fetch` keyset walk also charges its lazily grown selection heap (at most `min(shard live, remaining offset + limit)` × 24-byte entries) against the same budget; a very deep offset on a very large shard can answer `query memory buffer exceeded`. |
| Bulk-insert / bulk-update request size | the request's real footprint, within `QUERY_BUFFER_MB` (default 256) | Checked once up front: the source (JSON parsed in place), values, row arrays (each record's row and engine record carry its 16-byte key hash), escaped, converted, generated and update keys (plain insert keys stay in the source), duplicate and shard-grouping state, the storage engine's per-record commit state, old-value buffers, index staging and btree bulk-merge memory (estimated from one header probe per touched btree index file per request (files reachable by the request rows’ record-key routing; fallback to all files if routing is unknown); trigram uses the in-place btree scratch bound) are added up across the largest K shards (K = IO pool size). If the schema-maximum old-size bound does not fit, up to 512 evenly spaced old records from up to 4 shards are sampled (at most 64 MiB read) and the need is recomputed. Still over budget → one error before anything is written: `out of memory (query memory budget exceeded: needs about N MB, raise QUERY_BUFFER_MB or reduce the request size)`. Sampling can let RAM exceed the setting (a few large unsampled old records) or refuse a request that would just fit; a refused insert may still consume auto-key sequence values. Numeric `$incr` and per-row constructor checks keep their own limits (an unusually large single row can still fail after a sample or concurrent growth; a one-row request writes nothing). `dry_run` does not predict these refusals. `bulk-delete` charges its key list or match set and runs in chunks that fit the rest; an oversized key list or record refuses the whole delete before any write. Split the request or raise `QUERY_BUFFER_MB`. Earlier source-read failures still report `cannot read packed insert source within query memory limit`. |
| Concurrent queries in-flight | `MAX_CONCURRENT_QUERIES` (default auto = `max(4, min(nproc, 32))`) | Hard cap on simultaneously-running queries. Exceeded → immediate `{"error":"server at capacity"}` response so the client can retry without holding the TCP thread. `MAX_CONCURRENT_QUERIES × QUERY_BUFFER_MB` per collection site in use bounds query-buffer RAM (an indexed find can hold its candidate set, one record batch and a per-row join/emit allowance at once, each up to `QUERY_BUFFER_MB`). |
| Per-request statement timeout | global `TIMEOUT` (db.env, seconds) or per-request `timeout_ms` (override) | Disabled when both are 0. Before the first find row: one `query_timeout` error document; after rows: envelope formats stay unterminated, CSV aborts the connection. Bulk writes: checked last just before the first write. |
| `INDEX_PAGE_SIZE` | 1024–65536 bytes, default 4096 | Parsed with `atoi` semantics (leading decimal digits kept, trailing text ignored; quoted values fall back to 4096). Out-of-range or trailing-text values log a WARN naming the effective size. The btree header stores no page size, so raising/changing it for an existing root requires `reindex` (existing indexes remain addressed at the size they were built with). No power-of-two requirement. |
| Request size (one JSON line) | `MAX_REQUEST_SIZE` (default 32 MB) | Configurable per install. |
| Response size | no cap | Bounded by `QUERY_BUFFER_MB` (intermediate buffers) + the caller-supplied `limit`. |

## File storage limits

| Thing | Limit | Notes |
|---|---|---|
| Filename | 255 bytes, plain basename | No `/`, `\`, `..`, control chars, or the reserved `.upload-tmp.<digits>.<digits>` shape. |
| File size (base64 variant) | ~24 MB at default config | Bounded by `MAX_REQUEST_SIZE / 1.33`. Raise `MAX_REQUEST_SIZE` to lift. |
| `get-file` reply | `MAX_REQUEST_SIZE` base64 bytes (or `MAX_LINE` when unset), every transport | A file whose base64 would exceed the cap is refused with `file too large for get-file ...; use get-file-path`. This holds for embedded/npm callers too, so files stored over the cap are only readable via `get-file-path`. |
| File size (server-local variant) | unbounded | Limited only by disk. |
| `list-files` walk cost | O(file count) | Single `opendir(<obj>/files)` + `readdir` loop; comfortable up to several million files on ext4/XFS. |

## Concurrency limits

| Thing | Default | Notes |
|---|---|---|
| `THREADS` (parallel-pool workers) | 0 → `4 × nproc`, min 4 | Drives every parallel hot path: shard scans, parallel index builds, indexed find/count/aggregate fan-out, bulk-insert phase 2. |
| `WORKERS` (server thread pool) | 0 → `nproc`, min 4 | Accepts connections + dispatches request handlers. |
| `POOL_CHUNK` (parallel_for chunk) | 0 → `nproc` | Submission chunk size; rarely needs tuning. |
| `FCACHE_MAX` (keyfile, segment and bitmap caches, normal entries per cache) | 4096 | Strict allow-list `{4096, 8192, 12288, 16384}`. Exceeded while more files are in use at once. |
| `BT_CACHE_MAX` (btree mmap cache) | derived | `FCACHE_MAX / 4` since 2026.05.1; not separately configurable. |
| In-flight writes drain timeout | 30 s | `./shard-db stop` gives writes this long to finish. |
| Per-connection read buffer | `MAX_REQUEST_SIZE` | Reserved when a worker starts serving the connection (at most `WORKERS` buffers); only the pages a request touches use memory. After a request of 1 MiB or more, it is returned to the OS once the next request under 1 MiB is answered, or when the connection closes. |
| Single-instance guard | flock on `$DB_ROOT/.shard-db.lock` | Two daemons cannot share a `DB_ROOT`, even with different ports. |

## Storage limits

| Thing | Limit | Notes |
|---|---|---|
| kf shards per object | 4096 (`MAX_SPLITS`) | Filename format (`NNN.kf`). Typical sweet spot is 78K–200K records/kf-shard at create time — see [Tuning → Sizing splits (v2 / slotcask)](../operations/tuning.md#sizing-splits-v2-slotcask). |
| Per-field idx-shards | `index_splits_for(splits)` | Non-linear curve in `src/db/types.h`: `4→1, 8→2, 16→2, 32→4, 64→4, 128→8, 256→8, 512→16, 1024→16, 2048→32, 4096→64`. Reads fan out across all idx-shards in parallel; writes route by record hash to one. |
| Streams per object | `min(nproc, 16)` | Append-write lanes. Fixed at `create-object` time, immutable for the object's life unless `vacuum` self-heals a streams-mismatch. |
| Segment files per stream | filesystem-limited | Rotate at 128 MB. Direction-C vacuum pair-merges sparse non-active segs to reclaim space. |
| Objects per tenant (`<dir>`) | filesystem-limited | No internal cap. |
| Tenants (`dirs.conf`) | filesystem-limited | Validated via O(1) hash. |
| Indexes per object | no hard cap | Each is a directory of `index_splits_for(splits)` B+ tree files. The caches size *hot* mappings independently, not on-disk count: `kfcache`, `segcache` and `bm_cache` each use `FCACHE_MAX`; `bt_cache` uses `FCACHE_MAX / 4`. |
| Tenant name length | 64 bytes | Validated by `add-dir` (rejects `/`, `\`, `..`, control chars). |
| `edit-field` scope | same-type only | Allowed transforms: varchar grow/shrink, integer family widen/narrow (`short ↔ int ↔ long`), `numeric` scale change, `float → double` widen. Pre-flight refuses any record that wouldn't fit the new shape. Cross-type changes refused with a hint to use `add-field + remove-field + bulk-update`. Holds `objlock_wrlock` for the rebuild duration. See [schema-mutations → edit-field](../query-protocol/schema-mutations.md#edit-field). A numeric scale reduction rounds half away from zero (refused only if the integer part no longer fits), and bare↔bounded varchar/numeric edits are allowed. |
| `auto_key` mode | `uuid` requires `max_key>=16`; `seq(<name>)` requires `max_key>=8` | Per-object opt-in at create-object; immutable thereafter. UUID stored as 16-byte binary, seq as 8-byte int64 BE. Rendered as dashed UUID / decimal on every read. See [schema-mutations → Auto-generated keys](../query-protocol/schema-mutations.md#auto-generated-keys). |

## Auth limits

| Thing | Default | Notes |
|---|---|---|
| `TOKEN_CAP` (token table buckets) | 1024 | Open-addressed hash. Bump to 4096+ at thousands of tokens across scopes. |
| Token scopes | global / per-tenant / per-object | Determined by which `tokens.conf` file the line lives in. |
| Token permissions | `r` / `rw` / `rwx` | Suffix on the token line. No suffix = `rwx` (backward-compat). |

## Per-record overhead (2026.10.2)

Every typed record carries a per-record null bitmap of
`1 + ceil(nfields/8)` bytes (one count byte + one bit per declared
field), stored at the head of the segment value region. At the default
scale this is 1–33 bytes per record depending on field count; a NULL
field's stored bytes are canonical zeros, so payload size is unchanged.

## Not supported

- **Transactions across records.** Use [CAS](../query-protocol/cas.md) per record (including bulk forms).
- **Cross-dir joins.** Same-tenant only.
- **Right / full outer joins.** Left and inner only.
- **Ordered/cursor joins.** `order_by` with `join` is rejected (`order_by is not supported with join`); paging is unordered `offset`/`limit`.
- **Bitmap/trigram-indexed join fields.** Only `remote:"key"` or a btree index is supported.
- **Nested aggregates, window functions.** Post-process in the app.
- **Streaming binary file uploads.** Files ride inside JSON as base64 today; size capped by `MAX_REQUEST_SIZE`. A length-prefixed binary body is on the backlog for very-large uploads.
- **Native replication.** Use block-level (DRBD) or filesystem-level (ZFS send/recv).
- **Platforms other than Linux + macOS.** Linux x86_64 / ARM64 and macOS Apple Silicon are first-class. Windows requires Docker/WSL2.

## What's already shipped

Native TLS 1.3, OR criteria, AND index intersection, cursor pagination, per-tenant + per-object tokens with `r`/`rw`/`rwx`, `delete-file` / `list-files`, `stats-prom`, `MAX_FIELDS` bumped to 256, per-shard btree layout, `bulk-insert` true upsert + chunk-size guidance, per-request `timeout_ms`, `QUERY_BUFFER_MB`, **slotcask v2 engine** (keyfile + append-only segments, snake-game pool, kf auto-resplit, Direction-C compaction), **macOS Apple Silicon support**, **b+ tree v3** with O(1)-step DESC iteration, query-perf fast paths (leaf-only walker, streaming k-way merge for varchar group_by) — all landed in 2026.05+. See the [changelog](changelog.md) for the full list.
