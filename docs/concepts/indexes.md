# Indexes

## Index build and maintenance

Rebuilds publish each B-tree, trigram, and bitmap shard atomically. A builder
first materialises and syncs a sibling temporary file, then replaces the live
path. A concurrent reader may complete on the old complete file, while a reader
that begins after publication completes sees the replacement. Cache visibility
uses publication generations plus file-identity validation rather than a global
publication gate. A failed scan, spill read, or temporary write leaves the
previous live shard intact; an empty rebuild publishes a valid empty shard
rather than removing the index.

If the post-rename parent-directory sync fails, the replacement is already
live but its crash durability is unconfirmed. The command returns a durability
warning and operators should repeat the maintenance operation after resolving
the underlying filesystem error. Atomicity is per shard: a later shard failure
can leave an index with a mix of old and new shards, so retry the operation.
Target-shard publication and `index.conf` metadata publication have separate
failure and durability-warning states. Reindex removes obsolete
legacy/high-shard files only after all requested replacement shards were
published. Crash-abandoned generated temporary siblings are removed during
startup before index work begins.

shard-db ships three index types:

- **B+ tree** (default for every typed field) — prefix-compressed leaves at `<object>/indexes/<field>/<NNN>.idx`. Each field's btree is split into `index_splits_for(splits)` shards — a non-linear fan-out curve (`8→2, 16→2, 32→4, 64→4, 128→8, 256→8, 512→16, 1024→16, 2048→32, 4096→64`) that caps idx file count at high split values without sacrificing read parallelism at moderate splits. Reads fan out across all idx-shards in parallel via the unified worker pool; writes route by record hash to a single shard. A shard file is created lazily and atomically (initialised, fsynced temp published by `link`), so an existing zero-size or zeroed-header shard is damage: reads and writes fail with an error until `reindex` rebuilds it, rather than reading as empty. Every search operator uses the btree when available (default fallthrough is a full-leaf scan with per-entry criterion check — still cheaper than scanning the data files since leaves are smaller than records).
- **Bitmap** (opt-in via `"field:bitmap"` or `"field:bitmap(N)"` — for `bool`, `enum`, and low-cardinality `varchar`; a declared *bare* `bool`/`enum` name also promotes to bitmap) — one dense bit per slot, per-distinct-value, at `<object>/indexes/<field>/<NNN>.bm`. The bitmap shards 1:1 with data shards so bit `i` of shard `s` = "slot `i` in data shard `s` has this value". Default cap is 256 distinct values per (shard, field); override with `bitmap(N)` up to 65535. For `enum` fields the cap matches the field's declared domain (256 for 1-byte enums, 65535 for 2-byte enums declared with >256 values). The planner routes `eq` / `in` / `neq` / `not_in` through a popcount-style fast path and every other op through a per-shard dict-scan (≤ cap dict entries iterated, decoded, matched, then the matching value-bitmaps walked). Either way, queries route through the index file — never the data file. Bit positions are kf slot numbers, so every keyfile rebuild (growth resplit, `vacuum`) remaps the bits with the entries; `reindex` is not needed after bulk loads.
- **Trigram** (opt-in via `"field:trigram"` on `varchar`; new in 2026.05.7) — substring index for `contains` and `i_contains` queries. Each record contributes one entry per distinct 3-byte lowercased trigram extracted from the field's value into `<object>/indexes/<field>/<NNN>.tg` (uses the same BTRH btree format as `.idx` so existing infrastructure handles caching, range scans, and reads). Queries extract trigrams from the pattern, look up posting lists per trigram, intersect rarest-first, then per-record verify the substring (kills false positives from order-insensitive trigram matching). When a field has both btree AND trigram, the planner auto-picks btree-leaf scan for short patterns (`< 6` chars — verify cost dominates trigram for non-selective common substrings) and trigram for longer patterns. Build uses external-merge sort: bounded per-worker memory + tight prefix-compressed leaves at any scale (25M, 100M, 1B records).

## When to add an index

Ordered keys are admitted by their actual encoded length, up to 544 bytes
including each component's NULL tier. A standalone varchar fits at 543 content
bytes. A write validates every affected NEW ordered key before staging its
segment record; a key that does not fit is an error, rather than a successful
record silently omitted from the index. An index build encountering such a
live value fails before publishing that shard. The previous complete shard
remains available, under the publication and durability rules above.

Indexed `double` and `float` values treat `-0.0` as `0.0` (the index-key
encoder canonicalises negative zero to positive zero), matching record-scan
comparison: indexed `eq 0`/range counts and cursor walks agree with the scan
path, and an index-driven `group_by` shows one `0` group. (A scan-path
`group_by` over a double may still list `-0` as its own group; that is
unchanged.) `numeric` is unaffected.

Packed numeric keys use exact canonical decimal ordering, independent of
display scale. Every object is packed (2026.12.1 removed the legacy layout and
its index interpretation); composite varchar components escape embedded NULs
when a component is non-final. Fixed-width non-final components are an
additional cursor eligibility rule, not a creation rule.

Add an index when:
- You run `find` / `count` / `aggregate` filtered by that field, and
- The object is big enough that a full scan is noticeably slow (tens of thousands of records and up), or
- You'll use the field as a `join` `remote` key.

For `bool` and `enum` fields, declare the bitmap explicitly — `field:bitmap` or the bare field name (which promotes to bitmap). Bitmap pays off most when:
- Your queries `count` / `aggregate` on the field (popcount is O(slots / 64), no btree leaf walk per match).
- Selectivity is broad (10%+ of records match). At those selectivities a btree leaf walk emits one cb per match; bitmap returns in popcount time.

Bitmap's per-shard dict cap is 256 by default (override `bitmap(N)` up to 65535). When the cap is exceeded the wire layer surfaces an actionable error pointing at btree — the operator should switch the field's index type.

A bitmap file is validated whenever it is opened: header fields and body bounds, plus the dictionary (walked on a cold open; checksummed on every cached open). A file that fails is refused with `EUCLEAN` rather than read out of bounds, and `reindex <dir> <obj>` rebuilds it. A keyfile growth or compaction skips and retires a damaged bitmap instead of aborting. Space for new dictionary values, grown tails and rebuild temporaries is reserved up front, so a full disk fails the operation with `ENOSPC` instead of faulting.

## Single and composite indexes

### Single-field

```json
{"mode":"add-index","dir":"acme","object":"invoices","field":"customer"}
```

Files created: `<obj>/indexes/customer/000.idx` … `<NNN>.idx` (`index_splits_for(splits)` shards). For `splits=64`, that's 4 idx-shard files; for `splits=128`, 8 files; for `splits=4096`, 64 files. See the curve table above.

### Explicit type

`add-index` / `create-object` accept an explicit type suffix when you want bitmap or trigram on a field whose bare name wouldn't already promote to bitmap (only `bool`/`enum` do):

```json
{"mode":"add-index","dir":"acme","object":"users","field":"status:bitmap"}
{"mode":"add-index","dir":"acme","object":"users","field":"status:bitmap(32)"}
{"mode":"add-index","dir":"acme","object":"posts","field":"body:trigram"}
```

| spec | files created (per data shard) | use case |
|---|---|---|
| `field` (no suffix) | `<obj>/indexes/<field>/<NNN>.idx` (btree fan-out curve); `.bm` shards (1:1) instead when a bare bool/enum name promotes | default — every field type |
| `field:btree` | same as above (explicit) | force btree on a bool/enum (whose bare name would promote to bitmap) |
| `field:bitmap` | `<obj>/indexes/<field>/<NNN>.bm` (1:1 with data shards) | low-cardinality varchar; `eq` / `in` / `neq` hot paths |
| `field:bitmap(N)` | same, with cap `N ∈ [2, 65535]` | override the default 256-value cap |
| `field:trigram` | `<obj>/indexes/<field>/<NNN>.tg` (btree fan-out curve, BTRH format) | substring search on varchar — `contains` / `i_contains` |

Only user-declared indexes are created — there is no auto-default. Declared indexes are btree unless typed; a bare `bool`/`enum` name promotes to bitmap (so `active` on a bool field gives you a bitmap, and `active:btree` keeps it on btree). Multiple types on the same field are allowed and useful — e.g., `email` declared as both `email` (btree, for eq lookups) AND `email:trigram` (for substring search) — the planner picks per-query.

Trigram cost notes:
- Disk: ~5× the btree's footprint on the same field (one entry per (record × distinct trigram in value) vs btree's one per record), but still bounded — see `estimate-index` to project before committing.
- Build: external-merge sort (bounded memory at any scale). Per-shard merge runs in parallel up to pool size.
- Query: rarest-trigram-first intersect skips full posting walks when patterns are selective. For non-selective common short patterns where btree also exists on the field, the planner auto-picks btree-leaf scan instead (configurable threshold at 6 chars).

### Composite

Concatenate fields with `+`:

```json
{"mode":"add-index","dir":"acme","object":"invoices","field":"status+created"}
```

Directory created: `<obj>/indexes/status+created/<NNN>.idx`. The composite name (with `+`) becomes the directory; per-shard files inside.

Composite indexes store the **concatenation** of the listed field values as the key. They accelerate queries that filter on the **leading prefix** of the composite — e.g., `status+created` helps `WHERE status=? AND created>?`, but not `WHERE created>?` alone.

As many fields as you need can be joined (up to 16 per index). Order matters: pick fields by cardinality (highest first) for best range selectivity.

## Batch add

```json
{"mode":"add-index","dir":"acme","object":"invoices",
 "fields":["customer","status","status+created","product_sku"]}
```

Builds all of them in parallel with a **single** shard scan. Significantly faster than calling `add-index` once per field on large objects.

## Removing an index

```json
{"mode":"remove-index","dir":"acme","object":"invoices","field":"customer"}
```

Or batch: `"fields":["customer","status+created"]`.

Safe to call on a non-existent index — returns `{"status":"not_indexed",...}` (not an error). Queries on the dropped field fall back to full-shard scan.

## How queries pick an index

Given a `criteria` array, the planner picks one of five paths:

- **`PRIMARY_LEAF`** — single indexed AND leaf drives the candidate set; remaining criteria are post-filtered on the records via `match_typed()` (zero-malloc byte compares).
- **`PRIMARY_INTERSECT`** — pure AND of 2+ indexed leaves on rangeable operators (eq, lt, gt, lte, gte, between, in, starts_with). Walks each leaf's btree into a lock-free hash KeySet and intersects the candidate sets. Filtered `count` verifies candidates against live records. Capped at `MAX_INTERSECT_LEAVES = 8` indexed leaves — past that the planner falls back to `PRIMARY_LEAF`.
- **`PRIMARY_KEYSET`** — pure OR (every child indexed) unions candidate hashes into a KeySet; filtered `count` verifies those candidates against live records.
- **Hybrid AND+OR** — indexed AND leaf as primary, OR sub-tree as per-record post-filter.
- **`PRIMARY_NONE`** — no indexable leaf; parallel scan across every kf shard. Each worker probes its shard's slot array, follows live slots into the segcache, runs `match_typed()` on the payload.

For **composite** indexes, the planner matches against the leading-prefix pattern: `status="paid"` uses `status+created`, but `created > X` alone does not.

Selectivity rank for intersect ordering: `eq < starts_with < between < in < range`. Substring/suffix ops (`like`, `contains`, `ends`, `not_*`) and large-set ops (`neq`, `not_in`) cannot drive intersection.

## Cost

`btree_walk_ordered_ranges` owns the k-way streaming merge across an explicit
set of btree file ranges. `btree_idx_walk_ordered` adapts ordinary per-shard
index walks to it, while composite `IN` queries adapt one range per
`(IN value, index shard)` pair. Its callback receives an opaque
`BtOrderedWalkHandle`; callbacks that fetch records release *every* open
iterator through that handle before any blocking kfcache fetch. On release,
the walk records a per-range resume point — **every** cursor that has delivered
at least one row continuously tracks its own last successful `(value, hash)`,
not only the cursor that triggers the release — and stops draining the rest
of that round's heap immediately. All iterators then reopen fresh on the next
round, each from its own resume point (or its pristine bound if it never
advanced).
A failed reopen (e.g. disk I/O error) clears the cursor's in-memory
`has_entry` flag and retires that cursor for the remainder of the walk, so a
stale pre-release buffered head is never reused and the cursor cannot reappear
behind the global delivery order after a later release.
These invariants together keep global `(value, hash)` delivery order correct
across a release/reopen boundary even though several shards' iterators were
closed and reopened concurrently with in-flight kfcache contention.

Indexed lookups on 1 M records stay in the 1–3 ms band across most of the 38 operators. That's mostly:

- B+ tree descent: O(log N) page loads, hitting the warm `bt_cache` after first use.
- Candidate count: usually small for equality/range filters.
- Per-candidate record fetch: one kf slot read + one seg payload memcpy + typed decode.

`len_*` operators (varchar length filters) answer entirely from btree-leaf metadata — no record fetch at all, since the leaf carries the field's encoded length. These are the fastest non-equality lookups in the system.

Full scans without an index parallelize across kf shards (`THREADS` workers); each worker walks its shard's slot array and only follows live slots into segments. Many records reject on the in-kf hash alone (e.g. eq queries with a hash-routed shard) without ever touching a segment. But full scans are O(N), so they get expensive as the object grows past a few million records.

## B+ tree file format

Page-based, fixed `INDEX_PAGE_SIZE` (default 4096 bytes). Magic `BTRH` (v4 format, 2026.05.5+ — entries sort by `(value, hash)`). Leaves are **prefix-compressed** every K=16 entries:

- Every 16th entry stores the full key (an **anchor**).
- Entries between anchors store only the suffix that differs from the preceding anchor.
- Search is two-stage: binary search over anchors, then linear within the 16-entry block.

The effect: leaves pack ~2–3× more keys per page than uncompressed. Range scans touch fewer pages.

V4 (`BTRH`) adds the `(value, hash)` total order. Within a duplicate-value cluster, hashes break ties so every entry has a unique sort position. Internal pages carry both the separator value and its hash, so descent for a known `(value, hash)` tuple routes directly to the unique leaf holding it — `btree_delete` is O(log N) again instead of falling back to a chain walk.

V3 (`BTRG`) added two header fields that make DESC iteration O(1)-step. V4 keeps them:

- `BtFileHeader.last_leaf_page` — pointer to the rightmost leaf. DESC iterators start here in O(1).
- `BtPageHeader.prev_leaf` — backward link maintained on every leaf split. DESC steps left one page at a time via `ph->prev_leaf` instead of indexing into a precomputed array.

### Damaged index files

Index files are derived data: `reindex` rebuilds them from the records. A btree file whose bytes were damaged (power loss mid-write, storage faults, a torn copy or partial restore) is detected by the leaf decoders and by the page-id lookup; the indexed request then fails with an error (`EUCLEAN`) instead of crashing the daemon or returning a silently shortened result, and that now includes an iterator whose seek position is unreadable (previously an empty result). The leaf and internal-page binary searches validate the entry count, the slot offset and the entry length they read, so a page whose header or slot directory is garbage is reported as damage instead of being read past the mapping.

**A crash in the middle of an index edit** is handled at startup. Leaves are edited in place, so an interrupted write can leave a page that is valid but missing entries, which no structural check can see. After an unclean stop, every object with pending commit markers and a btree or trigram index therefore gets `<obj>/indexes/.btheal-pending` before the marker replay, replay skips that object's btree and trigram edits (bitmaps still apply), and the object is rebuilt with the same strict reindex as `./shard-db reindex` **before the server accepts connections**. This makes the start after a crash slower, in proportion to the size of the affected objects. The flag is removed only after the rebuild succeeds. If the rebuild fails the flag is kept and the object is served DEGRADED (below) while the healer retries; a flag that cannot be made durable still refuses to start.

The first start of 2027.01.1 on a database last opened by an older version flags every indexed object the same way, so all indexes are rebuilt once before serving.

**Damage found while serving** is handled without a restart. Faults that point at a live btree or trigram file quarantine the owning object in memory: a failed btree `fdatasync`, a failed dirty-page flush when the cache evicts a file, damage reported by a page decoder or iterator on a live file, and a mismatch found while a bulk merge walks a tree. The first fault creates the durable `<obj>/indexes/.btheal-pending` flag (before the failing call returns, for the sync and eviction faults), and a background healer thread then takes the object's write lock, replays any retained commit markers for it (without their btree edits), runs the strict reindex and removes the flag. Faults on other files, out-of-memory, missing files and acquire failures never quarantine.

- **While QUARANTINED** every request on the object waits at a gate, holding no lock, for at most `min(request timeout, 30 s)` (`TIMEOUT=0` with no `timeout_ms` still waits at most 30 s); a request that is still waiting then answers `{"error":"query_timeout"}`. At most `max(1, workers / 2)` requests wait on one object; the rest answer `query_timeout` at once, so a busy object cannot occupy every worker. Other objects, `stats`, and the control modes are not affected. The time spent waiting is deducted from the request's own statement timeout.
- **While DEGRADED** (a heal attempt failed; it is retried with a growing delay, 60 s up to 1 h) reads keep working: the planner sees no btree or trigram index on the object (bitmap indexes stay usable), so indexed predicates are answered by a scan, `order_by` finds buffer and sort, and a join on a field that has only a btree index reports `must be 'key' or have a btree index`. A cursor find reports `cursor requires order_by field to be indexed`. Writes and schema modes (including `vacuum`, `add-index`, `truncate`) are refused up front with `{"error":"object writes paused: index rebuild failed and is retrying; retry later"}` before any segment, marker or index change; `put-file`, `delete-file`, `sequence` and reads still work. `backup` is refused (`backup refused: index rebuild pending for this object; retry later`) until the object is healthy.
- **Operator shortcuts.** `reindex <dir> <obj>` heals a quarantined or degraded object (a full reindex removes the flag and the in-memory entry; `composites_only` leaves both). `drop-object` and a successful `create-object` of the same name clear the entry; `restore` clears it, and registers the object again if the restored tree itself carries a heal flag.
- **Restart.** A clean stop writes any missing flag first and withholds the clean-shutdown stamp (`BTHEAL-SHUTDOWN`) if a flag cannot be made durable, so the next start heals as after a crash. A startup rebuild that fails no longer refuses to start: the object is served DEGRADED (flag kept) and retried by the healer. A flag that cannot be made durable at startup still refuses.
- **Bitmap files** are healed the same way, but per shard. A rejected header or dictionary (`EUCLEAN`), a failed bitmap sync or dirty flush, or a failed remap sync marks the object's bitmap kind and the kf shard the file belongs to. Opens of that shard fail `EUCLEAN` while the other shards and every btree/trigram file stay usable, and the planner stops planning bitmaps (queries on those fields are answered by scan, or by btree if the field has one). The healer writes a durable `.bmfix-q<shard>` marker, replays kept commit markers skipping only that shard's bitmap edits, rebuilds just those shards' `.bm` files from the keyfile and segments, and removes the marker. If the rebuild fails the object is DEGRADED as above. A `.bmfix-q*` marker left by a stop or crash is repaired at the next start, and at an unclean start the bitmaps that pending commit markers touch are checked first, so a damaged bitmap no longer fails the replay.
- **Not covered.** An O_DIRECT leaf scan (contains/like scans) opens index files without the cache, so a request already planned when an object is quarantined may still read the damaged file once. A damaged file that no read, write or sync ever touches is repaired only when its object is rebuilt. Bitmap files are covered by the bitmap self-heal described above; the `.bmfix-disabled` flag remains the fallback when a startup repair itself fails. A clean-shutdown bitmap flush that fails withholds the clean stamp and records a heal marker, so the next start rebuilds (if no marker can be made durable, the log says to run `reindex`).

Older formats (`BTRE`, `BTRF`, `BTRG`) are rejected at open with a clear error and require an explicit reindex. 2026.09.1 never rebuilds indexes during startup compatibility checks. From pre-2026.05.1 installs, install 2026.05.4 first and run that historical release's `./migrate` to convert v1 objects to slotcask, then upgrade to 2026.05.5+.

## Index maintenance

**Full disk.** Index files are written through a memory mapping, so disk blocks are reserved (in 64 KiB steps) before a tree is modified: a shortage is an `ENOSPC` error and the tree is unchanged. An insert can therefore be refused on a nearly full disk although its page has room. If a write that is already committed cannot be applied to an index, or its window cannot be finished (no space, I/O error, or any other failure), the object goes into the limited mode described above: queries scan, writes are refused, and the indexes are rebuilt once the cause is gone (retries back off up to 1 h; `reindex` rebuilds at once). Without `fallocate` (macOS, some filesystems) only newly added space is reserved, so a sparse copy of a database (a restored backup) can still fault there; `reindex` rewrites the index files. Copy-on-write filesystems can still fail when an existing block is overwritten.

Indexes are **kept in sync automatically** on `insert`, `update`, `delete`, and bulk ops. The slotcask engine's `pre_commit` hook fires while the kf wrlock is held — it resolves the per-field value for both the new payload and (on update) the old payload, and writes to (new value) or deletes from (old value) every relevant idx shard before the kf atomic store commits the record. If any index update fails, the commit is aborted and the record is not visible to readers.

### When to rebuild

The server doesn't rebuild indexes automatically after schema changes. Rebuild manually (`add-index ... force:true`) if you suspect corruption, though under normal operation this shouldn't be needed.

After `vacuum --splits` (resharding), indexes are preserved — hash routing is identity-preserving, so the same hash still points to the same records.

After `remove-field`, any index referencing the tombstoned field is **automatically dropped**. Re-add after the field comes back (or permanently, after a compact vacuum).

## Naming rules

- Index name = exact field name used in `add-index`.
- Composite name uses `+` as the separator: `"country+zip"`. Don't use `+` in regular field names — it's reserved.
- Names are case-sensitive and must match the field name exactly (including any renames).

## Inspecting indexes

- `<obj>/indexes/index.conf` — authoritative list of registered indexes.
- `<obj>/indexes/<field>/<NNN>.idx` — per-shard B+ tree files (one directory per indexed field, `index_splits_for(splits)` files inside).
- `stats` output includes B+ tree cache hit rate (`bt_cache.hits / (hits + misses)`) — low hit rate on a read-heavy workload suggests raising `FCACHE_MAX` (which derives `BT_CACHE_MAX = FCACHE_MAX/4` automatically as of 2026.05.1).

## Why per-shard?

Pre-2026.05.1 each field was one big `<field>.idx` file. The 2026.05.1 redesign sharded that into per-`splits` slices because:

1. **Concurrency hazard.** A writer doing `bulk_build` truncates and rewrites the file; a reader holding a private mmap saw inconsistent intermediate state. Per-file `pthread_rwlock_t` (one per idx-shard) gives readers and writers proper isolation.
2. **Read parallelism.** `find` / `count` / `aggregate` fan out across all idx-shards via `parallel_for`; with N idx shards, indexed lookups parallelise up to N-way for free (N = `index_splits_for(splits)`; fewer shards also means fewer files opened per non-equality query).
3. **Smaller per-file working set.** A 100M-row index that was 3 GB single-file becomes manageable per shard. Easier on the page cache.

The trade is more on-disk space (~20-25 % bloat from reduced prefix-compression effectiveness with smaller per-leaf working sets, plus ~100KB of empty-tree headers per index at higher fan-outs) and a structural cost on bulk-insert into pre-existing-indexed objects. For static schemas at large scale (R = total records / 200K ≥ ~20 parallel chunks), **load-then-index** is preferred; for smaller-scale or steady-state workloads, parallel-insert-with-pre-existing-indexes wins. The 2026.05.2 pre-grow optimisation made every path ~2× faster, but the crossover rule still applies.
