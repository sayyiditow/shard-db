# Changelog

This is the maintained per-release summary. The root [`CHANGELOG.md`](https://github.com/sayyiditow/shard-db/blob/main/CHANGELOG.md) is a pointer here; rich per-version notes (motivation, migration, code references) live in [`docs/release-notes/`](../release-notes/).

Versions follow `yyyy.mm.N` — year-month, with `N` as the counter within that month.

## Unreleased (2027.01.1: index lookup and crash fixes)

- **Fix:** after deletes and inserts, a btree lookup could miss records that exist (and an update or delete could leave their index entry behind).
- **Fix:** a crash or kill during writes could leave a btree or trigram index silently missing entries. A start after an unclean stop now rebuilds every object with pending commit markers and such an index before serving, so that start takes longer.
- **Fix (data loss):** the keyfile, segment, btree and bitmap caches could hold one file twice. A committed update could be reported as not found, a btree lookup could miss records, and an acknowledged write could be lost in a power cut.
- **Fix:** requests could hang: a join of an object with itself, or two joins in opposite directions, while writes ran; a search for an empty value on an indexed field; and indexed or bulk writes when every worker thread was busy.
- **Fix:** an indexed search could miss a record that was updated while the search ran.
- **Fix:** when a keyfile or segment file could not be opened (for example out of file handles), finds, counts, aggregates, joins, bulk update and delete by criteria, and bitmap rebuilds answered as if the records did not exist. They now fail with an error. **Behaviour change:** a record that stays unreadable now fails the indexed queries that reach it instead of being left out, as full scans already did.
- **Fix:** `update` and `bulk-update` replied "Not found" or "skipped" when the stored record could not be read; they now report a failure. Multi-key `get` and `exists` report a storage error, not "Not found", for a record whose segment file is gone. `bulk-delete` and dry runs are not covered yet.
- A segment file that is deleted or cut short no longer blocks a bitmap rebuild: its records are left out of the bitmap and logged as `SEG_RECORDS_LOST` (up to eight segments per keyfile shard). Bitmap counts then omit them without an error, so treat that log line as data loss and restore from backup. Reading such a record by key now reports a storage error instead of "Not found".
- A search no longer misses a record that is updated while it runs, if the record still matches the filter. If it no longer matches, it is left out. Bulk update and delete by criteria, group lookups, filtered min/max and searches that scan a whole index skip such a record, as before.
- The file caches no longer refuse an open as busy. `FCACHE_MAX` is now the normal size, exceeded while more files are in use, and the bitmap cache uses it too (was a quarter), so more file handles and memory maps can be open.
- **Fix (data loss):** a failed disk save of a keyfile or segment was forgotten, so a later save could report success although data was lost. The file is now refused for writes (and its object for rebuilds and restore) until restart; reboot the machine before restarting, and no clean-shutdown stamp is written.
- The first start of 2027.01.1 on an older database reindexes every indexed object before serving, which repairs indexes already damaged. That start takes longer, in proportion to the size of the database. After restoring a backup taken before this release, or copying objects out of an old filesystem snapshot, run `reindex <dir> <obj>`.

- Fixed: a full disk could kill the server with `SIGBUS`, during ordinary writes or during an index rebuild. Index, keyfile and bitmap space is now reserved before it is written; a shortage returns an error. If a committed write cannot be finished (not only on a full disk), the object is served by scan with writes refused until it is rebuilt (retried automatically; `reindex` does it at once). Each index file may use up to 64 KiB (or a few pages) more disk, and a keyfile that takes a large bulk insert uses its full size.
- Fixed: rebuilding a bitmap index on an object with more than about 1024 splits failed. `reindex`, the upgrade reindex, `truncate`, `vacuum --compact`/`--splits` and field changes were affected, and the last four could stop the server and keep it from starting. While it builds each bitmap field, a rebuild now opens up to one extra file per split; check the server's open-file limit.
- Fixed: replaying a pending commit marker held a segment lock while updating indexes, which could in rare timings deadlock against another writer.

No wire, on-disk, config or CLI change.
- Fixed: an index rebuild could report success with a short index when a disk write failed, or when a segment read returned only part of the data; both now fail the rebuild.
- Fixed: a `contains`, `ends_with` or similar index scan running during a bulk write could silently miss rows.
- Fixed: a failed file check during a write could replace a live bitmap index file with an empty one.

## Unreleased (faster vacuum and rebuild maintenance)

- **Fix (data loss):** plain `vacuum` could write a migrated record into a free slot too small for it, overwriting the live records after it, when record sizes differed. Such a record now stays in its file; the other records still move, each into the tightest free slot that holds it. Old copies of records left in a kept file are tombstoned. With widely mixed record sizes, plain `vacuum` can leave many sparse files; `vacuum --compact` reclaims them. Affected releases cannot repair overwritten records; restore them from a backup.
- Plain `vacuum` removes the slots consumed by a donor merge from a stream's free pool in one pass, instead of scanning the whole pool for every migrated record.
- Plain `vacuum` syncs migrated records and repoints the keyfile in batches of 1024 instead of one at a time, reads each recipient file's free slots once, and copies the record the keyfile names (a stale copy left by an interrupted compaction can no longer replace it).
- `vacuum` rebuilds keyfile shards in parallel for objects without bitmap indexes (several temporary keyfiles can exist at once).
- Heavy rebuilds (`vacuum --compact`, `vacuum --splits`, add-field and edit-field) batch live-record inserts into per-kf-shard bulk windows, skip record recomposition when the packed schema is unchanged, and validate live references grouped per segment file.
- Keyfile slot probing avoids integer division for power-of-two capacities.
- Every bulk insert, not only rebuilds, now counts planned but uncommitted slots against the 75% growth ceiling.

No wire, on-disk, config or CLI change.

## Unreleased (faster numeric handling; a reindex and vacuum scan fix)

- Writing, incrementing, rendering and indexing `numeric` values does less work per row. Stored bytes and results are unchanged.
- Filtering on `numeric` fields (against a value or another field) compares the stored bytes directly.
- Fixed: scanning a segment file larger than the scan buffer (32 MiB by default) could return a corrupted record when its header straddled a buffer boundary, which could make `reindex` fail or leave a segment uncompacted by `vacuum`.

No wire, on-disk, config or CLI change.

## Unreleased (request buffers are released)

- A connection that served a request of 1 MiB or more now returns that memory to the OS after its next request under 1 MiB, instead of keeping it until the connection closes.

## Unreleased (bulk writes honour the timeout)

- Bulk inserts, updates and deletes check the request timeout (`TIMEOUT` or `timeout_ms`) once more just before their first write. If the time is up they answer `query_timeout` and write nothing; otherwise they run to completion. Before, most of them wrote everything regardless.
- **Behaviour change:** with a timeout set, a large bulk write that used to succeed can now be refused. There is no per-request opt-out: JSON callers can raise `timeout_ms`, text-protocol callers can only raise `TIMEOUT` or split the load.

No wire, on-disk, config or CLI change.

## Unreleased (inline CSV decoded in place)

- `bulk-insert-delimited` and `bulk-update-delimited` with inline `data` no longer make a second copy of the payload on the server, which lowers the peak memory of each such request by about the payload size.

No wire, on-disk, config or CLI change.

## Unreleased (parallel bulk preparation)

- Bulk inserts and updates with at least 2 MiB of records, starting while no other request of that size is preparing, now prepare them on the compute pool (3 or more threads): JSON and CSV parsing, duplicate checks, shard placement and index staging. Replies, stored data and generated keys are the same as before. Smaller requests, and large ones that start while another is preparing, run as they did. On a busy pool the chunks wait their turn and that counts against the request's timeout.
- Preparing in parallel needs some extra working memory against `QUERY_BUFFER_MB`; a request very close to the limit may be refused where it was not before. Nothing is written when it is refused.

No wire, on-disk, config or CLI change.

## Unreleased (multi-key get and exists)

- `get` with `keys` no longer does work that grows with the square of the keys in a shard: each key is probed in the keyfile once instead of twice, and the shard's keyfile reader is held from the probe through the last record copy.
- Multi-key `exists` / `not-exists` order their records with a sort that no longer grows with the square of the keys in a shard.
- A key updated by a concurrent writer while a multi-key `get` was running is no longer answered `null`; the current record is returned.
- The per-request memory charge of these reads no longer grows with `splits`. **Behaviour change:** large multi-key reads on high-split objects that were refused with `query memory buffer exceeded` now run.

No wire, on-disk, config or CLI change.

## Unreleased (less bulk preparation work)

- Bulk inserts and updates read the request once: one walk validates the JSON and finds keys and values, each key is hashed once and that hash is used by the storage engine and indexes, rows are no longer sorted, and an inline request is parsed once by the server.
- Memory: each record needs 32 more bytes while a request runs (the key hash), and the record-position table and generated-key index are gone. A request very close to `QUERY_BUFFER_MB` may now be refused, or accepted, where it was not before. Nothing is written when it is refused.
- A request refused for two spellings of one auto-generated key (`"0"` and `"-0"`, or a UUID in two cases) no longer uses up sequence numbers. A request that is wrong in two ways may report the other error.

No wire, on-disk, config or CLI change.

## Unreleased (faster bulk staging)

- Plain bulk inserts/upserts (not updates, `if_not_exists`, or objects with `auto_create`/`seq` defaults) reserve segment space for up to 64 records (64 KiB) at once while the stream has no free slots. Bulk writes of new keys also check a 32-bit key tag before comparing keys reserved by earlier commit windows. In a 2M-row in-memory benchmark, single bulk requests were about 10% faster and used about 22% less server CPU; parallel ones about 4% faster. A segment may be left with up to 64 KiB of unused tail when it rotates.

No wire, on-disk, config or CLI change.

## Unreleased (bulk delete and update memory)

- `bulk-delete` now stays within `QUERY_BUFFER_MB`: the key list is charged and large deletes run in chunks. **Behaviour change:** a key list (or a single record) that does not fit is refused with `query memory buffer exceeded`, nothing deleted.
- Criteria `bulk-update` uses one budget for the match set and the chunk being written, instead of up to about twice. **Behaviour change:** large match sets run in smaller chunks, and one near the limit can be refused.
- Keyed `bulk-update` frees its duplicate-check key copies before writing.
- Fixed: a delete whose request failed during setup reported its rows as deleted.

No wire, on-disk or config change.

## Unreleased (memory leaks)

- Fixed a leak on every aggregate query with a numeric `having` value, and one per exiting thread that had evaluated a `regex` filter on an index.

No wire, on-disk, config or CLI change.

## Unreleased (fewer allocations per row)

- Building a row no longer allocates once per field: names and strings are copied only when they contain escapes, small values share a per-row buffer, and `numeric` parsing uses a stack buffer. Measured on a 20-field bulk workload: about 95% fewer allocations (78 to 4 per JSON insert row, 48 to 2 per CSV row) and 9-12% less user CPU; no clear change in elapsed time.

No wire, on-disk, config or CLI change.

## Unreleased (faster single writes)

- **Sequences are reserved in blocks of 100.** `sequence next`, `auto_key=seq` and `default=seq` cost one durable counter write per 100 values instead of one per call. Behavior change: after a crash or kill, up to 99 values are skipped; after a clean restart or a backup/restore there is no gap. While the server runs, the counter file holds the reserved bound.
- **Single insert/update/delete overlap their syncs.** The segment and keyfile syncs run on the IO pool while the indexes sync; nothing is tombstoned or cleared until all of them succeeded. A failed index sync now leaves the new record visible while the write is reported pending.
- Marker replay now syncs every flag, slot and tombstone it finds already in place before clearing the marker.

No wire, on-disk, config or CLI change.

## Unreleased (bulk write memory diet)

**Bulk insert/update/upsert hold substantially less RAM per request (audit items 2–7).** The up-front `QUERY_BUFFER_MB` estimate and reserved memory now match a slimmer pipeline:

- JSON record values are borrowed spans into the request text instead of being copied per row; the inline `records` body is no longer duplicated by the server (`bulk-insert`/`bulk-update` dispatch uses a length-bounded span parser).
- JSON decode writes directly into a pre-sized row array, dropping the per-row `BulkDec` intermediate array and row-array doubling slack.
- Per-row bookkeeping was slimmed: `BulkRow` is 80 bytes (down from ~144), the per-row `V2BulkInsCtx` is replaced by a per-shard bridge context with a 32-byte record, and `BulkCell` is a row pointer only. Rare per-row error/CAS metadata uses a lazily allocated side struct.
- Slotcask per-record state is 80 bytes (down from ~136) and the cross-window reservation map entry is 16 bytes (down from 48, storing the slot and record pointer); unused/duplicated plan fields and plan hashes were removed.
- B-tree new-entry keys and old-key delete ops are no longer materialized for every window during prepare; apply derives them from the winning records one field/window at a time (trigram/bitmap staging unchanged). Per-request index memory estimates were updated accordingly; merge-memory accounting from the previous entry is unchanged.

No wire, on-disk, config or CLI change. Budget estimates/charges drop with real memory, so some requests near the limit may now fit. Measured A/B (interleaved rounds, tmpfs) showed no regression above noise and speedups on the JSON-heavy paths.

## Unreleased (bulk reserve-upfront)

**Bulk writes (insert, update, upsert, criteria update) check their `QUERY_BUFFER_MB` memory need once, before writing.** The typed bulk path previously took the budget piece by piece while committing, so a request near the limit could drop rows mid-commit (`commit failed` / `INDEX_OOM`), report partial success, or return `durability outcome pending`. It now adds up the per-shard engine, old-value, index and in-window constructor need up front (the largest K shards where K is the IO pool size), samples up to 512 old record sizes from up to 4 shards only when the schema-maximum estimate does not fit, and refuses an over-limit request with one error before any record is written:

`out of memory (query memory budget exceeded: needs about N MB, raise QUERY_BUFFER_MB or reduce the request size)`

After the check passes, commit performs no memory accounting and therefore no budget refusals. Engine allocations (~350–500 B per row), index staging and old-value buffers are now included in the check. Behavior changes:

- Some requests that used to fit (or partially succeed) near the limit are now refused whole.
- Sampling estimates old sizes from ~512 rows when the schema maximum does not fit, so a request with unusually large old records among unsampled rows can still exceed `QUERY_BUFFER_MB`; a high sample can also refuse a request that would just fit.
- A refused insert can still consume `auto_key` sequence values.
- Per-row constructor checks still have their own `QUERY_BUFFER_MB` limit: a numeric `$incr` can need more at budgets of a few MiB, and a single unusually large row can fail its constructor after a sample or concurrent growth (or on a one-row request, which writes nothing).
- A JSON row too large for its constructor (an eighth of the budget) that fails during preparation now refuses the whole request instead of being dropped from it.
- At budgets of a few MiB a write can be refused that fit before: each touched kf shard needs about 40 KiB, and each split about 400 bytes.
- `dry_run` does not predict these memory refusals. `bulk-delete` is not covered; btree bulk-merge memory is included in the up-front estimate (one header probe per touched btree index file reachable by the request’s record-key routing; trigram uses the in-place btree scratch bound).
- Multi-row criteria update chunks now use the remaining budget (never less than half), and validate every chunk boundary before the first chunk write.

No wire or on-disk format change.

## Unreleased (bulk write budget accounting)

**The per-request `QUERY_BUFFER_MB` budget for bulk writes no longer over-charges.** The budget (`bulk_take`/`bulk_release` in `typed_bulk_insert.c`) previously over-charged: growing row/key/`if_by_key` arrays were charged their full new capacity on every doubling instead of only the growth delta, the JSON body was charged twice and kept as a second copy (it is now charged once and parsed in place), and several freed allocations (the duplicate-detection table, the generated-uuid batch, replaced auto-keys, rejected rows, decoded member names) never released their charges. Each prebuilt row's value-JSON copy is also freed and released as soon as its constructor has run, and slotcask no longer allocates a (never consulted) reservation map for delete inputs.

- **Behaviour differences.** Bulk writes are charged less than before, so requests that were refused near the limit may now fit. The storage engine's own per-record commit state (roughly 232–328 B per record) is still not counted against the budget.
- No wire, on-disk, config or CLI change.

## Unreleased (index fan-out curve)

**Breaking / required action: the index fan-out curve changed.** `index_splits_for(splits)` — the number of btree and trigram index shard files each indexed field gets — is now `4→1, 8→2, 16→2, 32→4, 64→4, 128→8, 256→8, 512→16, 1024→16, 2048→32, 4096→64` (was `4→1, 8→2, 16→4, 32→4, 64→8, 128→16, 256→16, 512→32, 1024→64, 2048→64, 4096→128`). **The 2027.01.1 upgrade start reindexes every indexed object, so no manual step is needed.** Without it, objects with `splits` 16, 64, 128, 256, 512, 1024, 2048 or 4096 return incomplete or stale index results until reindexed (stale or missing hits, duplicate rows, wrong counts). Objects at `splits` 4, 8 or 32 are unaffected. `reindex` rewrites the files at the new count and removes the now-unused higher-numbered shard files. It must be a full reindex (a composites-only run does not fix plain fields) and must complete: rerun it if it errors or is interrupted. **Also run `reindex <dir> <obj>` after restoring any backup taken before this version** (restore swaps in the backed-up `indexes/` tree without reindexing, bringing back the old layout even after a whole-db reindex). Run `reindex` before `remove-index`/`remove-field` on affected objects, otherwise stale high-numbered files stay in an orphan directory (unread, but counted by `size`). **Do not restore a backup taken by this version into an older binary's root** (objects at `splits` 16 and 64 and above would route index reads and writes by the old table); if done, run `reindex` there.

Performance side effect: non-equality reads open fewer idx files (half at `splits` 16 and 64+). The parallel group-by pass-1 route needs at least 4 idx shards, so objects at `splits` 16 (now 2 files) no longer take it.

## Unreleased (keyfile tiers, fallocate, splits = 4)

**BREAKING — do not open or restore new-tier objects with an older binary.** Objects created with `splits` 4, 8 or 16 by this version (and backups taken by it) carry smaller keyfiles than the previous 1M-slot tier expected. An older binary opening such a keyfile extends it up to its own tier, which changes the slot count and silently loses records; restoring one of these backups into an older root is the same failure. A whole-root downgrade is refused by the version check, but a restore into an older root and a same-version-string build are not guarded. Operators: never point an older binary at a root this version created, and never restore its backups into an older root.

**Keyfile slot tiers tightened.** `slotcask_default_slots_for_splits` now returns 512K slots/shard for `splits ≤ 16` (was 1M), 256K for `≤ 256` (was `≤ 128`), 128K for `≤ 1024`, 64K above. More splits no longer shares headroom with its neighbour: total capacity at the 75 % growth trigger is non-decreasing as `splits` doubles, equal exactly where a tier step halves the slots (16/32, 256/512, 1024/2048). A new 8-split object's keyfiles take 96 MiB total instead of 192 MiB, and it resplits in place twice as early (about 3.1 M records instead of 6.3 M); bulk loads pre-grow before inserting.

**A non-empty keyfile is always mapped at its own size.** `kf_open_file` previously extended a populated file smaller than the tier up to the tier on a writer open (silently changing the slot count and the probe) and failed reader opens on it — and several readers treat a failed acquire as "skip this shard", silently losing records. Both branches are gone: readers and writers map any non-empty keyfile at its own size; the tier only sizes an empty or freshly created file. A non-empty file whose size is not `24 + n*24` with `n ≥ 1` fails with `EINVAL` (repair: restore or reindex the object cleanly).

**Keyfiles are block-reserved at creation and growth (Linux).** Fresh keyfiles — and resplit/compaction targets — are sized with `fallocate(2)` (mode 0), so the mapping stores used by bulk windows fail with a clean `ENOSPC` on a full disk instead of `SIGBUS` mid-window. Filesystems without `fallocate` fall back to the sparse `ftruncate` with one log line per process; any other failure fails the operation. A failed allocation during `create-object` now rolls the half-created object back through the same journaled removal `drop-object` uses (tree, `schema.conf` line and `fields.conf` removed; the shared tenant `dirs.conf` line stays; one error reply; a leftover that cannot be removed immediately is finished at the next start, so a retry right away can report the name busy until then). A failed resplit/compaction allocation abandons the rebuild with the old keyfile intact — the same failure handling as any other phase-A failure, with no new back-off. Existing sparse keyfiles are untouched, and backups copy data extents only, so restored keyfiles are sparse again. On copy-on-write filesystems (btrfs, ZFS, reflinked XFS) a later overwrite of an allocated block can still need a new block, so the clean-`ENOSPC` protection is partial there.

**`splits = 4` is the floor and the default.** `MIN_SPLITS` is 4 and `create-object` defaults to 4 (`DEFAULT_SPLITS`); `index_splits_for(4) = 1`. The auto-reshard sizing bands drop accordingly: below 1M live records an object is advised to stay at 4 splits, 1M–5M advises 8, 5M–10M advises 16 (10M+ unchanged). Callers skip when the target does not exceed the current `splits`, so an existing object is never lowered. `splits` 2 and 6 remain refused.

- **Behaviour differences.** New objects at `splits` 8 and 16 resplit twice as early. `shard-stats`' `max_grows` is relative to the current tier, so an existing 8/16-split object whose shards still carry 1M-slot files reads one `grow` higher than before. `size` reports allocated (`du -sb`) bytes: a new object's keyfiles are physically allocated at create time (an 8-split object 96 MiB, a 256-split object 1.5 GiB, a 4096-split object 6 GiB), and each reshard/resplit/compaction target is allocated in full; the rebuild space preflight does not count the target's allocation, so a large reshard can still fail with `ENOSPC` mid-rebuild (it rolls back loudly). Non-Linux builds keep sparse keyfiles (`F_PREALLOCATE` is out of scope).

## Unreleased (bulk-insert throughput)

**Segment files are pre-extended ahead of the append head, and large bulk windows store through the mapping.** A segment file was a sparse 128 MiB file, so the first store into each never-written page forced a block allocation that the next `fdatasync` waited on, and since the single-write `pwrite` change every segment flag and keyfile slot store was a syscall. Each stream now keeps up to one chunk (32 MiB, ramped up from 256 KiB for a young stream) of its active segment zero-written and synced ahead of the head, extended by the reserving request thread when the head passes the half-chunk mark; the reservation never returns space above the zero-written end. Bulk windows with 64 or more records (Linux) then store segment flags, keyfile slots and header counters through the mapping instead of one `pwrite` each. The keyfiles stay sparse.
- **Measured** (1M rows, `bench-kv-parallel`): system CPU fell from about 27 s to about 10 s; parallel JSON and CSV and single CSV rates rose roughly 15-25%, single JSON stayed flat. Run-to-run noise from disk stalls is large.
- **Behaviour differences.** `size` and `backup` space accounting (`st_blocks`) can grow by up to one chunk (32 MiB) per active segment file. A failed extension (for example `ENOSPC`) fails the record that needed it with the row error `storage full`; a keyfile page that cannot be allocated during a mapping store on a full disk raises `SIGBUS` instead of a clean error (forward replay of the commit marker recovers the window on the next start). Non-Linux builds keep the previous behaviour.

**Plain typed bulk inserts build their rows before taking the shard locks.** Since the packed layout, every typed bulk insert computed each value inside the per-shard locked window, which kept the records off the batched payload-staging wave (parallel staging plus one sync per file) and cost about three times the throughput of the earlier release. Plain upserts (not `if_not_exists`, not update, no `auto_create` or `seq` default) now build every row in a parallel pre-pass, drop rows that fail construction before any reservation, and stage on the wave. Other requests keep the in-window path unchanged.
- **Behaviour differences.** A corrupt stored record is now overwritten by a plain bulk upsert instead of failing the row with `invalid OLD record`. The per-row memory reservation no longer includes the old record's size. `auto_update` timestamps are taken at pre-pass time. Unindexed plain upserts from concurrent requests can now share a commit chain.
- **Crash note.** A request cancelled after staging can leave abandoned staged segment records, a class that already exists for single writes; recovery steps over them.

## Unreleased (docs audit, bench fixes)

- **CLI docs.** `docs/cli/index.md` now lists every command (schema and object administration, auth admin, `restore`, `explain`, `estimate-index`, `version`) and describes `size` correctly (disk bytes, not the record count). The `shard-db` usage text takes `<dir> <object>` throughout and lists `drop`, `reindex`, `estimate-index`, `explain`, `stats`, `stats-prom`, `db-dirs`, `vacuum-check` and `shard-stats`.
- **Docs.** 15 broken intra-doc anchors fixed; `shard-cli` and bulk-loading pages added to the nav; the bulk-insert `file` source limit (`QUERY_BUFFER_MB`) documented in bulk.md and limits.md; AGENTS.md source layout lists the newer modules.
- **Benchmarks.** `bench-write-path` (single insert/update/delete, mature insert, 20k bulk request latency; see `docs/plans/2026-12-25-durability-waits-audit.md`). `bench-kv-parallel` now fails loudly on a bulk-insert error, verifies the final `count` for every phase, and sizes the daemon's `QUERY_BUFFER_MB` to 10× the generated source (a single bulk request needs several times its source size) (`SHARD_TEST_QUERY_BUFFER_MB` overrides); before, a 10 M-row run silently loaded nothing and printed meaningless rates.

## Unreleased (read-path performance)

**Cursor finds no longer build a prefilter set that is certain to be thrown away.** The cursor path used to build a candidate set from a broad single btree seed and then free it for exceeding the keyset cap (`g_ordered_find_keyset_max`, 100 000). It now skips that build when the planner's capped estimate walk saturated the seed (more than N/`RANDOM_SEQ_COST_RATIO` index entries, default 8), the order-index walk was chosen, and that budget already reaches the cap, so the old code would always have discarded the set. The response is identical; only the wasted build goes away. Unestimable seeds (btree `contains`, `like`, `regex`, `exists`, `len_*`), trigram seeds, bitmap seeds, seeds below the cap, composite, intersect and union plans, and any request with `total` keep the previous path. With the default ratio the effect shows from about 800 000 records up.
- **Keyset counter.** The KeySet filled-count is split over eight 64-byte-aligned stripes, one per inserting thread (round robin), so parallel index walks no longer bounce one cache line, nor the line that holds the read-mostly `keys`/`state`/`mask` fields. `KeySet` is now allocated 64-byte aligned.
- **Benchmark.** `shard-db-bench run bench-read-path` times point reads, count, find, cursor, aggregate, join, scan and get-during-bulk-write for A/B comparison with `scripts/bench-ab.py`; `SHARD_BENCH_RECORDS`, `SHARD_BENCH_ONLY` and `SHARD_BENCH_SKIP_SCAN` narrow a run.
- **Audits.** `docs/plans/2026-12-24-write-path-mmap-vs-pwrite-audit.md` and `2026-12-24-read-path-audit.md` record which stores use `pwrite` versus the mapping and which reads use the mapping, `pread` or `O_DIRECT`. They were written against the tree before these two changes.

## Unreleased (bitmap self-heal, stage 3b)

**Damage to a bitmap file found while serving is now healed without a restart, shard by shard.** Stage 3a made every bitmap open reject a damaged header or dictionary with `EUCLEAN`; nothing reacted to it. Now the owning object is quarantined (one table entry per object, with a kind mask: btree/trigram and/or bitmap), the damaged kf shards are recorded, and the background healer rebuilds only those shards' bitmaps from the keyfile and segments. See [Indexes → Damaged index files](../concepts/indexes.md#damaged-index-files).
- **Triggers.** A bitmap cold-open rejection, a cached-open header or dictionary-checksum mismatch, a poisoned `bm_dict_add`, a `bm_slotmap_prepare` rejection, a failed `bm_sync` (also writes the heal marker before the call returns), a failed dirty-bitmap flush at cache eviction, and a failed remap `msync` on a live resplit.
- **Per kind and per shard.** Btree/trigram opens are refused only while the entry has the btree kind; a `.bm` open only for a listed damaged shard (every shard once more than eight are listed). The planner stops planning bitmaps while the bitmap kind is set and keeps btree/trigram plans (and vice versa); the request gate, the DEGRADED write refusal, the `backup` refusal and background-job skips stay per object. Executors that planned before the fault fail `EUCLEAN` at the bitmap open (never a silent empty answer).
- **Heal marker.** Before the sweep the healer writes `.bmfix-q<shard>` (`.bmfix-qall` past eight shards) and fsyncs it, replays the object's kept commit markers skipping bitmap edits for exactly those shards, rebuilds those shards' bitmaps (`bitmap_rebuild_shards_durable`), and removes the markers. A BITMAP+BTREE claim, or an object carrying `.bmfix-disabled`, takes the stage 2 full reindex. The name is separate from the resplit's `.bmfix-<shard>` so a concurrent resplit can never remove it. A heal marker left by a stop or crash is repaired by the next start's `bmfix_recover_all`.
- **Startup.** After an unclean stop, bitmaps that pending commit markers touch are checked before the replay; a damaged one gets a heal marker and is rebuilt first, so a damaged `.bm` no longer fails the replay and refuses startup. Clean stops write the heal markers of every quarantined bitmap object before deciding the clean stamp.
- **Stage 2 flag.** `flag_durable` now follows set-after-durable-write and clear-before-remove, with a per-entry claim epoch for the one writer without the object lock (the btree cache eviction flush), and `btheal_startup_heal` no longer leaves `flag_durable` set after the flag file was unlinked but its directory fsync failed.
- **Stats.** `index_heal` gains `bitmap_quarantines_total` (damage events that grew an entry's damaged set) and `bitmap_heals_total` (completed rebuild attempts; an attempt that finishes while newer damage arrived counts and the entry stays quarantined for the next one); Prometheus `shard_db_index_heal_bitmap_quarantines_total` and `..._bitmap_heals_total`.
- **Upgrade note.** No on-disk format change beyond the new `.bmfix-q*` marker names in the existing `.bmfix-*` family (a build without this change reads them as "rebuild every bitmap shard").

## Unreleased (bitmap hardening, self-heal stage 3a)

**A bitmap file whose header or dictionary does not describe a usable file is now rejected with `EUCLEAN` instead of being read out of bounds or answering wrong.** The repair is `reindex` (runtime quarantine and automatic heal for bitmaps is stage 3b).
- **Validation.** One validator (`bm_hdr_validate`) replaces the ad-hoc checks: magic, version, flags, stride (computed in 64 bits; the old 32-bit helper wrapped for `slots` near 2^32), `dict_off`/`bitmaps_off` order, body inside the file, `n_values` within `max_values` (not for bool files, whose dictionary is fixed at two values), and, on a cold open, a dictionary walk that must end exactly where the bitmaps start. A cached file's header is re-checked on every open (O(1)), so in-place damage behind a live mapping no longer reads past it. The dictionary is walked on a cold open and when a keyfile rebuild remaps the file; every cached open also compares a per-entry checksum of the dictionary region (recomputed whenever this process replaces the file), so in-place damage to a value or length behind a live mapping fails with `EUCLEAN` instead of silently mis-answering.
- **Keyfile rebuilds.** A bitmap with a damaged dictionary is skipped and retired during growth or compaction (as a damaged header already was) instead of aborting every growth of that shard; `bm_file_is_corrupt` now applies the same full check.
- **Dictionary.** Adding a value to a dictionary whose walk is short or inexact is refused, so a poisoned dictionary can no longer drop values or re-index the rest.
- **Publish.** Replacing a bitmap file opens, maps and validates the new file before the rename; a failure leaves the live file, the handle and the cache entry untouched (previously a failed `open`/`mmap` after the rename could leave a closed fd or an unmapped map in the cache entry).
- **Full disk.** New dictionary values, grown tails and rebuild temporaries reserve their blocks (`posix_fallocate`), so ENOSPC fails the operation instead of faulting with SIGBUS on the first bit store. A failure surfaces from a write as a generic window failure. On filesystems without native fallocate (glibc then emulates it by writing every block) each of these operations writes its full file instead of a sparse extend.
- **Counts.** `bm_count` and the AND-popcount ignore padding bits above `slots`.
- **Upgrade note.** No on-disk format change; every file the engine writes passes the validator. A file that loaded before despite an out-of-range field now fails to open with `EUCLEAN`; run `reindex`.

## Unreleased (btree self-heal, stage 2)

**Damage to a btree or trigram index file found while serving is now healed without a restart.** A failed btree `fdatasync`, a failed dirty-page flush at cache eviction, damage reported by a page decoder or iterator, and a bulk-merge extract mismatch quarantine the owning object in memory and write the durable `.btheal-pending` flag; a background healer then rebuilds the object (marker sweep, strict reindex, flag removal). See [Indexes → Damaged index files](../concepts/indexes.md#damaged-index-files).
- **Gate.** Requests on a quarantined object wait (no lock held) for at most `min(request timeout, 30 s)`, then answer `query_timeout`; at most `max(1, workers/2)` wait per object.
- **DEGRADED.** A failed heal is retried with backoff (60 s up to 1 h). Meanwhile reads are answered by scan (no btree/trigram index is planned; cursor finds report that the order field is not indexed), and writes and schema modes are refused (`object writes paused: ...`). `backup` is refused until healed.
- **Startup.** A failing startup rebuild no longer refuses to start: the object is served DEGRADED with the flag kept. A flag that cannot be made durable still refuses. A clean stop withholds the clean stamp (`BTHEAL-SHUTDOWN`) if a flag cannot be made durable.
- **Operator.** `reindex <dir> <obj>` heals a quarantined object; `drop-object`, `create-object` and `restore` clear or re-register the entry.
- **Stats.** `stats` `index_heal` gains `active`, `degraded`, `quarantines_total`, `gate_waits_total`, `gate_timeouts_total`; Prometheus `shard_db_index_heal_active`, `..._degraded`, `..._quarantines_total`, `..._gate_waits_total`, `..._gate_timeouts_total`.
- **Hardening.** The leaf and internal-page binary searches and the page-entry accessor no longer trust the page's entry count, slot offsets or entry length: a garbage page was previously able to crash the daemon (SIGSEGV) in `btree_search`; it is now reported as damage (`EUCLEAN`). Range-iterator users (cursor walks, the chunked find walker, group-by and aggregate scans) treat a damaged iterator as an error instead of a clean end of data (previously three callers read uninitialised values and ten aggregate loops ended with a short result).
- **Test controls (TEST_BUILD only).** The test control channel's message gained a 96-byte text field.

## Unreleased (btree self-heal, stage 1)

**A crash in the middle of a btree edit no longer leaves a silently torn index.** At startup after an unclean stop, affected objects are rebuilt (strict reindex) before the server accepts connections, behind a durable `<obj>/indexes/.btheal-pending` flag (which objects, and what a failed rebuild does, are described under 2027.01.1 and stage 2 above). Index iterators now fail with `EUCLEAN` when their seek position is damaged instead of returning an empty result.
- **Marker durability on replay.** Replaying a retained commit marker (gate, startup sweep, single-window replay) first fsyncs the marker slot and its directory; if that fails, the replay is refused and the marker kept. The normal write path adds no sync.
- **Upgrade note.** Damage left by a crash under an older release is repaired by the 2027.01.1 upgrade reindex. New on-disk file `.btheal-pending` (older binaries ignore it, so do not downgrade while `.btheal-pending` exists: the markers of a flagged object are replayed without their btree edits). Runtime quarantine of damage found while serving is stage 2 (above).

## Unreleased (write-path speed audit)

**Faster durable writes (same ACID guarantees).** Measured on ext4 NVMe, interleaved A/B: single insert/update/delete on a warm object are about 70% faster (marker slot, keyfile `pwrite`, one sync per file); bulk insert on a cold-start object up to ~20x faster on ext4 (keyfile slot writes no longer fault on clean pages); bulk-insert record build is 6-14% faster (no per-field schema re-validation).
- **Keyfile slot and header writes use `pwrite`.** Window-commit stores no longer go through the `MAP_SHARED` mapping (a write to a just-synced clean page stalls on the filesystem journal); one `fdatasync` makes slot and header durable on Linux. A failed `pwrite` fails the window (a deferred request fails it at its own keyfile apply and retries it in-request; if the retry also fails the marker is retained and forward replay redoes it). Keyfile readers now always take the cache lock: a full cache returns `EBUSY` after a short bounded wait instead of serving an unlocked private mapping.
- **Per-shard marker slot** (`data/kf/<shard>.mk`) replaces marker-file creation for windows whose shard slot is free. New on-disk file; old binaries ignore it (shut down cleanly before upgrading, as always). A slot with a bad checksum is ignored rather than failing startup. See [Storage model](../concepts/storage-model.md). `SHARD_DB_NO_MARKER_SLOT=1` disables it.
- **macOS durability: every sync is now `F_FULLFSYNC`.** `fsync` and `fdatasync` on macOS only reach the drive's write cache; all durability steps (markers, keyfile and segment syncs, index/bitmap commits, atomic file publishes, directory syncs) now go through `shard_fsync`/`shard_fdatasync`, which use `F_FULLFSYNC` and fall back to `fsync` on filesystems that reject it. Writes on Apple hardware are slower (milliseconds per sync) but survive power loss. Linux behaviour is unchanged. The `msync`-only steps on mapped files (keyfile commit, resplit, compaction's keyfile syncs and recipient-segment sync, bitmap slot-map apply) are now followed by the same helper on non-Linux platforms.
- **Bitmap commit stores use `pwrite`.** A bit set or cleared by a write commit is written as one byte with `pwrite` instead of a store through the mapping (about 12% faster single insert/delete on a bitmap-indexed object; no format change).
- **Segment flag stores use `pwrite`.** Tombstoning the OLD record of an update or delete, and the activation flip, are written as one byte with `pwrite` instead of a store through the mapping (about 8% faster single update, 12% faster single delete on a warm object; insert unchanged). Readers see the byte at once; no format change. A failed write fails the window like a failed segment sync.
- **Write-path marker check is O(1) per shard.** A write no longer reads the whole `data/kf/` directory to find its shard's retained markers. A shard whose last check found nothing re-checks only its fixed-name slot marker, unless a file-named marker has been published since (any shard; tracked by an in-process epoch). Single update/delete at `splits=4096` are about 32% / 38% faster; at default splits it is unchanged. **Behaviour change:** a stray marker-namespace file or leftover temp planted into `data/kf/` by something other than this process's own publish path is detected at startup recovery (or the next check after a file-marker publish), not on the very next write.
- **Keyfile header counters are exact after a failed or interrupted commit.** `total`/`deleted` are booked as increments on a different page than the slot, so a failed counter `pwrite` (or a crash that wrote back only one page) left `count` and the growth trigger off until the next vacuum or resplit. The shard header is now recounted from its slots on the failing request and before any retained marker is replayed (a full scan of that one shard under its writer lock, logged as `kf header counters drifted`). A slot flag outside 0..2 found by that recount refuses the replay and keeps the marker. No format change; the hot path is unchanged. Plan: [2026-12-21-kf-counter-drift.md](https://github.com/sayyiditow/shard-db/blob/main/docs/plans/2026-12-21-kf-counter-drift.md).
- Segment syncs on Linux are one `fdatasync` (no preceding `msync`); the activation/tombstone and commit ordering is unchanged.
- **Cache identity check skipped between rebuilds.** The keyfile and segment caches no longer `stat` the file on every warm acquire (about 4 `stat` calls per record in an indexed bulk update). The check is kept while any object-exclusive operation (rebuild, vacuum, truncate, restore, drop, reshard) is running and for one re-proof after each, and at every keyfile growth rename. Files under a live daemon must still only be changed by the daemon.

## 2026.12.2 (2026-12-20)

Patch release: security-audit fixes (damaged segments/indexes, boundary-value query bugs) and the `auto_key` cursor fix. Same minimum supported source (**2026.11.1**), no on-disk or wire format change; npm binding **1.6.1**. Details: [2026.12.2 release notes](../release-notes/2026.12.2.md).

**Security audit slice A: damaged segment addresses.** A keyfile slot (or commit marker) whose segment address lies past the end of its segment file used to crash the daemon with SIGSEGV on a full-scan `find`, and a shard whose scan failed was silently skipped, so criteria `count`/`aggregate`/`find` returned and `bulk-delete`/`bulk-update` criteria scans acted on a partial candidate set while reporting success. Every segment reader now bounds-checks the record against the mapping, and a failed shard scan fails the request: `count`/`aggregate` answer an error, bulk criteria writes fail before touching anything, and `find` errors (or, once rows are streamed, ends unterminated like other mid-stream failures). A damaged btree index file (flipped bytes, torn pages) no longer overflows a buffer in the leaf decoder or reads past the mapping on a bad page id: the indexed request fails instead (`reindex` repairs; the binary-search and internal-page paths are intentionally unchanged to keep the hot path as it was). No format or protocol change. Plan: [2026-12-19-audit-security-segment-bounds.md](https://github.com/sayyiditow/shard-db/blob/main/docs/plans/2026-12-19-audit-security-segment-bounds.md).

**Boundary-value audit (indexed types).** Three silent wrong-result bugs found by a differential matrix of every scalar type against an unindexed twin: (1) `between` on a full scan returned wrong rows for `time`, `ipv4`, `ipv6` and `uuid` (bounds ignored), nothing for `byte`, and was unsupported for `enum`; (2) the all-zero `ipv4` (`0.0.0.0`), `ipv6` (`::`) and nil `uuid` never matched `eq`/`neq`/`lt`/`between` on a scan although zeros are values; (3) open-ended indexed ranges (`gt`/`gte`/`neq`) dropped keys that start with four `0xFF` bytes and are longer, such as an indexed `long`/`timestamp` holding its maximum, an all-`f` `uuid` or an `ipv6` starting `ffff:ffff`. All fixed; no format change.

**Fix: keyset cursor on `auto_key` objects.** On an `auto_key=uuid` or `auto_key=seq(...)` object, a cursor walk over a tie group (rows sharing the `order_by` value) skipped or repeated rows, and at a small page size could loop forever: the cursor carries the key in wire form (uuid text / decimal) but the tie-break hashed it as if it were the stored key (16 raw bytes / 8 big-endian bytes). The cursor key is now converted to stored form before hashing; a cursor key that does not parse for the object's `auto_key` mode is refused (`invalid cursor key`). Natural-key objects were never affected. No format or protocol change.

## 2026.12.1 (2026-12-19)

**Upgrade and compatibility.** The minimum supported source release is **2026.11.1** (a populated root must carry 2026.11.1 or later clean-open evidence); this release removes the legacy object layout and both startup migrations, so a root with non-packed objects is refused with a named error (install 2026.11.1, start it once to completion, then upgrade). Opening a root re-stamps `$DB_ROOT/.version`; afterwards 2026.11.x and npm binding 1.5.0 and earlier refuse it (downgrade barrier). Per-release detail: [2026.12.1 release notes](../release-notes/2026.12.1.md). npm binding **1.6.0** (minimum prior binding for a direct upgrade: 1.4.0).

**Coverity batch.** Data-race, fsync/close-result, null-dereference and 128-bit overflow guards (`vacuum_recommended`, auto-vacuum percentage), a mkdir-first `truncate` preflight, and annotations for by-design findings. No behaviour change on the happy path.


**Diagnostics audit (slice 13).** `shard-stats <dir> <object>` no longer waits for a running rebuild of that object (it is lock-free like the all-objects form); `load_schema` no longer caches a miss, so a lock-free reader racing `create-object` cannot leave the new object with a zero schema; the all-objects form snapshots the tenant list under its lock. `diagnostics.md` and `monitoring.md` now match the real `stats`, `stats-prom`, `list-objects` (`{dir,objects}`, creation order) and `describe-object` shapes.

**Audit minors (pre-release sweep).**
- **Join grammar is now strict inside an entry.** A JSON join entry with a missing or doubled comma is `invalid join entry`, and a repeated member is `duplicate key in join entry` (the tolerant object parser used to accept both); syntax errors inside a `fields` array are likewise `invalid join entry` now rather than the more specific message. NQL `--join ... fields a,` (trailing comma) is `invalid join field`. These were accepted before, so a caller that sent malformed join entries now gets an error.
- **Clearer messages.** An NQL join `fields` list over 1023 bytes is `join fields too long` (was `too many fields`); an empty `join` value (`"join":` with nothing after it) is `invalid join` (it used to run as a plain find with no join); `rename-field` with an embedded NUL (`\u0000`) in `old`/`new` is `invalid field name` (it used to truncate the name and rename a different field).
- **Object lock keys are no longer truncated at 511 bytes.** The key (`<DB_ROOT>/<dir>:<object>`) is held in full, so two objects whose names differ only past byte 511 (long roots) no longer share a lock; a key of `PATH_MAX + 258` bytes or more is refused (`ENAMETOOLONG`, reported as the lock being unavailable).
- Test-only: the indexed v2-to-v2 join in `test_slotcask_v2_query.c` now actually matches (it joined city against order keys and could never match), and `jn_lock_order`'s failure-only diagnostics are documented as intentional.

**Per-key `if_by_key` on dict-form `bulk-update`.** The dict form can now carry per-key CAS: an optional top-level `if_by_key` maps a record key to an `if` condition (same grammar as the array form's per-record `if`; a top-level `if` still ANDs in). Additive: requests without `if_by_key` behave as before; a daemon older than this release ignores the member and updates unconditionally. Errors are request-level and write nothing (see error-codes.md). The array form's per-record `if` is unchanged. Also: two test-only CodeQL `cpp/overflowing-snprintf` alerts in `test_r1_routes.c` fixed.

**NQL missing driver object.** NQL `find`/`count`/`aggregate` on an object that does not exist now answers `Object [<name>] not found. Use create-object first.` (same text as the JSON path) before any lock is taken; previously the daemon created a permanent per-object lock entry for every name queried, so a client could grow the lock table without bound.

**Join audit slice 12 (JN-1..JN-17).** `find` + `join` hardening (JSON and NQL):
- **Breaking: strict `join` grammar.** Every deviation is now an error instead of being silently dropped/reinterpreted: entries must be objects; `object`/`local`/`remote` are required non-empty valid names; `type` is exactly `inner`/`left` (absent = inner); explicit `as` must match `[A-Za-z0-9_-]{1,64}`; `fields` is a non-empty array of unique non-empty strings (1-255 bytes, no control chars, max 256 incl. `key`); unknown keys, trailing garbage, unterminated arrays, `join:[]`/`null`/`{}`/`""`, and entries >= `MAX_LINE` are rejected; malformed error text is JSON-escaped. Errors answer a valid `{"error":"..."}` containing the cause (see `error-codes.md` Joins).
- **Breaking: join count cap 16** (JSON and NQL `--join`): 17+ answer `too many joins (max 16)`; previously there was no cap and an allocation failure could return success with a NULL spec array.
- **Breaking: `local` must name live driver fields.** Unknown fields, `"key"`, and composite-part mistakes error; composite `local` requires equal remote composite arity and cannot join `remote:"key"`.
- **Breaking: `<as>.key` now returns the matched remote key** in wire form (dashed UUID / decimal sequence / raw key), first among the join's columns, JSON-escaped or CSV-quoted; `fields:["key"]` alone yields only that column. Previously it was always `null`/empty and `fields:["key"]` also auto-filled every remote field. Keys containing commas/quotes/backslashes/unicode are escaped by the emitters, including column names derived from object names.
- **Breaking: indexed-field joins are deterministic.** When multiple remote rows share the indexed value, the match is the remote row with the smallest hash16 (bytewise) across all index shards, stable across runs and `vacuum --splits`; still one output row per driver row. Use a unique index or `remote:"key"` for exact lookups.
- **Breaking: `order_by` is rejected with `join`** (`order_by is not supported with join`), including NQL `--order-by`; join paging remains unordered `offset`/`limit` (`--order` alone is accepted and has no effect). NQL `--format dict --join` now also answers `format=dict is not supported with join`. Precedence: join schema errors, then `cursor with join is not supported`, then the `order_by`/dict checks.
- **Breaking: `join` is rejected on every mode except `find`** (`join is only supported with find`): JSON `count`/`aggregate`/`get`/`exists`/`keys`/`bulk-insert`/`bulk-delete`/`bulk-update`/`size`/`explain` and NQL count/aggregate/`--explain`; `fetch` keeps `fetch does not support join; use find`. Previously these modes ignored `join` (a `bulk-delete` carrying a join deleted more than asked).
- **Security/authorization: every joined object needs read access.** For non-trusted callers `is_authorized(token, dir, remote, "find")` must pass for every distinct `join[].object` before any schema lookup/lock; an unauthorized or unknown remote answers `auth failed` uniformly (no existence leak). Trusted IPs bypass as before. Object-scoped tokens can no longer join into another object in the same dir.
- **Concurrency: driver + all remotes are read-locked together.** A new canonical sorted-order multi-rdlock (`objlock_rdlock_many`/`objlock_rdunlock_many`, de-duplicated) is taken at dispatch for the driver and every distinct remote and held for the whole streamed response, released on every exit. Joins no longer return short/empty results during remote rebuilds (`vacuum compact`/`--splits`, `add-field`, `edit-field`), a concurrent `drop-object` no longer races a join into regrowing storage, and drop+recreate no longer reads a stale schema. Status: immutable reader-preferring rwlocks mean steady join traffic or a slow client can delay a writer on the remote exactly as for the driver (documented in `joins.md` / `concurrency.md`).
- **Index check by declaration, not shard files.** Joins use `field_has_index_type(..., IT_BTREE)` (`index.conf`) instead of probing shard files, so a btree-indexed remote with zero records works (inner -> 0 rows, left -> nulls) and the error is `join remote field [<obj>.<field>] must be 'key' or have a btree index`; bitmap/trigram-only and unindexed fields get the same accurate message (unreadable `index.conf` fails closed).
- **Planner: no `offset+limit` candidate pushdown below a post-filter.** Pure-OR/keyset builds collect the full union when `excludedKeys` or any inner join can still drop rows; all-left joins keep the fast path. Fixes OR+inner join + small limit/offset returning empty/wrong pages, and `excludedKeys` + OR + limit returning empty pages.
- **Docs/consumers:** `docs/query-protocol/{joins,find,overview}.md`, `docs/concepts/multi-tenancy.md`, `docs/reference/{error-codes,limits,changelog}.md`, and `npm/index.d.ts` updated for the strict grammar, cap, key column, deterministic match, auth/locking, no `order_by`, and `find`-only scope. Tests updated: `test_slotcask_v2_query.c`, `test_slotcask_v2_parity.c`, `test_scalar_grammar_routes.c`, `test_joins.c`.

**Fetch/keys/exists/get audit slice 11 (FKE-1..FKE-9).**
- **Breaking: `fetch` is a real keyset walk.** Every `fetch` format now uses the stable `(kf shard id, hash16 memcmp)` order; the returned `cursor` is an opaque `k1:<splits>:<shard>:<32 hex>` token of the last row served instead of a decimal live-entry skip count, so consume-and-delete walks, deletes, updates and shard growth/resplits no longer silently skip or duplicate rows. A walk serves every row that exists for the whole walk exactly once while `splits` is unchanged; a reshard (`vacuum --splits`, auto-reshard) makes an old token answer `cursor is stale: object was resharded; restart the walk`. Old numeric cursors, `""`, `"null"`, non-string values and malformed tokens answer `invalid cursor`. `keys` stays in keyfile slot order and is not correlated with `fetch` order. Per-page cost is `O(shard size)` (flat in depth: one keyfile-shard pass, no segment reads for unselected rows), not `O(limit)`; the selection heap is bounded/charged to `QUERY_BUFFER_MB`, so a very deep offset can return `query memory buffer exceeded`.
- **Breaking: `fetch` offset paging shares that order and has stricter combinations.** Offset pages `0,N,2N,...` are contiguous and complete on a quiet object (exact scanned live counts, never the advisory kf headers) and a portal page's tail cursor is the token of its last row; offset paging remains approximate under concurrent writes. `cursor` with a positive `offset` answers `offset cannot be combined with cursor` (`offset:0` allowed). `format:"csv"` is offset-only: any non-null cursor answers `cursor cannot be combined with format csv` (`cursor:null` is treated as absent); CSV offset rows also follow the new order. `format:"rows"` responses gain the additive `"cursor"` member.
- **Breaking: `fetch` `total:true` is numeric and keeps `cursor`.** The response keeps the normal `results`/`columns+rows` envelope and adds `"total":N` (live count from the kf headers with the standard clamp) plus the cursor; the legacy `{"rows":...,"total":null}` renaming is gone. The string `"true"` still parses as before via `json_obj_is_true`. `total` with CSV stays an error.
- **Breaking: `fetch` rejects `criteria`/`join`** (`fetch does not support criteria; use find` / `fetch does not support join; use find`) instead of silently ignoring them.
- **Breaking: strict read parameters on `get`/`exists`/`not-exists`/`fetch`.** `fields` is a string or array of unique live field names (`unknown field '<name>' in projection`, shape/duplicates -> `fields must be a string or array of field names`); multi-get rejects `fields` (`fields is not supported with keys`); a non-string JSON `key` (including numbers and `null`, so numeric keys on `auto_key=seq` objects must now be sent as strings) answers `key must be a string` on `get`/`exists`/`insert`/`update`/`delete`. `format` is validated on `get`/`exists`/`not-exists` (`format must be rows, csv, or dict`); `delimiter` is validated on multi-key forms. `keys` with `format:"rows"`/`"dict"` remains a plain array (documented).
- **Multi-key read errors name the cause.** A bad element answers `invalid key at index N: <reason>` (non-string, empty, invalid auto-key uuid/seq, bad escape/control); a non-array `keys` answers `keys must be an array of strings`. A key longer than `max_key` (within the storage ceiling) answers `null`/`false` like the single-key form instead of failing the request. Duplicate request keys still produce one member per request key.
- **Breaking (data on the wire): JSON surrogate-pair escapes in record values now decode to one 4-byte UTF-8 code point** (same decoder as keys): insert/update/bulk-insert with `"\ud83d\ude00"` store/return `F0 9F 98 80`, so `find` raw-emoji and escaped spelling agree. Lone/mispaired surrogates return an `invalid ...` error and store nothing. Values already stored as CESU-8 (two 3-byte surrogates) by earlier releases are **not migrated**; rewrite those records if strict UTF-8 clients read them. `delimiter` with a malformed/surrogate escape answers its existing `delimiter must be a single character` error (not out-of-memory); out-of-memory still answers `out of memory`.
- **Docs/consumers:** `fetch` guarantee, order, cursor token, per-page cost, `total` shape and CSV escaping/value-formatting in `find.md`/`overview.md`/`recipes.md`/`ordinary-type-integration.md`/`packed-csv-commands.md`. `npm/index.d.ts` and the shard-cli response-shape comment updated for the additive `rows` cursor and read-parameter shapes.

**Cursor pagination audit slice 10 (CUR-1..CUR-5) + IDX-1.**
- **Breaking (small): `offset` with `cursor` is rejected.** A positive `offset` on `find` with `cursor` (including NQL `--offset` with `--cursor`) answers `{"error":"offset cannot be combined with cursor"}` (`offset:0`/absent unchanged; `mode:"fetch"` offset+cursor is unchanged). Callers that sent a useless ignored offset must drop it.
- **`excludedKeys` is honored on cursor pages.** Excluded rows are skipped before criteria/offset/limit handling (so they neither count toward `limit` nor become the cursor resume point), and distinct existing matching excluded keys are subtracted from a cursor `total`.
- **`find` + `cursor` `total` is always numeric (may now time out).** When no cheap index/KeySet count is available (e.g. `not_exists`, an unindexed OR, `neq`) it now runs a full-record count instead of returning `null`; it is computed before any response byte, and a timeout returns one `query_timeout` error document (previously such totals were `null` and the page succeeded, so `total:true` on large objects with non-indexable criteria can now fail with `query_timeout`). `total:true` on every page repeats the count (which can be a full scan) — request it once. `mode:"fetch"` `total` was unchanged by slice 10 (slice 11 above changes it to the numeric live count with cursor).
- **Indexed `double`/`float` canonicalise `-0.0` to `0.0` in index keys.** This fixes cursor walks over signed zero (ASC used to lose the `-0.0` group; DESC re-served rows and never terminated) and makes indexed `eq 0`/`gte 0` counts match a record scan; index-driven `group_by` now shows one `0` group instead of separate `-0`/`0` groups (scan-path `group_by` is unchanged). No migration or legacy `-0` key handling is included.
- **IDX-1: `reindex` and `add-index` work on indexed varchar values over 255 bytes.** The spill-run reader's value buffer is now `BT_MAX_VAL_LEN` (544) instead of 256, fixing `corrupt spill entry ... exceeds buffer size 256` during `reindex` and `No such file or directory` during `add-index` on live data with indexed values up to the 543-byte content cap. Writes of 544 content bytes remain refused at insert (`invalid NEW index key`).
- Cursor tokens remain opaque/stateless (hand back verbatim; not validated against the request) — documentation clarified in `find.md`.

**Aggregate audit slice 9 (AG-1..AG-6).**
- **Breaking (AG-3):** more than 32 aggregate specs now answers `{"error":"too many aggregates (max 32)"}` on both JSON and NQL (`MAX_AGG_SPECS` is 32); previously 33+ specs were accepted and could overrun the fixed `MAX_AGG_SPECS` arrays.
- **Breaking (AG-5):** whole-table `count(field)` for every non-presence type (`int`, `short`, `long`, `float`, `double`, `numeric`, `bool`, `byte`, `enum`, `ipv4`, `ipv6`, `timestamp`) used to answer the live record count via the metadata shortcut, wrongly counting NULLs. It now computes the true non-NULL count (and excludes the encoded unset markers for varchar/date/datetime/datetimems/time/uuid) through the indexed walk or record scan. Counts shrink to the correct values wherever NULLs exist; whole-table `count(field)` is no longer O(1) (only bare `count` is).
- **Breaking (AG-2):** a whole-table aggregate (no `group_by`, no `having`) over zero matching records on an unindexed/scan object used to answer `[]` (CSV header only); it now emits one row matching the indexed shortcuts (`count` `0`, `sum` `0` at declared scale, `avg`/`min`/`max` `null`, CSV header + one row, `total:true` → `{"rows":[{...}],"total":1}`). `group_by` over no match stays `[]`; `having` with no `group_by` is unchanged.
- **Breaking (AG-1):** bitmap-indexed enum/bool `group_by` routes (no-criteria popcount and bitmap-criteria slot walk) used to drop every record whose group field was NULL (no bit is set); they now emit the NULL group (remainder `live − Σ bucket counts` clamped at 0, or a slot-level remainder walk; the remainder is best-effort and not atomic against concurrent writes: while writes to the same object are in flight, a transient small `null` group (bounded by the in-flight records) can appear even when no NULL rows exist, and the next call is correct). Counts per call change only by the previously dropped rows. Bitmap-indexed **varchar** `group_by` now routes to the exact record scan, so `""` and NULL each get their own group and responses change accordingly. A query timeout inside either bitmap loop now answers `{"error":"query_timeout"}` instead of a partial result.
- **Performance regressions (AG-1, deliberate correctness trade-off):** every bitmap-group `sum`/`avg`/`min`/`max` query (the former hbm route, no exceptions) and every varchar-bitmap `group_by` now runs the record scan instead of the bitmap route.
- **Breaking (AG-4):** aggregate parameters and specs are strict, matching slice-8 `find`/`count`: invalid `limit`/`order`/`format`/`delimiter`/`group_by`/`total`/`explain` return explicit errors (validated before the `explain` branch); `format:"dict"` is rejected for aggregate (`format must be rows or csv`); explicit JSON `null` for `limit`, `total`, `explain` or `group_by` is now an error rather than ignored (omit the key instead); `group_by` accepts an array of unique non-empty names or a single non-empty string (the string form is kept; `""`, `null`, duplicates, empty/over-long/non-string members are errors); `aggregates` must be an array; an entry missing `fn`, an over-long spec object (>1023 bytes), `sum`/`avg`/`min`/`max` without `field`, an empty/over-long/duplicate alias, duplicate resolved aliases (including two bare `count` specs and NQL `count(),count()`), an alias equal to a group field, and aliases containing `"`/`\`/control characters are rejected; NQL `sum()` and `--order-by` unknown names error. `alias` stays optional (defaults to `fn`/`fn_field`); `"group_by":"v"` and `group_by:[]` remain valid. Unknown `order_by` is now rejected on every path including the whole-table fast paths; without `group_by` a known field/alias is ignored, with `group_by` a known non-group field keeps `order_by '<f>' is not a group_by field or aggregate alias`. shard-cli defaults new row aliases to `fn`/`fn_field` instead of `n`. An unknown `fn` on the JSON wire now answers `unknown aggregate function '<fn>'` (it was `No valid aggregates`); the echoed name is sanitised.
- **AG-6 (documentation only):** `float`/`double` sums and averages follow plan-dependent summation order and may differ in the last bit between indexed and scan routes; results are not guaranteed reproducible across plans (use `numeric(P,S)` for exact totals).

**B+ tree index loss after large inserts (audit slice 8, FC-13).**
- **Two independent btree defects made index entries unreachable; both are fixed.** (1) Bulk builds of a tree with three or more levels (`btree_bulk_build_locked` and its streaming twin) used an internal child's first separator as that child's key in its parent, instead of the minimum key under it, so the child's leftmost subtree was routed into the previous sibling: lookups, ranges and trigram `contains` missed those entries and later inserts landed on the wrong leaf. They now use the subtree minimum (`bt_subtree_min_key`). (2) `bt_split_internal` dropped the moved entries' slots but not their bytes, so the old half still reported itself full; the separator for the next leaf split then failed to insert and `bt_insert_rec` ignored the failure, leaving a leaf on the chain with no parent pointer. The split now compacts the old half (with no allocation, so it cannot fail) and splits by bytes rather than entry count, so both halves have room for the separator being inserted (leaf splits are byte-balanced too: with mixed short and long indexed values, a leaf half could be too full for the entry that triggered the split, and that entry was silently dropped from the index); the entry and separator insert results after a split are checked, and a page that still cannot take its entry fails the insert with `EIO` instead of dropping it silently (a long indexed value can still fail to fit a freshly split leaf half at small page sizes; retrying the write normally succeeds, and the index is not damaged; only at `INDEX_PAGE_SIZE` below about 1160 can a failed internal-page insert leave a subtree needing `reindex`). The bulk builders also stopped skipping an internal page that holds only its leftmost child pointer (the last page of a level), which dropped that subtree when the child count of a level was one more than a multiple of the page fan-out.
- **Symptoms:** indexed `eq`, range, `in` and trigram `contains` (and therefore `find`, `count` and cursor walks that trust the index) returned fewer rows than a scan while the record store, plain `count` and full leaf walks were correct. It appeared after about two bulk inserts of 50,000 or more records into an indexed object (`splits` 16 and up), and in principle after any growth of an index to three levels.
- **Operators:** on releases since at least 2026-11-12, run `reindex` on any object whose indexed queries disagree with a scan, in particular after large bulk loads into already-indexed objects. A clean restart does not repair it. An index rebuilt by this release is correct.

**Find/count audit slice 8 (FC-1..FC-12, FC-14..FC-17).**
- **Breaking: full SQL-style `LIKE`.** `like`/`not_like`/`ilike`/`not_ilike` now support `%` (any run, including empty), `_` (one UTF-8 character) and `\` escapes (trailing lone `\` matches a literal backslash). `*` remains an alias for `%` in JSON `like`/`not_like` only (`\*` is literal; `*` is literal in the i-variants and NQL). Existing data/patterns containing `_`, `\` or a middle `%` now match as wildcards/escapes instead of literals; the fix reaches `find`, `count`, `aggregate`, bulk criteria and CAS guards.
- **Breaking: one error document before the first row.** `find` opens its response envelope lazily with the first row; any error or timeout before then returns a single `{"error":"..."}` object with no `[]`/header prefix (no trailing error after `[]`). A find timeout used to return a closed partial page; it now returns the error document, or an unterminated body once rows are out. After rows, JSON stays unterminated and any CSV failure after rows (timeout or otherwise) closes the connection without the frame separator. Embedded `shard_db_query` returns `-1` (`errno=ETIMEDOUT` for a timeout; for a non-timeout CSV failure after rows, the failing errno; other formats keep returning the unterminated body), `*out=NULL`, `*out_len=0` for an after-rows timeout on any format. The bitmap deferred collector's buffer overflow is now an error rather than a truncated success.
- **Breaking: strict find/fetch/keys/count parameters.** Invalid `offset`/`limit` (including `limit:-1`, fractional, booleans, `null`, arrays, overflow), `order`, `format`, `delimiter`, `excludedKeys` (must be string or array of strings), `order_by` (no empty/duplicate fields) and malformed cursor values are rejected with explicit errors; `limit:"5"` / `offset:"2"` and `order:"DESC"` remain valid. JSON `null` for `offset`, `limit`, `order`, `format`, `delimiter`, `order_by` or `excludedKeys` is now an error (it used to mean "default"); `limit:0` and `fields:""`/`[]` keep their meanings. Cursor on a bitmap-only field names the btree requirement.
- **Breaking (accepted input):** empty-string operands (`eq ""`, `like ""`, `in ""`, `regex ""`, `between "" ""`, `contains ""`, etc.) are accepted for varchar/enum-compatible operators; `len_*`, numeric and date fields still reject `""`. Criterion parse errors are split into `criterion needs field and op`, `criterion value missing`, `criterion value must not be null`, `unknown operator '<x>'`.
- **`count` honours `excludedKeys`** (subtracting distinct excluded keys that exist and match; the base count and the key reads are not one snapshot, so a concurrent insert can make the result undercount, clamped at 0), matching `find`'s row count; `find` ordered paging is deterministic via a key-hash/key tie-break following the sort direction (unordered find output is still unspecified; offset paging needs `order_by` or `cursor`).
- **`count` never answers `0` on a buffer overflow.** A btree-driven single-leaf count whose candidate set exceeds `QUERY_BUFFER_MB` falls back to the full-record count and returns the true number; a bitmap deferred collector overflow reports `query memory buffer exceeded`.
- `INDEX_PAGE_SIZE` parsing is unchanged (`atoi` leading-digits semantics, 1024–65536, 4096 fallback) and now logs a WARN for out-of-range/trailing-text values; changing it for an existing root requires `reindex`. Bulk-insert's out-of-memory error now reads `out of memory (index memory budget exceeded: ...)` so it names the budget (the wording still starts with `out of memory`).
- B+ tree residue fixes: all-tombstoned leaf compaction before split/append, page-sized split/leaf-patch arrays, heap scratch for split leaf, oversize-entry batch refusal (`EMSGSIZE`: index entries over 544 bytes used to be skipped silently, they now fail the batch), and stale `512` comments corrected.

**Schema mutations (audit slice 5).**
- **Field names are validated.** New names in `create-object`, `add-field` and the `rename-field` target must be ASCII `[A-Za-z0-9_.-]`, start with a letter, digit or `_`, be at most 127 bytes, not `index.conf*`, and not equal an active field ignoring case (**breaking** for new names outside the rule; existing objects keep loading). A field named `../../x` with an index created `<db>/d/x/000.idx` outside the object (tenant escape), and a `#` name was written to `fields.conf` as a comment line the loader then dropped (a `rename-field` to `#z` made every record unreadable). Case-only renames are refused.
- **`remove-field` and `rename-field` handle typed index specs.** `remove-field` of a field with `tag:bitmap` / `name:trigram` / `bitmap(N)` left the spec and directory behind (the object then refused `add-field`); `rename-field` kept the old line so the renamed field lost its bitmap/trigram index. Both now match by parsed spec name, publish `fields.conf` and `index.conf` with the checked durable path in a forward-only order (every crash prefix leaves a correct, at worst unindexed, field), invalidate the bitmap/trigram caches for moved directories, and report failures with the specs to re-add. Stale specs/directories (including crashed-build `.spill_*` leftovers) naming a name are purged when the name becomes live.
- **`remove-index <name>`** removes `name:bitmap` when it is the only line for that field; several candidates are refused (`ambiguous index`); a suffixed request matches exactly. A legacy bare line on a bool/enum field unlinks as a bitmap.
- **Index spec contract on the wire** (`create-object`, `add-index`, `add-indexes`, text path): missing/tombstoned field, `bitmap` on a non-bool/varchar/enum field, `trigram` on a non-varchar field, empty or repeated composite parts and duplicate canonical specs are refused (**breaking** for `add-index age:bitmap` on an int). Existing `index.conf` lines are never re-validated, so legacy specs keep rebuilding. A missing field answers `index field [x] not found` instead of `Input/output error`.
- **`create-object` hardening:** a refusal for `auto_key` (bad sequence name, `max_key` too small) left `fields.conf` behind, so retrying the name answered `object already exists`; nothing is written before validation now. `indexes` must be an array; negative `max_key` / `splits` are errors.
- **`edit-field` answers with one JSON document** (the rebuild status line is no longer emitted before `status:edited`).
- **`rename-field` / `remove-field` decode JSON-escaped names** and echo names escaped; the CLI and TUI escape the names they send.
- `drop-object` / `if_not_exists` behaviour documented (backups are deleted with the object; `if_not_exists` does not compare schemas).

**Sequences, tokens, tenants and restore (audit slice 7).**
- **Security: the `sequence` mode validated nothing about `name`.** It was used as a file name under `<obj>/metadata/sequences/`, so a tenant `rw` token could read or advance other tenants' counters, read host files, and overwrite any file the daemon can write (`tokens.conf`, `dirs.conf`, `schema.conf`, another tenant's keyfile shard). Sequence names are now checked wherever a name enters the system: the `sequence` mode (JSON and text protocol), `create-object` `auto_key=seq(...)` and field `default=seq(...)` (create-object, add-field, edit-field). Allowed: 1-128 bytes, no `/ \ : + "`, no control characters, no leading `.`, no `.lock` suffix, no `.tmp.`. **Breaking:** names failing this are refused; an existing sequence with such a name keeps working for auto-key inserts and field defaults but can no longer be addressed through the `sequence` mode. Objects and backups that already carry such names still load and restore.
- **Breaking: `sequence` `batch` is strict.** Digits only, 1 to 2147483647; `0`, negatives, `""`, `null`, `"abc"` and values that used to wrap now answer `invalid batch size`. `batch` absent or `1` still returns the single `value` shape.
- **Breaking: corrupt counter state refuses instead of restarting at 0.** An empty, non-numeric, negative or exhausted counter file makes `sequence next`, auto-key inserts and `default=seq(...)` inserts fail until the counter is repaired. **New `sequence` action `set` (`value`: digits, 0 to 9223372036854775806)** repairs it to the highest value already handed out; like PostgreSQL's `setval` it may move the counter backwards, and `reset` is `set` 0, which on an object that already holds records from that sequence reissues keys (an existing key is an upsert). `sequence next` is now durable (temp file + fdatasync + rename, like auto-key allocation) and `current` is an atomic, lock-free read that creates nothing.
- **Breaking: `add-token` refuses values `tokens.conf` cannot round-trip:** empty, over 255 bytes, containing `:` or a control character, or starting with `#` or whitespace / ending in whitespace. They used to answer `token_added` and silently stop working at the next restart.
- **Breaking: `add-dir` refuses names and states that stop the next start:** leading/trailing whitespace, a leading `#`, names equal to files the daemon keeps at the DB root (`tokens.conf`, `schema.conf`, `schema.conf.lock`, `dirs.conf`, `dirs.conf.new`, `allowed_ips.conf`, `db.env`, `shard-db.pid`, the log directory name), a path that is not a directory (a symlink to a directory is fine), and a directory that already holds objects with no `schema.conf` entry (the error names them; the "Moving tenants" flow in [multi-tenancy](../concepts/multi-tenancy.md) now says how). A failed `dirs.conf` append now fails the call instead of registering the tenant in memory only.
- **Breaking: `restore` refuses a backup containing symlinks, FIFOs or devices** (`restore refused: backup contains an unsupported entry ...`) before anything live is touched. Any symlink-preserving copy of a backup directory used to stage as an empty tree, and with `force` the live data was replaced by nothing under a `restored` reply. A top-level `fields.conf`/`tokens.conf` symlink in a backup is still followed (known gap).

**File storage (audit slice 6).**
- **Breaking: `put-file` `data` must be a JSON string of canonical base64.** `null`, numbers, booleans, arrays and objects used to be decoded as text and stored as garbage; they now answer `{"error":"data must be a base64 string"}`. The decoder is strict: length a multiple of 4, `=` only in the final 0–2 positions, no whitespace. `aGk`, `aGk==` and `aGk=\n` now answer `invalid base64` (previously accepted). JSON escapes are decoded before the strict pass, so `\/` still works.
- **Breaking: `get-file` refuses a file whose base64 reply would exceed `MAX_REQUEST_SIZE`** (or `MAX_LINE` when unset) — about 24 MiB at the default 32 MiB — **on every transport, including embedded/npm**. A multi-GB file used to malloc the file plus its base64 with no cap and could OOM the daemon. Read such files with `get-file-path`; embedded callers can also raise `MAX_REQUEST_SIZE` in the process's `db.env`. A directory/FIFO/device in `files/` now answers `not a regular file`, and a symlink in `files/` is no longer followed.
- **Breaking: `list-files` lists dot-led user files** (`.hidden` was storable and fetchable but never listed). Only the reserved upload-temp shape is hidden.
- **Breaking: `list-files` `offset`/`limit` are strict.** A value that is not a JSON integer or digit-only string in `[0, INT_MAX]` (`-1`, `"abc"`, `1.5`, `null`, `3000000000`) answers `invalid offset` / `invalid limit` instead of silently wrapping through `atoi`.
- **Breaking: `put-file` with both `data` and `path` is refused** (`data and path are mutually exclusive`); `path` used to be silently ignored. `list-files` `pattern`/`prefix` are now JSON-unescaped by the server for every client (wire, npm/embedded and CLI; before, `\\*` reached `fnmatch` as two backslashes and an escaped character matched literally); an undecodable escape or `\u0000` answers `invalid pattern`; `restore`'s "files/ is not empty" check ignores reserved upload temps.
- **Breaking: `put-file` with `path` refuses `if_not_exists`** (`if_not_exists is not supported with path`). It used to be accepted and silently ignored, overwriting the destination.
- **`put-file` `if_not_exists` is atomic.** The publish is `link(2)`, so concurrent callers cannot both report `stored`; losers get `file exists`. The filesystem must support hard links, otherwise the reply is `atomic create not supported on this filesystem`.
- **`put-file` `path` failures are JSON replies.** A missing source, a non-regular source (directory, `/dev/zero`, FIFO — opened non-blocking), and create/write/read/fsync/close/rename failures used to print to the daemon's stderr and return an empty reply. The basename is validated (`invalid filename`) and the reply path is JSON-escaped.
- **Upload temps use a reserved shape** `.upload-tmp.<pid>.<nonce>`, independent of the target name, so 255-byte filenames work. The shape is rejected by `valid_filename`, hidden from `list-files`, and swept from `<obj>/files/` at startup (each removed name is logged on stderr). A user file that already has the exact shape would be swept at the next start — any other `.upload-tmp.*` name (e.g. `.upload-tmp.report`) is an ordinary file and is untouched.
- **Legacy `<name>.tmp.<pid>.<nonce>` upload orphans** (from releases before this one) are not swept — they are indistinguishable from user names. Remove any you find under `<obj>/files/` once, manually.
- The CLI JSON-escapes `dir`/`object`/filenames when building `put-file`/`get-file`/`list-files` requests (a local name containing a quote or trailing backslash used to send malformed JSON), and `get-file <out>` writes a temp + renames (preserving mode and group) a single-link regular destination you own and can write, instead of truncating it in place; hard-linked, symlinked, device, read-only or foreign-owned destinations are still written through.


**The typed-schema cache no longer caps a process at 256 objects.** It was 256 fixed slots (about 150 KB each) with no
tombstones: the 257th loaded object could not load its schema (every request on it failed), and dropping or rewriting an
object cleared a slot in the middle of a probe chain, so the entries behind it were re-parsed into duplicate slots until the
cache filled. Entries are now allocated on first use, invalidation leaves a tombstone, and the table grows up to 65 536 live
objects per process (see [limits](limits.md)). The schema and field-list caches use the same tombstones.

**The startup refusal after a failed rollback now names the file to repair.** `RECOVERY: rollback failed under <obj_dir>`
also prints the `.rebuild_txn.active/fields.conf.rollback` copy that recovery restores over `fields.conf`.


**Startup warmup no longer deadlocks against a schema rebuild.** The per-shard kf warmup task ran on an IO-pool worker and
blocked on the object's rdlock; a rebuild holding the wrlock (`add-field`, `reindex`, `vacuum --splits` right after start)
waits on that same pool in `slotcask_open`, so with every IO worker parked on the rdlock the rebuild never finished
(observed on macOS CI's small pool; reachable on any host whose shard count reaches the pool size). Warmup now uses the new
non-blocking `objlock_try_rdlock` and skips the shard when a writer holds or is queued for the lock (best-effort warmup).

**Audit slice 4: maintenance modes (docs/plans/2026-12-03-audit-slice4-maintenance-fixes.md).**
- **Breaking: `recount` is removed** (JSON mode, text command, CLI usage line, shard-cli menu, `npm/index.d.ts`). Record
  counts live in the keyfile headers and are always current, so it only duplicated `count`; a request now answers
  `Unknown mode: recount`. Use `count` / `orphaned`.
- **Breaking: `restore` restores tokens only with `"restore_tokens":true`** (default off; `npm/index.d.ts` gains
  `restore_tokens?`). It used to merge the backup's object tokens every time, so a token revoked after the backup came
  back silently. Existing scripts that rely on the merge must add the flag.
- **Breaking: `restore` refuses an unregistered `dir`** (`Unknown dir: <dir>`), like every other mode (a `../outside`
  value used to reach the filesystem on the trusted path).
- **Breaking (small): `size` excludes `<obj>/backup/`** — a backup used to double the reported size.
- **Breaking: `vacuum` rejects malformed `splits` / `compact`** (`splits must be a positive integer`,
  `compact must be true or false`) instead of silently running the light vacuum; the invalid-splits text now lists 8
  (`must be a power of 2 in {8, 16, …, 4096}`).
- **Breaking: plain `vacuum` (and the auto-vacuum thread) no longer turns into a full rebuild when the host CPU count no
  longer matches the object's stream count.** The stream count is fixed at `create-object`; the mismatch is not a
  correctness issue and the conversion made an unattended light vacuum a long exclusive rebuild.
- **Breaking: a rebuild-transaction rollback that fails now stops the process.** A `vacuum compact`/`splits`, add-field,
  edit-field, reshard or `truncate` (also from the auto-vacuum / auto-reshard threads) whose rollback also failed used to
  reply `rollback incomplete, restart required` and keep serving a half-rolled-back object (restored records over
  empty indexes, or under the new geometry). The process now logs `REBUILD-TXN …: … aborting, startup recovery finishes
  the rollback` and aborts — the client's connection closes with no reply, and an **embedded host (the npm package) is
  terminated too** — and the next start completes the rollback or refuses to start (`RECOVERY: rollback failed under
  …`). During the auto-reshard hour a restarted daemon re-runs the sweep after 5 s, so a runtime-only rollback failure
  can repeat until the hour passes. A rollback that completed and only failed to remove its `.rebuild_txn.done`
  leftover does **not** stop the process: it replies the normal `…; original data restored` error and logs a
  `REBUILD-TXN …: … the rollback completed (original data restored) but removing … failed` WARN; the next rebuild of
  the object or the next start removes the leftover (while it cannot be removed, later rebuilds/`truncate` of the
  object fail and the next start refuses).
- **A stale `index.conf` line no longer wedges an object.** A line naming a field `fields.conf` does not declare (hand
  edits only) used to fail every index rebuild, the rollback's included: a reshard or `truncate` of such an object
  stopped the process and the next start refused (`RECOVERY: rollback failed under …`) until the line was deleted by
  hand; the startup bitmap repair failed too and disabled writes to the object. Now every rebuild that runs a
  transaction (`vacuum compact`/`splits`, add-field, edit-field, `truncate`, auto-vacuum, auto-reshard) refuses up
  front with `index.conf names unknown field <f> (index spec <spec>); remove that spec with remove-index first`
  (nothing staged), and every index rebuild (`reindex`, the rollback's, startup recovery, the bitmap repair) skips such
  a line with a `WARN` — `reindex` counts it in `"skipped_invalid_specs"` and rebuilds the valid indexes instead of
  failing. `#` lines in `index.conf` are now ignored by the rebuilders as the runtime loader already did.
- **`truncate` is rewritten on the rebuild transaction** (the one `vacuum` uses). Before: a restart after `truncate`
  was refused (`metadata validation failed`: `data/kf` and `data/streams` were gone), index files under
  `indexes/<field>/` survived (indexed aggregates returned phantom groups), and a crash mid-truncate left a half-deleted
  object. Now: an empty valid tree is created, every index is republished empty through the strict durable reindex,
  the transaction commits, and **sequences are reset** (documented; like `RESTART IDENTITY`) only after the commit is
  proven durable. Failure or crash before the commit rolls back to the untouched object (`truncate failed: …; original
  data restored`). New replies: `truncate refused: …` (unfinished rebuild/restore/legacy state, or a non-directory
  `data`), `truncate committed … could not be made durable …; the object is already truncated, but a power loss …
  can roll it back, losing writes made after this truncate, until it is re-run successfully; sequences were not
  reset; …` (after a directory-sync
  failure the object is empty but a power loss can still roll it back, discarding writes accepted since),
  `truncate committed … sequence reset failed …`. Because `data/` now holds an empty tree, a later `restore` without
  `force` refuses with `data/ is not empty`.
- **Backup/restore keep `auto_key`.** The manifest records it; a recreated `schema.conf` line carries it (it was
  dropped, so restored auto-key objects rendered binary keys as garbage). An invalid manifest value refuses the restore
  up front even with `force` (`backup manifest has an invalid auto_key (…); restore refused`); a live object with a
  different `auto_key` refuses with `schema mismatch: auto_key live=… backup=…; restore refused`. `create-object`'s
  `Unknown auto_key mode '…'` reply is now JSON-escaped and echoes at most 64 bytes of the value.
- **64-bit counts.** `count`, `orphaned`, `describe-object`, `vacuum-check`, aggregate `count(*)`, `estimate-index` and
  add-index / explain record counts print 64-bit values (they wrapped above 2.1 billion); the internal `int` getters
  saturate instead of wrapping. The vacuum recommendation (manual `vacuum-check` and auto-vacuum) is computed in 64-bit,
  so objects past ~21 million tombstones / ~214 million records are recommended again. `shard-stats` clamps a shard with
  `deleted > total` to 0 records and hints `kf counters wrapped on N shard(s) (deleted > total); run vacuum`.
- **`estimate-index` reads packed records** (it decoded the removed legacy layout and reported garbage averages);
  NULL rows are skipped.
- **Strict durable reindex.** `reindex` (every object, not only after a bitmap repair) and the reshard commit fail
  instead of succeeding when the new index files cannot be confirmed durable (`reindex failed`;
  `Failed to rebuild indexes; original data restored`). The rollback's own reindex stays lenient and logs
  `rollback reindex durability unconfirmed for …; run reindex on it once storage is healthy`.
- **`index.conf` lines are limited to 255 bytes everywhere.** Readers used to split a longer line into garbage specs
  (different buffer sizes per reader; a line with an embedded NUL byte was silently cut at the NUL, and the rewriters
  merged it with the next line, orphaning that spec); now every
  build/runtime/display reader skips such a line with a log line, `reindex`
  reports `"skipped_invalid_specs":N`, rewriters copy it through unchanged, `remove-index` deletes it by exact text, and
  `add-index` refuses a longer spec (`index spec too long (max 255 bytes)`; `fields[]` entries used to be dropped
  silently).
- **A NUL byte in `fields.conf` / `index.conf` no longer merges lines.** Every conf reader now shares one byte-wise
  line reader. A `fields.conf` line with an embedded NUL used to be cut at the NUL and joined with the next line, so
  the next field silently vanished or changed type (`b:int\0x` + `c:int` read as `b:intc:int`). Such an object is now
  refused with `fields.conf contains a NUL byte; object [<obj>] is refused until the file is repaired` (describe-object,
  add-field, edit-field, rename-field, remove-field; record reads and writes fail because the schema does not load),
  and the file is never rewritten. `index.conf` readers skip such a line with a log line (naming the embedded NUL) and
  the index rewriters copy it through byte-exact.
- **No rebuild transaction on an unloadable `fields.conf`.** `truncate` (and, as a backstop, every rebuild transaction)
  now refuses before anything is staged when the object's schema does not load (NUL byte, a line of 64 KiB or more,
  missing file): `fields.conf contains a NUL byte; …`, `fields.conf line exceeds 65535 bytes; object [<obj>] is refused
  until the file is repaired`, or `fields.conf missing for [<obj>]`. Before, `truncate` started the transaction, its
  reindex and the rollback's reindex both failed, the daemon stopped, and startup recovery restored the same
  unloadable `fields.conf`, so the daemon refused to start even after `fields.conf` was repaired by hand. `vacuum`
  compact/splits answered `fields.conf missing`; it now names the cause. The check runs the loader's full parse and
  packed bind on the **live file on disk**, so a change made after the schema was cached (a hand edit while running) is
  refused too, and `rebuild_txn_begin` runs it again on the copy it would restore (`fields.conf.rollback`), leaving
  nothing staged on failure. New named errors: `fields.conf has a field line that does not parse (unknown type or
  invalid modifier); …` and `fields.conf does not bind to a valid packed layout; …` (both `… object [<obj>] is refused
  until the file is repaired`). A line that is both over 64 KiB and holds a NUL reports the over-long error. Other read
  failures answer `fields.conf of object [<obj>] cannot be read or parsed (see the error log); refusing` (they used to
  say `fields.conf missing`). An object already stuck this way is unlocked by repairing
  `<obj>/.rebuild_txn.active/fields.conf.rollback`, not the live `fields.conf`.
- **Writes refuse when `index.conf` cannot be read** (`cannot read index.conf: <strerror>`), instead of writing without
  index maintenance and caching "no indexes" for good; the failure is never cached and reads fall back to a scan. A full
  index-list cache now returns the freshly read list instead of "no indexes".
- **Stale cached index list after `add-index` / `remove-index` fixed.** Invalidating one object's cached index list could
  leave another object's entry unreachable behind the freed slot, so a later lookup returned that object's OLD list:
  writes skipped the new index and finds through it silently missed rows. The cache (and the slotcask object registry,
  which had the same probe-chain hole and could hand a rebuild a stale `SlotcaskDb`) now uses tombstones.
- **Rebuild free-space preflight.** `vacuum compact`/`splits`, add-field and edit-field refuse up front with
  `insufficient free space for rebuild: need about <N> bytes, <M> available` (about `du(data)+du(indexes)` + 5% + 64 MiB)
  instead of failing hours in; a record that cannot be written into the rebuilt object names its errno
  (`insert into the rebuilt object failed: <strerror>`, or the `kf shard full` text).
- **Auto-reshard remembers a failing object** for the rest of the process and skips it with one WARN per sweep (it
  retried a failing rebuild every night); a restart or a manual `vacuum --splits=N` retries.
- **Light-vacuum segment compaction no longer leaks slot tails.** A record migrated into a larger free slot left the old
  tombstone's bytes after it and never returned the remainder to the free pool; the tail is now zeroed and returned.
- A rebuild (`vacuum compact`/`splits`, add-field, edit-field, auto-vacuum, auto-reshard) or `truncate` of an object
  whose `data` is missing or not a directory — **including a symlinked `data/`** (checked with `lstat`; a symlink was
  never a supported layout) — is refused up front with `Failed to begin rebuild transaction` (reason in the error log)
  or `truncate refused: <object>/data is not a directory`, instead of failing mid-way. Mount another volume at the
  object directory or `DB_ROOT` instead of symlinking `data/`.
- `reindex` of an object that does not exist answers `Object [<obj>] not found` (it answered success); a dir-only
  `reindex` of an unregistered dir answers `Unknown dir`.
- Documented residuals: a committed rebuild whose cleanup failed keeps `.rebuild_txn.done` (the whole pre-rebuild
  `data/`) until the next rebuild of the object or the next start, and `size` counts it meanwhile; after a non-durable
  commit, `vacuum`/add-field/edit-field/reshard still answer success and a power loss can roll them back.

**Audit leftovers: `drop-object` journal, shared `schema.conf` writer, restore geometry (docs/plans/2026-12-01-audit-leftovers-fix.md).**
- **Breaking: `restore` refuses a backup whose `splits` / `max_key` differ from the live `schema.conf` line, or that has more
  streams than the live line, even with `force:true`.** `force` used to restore the data and keep the live line, leaving
  shards routed by the wrong `hash % splits`. To restore such a backup, copy it out of the object tree first (`drop-object` deletes the
  tree, backups included), `drop-object`, `create-object` with the backup's geometry, copy it
  back, then restore with `force:true` (the recreated object's `data/` is not empty). A backup taken before an auto-reshard widened the live splits can only be restored that way
  (it never could be restored correctly under `force`).
- **`drop-object` is journalled.** It used to remove the tree first and rewrite `schema.conf` afterwards without checking
  the result, so a failed or interrupted rewrite left a dead line that resurrected into the next `create-object` of the
  name. Now a durable intent (`$DB_ROOT/.trash/<nonce>.drop`) is written, the line is stripped first (a failure aborts the
  drop with the object untouched), the tree is renamed into `.trash/` and removed, and the intent is deleted; startup
  replays a leftover intent forward (new `.trash/` directory under `DB_ROOT`; older binaries ignore it). New errors:
  `drop failed: cannot record intent`, `drop failed: cannot update schema.conf`.
- **One locked `schema.conf` writer** (`$DB_ROOT/schema.conf.lock`, tmp + durable publish) now serves `create-object`,
  `drop-object`, restore's line install and reshard/rebuild rollback. `create-object` used to append unlocked and the
  other writers flocked a file that the rename replaced, so a concurrent create/restore/reshard line could be lost.
  `create-object` now also takes the object lock for its name and rejects a `dir` with a leading dot or other unsafe
  characters (`invalid dir name`), because `.trash` is reserved.
- A `drop-object` / `create-object` cycle with different fields no longer inherits the dropped object's cached schema
  (the drop invalidated the caches under the wrong key).
- **Single insert/update/delete reply `durability outcome pending; do not retry blindly` whenever their own commit
  marker was published and could not be converged.** The pending branch used to sit behind the generic failure branch, so
  a published-but-unconfirmed write answered `upsert failed` / `update failed` / `delete failed` and a client retried a
  write that could still be applied by recovery. A write that failed at the marker gate (another write's retained
  marker on the same keyfile shard; this write was never applied) keeps the retryable `... failed` reply.
- **Engine hardening slice: ENG-9/10/12/13/15 (docs/plans/2026-12-02-engine-hardening.md).** All minor/latent edges; none
  is reachable on a default production path today.
  - **Production-visible refusal (ENG-13/D1): per-shard kf growth is capped at 2^31 slots**, reversing the 2026-10-07
    "uncapped" growth decision to a correctness ceiling (every 32-bit slot value — bitmap header slots, marker
    `kf_slot`, scan callbacks, `bm_set/clear/test` — holds 2^31 without a format change, and the marker INSERT sentinel
    `UINT32_MAX` stays unreachable). About 1.6 billion records per shard at the 75% trigger; at the minimum `splits = 8`
    an object holds at most about 12.9 billion records (the ceiling scales as splits × 1.6 billion). At the cap,
    request-path writes needing a new slot on the shard are refused until `vacuum --splits=N`: bulk stages fail closed
    with a new rate-limited `KF_SHARD_CAP` ERROR line (once per shard) and the new per-record text
    `kf shard full: 2^31 slot limit reached; vacuum or increase splits (vacuum --splits=N)` — **this is a new observable
    per-record error, not a no-change** — and single new-key inserts are refused at ≥75% load with the same text.
    Single-write updates of existing keys and marker replay continue (bulk stages refuse every write to the shard, updates included; replay may fill toward 100%); same-cap compaction stays
    allowed; bitmap-indexed objects can now grow to 2^31 slots (the `kf_bmfix_prepare` guard was relaxed from
    `UINT32_MAX/2` and `bm_open` widened to `uint32_t`; no on-disk change) and are refused cleanly beyond it instead of
    a doomed multi-GiB rebuild retried forever. Unreachable at normal sizing (auto-reshard widens splits first).
  - **ENG-10: aggregate hash-table head arrays are now charged to `QUERY_BUFFER_MB`** (lazy init, every resize, and the
    partition-merge main-table allocation; head-array charges are refunded when a partition or per-worker table is freed). A
    borderline aggregate query can now abort with the existing buffer-exceeded error where it previously overran the
    budget by the head-array size (up to 128 MB at `AGG_HT_MAX`); intended.
  - **ENG-12 (latent): `slotcask_pregrow_worker` now runs `kf_shard_marker_gate`** before its resplit, like every other
    kf writer. `slotcask_pregrow_kf` has no production callers today (request-path pregrow is the already-gated bulk
    stage loop), so this closes a latent gap for standalone callers only.
  - **ENG-9: `bulk_criteria_append`'s capacity doubling is overflow-checked** (`bulk_criteria_next_cap`, bounded by
    `INT_MAX/2`); only reachable with an absurdly large `QUERY_BUFFER_MB`, where it now aborts as budget-exceeded
    instead of wrapping the `int` cap negative.
  - **ENG-15/D3: delete-hook terminal routes added to the single-window commit** (`commit_done`/`release_window` now
    fire alongside the upsert routes in `bulk_commit_one_kf_window`) — a no-op in production, where
    `slotcask_delete_with_hooks` sets only `abort_window`; the ENG-11 and window>1 gaps remain documented as
    test-only.
- **A failed reopen inside an ordered index walk (cursor find, order-index find, composite prefix) now fails the request**
  instead of retiring that index shard and returning a short, apparently complete page. When rows were already streamed
  the response ends unterminated (the existing mid-stream failure convention); otherwise the usual `{"error":...}`.
- **An abandoned write reservation keeps its key's own tombstone location** (stream/file/offset) instead of zeroing it, so
  the startup free-pool rebuild (which re-checks flag and hash before pooling) can still recover that dead segment
  record without a vacuum.
- **Indexed-path error replies name the cause.** The `count failed:` / `indexed find failed:` replies that said only
  `index storage error` now say `query memory buffer exceeded; narrow the query or raise QUERY_BUFFER_MB` for a memory-budget
  refusal and `index storage error: <strerror>` for other I/O errors (the prefixes are unchanged).
- **Btree index shards are created atomically; a zero-size or zero-magic shard is now an error, not "empty".** A new
  `<NNN>.idx` / `<NNN>.tg` used to be `open(O_CREAT)`ed, then sized and stamped later, so a crash in between (or a
  damaged file) left a zero-size or magic-0 shard that every reader treated as an empty shard: queries silently returned
  short results. A shard is now written as a unique `<shard>.new.<pid>.<n>` temp (initialised and fsynced), published with
  `link()`+`unlink()` (a no-replace rename, `renameat2(RENAME_NOREPLACE)` / `renamex_np(RENAME_EXCL)`, where hard links are unavailable; creation fails closed with `ENOTSUP` on a filesystem with neither), and the parent directory fsynced; a lost
  creation race adopts the winner's file. Readers and writers, and the O_DIRECT full-leaf scan, now fail with `EINVAL`
  on a zero-size or magic-0 shard instead of reading it as empty or re-initialising it over the damage. **Crash
  leftovers:** a zero-size or magic-0 shard written by an older binary (that crashed mid-create) read as absent before
  and is now refused until `reindex` rebuilds the object; interrupted creations of this version leave only
  `*.idx.new.*` / `*.tg.new.*` temps, which startup removes together with `.rebuild-*` leftovers (daemon and embedded
  open). Valid shards from earlier binaries are unaffected.

- **Breaking: `add-token` over a token that already exists in a different scope is refused** (`token exists in another
  scope; remove it first`). It used to overwrite the in-memory scope but rewrote only the new scope's `tokens.conf`, so the
  old file kept the token and a restart resurrected it (or left it duplicated). Move a token with `remove-token` then
  `add-token`. A same-scope `add-token` still changes the perm; the new perm is now written to `tokens.conf` first and only
  then published (a failed save leaves the old perm effective in memory and on disk, reply `token not persisted`), and the
  perm is published with an atomic store that every auth reader loads with acquire, so a concurrent request sees the
  old or the new perm. A token duplicated across hand-edited `tokens.conf` files still resolves to the last file loaded,
  scope and perm together.
- **`shard-cli` insert sent the record under `data`; the daemon requires `value`** and answered `Missing value`, so no TUI
  insert ever stored a record. Fixed, and the form now JSON-escapes the key, field names and field values (a quote or
  backslash in a typed value used to produce a malformed request). The request builder lives in `src/cli/req.c`.
- **`shard-cli` update** now builds its request through the same escaping builder (names, key and values were sent raw, so a
  quote or backslash in a typed value produced a malformed request or a mangled value).
- **Smaller durability syncs, no behaviour change.** A kf sync that changed the header now flushes the header page plus the
  touched-slot range instead of everything from page 0 to the last touched slot, and segment compaction syncs only the kf
  shards its donor's records were repointed in (it synced every shard per donor).
- **`docs/reference/error-codes.md` now covers every `{"error":"..."}` string the daemon emits** (about 220 were missing),
  grouped by mode. `scripts/check-error-docs.sh` fails when a literal's static prefix is absent from that file; it is opt-in
  (`CHECK_DOCS=1 ./build.sh`, or run it directly) and not a CI gate.

**Breaking: bulk delete and bulk update (audit slice 3).**
- **Criteria `bulk-update` and per-record `if` now work on packed objects** (they answered
  `packed criteria updates await query integration` / `packed bulk conditions await integration`).
  `$incr`/`$copy` computed patches work in every `bulk-update` form; matched records are re-checked
  under the lock; large updates run in memory-bounded chunks with one aggregate reply and a
  resend-safe partial-failure report (`not_attempted_keys`, failed keys in `errors`).
- **Criteria field names are validated** in `bulk-delete`/`bulk-update` like `find` (`unknown field`);
  a typo plus `not_exists` used to delete every record.
- **`dry_run` is honoured by every bulk-delete/bulk-update form** (key list, per-key update, delimited
  update used to write). Key-list dry run: `{"matched","deleted":0,"skipped","dry_run":true}`; update:
  `{"dry_run":true,"matched","would_update","skipped"}`.
- **Strict requests:** `limit` must be an integer or digit string in `[0, 2^31-1]` (`invalid limit`; bad
  values used to mean "unlimited"); conflicting selectors (`keys`+`criteria`, `records`+`file`, ...)
  are `conflicting selectors`; stray `if`/`value`/`limit` are `unexpected member`; `keys` must be an
  array of strings (`invalid key` for any other element, which used to delete other records);
  `keys:[]` replies `{"deleted":0}`; duplicate keys are counted once. A top-level `if` now applies
  to `records`/`file` updates.
- **Update row errors are reported:** unknown/removed fields in a patch, NOT NULL violations
  (field-specific text), extra cells, and rows rejected at parse (counted in `skipped` as before)
  appear in `errors` (max 100, `error_count`, `errors_more`); exit code is non-zero when `errors` is
  non-empty. Rows with more cells than live fields are rejected (trailing-delimiter files used to work).
- **`bulk-update-delimited` inline `data` works** (it was read raw and never matched a key); `data`
  must be a JSON string, `delimiter` JSON-decoded and one byte (`"\t"` is a tab, `"||"` is an error).
- **`dry_run` is strict on every record write mode** (`insert`, `update`, `delete` and all `bulk-*`; the `edit-field` schema dry run keeps its own `1` spelling): only
  `true`, `false`, `"true"` or `"false"` are accepted; anything else is `invalid dry_run` (`1`, `"yes"`
  used to mean "not a dry run" and wrote). `delimiter` may not be NUL, `\n` or `\r`. A pending
  durability reply from a chunked criteria update now also carries `pending_rows` and the
  `not_attempted` keys that were never sent. The criteria `bulk-delete` `if` is validated before the scan.
- **`bulk-delete` works on `auto_key` objects** (key-list and criteria; seq keys and uuid keys with a
  0x00 byte used to be undeletable).

**Breaking: bulk insert and key encoding (audit slice 2).**
- **Keys are JSON-decoded in every mode.** `insert`, `get`, `update`, `delete`, `exists`,
  `get`/`exists` with `keys`, `bulk-delete` (JSON key list), `find` `cursor` and `excludedKeys`
  decode JSON escapes exactly as `bulk-insert` already did, so one key has one spelling. A key
  stored earlier by single `insert` with a raw `\` or `"` in its text must now be addressed by its
  decoded spelling. No migration is performed. A lone surrogate escape is invalid; a surrogate
  pair decodes to one UTF-8 character (keys stored earlier by bulk insert as two separate
  surrogate escapes become unaddressable by JSON key modes).
- **NUL and control bytes are invalid in keys.** A key containing NUL or a byte below 0x20 is
  rejected with `invalid key` on every JSON path (the cursor key and `excludedKeys` still accept
  bytes 1-31 so stored keys keep paging and excluding). NUL-byte keys, which only the old bulk
  insert could create, are unsupported: a `find` cursor that reaches one fails loudly, they are
  unaddressable by JSON key modes, and they are removable only by `drop-object`/`truncate`.
  Keys with other control bytes can still be removed by the newline-separated `bulk-delete` file
  form or the text protocol.
- **`bulk-insert` / `bulk-insert-delimited` reject unknown or removed field names per row**
  (`unknown field 'x'`), like single writes. Rejected rows are counted in `errors` and reported
  grouped by cause in a new `error_groups` list; `errors` stays an integer.
- **`dry_run:true` is honoured by both bulk-insert modes** (it used to be ignored and the data was
  written). The reply is `{"dry_run":true,"would_insert":N,"would_update":M,"skipped":S,"errors":E}`.
- **Delimited rows must have exactly one cell per live field.** Short rows, long rows and key-only
  lines are row errors (key-only lines used to be silently dropped). An empty cell is "absent":
  the field's default, else NULL if nullable, else `""` for a `not_null` varchar, else a row
  error (it used to be zero-filled, defeating `default=` and `not_null`). A bare key is a row
  error even if the key already exists (never `skipped`, also under `if_not_exists`).
- **Row-level key errors:** an invalid key, a present non-string/empty `key`, or a provided `auto_key` that does not parse is a row error (`invalid key`), never a generated key and never a whole-request failure.
- **`delimiter`** is JSON-decoded (`"\t"` is a tab), exactly one byte, `""` means the default `,`.
  The documented default `|` was wrong; the code default is `,`.
- **Responses:** `updated` counts overwritten keys; with `auto_key` the `keys` array has one entry
  per input record, `null` where the record was rejected before the engine.

**Breaking: single insert/update/delete validation (audit slice 1).**
`insert`, `update` and `delete` now reject an empty `key` with
`key must not be empty` (an empty-key insert used to succeed and make `keys` and
`fetch` fail for the whole object). `insert` and `update` reject a `value`
member that names no live field with `unknown field '<name>'` (typos used to
write nothing and report success; a removed field's name is rejected too, and
`bulk-insert`/`bulk-update` are unchanged). An oversize `insert` key now returns
`{"error":"key exceeds max_key (N)"}` instead of an empty reply.
`dry_run:true` is now a documented feature of single `insert`/`update`/`delete`:
the update dry run runs the real constructor (so it returns the real write's
validation errors instead of a bare `would_update`), and the insert dry run
previews (`would_insert`/`would_update`) without advancing any sequence. This
is a semantic change: `dry_run:true` on a single `insert` used to be ignored and
the record was really inserted. Smaller fixes: a guarded write with an invalid
auto-key now gets one error reply instead of two; `delete` with
`return_record:true` renders the record before committing (a render failure
rejects the delete instead of deleting and dropping the record); delete error
text is JSON-escaped.

**Breaking: the legacy object layout and both startup migrations are removed.**
Every object is now packed. `create-object` refuses `declaration_layout:"legacy"`
in every build (the TEST_BUILD fixture seam is gone too), `describe-object`
always reports `"declaration_layout":"packed"`, and the daemon no longer loads
a legacy `fields.conf`. The BTRI reindex migration and the layout-conversion
migration are deleted; stale `.btri-migrated` / `.layout-migrated` /
`.layout-migration-report` files are ignored. Startup now refuses, with a named
error, a root holding any non-packed object, any token-less `schema.conf` line
(including a stale line whose object directory does not exist), an unusable
rebuild-txn meta, or an unreadable/malformed `schema.conf`; the minimum
supported source release is **2026.11.2**. Upgrade path: install 2026.11.2,
start it once to completion against the DB_ROOT (it converts legacy objects and
rebuilds BTRI indexes), stop it cleanly, then install this version. `restore`
refuses a backup that is not a packed v2 object with
`backup is not a packed v2 object; restore with shard-db 2026.11.2 first`.
(`bulk-update` with `criteria` answered a refusal at that point; it is
implemented later in this release, see the slice 3 entry.) The full refusal strings are in
[error codes](error-codes.md#layout-and-startup-compatibility).

**Fix: restore commits atomically, rolls back cleanly, and no longer loses `fields.conf`.**
`restore` now stage-copies the backup, writes a durable `SWAP` marker, swaps
each entry (`data/`, `indexes/`, `metadata/`, `files/`, `fields.conf`), syncs
both directories, and only then durably removes the marker: a crash during
the final cleanup keeps the restored data instead of reinstalling a
half-deleted original (the old code deleted the stage while `SWAP` still
existed). A failed commit directory sync now rolls back and says so; a
rollback that cannot complete aborts the daemon, and startup finishes it and
refuses to serve when it cannot. `fields.conf` (now swapped with the data)
and a missing `schema.conf` line are installed only after the commit; a
manifest without a valid `storage_version`/`streams` is refused when the
line must be recreated. The bitmap cache is dropped on restore. The keyfile
directory-sync block (set when a resplit's rename is not known durable) is
kept in a process-wide table, so a reopen, an LRU eviction or a prefix
invalidation no longer forgets it and acknowledges a write on a rename that
may not survive power loss.

**Fix: keyfile sync ordering in resplit and segment compaction.**
A keyfile resplit now abandons itself (old keyfile kept) when the rebuilt file
cannot be synced, and a rename whose directory sync failed blocks every write
until the directory sync succeeds. Segment compaction makes the repointed
keyfile entries durable before it deletes the donor file, so a power loss can
no longer leave keys naming a deleted segment.

**Fix: bulk-delete replay, bulk-insert out-of-memory, and small hardening.**
A bulk-delete window whose first keyfile sync failed now converges on the
inline replay instead of staying pending; `bulk-insert` and
`bulk-insert-delimited` answer `out of memory` and write nothing when an
allocation fails (a record-array realloc failure used to report
`{"inserted":0}`); NQL rejects unknown tenant dirs like the other grammars; and
`list-tokens` shows the `abcd...wxyz` fingerprint only for tokens longer than
16 characters.

**Fix: the query concurrency cap now covers NQL and the legacy text protocol.**
`MAX_CONCURRENT_QUERIES` (and the memory bound derived from it) applied only
to JSON requests; NQL `find`/`count`/`aggregate` and text-protocol commands
took no slot. Every grammar now takes a slot and answers
`{"error":"server at capacity",...}` when none is free.

**Fix: idle and half-open connections no longer starve the worker pool.**
A worker serves one connection for its whole life and sockets had no
timeouts, so `WORKERS` idle (even unauthenticated) connections made the
server unresponsive. New `IDLE_TIMEOUT_SEC` (default 300, 0 = off) closes a
connection that sends nothing for that long (a half-sent request is dropped,
not executed; running queries are not interrupted) and `HANDSHAKE_TIMEOUT_SEC`
(default 10) bounds the TLS handshake. A connection whose peer address cannot
be read is now closed instead of being treated as loopback. Breaking for
clients that idle longer than 300 s: they must reconnect (set
`IDLE_TIMEOUT_SEC=0` to keep the old behavior).

**Fix: removing a token or trusted IP no longer breaks other entries; auth files are written atomically.**
The token and IP hash sets cleared a slot on removal, which ended the probe
chain: a colliding entry became unreachable (the token answered `auth failed`,
could not be revoked, and returned after a restart). Removal now leaves a
tombstone. `tokens.conf` and `allowed_ips.conf` are written to a 0600 temp
file, fsynced and renamed (a crash can no longer leave a truncated file),
`add-token`/`remove-token`/`add-ip`/`remove-ip` return an error and leave the
in-memory state unchanged when the file cannot be written, and a full table
(`TOKEN_CAP`) is reported as `{"error":"token store full ..."}` instead of
`token_added`.

**Fix: `backup` and `restore` report copy failures and no longer wipe first.**
Every copy error (ENOSPC, EIO, unreadable file) was swallowed and the modes
answered `backed_up` / `restored` regardless; nothing was fsynced; `restore`
deleted the live subtrees before copying. Now: a failed backup removes its
partial directory and returns `{"error":"backup failed at <step>: ..."}`,
copies and directories are fsynced before success is reported, two backups in
one second get distinct directories (`<ts>`, `<ts>_1`, ...), and `restore`
copies the backup into a staging directory first and only then swaps it in
(a failure leaves the live object unchanged; a crash mid-swap is rolled back
at the next start). Restore now needs free space for a second copy of the
object.

**Fix: light `vacuum` no longer compacts keyfiles while commit markers are pending.**
A retained commit marker names keyfile slot numbers; compaction moves entries
to new slots, so the later replay repointed the wrong slot and tombstoned the
real record (an updated key became unreadable and scans of the shard failed).
Keyfile compaction is now skipped while markers are pending (reported as
`"kf_skipped":"pending-markers"` in the vacuum response, like
`segments_skipped`), the update replay verifies the slot's key before
repointing, and the replay segment-flag helpers bounds-check their offsets.

**Security fix: server-local file paths are admin-only.**
`bulk-insert`, `bulk-insert-delimited`, `bulk-delete`, `bulk-update`,
`bulk-update-delimited` (`file`) and `put-file` (`path`) read a path on the
server's filesystem as the daemon user, and any token with write permission
could use them; an object-scoped `rw` token could ingest `tokens.conf` and
read the global admin token back. They now require a trusted address or a
global rwx token; other tokens get an error and must send `records`, `keys`,
`data` or base64 `data` inline. Breaking for token clients that used
server-local paths.

**Security fix: the legacy `\x1F` text protocol no longer runs unauthenticated.**
The line protocol on `PORT` (non-JSON, non-NQL lines) had no token or address
check, so any peer that could connect could read, write, truncate, vacuum,
back up or restore objects. It is now served only to trusted addresses
(loopback unless `DISABLE_LOCALHOST_TRUST=1`, plus `allowed_ips.conf`);
other peers get `{"error":"auth failed"}` and must use the JSON grammar with a
token. Breaking for remote clients that used the text grammar.

**Fix: a replayed kf window commit double-booked the record counters.**
The K phase is re-run on the same plan after a later-step failure (e.g. a K
msync error on the legacy window path). `kf_commit_planned_slot` booked
`total++` (fresh placement) or `deleted--` (tombstone reuse) again on the
already-published slot, so `count` over-reported until the next header
rebuild. A slot already committed with the same hash and location is now a
no-op. Records were never affected, only the counts.

**Fix: an NQL filter with a malformed IN-list leaked its partial list.**
A parse error after some list values were collected dropped the partial
`in_values` array (about 150 bytes per request, wire reachable, unbounded).
It is now freed on every error path of the list reader.

**Fix: an object name containing `:` made the whole DB root unstartable.**
`create-object` accepted `:` in the object name, which is the `schema.conf`
field separator, so `a:8` wrote a corrupt schema line and the next start
refused with `crash recovery failed`. Object names containing `:` are now
rejected (`invalid object name`). A root that already holds such an object
must have that line removed from `schema.conf` (and the object directory
renamed or removed) before it will start.

**Fix: find with `format:"rows"` or a join plus `total:true` emitted a malformed envelope when the OR-union budget refused.**
The error exit now closes the envelope (`…"total":null}`) before the error
object, matching the other pre-row failure exits.

**Fix: an aggregate `group_by` whose btree index shard fails to open silently returned short groups.**
The indexed group-by Pass-1 walk — the parallel worker for large objects and
the inline serial loop that serves every object under 100k records — treated a
failed `btree_range_iter_open` as an empty shard on both routes, so a shard
whose index file exists but cannot be opened (permissions, corruption) had its
entries silently dropped: a 200-OK with present-but-undercounted groups. Both
routes now follow the block's own `agg_walk_worker` template: `stat` the
shard's index file first — a missing file is a legitimate empty shard
(create-object-declared index files are lazy-created), while an open failure on
an existing file fails closed, and the query returns the honest
`{"error":"aggregate storage access failed"}` (EIO, normalized because the raw
errno is untrustworthy after the open path logs). Healthy objects are
unchanged: the stat adds one syscall per shard per query. **Behavior change:**
a broken index shard now errors a `group_by` instead of silently shorting it —
run `reindex` to repair. Found by the 2026-11-19 audit campaign (AUD-QRY-7);
regression case `test-igb-pass1-open-fail` (faults the open through the test
build's range-iterator open-failure seam on both Pass-1 routes — the serial
fallback and the 100k-row per-shard workers; the sibling Pass-2/sec_map
fail-opens are AUD-QRY-9, own branch).

**Fix: `group_by` over a bitmap field holding dict values longer than 1024 bytes read out of bounds and silently dropped groups.**
The indexed group-by bitmap fast path collects distinct group values into fixed
1024-byte rows: the collection callback copied `min(vlen, 1024)` bytes but
recorded the **full** value length, so for any bitmap dict value longer than the
row — legal up to 65535 bytes, and ordinary inserts reach the dict — the
callback's own dedup `memcmp` and every downstream dict-lookup consumer read
the recorded length from the narrower row (stack out-of-bounds read), and the
truncated copy never matches its value, so the group counted 0 and was silently
dropped at emission: a 200-OK with missing groups, while the identical query on
a no-index twin returns the documented E2BIG error for over-511-byte labels.
The callback now refuses values longer than the row width — latching the same
overflow signal AUD-QRY-5 introduced, placed before the dedup loop, which is
itself the out-of-bounds site — and both bitmap fast-path blocks route the
query to the record-scan executor, which returns the documented E2BIG error:
error parity with the no-index twin, never a wrong answer. Objects whose values
all fit the rows keep the fast path unchanged. Found by the 2026-11-19 audit
campaign (AUD-QRY-6); regression case `test-igb-bitmap-long-value` — its
`lv_wide` fixture probe-routes keys to the last-walked shard and updates them
in place, the placement engineering that makes the out-of-bounds read
ASan-detectable (see the plan's Task 0 detectability boundary and PLAN_NOTES).

**Fix: `find` returned wrong rows and wrong (or wrongly exact) `total` whenever the plan did not represent the whole predicate.**
Three manifestations, one root — find treated leaf-derived counts as exact while
per-record filtering was still pending. An indexed leaf beside an OR sub-tree
printed the leaf count as `total` (an upper bound: 100 vs the true 20); an AND
containing an OR child printed the partial union (160 vs 106); an AND wider than
`MAX_INTERSECT_LEAVES` (8) streamed the primary leaf with only the post-filter
siblings attached, so leaves 9+ were never verified and both rows and `total`
over-counted (6000 rows vs 3250); and a small-primary intersect printed
`total: 0` — a wrong exact number — where the true count was 27. The planner's
`has_subtree` flag now gates every find total decision: sub-tree-bearing plans
decline the leaf-derived total (upgrading to a validated count at the tail's
shared fallback, or emitting `null` — never a wrong number), and the intersect
executor re-matches the full tree per record, restoring wide-AND finds to every
matching row. Leaf-only, pure-OR and exact plans are unchanged. Found by the
2026-11-19 audit campaign (AUD-QRY-4); regression case `test-find-subtree-totals`.

**Fix: aggregate `group_by` over a bitmap field holding more than 256 distinct values silently returned at most 256 groups.**
The indexed group-by bitmap fast path collects distinct group values into a fixed
256-row context (both collection call sites pass cap 256), and `bitmap(N)` is
legal for N up to 65535 — so an object with `v:bitmap(300)` legitimately holds
300 distinct dict values on disk while group_by truncated its group set to the
first 256 collected, silently, on every served shape (no-criteria popcount,
bitmap-eq slot-level walk, and the sum/avg branch). The collection now latches
an overflow signal when a new distinct value arrives at the cap (dedup runs
first, so it never false-positives), and the whole fast path routes to the
per-record scan executor, which serves the full group set exactly. Objects with
≤256 distinct group values keep the fast path unchanged. Perf note: at large
row counts the record scan costs more than the bitmap walk it replaces —
correct-but-slower was chosen over silently-wrong; a dynamic-growth collection
(own plan) restores the fast path. Found by the 2026-11-19 audit campaign
(AUD-QRY-5); regression case `test-igb-bitmap-dict-cap`.

**Fix: `count` returned 0 and aggregates returned 0/`[]`/wrong counts for criteria served by the composite-exact plan.**
When a composite index fully covers the eq leaves (`a+b` for `[a eq x, b eq y]`),
the planner planned `FP_PRIMARY_LEAF` + `FP_ORDER_COMPOSITE_EXACT` with source
leaves in composite order — fields that may have no standalone index. Only `find`
can serve that plan (it rebuilds the exact composite key); every other consumer
was composite-exact-blind: `count`'s primary-leaf branch dispatched the phantom
leaf and printed `0` (the dispatch succeeds with zero entries), and the scalar
aggregate, indexed group-by, streaming top-N and scan-executor plan sites all
drove the same leaf — with a standalone index on the first field, `count(*)`
returned the first leaf's match count with the second half silently ignored.
The planner now serves the composite-exact plan only to record-fetching callers
(`find`); no-fetch callers (`count`, aggregate, bulk keyset materialization,
cursor totals) get the plan re-computed with the composite-exact step off at
the single Phase-B decision point, so the composite-covered eq leaves compete
as ordinary leaves — a standalone-index leaf or intersect serves them, and the
scan fallback appears only when no source leaf has its own index. Composite-only
objects trade a wrong answer for a scan; composite+standalone-indexed counts
keep an index-driven fast path (no longer forced to a scan). `find` is
untouched: its plan, `explain` output and `total:null` behavior are unchanged.
Found by the 2026-11-19 audit campaign (AUD-QRY-8); regression case
`test-composite-exact-count-agg` (includes the `explain` perf-shape control
pinning non-scan, non-composite-exact plans when standalone indexes exist).

**Fix: three indexed-aggregate routes treated an index open failure as an empty shard.**
Pass-2's aggregated-field walk (sum/avg/min/max over an indexed numeric field),
the multi-field group-by secondary-map builder, and the limited/streamed
group-by k-way merge (initial open and mid-query flush-reopen) all treated a
`btree_range_iter_open` failure as an empty shard: that shard's values never
reached their buckets/maps, so sums under-counted and group lists came back
present-but-short in a 200-OK. All three now use the same template as the
Pass-1 group walk: `stat` the shard's index file first — a missing file is a
legitimate empty shard (index shards are lazy-created), an open failure on an
existing file fails closed with the pinned
`{"error":"aggregate storage access failed"}`. Found by the 2026-11-19 audit
campaign (AUD-QRY-9, extended by the round-2 review); regression case
`test-igb-agg-open-fail-routes` (one fault seam per route, red on base).

**Fix: composite-exact finds returned zero rows for `format=csv`, `format=rows` and joins when the composite's first covered part had no standalone index.**
When a composite index fully covered the criteria's eq leaves, the planner
ordered the plan's source leaves in composite order; the find shapes the
composite-key executor does not serve (csv, rows, joins) fall through to the
generic leaf dispatch, which drives on the first source leaf — a field with no
standalone index collects zero candidates, so those shapes returned a
header-only CSV, an empty rows array, or an empty join while default format
returned the rows. The planner now puts a covered leaf that has its own
standalone index first (the composite-key executor matches leaves by field
name, so the reordering cannot affect it). When no covered leaf is
standalone-indexed the exact plan is kept (default format still does the exact
composite-key lookup) and csv/rows/join seed on the one indexed leaf that is
not part of the composite. Found by the round-2 review of the
composite-exact branch (AUD-QRY-12); regression case
`test-composite-exact-formats` (default/csv/rows/join parity, red on base).

**Fix (data loss): bulk-insert acknowledged records that could not be read back when an earlier window of the same request left kf slots reserved but never resolved.**
A bulk window that reserved kf slots for its records and then did not publish a
marker — every record rejected after reservation (reachable from ordinary input:
the bitmap distinct-value cap), a hard plan failure, or a payload/marker I/O
error — never tombstoned those reservations. They stayed `flag==0`, the only
stop condition of the kf probe walk, while later windows of the same request had
already been placed *beyond* them (the request's reservation map makes them
probe past). Once the request finished every such later record sat behind a
hole: `get`/`exists` returned absent for an acknowledged insert, and nothing
healed it across restarts. Three changes close it: (1) every exit of a window
without a marker now tombstones all of its reservations and msyncs them before
the next window can publish (no allocation on that path); if that sync fails,
the rest of the shard's records fail instead of committing behind the hole;
(2) a window that DOES publish now makes its abandoned-reservation tombstones
durable *before* its marker — previously they waited for the commit barrier, so
a power cut between marker durability and that barrier would forward-replay the
active entries and leave the abandoned slots at `flag==0` ahead of them; (3) the
shared tombstone pass is one helper used by the abort, the pre-marker and the K
paths. Found by the audit campaign (the all-rejected-window shape, then two
sibling gaps from blind review); regression cases `test-abort-pre-marker-holes`
(16 of 16 later inserts unreachable on the previous code),
`test-unpublished-window-holes` (marker publication fault, same shape) and
`test-publishing-window-abandoned-sync` (the pre-marker sync ordering: a failed
sync must leave the window unpublished). Keyfiles already holding such holes are
repaired by `vacuum`.

**Fix: index walkers that treated an unreadable shard as an empty one now fail closed.**
Trigram posting walks (contains/like finds, counts and aggregates, and the
starts_with leading-gram walk), the O_DIRECT full-leaf scan behind
contains/ends/like/regex/exists predicates, the ordered k-way walks behind
cursor and `order_by` finds and composite prefix walks, the chunked find
stream's allocation-failure paths, and join lookups returned short or empty
answers with a 200 when one index shard could not be opened or read. They now
return an error (an absent shard file is still an empty shard — index files are
created lazily). Find answers with a closed envelope plus an error object while
nothing but the prefix is on the wire, and stays unterminated once rows are out,
per the find contract. An AND-intersect KeySet that outgrows its tier cap now
falls back to a scan, as `count` already did. A shard file a writer is still
creating (zero-size, or sized with a not-yet-stamped header) reads as an empty
shard, not as an error — otherwise the new fail-closed rule would turn the
ordinary first write to a lazily created shard into a false "index storage
error" for concurrent readers. The O_DIRECT leaf scan also reported a
`pthread_create` failure as success (it returns the code, not errno); fixed.
Regression case `test-failclosed-walkers`.

**Fix: kf `deleted` counter underflow on tombstone-slot reuse made `count` return 0 for an intact object.**
An insert window that rejects a record AFTER its kf slot was reserved — reachable
from ordinary client input via a bitmap distinct-value cap, not only I/O faults —
tombstones that slot with no counter bookkeeping. Any later insert reusing a
flag==2 slot commits with `hdr->deleted--`; when the shard's `deleted` was 0 (the
unbooked case), it wrapped to UINT64_MAX, and the object-level clamp turned one
wrapped shard into `count` = 0 for the whole object (`orphaned` = −1) while every
record stayed intact and readable. Inert tombstones are now booked as
lived-and-died at the write (`total++`/`deleted++`, exactly once — only on the
non-flag==2 transition, so forward-replay re-entry cannot double-count — and
marked on the plan so the header flushes with the tombstone bytes). Reuse is
non-wrapping: a tombstone the counters never booked (legacy roots can already
hold these) increments `total` instead of decrementing `deleted`, keeping
`live = total − deleted` exact. Shards whose headers are already wrapped warn at
kf open (`deleted > total`; run `vacuum` — its kf-compact step and resplit
recompute the counters and heal; `recount`/`reindex` do not repair). Side effect:
shards holding booked inert tombstones now enter the startup free-pool rebuild
and count toward vacuum thresholds. **Observable accounting change:** records
rejected by the bitmap distinct-value cap are now counted as lived-and-died, so
`orphaned`, `vacuum-check`'s dead-record figures and the auto-vacuum
thresholds all include bitmap-cap-rejected records until a reuse (or
vacuum's kf-compact) reclaims their slots; `count` stays exact throughout. Found by the 2026-11-19 audit campaign
(AUD-QRY-3); regression case `test-kf-deleted-underflow` (deterministic
bitmap-cap wire repro + a crafted-legacy-tombstone reuse case).

**Fix: aggregate silently dropped OR / nested-AND sub-trees (and leaves 9+ of a wide AND) on every no-fetch fast path.**
The planner computed a local `has_subtree` flag for criteria trees whose plan does
not represent the full predicate — an OR / nested-AND sub-tree beside indexed
leaves, or an AND with more than `MAX_INTERSECT_LEAVES` (8) LEAF children, whose
extra leaves are dropped into neither the source nor the post-filter list — and
then threw it away (`(void)has_subtree;`). Every fast path that answers from the
source leaves alone therefore over-counted: the scalar KeySet aggregate
(`count(*) = |KeySet|`), the indexed group-by walk, the bitmap slot-level walk
and the streaming top-N prefilter. The flag is now carried on `FilterPlan`; the
no-fetch gates refuse sub-tree-bearing plans (falling back to the record-scan
executors, which verify the whole tree per record), the intersect aggregate
restores the tree for its record phase whenever the flag is set, and the bitmap
slot-walk refuses it directly. Criteria shapes that never carried sub-trees keep
their fast paths unchanged. Found by the 2026-11-19 audit campaign (AUD-QRY-2,
AUD-QRY-10); regression cases `test-agg-or-subtree-full-tree` and
`test-agg-subtree-flag-fields`.

**Fix: aggregate `group_by` on a bitmap-only group field with criteria silently returned zero groups.**
The indexed group-by fast path admits bitmap-only group fields but could only serve
them for count-only, no-criteria and slot-eligible (bitmap eq, no post-filter) shapes.
Any other criteria shape fell through to the btree Pass-1 walk, which opens
`indexes/<group_field>/NNN.idx` — files a bitmap-only field never has — so the walk
found nothing and the response was an empty group list while `find` and the same
aggregate on an unindexed twin returned correct groups. The fast path now routes
exactly those unservable shapes to the per-record scan executor (the differential
oracle), so results match the no-index twin. Found by the 2026-11-19 audit campaign
(AUD-QRY-1); regression case `test-igb-bitmap-group-fallback`.

**Segment sync hardening (review follow-ups to ENG-1/ENG-5).** The coalescing
segment sync (`bulk_seg_sync_one_group`) now waits out an in-flight sync before
trusting a clean dirty flag (a concurrent claimer clears the flag before its IO,
so a clean flag alone did not prove the bytes durable, and a failed IO restores
it); `bulk_seg_apply_flags` no longer requires a cached segment handle — an
uncached handle msyncs and fdatasyncs the touched range itself — and bounds-checks
the flag offset; on non-Linux kernels the sync msyncs the whole mapping (one
extra full-file msync per group on macOS) because fdatasync alone is not
guaranteed to cover mmap-dirtied pages another request already cleared.

**Portable query-slot cap (docs/plans/2026-12-01-audit-engine.md ENG-8).**
`MAX_CONCURRENT_QUERIES` is now enforced by an atomic free-slot counter with a
non-blocking CAS try-acquire instead of an unnamed POSIX semaphore. `sem_init`
of an unnamed semaphore is not portable — macOS returns `ENOSYS`, which made
`slot_init` disable the cap silently, so an overloaded macOS server kept
accepting queries instead of answering `server at capacity`. The counter is
initialised unconditionally, so the cap is now enforced everywhere; Linux
semantics (non-blocking acquire, cleanup-attribute release, same error reply)
are unchanged. Regression case `test-query-slot-counter` (its
`slot_init`-enables-the-cap assertions are red exactly on platforms where
`sem_init` fails); `test-query-slot-all-grammars` stays the Linux behavioural
pin.

**Write-engine durability audit fixes (docs/plans/2026-12-01-audit-engine.md).**
Findings from the 2026-12-01 write-engine audit; each fix carries a named
regression case.
- **Activated records are made durable before the commit marker is cleared
  (ENG-1, blocker).** `bulk_seg_apply_flags` stored the flag=1 activation bytes
  into the segment mmap without marking the file dirty, so the request commit
  barrier's activation sync pass synced nothing (the earlier payload-wave sync
  had already cleared the dirty flag), the marker was then cleared and the
  client told success — a power loss left the acknowledged insert gone (kf
  pointing at a flag=0 record). The store now marks the file dirty, so the
  barrier's sync pass syncs it. Regression case `test-bulk-activation-synced`.
- **A finalize retry no longer re-enters the per-window index apply hook
  (ENG-2).** The first attempt consumes the window's staged index state (bitmap
  entries zeroed, single-record update args freed), so the retry recorded no
  index work, converged the window and cleared the marker with bitmap/btree
  entries missing — observable only after a power loss. The hook now runs at
  most once per window and its outcome is reused on retry. Behaviour change: a
  single-record write with a transient index error now returns the pending
  outcome (`durability outcome pending; do not retry blindly`) where before the
  in-place replay could return success. Regression cases
  `test-finalize-index-apply-fail-once`, `test-finalize-insert-apply-fail-once`.
- **Finalizing stops behind a failed window or chain member (ENG-3).** A
  finalize that failed before K left its window's kf slots at flag 0; siblings
  that finalized anyway commit records behind those holes, and kf linear
  probing stops at the first empty slot — their keys became unreachable while
  acked. Later windows and chain members now stay un-finalized with their
  markers retained; the request answers the pending outcome and the next gate
  replay converges everything. Regression cases
  `test-finalize-stops-after-failure`, `test-finalize-stops-after-failure-chain`.
- **KFM2 replay accepts the marker's own record already in its planned slot
  (ENG-4).** Replay refused whenever the planned kf slot held flag=1 with any
  hash, even when it held exactly the record the marker was about to commit
  (torn writeback ordering, or ENG-3 then a crash), failing startup. Identity
  is the same guard the in-place commit uses: flag=1, hash match, and the slot
  points at the marker's NEW location. Regression case
  `test-kfm2-replay-own-slot`.
- **The deferred update/delete tombstone is stored by the request commit
  barrier (ENG-5).** Finalize used to store the OLD record's tombstone flag
  before the barrier synced indexes and kf; another request syncing the shared
  stream file could persist the tombstone alone, and the crash-recovery
  shortcuts read "OLD already tombstoned" as "the whole update converged" —
  skipping the index diff (stale index entries) or refusing startup. The
  tombstone store now runs in the barrier after the index flush, the kf
  flush and the activation sync, converged windows only. Blast-radius note: a barrier failure at the
  index or kf step now leaves OLD flag 1 while the kf entry already points at
  NEW until the next gate replay; `reindex` (which scans segments without a
  pending-marker check) could index both values in that window — the same
  state base already produced after an index-step failure, so no new failure
  class. Regression case `test-deferred-tombstone-after-barrier`.
- **A reservation-map allocation failure fails the request (ENG-6).** The bulk
  stager used to carry on with a zero-capacity reservation map, making
  reservation inserts silent no-ops: with more than `bulk_commit_window`
  records per shard (or a chain joiner) a later window could plan the same
  still-empty kf slot as window 1, overwriting window 1's key at finalize
  (key unreachable, header count double-booked). Regression cases
  `test-bulk-res-map-alloc-fail`, `test-bulk-res-map-alloc-fail-chain`.
- **Long index names are no longer truncated in the bulk flush set (ENG-7).**
  `idx_touch_record` copied the index name into a 128-byte buffer; a name over
  127 bytes built sync paths for the truncated name (fsyncing an empty file
  while the real shard's pages stayed dirty), and a truncation collision with
  another real index deduped the two away entirely. `IdxTouch.field` is now
  256 bytes and truncation fails the touch. Regression case
  `test-idx-touch-long-name`.
- **Index touches dedupe by type as well as field and shard (ENG-16).** A
  field with both a btree and a trigram (or bitmap) index collapsed to one
  touch in the window dedupe and the chain merge, so the second file was never
  synced before the marker clear. Regression case `test-idx-touch-type-collapse`.

## 2026.11.2

**Fix: recovery/stat/O_DIRECT scans break on abandoned staged records ("graves").**
Every mutation writes its record bytes with flag=0 (the durable "P" phase) *before* the
KFM2 marker and activation. A write whose window dies in between leaves a structurally
valid flag=0 record with intact content — an inert "grave". Four scans shared the same
faulty tail heuristic: resync within one `slot_size`, and if no live/tombstone header
sat in that window, break as an ordinary unwritten tail. A run of graves longer than one
slot size parked the startup append frontier (`recover_one_stream`) mid-file, so later
appends overwrote live records beyond the graves — dangling live keyfile entries, which
the startup integrity check refuses (`invalid live kf references`). The same break
made vacuum undercount live records behind graves (`seg_stat_one_varlen`), stop the
compaction recipient free-list walk early, and stop the O_DIRECT scanner
(`seg_scan_o_direct`) — segments were dropped or under-migrated with live records still
in them, and reindex missed records.

All four scans now step over hash-verified staged records by their declared size (every
grave is hash-verified before it is stepped over or harvested — a failed hash is a
desync, never a blind step), resync targets include hash-verified graves, and the tail
break fires only after a hole-aware full-remainder search proves no hash-valid record
lies ahead. The wide resync asks the filesystem for data extents (`lseek(SEEK_DATA/
SEEK_HOLE)`, trusted via a per-filesystem runtime probe) and reads them with `pread` —
never through the mapping — so a healthy open's sparse tail costs one `open`, a few
`lseek` calls and one small `pread` per stream instead of faulting in up to 128 MiB of
zero pages; filesystems without a usable `SEEK_DATA` (or fully-allocated/plain-copied
segments) take a slower, still mmap-fault-free rolling `pread` scan. Unparseable
records keep failing closed exactly as before, and the wide search itself fails closed
if it cannot open or read the segment. The startup scan logs one WARN line per affected
stream at open (staged, not-activated records; vacuum reclaims the inert ones).

**Vacuum reclaims grave space and no longer starves or drops data.** Because the
recipient free-list walk harvests hash-verified grave capacity at its exact declared
extent (and `seg_stat_one_varlen` counts graves toward `total`, never `live`), a
segment whose live records sit behind graves migrates completely and the donor is only
then dropped. Vacuum on an object that is *already* damaged (a live kf entry pointing
at a grave) is unchanged — vacuum does not validate kf references.

**Vacuum's free pool drops slots consumed by compaction.** At open the free pool is
rebuilt from the recipient segment's keyfile tombstones; the migration could hand such
a slot to a migrated record while leaving it in the pool, and the next insert would
overwrite the migrated record. The consumed range is now removed from the pool before
the migrated record lands.

**`backup`/`restore` copies preserve sparseness.** The backup file copy walked every
byte, so restored segments were fully allocated and every open then paid the full
rolling resync scan (~155 ms per 8-stream object vs ~4 ms sparse, measured). The copy
now walks data extents (`SEEK_DATA`/`SEEK_HOLE`, gated on the same trust probe) and
finishes with `ftruncate`; filesystems without a usable `SEEK_DATA` keep the dense
loop. Backups taken by earlier releases (and plain `cp` copies) stay dense until
re-copied sparsely.

**Cost note.** On a sparse-aware filesystem a healthy open adds ~4 ms per 8-stream
object (vs ~0.2 ms before) — one bounded search plus one open and an extent query per
stream. On filesystems without a usable `SEEK_DATA`, or on fully-allocated/plain-copied
segments, the untrusted rolling scan costs ~one full-segment `pread` per stream per
open.

**Known cost / operator guidance.** Segments written by 2026.10.2 or earlier that
already contain graves open with the WARN line until vacuum runs; see
[deployment](../operations/deployment.md#refused-invalid-live-kf-references) for the
`invalid live kf references` refusal (cause and remediation). No repair command ships
in this release. No on-disk format change; wire-compatible.

## 2026.11.1

**Fix: a bitmap-filtered count no longer deadlocks with a concurrent bulk insert.**
An indexed `count` with bitmap post-filters kept the shard's bitmap read locks while its record fetch
took that shard's keyfile lock again, the reverse of the keyfile-then-bitmap order bulk insert uses.
A bulk insert on the same shard in that window hung both requests (and every later writer on the
shard). The count now releases its bitmap locks together with its keyfile probe lock before the
fetch. No wire/CLI/config/on-disk change.

**Count-ranked top-N aggregates stream again with exact extras; tie order is defined.**
A top-N aggregate ranked by `count(*)` that also asks for `count(g)`, `sum/avg/min/max(g)` on the
group field (numeric, index-exact; not `sum`/`avg` over `float`/`double`, and not `count(g)` on
varchar/date/datetime/datetimems/time/uuid) streams the group-field index in O(limit) memory again,
computing the exact extras per winner from the group value and its count, byte-identical to the
exact hash path. Aggregate tie order is now defined on both paths: groups with equal `order_by`
values sort by group value ascending in the field's index order, NULL group last, field by field,
never flipped by the direction — tied groups that previously came out in an unspecified
(hash-table / heap-position) order now come out in this order. The stream's `"total"` is now the
exact distinct-group count instead of `null`. No wire/CLI/config/on-disk change.

**A pending bitmap-remap marker never blocks startup; shard-scoped repair with a read-only escape.**
`bmfix_recover_all` used to answer any `<obj>/indexes/.bmfix-NNN` marker with a full strict reindex
of every btree, trigram and bitmap index on every shard, refusing startup on any failure — the same
failure then repeated on every later start, with cost growing with the object rather than the damage.
Startup now rebuilds only the named shards' bitmaps for every bitmap field
(`bitmap_rebuild_shards_durable`, temp files + `bm_publish_replace`; a 1–8 lowercase-hex suffix below
the object's splits names the shards, any other `.bmfix-*` name selects all of them). If that repair
or the marker cleanup fails and no KFM2 commit marker is pending for the object, startup durably
writes `indexes/.bmfix-disabled` and serves the object with bitmap planning disabled: reads fall back
to btree or full scan (planner and dispatcher skip bitmap entries for the object), every record
mutation and every schema/maintenance mode (add-field, edit-field, rename-field, remove-field,
add-index, remove-index, vacuum, truncate; insert/update/delete/bulk-*) is refused up front with
`{"error":"object writes disabled: bitmap repair failed at startup; run reindex"}` (text fast path:
`Error: object writes disabled: bitmap repair failed at startup; run reindex`), and background
auto-vacuum/auto-reshard skip the object; `put-file`, `delete-file`, `sequence`, `backup`, `restore`,
`reindex` and `drop-object` stay allowed. A full (non-composites-only) `reindex` of a flagged or
marked object now runs the strict durable rebuild and clears the markers and the flag (a
composites-only reindex leaves repair state untouched) — this includes serving-time `.bmfix` markers
left after a logged commit failure, which previously only startup could clear. A later start retries
the repair first, and success there also clears both; a stale flag with no markers is removed at
startup; a flagged object heals without operator action. Startup still refuses in exactly these
cases: the repair fails while KFM2 commit markers are pending for the object (replaying the window
into the torn bitmap would recreate the trap), the disabled flag cannot be written, the marker
directory cannot be read, or the schema of a marked object cannot be loaded. An older binary
treats `.bmfix-disabled` as a `.bmfix-` marker: it runs one full strict reindex and deletes the
file — benign when the rebuild is complete, but if that reindex fails, the older binary refuses
startup (its pre-escape behaviour). `restore` replaces the object's flag/marker state
with the backup's and re-arms the escape when the backup carried the flag. No wire, CLI, config or
record/index format change.

- Bitmap candidate collections prefer 8,192 actual slots within the request
  budget and recover actual concurrent insertion overflow through a complete
  record scan with the original deadline; bitmap read and allocation-budget
  failures retain their separate policies. Rows-format find responses with
  `total:true` keep the total inside the valid response object (a correction
  to this cycle's prepared shapes; no released response shape changes).

**Bitmap opens are cached-only; corrupt-skip retires the cache entry; bitmap read failures fail the query.** With the bitmap cache initialized (daemon and embedded), `bm_open` never returns an uncached mapping: a stale published entry is retired non-blockingly and admission retried, a saturated cache retries admission, and both give up after four 2 ms-apart retries with `EBUSY` (the bound covers admission only — ordinary lock contention still waits, and Plan C's returned-lock-error precedence is unchanged, now for readers too). Corruption is deterministic `EUCLEAN` (short file, bad magic, invalid stride/body bounds); syscall failures keep their errno. A keyfile rebuild that skips a corrupt bitmap first retires that path's cached entry (checked): `KF_BMFIX_SKIP` is logged only after successful retirement, and a failed release/retirement abandons the shard's rebuild (`keyfile compaction failed`; other shards may have compacted already) instead of leaving a stale mapping in service. Bitmap read consumers treat a never-written shard (`ENOENT`) as logically empty but fail the query on any other bitmap read/lock failure with one complete `{"error":"bitmap index unavailable"}` before any find response byte, because find now prepares bitmap candidates and bitmap-derived totals before the envelope. An actual candidate-collection insertion overflow is not an error: count, find and aggregate recover once through a complete record scan with the original criteria and deadline; candidate allocations that exceed the request budget keep the existing query-buffer error. Former small-limit streaming bitmap finds now prepare their candidate set first (bounded by the same request budget; broader sets that do not fit produce the existing query-buffer error before any bytes instead of streaming) and then fetch one record at a time (deadline-checked) with at most one live record reference; bitmap candidates are charged by exact allocation bytes (object + rounded keys/state arrays, `keyset_allocation_bytes`) against the request query-buffer budget, and `total:true` totals on bitmap-reading plans are validated per candidate against the full criteria before emission. No on-disk format or configuration change; the new error and recovery response shapes are documented in find/count/aggregate. Not covered: record/serialization errors after emission (find responses are not fully output-atomic), and the all-candidate payload materialization of already-buffered emit shapes.

**Bitmap cache: handle lock errors fail opens; writer eviction errors no longer loop.** Cache-hit/fill acquisition errors now fail immediately with the exact pthread error in `errno`. Eviction can still succeed on a later candidate after an earlier try error; if none succeeds, a selected blocking-wait error takes precedence and fails the writer open. In particular, a selected candidate write-held by the calling thread can return `EDEADLK`: the rebuild then abandons keyfile publication (`KF_BMFIX_PREPARE_FAILED`; light vacuum reports `keyfile compaction failed`) while preserving record values and bitmap slot coherence. Ordinary contention still waits. Reader uncached fallbacks are unchanged. `EDEADLK` is a returned pthread error, not complete deadlock detection; reader self-upgrades and cross-thread cycles remain outside this change.

**Bulk insert stages fail closed when growth is impossible.** A bulk upsert shard stage whose pre-grow cannot size the keyfile table (bitmap-remap back-off, resplit I/O error, TEST_BUILD tier cap) used to continue and let publish fail records one by one with a faceless partial-success response; it now fails the stage atomically (`BULK_STAGE_UNGROWN` in the error log, every record of the shard errors, no partial commit) and the client retries via bulk-insert's upsert semantics. Bulk-delete keeps its existing behavior because deletes need no new insertion slots. The bulk window planner additionally respects the TEST_BUILD kf tier cap, and its reservation-free resplit is now documented as the only path that can hit the 75% trigger.

**2026.11.1 — packed layout metadata, strict `layout=` token, version gate (R5).**
`SHARD_DB_VERSION` is now `2026.11.1` and the minimum supported source release is
`2026.10.2`; roots must carry 2026.10.2 clean-open evidence to open (older roots get
the existing TOO_OLD upgrade hint). The strict `layout=packed` schema.conf token is
the authoritative object layout; a malformed token refuses the object's load.

**Packed recompose (R5b).** `add-field`, `edit-field` and `vacuum compact` (also with `splits`) are supported on packed-layout objects, with the same transactional rebuild, crash recovery and index handling as legacy objects. Numeric scale reduction rounds half away from zero and is refused only if the integer part no longer fits; bare↔bounded `varchar`/`numeric` edits are allowed with every existing row validated first; `seq(...)` backfill follows shard-scan order. `vacuum compact`, `remove-field`, `rename-field`, `add-field` and `edit-field` no longer mistake a live field whose `:default=` literal merely contains the text `:removed` for a tombstone (only an exact trailing `:removed` is the marker). Bitmap indexes are now rebuilt after every recompose (`add-field`, `edit-field`, `vacuum compact`, legacy and packed): bitmap bits are keyfile slot numbers and a rebuild renumbers slots, so un-rebuilt bitmaps could miss rows. A forced bitmap build (`add-index … "force":true`, reindex of a single bitmap field) on a packed object now reads packed cells correctly — it previously produced an empty bitmap. Rebuild transaction staging (rollback copy, metadata, directory entries) is now fsynced so a power loss during a rebuild still recovers.

**Bitmap indexes survive keyfile rebuilds.** Bitmap bit `i` means "kf slot `i`", and a keyfile growth resplit or `vacuum` compaction renumbers slots; previously the bits were not renumbered, so bitmap predicates silently under-counted until `reindex` (observed 762 of 1714 rows). `kfcache_resplit_locked` now writes a slot-remapped copy of each of the shard's `.bm` files before the keyfile rename (an I/O failure aborts the resplit with nothing changed), records a durable `indexes/.bmfix-NNN` marker, and applies the remapped images over the live bitmaps in place right after the keyfile rename, under the same kf lock (nothing in the apply step can fail except its msync); a crash in between is repaired at startup by a strict reindex of that object. Log lines: `KF_BMFIX_SKIP` (WARN; a corrupt bitmap is left for the startup rebuild), `KF_BMFIX_PREPARE_FAILED` (ERROR; the resplit is retried after 5 s), `KF_BMFIX_FAILED` (ERROR; a bitmap msync was unconfirmed, marker kept), `BMFIX-RECOVER` (WARN). Bitmap shard locks are now taken in one canonical order by every multi-bitmap holder, and an older binary ignores the `.bmfix-*` markers. No on-disk format change.

**Bulk windows take bitmap locks canonically.** The bulk-insert window used to open its bitmap writer handles lazily in first-use (schema declaration) order while holding them across prepare; combined with canonical readers and the keyfile-rebuild remap that was a lock-order inversion (deadlock exposure). The window now preopens all bitmap (field, shard) handles in canonical ascending path order before processing records and reopens parked handles in entry order at apply; a TEST_BUILD BMLOCK-ORDER trace pins the order deterministically. If a bitmap file is absent, even an untouched field can materialize an empty file during preopen; normal create-object already creates all bitmap shards.

**Bulk commit flush synced the wrong bitmap file names.** The bulk-chain commit flush spelled bitmap shard paths with a decimal shard id (`%03d`) while every creator and reader spells them hex (`%03x`, via `bm_build_path`), so for shard ids ≥ 10 (any object with `splits ≥ 11`) it fdatasynced a name that does not exist or belongs to a different shard; ENOENT is treated as success, so the coalesced bitmap durability sync was silently skipped for those shards. Crash-window only: dirty bitmap pages still reached disk through the bm cache's own writeback, and startup KFM2 replay re-applies indexed windows. The flush path now delegates to `bm_build_path`. No format change.

**2026.11.1 — acceptance (R6).** Packed layout is the default: new objects are packed and the first start migrates every existing object. `varchar` reaches 4 MiB and `numeric` is an exact decimal — constrained `numeric:P,S` up to P=1000 (S −1000..1000), or bare `numeric` with per-value scale (up to 131 072 integer + 16 383 fractional digits). Compatibility: `numeric:N` means scale 0 for *new* objects (it used to mean scale 2) while migration rewrites existing fields to `numeric:N,2` so stored values are unchanged, and a migrated scale-2 field now renders whole values at their declared scale (`100` → `100.00` — numerically identical; text-comparing clients must normalise). Together with R1–R4, malformed `bool`/`date`/`time`/`uuid`/`ip`/`enum` input and decimals that do not fit are rejected instead of coerced, and aggregates over decimals are exact. Acceptance is pinned by the new daemon-backed cases `test-type-correctness-acceptance`, `test-finance-routes`, `test-predicate-equivalence` and `test-layout-migration-finance-acceptance` (finance-shaped legacy→packed migration compared textually against a pre-migration snapshot).

**BREAKING (R4 — strict scalar grammars).** Malformed non-NULL input on
`bool`/`date`/`datetime`/`datetimems`/`time`/`uuid`/`ipv4`/`ipv6`/`enum`
fields is now rejected with a field-named error on every write route and on
query comparison literals; it previously became a different valid value, zero,
or NULL. Specifically: out-of-calendar or partial dates (`2024-02-30`,
`2024-1-5`, `20240105x`) are errors; date-only datetimes no longer pad to
midnight; out-of-range times no longer encode `00:00:00`; bool accepts only
`1 t tr tru true y ye yes on` / `0 f fa fal fals false n no of off`
(case-insensitive) — `yes` is now **true** (it previously stored false by
first byte), and `trash`/`10` are errors; malformed `uuid`/`ipv4`/`ipv6` are
errors instead of a NULL downgrade or zero-fill; the empty string `""` is an
error for all of these types and for `enum` (it previously stored member 0 /
false / zero bytes); an unknown enum member errors uniformly (previously
member 0 on some routes, and a silent 0-row result as a query literal); a
valid brace-wrapped UUID (`{…}`) is now accepted and exempt from the
computed-update `{` gate. Criteria with invalid comparison literals fail at
compile time with `invalid criteria value` (previously they compiled to
unrelated keys — bool `eq yes` searched the false bucket). Outer ASCII
whitespace (space/tab/newline/CR) is stripped on the new scalar types;
`\v`/`\f` are not whitespace. Stored bytes, layouts, and previously stored
values are unchanged — no migration; only new input is validated. `:default=`
literals are validated at declaration time for the new types, and defaults
re-read at insert time from schemas declared before this change now fail the
insert if the literal is not in the grammar (e.g. `default=yes` on a bool now
applies **true** where it previously applied false).

Aggregates now preserve exact integer and decimal arithmetic through scans,
indexes, parallel merging, grouping, `having`, ordering, and JSON/CSV
output. Integer sums retain every digit beyond int64 and 2⁵³; decimal
results retain declared/display scale, and integer/decimal averages follow
the PostgreSQL 18 result-scale policy (`select_div_scale`: 16 significant
digits, both operands' display scales as floors, ties rounded away from
zero), so an integer `avg` renders 16 fractional digits (`1010.0000000000000000`).
`float`/`double` aggregates print shortest round-trip lexemes (up to 17
digits, e.g. `0.30000000000000004`) instead of the old `%.6f`-trimmed form.
Clients that depend on the previous trimmed decimal output must preserve
the new number lexemes. Timestamp group labels use epoch milliseconds,
and numeric group fields compare numerically in `order_by` and `having`.
An average with no contributing values returns JSON `null` on every route;
an empty group's `min`/`max` now also render `null`, while its `sum` renders
zero at the declared scale; CSV retains its historical `0` cells. Oversized
or NUL-containing group keys (511 bytes per value, 4096 bytes per composite
key) and invalid numeric `having` literals now return explicit errors — the
literal check runs before the operator check, so `regex` on a numeric
having reports the invalid literal. Index `find`/`count` pre-filters decode
`timestamp` keys to epoch-millis text; non-canonical integer literals still
match, and all epoch-ms values sit below 2⁵³ so range pre-filters stay
exact. Packed decimal indexed aggregates agree with scans, varchar extrema
retain their full values, and finite floating-point `count`/`min`/`max`
remain available when an unused sum would overflow. Query memory limits
cover retained rendered number strings and escaped text; exhausting the cap
or hitting an allocation failure on any route returns one error and no
success body — except the bitmap-dictionary deferred collector, which keeps
its documented deadline-style partial result.

Fixed: `group_by` over a non-integer key (varchar, double, decimal, composite)
with more than 256 distinct groups returned the same group several times
with split counts (totals stayed right). The bucket table's resize, the
parallel-merge scatter, and the partition splice hashed the NUL-tagged group
key with a NUL-terminated hash, while lookups hashed it by length, so
buckets were unreachable after the first table doubling. All sites now use
one bucket hash shared with the lookup path.

**`backup` takes the object's exclusive lock.** `backup` used to run under the object's
shared read lock like ordinary reads, so a backup of a live object could capture a
half-finished commit window, a mid-resplit keyfile, a `.bmfix-NNN` bitmap-repair marker
or a half-written `metadata/sequences/<name>` file, and `restore` would copy all of that
back. `backup` now holds the object's `objlock_wrlock` for the whole copy, exactly like
`vacuum`/`truncate`: every request on that object — reads included — waits until the
copy finishes, and `./shard-db stop` waits for a running backup (it is counted in
`in_flight_writes`). This fences the copy against every concurrent operation, so no live
write, resplit, repair marker or `sequence` update can be captured. Backup stays allowed
on a bitmap-disabled object (the `.bmfix-disabled` flag and any markers in `indexes/`
are copied verbatim, and `restore` re-arms the escape until `reindex`); backups taken by
releases before this change were not fenced — if one was taken on a live object, run
`reindex` after restoring it. No wire, CLI, config or on-disk change.

**`backup`/`restore` now cover `files/` and the object's `tokens.conf`.** A backup of an
object is now enough to restore the same object — records, indexes, sequences, stored
files **and access tokens** — into another database later: `backup` also copies the
object's `files/` directory (the `put-file` store) and its `tokens.conf` (the copy is
created with mode `0600` — it holds token secrets; protecting the backup directory
remains the operator's responsibility), and writes a `"files":1` marker into
`object.json`. Behaviour changes: backups are larger and the copy under the object's
exclusive lock grows with the stored-file volume; `restore` replaces live `files/` for
backups carrying the marker only (refusing without `force` when live `files/` is
non-empty) and leaves `files/` untouched for backups taken before this change. On the
JSON protocol a successful `restore` now **adds** the backup's object tokens to the
running token store immediately (no restart) and rewrites the object's `tokens.conf`
from the store, like `add-token`: it adds only tokens that are not already present
(any scope) — an existing token's scope or perm is never changed — and never removes
anything, so a token revoked after the backup returns if the backup contains it, live
tokens absent from the backup are kept, and a full token table (`TOKEN_CAP`) skips the
remaining tokens and logs it. **Security fix:** on the JSON protocol `restore` is now
an object-admin mode — it requires an `rwx` token whose scope covers the object, as
`multi-tenancy.md` has always documented. Previously `restore` was treated as a plain
read-allowed mode, so any token covering the object, even read-only, could run it
(wiping the object with `force:true`); with the token merge it could also have injected
tokens into the auth store. Clients that used `r`/`rw` tokens to restore must switch
to an `rwx` token (they now get `{"error":"auth failed"}`). The legacy text-wire
protocol remains unauthenticated, as before — it never restores tokens (a text-path
restore leaves the object's live `tokens.conf` and the running token set untouched;
use the JSON `restore` to bring tokens back). No wire, CLI or config change; `object.json` gains `"files":1` (older
binaries ignore it).

**Unordered indexed finds fetch only the record batches a page needs.** Small pages over OR/intersection/trigram/prepared-bitmap candidates (and single-leaf finds with joins, `format:"rows"` or a large offset) now fetch 1,024-candidate batches until the page is full instead of fetching every candidate first, and hold one batch of record copies under `QUERY_BUFFER_MB` (halved on overflow). Behaviour changes: a single record larger than `QUERY_BUFFER_MB` now fails the query (raise `QUERY_BUFFER_MB` if such records must be returned), and allocation failures on this path (batch setup, record copies, an error the fetch call returns) and a missing storage handle now fail the query (unterminated response, as for other mid-stream record errors) instead of returning an empty or shorter page. Records the storage layer cannot read during the fetch — or whose lookup buffers cannot be allocated — are still skipped, as before. Order and membership of pages are unchanged; no wire, CLI, config or on-disk change.

**Dependency security updates.** The npm binding's `undici` dependency is bumped to 8.12.4 (Dependabot alerts #36–#44: eight advisories, including TLS certificate-validation and redirect cache-poisoning issues) and the docs toolchain's `certifi` to 2026.10.18 (emSign root CA removal). Neither affects the daemon or on-disk formats.

**Coverity hardening (2026-11 scan).** Decimal addition now rejects operands whose combined limb span exceeds `DEC_MAX_LIMBS_ALLOC` (`DEC_ERR_RANGE`) instead of sizing the result from a truncated 16-bit limb count and writing past it; `dec_pack`/`dec_payload_len` clamp a negative coefficient-digit count. The packed-layout migration allocates its new schema zeroed so an out-of-memory exit never releases an uninitialised schema; bitmap-repair markers are created with `O_EXCL` (no `access`/`open` window); the cursor, streaming-find and weighted-count aggregate `predicate_error` flags use atomic accesses on every path; the JSON bulk-update worker copy initialises `mutation_error`; the join composite-key probe bounds the escape branch by the probe text itself; bulk-update file reads use bounded chunks; and redundant null checks and dead branches flagged by the scan are removed. No wire, CLI, config or on-disk change.

**macOS build and CI hardening.** `bitmap.c` builds on macOS (no `posix_fallocate`; `EUCLEAN` alias), and the bitmap race fixtures now run on every platform (their writer threads overflowed macOS's 512 KB secondary-thread stack). Rebuild transactions record `indexes_may_change` from `begin`. No wire, CLI, config or on-disk change.

## 2026.10.2

**2026.10.2 — real NULL for typed fields, `:not_null` constraint, BTRI
index format, conditional writes.** Typed
fields are now nullable: every record carries a per-record null bitmap
(`1 + ceil(nfields/8)` bytes), explicit JSON `null` stores NULL, an
omitted insert field with no default is NULL, and update semantics are
explicit-null-clears / omitted-carries-forward. `get`/`find` render NULL
as JSON `null`; value predicates never match NULL and their negations
don't either; `exists`/`not_exists` test nullness with per-record,
generation-correct semantics so indexed and unindexed results agree on
mixed-generation data. Raw unquoted JSON `null` operands are rejected by
the criteria parser (quoted `"null"` stays a string).

The B+ tree index format bumps `'BTRH'` → `'BTRI'` (`BT_MAX_VAL_LEN`
512 → 544): indexed fields store one key per record including NULLs —
value keys `[0x00][sortable bytes]`, NULL keys the single byte
`[0x01]` — so ranges stop below the NULL tier, ordered finds place NULL
rows last ASC / first DESC, and keyset cursor tokens carry a per-field
tier array that crosses the NULL boundary without repeating or skipping
rows. The upgrade is a **startup migration**: on first start the daemon
reindexes every indexed object through a strict durability-checked
entry point (an unconfirmed publication fails startup; partially
published shards retry whole), replays any pending KFM2 markers against
the rebuilt indexes, and only then durably stamps completion and
serves. A `'BTRH'` file also refuses per-request as defense-in-depth.
The minimum supported source release stays **2026.09.2**.

Aggregates gain SQL NULL semantics: `sum`/`avg`/`min`/`max` skip NULLs,
`avg` of all-NULL renders `null`, `count(field)` counts non-NULL, and
`group_by` gives NULL its own bucket rendered as bare JSON `null` —
`NULL`, `""`, and the literal `"null"` are three distinct buckets, with
indexed and scan paths byte-identical. Bitmap-indexed fields keep their
documented gap: a bitmap cannot enumerate "no bit set", so NULL groups
and exists/not_exists on bitmap-indexed fields fall back to full scans.
See [typed-records](../concepts/typed-records.md) for the full NULL
semantics.

Typed fields also gain the SQL `NOT NULL` constraint as a `fields.conf`
modifier: `name:type[:...][:not_null|:nullable]`.
On a constrained field every NULL-producing write branch is a request
error — explicit JSON `null` (a `:default=` covers omission only, never
an explicit null), an omitted insert field with no default, and
malformed `uuid`/`ipv4`/`ipv6` sentinels (which would otherwise store
NULL). Single insert/update and criteria-form bulk update reject the
whole request with `field '<name>' is not nullable`; per-record JSON
bulk insert/update skip and count the violating record while peers
commit. Well-formed zeros (`0.0.0.0`, `::`, nil UUID, `0`, `""`) are
values, not NULL, and stay legal. The constraint is strictly per field —
a composite index has no modifier of its own; declare `:not_null` on
each component you want mandatory (composite NULL key semantics are
unchanged). Criteria and aggregates get no shortcut from the flag:
`not_exists` on a `:not_null` field still scans; constant-folding is
documented as possible future work behind a generation-aware guard.

`edit-field` resolves nullability with the same carry convention as
defaults: omission carries the old constraint forward, the explicit
trailing token `:nullable` removes it (the directive itself is never
persisted), default and nullability resolve independently, and the
rewritten line is emitted canonically — exactly one default modifier
then at most one nullability token. Adding `:not_null` to existing data
first runs a read-only, strict, generation-aware, fail-closed scan of
every live record: nonzero NULLs refuse the edit with a count
(`cannot add :not_null to field '<name>': N record(s) have NULL`), and
an unreadable record or invalid live reference refuses it too (the scan
validates each live keyfile reference against its segment record in one
pass and skips nothing). `create-object` and `add-field` accept
`:not_null` freely — added fields are never NULL.

Upgrade restriction: the nullability tokens are trailing-only (a token
anywhere else, or an enum value named like a token, is an invalid field
line on every type — `varchar`/`numeric` previously tolerated trailing
bytes). Before any older root is reinterpreted, a read-only startup
audit refuses roots whose pre-2026.10.2 `fields.conf` files contain
either reserved substring on a non-comment field line — an old enum
value or default literal spelled like the new grammar is ambiguous.
Resolve it with the previous release's supported schema edits (change
the default literal, or rename the enum value with explicit
`allow_rename`, which preserves stored value positions); do not delete
columns or hand-stamp the root. The audit never edits schema bytes; a
clean older root opens and is stamped normally, and the audit runs
again after recovery in case recovery restored older metadata. The
constraint adds no on-disk format change, no index change, no reindex,
no migration — it rides the null bitmap above, and records stay
mixed-generation within v2 (the gate's generation-aware predicate is
what makes that safe — no legacy-format support is added).

2026.10.1 raises the minimum supported source release to **2026.09.2**
and removes the in-binary startup migration. A populated root must carry
2026.09.2 clean-open evidence: such roots open as-is and are re-stamped
to the current version. Populated roots with older evidence refuse with
an upgrade hint instead of migrating — **install 2026.09.2 first, start
it once against the DB_ROOT** (that release rewrites legacy 6-byte
`datetime` fields and rebuilds their indexes), **then upgrade to this
release**. The datetime-migration machinery and the standalone
migration modes remain removed; there is no in-binary migration path.

Field definitions (`fields.conf` lines and the `fields[]` strings of
create-object / add-field / edit-field) are now accepted up to 65,535
bytes, up from an undocumented 510-byte create gate whose companion
loader buffers (512-byte line reader, 255-byte type-portion buffer)
silently dropped or split long fields on every schema reload — long
`enum(...)` value lists were the practical casualty (125 four-char
values = 632 bytes was rejected at create; even ~300-byte lists
corrupted the schema on restart). The cap is enforced identically by
the wire validators and every fields.conf reader/rewriter, so an
accepted schema re-reads faithfully; readers refuse to load or rewrite
a fields.conf containing an over-long line instead of misparsing it.
add-field / edit-field requests containing an over-long spec now fail
with an explicit error instead of silently dropping it. Objects whose
field definitions exceed the old 510-byte limit must not be opened by
older binaries — those truncate the line at load. Related tightening:
a `:default=` literal is capped at the engine's 255-byte default-value
buffer — create-object / add-field / edit-field now reject longer
literals instead of accepting and silently truncating them, and
edit-field refuses a rewrite that would silently drop an over-long
default already on disk (older-binary or hand-edited lines load with a
truncation warning).

Per-shard kf growth is **uncapped**: the documented 16M-per-shard slot
ceiling no longer exists. All growth paths (bulk pre-grow, bulk stage,
and the inline resplits) double a shard's slot capacity at the 75–80 %
load trigger for the life of the object, and inserts never refuse for
capacity — an object grows for as long as the disk holds out, with no
opt-in required (the one transient exception is a bulk-insert shard stage that fails closed while that shard's growth is temporarily impossible — see "Bulk insert stages fail closed when growth is impossible" above). The nightly auto-reshard sweep is now **default on**
(`AUTO_RESHARD_ENABLE=1`; set `0` to disable): it rebalances objects
whose live record count outgrows their splits, keeping shards near the
sweet spot so resplit doublings stay cheap. A new `RESHARD-HINT` log
line fires at most once per recommendation level per daemon start when
a growth event shows the object outgrew its splits (`vacuum
--splits=N` now, or wait for the nightly sweep). Correctness fix
required by the uncapped model: `radix_sort_sizes` now adapts its pass
count to the largest slot index — the old fixed three-pass form
silently mis-sorted once a single shard grew past 16,777,216 slots.
Resplit cost scales with the shard's entry count (~4–5 s at ~25M
entries) — the sizing table + sweep keep shards near the sweet spot.

**Also in 2026.10.2 — conditional writes: computed updates,
object-scope guards, filter trees in `if`, `return_record`.** Single
writes gain four features
(no on-disk format change, no index change, no migration; all wire
changes are additive):

- **Computed updates** on single `update`: a value field may hold
  `{"$incr": <literal>}` (checked add of a signed literal, exact scale
  for `numeric`, overflow/ERANGE/non-finite rejected) or
  `{"$copy": "<sibling>"}` (same type + numeric scale), evaluated from
  the current record under the same lock hold as the CAS check — no
  read-modify-write race. Every rejection is a whole-request error with
  no write. Computed spans outside single `update` reject
  (`computed updates are only valid on update`).
- **Object-scope guards** `if_match` / `if_no_match` on single
  insert/update/delete: the write proceeds only when at least one /
  zero OTHER live records in the same object match the criteria (the
  written record is excluded by exact key bytes). Failure returns
  `condition_not_met` with `guard` and `matched` (0/1 witness).
  Guarded writes hold the shared object lock and reserve the object's
  existing per-shard writer gates through marker replay, the guard
  search, and the commit — readers continue, other writers wait; every
  guard error is fail-closed. Guards reject on bulk modes.
- **`if` filter trees**: write conditions accept the full read grammar —
  nested `{and}/{or}` trees (depth ≤ 16), not just flat AND arrays.
  Behavioral changes, declared and regression-tested: comparisons are
  typed (matching `find`, e.g. `"07"` now matches `int` 7), unknown
  fields and invalid regex patterns reject with `invalid if condition`
  instead of silently never-matching, and `if: []` keeps its vacuous
  pass.
- **`return_record`** opt-in on insert/update/delete: the success
  response carries the committed record (defaults, auto_create/
  auto_update and computed values applied) or the removed record
  (delete). Without the flag all responses are byte-identical to
  previous releases.

Also in this tree: the request builders of `test-cas-tree-if` and
`test-computed-update` moved off raw `snprintf` return-value
accumulation onto the shared clamping `tu_appendf` helper (a CodeQL
finding — the pattern could not have overflowed in practice, but its
safety could not be proven at the call sites).

See [cas.md](../query-protocol/cas.md) for the full semantics and
[concurrency.md](../concepts/concurrency.md) for the writer-reservation
cost model.

## 2026.09.2

Calendar `datetime` storage widens from 6 to 7 bytes (int32 BE `yyyyMMdd` +
3-byte BE seconds-of-day), fixing the silent wrap that stored evening times
(`18:12:16`–`23:59:59`) as early-morning values on insert, read, indexing,
criteria, ordering, and aggregates since the type was introduced. The wire
format is unchanged (`yyyyMMddHHmmss`) and `datetimems` is untouched. On
first start, 2026.09.2 transactionally migrates every populated root in the
`2026.08.2`–`2026.09.1` band: 6-byte datetime objects are rebuilt in place,
their indexes rebuilt, and a `#datetime_7byte` marker appended to
`fields.conf` before the root is stamped. Values already truncated by the
old encoder keep their stored (wrapped) meaning — the migration preserves
what the old bytes represent and cannot restore lost seconds. Stale
`schema.conf` entries (dirs listed but no longer materialized on disk) are
skipped by startup validation and the startup migration rather than
aborting the open. Behavior
change: a populated `2026.08.2` root previously took the
accept-without-rewrite fast path; it now migrates like any other old root.
Pass through 2026.09.2 before the next release, which raises the minimum
supported source version to `2026.09.2` and refuses un-migrated roots.

Aggregate type handling is now explicit and type-correct: zero-valued numeric
fields participate in aggregates and retain real `0` group keys; varchar and
calendar `min`/`max` return textual values; unsupported combinations return
structured errors; and temporal `IN`/`NOT_IN` criteria work for both datetime
precisions. Calendar aggregate output is quoted, and empty textual aggregates
render as `null` (or an empty CSV cell). This is a wire-visible breaking
change for clients that depended on the former numeric-zero fallbacks.

## 2026.09.1

**Per-shard bulk commit pipelines + marker V2 (2026.09).** Indexed bulk
insert/update/delete execute as one deferred request that dispatches **one
pipeline task per touched shard** to the I/O pool — the shards'
pipelines run concurrently. Each task takes that shard's writer gate and
holds it for replay → stage → payload flush → marker publish and
directory sync → finalize → commit barriers → marker clear → terminal
cleanup, never waiting on another gate while holding one (hold-and-wait
freedom; a gate is held only by a running task, so the pool cannot
deadlock). Concurrent requests pipeline across shards, while ordinary
writes wait only for the current pipeline on their target shard. The
per-shard payload/segment syncs and marker-dir fsyncs **coalesce across
concurrent pipelines**: each file's sync runs once per dirty episode and
overlapping syncers skip once a completed sync covered their bytes, so
concurrent requests stop double-flushing each other's dirty pages.
Marker format **V2**: a 16-byte header + one 32-byte `KfMarkerSlot` per
record (exact-size validated, `1 ≤ count ≤ 16384`, worst case 524,304 B) —
the variable-length key/old/new spans are gone (replay re-derives bytes
from the segment records the slots name), removing the V1 write
amplification and the 64 MiB marker-size ceiling that could brick startup
for large-record schemas. V1 markers are refused at replay with a logged
upgrade note (`ENOTSUP`); all writes must be durable before upgrading.
Marker publication is now no-replace (`link`) from a unique temp, with
nonce-bearing final names (`<shard>_batch_<id>_<nonce>_marker.dat`) so
identity is the exact path (`MarkerRef`) — gate replay, startup recovery,
and clears never reconstruct filenames from shard/batch IDs, and a nonce
collision can never overwrite a retained intent. A stream directory-entry
durability hole is closed: `seg_open_file` fsyncs the `data/streams/NNN`
dir when it creates a segment file (pre-existing on main for
single-record writes too). The window index flush now issues btree/trigram
fdatasyncs in parallel (`index_sync_path_set`), and a lost touch-set entry
(OOM) fails the window before its marker can be cleared instead of
silently proceeding. `BULK_COMMIT_WINDOW` now bounds marker size and
replay granularity, not barrier boundaries. New regression tests:
`test-request-flush-batching` (retention, failure semantics, D5 fallback
payloads, gate admission, concurrency, inline/limited-pool) and
`test-marker-v2` (format validation, v1 refusal, gate fail-closed cases).
Since B3a, index and marker-dir durability syncs coalesce **across**
concurrent requests via path-keyed epochs (`src/db/durability_epoch.c`),
not just within one request.

**Bulk commit-chain merge (B3b, 2026.09).** When many parallel bulk
requests collapse onto the same partially filled shards
(`connections × shards` high), each request paid its own full
P/M/K/A/T/clear durability chain while serializing on the per-shard
writer gate. The gate holder now admits up to **four already-queued
same-kind bulk requests** for the same shard and runs one
**owner-preserving commit chain** over all their windows: one merged P
payload sync, one M directory fsync, and one merged I/K/A/T/clear pass
(sorted, deduplicated aggregate sets), while stage, publish, finalize,
outcome fold, and terminal cleanup stay per member through each member's
own request/transaction/shard state — no window moves between requests,
marker identity keeps each member's own nonce, uncontended requests are
unchanged, and mixed-kind or queue-overflow requests serialize normally.
Member cleanup is per-owner; an admitted waiter's task returns only
after the chain has committed and released its shard. New test coverage
in `test-request-flush-batching` (scenarios 13–18: deterministic merge,
mixed-kind non-admission, admission cap, queue-full fallback, merged
P/K failure isolation, per-member hook accounting).

**Bulk-commit throughput + durability closure (2026.09).** Indexed bulk
insert/update/delete now collect the unique (field, idx shard) files a
window touched — btree, trigram, and bitmap alike — and fdatasync each
exactly once per window before the commit-intent marker is cleared
(invariant I1), instead of syncing per (record, field). This removes the
per-record index syncs (the dominant cost on indexed bulk update/delete),
stops trigram per-record syncs in bulk insert, scopes btree syncing to
actually-touched shards (never-touched shards are no longer O_CREAT'd as
empty `.idx` files), and closes a durability gap: bitmap windows in bulk
insert previously cleared the marker with bitmap pages still only in page
cache. The K-phase keyfile barrier is now one whole-mapping `MS_SYNC`
per window instead of one blocking msync per 24-byte slot. KFM2 marker
publication switched from link/unlink to fsync+rename+dir-fsync (same
tri-state contract; safe because the marker gate replays any retained
marker before a new window plans). `stats` / `stats-prom` gained
per-phase durability counters (`commit.windows_total`,
`commit.marker_publish_*`, `commit.segment_sync_us_total`,
`commit.index_sync_*`, `commit.marker_clear_us_total`). Durability fixes:
sequence allocation now persists temp+fdatasync+rename+dir-fsync and fails
closed (`-1`) on write failure — previously a swallowed `fopen("w")`
failure still returned the allocated value — and `sequence reset` takes
the same flock as allocation (no longer racy) and reports failures instead
of silently succeeding. put-file (streaming path) is now atomic
(temp+rename) with checked writes and fsync; both put-file variants and
delete-file fsync the parent directory and report unconfirmed durability
instead of silent success. `BULK_COMMIT_WINDOW` default raised 1024 → 4096
(operator-tunable, `[16, 16384]` unchanged): with batched syncing, larger
windows mainly amortize marker publication costs; shard wrlock hold per
window grows proportionally. New regression tests: `test-commit-phase-metrics`,
`test-bulk-idx-sync-batching`, `test-bulk-idx-types-batching`,
`test-sequence-durability`, `test-file-ops-roundtrip`,
`test-bulk-commit-window-default`.

**Breaking: create-object no longer auto-indexes `bool`/`enum`
fields.** Indexes are now exactly what the request declares — nothing
else. Previously every `bool` / `enum(...)` field not present in
`indexes` got an implicit `IT_BITMAP`: a `name:bitmap` line persisted
into `indexes/index.conf` and `.bm` shard files materialized at create
time. New objects with undeclared bool/enum fields now get no index for
them (`describe-object` reports `"indexes":[]`, no
`indexes/index.conf` on disk). To keep a bitmap, declare it:
`add-index` with the bare field name (promotes via
`idx_should_auto_bitmap`) or `"field:bitmap"` / `"field:bitmap(N)"` in
create-object / add-index. Existing objects are unaffected — their
persisted `index.conf` lines are declarations and keep working
everywhere (CRUD maintenance, reindex, planner). Also in this change:
create-object now accepts explicit `name:bitmap` on `enum` fields
(aligned with `cmd_add_index`, which never restricted the type); 2-byte
enums get the full-domain 65535 cap by default, `bitmap(N)` overrides.
`bench-invoice` / `bench-parallel` disk/write numbers shift slightly
(two never-queried implicit bitmaps per object gone); no bench query
used them.

**Fixed: bitmap-primary streaming finds no longer flush the batch fetch
inline under held kf+bitmap handles.** The legacy executor's IT_BITMAP
branches hold the walked shard's kf reader + bitmap handle across the
emit, and the streaming collector flushed on buffer-full inside that
window — `slotcask_bulk_resolve_and_fetch` re-acquired the same shard's
kf reader on the same thread, a recursive reader that self-deadlocks
under `PREFER_WRITER_NONRECURSIVE` against any queued durability-window
writer (wedging the find and the writer permanently). The bitmap-routed
fallback now uses a deferred collector: per-walk-thread append-only
batches, one blocking bulk fetch per worker after its walk releases the
handles (mirroring the 2026-08-27 chunked-executor invariant for the
no-resume bitmap walk). Candidate batches are bounded by the
`QUERY_BUFFER_MB` per-query budget; on exceed the find returns the
partial result (deadline-style), never a silent drop. All non-bitmap
`btree_dispatch` callers are byte-identical. Regression test:
`test-bitmap-stream-find-flush-gate` (deterministic red on base via the
TEST_BUILD find-flush gate seam).

**Fixed: `.tsan.supp` eliminated — every suppressed finding fixed or
restructured.** The registry UAF is closed structurally: `SlotcaskDb`
lifetime is refcounted (`slotcask_registry_get` takes a reference,
callers release via `slotcask_registry_put`/`SDB_REG_REF`), the table
publishes table+caller references at install, shutdown participates in
the protocol, and drop-object now takes the object's objlock wrlock at
dispatch (its registry invalidate previously ran with no per-object
lock at all). Registry and cache warm paths lazily bind the
thread-local `g_db` from the process instance, so raw threads can use
the low-level APIs without aliasing a garbage lock/cond table.
`slotcask_bulk_lookup_in_kfshard` holds its kf reader across the
segment-verify phase (the 2026-08-21 window contract; was a real
plain-vs-plain race against window T/P steps). Segment byte-18 flag
accesses are uniformly release-store/acquire-load, including the
O_DIRECT scanner's previously plain loads. The `deadlock:bt_acquire`
report never re-fired after the chunked-resumable fetch rework and is
deleted with the documented no-nesting proof. Regression tests:
`test-registry-uaf-invalidate`, `test-drop-object-read-wire`,
`test-bulk-lookup-kf-held-gap`. AGENTS.md/CI gate invocations no
longer reference a suppressions file; any new TSan report fails the
gate and must be root-caused.

**Fixed: window release hooks never fired (per-call staging leak).** The
window coordinator (`bulk_commit_one_kf_window`) never invoked the
`commit_done`/`abort_window` hooks that indexed bulk inserts wired in, so
every successful indexed bulk window leaked its staged index state (bitmap
ops, queued trigram/btree ops, idx-pair keys). The coordinator now routes
exactly one release per staged window, chosen by on-disk truth: no marker
evidence → `abort_window` (including windows whose every record was
policy-rejected — those were never committed even though the batch reports
success); marker durable + success → `commit_done`; marker durable + failed
replay → the new `release_window` (durable recovery is owned by the marker;
gate/startup replay re-derives from disk). A failed `prepare_window` remains
self-cleaning and fires no route; the single-record two-phase adapter now
runs `abort_commit` when `prepare_commit` fails, so that contract holds for
every consumer. Pinned by `test-window-release-routes`.

**Fixed: macOS build.** The (dead) `IdxTouchSet` growth path used
`reallocarray`, which macOS doesn't declare under the build's strict feature
macros; replaced with an overflow-checked `realloc`.

**Changed: CI.** The two planner/cursor test fixtures now seed 205 rows via
one bulk-insert request instead of 2,000 individually-durable inserts
(post-durability-merge, those blew the 180 s per-case watchdog on shared CI
runners); `test-rebuild-recovery` and `test-rebuild-validation` client
budgets are 30 s → 600 s (the fsync-bound vacuum round-trip times out
under `--jobs 2` sanitizer contention on shared runners — exceeded 30 s
under ASan, then 120 s under TSan, while passing locally and in the ASan
leg); the per-case watchdog is runner-configured (600 s
CI, 900 s sanitizer legs) since ASan/TSan plus shared-runner fsync latency
genuinely exceeds 180 s on durability-heavy cases; the sanitizer workflows'
log-scan backstop now runs with `if: always()` and also scans the captured
runner output using strict report signatures only — a finding can no longer
escape behind an unrelated failing step, and benign test names (e.g.
`test-ordered-walk-kfcache-deadlock`) no longer trip it. The macOS CI leg
now builds (portable alloc), which exposed a pre-existing macOS-arm64-only
`test-binary-index` numeric-BETWEEN failure
(docs/plans/2026-08-28-macos-arm64-numeric-between.md) excluded from the PR
gate pending root-cause.

**Fixed: btree↔kfcache lock-order inversion (production deadlock).** The
limit-bound streaming find, composite-key exact scan, aggregate MIN/MAX
batched walk, and varchar-streaming group-by all fetched records via
blocking kf-lock acquires while holding per-shard idx-file rdlocks — the
inverse of the mutation window's `kf wrlock → bt wrlock` ordering. Under a
concurrent indexed write these reads wedged permanently. All four executors
now close their worker-owned iterators before every blocking fetch and
reopen past the last delivered `(value,hash)`; result parity is pinned by
new regression tests (`test-bt-kf-inversion-stream-find`,
`test-stream-find-chunk-resume`).

**Fixed: window-spanning counter stall.** `slotcask_sum_kf_totals` took a
kf reader per shard, so any mid-window commit stalled *every* object-wide
count and find-total hint for the whole window duration. Header counters
are now read via lock-free `pread`; values remain advisory per-shard
pre-or-post pairs (documented in docs/concepts/concurrency.md).

**Hardened:** `slotcask_bulk_fetch_resolved` now validates each resolved
address AND copies the segment bytes under one continuously-held kf reader
(per the 2026-08-21 visibility contract), eliminating a torn-read window
against same-key segment reuse. Callback delivery order is per-shard-grouped;
no consumer depends on global ordering.

Indexed-write crash recovery is now forward-replay-only: the abort-sidecar
mechanism introduced in 2026.08.1 (persist-sidecar-then-roll-back on
post-marker index-apply failure) is removed. All mutations (single and bulk)
publish a KFM2 batch commit-intent marker via `bulk_publish_window_marker_locked`;
recovery always forward-replays a durable marker to completion rather than
inverting it. Upgrading onto this release requires the data directory to
already be in a clean, recovery-complete state — this code does not interpret
a prior release's abort-sidecar files.

## 2026.08.2

Breaking storage boundary: new segments are VARIABLE-only and startup performs
compatibility gating but no conversion or index rebuild. Populated roots must
have clean 2026.08.1 evidence. Migration CLI/JSON/npm surfaces and standalone
`compact` are removed. Use transactional `vacuum` with `compact:true` for a
full rebuild; `slotcask_compact_segs()` alone is not an atomic full-repack.

## 2026.08.1

Automatic version-gated startup migration on both daemon and embedded paths — replaces the standalone `./migrate` binary with a `$DB_ROOT/.version` check that runs a full secondary-index reindex in-process when needed. Also in this release: ACID-hardened writes (atomic indexed writes across crash boundaries, crash-safe object rebuild via `RebuildTxn`, atomic partial updates and index publication), a new opt-in auto-reshard feature, a broad set of concurrency fixes (read-path UAF, btree-cache eviction race, lock-order inversions, cache staleness on rebuild), NQL protocol fixes (quoted literals — breaking change, `--filter` on aggregate, lock-free reads), input-validation hardening across the criteria/NQL parsers and server dispatch, the dead v1 ucache/shard-file engine and `rebuild-kf` removed, and several correctness fixes (JSON-escaped varchar handling across storage/indexing/criteria/cursor/CSV paths, a `get`+`fields` v2 dispatch bug, a `decode_field` stack overflow on long composite fields, a `count` error-swallowing bug), plus writer-preferring per-file cache rwlocks to prevent writer starvation. No on-disk format changes.

Full notes: [`docs/release-notes/2026.08.1.md`](../release-notes/2026.08.1.md).

### Migration

- **New `$DB_ROOT/.version` file** — records which shard-db release last
  completed startup migration against this database. Written atomically
  (temp-file + fsync + rename + directory-fsync) after the migration batch
  completes successfully. Missing `.version` on an empty database triggers
  a bootstrap path (no migration, just stamp). Missing `.version` on a
  non-empty database is treated as an unversioned legacy root; earlier
  releases did not write `.version`, so this release runs its reindex and
  stamps the marker. The documented minimum source release is 2026.07.3,
  but that floor is informational and not enforced in this release.

- **Automatic startup migration on both daemon and embedded paths** —
  `cmd_server()` and `shard_db_open()` both call the shared
  `shard_db_startup_migrate()` before accepting connections or starting
  thread pools. On start, the binary compares `$DB_ROOT/.version` against
  its compiled-in `SHARD_DB_VERSION`. If the disk version is older, the
  binary runs this release's migration batch (full reindex only)
  in-process. If the disk version is newer, startup is refused with a
  clear message (downgrade unsupported). If versions match, startup is a
  fast no-op.

- **One-time full reindex in 2026.08.1's migration batch** — this release
  fixes a bug where JSON-escaped varchar values could build mismatched
  index keys (see the "JSON-escaped varchar values are decoded
  consistently..." fix below). An index shard written by any pre-2026.08.1
  binary may already contain wrong keys on disk. The startup migration
  batch runs `reindex_object_checked` on every object, which re-derives
  every index shard from source-of-truth record data and publishes it
  atomically. This repairs the escaping bug regardless of when or how the
  bad key was originally written.

- **Stale BTRH rejection message updated** — the error message for
  non-current btree formats now points at `./shard-db reindex` (the
  standalone command that still exists) instead of the removed `./migrate`.

- **New `./shard-db version` subcommand** — prints the compiled-in
  `SHARD_DB_VERSION` and `SHARD_DB_MIN_VERSION` without requiring a
  running server or `db.env`. Useful for confirming what's deployed.

- **Embedded mode gains version-gated migration** — `shard_db_open()`
  now calls `shard_db_startup_migrate()` instead of unconditionally
  scanning objects on every open. Embedded mode gains downgrade refusal
  for versioned roots and gets faster (skips the full per-object scan once
  versions match).

### Durability

- **Atomic indexed writes across crash boundaries** — commit-intent marker before index mutation; abort sidecar + inverse diff on post-marker failure. Covers single insert/update/delete and all bulk variants.
- **Crash-safe object rebuild** — `RebuildTxn` (`.preparing → .active → .done`, atomic renames); startup recovery fails closed on ambiguous on-disk state; DB root flock'd during recovery.
- **Atomic single-key partial updates** — closes a race where concurrent partial updates to different fields of the same key could drop a writer's change.
- **Atomic index publication.**
- **Durable write hardening** — keyfile sync failures on single-record writes now propagate instead of being swallowed.

### Concurrency fixes

- Read-path UAF: JSON `get`/`exists`/`count`/`describe-object` and NQL dispatch could race a concurrent rebuild/vacuum freeing the object. Also fixes a warmup-thread UAF, an `enum_values` leak, and a post-delete range-scan regression.
- Warmup thread UAF against concurrent vacuum/rebuild.
- Auto-reshard/auto-vacuum threads now joined before kfcache/slotcask shutdown (were detached, could touch freed state).
- B-tree cache eviction race (use-after-unmap) + 3 memory leaks (`cmd_edit_fields`, `dispatch_json_query`, bulk-insert auto-key buffer).
- kfcache/bitmap-cache lock-order inversion closed.
- kfcache/segcache entries validated by file identity (dev/ino) on every hit, closing a rebuild-rename aliasing race.
- B-tree mutations serialized per path, preventing delete resurrection during bulk-merge rebuilds.
- `btree_bulk_merge` no longer writes a duplicate leaf entry on an exact `(value, hash)` tie.

### New: auto-reshard

Opt-in background thread (`AUTO_RESHARD_ENABLE`, `AUTO_RESHARD_HOUR`, `AUTO_RESHARD_THROTTLE_MS`) that walks every object once per day during the configured hour and grows its shard count to match its live record count. See [configuration.md](../getting-started/configuration.md).

### Query protocol

- **NQL quoted literals** — SQL-style `''`/`""` escaping, `"..."` wrapper delimiter. **Breaking:** an unterminated filter-string literal is now a hard parse error instead of silently truncating.
- **NQL `--filter` flag on aggregate** for filters the positional heuristic misclassified (IN/BETWEEN/parenthesized).
- **NQL reads no longer take a per-object lock** — matches JSON's lock-free read behavior.
- Aggregate top-N streaming path no longer silently ignored `format:"csv"`.
- Per-key CAS on array-form `bulk-update` JSON records.
- `vacuum`/`recount` on a missing or unopenable object now error instead of reporting fake success.

### Input validation hardening

Unknown criteria/aggregate operators, malformed NQL `--limit`/`--offset`/`--order-by`, uppercase `DESC` in aggregate ordering, and missing required fields on `add-index`/`get-file-path`/`bulk-insert`/`bulk-delete`/negative `offset` now return structured errors instead of misbehaving silently.

### Removed

- **Dead v1 ucache/shard-file storage engine** — this binary has only ever
  created v2 (slotcask) objects since 2026.05.5's v1→v2 migration
  requirement; the entire v1 probe-into-slot code path (`ucache_*`,
  `fcache_*`, `ShardHeader`, `zoneA_off`/`zoneB_off` and related shard-file
  layout helpers) was unreachable and has been removed. The `stats`/
  `stats-prom` `ucache` JSON fields and Prometheus metric names are
  retained, permanently reporting zero, so existing dashboards parsing
  those names don't break — see
  [monitoring.md](../operations/monitoring.md) and
  [diagnostics.md](../query-protocol/diagnostics.md).
- **`rebuild-kf` removed** — the command reconstructed kf state by guessing
  from segment-file history, which could repoint a live kf entry to the wrong
  value when two live records shared a hash. PR #273 (`fix/durability-write-ordering`)
  closed the crash ordering that created the defect; the command is no longer
  a safe repair path. A full rebuild (`vacuum` with `compact`/`splits`/streams
  correction, or a field add/edit/remove rebuild) now validates every live kf
  reference before copying; invalid references produce an error and restore the
  pre-rebuild object. Operators who upgraded from an affected build without
  running the 2026.07.1 repair must run the last release containing `rebuild-kf`
  against a backup before upgrading past this release.

### Fixes

- **JSON-escaped varchar values are decoded consistently before storage, indexing,
  and criteria comparison** — partial update and bulk-update paths no longer store
  literal escape bytes or build mismatched index keys. Valid values ending in a
  backslash are parsed correctly. Malformed JSON escapes and decoded `\u0000` are
  now rejected for varchar inserts/updates instead of being accepted as ambiguous
  C-string data; per-record bulk-update JSON skips only the malformed record and
  reports it in `skipped`.
- **Cursor pagination and multi-get CSV export now decode JSON-escaped varchar
  values too** — resuming a cursor whose `order_by` value contained an escaped
  character (e.g. a quote) no longer risks skipping the next record; `get` with
  `"keys"` and `"format":"csv"` no longer leaks raw JSON escape bytes into a
  CSV cell for a varchar value containing a quote.
- **Fixed a regression from the above: `regex`/`not_regex` criteria values
  were being run through the new JSON-unescape step**, but that value is raw
  POSIX-regex source passed to `regcomp`/`regexec`, not JSON string content —
  callers write regex metachars (`\.`, `\+`, ...) with a single literal
  backslash, which isn't a valid JSON escape. This either corrupted the
  pattern or rejected the whole criterion as malformed. `regex`/`not_regex`
  values are now excluded from unescaping, same as `in`/`not_in`.
- **`get` + `fields` returned "Not found" on v2 objects** — the `get`
  dispatch branch for single-key requests with a `fields` projection still
  read through the v1 ucache shard-file layout (`build_shard_path`,
  `fcache_get_read`, `zoneA_off`/`zoneB_off`), which no v2 (slotcask)
  object has ever populated, so every such request failed even when the
  key existed. Auto-key objects hit the same bug through a second path
  (missing key normalization). Fixed with a new `cmd_get_fields` that reads
  through the v2 slotcask registry, shared by both the JSON and NQL
  dispatch paths.
- **`decode_field` stack-buffer overflow on long composite fields** — the
  `field1+field2`-style composite-field decoder concatenated into a fixed
  4096-byte stack buffer with no bounds check; a composite of two `varchar`
  fields whose combined content exceeded 4096 bytes overflowed the stack.
  Also affected criteria matching, `order_by`, and aggregate `group_by` on
  composite/unrecognized fields (not just `get`+`fields` display), since
  `decode_field` backs all of these. Fixed by switching to a
  dynamically-growing heap buffer that never truncates.
- **`count` on a non-indexed criterion silently returned a count instead of
  erroring when the object couldn't be opened** — `cmd_count`'s fallback
  path for the non-indexed case called the legacy v1 `scan_shards`/
  `count_scan_cb` path on `slotcask_registry_get` failure, returning a bare
  (likely 0) integer rather than surfacing the open failure. Now returns
  `{"error":"object not open"}`, matching the standard error pattern for
  object-not-found failures.
- **`bt_cache`/`kfcache`/`segcache`/bitmap-cache per-file rwlocks now
  initialize writer-preferring on glibc/Linux**
  (`PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP`) — a writer blocked on one
  of these per-file locks could previously be starved indefinitely by
  continuous concurrent reader traffic on the same file, since
  default-attribute rwlocks on glibc/NPTL always grant new readers ahead of
  a waiting writer. `objlock.c` (schema mutations, vacuum) is
  unchanged and keeps its current (platform-default, recursion-safe)
  behavior, since its API permits recursive read locks that a nonrecursive
  writer-preferring policy can't support safely. No portable equivalent
  exists on non-glibc platforms (macOS, other Linux libcs); those keep the
  prior platform-default behavior for all four caches, unchanged.

### Upgrade

```bash
./shard-db stop
# replace build/bin/ contents
./shard-db start
```

Startup runs a one-time full reindex if `$DB_ROOT/.version` is older than
2026.08.1, or missing on a non-empty root; a newer `.version` marker is
refused (no downgrades). The standalone `./migrate` binary is no longer
built or shipped — legacy v1 objects still require the historical
2026.05.4 `./migrate` path before this binary can open them.

## 2026.07.3

Coverity hardening (46 true-positive fixes across two triage rounds), aggregate `HAVING` clause OR/nested-tree support (JSON + NQL), an NQL `--join` flag, and a btree-cache concurrency improvement on the cold-miss path. No on-disk format changes. Wire-compatible with 2026.07.2, no `./migrate` required.

Full notes: [`docs/release-notes/2026.07.3.md`](../release-notes/2026.07.3.md).

### Coverity hardening

- **46 true-positive fixes across 9 PRs** — 82 findings from a fresh Coverity scan triaged by module; fixes span stack-buffer overflows, disk-corruption fail-safes (malformed/bitrot on-disk data now rejected/truncated instead of causing OOB reads or infinite loops), null derefs, resource leaks, a data race in stream recovery, dead code from the v1→v2 migration, and misc hardening (unchecked `ftruncate`, unbounded `memcpy`, unlogged accept() errno). Full CID mapping and false-positive/accepted-risk triage in [`docs/coverity-triage-2026-07.md`](../coverity-triage-2026-07.md). No functional or format changes.

### Features

- **Aggregate `HAVING` OR/nested trees** — `having_json` on the JSON protocol previously flattened to AND-only, silently dropping OR/nested conditions that NQL already supported. Both paths now share one tree-aware matcher. Fixes a bug where a plain `count()` aggregate with `having` and no `group_by` bypassed having filtering entirely. Malformed `having` JSON now returns an error instead of silently degrading.

- **NQL `--join` flag** — `find` in NQL now accepts `--join`, built directly as `JoinSpec` C structs. `as` is optional (defaults to remote object name). Fixed two double-free bugs uncovered during implementation.

### Performance

- **btree-cache miss path** — cold-start syscalls (`open`/`mmap`/`munmap`/`close`) no longer serialize behind one global mutex; widens parallel fan-out for cold indexed queries across many shards.

### Fixes

- **npm binding** — `binding.gyp` was missing the seven `query_*.c` translation units from 2026.07.2's `query.c` split, silently building an incomplete Node.js addon (fixed, npm 1.0.9). Since the binding compiles the same sources this release patches, npm is bumped again to **1.0.10** to ship this release's fixes to Node.js consumers.

### Upgrade

```bash
./shard-db stop
# copy new build/bin/ artifacts
./shard-db start
```

No `./migrate` step required — no storage format changes in this release.

## 2026.07.2

Three new field types (`ipv4`, `ipv6`, `datetimems`), `auto_create` preservation across upserts, security hardening (path traversal, varchar overflow, CLI injection, secure random), performance improvements (lock-free hash lookup, IN-list precompute, inline record buffer), and internal refactoring (query.c split, type descriptor table). `./migrate` retained from 2026.07.1 (idempotent); review planned for 2026.08. Wire-compatible with 2026.07.1.

Full notes: [`docs/release-notes/2026.07.2.md`](../release-notes/2026.07.2.md).

### New field types

- **`ipv4`** — raw 4-byte IPv4 address, network byte order. Parsed from dotted-quad string (e.g. `192.168.1.1`). Byte-lexicographic order matches numeric IPv4 order. 4 bytes on disk.

- **`ipv6`** — raw 16-byte IPv6 address, network byte order. Parsed from canonical IPv6 string (e.g. `2001:db8::1`). Byte-lexicographic order matches numeric IPv6 order. 16 bytes on disk.

- **`datetimems`** — millisecond-precision calendar datetime. 8 bytes on disk: int32 date (`yyyyMMdd`) + uint32 ms-of-day. Wire format is the 17-digit string `"yyyyMMddHHmmssfff"`. Supports `:auto_create` and `:auto_update`.

### auto_create preservation

- **auto_create fields** — stamp once on genuine fresh inserts; preserved (not re-stamped) on all subsequent upserts. Previously, every upsert silently reset the create timestamp. Behavior change — existing records with overwritten timestamps retain their values; only new upserts going forward preserve the original.

### Security

- **Object name path traversal** — validates object names at every request entry point; rejects names containing `/`, `\`, leading dot, `..`, control characters, or exceeding 255 bytes. Closes a cross-tenant data-access vector where a tenant-scoped token could pass `object:"../other_tenant/obj"`.

- **Varchar overflow rejection** — over-length varchar values (> configured size) are now rejected with an error on insert, bulk-insert, and CSV/delimited paths instead of being silently truncated.

- **CLI shell injection** — replaced `popen("sh -c ...")` with `posix_spawn` in shard-cli's `run_capture`, closing a command injection vector where user input containing a single quote could break into arbitrary shell execution.

- **Secure random hardening** — replaced per-call `fopen("/dev/urandom")` with `fill_random()` using `getentropy(2)` primary + `/dev/urandom` fallback. All generation sites propagate failure; `gen_uuid4_raw` returns -1 on error instead of silent all-zeros.

### Performance

- **Lock-free `slotcask_lookup_by_hash`** — switches from `kfcache_acquire()` (full table mutex + per-slot rwlock) to `kfcache_acquire_direct()` with per-shard ref for the warm-hit path. Transparent fallback on cold miss.

- **IN-list varchar precompute** — varchar lengths in IN-list criteria are precomputed at compile time instead of re-measured per record.

- **Inline record-ref buffer** — `read_record_ref` avoids malloc/free per record for records that fit in an inline buffer.

### Internal

- **`query.c` split** — the 28K-line monolithic `query.c` is split into 8 per-concern translation units (`query_aggregate.c`, `query_join.c`, `query_plan.c`, `query_find.c`, `query_bulk.c`, `query_maint.c`, `query_schema.c`, `query_internal.h`). Mechanical move, behavior-preserving.

- **Type descriptor table** — `type_desc.c` / `type_desc.h` as single source of truth for field-type facts (name, integer width). Replaces parallel switch statements. `_Static_assert` ensures every `FieldType` enum value has a row.

- **Linker GC sections** — release builds compile with `-ffunction-sections -fdata-sections` and link with `--gc-sections` (Linux) / `-dead_strip` (macOS).

### Fixes

- **Aggregate `group_by` hash-table resize** — `agg_ht_resize` used the wrong hash function for int-keyed buckets, causing duplicate buckets after resize and silent data corruption on large groupings.

- **IN-list uuid/time memory leak** — `free_compiled_criteria` did not free `in_uuid` / `in_time` IN-list arrays.

- **`slotcask_registry_get` single-flight** — prevents redundant concurrent opens of the same shard on startup with parallel requests.

### Upgrade

```bash
./shard-db stop
./migrate          # idempotent — retained from 2026.07.1; review planned for 2026.08
./shard-db start
```

See [Upgrade notes](../release-notes/2026.07.2.md#upgrade-notes) for behavior changes (auto_create preservation, varchar overflow rejection, object name validation).

## 2026.07.1

Compact VARCHAR storage, Natural Query Language (NQL), kf-corruption recovery, and an `add-index`/`remove-index` locking fix. Covers everything merged since 2026.06.3. Full notes: [docs/release-notes/2026.07.1.md](../release-notes/2026.07.1.md). Wire-compatible with 2026.06.3.

### Storage: Compact VARCHAR (run `./migrate`)

- **VARIABLE-format segments** — shard-db now stores typed records as exactly `24 + key_len + value_len` bytes in segment files, with no zero-padding to a fixed slot size. For typical varchar workloads where most field values are short, this can reduce segment file sizes by 50–90%.

- **Trailing-zero trim on every write** — `typed_encode_trim_len()` walks the typed field layout from the end and computes the shortest prefix that fully encodes all non-zero fields. Zero fields at the end are omitted; the decoder fills them back as zero on read. Safe for all field types: zero = empty string (varchar), 0 (int/long/short), 0.0 (double), false (bool), epoch (date/datetime). Happens automatically on every INSERT / UPDATE / bulk-insert after upgrading.

- **`compact` command** — rewrites all existing segment files for an object, applying the trim to every record. Needed to reclaim space from records written by older binary versions.

  ```bash
  # CLI (server must be stopped)
  ./shard-db compact default stories

  # JSON API (server running, requires rwx permission)
  ./shard-db query '{"mode":"compact","dir":"default","object":"stories"}'
  ```

- **`./migrate` runs compact automatically** — Phase 2 of the migrate tool iterates all objects and calls compact on each one. Run once after upgrading:

  ```bash
  ./shard-db stop
  ./migrate          # converts format + compacts all objects
  ./shard-db start
  ```

  Idempotent — safe to re-run if interrupted.

### Features: NQL wire protocol

- **NQL wire protocol** — the server now accepts NQL on the same TCP port as JSON, detected by the first character of the request line: `{` = JSON, `f`/`c`/`a` = NQL (`find`/`count`/`aggregate`). Response framing (`\0\n` terminator, pipelining) is identical.

- **NQL filter grammar** — a recursive-descent parser (`nql.c`) produces the same `CriteriaNode *` tree the JSON engine already uses. Full grammar:
  - `and-expr` / `or-expr` with correct AND > OR precedence; parentheses for grouping.
  - `BETWEEN value AND value` (the disambiguating `and` is consumed by `between`, not the logical combinator).
  - `IN (v1, v2, ...)` / `NOT IN [v1, v2, ...]` with either bracket style.
  - All 38 operators, including symbolic aliases (`=`, `!=`, `>`, `<`, `>=`, `<=`) and keyword aliases (`gt`, `lt`, `gte`, `lte`, `eq`, `neq`).
  - Existence checks: `field exists` / `field not_exists`.
  - String/regex ops: `contains`, `starts`, `ends`, `like`, `regex`, case-insensitive `i`-variants.
  - Length ops: `len_eq`, `len_gt`, `len_lt`, `len_between`, `len_gte`, `len_lte`.
  - Field-vs-field: `eq_field`, `neq_field`, `lt_field`, etc.
  - Values: single-quoted strings, numbers, booleans, bare words.

- **NQL command parser** — dispatches `find`, `count`, `aggregate` with flags:
  - `find`: `--limit N`, `--offset N`, `--fields f1,f2`, `--order-by field[:dir]`, `--format json|rows|csv|dict`, `--auth token`
  - `aggregate`: `--group-by f1,f2`, `--having filter`, `--order-by alias[:dir]`, `--limit N`
  - Auth token via `--auth` for raw-TCP access from non-trusted IPs; CLI uses trusted-localhost.

- **CLI `find` command** — new `./shard-db find <dir> <obj> [filter] [flags]` shortcut. Previously `find` was JSON-only via `./shard-db query '{...}'`.
  - `./shard-db count` and `./shard-db aggregate` retain their existing positional JSON API and gain NQL auto-detection: if the criteria argument contains `(` (aggregate spec) or lacks `[`/`{`, it routes through NQL.

- **NQL reference docs** — full grammar, operator table, normalization rules, TCP usage, and limitations at [`docs/query-protocol/nql.md`](../query-protocol/nql.md).

### Examples

```bash
./shard-db find default users 'age > 25 and status = active' --limit 20
./shard-db find default users 'status in (active,pending)' --fields name,email --format csv
./shard-db count default orders 'total between 100 and 999 and paid = true'
./shard-db aggregate default orders 'status = active' sum(amount),count() \
  --group-by region --having 'count > 10' --order-by sum_amount:desc

# TCP wire (server auto-detects)
echo 'find default users "age > 25" --limit 5' | nc localhost 9199
```

### Internal

- **Compact VARCHAR internals**: `typed_encode_trim_len(ts, buf, full_len)` walks the field table in reverse to find the last non-zero boundary; `schema_trim_fn` is the `SlotcaskTrimFn` adapter. `slotcask_compact(db, trim_fn, ctx)` replays every live record through the trim callback and rewrites segments atomically. `slotcask_compact_kf` rebuilds keyfile pointers after segments are rewritten.
- New `src/db/nql.c` + `src/db/nql.h` — lexer, filter parser, aggregate spec parser, command tokenizer. No engine changes; NQL builds the same `CriteriaNode *` the JSON criteria path does.
- `cmd_count_tree`, `cmd_find_tree`, `cmd_aggregate_tree` — new public wrappers that accept a pre-built `CriteriaNode *` directly, bypassing JSON criteria parsing. `cmd_count_do`, `cmd_find_do`, `cmd_aggregate_do` extracted as static helpers (callers own tree/spec memory; helpers borrow and do not free).
- 9 new unit tests in `src/test/cases/test_nql.c` (nql-simple-filter, nql-find-command, nql-count-command, nql-aggregate-command, nql-and-or, nql-between, nql-in, nql-parse-errors, nql-flags).

### kf corruption recovery

- **compact-kf guard** — `vacuum`/compact's segment-merge path no longer deletes a donor segment file when a record's kf update couldn't be confirmed during migration; previously this left dangling kf pointers to files that no longer existed.
- **`rebuild-kf` command** — repairs already-corrupted kf entries by rescanning all segment files for an object and rebuilding kf slots from what's actually on disk. Idempotent. `./migrate` runs it automatically (phase 2/3, before compact); embedded (npm) clients auto-run it once per `db_root` on first use, also exposed as `shardDb.rebuildKf(dir, object)`.
- **`rebuild_object_v2` (`vacuum --splits`) recovery** — restores `data/` from `.rebuild_legacy_root` on walk failure instead of stranding the object half-migrated; a single corrupt record during the walk is skipped (logged) instead of aborting the whole rebuild.

### add-index / remove-index locking fix

- **Exclusive locking** — `add-index`/`remove-index` now take `objlock_wrlock` instead of the shared `objlock_rdlock`, closing a race where a concurrent insert's on-the-fly index update could land on the same index file mid-rebuild and either get silently discarded or corrupt the B-tree pages being written. Same lock class `vacuum`/`truncate` already use for the identical unlink-and-rebuild pattern. See [Concepts → Concurrency](../concepts/concurrency.md#per-object-rwlock-objlock).

### Fixes

- **`reindex_seg_cb` segfault on compacted objects** — fixed an out-of-bounds read when `add-index`/`reindex` ran against records shorter than `ts->total_size` (i.e. anything written after the compact trim above).
- **`compact` dispatch double-dir path bug**.
- **`recover_one_stream` realloc leak on OOM** during crash-recovery directory scanning.
- **`export-schema`** — removed the unused, unvalidated `version` field from its output.
- **npm packaging** — `nql.c` added to `binding.gyp` (was missing, breaking NQL in embedded builds); npm package version corrected `1.1.2` → `1.0.7`.

### Upgrade

```bash
./shard-db stop
./migrate          # phase 1: convert fixed→variable; phase 2: rebuild-kf + compact
./shard-db start
```

Migration required to reclaim disk space and repair any kf corruption from earlier versions. See [Upgrade notes](../release-notes/2026.07.1.md#upgrade-notes) for the force-rebuild-suspect-indexes step.

## 2026.06.3

Explain query mode, lock-free warm reads, and a reindex spill-file collision fix. No `./migrate` required; wire-compatible with 2026.06.2.

Full notes: [`docs/release-notes/2026.06.3.md`](../release-notes/2026.06.3.md).

### Features

- **Explain mode** — `"explain":true` on any `find`, `count`, or `aggregate` request returns the query plan without executing it. Response includes plan type (`leaf`/`scan`/`intersect`/`union`), source leaves with index type and cardinality estimates, postfilter leaves, order strategy (`index_walk`/`composite`/`sort`/…), and optimization hints (`add_index`, `composite_index`, `add_trigram_index`, `add_bitmap_index`). CLI: `./shard-db explain <dir> <obj> '<criteria>'`. TUI: `e` key in query preview opens formatted explain output.

### Performance

- **Lock-free warm reads** — generation counters on the global cache table let warm reads (cache hits) skip the table lock entirely. Only cold misses and writers take the lock. Reduces contention under high-concurrency, warm-cache workloads.

### Fixes

- **Reindex spill collision** — btree and trigram builders on the same field previously shared one spill directory, causing mutual overwrites during multi-index reindex. Each builder now uses a private `<obj>/tmp/spill/<field>/<type>/` directory. Recommended upgrade if your objects have trigram indexes.

## 2026.06.2

Embedded mode, native Node.js/Bun npm package, and async Promise-based query API. No `./migrate` required; wire-compatible with 2026.06.1.

Full notes: [`docs/release-notes/2026.06.2.md`](../release-notes/2026.06.2.md).

### Features

- **Embedded mode** — link shard-db as a library (`libshard-db.a`) into any C process. `ShardDb *db = shard_db_open(path); shard_db_query(db, json); shard_db_close(db)`. No daemon, TCP, or OpenSSL. Thread-safe; full engine in-process.
- **npm package** — `npm install shard-db`. Native N-API addon for Node.js ≥ 18 and Bun ≥ 1. Prebuilts for linux-x64, linux-arm64, darwin-arm64. `db.query()` returns a `Promise<string>`; `QueryBody` discriminated union covers all modes with TypeScript autocomplete.
- **Log handler callback** — register a C function to receive structured log events from the embedded engine (errors, warnings, slow queries, audit events).

### Fixes

- **C1 cursor tiebreaker** — `small_prefilter_cmp_asc` includes `hash16` as a secondary key; prevents duplicate/skipped results when multiple records share the same order-field value across cursor pages.
- **JSON boolean flags** — `true` (JSON boolean) is now accepted wherever a boolean flag is expected; previously only `1` was accepted.
- **`total` for PRIMARY_LEAF + post-filter** — queries with one indexed leaf and a post-filter sibling now correctly report `total` via the hint KeySet path.
- **JSON-escape varchar field values** — varchar content is now JSON-escaped in all read responses (find/fetch/aggregate/file). Unescaped control characters or quotes in stored strings no longer break response parsing.
- **`g_io_threads` NULL-deref guard + trigram leaf compilation for `find:total`** — fixes a startup crash when the IO thread pool is not initialized, and correctly compiles trigram criteria for `find` queries with `"total":true`.

## 2026.06.1

Query planner overhaul, O_DIRECT I/O series, batch-fetch consolidation, and cursor+total pagination. No `./migrate` required; wire-compatible with 2026.05.8.

### Performance

- **O_DIRECT series** — cache-bypassing pread in full-scan queries (find, count, aggregate), parallel aggregation fan-out, reindex worker streams, startup recovery (`recover_streams`), compact donor scan, and KF shard walks. Single-shot 32 MB fast path (`DB_ODIRECT_BUF_MB`) with adaptive mincore fallback (opens buffered when ≥80% pages resident).
- **Batch-fetch consolidation** — two-phase bulk fetch, IO thread pool migration (`IO_THREADS`, default `4×nproc`), cursor pagination C1 path batch, streaming wfc_worker MIN/MAX batch-fetch. Separates I/O threads from CPU pool to avoid starvation on slow-disk workloads.
- **Bitmap parallel popcount** — `GROUP BY <bitmap_field>` with aggregates (avg/sum/min/max) uses parallel bitmap popcount; slot-level bitmap intersect for criteria.
- **k-way min-heap merge** — cursor pagination (`fetch+sort DESC`) now uses a k-way min-heap across per-shard btree iterators instead of linear scan, enabling stable O(log N)-per-step pagination.

### Features

- **Cursor+total in single request** — `"total":true` alongside `"cursor":{}` in find request returns both the page results and the full match count in one round-trip. Avoids the two-query pattern (cursor + separate count).
- **Composite index improvements** — typed binary encoding, reindex `--composites-only` flag, eq+ORDER BY routing (D1/D2/D3 decision paths).
- **Bitmap IGB+hbm** — `GROUP BY <bitmap_field>, avg/sum/min/max(...)` materializes only the selected aggregates, skipping irrelevant fields via itemized-group-by (IGB) + histogram metadata (hbm).
- **Reindex flags** — new `--composites-only` for rebuilding only composite indexes without full-shard rescan.

### Query planner

Complete rewrite of the criteria-tree planner with decision-table executors, cardinality estimator, and composite-index routing:

- **Decision-table executors (D1/D2/D3)** — indexed composite (field1+field2) queries now route to decision paths optimized for the operator pattern (eq+eq, eq+range, etc.).
- **Broad-filter ordered finds** — `find` with `order_by` on non-indexed field now walks the order-by index to filter early, materializing only matched records rather than buffering all matches before sorting.
- **Range-folding for pagination** — offset + limit translate to btree range bounds when the order-by field is indexed, avoiding the full-buffer sort.
- **Materialization guards** — cancel eager record materialization when the KeySet is much larger than remaining page depth, falling back to lightweight scans.
- **Selectivity guards** — skip expensive multi-index intersection or materialization when a single leaf's cardinality dominates, picking the fastest path.

### Fixes

- **Writer-preferring rwlock** — replaces reader-writer-fairness model to prevent writer starvation on high-read workloads. Writers now take priority once they arrive, so index builds and schema mutations proceed without unbounded delay.
- **Condvar replacing sched_yield()** — batch_buf_collect_hash no longer spins; coordination waits on a condition variable with bounded wake-up latency.
- **Cross-tenant index cache key scoping** — index cache keys now include tenant+object scope to prevent cross-tenant entry collision.
- **Binary-key btree correctness** — btree callbacks now receive correctly-encoded binary keys for composite-index pagination.
- **Help-drain deadlock prevention** — parallel_for help-drain path no longer deadlocks when nested work arrives while finalizing.
- **Bulk_delete null memcpy guard** — bulk_delete no longer memcpy's from NULL when a record has no indexed fields.

### Configuration

New environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `IO_THREADS` | `4×nproc` | Separate I/O thread pool size (distinct from CPU-bound `THREADS` pool). |
| `DB_ODIRECT_BUF_MB` | 32 | O_DIRECT buffer size per worker in MB. Peak RAM ~ `2×DB_ODIRECT_BUF_MB×IO_THREADS`. |
| `WARMUP` | `async` | Startup cache warmth: `async` (detached), `sync` (block), `off` (skip). |
| `AUTO_VACUUM` | 0 | Enable background vacuum thread (0/1). |
| `AUTO_VACUUM_INTERVAL_SEC` | 3600 | Auto-vacuum poll interval in seconds (floor 60). |
| `VACUUM_RECOMMEND_TOMBSTONE_PCT` | 10 | Tombstone ratio threshold for vacuum recommendation. |
| `VACUUM_RECOMMEND_MIN_DELETED` | 1000 | Minimum deleted count before vacuum is recommended. |
| `RANDOM_SEQ_COST_RATIO` | 8 | Planner cost ratio for random vs sequential I/O. Higher prefers full-scan. |

All new variables are optional; defaults apply when unset. Existing configurations continue to work unchanged.

## 2026.05.8

Correctness + perf release. Headline: **4800× speedup** on selective-filter + order_by queries when the matching record's order-key lands late in the sort walk. **Logging framework reshape** (typed `LOG_*` macros, new `<date>-audit.log`, structured `subsystem` field — operators with log-parsing regexes need to update). **Unknown-field queries error loudly** instead of silently returning empty results. No `./migrate` required, wire-compatible with 2026.05.7.x.

Full notes: [`docs/release-notes/2026.05.8.md`](../release-notes/2026.05.8.md). Highlights:

- **`find criteria + order_by`** with selective prefilter no longer walks the full order_by btree. New small-prefilter shortcut (K ≤ 1000 → fetch + in-memory sort) plus unified `pick_index_for_leaf` at plan time. Worst case `eq username order_by age desc limit 10`: **1737 ms → 0.36 ms**.
- **Unknown-field validation** at the entry of `cmd_count`/`cmd_find`/`cmd_aggregate`. Composite-field sub-names validated too. Returns `{"error":"unknown field 'X' in criteria"}` in microseconds instead of `[]` after a 38-second scan.
- **`cmd_drop_object`** 17-33 ms during warmup (was 3-20 s) — fixed `g_reg_lock`-held-across-`slotcask_open` contention.
- **`cmd_bulk_insert` SIGBUS on page-aligned payloads** fixed; server path no longer routes through memfd+mmap.
- **Warmup drives slotcask registry + kfcache via cache APIs** so first user query is genuinely warm.
- **Bitmap cardinality probe** before materializing ordered-find prefilter — skips ~37 s of doomed materialization on broad bitmap criteria.
- **`pick_index_for_leaf` unifies index dispatch** at plan time, no runtime cross-index cascade. Closes silent-empty bugs on sub-3-char trigram and bitmap-with-tiered-KeySet.
- **Logging framework**: typed `LOG_INFO/WARN/ERROR/DEBUG/AUDIT`, new `<date>-audit.log`, structured subsystem field. Log line shape changed — see operator notes.
- **`KF_RESPLIT`** demoted from raw stderr to `LOG_INFO(LOG_SUB_SLOTCASK,...)`.
- **`docs/operations/bulk-loading.md`** new cookbook with the R-crossover rule (R = N/200K, load-then-index for R ≥ 20). New `SHARD_BENCH_DROP_INDEXES_FIRST=1` knob in `bench-queries` to A/B the seed pattern.
- **Bulk-insert/delete index-drift safety net**: `LOG_ERROR("index.conf drift...")` if it ever fires. Audit confirmed unreachable today; future-proofed.
- **`bench-cache-pollution`** reproducer added. 25M scale: noise band (working set fits in RAM). Re-trigger at full-HN scale.

### Operator migration notes

- Log-parsing scripts that match `\[ERROR\]` etc. need to switch to `^[\d-]+ [\d:]+ ERROR \[`. New shape: `2026-05-25 14:33:21 ERROR [subsystem] body`.
- New `<date>-audit.log` file in `LOG_DIR`. Add to log shipping if you forward shard-db logs externally. Bypasses `LOG_LEVEL`.
- If seeding > 4 M records on a fresh object: drop indexes → bulk-insert → multi-field `add-index` (plural) is dramatically faster than inserting into pre-existing indexes. See [`docs/operations/bulk-loading.md`](../operations/bulk-loading.md). Don't loop singular `add-index` per field — that's N full scans.

## 2026.05.7.1

Patch release on the 2026.05.7 line. Headline is a **critical correctness fix in `cmd_find`** that returned `[]` non-deterministically on indexed queries served by a busy daemon. Bundled with **edit-field polish**, **add-field computed-defaults backfill**, and **startup warmup**.

Wire format and on-disk format unchanged. No `./migrate` required.

### Bug fixes

- **`cmd_find` stale `g_out` on reused pool workers (#64).** `stream_find_cb` and `cursor_find_cb` wrote to the thread-local `g_out` left in the worker by a previous request, so OUT() reached a closed fd and the current client got `[]` even though records matched. Non-deterministic — fresh workers worked; reused workers silently dropped output. Forced `g_out = sc->parent_out` unconditionally at every callback entry. `CursorFindCtx` gains a `parent_out` field. Surfaced via the HN explorer at 789K rows.
- **`FT_TIMESTAMP` missing from `compile_one` switch (#64).** Every typed kind had a case except FT_TIMESTAMP (added in 2026.05.6). `cc->i1` stayed at the memset-zero default → `time eq X` matched 0 rows, `time gte X` matched ALL rows (filter silently ignored), AND-intersect with a timestamp sibling collapsed to 0. `count` was unaffected because it goes through `encode_criterion_value` (config.c) which DID handle FT_TIMESTAMP. Anything that runs `criteria_match_tree` (find, aggregate post-filter, AND-intersect) was wrong. Fixed by adding `case FT_TIMESTAMP:` next to `case FT_LONG:` (same int64 BE encoding) in both the scalar and IN-list switches.
- **`add-field` slot-write latent bug (#67).** When the new field happened to fit within 8-byte slot-size padding, `slot_changed` was 0 and the rebuild walk took the verbatim re-insert path that wrote only the OLD value length — the new field bytes were silently never written for existing records. Now `slot_changed = (size changed) || (n_added > 0)`. Existing `add-field` benches in the slot-padding regime measured "add-field that silently skipped writing the new field"; re-bench.
- **macOS build fix for warmup (#69).** `posix_fadvise` is Linux-only; gated behind `#ifdef __linux__`. The explicit 4 KB `read(2)` after the fadvise is what actually pages the file in, so the macOS path keeps the synchronous priming intact and just skips the async read-ahead hint.

### Features

- **`edit-field` polish (#65).** Default-modifier carry-through: omitting `:default=…` / `:auto_create` / `:auto_update` preserves the modifier from the old `fields.conf` line. Smart reindex: only rebuilds indexes whose referenced fields actually changed encoding (response carries `indexes_rebuilt` + `indexes_skipped`). `dry_run` flag: validation + pre-flight scan with no writes, returns `{"status":"ok","dry_run":true,"would_rebuild":bool}`.
- **`add-field` computed-defaults backfill (#67).** Parser now accepts `:default=<literal>` / `:default=seq(<name>)` / `:default=uuid()` / `:default=random(N)` on both `add-field` and `edit-field` (was rejecting most spec forms outright). Backfill during rebuild: literal stamped on every existing record; seq pre-reserves a range and assigns sequentially; uuid generates UUIDv4 per record; random reads `getrandom` bytes per record. `:auto_create` / `:auto_update` are inert during backfill (they only fire at insert/update). Also closes the documented "no way to *change* a default via edit-field" gap from #65 — same parser fix applies to both code paths.
- **Startup warmup (#68).** New env knob `WARMUP=async|sync|off` (default `async`). On startup, a detached thread walks every `(dir, object)` and primes the OS page cache for every `.kf` + `.idx` + `.bm` + `.tg` file. Stream segment files (`.dat`) are deliberately NOT warmed — they can be GBs each and warming them all would evict the smaller, hotter index pages. Restart-while-explorer-running goes from ~15 s cold-render to instant.

### Tests

- `test_find_timestamp_criteria` (new, 31 assertions) — covers FT_TIMESTAMP scalar + IN + AND-intersect + count parity.
- `test_edit_field_polish` (new, 26 assertions) — default carryover, auto_create / auto_update carryover, smart reindex, dry_run.
- `test_add_field_computed_defaults` (new, 34 assertions) — DK_LITERAL / DK_SEQ / DK_UUID / DK_RANDOM backfill + edit-field default change + random-too-big rejection.
- `test_auto_key_multi` (new, 29 assertions) — regression coverage for `parse_multi_key` on `auto_key=uuid|seq` objects (#66).

Full suite: **3603 / 3603 across 89 cases.**

## 2026.05.7

Feature release bundling **three new index types**, a **bounded query concurrency cap**, a **filter-first planner for `find + order_by`** (194× wins on zero-match selective queries surfaced by real-app testing), and a **CPD-driven dedup sweep**.

### Index types

- **Bitmap index** (PR #56). Default for `bool` and `enum` fields; opt-in via `field:bitmap` / `field:bitmap(N)` for low-cardinality varchar. Dense one-bit-per-slot layout at `<obj>/indexes/<field>/<NNN>.bm`, 1:1 with data shards. Popcount fast paths for `eq` / `in` / `neq` / `not_in`; dict-scan for every other op. Default cap 256 distinct values per (shard, field), override up to 65535.
- **Enum field type** (PR #57). New typed field `field:enum(a,b,c,...)`. Width-adaptive storage (1 byte for ≤256 values, 2 bytes for >256). Auto-promote to bitmap index. Strict create-object default — unknown values rejected at insert (PR #58).
- **Trigram index** (PR #60). New opt-in `field:trigram` on varchar for substring search (`contains` / `i_contains`). Extracts distinct 3-byte lowercased trigrams per record into `<obj>/indexes/<field>/<NNN>.tg` (BTRH btree format — shares cache + tooling with `.idx`). Queries intersect per-trigram posting lists rarest-first, then per-record verify the substring. **Planner heuristic**: when a field has both btree AND trigram, short patterns (< 6 chars) use btree-leaf scan (faster on common substrings), long patterns use trigram (faster on selective queries). Field-only trigram (no btree) uses trigram regardless of pattern length.
- **Bounded-memory index build pipeline.** External-merge sort with per-worker spill files + k-way merge feeds streaming `bt_stream_build_*` into the final btree. Per-output-shard memory stays at a few MB regardless of input size — verified at 25M records (was OOMing pre-fix). Same pipeline powers btree and trigram builds; bitmap builds write directly into mmap'd `.bm` files (no accumulation needed).

### Bounded query concurrency

- **New `MAX_CONCURRENT_QUERIES` knob** (PR #61). Hard cap on simultaneously-running queries via sem_trywait semaphore at dispatch entry; cleanup-attribute release on any exit path. Default `0` = auto = `max(4, min(nproc, 32))`. Exceeded → immediate `{"error":"server at capacity","max_concurrent_queries":N}` so clients retry without holding the TCP thread.
- **Worst-case query-buffer RAM is now predictable**: `MAX_CONCURRENT_QUERIES × QUERY_BUFFER_MB`. Pair with cgroup / systemd `MemoryMax` as the final OS-level guard.
- **`QUERY_BUFFER_MB` default lowered 500 → 256.** Auto-tune still kicks in but now divides the process-wide query budget (min 25% RAM, 4 GB ceiling) by the resolved slot count instead of letting a single query grab all of it.

### Filter-first planner for `find + order_by` (PR #63)

- New `build_keyset_from_plan` dispatcher wraps all existing KeySet builders (trigram, bitmap, btree-leaf, AND-intersect, OR-union) behind one entry point. `cursor_find_cb` gains a `prefilter_ks` field — skips fetch + criteria_match for entries not in the KeySet.
- Applies to both the cursor pagination path and the non-cursor ordered-walk fast path. Threshold `ORDERED_FIND_KEYSET_MAX = 100K`; broader filters fall back to legacy walk-ordered.
- Closes the regression where `find icontains 'kubernetes' order_by time desc limit 25` over 789K comments took 14 seconds (planner walked the entire `time` btree to confirm 0 matches). Now **73 ms warm** — **194× faster**. Discovered via the HN explorer showcase exercising real query shapes that the bench-queries suite didn't compose.
- Empty-KeySet short-circuit emit-fix: previously emitted `[]` after the caller already emitted `[`, producing malformed `[[]`. Fixed to emit envelope-close only.

### Code quality

- **CPD-driven dedup sweep** (PR #59, PR #62). Consolidated benchmark utilities (`bench_du_bytes` / `bench_fmt_bytes`), `storage.c` bucket-dispatch (3 callers → 1 helper), `query.c` aggregate min/max via KeySet (2 callers → 1 helper). 130 LOC removed, no behavior change.
- **CodeQL #94 snprintf safety fix** (PR #61). Test bulk-insert builder no longer uses the `off += snprintf(buf+off, cap-off, ...)` antipattern that can drive `off` past `cap` on truncation.

### Migration

Wire-format and on-disk format unchanged from 2026.05.5 / 2026.05.6. **No `./migrate` required.** Existing objects continue to work; opt into the new index types via `add-index` on the fields where it makes sense.

Test coverage: **85 cases / 3483 assertions, 0 failures.**

Full notes: [release-notes/2026.05.7.md](../release-notes/2026.05.7.md).

## 2026.05.6

Hotfix release for two latent JSON-escape bugs in the typed-record
path plus a new `timestamp` field type. HN comment text caught
both escape bugs on the first real load while building the public
showcase; the `timestamp` type was a community draft from
2026-04-30 that paired cleanly with the same release.

- **Decode side (escape).** `decode_field_to_buf` and
  `buf_field_value` no longer emit raw varchar bytes inside JSON
  quotes — both route through a new `json_escape_into()` helper
  that does RFC 8259-compliant escaping. Pre-fix, stored
  newlines / quotes / backslashes corrupted the response stream
  mid-object.
- **Encode side (unescape).** `typed_encode` and
  `typed_encode_defaults` now route FT_VARCHAR string values
  through the pre-existing `json_unescape_string()` helper, so
  wire-form escapes (`\"`, `\n`, `\\`, `\uXXXX`…) become their
  intended byte sequences in storage. Pre-fix, `"a\"b"` on the
  wire was stored as the four literal bytes `a\"b`. CSV path is
  untouched (raw bytes are correct for CSV).
- **Outer-buffer sizing.** `typed_decode` and
  `typed_decode_stream` switched both the per-field decode buffer
  AND the outer record-JSON buffer from flat heuristics to
  per-field-type sizing. Pre-fix the outer buffer (`nfields *
  300`) silently truncated mid-value on records with multi-KB
  varchar content (e.g. HN comments); `SB_APPEND` fails closed
  rather than loud, so corruption was invisible from the wire.
- **New: `timestamp` field type.** 8 bytes, signed int64 BE,
  semantic Unix epoch milliseconds. Storage / comparison / index
  key identical to `FT_LONG`; the type adds `:auto_create` and
  `:auto_update` generators that emit
  `clock_gettime(CLOCK_REALTIME)` in ms. Distinct from
  `datetime` (calendar-packed, can't represent pre-1970 / post-9999)
  and `long` (no time-source defaults).
- Regression tests: `test-json-escape` (19 assertions) and
  `test-timestamp` (14 assertions).

Wire format unchanged. On-disk schema unchanged. No `./migrate`.
Existing varchar records that contain JSON metacharacters remain
on disk in their pre-fix shape; re-ingest if you need clean data.

Test coverage: **81 cases / 3091 assertions, 0 failures.**

Full notes: [release-notes/2026.05.6.md](../release-notes/2026.05.6.md).

## 2026.05.5

Breaking-cleanup release. Legacy v1 (probe-into-slot) storage engine
removed entirely; slotcask is the only supported layout. B+ tree
on-disk sort order also changes to `(value, hash)` (magic `'BTRH'`),
closing a silent-no-op bug in `btree_delete` on duplicate-value
clusters and restoring O(log N) deletes. `./migrate` rebuilds btrees
on first start after upgrade — idempotent, reindex-only, no data-shard
work.

- **v1 storage engine removed.** Every Zone A / Zone B code path,
  the `SHARD_ALLOW_V1_CREATE` test opt-in, the v1 text counts file,
  and the `addr_from_hash` / `compute_addr` helpers are gone. `Schema`
  + `SlotcaskSchemaInfo` lose their `storage_version` fields. The
  `storage_version` slot in `schema.conf` is preserved on disk for
  forward compatibility, and the daemon refuses any value other than
  `2` at load with an error pointing operators at the 2026.05.4
  migrate path.
- **B+ tree (value, hash) sort.** Indexed btrees now order entries by
  `(value, hash)` lexicographically. Internal pages carry the
  separator's hash alongside its value so descent routes directly to
  the unique leaf holding the target tuple. Replaces the pre-2026.05.5
  fallback that walked the entire leaf chain whenever the cluster
  spanned multiple leaves — and silently no-op'd when the entry sat
  on a leaf the walk had already crossed. Magic rolls `'BTRG'` →
  `'BTRH'`; existing btrees must be rebuilt via `./migrate`.
- **`./migrate` reinstated** as the BTRH reindex orchestrator. Reads
  `db.env`, starts the daemon, runs `./shard-db reindex`, stops the
  daemon. Idempotent — running on an already-BTRH install just
  rewrites btrees in their current format. Operators upgrading from
  a pre-2026.05.5 install with v1 objects must still install 2026.05.4
  first and run that release's `./migrate` to convert v1 → slotcask,
  then upgrade.
- **edit-field shipped** — same-type schema mutations
  (`varchar:N` width change, `numeric:P,S` precision/scale within
  ranges, `default=` updates). Cross-type transforms remain refused.
  See [Schema mutations](../query-protocol/schema-mutations.md).
- **auto-key shipped** — `"auto_key":"uuid"` or
  `"auto_key":"seq(<name>)"` at `create-object` makes the server
  generate keys on inserts that omit the `key` field. Provided keys
  go through upsert as before; CAS modifiers respected.
- **Slotcask CRUD write paths optimised.** Four wins land together
  in PR #46 — measured on 10M-record real-disk workloads:
  - Single `slotcask_update` / `slotcask_delete` collapse their
    redundant double kf-wrlock cycle (test-only entry points; the
    production paths already had the single-cycle pattern).
  - Bulk-upsert Phase 5 tombstones now sort by `(sid, fid)` and walk
    in runs under one segcache rdlock per file, mirroring
    bulk-delete's Phase 3 batching.
  - Every CRUD pre_commit (`v2_update`, `v2_delete`,
    `v2_bulk_upd_pre_commit_bulk`) dispatches per-indexed-field
    delete+write via `parallel_for + update_idx_fn` (promoted from
    storage.c-static to a shared index.c helper).
  - Index-key extraction in pre_commits uses a no-alloc arena
    (`build_index_key_from_record_into`) instead of `2 × nidx`
    mallocs per record. Jumbo varchar indexes (>4096 B) fall back
    to malloc.

  Bench deltas vs main HEAD on real disk: BULK INSERT JSON +33%,
  CSV +45%; single UPDATE/DELETE p50 ~2.6× faster; bulk
  UPDATE/DELETE 3–20× faster; parallel UPDATE 2.7× faster. Tombstone
  contract unchanged; no semantics change.
- Test coverage: 79 cases / 3058 assertions including a new
  `test-btree-value-hash-sort` covering insert/delete/bulk-merge/split
  invariants for the new sort order. ~12 000 lines of v1 dispatch +
  fallback code retired.

Full notes: [release-notes/2026.05.5.md](../release-notes/2026.05.5.md).

## 2026.05.4

Query performance, concurrency-safety, **and macOS support**. No protocol changes, no schema changes, no migration step — drop in the new binaries and restart.

### macOS (Apple Silicon) now supported

Linux-isms swapped for portable equivalents:

- `epoll_create1`/`epoll_wait` → `poll()` in the server accept loop (`src/db/server.c`). Single listen fd; no `epoll` selectivity to lose.
- `memfd_create` + `/proc/self/fd/N` in `cmd_bulk_insert_string` guarded by `#ifdef __linux__`; macOS uses the existing `/tmp` fallback (same code path that already covered `memfd_create` failure on Linux).
- `<linux/limits.h>` → `<limits.h>` + `<sys/param.h>` for `PATH_MAX` in 3 files.
- `-lncursesw` → `-lncurses` on Darwin in `build.sh` (macOS's bundled ncurses is built with wide-char baked in, no `-w` suffix).
- CI: new `macos-latest` runner added to `.github/workflows/ci.yml` matrix; full 77-case suite runs on Apple Silicon too. Artifact `shard-db-macos-arm64.tar.gz` joins the existing `linux-x86_64` + `linux-arm64` tarballs.

Pre-existing Darwin work (`#ifdef __APPLE__` for `funopen` vs `fopencookie` in TLS, `mremap` fall-back to munmap+mmap in btree, `sync_file_range` already gated to Linux in storage) all stayed as-is and works.

### Query performance — five fast-path landings

### Query performance — five fast-path landings

Headline cold-bench movements at 25M users (post `sync && drop_caches`):

| Query shape | Before | After | Speedup |
|---|---|---|---|
| `sum X` single-spec, indexed numeric (int/long/short/numeric/date) | ~2 s each | ~200 ms each | **~10×** |
| `group by username, count limit 10` (high-card varchar idx) | 5.6 s | **3.6 ms** | **~1570×** |
| `group by email, sum(balance) limit 10` (varchar idx + indexed numeric agg) | 7.5 s | **4.1 ms** | **~1800×** |
| First cold full-scan `count starts bio 'Software'` (non-idx varchar) | 1.3 s | ~800 ms | ~1.6× |
| `agg WHERE active=false (count+avg)` | 2.7 s | 1.1 s | ~2.5× |

Implementation: five PRs (#33-#36 plus the perf branch in this release):

- **Leaf-only walker for single-spec SUM/AVG.** New `btree_walk_all_values` in btree.c — a tight forward leaf-chain walk that bypasses `BtRangeIter`'s per-entry overhead (no hash memcpy, no bound check, no yield-buffer copy). Per-entry CPU drops from ~145 ns to ~50 ns. Routed from `agg_single_shard_worker` for SUM/AVG; MIN/MAX keep the iter path (they short-circuit on the first leaf entry anyway).

- **`MADV_SEQUENTIAL` on btree leaf walks.** The per-btree mmap is set to `MADV_RANDOM` at acquire time (correct for point lookups; suppresses readahead). Sum/avg full walks under that hint page-fault 4 KB at a time. `MADV_SEQUENTIAL` for the walk duration coalesces into 128 KB+ readahead I/Os; restored to `MADV_RANDOM` at all exit paths so concurrent point lookups keep their no-wasted-readahead behaviour. `POSIX_FADV_WILLNEED` was tried first and didn't move cold sums — async prefetch races the walk's faults.

- **`MADV_SEQUENTIAL` on slotcask kf during full-shard walks.** Same pattern applied to the kf walk that drives every PRIMARY_NONE full-scan query (`find/count/aggregate` with non-indexed criteria, regex bio, field-vs-field). The matching extension to seg files was tried and reverted — the shared-segment files plus `MADV_SEQUENTIAL`'s "free after use" semantic caused cross-query cache eviction that regressed unrelated queries.

- **Streaming k-way merge for varchar `group_by` + count + limit.** The IGB fast path builds a full N-bucket hash table even when `limit=10`. New path walks each idx_shard's btree leaves via `BtRangeIter`, runs a k-way merge to dedup the same varchar across shards (idx_shards are hash16-routed, so the same value can land in multiple shards), emits `(key, count)` directly into `ctx.ht`, stops at `limit`. Gates strictly on single varchar group_by + COUNT-only + finite limit + no criteria / having / order_by.

- **Streaming-distinct extended to SUM/AVG/MIN/MAX.** Same k-way merge, plus a per-emit `VSStaged` slot that aggregates SUM/AVG/MIN/MAX values via `slotcask_lookup_by_hash` of each contributing record's hash16. Gates on indexed non-varchar agg field; per-run cap (16384 records) aborts cleanly to IGB on low-cardinality data so ctx.ht stays untouched.

### Concurrency audit — TSan + ASan clean (full suite)

Triggered by a TSan flake on PR #35's CI. We did a systematic pass under both sanitizers across all 76 test cases.

**Real bugs fixed:**

- **`parallel_for` help-drain race.** Caller's nested-path acquire-read of `remaining` could see 0 and proceed to `pthread_mutex_destroy` while the last worker was still between `fetch_sub` and the post-broadcast unlock. Real crash potential under nested parallel calls. Added `_Atomic int finishing` to `PoolGroup` — workers bump before fetch_sub, decrement after the broadcast; caller waits for both `remaining==0` AND `finishing==0` before destroying. `sched_yield` spin; window is microseconds.

- **`objlock.c` fast-path probe race.** The lockless probe of `(used, name)` raced with the slow-path install. In theory this could allow two threads to install entries for the same object in different slots — and then a concurrent vacuum/rebuild + insert might end up using different rwlocks for the same object → data corruption. Made `used` `_Atomic` with release-store after `strncpy`; acquire-load in fast path guarantees `strcmp` sees a coherent name snapshot.

- **Memory leak in parallel aggregate paths.** `parallel_agg_scan_shards_v2`, `parallel_indexed_agg`, and `parallel_agg_scan_shards` called `agg_ctx_merge` per worker but never freed the per-worker arenas. ASan flagged 12 MB+ leak per `group by X count+avg(Y)` query at 25M. Added `agg_ctx_free_local` after each merge.

**Stop flags and stats counters made atomic** (benign data races, now silent under TSan): `g_log_running`, `server_running`, `active_threads`, `in_flight_writes`, `g_scan_stop`, `QueryDeadline.timed_out`, `CountCtx.dl_counter`, `JoinBtHit.found`, `parallel_for`'s `SUBMIT_CHUNK` init-once. Two test-only races also fixed.

**`localtime` → `localtime_r`** in config.c and query.c — libc's non-reentrant `localtime` returned a shared static buffer, racing across concurrent log calls. Logged-timestamp-only impact, but cleared the warning.

**Suppressions for known-correct-under-C11-but-TSan-blind patterns.** Two `.tsan.supp` entries: the `bt_acquire / segcache_acquire / kfcache_acquire` verify-retry lock-order false positive (release happens between acquires; TSan tracks cycles without modeling unlocks), and the `seg_record_emit / seg_rec_*` byte-level races where the byte-18 flag is the release-store/acquire-load synchronisation point for the full record (C11 guarantees coherency after observing `flag==1`; TSan tracks each byte independently). Both documented inline in `.tsan.supp`. The `slotcask_registry_invalidate` use-after-free is suppressed and tracked as a backlog item (needs SlotcaskDb refcounting; in practice the invalidate only fires from drop-object during quiet periods).

**ASan suppression** (`.lsan.supp`): match_criterion's thread-local `regex_t` cache leaks ~8 KB total at process exit (one per pool worker). Future fix is `pthread_key_create` destructor.

### Multi-field int group_by — silent bucket collisions fixed

PR #32 shipped an integer-hash fast path for `group_by` on int/long/short/numeric/date fields. A multi-field full-scan path had three compounding bugs:

- `typed_field_to_raw` emitted 0 bytes when `v==0` for INT/LONG/SHORT/NUMERIC/DATE → zero values silently collapsed in the raw key, so e.g. `(a=0,b=5)` and `(a=5,b=0)` hashed identically.
- 16-byte inline raw_key cap silently dropped trailing fields when ngroups summed to >16 B → `(1,1,1)` and `(1,1,2)` could collide on 3-long groupings.
- `agg_ctx_clone_shared` didn't propagate `use_int_keys` to parallel workers, so the integer fast path was effectively unused under parallel scan.
- `agg_scan_cb`'s stack `gbuf` wasn't NUL-initialised, so prior-record bytes leaked into the next record's group_vals on the string fallback path when `typed_field_to_buf_raw` returned 0 for v=0.

Fix: `typed_field_to_raw` now always emits the full natural byte width; `AGG_INT_KEY_CAP` bumped to 32 bytes; `cmd_aggregate` gates `use_int_keys` on total width fitting the cap; `agg_ctx_clone_shared` propagates the flag; `gbuf[i][0]` NUL-init'd before each decode. Pinned in `test_agg_int_groupby_multi`.

### FT_TIME parser — strict validation

The `time` field encode + criterion parse both blindly indexed `val[0..7]` without validating that positions 2/5 were `:`, that the digit positions held digits, or that hh/mm/ss were in range. Garbage input silently encoded to incorrect seconds-of-day. Now both paths require all eight chars to be well-formed `HH:MM:SS`; malformed encodes 0, matching the FT_UUID convention. Pinned in `test_config_encode`.

### `-march=native` is now opt-in via `BUILD_MARCH`

Previous release builds hard-coded `-march=native`, tying any CI-shipped binary to the build host's microarchitecture. Default release is now `-O2 -flto=auto` (portable across x86-64 + ARM64). Self-built deployments opt in:

```bash
./build.sh                          # portable (default)
BUILD_MARCH=native ./build.sh       # self-built, full local codegen
BUILD_MARCH=x86-64-v3 ./build.sh    # portable-but-modern (BMI2 / AVX2)
```

### Branch protection

Classic branch protection enabled on `main` (mirror of the existing ruleset). Closes the Scorecard Branch-Protection finding without changing the existing PR-required workflow (admin bypass preserved for solo-OSS dev ergonomics).

## 2026.05.3

### Reindex memory safety — adaptive batching + pre-sized pairs + exact-key malloc

`./shard-db reindex` on big-record schemas could OOM the host. On a 25M-row, 12-indexed-field schema, peak RSS hit ~25 GB and froze a 29 GB / 0-swap desktop into kernel direct-reclaim spin. Three compounding causes — all fixed:

1. **Scan callbacks malloc'd `f->size` per record per field** — a `varchar:100` reserved 100 B for a 12-character email. Peek the varchar length prefix and malloc exact size in both `index_scan_cb` and `multi_index_scan_cb`. On varchar-heavy schemas this alone trims gigabytes of fragmentation at 25M scale.
2. **Pair arrays doubled exponentially from 4096.** Pre-size from `get_live_count()` with a 4096 floor and 1 Gi BtEntry cap; the doubling path stays as a fallback for concurrent inserts that push past the estimate. Eliminates the 2× transient peak from realloc holding old + new buffers.
3. **`cmd_add_indexes` held every field's `pairs[]` + `parted_per_field[]` alive simultaneously** for the fused single-scan optimisation — peak = `O(nfields × records)`. New adaptive batching estimates per-field bytes from `live_count × (BtEntry + partition copy + per-key malloc + glibc chunk overhead)` and groups fields into passes that fit `INDEX_BUILD_BUDGET_MB` (default **1024 MB**, floor 64). Each pass keeps the existing parallel scan + parallel build; only fields-per-pass concurrency is bounded. An oversized single field still runs alone via always-include-at-least-one.

Estimator knows each field's typed encoding (varchar 50 % fill, fixed types from the schema, composites by summing child ASCII widths — `status+invoiceDate` is ~18 B per key, not the previous flat 64 B).

Validation on 25M × 12 fields:
- Before: ~25 GB peak, host froze, hard reset required.
- After: ~2 GB peak per pass, reindex completes in **105 s**.

Tuning rule: budget is a **memory cap, not a speed knob**. At this scale, `1024 → 105 s` and `8192 → 92.7 s` — only ~13 % saved by 8× the budget because the per-record callback work scales with `nfields × records` regardless of batching, and qsort + `btree_bulk_build` dominate. Raise for memory headroom (and to keep peak under cgroup limits), not throughput.

`./migrate`'s phase-2 reindex picks this up automatically — operators upgrading from 2026.05.2 do nothing extra; large-object reindex during upgrade is now bounded and won't freeze the host.

### B+ tree v3 — O(1)-step DESC iteration via `prev_leaf` + `last_leaf_page`

File magic bumped: `BT_MAGIC = 0x42545247` ("BTRG"). Two header changes:

- `BtFileHeader.last_leaf_page` — rightmost leaf in the chain. DESC iterator starts here in O(1).
- `BtPageHeader.prev_leaf` — backward link. DESC iterator steps left via `ph->prev_leaf` instead of indexing into a precomputed array.

Old DESC walks did `root → leftmost leaf → forward-walk the entire leaf chain into a `desc_leaves[]` array → iterate right-to-left`. That malloc'd a buffer proportional to leaf count for the iterator's lifetime and added forward-walk latency to cursor start. V3 replaces the array with a 1-slot cursor.

Split-path maintenance: on `bt_split_leaf`, the new right half's `prev_leaf` is the old page; the old next leaf's `prev_leaf` becomes the new id; if the old leaf was the rightmost, `last_leaf_page` advances to the new id. `leaf_rebuild` preserves `prev_leaf`.

Older formats are rejected at open with a clear error: **V1 (string-keyed, `BTRE`)** and **V2 (binary keys, no `prev_leaf`, `BTRF`)** require a reindex. `./migrate` phase 2 handles this automatically — operators upgrading from 2026.05.2 see no extra steps; existing v2 `.idx` files are wiped and rebuilt as v3 during migrate's reindex.

### Performance — parallel single-spec aggregate fast path

`cmd_aggregate`'s sum/avg/min/max fast path (single indexed numeric field, no criteria, no group_by) used to walk the field's idx shards sequentially. On 25M records × 16 idx shards that serialised 16 cold leaf scans for a 9-15 s total. New `agg_single_shard_worker` + `AggSingleArg` fan out per-shard accumulation via `parallel_for_io`; cold reads overlap on the I/O queue, then a single reducer merges. Sequential calloc-OOM fallback preserves correctness on tight hosts.

Bench wins on 25M users (single-conn): `sum age` ~9 s → ~190 ms range; `sum balance` similar. MIN/MAX already short-circuited after one leaf entry — they pick up the parallelism but the savings are smaller in absolute terms.

### Fixed — pure-OR count missed single-child AND wrapper

`keyset_count_from_or` detected "pure OR" (no AND siblings, no per-record re-match needed) with:

```
tree == or_node || tree->kind == CNODE_OR
```

The common shape `criteria: [{"or":[...]}]` parses as `CNODE_AND { n_children=1, children[0] = or_node }`, which the guard classified as hybrid. Pure-OR counts ran a per-record re-match they didn't need. Added the third case — single-child AND wrapping the OR returns `|KeySet|` directly.

### Fixed — bench harness clobbered the operator's `db.env`

`test_env_start_at` (used by every C bench's persistent mode) wrote a fresh minimal 8-line `db.env` at `<base>/db.env` on every run. With `SHARD_BENCH_DB_ROOT=./db` (the documented way to run `bench-queries` against operator data) base resolves to `.`, so the bench silently nuked the repo-root `db.env` — losing `INDEX_BUILD_BUDGET_MB`, `QUERY_BUFFER_MB`, `AUTO_VACUUM_*`, and everything else the operator had configured. Fix: skip the write when `<base>/db.env` already exists, and parse `PORT=` out of the existing file so the bench client connects where the daemon actually binds.

### Tooling — `bench-queries` persistent-mode header reports actual on-disk size

Header used to print `COUNT` (the env target) regardless of skip-insert state, so a persistent run against a 25M dataset showed `— 1000000 users`. Now queries `size` and substitutes the live count; tags the line `persistent` and drops the chunk= field (no inserts happen).

### New env knob — `INDEX_BUILD_BUDGET_MB`

Peak per-pass memory budget for `cmd_add_indexes` / `reindex` / `./migrate` phase 2. Default `1024` (1 GiB), floor 64. See [Tuning → INDEX_BUILD_BUDGET_MB](../operations/tuning.md) and [Configuration](../getting-started/configuration.md).

### kf shard auto-resplit — unbounded inserts, no per-shard cap

Each kf shard now grows in place by doubling whenever its load crosses 75 %. No global ceiling; shards keep doubling indefinitely. If a single shard ever becomes operationally unwieldy, `shard-stats` surfaces it and the operator reshards via `vacuum --splits=N`.

Mechanics:
- **24-byte header** prefixes every kf file: `[magic 'SKF1'][version][total uint64][deleted uint64]`. `total` counts non-empty slots (live + tombstoned) — the resplit trigger metric, since tombstones still create lookup probe-chain pressure. `deleted` counts tombstones; live = total − deleted, computed only when callers need it. Updates happen under the kf wrlock, no atomics.
- **Streaming resplit:** walk old kf in order, write each flag=1 entry directly into `kf.new`'s mmap'd region via linear-probe at the new capacity. Zero malloc — memory cost stays flat regardless of shard size. Tombstones are dropped during resplit (`new.total = live_copied`, `new.deleted = 0`), so resplit also reclaims tombstone space.
- **Crash safety:** `kf.new` is staged-then-renamed; old kf stays live until the atomic rename. `slotcask_open` unlinks leftover `kf.new` files at startup — idempotent recovery.
- **Trigger:** `header.total * 4 >= capacity * 3` checked once per `kf_put_new`. One mmap load on the hot path.

Closes the gap where the engine had a hard insert cap based on `splits × slots_per_shard`. The cap is gone; doubling is bounded only by disk space.

### v2 default vacuum — Direction-C seg compaction + streams-mismatch self-heal

Default `{"mode":"vacuum"}` (no flags) on a v2 object used to be a no-op besides resetting the `deleted` counter. It now does two things:

1. **Direction-C seg compaction.** Per stream, every non-active seg file is stat'd for live count. The sparsest are pair-merged into denser ones — donor's live records are migrated into recipient's tombstone holes via `kf_repoint_at_slot`, then the donor file is unlinked (segcache wrlock drains in-flight readers, `msync + munmap + close + unlink + fsync(parent)`). The active seg of each stream is never touched, so concurrent appends after vacuum return are unaffected. Reclaims disk for delete-heavy / no-write workloads where the snake-game pool can't reuse tombstones inline.
2. **Streams-mismatch self-heal.** If `slotcask_streams_for_nproc()` no longer matches `schema.streams` (CPU upgrade, container resize, hand-edited schema), the call promotes to a full rebuild that re-routes records into the new stream layout. `vacuum --splits=N` folds in the same check on the same rebuild.

`./shard-db vacuum <dir> <obj>` and the auto-vacuum thread both pick this up. Response shape: `{"status":"vacuumed","cleaned":<files-dropped>}` for the light path; `{"status":"rebuilt", ...,"streams":N,...}` for the heavy path.

## 2026.05.2 — 2026-05-05

### Performance — aggregate fast paths (sum/avg/min/max + NEQ + EXISTS)

Single-spec aggregates without group_by/having/criteria on an indexed non-varchar field now walk btree leaves directly. Encoded leaf bytes decode straight to a double via the inverse of `encode_field_for_index`, so no record fetch and no slot-header probe per row. The full record-decode scan path is reserved for multi-spec aggregates (`{"sum","avg","min","max"}` together) and grouped aggregates.

Bench wins on a 1M-record `users` object (single-conn, default schema):

- AGGREGATE single-fn standalone (30 rows: count + sum/avg per type + min/max per type): **8.8s → 202ms total** (~43× faster).
- `min/max` per-type: 200-400ms each → **0.04-0.35ms** each (record-fetch elimination dominates).
- `sum/avg` per type: 250-380ms each → **13-22ms** each (still scans every leaf, but no record decode).

Two related shortcuts:

- **NEQ aggregate count-only path** — `agg(count where field neq X) = live_count − count(field eq X)`. Previously the planner ran a full `scan_shards` to compute `count(*)`; now uses metadata `live_count`. **156ms → 0.42ms** at 1M (~370× faster). Works for both `{...}` and `[{...}]` criteria forms — the array form (parsed as `CNODE_AND` with one child) was previously missing from the eligibility check.
- **EXISTS / NOT_EXISTS shortcut** — for non-varchar typed fields every record carries the field, so `count(EXISTS field) = live_count` and `count(NOT_EXISTS field) = 0` by definition. No scan. **22ms → 0.05ms** for the 12 typed-field rows in `bench-queries`. Varchar EXISTS / NOT_EXISTS now route to `PRIMARY_NONE` (parallel `scan_shards` 64-way) instead of the contended single-counter btree walk; ~22ms → ~3ms.

Code: `src/db/query.c` (`decode_index_key_to_double`, the `Fast path: single-spec SUM / AVG / MIN / MAX` block in `cmd_aggregate`, the `count_only` branch in the NEQ shortcut, the existence shortcut at the top of `cmd_count`, `leaf_is_indexed` change to bail EXISTS/NOT_EXISTS).

### Performance — regex on indexed varchar

`regex` and `not_regex` on indexed varchar fields no longer fall to a full record scan. The planner allows them through `leaf_is_indexed` for varchar and the callback runs `regexec` against the literal leaf bytes. A thread-local `(pattern → regex_t)` cache in `match_criterion` ensures `regcomp` fires once per thread per distinct pattern, not once per leaf entry — without it, enabling the indexed path would have regressed on workloads hitting `collect_hash_cb` / `idx_count_cb` millions of times. Non-varchar indexed fields stay on the full-scan path because their leaves carry encoded sortable bytes (top-bit-flipped ints, etc.) that regex would match against garbage.

### Performance — query planner cleanups

- **Range coalesce on same-field bounds** — `gt/lt/gte/lte` pairs on the same field collapse to one `BETWEEN` with `min_exclusive`/`max_exclusive` flags. All four pairings (`gt+lt`, `gt+lte`, `gte+lt`, `gte+lte`) hit the indexed range path; previously only `gte+lte` got the win and the other three ran two separate range walks. Bench: paired-range rows 4-5ms → 2-3ms.
- **OR limit pushdown** — pure-OR `find` paths now stop building the union once `offset+limit` candidates are reached. Big rematch step skipped entirely when the limit is small.
- **KeySet capacity floor on intersect** — capacity is now `max(leaf_capacity_hint, live_count)`. Previously a heavily-compressed btree's `leaf_capacity_hint` could under-size the KeySet and the table would saturate under bulk inserts. The 3-way `active+age+score` intersect on bench-queries went from **74s → 91ms** (~800×) once the capacity stopped capping early.
- **Index fan-out curve** — `index_splits_for(splits)` is now a non-linear table (`8→2, 16→4, 32→4, 64→8, 128→16, 256→16, 512→32, 1024→64, 2048→64, 4096→128`) instead of `splits/4`. Caps idx fan-out at high split counts so a 4096-shard object doesn't open 1024 idx files for every search.

### Fixed — `count(varchar field)` over-counted empty strings

`agg_scan_cb`'s `AGG_COUNT` branch incremented for every matched record without checking the field's value. Typed records always carry every field, but a varchar field can have empty content (`elen == 0`); `count(varchar_field)` should match `OP_EXISTS`-on-varchar semantics and skip empties. Fixed plus three call-site fixes: `spec_tfs[i]` now resolves for `AGG_COUNT` specs (was skipped), the metadata fast path bails when count's field is varchar, and the NEQ count-only shortcut bails on `count(varchar field)` since `idx_count_cb` can't apply the elen filter. Test: `test-count-varchar-field` (7 assertions, including grouped + criteria-narrowed forms).

### Fixed — `./shard-db start` reported success but daemon didn't listen

The startup metadata validator added in 2026.05.2 ran *after* `fork()` so its stderr went to `/dev/null` and the parent had already printed `shard-db started (pid N)`. Operators saw "started" then immediate "stopped" with the only diagnostic in `error.log`. Two fixes: validation moved before fork so any future fatal error reaches the user's terminal, and the `dirs.conf` consistency rule softened from fatal to a warning. Stale schema entries can't cause silent mis-routing — the auth/route layer already rejects unknown tenants — so refusing startup blocked operators on any DB that had outlived a removed test tenant.

### Tooling — bench harness uses unified table view

All eight benches (`bench-queries`, `bench-invoice`, `bench-joins`, `bench-kv`, `bench-kv-parallel`, `bench-parallel`, `bench-grow`, `bench-incremental`) now produce sectioned tables with relative bar charts and min/p50/max/total footers via `src/bench/bench_table.c`. New `bench_table_record(label, us, ok, extra)` lets pre-computed timings (bulk-insert throughput, pipelined latency batches, parallel-worker fan-out) share the same section as single-shot `tc_request` rows; `extra` is an optional trailing column for throughput-style metadata (`0.39 M rows/s`, `p50=31µs  31 k op/s`).

### Tooling — `bench-queries` covers every operator × every applicable type

222 rows across 21 sections. Every operator class touches every applicable field type so per-type pathology surfaces in one run: `eq` / `neq` / range / `in`/`not_in` / `exists` / string ops (CS + CI) / `len_*` / regex / field-vs-field / OR widths / aggregate single-fn + with-criteria + bundled / cursor by 7 indexed types. Insert path uses 10M-record chunks so 1M / 10M / 100M scales all run with bounded peak memory.

### Performance — bulk-insert pre-grow

Bulk-insert no longer grows shards incrementally during the write phase. The dispatcher computes each shard's target slot count from the incoming batch (`next_pow2(live + incoming)`) and grows each shard once, in parallel, before workers start. The previous behaviour rebucketed existing data on every doubling — eliminated.

Same-shape benchmark wins on AMD Ryzen 7 7840U (C-bench measurements):

- K/V CSV bulk insert (10M, single conn, SPLITS=128): 2.39 → **5.34 M/sec** (2.23×)
- K/V CSV bulk insert (10M, 5 conns × 2M): 2.72 → **7.55 M/sec** (2.78×)
- Invoice CSV bulk insert (1M, single conn, no idx, SPLITS=64): 238 → **505 k/sec** (2.12×, bash measurement; C-bench likely higher)
- Invoice load-then-index (1M, CSV + add 14 idx): 6.47 s → **4.76 s**

**Tuning rule:** the pre-2026.05.x guidance — *use multiple connections (`R ≈ N/200K`, `5 ≤ conns`) for max throughput* — still applies. Pre-grow makes every path ~2× faster; parallel inserts continue to scale ~1.4–1.6× over single-conn at this hardware. Earlier docs in this branch briefly claimed "single now beats parallel"; that was a bash-bench artifact (the bash parallel test forks `shard-db query` subprocesses per chunk, costing 10–30 ms each ×5 chunks). The C bench (`shard-db-bench run bench-kv-parallel`) confirms parallel still wins.

Operational guidance:

- For max throughput: parallel connections with chunks of ~2 M records.
- For simplicity: single connection — it's ~1.4× behind the parallel peak, so the trade is real but small.
- For indexed batch loads at 1M+ records: **load-then-index** is competitive and avoids the per-(field, shard) merge cycle that scales `O(R²)` with request count.
- For streaming with pre-existing indexes: parallel + small `R = N / 200K` chunks remains the right pattern.

Read paths, single-record writes, deletes, vacuum, recount, query/count/aggregate are all unchanged — no regressions.

Code: `src/db/storage.c` (`ucache_grow_to`, `ucache_peek_slots`), `src/db/query.c` (`pre_grow_shards_for_bulk_insert`), bench harness at `src/bench/bench_grow.c`. The delimited-format bulk-insert path now emits the same `BULK-INSERT … grows=N grow_total=Tms` log line as the JSON path at `LOG_LEVEL>=3`.

A C test/bench framework also landed in this work (`build/bin/shard-db-test`, `build/bin/shard-db-bench`) replacing bash benches with sub-µs-precision C measurements. All future perf claims should come from these.

## 2026.05.1 — 2026-05-02 (reissued)

Originally released 2026-04-30 as the per-shard btree release. The tag was deleted and rebuilt 2026-05-02 with the response-shape overhaul + `./migrate` upgrade binary bundled in. **Replace your build from the prior 2026.05.1 download — read responses changed shape.**

### Breaking — read response shapes

Read modes now return bare values where possible. Update your client.

| Mode | Before | After |
|---|---|---|
| `get` (single) | `{"key":"u1","value":{...}}` | `{...}` (bare value dict) |
| `get` (multi) | `[{"key":"u1","value":{...}},...]` | `{"u1":{...},"missing":null,...}` (dict; missing → null; empty → `{}`) |
| `exists` (single) | `{"exists":true}` | `true` |
| `count` | `{"count":42}` | `42` |
| `size` | `{"count":N}` (+ optional `orphaned`) | bare integer (live count only) |
| `orphaned` (NEW) | — | bare integer (tombstoned slot count, O(1)) |

Errors continue to come back as `{"error":"..."}` so clients can branch on JSON type to disambiguate. Multi-key `exists`, `keys`, `aggregate`, all writes, all admin/file/auth/stats modes are unchanged.

### Added — `find` / `fetch` `format:"dict"`

`format:"dict"` returns `{"k1":{...},"k2":{...}}` — O(1) lookup by primary key on the client side, round-trips with `bulk-insert`'s dict shape. Works on every find path including indexed planner branches (PRIMARY_LEAF, PRIMARY_INTERSECT, PRIMARY_KEYSET) and cursor pagination (envelope becomes `{"results":{...},"cursor":...}`). Rejected with `join` (joins force tabular). With `order_by`, dict iteration order is parser-dependent — use the default array or `format:"rows"` if strict iteration order matters.

### Added — `format:"csv"` works with `join`

Joined queries can now emit raw CSV instead of the default `{"columns":[...],"rows":[...]}` JSON envelope. Same column-naming convention (`<driver>.key`, `<driver>.<field>`, `<as>.<field>`); left-join no-match → empty cell. Custom delimiter via `delimiter:"|"`. Dict format is still rejected with joins (joined rows have no single primary key to dict-key on).

### Added — `bulk-update` accepts dict shape

Both `records:` (inline) and `file:` payloads now accept either:

- `{"k1":{...},"k2":{...}}` — round-trips with `get-multi`
- `[{"id":"k1","data":{...}}, ...]` — existing array form

Same as `bulk-insert` already worked.

### Added — `./migrate` binary

Per-release one-shot upgrade runner. Runs every required migration for the release with the daemon stopped, then exits. For 2026.05.1 it does:

1. **migrate-files** — lift pre-2026.05.2 `<obj>/files/<XX>/<XX>/<filename>` hash buckets to flat `<obj>/files/<filename>` layout (filesystem-only, holds the same `.shard-db.lock` flock as the daemon).
2. **reindex** — spawn `./shard-db start`, run `./shard-db reindex`, stop the daemon. Rebuilds every B+ tree under the per-shard layout shipped in 2026.05.1.

Idempotent — re-running after a successful pass is a no-op. Linked into `build/bin/migrate` alongside `shard-db` and `shard-cli`.

### Removed

- `./shard-db migrate-files` CLI subcommand → moved to `./migrate`. Running it now redirects with a pointer to the new binary.
- `{"mode":"migrate-files"}` JSON dispatch removed from the daemon.
- `cmd_migrate_files()` (and its helpers) removed from query.c so the dead code doesn't ship with future releases.

### Changed

- **Bulk array-form record fields renamed** — `bulk-insert` and `bulk-update`'s array form (`records:[...]` and file payloads) now expect `"key"` / `"value"` instead of `"id"` / `"data"`. Aligns with `insert` / `update` single-record requests and the new `get-multi` dict shape. The dict form (preferred) is unaffected. **Update existing payloads** — old field names are no longer accepted (the parser silently treats records without the new names as malformed and counts them as `skipped`).
- **`bulk-insert` / `bulk-insert-delimited` clean-path response field renamed** — `{"count":N}` → `{"inserted":N}`. The CAS path always used `"inserted"`; this aligns the no-skips path so the field name is consistent across all three response shapes (clean, with skips, with errors).
- **`bulk-insert-delimited` default delimiter is now `,`** (was `|`). Aligns with `bulk-update-delimited` and CSV format on `find`/`fetch`. Pass `delimiter:"|"` explicitly if you need pipes.
- Documented that `bulk-insert` accepts both dict and array shapes (the parser already supported both — the doc was incomplete).

### Upgrade procedure

```bash
./shard-db stop
# replace build/bin/ contents with the new release artifacts
./migrate                        # one-shot; idempotent
./shard-db start
```

### Original 2026.05.1 — per-shard btree release

### Changed

- **Indexes are now per-shard.** Each indexed field stores its B+ tree as `splits/4` files under `<obj>/indexes/<field>/<NNN>.idx`. Reads fan out across all shards in parallel via the worker pool; writes route by record hash to a single shard. Per-file `pthread_rwlock_t` gives readers and writers proper isolation (the pre-2026.05.1 single-file layout had a race window where `bulk_build`'s truncate could be observed by an in-flight reader's mmap).
- **`BT_CACHE_MAX` is no longer configurable** — derived as `FCACHE_MAX / 4`. Setting it in db.env emits a stderr warning and is ignored. `FCACHE_MAX` accepts a strict allow-list of `{4096, 8192, 12288, 16384}`.
- **`vacuum --splits` triggers a full reindex** because the per-field shard count depends on `splits`. The data rebuild is followed by `reindex_object()`, which wipes and rebuilds every per-field idx directory at the new shard count.
- **`bulk-insert` is a true upsert** — overwriting an existing key drops its stale index entries before writing the new value. Pass `if_not_exists:true` to keep the old idempotent behaviour.

### Performance

- Bulk loads ~117 k records/sec single-thread on the 14-index invoice schema (1 M records, splits=64). Add-indexes-from-scratch ≈ 350 k records/sec equivalent.
- For parallel inserts into a pre-existing-indexed object, prefer **fewer, larger** `bulk-insert` calls. Each call triggers a sequential `bulk_merge` per (field, shard); cumulative work scales O(R²) in request count. Sweet spot at 1 M records is **5 connections × 200 K records each**.

### Trade

- Disk footprint up ~25 % (smaller per-leaf working sets reduce prefix-compression effectiveness; ~1.8 MB of empty-tree headers for a typical 14-index schema).
- Insert-with-pre-existing-indexes hits N×16 file ops per merge call instead of N×1. **Load-then-index** is now the recommended pattern for static schemas.

### Documentation

- New [`shard-cli`](../cli/shard-cli.md) page — full reference for the ncurses TUI binary built alongside `shard-db`.
- All docs updated for the per-shard layout, 38 search operators, native TLS, per-tenant + per-object tokens, AND index intersection, cursor pagination.

## 2026.05 — 2026-04-29

Major feature drop.

### Added

- **38 search operators** — original 17 plus length operators (`len_eq/neq/lt/gt/lte/gte/between` on varchar, answered from btree leaf vlen with no record fetch), case-insensitive variants (`ilike`, `icontains`, `istarts`, `iends`, `not_ilike`, `not_icontains`), field-vs-field on the same record (`eq_field`, `neq_field`, `lt_field`, `gt_field`, `lte_field`, `gte_field`), and POSIX extended regex (`regex`, `not_regex`, compiled once at criteria-compile time).
- **Native TLS 1.3** via OpenSSL — opt in with `TLS_ENABLE=1` in db.env. Single-port (TLS-only when enabled). Reverse-proxy termination remains supported as the alternative.
- **Per-tenant and per-object tokens** with `r` / `rw` / `rwx` permissions. Tokens live in `<dir>/tokens.conf` or `<dir>/<obj>/tokens.conf`. Token management is always server-admin scope.
- **Cursor pagination on `find`** — keyset cursor on any indexed `order_by` field. O(limit) per page regardless of depth. Pass `cursor:null` to opt in; `cursor:null` in the response signals last page.
- **AND index intersection** — `PRIMARY_INTERSECT` planner branch for pure AND of 2+ indexed leaves on rangeable operators. Walks each leaf's btree into a `KeySet`, intersects the sets, and skips per-record fetch entirely for `count`. Big speedups when intersection is much smaller than any single leaf.
- **OR criteria** in `find` / `count` / `aggregate` / `bulk-update` / `bulk-delete`. Five planner paths, including pure-indexed-OR via lock-free `KeySet` union (no record fetch for count).
- **CSV / delimited export** on `find`, `fetch`, `aggregate`, `get` (multi-key), `keys`, `exists` (multi-key) via `format:"csv"` (+ optional `delimiter`). RFC 4180-style quoting.
- **Per-request `timeout_ms`** override for `find` / `count` / `aggregate` / `bulk-delete` / `bulk-update`.
- **Per-query memory cap** via `QUERY_BUFFER_MB` (default 500) at every collection site.
- **`shard-cli`** — separate ncurses TUI binary built alongside `shard-db`. Top-level menus: Server, Browse, Query, Schema, Maintenance, Auth, Stats. See [CLI → shard-cli](../cli/shard-cli.md).
- **`stats-prom`** — Prometheus text-format exposition of the same counters as `stats`.
- **`list-objects`** + **`describe-object`** — schema/catalog discovery used by shard-cli; useful for any tooling.
- **`list-files`** — paginated, alphabetical inventory of stored files for an object, with optional `prefix`.
- **`add-dir` / `remove-dir`** — runtime tenant-directory management; `remove-dir` defaults to refusing non-empty trees.
- **`delete-file`** — JSON mode + CLI shortcut.
- **Bulk update by JSON list** — `{"mode":"bulk-update","records":[{"id":"k","data":{...}}]}` for per-key partial updates (alternative to the criteria form).
- **`bulk-insert-delimited`** — CSV-style flat file loader, parses directly against the page cache with no per-line memcpy.
- **Aggregate NEQ algebraic shortcut** — `count(neq X)` rewrites to `count(*) - count(eq X)`.
- **Single-instance guard** — `flock` on `$DB_ROOT/.shard-db.lock` prevents two daemons from sharing a data root.

### Changed

- Server can now `mkdirp(db_root)` on first start — no need to pre-create the data root.
- Build directory ships `bin/db.env.example` (won't overwrite an existing `db.env`).
- Removed `start.sh` / `stop.sh` / `status.sh` wrapper scripts (the binary's lifecycle commands are sufficient).

## 2026.04.3 — 2026-04-18

### Added
- `remove-index` JSON mode + CLI — drop an index by exact name without touching data. Safe on non-existent names (idempotent).
- `put-file` **base64-in-JSON** variant — remote-safe uploads that don't require shared filesystem access. Atomic `.tmp`+`fsync`+`rename`.
- `put-file` **`if_not_exists`** — CAS on file uploads, same semantics as insert CAS.
- `get-file` JSON mode + CLI — stream files back to any remote client, base64 over the wire.
- Filename sanitizer — rejects `/`, `\`, `..`, control chars, empty or oversized names.

### Changed
- `./shard-db put-file <dir> <obj> <path>` CLI routes through the new TCP base64 path by default, working from any host with TCP access. The old server-local path remains accessible via explicit JSON (`{"mode":"put-file","path":"..."}`).

### Fixed
- Oversized-request error path no longer hangs the client. The "Request too large" handler previously emitted a format string with an embedded NUL, truncating the response terminator; clients would wait forever for `\0`.

### Documentation
- `/docs` tree introduced with MkDocs Material. GitHub Pages deployment wired up.

## 2026.04.2 — 2026-04-18

### Added
- `order_by` + `order` on `find` — sort matches before pagination (numeric for numeric types, lexicographic for varchar). Not compatible with `join`.
- `*` wildcard on `LIKE` — in addition to `%`, accepts `*` as the glob character for ergonomic match patterns.

### Changed
- `MAX_FIELDS` bumped from 64 to **256** per schema.

## 2026.04.2 (patch, same day)

### Fixed
- Fresh-install Quick Start: pidfile was written before the logs directory existed; tenant wasn't auto-registered in `dirs.conf` on first-use. Both fixed.
- Legacy stdio fast-path returned SEGV on missing objects instead of a clean error; drained `in_flight_writes` on early-return.
- Several README vs code mismatches caught during pre-release validation.

## 2026.04.1 — 2026-04-17

Initial v1 release.

Core storage, query engine, indexes, CAS, schema mutations, multi-tenancy, auth, async logging, stats, 167 tests across 6 scripts. See the repo `CHANGELOG.md` for the full v1 feature inventory.

## Versioning

Releases follow `yyyy.mm.N` — year-month plus a counter within that month. There is no separate "v1" / "v2" track; new features ship in the next monthly release. Anything not yet shipped lives as an open issue on the [GitHub repo](https://github.com/sayyiditow/shard-db/issues), not a roadmap doc.
