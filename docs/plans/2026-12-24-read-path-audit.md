# Read-path audit: mmap vs pread vs O_DIRECT, and what each read depends on

Date: 2026-12-24. Audit only: written against the tree before PR #453 (which changes the
cursor prefilter and the KeySet counter; see the changelog). Companion to `2026-12-24-write-path-mmap-vs-pwrite-audit.md`. Method: read the
read-side call sites (`mmap`, `pread`, `O_DIRECT`, `madvise`, lock acquisition) in
`src/db/slotcask.c`, `io_direct.c`, `btree.c`, `bitmap.c`, `index.c`, `query*.c`, and the
comments that state each path's contract. Symbols, not line numbers. This is a call-site
classification, not a proof that no other reader exists; behaviours marked *(assumed)* were
taken from code comments and kernel documentation and not tested here.

## Summary table

| Read | Mechanism | Locking / visibility rule | Cache hints |
|---|---|---|---|
| Point get / exists / get-multi (`slotcask_get_ex`, `slotcask_exists`) | kf slot via the kf mapping (`kfcache_acquire_direct`, `kf_lookup`); record via the segment mapping (`segcache_acquire_direct`) then `memcpy` of the value to a `malloc` buffer | kf **read lock** held until the segment record is validated and copied (the kf entry is the visibility boundary); record accepted only if extent ok, flag live, hash and key match; mismatch retries (`SLOTCASK_GET_MAX_RETRIES`) | none (mapping default) |
| Record counts (`slotcask_sum_kf_totals`, `get_live_count`) | `pread` of each kf shard's 24 B header from the page cache, **no kf lock** | counters are advisory; a header is accepted only when two consecutive reads agree (needed because window commits write counters with `pwrite`) | none |
| Keyfile cold walk (`slotcask_scan_live_kf_one`, pass 1) | the kf mapping, sequential slot 0..cap | kf read lock | `MADV_SEQUENTIAL` for the walk, back to normal on every exit |
| Full segment scan (`seg_scan_o_direct`, reindex, scan paths, leaf-less finds) | `pread` into two 4 MB aligned buffers (double-buffered, one worker thread) | no data lock: a record is visible only when flag==1 and its hash verifies; flag=0 (pending) and tombstones are skipped | file resident ≥80 % (sampled `mincore`) → buffered `open`; else `O_DIRECT` (macOS: `F_NOCACHE`); `O_DIRECT` unsupported (tmpfs) → buffered + fadvise |
| Btree point/range (`btree_idx_*`, `bt_acquire`) | the btree mapping (`BtFile.map`), page decode in place | per-file **rwlock** from `bt_cache`; ordered walks use `read_record_ref_try` so they never wait on kfcache while holding bt_cache locks | `MADV_RANDOM` at open |
| Btree sum/avg cold walk | same mapping | same | `MADV_SEQUENTIAL` for the walk, restored to `MADV_RANDOM` before release |
| Btree substring/like/regex/exists leaf scan (`btree_leaf_scan_o_direct`) | double-buffered `pread` of every leaf-typed page, same resident/`O_DIRECT` rule as segments | **no bt_cache lock**; reads leaves physically, so a leaf page unreferenced by the tree but holding entries would show up (the btree verifier treats that as damage) | as segment scan |
| Bitmap reads (`bm_test`, bitmap walk, group/aggregate) | the bitmap mapping | bitmap cache entry **read lock**; blocked/quarantined shards fail `EUCLEAN` (stage 3b) | none |
| Bitmap/btree/trigram structural checks | `pread` of headers/dictionary (`bm_file_is_corrupt`), mapping walks (`bt_verify`) | startup or healer, under the object lock | none |
| Reindex bitmap build (`resolve_bitmaps`) | kf shard mapped `PROT_READ`, `MAP_PRIVATE` | object write lock | none |
| Bulk input file (`query_bulk.c`) | `mmap` `PROT_READ`/`MAP_SHARED` of the user's input file | single request | `MADV_SEQUENTIAL` |
| Vacuum / compaction / maintenance reads (`query_maint.c`, compaction scanners) | `pread` of segment bytes, kf mapping | object write lock | none |
| Config/schema/index.conf/tokens | buffered `fopen`/`pread` readers, cached in memory | schema cache locks | none |

## How reads and the write path interact

1. **Coherence.** Writers use `pwrite` for hot commit stores and mapping stores elsewhere
   (see the write-path audit). Mapping readers see `pwrite` immediately because Linux
   page-cache and `MAP_SHARED` mappings are the same pages. `pread` of the kf header also
   sees dirty mapped pages. *(Documented on Linux; observed on macOS; not POSIX.)*
2. **Torn reads.** A lock-free reader of a field that is `pwrite`n in pieces can see a
   half-copied value. Only one lock-free reader exists (`slotcask_sum_kf_totals`) and it
   handles it with the two-reads-agree loop. Every other reader holds the kf/bt/bm read
   lock, which the writer excludes.
3. **Visibility flags.** Record payload is written with flag=0 and activated by a flag
   store later (release/acquire ordering for mapping readers; `pwrite` of one byte for the
   commit path). Scans that bypass the page cache therefore rely on the flag, not on the
   lock, to skip unfinished records.
4. **`O_DIRECT` and unflushed writes** *(assumed)*: a direct read of a range that has dirty
   page-cache pages goes through a writeback of that range first on ext4/xfs, so it sees
   data from earlier mapping stores and `pwrite`s. Warm files (≥80 % resident) skip
   `O_DIRECT` entirely, so the exposure is limited to cold, partly dirty files. Not tested
   in this audit; if a scan is ever observed to miss a just-committed record this is the
   first thing to check.

## Findings and optimization candidates (no code changed)

1. **Point reads copy once under the kf lock.** `slotcask_get_ex` allocates and `memcpy`s the
   value while holding both handles. Fine for correctness; a candidate for a caller-supplied
   buffer or a "borrow while handles live" API for small values if `get` latency matters.
2. **A writer window starves point reads of that kf shard.** A mutation window holds the
   shard's write lock for its whole span, so a get on the same shard waits. The comment in
   `slotcask_sum_kf_totals` records that this was already hit for counters (2026-08-27) and
   fixed only for counters. Point reads share the property; whether it matters depends on
   bulk-while-reading workloads (not measured here).
3. **`madvise` is per mapping, not per reader.** The btree sum walk and the kf cold walk
   switch a shared cached mapping to `MADV_SEQUENTIAL`; concurrent point lookups on the same
   cached mapping get sequential readahead for the duration of the walk, then are restored.
   The comments acknowledge restoring; the concurrent effect is a possible small read
   amplification during analytic walks. Not measured.
4. **Per-scan residency probe cost.** `od_open` does `open` + `mmap(PROT_NONE)` +
   eight `mincore` samples + `munmap` per file per scan (documented as 5-15 µs). Negligible
   per scan; it only matters for a query that opens thousands of files. Candidate: cache the
   answer per object for the request.
5. **Segment mapping is 128 MB sparse `MAP_SHARED` with a THP hint.** Point reads touch
   random pages in it, so the effective cost depends on THP availability and `segcache`
   capacity. Worth a measured look if cold point reads are slow.
6. **The reader/writer asymmetry is by design:** writers pay `pwrite` + `fdatasync` for
   durability, readers keep the cheap mapping. The one place a reader must not use the
   mapping is the lock-free kf header sum (already `pread`), and the one place a reader
   bypasses the mapping on purpose is the scan family (`O_DIRECT`).
7. **No correctness defect found** in the read paths themselves. The things this audit
   cannot rule out are the *(assumed)* items above, and reads of the stage-3b heal states
   (covered by the PR #452 tests).

## Not done / out of scope

- No benchmarks or A/B runs; no code or tests changed.
- Read-side optimizations listed above start after PR #452 merges, and each needs its own
  micro-benchmark against the 5 % bar used in the write-path notes.
- The `O_DIRECT`-after-dirty-write assumption (item 4) was not tested.
