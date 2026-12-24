# Write-path audit: which stores use `pwrite`, which use the `mmap` mapping

Date: 2026-12-24. Audit only: no write-path code was changed by it. Base: branch `fix/bitmap-heal-stage3b`
(PR #452 pending). Method: read every `mmap(`, `pwrite(`, `write(`, `msync(`, `fdatasync(`
call site in `src/db/*.c` and the existing design notes
(`2026-12-20-kf-pwrite-design.md`, `2026-12-20-bitmap-pwrite-design.md`,
`2026-12-20-seg-flag-pwrite-design.md`). Symbols, not line numbers. This is a call-site
classification, not a proof that no other store exists: the bulk and replay paths were
followed to their helper (`kf_commit_planned_slot`, `bulk_seg_apply_flags`) but not
instruction by instruction.

## Why the split matters

A store through a `MAP_SHARED` mapping into a page that a sync just cleaned takes a
write-protect fault that can wait on the filesystem journal (measured 3 ms vs 0.7 ms on
warm ext4 pages). `pwrite` into the same page cache avoids the fault and is immediately
visible to mapping readers on Linux. The design notes above measured this per file type and
converted only the stores where it paid off (5 % bar).

## Summary table (steady-state request path)

| File type | What is stored | Store method | Durability sync |
|---|---|---|---|
| Keyfile `data/kf/NNN.kf` | 24 B slot (insert/repoint/tombstone) | **pwrite** (`kf_pwrite_at`, when the handle is a writer) | one `fdatasync` (`kfcache_sync_slots_locked`) |
| Keyfile header | `total` / `deleted` counters | **pwrite** (same helper) | same `fdatasync` |
| Keyfile (non-writer handle) | n/a | readers only | n/a |
| Segment `data/streams/.../NNN.dat` | record body (header, key, value) | **mmap store** (`seg_record_emit` into the mapped segment) | `durability_sync_mapped_range` (Linux: `fdatasync` on the fd; other OS: `msync` range then `fdatasync`) |
| Segment flag byte (activate 0→1, tombstone →2) | 1 byte at record offset + 18 | **pwrite** (`seg_flag_pwrite`, via `bulk_seg_apply_flags`, `slotcask_tombstone_mark`, `seg_write_flag_durable`) | same group sync |
| Bitmap `indexes/<f>/NNN.bm` | one commit bit | **pwrite** of the one changed byte when the handle holds a cached writer lock (`bm_commit_store`); mmap store for uncached handles | `bm_sync` = `fdatasync` |
| Bitmap dictionary/header growth | new dict entry, header, stride regrow | **pwrite** to a new file image, then publish/rename | `fdatasync` + publish |
| Btree `indexes/<f>/NNN.idx` | page contents (leaf/internal edits) | **mmap store** (plain stores into `BtFile.map`, then `durability_mark_dirty`) | `fdatasync` via `btree_sync_path` (coalesced by `durability_epoch_sync_cb`) |
| Btree file init/grow | zero image / `ftruncate` + remap | **pwrite** for the initial image; `ftruncate` + `mmap` for growth | `fdatasync` |
| KFM2 commit markers `kf/NNN.mk` | marker slot / V2 batch | **pwrite** + `fdatasync` | `fdatasync` (clear = zero header + `fdatasync`) |
| Heal markers `.bmfix-*`, `.btheal-pending`, clean stamp | empty files | create + `fsync` + `fsync_dir` | `fsync` |
| `schema.conf`, `fields.conf`, `index.conf`, tokens | text | tmp file + `durability_publish_replace` (rename) | `fsync` + dir `fsync` |
| `put-file` payloads | file bytes | plain `write()` calls in `query_find.c` (not traced further in this audit) | not traced |
| Object counts | the kf header counters (see the keyfile rows) are the durable counts; `counts_flush_all` still runs at stop (what it writes was not traced) | n/a | n/a |

## Where `mmap` stores remain (the candidates for a pwrite decision)

| Site | Frequency | Why it is still mmap |
|---|---|---|
| Segment record body (`seg_record_emit`) | every insert/update | the record lands in a freshly reserved, mostly sequential region; the audit measured no gain for the activation flag on a just-written page, and the body is a multi-hundred-byte copy where one `memcpy` into the mapping beats a syscall per record. Not benchmarked as a whole-record pwrite |
| Btree page edits | every indexed write | needs dirty-page tracking to replace; large refactor; the audit's rule was "only if a micro shows more than 5 %". Not measured |
| Bitmap bit set on an uncached handle, rebuilds | rare (rebuild/reindex) | a syscall per bit costs more than the mapping store |
| Keyfile resplit / growth (`kfcache_resplit_locked`, new mapping + `msync` + rename) | rare (at 75 % load) | writes a whole new file; bulk copy through the mapping is the right tool |
| Keyfile initial creation, vacuum compaction | rare | same |
| Replay (`kf_repoint_at_slot`, marker replay) | startup / failure | uses the same helpers; pwrite when the handle is a writer |

## Rules the code relies on (the correctness assumption behind mixing both)

1. On Linux the page cache is unified: a `pwrite` is visible through a `MAP_SHARED` mapping
   immediately, and one `fdatasync` makes both mapping stores and `pwrite`s durable.
   (Documented in the kf design note, D4. Not guaranteed by POSIX; observed on macOS.)
2. Writers hold the kf shard writer lock (and the per-object lock), so locked readers do not
   see a partially copied entry. The lock-free header sum already reads via `pread`.
3. A failed `pwrite` cannot return from the `void` store helpers: it parks the errno in a
   thread-local (`tls_kf_pwrite_err`) and surfaces as a failed K sync, so the marker is
   retained and forward replay redoes the write.
4. Non-Linux: `msync` only queues pages, so the segment sync covers the whole mapping and
   `shard_fdatasync` (with `F_FULLFSYNC` on macOS) is the durability point.

## Findings

No correctness defects found in the mmap/pwrite split. Observations for the next steps:

1. **Two segment-side stores stay on the mapping on purpose** (record body, activation is
   pwrite). If the read-path audit wants a single "stores through the mapping" invariant,
   the remaining mapping stores are: segment record body, btree pages, and the rare bulk
   rebuild paths above. Everything on the hot commit path that touches a *previously
   synced* page (kf slot, kf counters, segment flags, bitmap bits) is already pwrite.
2. **Btree pages are the largest remaining mmap-store surface** and the only one never
   measured. If any further write-path speedup is wanted, a micro-benchmark of
   page-edit `pwrite` + `fdatasync` against the current store + `fdatasync` is the first
   step (the btree sync is already `fdatasync`, so the fault cost is the thing to measure).
3. **Bulk kf finalize** goes through the same `kf_commit_planned_slot`, so it is already
   pwrite for writer handles; the kf design note's D2 ("bulk stays mmap or follows") is
   resolved in code in favour of pwrite. The design note itself is stale on that point.
4. **The coherence assumption (rule 1) is the single thing a port to a non-Linux kernel
   must re-verify**: macOS is listed as "observed, not mandated".

## Not done / out of scope

- No A/B benchmarks run; this audit reuses the figures in the three design notes.
- The read-path audit (which readers use `mmap` vs `pread`, `O_DIRECT` scans, lock-free
  header sum) is the next item and is not covered here.
- No code or tests changed.
