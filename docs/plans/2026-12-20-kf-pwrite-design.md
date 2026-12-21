# Design: keyfile slot commit via `pwrite` + one `fdatasync` (single writes)

Status: DESIGN ONLY, awaiting approval. No engine code changed. Part of the write-path speed
audit (`2026-12-20-write-path-profile.md`, candidate 1c).

## Brief

**Problem.** A single write's K step stores the 24-byte kf slot (and the shard header counters)
through the shard's `MAP_SHARED` mapping, then `msync`s twice (header page, slot page). On ext4
the *store* itself is the slow part: after any sync the page is clean and write-protected, so the
next store takes a write-protect fault (`page_mkwrite`) that waits on the filesystem journal.

**Measured (ext4 NVMe, 25 MB keyfile, random 24 B slot, 800 ops, median):**

| state | mmap store + msync | mmap store + fdatasync | pwrite + fdatasync |
|---|---|---|---|
| cold sparse (first touch of a page; block allocation) | 4511 us | 4595 us | 4527 us (**no gain**) |
| warm (blocks allocated, pages previously written and synced) | 2980 us | 2978 us | **705 us (-76 %)** |

Scratch test: `docs/plans/audit-artifacts/AUD-SPEED-kf_pwrite.py`. Two lessons: (1) the gain exists
only for warm pages, i.e. steady-state production, not for a fresh object's first writes; (2) an
`mmap` reader sees a `pwrite` immediately (page-cache coherent) — the test asserts it.

**Proposed flow, single write (window_cap == 1), Linux only.**

```
CURRENT  K:  store entry via mmap (faults) -> store header counters via mmap (faults)
             -> msync(header page) -> msync(slot range)            [2 syncs + 2 faults]
PROPOSED K:  build the new 24 B entry and the new header in locals
             -> pwrite(entry)  -> pwrite(header)  -> fdatasync(fd)  [1 sync, 0 faults]
```

Everything before K (P, M, A, I) and after (T, C) is untouched. The mapping stays the readers'
view; the writer just stops storing through it on this path.

**Estimate (not a result):** K is 2 syncs + 2 faults today. Moving to 1 `fdatasync` + 2 cheap
`pwrite`s should save roughly 2-3 ms of the ~18.8 ms insert, i.e. 10-15 %. This must be
confirmed by a prototype A/B on `bench-single-write` before any decision to keep it (5 % bar).

### Decisions

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| D1 | Scope = the window-commit K path only: `kf_commit_planned_slot`, `kf_repoint_at_slot`, tombstone-at-slot, and their header counter bumps. Resplit, vacuum, compaction, replay keep mmap stores | Convert every kf writer | Smallest surface; the other sites are rare or already bulk-amortised | DEFAULT |
| D2 | **REVISED, NEEDS YOU.** First draft kept bulk on mmap on the guess that one `pwrite` per slot would cost more than amortised faults. Measured (warm 25 MB kf, random 24 B slots, whole window then one sync, median of 5): 1 slot 1.47 vs 1.01 ms; 10: 3.66 vs 1.20; 100: 14.4 vs 2.1; 1000: 54 vs 5.7; 5000: 114 vs 23 ms (mmap+msync vs pwrite+fdatasync). The guess was wrong in isolation; pwrite wins at every size. Bulk finalize stores slots at many sites, so converting it is a larger change: decide after the single-write prototype | Keep bulk on mmap | Evidence says bulk benefits too; cost is code surface in the chain K path | **NEEDS YOU** |
| D3 | Linux first; macOS decided after research (see below) | All platforms | Visibility of pwrite through MAP_SHARED is documented for Linux (unified page cache) and observed on macOS (UBC) but not mandated by POSIX; macOS durability is already weaker (no F_FULLFSYNC) | DEFAULT |
| D4 | Rely on Linux page-cache coherence between `pwrite` and `MAP_SHARED` readers | Make readers `pread` | Readers are rwlock-excluded from the writer during K, and the lock-free header sum already uses `pread` against dirty mapped pages; a post-pwrite load through the mapping sees the data | **NEEDS YOU** (it is the one correctness assumption; I proved it empirically on this kernel only) |
| D5 | Header counters become read-modify-write through locals + `pwrite` (read via the mapping, which is coherent) | Leave counters on the mmap path | Required for the gain: header page 0 faults every window otherwise | DEFAULT |

### Safety argument (ACID unchanged)

- Durability point is unchanged: K is durable when `fdatasync(fd)` returns, before T and C.
  Any failure (short `pwrite`, `fdatasync` error) returns -1 exactly like a failed `msync`; the
  marker is retained and forward replay re-applies K idempotently (ENG-4 identity guard).
- Torn entry on crash: the 24 B entry can straddle a page/sector (stride 24, 4096 % 24 = 16);
  that exposure exists today (the kernel may write back any dirty page at any moment) and is
  already repaired by marker replay. No new state: the sync-order model
  (`AUD-SPEED-sync_order_model.py`) already enumerates every subset of {A, I, K, T}.
- Locks: the shard writer gate + kf rwlock are held for the whole window, as now; no lock is
  added or reordered.
- `kf_dirsync_pending_settle` (pending dir fsync for a new kf file) must still run before the
  `fdatasync`, as in `kfcache_sync_slots_locked`.

### Blast radius

Internal to `slotcask.c` K path plus one helper next to `kfcache_sync_slots_locked`. No wire,
on-disk-format, CLI or config change. Not a breaking change.

### Test strategy

- Byte-equality: run an identical insert/update/delete sequence on the old and new path and
  compare the resulting `kf/NNN.kf` files byte for byte (inline test, normal suite).
- Fault injection: existing `SHARD_TEST_PHASE_K` seam must still fail the new path and leave the
  marker retained and replayable; add a short-`pwrite` injection case.
- Concurrency: reader-during-write case (rwlock) and a `get` immediately after write.
- Gate: full normal suite, then ASan+UBSan and TSan x3 (shared state), once per branch before push.
- Micro-bench: `bench-single-write` A/B, interleaved, must beat 5 %.

### Out of scope

Segment writes (already sequential and mostly cold-block bound), bitmap/index files, bulk
windows, macOS, and the marker preallocated-slot idea (separate design).

### Open question for the prototype

The micro-test shows the warm-page gain in isolation. `bench-single-write` writes into 16 small
fresh shards, so many of its K stores hit cold pages (no gain). The prototype must be measured on
a pre-warmed object (insert N, then update/delete) to represent steady state; I will report both.


## Decisions taken by the user (2026-12-20, after the first design pass)

- D2 resolved: bulk and chain windows are in scope (single writes first, same helper).
- D3 resolved: no platform gate. Linux, macOS and the BSDs use the pwrite path. Visibility
  through the mapping is documented for Linux (unified page cache) and observed on macOS (UBC);
  the CI macOS job will prove read-after-write visibility, not power-loss durability.
- D4 accepted (page-cache coherence).
- F_FULLFSYNC on macOS: requested as a separate step in the same branch, after the pwrite
  change is measured. It changes macOS sync cost (documented as much slower than fsync), so it
  is its own change with its own CI-timing check, not folded into the pwrite diff.
- Review gate: Opus blind review of the raw diff before any sanitizer run or push
  (concurrency + durability + on-disk write path).

## Implementation shape (for the reviewer)

1. `SlotcaskKfHandle` gets `int io_err` (sticky errno from a failed pwrite).
2. New helpers next to `kf_repoint_at_slot`: `kf_entry_put(kh, slot, &entry)` builds the 24 B
   entry locally and `pwrite`s it at `24 + slot*24`; `kf_hdr_adjust(kh, dtotal, ddeleted)`
   reads the counters through the mapping and `pwrite`s the new 16 B. Both record failure in
   `io_err` (the store sites are `void` today).
3. Convert only the window-commit store sites: `kf_commit_planned_slot`, `kf_repoint*`,
   `kf_tombstone_at_slot`, `kf_write_tombstone_at_slot`, `kf_tombstone_entry_locked`, and their
   header bumps. Resplit, vacuum, compaction and replay stay on mmap stores.
4. `kfcache_sync_slots_locked`: if `io_err` is set return -1 (clearing it); otherwise
   `fdatasync(fd)` once (counted through the existing `durability_sync_pages` seam) instead of
   the header `msync` + slot-range `msync`.
5. Readers are unchanged (mapping). Writers hold the shard writer gate + kf wrlock, so the
   non-atomic `pwrite` is never observed by a locked reader.

## Prototype results (ext4 NVMe, interleaved A/B, median of per-round medians)

A = mmap stores (toggle off), B = pwrite stores + one fdatasync. Same binary.

| scenario | phase | A | B | change |
|---|---|---|---|---|
| single write, fresh sparse shards | insert / update / delete | 18869 / 18485 / 18021 us | 20059 / 17494 / 15541 us | +6.3 % / -5.4 % / -13.8 % |
| single write, pre-warmed object (200k records) | insert | 26670 us | 16973 us | **-36.4 %** |
| | update | 24516 us | 18424 us | **-24.8 %** |
| | delete | 25329 us | 15760 us | **-37.8 %** |
| bulk insert 5000 rec/request, ext4 | flat | 1.54 s | 75 ms | -95 % (381 -> 16 us/rec) |
| | 2 indexes | 2.14 s | 130 ms | -94 % (371 -> 33 us/rec) |

One fdatasync alone (Phase A, before the pwrite stores): insert -5.1 %, delete -5.9 %, update 0.

Reading: a fresh sparse shard sees no pwrite gain (cold block allocation dominates, as the
micro-test predicted; insert is +6 % worse there), the steady state gains 25-38 %, and bulk on
ext4 was dominated by write-protect faults, so the gain is an order of magnitude. Bulk bench now
asserts the record count after each load. Full normal suite: 897/0 (`test-kfcache-sync-range`
needed no assertion change: byte accounting still reports the logical header + slot ranges).
Open: the +6 % cold-insert regression, tests for a failed pwrite, Opus review, sanitizers.

## Opus blind review (round 1) and disposition

| id | finding | disposition |
|---|---|---|
| B1 blocker, silent damage | failed pwrite in vacuum compaction dropped, donor file then unlinked | FIXED: `kf_pwrite_take_err()` checked right after the compaction repoint (abort before the donor drops) and at `compact_sync_all_kf` / `slotcask_sync_all_kf` |
| M1 major, silent damage | header counters booked again on every retry after a failed slot pwrite (ENOSPC on a sparse page) | FIXED: store helpers return status; `kf_commit_planned_slot`, `kf_write_tombstone_at_slot`, `kf_tombstone_at_slot` book nothing when the slot write failed |
| M3 major, clarity | parked error could go stale and fail an unrelated sync | FIXED: consumed at the very top of `kfcache_sync_slots_locked_impl`, before the EINVAL returns |
| M2 major, silent damage (low probability) | unlocked uncached readers (cache disabled / truly full / eviction race) can see a torn entry because pwrite is not an atomic store | OPEN, NEEDS YOU: accepted-risk or keep the 8-byte repoint as an atomic mapping store (costs the update gain) |
| m1 | macOS/BSD path unproven | ACCEPTED by the user (no platform gate); CI proves visibility only |
| m2 | TEST_BUILD sync counter differs per platform | OPEN, minor |
| m3 | lock-free header pread can tear a u64 across a carry | OPEN, minor (advisory counters) |
| m4 | stale comments about atomic 8-byte stores | OPEN, minor |

Fixes verified by the full suite (898 cases, 0 failed; the new `test-kf-pwrite-window` among them).
Sanitizers and the Opus re-review run once, before push.
