# Segment flag stores via pwrite (2026-12-20)

**Change.** `bulk_seg_apply_flags`, `slotcask_tombstone_mark` and `seg_write_flag_durable` write the flag byte (record offset + 18) with a 1-byte `pwrite` through `seg_flag_pwrite` instead of an atomic store into the mapping. Readers keep using the mapping; the page cache is coherent with `MAP_SHARED` and a 1-byte write cannot tear.

**Why.** A store into a warm, clean, long-untouched page (the OLD record being tombstoned) stalls the following sync on the ext4 journal.

**Measured** (ext4 NVMe, interleaved):
- Micro (`audit-artifacts/AUD-SPEED-seg_tombstone_pwrite.py`): tombstone flip 702 vs 1594 us (16 MB), 917 vs 1761 us (128 MB): -56% / -48%.
- Activation flip (`AUD-SPEED-seg_flag_pwrite.py`): about -2%, neutral (page just written and synced), so it uses the same path for uniformity.
- `bench-single-write`, btree indexes, 1500 records pre-warmed, 7 rounds: insert +0.0%, update -8.1%, delete -11.9%. Only the `bulk_seg_apply_flags`-only variant measured 0% (single writes go through `slotcask_tombstone_mark`).

**ACID.** Same ordering (I, K, A, T) and same sync points; a failed `pwrite` marks the file dirty and fails the window like a failed sync, so the marker is retained and forward replay redoes it. No format change.
