# pwrite for bitmap commit stores, and the other mmap-store candidates

Part of the write-path speed audit. Continues `2026-12-20-kf-pwrite-design.md`.

## Candidates measured (standalone micro-benchmarks, ext4 NVMe)

| candidate | micro-test | result | decision |
|---|---|---|---|
| Segment activation flag (A): 1-byte flip in the page just written and synced | `AUD-SPEED-seg_flag_pwrite.py`, 7 rounds | mmap 713-745 us vs pwrite 696-727 us, -1 to -3 % | **dropped**, below the 5 % bar |
| Bitmap bit set on a random warm page | `AUD-SPEED-bitmap_pwrite.py` | 1 MB file: 6908 -> 708 us (-90 %); 16 MB: 3244 -> 735 us (-77 %) | implemented |
| Segment tombstone (T) of the old record, random warm page | same shape as the bitmap micro | not yet implemented | next |
| Btree page writes | not measured | large refactor (dirty-page tracking) | only if a micro shows >5 % |

The flag flip on the page that was just synced costs nothing extra; the stall is on
a store into a clean page that has not been touched recently, which is why the
bitmap (random page) gains and the activation flag does not.

## Change

`bm_set_commit` / `bm_clear_commit` (`bitmap.c`) write the one changed byte with
`pwrite` when the handle holds a cached writer lock; an unchanged bit is not
stored. Used only at the three commit apply sites in `index.c` (single write,
prepared-set apply, window apply). Rebuilds and uncached handles keep the
mapping store (a syscall per bit would cost more). A failed `pwrite` returns -1,
which fails the window like a failed sync. Readers hold the entry read lock and
the page cache is coherent with the mapping, so a reader never sees a stale
byte; a single byte cannot tear. No on-disk format change.

## Results (`bench-single-write`, bitmap index on `cat`, 200k pre-warmed, ext4, interleaved A/B)

| run | insert | update | delete |
|---|---|---|---|
| 5 rounds x 300 | +2.4 % | +0.1 % | -6.7 % |
| 7 rounds x 400 | -11.2 % | 0.0 % | -7.7 % |
| 9 rounds x 600 | -12.6 % | -0.3 % | -11.6 % |

Update shows no change because the benchmark's updates keep `cat` the same, so no
bit changes and nothing is stored. The first run was noisier (p90 52 ms).
Test: `test-bm-commit-pwrite` (byte-identical file against the plain stores,
reader visibility, no-op cases, range rejection).
