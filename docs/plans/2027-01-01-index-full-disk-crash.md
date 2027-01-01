# A full disk must not crash the server

## Brief

### Problem and root cause
On a nearly full disk the server dies, on ordinary writes and during the startup
rebuild. Files are written through `mmap` into ranges with no disk blocks behind
them, so the first store faults (SIGBUS):

- **Index files** (btree, composite, trigram) are grown with `ftruncate` only.
  `bt_alloc_page` can also `abort()`. Reproduced; backtrace in `bt_alloc_page`.
- **Keyfiles** that have holes (restored from backup, macOS, probably files older
  than 2026.12.26): bulk windows store into the mapping. Reproduced by review.
- **Bitmap files** on macOS skip reservation (by reading).

No data was lost in the index runs.

### What changes
1. Reserve real blocks before an index is modified; if that fails, the tree is
   untouched and the operation returns an error.
2. When applying a **committed** write to any index (btree, trigram or bitmap)
   fails, for any reason, the object goes into the existing limited mode: reads
   scan (correct), writes are refused, and the healer rebuilds it once space is
   free (retries back off up to 1 h; `reindex` does it at once).
3. A keyfile is reserved when a bulk window first wants to store through the
   mapping; if it cannot be, the window uses `pwrite`, which fails cleanly.
4. Bitmap files reserve on every platform.

### Decisions
| Decision | Alternative | Why | Tag |
|---|---|---|---|
| Failed live index change → limited mode | Also reject before commit | Reuses existing machinery; less code | decided by human 2027-01-01 |
| Any failure of a post-commit index change triggers it, not only "no space" | Only `ENOSPC` | Every such failure leaves the index wrong | DEFAULT |
| Reserve keyfiles only when a bulk window needs it | At write open | Opening to read would allocate the whole file | DEFAULT |
| Keyfiles in this plan | Follow-up | Same goal | decided by human 2027-01-01 |
| Reserve up front, before touching the tree | Handle errors inside splits | A half-done split tears the tree | DEFAULT |
| Reserve in 64 KiB steps | Reserve the whole doubled file | The latter can double real disk use | DEFAULT |
| Near-full disks may refuse an insert that would have fit existing pages | Reserve only when a leaf is full | Much simpler; affects only the last 64 KiB per file | DEFAULT |
| No `fallocate` (macOS, some filesystems): write zeros over the new, empty range | Stay sparse | Same protection everywhere | DEFAULT |

### Blast radius
`btree.c`, `slotcask.c` (keyfile open and bulk stores), `bitmap.c`. No format,
protocol, config or CLI change. Each index file may hold up to 64 KiB (or a few
pages, if larger) more real disk; filled keyfiles use their full size, which
`size` reports.

### Test strategy
- Reservation leaves no hole below the reserved target.
- Injected reservation failure: trees unchanged; no leaked temp files.
- Through the daemon, **while the fault is active**: indexed counts equal scan
  counts.
- A keyfile with holes takes a bulk insert on a full disk without crashing.
- Manual full-disk runs: no signal at any free size.

### Out of scope
Segments and markers (written with `pwrite`, fail cleanly); copy-on-write
filesystems, where overwriting a block can itself fail; EIO from `mmap`
writeback; tmpfs, where reading a hole needs a free page. On a completely full disk startup may refuse (the heal flag cannot be
written); it must say so, not crash.

### Review log
Round 1 (Opus): FAIL, 2 blockers, 5 majors, all adopted (live-index failure
quarantines; keyfiles and macOS bitmaps included; `fsync` failure faults; temp
files leave the cache before unlink; header bounds; `fallocate(2)`).
Round 2 (Opus): FAIL, 1 blocker (bitmaps still counted wrong), 7 majors, all
adopted: quarantine moved to where the write window fails, covering both index
kinds and any error; the zero fallback never touches a header block;
`SEEK_HOLE` dropped (it reports reserved space as a hole); keyfiles reserve
lazily; sticky test seams.
Round 3 (Opus): PASS, 0 blockers, 0 silent-damage majors; 5 clarity majors and
5 minors fixed in place.

---

## Plan

Branch `fix/index-full-disk` from `main`. Leave the work uncommitted. Build with
`SKIP_TESTS=1 ./build.sh`; test with `./build/bin/shard-db-test run <name>` and
`run-all --jobs 8`. If the code does not match what is described here, write
`PLAN_NOTES.md` and stop. If a decision is not covered, ask. New tests go in
`src/test/cases/test_full_disk.c`, added to `build.sh`.

### Task 1: reservation primitive (`src/db/btree.c`)

**Test first** (`test-btree-growth-reserved`): through a TEST_BUILD hook call the
primitive on a fresh tree and on one that must grow; assert
`st_blocks * 512 >= target`. Also after many `btree_insert` calls with 16K pages.
Skip with a diagnostic where `fallocate` does not show in `st_blocks`. The 16K
case must fail on `main`. Do not use `SEEK_HOLE` anywhere: it reports reserved
but unwritten space as a hole.

- `static int bt_reserve_fd(int fd, off_t from, off_t to)`: Linux `fallocate(2)`
  with an `EINTR` retry, errno preserved. On `EOPNOTSUPP`/`ENOSYS`/`EINVAL`, and
  on macOS, write zeros over `[from, to)` with `pwrite`. The fallback must never
  be given a range holding data. No `posix_fallocate`.
- `static int bt_reserve_pages(BtFile *bt, uint32_t n)`:
  1. Require `2 <= page_count` and `page_count * bt_page_size <= map_size`, else
     `bt_note_damage()`, `EUCLEAN`.
  2. Target `(page_count + n) * bt_page_size`; return 0 if within the watermark.
  3. Grow file and mapping if needed (current chunk policy, `fsync`). Never
     abort; a failed remap leaves the old mapping usable (`mremap` does; elsewhere
     map the new length before unmapping). An `fsync` failure on a live file
     calls `bt_fault` and marks for `bt_fault_flag`, as `btree_sync_path` does.
  4. Linux `fallocate` only: on the first reservation of an entry also reserve
     page 0 (holes in a large header page). The zero fallback never touches page
     0, which holds the live header; instead the builders write the whole header
     page when they create a file. Then reserve `[page_count * page_size, target rounded up
     to 64 KiB, capped at map_size)`.
  5. Advance the watermark only on success.
- Watermark: new `BtCacheEntry` and `BtFile` field. Zero on entry install and in
  `bt_cache_evict_slot`; copied on a cache hit in `bt_acquire_impl`; written back
  in `bt_release` and after growth. Publish always installs a new entry.
- Seam: `btree_test_fail_reserve(int after)`; -1 off; otherwise `after` more
  reservations that need disk succeed and **every** later one fails with
  `ENOSPC` until cleared (watermark hits do not count). db.env
  `BT_TEST_FAIL_RESERVE=<after>`, parsed like `INDEX_TEST_FAIL_SPILL`.

### Task 2: use it for every index growth

**Test first** (`test-btree-reserve-failure`): for single insert, batch insert,
`btree_bulk_build` and the stream builder, insert with the seam armed: the first
failing call returns `ENOSPC`, leaves the tree's entries unchanged and
`btree_verify_file` clean, and succeeds after clearing. For the builders assert
that no temp file exists **and** no deleted descriptor stays open
(`/proc/self/fd`, Linux only).

- `btree_insert_locked`, and `btree_insert_batch_locked` before each entry:
  reserve `min(height, 64) + 1` pages before `bt_insert_rec`.
- Bulk build and `bt_stream_build_add`/`finish`: reserve 1 before each
  allocation. On failure free `leaf_ids`, `parent_ids`, `child_ids`, keep
  `errno`, and call `btree_cache_invalidate(tmp_path)` before every failure
  `unlink` (including `bt_stream_build_dispose`).
- `bt_open_file_ex`, `init_temp`: `bt_reserve_fd` over the two initial pages
  before the header is written.
- `bt_alloc_page`: only hands out a reserved page; no `ftruncate`, no `abort()`.
  Without a reservation it is a programming error: `assert` in TEST_BUILD,
  otherwise reserve 1 and return 0 on failure; every caller treats 0 as failure.
  There are 10 call sites (the source comment says 11); list them and confirm
  each is covered, and fix the comment.

### Task 3: a failed committed change means limited mode

**Test first** (`test-full-disk-limited-mode`): an object with a btree, a
composite, a trigram and a bitmap field. With the btree seam, and separately
with `bm_test_fail_falloc_sticky` on an update that adds a new bitmap value: a
single update and a bulk upsert. Arm and clear both faults at run time through
the test control channel (new `TEST_HOOK_SET_GLOBALS_*` selectors in
`test_control.c`), after the records are loaded; add
`bm_test_fail_falloc_sticky(int errno_value)` (0 = off), checked where the
one-shot is. While the fault is active: the write reports an
error or "outcome pending", the daemon is up, `stats` `quarantines_total >= 1`,
and for every indexed field the indexed count equals the scan count. Repeat with
the heal flag unwritable, using the existing `BTHEAL_TEST_FAIL_FLAG_WRITE` knob
or its control op (a read-only directory has no effect as root). After a restart with
no fault: rebuilt, counts equal. A startup rebuild with the knob serves the
object in limited mode with `.btheal-pending`.

- Add `btheal_quarantine_object(eff_root, object, reason, err)` to `btheal.c`:
  quarantine with **both** `BTHEAL_K_BTREE` and `BTHEAL_K_BITMAP`, all bitmap
  shards, merging into an existing entry. The call only updates the in-memory
  table and wakes the healer; no file I/O under the keyfile lock.
  `healer_flag_pass` writes `.btheal-pending` and moves the object to DEGRADED if
  it cannot. A crash before that is covered by the retained commit marker. It is
  a no-op while the runtime heal is not enabled (startup replay), where the
  failed replay already refuses the start. `dir` is the part of `eff_root` after
  `g_rt_root`.
- Call it, for any errno, at both places a committed window can fail to apply:
  (1) `bulk_apply_indexes_locked`, when the apply hook fails, before the kf lock
  is released; (2) a failed `kf_marker_apply_recovery_diff` in marker replay.
  Pass the errno saved right after the hook returns, or `EIO` if it is 0.
  Also call it when a published window whose apply hook has run ends unconverged
  for any other reason (the pending exit of `bulk_commit_one_kf_window`; the
  second failed attempt in `slotcask_bulk_finalize_shard`), before the kf lock is
  released; test with the existing sticky keyfile `pwrite` fault.
  First confirm these two cover every path that publishes a marker (single
  insert, update, delete, overwrite, bulk, replay); any other goes in
  `PLAN_NOTES.md`; halt.
- `add-index` and reindex builds are not committed writes; they only return the
  error.
- With bitmaps quarantined and the flag not durable, confirm `healer_attempt`
  returning early cannot leave a partly edited bitmap being read.

### Task 4: keyfiles (`src/db/slotcask.c`)

**Test first** (`test-kf-sparse-full-disk`): object with no indexes, keyfiles
replaced by sparse copies, `g_shard_test_kf_fallocate` on and a **sticky**
`ENOSPC` injection: a bulk insert large enough for map stores errors or succeeds
and a counter shows no map store. With no injection the same insert **does** use
map stores.

- `kf_alloc_file` (called only for new, empty files: fresh and resplit) returns
  reserved or failed. Where `fallocate` is unavailable
  (`EOPNOTSUPP`/`ENOSYS`/`EINVAL`, or not Linux) it writes zeros over the whole
  file; a failed write is a failure. One exception, TEST_BUILD only: with
  `g_shard_test_kf_fallocate == 0` it leaves the file sparse and returns a third
  result, not reserved, on every platform. The lazy reservation also treats that
  switch as "not reserved". This covers the mapping stores in `kf_open_file`
  (fresh header) and `kfcache_resplit_locked`. `test_bulk_mapping_equivalence`
  must set `g_shard_test_kf_fallocate = 1` for its mapping half; its assertions
  stay.
- Cache entry field `reserved`, false on install. Set true after a fresh or
  resplit allocation that reserved.
- In `bulk_apply_and_sync_kf_locked`, when a window wants map stores and the
  entry is not `reserved`, under the write lock: let `have = st_blocks * 512` and
  `need = have >= size ? 0 : size - have`; if `need > f_bavail * f_frsize`
  (`fstatvfs`), keep `map_stores` false; otherwise `fallocate` the file and set `reserved` on real success. Anything else leaves
  `map_stores` false. No work at open, and none for readers.
- Commit, repoint, tombstone, redirty and header-counter stores go through
  `kf_pw_ok`, so `map_stores` covers them. Confirm no other mapping store into an
  existing keyfile (`slotcask_test_set_kf_total` is test-only and does not
  count); if one exists, halt. `bulk_seg_apply_flags` writes segments
  and is not part of this.
- A test seam makes `g_shard_test_kf_alloc_fail` sticky.
- Also test: after reopening the object (cache entry dropped) with fully reserved
  keyfiles, the next large bulk insert uses map stores.

### Task 5: bitmaps on every platform (`src/db/bitmap.c`)

**Test first:** with the fallback forced by a seam, after `bm_reserve` grows a
file `st_blocks` covers it, and the old bytes are unchanged; same for
`bm_slotmap_stage`. `bm_reserve`, `bm_slotmap_stage` and the grow path: where
`posix_fallocate` is missing or unsupported, write zeros over `[old size, new
size)` only; read the old size before `ftruncate`.

### Task 6: docs
`docs/reference/changelog.md`, `docs/concepts/storage-model.md` (reservation,
sparse keyfiles), `docs/concepts/indexes.md` (no space → limited mode),
`docs/reference/error-codes.md`.

### Verification
Full suite, then on a private tmpfs (`unshare -Urm`), 100k records, indexes `a`,
`b`, `a+b`; fill the disk to leave 14000, 11000, 9000, 4000, 1500, 300 and 0 KiB:
bulk inserts and single inserts. Repeat with a startup rebuild (`.version` set to
`2026.12.2`) at 11000, 300 and 0 KiB. No run ends in a signal; while limited,
and after space is freed, indexed counts equal scan counts. Today the index runs
end in SIGBUS. A heal retry can take up to 1 h; run `reindex` rather than wait.

Separately, an object without indexes, loaded with 2,000 records, after
`backup`/`restore`, then a bulk insert of 118,000. Run this on a small ext4
image, not tmpfs. Mounting the image needs root: ask the human. If it cannot be
run, say so in the hand-back; `test-kf-sparse-full-disk` is then the only cover.

Sanitizers once after the reviews pass, with the human's go-ahead.
