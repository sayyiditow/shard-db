# Keyfile slot tiers, `fallocate` on keyfile creation and growth, and `splits = 4`

Date: 2026-12-26. Branch: a new branch off the default branch after `perf/bulk-insert-prepare-cost` merges
(this plan lands before the sync-count plan). Linux gets `fallocate`; other platforms keep `ftruncate`.

## Brief

**Problem.** (1) The keyfile slot tier (`slotcask_default_slots_for_splits`) is flat in places: `splits` 16 and 64
both hold about 12.6 M records at the 75% growth trigger, 128 and 256 both about 25 M, so more splits buys smaller
files but no extra headroom, and small objects at 8/16 splits start with 24 MiB per shard they rarely fill.
(2) New and freshly doubled keyfiles are sparse (`ftruncate`), so the first store into each page allocates a block
at write time; with mapping stores (bulk windows of 64+ records since the segment pre-extension) a full disk
raises SIGBUS instead of a clean error. (3) `MIN_SPLITS = 8`: an object that will hold a few thousand records still
gets 8 keyfiles.

**Design.** Kf entries are 24 bytes (`SlotcaskKfEntry`), so a shard file is `24 + slots * 24` bytes; a shard's
slot count is always derived from its file size (`capacity = (size - 24) / 24`), never from the tier.
1. New tiers: `splits <= 16: 512K slots`, `<= 256: 256K`, `<= 1024: 128K`, `<= 4096: 64K` (so 4 and 8 and 16 share
   512K, 32..256 share 256K, 512 and 1024 share 128K, 2048 and 4096 share 64K). Capacity at the 75% trigger is
   non-decreasing with `splits`; it is equal exactly where a tier step halves the slots as the splits double
   (16 and 32, 256 and 512, 1024 and 2048).
2. **A non-empty keyfile is always mapped at its own size, by readers and writers alike** (`kf_open_file`); the tier
   only sizes an empty or freshly created file. Today a writer open `ftruncate`s a smaller non-empty file up to the
   tier and a reader open fails on it; both branches go. A non-empty file whose size is not `24 + n * 24` with
   `n >= 1` fails with `EINVAL`.
3. `fallocate(fd, 0, 0, size)` (retry on `EINTR`) replaces `ftruncate` when a keyfile is first created (`kf_open_file`,
   `created_fresh` branch only; the branch for a pre-existing zero-size file keeps `ftruncate`, since it never gets a
   header stamped) and when a resplit or compaction builds the new file
   (`kfcache_resplit_locked` phase A). `EOPNOTSUPP`, `ENOSYS`, `EINVAL` fall back to `ftruncate` (one log line per
   process). Any other failure (`ENOSPC`) fails the call. Existing sparse keyfiles are untouched.
4. `splits = 4` becomes valid (`MIN_SPLITS` 8 to 4, explicit `index_splits_for(4) = 1`) and the `create-object`
   default (`DEFAULT_SPLITS` 8 to 4). `reshard_target_for_count`'s lowest bands become `live < 1M` returns 4, `1M-5M` returns 8, `5M-10M` returns 16
   (`10M+` unchanged); every band keeps at most about 625K records per shard at its top, the tolerance of
   today's 16-split band. Callers already skip when `target <= splits`, so an existing object is never lowered.
   `tuning.md`'s first rows become "up to 1M: 4 (about 250K records per shard)", "1-5M: 8", "5-10M: 16".

| splits | slots/shard (now / new) | file per shard (now / new) | all kf files (now / new) | capacity at 75% (now / new) |
|---|---|---|---|---|
| 4 | n/a / 512K | n/a / 12 MiB | n/a / 48 MiB | n/a / 1.5 M |
| 8 | 1M / 512K | 24 / 12 MiB | 192 / 96 MiB | 6.3 M / 3.1 M |
| 16 | 1M / 512K | 24 / 12 MiB | 384 / 192 MiB | 12.6 M / 6.3 M |
| 32 | 256K / 256K | 6 / 6 MiB | 192 / 192 MiB | 6.3 M / 6.3 M |
| 64 | 256K / 256K | 6 / 6 MiB | 384 / 384 MiB | 12.6 M / 12.6 M |
| 128 | 256K / 256K | 6 / 6 MiB | 768 / 768 MiB | 25 M / 25 M |
| 256 | 128K / 256K | 3 / 6 MiB | 768 MiB / 1.5 GiB | 25 M / 50 M |
| 512 | 128K / 128K | 3 / 3 MiB | 1.5 / 1.5 GiB | 50 M / 50 M |
| 1024 | 128K / 128K | 3 / 3 MiB | 3 / 3 GiB | 100 M / 100 M |
| 2048 | 64K / 64K | 1.5 / 1.5 MiB | 3 / 3 GiB | 100 M / 100 M |
| 4096 | 64K / 64K | 1.5 / 1.5 MiB | 6 / 6 GiB | 201 M / 201 M |

New objects at 8 and 16 splits resplit in place twice as early (about 3.1 M and 6.3 M records); bulk loads
pre-grow before inserting. (An earlier chat estimate used 48 bytes per slot; the correct figure is 24.)

**Disk use.** With `fallocate` the "all kf files" column is physically allocated at creation, not sparse: a new
4096-split object takes 6 GiB, a 256-split object 1.5 GiB (about nothing before), an 8-split object 96 MiB. Each
reshard, resplit or compaction target is allocated in full. `rebuild_space_check` does not count the target's
allocation, so a large reshard can pass the preflight and fail with `ENOSPC` mid-rebuild; that rolls back loudly
and is unchanged. Backups copy data extents only, so restored keyfiles are sparse again.

**Logical flow.** (1) `slotcask_default_slots_for_splits` returns the new tier; every consumer (bitmap and index
file sizing at creation, `shard-stats`, `create-object`) follows. (2) `kf_open_file`: fresh or zero-size file is
`fallocate`d (fallback `ftruncate`); a non-empty file is mapped at its own size for every caller; a failed fresh
allocation unlinks the file this call created. (3) `kfcache_resplit_locked` phase A (also used by same-capacity
compaction, `slotcask_compact_kf`): the new `.new` file is `fallocate`d. (4) `create-object` rolls the half-created
object back (tree, `schema.conf` line and `fields.conf`; the tenant-level `dirs.conf` line stays) when the keyfile
allocation fails. (5) `is_valid_splits`, `SPLITS_RANGE_MSG`, `index_splits_for`,
`MIN_SPLITS`, `DEFAULT_SPLITS`, `reshard_target_for_count` accept 4 and treat it as a valid floor.

**Decisions**

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| 1 | New tiers as in the table (non-decreasing capacity; flat at 16/32, 256/512, 1024/2048) | Keep tiers; raise 256 only | Removes the flat 16-64 and 128-256 steps and halves the default footprint of small objects | NEEDS YOU |
| 2 | Non-empty keyfiles are mapped at their own size for readers and writers; no extension to the tier | Leave as is | The 256-splits tier goes up (128K to 256K); a writer open would extend an existing shard and change its slot count and `hash % slots` probe, a reader open would fail and several readers treat that as "skip the shard" (silent missing records) | DEFAULT |
| 3 | `fallocate` mode 0 at create and resplit/compaction only | Per-window `fallocate`; `FALLOC_FL_ZERO_RANGE`; zero-write | One call at a point that already does I/O; the kf audit measured no sync gain from unwritten extents, so this is for a clean `ENOSPC` and for the human to measure, not a promised speed-up | NEEDS YOU |
| 4 | A failed allocation fails `create-object` and rolls the half-created object back through a non-emitting helper factored out of `cmd_drop_object` (journaled removal; `create-object` writes the one reply; `dirs.conf` is shared by the tenant and is left alone); a failed resplit/compaction leaves the old keyfile and returns -1 as any phase A failure does today (the existing `bmfix_retry_ms` back-off covers bitmap-remap failures only; every write that needs growth retries the allocation, which is loud) | Ignore and fall back to sparse | The reserved file that cannot be allocated is the point; the existing failure handling for phase A is kept | DEFAULT |
| 5 | Unsupported filesystem falls back to `ftruncate` (one log line per process) | Fail | Same behaviour as today | DEFAULT |
| 6 | Allow `splits = 4` and make it the default (`DEFAULT_SPLITS` 4); `reshard_target_for_count` bands `<1M` 4, `1M-5M` 8, `5M-10M` 16 (human wanted 8 on the ladder; the cut points are DEFAULT, the human may move them) | Keep 8 | Human decision 2026-12-26: most tables never reach 3 M records | DECIDED (user) |
| 7 | **Cross-version risk accepted, changelog note only.** An older binary opening a keyfile of a new-tier object (`splits` 4, 8, 16) extends the smaller file up to its 1M tier, which silently changes the slot count and loses keys (restoring a backup taken by the new binary into an older root is the same). A whole-root downgrade is refused by the version check; the unguarded cases are a restore into an older root and a build with the same version string. No guard is added | Ship the no-extend rule a release earlier; gate restore on the backup's binary version; keep 8/16 at 1M | Human decision 2026-12-26: nobody downgrades after upgrading; the changelog states "do not open a new-tier object or restore its backups with an older binary" | DECIDED (user) |
| 8 | Test builds default to `ftruncate` (opt-in `fallocate`) | Fallocate everywhere | `fallocate` on tmpfs commits RAM; the suite creates `splits` 4096 and 512 objects and hundreds of 8-split objects at `--jobs 8` | DEFAULT |

**Blast radius.** Callers of `slotcask_default_slots_for_splits`: `slotcask_open` (floor passed to `kf_open_file`),
`index.c` (bitmap size, three sites), `query_schema.c:1647` (`create-object` bitmap materialisation),
`query_maint.c` (`shard-stats` grow count), `test_bitmap_index.c`, `test_reindex_bitmap_resplit.c`,
`test_slotcask_resplit.c`. `kf_open_file` is shared by every keyfile open (readers pass `writer=0`; several treat an
acquire failure as "skip this shard": `slotcask.c` startup and count sweeps). `is_valid_splits` callers:
`query_schema.c` (`create-object`) and `query_find.c` (reshard); `load_schema` does not validate, and the CLI has
no splits validation. `reshard_target_for_count` callers: the nightly auto-reshard sweep, `reshard_hint_check`,
the `shard-stats` hint. Backup copies data extents only, so restored keyfiles lose the reservation (sparse again).
`rebuild_space_check` and `du`-based preflights see the larger allocated size. Docs: `limits.md`, `tuning.md`,
`configuration.md`, `schema-mutations.md`, `storage-model.md`, `AGENTS.md` (the "minimum splits = 8" ceiling line
and `DEFAULT_SPLITS`). Breaking: see decision 7; every test, script, bench and doc example that omits `splits` or
prints the default (8) changes; `shard-stats` `grows` for existing 8/16 objects reads one higher than before (their
files are 1M against a 512K tier).

**Test strategy.** Tier table test (non-decreasing capacity for all 11 valid values, equal only at the three named
pairs); a populated keyfile smaller than the tier is opened by a writer without `ftruncate` and by a reader, and
every record is found; a keyfile larger than the tier keeps its size; a non-empty file with an invalid size is
`EINVAL`; a fresh `fallocate`d file has `st_blocks * 512 >= size`; seam-forced `ENOSPC` fails `create-object`, leaves
no object tree, `schema.conf` line or `fields.conf` (a retry succeeds; `dirs.conf` untouched), and abandons a resplit with the old file intact (and `slotcask_compact_kf` fails
cleanly); seam-forced `EOPNOTSUPP` falls back to `ftruncate`; the failed-allocation cleanup unlinks only the file
this call created; `splits = 4` lifecycle (create default, insert, bulk insert, find, count, btree and bitmap
index, vacuum, auto-reshard not triggered for a small object, reshard to 8, backup and restore); `splits = 2` and
`6` stay refused.

**Out of scope.** Per-window kf `fallocate`; btree and bitmap file `fallocate` (separate plan, 32 MiB chunks);
the sync-count plan; changing existing objects' files; non-Linux `fallocate` (`F_PREALLOCATE`); a restore gate on
the backup's binary version.

**Review log.** Round 2 (fresh Opus, delta): 0 blockers, 0 silent-damage majors; 3 clarity majors folded in (the
`reshard_target_for_count` fix was underspecified: a literal "never below current" still returned 8, so the lowest
band now returns 4 below 1M; the create-object rollback needs a non-emitting helper and must not touch the shared
`dirs.conf`; the Brief now states that keyfiles become physical disk use), minors (zero-size branch keeps
`ftruncate`; the existing 5 s back-off covers bitmap-remap failures only; seam plumbing named; the CLI form pre-fills
16, unchanged; explicit `index_splits_for(4)`). Round 1 (fresh Opus, full): 1 blocker (silent-damage: an older binary extends a new-tier keyfile up
to its tier and loses keys), 2 silent-damage majors (the reader branch of `kf_open_file` fails on a non-empty file
smaller than the tier; `reshard_target_for_count` floor of 8 sweeps every 4-split object to 8), 5 clarity majors
(the monotonic claim is false at 16/32, 256/512, 1024/2048; no rollback exists for a failed `create-object` after
`schema.conf`/`fields.conf` are written; no resplit back-off exists for a phase A failure (the existing back-off covers bitmap-remap failures only); the suite would exhaust
tmpfs under `fallocate`; the cleanup of a failed fresh allocation is unnamed), 8 minors. Folded in: decision 2
now covers readers and an invalid-size check; decision 7 records the cross-version risk as accepted by the human;
`reshard_target_for_count` floor; tier wording and tests corrected; decision 4 specifies the create-object
rollback and states there is no new back-off; decision 8 and the test seam; the cleanup rule; the minors
(older binaries do not refuse `splits = 4` at load, compaction also uses phase A, shard-stats `grows`, the
`create-object` label, the CLI is not a change site, backup loses the reservation, seams named, AGENTS.md line).

## Plan

### Execution rules
New branch off the default branch (after the current branch merges); tasks in order; build
`SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run-all --jobs 8`; leave work uncommitted; remove
`/tmp/shard-db-*` after each run and never rebuild while a suite runs; use `tu_appendf`, never a bare `snprintf`
return value, in tests. If an assumption about the code is wrong, write `PLAN_NOTES.md` and halt.

### Task 0: diagnostic (halt condition)
Confirm by reading and by one throwaway test: (a) a shard's slot count derives from its file size on every
path (`kf_open_file`, the handle, `kf_slot_for` callers, bitmap `slots` arguments); list every path that uses
the tier function (`db->slots_per_shard`) instead of the file for anything but a floor; (b) `bm_open` keeps an
existing bitmap file's size when passed a smaller `slots` (shrink direction); (c) every test, script, bench and doc
that relies on the default being 8, and every place that assumes 8 is the smallest `splits` (grep `MIN_SPLITS`,
`splits < 8`, `% 8`, `index_splits_for`, the `reshard_target_for_count` and `shard-stats` thresholds). Record in
`PLAN_NOTES.md`; halt if (a) or (b) is false.

### Task 1: tiers and the own-size open rule
Tests first: `test-kf-tier-table`, `test-kf-open-own-size` (writer and reader open of a populated shard smaller
than the tier, larger than the tier, and an invalid-size file). Change `slotcask_default_slots_for_splits`; in
`kf_open_file` map any non-empty file at its own size for both roles (validate `size >= 48` and
`(size - 24) % 24 == 0`, else `EINVAL`) and size only an empty or fresh file from the tier; update the comment
block in `slotcask.h`, the tier comment, `shard-stats` (state that `grows` is relative to the tier) and the
comment in `test_slotcask_resplit.c`.

### Task 2: `fallocate` at create, resplit and compaction
Tests first: `test-kf-fallocate-create`, `test-kf-fallocate-enospc` (forced failure: `create-object` returns an
error, the object directory, its `schema.conf` line and `fields.conf` are gone, `dirs.conf` untouched, one
JSON reply only, a retry succeeds), `test-kf-fallocate-fallback`, `test-kf-resplit-fallocate-fail` (old keyfile intact; no back-off),
`test-kf-compact-fallocate-fail`, `test-kf-alloc-cleanup` (the file a failed fresh create made is unlinked; a
pre-existing zero-size file is not). Add `kf_alloc_file(fd, size)` (`fallocate`, `EINTR` retry, fallback);
use it in the `created_fresh` branch of `kf_open_file` (unlink the file only when this call created it with
`O_EXCL`; a crash during the allocation leaves an unstamped partial file, the same failure class as a crash
before the magic is written today) and in phase A of `kfcache_resplit_locked`; the `slotcask_open` eager-create loop propagates the
failure without deleting shards it did not create in this call. `create-object` (`query_schema.c`) removes the
half-created object on a `slotcask_open` failure with the same journaled removal `drop-object` uses; if that
removal fails the error reports it. Seams in `shard_test_ctl.h`: `g_shard_test_kf_alloc_fail` (errno to inject,
one-shot) and `g_shard_test_kf_fallocate` (test builds default to `ftruncate`; tests that assert allocation set
it, at `splits` 4 or 8 only); daemon tests reach them through new `test_control.c` opcodes (as the kf
initial-slots seam does), in-process tests set the atomics directly.

### Task 3: `splits = 4` and the default
Tests first: `test-splits-4-lifecycle`, `test-create-object-default-splits` (omitted `splits` creates 4
keyfiles; explicit 8 still works), `test-reshard-target-floor` (an empty 4-split object and one with 900K
live records are not widened by the sweep, hint or `reshard_hint_check`; one with 1M live records is widened to
8, one with 5M to 16; an 8-split object with 900K records is left at 8, and one with 4.9M is not widened), refusal of 2 and 6. `MIN_SPLITS` to
4, `DEFAULT_SPLITS` to 4 (rewrite its comment and the 500K-per-shard `shard-stats` nag for 4 shards),
`is_valid_splits`, `SPLITS_RANGE_MSG`, `index_splits_for(4) = 1`, `reshard_target_for_count` (bands 4 / 8 / 16 below 10M;
update the existing reshard-band tests that expect 8 for small counts), and every site Task 0 found; update the existing tests that assume the default is 8.

### Task 4: docs
`changelog.md` (breaking note: objects with `splits` 4, 8 or 16 created by this version, and backups taken by it,
must not be opened or restored with an older binary: the older binary extends their smaller keyfiles and loses
records), `limits.md`, `tuning.md` sizing table, `configuration.md`, `schema-mutations.md`, `storage-model.md`
(keyfile allocation, backup restores sparse files), `AGENTS.md` (minimum splits, ceiling line, `DEFAULT_SPLITS`).
