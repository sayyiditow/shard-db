# Btree self-heal: detect torn index trees and rebuild them automatically

Status: revision 7, draft. Blind review rounds 1 (on rev 2) and 2-5 (delta, on revs 3-6)
applied; the human settled the DEGRADED-state write rule (2026-12-22). No
engine code changed.
Branch `perf/btree-page-pwrite-inplace-leaf`. Companion to `2026-12-22-btree-write-path.md`
(this plan replaces that plan's write-error policy row).

## Brief

**Problem and root cause.** A btree split edits up to six pages (old leaf, new leaf, successor
`prev_leaf`, parent, new root, file header) with no ordering or atomicity. If the process dies
partway (SIGKILL, OOM kill, `abort()` in `bt_alloc_page`, SIGBUS on a full disk) or power fails
before the window's `fdatasync`, the tree on disk is torn: a split's right half can be
unreachable, the leaf chain can skip a page, or `entry_count` can disagree with the leaves. This
happens **today** with mmap stores, not only after the planned `pwrite` conversion. The data
(keyfile + segments) is intact. Nothing detects the damage: KFM2 replay re-inserts only the
pending window's own entries (a split also moved older entries), so indexed queries silently
miss rows, and a header-count mismatch makes `bt_extract_all` fail every later bulk merge on
that shard with `EINVAL`. The docs today tell operators to run reindex after any unclean
shutdown.

**Design.** A new per-window "dirty" flag (A) would cost two extra durable writes per window
and file. **The KFM2 commit marker already is that dirty bit:** it is durable before any index
edit and cleared only after the touched index files are synced, and the touched files can be
computed from it (field x `idx_shard_for_hash(record hash)`). After an unclean shutdown, startup
verifies only those shards and, **before the server listens**, rebuilds any object whose tree is
damaged. At runtime a failure quarantines the object, and a background healer runs the same
strict reindex under the object's write lock. Requests on a healing object **wait** at a gate,
bounded by a cap. If a rebuild fails (disk full, EIO), the object becomes **degraded**: reads
use a scan, and writes are refused up front with a retryable error before anything is published.
**Zero extra syscalls or syncs on the happy path** (one relaxed atomic load per btree acquire,
dispatch and planner check).

**Logical flow.**
1. Startup (daemon `cmd_server` and embedded `shard_db_open`, both before any client can
   connect): drop/restore/rebuild recovery, then `bmfix_recover_all` (unchanged).
2. NEW `btheal_startup_verify`: register every object whose flag file exists, after fsyncing
   that file and `indexes/` (failure refuses startup). On an unclean start, for each other
   object with pending markers, derive the touched `.idx`/`.tg` shards from the marker records'
   hashes and run `btree_verify_file` on each. Counter-only mismatch: rewrite `entry_count` in
   place. Damage: write the durable flag `<obj>/indexes/.btheal-pending` and register the object.
3. KFM2 replay (existing); btree/trigram diffs are skipped for registered, flag-durable objects
   (bitmaps still replay).
4. NEW `btheal_startup_heal`: synchronous strict reindex of every registered object, then the
   flag and entry are removed. Only after that do `bind`/`listen` happen (daemon) or
   `shard_db_open` return (embedded). If a rebuild fails, the object starts degraded (step 7)
   and is retried in the background.
5. Runtime trigger (failed btree `fdatasync`, decoder damage, a split left without a parent
   link, `bt_extract_all` count mismatch, later a failed page `pwrite`): the detecting thread
   marks the object QUARANTINED in memory (no I/O, one leaf mutex, safe under any btree lock);
   the same public btree call writes the durable flag before it returns its error (if that write
   fails, the object becomes DEGRADED); the healer is woken. The thread never waits. The healer
   logs, writes any flag still missing (before any rebuild) and heals. A clean shutdown writes
   every missing flag and refuses the clean stamp if one cannot be written.
6. Gate: a new request on a QUARANTINED object waits **before taking any object lock** until the
   heal ends, its own timeout runs out, or the gate cap is reached (then `query_timeout`).
   **After** taking the object lock, write and schema requests check again: QUARANTINED means
   release the locks and go back to the gate. The healer waits only for requests already inside,
   takes `objlock_wrlock`, replays the kept markers, reindexes, removes the flag and wakes the
   waiters.
7. DEGRADED (a heal attempt failed; retried with backoff): requests pass the gate; reads use a
   scan; record writes and schema changes are refused by the post-lock check, before any marker
   or segment is written:
   `{"error":"object writes paused: index rebuild failed and is retrying; retry later"}`.
8. Under the object write lock, and only once each command has succeeded: `drop-object` clears
   the object's entry, `create-object` clears any leftover entry, and `restore` clears the entry
   at its commit point and then registers a new one only if the restored tree carries the flag.
   Failure paths leave the entry alone. `backup` of an object with an entry writes the flag
   into the backup, so a later restore of it heals rather than serving torn indexes.

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Startup: verify only shards touched by pending markers; rebuild only on structural damage | Always rebuild touched indexes | Rebuild only when needed; residual: tears inside a page cannot be proven without checksums | **DECIDED** (user, 2026-12-22) |
| Startup heal runs before the server accepts connections | Heal in the background after start | User decision. Checked while planning: `cmd_server` recovers before `bind`/`listen`, `shard_db_open` before returning; Task 0 (p) re-checks | **DECIDED** (user, 2026-12-22) |
| Runtime failure: quarantine + background heal; `abort()` kept only for a lost mapping | Fail-stop and heal at restart | Other objects keep serving; no supervisor needed | **DECIDED** (user, 2026-12-22) |
| Healing object: writes wait at the gate | Refuse writes | User decision; the strict reindex holds `objlock_wrlock`, like vacuum/reshard | **DECIDED** (user, 2026-12-22) |
| DEGRADED object: reads by scan; record writes and schema changes refused before any marker/segment, retryable error | Writes wait at the gate; writes skip index upkeep | User decision. Review M3: a write that runs publishes marker+segment, fails at the index step ("durability outcome pending"), and the kept marker later commits it | **DECIDED** (user, 2026-12-22) |
| Gate wait cap = min(request timeout, 30 s); `TIMEOUT=0` uses 30 s | No cap; 5 s; 120 s | Each waiter holds a request worker thread and a `MAX_CONCURRENT_QUERIES` slot, so a long heal with `TIMEOUT=0` could stall every worker and starve other objects. 30 s covers small and medium heals; longer heals return `query_timeout` and the client retries | **NEEDS YOU** (value) |
| Gap between detection and the healer's lock closed by the timed gate plus a post-lock re-check for writes and schema modes, not by a retryable error | Retryable error; queue on `objlock_rdlock` | `objlock_*` waits are untimed; the lock prefers readers (glibc), so new readers could keep the healer waiting. The gate admits nobody new and lets requests already inside drain. The re-check catches requests that passed the gate just before the switch (review M-A) | DEFAULT |
| Reads that passed the gate before a switch to QUARANTINED keep running (no re-check for reads) | Re-gate reads too | A read cannot commit anything; its btree access fails `EUCLEAN` (index storage error) or uses a scan; re-gating long scans would only add retries | DEFAULT |
| Joins by indexed field and keyset cursors return their existing "index required" errors while the object is DEGRADED (no scan fallback) | Add scan fallbacks | DEGRADED is rare and short-lived; a fallback would be a new join/cursor execution path. During a normal heal these requests wait at the gate | DEFAULT |
| `put-file`, `delete-file`, `sequence` stay allowed while DEGRADED or QUARANTINED | Refuse or gate them | They never publish KFM2 markers or touch record indexes (bmfix exemption precedent; Task 0 (r) proves it) | DEFAULT |
| An entry belongs to one object instance: drop, create and restore clear it under the object write lock only on their success paths (restore: at its commit point); restore re-registers only from a flag in the restored tree (review M-B, round 3 S1) | Clear at entry; keep entries until the healer notices | A same-name or restored object must not inherit DEGRADED; a failed drop/create/restore leaves the old, still-damaged instance live, so its entry must survive | DEFAULT |
| `backup` of an object with any btheal entry writes `.btheal-pending` (fsynced) into the backup's `indexes/` (round 3 S2) | Refuse backup while `flag_durable == 0` | Backup stays available (operators want a copy most when storage is failing); the flag in the copy makes a later restore rebuild the indexes instead of trusting torn ones | DEFAULT |
| A flag found on disk (startup, restore) is fsynced, with `indexes/`, before replay may rely on it; failure refuses startup / fails the restore (review M-C) | Trust existence | A detector killed between `O_CREAT` and fsync leaves a page-cache-only file; replay would clear the markers and a power loss could then lose flag and markers together | DEFAULT |
| Detection = pending KFM2 markers + targeted verifier | (A) a durable dirty flag per window; verify every index at every unclean start | (A) adds 2 fsync+dirsync per window per file; untargeted verification costs O(all indexes) per crash | DEFAULT |
| Heal = whole object, strict `reindex_object_durable_checked_ex` | Per-field / per-shard rebuild | Existing tested path; heals are rare | DEFAULT |
| No `posix_fallocate`; after the conversion, write new pages first, existing pages next, header last | `posix_fallocate`; pre-reserve per mutation | New-page-first turns ENOSPC into a clean error with no tear and no extra syscall | DEFAULT |
| No in-memory rollback (C), no shadow/COW pages (B) | (C), (B) | (C) rarely succeeds right after a failed write; (B) is a format and allocator redesign | DEFAULT |
| A failed btree `fdatasync` quarantines the object | Retry the sync and trust it | Linux reports a writeback error once; a later sync succeeds while the lost pages stay clean in cache (Task 0 (i)) | DEFAULT |
| Flag removed only by a successful full rebuild (never "stale-removed") | bmfix's remove-when-no-markers rule | A torn index can exist with no markers left | DEFAULT |
| Quarantine at the fault site is in-memory only (leaf mutex, no I/O, no allocation); the flag is then written synchronously by the same thread at the exit of the public btree call that saw the fault (no btree writer lock or `bt_cache_lock` held there), before that call returns its error (round 4 C1, round 5 Major 1) | Healer writes the flag; I/O at the fault site | The gate closes at once and the flag is durable before the failing request (and its window, which might otherwise retry the sync and clear its marker) continues. A sync fault needs the flag: after a process restart the page cache can still hold correct pages that never reached disk, so verification of the marker-touched shards would pass. The healer and the clean-shutdown path write any flag still missing | DEFAULT |
| Healer results are applied only to the entry generation they were computed for; the healer's flag write runs under `objlock_rdlock` with a re-check (round 4 minor 2) | Key by (dir, obj) only | A drop/create/restore between snapshot and update must not mark a new instance's entry durable or heal it | DEFAULT |

**Blast radius.** New `src/db/btheal.c` (added to every source list in `build.sh`; in-memory
quarantine under a leaf mutex, healer thread with generation-checked updates). `btree.c`:
`btree_verify_file`, acquire gate, direct damage-hook calls at the listed fault sites, flag
writes at public-call exits, a damage check and stored path in `btree_range_iter_open` /
`BtRangeIter` (fixes a pre-existing silent short-iterator gap), `btree_set_fault_suppress`, test
seams (including a btree sync-failure seam
in `btree_sync_path_raw`). `embedded.c`: `shard_db_recover_before_stamp`, `shard_db_close`.
`slotcask.c`: a marker-hash enumerator. `embedded.c` `shard_db_mark_clean_if_safe`: flushes
missing flags and refuses the clean stamp while one is missing. `storage.c`: `storage_recovery_index_diff`. `query.c`:
`field_has_index_type`, `field_index_type`, plus the read decision points Task 0 lists.
`server.c`: gate waits in `dispatch_json_query`, `dispatch_nql_query` and the text dispatch;
post-lock re-check beside the bmfix gates; auto-vacuum/reshard checks before and after their
`objlock_wrlock`; shutdown wake; `bg_threads_*`; stats. `query_schema.c`: `cmd_drop_object`,
`cmd_create_object` clear the entry on success. `index.c`: `cmd_reindex` per-object body
factored into a shared helper. `query_maint.c`: `cmd_restore` clears and re-registers at its
commit point; `cmd_backup` writes the flag into the copy. `test_control.c`: ctl messages for the
new seams (btheal seams, `btree_test_fail_sync`, `btree_test_exit_at`, the dispatch park seam,
the pending-markers accessor). Existing damage tests audited (Task 6). On disk: new empty file `<obj>/indexes/.btheal-pending`. Wire: one new error
string (DEGRADED writes); gate waits beyond the cap report the existing `query_timeout`; a new
text-path shutdown reply; new stats keys (additive). Not breaking: an older binary refuses the
root anyway (`SHARD_DB_VERSION_DOWNGRADE`). Upgrade note: damage left by an unclean shutdown
under an earlier release is detected only when a decoder trips on it, so the changelog
recommends one `reindex` after upgrading if such a shutdown happened.

**Test strategy.**
- Exhaustive tear test: snapshot a shard before/after a leaf, internal and root split; for every
  subset of changed pages, `btree_verify_file` fails or the entries equal the before or after
  set (ascending and descending walks).
- Crash mid-split (TEST_BUILD `_exit` seam in a live insert), restart: the heal completes before
  the first connection is accepted. Fails today (rows missing). Same for a `.tg` file and an
  internal split. Crash before `entry_count++`: counters fixed, no rebuild, the next bulk merge
  succeeds (fails today with `EINVAL`). A flag file left without fsync is fsynced at startup.
- A write issued during a background heal waits and then succeeds; a write whose timeout is
  shorter than the heal gets `query_timeout` and commits nothing; a waiter is released at the
  gate cap; a write that passed the gate just before quarantine goes back to the gate instead of
  committing.
- DEGRADED: writes refused, **nothing committed and no active marker** (checked with
  `object_has_pending_markers`); a retry heals and writes resume. Reads correct via scan.
- Drop + recreate, and restore of a flag-less backup, clear a DEGRADED entry; a failed drop, an
  "already exists" create and an abandoned restore leave it in place; a backup of a DEGRADED
  object whose flag never reached disk restores as QUARANTINED and heals.
- Index shards with hex ids (`00a`..`00f`, splits >= 128) are covered by the path rule.
- Runtime triggers (btree sync-failure seam, internal-page child id beyond the file, extract
  count mismatch) quarantine and heal; a sync fault's flag is durable before the failing call
  returns; seek-time damage makes cursors and aggregate iterators fail instead of returning short
  results (fails today). Damage met during startup replay is flagged and replay reruns.
- A clean stop writes every missing flag (or leaves the shutdown unclean if it cannot); the
  healer writes pending flags before any rebuild. Shutdown during a heal and during gate waits returns
  promptly. Existing damage tests still pass with their expected errors.
- Happy-path sync counts unchanged (guard); full suite, ASan+UBSan, TSan x3.

**Out of scope.** Page checksums / a new btree magic; bitmap or keyfile repair; healer
cancellation at shutdown; timed `objlock` acquisition in general; scan fallbacks for joins and
cursors; the macOS gap where `fsync` may not cover never-`msync`ed mapped pages (closed by the
`pwrite` conversion); per-field rebuild.

**Review log.**
Round 5 (blind delta, on rev 6, requested beyond the 4-round cap): 0 blockers, 2 silent-damage
majors, 3 clarity majors, 8 minors (the coordinator numbered the clarity ones Majors 3-5). All
checked in the code and applied in rev 7; none rejected:
- Major 1 (silent damage): agreed that a failed `fdatasync` leaves no reliable evidence after a
  process restart (the page cache can hold correct pages that never reached disk), so kept
  markers are not enough. Applied both fixes: the public call that saw the fault writes the flag
  before returning (`btheal_ensure_flag`; for `btree_sync_path` after the epoch round returns, no
  btree lock held), the healer runs a flag pass before every attempt, and
  `shard_db_mark_clean_if_safe` (confirmed the only clean-stamp writer, called from
  `cmd_server`'s shutdown and `shard_db_close`) flushes missing flags and refuses the stamp if
  one cannot be written. `btheal_reset` moved after it. The residual text and decision row are
  corrected; the remaining gap (sync fault + failed flag write + crash) is stated as a residual.
- Major 2 (silent damage): healer clears now use `btheal_clear_gen` while holding the object lock;
  unconditional `btheal_clear` is kept for drop/create/restore/reindex; Task 2's test fixed.
- Major 3: the replay-rerun rule is rewritten for the I/O-free hook (ensure the flag, rerun once,
  refuse if the flag cannot be written); test `test-btheal-replay-damage` added.
- Major 4 (confirmed, pre-existing silent gap): `btree_range_iter_open` runs `iter_seek_fwd` with
  no damage check and `btree_range_iter_next` samples the counter only after the open. The open
  now checks around the seek and fails `EUCLEAN`; `BtRangeIter` stores the path; the hook-site
  list now names only the real `damage0` wrappers; a cursor/aggregate part is added to
  `test-btheal-read-damage`.
- Major 5: `test-btheal-sweep-fails` keeps the 60 s default backoff during its assertions, then
  shortens it (the seam reschedules pending entries).
- Minors: (1) preallocated table grown by `cmd_create_object`, with a sticky overflow mode so
  damage is never unrecorded; (2) every wake-up is a broadcast; (3) `err` field added, `logged`
  set under the mutex and logged after unlocking; (4) the unit test saves and restores the btheal
  root, and `btheal_reset` keeps the root; (5) the backoff seam is a fixed backoff with no
  doubling; (6) per-acquire mutex cost while entries exist accepted and documented; (7) Task 10
  now names `btree_sync_path_raw`; (8) Task 0 (i) is a halt item for any path that could clear a
  marker after a failed sync without another `btree_sync_path`.
- Self re-check: no unbounded flag window remains except the stated residual; every healer
  update and clear is generation-checked under the object lock; earlier-revision rules that said
  "the healer writes the flag" were replaced throughout (flow step 5, decision row, Task 2,
  Task 4, residuals); the new shutdown test cannot pass via the healer because a hold released
  by shutdown makes the healer exit without work; each new test was checked to fail without its
  fix.

Round 4 (blind delta, on rev 5; the last round under the cap): 0 blockers, 1 silent-damage
major, 2 clarity majors, 9 minors. Checked in the code and applied in rev 6; none rejected:
- S1 (silent damage): confirmed `ensure_schema_conf_line` runs after `/* COMMITTED */` in
  `cmd_restore`. The healer's "object gone" check (schema line, directory, shard bound) now runs
  under `objlock_wrlock`, and restore registers the entry only after its post-commit installs and
  `restore_invalidate_all`, whether or not they failed, still under its lock.
- C1: resolved by a different design rather than a drain-point list: `btheal_quarantine_path`
  no longer does I/O or logging (the healer logs and writes the flag; superseded in rev 7: the
  faulting public call writes the flag at its exit), and `g_btheal_mu` is a
  strict leaf lock, so fault sites call the hook directly, including under `bt_cache_lock`. No
  deferral, no depth counter, no thread-local slot to go stale. The public read entry points that
  report damage are listed explicitly (Task 2). Decision row added.
- C2: `test-btheal-backup-unflagged` now uses a path-scoped flag-write fault with 1000 failures
  and a 200 ms backoff, so the object stays DEGRADED while the backup's own flag write succeeds;
  `test-btheal-sweep-fails` uses the new `btheal_test_fail_sweep` and a 200 ms backoff and no
  longer depends on Task 0 (i).
- Minors: (1) the gate saves `T0` once and computes the remaining timeout from it; (2) entry
  generation counter plus flag write under `objlock_rdlock`; (3) the sync fault is recorded inside
  `btree_sync_path_raw` only when `shard_fdatasync` fails (flusher only); (4) the shape check uses a
  root captured by `btheal_init`, not `g_db_root` (confirmed `build_effective_root` reads
  `g_db_root`, which goes through the thread-local `g_db`); (5) moot: the hook no longer looks up
  the schema; the healer uses `load_schema` under the object write lock; (6) `dir` for backup and
  restore is the last component of their effective-root argument; (7) the suppress flag lives in
  `btree.c` with `btree_set_fault_suppress`; (8) `test-btheal-state` runs negative paths first and
  calls `btheal_reset` between parts and at the end; (9) Task 0 (l) records whether create acquires
  a live index file and moves the clear if so.
- Self re-check: the generation rule was applied to every healer update and to the startup heal;
  the operator reindex clears regardless of generation (it rebuilt the current instance under the
  write lock); the clean-shutdown statement was reworded for QUARANTINED entries without a durable
  flag; every new test was checked to fail without its fix.

Round 3 (blind delta, on rev 4): 1 blocker, 2 silent-damage majors, 4 clarity majors,
10 minors. All checked in the code and applied in rev 5; none rejected:
- B1 (blocker, silent damage): confirmed shard names are three lowercase hex digits
  (`storage.c` `build_idx_path` `%03x.idx`, `trigram.c` `tg_build_path` `%03x.tg`). The path rule
  now requires exactly three lowercase hex digits with value < `index_splits_for(splits)`;
  negative cases are non-hex (`0g1.idx`, `1.idx`, `00A.idx`); `abc.idx` is no longer listed as
  invalid; a positive case uses `00a.idx`. Round 2's M-G entry below said `<NNN>`; it means this
  hex form.
- S1 (silent damage): confirmed `cmd_restore` holds `objlock_wrlock` for the whole call, rolls
  back through `restore_abandon` on swap/dirsync/marker failures, and has a `/* COMMITTED */`
  point; `cmd_create_object` returns early with "object already exists" (or `exists` for
  `if_not_exists`). Clears now happen only on success paths (restore: after `/* COMMITTED */`;
  create: after the not-exists check passes; drop: after the drop succeeded); failure-path tests
  added.
- S2 (silent damage): confirmed `cmd_backup` copies `indexes/` with `cprf`, so the flag is carried
  only if it exists on disk. Backup now writes the flag into the copy whenever the object has an
  entry (decision row); test added.
- C1: the re-gate test now holds the healer before `objlock_wrlock`; the dispatch park seam is in
  Task 2's seam list and the blast radius.
- C2: the restore reply when registration fails after commit is specified, with a new API that
  inserts a DEGRADED, `flag_durable == 0` entry.
- C3: confirmed `bt_acquire_impl` opens files on a writer cache miss under `bt_cache_lock`.
  Damage sites now only record a thread-local pending fault; quarantine (schema lookup, flag
  write) runs at the public entry point's exit with no btree lock held. Lock order stated.
- C4: a failed marker sweep is a failed heal attempt; the reindex is not run.
- Minors: (1) `btheal_startup_verify(db_root, was_clean)` signature unified; (2)
  `BTHEAL_TEST_FAIL_FLAG_WRITE` and `btheal_test_fail_flag_write` both cover
  `btheal_flag_make_durable`; (3) ctl message `btheal_test_pending_markers` named; (4) the healer
  binds `g_db` and sets `g_out` to `/dev/null`; (5) `object_has_pending_markers == -1` means
  verify every shard; (6) `btree_verify_file` suppresses hooks and the blocked check on its own
  thread; (7) `btheal_register_flagged` is idempotent; (8) the gate cap is one budget across
  re-gate loops; (9) the blocked-gate `EUCLEAN` never produces a fault, including from
  `btree_sync_path_raw`'s own acquire; (10) blast radius lists `test_control.c` and the park seam.
- Self re-check after the edits: shard-name formats, the restore/create/drop return paths, and
  the lock context of every new call were re-read; each new test was checked to fail without its
  fix (noted per test).

Round 2 (blind delta, on rev 3): 0 blockers, 2 silent-damage majors, 5 clarity majors,
11 minors. Checked in the code and applied in rev 4, except minor (6), rejected:
- M-A: confirmed (`mode_is_schema` modes and auto-vacuum/reshard reach `objlock_wrlock` with only
  the bmfix check; auto-vacuum already re-checks bmfix after the lock). Added the post-lock
  re-check (QUARANTINED: release and re-gate; DEGRADED: refuse) for write and schema modes, the
  same re-check in the auto threads after their `objlock_wrlock`, and corrected Task 3's claim.
- M-B (silent damage): entries are now cleared by drop, create and restore under the object
  write lock; restore re-registers only from a flag in the restored tree.
- M-C (silent damage): a flag found on disk is fsynced (file and `indexes/`) before it is
  trusted; failure refuses startup (or fails the restore).
- M-D: confirmed `durepo_test_consume_fail` sits only in `durepo_raw_fdatasync_file`, which btree
  syncs do not use. New seam `btree_test_fail_sync` in `btree_sync_path_raw` (Task 2); the tests
  and the regression proof use it.
- M-E: read-path assertions moved from the DEGRADED-refusal test to Task 5's test.
- M-F: confirmed `marker_slot_clear` zeroes the slot header and keeps `NNN.mk`. Assertions now use
  `object_has_pending_markers`.
- M-G: the hook now acts only on paths of the exact form `<db_root>/<dir>/<obj>/indexes/<field>/
  <NNN>.(idx|tg)` whose `(dir, obj)` is in the schema; Task 6 audits the existing damage tests.
- Minors applied: (1) registration sets the backoff; (2) a failed healer thread start is logged
  and quarantined objects stay quarantined/degraded (stated); (3) I3 reworded for the operator
  reindex; (4) and (5) documented as residuals; (7) free-pool reclaim deferred until restart,
  stated; (8) the unit test restores `server_running`; (9) Task 3's held-healer test noted as not
  exercising the healer until Task 4; (10) text-path shutdown reply specified; (11)
  `shard_db_mark_clean_if_safe` behaviour stated. Wording fixes applied (timeout subtraction;
  schema exception list).
- Minor (6) rejected: the warmup thread byte-reads `.idx`/`.tg` files into the page cache
  (`warmup_thread`, `idx_ext`) and never calls `bt_acquire`, so it cannot meet the gate or decode
  a damaged tree. Task 0 (t) re-checks.

Round 1 (blind, on rev 2): 0 blockers, 4 silent-damage majors, 6 clarity majors, 12 minors.
All checked against the code and applied in rev 3:
- M1 (shutdown hang): gate waits use 100 ms slices that re-check `server_running`; the graceful
  shutdown path broadcasts before joining workers; the healer's backoff wait wakes on the same
  broadcast. Not broadcast from `handle_shutdown`, which is a signal handler.
- M2 (unbounded waits): gate cap (decision row); a failed flag write moves the object to
  DEGRADED; worker-thread occupancy stated.
- M3 (DEGRADED writes commit): confirmed (`storage.c`/`query_bulk.c` answer "durability outcome
  pending; do not retry blindly" after their own marker is published). Writes are refused before
  any publish.
- M4: the replay skip reads the in-memory atomic `flag_durable`; no stat per record.
- M5: cursors error when the `order_by` index is unusable (`query.c`); joins recorded by Task 0
  (g); documented as errors while DEGRADED.
- M6: gap-drain assertion accepts the index storage error for readers already inside.
- M7: tasks reordered. M8: `tombstone_count` (only ever incremented) dropped from verification.
- M9: damage patterns use a child id beyond the mapping. M10: bypass = `rebuilding` state.
- Minors: NQL gate site; healer re-checks its entry; `btheal_finish` no-op for a missing entry;
  idempotent flag writes and atomic `flag_durable`; `BTHEAL_TEST_FAIL_HEAL=N`; bounded tear
  test; extract mismatch trigger; replay damage handling; gate wait deducted from the timeout;
  table cleared in `shard_db_close`; macOS rwlock residual; (dir, object) key; upgrade note.

## Plan

### Background facts (verified while planning; Task 0 re-checks the ones marked *)

- `bt_alloc_page` grows with `ftruncate` + `shard_fsync` (sparse extension) then `mremap`,
  `abort()`s on either failure, and has no error sentinel; ids come only from
  `fh->page_count++`; no free list (*).
- `bt_split_leaf` allocates before relinking; `bt_split_internal` and root creation have no
  failure path; `bt_insert_rec` returns a linked split with `*failed` set when the post-split
  insert fails; on pages below about 1160 bytes a failed separator insert leaves a child without
  a parent pointer.
- `guard_checked_page` validates one page; `bt_page` returns a zeroed stand-in and bumps
  `bt_tl_damage` only for ids beyond `map_size` (not for ids >= `page_count`); public wrappers
  turn a damage bump into `EUCLEAN`.
- `bt_extract_all` fails `EINVAL` when its walked count differs from `fh->entry_count`;
  `btree_walk_all_values` returns early when `entry_count == 0` (*). `tombstone_count` is only
  set to 0 at init and incremented in `btree_delete_locked`.
- KFM2 replay: `marker_recovery_sweep_object` -> `kf_marker_replay_entry_locked` ->
  `g_recovery_index_diff_fn` = `storage_recovery_index_diff` (`load_index_specs`,
  `apply_index_diff`, which calls `index_sync_record_fields`), then `kfm2_clear_by_path_sync`.
  `KfMarkerSlot` (32 B) holds stream/file/offset, no hash. Clearing a per-shard slot marker
  (`marker_slot_clear`) zeroes its header and keeps the `NNN.mk` file; `object_has_pending_markers`
  counts only active markers.
- Single writes and bulk requests whose own marker was published and then failed reply
  `durability outcome pending; do not retry blindly` (`storage.c`, `query_bulk.c`); the marker
  stays and is replayed later.
- `btree_sync_path` -> `durability_epoch_sync_cb(..., btree_sync_path_raw, ...)`; the existing
  `durepo_test_consume_fail` seam is only in `durepo_raw_fdatasync_file`, so no seam can fail a
  btree sync today.
- `cmd_server`: `drop_recover_all` and `shard_db_recover_before_stamp` run before `bind`/`listen`;
  `bg_threads_start` runs after `listen`; graceful shutdown closes the socket, broadcasts the work
  queue and joins the request workers; `handle_shutdown` (signal handler) sets
  `server_running = 0`. `shard_db_open` recovers before starting pools and background threads;
  `shard_db_query` goes through `dispatch_json_query`; `shard_db_close` runs `bg_threads_stop`
  first.
- `objlock_rdlock`/`objlock_wrlock` are untimed `pthread_rwlock_*` calls on a default-attribute
  rwlock (reader-preferring on glibc; the code comments that macOS prefers writers); recursive
  read locks are allowed. `resolve_timeout_ms()` returns `timeout_ms` or `TIMEOUT` x 1000.
- `mode_is_schema` = rename-field, remove-field, add-field, edit-field, vacuum, truncate,
  add-index, remove-index, backup; create-object and drop-object take `objlock_wrlock` in their
  own dispatch branches; `mode_is_write` = insert, update, delete, bulk-insert(-delimited),
  bulk-delete, bulk-update(-delimited), put-file, delete-file, sequence.
- Auto-vacuum checks `slotcask_bmfix_object_disabled` before and again after its
  `objlock_wrlock`; auto-reshard has the same pattern (*).
- `dispatch_nql_query` serves only find/count/aggregate and takes `objlock_rdlock` or
  `objlock_rdlock_many`.
- The warmup thread byte-reads `.idx`/`.bm`/`.tg` files into the page cache and does not call
  `bt_acquire` (*).
- Cursor find errors when `order_by` has no usable btree index (`query.c`).
- Index shard files are `<eff_root>/<obj>/indexes/<field>/%03x.idx` (`storage.c`
  `build_idx_path`) and `%03x.tg` (`trigram.c` `tg_build_path`): three lowercase hex digits
  (four once an id passes 0xfff, which `index_splits_for` never reaches, max 128).
- `bt_acquire_impl` opens a file (`bt_open_file_ex`) on a writer cache miss while holding the
  global `bt_cache_lock`.
- `cmd_restore` takes `objlock_wrlock` itself for the whole call; swap, directory-sync and
  swap-marker failures go to `restore_abandon` (rollback to the old instance); after
  `/* COMMITTED */` the restored data is live (a later install failure is reported as
  "restore committed but ..."). `cmd_create_object` returns early with "object already exists"
  (or status `exists` with `if_not_exists`). Create and drop run under `objlock_wrlock` taken in
  their dispatch branches. `cmd_backup` copies `data/`, `indexes/`, `metadata/` with `cprf`,
  which copies dot-files.
- `parallel_for` runs inline when the pool is not running (*: confirm the startup rollback
  reindex relies on this).
- `build.sh` lists daemon and library sources explicitly.

### Invariants (every task preserves these)

- **I1 (Task 0 proves it).** Every in-place mutation of a live `.idx`/`.tg` file happens while a
  durable, uncleared KFM2 marker names a record whose hash routes to that file, and that marker
  is cleared only after a successful `btree_sync_path` of that file.
- **I2.** A replayed marker's btree/trigram diffs are skipped only when the object has a btheal
  entry with `flag_durable == 1`. `flag_durable` is set only after this process fsynced the flag
  file and the `indexes/` directory (also for a flag found on disk at startup or in a restored
  tree).
- **I3.** `.btheal-pending` is removed only by `reindex_one_object_locked` after a successful
  strict, non-composites-only reindex, run under the object write lock while every write to the
  object is excluded (healer: after sweeping the markers; operator `reindex`: kept markers replay
  idempotently after it). Never removed as stale.
- **I4.** No client request touches a damaged index of an object, except (a) requests already
  inside when runtime damage is detected, whose btree access to that object fails `EUCLEAN`
  (the existing index storage error), and (b) reads of a DEGRADED object, which use a scan.
- **I5.** No write or schema request runs its command on a QUARANTINED or DEGRADED object: the
  post-lock check sends it back to the gate (QUARANTINED) or refuses it (DEGRADED) before any
  marker or segment is published. Exempt: `put-file`, `delete-file`, `sequence`, `backup`,
  `reindex`, `drop-object`, `restore`, `create-object` (see Task 4).
- **I6.** A thread never waits at the gate while holding an object lock, a btree lock or the
  btheal mutex; the healer and the detecting thread never wait on the gate.
- **I7.** An entry describes one object instance: `drop-object`, `create-object` and `restore`
  clear it under the object write lock, only on their success paths; every failure or
  rollback path leaves it unchanged. A backup of an object with an entry carries the flag.
- **I8.** No added syscall, sync or lock on the happy path; the only added cost is relaxed
  atomic loads of `g_btheal_active`.

### Task 0 (diagnostic, halt on mismatch)

Record findings in `PLAN_NOTES.md`. Halt (write the mismatch and stop) on (a), (b), (c), (e),
(g), (h), (i), (p) if they do not hold as stated; the rest are recorded and used by later tasks.

- (a) I1: enumerate every call chain reaching `btree_insert`, `btree_insert_batch`,
  `btree_delete` and the in-place branch of `btree_bulk_merge` on a live path (start from
  `btree_idx_insert/_delete`, `tg_idx_insert/_delete`, `write_index_entry`,
  `delete_index_entry`, `update_idx_fn`, `index_thread_fn`, `query_bulk.c`
  `idx_build_field_worker`/`idx_build_worker`, `typed_bulk_insert.c`, `apply_index_diff`). For
  each: the marker it runs under, where that marker becomes durable, and the sync before its
  clear. Confirm single writes on indexed objects publish a marker. Any in-place live-file
  mutation outside a marker: halt.
- (b) Pages are never reused.
- (c) Segment records named by a marker are durable before the marker is published; name the
  existing reader of a record's 16-byte hash at (stream, file, offset).
- (d) Every reader of `BtFileHeader.entry_count`, and whether `bt_extract_all`'s count excludes
  tombstoned entries (the verifier uses the same definition).
- (e) After the replay loop in `shard_db_recover_before_stamp`, the bt cache works and
  `reindex_object_durable_checked_ex` runs correctly with pools not started (precedent: the
  rollback reindex in `rebuild_recovery`); `marker_recovery_sweep_object` and the reindex are
  safe under `objlock_wrlock` while serving.
- (f) Whether reindex ever `bt_acquire`s a live `.idx`/`.tg` (not `init_temp`), and from which
  threads. Recorded; the `rebuilding` state covers any thread.
- (g) Every read decision point that selects a btree or trigram index (planner leaves,
  `pick_index_for_leaf`, intersect/keyset builders, explain, cursor/`order_by`, joins by indexed
  field, aggregate and count index paths, CAS guards via `btree_guard_eq`) and whether each
  derives from `field_has_index_type` / `field_index_type` / `pick_index_for_leaf`. Record what
  each does when the index is absent: scan fallback, or the exact error string (joins:
  `query_join.c`). Halt only if a site reads a btree with no decision point to gate.
- (h) Every place a client request acquires an object lock, reachable from
  `dispatch_json_query` (including the `describe-object`, create/drop and join branches),
  `dispatch_nql_query`, the text dispatch, and `shard_db_query`. For each: whether it is the
  request's first object lock (gate site) or a nested one, and where the bmfix post-lock check
  sits for it (re-check site). Nested acquisitions of a *different* object: halt. Nested
  acquisitions of the *same* object: record them (macOS writer-preference residual).
- (i) Today's behaviour after a failed `btree_sync_path` inside a window: is the sync retried
  in-process and the marker then cleared? The design no longer depends on the answer (the flag
  is durable before `btree_sync_path` returns the failure, and the quarantined path then blocks
  every later sync of that file, so no retry can succeed and clear the marker), but **halt** if
  any caller can clear a window's marker after a failed btree sync without calling
  `btree_sync_path` again for that file (that would bypass both).
- (j) The damage classifications in `bt_open_file_ex` (zero-size / magic-0 shard -> `EINVAL`).
- (k) Every scanner of `<obj>/indexes/` entries and how it treats dot-files.
- (l) `cmd_restore` copies `indexes/`, how it handles `.bmfix-disabled`, which lock it runs
  under, its `restore_abandon` paths and `/* COMMITTED */` point, and its existing fault seams;
  `cmd_drop_object` / `cmd_create_object` success and error returns and any drop fault seam
  (note: create clears a leftover entry only at success, so during the create a stale entry
  would block live-path `bt_acquire` of the new object's index files; record whether create
  acquires any live index file (shards are created lazily, so likely none) and, if it does, move
  the clear to just after the not-exists check);
  `cmd_backup`'s copy and error/cleanup path; whether `backup` ever `bt_acquire`s a live index
  file.
- (m) Every source list that must gain `src/db/btheal.c` (`build.sh` daemon, library, test
  binary; CI or macOS scripts).
- (n) The functions that emit `stats` and `stats-prom`.
- (o) What `resolve_timeout_ms() == 0` means, the exact statement-timeout document on the JSON
  and text paths (`query_timeout`), and any existing reply for a request refused at shutdown.
- (p) **Startup ordering (user requirement).** `shard_db_recover_before_stamp` returns before
  `socket`/`bind`/`listen` and `bg_threads_start` in `cmd_server`, also with `daemonize` (record
  whether recovery runs before or after the fork and that any readiness signal follows
  `listen`); `shard_db_open` recovers before pools, background threads and its return. Halt if a
  client can reach the database before recovery returns.
- (q) Where `slot_try_acquire` and the request worker are taken relative to the gate sites; the
  number of request workers (`THREADS`).
- (r) `put-file`, `delete-file`, `sequence` never publish a KFM2 marker or touch a record index.
  If one does, it is refused while DEGRADED and re-gated while QUARANTINED like other writes
  (record the change; no halt).
- (s) Every write entry point the bmfix gates do not cover (for example NQL, if a write mode
  exists there by the time of execution).
- (t) The warmup thread never calls `bt_acquire` on a live index file; if it does, it skips
  objects with any btheal state (no log).
- (u) `shard_db_mark_clean_if_safe` is the only writer of the clean stamp (called from
  `cmd_server`'s shutdown and `shard_db_close`); record any other `clean_flag_write` caller, which
  then gets the same btheal check (Task 4).

### Task 1: structural verifier (test first)

Test `test-btheal-verify-tears` (new file `src/test/cases/test_btheal_verify.c`, in-process,
unit style, own tmp dir, removes what it creates; target under 400 lines, runtime under 2 s:
at most 3 splits x 2^8 subsets of a file of under 64 pages). Pin `bt_page_size` to 4096 and
restore it after. Insert deterministic keys via `btree_insert`; copy the file before each
insert; when `page_count` grows, the changed set is every page whose bytes differ, every new
page, and page 0 (k <= 8; if a split changes more, use the first 8 changed pages and keep the
rest at their "after" version). For each subset: write the "before" file with that subset's
"after" pages, `btree_cache_invalidate`, `btree_verify_file`. Assert: `BT_VERIFY_DAMAGED`, or
the entry multiset of an ascending `btree_range` walk and the reverse of a descending walk both
equal the before-set or the after-set. Cover a leaf split, an internal split (height 3) and a
root split. Targeted cases: zeroed page referenced by a parent, child id >= `page_count`, leaf
chain cycle, `prev_leaf` mismatch, wrong `last_leaf_page`, out-of-order keys across leaves,
`entry_count` off by one (expects `BT_VERIFY_COUNTERS`, then `BT_VERIFY_OK` after the fix).
The tmp dir is not under any schema object, so no damage hook acts (Task 2 rule).

Implement in `btree.c`, declared in `btree.h`:

```c
typedef enum { BT_VERIFY_OK = 0, BT_VERIFY_COUNTERS = 1, BT_VERIFY_DAMAGED = 2 } bt_verify_result;
typedef struct {
    uint64_t live_entries, tomb_entries;   /* walked */
    uint32_t pages_reached, orphan_pages;  /* orphans are allowed (torn-but-harmless split) */
    char     reason[128];                  /* first failure, for the log */
} BtVerifyReport;
/* Read-only unless fix_counters: then a COUNTERS result rewrites entry_count from the walk
   under the writer lock and shard_fdatasyncs the file (returns -1 if that fails). Returns -1
   (errno) on open failure, which callers treat as DAMAGED. Opens through bt_acquire with the
   btree_set_fault_suppress(1) for the whole call (no hook is called, blocked check
   skipped), then its own checked traversal: never the unchecked bsearch helpers and never
   the public wrappers. */
int btree_verify_file(const char *path, int fix_counters,
                      bt_verify_result *out, BtVerifyReport *rep);
```

Checks (bounds-checked; every page goes through `guard_checked_page`, which rejects a zeroed
page since its `data_end` is below the slot area):
1. Header: magic accepted by `bt_open_file_ex`; `page_count >= 2`;
   `page_count * bt_page_size <= map_size`; `root_page`, `last_leaf_page` in `[1, page_count)`.
2. Iterative DFS from the root (explicit stack, depth cap `height` + 1): children (leftmost in
   `next_leaf`, then entry children) not yet visited (visited bitmap; a revisit is damage);
   separators within the parent's `(value, hash)` bounds; every leaf at depth `height`.
3. Each leaf: `page_type == 1`, decoded with `leaf_iter_*` (a `bt_tl_damage` bump is damage);
   entries strictly increasing by `(value, hash)` including tombstones; within bounds; live
   entries counted per Task 0 (d).
4. Leaf chain from the first DFS leaf via `next_leaf`, at most `page_count` steps: equals the
   DFS leaf order; each `prev_leaf` is the predecessor (first: 0); the last equals
   `last_leaf_page` and has `next_leaf == 0`.
5. Counters: `entry_count` equals the live count; only this failing (1-4 clean) gives
   `BT_VERIFY_COUNTERS`. `tombstone_count`, `insert_count`, `delete_count` are lifetime counters
   and are not checked.

Edge cases: empty tree (root leaf, count 0) is OK; callers skip absent shards (created lazily);
other `INDEX_PAGE_SIZE` values work, but completeness is claimed only for page-atomic writes.

### Task 2: btheal state, gate, flag file, btree hooks, test seams (test first)

Test `test-btheal-state` (unit, in-process; saves `server_running` at entry and restores it on
every exit path; calls `btheal_reset()` before each part and at the end, so the table is empty
for later cases under `--jobs 1`):
- flag write/exists/remove round trip with directory fsync; `btheal_flag_make_durable` on an
  existing unsynced file succeeds and on a missing file returns -1 `ENOENT`;
- `btheal_init(db_root)` with the case's root (the case saves the previous root with
  `btheal_root_get` and restores it on every exit, since the runner's process-wide `ShardDb`
  uses it); negative paths first, each asserting
  `g_btheal_active == 0` afterwards: `btheal_quarantine_path` on `/tmp/x/000.idx`,
  `<db_root>/d/o/indexes/f/001.bm`, `.../f/0g1.idx`, `.../f/1.idx`, `.../f/00A.idx` (uppercase),
  `<db_root>/d/o/foo/f/001.idx` creates nothing. Then `.../d/o/indexes/f/00a.idx` (hex shard 10)
  creates entry `(d, o)` QUARANTINED with `flag_durable == 0`; `btheal_path_blocked` is true for
  `d/o`'s `00a.idx` and `00f.tg`, false for `d/p`, and false while the entry's `rebuilding` is
  set (fails without the hex rule: `00a` would be skipped). Calling it from a thread whose `g_db`
  is NULL works (it uses the captured root);
- `btheal_register_flagged` twice on one object leaves one entry with `flag_durable == 1`;
  `btheal_register_degraded_unflagged` on an absent object inserts DEGRADED with
  `flag_durable == 0`; every insert bumps the entry generation;
- `btheal_gate_wait` with timeout 50 ms returns `ETIMEDOUT` while QUARANTINED; returns 0 at once
  after `btheal_finish(..., gen, 1)` and after `btheal_finish(..., gen, 0)` (DEGRADED); a thread blocked in it
  wakes on finish, and returns `ESHUTDOWN` within 150 ms after `server_running = 0` and
  `btheal_shutdown_wake()`;
- `btheal_finish` and `btheal_clear_gen` on a missing entry or with a stale generation leave the
  table unchanged; `btheal_clear` (unconditional) removes any generation; `g_btheal_active`
  returns to 0 after the last removal;
- with the table at capacity (`btheal_reserve` not called for a new object), quarantine still
  records the object through the overflow slot (below) and `btheal_object_state` reports
  QUARANTINED for it;
- `btheal_ensure_flag(path)` after a quarantine writes the flag, sets `flag_durable`, and a second
  call does no I/O (seam counter); with `btheal_test_fail_flag_write(1)` it returns -1 and the
  entry becomes DEGRADED;
- `btree_test_fail_sync(1, "d/o/indexes/f/", EIO)` makes the next `btree_sync_path` of a matching
  path fail with `EIO`, creates the entry, and the flag file exists and `flag_durable == 1`
  before `btree_sync_path` returns; the next `btree_sync_path` of that path fails `EUCLEAN`
  (blocked) without a second fault.

New `src/db/btheal.c`, declarations in `types.h` (added to every list from Task 0 (m)):

- Entries keyed by `(dir, object)` (tenant directory name and object name, so keys from dispatch
  and from index paths always match). Fields: `state` (QUARANTINED, DEGRADED),
  `uint64_t gen` (from a global counter, new value on every insert), `_Atomic int flag_durable`,
  `_Atomic int rebuilding`, `int logged` (read and set under the mutex; the log line is emitted
  after unlocking), `next_attempt_ms`, `backoff_ms`, `fail_count`, `err`, `reason[96]`,
  `path[PATH_MAX]` (first faulting file). Storage is a preallocated array (round 5 minor 1):
  `btheal_init` sizes it to the number of schema objects + 64; `btheal_reserve()` (called by
  `cmd_create_object` under the object write lock, before the object becomes visible; failure
  fails the create with its existing out-of-memory error) grows it outside any fault path, so
  quarantine never allocates. If an insert still finds no free slot, it sets the sticky
  `g_btheal_overflow` (one atomic; `btheal_object_state` and `btheal_path_blocked` then treat
  every object as QUARANTINED, the gate holds everything and the healer runs a strict reindex of
  every object, logging `BTHEAL-OVERFLOW`), so damage is never unrecorded. One mutex
  `g_btheal_mu` and one condvar `g_btheal_cv`; every wake-up is `pthread_cond_broadcast` (gate
  waiters and the healer share the condvar; round 5 minor 2). **`g_btheal_mu` is a strict leaf lock: no I/O, no logging, no allocation that
  can block indefinitely, and no other lock is ever taken while it is held.** Any thread may take
  it while holding any other lock (including `bt_cache_lock`, a btree writer lock or an object
  lock). `_Atomic int g_btheal_active` = entry count.
- `void btheal_init(const char *db_root)`: copies the root into a static buffer and preallocates
  the table (called first in `shard_db_recover_before_stamp`); `btheal_root_get` returns it.
  `btheal_reset` empties the table and keeps the root; the next open calls `btheal_init` again. Path checks use
  this copy, never `g_db_root`/`build_effective_root` (which read the thread-local `g_db`; round
  4 minor 4).
- Path rule (review M-G, round 3 B1). Shape check (string work only): the path starts with
  `<root>/`; the remaining components are exactly `<dir>/<obj>/indexes/<field>/<hhh>.idx` or
  `.tg`, where `<hhh>` is exactly three characters from `[0-9a-f]` (the `%03x` form of
  `build_idx_path`/`tg_build_path`) and `<dir>`, `<obj>` pass the existing name validators.
  Schema membership and the shard bound (`< index_splits_for(splits)`) are checked by the healer
  under the object write lock (Task 4), which clears entries that fail them.
- `int btheal_object_state(const char *dir, const char *object)`: 0 if `g_btheal_active == 0`,
  else the state under the mutex (0 = none). Preserves `errno`.
- `int btheal_path_blocked(const char *path)`: 0 if `g_btheal_active == 0` or the shape check
  fails; else 1 iff an entry exists for `(dir, obj)` and `rebuilding == 0`. While any entry
  exists, every live btree acquire parses its path and takes `g_btheal_mu` briefly; the critical
  section is a short array scan, entries are rare and short-lived, and the cost disappears with
  the last entry (round 5 minor 6, accepted and documented).
- `int btheal_replay_skip(const char *dir, const char *object)`: 1 iff an entry exists with
  `flag_durable == 1` (I2).
- `int btheal_gate_wait(const char *dir, const char *const *objects, int n, uint32_t budget_ms,
  uint32_t *waited_ms)`: fast path when `g_btheal_active == 0`. Otherwise, while any named
  object is QUARANTINED and `server_running`: `pthread_cond_timedwait` in slices of at most
  100 ms until `budget_ms` (the caller's remaining gate budget, Task 4) is used up. Returns 0
  once none is QUARANTINED (absent or DEGRADED); -1 `ETIMEDOUT` when the budget is used up; -1
  `ESHUTDOWN` when `server_running == 0`. Reports `*waited_ms`. Counts
  `index_heal_gate_waits_total` / `_timeouts_total`.
- `void btheal_quarantine_path(const char *path, const char *reason, int err)` (the damage hook;
  round 4 C1 resolved by making it I/O-free): shape check; under the mutex, if no entry exists,
  insert QUARANTINED (`flag_durable = 0`, new `gen`, `backoff_ms` 60000, `next_attempt_ms` now,
  `logged = 0`, copy `reason`, `path`, `err`); an existing entry is left as is; broadcast
  `g_btheal_cv`; unlock. Bump `index_heal_quarantines_total` (atomic) on insert. It does no file
  I/O, no logging and takes no lock other than `g_btheal_mu`, so it is safe to call directly at
  the fault site, whatever btree locks the thread holds, including under `bt_cache_lock`. The
  `BTHEAL-QUARANTINE` log line is emitted by the healer; the flag is written by
  `btheal_ensure_flag` at the public call's exit (below), with the healer and shutdown as
  backstops. Never waits (I6).
- `int btheal_ensure_flag(const char *path)` (round 5 Major 1): shape check; snapshot the entry
  for `(dir, obj)`; none, or `flag_durable == 1`: return 0 with no I/O. Else
  `btheal_flag_write(<root>/<dir>/<obj>)`; success: `btheal_set_flag_durable(dir, obj, gen)`,
  return 0; failure: `btheal_finish(dir, obj, gen, 0)` (DEGRADED), return -1 (the caller keeps
  its own error). Called with no btree writer lock, no mutation lock and no `bt_cache_lock`
  held; the caller may hold the object's `objlock` read lock, other files' btree read locks (a
  nested call inside a callback) and, in bulk pipeline tasks, its kf-shard writer gate. It takes
  no btree lock, so none of these can deadlock; the write costs one fsync and one directory
  fsync on a rare path.
- `int btheal_flush_flags(void)`: for every entry with `flag_durable == 0`, write its flag
  (outside the mutex, generation-checked as above); returns -1 if any is still missing.
- `int btheal_all_flags_durable(void)`: 1 iff `g_btheal_overflow == 0` and every entry has
  `flag_durable == 1`.
- `int btheal_flag_write(const char *data_dir)`: `<data_dir>/indexes/.btheal-pending`,
  `O_CREAT|O_TRUNC`, `shard_fsync`, close, `fsync_dir(indexes)`; idempotent.
  `btheal_flag_exists/_remove(data_dir)`: same shape as `slotcask_bmfix_disabled_*`.
- `int btheal_flag_make_durable(const char *data_dir)`: open the existing flag, `shard_fsync`,
  close, `fsync_dir(indexes)`; -1 with errno on failure (review M-C).
- `int btheal_register_flagged(const char *dir, const char *object)`: `btheal_flag_make_durable`
  first; on failure return -1 and insert nothing. On success: if an entry exists, set its
  `flag_durable = 1` and keep its state and `gen`; else insert QUARANTINED with
  `flag_durable = 1`, new `gen`, `backoff_ms` 60000, `next_attempt_ms` now. Broadcast.
  Idempotent.
- `void btheal_register_degraded_unflagged(const char *dir, const char *object)`: insert (or set)
  DEGRADED with `flag_durable = 0`, `backoff_ms` 60000, `next_attempt_ms` now + 60000; broadcast
  (restore post-commit failure, Task 4).
- `int btheal_snapshot(const char *dir, const char *object, BthealSnap *out)`: copies `state`,
  `gen`, `flag_durable` under the mutex (healer and tests).
- `void btheal_finish(const char *dir, const char *object, uint64_t gen, int ok)`: missing entry
  or `gen` mismatch -> no-op; ok -> remove it and decrement `g_btheal_active`; not ok -> state
  DEGRADED, `fail_count++`, `next_attempt_ms = now + backoff_ms`, then double `backoff_ms` (cap
  3600000). Broadcast. `void btheal_set_flag_durable(dir, object, gen)`: sets `flag_durable = 1`
  only if the entry's `gen` matches (round 4 minor 2).
- `void btheal_clear(const char *dir, const char *object)`: unconditional remove without
  touching files, only for callers that hold the object write lock and have just replaced or
  rebuilt the instance (drop, create, restore, `reindex_one_object_locked`); no-op if missing;
  broadcast. `void btheal_clear_gen(const char *dir, const char *object, uint64_t gen)`: removes
  only if the entry's `gen` matches (healer; round 5 Major 2).
- `void btheal_shutdown_wake(void)`: broadcast. `void btheal_reset(void)`: clear the table,
  `g_btheal_active = 0`, `g_btheal_overflow = 0`; the root is kept (from `shard_db_close` after
  `shard_db_mark_clean_if_safe`; a later `shard_db_open` calls `btheal_init` and re-derives state
  from disk).
- Test seams (TEST_BUILD, `test_control.c` ctl messages, inert unless armed):
  `btheal_test_quarantine(dir, obj)` (quarantine without a real fault), `btheal_test_hold(stage)`
  with stages `before-flag` (healer parks before its flag write), `before-lock` (before
  `objlock_wrlock`), `after-lock` (after it, before the sweep), each until released or until
  `server_running == 0`; a hold released by shutdown makes the healer exit at once without
  further work (in `after-lock` it unlocks first), so shutdown tests see only the shutdown path;
  `btheal_test_fail_heal(n)` (fail the next n attempts), `btheal_test_set_backoff_ms(ms)` (fixed
  backoff: disables doubling while armed, and reschedules every pending entry's
  `next_attempt_ms` to now + ms; round 5 minor 5),
  `btheal_test_fail_flag_write(n[, path_substr])` (fails the next n calls of
  `btheal_flag_write` or `btheal_flag_make_durable` whose path contains `path_substr`, all calls
  if omitted), `btheal_test_set_gate_cap_ms(ms)`,
  `btheal_test_pending_markers(dir, obj)` (replies `object_has_pending_markers` for the object:
  1, 0 or -1), `dispatch_test_park(mode, dir, obj)` (parks the next matching request in
  `dispatch_json_query` after the gate and before its first object lock, until released),
  `btheal_test_fail_sweep(n)` (the healer's sweep call returns -1 without running); in `btree.c`
  `btree_test_fail_sync(n, path_substr, err)`, applied to the `shard_fdatasync` result inside
  `btree_sync_path_raw` (review M-D). db.env knobs for startup-time use:
  `BTHEAL_TEST_FAIL_HEAL=n`, `BTHEAL_TEST_FAIL_FLAG_WRITE=n` (same coverage as the ctl seam),
  `BTHEAL_TEST_BACKOFF_MS=ms`.

In `btree.c`, hooks registered by a constructor in `btheal.c` (the `g_recovery_index_diff_fn`
pattern): `btree_set_live_hooks(int (*blocked)(const char *), void (*damaged)(const char *,
const char *, int))`. The suppress flag lives in `btree.c` (round 4 minor 7):
`static __thread int bt_tl_suppress` with `void btree_set_fault_suppress(int on)`; while set,
neither hook is called.
- `bt_acquire_impl`: for non-`init_temp` acquires and `!bt_tl_suppress`, `blocked(path)` ->
  `errno = EUCLEAN`, -1, before touching the cache. This branch never calls `damaged`.
- Fault sites call `damaged(path, reason, err)` directly (it is I/O-free; no deferral, no
  thread-local slot, so nothing can go stale on a reused thread), live files only, never temp
  builders, fixed reason strings:
  - `btree_insert`, `btree_insert_batch`, `btree_delete`: when the damage counter moved or the
    torn flag (Task 6) is set, at the wrapper (after the work, before returning);
  - the public read entry points that today turn a damage bump into `EUCLEAN` (confirmed: the
    `damage0` wrappers of `btree_search`, `btree_range_ex` (and `btree_range`, which calls it),
    `btree_range_desc_ex`, `btree_guard_eq`, `btree_walk_all_values`, `btree_range_iter_next`):
    at the point the wrapper sets `EUCLEAN`, with its path (`btree_range_iter_next` uses the path
    now stored in the iterator);
  - `btree_range_iter_open` (round 5 Major 4, a pre-existing silent gap): today it runs
    `iter_seek_fwd` with no damage check, and `btree_range_iter_next` samples the counter only
    after the open, so seek-time damage yields a silently empty or short iterator (cursors,
    `btree_walk_ordered_ranges` including its reopen after a release, aggregate iterators). New:
    `BtRangeIter` gains `char path[PATH_MAX]` (copied at open); `btree_range_iter_open` samples
    `bt_tl_damage` before and after `iter_seek_fwd`; on a change it calls the hook, releases and
    frees the iterator and returns NULL with `errno = EUCLEAN` (callers already treat NULL from an
    existing shard as a failure). The DESC branch defers its leaf collection to the first next
    call, which the `_next` wrapper already covers;
  - `btree_sync_path_raw`: only when `shard_fdatasync` itself fails (the flusher records it; a
    coalescing peer that only receives the round's errno does not; acquire failures such as
    `EAGAIN` or the blocked `EUCLEAN` are not faults) ("fdatasync failed");
  - `bt_open_file_ex` damage classifications (Task 0 (j)) ("damaged shard file");
  - `bt_extract_all` returning `EINVAL` for the count mismatch or a chain fault ("extract walk
    mismatch").
  Never on `ENOMEM`, `ENOENT`, `EMSGSIZE` or any acquire failure. The errno each caller returns
  is unchanged (except `btree_range_iter_open`, which now fails instead of returning a short
  iterator).
- Flag points: every public entry point above, plus `btree_sync_path` and `btree_bulk_merge`,
  calls `btheal_ensure_flag(path)` (for `btree_walk_ordered_ranges`, each range's path) just
  before returning a failure, after its own `bt_release`, mutation unlock and any `bt_cache_lock`
  section; for `btree_sync_path` this is after `durability_epoch_sync_cb` returns, for every
  caller whose round failed (the flusher recorded the fault; peers see the entry). So a sync
  fault's flag is durable before the window can react to the failure.

### Task 3: shared reindex helper and the rebuilding state (test first)

Test `test-btheal-reindex-clears` (daemon): `btheal_test_quarantine` an object (with
`btheal_test_hold(before-lock)` armed; until Task 4 adds the healer the hold has nothing to park,
so this test does not exercise the healer); a composites-only `reindex <dir> <obj>` leaves flag
and entry; a full one succeeds and removes both.

- `index.c`: factor the per-object body of `cmd_reindex` (lock excluded) into
  `int reindex_one_object_locked(const char *eff_root, const char *dir, const char *obj, int
  composites_only, int *out_n, int *out_skipped)`, identical bmfix handling. The caller holds
  `objlock_wrlock`. If an entry exists, it sets `rebuilding = 1` before the rebuild and clears it
  after (any thread, including `parallel_for` workers, then passes `btheal_path_blocked`; safe
  because the write lock keeps every request out). On success and not composites-only: remove
  `.btheal-pending` (failure = failed object, flag stays, I3) and `btheal_clear(dir, obj)` (the
  rebuild ran under the write lock on the current instance, so any generation is healed).
  `cmd_reindex` output is unchanged.
- Bypass rule: `rebuilding` is the only bypass. Every other `objlock_wrlock` holder that could
  touch btrees (`mode_is_schema` modes except `backup`; auto-vacuum; auto-reshard) is kept off a
  QUARANTINED or DEGRADED object by the checks in Task 4: the dispatch gate before the lock, the
  post-lock re-check after it (re-gate or refuse), and the auto threads' check before and after
  their `objlock_wrlock`. So none of them runs with `rebuilding == 0` on such an object and none
  can reach `rebuild_txn_abort_or_fail_stop` through a blocked index. `backup`, `drop-object`,
  `create-object` and `restore` do not `bt_acquire` live index files (Task 0 (l)).

### Task 4: healer thread, gate, post-lock re-check, lifecycle (test first)

Tests (daemon; quarantine via `btheal_test_quarantine` unless stated; "no active marker" means
the `btheal_test_pending_markers` ctl reply is 0):
- `test-btheal-write-waits-during-heal`: healer held after the lock; `insert` with `timeout_ms`
  20000; no reply after 300 ms; release; the insert succeeds; `get` returns it.
- `test-btheal-write-timeout-during-heal`: healer held after the lock for 1 s; `insert` with
  `timeout_ms` 200 gets `query_timeout`; after release, `get` of that key reports missing, no
  active marker, and a retry succeeds.
- `test-btheal-gate-cap`: `btheal_test_set_gate_cap_ms(300)`, `TIMEOUT=0`, healer held: a `get`
  returns `query_timeout` after 300-1000 ms.
- `test-btheal-regate-after-lock`: arm `btheal_test_hold(before-lock)`; `dispatch_test_park`
  parks one `insert` after it passed the gate and before its object lock; quarantine the object
  (the healer parks before `objlock_wrlock`, so the object lock is free); release the insert: it
  takes the read lock, the re-check sends it back to the gate, and it waits; assert after 300 ms:
  no reply, no active marker, `get` missing. Release the healer: the heal runs, the insert then
  succeeds. Same with `add-index` (it re-gates instead of running a rebuild). Without the re-check
  the insert runs against the blocked index and replies "durability outcome pending" (fails).
- `test-btheal-gap-drain`: healer held before the lock; four reader threads loop indexed finds on
  the object; quarantine it with `btree_test_fail_sync` on one indexed insert; release: the healer
  gets the lock within 2 s; every reader reply is complete and correct, `query_timeout`, or the
  existing index storage error (readers already inside, I4 (a)); never a short result.
- `test-btheal-degraded-refuses`: `btheal_test_fail_heal(1)` -> DEGRADED. For `insert`, `update`,
  `delete`, `bulk-insert`, `bulk-update`, `bulk-delete`, `add-index`, `vacuum`, and the text-path
  `insert` and `bulk-insert`: the reply is the DEGRADED error; afterwards no active marker, the
  object's segment file sizes and `count` are unchanged, and `get` of each key shows the
  pre-request state. `get`, `backup`, `put-file` succeed. With `btheal_test_set_backoff_ms(200)`
  the retry heals and the same writes succeed.
- `test-btheal-heal-retry`: `btheal_test_fail_heal(2)`, backoff 200 ms: two `BTHEAL-REBUILD ...
  failed` lines, `index_heal_failures_total == 2`, then success and flag gone.
- `test-btheal-lifecycle` (each part starts from a DEGRADED object, heal failures armed):
  (a) `drop-object` then `create-object` with the same name: writes succeed at once,
  `index_heal_active == 0`, no flag. (b) `create-object` of the live name (error "object already
  exists") and with `if_not_exists` (status `exists`): the entry is still DEGRADED and writes are
  still refused. (c) `drop-object` failing through an existing drop fault seam (Task 0 (l) names
  it; if none exists, add `query_schema` TEST_BUILD seam `drop_test_fail_next`): entry still
  DEGRADED. (d) `restore` of a backup taken while healthy and without a flag (the backup taken
  before the damage): writes succeed, entry gone. (e) `restore` forced to abandon through the
  existing restore fault seams (swap failure, `restore_abandon` path): entry still DEGRADED,
  `explain` still shows a scan, a direct `btree_search` still fails `EUCLEAN`. (f) restore of a
  backup taken while DEGRADED: entry QUARANTINED, heal runs. Parts (b), (c), (e) fail if the
  clear happens at command entry.
- `test-btheal-backup-unflagged`: `btheal_test_set_backoff_ms(200)` and
  `btheal_test_fail_flag_write(1000, "<obj>/indexes/")` (path-scoped: matches the live object's
  flag path, not `<obj>/backup/<ts>/indexes/`), then `btheal_test_quarantine`: every healer flag
  retry fails, so the object stays DEGRADED with `flag_durable == 0` and no flag on disk (poll
  `index_heal_degraded == 1` and assert the live flag file is absent). `backup`: the backup's
  `indexes/` contains `.btheal-pending`. Disarm; the next retry writes the flag and heals.
  `restore` that backup: entry QUARANTINED, heal runs, indexed `find` complete. Fails without the
  backup change (the restored tree has no flag, restore registers nothing, torn indexes served).
- `test-btheal-sweep-fails`: `btheal_test_fail_sweep(1)`, `btheal_test_quarantine` with the
  default 60 s backoff, so the second attempt cannot start during the assertions (round 5
  Major 5). Poll until `index_heal_failures_total == 1`; assert `index_heals_total == 0`, the flag
  is present, no `BTHEAL-REBUILD ... rebuilt` line. Then `btheal_test_set_backoff_ms(200)`
  (reschedules the entry to now + 200 ms); the retry heals. Fails if the reindex ran after the
  failed sweep (the flag would be gone after the first attempt).
- `test-btheal-clean-stop-flag` (round 5 Major 1): (a) arm `btheal_test_hold(after-lock)`;
  `btheal_test_quarantine` objects A and B together (no public btree call, so no
  `btheal_ensure_flag`); when the healer parks inside its first attempt (either object), both
  flag files already exist (the flag pass precedes every attempt). (b) `btheal_test_quarantine` B with `btheal_test_hold(before-flag)` armed; `stop`:
  the shutdown flush writes B's flag, the clean stamp is written, and the next start heals B
  before listen. (c) as (b) with `btheal_test_fail_flag_write(1000, "<B>/indexes/")`: `stop`
  leaves no clean stamp and logs `BTHEAL-SHUTDOWN`. Fails without the shutdown flush (b: no flag,
  restart serves B unhealed) and without the stamp refusal (c: clean stamp written).
- `test-btheal-shutdown`: healer held after the lock with two gate waiters; `stop`; waiters get
  the shutdown reply within 1 s; the hold is released by the shutdown and the daemon exits within
  10 s; a second run stops while a heal attempt runs unheld on a larger object (shutdown waits for
  it, documented) and a third during the healer's flag-write backoff.

Implementation:
- `btheal_thread` (`btheal.c`): on entry bind the thread-local `g_db = g_shard_db_instance` and
  point `g_out` at `/dev/null` (as `warmup_thread` and the auto threads do), so the reindex's
  `OUT` writes go nowhere. Wait on `g_btheal_cv` with a timeout equal to the earliest
  `next_attempt_ms` (slices of at most 100 ms that re-check `server_running`). Each loop
  iteration first runs a **flag pass** over every entry with `flag_durable == 0`, regardless of
  `next_attempt_ms` (the flag step below, for each), so no flag waits behind another object's
  heal for longer than one attempt (round 5 Major 1). Then, for each due entry, take a snapshot
  (`btheal_snapshot`: state, `gen`, `flag_durable`) and use that `gen` for every later update,
  so results never land on a newer instance's entry:
  - not yet logged: emit `BTHEAL-QUARANTINE <dir>/<obj>: <path>: <reason> (errno=E); indexes
    disabled for reads; new requests wait for the automatic rebuild` (ERROR) once, set `logged`;
  - `flag_durable == 0`: `objlock_rdlock(eff_root, obj)` (the healer never uses the gate;
    QUARANTINED objects admit no new requests and DEGRADED ones only readers and refused writers,
    so this lock is not held up by a rebuild), re-snapshot; if the entry is gone or `gen` differs,
    unlock and continue; if the object's directory or schema line is gone,
    `btheal_clear_gen(dir, obj, gen)` while still holding the lock, then unlock; else
    `btheal_flag_write(<eff_root>/<obj>)`, unlock. Success:
    `btheal_set_flag_durable(dir, obj, gen)`. Failure: log `BTHEAL-FLAG <dir>/<obj>: cannot
    persist rebuild flag (errno=E); writes refused until it can be written` (ERROR), then
    `btheal_finish(dir, obj, gen, 0)` (DEGRADED, backoff) and continue;
  - DEGRADED: set QUARANTINED under the mutex if `gen` matches (the gate closes again for this
    attempt);
  - `objlock_wrlock`; then, under the lock (round 4 S1): re-snapshot (gone or `gen` changed by an
    operator reindex, drop or restore: unlock and continue); check the object still exists
    (`load_schema` under the write lock: splits > 0 and its directory present); if not,
    `btheal_clear_gen(dir, obj, gen)` while still holding the lock, then unlock; check the
    faulting path's shard id is below `index_splits_for(splits)` (else the entry is bogus:
    `btheal_clear_gen(dir, obj, gen)` under the lock, unlock, log WARN; round 5 Major 2). Then
    `marker_recovery_sweep_object` (btree/trigram diffs skipped by I2; replays the markers kept by
    failed windows). If the sweep returns -1, the attempt fails: `objlock_wrunlock`, treat as a
    failed attempt below, and do **not** run the reindex (it would remove the flag while markers
    are unreplayed; round 3 C4). Else `reindex_one_object_locked(..., 0, ...)`;
    `objlock_wrunlock`.
  - Success: log `BTHEAL-REBUILD <dir>/<obj>: rebuilt N index(es) in T ms; indexes re-enabled`
    (WARN), bump `index_heals_total`. Failure: `btheal_finish(dir, obj, gen, 0)`, log
    `BTHEAL-REBUILD <dir>/<obj>: rebuild failed (errno=E); reads by scan, writes refused; retry
    in S s` (ERROR), bump `index_heal_failures_total`.
  - Never starts an attempt once `server_running == 0`; an attempt in progress at shutdown
    completes (shutdown waits; documented).
  - The runtime sweep marks replaced records `flag=2` but, as its comment says, does not return
    their capacity to the free pool; `slotcask_open`'s pool rebuild at the next restart reclaims
    it (stated in docs; space only).
  - Window without a durable flag: normally it ends when the faulting public call returns
    (`btheal_ensure_flag`). It stays open only if that write failed (entry DEGRADED, healer and
    shutdown retry). A process crash inside it leaves, as evidence: for decoder damage, the damage
    itself (re-detected on read or by verification of marker-touched shards); for a write fault,
    kept markers; for a **sync fault, nothing reliable** (the page cache may hold correct pages
    that never reached disk, so verification passes). That last case is a stated residual
    (failed `fdatasync` and a failed flag write and a crash, all before a successful flag write),
    logged at ERROR with "run reindex <dir> <obj>".
- `server.c` `bg_threads_start` / `bg_threads_stop`: start and join the healer in daemon and
  embedded modes, always on, no config key. If thread creation fails, log via
  `bg_thread_warning` and continue: quarantined objects then stay QUARANTINED (requests time out
  at the gate cap) or DEGRADED until a restart, whose startup heal handles them; `index_heal_active`
  shows it. `bg_threads_stop` calls `btheal_shutdown_wake()` before the join. The graceful
  shutdown path in `cmd_server` calls `btheal_shutdown_wake()` right before it broadcasts the
  work queue and joins the request workers (not from `handle_shutdown`, a signal handler; waiters
  see `server_running == 0` within one slice anyway).
- Gate sites (Task 0 (h)): before the request's first object lock in `dispatch_json_query`
  (every branch, the join branch with all its objects), `dispatch_nql_query` (with its join
  objects), and the text dispatch (before `fast_rd`/`fast_wr`). At the first gate entry the
  request saves `T0 = resolve_timeout_ms()` (0 = no request deadline, per Task 0 (o)) and its
  gate budget `B = T0 ? min(T0, cap) : cap`, and keeps `total_waited = 0`. Each gate call is
  `btheal_gate_wait(dir, objs, n, B - total_waited, &waited)`, then `total_waited += waited`;
  re-gate loops after the post-lock re-check use the same `T0`, `B` and `total_waited`, so the
  total gate wait never exceeds the cap, even with `TIMEOUT=0` (round 3 minor 8). `ETIMEDOUT` ->
  the statement-timeout document (Task 0 (o)); `ESHUTDOWN` -> JSON
  `{"error":"server shutting down"}` (or the existing reply Task 0 (o) found), text
  `Error: server shutting down`; no locks held at that point. Timeout accounting (round 4 minor
  1): when the request finally proceeds with `total_waited > 0` and `T0 > 0`, set the
  thread-local `g_request_timeout_ms = max(1, T0 - total_waited)`, always computed from the saved
  `T0`, never from the already-lowered value (when the request carried no `timeout_ms`, `T0` is
  the global `TIMEOUT` value, which this materialises); the later `QueryDeadline` covers only the
  remainder; the existing clear point resets it.
  Gate-exempt modes: `reindex`, `drop-object`, `create-object`, `restore`
  (they take the write lock and clear or heal the entry themselves), and `put-file`,
  `delete-file`, `sequence` (Task 0 (r)).
- Post-lock re-check (I5, review M-A): beside each bmfix post-lock gate (`server.c` JSON dispatch
  after its locks, the text path) and every extra site from Task 0 (s), for `mode_is_write` modes
  except `put-file`, `delete-file`, `sequence`, and for `mode_is_schema` modes except `backup`:
  - QUARANTINED: release the locks exactly as the bmfix branch does, then loop back to the gate
    with the remaining timeout (same accounting);
  - DEGRADED: release the locks and reply JSON `{"error":"object writes paused: index rebuild
    failed and is retrying; retry later"}`, text `Error: object writes paused: index rebuild
    failed and is retrying; retry later`.
  Reads (find, count, aggregate, get, keys, fetch, exists, describe-object, NQL) are not
  re-checked (decision row).
- Auto threads: `auto_vacuum_sweep_one` and `auto_reshard_sweep_one` skip an object with any
  btheal state before their `objlock_wrlock` and re-check after it (unlock and skip, logging at
  WARN as the bmfix re-check does).
- Lifecycle (I7, review M-B, round 3 S1/C2), all under the object write lock the command already
  holds, and only on success paths:
  - `cmd_drop_object`: `btheal_clear(dir, obj)` only after the drop succeeded (its journal
    intent is durable and the tree is removed or handed to the journal), immediately before its
    success reply. Every error return leaves the entry.
  - `cmd_create_object`: `btheal_clear(dir, obj)` only after the "object already exists" /
    `if_not_exists` checks passed and the object was created, immediately before its success
    reply. The early "already exists" and `exists` returns leave the entry.
  - `cmd_restore` (`dir` = last component of its effective-root argument; round 4 minor 6):
    nothing before the swap; every `restore_abandon` path and every refusal leaves the entry (the
    old instance stays live and stays gated). After `/* COMMITTED */`, after the post-commit
    installs (`fields.conf`, `ensure_schema_conf_line`) and `restore_invalidate_all`, whether or
    not those installs failed, and still under the lock (round 4 S1): `btheal_clear(dir, obj)`;
    then, if the restored tree has `.btheal-pending`, `btheal_register_flagged`. If that returns -1: call
    `btheal_register_degraded_unflagged(dir, obj)` (writes refused, reads by scan; the healer
    retries the flag) and reply, following the existing committed-but pattern,
    `{"error":"restore committed but the index rebuild flag could not be made durable: <strerror>;
    the backup data is live; writes stay paused until the flag is written and the indexes are
    rebuilt"}` (exit code 1). The existing "restore committed but <x> could not be installed"
    reply takes precedence in wording only if both fail; both facts are logged.
  - `cmd_backup` (round 3 S2; `dir` = last component of its effective-root argument): after its
    copy, if `btheal_object_state(dir, obj) != 0`, write
    `.btheal-pending` into the backup's `indexes/` with `btheal_flag_write`; if that fails the
    backup fails through its existing error path (partial backup removed), since an unflagged copy
    of torn indexes must not exist.
- Clean shutdown (Task 0 (u); round 5 Major 1): `shard_db_mark_clean_if_safe` first calls
  `btheal_flush_flags()` and then refuses to write the clean stamp (returns -1, logging
  `BTHEAL-SHUTDOWN <dir>/<obj>: rebuild flag could not be written (errno=E); shutdown left
  unclean; run reindex <dir> <obj> if the next start does not heal it`) unless
  `btheal_all_flags_durable()`. Entries with a durable flag do not block the stamp (the flag is
  on disk and the next start heals them). `shard_db_close` calls `btheal_reset()` only after
  `shard_db_mark_clean_if_safe`. An unclean stamp makes the next start verify the
  marker-touched shards; for a sync fault without a flag that is not enough (residual above).

### Task 5: read fallback (test first)

Test `test-btheal-read-fallback`: on a DEGRADED object (heal failures armed): indexed `eq`, range
and `contains` (trigram) finds return the same rows as before the damage and `explain` shows a
scan; a direct `btree_search` on the live shard (TEST_BUILD accessor) fails `EUCLEAN`; a join by
the indexed field and a cursor find return the error strings Task 0 (g) recorded.

- `query.c`: in `field_has_index_type` add `bt_gated = (want == IT_BTREE || want == IT_TRIGRAM)
  && btheal_object_state(dir, object) != 0` beside `bitmap_gated` (derive `dir` from `db_root`
  the same way dispatch does); in `field_index_type` skip btree/trigram entries when gated; gate
  every other decision point Task 0 (g) listed so each takes its existing "no index" branch. The
  btree-layer `EUCLEAN` remains the backstop.

### Task 6: runtime triggers and audit of existing damage tests (test first)

Tests:
- `test-btheal-sync-failure`: `btree_test_fail_sync(1, "<obj>/indexes/", EIO)`; indexed insert
  (its own request errors); `BTHEAL-QUARANTINE` with "fdatasync failed"; the heal completes; the
  record is then present and found by an indexed `find` (replayed from its kept marker, or
  reported missing if the request had not published one; the test asserts index and data agree).
  Fails on base (no quarantine).
- `test-btheal-read-damage`: clean stop; in one index shard set the leftmost-child pointer
  (`next_leaf`) of the root internal page (object large enough for height >= 2) to `0xFFFFFF00`,
  beyond the mapping; start; an indexed `find` gets the existing index storage error (`bt_page`
  flags it), never a short result; the heal runs; the same find is then complete. Fails on base.
  Second part (round 5 Major 4), same planted damage on a fresh copy: a cursor find ordered by
  the damaged field (`"cursor":null`) and an aggregate whose plan iterates that index (Task 0
  (g) names one) each return an error, not an empty or short result, and quarantine the object.
  Fails on base: `btree_range_iter_open` swallows the seek-time damage and both return short
  results.
- `test-btheal-replay-damage` (startup, Task 7 rule): seam `btree_test_inject_damage(n,
  path_substr)` (TEST_BUILD; the next n live acquires of a matching path bump `bt_tl_damage`
  once, as a decoder would) armed through a db.env knob `BTREE_TEST_INJECT_DAMAGE=1:<substr>` on
  a root with a pending marker whose touched shard verifies clean: replay hits the injected
  damage, the object is quarantined, the flag is written, the sweep reruns skipping
  btree/trigram, startup heals before listen. With `BTHEAL_TEST_FAIL_FLAG_WRITE=1` also set,
  startup is refused with the replay-damage `BTHEAL-RECOVER` line.
- `test-btheal-extract-mismatch`: clean stop; add 1 to one shard's `entry_count`; start; a bulk
  insert taking the extract branch fails once and quarantines ("extract walk mismatch"); after the
  heal the same bulk insert succeeds.
- `test-btheal-tiny-page-separator`: only if pages below 1160 bytes are configurable; force the
  separator-failure path; quarantine.

Implementation: `bt_insert_rec` gains `int *torn` beside `*failed`, set in both
`page_insert_at_internal` failure branches after `bt_split_internal`;
`btree_insert_locked`/`btree_insert_batch_locked` report it and the wrapper calls the damage
hook ("split left without parent link"). The leaf post-split `*failed` path (structure intact,
entry missing, marker kept) does not quarantine.

Audit (review M-G): run and read `test_btree_atomic_create`, `test_coverity_disk_corruption_btree`,
`test_index_damage`, `test_failclosed_walkers`, `test_idx_err_text`, and any other case that
plants damaged `.idx`/`.tg` files or asserts `EUCLEAN`/`EINVAL` from btree calls (grep the test
tree). For each, record in `PLAN_NOTES.md` whether its files qualify under the Task 2 path rule
(tmp dirs outside the schema do not) and whether an automatic heal now changes what it asserts.
A case whose daemon object now heals itself keeps asserting the first failing reply and adds a
wait for the heal; no assertion is loosened or deleted. A case that would need a weaker
assertion: stop and ask.

### Task 7: startup verification, replay skip, startup heal before listen (test first)

Daemon cases in `src/test/cases/test_btheal_crash.c` (restart pattern of
`test_bitmap_resplit.c`), using new TEST_BUILD seams `btree_test_exit_at(stage, path_substr,
nth)` that `_exit(86)` at `BT_EXIT_AFTER_LEAF_SPLIT` (in `bt_insert_rec` after the leaf split
and its post-split insert, before returning to the parent), `BT_EXIT_AFTER_INTERNAL_SPLIT`, and
`BT_EXIT_BEFORE_HEADER_COUNT` (`btree_insert_locked` before `entry_count++`):
- `test-btheal-crash-mid-leaf-split`: insert until the daemon dies; restart and connect at the
  first successful connect. On that first request: indexed `count` with `eq` per inserted value
  is 1, total = acknowledged records plus at most the in-flight one; `.btheal-pending` absent;
  `index_heals_total == 1`; the startup log has `BTHEAL-VERIFY` (1 damaged) and `BTHEAL-REBUILD
  ... before serving`, both before the listen log line. Fails on base.
- `test-btheal-crash-header-counter`: counter fix logged, `index_heals_total == 0`, and an
  extract-branch bulk insert (pin `SHARDKV_BULK_RATIO`) on that shard succeeds. Fails on base.
- `test-btheal-crash-trigram` (field `:trigram`, substring `.tg`) and
  `test-btheal-crash-internal-split`.
- `test-btheal-startup-flag-write-fails`: `BTHEAL_TEST_FAIL_FLAG_WRITE=1`; crash mid-split;
  restart refused with `BTHEAL-RECOVER ... startup refused`; without the knob the restart heals.
- `test-btheal-startup-heal-fails`: `BTHEAL_TEST_FAIL_HEAL=1`, `BTHEAL_TEST_BACKOFF_MS=200`;
  crash mid-split; restart serves with the object DEGRADED (writes refused, nothing committed,
  no active marker; reads correct); the retry heals; writes succeed.
- `test-btheal-flag-honoured`: hand-made `.btheal-pending` (written without fsync) on a clean
  root with no markers; start; the flag is fsynced, healed before listen, then gone. With the
  flag fsync seam failing (`BTHEAL_TEST_FAIL_FLAG_WRITE=1` also covers
  `btheal_flag_make_durable`), start is refused with `BTHEAL-RECOVER`.

Implementation:
- `slotcask.c`: `int marker_pending_record_hashes(const char *data_dir, void (*cb)(const uint8_t
  hash[16], void *), void *ctx)`: `marker_refs_scan(kf_dir, -1, 0, ...)`, `kfm2_read_batch_marker`
  per ref, the hash at the new location (UPSERT) or old location (DELETE) via the reader from
  Task 0 (c); -1 on any read failure.
- `btheal.c` `int btheal_startup_verify(const char *db_root, int was_clean)`: first, for every object whose flag
  file exists (an unreadable flag counts as present), `btheal_register_flagged`; on -1 log
  `BTHEAL-RECOVER <dir>/<obj>: rebuild flag present but not durable (errno=E); startup refused`
  and return -1 (review M-C). Then, on an unclean start only (`was_clean == 0`), for each schema
  entry with `object_has_pending_markers != 0` (a -1 read error counts as pending and selects
  every shard, as below), at least one btree/trigram spec and no entry: under
  `objlock_wrlock`, collect shards per field from the hashes (`idx_shard_for_hash(hash, splits)`),
  or every shard (`index_splits_for`) if the enumerator fails or the pending check returned -1; `btree_verify_file(path, 1, ...)`
  each existing file (open or fix failure = damaged). Log `BTHEAL-VERIFY <dir>/<obj>: N file(s)
  checked, M damaged, K counter fix(es), T ms` (WARN when M or K > 0, else INFO). On M > 0:
  `btheal_flag_write`, then insert the entry (`flag_durable = 1`); on a flag-write failure log
  `BTHEAL-RECOVER <dir>/<obj>: damaged index with pending commit markers and the rebuild flag could
  not be written (errno=E); startup refused` and return -1.
- `embedded.c` `shard_db_recover_before_stamp`: call `btheal_startup_verify(db_root, was_clean)`
  on both paths after `bmfix_recover_all`; return -1 on failure. In the replay loop (round 5
  Major 3): if `marker_recovery_sweep_object` fails for an object and the object now has an entry
  (the hook quarantined it during the sweep; from then on its btree acquires are blocked, so the
  sweep cannot succeed without skipping), make sure the flag is durable (normally
  `btheal_ensure_flag` already did it at the failing call's exit; otherwise call
  `btheal_flag_write` and `btheal_set_flag_durable` here, single-threaded, no btree lock held)
  and rerun the sweep for that object once (now skipping btree/trigram by I2). If the flag cannot
  be written, log `BTHEAL-RECOVER <dir>/<obj>: index damage found during replay and the rebuild
  flag could not be written (errno=E); startup refused` and return -1. A sweep failure with no
  entry keeps today's refusal. Last step on both paths: `btheal_startup_heal`.
- `btheal.c` `int btheal_startup_heal(const char *db_root)`: for each entry: under
  `objlock_wrlock`, `reindex_one_object_locked`. Success: log `BTHEAL-REBUILD <dir>/<obj>:
  rebuilt N index(es) in T ms before serving` (WARN), `index_heals_total++` (the helper removed
  flag and entry). Failure: `btheal_finish(dir, obj, gen, 0)` with the generation snapshotted
  before the attempt (DEGRADED, first retry after `backoff_ms` =
  60 s), log `BTHEAL-REBUILD <dir>/<obj>: startup rebuild failed (errno=E); serving with reads by
  scan and writes refused; retry in 60 s` (ERROR), `index_heal_failures_total++`. Never refuses
  startup.
- `storage.c` `storage_recovery_index_diff`: after `load_index_specs`, if
  `btheal_replay_skip(dir, object)`, drop `IT_BTREE` and `IT_TRIGRAM` entries before building
  `IndexDiffApplyArgs` (bitmaps still applied). One in-memory lookup per replayed record.
- `embedded.c` `shard_db_close`: `btheal_reset()` after `shard_db_mark_clean_if_safe` (which
  flushes flags first, Task 4).

### Task 8: stats, logs, docs

- Stats (`stats`, `stats-prom`): `index_heal_quarantines_total`, `index_heals_total`,
  `index_heal_failures_total`, `index_heal_active` (gauge), `index_heal_degraded` (gauge),
  `index_heal_gate_waits_total`, `index_heal_gate_timeouts_total`, `index_verify_files_total`,
  `index_verify_damaged_total`, `index_verify_counter_fixes_total`.
- `docs/reference/error-codes.md`: the DEGRADED write error (an automatic index rebuild failed
  and is retrying; nothing was written; retry later; if it persists check disk space and health
  and the `BTHEAL-REBUILD` log); `query_timeout` note (a request on an object being rebuilt waits
  up to min(timeout, 30 s)); `server shutting down`; startup entries `BTHEAL-RECOVER ... startup
  refused` (both forms); index storage error rows mention the automatic rebuild.
- `docs/concepts/indexes.md` "Damaged index files": replace "run reindex after any unclean
  shutdown" with detection, startup rebuild before serving, runtime quarantine and wait,
  DEGRADED behaviour (including join/cursor errors), residuals, and the upgrade note.
- `docs/concepts/storage-model.md` crash-safety list (including the free-pool reclaim deferred
  to restart after a runtime heal); `docs/concepts/concurrency.md` (gate before object locks,
  post-lock re-check, btheal mutex is a leaf lock, healer order objlock wrlock then bt locks, the
  `rebuilding` bypass); `docs/query-protocol/diagnostics.md` stats keys; `docs/operations/`
  log-line page if one exists; changelog (with the upgrade note); AGENTS.md storage-model
  bullets: one line on index self-heal.

### Task 9 (conditional: only with the parent plan's `pwrite` conversion, its Task 5)

Requirements that plan's revision must adopt, replacing its `.btfail`/`posix_fallocate` policy:
stage the whole image set, then write (1) new pages, (2) existing non-header pages, (3) the
header last. A failure in (1) returns -1 with the tree untouched (new pages sit at or beyond the
unchanged `page_count` and are overwritten by the next allocation); no quarantine. A failure in
(2) or (3) calls the damage hook ("page write failed") before releasing the writer lock and
returns -1; no `abort()`. Grow happens during staging and returns an error instead of aborting;
`abort()` stays only for a lost mapping (non-Linux `munmap`+`mmap` remap failure). Test: a seam
failing the Nth `pwrite` of a split: phase 1 gives a clean error, `btree_verify_file` OK, no
quarantine; phase 2 quarantines, the daemon stays up, the heal completes.

### Task 10: verification

Guard `test-btheal-no-extra-syncs`: on the base branch first, record `btree_test_sync_count`
and the durepo file/dir sync counts for one indexed insert, update, delete and a 1000-row bulk
insert; pin them; they must match after the change. Regression proofs (CORE-PROCESS) for
`test-btheal-crash-mid-leaf-split`, `test-btheal-crash-header-counter`,
`test-btheal-sync-failure` (seam `btree_test_fail_sync` kept armed, the damage hook call in
`btree_sync_path_raw` and the `btheal_ensure_flag` call in `btree_sync_path` disabled),
`test-btheal-read-damage` (including the cursor/aggregate part, with the new damage check in
`btree_range_iter_open` disabled), `test-btheal-degraded-refuses`,
`test-btheal-regate-after-lock`, `test-btheal-lifecycle`, `test-btheal-backup-unflagged`,
`test-btheal-sweep-fails`, `test-btheal-replay-damage`, `test-btheal-clean-stop-flag`:
temporarily disable the change under
test, run, paste the failure, restore, paste the pass. Full suite
`./build/bin/shard-db-test run-all --jobs 8`, remove `/tmp/shard-db-*`; before push, ASan+UBSan
(`--jobs 6`) and TSan (`--jobs 3`), three runs each (new thread, condvar, shared state, locks).

### Residuals (documented, not fixed)

- Tears inside a page (`INDEX_PAGE_SIZE` > 4096, or a device that tears a 4 KiB write) can
  decode as plausible entries; the verifier catches most through bounds and sort checks but
  cannot prove it without page checksums.
- macOS: btree sync is `shard_fdatasync` without `msync`; BSD does not promise `fsync` covers
  never-`msync`ed mapped stores, so I1 may not hold there until the `pwrite` conversion. macOS's
  writer-preferring rwlock plus nested same-object read locks (Task 0 (h)) is a pre-existing
  deadlock risk with any `wrlock` taker; the healer is one more.
- A process death still needs a supervisor to restart the daemon; the heal happens on restart.
- Requests already inside an object when runtime damage is detected fail their btree access with
  the existing index storage error (I4 (a)). A write among them that already published its marker
  ("durability outcome pending") commits on replay, as today.
- Gate waiters hold a request worker and a `MAX_CONCURRENT_QUERIES` slot for up to the cap; many
  waiters can make other requests queue or see `server at capacity`.
- When a DEGRADED object switches back to QUARANTINED for a retry, reads that passed the gate
  while it was DEGRADED (possibly long scans with `TIMEOUT=0`) still hold the read lock; the
  healer waits for them and new requests may time out at the gate cap meanwhile. Requests that
  passed the gate while DEGRADED and then block on `objlock_rdlock` behind the healer wait
  untimed for that heal attempt (outside the cap), as they would behind vacuum today.
- After a runtime heal, capacity of records replaced during the sweep returns to the free pool
  only at the next restart (`slotcask_open`'s pool rebuild).
- A large object's startup heal delays the port opening for the length of its reindex.
- A failed btree `fdatasync` whose rebuild flag also cannot be written, followed by a process
  restart before any flag write succeeds, leaves no reliable evidence (the page cache may hold
  correct pages that never reached disk, so verification passes). Logged at ERROR with
  `run reindex <dir> <obj>` at the fault, at every failed flag retry and at shutdown (which then
  stays unclean).
- While any entry exists, each live btree acquire parses its path and takes the btheal mutex
  briefly.
- Damage left by an earlier release's unclean shutdown is found only when a decoder trips on it
  (upgrade note: run `reindex` once).

### Execution rules

Branch off the default branch; tasks in order; build `SKIP_TESTS=1 ./build.sh`, test
`./build/bin/shard-db-test run <name>` and `run-all --jobs 8`; leave all work uncommitted for
diff review. If a plan assumption about the code is wrong (the thing it describes does not exist
or does not behave as stated), write `PLAN_NOTES.md` describing the mismatch and halt before any
further task; if a symbol merely moved and the site is unambiguous, proceed and record it. A
decision the plan does not cover: stop and ask. Task 9 runs only inside the parent plan's
approved conversion.
