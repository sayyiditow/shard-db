# Btree lookups after deletes, and index damage after an unclean stop

## Brief

### Problem and root cause

1. **Lookups miss live records, with no crash.** `page_bsearch_leaf` and
   `page_bsearch_leaf_vh` walk a leaf group with `leaf_iter_next`, which skips
   tombstones. A new key can be placed after a tombstone with a larger key, so
   physical slot order breaks, and the anchor binary search (which reads
   anchors whether tombstoned or not) then looks in the wrong place.
2. **A kill during a write can leave an index silently short.** Leaves are
   edited in place. An interrupted compaction (`page_leaf_compact` →
   `leaf_rebuild`, which zeroes `count` and refills) leaves a valid, sorted,
   shorter page. `btree_verify_file` accepts it and "fixes" `entry_count`.
   Marker replay only restores the records named by markers.

Both reproduced on `main` at d5bda7c in a scratch build:
(1) after 500 random insert/update/delete operations, `get k155` returned the
record and `find eq` on its value returned `[]` until `reindex`;
(2) 60 `kill -9` during bulk inserts gave 9 silently short indexes
(1–122 entries), 3 detected and rebuilt.

### Logical flow

1. Leaf search compares every physical slot, tombstoned or not.
2. Startup after an unclean stop: any object with pending markers and a btree
   or trigram index gets the existing heal flag. Replay skips its btree/trigram
   edits and the existing rebuild runs before serving.
3. One `WARN` per rebuilt object reaches the log file.

### Decisions

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Rebuild every object with pending markers | Rebuild below a size limit, warn above it; warn only | A warning cannot say whether anything is missing. Cost: slower start after a crash, growing with object size | Decided by user |
| Pages disordered by the old bug: the next release's migration reindexes every object of a non-empty DB root before stamping the new version | Lookups that tolerate disordered pages | Repaired before any request is served; no extra code. This change must not ship in a release without that step | Decided by user |
| Startup rebuild runs on one thread, port closed; a failed rebuild (for example disk full) leaves writes refused | Move the rebuild after the worker pools start | Pools start after recovery and fork; moving it is a larger change. The user times it from the steps given at hand-back | DEFAULT |
| `restore` of a backup taken before this release brings back old index pages: document "run `reindex` after restoring it" | `restore` rebuilds them automatically (manifest field) | No code; an operator who forgets gets silently missed lookups | Decided by user |
| Keep deleted entries marked, fix the search | Remove them from the page on delete | Delete stays a one-bit write | Decided by user |
| Rebuild the whole object | Only the index shards named by markers | Uses the existing, tested path | DEFAULT |
| Remove the startup verify pass; keep `btree_verify_file` | Delete the verifier too | It no longer decides anything at startup; runtime work may want it | DEFAULT |
| Keep the `index_heal` stats fields `verify_*` and `counters_fixed_total` (always 0) | Remove them | Removing changes the stats response | DEFAULT |
| One PR, two commits (lookup fix first) | Two PRs | Both are btree index safety | DEFAULT |

### Blast radius

- Leaf search is shared by equality, range, ordered walk, insert and delete.
- Startup: `btheal_startup_verify` (both `cmd_server` and `shard_db_open`).
- No wire, config, CLI or on-disk format change. Stats fields stay.
- Behaviour change: a start after a crash during writes takes longer. A failed
  rebuild keeps today's behaviour (serve by scan, writes refused, retry).

### Test strategy

- Seeded insert/delete churn on one btree: every live key is found and
  deletable, and `btree_verify_file` accepts the file. Fails on `main`.
- Daemon killed inside a leaf compaction: indexed count equals record count
  after restart. Fails on `main`.
- Unclean stop with pending markers rebuilds; clean stop, and unclean stop
  without markers, do not; bitmap-only object is not flagged.
- The `WARN` appears in the log file.

### Out of scope

Page checksums, building compacted pages in a copy, bitmap indexes, automatic
size limits, `btree_guard_eq` (untested).

### Review log

Round 1 (Opus, blind): 0 blockers, 4 majors (F1 silent damage on already
disordered pages; F2 single-threaded rebuild; F3 test did not prove delete;
F4 changelog promised a reindex nobody runs), 9 minors. F2, F3 and the minors
are applied. F1 and F4 resolved by the
migration reindex (user). Round 2: 0 blockers, 3 majors (R2-1 `restore`
brings back old index pages; R2-2 holes in the release requirement; R2-3 a
test case that could not be built), 6 minors; all applied; R2-1 resolved as
documentation only (user). Round 3: 0 blockers, 0
silent-damage majors, 1 clarity major and 3 minors, all applied. Converged. The reviewer found no index edit
outside a pending marker.

---

## Plan

### Release requirement (not built by this plan)

Startup reindexes every object of a non-empty DB root **whose stamped version
is older than the first release with this change**, before stamping, on both
startup paths (`cmd_server`, `shard_db_open`), using
`reindex_one_object_locked` (also clears heal and `.bmfix` state). The step is
kept until the minimum supported source version reaches that release. A failed
reindex either refuses startup or serves that object degraded with a durable
heal flag, never as normal. The release bumps `SHARD_DB_VERSION` (2026.12.2 is
already tagged; an equal version skips the step). Without all this, the Task 1
search can miss entries on disordered pages that the old search found.
Cost: the whole database is reindexed on one thread with the port closed;
objects already healed at that start should not be rebuilt twice.

### Execution rules

Branch `fix/index-crash-and-lookup` from `main` after PR 494 is merged. Do the
tasks in order, test first. Build `SKIP_TESTS=1 ./build.sh`; test
`./build/bin/shard-db-test run <name>`, then `run-all --jobs 8`. Sanitizer gate
per AGENTS.md (three runs each: shared cached state). Leave work uncommitted
for review. If the code does not match this plan, write `PLAN_NOTES.md` and
stop.

### Task 1: search physical slots

Test first: `src/test/cases/test_btree_tombstone_order.c`,
`test-btree-tombstone-order`, registered in `build.sh`. On one `.idx` file,
with a fixed seed, run several thousand `btree_insert` / `btree_delete`
operations on random values (enough for splits and compactions), keeping a
model of live `(value, hash)` pairs. Every 50 operations assert that
`btree_search` returns exactly the model's hashes per value; that full, bounded
and descending ranges and the iterator in both directions return exactly the
model's set; and that `btree_verify_file` returns `BT_VERIFY_OK` with
`rep.live_entries` equal to the model count (this is what proves deletes: a
missed delete still returns 0). Add directed cases for a live entry after a
tombstone with the same tuple, including across slots 15/16. The fixed code
never writes that order, so build it: insert, delete, insert the tuple, call
`btree_cache_invalidate`, and flip the `0x8000` bit in both entries' on-disk
length fields. Include several hashes per value. It must fail before the fix.

Fix, in `src/db/btree.c`:

- `leaf_iter_next`: factor the decode of one slot into
  `leaf_iter_next_slot(it)`, which returns every slot including tombstones.
  `leaf_iter_next` becomes a loop over it that skips tombstones. The damage
  checks stay in the shared function.
- `page_bsearch_leaf` and `page_bsearch_leaf_vh`: stage 2 uses
  `leaf_iter_next_slot`, so it returns the first **physical** slot `>=` target.

Invariant: all physical slots of a leaf are in `(value, hash)` order, except
that a live entry and a tombstone with the same tuple may be adjacent in
either order.

Check each caller still holds with a returned slot that may be a tombstone:
`bt_insert_rec` duplicate check and `btree_delete_locked` both use
`leaf_iter_seek`, which moves on to the next live slot; `leaf_append` fast
path (`pos == N`); `btree_search_impl`, range, descending range and ordered
iterator. A live duplicate must still be found when a tombstone with the same
tuple sits before it.

### Task 2: rebuild objects with pending markers

Test seam: `BT_TEST_EXIT_AT=4` kills the process (SIGKILL, as the other points do) in `leaf_rebuild` after half the records
are written, only when called from `page_leaf_compact`.

Tests first, in `src/test/cases/test_btheal_startup.c`:

- `test-btheal-crash-compaction`: seam 4, churn updates and deletes until the
  daemon dies, restart, assert indexed count equals record count, every live
  value is found by `eq`, and the rebuild is logged.
- `test-btheal-crash-counter-lag`: now expects a rebuild, not "counters fixed
  in place".
- Clean stop, and `kill -9` of an idle daemon: no rebuild.
- Bitmap-only object killed with pending markers
  (`DURABILITY_TEST_PAUSE_PHASE=win-A` / `_MS`, then kill): a marker file
  exists after the kill, and no heal flag is set.
- The compaction case has its own churn driver and model; `hs_crash_at` and
  `hs_check_exact` assume ascending inserts only.

Fix, in `src/db/btheal.c` `btheal_startup_verify`:

- Keep the skip of already flagged objects and `object_has_pending_markers`
  (`-1` counts as pending).
- For a pending object, `load_index_specs`; if it returns `-1`, or any spec is
  not `IT_BITMAP`, call `flag_make_durable` then `table_add` (failure refuses
  startup, as now).
- Delete `verify_object`, `verify_one`, `hash_cb`, `HashCtx`, and
  `marker_pending_record_hashes` if nothing else uses it. Update the comment
  in `btheal.h`. Keep the stats counters.
- Rename `btheal_startup_verify` to `btheal_startup_flag_pending`; keep the
  "recording heal flag" log line; update the comment in `embedded.c`.
- Do not benchmark. At hand-back, give the user the steps to time a startup
  rebuild of one object with 8 indexes and 5M records.
- Move `test-bmheal-startup-verify` to a bitmap-only object (pause seam), so it
  still covers bitmap shards left damaged until first use (same pause phase and
  marker assertion).
- Cases in `test_btheal_startup.c` or `test_btheal_runtime.c` that assert
  startup verify counters or "no rebuild" with pending markers are updated to
  the new behaviour; any other failing assertion is a halt.

For the fails-on-base proof keep the seam and, on the finished tree,
temporarily make `btheal_startup_flag_pending` return 0 without flagging.

### Task 3: log after `log_init`

The heal runs before `log_init` in `cmd_server`, so its messages never reach
the log files. `btheal_startup_heal` records the `<dir>/<obj>` names it rebuilt
in a list that survives `btheal_reset()` and is emptied at the start of each
`btheal_startup_heal` call (so embedded open/close does not grow it); `cmd_server` logs, right after
`log_init`, one line per name and then clears the list:

`WARN [reindex] BTHEAL <dir>/<obj>: indexes rebuilt at startup`

(Failing to record a name for lack of memory does not fail the heal.
No cause in the text: objects flagged by a runtime fault or an earlier failed
rebuild are listed too.)

Failures are already visible through the degraded state. Test: the line is in
the daemon's log directory after `test-btheal-crash-compaction`.

### Task 4: docs

`docs/reference/changelog.md` (both fixes; the upgrade to this release reindexes
every object, which repairs indexes already damaged), `docs/reference/error-codes.md` (remove "counters fixed in
place" and the verify-only `<file> damaged` row, add the new line),
`docs/query-protocol/diagnostics.md` (`verify_*` and `counters_fixed_total` are
now always 0), `docs/concepts/indexes.md`, `docs/operations/backup.md` (**run `reindex <dir> <obj>` after restoring a
backup taken before this release**, and the same for objects copied out of an
old filesystem snapshot; say so in the changelog too), the `error-codes.md`
section intro and `BTHEAL-SHUTDOWN` row, the comment in
`shard_db_mark_clean_if_safe`,
`docs/concepts/storage-model.md` and the self-heal paragraphs in `AGENTS.md`.

### Assumption to check while executing

Every in-place btree or trigram edit happens under a pending marker (bulk
merges and index builds publish through temp file and rename). If any in-place
edit path has no marker, halt: the trigger in Task 2 would not cover it.
