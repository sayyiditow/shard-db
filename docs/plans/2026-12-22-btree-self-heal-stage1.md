# Btree self-heal, stage 1: detect and heal at startup, stop silent short iterators

Status: approved by the user 2026-12-22 ("Yes go ahead"), executing. Derived from
`2026-12-22-btree-self-heal.md` (revision 7, the full design; it had 5 blind review rounds, the
last findings applied but revision 7 itself unreviewed). This file is the stage-1 cut; stage 2
(runtime quarantine, gate, healer thread, DEGRADED writes, read fallback) gets its own go/no-go
after the stage-1 A/B numbers. Branch: `fix/btree-self-heal-stage1` (off `main`).

## Brief

**Problem.** After a crash mid-btree-edit (a leaf/internal split touches 3-6 pages, or the
header counter lags a leaf store) the index tree can be structurally torn. Nothing detects it:
KFM2 marker replay re-inserts the marker's entries but does not repair structure, so queries can
silently return missing rows and a bulk merge on that shard fails with `EINVAL`. Separately,
`btree_range_iter_open` runs its seek with no damage check, so damage met during the seek gives
cursors, ordered walks and aggregates an empty or short result with no error (existing silent
gap).

**Flow (stage 1).**
1. `btree_verify_file`: read-only structural check of one index file (header, DFS with key
   bounds, leaf chain, `prev_leaf`, `last_leaf_page`, `entry_count`); result OK / COUNTERS (fixed
   in place) / DAMAGED.
2. Startup, unclean shutdown only: for each object with pending KFM2 markers, verify only the
   index shards those markers route to. Counter-only drift is fixed in place. Damage writes a
   durable `<obj>/indexes/.btheal-pending` flag (file + directory fsync) before replay, replay
   skips that object's btree/trigram index diffs (bitmaps still apply), then the object is
   rebuilt with the strict reindex, still before the server accepts connections, and the flag is
   removed. A flag found on disk is honoured the same way (fsynced before it is trusted).
3. A startup rebuild that fails **refuses startup** (loud log, flag stays, retry on next start):
   stage 1 has no degraded state, so it never serves a torn index. (Stage 2 replaces this with
   serving by scan and a background retry.)
4. `btree_range_iter_open` compares the damage counter around the seek and fails with `EUCLEAN`
   instead of returning an empty or short iterator.

**Decisions.**

| Decision | Alternative | Why | Tag |
|---|---|---|---|
| Stage 1 refuses startup when the startup rebuild fails | Serve DEGRADED (needs gate, read fallback, healer) | Never serves a torn index; DEGRADED is stage 2 | DEFAULT |
| Startup verifies only shards that pending markers touch | Always rebuild touched indexes | Fast; matches the user's decision 1 (2026-12-22) | DECIDED |
| Heal before the port opens | Background | User decision | DECIDED |
| Runtime quarantine/gate/healer deferred | Include | Size and risk; stage 2 | DECIDED |

**Blast radius.** `btree.c/h` (verifier, iterator-open check, seams), a new `btheal.c/h`
(table, flag file, startup verify/heal), `embedded.c` (`shard_db_recover_before_stamp`),
`storage.c` (`storage_recovery_index_diff` replay skip), `slotcask.c` (marker hash enumerator),
the reindex helper in `index.c`, `build.sh`, tests, docs. New on-disk file `.btheal-pending`
(older binaries ignore it as a dot-file; it exists only while a heal is pending). No wire
change. Not breaking.

**Test strategy.** Verifier tear test (exhaustive page subsets of a split), targeted corruption
cases, daemon crash-restart cases at three split stages plus trigram, flag-honoured and
flag-write-failure cases, iterator-open damage case (cursor and aggregate), a sync-count guard
proving no extra syncs on the happy path; each fails on base. Then full suite, blind diff
review, sanitizers, and the A/B benches (no regression above noise).

**Out of scope.** Runtime quarantine, gate, healer thread, DEGRADED state, read fallback,
backup/restore/lifecycle entry handling (stage 1 leaves no entry alive after startup),
pwrite (closed).

**Review log.** Design reviewed in 5 blind rounds as `2026-12-22-btree-self-heal.md`; stage-1
cut not separately reviewed (user decision: diff review + sanitizers instead).

## Plan

Task numbers refer to revision 7 of the full plan; read those sections for the full spec and
invariants (I1, I2, I3 for stage 1), and apply this cut:

- **Task 0 (diagnostic, halt on mismatch):** items (a) I1, (b), (c), (d), (e), (j), (k), (m),
  (p), (u) only. Record in `PLAN_NOTES.md`.
- **Task 1:** structural verifier + `test_btheal_verify.c`, exactly as in revision 7.
- **Task 2 (minimal):** `btheal.c/h` with only: entry table (dir, obj, generation, flag_durable),
  `btheal_flag_write` / `_make_durable` / `_register_flagged` (fsync file + `indexes/`),
  `btheal_replay_skip`, `btheal_reset`, test seams `BTHEAL_TEST_FAIL_FLAG_WRITE`,
  `BTHEAL_TEST_FAIL_HEAL`. No gate, hooks, healer thread, or `btheal_path_blocked`.
- **Task 3:** shared `reindex_one_object_locked` helper (strict, non-composites-only reindex that
  removes the flag only after success), used by startup heal; `cmd_reindex` keeps its behaviour.
- **Task 6 (iterator part only):** damage check in `btree_range_iter_open` around the seek;
  `test-btheal-read-damage` cursor/aggregate part (child id >= map extent, deterministic).
- **Task 7:** startup verify, replay skip, startup heal before listen, `marker_pending_record_hashes`,
  `btree_test_exit_at` seams and the crash tests; with the stage-1 change that a failed startup
  rebuild refuses startup (`BTHEAL-REBUILD ... startup refused`), not DEGRADED.
- **Task 8 (stage-1 docs):** `error-codes.md` startup rows, `indexes.md` "Damaged index files"
  (detection + startup rebuild; upgrade note to run `reindex` once for damage from older
  releases), `storage-model.md`, changelog, stats keys `index_verify_*`, `index_heals_total`,
  `index_heal_failures_total`.
- **Task 10:** `test-btheal-no-extra-syncs` guard captured on base first; regression proofs for
  the new tests; full suite, ASan/UBSan x3 and TSan x3 only if shared state/threads are touched
  (the table is startup-only and single-threaded, but `btree_range_iter_open` is on a hot read
  path: run each sanitizer suite once at least).

Execution rules: as in revision 7 (branch off main, tasks in order, build
`SKIP_TESTS=1 ./build.sh`, tests `./build/bin/shard-db-test run[-all]`, leave work uncommitted;
halt on a wrong plan assumption via `PLAN_NOTES.md`; stop and ask on an uncovered decision).
The executor runs the A/B benches (`scripts/bench-ab.py`) before and after and reports the change.
