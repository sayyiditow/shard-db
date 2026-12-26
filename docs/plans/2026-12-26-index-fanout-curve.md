# Index fan-out curve: halve idx files at 16 and at 64+ splits

## Brief

**Problem.** `index_splits_for(splits)` (src/db/types.h) decides how many btree files each indexed field gets. The
current curve (`4→1, 8→2, 16→4, 32→4, 64→8, 128→16, 256→16, 512→32, 1024→64, 2048→64, 4096→128`) is uneven (the
data-shards-per-idx-file ratio jumps 4, 4, 4, 8, 8, 8, 16, 16, 16, 32, 32) and over-fans-out at high splits: every
non-eq read (range, like, contains, starts/ends, len_*, regex, cursor) opens and walks every idx shard, and each file
costs a `BT_CACHE_MAX` slot. Writes only touch one idx shard, so extra files buy little write concurrency.

**Change.** Replace the table with the human's ladder:

| splits | now | new | data shards per idx file |
|---|---|---|---|
| 4 | 1 | 1 | 4 |
| 8 | 2 | 2 | 4 |
| 16 | 4 | 2 | 8 |
| 32 | 4 | 4 | 8 |
| 64 | 8 | 4 | 16 |
| 128 | 16 | 8 | 16 |
| 256 | 16 | 8 | 32 |
| 512 | 32 | 16 | 32 |
| 1024 | 64 | 16 | 64 |
| 2048 | 64 | 32 | 64 |
| 4096 | 128 | 64 | 64 |

Every value stays a power of two, divides `splits`, and is monotonic non-decreasing. `idx_shard_for_hash`
(`data_shard * idx_n / splits`) is unchanged and keeps contiguous locality. Nothing else in the engine hardcodes the
numbers: all call sites call `index_splits_for`.

**Logical flow.**
1. `index_splits_for` returns the new table; `default:` branch (`splits / 4`) left as the defensive floor.
2. Existing indexes built with the old curve are laid out for a different `idx_n`. They are not valid under the new
   curve until a full `reindex` rewrites them (publishes `idx_n_new` files, then `reindex_cleanup_obsolete` removes
   shard files numbered `>= idx_n_new`).
3. Tests that pin the table or hardcode idx shard counts/names at changed splits are updated; docs updated; changelog
   carries a **required-action note: run `reindex` on the whole database after upgrading**.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Ladder exactly as in the table | keep 128 cap; flatter ladder | human's proposal, evens the ratio, halves fan-out at 16 and at 64+ | DEFAULT (human-specified) |
| No on-disk stamp or startup guard; release note "run `reindex` on the entire database" | stamp file refusing/auto-reindexing mismatched objects | human's decision: single user, accepted | DEFAULT (human-decided) |
| Change applies to objects at every splits that changes (16, 64, 128, 256, 512, 1024, 2048, 4096); 4, 8, 32 are unaffected and need no reindex | version gate | no format change, only file count | DEFAULT |
| No benchmark gate in this plan; human runs `bench-invoice` afterwards and may adjust numbers | gate on bench | benches are run by the human | DEFAULT |

**Known hazard, accepted.** Until `reindex` runs on an affected object, reads fan out over the new (smaller) count,
so entries stored in higher-numbered old files are not seen, and writes route by the new formula, so a delete or
update of a pre-existing key can miss its old entry (ghost entries, missing results, duplicate rows, and
double-counted results where count skips the record fetch). This is silent wrong-result
behavior, not a crash. Accepted by the human for this single-user deployment; the changelog note is the only
mitigation. (Objects at splits 4, 8, 32 are unaffected.) The same hazard applies to **restoring a backup taken
before the upgrade**: restore swaps in the backed-up `indexes/` tree without reindexing and only refuses a
splits/max_key mismatch, so such a restore brings back the old layout even after a whole-db reindex.

**Blast radius.** Callers of `index_splits_for`/`idx_shard_for_hash` need no edit (slotcask.c, query.c, query_aggregate.c,
query_plan.c, query_bulk.c, index.c, query_schema.c, btheal.c). Format-level: idx file count per field changes for
the affected splits (on-disk layout contract, hence the reindex requirement). Not changed: wire protocol, bitmap
layout (bitmaps are per kf shard, not via this curve), kf layout, config keys. Breaking for existing affected
objects until reindex; an older binary opening a newly reindexed object would see fewer files than it expects (same
hazard class, reversed).

**Test strategy.**
- `test-index-splits-curve`: pins the new table; keep the power-of-two, divides-splits and monotonic invariants; add
  a distribution invariant using the real `idx_shard_for_hash`: for each splits, build a `hash16` per data shard
  (`hash16[0..1]` = big-endian data shard id), call `idx_shard_for_hash`, assert every id is in `[0, idx_n)` and each
  idx shard receives exactly `splits / idx_n` data shards.
- Suite sweep for tests that hardcode a shard count/name at a changed splits (e.g. `NNN.idx` names, `nshards`,
  `NIDX`, shard-fault arming such as `003.idx` in `test_igb_agg_open_fail_routes`, `index_splits_for(64)` users).
- `test-reindex-mixed-extension-cleanup` (test_reindex_spill_collision.c, splits 16): both of its
  `for (int s = 4; s < 16; s++)` loops (the plant loop and the assert loop) were written for the old count 4; start
  both at `index_splits_for(16)` so it covers the now-obsolete `002`/`003`.
- New `test-index-fanout-reindex`: object at splits 64, stale old-curve files `004.idx`..`007.idx` planted next to
  live `000..003`, `reindex`, assert they are gone, `000..003` exist, and `find`/`count` are exact.
- Full suite `--jobs 8`; sanitizer gate only at the end when the human says so (diff touches no locks/shared
  state: one run each).

**Out of scope.** Stamp/guard/auto-reindex, btree/bitmap `fallocate`, cache sizing changes, kf layout, any bench
numbers in docs (human supplies).

**Review log.** Round 1 (fresh Opus, full): 0 blockers, 5 majors (1 silent-damage: restoring a pre-upgrade backup
brings back the old layout → added to hazard + changelog; 4 clarity: base branch, wrong test description, build.sh
list, doc scope — all fixed), 8 minors (distribution test now uses the real function, mixed-extension test updated,
duplicate/count hazard, full-reindex and orphan-dir notes, grep narrowed, bench comment — folded in). Round 2
(delta, fresh Opus): 0 blockers, 1 silent-damage major (changelog omitted restoring this version's backup into an
older binary's root → sentence added), 6 clarity minors (Task 1 wording aligned with the Brief, both loops named,
Task 0 item order, changelog section named, slotcask.c and two more docs listed) — all fixed in place; not
re-reviewed (documentation-only text).

---

## Plan

Execution rules: this plan depends on the keyfile-tiers change (`MIN_SPLITS` 4, `case 4: return 1`, its Unreleased
changelog section; PR #458). Start only after that PR has merged: `git checkout main && git pull --ff-only &&
git checkout -b perf/index-fanout-curve`. Task 0 halts if `MIN_SPLITS != 4` or `index_splits_for` lacks `case 4`; tasks in order; build `SKIP_TESTS=1 ./build.sh`; tests
`./build/bin/shard-db-test run-all --jobs 8` (`/tmp` is tmpfs: remove `/tmp/shard-db-*` after runs; check for
leftover daemons with `pgrep -a -f "shard-db-(test|bench)"` before any rebuild); leave everything **uncommitted**. If
the plan's assumption about the code is wrong, write `PLAN_NOTES.md` and halt. If a decision is not covered, stop and
ask. Test code must use `tu_appendf` (src/test/fixtures.h) when building strings; never advance an offset with a
`snprintf` return value.

### Task 0 — diagnostic (halt on mismatch)

Confirm, and record in `PLAN_NOTES.md`:
0. `MIN_SPLITS == 4` and `index_splits_for` has `case 4`; halt otherwise (the keyfile-tiers branch has not landed).
1. Every site that computes an idx shard count or id goes through `index_splits_for` / `idx_shard_for_hash`
   (`grep -rn "index_splits_for\|idx_shard_for_hash\|splits *\/ *4" src/db` — look specifically for any literal `splits / 4`
   or stored idx counts). Halt if any site derives the count another way (e.g. persists it, or re-derives from
   directory listing in a way that would disagree).
2. `reindex_cleanup_obsolete` (index.c) removes `.idx`/`.tg` shard files numbered `>= tree_splits` (and keeps
   `.bm`), that `tree_splits` passed at its call in `reindex_object_checked_impl` equals
   `index_splits_for(sch.splits)`, and that it runs only when `all_requested_shards_published` (a lenient/rollback
   reindex leaves old high-numbered files, unread). Halt if not.

3. List every test under `src/test/cases` and `src/bench` that hardcodes an idx shard count or shard file name at
   splits ∈ {16, 64, 128, 256, 512, 1024, 2048, 4096} (grep `\.idx`, `NIDX`, `nshards`, `index_splits_for(`, literal
   `00N.idx`). This list is the Task 2 worklist.

### Task 1 — new table (test first)

1. Edit `src/test/cases/test_index_splits_curve.c`: change the `cases[]` table to the new values and add the
   distribution invariant described in the Test strategy (for each splits, count data shards per idx shard using
   the real `idx_shard_for_hash` with `hash16[0..1]` = big-endian data shard id and the rest zero; each idx id in range, each receives exactly `splits / n`).
   Remove the "migration path" wording in the comment. Build and run `run test-index-splits-curve`: it must **fail**
   on the old table (paste the failing output).
2. Edit `index_splits_for` and its header comment table in `src/db/types.h` (and the `2026.05.2 update` paragraph in
   the comment above `MIN_SPLITS`, so it describes the current curve, not the old one). Keep the `default:` branch.
3. Re-run the case: passes (paste).

### Task 2 — fix tests that hardcode old counts

For each entry in the Task 0 worklist, update the hardcoded count/name to be derived from `index_splits_for(splits)`
where possible (preferred) or to the new literal. Do not weaken assertions or drop cases. Typical cases:
`test_igb_agg_open_fail_routes` and `test_igb_pass1_open_fail` (both splits 64: idx shards go 8→4, `003.idx` still
exists, so arming should still work; update comments such as "000..007" to "000..003" and the ">= 4 group-index
shards" note, and confirm both stay green without re-targeting), `test_parallel_index_integrity`
(`index_splits_for(64)`, derived: no edit expected), comments mentioning `index_splits_for(8)==2` (unchanged). Run the full suite; every red case is investigated, not
rerun-until-green.

### Task 3 — reindex layout test

New `src/test/cases/test_index_fanout_reindex.c` (add it to the `shard-db-test` source list in `build.sh`, which
names every case file explicitly — no glob) (`TEST_REGISTER("test-index-fanout-reindex", ...)`, daemon test
on a free port and tmpdir, following an existing daemon test such as `test_idx_absent_shard.c` for the harness):
1. `create-object` at `splits: 64` with one btree-indexed varchar/int field, bulk-insert 500 records with known
   field values.
2. Copy a live shard file (`000.idx`) to `004.idx`, `005.idx`, `006.idx`, `007.idx` in that field's index directory
   to simulate the old 8-file layout (build paths with `tu_appendf`, copy with `fopen`/`fread`/`fwrite`).
3. Run `reindex` for the object; assert `004..007.idx` no longer exist and `000..003.idx` exist
   (`index_splits_for(64) == 4`).
4. `find`/`count` on the indexed field return the exact expected counts for equality, range and `in` criteria.
5. Regression note: this test must fail on a build where `index_splits_for(64)` is still 8 (the `004..007` files
   would be live, not removed). Prove it by temporarily reverting the Task 1 table edit and pasting both outputs.

### Task 4 — docs

- Update every place quoting the old numbers: `docs/getting-started/configuration.md` (the `Each indexed field is
  split into …` paragraph), `docs/concepts/indexes.md` (the `splits=64 → 8 files`, `128 → 16 files` text and "16 idx
  shards on a 16-core box"), `docs/operations/tuning.md`, `docs/reference/limits.md` (per-field idx-shards row),
  `docs/query-protocol/find.md` (per-shard btree layout paragraph), `docs/index.md` ("capped at 128"), `docs/getting-started/quickstart.md` ("4 idx-shard files each at splits=16"),
  `docs/query-protocol/find.md`, `docs/operations/benchmarks.md` is bench prose supplied by the human: leave it,
  `AGENTS.md` (Index layout bullet with the full table), `src/db/index.c` header comment ("capped at 128"), and
  `src/bench/bench_bitmap_vs_btree.c` ("~splits/4 .idx files"). **Do not edit** `docs/release-notes/*` or past
  changelog sections (history). Use `grep -rn "index_splits_for\|idx shard\|idx-shard" docs AGENTS.md src/db src/bench`
  to find remaining quotes, edit only current-behavior text.
- `docs/reference/changelog.md`: add a new section `## Unreleased (index fan-out curve)` above the existing Unreleased sections: **Breaking / required action:** the index fan-out curve changed
  (new table). After upgrading, run `./shard-db reindex` on the entire database (no arguments reindexes every
  tenant); objects with `splits` 16, 64, 128, 256, 512, 1024, 2048 or 4096 return incomplete or stale index results
  until reindexed (stale or missing hits, duplicate rows, wrong counts). Objects at splits 4, 8, 32 are unaffected.
  `reindex` rewrites the files at the new count and removes the now-unused higher-numbered shard files. It must
  be a full reindex (a composites-only run does not fix plain fields) and must complete: rerun it if it errors or is
  interrupted. **Also run `reindex <dir> <obj>` after restoring any backup taken before this version** (restore
  does not rebuild indexes). Run `reindex` before `remove-index`/`remove-field` on affected objects, otherwise
  stale high-numbered files stay in an orphan directory (unread, but counted by `size`). **Do not restore a backup
  taken by this version into an older binary's root** (objects at splits 64 and above would route index reads and
  writes by the old table); if done, run `reindex` there. If `docs/operations/backup.md`
  describes restore, add the same sentence there.
- Do not edit benchmark numbers (the human supplies them).

### Definition of done
Full suite fresh and green (paste summary line), no new warnings, no leftover TODO/debug, diff limited to the above,
docs synced in the same branch, `/tmp/shard-db-*` cleaned. Report per task with pasted command output.
