# Btree write path: leaf churn (C3) and page `pwrite` (audit item 3)

Status: revision 3, draft, rounds 1-2 applied, delta round 3 pending. No engine code changed.
Branch `perf/btree-page-pwrite-inplace-leaf`. Evidence: `2026-12-20-write-path-profile.md` (C3),
`audit-artifacts/AUD-SPEED-btree_pwrite.py`.

## Brief

**Problem and root cause.** Two costs in indexed writes, neither yet proven worth fixing:

1. *Leaf CPU (profile C3).* ~20 % of indexed-bulk daemon CPU sits in `leaf_rebuild` 5.6 %,
   `leaf_decode_value_at` 5.0 %, `page_insert_at_leaf` 4.6 %, `leaf_iter_next` 4.1 %. The profile
   read this as "an insert decodes and re-encodes the leaf". **That premise is stale:**
   `page_insert_at_leaf` is already the in-place insert (since 77b85b9, 2026-05-18; the profile
   measured it). `leaf_rebuild` has exactly two callers, `page_leaf_compact` and `bt_split_leaf`.
   `leaf_iter_next` is also hit by every insert/delete through `page_bsearch_leaf(_vh)` and the
   duplicate-check seek in `bt_insert_rec`, and by `bt_extract_all`. The profiled `binsert_ind`
   builds indexes through `btree_bulk_merge`: either point inserts (`btree_insert_batch_locked`,
   only when existing entries are > 16x the batch and > 1000) or `bt_extract_all` (decodes every
   existing entry each window) + `btree_bulk_build_locked` (`leaf_append`, rebuild into a temp
   file, publish by rename: no in-place edits). The profile was flat (`perf -g` is forbidden on
   this host), so which of these dominates is **unknown**; root cause not established.
2. *Page edits through the mapping (item 3).* Btree edits are stores through the `MAP_SHARED`
   mapping, then `btree_sync_path_raw` = writer wrlock + `fdatasync` (no `msync`). Standalone
   model (one leaf edit + 64 B header, then `fdatasync`, ext4/NVMe, 5 rounds, re-run 2026-12-22):
   mmap 1350/1542 µs vs `pwrite` 741/804 µs (-45/-48 %) at 16/128 MB, same effect as the kf slot
   `pwrite` (#439). **Not yet shown** for windows with many edits per page or many pages. A single
   indexed insert has ~2 btree syncs among ~8 waits; that share is extrapolated (the profile never
   ran indexed single insert on NVMe), so the single-write gain may be under the 5 % bar.

**Logical flow (each step is a go/no-go gate; later tasks are conditional).**
1. Fix `bench-btree` (it segfaults: it calls `bt_cache_init` with `g_db == NULL`; use
   `shard_db_open` on a scratch root like `bench_single_write.c`) and make it write to a real
   disk (`SHARD_BENCH_DIR`, default `$HOME/.cache`; `/tmp` is tmpfs here and hides the cost).
2. Attribute the leaf CPU with `perf` flat self-time on a workload that reproduces both
   `btree_bulk_merge` branches, plus event counters (including bsearch/seek decodes and
   `bt_extract_all` entries). If the part addressable by a concrete fix is < 10 % of indexed bulk
   CPU, **C3 is closed** (stale premise).
3. Model `pwrite` vs mmap across pages-per-window and edits-per-page; apply the end-to-end gate.
4. Only if a gate passes: write a revised plan for that task (approval required) then implement,
   A/B, keep only at >= 5 %.

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Measure first; Tasks 3 and 5 are placeholders that need a revised, approved plan from the gate data | Plan the conversion now | Root cause of (1) unknown, (2) unproven; page-edit code | DEFAULT |
| Drop C3 as written (in-place insert already exists) | Keep | Already done | DEFAULT |
| pwrite shape if pursued: scratch page images + `pwrite`; mapping is never stored to for live-file mutations | Hybrid (edit map, pwrite at sync) | User decided 2026-12-22 | DECIDED |
| Write-error policy if pursued: **no new machinery; no worse than today**. Stage all page images of one mutation, write them in a fixed order; any failed `pwrite` (error or short write) fail-stops with `fprintf` + `abort()`, exactly as `bt_alloc_page` does on a grow failure, and as today's disk-full SIGBUS on the sparse tail crashes the process. The `*failed` path in `bt_insert_rec` (split stays linked, -1 returned) is unchanged. No `posix_fallocate` (covers only new grows, absent on macOS, doubles the reservation so ENOSPC comes earlier and can crash-loop, inflates `st_blocks` size/rebuild accounting, commits RAM on tmpfs), no `.btfail` marker. Residual, stated plainly in the docs: after such a crash a split can be left torn exactly as it can be today, and nothing detects it; replay re-inserts the marker's entries but does not repair structure; `reindex` repairs. Detecting and healing torn trees is the separate **optional** plan `2026-12-22-btree-self-heal.md`, which does not block this plan and which this plan does not depend on | (a) return an error and keep serving (serves a torn tree live); (b) marker + forced reindex; (c) the self-heal plan as a prerequisite | Keeps this plan small; the exposure already exists; the measurement gates may close this plan before any failure policy matters | DECIDED by the user 2026-12-22 for the scratch-image shape; policy DEFAULT (simplest, same outcome class as today) |
| Reader coherence: readers keep the mapping; coherent via the unified page cache (kf precedent #439). Readers and writers already exclude each other via the per-entry rwlock; only the uncached reader fallbacks in `bt_acquire_impl` read lock-free | `pread` readers | No lock-visible change | DEFAULT, verify on macOS CI |
| Byte equality via golden file hashes of deterministic workloads captured on the baseline, committed in the test | Dual write paths in one binary | No toggle code in the engine; the old path disappears after Task 5 | DEFAULT |

**Blast radius.** Internal to `btree.c` (`bt_insert_rec`, `bt_split_leaf`, `bt_split_internal`,
`btree_insert_locked` (root/header), `btree_delete`, `bt_alloc_page`, `btree_insert_batch`) and
the bench. Temp-file builders (`btree_bulk_build_locked`, `bt_stream_build_*`) store through a
`MAP_SHARED` mapping of a private `mkstemp` temp file (`bt_acquire_init_temp`) that is fsynced
whole before publish; they are **excluded**. Trigram (`.tg`) files share the btree code and
are edited in place by `update_idx_fn`; they are in scope and in the tests. No wire,
config or on-disk change (page bytes identical). Not breaking.

**Test strategy.**
- Golden image test: deterministic workloads whose final file hash is captured on the baseline
  first, with `bt_page_size`/`g_index_page_size` and `SHARDKV_BULK_RATIO` pinned, covering the
  point-insert path of `btree_insert_batch_locked`, compaction, a leaf split, an internal split,
  delete, and a `.tg` file; must match after any change.
- Fault seam: fail the Nth page `pwrite` of a split (subprocess that must abort), and a second
  case where the `*failed` path still writes its images and returns -1 as today. After the
  abort, `reindex` yields an index equal to a rebuild from the data.
- Uncached-reader coherence: force the cache-full fallback and stress readers against writers
  (the only configuration where a reader is not excluded by the rwlock). It cannot fail on Linux
  (unified page cache); its value is macOS CI, TSan and ASan.
- Existing btree, index, kfcache, bulk and audit-crash-restart suites; full suite, then
  ASan/UBSan and TSan.

**Out of scope.** Page format, tree structure changes, kf and segment writes, durability sync
counts (item 5), the read path, torn-tree repair by marker replay (pre-existing: replay re-inserts
entries, it does not repair a structurally torn tree).

**Review log.** Round 3 (Opus, delta): 0 blockers, 3 silent-damage majors (marker/fail-stop machinery gaps; bench guard bypass; `posix_fallocate` side effects), 3 clarity majors, 6 minors. Resolved in revision 4 by **removing** the marker and `posix_fallocate` machinery (policy row), hardening the bench guard, making the counters atomic; the healing question moved to the separate optional self-heal plan. No further rounds run (user, cost).
Round 2 (Opus, delta): 1 silent-damage blocker (bench `SHARD_BENCH_DIR` rm -rf of
`~/.cache`), 2 silent-damage majors (fail-stop does not prevent a torn tree after restart and the
"no failure path" claim was too broad; bulk update/delete and trigram edits missing from the
gate), 3 clarity majors, 8 minors. Applied in this revision; round 3 pending.
Round 1 (Opus, full): 1 silent-damage blocker (partial-failure torn tree ->
write-error policy row above), 2 silent-damage majors (tmpfs bench hides the effect; attribution
blind to bsearch/extract-all), 6 clarity majors (gates, wrong facts, Task 5 spec, TEST_BUILD vs
bench, placeholders, byte-equality), 7 minors. All applied in this revision. Round 2 pending.

## Plan

### Task 0 (diagnostic, halt on mismatch)
Record in `PLAN_NOTES.md` and halt on a mismatch in (a)-(c): (a) `leaf_rebuild` callers are
exactly `page_leaf_compact` and `bt_split_leaf`; `page_insert_at_leaf` is the in-place insert;
(b) the stores into a mapped live-file btree page and header, as a **minimum list** (extra
stores found are recorded in `PLAN_NOTES.md`, not a halt): `bt_insert_rec` (leaf insert,
parent insert), `bt_split_leaf` (old, new, successor `prev_leaf`, header `last_leaf_page`),
`bt_split_internal`, `btree_insert_locked` (new root, header `root_page`/`height`/`entry_count`),
`btree_delete_locked` (`page_remove_at`, header `entry_count`/`delete_count`/`tombstone_count`),
`insert_count++` in `btree_insert_locked` and `btree_insert_batch_locked`, `bt_alloc_page` (`memset`, `page_count`), and the point-insert branch
of `btree_insert_batch_locked`; (c) where `btree_sync_path` runs for single writes
(`update_idx_fn`, `index_sync_record_fields`) and bulk windows (`index_sync_path_set`); (d)
record, without halting, which `btree_bulk_merge` branch the profiled `binsert_ind` took.

### Task 1 (bench, executor runs)
Fix `bench-btree` (`shard_db_open` on a scratch root, drop the stray `bt_cache_init`/
`_shutdown`). **`SHARD_BENCH_DIR` is the root the bulk benches `rm -rf` before and after a run**
(`bench_bulk_insert.c`, `bench_bulk_update.c`; `bench_path_safe` only checks characters), so it
must never be `$HOME/.cache` itself. Every bench uses a dedicated subdirectory
(`$HOME/.cache/shard-bench-<name>`, as `bench-single-write` does) and every bench always operates in `<SHARD_BENCH_DIR>/shard-bench-<name>` (never deleting the
root itself), `realpath`ing the root first, in all benches that `rm -rf` (bulk-insert, bulk-update,
single-write, and the btree bench). Exact env per run: tmpfs
`SHARD_BENCH_DIR=/dev/shm/shard-bench-<name>`, NVMe `SHARD_BENCH_DIR=$HOME/.cache/shard-bench-<name>`;
`bench-single-write` needs `SHARD_BENCH_INDEXED=1`; unset or pin `SHARDKV_BULK_RATIO`.
The baseline binary is copied aside **before** any engine change (Task 1 has no B binary; its
runs are baseline only). Add phases: random
insert, delete, mixed, and window-sync (W inserts then `btree_sync_path`, W in 1/8/64/512), and
a `btree_bulk_merge` phase at two batch/existing ratios so both branches run. Print lines in the
format `scripts/bench-ab.py` parses (`  <phase>  N=<n>  median= <x> us   p90= <y> us`), phase names `[A-Za-z0-9_]` only (for
example `wsync64`; a hyphen is silently dropped by `bench-ab.py`). The btree bench also reports
per-op btree edit+sync time for each phase (clock around the `btree_*` calls), which Task 4 uses
as the share numerator. Per the
user (2026-12-22) **the executor runs the baseline and A/B** (`scripts/bench-ab.py`,
interleaved, 5 rounds, median of medians) and reports whether there is a speed-up and by how
much, for single insert/update/delete and bulk insert/update/delete on objects with btree
indexes (`bench-single-write`, `bench-bulk-insert`, `bench-bulk-update`, the btree bench), on
tmpfs (CPU cost) and the real NVMe (durability waits), reported separately.

### Task 2 (attribution, no behaviour change)
(i) `perf record -e cpu-clock` flat self-time by function on Task 1's btree bench (both
`btree_bulk_merge` branches) and on `bench-bulk-insert` restricted to the indexed object (env
switch added in Task 1 so the flat-object phase and setup do not inflate the denominator). (ii) A `TEST_BUILD` test
case (not the bench; `shard-db-bench` has no `-DTEST_BUILD`) drives the same workload and prints
event counters: compactions, splits, in-place inserts, patch decodes, bsearch/seek entries
decoded, `bt_extract_all` entries. Counters live in `btree.c` as `TEST_BUILD`-only `_Atomic` relaxed counters (parallel bulk tasks and readers touch them; plain statics would fail TSan, precedent `g_test_btree_sync_count`) with accessors and stay in the tree
(tiny, assert-only; the case asserts they move and prints nothing). Shared hot functions
(`leaf_iter_next`, `leaf_decode_value_at`) cannot be split by caller from a flat profile, so
their self-time is apportioned by the per-caller counter ratios (entries decoded per caller);
the apportioning is shown in the report. **Gate:** the self-time of functions removable by a concrete, named fix (for example the
compaction decode, the `bt_extract_all` re-decode) is >= 10 % of indexed bulk daemon CPU on tmpfs.
If not, C3 is closed and the numbers recorded; if so, write the revised plan for Task 3.

### Task 3 (conditional, placeholder)
Reduce the churn found in Task 2. Not designed here: it needs a revised plan and approval from
the Task 2 data. Constraint to carry forward: compaction must stay byte-identical to
`leaf_rebuild` output, which writes from `data_end` downward into the same page, so a single
in-place forward pass would overwrite unread entries; a scratch image is required.

### Task 4 (model, no engine change)
Extend `AUD-SPEED-btree_pwrite.py` (on the real disk) over pages-per-sync W in 1/8/64/512 and
edits-per-page E in 1/10/100 (pwrite pays a 4 KiB copy + syscall + header write per edit; mmap
pays one fault per page per window). **Gate:** pwrite advantage (measured on btree edit **plus** sync, the unit the
model measures) x share >= 5 %, where share = the btree bench's per-op edit+sync time at the
matching W/E divided by the daemon phase's µs/op from `bench-single-write` / `bench-bulk-*`
on the same disk. Applies per phase: single insert/update/delete use W <= 8, E = 1; bulk
insert's point-insert branch of `btree_bulk_merge`/`btree_insert_batch`, bulk update and bulk
delete (`btree_delete_locked` in place via `delete_index_entry`), and trigram `.tg` edits in windows.
The large-batch merge path rebuilds a temp file and renames (no in-place edits) and is not
counted. Fail -> item 3 closed
with the numbers recorded.

### Task 5 (conditional, placeholder)
Only if Task 4 passes, and only after a revised plan is written and approved. Constraints already
fixed: every mutation builds a **page-image set** keyed by page id (same-page edits combined; a
split needs ~6 images at once and `page_insert_at_leaf` re-enters itself after compaction, so a
single per-thread scratch page is insufficient), including the header image and
`bt_alloc_page`'s zeroed page and `page_count`; nothing is stored to the live mapping; images
are written in a fixed order; any `pwrite` failure (error or short write) fail-stops per the write-error policy row; the `*failed` path keeps
today's behaviour; grow keeps `ftruncate`+`fsync`+`mremap` and its `fprintf`+`abort()` on failure; writer wrlock is held from the first image to the last write; macOS: btree sync is
`shard_fdatasync` (`F_FULLFSYNC` on Apple) on every platform and never `msync`s, and `durability_sync_mapped_range` documents that BSD/macOS
does not promise `fsync` covers never-`msync`ed mapped pages (pre-existing gap), which `pwrite`
would close; check `durability_flush_dirty`'s eviction `msync` still covers pwritten pages.

### Task 6 (verify, per executed task)
Full suite (`run-all --jobs 8`), blind Opus review of the diff, then ASan+UBSan (`--jobs 6`) and
TSan (`--jobs 3`), three consecutive runs each if locks/shared state/mapped pages are touched.
Changelog and docs (`storage-model.md`, `concurrency.md` if the btree write rule changes). The
executor runs the A/B (Task 1 scope) and reports the speed-up per phase; revert if < 5 %.

### Execution rules
Branch off the default branch; tasks in order; build `SKIP_TESTS=1 ./build.sh`, test
`./build/bin/shard-db-test run[-all]`; leave work uncommitted for diff review. If a plan
assumption about the code is wrong, write `PLAN_NOTES.md` and halt; an uncovered decision: stop
and ask. Conditional tasks run only when their gate passes and their revised plan is approved.
