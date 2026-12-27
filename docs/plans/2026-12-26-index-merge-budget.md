# Index merge memory in the bulk write budget

Base: `main` after PR #461 merged (`17bd05d`).

## Amendment after blind review round 1 (perf + correctness fixes)

- **Touched-file probes (fixes M2 perf regression).** The first implementation
  probed all candidate btree index files (`fields × index_splits_for(splits)`),
  which added ~3.9 ms per request at splits=4096 × 14 indexes and made
  small-request bulk writes up to +161% slower. Index bulk-merge runs only for
  new entries, and entries route by the record-key hash (`r->hash`), which is
  known for every request row before any write (no per-row disk read). The
  probe now takes a touched idx-shard bitmask derived from the request rows'
  record-key routing and probes only `(btree field × touched idx shard)`
  files; untouched files are skipped. The mask is a conservative superset
  (failed/skipped rows and all btree fields included; unknown shard falls back
  to all bits). RAM estimate math and the interval `[E0-D, E0+N]` are
  unchanged. Valid-header probe uses `open + read + close` (no `fstat`).
  A/B after the change: splits=4096/14 indexes chunk=1 +0.7% (was +161%),
  chunk=10 +7.5% (was +48%), chunk=100 ~+2%, splits=64 chunk=1 +3.6%,
  existing `bench-bulk-insert` chunk=1 +1.1%.
- **Chunked criteria update interval (fixes B1 stale probe).** The shared
  criteria-update probe now bounds the merge interval by the whole matched
  request row count (not the per-chunk count) for both chunk-boundary sizing
  and each `typed_bulk_update_matched` chunk, so nullable/entry-count changes
  across earlier chunks cannot leave later chunks under-estimated. Covered by
  `test-bulk-merge-chunk-stale`.
- **Probe identity validation (fixes M1).** The probe stores per-field
  fingerprints (field name + index type); a mismatched `nidx`/`idx_n`/
  fingerprint returns `SIZE_MAX` (safe refusal) instead of out-of-bounds or
  wrong-field pairing. Probe creation also restores `errno` on success.
  Criteria bulk-update skips probe creation for `n == 0` / `dry_run`.
- **Round-2 fixes.** Touched mask now uses `idx_shard_for_hash()` on the
  actual record-key hash (not the kf/data shard, whose byte order differs);
  regression test `test-bulk-merge-touched-routing` seeds 1600 entries in the
  actual idx file and checks the request is refused against its rebuild need.
  Dry-run criteria updates pass a dry flag to chunk sizing so they do not
  degenerate to one row per chunk. Probe/fingerprint validation is hoisted out
  of the per-field loop; `idx_n > 64` shift guard added defensively; chunk
  stale-test budget slack widened to 16 KiB.
- **Tests and docs.** Added tests for touched-vs-candidate probe counts
  (including a masked splits=4096 probe), stale-probe chunk bound, valid-file
  header probe, and updated docs to describe touched-file probes. Existing
  tiny-budget fixtures that seed indexed objects now seed unindexed and
  `add-index` afterward where possible; the remaining constrained fixtures
  use smaller chunks. Full suite: 2461230 passed, 0 failed across 1033 cases.

## Brief

**Problem and root cause.** The reserve-upfront check for bulk writes
(`QUERY_BUFFER_MB`) charges the engine's commit state, OLD copies, row/prebuild
state and index staging, but not the memory `btree_bulk_merge` allocates while
it commits a b-tree index. `btree_bulk_merge` extracts the whole existing index
and allocates merged arrays when the existing file is small or not over 16× the
batch; those allocations are outside the estimate, so a request can pass the
check and then exceed the budget or fail mid-commit for memory.

**Goal.** Include index merge memory in the same up-front total
(`typed_bulk_index_commit_bytes` and the `BulkNeedAcc` accumulator in
`typed_bulk_insert.c`); do not add a separate check. Writes must not get slower:
at most one cheap look per candidate index file per request, never per row.
Safely high, not exact: no new settings, no rewrite of the merge. Bulk insert,
update and upsert only; bitmap is out of scope.

**Fact verified in the code (correction to the supplied note).** In the typed
bulk window apply path (`v2_bulk_ins_apply_window` in `query_bulk.c`), only
`IT_BTREE` fields call `idx_build_field_worker` → `btree_bulk_merge`. `IT_TRIGRAM`
fields are staged in `ws->tg_ops` and applied through `update_idx_fn` →
`tg_idx_insert`/`tg_idx_delete` → single-entry `btree_insert`/`btree_delete`;
they do not extract or bulk-merge a `.tg` file here. The plan therefore probes
and estimates full merge memory for `IT_BTREE` fields, charges the small
in-place btree scratch bound for `IT_TRIGRAM`, and leaves bitmaps untouched.

**Facts verified in the code.**
- `btree_bulk_merge` reads `BtFileHeader.entry_count` (E). It uses in-place
  `btree_insert_batch_locked` iff `ratio > 0 && E > 1000 && E > M * ratio`,
  where `M` is the batch count and `ratio` is `SHARDKV_BULK_RATIO` (default 16).
  Otherwise it sorts M, extracts all E entries, merges and rebuilds. (The merge
  still performs its own header read at merge time; the probe is an additional
  one-look-per-request estimate input.)
- In-place memory is bounded and independent of E/M: the per-thread
  `page_insert_at_leaf` scratch (`LeafPatch[]` + `uint16_t[]`, sized from
  `leaf_max_entries()`) plus one leaf-walk allocation (`bt_split_leaf` or
  `page_leaf_compact`: `LeafRec[]`, value buffer, hash buffer, sized from
  `leaf_max_entries()`). `sizeof(BtPageHeader) = 24`, so at 4 KiB pages
  `leaf_max_entries() = (4096-24)/21 = 193` and the bound is about **0.14 MiB**;
  at 64 KiB pages it is about **2.18 MiB**. No array proportional to E or M is
  allocated.
- Rebuild memory: `bt_extract_all` allocates `(E+64) * sizeof(BtEntry)` and can
  allocate up to `(E+64)` value copies of at most `BT_MAX_VAL_LEN + 1` = 545
  bytes (the cap covers a damaged header whose actual entry count exceeds E
  before the merge fails); `qsort(new_entries, M, ...)` runs for every E
  including E=0 and can allocate up to `M * sizeof(BtEntry)` (conservative);
  `combined` = `(E+M) * sizeof(BtEntry)` when E > 0; the rebuild allocates
  leaf/parent id arrays bounded below. With `sizeof(BtEntry)=32`,
  `BT_MAX_VAL_LEN=544`, 4 KiB pages, the Plan's rebuild formula adds
  `(E+64)*32 + (E+64)*545 + M*32 + (E ? (E+M)*32 : 0) + (E+M)*16 + 4096`:
  - `E=16,000, M=1,000`: **9.65 MiB**
  - `E=65,536, M=4,096`: **39.41 MiB**
  - `E=262,144, M=16,384` (max window): **157.54 MiB**
  versus the in-place bound of **0.14 MiB** at 4 KiB pages.
- Data-save memory is still held when the merge runs: `ws->idx_pairs` and its
  key buffers, the per-window state, and the engine's OLD/record buffers remain
  alive through `apply_window`; the merge estimate must therefore be added to
  the same index total and the same `BulkNeedAcc` (engine + index) total.
- The existing check is `used_now > limit || est_total > limit - used_now` in
  `typed_bulk_command` (keep this subtraction form; do not rewrite it to an
  addition); `idx_top` is the top-K sum over shards (K = IO pool size), and
  inside one shard fields and index shards are applied serially.
- Within one request an index file's E can move between the probe and a merge:
  a surviving update/upsert can delete an old index entry before inserting its
  new one, and earlier windows/other kf shards in the same request can have
  added entries. An index file is shared by the request's kf shards
  (`index_splits_for(splits) < splits`; e.g. `splits=4` has one `.idx` file for
  all four kf shards, and `splits=4096`/`idx_n=64` shares each file across 64
  kf shards), so the bound uses the **request-wide** record count `N = all
  records in the request/chunk that reach the engine`, not the per-shard count:
  `E_lo = E0 - D` (clamped at 0; `D = N` when any row in the request may have
  OLD, else 0), `E_hi = E0 + N`; the per-window merge batch bound is
  `span_req = min(N, window_cap)`; a rebuild is possible only while the
  interval intersects `E <= max(1000, ratio * span_req)`. When it does, each
  shard sharing the file charges the rebuild formula at
  `E_rebuild_max = min(E_hi, max(1000, ratio * span_req))` with M=`span_req`;
  otherwise only the in-place bound is possible. This covers same-request other
  kf shards' inserts and deletes; concurrent writers to the same index file
  after the check are out of scope, as with the rest of the reserve-upfront
  check. Criteria updates share one probe across chunks: a btree index entry is
  routed by the record-key hash (`r->hash`), so each completed matched update
  that deletes an old entry also inserts its new entry in the same index file,
  net zero per completed chunk; this invariant is required for reusing the
  probe's E0 range across chunks (revisit if hash routing or null-key handling
  changes).

**The 16× boundary — accepted (human: default accepted).** The estimate mirrors the real
merge/in-place switch, so the same request can be refused just below 16× the
batch and accepted just above it. Exact boundary when the estimate can rule out
old-key deletes (`request_old_possible == 0`, e.g. `if_not_exists` bulk-insert of
new keys), one index shard file per field (e.g. `splits=4`), and request rows N
≥ 63 so the 16× test dominates the 1000-entry floor (N = all rows in the
request/chunk; equals one shard's window batch when they all route there; when
rows spread over shards, the estimate's switch is at 16*N and is conservative):

| Request rows N (all rows in the request/chunk) | Boundary E = 16N | Merge estimate added | In-place estimate added | Cliff |
|---:|---:|---:|---:|---:|
| 1,000 | 16,000 | 9.65 MiB | 0.14 MiB | ~9.51 MiB |
| 4,096 | 65,536 | 39.41 MiB | 0.14 MiB | ~39.27 MiB |
| 16,384 | 262,144 | 157.54 MiB | 0.14 MiB | ~157.40 MiB |

The table's "Merge estimate added" is for **one kf shard** (K=1; all rows in one
kf shard or no IO pool). When rows span K concurrent kf shards (K =
`min(groups, max(1, parallel_io_pool_size()))`), every shard's estimate carries
the request-wide peak and `idx_top` sums the top K, so the added amount is up
to ~K× the table (the threshold E=16N is unchanged).

The comparison is `E > ratio*M`, so with ratio 16 E = 16N still uses the merge
estimate and E = 16N+1 uses in-place. The in-place estimate is a fixed scratch
bound; the rebuild estimate grows with E (the dominant term is the
545-byte-per-entry safety bound, so it is intentionally pessimistic for short
keys). A request whose budget sits between the two needs is refused at E = 16N
and accepted at E = 16N+1 with the same rows.

For a request that **may delete old indexed entries**
(`request_old_possible`, which includes ordinary bulk-insert/upsert and
bulk-update), the estimate must also cover the rebuild that can follow the
in-request old-key deletes, including deletes by other kf shards sharing the
index file; it is not safe to assume in-place just because the probed E is
above 16×. With one window/request-wide bound D = N = span_req, the rebuild term
persists until `E0 - N > 16N`, i.e. the same request is accepted only above
E = 17N (a shifted cliff, not the 16N row above). With multiple windows (N >
window_cap, span_req = window_cap), D = N, so the rebuild term persists while
`E0 - N <= 16*window_cap`; for example N=262,144 and window_cap=16,384 (span_req
=16,384), E0 must exceed 262,144 + 262,144 = 524,288 before the estimate drops
to the in-place bound. Requests where no row has OLD (e.g. `if_not_exists`
bulk-insert that skips existing keys) see the exact 16N boundary above. When
rows spread over multiple kf shards or `idx_n > 1`, the estimate uses
N/span_req for every candidate file though an individual file's actual batch
`M_s <= span_req`, so the merge band is conservative (it can keep charging
rebuild longer than an actual file's real switch); the table's boundary is
exact for the no-delete request-wide estimate with one index file per field.

How often: per touched btree index file and per request row count N ≥ 63, the
merge branch is the rule while the request could still be in the rebuild range
(the 16N boundary above for no-delete requests; the shifted E0 > 16N + D
boundary for deletable requests); below N=63 the fixed 1000-entry floor governs
the switch, still a small jump. With a steady batch of N new rows per request
per file and no old deletes, that is about the first 16 accepted batches of
growth per file; the next request at E = 16N can be refused, and if such a
request is the only writer it cannot advance E (the refusal writes nothing), so
the same N-sized request stays refused until another write (a smaller batch,
another writer, or a one-off request) pushes E past 16N; then the same request
uses in-place and is accepted. Each file has its own boundary, and with mixed
request sizes each N has its own boundary, so a larger batch can be refused
while a smaller one passes. This is a real jump in the merge's own memory
behaviour, not an estimate artifact; the alternative is to always charge the
merge formula (over-refuses in-place cases that are cheap) or always charge the
in-place bound (under-counts the rebuild, not honest).

**Logical flow.**
1. Prepare one request-scoped probe of candidate btree index files (fields ×
   `index_splits_for(splits)` files for `IT_BTREE` only): one `open` + prefix
   header read (magic + entry_count, 24 bytes) per file, `fstat`/`stat` fallback
   for a failed header when the file exists; store `existing_count` E (0 if
   absent/unreadable and no size; safe file-size bound if header unreadable or
   size known). No bitmap or trigram file look.
2. Once per estimate invocation (once per `typed_bulk_command` request; once
   per candidate prefix in criteria bulk-update boundary search),
   `typed_bulk_index_merge_peak_bytes` computes the request-wide merge peak
   over all candidate files: for each btree field the max over its index files
   of `btree_bulk_merge_peak_bytes(E, request_records, span_req,
   request_old_possible)` (the request-wide interval bound above;
   `span_req = min(request_records, window_cap)`), with a trigram field
   contributing `btree_inplace_scratch_bytes()` into that same max. The result
   is one scalar `merge_peak` (all arguments are request-wide, so it is the
   same for every kf shard). Each per-shard `typed_bulk_index_commit_bytes`
   adds that scalar to its existing index total; no per-shard re-computation.
3. The same total flows unchanged through `idx_top` → `bulk_need_total` and the
   existing form `used_now > limit || est_total > limit - used_now`;
   the existing error text is used and nothing is written on refusal. Sampling
   recomputes reuse the same probe; criteria bulk-update shares one probe
   between its boundary search and its chunks.
4. Probe creation does one header read per candidate file per request;
   per-shard arithmetic does none. No merge code changes beyond sharing the
   ratio decision helper.

**Expected speed.** No per-row work and no writes; one `open` + 24-byte prefix
read per candidate btree index file per request (bounded by btree fields ×
`index_splits_for(splits)`; e.g. one per field at splits 4, up to 64 per field
at splits 4096), in addition to the header read `btree_bulk_merge` already does
at merge time. The interval arithmetic runs once per candidate btree file per
estimate invocation (not per kf shard, not per row; sampling reuses the same
scalar). Benchmark gate is the human's: run bulk benchmarks before and after;
the executor does not benchmark.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Accept the 16× refusal/accepted cliff (and its shifted form when old-key deletes are possible) | always charge merge formula; always charge in-place bound | mirrors the real merge/in-place memory while staying safe across in-request deletes and multi-window growth; the alternatives are dishonest (over-refuse cheap in-place, or under-count rebuild) | DECIDED (human: default accepted) |
| Estimate per touched btree file with the real `btree_bulk_merge_uses_inplace` decision over the request-wide interval `[E0-D, E0+N]` (`D = N` if any request row may have OLD else 0), taking max over fields/index shards for one shard | sum all files/fields; use only probed E | fields and shards are serial within a shard; interval covers same-request deletes, other shards' edits and multi-window growth; max avoids multiplying by fan-out | DEFAULT |
| `E` from one header probe per candidate btree index file per request; missing=0; failed open but stat succeeds or bad/short header uses `st_size / 21` bound; probe reads only magic+entry_count prefix | exact key-size scan; per-kf-shard probes; full 4 KiB read | one cheap look, never per row; safe high on damaged/unreadable input; `btree_bulk_merge_estimate_bytes` stays pure arithmetic | DEFAULT |
| Rebuild value bound `(E+64) * (BT_MAX_VAL_LEN + 1)` and unconditional `M * sizeof(BtEntry)` qsort term | tighter prefix/size-derived bound; exact sum | simple, obviously safe; accepted that it over-estimates typical short keys and can refuse some fitting requests | DEFAULT |
| Charge the page-size-derived in-place scratch bound for trigram (and in-place btree) per shard | ignore trigram; probe `.tg` files | trigram bulk apply is per-trigram `btree_insert`/`delete`, not bulk merge; its peak is the same bounded scratch; no `.tg` file look | DEFAULT |
| Probe allocation failure fails the request before any write with the existing memory/OOM path | fall back silently | no unaccounted merge memory; matches other estimate-init failures | DEFAULT |
| Precompute the request-wide merge peak once per estimate invocation (after probe, N, window_cap and `request_old_possible` are known) and store that scalar in `BulkNeedAcc`; `typed_bulk_index_commit_bytes` receives/adds the scalar | recompute max over fields × idx files inside each per-kf-shard estimate | all inputs are request-wide, so per-shard recomputation repeats identical work (at splits 4096 × many fields it would repeat hundreds of evals per touched shard); precompute keeps it O(fields × idx files) once, reused by sampling recompute | DEFAULT |
| Criteria bulk-update prepares one probe per `cmd_bulk_update` and passes it to boundary search and chunks; probe creation is read-only so dry-run does not refuse on memory | build per chunk/boundary call; skip probe on dry run | one look per candidate file per request, not per chunk/binary-search step; dry run still never predicts memory refusals | DEFAULT |
| `bulk-delete`, single writes, bitmap merge, concurrent writers changing index files after the check, and using less memory remain out of scope | include | separate work; concurrent-writer caveat matches existing reserve-upfront | DEFAULT |
| Update `bulk.md` and `limits.md`: remove “btree merge memory not covered” | leave docs stale | documentation sync | DEFAULT |
| Merge gate: human runs bulk benchmarks before and after | ship unmeasured | speed claim unmeasured; executor never runs benches | DEFAULT |

**Blast radius.** `src/db/btree.c` / `btree.h` (new pure estimate/probe helpers
and shared predicate; `btree_bulk_merge` behaviour unchanged except calling the
shared predicate); `src/db/typed_bulk_insert.h` / `typed_bulk_insert.c` (probe
type/signatures, `BulkNeedAcc`, `BulkChunkPlan`, `bulk_need_*`,
`BulkOpts`/`typed_bulk_command`, `typed_bulk_update_matched`);
`src/db/query_bulk.c` (probe create/free, new
`typed_bulk_index_merge_peak_bytes` precompute, `typed_bulk_index_commit_bytes`
signature/body adding the scalar, `cmd_bulk_update` call sites,
`typed_bulk_update_matched_chunk_boundary`);
`src/db/shard_test_ctl.h` + `src/db/slotcask.c` (TEST_BUILD hook declarations,
definitions, resets; `btree.c` includes `shard_test_ctl.h` under TEST_BUILD);
new `src/test/cases/test_bulk_merge_budget.c` and `build.sh`;
`src/test/cases/test_typed_bulk_update.c` (direct `typed_bulk_update_matched`
calls pass `NULL` probe); `docs/query-protocol/bulk.md`,
`docs/reference/limits.md`, `docs/reference/changelog.md` (edit the existing
Unreleased bulk reserve-upfront exception bullet). No wire, on-disk, schema or
config change.
Behaviour change: bulk insert/update/upsert requests whose index file is in the
merge branch can now be refused up front for memory they previously used
untracked; the same requests are accepted once the estimate is in-place (subject
to the delete/multi-window shift) or with a higher `QUERY_BUFFER_MB`.

**Test strategy.**
- Unit: both `btree_bulk_merge` branches' actual TEST_BUILD high-water ≤
  `btree_bulk_merge_estimate_bytes(E, M)`; decision boundary at
  `E=1000/1001`, `E=16M/16M+1`, overflow-wrap case; interval helper
  `btree_bulk_merge_peak_bytes` covers stale E due to deletes and multi-window
  growth (E0=1601,n=100,span=100: deletes_possible=1 charges rebuild,
  deletes_possible=0 charges in-place; E0=1600,n=262144,span=16384 charges
  ~157 MiB rebuild); missing/corrupt-header probe bounds; `types==NULL`.
- Request: one btree field at splits 4, all M=100 request keys routed to one kf
  shard; two seeded objects at E=1600 and E=1601; `if_not_exists:true` request
  (no OLD) at budget in_place_need + 256 KiB refuses the E=1600 object before
  writing and accepts the E=1601 object after one extra seed; refused request
  leaves count unchanged. A deletable request (bulk-update changing the indexed
  field) at E=1601 is refused at the twin-object tight budget
  `N_rebuild - delta + 256 KiB` defined in Task 1, proving the delete-interval
  bound. Multi-shard shared-index insert-growth and delete-drop tests use the
  same twin-object algebra with `g_shard_test_bulk_used_at_check`.
- Probe count and precompute: `g_shard_test_bt_merge_probe_opens` is one per
  candidate btree index file per request (not per row, per kf shard, per
  sampling recompute, or per chunk/boundary call), zero for
  unindexed/bitmap-only, zero `.tg` probes for trigram-only; include a
  multi-chunk criteria bulk-update case. `g_shard_test_bt_merge_peak_calls` is
  one per candidate btree index file per estimate invocation (not multiplied by
  kf shards; sampling recompute reuses the scalar).
- Existing `test-bulk-reserve`/`test-bulk-budget-accounting` assertions remain
  green; trigram-only estimate grows by the bounded in-place term; bitmap
  estimate bounded test unchanged.

**Out of scope.** Merge algorithm rewrite/streaming merge, bitmap memory,
`bulk-delete`, single-record writes, reducing engine/index memory, per-row
sizing, concurrent writers after the check, new settings.

**Review log.** Round 1 (fresh reviewer): 2 blockers (stale E undercounts
deletes/multi-window/concurrent changes — fixed with request interval and
explicit concurrent-writer out-of-scope; qsort term gated on E!=0 — fixed
unconditional and value-copy cap E+64), 8 majors (BtPageHeader 24 vs 20; boundary
test budget/count; header-helper contract/probe fallback/predicate exposure;
hwm semantics/page_leaf_compact instrumentation; probe lifecycle/dry-run/borrow;
probe-open counter placement and 24-byte prefix read; missed call sites/hook
files/cleanup; sampling test setup), and 10 minors folded in. Round 2 (delta):
no reopened correctness hole in the interval bound; 3 majors fixed — exact
in-place scratch constant (LeafPatch 1160, LeafRec 24: 30*1160 + 194*2 +
193*584 = 147,900 bytes; Task 0 now spells out the inputs), TEST_BUILD hwm
thread-safety/scope (TLS active depth + TLS live counter, atomic CAS max,
ignored outside merge, leaf_ids realloc delta/free), and the delete-rebuild
test's tight budget (twin object measures N_rebuild; limit = N_rebuild - delta
+ 256 KiB where delta is the deletes_possible interval difference); 8 minors
folded in (probe only when nidx>0 and OOM cleanup path; sampling test schema
keeps the btree index; keep subtraction-form limit check; edit existing
changelog bullet; Task 1 stubs make red run compile; probe S_ISREG on both
paths; criteria shared-probe invariant documented; zero-count semantics for
uses_inplace/estimate/peak defined). Round 3 (delta): one new silent-damage
major — the E interval used the per-kf-shard row count, but one btree index
file is shared by several kf shards of the same request (splits=4 shares one
file across all four shards; splits=4096/idx_n=64 shares across 64). Fixed by
using request-wide `request_records` N and `request_old_possible` for E_lo,
E_hi, merge batch/ceiling `span_req = min(N, window_cap)` in every shard's
estimate; Brief table reworded to request rows N; added
`test-bulk-merge-shared-index` covering insert-growth and delete-drop across
four kf shards sharing one index file with the test-only
`g_shard_test_bulk_used_at_check` hook. Four minors folded in (types==NULL
test; named probe parameter positions; probe fstat-failure fallback/read EINTR;
Brief delete-test wording). Round 4 (final allowed delta round): 3 majors fixed
— `request_old_possible` now pre-scanned/passed into `bulk_need_init` before any
shard finishes (not set incrementally in `bulk_need_add`); shared-index insert
test precondition relaxed to `delta > 64 KiB` because the test process DB has
K=1 (`delta` ~211.5 KiB, `used_at_check` cancels between twins); Task 1 adds
probe typedef/create/free stub declarations so its types==NULL test compiles.
Six minors folded in (cliff table K multiplier note; decision table E0+N; trigram
inside the same max; `bulk_need_init` parameter order; ratio helper not pure and
<=0/unset semantics; direct-btree temp-file cleanup). **Round-cap reached (4
rounds); the round-4 fixes are not re-reviewed.** Ready for human approval or an
extra requested review round. Round 5 (extra, human-requested delta): verdict
sound — no blockers or majors; round-4 fixes verified against code; 3
non-blocking clarity minors folded in (remove duplicate "pure" ratio wording;
drop stored `request_records` from `BulkChunkPlan` and pass `rows` per call;
capture hook values into locals immediately after the twin high-budget run).
Human-requested efficiency update (after round 5): request-wide merge peak is
now precomputed once per estimate invocation by
`typed_bulk_index_merge_peak_bytes` and passed as a scalar into
`typed_bulk_index_commit_bytes`/`BulkNeedAcc`, not recomputed per kf shard;
`g_shard_test_bt_merge_peak_calls` pins one call per candidate btree file per
estimate invocation (sampling recompute reuses it). Round 6 (delta): verdict
sound — no blockers or majors; 4 clarity minors folded in (Brief says once per
estimate invocation; `bulk_chunk_need` normalizes window_cap 0→4096 like
`bulk_need_init`; `types==NULL` also defined/tested for the peak helper;
sampling test resets and reasserts peak_calls == 1). Plan converged.
Decision recorded: the 16× cliff is accepted (human: default accepted).

---

## Plan

Execution rules: branch off `main` after sayyiditow/shard-db#461 merges;
tasks in order; `SKIP_TESTS=1 ./build.sh`; test with
`./build/bin/shard-db-test run-all --jobs 8`; remove `/tmp/shard-db-*` after
runs; check `pgrep -a -f "shard-db-(test|bench)"` before rebuilding; leave
everything uncommitted for review. Do not run benchmarks (the human does). If
the code does not match a stated fact, write `PLAN_NOTES.md` describing the
mismatch and halt; do not guess. If a decision is not covered, stop and ask.
Never weaken a test.

### Facts / Task 0 — confirm in code (halt on mismatch)

Record in `PLAN_NOTES.md`:
1. `btree_bulk_merge` (`btree.c`) reads `BtFileHeader` from `path`, computes
   `existing_count` (0 if open/read/magic fails), and the in-place predicate is
   `ratio > 0 && existing_count > 1000 && existing_count > new_count * ratio`
   with `ratio = SHARDKV_BULK_RATIO` or 16. The in-place branch calls
   `btree_insert_batch_locked`; the rebuild branch calls `bt_extract_all`,
   `qsort(new_entries, new_count, ...)` unconditionally, allocates `combined`
   only when `exist_count != 0`, and calls `btree_bulk_build_locked`.
2. `bt_extract_all` allocates `(entry_count + 64) * sizeof(BtEntry)` and
   `malloc(it.key_len + 1)` per entry up to the cap; `btree_bulk_build_locked`
   grows `leaf_ids` (uint32) and per-level `parent_ids`; `bt_split_leaf` and
   `page_leaf_compact` each allocate `leaf_max_entries() * (sizeof(LeafRec) +
   BT_MAX_VAL_LEN + BT_HASH_SIZE)`; `page_insert_at_leaf` uses per-thread
   `t_leaf_ins_scratch` (`patch_cap * sizeof(LeafPatch) +
   (leaf_max_entries()+1)*sizeof(uint16_t)`). Confirm `sizeof(BtEntry) == 32`,
   `BT_MAX_VAL_LEN == 544`, `sizeof(BtPageHeader) == 24`,
   `BT_LEAF_RESTART_K == 16`, `sizeof(LeafPatch) == 1160`,
   `sizeof(LeafRec) == 24` (three 8-byte fields); at 4 KiB pages
   `leaf_max_entries() == 193`, `patch_cap == 30`, and the in-place
   scratch+leaf-walk bound is `30*1160 + (193+1)*2 + 193*(24+544+16) =
   147,900` bytes (halt if any differs).
3. `v2_bulk_ins_apply_window` applies `IT_BTREE` via `idx_build_field_worker`
   → `btree_bulk_merge` (fields serially, index shards serially inside the
   worker); `IT_TRIGRAM` via `update_idx_fn` per `tg_ops` entry
   (`tg_idx_insert`/`tg_idx_delete` → `btree_insert`/`btree_delete`); `IT_BITMAP`
   via `bitmap_prepare_window_apply`. Trigram does NOT call
   `btree_bulk_merge` in this path.
4. `typed_bulk_index_commit_bytes` is called from `bulk_need_finish_shard`;
   `bulk_need_total` sums top-K `idx_top` + engine; `typed_bulk_command`
   checks `used_now > limit || est_total > limit - used_now` once before
   `slotcask_bulk_request_execute`; sampling recompute re-enters the same
   estimate. `typed_bulk_update_matched_chunk_boundary` calls `bulk_chunk_need`
   (gallop + bisect) and `cmd_bulk_update` calls that boundary function once per
   chunk in each of its validation and execution loops, then calls
   `typed_bulk_update_matched` per chunk, which calls `typed_bulk_command`.
5. `db->bulk_commit_window` (default 16384 in `db.env`/embedded, fallback
   4096) is the `window_cap` passed to the estimate; `span = min(n, window_cap)`.
6. In the test process DB (`test_get_process_db`), `bulk_commit_window` is
   ≥100; object `splits=4` has `index_splits_for(4) == 1`; all request rows can
   be routed to one kf shard by choosing keys whose
   `compute_record_shard(compute_hash_raw(key), 4) == 0`. `pdb` exposes
   `query_buffer_max_bytes` (save/restore as in `test_bulk_reserve.c`).

### Task 1 — TEST_BUILD hooks and failing tests (red first)

1. Add TEST_BUILD-only hooks declared in `shard_test_ctl.h`, defined in
   `slotcask.c` next to the existing `g_shard_test_bulk_*` counters, and reset in
   `shard_test_ctl_reset()`:
   - `_Atomic size_t g_shard_test_bt_merge_hwm`: peak live heap bytes actually
     allocated by the most recent `btree_bulk_merge` call on a single-threaded
     test. In `btree.c` under `#ifdef TEST_BUILD` (include `shard_test_ctl.h`):
     use `_Thread_local int bt_merge_tls_active` (depth/flag set around the
     body of `btree_bulk_merge`) and `_Thread_local size_t bt_merge_tls_live`;
     instrumentation updates the TLS live counter only when
     `bt_merge_tls_active > 0` (so `bt_split_leaf`/`page_leaf_compact`/
     `leaf_insert_scratch` calls from ordinary writes and parallel
     `update_idx_fn` workers are ignored). At `btree_bulk_merge` entry
     `atomic_store(&g_shard_test_bt_merge_hwm, 0)` and TLS live=0; every
     alloc/free hook adds/subtracts the requested bytes in TLS live and raises
     `g_shard_test_bt_merge_hwm` only via an atomic CAS max
     (`bulk_test_hwm_raise`-style), so concurrent merges in tests are data-race
     free (their readings are only asserted by single-threaded tests). Hook
     sites: `bt_extract_all` entries array + each value copy; `combined`;
     `btree_bulk_build_locked` leaf_ids initial alloc, `realloc` growth delta
     and free, parent_ids; `bt_split_leaf` and `page_leaf_compact` arrays; and
     the full `patch_cap*sizeof(LeafPatch) + (max_entries+1)*sizeof(uint16_t)`
     TLS scratch once per merge when `leaf_insert_scratch` is touched (add the
     full capacity on first touch in the merge, subtract at merge exit in the
     TLS hook bookkeeping even though the real TLS buffer persists). `qsort`'s
     libc workspace is not observable; keep the formula term for it.
   - `_Atomic size_t g_shard_test_bt_merge_probe_opens`: incremented once at
     the top of the public `btree_bulk_merge_existing_entries` (including a
     missing-file attempt), never in `btree_bulk_merge` itself.
   - `_Atomic size_t g_shard_test_bt_merge_peak_calls`: incremented once per
     call to `btree_bulk_merge_peak_bytes` under TEST_BUILD (Task 2 adds the
     increment at that helper; reset in `shard_test_ctl_reset()`).
   - `_Atomic size_t g_shard_test_bulk_used_at_check`: set to `used_now` in
     `typed_bulk_command` when it is loaded for the up-front limit check
     (alongside `bulk_need_record_hooks`), reset in `shard_test_ctl_reset()`.
     TEST_BUILD only.
   - No probe-open counter in production builds; hwm code is `#ifdef TEST_BUILD`.
2. Add `src/test/cases/test_bulk_merge_budget.c` to `build.sh` next to
   `test_bulk_reserve.c`. To make the pre-implementation red run compile (so it
   fails assertions, not the compiler), Task 1 also adds:
   - the four new btree.h declarations with temporary stubs in `btree.c`
     (`uses_inplace` returns 1, `estimate_bytes`/`peak_bytes`/`existing_entries`
     return 0), replaced by Task 2 (the `peak_calls` hook increment lands with
     the real Task 2 `peak_bytes`);
   - the opaque `typedef struct TypedBulkIndexProbe TypedBulkIndexProbe;` and
     `typed_bulk_index_probe_create`/`typed_bulk_index_probe_free` declarations
     in `typed_bulk_insert.h`, with temporary stubs in `query_bulk.c` (`create`
     allocates an empty probe struct without opening files, `free` frees it),
     replaced by Task 3.
   It runs in-process against `test_get_process_db()`,
   saves/restores `pdb->query_buffer_max_bytes` around tight-budget sections,
   drops every object it creates with `tu_pdb_drop_object` before returning, and
   removes its direct-btree temp files/directories (create them under
   `/tmp/shard-db-*` and unlink/rmdir at test end). Write and run these asserts
   before the implementation; paste the red output
   in `PLAN_NOTES.md`:
   - `test-btree-merge-estimate` (btree unit, direct):
     - Build a btree with E entries via `btree_bulk_build`/`btree_insert`. For
       rebuild `(E=1600,M=100)`, in-place `(E=1601,M=100)`, small `(E=500,M=100)`,
       and empty/missing file: run `btree_bulk_merge` with M entries and assert
       the per-call `g_shard_test_bt_merge_hwm <=
       btree_bulk_merge_estimate_bytes(E, M)`; reset the hwm at each
       `btree_bulk_merge` entry makes each check independent.
     - Assert `btree_bulk_merge_uses_inplace` boundary: rebuild at E=1600,M=100
       and E=1000,M=62; in-place at E=1601,M=100 and E=1001,M=62; overflow
       safety: M=SIZE_MAX/8 with ratio 16 → false (no wrap to in-place);
       missing path probe returns 0; existing valid file returns its header
       count; a corrupt-magic file returns `st_size / 21` bound and the probe
       open counter increments once per call.
     - Assert `btree_bulk_merge_peak_bytes` interval: `(E0=1601, n=100,
       span=100, deletes_possible=1)` returns the rebuild formula at
       E=1600,M=100; `deletes_possible=0` returns the in-place bound;
       `(E0=1600, n=262144, span=16384, deletes_possible=0)` returns the rebuild
       formula at E=262144,M=16384; `(E0=300000, n=262144, span=16384,
       deletes_possible=0)` returns the in-place bound; saturating large inputs
       return `SIZE_MAX`.
   - `test-bulk-merge-budget-boundary` (JSON bulk-insert): create two objects
     with one int field and one `IT_BTREE` index at `splits=4`; seed object A
     with 1600 entries and object B with 1601 entries (unique keys/values, high
     budget). Build a 100-record `bulk-insert` with `"if_not_exists":true` whose
     keys all route to kf shard 0 (find them via
     `compute_hash_raw`/`compute_record_shard`) and are new to both objects; send
     it to B at 256 MiB to learn `in_place_need = g_shard_test_bulk_need`; free
     B's response. Set budget `in_place_need + 256 KiB` (covers `used_now`,
     which is well below 256 KiB for 100 rows; matches the existing
     `test_bulk_reserve` pattern) and send the same request to A: assert it is
     refused with the existing `out of memory (query memory budget exceeded:
     needs about` text, no `"inserted"` field, and A's count is still 1600.
     Insert one extra seed row into A at 256 MiB (E becomes 1601), then send the
     same request at the same tight budget: assert it succeeds and A's count is
     **1701** (1601 seed + 100).
   - `test-bulk-merge-delete-rebuild`: create two identically seeded
     one-btree-field objects D0 and D1 at `splits=4`, E=1601, with the 100
     target keys all in kf shard 0. Build a 100-record `bulk-update` (records
     form) changing the indexed int field to fresh values for those keys. Run
     it against D1 at 256 MiB and read `N_rebuild = g_shard_test_bulk_need`
     (D1 is then mutated and not reused). Compute
     `delta = btree_bulk_merge_peak_bytes(1601, 100, 100, 1) -
     btree_bulk_merge_peak_bytes(1601, 100, 100, 0)` and set the tight budget
     to `N_rebuild - delta + 256 KiB` (this is the D0 in-place need plus the
     256 KiB margin; `used_now` is ~60 KiB for 100 rows). Send the same update
     to untouched D0 at that tight budget: assert it is refused before writing
     (error text, no `"updated"`, count still 1601) because
     `total_old != 0` makes E_lo=1501 and the rebuild estimate applies; a buggy
     `deletes_possible=0` estimate would fit. Then send it at 256 MiB and
     assert `"updated":100` and the count stays 1601. This pins the
     stale-E-after-delete fix.
   - `test-bulk-merge-probe-once`: with the same one-btree-field object and a
     100-row request spanning all four kf shards (`splits=4`), reset
     `g_shard_test_bt_merge_probe_opens` and
     `g_shard_test_bt_merge_peak_calls`, run the request at high budget, assert
     opens == 1 and peak_calls == 1 (one index file, once per request, not per
     kf shard or row).
     Repeat with the same one-btree-index schema plus a large varchar field for
     sampling (mirror `t_update_and_sampling` in `test_bulk_reserve.c`: short
     seeded rows, a budget that succeeds only after OLD sampling); reset both
     counters before it and assert `g_shard_test_bulk_samples > 0`, probe opens
     still == 1, and peak_calls still == 1 for the whole request (the
     precomputed scalar is reused, not recomputed). Create a bitmap-only object and assert opens == 0; a trigram-only
     object and assert opens == 0 and `g_shard_test_bulk_est_index > 0`. Create
     an object with one btree index, seed rows, run a criteria `bulk-update`
     under a budget that forces ≥2 chunks (use the `t_criteria_chunks` pattern),
     and assert probe opens == 1 for the whole request.
   - `test-bulk-merge-shared-index`: one btree field at `splits=4` (one `.idx`
     file shared by all four kf shards). Seed twin objects with E=900 (insert
     growth) and separate twin objects with E=1701 (delete drop), all rows in
     that one index file. For the insert case, send 400-record
     `bulk-insert` with `"if_not_exists":true` and new keys chosen across all
     four kf shards (100 per shard, so groups=4 and the per-shard bug would use
     n=100 while the request-wide bound uses N=400); for the delete case send a
     400-record `bulk-update` changing the indexed int field for 100 existing
     keys per shard. Use `g_shard_test_bulk_used_at_check` (see Task 1 hook)
     and `K = min(4, max(1, parallel_io_pool_size()))`:
     - insert case: run twin T1 at 256 MiB, then immediately copy both
       `N_ins = g_shard_test_bulk_need` and `used1 =
       g_shard_test_bulk_used_at_check` into locals before any other call;
       `delta = K * (peak(900, 400, 400, 0) - peak(900, 100, 100, 0))`; require
       `delta > 64 KiB` (the identical twin's `used_at_check` cancels between
       T0 and T1); set limit `N_ins - delta + used1 + 64 KiB`; send the same
       request to untouched T0 → must be refused before writing; 256 MiB on T0
       commits all 400.
     - delete case: run twin D1 at 256 MiB, copy `N_del =
       g_shard_test_bulk_need` and `used_d = g_shard_test_bulk_used_at_check`
       into locals; `delta = K * (peak(1701, 400, 400, 1) - peak(1701, 100, 100,
       1))`; require `delta > 64 KiB`; set limit `N_del - delta + used_d + 64
       KiB`; send the same update to untouched D0 → must be refused before
       writing (count unchanged); 256 MiB on D0 commits 400 updates.
     A per-shard-n implementation would compute `N_ins - delta` / `N_del - delta`
     and accept, so these refuse assertions pin the shared-index request-wide
     interval.
   - `test-bulk-merge-overflow`: unit-call the estimate with `E = SIZE_MAX/2,
     M = SIZE_MAX/2`, and `btree_bulk_merge_peak_bytes` with saturating inputs,
     assert `SIZE_MAX` (no wrap to a small value). Assert `estimate(E, 0) == 0`,
     `peak(E, 0, 0, *) == 0`, `uses_inplace(E, 0) == false`, and that creating
     the probe with `types == NULL` treats fields as `IT_BTREE` and counts probe
     opens once per candidate btree file; assert
     `typed_bulk_index_merge_peak_bytes` with `types == NULL` also treats fields
     as `IT_BTREE` (peak_calls == one per candidate btree file).
3. Keep `test-bulk-reserve` and `test-bulk-budget-accounting` unchanged except
   where a new assertion is additive (never weaken one). If an existing test's
   budget is now too tight solely because the estimate became honest, change
   its limit and report the exact change in `PLAN_NOTES.md` (do not truncate
   its assertions). Update the three direct `typed_bulk_update_matched` calls in
   `src/test/cases/test_typed_bulk_update.c` to pass a `NULL` probe.

### Task 2 — btree helpers

In `src/db/btree.c` / `btree.h`:
1. Keep `btree_bulk_merge`'s existing header read and `existing_count` failure
   behaviour unchanged. Replace only its ratio predicate with the shared public
   helper `int btree_bulk_merge_uses_inplace(size_t existing_count, size_t
   new_count)` (declared in `btree.h`): reads `SHARDKV_BULK_RATIO` (default 16),
   returns false if `ratio <= 0`, `new_count == 0`, `existing_count <= 1000`, or
   `existing_count <= new_count * ratio`; compute `new_count * ratio` with an
   overflow check (`new_count > SIZE_MAX/(size_t)ratio` → false, because the
   product exceeds any representable E, so the predicate `E > product` is false).
   Define `size_t btree_bulk_merge_ratio(void)` (reads `SHARDKV_BULK_RATIO` with
   `getenv`/`atoi`, so not pure): returns 16 when unset, 0 when the parsed value
   is <= 0 (matching the existing merge predicate), and the parsed positive
   ratio otherwise; `btree_bulk_merge_uses_inplace` and the estimate helpers
   must use this same value.
2. Public probe helper:
   - `size_t btree_bulk_merge_existing_entries(const char *path)`: increment
     `g_shard_test_bt_merge_probe_opens` once under TEST_BUILD; `open(path,
     O_RDONLY)`. If open succeeds: `fstat` the fd; on fstat failure close and
     fall back to `stat(path)` regular-size bound (below); if `S_ISREG` is
     false close and return 0. Read only the prefix through `entry_count`
     (`offsetof(BtFileHeader, entry_count) + sizeof(((BtFileHeader *)0)->entry_count)`
     bytes = 24) with an EINTR retry loop (or `pread` loop); if full read and
     `magic == BT_MAGIC`, close and return `entry_count`; otherwise return
     `st_size / 21` (minimum encoded leaf entry 19 + 2-byte slot) saturated; if
     size <= 0 return 0. If open fails (or fstat fails): `stat(path)`; if it
     succeeds with `S_ISREG` and size > 0 return `st_size / 21`; else return 0.
     Never write. Always close any opened fd.
   - `size_t btree_inplace_scratch_bytes(void)`: compute from current
     `bt_page_size` via `leaf_max_entries()`:
     `max = leaf_max_entries()`;
     `patch_cap = 2 + 2 * ((max + BT_LEAF_RESTART_K - 1) / BT_LEAF_RESTART_K) + 2`;
     return saturated
     `patch_cap * sizeof(LeafPatch) + (max + 1) * sizeof(uint16_t) + max * (sizeof(LeafRec) + BT_MAX_VAL_LEN + BT_HASH_SIZE)`.
     (Covers one leaf-insert scratch array plus one split or compact array;
     both private structs live in `btree.c`.)
   - `size_t btree_bulk_merge_estimate_bytes(size_t existing_count, size_t
     new_count)`: if `new_count == 0` return 0; otherwise pure arithmetic,
     saturated (overflow → `SIZE_MAX`).
     - If `btree_bulk_merge_uses_inplace(existing_count, new_count)` return
       `btree_inplace_scratch_bytes()`.
     - Else return
       `(E + 64) * sizeof(BtEntry) + (E + 64) * (BT_MAX_VAL_LEN + 1) + M * sizeof(BtEntry) + (E ? (E + M) * sizeof(BtEntry) : 0) + (E + M) * 4 * sizeof(uint32_t) + 4096`
       with every add/mul saturated. (The terms are: extracted entry array,
       worst-case value copies up to the extract cap, unconditional conservative
       `qsort` workspace, combined array when E>0, worst-case leaf/parent id
       arrays, small fixed slack.)
   - `size_t btree_bulk_merge_peak_bytes(size_t existing_count, size_t
     request_new_total, size_t span_req, int deletes_possible)`: if
     `request_new_total == 0 || span_req == 0` return 0; otherwise pure
     arithmetic, saturated. Here `request_new_total` is the request-wide row
     count N (all records of the request/chunk reaching the engine), not the
     per-shard count. `D = deletes_possible ? request_new_total : 0`; `E_lo =
     existing_count > D ? existing_count - D : 0`; `E_hi = sat_add(existing_count,
     request_new_total)`; `ratio = btree_bulk_merge_ratio()` (shared default 16;
     if ratio <= 0 then `ceiling = SIZE_MAX`, else `ceiling =
     max(1000, sat_mul(ratio, span_req))`). If `E_lo > ceiling`, return
     `btree_inplace_scratch_bytes()`; else `E_rebuild = min(E_hi, ceiling)` and
     return `max(btree_bulk_merge_estimate_bytes(E_rebuild, span_req),
     btree_inplace_scratch_bytes())`. This is the request-wide interval bound:
     it covers old-key deletes lowering E and earlier windows/other kf shards
     raising E on a shared index file; zero count (n=0) is not estimated
     (existing function returns 0 for n==0).
   Expose one public `size_t btree_bulk_merge_ratio(void)` in `btree.h` (reads
   `SHARDKV_BULK_RATIO`; returns 0 if parsed ratio <= 0, 16 when unset, else the
   parsed ratio) and use it in `uses_inplace` and `peak_bytes` so they never read
   the env differently.
3. Do not alter merge ordering, publish semantics, ratio default, or any write
   behaviour. Tests from Task 1 for the helpers/decision/hwm/interval must now
   pass.

### Task 3 — probe and estimate integration

1. In `typed_bulk_insert.h` declare opaque `TypedBulkIndexProbe` and:
   - `TypedBulkIndexProbe *typed_bulk_index_probe_create(const char *db_root,
     const char *object, const Schema *sc, const char fields[][256],
     const enum IndexType *types, int nidx);`
   - `void typed_bulk_index_probe_free(TypedBulkIndexProbe *p);`
   - `size_t typed_bulk_index_merge_peak_bytes(const TypedBulkIndexProbe *probe,
     const Schema *sc, const TypedSchema *ts, const char fields[][256],
     const enum IndexType *types, int nidx, size_t request_records,
     int request_old_possible, size_t window_cap);`
   Extend `typed_bulk_index_commit_bytes` with a final `size_t merge_peak`
   argument (appended after `window_cap`): it only adds that scalar to the
   existing index total (saturating); it no longer needs probe/request args.
   Define the probe and `typed_bulk_index_merge_peak_bytes` in `query_bulk.c`
   (near `typed_bulk_index_commit_bytes`): the probe stores `nidx`, `idx_n =
   index_splits_for(sc->splits)`, per-field offsets and a flat `size_t *existing`
   array containing one E per `(IT_BTREE field, idx shard)`.
   `typed_bulk_index_probe_create` allocates the struct/array (returning NULL
   with `errno=ENOMEM` on failure; returns a small empty probe when no btree
   fields), loops fields in order (treat `types==NULL` as all `IT_BTREE` like
   `typed_bulk_index_commit_bytes`): skip `IT_BITMAP` and `IT_TRIGRAM` (no file
   look), and for each `IT_BTREE` field and each `s = 0..idx_n-1` builds the
   path with `build_idx_path(path, ..., fields[fi], s)` and calls
   `btree_bulk_merge_existing_entries(path)` once. Store E. The probe is
   read-only and immutable after creation; it is not shared across concurrent
   requests.
2. `typed_bulk_index_merge_peak_bytes` is the once-per-estimate-invocation
   precompute. If `request_records == 0 || nidx <= 0` return 0. Compute
   `span_req = min(request_records, window_cap)` and `deletes_possible =
   request_old_possible ? 1 : 0` once. Then loop indexed fields once:
   - `IT_BITMAP`: contributes 0;
   - `IT_TRIGRAM`: contributes `btree_inplace_scratch_bytes()` (per-trigram
     `btree_insert`/`delete`; no whole-index merge);
   - `IT_BTREE`: if `probe == NULL` return `SIZE_MAX` (fail-safe; all callers
     pass a probe), otherwise contributes the max over `s = 0..idx_n-1` of
     `btree_bulk_merge_peak_bytes(probe->existing[off[fi]+s], request_records,
     span_req, deletes_possible)`.
   Treat `types == NULL` as all `IT_BTREE` (same clause as
   `typed_bulk_index_commit_bytes`). Return the max across all fields (never
   sum fields; trigram shares the same max). Each call performs at most `btree
   fields × idx_n` peak evaluations once for the whole estimate, not per kf
   shard and not per row.
3. `typed_bulk_index_commit_bytes` (keep all existing terms and the existing
   staged-key/scratch math unchanged): compute `span = n < window_cap ? n :
   window_cap` for staging as today, and add the final `merge_peak` scalar to
   `total` with saturating arithmetic. Keep the existing `scratch` term
   (`idx_n*3*sizeof(size_t) + n*sizeof(BtEntry)`) because it covers
   `idx_build_field_worker`'s `parted`/counts/offsets/cursor; do not
   double-count `parted`.
4. Wire the precomputed scalar through the accumulator (`typed_bulk_insert.c`):
   - Add `size_t merge_peak` to `BulkNeedAcc` and `bulk_need_init` (appended
     after `patch_len`); `bulk_need_finish_shard` passes `a->merge_peak` to
     `typed_bulk_index_commit_bytes`. `bulk_need_total` and the one up-front
     limit check stay unchanged. `BulkChunkPlan` stores the probe and the
     existing schema/fields/field types/patch context (no stored
     `request_records`); `bulk_chunk_need` computes the scalar per invocation
     with its `rows` argument and `request_old_possible = rows > 0 ? 1 : 0` (or
     scan `mvlens` for any nonzero). Resolve `window_cap` the same way
     `bulk_need_init` does: `window_cap = p->db && p->db->bulk_commit_window >
     0 ? (size_t)p->db->bulk_commit_window : 4096` (or store that normalized
     value in `BulkChunkPlan`), and pass it to both
     `typed_bulk_index_merge_peak_bytes` and `bulk_need_init`.
   - `request_old_possible` is computed **before** feeding/finishing any shard:
     in `typed_bulk_command`, after `bulk_row_prepare_est` has set each row's
     `est_old_can`/`est_old`, scan all inputs' rows once and set the flag if any
     has `est_old_can` (or `est_old != 0`); pass the request-wide `nrec` (rows
     in `inputs`, not `b.count`, so prebuild-rejected rows are excluded) as
     `request_records`. Compute `merge_peak =
     typed_bulk_index_merge_peak_bytes(probe, sc, ts, indexes, index_types,
     nidx, nrec, request_old_possible, window_cap)` once when `nidx > 0` (0
     otherwise), pass it into the initial `bulk_need_init`, and reuse the same
     scalar in the post-sampling recompute (do not recompute it there). Do not
     mutate `request_old_possible` per shard or in `bulk_need_add`.
   - In `typed_bulk_command`: if `o->probe != NULL`, use it (borrowed, never
     free or replace it). Otherwise, only when `nidx > 0`, create one local
     probe after all early returns (zero rows, dry-run branch, invalid
     `if_by_key`) and after the bridges exist, immediately before the first
     `bulk_need_init` inside the `groups` block; when `nidx == 0` pass `NULL`.
     On probe-create failure, free `bridges` and every created bridge, release
     `bridge_array_bytes` from `b.memory`, free `inputs`/`cells`/`recs`
     (matching the other estimate-init failure exits), set `errno=ENOMEM` and
     `goto fail:` so the existing `out of memory (index memory budget
     exceeded: ... )` text is returned. Free the owned probe at every exit
     after creation: `bulk_need_init` failure, sampling `bulk_need_init`
     failure, the refusal path, after `slotcask_bulk_request_execute` returns,
     and at `fail:` if created. (Borrowed `o->probe` is never freed.)
   - Extend `typed_bulk_update_matched_chunk_boundary` (and its `BulkChunkPlan`)
     with the probe argument appended after `errcap`. Add a `const
     TypedBulkIndexProbe *probe` final parameter to
     `typed_bulk_update_matched` in `typed_bulk_insert.h`/`.c` (after `agg`) and
     pass it through `BulkOpts` to `typed_bulk_command`; update the direct test
     calls in `test_typed_bulk_update.c` to pass `NULL` as the last argument.
     Each boundary `bulk_chunk_need` call computes its own `merge_peak` once for
     its candidate `rows` (N changes across gallop/bisect, so it is per
     candidate call, not per shard or chunk row); the matched update path has
     OLD for every matched row. In `cmd_bulk_update` create one probe after
     `load_index_specs` succeeds (if nidx>0; on create failure use the existing
     `out of memory` reply and free the existing allocations), pass it to every
     `typed_bulk_update_matched_chunk_boundary` call site (both validation and
     execution loops, per chunk) and every `typed_bulk_update_matched` chunk
     call, and free it once at every exit of `cmd_bulk_update` (error returns
     after creation and normal end). Do not create a second probe inside
     `typed_bulk_command` for chunks; each chunk's command computes its own
     `merge_peak` once for its `nrec`/request_old_possible.
   - Do not add any per-row lookup; do not open index files inside
     `typed_bulk_index_commit_bytes` or `typed_bulk_index_merge_peak_bytes`; do
     not change `bulk_need_format_error`, the existing `used_now > limit ||
     est_total > limit - used_now` check, dry-run refusal behaviour, or any
     `slotcask`/index apply code. Probe creation is read-only;
     `typed_bulk_command` dry runs return before creation; `cmd_bulk_update`
     dry runs may do the read-only probe opens (they never refuse on memory).
5. Edge cases to honour: `nidx == 0` → unchanged, index estimate 0, no probe
   created; bitmap-only → unchanged, no probe opens; trigram-only → no probe
   opens, in-place bound only; missing btree file → E=0; unreadable/bad-header
   existing btree file → safe `st_size/21` bound (stat failure/non-regular →
   0); `SHARDKV_BULK_RATIO` unset or <=0 → same decision as `btree_bulk_merge`;
   overflow anywhere → `SIZE_MAX` so the normal check refuses cleanly; probe
   create OOM → existing request error before any write;
   `btree_bulk_merge_peak_bytes` with span=0 or request_new_total=0 returns 0;
   `typed_bulk_index_merge_peak_bytes` with `request_records == 0` or
   `nidx <= 0` returns 0; criteria chunks share the probe's E0 range on the
   invariant that each completed matched update replaces one old btree entry
   with one new entry in the same index file (record-key hash routing) — state
   it in a comment so future routing changes revisit this.

### Task 4 — docs and test-suite gate

1. Update `docs/query-protocol/bulk.md` (the paragraph saying `bulk-delete` and
   btree merge memory are not covered) and `docs/reference/limits.md` (bulk
   row) to state that btree merge memory is included in the up-front estimate
   for bulk insert/update/upsert; `bulk-delete` remains uncovered. In
   `docs/reference/changelog.md`, edit the existing `## Unreleased (bulk
   reserve-upfront)` exception bullet that says `bulk-delete` and btree merge
   memory are not covered so it names only `bulk-delete` (do not invent a
   release version or add a new Unreleased section).
2. Run `SKIP_TESTS=1 ./build.sh`, then targeted
   `./build/bin/shard-db-test run test-btree-merge-estimate`,
   `test-bulk-merge-budget-boundary`, `test-bulk-merge-delete-rebuild`,
   `test-bulk-merge-shared-index`, `test-bulk-merge-probe-once`,
   `test-bulk-merge-overflow`, `test-bulk-reserve`,
   `test-bulk-budget-accounting` (the new test file's
   registered cases are in the new file; use their exact registered names), then
   the full `./build/bin/shard-db-test run-all --jobs 8`; remove
   `/tmp/shard-db-*` after each run. Paste real command outputs in
   `PLAN_NOTES.md`; do not run benchmarks; leave the branch uncommitted for
   review.
