# Multi-key `get` / `exists`: remove quadratic per-shard work (issue #478)

Branch: `perf/get-multi-matching`. Base: `main` @ `b88793d`.

## Brief

### Problem and root cause
`get` with `keys` (get-multi) groups keys by kf shard and runs one worker per shard. For every record the storage layer hands back, the callback `batch_fetch` (`src/db/typed_read_command.c`) walks **all** of that shard's request entries looking for the one it belongs to, and keeps walking after a match, so a shard with *m* keys costs m² entry comparisons. It runs while the shard's kf reader is held. `exists` / `not-exists` with `keys` have a separate quadratic: `bulk_lookup_in_kfshard_impl` (`src/db/slotcask.c`) orders the found records by segment file with an **insertion sort**, which is O(m²) when the records are spread over several streams. Smaller waste on the same path:
- the get-multi worker goes through a generic multi-shard resolve and then fetch. Per worker that means about six arrays sized by `splits`, and every key probed in the keyfile twice: once to resolve, once to revalidate after the reader was dropped and taken again;
- every rendered row re-runs `read_selection` and a whole-schema check.

### Logical flow
1. Add a single-shard fetch primitive to slotcask. It takes the kf reader once, probes each requested hash once, sorts the hits by segment location, and calls back with the **input position** of each hit, all under the same reader.
2. The get-multi shard worker calls it. The callback goes straight to its entry by position (O(1)) instead of scanning the entry list. The per-row `read_selection` call goes, and the schema check runs once per worker.
3. `exists` / `not-exists`: the insertion sort in `bulk_lookup_in_kfshard_impl` becomes a `qsort` on a small (sid, fid, position) array.
4. The admission charge in `read_keys_json` is recomputed from what these paths now allocate (no `splits`-sized term per worker).
5. Changelog entry.

### Decisions
| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| New single-shard primitive that calls back with the input position (`slotcask_kf_shard_fetch_checked`) | (a) keep `slotcask_bulk_resolve_and_fetch_checked` and sort the shard's entries by hash, then binary-search in the callback; (b) hash table in the callback | Removes the quadratic, the per-worker `splits`-sized allocations and the second keyfile probe in one change. (a) fixes only the quadratic. The old primitive stays for its other caller (`query_aggregate.c`). | DEFAULT |
| One kf reader held from the probe through the last callback | Keep resolve → release → reacquire → revalidate | Same per-shard "pre-or-post" consistency contract (already required during fetch), and simpler. **Side effect:** today a key updated by a concurrent writer between the two phases is dropped and answered `null` even though it exists. After this change it returns the current record. | DEFAULT |
| Duplicate keys in one request: each occurrence gets its own probe and callback | Keep today's "first callback satisfies every duplicate" | Positions make this free. Output is identical: every duplicate renders the same record. | DEFAULT |
| Recompute the get-multi / exists admission charge from the new allocations | Keep today's charge (over-counts by `splits × 40 B` per worker) | Today a get-multi touching more than about 1,600 shards is refused at `splits=4096` with the default 256 MB budget, whatever the key count. **Behaviour change:** such requests (and some near-limit ones at lower splits) are now admitted, with the charge still at or above what is really allocated. | NEEDS YOU |
| Regression tests use TEST_BUILD-only operation counters (matching steps, sort comparisons) and one TEST_BUILD park hook (concurrent update) | Timing-based tests | Deterministic, and they fail on the base branch. Timing tests flake. The park-hook test uses one short sleep, which can only make the base-branch failure proof weaker on a very slow machine, never the post-change test flaky. | DEFAULT |
| A/B benchmark before merge: you run `bench-kv` (bulk GET / bulk EXISTS, 10K keys/request) before and after | No bench | AGENTS.md: the user runs benches. Expect a gain that grows with keys per shard; a regression beyond 5% on any phase blocks merge. | NEEDS YOU |

### Blast radius
- New public symbols in `slotcask.h`: `SlotcaskIndexedScanCb`, `slotcask_kf_shard_fetch_checked`, `slotcask_kf_shard_fetch_bytes_per_hash`, `slotcask_bulk_lookup_bytes_per_rec`. Additive. TEST_BUILD-only counters and hook flags in `shard_test_ctl.h`.
- Docs: `docs/reference/changelog.md`, `docs/concepts/ordinary-type-integration.md` (describes the multi-key read pattern).
- `slotcask_bulk_lookup_in_kfshard(_checked)`: same signature, same results. Callers: `typed_read_command.c` (exists/not-exists) and `test_bulk_lookup_kf_held_gap.c`.
- `slotcask_bulk_resolve_and_fetch_checked`: unchanged. Its remaining caller is `query_aggregate.c`.
- `typed_read_command.c`: file-local `batch_fetch`, `batch_shard_worker`, `batch_render_cost`, `read_keys_json`, `ReadShard`.
- Wire output: byte-identical for the same data. The admission change can only turn a former `query memory buffer exceeded` reply into a normal reply.
- No on-disk, config or CLI change.

### Test strategy
- get-multi matching work is linear: 4,096 keys in one shard → matching steps ≤ 2 × keys (base: n² ≈ 16.8 M).
- exists ordering work is n log n: 4,096 keys over 8 streams → comparisons ≤ 8 · n · log2 n (base: about 3.7 M).
- get-multi output equals an oracle built from single-key reads, across 8 shards and 4 streams, with duplicates and misses.
- Exact default / `dict` / `rows` / `csv` get-multi output for a small fixture with a duplicate and a miss, captured on base and unchanged after.
- A key updated by a concurrent writer while get-multi has resolved it but not yet read it: base answers `null`, after returns a record.
- Primitive unit tests: positions, duplicates, misses, a deleted input key, callback stop, wrong-shard hash rejected, corrupt segment record → `EILSEQ`.
- Admission (if approved): a get-multi / exists touching ≥ 1,700 shards at `splits=4096` with the default budget is refused on base and answered after; the charged amount equals the documented formula.
- Existing suites stay green: `test-r1-routes`, `test-bare-shapes`, `test-auto-key-multi`, `test-bulk-lookup-kf-held-gap`, full `run-all`. ASan+UBSan and TSan, three consecutive runs each, before push.

### Out of scope
- Response buffering in `ReadCommand` (issue #479) and `batch_render_cost`'s own estimate.
- Rendering cost per row (#477, skipped).
- The aggregate caller of `slotcask_bulk_resolve_and_fetch_checked` (#485).
- `exists` single-key and `get` single-key paths.
- The `(int)off` subtraction in `compare_sid_fid_off` (offsets stay below 2^31 at today's segment size; noted for a later fix).

### Review log
Round 1 (Opus, full, blind): 0 blockers, 4 majors (all clarity), 8 minors. Fixes:
- Sanitizer suites now run three times each, because the kf reader hold changes.
- The admission test is now a behaviour test that fails on base: at least 1,700 shards at `splits=4096`.
- The test fixture is fully specified: schema, seed JSON, and how to capture the literals.
- The rewritten callback is given verbatim, and the revert scope is listed exactly.
- Base counts corrected (n², not n²/2).
- The corrupt-record test uses 1 MiB segments and `mmap`.
- The delete check targets an input key.
- Added a concurrent-update test (park hook) for the `null` fix.
- `ordinary-type-integration.md` added to the docs.
- Header placement is inside the include guard.
- The `ReadShard` member is appended last.
- Small ambiguities fixed.

Round 2 (Opus, delta): converged. 0 blockers, no silent-damage findings, 1 clarity major, 6 minors, all fixed in place (test code only):
- Concurrent-update test threads no longer call `ASSERT_*` (`t_ctx` is thread-local). Results are asserted on the main thread.
- That test now also proves the writer was blocked and committed afterwards, and that the old record was returned.
- The park is always released before the join.
- `bappend.h` include added.
- `batch_render_cost` edit wording corrected.
- Park helper placement named.

Nothing open. Approved by the human on 2026-12-29: all decisions, including Task 5 (admission charge) and the bench gate. Executor: Claude Sonnet.

---

## Plan

### Execution rules
- Work on branch `perf/get-multi-matching` (already created from `main` @ `b88793d`). Do tasks in order. Leave everything **uncommitted** (AGENTS.md execution mode).
- Build: `SKIP_TESTS=1 ./build.sh`. Single case: `./build/bin/shard-db-test run <name>`. Full suite: `./build/bin/shard-db-test run-all --jobs 4`. AGENTS.md's normal value is 8 and allows 4; this workstation shows about 4.8 GiB available and the base suite passed at 4 (1,052 cases, 0 failed), so use 4. Remove `/tmp/shard-db-*` after every suite run.
- The base build has 38 compiler warnings (5 distinct). The change must add none: compare `grep 'warning:'` output before and after.
- Every task is test-first. Write the test, run it on the unchanged code, paste the failing output, implement, paste the passing output. Tests marked "must pass on base" are equivalence tests: paste their passing base output instead.
- Revert proofs (Tasks 3, 4, 5) are listed in each task: revert exactly the listed items, keep everything else, rebuild, run the named case, paste the failure, re-apply, paste the pass.
- If an assumption here about the code is wrong (a named symbol does not exist or does not behave as stated), write `PLAN_NOTES.md` at the repo root describing the mismatch and **halt**. Do not continue to later tasks. If a symbol has only moved and the intended site is unambiguous, proceed and record that in `PLAN_NOTES.md`. If nothing needed recording, do not create the file.
- If you hit a decision this plan does not cover, stop and ask. Do not improvise.
- Code style: match the surrounding file (`typed_read_command.c` is dense one-liners; `slotcask.c` is K&R with 4-space indent). Never use `off += snprintf(...)` (build check). No new dependencies.
- Before handing back, after all tasks: one full suite run, then **three consecutive** fresh runs of each sanitizer suite (the diff changes how long a kf reader is held and adds atomics, so AGENTS.md's three-run rule applies): `BUILD_MODE=asan SKIP_TESTS=1 ./build.sh` then `./build/bin/shard-db-test run-all --jobs 6` ×3; `BUILD_MODE=tsan SKIP_TESTS=1 ./build.sh` then `TSAN_OPTIONS="second_deadlock_stack=1:print_stacktrace=1" ./build/bin/shard-db-test run-all --jobs 3` ×3. Remove `/tmp/shard-db-*` after each. Rebuild release (`SKIP_TESTS=1 ./build.sh`) at the end. Paste the summary line of every run.

### Test file and fixture
Create `src/test/cases/test_get_multi_matching.c`, registered as `TEST_REGISTER("test-get-multi-matching", test_get_multi_matching_run)`, and add it to the `shard-db-test` source list in `build.sh` on the line after `src/test/cases/test_r1_routes.c`. `test_get_multi_matching_run` calls the groups below in the order they are introduced (primitive, linear get, oracle, formats, concurrent update, linear exists, admission, corrupt), then returns `t_ctx->failed?1:0`.

Includes: copy `test_r1_routes.c`'s `#define`s and includes, plus `"shard_test_ctl.h"`, `"bappend.h"`, `"slotcask.h"`, `"types.h"`, `<pthread.h>`, `<stdatomic.h>`, `<sys/mman.h>`, `<sys/stat.h>`.

Fixture: copy `test_r1_routes.c`'s `CFixture`, `c_remove`, `c_close`, `r_read`, changing only these:
- `c_open(CFixture *f, int splits, int streams)`. Schema: `f->ts->typed=1; f->ts->nfields=3; const char *types[3]={"int","varchar:64","numeric:12,2"};`. For each `i`: `numeric…` → `f->ts->fields[i].type=FT_NUMERIC`; `varchar…` → `FT_VARCHAR`; anything else → `parse_field_type(types[i],&f->ts->fields[i])` (needed so `int` gets its type and size; same as `test_indexed_zero_exists.c`). Names `f0`, `f1`, `f2` with `name_len`. Then `typed_schema_bind_packed(f->ts,types,3,NULL,0)` must return 0, and `pkr_slot_bound(&f->ts->packed,32,&bound)`. Set `f->sc=(Schema){.splits=splits,.streams=streams,.slot_size=(int)bound,.max_key=32,.max_value=f->ts->total_size};`, **then** `f->fs.ts=f->ts; f->fs.auto_key_schema_snapshot=f->sc;`. Root template `/tmp/shard-db-gmm-XXXXXX`. `slotcask_init(64,64); rc=slotcask_open(&f->db,f->root,splits,streams,(int)bound);`.
- `c_seed_i(CFixture *f, int i)`: key `k%05d` (6 bytes), JSON `{"f0":<i>,"f1":"v<i>","f2":"<i>.25"}` (e.g. `{"f0":7,"f1":"v7","f2":"7.25"}`). Encode with `typed_encode_alloc(f->ts,json,1,NULL,NULL,&bytes,&n,NULL,0)` and store with `slotcask_upsert_with_hooks(&f->db,-1,key,6,bytes,n,&(SlotcaskUpsertOpts){.record_hdr2=PKR_FLAGS},NULL)`, both asserted 0.
- `r_read(...)` keeps `test_r1_routes.c`'s signature and its `.limit=10,.delimiter=','` options.
- Each group calls `shard_test_ctl_reset()` first and `c_close` at the end.

The counters and flags added below are process-wide atomics. That is safe because a case runs alone in its worker process (or sequentially under `--jobs 1`), the same pattern as `g_shard_test_bulk_records_copy_bytes`.

### Task 1: TEST_BUILD instrumentation (no behaviour change)
- `src/db/shard_test_ctl.h`, inside its `#ifdef TEST_BUILD`: declare `extern _Atomic size_t g_shard_test_get_multi_match_steps;`, `extern _Atomic size_t g_shard_test_lookup_sort_cmps;`, `extern _Atomic size_t g_shard_test_read_core_charge;`, `extern _Atomic int g_shard_test_get_multi_gap;`, `extern _Atomic int g_shard_test_get_multi_gap_hit;`, `extern _Atomic int g_shard_test_get_multi_gap_release;`. Add all six to the `atomic_store(..., 0)` list in `shard_test_ctl_reset`.
- Definitions, each under `#ifdef TEST_BUILD`: `g_shard_test_get_multi_match_steps` and `g_shard_test_read_core_charge` in `typed_read_command.c` (add `#include "shard_test_ctl.h"`); the other four in `slotcask.c`, next to `g_shard_test_bulk_lookup_gap`.
- Add a static helper in `slotcask.c` under `#ifdef TEST_BUILD`, modelled on the existing `g_shard_test_bulk_lookup_gap` park in `bulk_lookup_in_kfshard_impl`: `static void get_multi_gap_park(void)`, defined directly after the four new variable definitions (same `#ifdef TEST_BUILD`, before any use). If `g_shard_test_get_multi_gap` is set and `atomic_fetch_add(&g_shard_test_get_multi_gap_hit,1)==0`, sleep in 1 ms steps until `g_shard_test_get_multi_gap_release` is set.
- Instrument the **current** code (TEST_BUILD only, each line wrapped in `#ifdef TEST_BUILD`):
  - `batch_fetch`: `atomic_fetch_add(&g_shard_test_get_multi_match_steps,1)` once per `for` iteration, as the loop body's first statement.
  - `bulk_lookup_in_kfshard_impl`'s insertion sort: `atomic_fetch_add(&g_shard_test_lookup_sort_cmps,1)` once per iteration of `while (b >= 0)`, as the body's first statement.
  - `slotcask_bulk_resolve_and_fetch_checked`: call `get_multi_gap_park()` between `slotcask_bulk_resolve_hashes_checked` and `slotcask_bulk_fetch_resolved_checked`, only when `resolved` is non-NULL.
  - `read_keys_json`: `atomic_store(&g_shard_test_read_core_charge, core)` right after `core` is computed.
- Build. `test-r1-routes` and `test-bulk-lookup-kf-held-gap` pass.

### Task 2: primitive `slotcask_kf_shard_fetch_checked`
**Interface:** in `slotcask.h`, directly after the `SlotcaskScanCb` typedef (inside the include guard):
```c
/* Like SlotcaskScanCb, plus the caller's input position. Runs under the
   shard's kf reader: it must not re-enter slotcask or btree APIs.
   Nonzero stops the whole call. */
typedef int (*SlotcaskIndexedScanCb)(size_t idx, const uint8_t hash16[16],
    const void *key, size_t klen, const void *value, size_t vlen,
    uint8_t hdr2, void *ctx);
/* Probe each hash (all must route to kf_shard) once and deliver every live
   record under ONE kf reader, ordered by segment location. 0 = done or
   stopped by cb; -1 with errno: EINVAL, ENOMEM, EUCLEAN, EILSEQ, or the
   kf/segment acquire errno. Absent hashes get no callback. Keys are not
   compared: the caller checks them. */
int slotcask_kf_shard_fetch_checked(SlotcaskDb *db, int kf_shard,
    const uint8_t (*hashes)[16], size_t n, SlotcaskIndexedScanCb cb, void *ctx);
size_t slotcask_kf_shard_fetch_bytes_per_hash(void);
```
**Behaviour** (`slotcask.c`, placed directly after `slotcask_bulk_resolve_and_fetch_checked`):
1. `!db || !cb || kf_shard < 0 || kf_shard >= db->num_shards` → `errno = EINVAL`, return -1. Then `n == 0` → return 0, touching nothing. `!hashes` → `EINVAL`. Any `hashes[i]` with `shard_for_hash(hashes[i], db->num_shards) != kf_shard` → `EINVAL`, -1, before allocating or acquiring anything.
2. File-local `typedef struct { uint8_t hash[16]; size_t idx; uint32_t off; uint16_t fid; uint8_t sid; } KfShardFetchRec;`. `n > SIZE_MAX / sizeof(KfShardFetchRec)` → `ENOMEM`. `malloc(n * sizeof(KfShardFetchRec))`; failure → `ENOMEM`, -1. `slotcask_kf_shard_fetch_bytes_per_hash()` returns `sizeof(KfShardFetchRec)`.
3. Acquire the reader as `kf_reval_fetch_impl` does: `kf_path_for(path, db->data_dir, kf_shard)` + `kfcache_acquire(&kh, path, db->slots_per_shard, 0)`. Failure → keep `errno` (`EIO` if 0), free, return -1.
4. For each `i` in input order: `kf_lookup_no_verify_impl(&kh, hashes[i], &flag, &sid, &fid, &off, &slot, 1)`. `-2` → `EUCLEAN`: release, free, return -1. `0` → append `{hash, idx = i, off, fid, sid}`. `-1` (absent or tombstone) → nothing.
5. TEST_BUILD: call `get_multi_gap_park()` here (reader still held), only when at least one hit was appended.
6. `qsort` the hits with a file-local comparator ordering by `sid`, `fid`, `off`, then `idx`. Use explicit `<` / `>`, never subtraction.
7. Walk runs of equal `(sid, fid)` with the same checks as the checked branch of `kf_reval_fetch_impl`. Per run: `sid >= db->num_streams` → `EILSEQ`. `seg_path_for` + `segcache_acquire(&h, path, 0, 0, 0)`; failure → keep errno (`EIO` if 0). Per record: `off > h.map_size || h.map_size - off < 24` → `EILSEQ`; `slotcask_record_size_varlen(seg_rec_klen(rec), seg_rec_vlen(rec))` `> (size_t)db->slot_size` or `> h.map_size - off`, or `!seg_rec_live_with_hash(rec, hash)` → `EILSEQ`. Otherwise call `cb(idx, hash, rec + 24, klen, rec + 24 + klen, vlen, rec[19], ctx)`. Nonzero → stop the whole call and return 0.
8. Every path: `segcache_release` before leaving a run, `kfcache_release` once, `free` the array. On error paths save `errno` before releasing and restore it after. Callbacks already delivered before an error are not undone (get-multi discards all output on error).

**Tests first** (`run_primitive`; fixture `c_open(&f, 2, 3)`; seed `i = 0..63`):
- Collect the seeded keys that route to shard 0 (`compute_hash_raw(key,6,hash)` + `compute_record_shard(hash,2)` from `types.h`; slotcask's `shard_for_hash` is file-static). Input = their hashes in key order, then the first of them again (duplicate), then one absent key that routes to shard 0 (try `m00000`, `m00001`, … until one does). Callback records `(idx, key bytes)` into an array (size = input count). Assert: every present position is delivered exactly once (both copies of the duplicate), the absent position never, each delivered key equals the key whose hash is at that position, and the return value is 0.
- Delete the **second** shard-0 key in the input (not the duplicated first one) with `slotcask_delete_with_hooks(&f.db, key, 6, NULL, &res)` (`SlotcaskDeleteResult res = {0}`, as in `test_bulk_lookup_kf_held_gap.c`). Call again with the same input. Assert its position is never delivered and every other present position still is.
- Add one hash that routes to shard 1 to the input → -1 / `EINVAL`, callback never called.
- A callback that returns 1 on its first call → return 0, exactly one call.
- `n == 0` (`hashes` non-NULL) → 0, no call.

**Corrupt-record test** (`run_corrupt`, its own fixture, run last): call `slotcask_test_set_seg_max_bytes(1u<<20)` before `c_open(&f, 1, 1)` so segments are 1 MiB, seed `i = 0..7`, and restore with `slotcask_test_set_seg_max_bytes(0)` after `c_close`. Compute `k00003`'s hash. Walk `f.root` with `nftw` for regular files ending in `.dat`; `mmap(PROT_READ, MAP_SHARED)` each and `memmem` for the 16 hash bytes; for every hit `pwrite` that file's byte at the hit offset XOR 0xFF. Assert at least one hit. Call the primitive with that one hash on shard 0 → -1 / `EILSEQ`.

### Task 3: get-multi worker uses the primitive
**Tests first:**
- `run_linear_get`: `c_open(&f,1,1)`, seed `i = 0..4095`. Request all 4,096 keys in order with `r_read(&f, TYPED_READ_GET_MULTI, NULL, NULL, json, 256u<<20, &rc)` (build `json` with `tappendf(buf, cap, pos, fmt, ...)` from `src/test/bappend.h` into a `malloc`'d buffer of `keys*12 + 16` bytes; the same helper and sizing for every key array below). Assert `rc == 0` and `atomic_load(&g_shard_test_get_multi_match_steps) <= 2*4096`. Base: 16,777,216, fails.
- `run_oracle` (must pass on base): `c_open(&f,8,4)`, seed `i = 0..599`. Request 900 keys: `k00000…k00599` in order; then 200 repeats `k%05d` of `j = (j*1103515245u + 12345u) % 600` starting from `j = 7`; then 100 absent keys `x%05d` for `0..99`. Expected text: `{`, then for each requested key in order `"<key>":` followed by its single read, joined by `,`, then `}\n`. Single read: `typed_read_single(&f.db, &f.fs, key, 6, NULL, 256u<<20, mem)` into an `open_memstream`. If it returns 0, use its text minus the trailing `\n`; otherwise (`{"error":"Not found"}`) use `null`. Assert the get-multi output equals the expected text byte for byte.
- `run_formats` (must pass on base): `c_open(&f,4,2)`, seed `i = 0..2`. Request `["k00001","nope","k00001","k00000"]` four times: format `NULL`, `"dict"`, `"rows"`, `"csv"`. Capture procedure: first write the test with each expected literal set to `""` plus a temporary `fprintf(stderr, "FMT[%s]=<<%s>>\n", fmt, text)`. Run it on the Task 2 tree (base get-multi path), copy each printed text into its literal exactly (C-escape quotes, backslashes, newlines), remove the `fprintf`, and re-run on base until it passes. Paste the captured outputs in the hand-back.
- `run_concurrent_update`: `c_open(&f,1,1)`, seed `i = 0`. Pre-encode `{"f0":1,"f1":"new","f2":"1.25"}` into `newbytes`/`n`. Spawned threads must not call `ASSERT_*` or `r_read` (`t_ctx` in `src/test/test_runner.c` is thread-local and NULL on a new thread): they only store results in their argument struct, and the main thread asserts after joining.
  - Thread A: its own `open_memstream`, `TypedReadOptions o={.kind=TYPED_READ_GET_MULTI,.keys="[\"k00000\"]",.limit=10,.budget=256u<<20,.delimiter=','};`, `rc=typed_read_command(&f.db,&f.fs,&f.sc,&o,out)`, then `fclose`. It stores `rc`, the `fclose` result and `text`.
  - Thread B: `brc=slotcask_upsert_with_hooks(&f.db,-1,"k00000",6,newbytes,n,&(SlotcaskUpsertOpts){.record_hdr2=PKR_FLAGS},NULL)`, then `atomic_store(&b_done,1)`.
  - Main thread:
    1. Set `g_shard_test_get_multi_gap = 1` and start A.
    2. Wait in 1 ms steps, at most 5 s, until `g_shard_test_get_multi_gap_hit == 1`, and remember whether that was reached.
    3. If it was reached, start B and sleep 200 ms.
    4. `bdone_at_release = atomic_load(&b_done)`.
    5. **On every path** set `g_shard_test_get_multi_gap_release = 1` before joining (the park has no timeout and, after the change, holds a kf reader).
    6. Join A, and B if it was started.
  - Asserts on the main thread:
    - the hit was reached;
    - A's `rc == 0` and `fclose` returned 0;
    - `brc == 0`;
    - `bdone_at_release == 0` (B was blocked by the held kf reader);
    - `text` does **not** contain `"k00000":null`, and does contain `"k00000":{` and `"f1":"v0"` (the record as it was before B);
    - a final `typed_read_single` of `k00000` contains `"f1":"new"` (B committed).
  - On base: B finishes while A is parked between resolve and fetch (`bdone_at_release == 1`), and the revalidation drops the moved record, so the answer is `null`. Both of those asserts fail there.

**Implementation** (`typed_read_command.c`):
- `ReadShard`: append `int schema_checked;` as the **last** member. The compound literal `(ReadShard){db,c,&memory,ordered+starts[i],counts[i],0}` in `read_keys_json` then leaves it zero, so no change is needed there.
- New `static int batch_schema_ok(const TypedSchema *ts)`: returns `pkr_schema_validate(&ts->packed)==DEC_OK && ts->packed.nfields==(uint32_t)ts->nfields`. In `batch_render_cost`, delete the first `if` statement (`if(pkr_schema_validate(&ts->packed)!=DEC_OK||ts->packed.nfields!=(uint32_t)ts->nfields)return -1;`) entirely. The next `if` (`!value||len<…`) and everything after it stay.
- Replace `batch_fetch` with:
```c
static int batch_fetch_indexed(size_t idx,const uint8_t hash[16],const void *key,size_t klen,
    const void *value,size_t len,uint8_t flags,void *ptr){
    ReadShard *w=ptr;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_get_multi_match_steps,1);
#endif
    if(idx>=w->count){w->error=EINVAL;return 1;}
    ReadEntry *e=w->entries[idx];
    if(e->found||e->klen!=klen||memcmp(batch_key(e,w->parent->schema),key,klen))return 0;
    if(!w->schema_checked){
        if(!batch_schema_ok(w->parent->fs->ts)){w->error=EILSEQ;return 1;}
        w->schema_checked=1;
    }
    TypedReadOptions options=*w->parent->options;
    ReadCommand row={.fs=w->parent->fs,.schema=w->parent->schema,.options=&options,
        .began=w->parent->began,.key=key,.keylen=klen,.wire=e->wire,.wirelen=e->wirelen,.csv=w->parent->csv};
    size_t reserve=0;
    if(batch_render_cost(&row,value,len,&reserve)){w->error=EILSEQ;return 1;}
    if(batch_take(w->memory,reserve)){w->error=errno;return 1;}
    options.budget=reserve;
    if(!read_deadline(&row))read_lookup(hash,key,klen,value,len,flags,&row);
    if(row.error){w->error=row.error;read_free(&row);batch_release(w->memory,reserve);return 1;}
    e->found=row.found;e->head=row.head;e->tail=row.tail;e->retained=row.retained;
    batch_release(w->memory,reserve-row.retained);
    return 0;
}
```
  This is today's per-entry body with three changes: each `break` becomes `return 1`; the `read_selection(&row)` call and its `selection` bookkeeping are gone (get-multi never has `fields`: `read_open` and `read_keys_json` both reject it, so `row.selection` was always NULL and the rendering never reads `row.names`); and the schema check runs once per worker.
- `batch_shard_worker`, GET_MULTI branch: keep building `hashes` from `w->entries[i]->hash` in `w->entries` order (position `i` is `w->entries[i]`). Replace the `slotcask_bulk_resolve_and_fetch_checked(w->db,hashes,w->count,w,batch_fetch)` call with `slotcask_kf_shard_fetch_checked(w->db,w->entries[0]->shard,hashes,w->count,batch_fetch_indexed,w)`, keeping the same error mapping (`<0 && !w->error` → `errno ? errno : EIO`).
- Nothing else changes. The response is still assembled from `entries` in request order after all workers join.

**Revert proof:** revert only (1) `batch_fetch_indexed` → the Task-1-instrumented `batch_fetch`, (2) the worker call → `slotcask_bulk_resolve_and_fetch_checked(..., batch_fetch)`, (3) the schema check back into `batch_render_cost`, and (4) `batch_schema_ok` and `schema_checked`. Keep the Task 2 primitive and all tests. Show `run_linear_get` and `run_concurrent_update` failing, then re-apply and show them passing.

### Task 4: `exists` ordering sort
**Tests first** (`run_linear_exists`): `c_open(&f,1,8)`, seed `i = 0..4095`. `r_read(EXISTS_MULTI)` with all 4,096 keys. Assert `rc == 0`, the output contains `"k04095":true`, and `atomic_load(&g_shard_test_lookup_sort_cmps) <= 8*4096*12` (393,216). Base: about 3.7 M, fails. Then `r_read(NOT_EXISTS)` with the same keys plus `"zz"`: output exactly `["zz"]\n`.

**Implementation** (`slotcask.c`, `bulk_lookup_in_kfshard_impl`, phase 2):
- File-local `typedef struct { uint8_t sid; uint16_t fid; size_t i; } LookupOrder;` and `static int lookup_order_cmp(const void *a, const void *b)` ordering by `sid`, `fid`, `i` with explicit comparisons. TEST_BUILD: `atomic_fetch_add(&g_shard_test_lookup_sort_cmps,1)` per call.
- Replace `int *vidx = malloc(n * sizeof(int))` with `LookupOrder *ord = malloc(n * sizeof(*ord))` (`n` is already bounded by `INT_MAX` in checked mode; add `n > SIZE_MAX / sizeof(*ord)` → treat as allocation failure in plain mode). Fill it with the same filter (`recs[i].status == 0 && st[i].kf_found`), then `qsort(ord, vcount, sizeof(*ord), lookup_order_cmp)` instead of the insertion sort. Replace every `vidx[j]` with `ord[j].i` and every `st[vidx[j]].sid` / `.fid` with `ord[j].sid` / `.fid`. Run detection and all per-record checks stay exactly as they are. `ord == NULL` keeps today's two branches (checked → `ENOMEM`; plain → per-record `verify_stored_key`). `free(ord)` where `free(vidx)` was.
- `size_t slotcask_bulk_lookup_bytes_per_rec(void)` returns `sizeof(SlotcaskBulkLookupState) + sizeof(LookupOrder)`. Declare it in `slotcask.h` next to the Task 2 prototypes.
- The `g_shard_test_bulk_lookup_gap` hook between the phases stays where it is.

**Revert proof:** restore only the Task-1-instrumented insertion sort over `vidx` (keep `slotcask_bulk_lookup_bytes_per_rec`, the comparator may stay unused, guarded with `__attribute__((unused))` while reverted). Show `run_linear_exists` failing, re-apply, show it passing.

### Task 5: admission charge (`read_keys_json`)
Only if the human approved this decision. Otherwise skip the task and its tests and say so in the hand-back.

**Tests first** (`run_admission`):
- `atomic_store(&g_shard_test_kf_initial_slots, 64)` before `c_open(&f, 4096, 1)` so the 4,096 keyfiles stay small (the variable is read by `slotcask_open`; it is declared in `shard_test_ctl.h` and reset by `shard_test_ctl_reset`). No seeding.
- Generate absent keys `a%06d` from 0 upward. For each, `compute_hash_raw` + `compute_record_shard(hash, 4096)`. Track distinct shards; stop once 1,700 distinct shards are covered (about 2,200 keys). Build the JSON array.
- `r_read(GET_MULTI, json, 256u<<20)`: assert `rc == 0`, the output starts with `{`, and the number of `:null` occurrences equals the key count. Assert `atomic_load(&g_shard_test_read_core_charge) == 1700u*512 + keys*(16 + slotcask_kf_shard_fetch_bytes_per_hash())`, using the exact number of distinct shards in place of 1700 if it differs.
- Same keys with `r_read(EXISTS_MULTI, ...)`: `rc == 0`, `:false` count equals the key count, and the charge equals `shards*512 + keys*(sizeof(SlotcaskBulkRec) + slotcask_bulk_lookup_bytes_per_rec())`.
- On base (before this task's implementation; the Task 1 counter exists) both requests answer `query memory buffer exceeded or allocation failed` with `rc == -1`. That is the expected failure; the charge assertions also fail there.

**Implementation:**
- Keep the `arrays` charge (`splits*3*sizeof(size_t) + count*sizeof(*ordered)`) and the `nworkers*sizeof(*workers)` charge as they are.
- Replace `per` / `core` with: `size_t per_key = c->options->kind == TYPED_READ_GET_MULTI ? 16 + slotcask_kf_shard_fetch_bytes_per_hash() : sizeof(SlotcaskBulkRec) + slotcask_bulk_lookup_bytes_per_rec();` and `core = nworkers*512 + count*per_key`. Overflow guards: `nworkers > SIZE_MAX/512 || count > SIZE_MAX/per_key || count*per_key > SIZE_MAX - nworkers*512` → `c->error = ENOBUFS; goto done;`. The TEST_BUILD store of `core` from Task 1 stays after it.

**Revert proof:** restore only the old `per`/`core` lines. Show `run_admission` failing (refused), re-apply, show it passing.

### Task 6: docs
- `docs/reference/changelog.md`: a new `## Unreleased (multi-key get and exists)` section at the top, matching the style of the entries below it. Cover:
  - get-multi and multi-key exists/not-exists no longer do work quadratic in keys per shard, and each key is probed once;
  - a key updated by a concurrent writer during a get-multi is no longer answered `null`;
  - if Task 5 ran: the per-request memory charge no longer grows with `splits`, so large multi-key reads on high-split objects that were refused with `query memory buffer exceeded` now run.
  
  End with "No wire, on-disk, config or CLI change."
- `docs/concepts/ordinary-type-integration.md`: replace "the existing batched lookup/resolve-fetch pattern" in the multi-key reads sentence with a description of the new shape: one I/O-pool job per touched shard, each probing its keys and copying the records under one held kf reader.

### Hand-back
Paste:
- the build warning comparison (expect no new warnings);
- each test's fail-then-pass output, or its base pass for the equivalence tests;
- the captured format literals;
- the revert proofs for Tasks 3, 4 and 5;
- the full-suite summary and all six sanitizer summaries;
- `git status` and `git diff --stat`.
