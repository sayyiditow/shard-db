# Bulk delete and criteria update: stay inside QUERY_BUFFER_MB

Branch: `fix/bulk-delete-update-memory`. Audit items 8, 9, 10, 11.

## Brief

### Problem and root cause
- **8.** `bulk_delete_run` and `cmd_bulk_delete_criteria` (`src/db/query_bulk.c`) never charge `QUERY_BUFFER_MB` beyond the criteria match set. They run every record in one deferred request, so each in-flight shard holds all its old values until the shard finishes. They also allocate arrays nobody reads, and several allocations are unchecked.
- **9.** `cmd_bulk_update` keeps the match set (`ctx.buffer_bytes`) while each chunk gets a fresh `BulkMemory` with the full limit. The docs say "up to about twice".
- **11.** Keyed bulk update keeps a copy of every key (`BulkRows.keys`) after the duplicate check, the only reader.
- **10.** Needs no change for update/insert: `bulk_need_add` already adds old-value bytes into the up-front estimate. The one approximation is the sampled estimate when `max_value` does not fit, already documented. The gap is delete only, covered by item 8. (This corrects what I told you earlier.)

### Flow
1. Key-list delete: read and parse the keys **under the budget**, free the source text, sort by (shard, key), dedupe.
2. Both deletes: cut the sorted records into chunks that fit `limit - held`, validate every chunk before the first write, then run one deferred request per chunk and add up the counts.
3. Criteria update: each chunk's limit becomes `limit - held` instead of the full limit.
4. Keyed update: free the key copies right after the duplicate check.

### Decisions
| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| One budget: chunk limit = `limit - held` for criteria update and delete. A request whose match set leaves no room for one row is refused before writing. | Keep the `limit/2` floor (up to 1.5-2x); or cap matching at `limit/2` | It is what `QUERY_BUFFER_MB` promises. Cost: a very large match set runs in smaller chunks (more fsyncs, slower), and one near the limit is refused where it succeeds today. | NEEDS YOU |
| A delete key list that does not fit the budget is refused, nothing deleted. At 256 MB that is a key file of very roughly 45 MB (10-character keys) to 75 MB (36-character keys). | Stream the file in chunks (loses global dedupe and validate-before-write) | Same rule as bulk insert/update files. New refusal for huge key files. | NEEDS YOU |
| Chunked delete runs every chunk even after one fails or ends pending, as today's single request attempts every shard. Reply shapes unchanged (the one count that changes: a failed request setup no longer reports rows as deleted). | Stop at the first pending chunk and report unsent keys | No record is silently left unattempted; no wire change. | DEFAULT |
| Key-list delete on an indexed object learns old-value sizes with a header-only lookup, only when `n * max_value` would not fit. | Assume `max_value` (tiny chunks on wide schemas) | Extra read happens only for large deletes. | DEFAULT |

### Blast radius
- `typed_bulk_update_matched_chunk_boundary`: only caller is `cmd_bulk_update`.
- `typed_bulk_update_matched` gains an argument: also called three times in `src/test/cases/test_typed_bulk_update.c`.
- `BulkDelShardWork`, `build_shard_worker_map`: private to `query_bulk.c`.
- Client-visible: two new cases of `QUERY_BUFFER_ERR` / out-of-memory refusals (above). No wire or disk format change.
- Docs: `docs/query-protocol/bulk.md` (bulk-delete, bulk-update chunk rule), `docs/reference/limits.md`, `docs/reference/changelog.md`.

### Test strategy
- Oversized key list: refused, record count unchanged.
- Indexed delete (key list and criteria) with large values and a small budget: several chunks, correct counts, index queries agree.
- A record that cannot fit: refused before any write.
- Criteria update with a large match set: chunk limit + held <= budget.
- Keyed update: duplicates still rejected; fewer bytes in use at the budget check.

### Out of scope
Items 13, 14, 16; insert paths; marker or fsync changes; streaming key files.

### Review log
Round 1 (Opus, full): 0 blockers, 9 majors (3 silent-damage: index payload memory missing from the delete estimate; size lookup could not tell absent from error; stopping at a pending chunk left records unattempted), 10 minors. All addressed. Round 2 (Opus, delta): 0 blockers, 3 silent-damage majors (reused chunk records keeping stale old-value pointers; chunk array sizing; a failed request setup counted as deleted), 1 clarity major, 7 minors. All addressed. Round 3 (Opus, delta): converged, 0 blockers, 0 majors, 7 minors, all fixed in place. Nothing open.

---

## Plan

Build: `SKIP_TESTS=1 ./build.sh`. Tests: `./build/bin/shard-db-test run <case>`, then `run-all --jobs 8`; remove `/tmp/shard-db-*` afterwards. Leave the work uncommitted. This touches old-value lifetimes and engine accounting, so ASan and TSan each run three times before push, after review passes. If an assumption below is wrong, write `PLAN_NOTES.md` and halt. If a decision is not covered, stop and ask.

"budget" = `g_query_buffer_max_bytes`. "held" = bytes this command already retains.

New test file `src/test/cases/test_bulk_delete_budget.c`, listed in `build.sh`. Small budgets are set the way `test_bulk_budget_accounting.c` does it. Write each task's tests first and see them fail.

### Task 1 - remove dead delete state (no behaviour change)
`query_bulk.c`: remove `BulkDelShardWork.shard_slots`, `idx_vals`, `idx_lens` and the local `start_slots` (verify by search that nothing reads them). Existing delete cases must stay green. Allocation checks come with Task 3, which replaces these allocations.

Before Task 3, do the `BulkMatch` move and the per-match constant from Task 4.

### Task 2 - charge the key list (`bulk_delete_run`)
- Export `bulk_read_source` from `typed_bulk_insert.c` as `typed_bulk_read_source` (declared in `typed_bulk_insert.h`) and use it in `cmd_bulk_delete_ex` for both file and stdin, replacing `read_file` and the `fgetc` loop. `errno == ENOMEM` replies `QUERY_BUFFER_ERR`; other failures keep `cannot read file`.
- Keep a running `held`: source buffer (len+1, also for the inline wire form), the key array capacity (charge old + new during a `realloc`), every key copy (JSON form: the escaped source length + 1, which is what `json_unescape_key` allocates; line form and auto-key replacement: len+1). The source read is the one exception to Task 3's `out of memory` reply. Key charges are released on dedupe or auto-key replacement as decoded len + 1 (over-counts only). Exceeding the budget replies `QUERY_BUFFER_ERR`, nothing deleted; this applies to `dry_run` too.
- Free the source text once parsing ends, and release its charge.
- TEST_BUILD counter `g_shard_test_bulk_del_lookups` (size lookups) is added with Task 3.
- `BulkDelKey` gains `int shard`, filled after auto-key conversion. Sort by (shard, len, bytes); equal keys share a shard, so the existing dedupe still works. The arrays `keys`, `klens`, `hashes`, `shard_ids` and the per-worker copies are removed: records are built directly from contiguous ranges of this array.

Tests: `bulk-delete oversized key file is refused and deletes nothing`; `bulk-delete duplicate and auto-key spellings count once` (keep existing coverage if already present).

### Task 3 - chunked delete (both paths)
New in `typed_bulk_insert.c`, next to the update boundary function:

`int typed_bulk_delete_chunk_end(const SlotcaskDb *db, const int *shards, const size_t *old_lens, size_t n, size_t pos, size_t max_records, int nidx, int raw_payload, size_t avail, size_t *end_out, size_t *need_out);`

- need(chunk) = `slotcask_bulk_request_bytes(num_shards, groups)` + Σ over records (`old_len` + 160) + Σ over shard groups (`slotcask_bulk_commit_bytes(db, records_in_group)` + `payload`). Summing every group, not only the concurrent ones, is a deliberate upper bound. All arithmetic saturates. A chunk also never exceeds `max_records`.
- The 160 bytes cover the engine's delete planning arrays (`cands`, three int arrays) and the marker slot, which `slotcask_bulk_commit_bytes` does not name. The caller's own arrays are **not** in `need`; they are fixed and charged into held (below). All subtractions from the budget saturate at 0; refuse as soon as held exceeds the budget.
- `payload` = the largest `old_len` in the group when any index is trigram or bitmap (`apply_window` builds the whole raw field while the shard's old values are held), plus `BT_MAX_VAL_LEN` when `nidx > 0`. 
- `*end_out` is the largest end with need <= avail. Returns -1 with `*need_out` set when the single record at `pos` does not fit.
- `shards` and `old_lens` are plain arrays of `n`, built by the caller. `old_lens` is always filled: 0 when the engine reads no old value (key-list delete with `nidx == 0`).

Callers:
- Sort order is (shard, key). Criteria delete sorts its match set as `cmd_bulk_update` does (`BulkMatch`, `bulk_match_cmp`) but does **not** dedupe: `matched` stays `ctx.count` and a repeated key is counted `skipped`, as today.
- Held: criteria delete starts from `ctx.buffer_bytes`, which already covers its match arrays including `BulkMatch`, `shards` and `old_lens`; key list starts from its Task 2 total and adds `shards` and `old_lens`.
- Fixed chunk arrays, sized before the walk: `rec_size` = `sizeof(SlotcaskBulkRec)` (+ `sizeof(V2BulkDelCritCtx)` for criteria); `max_records = min(n, max(1, (budget - held) / 4 / rec_size))` (if the first pass then refuses a record, retry the sizing once with `max_records = 1` before replying); `max_groups = min(max_records, splits)`. Charge `max_records * rec_size + max_groups * (sizeof(worker) + sizeof(SlotcaskBulkShardInput))` into held. Then `avail = budget - held`, saturating at 0.
- First pass, before any write: walk the boundaries with `typed_bulk_delete_chunk_end`; if any record does not fit, reply `QUERY_BUFFER_ERR`. No boundary array is kept: execution recomputes each boundary with the same inputs.
- Allocate the fixed chunk arrays once, before the first write. Any allocation failure here or earlier in either delete path replies `{"error":"out of memory"}` with nothing mutated. No command-level allocation happens between chunks. The finish helpers (`bulk_del_finish_request`, `bulk_del_crit_finish_request`) no longer free records or ctxs; the command frees the four arrays once at the end. **Before filling each chunk, zero the part it will use** (the first `end - pos` records and ctxs, the first `groups` workers and inputs): the engine leaves `old_value` pointing at freed memory and skips the old-value read when it is non-NULL.
- `build_shard_worker_map` loses its callers: delete it. Workers are built from contiguous shard runs.
- If `slotcask_registry_get` fails, reply as today (key list `{"deleted":0}`, criteria all `skipped`) before sizing.
- Per chunk: one `bulk_execute_prepared`, finish, add counters. `commit_lock_hold_record` once per chunk. If it returns non-zero and every input `rc` is 0 (request setup failed), set every `rc` to -1 before finishing, so nothing is counted as deleted (today those rows are wrongly counted). Records then fall into `skipped` (criteria) or are not counted (key list), like any shard failure.
- **Every chunk runs**, whatever earlier chunks returned. `durability_degraded`, `deleted`, `skipped` and `errors` accumulate; replies and `update_count` / `update_deleted_count` are as today.

Old lengths:
- Criteria: `ctx.vlens` carried through the sort.
- Key list, `nidx > 0`: if `max_value > 0`, fill `old_lens` with it and walk once; if the first chunk ends at `n`, keep those values. Otherwise call new `size_t slotcask_value_len(SlotcaskDb *db, const void *key, size_t klen, size_t on_error)` (`slotcask.c`, declared in `slotcask.h`) per key. Model it on `slotcask_get_ex`: keep the kf handle while reading the segment header, apply `seg_rec_extent_ok`, `seg_rec_live_with_hash` and the key comparison, same retry limit; return `seg_rec_vlen` when found, 0 when `kf_lookup` reports not found, `on_error` when the kf or segment handle cannot be acquired, the extent check fails or retries run out. Pass `max_value` as `on_error`. (`kf_lookup` also returns -1 when its own key verification fails; that case sizes as 0 and can only under-count under I/O trouble.) A record that grows between sizing and locking is accepted, as criteria update accepts it. Lookups are serial with no deadline check.

TEST_BUILD: `g_shard_test_bulk_del_chunks` (chunks executed), `g_shard_test_bulk_del_need` (max over chunks of need), `g_shard_test_bulk_del_held`, `g_shard_test_bulk_del_lookups`, declared in `shard_test_ctl.h`. So that the live counters can catch a missed term, add `BULK_ENG_ADD`/`SUB` around the `cands` and int arrays in the engine and `shard_test_bulk_index_add`/`sub` around the delete paths' index payload buffers.

Tests: `a failed delete request setup counts nothing as deleted` (one-shot TEST_BUILD fault in `slotcask_bulk_request_begin`; `deleted` 0, `count` unchanged, criteria `skipped` = `matched`; fails on base); `indexed key-list delete splits into chunks under a small budget` (chunks > 1; `g_shard_test_bulk_hwm_engine` + the index high-water mark <= `del_need`; held + need <= budget; at least 3 chunks, so reused arrays are exercised; `count` and an indexed `find` agree; include a trigram index on a large varchar); `criteria delete splits into chunks and aggregates matched/deleted`; `delete of a record larger than the remaining budget writes nothing`; `unindexed key-list delete needs no size lookup` (lookup counter 0); `criteria delete with if aggregates skipped across chunks`.

### Task 4 - one budget for criteria update
- `bulk_criteria_append` (`query.c`) counts by match; spare array capacity stays uncounted. The per-match constant must cover what criteria update holds: match key pointer, `klens`, `vlens`, key bytes, the `BulkMatch` row and the `keys`, `klens`, `mvlens`, `mshards` arrays. Express it with `sizeof`; `BulkMatch` moves to `query_internal.h` so it can be used.
- `typed_bulk_update_matched_chunk_boundary`: `avail = limit > buffer_bytes ? limit - buffer_bytes : 0`; both the prefix cap and the single-row refusal use `avail`. The `limit/2` floor is removed. The error text stays `bulk_need_format_error`, reporting `lo_need + buffer_bytes` so the advised `QUERY_BUFFER_MB` is right.
- `typed_bulk_update_matched` takes a `mem_limit` argument (`BulkOpts.mem_limit`, 0 = budget) and `typed_bulk_command` uses it for `b.memory.limit`. `cmd_bulk_update` passes `avail`.
- A comment notes that `mem_limit` 0 means the full budget and that `avail == 0` is refused by the boundary check before it can be passed.
- Update the three `typed_bulk_update_matched` calls in `test_typed_bulk_update.c` to pass 0.
- Dry run keeps its behaviour: on a boundary failure it advances one row; it passes `mem_limit = 0` for that row only, since it writes nothing.

Tests: `criteria update chunk limit plus held stays within budget`: add a TEST_BUILD hook that `cmd_bulk_update` updates after each `typed_bulk_update_matched` call with the max of `ctx.buffer_bytes + g_shard_test_bulk_used_at_check + g_shard_test_bulk_need` (the existing hwm does not see committing charges). The match set must exceed half the budget, or the base code already passes. Also `criteria update that cannot fit one row writes nothing`. Update any existing assertion that depends on the `limit/2` floor, and list each one in the hand-back.

### Task 5 - free update key copies
`typed_bulk_insert.c`: after `bulk_check_duplicates` succeeds, free every `b->keys[i].key` and `b->keys`, set `keys = NULL`, `nkeys = key_cap = 0`, and release exactly what `bulk_track_key` took (`key_cap * sizeof(BulkKey)` plus each copy's charge as `bulk_copy_b` computed it). This runs on the request thread after the parallel parse; if it can run while `b->memory.committing` is set, halt. `bulk_free` must remain correct afterwards.
Test: in `test_bulk_budget_accounting.c`, `keyed update releases duplicate-check keys before the budget check` (compare `g_shard_test_bulk_used_at_check` for many long keys against a bound that fails on base); existing duplicate-key cases stay green.

### Task 6 - docs
`bulk.md`: delete chunking, the two refusals, the fixed per-request floor on high-split objects (a small budget can refuse even one key); replace the update chunk rule and remove "up to about twice"; remove "`bulk-delete` is not covered" from the file-source paragraph. `limits.md`: the same in the bulk row, and fix "about twice the budget" / `max(remaining, half)` in the per-query-buffers row. `changelog.md`: entry under Unreleased.
