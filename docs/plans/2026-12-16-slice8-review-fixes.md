# Slice-8 diff review: fixes for the executor

Source: three blind reviews of the raw diff on `fix/audit-slice8-find-count`. Same rules as the handover: test first (red then green, pasted), no commits, no sanitizers, no benchmarks, halt via `PLAN_NOTES.md` on a mismatch. Leave everything uncommitted. Full suite (`--jobs 8`) at the end.

## Must fix

**R1 (silent-damage) `_` after `%` splits multi-byte characters.** `like_match_raw` (query_plan.c): on backtrack `hi = ++star_h` advances one byte, so the restart can land inside a character and `like_utf8_step` counts continuation bytes as characters. Repro: `count` with `like "%__xy"` on `"€xy"` returns 1, must be 0 (indexed and unindexed). Advance `star_h` by `like_utf8_step`. `ref_match_rec` in `test_like_full_grammar.c` has the same byte stepping: fix it too and add the `€`/4-byte-character cases (also `not_like`, `ilike`).

**R2 (silent-damage) CSV failures after the header or rows look complete.** Only `find_timeout_finish` sets `t_response_abort`. Any other CSV failure with `env.opened` set (predicate_error, fetch EIO, oversized row, join resolve error) returns -1, nothing is written, the worker appends `\0\n` and keeps the connection. Set `t_response_abort` in `cmd_find_do_hosted` whenever `rc != 0 && env.opened && csv` (check the non-CSV streamed shapes behave the same way already; add a test per shape that fails mid-stream). Embedded must return -1 in the same cases.

**R3 (clarity) error document after the envelope prefix.** The composite-exact exit (query.c ~11011) and the intersect exit (~11746) use `t_find_rows_emitted == 0` to mean "nothing on the wire". With the lazy envelope the prefix can be out when the first row fails to render (ENOBUFS from a large escaped varchar, EILSEQ). Test `env->opened` instead (or make `find_write_error` refuse once the envelope is open). Test: first-row render failure in intersect and composite-exact must not produce `[{"error":...}`.

**R4 (clarity) `count_excluded_adjust` (query_find.c).** O(n²) strcmp dedupe, no `QueryDeadline` check, and `read_record_ref` I/O errors are treated as "key absent". Dedupe with a hash set or sort, check the deadline per key (timeout error via the same contract as count), and treat a read error other than not-found as a query error. Test: 100k excludedKeys with `timeout_ms:1` returns the timeout error promptly.

**R5 (clarity) npm binding errno (npm/src/binding.c ~70).** `errno` is read on the JS main thread in `complete_query`; the query ran on a libuv worker. Capture errno into `QueryWork` inside `execute_query`.

**R6 (clarity) ENOMEM treated as "page full" (btree.c `page_insert_at_leaf`).** Allocation failure of the heap scratch or `page_leaf_compact` buffers returns -1, which `bt_insert_rec` reads as "needs split". Give allocation failure its own return code, propagate `ENOMEM` (no pointless split, no errno rewritten to EIO).

## Should fix (small)

- R7 `crit_bad_op` (query_plan.c): `%.120s` over the raw escaped op text can cut after a backslash or inside a UTF-8 character and emit invalid JSON. Truncate on an escape/UTF-8 boundary or JSON-escape the decoded text. Test with a 119-char op followed by `\\`.
- R8 `find.md`: the table claims `not_like` has a literal-prefix shortcut; only `like` does. Fix the doc.
- R9 Changelog/docs: `keys` mode validates only offset/limit. Either validate `format`/`delimiter` in `keys` or limit the changelog claim to find/fetch (pick the former only if it is a one-line change reusing the existing helper; otherwise reword). State the breaking wire changes explicitly in the changelog: JSON `null` for offset, limit, order, format, delimiter, order_by, excludedKeys is now an error; a find timeout now returns an error document (or an unterminated body once rows are out) instead of a closed partial page; `count` now honours and validates `excludedKeys`; oversize index keys now fail the batch with EMSGSIZE instead of being skipped.
- R10 Stale comments describing the eager envelope in query.c ("The envelope is already open", "Close the open envelope cleanly", "close the prefix"), and index.c `btree_idx_delete` (says oversize keys are skipped).
- R11 Dead code: remove `prefix_len` / `(void)prefix_len;` in the btree append path.
- R12 Tests: `test_btree_subtree_min_key.c` passes on base; rename/comment it as a characterisation test. Remove "Task 9.x" plan wording from committed test headers. Fix the `big` leak on early returns in `test_btree_oversize_batch.c`. Make `test_offset_paging_ties.c` compare row order within a page, not just the key set. Make the `timeout_ms:1` trigram count case in `test_find_timeout_after_rows.c` deterministic (use the existing test hook, not wall-clock luck) and resolve `embedded_timeout_harness` relative to the test binary, not the cwd.
- R13 Ordered buffered fallback (query.c ~11560): if `dl.timed_out` is already set during collection, reply with a clean `{"error":"query_timeout"}` instead of emitting partial rows and leaving the response unterminated.

## Report only (no code change, note in PLAN_NOTES.md)

- Catch-all text: pre-row EILSEQ/EIO/predicate errors map to "internal error" in find but "invalid typed record" in count. Say which you chose, or align them if it is a one-line mapping.
- Embedded has two timeout shapes (rc 0 with an error body before any row, -1/ETIMEDOUT after rows). Confirm this is what the plan specified.
- `count` with `excludedKeys` is not atomic against concurrent inserts (can undercount, clamped at 0): add one doc line in count.md.
- Invalid UTF-8 and `_`: `like_utf8_step` trusts the lead byte; document `_` over invalid UTF-8 as unspecified in find.md.
- Known and left alone: compaction on the mmap is not crash-atomic and runs more often now; `fh->tombstone_count` only increments; per-insert malloc churn is for the human to bench.
