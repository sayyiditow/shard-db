# Bulk-insert preparation: do each piece of work once, then in parallel

Base: `main`, after `perf/bulk-slot-and-reserve` has merged.

## Brief

### Problem and root cause
Before the storage engine starts, a bulk insert re-reads and re-computes the same things. Each stage
was written to be safe on its own, so it re-checks what the stage before it already proved. Most of
this runs on one core: about 6 s of a 17–20 s 10M-row request in earlier runs. The split between
steps is not measured yet (Task 0).

| Work per request | Today | After phase A | After phase B |
|---|---|---|---|
| Reads of each JSON value byte, inside bulk insert | 8 | 2 | 3 (one is a cheap split scan) |
| Extra reads of an inline request body, in the server | 7 | 3 | 3 |
| Reads of each CSV value byte while preparing | 3 | 2 | 2, plus the search for each chunk's cut |
| Hashes of each key (indexed insert) | up to 6 | 1 | 1 |
| Moving rows to group them by shard | sort, then an undo table | none | none |
| Memory allocations per plain key | 1 or more | 0 | 0 |

Inline requests and files run the same bulk functions. Inline requests also pay for the server's own
reads, so this plan fixes both.

### Logical flow
1. **Task 0** times every step on the base.
2. **Phase A (PR 1), removal only:** the server parses the request once. One walk checks the JSON and
   finds keys and values. Each key is hashed once, and that hash goes to the engine and the index
   bridge. Rows stay in input order; engine records are placed straight into their shard group. The
   row builder stops re-checking what was already checked.
3. **Phase B (PR 2), parallel:** the remaining one-core steps move to the compute pool for large
   inputs, JSON and CSV. Small requests stay on the request thread and run the phase A code.

### Decisions

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Two PRs, A then B | one PR | removal is easier to review apart from threading | DECIDED (user) |
| Pass the key hash to the engine and index bridge; count its memory in `QUERY_BUFFER_MB` | hash again | user decision | DECIDED (user) |
| Phase B adds one light scan to split large JSON | stay on one core | JSON cannot be cut safely without it. It costs about half of a full walk, and the full walk then runs in parallel | DECIDED (user), **subject to the A/B gate**: if JSON does not get faster, it is not merged |
| Also remove the repeated work that only bulk **update** does (key copy + sort, criteria-update re-hash) | inserts only | updates share this code, so leaving it means keeping two versions; it widens PR 1 | DECIDED (user) |
| Parallel path starts at 1 MiB of input and 3 compute threads | other limits | with 2 threads the split scan costs about what it saves; the gate confirms or moves both numbers | DEFAULT |
| Store the hash inside the engine record: 32 bytes per row in total | a pointer to the row's hash: 24 bytes | the engine reads its records in order; a pointer costs a memory jump per row, and a stale pointer would be a bug | DEFAULT |
| A rejected duplicate written two ways (`"0"` / `"-0"`, UUID in two cases) no longer uses up sequence numbers | keep | falls out of checking supplied keys first | DEFAULT |
| If a request is wrong in two ways, a different one of the two errors may be reported | keep the order | the whole request is refused and nothing is written either way | DEFAULT |

### Blast radius
- **Code:** `typed_bulk_insert.c/.h`, `query.c`, `query_internal.h`, `typed_row.c/.h`, `packed_record.c/.h`, `typed_index.c/.h`,
  `query_bulk.c`, `slotcask.c/.h`, and request entry in `server.c`.
- **Not breaking:** no change to the wire format, disk format, commit markers or durability steps.
- **Budget:** 32 more bytes per row while a request runs. The 32-byte JSON position table and the
  auto-key position index go away, so a request very close to the limit may land on the other side.

### Test strategy
- Replies, stored values, error groups and `keys[]` match the base for mixed good and bad input.
- Any JSON syntax error, anywhere, refuses the whole request with nothing written.
- Duplicates are refused, including across chunks and in two spellings.
- A hash handed to the engine always equals the key's real hash (checked in every test build).
- New memory is on the budget; existing memory limits still hold.
- Rows that run out of memory and are retried, and engine publish failures, are counted correctly.
- Requests of 100 to 100K records do not get slower, alone or many at once; 2M and 10M are recorded.
- The JSON split is tested on against off, same binary, at 100K and 2M records.

### Out of scope
Commit logic, any WAL, kf or segment format, bulk-delete's own hashing, index-key measuring inside the
engine window, and the one required unescape of inline CSV text.

### Review log
- **Round 1 (blind):** 2 blockers, 12 majors, plus minors, on the earlier version. This rewrite
  addresses all of them. Main ones: a test used a key the parser refuses (`"01"`); the parallel step
  grouped rows before generated keys existed; dict keys could have skipped full validation; the CSV
  step added a read; inline requests were parsed twice; bridge hashing was called parallel but is not.
- **Correction to round 1:** it proposed deriving the index "touched" mask from shard counts. That is
  wrong: kf shards and index shards read the hash bytes in opposite order. The mask uses each hash.
- **Round 2 (blind):** not converged: 4 silent-damage findings, 3 clarity, plus minors. All were
  checked against the code, hold, and are fixed here:

  | Finding | Resolution |
  |---|---|
  | S1: a row that ran out of memory, then failed its retry for another reason, stayed in its shard count and left an empty engine record | A6: counts are corrected after the retry loop, for every row without a value. Placed rows must equal the count, checked in all builds before the engine. Tests 9–10 |
  | S2: parallel start positions ignored rows that succeed only on retry, so records could overwrite each other | B4: positions are computed after the retry loop, with the same check. Phase B test 7 |
  | S3: the final tally could count a shard's failed inserts as inserted | A6: the tally applies the shard result as today. Test 11 |
  | S4: borrowed text could outlive its buffer for defaults, timestamps and `$incr` results | A7: borrowing is an explicit opt-in for JSON values and CSV cells only. Test 12 |
  | C1: empty or missing keys of rejected update rows, and requests with no good rows | A5 spells out both. Phase A update tests |
  | C2: no place for the `$copy` count within 96 bytes | A6: the ordinal and the count share one 8-byte slot |
  | C3: criteria-update hashes were charged late, lost their order in the sort, and could change delete | A5: a separate update-only struct, charged per match. Delete unchanged |
  | Minors | fixed in A1, A3, A4, A7, A8, B1, B4 |

- **Round 3 (delta): converged.** No blockers and no silent-damage findings. Two clarity findings are
  fixed in place: rejected auto-key rows keep reporting the text the client sent (A3), and grouping is
  spelled out for requests that build values inside the engine window (A6, B4). Minors fixed in A1, A4,
  A5, A7, A8, B1, B3 and B6.
- **Open:** the user's approval of this plan. Nothing else.

---

## Plan

### Execution rules
- Phase A branch `perf/bulk-prep-single-pass`, off `main`. Phase B branch `perf/bulk-prep-parallel`,
  off `main` after phase A merges. Do tasks in order.
- Build `SKIP_TESTS=1 ./build.sh`. Test `./build/bin/shard-db-test run-all --jobs 8`, then remove
  `/tmp/shard-db-*`. Add new case files to the list in `build.sh`.
- Leave work **uncommitted**. No git writes. The user runs benches.
- If the code does not behave as this plan says, write `PLAN_NOTES.md` and halt. If a symbol only
  moved, continue and note it. If a decision is missing, stop and ask.
- Never edit an existing assertion except the ones named in A1 and A4. If another memory
  limit fails, stop and report measured value, limit and row count. User-approved during execution:
  the S7 check in `test_bulk_budget_accounting.c` adds 32 bytes per row to its baseline.
- Appends: `SB_APPEND` / `tappendf` only.
- After all fixes on a branch, before push, three consecutive runs each:
  `BUILD_MODE=asan SKIP_TESTS=1 ./build.sh` with `run-all --jobs 6`; and
  `BUILD_MODE=tsan SKIP_TESTS=1 ./build.sh` with
  `TSAN_OPTIONS="second_deadlock_stack=1:print_stacktrace=1" ./build/bin/shard-db-test run-all --jobs 3`.

### Invariants (both phases)
1. A JSON syntax error is a whole-request `EINVAL`: no row written, no sequence number drawn.
2. Rejections, `error_groups`, `errors` and `keys[]` follow input order. `b->dropped` and `b->urej`
   stay in ascending ordinal order.
3. `row.hash` is the hash of exactly the final stored `key`/`klen`; `row.shard` comes from it.
4. Everything allocated per row or per shard is on `BulkMemory`, sized with `sizeof`.
5. In matched mode `bulk_matched_fixed_charges(...) == used_now` at the pre-engine check (existing
   assert), so temporary arrays are released before it.
6. Public `pkr_*` functions stay as strict as today.

### Task 0 — measure the base
In a scratch copy (not committed), time on the request thread, file and inline, JSON and CSV, with and
without indexes: server read and parse; `typed_bulk_read_source`; both NUL scans; validate; span scan;
decode; `bulk_finalize_decoded`; `bulk_delimited`; `bulk_check_duplicates`; `bulk_normalize`;
`bulk_sort_rows`; `bulk_pos_build`; prebuild; record build; bridge creation; touched-mask loop; probe;
`bulk_need_feed`; engine; tally; response; `bulk_free`. Also record the values printed by
`test-bulk-json-direct-decode` and by S1, S2 and S7 in `test_bulk_budget_accounting.c`.

Extend `bench-bulk-insert` with environment knobs: format (`json-dict`, `json-array`, `csv`), source
(inline, file), and number of concurrent callers. Keep its output line, which `scripts/bench-ab.py`
parses, and its defaults.

Add the table to this file. Proceed with phase A whatever it shows.

**Results (base `9c7a47b`, daemon on tmpfs, 4 fields, splits 16, median of 5 at 100K and 3 at 2M, ms).**
Machine lightly loaded. "read" is by difference. JSON and CSV file runs:

| Step | 100K JSON | 100K CSV | 2M JSON | 2M CSV | 2M JSON indexed |
|---|---|---|---|---|---|
| NUL scan (command) | 0.2 | - | 3.7 | - | 4.1 |
| validate | 5.1 | - | 105 | - | 104 |
| span scan | 3.5 | - | 69 | - | 70 |
| decode (parallel) | 3.9 | - | 26 | - | 27 |
| finalize | 0.8 | - | 14 | - | 15 |
| CSV line scan | - | 6.7 | - | 111 | - |
| check duplicates | 0 | 0 | 0 | 0 | 0 |
| normalize | 1.6 | 1.8 | 171 | 176 | 172 |
| sort | 1.4 | 1.4 | 225 | 227 | 225 |
| prebuild (parallel) | 13 | 10 | 213 | 174 | 275 |
| record build | 1.6 | 2.4 | 24 | 24 | 24 |
| bridges | 2.1 | 2.3 | 2 | 2 | 97 |
| touched mask + probe | 0.4 | 0.4 | 6 | 7 | 98 |
| need estimate | 0.4 | 0.4 | 9 | 9 | 9 |
| engine | 31 | 30 | 353 | 352 | 3046 |
| tally + response | 0.8 | 0.9 | 11 | 11 | 27 |
| `bulk_free` | 6 | 5.5 | 315 | 304 | 313 |
| **request total** | **77** | **65** | **1584** | **1414** | **4543** |

Inline requests add, before the bulk code: at 100K about 7 ms JSON / 3 ms CSV in one of the two
server parses (the other was not separately timed); at 2M 156 ms JSON / 63 ms CSV each.

Findings: `bulk_free` is about 20% of an unindexed 2M request (7-8% at 100K), well above the 2% that
B4 sets for freeing in parallel. Base memory figures: `test-bulk-json-direct-decode` hwm 537744;
budget accounting S1 hwm 47605508 (base 109213382), S2 hwm 47776979 (base 93413331), S7
used_at_check 4641282.

### Phase A tests (write first): `src/test/cases/test_bulk_prep_passes.c`
Cases 1, 2, 4–6 and 9–12 pin behaviour that must not change, so they pass on the base (9 once its hook
is added there); say so in the report. Prove 9–12 guard the new code by breaking it on purpose (skip the
retry correction, skip the shard-result check, borrow a default) and pasting the failure.
Cases 3, 7 and 8 fail on the base (8 because its hooks do not exist yet). For each of these three,
prove it by reverting the change and pasting both outputs.

1. `auto_key=uuid`: one UUID in lower and upper case → `duplicate key in records`, count 0.
2. `auto_key=seq(s)`: keys `"0"` and `"-0"` → duplicate, count 0. `"01"` stays an `invalid key` row.
3. `auto_key=seq(s)`: `"0"`, `"-0"` and one record without a key → duplicate. A following insert
   without a key gets the number it would have had if that request never happened.
4. `auto_key=seq(s)`: a supplied key equal to a number generated in the same request → duplicate.
5. JSON array, JSON dict and CSV over several shards, mixing good rows, a bad key, a too-long key, a
   short row, a non-object value, a constructor failure and omitted auto keys. Compare the full reply
   with literal expected text captured on the base, and read every value back. Include: a repeated
   `key` or `value` member (last wins), escaped member names (`"\u006bey"`), escaped keys, `if` on an
   insert (ignored), CSV with `\r\n`, lone `\r` and blank lines. For auto-key objects also include a
   non-object value with an upper-case UUID key, a non-object value with key `"-0"`, and a key-only CSV
   line with a supplied auto-key: `error_groups` must show the key text exactly as sent. Follow the
   mixed `seq` request with an insert that omits its key, and check its number: rejected rows without a
   key must not have used one.
6. Syntax errors, for array and dict, inline and file: bad escape in a value, in a dict key and in a
   member name; missing comma; missing colon; trailing comma; wrong closing bracket; truncated text;
   text after the end; embedded NUL (file); nesting of 64 and 65 levels. Each invalid one is refused
   with count 0, also when an earlier record has a row error.
7. Hash count: a test-build counter in the bulk paths (A4) equals the row count for an indexed insert.
   Hashes made only by the test-build assert are not counted.
8. Budget: at the pre-engine check, `g_shard_test_bulk_used_at_check` is at least
   `count * (row size + engine record size + cell size)`, using exported size hooks.
9. Retry: a test hook makes the first build of chosen ordinals fail with `ENOMEM`. Choose one valid row
   and one invalid row (unknown field), in different shards and then in the same shard, with other good
   rows around them. The valid one is stored, the invalid one is a row error, no empty key exists,
   `count` and `keys[]` match, for an indexed and an unindexed object. Include a shard whose only row
   is the invalid one.
10. The same mix with a real tight budget, stepping the budget down from "fits" to "refused". Every step
   gives either the full correct reply or one error with count 0.
11. Publish failure: a test hook at the top of `slotcask_bulk_publish_shard` returns -1 for one shard.
   That shard's rows are errors with `commit failed`, the other shards' rows are inserted, and
   `inserted` equals the stored count.
12. Varchar defaults: a literal default and `random(N)`, long and short, omitted in JSON and in CSV; and
   an escaped and an unescaped varchar in the same row. Values read back exactly. Under ASan this
   proves no borrowed buffer is used after free.

Updates: a rejected row whose key equals a good row's key still refuses the request. Two rejected rows
with equal keys do too, also when no row is good. A CSV key-only line stays skipped and does not count
as a duplicate. Two CSV update lines with an empty key are two `missing key` rows, not a duplicate.

---

## Phase A — remove repeated work

### A1 — one JSON walk (`bulk_json` and helpers)
Add `row_json_member_walk`-style helpers beside `row_json_value_n` in `typed_row.c`, exported in
`typed_row.h` for `bulk_json`: a bounded string walk that also reports "contains a backslash", and a
bounded value walk that takes a starting depth. Both keep the exact grammar of `row_json_string_n` /
`row_json_value_n` and the 64-level limit counted from the document root (array record = depth 1, its
member values = 2, dict values = 1).

`bulk_json` becomes one loop over the text:
- Checks the outer bracket, each comma and colon, and that only whitespace follows the end.
- Per record, validates and captures the spans of `key`, `value` and, for updates, `if`. Member names
  without a backslash are compared as raw bytes; names with one are unescaped first. A name that is
  valid JSON but cannot be decoded (such as a lone surrogate) is ignored, as today. Last member wins.
- Decodes the key only after the record is complete. A dict key goes through the string walk.
- Appends a `BulkRow` directly. There is no span table.
- Tests the deadline every 1024 records.

Delete the `memchr(data,0,len)` on the JSON path (the walk rejects bytes below 0x20 in strings and any
stray byte elsewhere), the `typed_json_validate_span` call in `bulk_json` (keep the function: tests
use it), `BulkSpan`, `bulk_decode_one` and `bulk_finalize_decoded`. The old chunk controls,
`g_typed_bulk_chunk_records` and `SHARD_TEST_BULK_CHUNK`, stay only for the per-row `if` pass below and
are removed in phase B, which replaces them. **Exception:** when `if_by_key` is
set, `bulk_ifmap_parse` runs before the walk; it reads only the separate map text plus the first byte
of the records, so it needs no NUL scan of the records. Confirm that, or halt.

**Row array growth.** Double up to 4096 rows, then grow by a quarter, charging only the increase before
each `realloc`; shrink to the exact count at the end and release the difference. CSV uses the same
helper.

**Mark, then settle.** The parser never rejects inline. It sets `row.why` and counts bad rows. A new
`bulk_settle` runs only if a row is bad or carries a per-row `if`. It makes one pass in input order,
applying `bulk_reject` / `bulk_reject_text`, freeing the dropped row's `extra`, releasing charges and
compacting. Cause order is as today: invalid key, missing key, key too long, too few cells, not an
object, then `if` text. A clean request skips it.

**Per-row `if` (updates).** The walk stores the span. If any row has one, conditions are compiled
before `bulk_settle` by a pool pass using today's chunk rule (one chunk under 4096 rows; otherwise at
least 2048 rows and at most 64 tasks). They are compiled in parallel today and must not become serial.
Keep the CAS charge rules and the `if_by_key key not in records` check.

**Existing test to change:** `test-bulk-json-span-table-charged` guards a table that no longer exists.
Rename it `test-bulk-json-row-table-charged`. Keep its two purposes: (a) the parse charge is at least
`N * row size`; (b) a budget with room for the source plus 128 KiB is refused while the row table
grows, with the high-water mark at least source + 64 KiB. Remove `shard_test_bulk_span_size`.

### A2 — one CSV scan (`bulk_delimited`)
Per line: scan the key up to the delimiter, noting any byte below 0x20 in the same loop, then continue
to the line end. No second scan for the delimiter or for key validity. Same results: empty lines
skipped; a key-only line is `W_FEW` on insert and skipped before tracking on update; control bytes make
a key invalid on insert only. Deadline every 1024 lines.

In `bulk_build`, both delimited branches split the line once, filling `inputs[]` for live fields while
counting cells. Classify afterwards: insert needs exactly `want` cells; update accepts fewer; more is
`W_MANY`.

### A3 — keys without per-row allocation
- **Borrow:** an insert key with no backslash (JSON) or any CSV insert key points into the input, with
  `BULK_F_BORROWED`. Confirm `json_unescape_key` returns such a span unchanged when valid, and keep
  its emptiness check.
- **Arena:** escaped, converted and generated keys, and **all update keys**, go in a bump arena on
  `BulkRows`: blocks that double from 4 KiB to 64 KiB (larger for an oversized key), each charged when
  allocated, freed in `bulk_free`. (Changed during execution, user-approved: a flat 64 KiB block
  refused a one-row update near the limit in `test-bulk-reserve`.) Update keys are copied because CSV update maps the user's file `MAP_SHARED`.
- **Empty CSV key:** the key pointer stays non-NULL with length 0, so error groups show `""`, not
  `null`.
- **No terminator:** row keys are no longer NUL-terminated. Search `typed_bulk_insert.c` for `strlen`,
  `%s`, `parse_uuid_string` and `parse_seq_key` on row keys, and fix each to use the length.
- **Insert auto-keys** are parsed once, at parse time: reject an embedded NUL, copy to a stack buffer
  with a terminator, parse. A failure is `W_INVALID_KEY`. A key too long for the buffer cannot be valid.
  Replace the row's key with the converted bytes, and hash it, **only if the row has no rejection cause
  at all** (A1 order). A rejected row keeps its wire text, because `bulk_settle` reports that text.
- **Update auto-keys** still convert in `bulk_normalize`; a bad one stays a whole-request error.

### A4 — hash once and pass it on
- `BulkRow` gets `uint8_t hash[16]`. One helper sets key, length, hash and shard. It is called at
  parse time for plain keys and insert auto-keys, and in `bulk_normalize` for generated keys and update
  auto-keys. Remove every other hash in the file, including the touched-mask loop.
- `SlotcaskBulkRec` gets `uint8_t has_hash` (in the padding after `old_hdr2`) and `uint8_t hash[16]`.
  Zero means "compute it", so existing callers keep working. All current test constructors zero the
  record; re-check with a search for `SlotcaskBulkRec`.
- In `slotcask.c`, one inline helper returns the record's hash or computes it. Use it in
  `bulk_plan_window_locked`, `bulk_stage_one_shard`, `bulk_chain_keys_conflict` and
  `bulk_chain_keys_add`. In test builds it asserts that a supplied hash matches the key, using the raw
  hash function so that the test-7 counter does not see it.
- The test-7 counter is a `TEST_BUILD` atomic, `g_shard_test_bulk_key_hashes`, declared in
  `shard_test_ctl.h` and reset by `shard_test_ctl_reset`. Add to it where a key is really hashed: the
  A4 row helper, the "compute it" branch of the `slotcask.c` helper, and the same branch in
  `typed_bulk_index_bridge_create`.
- `typed_bulk_index_bridge_create` copies the record's hash the same way.
- **Existing test to change:** `test-bulk-struct-slim` pins `BulkRow <= 80`; raise it to 96. This is
  the memory the user approved. Leave its other limits.

### A5 — `bulk_normalize`: each row once
1. **Supplied keys:** insert into the duplicate table (hash first, then full bytes). Fold the hash into
   the touched mask only if `nidx > 0` and there is no caller probe; stop once all `idx_n` bits are
   set. If the index split count is outside 1–64 the mask is `UINT64_MAX`.
2. **Generated keys:** only if some are missing. Draw the UUID/sequence batch **after** step 1
   succeeds, then set, hash, check and fold each.

Count missing keys during parsing, not in a loop, and only for rows with no rejection cause. Skip the table when matched, when `b.count` plus the
usable `urej` keys is at most one, or when no key was supplied. Dry-run placeholder keys stay out of it. Check
`width > max_key` once. Remove `bulk_track_key` and `bulk_check_duplicates`.

**Updates** must still count rejected rows' keys. `b->urej` already holds them in wire form. Skip
entries whose key is NULL or has length 0, as `bulk_track_key` does. This check also runs when
`b.count == 0`: two rejected rows with one key refuse the request. Size the table for rows plus `urej`.
- Plain keys: add the `urej` keys to the same table after the rows.
- Auto-keys with `nurej > 0` (rare): before converting, check wire keys of rows and `urej` together in
  one temporary hash table.

**Criteria update** (`cmd_bulk_update`). Today it hashes for the shard, sorts by (shard, key), removes
duplicates, then hashes again for the mask. Instead:
- Use an update-only struct, `{BulkMatch m; uint8_t hash[16];}`, with `BulkMatch` first so
  `bulk_match_cmp` still works. The hash then moves with its key through the sort and duplicate removal.
- After those, write the hashes to a flat array beside `mvlens` / `mshards`, use it for the touched
  mask, and pass it to `typed_bulk_update_matched` as a new optional argument (`NULL` = compute). Each
  chunk passes its own offset, as `mvlens` does.
- **Budget:** `bulk_criteria_append` already charges every array per match, so nothing is charged again
  later. Add a field to `BulkCriteriaCtx` for extra bytes per match, included in `key_bytes`: 32 for
  update (16 in the struct, 16 in the flat array), 0 for delete. `bulk_criteria_run` takes the value,
  because it initialises the context. Over budget gives today's match-set error.
- `BulkMatch` itself does not change, so bulk-delete's sorting, charging and chunking do not either.
- Files: `query.c`, `query_internal.h`, `query_bulk.c`, `typed_bulk_insert.h`, and three calls in
  `test_typed_bulk_update.c` that gain a `NULL` argument.

### A6 — group without moving rows
Rows stay in input order. Replace the sort and the later loops with:
1. A count per shard, `uint32_t[splits]`, charged. Build it in `bulk_normalize`'s row loop, after each
   row's final shard is known. `count >= UINT32_MAX` is `EOVERFLOW`.
2. Group count, `inputs[]` sizes and the bridge reserve all come from those counts.
3. Prebuild runs in input order. Its workers return how many rows failed and how many ran out of
   memory. The retry loop runs only if some ran out. **After it**, if any row failed in a worker or in
   the retry, one pass subtracts every row that has `error` set or no `owned` value from its shard
   count. This step applies **only when `prebuild` is set**: updates, `if_not_exists` and objects with
   `auto_create` or `seq` defaults build values inside the engine window, so their rows have no `owned`
   value yet and must all be kept. A row can fail its first build with `ENOMEM` (the reservation comes before the content
   checks) and then fail the retry for a different reason; it must be subtracted too. A clean request
   skips this pass.
4. One placement pass in input order writes `recs` and `cells` at each shard's next position, skipping
   the same rows when `prebuild` is set and none otherwise. This keeps input order inside a shard. A shard left with no rows gets no input entry.
   **In all builds:** before each write, the position must be below that shard's end; after the pass,
   each group's placed rows must equal its count. A mismatch logs an error and fails the whole request
   before the engine with a fixed internal-error text. An unfilled record would otherwise be an empty
   key that the engine could commit.
5. The same pass gathers, per group, what `bulk_need_feed` and the `request_old_possible` loop compute
   now: row count, new and old bytes, largest in-window base. The estimate then runs per group. Keep
   `bulk_need_feed` for the re-estimate after sampling, and in test builds assert both give the same
   totals. The `$copy` count of a JSON update row is computed once and kept: `BulkRow.ordinal`
   (`size_t`) becomes `uint32_t ordinal` plus `uint32_t copies`, so the row stays at 96 bytes. Fail
   parsing with `EOVERFLOW` at `UINT32_MAX` records; treat a count too large to store as "does not fit".
6. Release the count and position arrays before the pre-engine check (invariant 5).

Set `row.x` when the row is created. The final tally keeps today's rules exactly, including
`!update && inputs[g].rc`: a failed shard step (`slotcask_bulk_publish_shard`) can leave record statuses
at 0. It may skip reading the row only when the value was prebuilt, the record status is 0 **and** the
shard's `rc` is 0; in every other case it reads the row and sets `why` / `error` as today. The reply walks ordinals, `b->dropped` and rows together.

Delete `bulk_sort_rows`, `bulk_order`, `bulk_pos_build`, `b->pos`, `BulkWalk`, `BulkRun` and their
helpers. `bulk_collect_groups` and `bulk_agg_collect` become plain loops over rows, run only if there
are errors. Check `bulk_sample_old` and `bulk_from_matched` for any use of row order.

### A7 — row builder: check once
Behaviour and error text stay the same.
- **Flags:** `TYPED_PREP_VALIDATED` makes `prepare_json_n` skip the NUL scan and the pre-walk; the
  parse loop already rejects trailing bytes. Set it for text validated by A1. For a criteria patch,
  validate it once per command and then set the flag. `TYPED_PREP_SCHEMA_OK` skips
  `packed_schema_ok`; `typed_bulk_command` runs `packed_schema_ok` and `pkr_schema_validate` once, and
  leaves the flag off if either fails, so the existing per-row error still appears.
- **Zero fill:** the insert path skips the per-field zero fill in `typed_prepared_zero`, because every
  live cell is then supplied, defaulted, stamped or set NULL. Test builds assert that no live cell is
  left unset. `typed_encode_alloc` with defaults off relies on the fill and keeps it.
- **Field lookup:** start the name search after the last field matched and wrap around.
- **Text:** the string walk already knows whether there is a backslash, so pass that on instead of
  scanning again. A varchar without escapes may point at the input until compose, instead of being
  copied twice, but **only by explicit opt-in**. Move the body of `typed_prepared_set` into an
  internal setter with a `borrow` argument; the public function calls it with 0, and `TypedInput` does
  not change. Exactly two places pass 1, and only under a new `TYPED_PREP_BORROW` flag that only
  `bulk_build` sets: JSON member values in `prepare_json_n`, and supplied CSV cells in the typed insert
  and update constructors.
  Everything else copies as today, because its text dies first: `prepared_defaults_mode` frees the
  generated text right after the set, and `typed_prepared_stamp` and `row_compute_apply` use stack
  buffers. A decoded (escaped) string is always copied.
- **Compose:** measure once. Add internal `pkr_*` variants that skip only `schema_ok` and the numeric
  re-decode of numeric cells; length and bound checks stay. Inserts and updates both use them, only when
  `TYPED_PREP_SCHEMA_OK` is set; without it the strict versions run. That is
  safe for updates because each numeric cell is either encoded in this call, or comes from the OLD
  record, which `typed_prepared_old` / `row_compute_apply` open with the strict `pkr_view` in the same
  call; `$copy` requires the same precision and scale (`row_compute_parse`). Any other caller keeps the
  strict versions. Test builds also run the strict versions and assert equal results.
- **Cleanup:** do not clear the same `TypedPrepared` arrays in both free and the next bind. One test
  calls free twice; that must stay safe.
- **Indexes:** build a per-request plan that parses each index definition once. Fixed-width indexes
  whose total fits the key limit need no per-row check. For the rest, open the new row once and reuse
  that view. If any definition does not resolve, do not fail the request: call today's
  `typed_index_validate_new` for each row, so the per-row error stays. Its other callers are unchanged.

### A8 — parse an inline request once (`server.c`)
- The connection loop already has the line length. Use it to strip the newline instead of `strcspn`.
- Split `dispatch_json_query` into a thin wrapper that parses, and an inner function taking text,
  length and the parsed `JsonObj`. `server_process_fast` parses once and passes it on. Keep both public
  signatures; `test_query_slot_all_grammars.c` calls `server_process_fast`.
- The slow-query log in `server_process_fast` reuses the parsed object. `embedded.c` stays as it is: it
  calls the wrapper, and parses again only when it logs a slow query.
- **Slot order:** the wrapper takes the concurrency slot first and then parses, as today, so callers such
  as `embedded.c` do not parse without a slot. The entry point for an already parsed request takes the
  slot itself; `server_process_fast` already parses before the slot today. Each request takes one slot.
- Write counting for shutdown and replies to malformed JSON must not change. Existing
  server tests cover this; add a request whose JSON is malformed after a valid `mode`, comparing the
  reply with the base.

### A9 — budget and docs
- Search for `sizeof(BulkRow)`, `sizeof(*b->rows)`, `sizeof(SlotcaskBulkRec)` and hand-written byte
  counts. `bulk_matched_fixed_charges`, `bulk_chunk_need` and the `metadata` charge must all pick up
  the new sizes. Charge the arena, the count and position arrays and the duplicate table.
- Update `docs/query-protocol/bulk.md` and `docs/reference/limits.md` (remove the 32-byte position
  table and the 8-byte generated-key index; describe the per-row cost), and
  `docs/reference/changelog.md`, including the "JSON record table counted" entry if still unreleased.

### Phase A gate
The user runs `scripts/bench-ab.py` (base against branch, at least 9 rounds) at 100, 1K, 10K and 100K
records per request: JSON and CSV, inline and file, with and without indexes, one caller and as many
callers as cores. No case may be slower beyond the A-against-A noise. Record 2M and 10M wall time, CPU
and peak memory here. If anything is slower, report it; do not merge.

**Load gate (both PRs).** The user also runs `./build/bin/shard-db-bench` `bench-kv-parallel` at 10M,
base against branch on the same disk and settings (at least 3 runs each). All four results (single
JSON, single CSV, parallel JSON, parallel CSV) are the proof of the change: no result may be slower
beyond run-to-run noise, and the single-request results are expected to improve. Record the figures
here. This is in addition to the 100 to 100K gate, not instead of it; phase B's B6 gate keeps its own
pass rule and this one applies to phase B as well.

---

## Phase B — run the remaining one-core steps in parallel

Phase B reuses the phase A row functions unchanged; it only changes who calls them.

### Common rules
- **When:** input of at least 1 MiB, at least 3 compute threads, and not already on a pool worker.
  Otherwise the phase A path runs as it is. The size limit is one internal global,
  `g_typed_bulk_parallel_min_bytes`, present in all builds so the bench can switch the path in one
  binary (`SIZE_MAX` = off). It is not a `db.env` setting and is not documented as one.
- **Chunks:** about `max(256 KiB, len/64)` bytes, so at most 64 tasks.
- **Test control:** a test-build global, `g_typed_bulk_chunk_bytes`, forces the parallel path and the
  chunk size whatever the input size or thread count (test daemons run 2 threads), and is reset by `shard_test_ctl_reset`. Not an environment variable: `--jobs 1` runs
  cases in one process.
- **Budget:** workers use the existing credit accounting (`t_bulk_acct`, `bulk_acct_leave`) and return
  unused credit before the next step reads `used`. Arenas are per task, then joined to `BulkRows`.
- **Errors:** `errno` is per thread, so each worker stores its error code in its task and the request
  thread sets `errno` from the chosen one after the join. Workers stop early on a shared flag, but a syntax error in any finished chunk outranks
  memory and timeout errors. Any failure frees everything through `bulk_free`.

### Phase B tests (write first): `src/test/cases/test_bulk_prep_parallel.c`
1. Run cases 5 and 6 from phase A with forced chunks of 1, 7, 64 and 4096 bytes. The reply must equal
   the one-chunk reply byte for byte. Case 6 covers errors in the first, a middle and the last chunk
   and between records.
2. JSON text designed to mislead a splitter: strings containing `,`, `]`, `}`, `\"`, `\\` and
   `\\\"`, deep nesting, wrong bracket kinds, an unterminated string.
3. CSV cut between `\r` and `\n`, blank lines at a cut, a line longer than a chunk, no final newline.
4. Duplicates in different chunks: plain, two spellings, and supplied against generated.
5. A budget that runs out inside a worker: one error, count 0. Under ASan this also proves no leak.
6. Updates with per-row `if` and with `if_by_key`, across chunks.

7. The retry hook from phase A case 9, with forced chunks, on rows at the start, middle and end of
   different tasks and with two retried rows in one shard: every stored value reads back under its own
   key, and counts match.

Tests 1–7 pass on phase A when the control is ignored. Prove each guards the parallel path by breaking
it on purpose (for example, treat a comma inside a string as a cut) and pasting the failure.

### B1 — JSON
**Split scan (serial).** Read the text once, tracking only "inside a string", "after a backslash" and
nesting depth (all bracket kinds count the same; no recursion). A comma at depth 1 ends a record. After
a chunk's target size is reached, cut just after the next such comma. Record each chunk's start and
record count. Input that ends inside a string or before depth returns to 0 is `EINVAL`, as is anything
but whitespace after the end. Do not use `json_skip_value_span`, which expects valid text.

**Empty input.** If only whitespace sits between the outer brackets, the count is 0 and no worker runs.
Otherwise the count is depth-1 commas plus one, so `[,]` and a trailing comma count an empty record,
which the worker then refuses.

**Workers.** The total is known, so the row array is allocated exactly once and each worker writes from
its own first index. A worker runs the A1 record walk over its chunk. Every chunk but the last must end
exactly after a comma; the last must end at the closing bracket. A worker must produce **exactly** its
chunk's record count. The array is zeroed and `b->count` is set to the total **before** workers start,
so `bulk_free` can clean up every row whatever fails. More is refused before the write, fewer at the end, both as `EINVAL`.

*Why this accepts exactly what phase A accepts:* the split scan's idea of "inside a string" and depth
is right for as long as the text so far is valid. If chunk 1 is valid, chunk 2 starts in the right
state, and so on. So either every chunk is valid and the document is too, or the first invalid chunk
reports it.

`if` conditions compile inside the same worker. `if_by_key` "used" marks become relaxed atomics, read
after the workers join. `bulk_settle` stays serial and still runs only if needed.

### B2 — CSV
Cut near each target position, just after the next `\n` or `\r`. A cut between `\r` and `\n` is
harmless because empty lines are skipped. Each worker runs the A2 line scan **once**, appending to its
own growing row array with ordinals local to the chunk. Then add up the counts, allocate the final
array, and copy each part in parallel while adding its ordinal offset; free each part as it is copied.
Charge both copies while both exist. Do not count lines in a separate pass.

### B3 — duplicates and counts
Keys are already converted and hashed by the B1/B2 workers. The rest of A5 runs in parallel for
supplied keys:
- One shared table of `_Atomic uint32_t` row numbers, sized as today. A worker claims an empty slot
  with compare-and-swap (release); on a taken slot it loads (acquire) and compares hash, then bytes.
  Rows are complete before this step and are not changed during it. A match sets a shared flag →
  `EEXIST`.
- Each worker has its own shard counts and touched mask; add them up afterwards. The per-worker counts
  are charged; if they do not fit, use the serial path.
- Generated keys come after: draw the batch, then set, hash and check them in parallel against the same
  table. A row's number is the batch start plus the count of missing keys before it in input order (a
  prefix sum over the ranges), so numbers are assigned exactly as today. This keeps the A5 order, so a request refused for duplicate supplied keys draws nothing.
- Update-only steps (`urej` keys, auto-key conversion) stay serial and run around it as in A5.

### B4 — placement and bridges
- **Without prebuild** (updates, `if_not_exists`, `auto_create` or `seq` defaults) there are no prebuild
  counts. Use the serial A6 placement, which keeps every row.
- **With prebuild:** prebuild tasks return shard counts of the rows that survived. The serial retry loop runs after them;
  for each row it rescues, add one to that row's task and shard. **Only then** add the counts up by task
  and shard to get every task's start positions. Placement then runs in parallel over the same ranges
  and still keeps input order. Each task checks its own end position before every write, and the A6
  check of placed rows against counts runs per group after the join, in all builds.
- The per-task, per-shard arrays (positions and per-group totals) are charged while live and released
  before the pre-engine check. If they do not fit the budget or cannot be allocated, use the serial A6
  placement instead of failing.
- Create index bridges in parallel, one task per group. They charge the shared budget directly, not
  through credit, because the matched-mode assert needs an exact figure. If one fails, free those made
  and fail as today.
- Parallel `bulk_free` only if Task 0 or the phase A numbers show it above 2% of the request.

### B5 — docs and gate
Update `docs/concepts/concurrency.md` (bulk parsing uses the compute pool from 1 MiB),
`docs/operations/tuning.md` if its bulk advice changes, and the changelog.

Repeat the phase A gate with phase A as the base. Requests under the threshold must be unchanged.

### B6 — A/B gate for the JSON split scan (pass or fail)
The split scan is an extra read of the text, so it must earn its place. Scratch timing of today's
functions (one core, median of 15) says it should:

| Input | Split scan | Full walk |
|---|---|---|
| 100K small records | 1.8 ms | 3.5 ms |
| 1M small records | 19 ms | 37 ms |
| 100K records, 14 fields | 12 ms | 22 ms |
| 1M records, 14 fields | 129 ms | 225 ms |

Ideally the parallel path takes `split + walk / threads`, so it needs at least 3 threads to win. That is
an estimate; this gate decides.

- **Compare:** the same phase B binary with the parallel path on and off, end to end. Extend
  `bench-bulk-insert` with an environment knob that sets `g_typed_bulk_parallel_min_bytes`, and print
  process CPU (`getrusage`, only around the requests) on a second line in the same format. Run
  `scripts/bench-ab.py` with two small wrapper scripts, one per setting, around the one binary.
- **Cases:** JSON, inline and file, 100K and 2M records, small and 14-field records, one caller and as
  many callers as cores. Median of 9. The bench must raise the request-size and `QUERY_BUFFER_MB`
  limits for 2M.
- **Isolate the JSON part:** the switch turns all of phase B on and off, so also report the time from
  request entry to the end of parsing, on and off, using the Task 0 scratch timers (not committed). Otherwise a gain in placement could hide a loss in
  parsing.
- **Pass:** with one caller, JSON wall time improves beyond the A-against-A noise at both sizes, both
  end to end and for parsing alone. With many callers, wall time is not worse beyond noise. CPU is
  recorded for every case.
- **Fail:** report the numbers and stop. Do not merge the JSON split. The user decides what happens to
  the rest of phase B.
- **Threshold:** also run on and off at about 0.5, 1, 2 and 4 MiB of input, one caller and many. The
  1 MiB limit stands only if on is not slower from there up. Otherwise propose a new value with the
  numbers; the user approves it.
