# Typed read responses: one buffer instead of a malloc pair per fragment (issue #479)

Branch: `perf/read-response-buffer`, cut from `perf/get-multi-matching` (PR #487, issue #478) because both change the same get-multi code in `src/db/typed_read_command.c`. Base for review: `perf/get-multi-matching` @ `a81e502`.

## Brief

### Problem and root cause
The typed read engine (`src/db/typed_read_command.c`) builds every response as a linked list of `ReadPart` nodes. Every fragment, including one-byte separators such as `","`, `":"`, `"null"` and `"\n"`, costs two `malloc`s (the node and a copy of the bytes) and two `free`s. A response has 3–6 fragments per row, so a 100k-key `get`/`exists` or a 100k-row `fetch`/`keys` page makes about a million allocator calls. The `QUERY_BUFFER_MB` charge (`retained`) counts `sizeof(ReadPart)+n+1` per fragment, which is neither the real heap cost (two malloc chunks) nor the response size. `typed_query_emit_row`, used for every row a `find` streams, builds the same list per row and frees it right after one `fwrite`.

### Logical flow
1. `ReadCommand` owns one contiguous byte buffer (`buf`, `len`, `cap`). Literals, separators and quoted keys are copied straight into it: no allocation. Renderer output (`typed_packed_*`, still one `malloc`'d string per rendered value) is copied in and freed; when the buffer is still empty the string is adopted as the buffer instead of copied.
2. The budget is charged what the buffer really holds: a heap buffer is charged its full capacity, the borrowed stack buffer only the bytes reserved in it, and a rendered value is charged while it is being copied in. Spare capacity is capped so the buffer is never charged more than the removed design charged for the same output (bytes + 25 per fragment), so every later admission check (renders, the `fetch` walk heap, get-multi workers) sees at least as much room as before: nothing answered today is refused. The memory a response retains stays within the budget; only while one rendered cell is being copied in, right at the limit, can the total pass it, by less than that cell (Task 6, amended after diff review and delta review).
3. get-multi: each found key's rendered row stays one owned string (the adopted renderer output). Assembly records it as a *splice* (`offset in buf`, string) instead of linking fragment nodes; `read_finish` writes the buffer and the splices in order. No value is copied twice.
4. `typed_query_emit_row` and `typed_query_columns_into` start from a 4 KiB stack buffer and spill to the heap only for bigger rows, so a streamed `find` row makes no allocation in this machinery.
5. Changelog entry.

### Decisions
| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| One contiguous `realloc`-grown buffer per `ReadCommand` | Chunked arena of 64 KiB blocks (the issue's other option) | Same allocation count, simpler `read_finish`, and on glibc large `realloc`s move pages with `mremap`, not `memcpy`. | DEFAULT |
| **Amended (Task 6): charge the buffer's capacity, with capped slack.** The cap: capacity never exceeds the removed design's charge for the same output (`basis` = bytes + 25 per fragment); the stack buffer is charged the bytes reserved in it; a rendered value is charged while it is copied in | (a) Charge content bytes only (the approved original) (b) Charge capacity, uncapped doubling (c) Capped at half the remaining room (first Task 6 draft) | (a) left spare capacity uncharged: `fetch` charges each shard's walk heap to the same counter, so one `fetch` could hold ~1.5× `QUERY_BUFFER_MB` with no error (diff-review major). (b) refuses requests answered today (round-1 B1). (c) still refused some answered today: spare capacity charged after one large row starved the next row's render (round-3 B1). The `basis` cap keeps the charge honest (= capacity) and never above the old charge, so no admission check sees less room than before. The human chose capped slack on 2026-12-29 and delegated the remaining design call; the cap was chosen under that delegation. | NEEDS YOU (decided: capped slack; cap rule delegated) |
| Renderers keep returning a `malloc`'d string, which is copied in (or adopted) | Change every `typed_packed_*` renderer in `typed_row.c` to write into the caller's buffer | Removes all per-fragment allocations except one per rendered value, with no change to `typed_row.c`, which has many other callers. Writing in place is a later step if the bench says it matters. | DEFAULT |
| get-multi rows are spliced, not copied into the main buffer | Copy each row into the main buffer and free it | Copying holds the row twice for a moment and costs a memcpy per value. | DEFAULT |
| `typed_query_emit_row` uses a 4 KiB stack buffer first | Thread-local reusable heap buffer | No allocation for typical rows, nothing to free on thread exit (a thread-local buffer would show up as a leak under LSan when pool threads exit). Pool threads have 8 MiB stacks (`config.c`, `pthread_attr_setstacksize`); 4 KiB is safe on macOS' 512 KiB secondary-thread default too. Content must still fit the per-row budget. | DEFAULT |
| **Behaviour change:** the charge no longer includes a `sizeof(ReadPart)` overhead per fragment, so key-heavy responses are charged less. Example: `keys` of 1,000 eight-byte keys is charged ~59 KB today and ~9 KB after, so a 32 KiB budget now answers instead of refusing. | Keep a per-fragment overhead | The overhead modelled memory that no longer exists. The change only ever turns a refusal into a normal answer. | NEEDS YOU |
| Stack on PR #487 | Cut from `main` and rebase after #487 merges | Both rewrite the get-multi assembly; cutting from `main` guarantees a conflict and a re-review. Until #487 merges, this PR's diff on GitHub also shows #487's commit. | NEEDS YOU |
| A/B bench before merge: you run `bench-kv` (bulk GET / bulk EXISTS) and `bench-queries` (streaming find) on #487's branch vs this one; a regression >5% in any phase blocks merge | No bench | AGENTS.md: the user runs benches. | NEEDS YOU |
| Sanitizer gate ×3 (ASan+UBSan, TSan) | ×1 | The diff changes object lifetimes (adoption, borrowed stack buffer, worker-allocated rows freed by the caller). AGENTS.md requires ×3 for that. | DEFAULT |

### Blast radius
- `src/db/typed_read_command.c` only: `ReadPart` is removed; `ReadCommand`, `ReadEntry`, `read_free`, `read_available`, `read_owned_size`, `read_literal`, `read_quote`, `read_finish`, `batch_fetch_indexed`, `batch_parts_free`, the assembly loop in `read_keys_json`, `typed_query_emit_row`, `typed_query_columns_into` change. All are file-local except the last two, whose signatures and output do not change (callers, verified: `query.c` ×8 emit; `query_join.c` 1 emit + 1 `typed_query_columns_into`). Nothing outside the file uses `ReadPart`.
- `src/db/shard_test_ctl.h`: one TEST_BUILD-only counter.
- Wire output: byte-identical. Only admission changes (above).
- No on-disk, config, CLI or public API change. `packed_csv_fetch` (CSV `fetch`) does not use this machinery and is untouched.

### Test strategy
- Allocation counter (TEST_BUILD) for the response machinery's own allocations: `keys` of 2,000 rows, `exists` of 2,000 keys and 1,000 `typed_query_emit_row` calls each make ≤ 64 (base: about 8,000 / 16,000 / ≥ 10,000).
- Byte-for-byte golden output for every mode and format this file renders, captured on the base branch first, identical after.
- Admission: the 32 KiB `keys` case is refused on base and answered after; the smallest budget that answers a large-row `fetch` and get-multi on base still answers them after.
- Error replies stay clean: a too-small budget answers exactly the buffer-exceeded error, never a partial response; a get-multi budget sweep proves this at every failure point, including after rows were spliced.
- Bench (advisory from round 4): with the `basis` cap, large values get little spare capacity, so a big `fetch` reallocates often (linear, not quadratic, but up to ~270× output bytes copied for 40 KB rows if `realloc` copies instead of remapping). The bench gate adds a `fetch` of 1,000 × 40 KB rows.
- Accounting honesty (Task 6): a TEST_BUILD high-water of uncharged heap bytes in the response buffer is 0 for `fetch`, `keys` and get-multi (positive on the pre-Task-6 code).
- Never refuses what base answers (Task 6): two shapes from the delta review (a 2-row 40,000-byte `fetch` and a 1-key get-multi) are answered at their exact byte-precise minimum budget on the base code.
- Rows over 4 KiB through `typed_query_emit_row` / `typed_query_columns_into` (stack → heap spill, and `columns_into`'s `ENOBUFS`) produce the same bytes as before Task 6.
- A 1 MiB varchar value through get-multi (adoption + splice) equals the single-key `get` bytes.
- Full suite; ASan+UBSan ×3 and TSan ×3.

### Out of scope
- Rendering directly into the buffer from `typed_row.c` (would remove the last per-value allocation).
- `packed_csv_fetch` (CSV fetch) and `typed_query_named_text` (join text helper).
- Issues #477, #480–#485.

### Review log
- **Round 1 (Opus, full):** 3 blockers, 4 majors, 6 minors. B1 (silent-damage): charging capacity would have refused fetches/get-multis answered today, because slotcask's walk heap and `ReadMemory` read the same counter → now charges content bytes. B2: build order (emit/columns still used `ReadPart`) → output walks replaced in Task 2. B3: tests passed `flags=0`, which every renderer rejects → `PKR_FLAGS`. M1: a golden case was an error path → replaced. M2–M4: placement of the splice charge, large-value fixture, `read_quote` checks → specified. Minors applied. Reviewer asked for sanitizers ×3 → adopted.
- **Round 2 (Opus, delta): converged** — 0 blockers, 0 silent-damage majors. Verified the admission claim against every reader of `retained` (slotcask walk heap, get-multi `ReadMemory`, splice array, renderer allowance, `query_csv_cell`, `read_selection`, adoption) and found no ownership bug. 1 clarity major (get-multi minimum-budget test could be nondeterministic with several shards under the in-process runner → moved to a one-split fixture) and 7 minors (macro placement, dropped clause in 2e, `n==0` guard, `read_quote` failure return, `splices[i].len`, revert-proof wording) fixed in place.
- **Approved** by the human on 2026-12-29 (all three NEEDS YOU decisions accepted as written). Executor: Sonnet 5.6.
- **Round 4 (Opus, delta on the rewritten Task 6): NOT CONVERGED — review cap reached, escalated to the human.** 1 blocker (silent-damage): charging a rendered value for its whole copy window refused CSV cells base answered (`typed_csv_cell_text` is bounded by the full room, not half) → fixed in place with a window charge capped at base's remaining charge, plus shape C test; this fix has not been reviewed. 6 minors (saturation in `read_basis_add`, 32-bit note, helper placement, explicit refusal line, `read_note_uncharged` placement, revert-proof fallback) fixed. Advisory: realloc frequency for large values (bench case added). Open for the human: approve as amended, run a 5th round, or drop Task 6.
- **Round 5 (Opus 5.6, fresh session, extra round requested by the human on 2026-12-30; scope: the copy-window fix and shape C): converged** — 0 blockers, 0 silent-damage majors. Admission proof for the window: base admits a fragment only if `other + basis + 24 + allocation <= budget`; the new code needs `other + len + n + w`, and `w <= basis + 24 + allocation - (len + n)`, so it never needs more than base did. `charged <= basis` holds after every append, adoption and spill (including the quoted-boolean cell, where `allocation = n + 3`), and get-multi's splice charge plus the row's `n + 1` equals base's per-row charge. 1 clarity major: shape C's 2,002-byte cell fitted in the 4 KiB stack buffer, so it never reached the window and its revert proof could not fail → 3,000 quotes in a `varchar:8192`. 1 minor: the Brief did not state the one-cell transient → stated. Task 6 goes to Sonnet 5.6.
- **Round 3 (Opus, delta on the first Task 6 draft):** 1 blocker (silent-damage): capping slack at half the remaining room still refused requests answered today (after a 40,000-byte row the charged slack left too little room for the next row's render; get-multi's first `{` was charged 256 bytes vs 26). → cap changed to the old design's charge (`basis`), plus byte-precise base-shape tests. 1 major (silent-damage): a rendered value being copied in was held but not charged → charged during the copy. 4 minors (test parameters, sweep wording/step, helper placement) fixed.
- **Diff review (blind, Opus) after execution of Tasks 1–5:** 0 blockers, 1 major (silent-damage): spare buffer capacity was uncharged, so `fetch` (whose walk heap shares `retained`) could hold ~1.5× `QUERY_BUFFER_MB` with no error. The human chose capped-slack charging → **Task 6** (amendment). Minors: untested stack→heap spill, `columns_into` `ENOBUFS`, and get-multi errors after splicing → tests added in Task 6. Two reviewer claims were checked and rejected (the allocation tests did fail on base; `shard_test_ctl_reset` does reset the counter). Accepted trade-off: large values in `fetch`/`keys` are copied once into the buffer (bench gate covers it).

---

## Plan

### Execution rules
- Work on branch `perf/read-response-buffer` (already created from `perf/get-multi-matching` @ `a81e502`). Do the tasks in order. Leave everything **uncommitted**.
- Build: `SKIP_TESTS=1 ./build.sh`. Run one case: `./build/bin/shard-db-test run <case>`. Remove `/tmp/shard-db-*` after every run.
- **Do not run the full suite or any sanitizer build.** The reviewer runs those as a background job after you hand back. Run only the cases named in each task. Run builds and single cases in the foreground; do not poll.
- If the plan's assumption about the code is wrong (a named symbol doesn't exist or doesn't behave as stated), write `PLAN_NOTES.md` describing the mismatch and halt. If a symbol merely moved and the intended site is unambiguous, proceed and record it in `PLAN_NOTES.md`. If you hit a decision the plan does not cover, stop and ask; do not improvise.
- Never weaken an assertion to make a test pass.
- Paste the real command output for every fail-then-pass proof in your hand-back.

### Task 1: instrumentation and tests (test-first, on the unchanged code)

**1a. Counter.** In `src/db/typed_read_command.c`, inside the existing `#ifdef TEST_BUILD` block that defines `g_shard_test_get_multi_match_steps`, add `_Atomic size_t g_shard_test_read_buf_allocs;`. Declare it `extern` in `src/db/shard_test_ctl.h` next to `g_shard_test_get_multi_match_steps` and reset it to 0 in `shard_test_ctl_reset`. Add a file-local macro, placed after the `#include`s and before `read_owned_size` (the existing TEST_BUILD block comes later in the file; the `extern` in `shard_test_ctl.h` makes the variable visible):
```c
#ifdef TEST_BUILD
#define READ_BUF_ALLOC_NOTE() atomic_fetch_add(&g_shard_test_read_buf_allocs,1)
#else
#define READ_BUF_ALLOC_NOTE() ((void)0)
#endif
```
On the **base** code, call it once at each allocation the response machinery itself makes: the node `malloc` in `read_owned_size`, the copy `malloc` in `read_literal`, the copy `malloc` in `read_quote`. Do **not** count renderer allocations (`typed_packed_*`, `typed_csv_cell_text`), `read_selection`, or the `read_keys_json` entry/worker arrays. (The counter is process-wide; each test group resets it first and nothing else reads in the background during a case, so this is safe in the `--jobs 1` in-process runner too.)

**1b. New test file** `src/test/cases/test_read_buffer.c`, registered as `TEST_REGISTER("test-read-buffer", test_read_buffer_run)`, added to the shard-db-test source list in `build.sh` next to `test_get_multi_matching.c`. Include `packed_record.h` (for `PKR_FLAGS`) in addition to what `test_get_multi_matching.c` includes.

Fixture: copy `c_remove`, `c_close`, `c_open`, `c_seed_i` and `r_read` from `src/test/cases/test_get_multi_matching.c` as file-local functions renamed `rb_remove`, `rb_close`, `rb_open`, `rb_seed_i`, `rb_read`, with these differences:
- `rb_open(f, splits, streams, const char *varchar_type)`: `types[1]` is `varchar_type` instead of `"varchar:64"` (normal groups pass `"varchar:64"`). mkdtemp template `/tmp/shard-db-rb-XXXXXX`.
- `rb_seed_raw(f, const char *key, size_t klen, const char *json)`: like `c_seed_i` but takes the key, its length and a caller-owned JSON string (heap is fine), and passes `klen` to `slotcask_upsert_with_hooks` (`c_seed_i` hard-codes 6). Uses `typed_encode_alloc(f->ts,json,1,NULL,NULL,&bytes,&n,NULL,0)` and `record_hdr2=PKR_FLAGS`, exactly like `c_seed_i`. `rb_seed_i` calls it.
- `rb_read(f, kind, format, fields, keys, limit, budget, &rc)`: `limit` is a parameter (the copied `r_read` hard-codes 10).
- `rb_raw(f, i, &bytes, &n)`: the raw packed value for record *i*, built with `typed_encode_alloc` from the same JSON `rb_seed_i` uses (caller frees). Use it for every direct `typed_query_emit_row` / `typed_query_columns_into` call, always with `flags = PKR_FLAGS` (`typed_packed_render_allowance` rejects any other flags with `EILSEQ`).

Records are `k%05d` → `{"f0":i,"f1":"v<i>","f2":"<i>.25"}`. Call `shard_test_ctl_reset()` at the start of each group. Assert the return code of **every** call.

Groups (each a `static void run_<name>(void)` called from `test_read_buffer_run`):

1. `run_alloc_keys`: splits 4, 2,000 records. `TYPED_READ_KEYS`, limit 2,000, budget 64 MiB. Assert rc 0 and `g_shard_test_read_buf_allocs <= 64`.
2. `run_alloc_exists`: splits 4, 2,000 records; `TYPED_READ_EXISTS_MULTI` with a keys array of all 2,000 keys, budget 64 MiB. Assert rc 0 and allocs `<= 64`.
3. `run_alloc_emit`: splits 1, record 1 seeded. Get `raw,len` with `rb_raw(1)`. Call `typed_query_emit_row(out,"k00001",6,raw,len,PKR_FLAGS,&f.fs,NULL,0,0,0,0,i>0,NULL,0,NULL,64u<<20)` for i = 0..999 into one `open_memstream`. Assert every call returns 0 and allocs `<= 64`.
4. `run_budget_keys`: splits 4, 1,000 records; `TYPED_READ_KEYS`, limit 1,000, budget 32,768. Assert rc 0, the output starts with `["k` and ends with `"]\n`, contains exactly 1,000 occurrences of `"k`, and both `"k00000"` and `"k00999"` occur.
5. `run_min_budget`: two fixtures, each seeded with 8 records `k00000`..`k00007` whose `f1` is 40,000 × `'a'` (use `rb_seed_raw`): fixture A `rb_open(..., 4, 1, "varchar:65536")` for `TYPED_READ_FETCH` limit 8; fixture B `rb_open(..., 1, 1, "varchar:65536")` for `TYPED_READ_GET_MULTI` with keys `["k00000",...,"k00007"]` (one split, so get-multi has one worker that always runs inline; with several shards the IO pool may run workers concurrently in the in-process runner and make the minimum budget nondeterministic). Open and close the fixtures one after the other. **Calibrate on base, once:** with a temporary loop, find for each request the smallest budget *B* (search 4,096-byte steps from 64 KiB to 8 MiB; the first budget where rc is 0) and print it. Hard-code the two values as `#define RB_MIN_FETCH <B>` / `#define RB_MIN_GET <B>` with a comment `/* smallest budget answered on perf/get-multi-matching @ a81e502 */`, and remove the loop. The group then asserts each request returns rc 0 at exactly its *B* and that its output equals the output at 64 MiB. This pins "every response admitted today is still admitted" for large rows across shards (the round-1 B1 failure mode).
6. `run_golden`: splits 4, records 0–4. For each case assert rc and the **exact** output bytes (`ASSERT_EQ_INT` on length + `memcmp`, or `ASSERT_EQ_STR`) against a literal. **Capture each literal by running the case on the base code** (print it once, paste it in, remove the print). Every case below must return rc 0 on base; if one does not, stop and report it. Cases:
   - `TYPED_READ_FETCH` limit 10: default format, `"rows"`, `"dict"`, and `"rows"` with fields `"f2,f0"`.
   - `TYPED_READ_KEYS` limit 10: JSON and `"csv"`.
   - `TYPED_READ_GET_MULTI` keys `["k00001","nope","k00001","k00000"]`: default, `"dict"`, `"rows"`, `"csv"`.
   - `TYPED_READ_EXISTS_MULTI` and `TYPED_READ_NOT_EXISTS` keys `["k00001","nope"]`: JSON and `"csv"`.
   - `typed_read_single` of `k00002`: fields `NULL` and fields `"f1,f0"`, budget 64 MiB.
   - `typed_query_emit_row` for record 1 (`rb_raw(1)`, `PKR_FLAGS`, budget 64 MiB), each into a fresh memstream: default (`rows=0,dict=0,csv=0,comma=0`); `comma=1`; `dict=1`; `rows=1`; `csv=','`; and projection `proj={"f2","f0"}, nproj=2`.
   - `typed_query_columns_into` for record 1 with names `{"f0","f1"}`, count 2, cap 256: assert the returned length and bytes.
7. `run_error_clean`: splits 4, 5 records. `TYPED_READ_FETCH` limit 10, budget 32: assert rc −1 and output exactly `{"error":"query memory buffer exceeded or allocation failed"}\n`. Same for `TYPED_READ_GET_MULTI` keys `["k00001"]` budget 32. Capture/confirm both on base (if base's text differs from this literal, use base's text).
8. `run_large_value`: `rb_open(..., 1, 1, "varchar:1048576")`; seed key `big` (klen 3) with `f1` = 1,048,576 × `'a'` (heap JSON) via `rb_seed_raw`. If `rb_open` or the seed fails because the slot bound or `slotcask_open` refuses a ~1 MiB slot, write `PLAN_NOTES.md` and halt. get-multi with keys `["big","big"]`, budget 64 MiB, must equal `{"big":` + X + `,"big":` + X + `}\n`, where X is the output of `typed_read_single(&f.db,&f.fs,"big",3,NULL,64u<<20,out)` minus its trailing `\n`.

**1c. Proofs on base.** Build and run `test-read-buffer`. Expected on the unchanged code: `run_alloc_keys`, `run_alloc_exists`, `run_alloc_emit` **fail** on the allocation assertion only, with every rc 0 (paste the counter values); `run_budget_keys` **fails** (buffer-exceeded error); groups 5–8 **pass**. If any of 5–8 fails on base, fix the test, not the code. Also run `test-r1-routes` and `test-get-multi-matching` and paste that they pass.

### Task 2: contiguous response buffer (all `ReadPart` users)

In `src/db/typed_read_command.c`. **Do not build until the end of Task 3.**

**2a. Types.** Delete `ReadPart`. Add
```c
typedef struct {size_t at;char *data;size_t len;} ReadSplice;
```
In `ReadCommand`, replace `ReadPart *head,*tail;` with
`char *buf;size_t len,cap;int borrowed;ReadSplice *splices;size_t nsplices;`
(`borrowed`: `buf` points at caller storage that must never be freed or realloc'd.)

**Charging invariant** (write it as a comment above `read_reserve`): `retained` is the single charge counter (also used through `&c.retained` by `slotcask_walk_live_after_checked`, and as the seed of get-multi's `ReadMemory`). It includes the response bytes `len` and the spliced rows' bytes, never `cap`. Unused capacity is never written; `read_reserve` keeps `cap <= len + (budget - retained)` at the time of growth, so it is bounded by the budget. Admission proof: for the same response state, base `retained` = this `retained` + at least `sizeof(ReadPart)+1` per fragment, so every check against `retained` (here, in slotcask, in `batch_take`) is at least as permissive as before.

**2b. `read_reserve(ReadCommand *c,size_t n)`** (new; 0, or −1 with `c->error` set):
- If `n > SIZE_MAX - c->len`: `EOVERFLOW`.
- `room = budget > retained ? budget - retained : 0`. If `n > room`: `ENOBUFS`.
- `need = len + n`. If `need <= cap`: return 0.
- `grow = cap ? (cap > SIZE_MAX/2 ? SIZE_MAX : cap*2) : 256`; `newcap = max(need, grow)`; `newcap = min(newcap, len + room)` (still `>= need`).
- If `borrowed`: `p = malloc(newcap)`, then `memcpy(p, buf, len)`, `borrowed = 0`. Else `p = realloc(buf, newcap)`. On NULL: `ENOMEM`; `buf`, `cap`, `borrowed` unchanged.
- `READ_BUF_ALLOC_NOTE()`; `buf = p; cap = newcap`. (`retained` is not changed here; see 2d.)

**2c. `read_available(c)`**: `return budget > retained ? budget - retained : (c->error = ENOBUFS, 0);` — drop the `sizeof(ReadPart)` margin.

**2d. `read_append(c,const void *p,size_t n)`** (new): if `n==0` return 0; `read_reserve(c,n)` (−1 → return −1); `memcpy(buf+len,p,n)`; `len += n; retained += n`.

**2e. `read_owned_size(c,data,n,allocation)`** keeps its signature and the checks `!data`, `n==SIZE_MAX`, `n+1>allocation`; **drop** the `allocation>read_available(c)` clause from that `if` (the room checks below replace it). Then:
- **Adopt** when `buf==NULL && cap==0 && len==0 && !borrowed && nsplices==0`: if `n > (budget > retained ? budget - retained : 0)` → `free(data)`, `ENOBUFS`, −1. Else `buf=data; len=n; cap=allocation; retained += n;` return 0 (no `READ_BUF_ALLOC_NOTE`: the renderer allocated it).
- Otherwise `rc = read_append(c,data,n); free(data); return rc`.

`read_owned` is unchanged (calls `read_owned_size(c,data,n,n+1)`).

**2f. `read_literal(c,text)`**: `return read_append(c,text,strlen(text));`

**2g. `read_quote(c,s,n)`**: keep the per-byte `need` loop with its `need>SIZE_MAX-k` overflow check and the `need==SIZE_MAX` check; **drop** the `need+1>read_available(c)` check (`read_reserve` replaces it). Then: if `read_reserve(c,need)` fails, return −1; `buf[len]='"'`; `w = json_escape_into(buf+len+1, need-2, s, n)` (it writes no NUL and checks capacity exactly); if `w<0 || (size_t)w != need-2`: `c->error=EILSEQ`, return −1 without changing `len`/`retained`; `buf[len+need-1]='"'`; `len += need; retained += need`.

**2h. `read_free(c)`**: `if(!borrowed) free(buf)`; free each `splices[i].data`, then `splices`; free `selection`; zero `buf,len,cap,borrowed,splices,nsplices,retained` and set `selection=NULL`.

**2i. `read_finish(c,out)`**: error branch unchanged. Success: `pos=0`; for each splice in array order: if `at > pos` write `buf+pos`, `at-pos` bytes; write `splices[i].data`, `splices[i].len` bytes (if `splices[i].len`); `pos=at`. Then if `len > pos` write `buf+pos`, `len-pos`. Never call `fwrite` with a zero length or a NULL pointer. A short `fwrite` or `ferror` → `read_free`, `errno=EIO`, −1, as today. Then `read_free` and the existing `fflush` check.

**2j. Output walks in the two public helpers** (needed for the build; Task 4 adds the stack buffer):
- `typed_query_emit_row`: replace the final `for(ReadPart *p=c.head;...)` loop with: if `c.len`, one `fwrite(c.buf,1,c.len,out)`; short write or `ferror` → `read_free(&c)`, `errno=EIO`, −1. Then `read_free(&c)`, return 0.
- `typed_query_columns_into`: replace both `ReadPart` loops with: if `c.len > cap-1` → `read_free`, `ENOBUFS`, −1; if `c.len > INT_MAX` → `read_free`, `EOVERFLOW`, −1; else `if(c.len) memcpy(out,c.buf,c.len)`, `out[c.len]=0`, `read_free`, return `(int)c.len`.

**2k.** `query_csv_cell` adds `n+1` to `c->retained` around `typed_csv_cell_text` to reserve room for the transient `text`; keep it. `read_csv_header`, `read_value`, `read_csv_key`, `read_row`, `query_cell`, `query_columns`, `typed_read_single`, `typed_read_exists`, `typed_read_command` need no change (they zero-initialise `ReadCommand`, which zeroes the new members).

### Task 3: get-multi entries become one owned string, spliced on assembly

**3a.** `ReadEntry`: replace `ReadPart *head,*tail;size_t retained;` with `char *text;size_t textlen,charge;`. `batch_parts_free(e)` becomes: `free(e->text); e->text=NULL; e->textlen=e->charge=0;`.

**3b.** `batch_fetch_indexed`: after `read_lookup` succeeds, take the row buffer: `e->found=row.found; e->text=row.buf; e->textlen=row.len; e->charge=row.retained; row.buf=NULL;` then `batch_release(w->memory, reserve - row.retained)` as today. (`row` is never borrowed and never has splices; its first fragment is the renderer output, so it is adopted with no copy.) On the error path keep `read_free(&row)`.

**3c.** `read_keys_json` assembly:
- `results` sums `entries[i].charge` (was `.retained`).
- **Immediately after** `c->retained+=metadata+results;` and **before** the output `for` loop, when `kind == TYPED_READ_GET_MULTI`: count `nfound` = entries with `found && textlen`. If `nfound`: if `nfound > SIZE_MAX/sizeof(ReadSplice)` or `nfound*sizeof(ReadSplice) > (budget > c->retained ? budget - c->retained : 0)` → `c->error=ENOBUFS; goto done;`. Else `c->splices = calloc(nfound,sizeof(ReadSplice))` (NULL → `ENOMEM`, `goto done`), `READ_BUF_ALLOC_NOTE()`, `c->retained += nfound*sizeof(ReadSplice)`.
- In the loop, the found branch (`if(e->found){...}` that linked `e->head`) becomes: if `e->textlen`: `c->splices[c->nsplices++] = (ReadSplice){.at=c->len,.data=e->text,.len=e->textlen}; e->text=NULL;` else free `e->text` (renders nothing). The row's charge stays in `c->retained` (added via `results`) until `read_free`.
- Splices may share the same `at` (CSV rows carry their own key and need no separator); `read_finish` writes them in array order.

Build (first build since Task 1). Run `test-read-buffer`: groups 1, 2 and 4–8 pass; group 3 may still fail until Task 4. Run `test-get-multi-matching` and `test-r1-routes`: all pass.

### Task 4: stack-first buffer for `typed_query_emit_row` and `typed_query_columns_into`

**4a.** `typed_query_emit_row`: declare `char stackbuf[4096];` and, where `ReadCommand c` is initialised, set `c.buf=stackbuf; c.cap=sizeof(stackbuf); c.borrowed=1;`. Nothing else changes (Task 2j already writes `c.buf` once, and `read_free` never frees a borrowed buffer).

**4b.** `typed_query_columns_into`: same stack-first initialisation.

Build. Run `test-read-buffer` (all groups pass), `test-r1-routes`, `test-get-multi-matching`.

### Task 5: revert proofs and docs

**5a. Revert proofs** (paste fail and pass output for each; during a revert, failures in groups other than the named ones are expected and ignored):
- Temporarily make `read_literal` allocate per call again: `char *p=malloc(n+1); READ_BUF_ALLOC_NOTE(); memcpy(p,text,n); rc=read_append(c,p,n); free(p); return rc;` → `run_alloc_keys` and `run_alloc_exists` fail. Restore.
- Temporarily remove the `c.buf=stackbuf; c.cap=...; c.borrowed=1;` line in `typed_query_emit_row` → `run_alloc_emit` fails (≥ 1,000 allocations). Restore.
- Temporarily add `c->retained += 24;` at the success end of both `read_append` and `read_quote` (the base's per-fragment `sizeof(ReadPart)` charge) → `run_budget_keys` fails with the buffer-exceeded error. Restore both.

**5b. Docs.** In `docs/reference/changelog.md`, under the existing `## Unreleased (multi-key get and exists)` section, add bullets:
- Typed read responses (`get` with keys, `exists`/`not-exists` with keys, `keys`, `fetch` in JSON formats, and every row `find` streams) are built in one buffer instead of two allocations per output fragment; a streamed `find` row of up to 4 KiB makes no allocation for the response itself.
- **Behaviour change:** `QUERY_BUFFER_MB` now charges these responses their output bytes instead of adding a per-fragment overhead, so key-heavy responses near the limit that were refused are now answered. Nothing that was answered is refused.

Then run `test-read-buffer`, `test-r1-routes`, `test-get-multi-matching` once more, and hand back with: the list of changed files, every pasted proof, and `git diff --stat`. Do not run the full suite or sanitizers.


### Task 6 (amendment after diff review): charge capacity, capped at the old charge

Tasks 1–5 are already done and uncommitted on the branch; Task 6 changes that code. Same execution rules as above (single cases only, no full suite or sanitizers, no polling, leave uncommitted, `PLAN_NOTES.md` + halt on any mismatch). Additionally: **do not run any test case until the reviewer tells you the machine is free** if your prompt says so; builds are always fine.

**6a. Instrumentation (on the current Tasks-1–5 code).** In `src/db/typed_read_command.c`'s TEST_BUILD block add `_Atomic size_t g_shard_test_read_uncharged_max;`, declare it `extern` in `src/db/shard_test_ctl.h` next to `g_shard_test_read_buf_allocs`, and reset it in `shard_test_ctl_reset`. Add this file-local helper **immediately after the `ReadCommand` typedef** (the header's `extern` makes the variable visible there):
```c
static void read_note_uncharged(const ReadCommand *c,size_t bufcharge){
#ifdef TEST_BUILD
    size_t held=c->borrowed?0:c->cap;
    size_t un=held>bufcharge?held-bufcharge:0;
    size_t cur=atomic_load(&g_shard_test_read_uncharged_max);
    while(un>cur&&!atomic_compare_exchange_weak(&g_shard_test_read_uncharged_max,&cur,un)){}
#else
    (void)c;(void)bufcharge;
#endif
}
```
`bufcharge` = the bytes of `retained` that pay for `buf`. On the current code call `read_note_uncharged(c,c->len+n)` in `read_reserve` right after a successful growth (just before its final `return 0`, not on the early no-growth return) (the caller charges those bytes right after), and `read_note_uncharged(c,n)` right after adoption in `read_owned_size`. (6c replaces both arguments with `c->charged`.)

**6b. Tests**, added to `src/test/cases/test_read_buffer.c` as new groups called from `test_read_buffer_run` after the existing ones. New fixture helper `rb_seed_big(RbFixture *f,int count,size_t vlen)`: seeds keys `k00000`.. with `f1` = `vlen` × `'b'` via `rb_seed_raw` (same JSON shape as `rb_seed_large`, generalised).
- `run_uncharged`: `shard_test_ctl_reset()`; fixture `rb_open(&f,4,1,"varchar:4096")`, `rb_seed_big(&f,200,2000)`; at budget 64 MiB run `TYPED_READ_FETCH` limit 200, `TYPED_READ_KEYS` limit 200, and `TYPED_READ_GET_MULTI` of `rb_keys_json(50)`; each rc 0; then assert `g_shard_test_read_uncharged_max == 0` and `TAP_DIAG` its value. Must **fail** on the current code; paste the failing value.
- `run_base_shapes` (byte-precise "never refuses what base answered"):
  - Shape F: `rb_open(&f,1,1,"varchar:65536")`, `rb_seed_big(&f,2,40000)`, `TYPED_READ_FETCH` limit 2.
  - Shape G: `rb_open(&g,1,1,"varchar:65536")`, `rb_seed_big(&g,1,40000)`, `TYPED_READ_GET_MULTI` with `rb_keys_json(1)`.
  - Shape C (CSV cell through the copy window): `rb_open(&c,1,1,"varchar:8192")`, one record whose `f1` is 3,000 `"` characters (escape them in the seed JSON). The CSV cell is 6,002 bytes, so it must spill out of the 4 KiB stack buffer: a cell that fits there never reaches the copy window and the test would prove nothing; `typed_query_emit_row(out,"k00000",6,raw,len,PKR_FLAGS,&c.fs,(const char*[]){"f1"},1,0,0,',',0,NULL,0,NULL,B)`; rc 0 and same bytes as at 64 MiB.
  - Each asserts rc 0 at exactly `RB_BASE_MIN_F` / `RB_BASE_MIN_G` / `RB_BASE_MIN_C` and that the output equals the 64 MiB output.
  - **Calibrate on base, byte-precise:** save the current `typed_read_command.c` aside (copy in the scratch dir), replace it with `git show a81e502:src/db/typed_read_command.c`, and add to that file's `#ifdef TEST_BUILD` block the two definitions `_Atomic size_t g_shard_test_read_buf_allocs;` and `_Atomic size_t g_shard_test_read_uncharged_max;` (so the test links). Build, and with a temporary loop in the test binary binary-search each shape's (F, G, C) smallest budget with rc 0 (search 0..64 MiB, then confirm `min-1` fails). Print all three (C is expected near 9,085: the raw text 3,001 + the cell 6,003 + the earlier fragments; a value far from that means the shape is not testing the cell). Restore the saved file, `cmp` it against the saved copy, remove the temporary loop, and hard-code `#define RB_BASE_MIN_F <n>` / `#define RB_BASE_MIN_G <n>` / `#define RB_BASE_MIN_C <n>` with the comment `/* smallest budget answered on perf/get-multi-matching @ a81e502, byte-precise */`. Then show the group **passes** on the current Tasks-1–5 code too.
- `run_emit_large`: fixture `rb_open(&f,1,1,"varchar:8192")`, `rb_seed_big(&f,1,6000)`, `rb_raw(&f,0,...)`. Call `typed_query_emit_row(out,"k00000",6,raw,len,PKR_FLAGS,&f.fs,NULL,0,0,0,0,0,NULL,0,NULL,1u<<20)` once (JSON, no projection, rows=0, dict=0, delimiter 0, comma=0, no joins — the same argument pattern as `run_alloc_emit` with `comma=0`) into an `open_memstream`. Record length and FNV-1a-64 of the bytes **on the current code**; hard-code `RB_EMIT_LARGE_LEN` / `RB_EMIT_LARGE_FNV` and assert them. Then `typed_query_columns_into(raw,len,PKR_FLAGS,&f.fs,names,1,out,16384)` with `names={"f1"}`: hard-code and assert `RB_COLS_LARGE_LEN` / `RB_COLS_LARGE_FNV`; and with `cap` 1024 assert it returns `-1` with `errno == ENOBUFS`. These pass on the current code (regression guards for 6c).
- `run_budget_sweep`: `rb_open(&f,1,1,"varchar:512")`, `rb_seed_big(&f,40,300)`; request get-multi of the keys `k00000`..`k00039` plus `"missing0"`..`"missing4"` (build the JSON array by hand). `full` = output at 64 MiB. Binary-search `m` = smallest budget whose output equals `full` (confirm `m-1` does not). For `b` = 0, 64, 128, … up to `m`, plus every `b` in `[m-64, m]`: output must be exactly `full` or exactly `{"error":"query memory buffer exceeded or allocation failed"}\n`; count error answers, assert ≥ 1, `TAP_DIAG` `m` and the count. Do not hard-code `m`. This samples failure points including after rows were spliced; under ASan it checks for leaks there.

**6c. Charging change** in `src/db/typed_read_command.c`:
- `ReadCommand` gets `size_t charged;` (bytes of `retained` that pay for `buf`) and `size_t basis;` (what the removed `ReadPart` design would have charged for the output so far: bytes + `READ_FRAGMENT_CHARGE` per fragment). `read_free` zeroes both.
- Immediately before `read_room`/`read_reserve`, add `#define READ_FRAGMENT_CHARGE 25 /* removed design on 64-bit: sizeof(ReadPart)=24 + NUL per fragment */` (with a comment that on 32-bit builds this overstates base's per-fragment charge by 12 bytes), and the helper `static size_t read_basis_add(size_t b,size_t n){if(b>SIZE_MAX-READ_FRAGMENT_CHARGE||n>SIZE_MAX-READ_FRAGMENT_CHARGE-b)return SIZE_MAX;return b+n+READ_FRAGMENT_CHARGE;}`.
- Replace the charging-invariant comment and `read_reserve` with:
```c
static size_t read_room(const ReadCommand *c){
    return c->options->budget>c->retained?c->options->budget-c->retained:0;
}
/* Charging invariant: `retained` (also charged by slotcask_walk_live_after_checked
 * through &c.retained, and the seed of get-multi's ReadMemory) includes `charged`,
 * the cost of `buf`: a heap buffer is charged its full capacity (charged == cap),
 * the borrowed stack buffer only the bytes reserved in it. Spare capacity is
 * capped so that charged <= basis, the removed per-fragment design's charge for
 * the same output: memory held is always charged, and no later admission check
 * sees less room than it did before this buffer existed. */
static int read_reserve(ReadCommand *c,size_t n){
    if(n>SIZE_MAX-c->len){c->error=EOVERFLOW;return -1;}
    size_t need=c->len+n,room=read_room(c);
    if(c->borrowed&&need<=c->cap){
        if(need>c->charged){
            size_t add=need-c->charged;
            if(add>room){c->error=ENOBUFS;return -1;}
            c->retained+=add;c->charged=need;
        }
        return 0;
    }
    if(need<=c->cap)return 0;                 /* heap capacity is already charged */
    size_t min_extra=need-c->charged;         /* need > cap >= charged */
    if(min_extra>room){c->error=ENOBUFS;return -1;}
    size_t newcap=c->cap?(c->cap>SIZE_MAX/2?SIZE_MAX:c->cap*2):256;
    size_t basis=read_basis_add(c->basis,n);  /* basis once this fragment lands */
    if(newcap>basis)newcap=basis;
    if(newcap>c->charged+room)newcap=c->charged+room;   /* charged+room <= budget */
    if(newcap<need)newcap=need;
    char *p;
    if(c->borrowed){
        p=malloc(newcap);
        if(p){memcpy(p,c->buf,c->len);c->borrowed=0;}
    }else p=realloc(c->buf,newcap);
    if(!p){c->error=ENOMEM;return -1;}
    READ_BUF_ALLOC_NOTE();
    c->retained+=newcap-c->charged;c->charged=newcap;
    c->buf=p;c->cap=newcap;
    read_note_uncharged(c,c->charged);
    return 0;
}
```
  Use `read_room` in place of the repeated `budget>retained?budget-retained:0` expressions in this file (`read_owned_size`, the splice-array check in `read_keys_json`), same meaning.
- `read_append`: keep the `n==0` early return and `read_reserve`; after the `memcpy`: `c->len+=n; c->basis=read_basis_add(c->basis,n);` (no `retained` change — charged at reserve).
- `read_quote`: on success `c->len+=need; c->basis=read_basis_add(c->basis,need);` (drop `c->retained+=need`).
- `read_owned_size`:
  - Adoption branch: refuse with `ENOBUFS` (freeing `data`) when `allocation>read_room(c)`; else `c->buf=data;c->len=n;c->cap=allocation;c->charged=allocation;c->retained+=allocation;c->basis=read_basis_add(c->basis,n);read_note_uncharged(c,c->charged);`.
  - Non-adoption branch: the rendered string is held while it is copied. Charge it for that window, but never more than base still had left, so the window cannot refuse what base answered (round-4 B1: CSV cells from `typed_csv_cell_text` are bounded by the full room, not half of it):
```c
    if(allocation>read_room(c)){free(data);c->error=ENOBUFS;return -1;}   /* base's own check */
    size_t need=c->len+n,w=0;
    if(need>c->cap){                       /* growth needed: charge the window, capped */
        size_t lim=c->basis>SIZE_MAX-READ_FRAGMENT_CHARGE-allocation?SIZE_MAX:
                   c->basis+READ_FRAGMENT_CHARGE-1+allocation;   /* base's charge after this fragment */
        w=allocation;
        if(lim>=need&&lim-need<w)w=lim-need;
    }
    c->retained+=w;int rc=read_append(c,data,n);c->retained-=w;free(data);return rc;
```
  For a borrowed buffer with room (`need<=cap`) no window charge is taken (the borrowed branch of `read_reserve` charges `n` itself). Held memory may exceed the budget for the copy only by less than one rendered cell; the Brief says so.
- `batch_fetch_indexed` is unchanged: `e->charge=row.retained` now includes the row buffer's capacity, `row.retained ≤ reserve` because `options.budget=reserve`.
- Nothing else changes (`typed_query_emit_row` / `typed_query_columns_into` keep the borrowed stack buffer).

**6d. Verify.** Build; run `test-read-buffer`, `test-r1-routes`, `test-get-multi-matching`. All must pass, including `run_uncharged` (now 0), `run_base_shapes`, `run_min_budget` at the unchanged constants, `run_budget_keys`, the allocation groups (≤ 64) and the emit/columns guards. If any admission test (`run_base_shapes`, `run_min_budget`, `run_budget_keys`) fails, do not change constants or the rule: write `PLAN_NOTES.md` with the failing case and the measured minimum, and halt.

**6e. Revert proofs** (paste fail then pass; restore and `cmp` after each):
- In `read_reserve` remove the line `if(newcap>basis)newcap=basis;` → `run_base_shapes` is expected to fail (G through the 256-vs-26 `{` seed). If it does not fail, write that in `PLAN_NOTES.md` and halt.
- In `read_owned_size` replace the capped window (`w`) with the full `allocation` → shape C fails.
- Replace `c->retained+=newcap-c->charged;c->charged=newcap;` with `c->retained+=need-c->charged;c->charged=need;` → `run_uncharged` fails.

**6f. Docs.** In `docs/reference/changelog.md` replace the bullet starting `**Behaviour change:** \`QUERY_BUFFER_MB\` now charges these responses their output bytes` with:
- **Behaviour change:** `QUERY_BUFFER_MB` now charges these responses the memory their buffer actually holds, which is never more than the old per-fragment charge for the same output, so key-heavy responses near the limit that were refused are now answered. Nothing that was answered is refused.

Hand back with: changed files, every pasted fail/pass output (6b `run_uncharged` failing value, base calibration values and the shapes passing on the current code, 6d passes, 6e proofs), the hard-coded constants, the sweep's `m` and error count, and `git diff --stat`.
