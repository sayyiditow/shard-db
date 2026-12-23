# Bitmap hardening (self-heal stage 3a)

Status: draft rev 3. Round 1 (2 blockers, 3 silent-damage majors) and delta round 2 (0 blockers, 0 silent-damage majors, 1 clarity major, 11 minors) applied. Converged. No engine code changed.
Branch `fix/bitmap-hardening-stage3a`, off main at 75e7357 (stage 2 merged).
Evidence: the 2026-12-23 read-only bitmap damage audit (this session), `src/db/bitmap.c`.
Stage 3b (runtime quarantine/heal for bitmaps) is a separate plan that builds on this one.

## Brief

**Problem and root cause.** A bitmap file (`NNN.bm`) is validated only on a *cold* cache open
(`bm_file_open_mmap`: size >= 32, magic, `stride == (slots+7)/8`, body fits the file). Every later
open of a cached file (`bm_open_impl` cache-hit branch) re-copies the header from the live
mapping and trusts it; `bm_remap` and `bm_slotmap_apply` do not validate either. Several header
and dictionary fields are never checked at all (`version`, `flags`, `dict_off`, `dict_off <=
bitmaps_off`, `n_values <= max_values`, BOOL flag vs `n_values`, dictionary entries fit the
dict region). Consequences, all from on-disk or in-mapping bytes: reads and writes past the
mapping (`bm_walk`, `bm_count`, `bm_test`, `bm_get_value_bitmap`, `bm_set`, `bm_commit_store`),
silent wrong results (a garbage dictionary length truncates the walk: finds miss rows, counts
come short), and a poisoned dictionary (`bm_dict_add` on a truncated dictionary assigns an index
that later resolves to a different bitmap). Separately: `bm_publish`/`bm_remap` are not
failure-atomic (a failed `open`/`mmap` after the rename leaves a closed fd number or an unmapped
`e->map` in the cache entry); rebuild temporaries are sparse files written through a mapping
(`bm_write_initial` uses `ftruncate`), so ENOSPC during reindex/add-index is SIGBUS; `bm_count`
and the AND-popcount count padding bits above `slots`. Sparse holes come from three places:
`bm_write_initial` (bool files: the two bitmaps), `bm_dict_add` (each new value's stride) and
`bm_grow` (the widened tails); enum/varchar rebuilds store through the mapping into the last two.

**Logical flow.**
1. One shared validator `bm_hdr_validate(hdr, map_size, map_or_NULL)` replaces the ad-hoc checks.
   Header checks are O(1) and use 64-bit arithmetic (the existing `bm_stride_for` wraps in 32
   bits: `slots > 0xFFFFFFF8` gives stride 0 and would pass); when the mapping is supplied it also
   walks the dictionary exactly once and requires the walk to end exactly at
   `align8(dict_off + used) == bitmaps_off` (every writer since 5dede5a produces that), so a
   shortened entry length is caught even when the walk happens to finish `n_values` entries early.
2. Validation points: cold open (header + dictionary), cache hit (header only, O(1)), the
   `bm_publish` new mapping (header), `bm_slotmap_prepare` (the live handle, full:
   `bm_hdr_validate(&bm->hdr, bm->mmap_size, bm->mmap_ptr)` returning EUCLEAN, so the existing
   prepare-EUCLEAN branch in `kf_bmfix_prepare` closes the handle, retires the entry, keeps the
   marker and skips, instead of aborting every growth/compaction of that shard), `bm_slotmap_stage`
   (the staged image, full, as defence only, BEFORE any `posix_fallocate`/remap so a refusal leaves
   the live file unextended; stage runs before the keyfile rename; `bm_slotmap_apply` runs after the
   point of no return and must stay unable to fail, so it gets no new refusal), and `bm_file_is_corrupt` (full: it mmaps read-only,
   so `kf_bmfix_prepare`'s "EUCLEAN and corrupt, so skip and retire" test agrees with what
   `bm_open` rejects; a header-only probe would leave a dictionary-damaged file aborting every
   keyfile growth/compaction until reindex).
3. `bm_dict_add` refuses (errno EUCLEAN) when the existing dictionary walk does not end exactly
   where the header says (same exact-tail rule), so a poisoned dictionary can never be extended.
4. `bm_publish` becomes failure-atomic by ordering, with no failure window after the rename:
   `open` + `mmap` + header-validate `tmp_path` first (same inode after rename), then `rename`;
   only after the rename succeeds swap fd/mapping/hdr/cache entry and release the old ones. Any
   failure before the rename drops the locals, unlinks the temp, and leaves the handle and cache
   entry untouched. No generation bump is needed (the entry is updated in place under its write
   lock; bumping per `bm_dict_add` would force `fstat`+`stat` on every warm open DB-wide during a
   reindex). `bm_remap` is deleted (its only caller was `bm_publish`).
5. Space reservation: a shared helper `bm_reserve(fd, total)` (`posix_fallocate`, same guard as
   `bm_slotmap_stage`: plain extend where unavailable) is used by `bm_write_initial`,
   `bm_dict_add` and `bm_grow`, so a full disk fails the operation with ENOSPC instead of SIGBUS
   on the first bit store through the mapping (rebuild temporaries, and any enum/varchar growth).
6. `bm_count` and the AND-popcount mask the bits at and above `slots` in the last byte. The
   AND-popcount moves out of the static `bm_intersect_shard_worker` into an exported
   `bm_and_popcount(...)` in `bitmap.c` so it can be unit-tested.
7. Docs: EUCLEAN now also describes a rejected bitmap; behaviour note in `indexes.md`; changelog.

**Decisions made.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Dictionary is walked once per cold open (and per in-process mutation, which we author), not on every cache hit | Walk on every hit (O(n_values), up to 256+ entries per open) | Hot read path; lookups stay individually bounds-safe, so in-place dictionary damage behind a live mapping can only mis-answer, never read out of the mapping, and is caught at the next cold open. Bench the O(1) hit check; if it fails the 5 % rule, STOP AND ASK (it is also what makes the warm-damage guarantee) | DEFAULT |
| Read APIs (`bm_walk`, `bm_count`, `bm_test`, `bm_iter_values`) keep their signatures | Make them return errors | Validity is established at open, so callers need no new error plumbing; avoids touching every call site in query*.c | DEFAULT |
| `bm_publish` keeps its plain `rename` (no directory fsync) | Switch to `bm_publish_replace` | Crash safety is unchanged: the commit marker replays forward and re-applies the bit/dictionary value; `bm_publish_replace` retires the entry non-blockingly, which fails while the caller holds the entry lock | DEFAULT |
| Reject, do not repair, a bad file at open (EUCLEAN, same as cold-open today); the repair is `reindex` | Auto-repair in 3a | Auto-repair is stage 3b | DEFAULT |
| Dictionary tail must end exactly at `align8(dict_off+used) == bitmaps_off` | Only count entries | A shortened length can finish `n_values` entries early inside the real dictionary; a count-only check misses it and the poisoned add then drops tail values | DEFAULT |
| BOOL files skip the `n_values <= max_values` cap | Apply to every file | `field:bitmap(1)` on a bool field is accepted by `parse_index_spec` and reindex builds a BOOL file with `max_values = 1`, `n_values = 2`; rejecting it would make reindex unable to repair | DEFAULT |
| Staged slotmap image validated in `bm_slotmap_stage`, not `apply` | Validate in apply | `apply` runs after the keyfile rename and is contracted not to fail; refusing there would leave old slot numbering under the new keyfile | DEFAULT |
| Executor runs the A/B benches for this plan | AGENTS.md says the user runs benches | The user's 2026-12-22 instruction overrides it for this plan series | DEFAULT |
| `max_values == 0` stays legal (legacy: opened as `BM_DEFAULT_MAX_VALUES`) | Reject | Existing code rewrites it on open; rejecting would lock out files that load today | DEFAULT |

**Blast radius.** On-disk format unchanged. Behaviour change: a bitmap file that previously
loaded despite an out-of-range header/dictionary field is now rejected with EUCLEAN at open (cold
or warm). Every file the engine itself writes must pass; Task 1 proves that against the whole
suite before the rest lands. Call sites of the changed functions: `bm_file_open_mmap`,
`bm_open_impl`, `bm_remap`, `bm_publish` (`bm_dict_add`, `bm_grow`), `bm_slotmap_apply`
(`slotcask.c` resplit), `bm_file_is_corrupt` (callers via grep), `bm_write_initial` (create and
rebuild temporaries: `index.c` `bm_rebuild_cb`/`resolve_bitmaps`/`build_bitmap_pass`,
`query_schema.c` add-index). No wire, config or CLI change. Breaking: no, except the stricter
acceptance above (flagged here as the one externally visible change).

**Test strategy.** One line per behaviour, each test must fail without its change:
- bad header fields (version, flags, `dict_off < 32`, `dict_off > bitmaps_off`, `n_values >
  max_values`, BOOL with `n_values != 2`, `bitmaps_off` past EOF, 32-bit overflow values) each
  give EUCLEAN on cold open; a good file of every shape (bool, enum, empty, `max_values==0`)
  passes.
- dictionary corruption (entry length past the region, short walk) gives EUCLEAN on cold open.
- warm hit: damage the mapped header of a cached file, reopen the same path: NULL + EUCLEAN, no
  read outside the mapping.
- `bm_dict_add` on a truncated dictionary returns -1/EUCLEAN and leaves the file byte-identical.
- publish failure injection (new seam `bm_test_fail_publish_next`): after a forced failure the
  old handle's mapping is still valid and readable, the cache entry is not left with a closed fd,
  and the next open reloads the new file.
- `posix_fallocate` failure injection (seam `bm_test_fail_falloc_next`): the create fails with
  ENOSPC, leaves no `.tmp`, does not crash.
- padding bits set above `slots`: `bm_count` equals the `bm_walk` count; AND-popcount likewise.
- regression: full suite unchanged.

**Out of scope.** Runtime quarantine/healer/gate for bitmaps (3b); a new durable flag; changing
read-API signatures; directory fsync in `bm_publish`; btree/trigram.

**Review log.** Round 2 (delta, fresh Opus): 0 blockers, 0 silent-damage majors; MJ-1 (clarity: stage-level validation aborted instead of skipping, fixed by full validation in `bm_slotmap_prepare`) and minors m1-m11 applied in rev 3; converged, no further round. Round 1 (full, fresh Opus): 2 blockers (B1 slotmap apply must not refuse, B2
32-bit stride wrap), 3 silent-damage majors (M1 count-only dictionary check, M2 BOOL
`bitmap(1)` lock-out, M5 publish ordering/generation churn), clarity majors M3 (sparse holes in
`bm_dict_add`/`bm_grow`), M4 (`bm_file_is_corrupt` agreement), M6 (bench ownership), M7 (untestable
AND-popcount), M8 (static `bm_write_initial`), minors m1-m8. All applied in rev 2; delta round 2
pending.

## Plan

Execution rules: branch `fix/bitmap-hardening-stage3a` (exists). Do tasks in order. Build
`SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run <name>` / `run-all --jobs 8`.
Leave work uncommitted for diff review. If an assumption about the code is wrong, write
`PLAN_NOTES.md` describing the mismatch and halt; if a symbol only moved, proceed and record it.
If a decision is not covered, stop and ask. Never weaken a test.

### Task 0: diagnostics (halt on mismatch)
Confirm and record in `PLAN_NOTES.md`: (a) `struct BmHeader` field list/types and where it is
defined (it is not in `bitmap.h`); (b) whether any writer can legitimately produce `slots == 0`,
`max_values == 0`, `dict_off != sizeof(BmHeader)`, a non-8-aligned `bitmaps_off`, or
`version != BM_VERSION`: check `bm_write_initial`, `bm_dict_add`, `bm_grow`, `bm_slotmap_stage`,
and the rebuild writers in `index.c`; (c) every caller of `bm_file_is_corrupt` and
`bm_write_initial`; (d) the AND-popcount function(s) in `query.c` (the comment near the
"word-level AND intersect popcount" text) and any other site counting bits of a value bitmap
without masking. Also: (e) every rebuild input must yield a file that passes the validator, in particular
`field:bitmap(N)` specs from `index.conf` on bool fields (`parse_index_spec` accepts `bitmap(1)`;
`index_spec_check` is not on the reindex path); (f) git history of the bitmap writers (layout has
been stable since 5dede5a; record any older writer). Any invariant that real writers violate must
be removed from the validator below.

### Task 1: shared validator (test first)
Test `test-bitmap-hdr-validate` (new file `src/test/cases/test_bitmap_hardening.c`, registered in
`build.sh`): creates files with `bm_open(create=1)` + `bm_close` (`bm_write_initial` is static),
then `pwrite`s one patched header/dictionary field per case (the page cache is coherent with any
cached mapping); calls `bm_cache_invalidate` and asserts `bm_open` returns NULL with `errno ==
EUCLEAN` for each bad case: version, flags, `dict_off < 32`, `dict_off > bitmaps_off`,
`n_values > max_values` (non-BOOL), BOOL with `n_values != 2`, `bitmaps_off` past EOF, `slots =
0xFFFFFFFF` with `stride = 0`, 32-bit overflow of `n_values * stride`, an entry length shortened
so the walk ends early but `consumed == n_values`, and a dictionary entry past the region. The 32-bit-overflow and `bitmaps_off`-past-EOF cases already fail on base (size_t arithmetic in
`bm_file_open_mmap`): mark them as pinning tests; the cases that prove the change are the `slots =
0xFFFFFFFF`/`stride = 0` wrap, version, flags, `dict_off`, BOOL, and the exact-tail cases. Good
files must open: bool, enum, empty, `max_values == 0`, and BOOL with `max_values = 1`.
Add `static int bm_hdr_validate(const struct BmHeader *h, size_t map_size, const uint8_t *map)`
in `bitmap.c`: returns 0 or sets `errno = EUCLEAN` and returns -1. Checks (64-bit arithmetic, no
wraparound): `magic == BM_MAGIC`; `version == BM_VERSION`; `(flags & ~BM_FLAG_BOOL_FASTPATH) == 0`;
`stride == ((uint64_t)slots + 7) / 8` (computed in 64 bits, not through `bm_stride_for`); `dict_off >= sizeof(BmHeader)`; `dict_off <= bitmaps_off`;
`bitmaps_off + n_values * stride <= map_size`; for non-BOOL: `max_values == 0 || n_values <= max_values`; BOOL
flag implies `n_values == 2` and no cap check. When `map != NULL` and not BOOL: walk the dictionary from
`dict_off`; each entry is `[u16 len][len bytes]`, must stay within `[dict_off, bitmaps_off)`, and
exactly `n_values` entries must be consumed, and the end of the last entry rounded up to 8 must
equal `bitmaps_off`. Wire it into `bm_file_open_mmap` (with the map) and `bm_file_is_corrupt`
(open read-only, `fstat`, `mmap(PROT_READ)`, validate with the map, unmap; it returns 1 only when
it positively found the file invalid, and 0 when `open`/`fstat`/`mmap` fail, so the probe never
outranks an acquisition error). Use `errno ==
EUCLEAN` as today.

### Task 2: warm-hit, remap and slotmap validation (test first)
Test `test-bitmap-warm-damage`: open a writer handle (cached) and CLOSE it (the helper takes its
own writer lock), `bm_test_damage_header_bounds` (existing), reopen the same path: expect NULL +
EUCLEAN. Second case: `pwrite` (coherent with the mapping) `dict_off` past
`bitmaps_off`, reopen: NULL + EUCLEAN. Third case (MJ-1): `pwrite` an in-dictionary corruption
behind a warm entry (valid header, damaged dictionary), then trigger a kf growth/vacuum of that
shard: expect the skip-and-retire path (marker kept, entry retired, log "(prepare: ...)"), NOT a
"keyfile compaction failed" / `BULK_STAGE_UNGROWN` abort. Implement: in `bm_open_impl`'s
confirmed-hit branch call `bm_hdr_validate(&hdr, e->map_size, NULL)` on the copied header BEFORE
the writer-only `max_values == 0` rewrite through the mapping and before returning the handle (on
failure: `bm_test_note_entry_unlock()`, `pthread_rwlock_unlock`, errno EUCLEAN, return NULL); in
`bm_slotmap_prepare` replace its ad-hoc bounds check with a full `bm_hdr_validate(&bm->hdr,
bm->mmap_size, bm->mmap_ptr)` returning EUCLEAN (the skip-and-retire path); in `bm_slotmap_stage`
validate the staged image fully (`bm_hdr_validate(&shdr, len, src)`) before any
`posix_fallocate`/remap, as defence only; leave
`bm_slotmap_apply` unable to fail (no new refusal). Do not change what a cached-entry failure does
to the cache entry (reindex replaces the file and its publish retires the entry). The check runs AFTER the generation/inode retirement check (a stale entry is retired, not
reported as EUCLEAN) and the already-allocated `bm` handle is freed on failure (LSan). Update the
comment on `bm_test_damage_header_bounds` (it says the warm damage reaches `bm_slotmap_prepare`;
it now fails at the `bm_open` branch). Existing tests
in `test_bitmap_open_failures.c` that use `bm_test_damage_header_bounds` (`bmf_retire_warm_child`,
`bmf_retire_fault_child`, the race worker with `damage_path`, the hard-read case) are expected to
keep passing; the skip/retire now happens at the `bm_open` branch (log "(open: ...)") instead of
at `bm_slotmap_prepare`. If one of them asserts the old branch, update it to the new one and say
so in `PLAN_NOTES.md`.

### Task 3: poisoned-dictionary guard (test first)
Test `test-bitmap-dict-poison`: craft an enum file with several values, then (through a raw
`pwrite` after open, to simulate in-place damage) shorten an EARLY entry's length so the walk still
consumes `n_values` entries but ends before `bitmaps_off` (the case a count-only check misses).
Concrete layout: five values with lengths 6,4,1,1,1; patch the first length from 6 to 2 and the
next four bytes to `[04 00 00 00]`-style tiny entries so the walk consumes exactly five entries
and stops short of `bitmaps_off` (the test computes the bytes from the dictionary it built, not
hard-coded offsets); `bm_set` of a new value must fail (-1, errno
EUCLEAN) and the file must be byte-identical afterwards (hash before/after). Implement: split
`bm_dict_used_bytes` into a walker that also reports entries consumed and success; `bm_dict_add`
returns -1 with `errno = EUCLEAN` when the walk fails, consumes `!= old_n`, or `align8(dict_off +
used) != bitmaps_off`.

### Task 4: failure-atomic publish (test first)
Test `test-bitmap-publish-failure`: seam `bm_test_fail_publish_next(int step)` (TEST_BUILD, in
`bitmap.h` beside `bm_test_fail_close_next`; `step` 1 = the `open` of the temp, 2 = its `mmap`;
cleared by `bm_test_fail_reset`) plus a TEST_BUILD accessor `bm_test_handle_fd(const
BitmapShard*)`. Cases (one per step): `bm_set` of a new dictionary value on a cached writer
handle with the seam armed returns -1; the handle's old mapping is still readable (`bm_test` of an
old value returns its bit: a failed `mmap` crashes the current code here); the file on disk is
unchanged (rename did not happen); the temp is gone; a later unarmed `bm_set` of the same value on
the same handle succeeds and the handle's fd is a live fd of the live inode (`fstat` inode
equals `stat(path)` inode). Implement in `bm_publish`: `open(tmp_path, O_RDWR)` into a local fd,
`fstat`, `mmap` into locals, header-validate (header-only); on any failure close/unmap locals,
`unlink(tmp_path)`, return -1 with handle and cache entry untouched. Then `rename`; on rename
failure same cleanup. After a successful rename swap `bm->fd/mmap_ptr/mmap_size/hdr`, update the
cache entry `e->fd/map/map_size` (when `bm->slot >= 0`) and `munmap`/`close` the old ones. Delete
`bm_remap` (its only caller was `bm_publish`; a leftover static would warn). Keep the post-rename
steps infallible: no `open`/`mmap`/allocation after the rename.

### Task 5: reserved space for temporaries and growth (test first)
Test `test-bitmap-falloc-failure`: seam `bm_test_fail_falloc_next(int errno_value)` (one-shot: the next
reservation fails with that errno; cleared by `bm_test_fail_reset`) makes the reservation
fail. Cases: (1) `bm_open(path, slots, create=1, bool=1, ...)` returns NULL with errno ENOSPC and
leaves no `path`/`path.tmp`; (2) `bm_set` of a new enum value (via `bm_dict_add`) returns -1 with
ENOSPC, the handle and file are unchanged and no temp remains; (3) `bm_grow` across a stride
boundary likewise. None may crash. Implement `static int bm_reserve(int fd, size_t total)` in
`bitmap.c`: the sizing `ftruncate`, then `posix_fallocate(fd, 0, total)` under the same
guard `bm_slotmap_stage` uses (read it and copy the exact guard; plain extend where unavailable;
`EOPNOTSUPP`/`EINVAL` (exactly what `bm_slotmap_stage` does; do not add ENOSYS) fall back to the
plain extend, any other error fails; `posix_fallocate` RETURNS the error, so set `errno = fr`;
save and restore errno across the `close`/`unlink` cleanup so the ENOSPC assertions are exact). Use it in
`bm_write_initial` (replaces its `ftruncate` sizing), `bm_dict_add` and `bm_grow` (replace their
`ftruncate`), each unlinking its temp on failure.

### Task 6: padding bits (test first)
Test `test-bitmap-padding-count`: build a bitmap with `slots = 10`, set bits via `bm_set`, then
`pwrite` extra set bits at positions 10..15 of the last byte (fresh cold open); assert `bm_count`
equals the `bm_walk` count. Second case on the extracted helper: `bm_and_popcount` of two such
bitmaps (and of two with different strides/slots) equals the count of the masked intersection.
Implement: mask the last byte with `(1u << (slots & 7)) - 1` when `slots & 7 != 0` in `bm_count`.
Extract the AND-popcount loop of `bm_intersect_shard_worker` (query.c) into `uint32_t
bm_and_popcount(const uint8_t *const *maps, const uint32_t *slots, int n, uint32_t stride)` in
`bitmap.c` (declared in `bitmap.h`): `stride` is the minimum stride across the leaves, `slots` is
the per-leaf slot count, and the mask applies at byte `stride - 1` using the MINIMUM `slots`
across the leaves whenever `min_slots & 7 != 0`, i.e. `(1u << (min_slots & 7)) - 1` (Task 0
confirms how the query code already derives the common stride: `min_stride` from
`bm_get_value_bitmap`/`bm_stride`, per-leaf slots from `bm_slots`). Note: engine-created bitmaps use power-of-two `slots`
(`slots & 7 == 0`), so padding bits only arise from damage or hand-built files; this is
defense-in-depth, not an observed bug.

### Task 7: docs, regression, hand-back
Update `docs/reference/error-codes.md` (EUCLEAN: rejected bitmap), the bitmap bullets of
`docs/concepts/indexes.md` (around the existing bitmap description, lines ~28 and ~59-63) (what is validated when; reindex is the repair), `docs/reference/
changelog.md`. Note in the docs that `bm_dict_add`/reserve failures surface from `bm_set_commit`
as a generic window failure in `bitmap_update` (loud; same as publish failures today). Run `run-all --jobs 8` fresh; A/B bench `bench-bitmap-vs-btree` and `bench-queries`
(`scripts/bench-ab.py`, baseline built from main; the executor runs them per the user's 2026-12-22
instruction, overriding AGENTS.md) for the warm-hit check; report per the 5 % rule. Leave
uncommitted. Sanitizers run at the end of the plan series, per the standing instruction.
