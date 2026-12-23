# Btree self-heal, stage 2: runtime quarantine, gate, background heal

Status: DRAFT for review (2026-12-22). Cut-down of `2026-12-22-btree-self-heal.md` (rev 7, the full
design; read it for any spec this file says "as rev 7"). Stage 1 (startup verify/heal, iterator-open
damage check) is merged (#449). Branch: `fix/btree-self-heal-stage2`.

## Brief

**Problem.** Stage 1 heals torn btree files only at startup. Damage that appears while the daemon
is serving (a failed btree `fdatasync`, a decoder meeting a damaged page, a bulk-merge extract
count mismatch) still ends as an `EUCLEAN`/`EINVAL` on the one request, the damaged index keeps
being used by later requests (silent wrong or short results are possible on paths that do not
check), and the only repair is an operator `reindex` or a restart.

**Flow.**
1. A fault site calls an I/O-free hook that marks the object QUARANTINED in memory (leaf mutex,
   no I/O). A failed `fdatasync` additionally makes the failing call write the durable
   `<obj>/indexes/.btheal-pending` flag before it returns (nothing else is reliable evidence after
   a failed sync).
2. QUARANTINED: new requests on the object wait at a gate **before taking any object lock**,
   capped at min(request timeout, 30 s) (`TIMEOUT=0` uses 30 s), then `query_timeout`. Btree
   acquires of the object's index files fail `EUCLEAN` meanwhile (so nothing reads or edits them).
3. A healer thread (started with the other background threads) writes any missing flag, takes
   `objlock_wrlock`, replays the object's kept markers (btree/trigram edits skipped), runs the
   strict reindex (`reindex_object_durable_checked_ex`, as stage 1's startup heal), removes the
   flag, clears the entry and wakes the waiters.
4. If the rebuild fails (disk full, EIO) the object is DEGRADED and retried with backoff: reads
   use a scan (btree/trigram indexes treated as absent, like the bitmap gate does today); record
   writes and schema modes are refused up front, before any marker or segment, with a retryable
   error. This is the same shape as the existing bitmap-repair gate (`slotcask_bmfix_object_disabled`).
5. After the object lock is taken, write/schema requests re-check the state (a request that
   passed the gate just before the switch goes back to the gate or is refused).
6. `drop-object`/`create-object` clear the entry on success; `restore` clears at its commit point
   and registers again only if the restored tree carries the flag; `backup` of an object with an
   entry is refused with a retryable error. A clean shutdown writes every missing flag and refuses
   the clean stamp if one cannot be written.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Quarantine + background heal; `abort()` only for a lost mapping | Fail-stop | Other objects keep serving | DECIDED (user, 2026-12-22) |
| Writes on a healing object wait at the gate; refused only in DEGRADED | Refuse always | User decision | DECIDED |
| Gate cap = min(request timeout, 30 s) | 10 s, 120 s | Waiters hold a worker and a query slot | DECIDED (user, 2026-12-22) |
| Backup of a QUARANTINED/DEGRADED object is refused (retryable) | Write the flag into the copy | No restore-registration path to build; backups lost only during a heal | DECIDED (user, 2026-12-22) |
| Triggers: failed btree `fdatasync`, a failed dirty-page flush in `bt_cache_evict_slot` on a live index path (it consumes the writeback error so a later sync could pass; review M5), decoder damage on a live file, extract-count mismatch | Also "split left without parent link", tiny-page separator, `bt_open_file_ex` zero-size/magic-0 classification, replay-damage rerun | Smaller; the dropped ones are residual (see below) | DEFAULT |
| Flag is written synchronously by the failing call only for a failed sync or a failed eviction flush (same evidence problem: the msync consumed the writeback error); otherwise by the healer before it rebuilds, and by clean shutdown | Flag at every public call exit | Decoder damage is re-detectable from disk and from marker-touched shards at the next start; a failed sync is not | DEFAULT |
| Table sized at init to (schema objects + 64), grown by `btheal_reserve()` from `cmd_create_object` under the object write lock; no global overflow mode | Fixed 256 with sticky "everything quarantined" | Quarantine never allocates (entries <= objects by construction); a global overflow would lock the whole database out and lose per-object flags (review B1). If an insert still finds no slot (should be impossible), log `BTHEAL-OVERFLOW` at ERROR ("run reindex <dir> <obj>") and the call keeps its `EUCLEAN` as today | DEFAULT |
| A startup heal that fails registers the object DEGRADED (flag kept) and startup continues; stage 1's refuse-to-start is replaced | Keep refusing | One object whose rebuild keeps failing (disk full, EIO) must not become a full outage at restart (review M2); reads use a scan, writes are refused, the healer retries. This is the stage-1 plan's stated stage-2 behaviour | DEFAULT |
| Gate waiters keep their slot and worker, but at most `max(1, WORKERS/2)` requests wait per object; an extra request gets the existing `query_timeout` at once | Release the slot while waiting; unlimited waiters | Each connection occupies a whole worker thread, so releasing the query slot does not stop retrying clients from exhausting workers (round 2 M6); capping waiters keeps at least half the workers free for `stats`, `reindex`, `drop-object`, other objects, and avoids slot hand-off across the NQL/text stack frames (round 2 M7) | DEFAULT |
| Gate and post-lock re-check use the existing bmfix gate sites | New dispatch layer | Same pattern, same release paths | DEFAULT |
| Btree table reads use a reader-writer lock (leaf), gate waits use their own mutex/condvar | One mutex for both | DEGRADED can last hours; a global mutex taken on every live btree acquire would serialise all index I/O (review minor 5) | DEFAULT |
| Joins by indexed field and keyset cursors keep their "index required" errors while DEGRADED | Scan fallbacks | New execution paths for a rare state; they wait at the gate during a normal heal | DEFAULT |
| `put-file`, `delete-file`, `sequence`, `reindex`, `drop-object`, `create-object`, `restore` are gate-exempt | Gate them | They never publish record markers/touch record indexes, or they clear/heal the entry themselves | DEFAULT |

**Blast radius.** `btheal.c/h` (runtime table, gate, healer, flag helpers), `btree.c/h` (acquire
block check, damage hooks at existing `EUCLEAN` sites, sync-failure site, extract mismatch, test
seams), `server.c` (gate before the first object lock in JSON, NQL and text dispatch; post-lock
re-check beside the bmfix gates; auto-vacuum/auto-reshard skip; healer start/stop; shutdown wake),
`index.c` (`btree_idx_exists` and the trigram exists check return 0 while gated; `reindex_one_object_locked`), `query.c`/`query_aggregate.c`/`query_plan.c`/`query_join.c` (decision points audited), `query_schema.c`
(`cmd_create_object`, `cmd_drop_object` clear), `query_maint.c` (`cmd_restore` clear/register,
`cmd_backup` refuse), `embedded.c` (`shard_db_mark_clean_if_safe` flag flush, `shard_db_close`
reset), `storage.c` (replay skip also honours runtime entries), `test_control.c`, stats, docs.
Wire: one new error string (DEGRADED writes), one for backup; gate waits report the existing
`query_timeout`; additive stats. On disk: reuses stage 1's `.btheal-pending`. Not breaking.

**Test strategy.** One line per behaviour, each fails without its change (see Task list).

**Out of scope.** Page checksums/new magic; bitmap or keyfile repair; healer cancellation at
shutdown (an attempt in progress completes); scan fallbacks for joins/cursors; per-field rebuild;
the dropped triggers (tear without a parent link, tiny-page separator, `bt_open_file_ex` damaged-shard classification, replay-damage rerun). **Residuals (documented):** a failed `fdatasync` plus a failed flag write
plus a crash before any successful flag write leaves no evidence (logged at ERROR with "run
reindex"); a "split left without a parent link" or tiny-page separator failure is not
quarantined (the request fails as today); reads already inside a request when the object switches
to QUARANTINED run to completion (their btree access fails `EUCLEAN`).

**Review log.** Round 1 (blind, Opus): 1 blocker, 9 majors, 13 minors, all checked in the code
and applied in this revision. B1 (silent damage): the fixed 256-entry table with a global overflow
would have locked every object out and lost per-object flags; replaced by an init-sized table plus
`btheal_reserve()` and no global overflow. M1: `field_index_type` has no "absent" value and ~20
call sites use `btree_idx_exists` directly, so the gate moves into `btree_idx_exists`, the test
gains order_by/aggregate, blast radius extended. M2 (silent lock-out): a failing startup heal now
registers DEGRADED and continues instead of refusing startup. M3: waiters release their query
slot. M4: timeout guard restored (`T0 > 0`). M5: evicting a dirty page consumes the writeback
error, added as a trigger. M6: control-channel seams carry strings via an extended message; stage 1
knobs keep their meaning, counted seams renamed. M7: runtime function names do not collide with
stage 1; hooks enabled only after startup; `dir` derivation specified. M8: `reindex_one_object_locked`
factoring and flag removal specified. M9: sync-failure test holds the healer. Minors: attempts
require `flag_durable == 1`; failed flag removal = failed attempt; Task 0 checks for sweep
acquires and callback nesting; healer serialisation documented; rwlock for table reads; test
state restore (`server_running`, root); drop seam; dropped trigger listed; `describe-object`
exempt; bench rule note; `BtRangeIter` +4 KiB per iterator accepted. Round 2 (blind delta, Opus): 0 blockers, 1 silent-damage major, 6 clarity majors, 11 minors, all
checked and applied in this revision. Silent damage: the eviction-flush trigger now writes the flag
synchronously like a failed sync (and gets a test). Clarity: sticky stage-1 knob also fails healer
attempts; seam names unified on the `_n` forms; restore uses `btheal_rt_register_flagged` and
`btheal_reserve`; entries bounded (`path[160]`, reserve sized from live count, realloc under the
write lock, init failure refuses startup); slot release replaced by a per-object waiter cap
(workers, not slots, are the limiting resource), eviction test added; NQL/text slot hand-off
moot. Minors: trigram-exists note, runtime enable on both returns, startup heal continues and
resets, name drift, `TestHookMessage` in both files, per-file damage attribution mechanism,
blocked check before the `!bt_cache` branch, root normalisation, bounded wait slices, test
accessor seam and hand-planted flag, cache-line note. Note: the process asks for another round
after a silent-damage major; the fix is the same mechanism round 1 and 2 already examined, so the
coordinator recommends skipping it; the human decides.
Still open: none.

## Plan

Execution rules: branch off `main` (done), tasks in order, build `SKIP_TESTS=1 ./build.sh`,
tests `./build/bin/shard-db-test run[-all]` (full suite `--jobs 8`), leave work uncommitted for
review, halt on a wrong plan assumption with `PLAN_NOTES.md`, stop and ask on an uncovered
decision. Test-first: each task adds its failing tests before the code. The executor runs the A/B
benches (user instruction 2026-12-22, overriding AGENTS.md's "user runs benches" for this plan series; `scripts/bench-ab.py`: `bench-single-write` indexed, `bench-bulk-insert`, `bench-btree`)
before and after and reports. ASan/TSan are run once at the end of the plan series (user decision).
Kill leaked `shard-db-test-server` processes before rebuilding (a running daemon makes the copy
into `build/bin` fail silently).

### Task 0 (diagnostic; halt on mismatch; record in `PLAN_NOTES.md`)

Confirm, in the merged tree, each fact the plan relies on:
a. Gate sites: the JSON dispatch (`dispatch_json_query`, locks taken at `took_wrlock`/`took_rdlock`
   with the bmfix post-lock gate right after), the text dispatch (the second bmfix gate), the NQL
   dispatch, and every join branch (all objects named, `join_lock_objs`). List every site that
   takes an object lock before the first gate point and where the dispatcher knows (`db_root`
   = effective root, `dir`, `object`).
b. The statement-timeout reply and thread-local request timeout (`g_request_timeout_ms`,
   `resolve_timeout_ms`, the `query_timeout` document at its site), and how a request with
   `timeout_ms` carries it, so the gate can subtract its wait.
c. `mode_is_write`/`mode_is_schema` membership and the exempt modes (put-file, delete-file,
   sequence, reindex, drop-object, create-object, restore; backup handled separately).
d. Which live-index acquire path every btree/trigram read/write goes through (`bt_acquire_impl`
   and the `init_temp` flag), that reindex/rebuild temp builders do not use it for live paths, and
   that `parallel_for` workers inside a reindex under `objlock_wrlock` can be told to bypass the
   blocked check (stage 2 uses a per-entry `rebuilding` flag the healer/reindex helper sets).
e. The existing `EUCLEAN` wrappers (`damage0` sample/compare) and iterator-open check from stage 1:
   the exact functions that become hook sites; `btree_sync_path_raw`'s `shard_fdatasync` failure
   site; `bt_extract_all`'s count-mismatch `EINVAL` site.
f. `cmd_reindex`'s per-object body (lock excluded): can the startup heal helper
   (`btheal_startup_heal` in stage 1, which calls `reindex_object_durable_checked_ex` under
   `objlock_wrlock`) be reused by the healer unchanged; where an operator `reindex` should clear a
   matching entry.
g. Every read decision point in `query.c` that picks a btree/trigram index (`field_has_index_type`,
   `field_index_type`, planner leaf selection, order_by cursor, aggregate/`group_by` iteration,
   `keys`/`fetch` ordering) and the existing "no index" branch each takes; the join and cursor
   error strings.
h. `bg_threads_start`/`bg_threads_stop` and the shutdown path in `cmd_server`/`shard_db_close`;
   how `warmup_thread`/auto threads bind `g_db`/`g_out`.
i. `shard_db_mark_clean_if_safe` is the only clean-stamp writer.
j. `cmd_drop_object`, `cmd_create_object`, `cmd_restore` (`/* COMMITTED */` point),
   `cmd_backup`: where each takes the object write lock and its success/failure returns; existing
   fault seams for drop/restore.
l. Callback nesting (review minor 6): the `damage0` wrappers compare a thread-local counter across
   user callbacks. Confirm whether any callback reads a different btree file (join lookups,
   `btree_walk_ordered_ranges`); if so, attribute damage per file (a thread-local current-path set by each public wrapper, read by the hook, since `bt_note_damage()`/`bt_page()` do not know the path) so an outer object is not quarantined for an inner file's damage.
m. `storage_recovery_index_diff`/`apply_index_diff` with btree/trigram specs dropped (stage 1)
   performs no live btree acquire or sync, so `marker_recovery_sweep_object` can run with the
   object QUARANTINED and `rebuilding == 0`; if it does acquire, set `rebuilding` around the sweep.
n. `bt_cache_evict_slot` -> `durability_flush_dirty` failure path (msync consumes the writeback
   error) and whether a fault seam exists; the hook site is the eviction flush failure on a live
   index path (fault site only, I/O-free hook, safe under `bt_cache_lock`).
o. Test control channel (`TestHookMessage` in `test_control.c`): fixed `{u32 kind, i32 phase,
   u64 a, u64 b}` with no strings. The new seams need strings (`dir`, `obj`, `path_substr`):
   specify the extension (a trailing fixed `char text[192]` field added to `TestHookMessage` in BOTH `test_control.c` and `src/test/fixtures.c`, changed together; seam selection by the existing kind/phase scheme, not a new kind per seam) and keep
   stage 1's db.env knobs `BTHEAL_TEST_FAIL_FLAG_WRITE=<errno>`/`BTHEAL_TEST_FAIL_HEAL=<errno>`
   (sticky errno) unchanged; the new counted runtime seams get distinct names
   (`btheal_test_fail_heal_n`, `btheal_test_fail_flag_write_n`). Add the missing drop fault seam
   (`drop_test_fail_next`) if Task 0 (j) finds none. `describe-object` (takes `objlock_rdlock`
   before the generic lock) is gate-exempt.
k. Existing tests that plant damaged `.idx`/`.tg` files or assert `EUCLEAN`/`EINVAL`
   (`test_btree_atomic_create`, `test_coverity_disk_corruption_btree`, `test_index_damage`,
   `test_failclosed_walkers`, `test_idx_err_text`, others by grep): which would now trigger
   quarantine (path under `<root>/<dir>/<obj>/indexes/<field>/<hhh>.idx|.tg` of a schema object)
   and whether an automatic heal changes what they assert. No assertion may be loosened; a case
   that needs it: stop and ask.

### Task 1: runtime state, gate, flag helpers (`btheal.c/h`), test first

Test `test-btheal-state` (in-process, restores process-wide state, calls `btheal_reset` between
parts): path shape rule rejects `/tmp/x/000.idx`, `.../f/001.bm`, `0g1.idx`, `1.idx`, `00A.idx`,
`<root>/d/o/foo/f/001.idx` and accepts `00a.idx`/`00f.tg` (hex shard ids); quarantine creates
`(d, o)` QUARANTINED, `btheal_path_blocked` true for `d/o` files, false for `d/p` and while the
entry's `rebuilding` is set; gate wait with a 50 ms budget returns `ETIMEDOUT` while QUARANTINED,
0 at once after `btheal_finish(..., ok)` or `ok == 0` (DEGRADED), wakes a blocked thread on finish,
returns `ESHUTDOWN` within 150 ms after `server_running = 0` + `btheal_shutdown_wake`; stale
generation updates are no-ops; `btheal_reserve` grows the table so a later quarantine of a new object succeeds; a healer attempt never starts while `flag_durable == 0`; `btheal_ensure_flag` writes the flag and
sets `flag_durable`, a second call does no I/O, with `btheal_test_fail_flag_write_n` it returns -1
and the entry is DEGRADED.

Behaviour (spec as rev 7 Task 2, with the cuts above):
- Table: array sized by `btheal_init` to (schema objects + 64) and grown by `btheal_reserve()` (sizes from the live object count at call time, so drop gives capacity back; called by `cmd_create_object` under the object write lock before the object is visible; failure fails the create with its existing out-of-memory error), so quarantine never allocates; growth is a `realloc` under the table write lock; a failed allocation in `btheal_init` refuses startup. Key `(dir, object)` where `dir` is the tenant directory name (for `btheal_replay_skip(eff_root, object)` it is the last path component of `eff_root`), fields `state`, `gen` (global counter, new on
  every insert), atomic `flag_durable`, atomic `rebuilding`, `next_attempt_ms`, `backoff_ms`,
  `fail_count`, `err`, `reason[96]`, `path` (bounded, `char path[160]` holding `<field>/<shard file>`, not `PATH_MAX`). One leaf mutex `g_btheal_mu` + condvar; every wake is
  a broadcast; `_Atomic int g_btheal_active` = entry count so the no-entry fast path is one relaxed
  load. Table reads (`btheal_path_blocked`, `btheal_object_state`) take a `pthread_rwlock` read
  lock (leaf lock; writers are rare); gate waiters use a separate mutex + condvar and a wake
  generation counter. No overflow mode: see the decision table.
- Path rule: shape check only (string work) in the hook; schema membership and shard-id bound are
  checked by the healer under the object write lock (it clears bogus entries).
- API: `btheal_init(root)` (called first in `shard_db_recover_before_stamp`; copies the root with a trailing slash and any `//` normalised, and the hook normalises paths the same way; hook path checks never read `g_db_root`), `btheal_runtime_enable()` (called on BOTH success returns of `shard_db_recover_before_stamp`, the clean-start early return included, before background threads start; until then the damage and blocked hooks are no-ops, so stage 1's startup behaviour is unchanged), runtime-only names that do not collide with stage 1: `btheal_rt_register_flagged(dir, obj)`, `btheal_rt_reset()` (stage 1's `btheal_reset` keeps clearing only the startup table; `shard_db_close` calls both),
  `btheal_object_state`, `btheal_path_blocked`, `btheal_quarantine_path` (I/O-free), `btheal_ensure_flag`,
  `btheal_gate_wait(dir, objs, n, budget_ms, &waited)` (waits in slices of at most 100 ms that re-check `server_running`, so a waiter arriving after `btheal_shutdown_wake` still exits), `btheal_finish(dir, obj, gen, ok)`
  (ok removes; not ok = DEGRADED + `fail_count++` + `next_attempt_ms = now + backoff_ms`, backoff
  doubles to 3600000), `btheal_clear_gen`, `btheal_clear` (unconditional, only for callers holding
  the object write lock that just replaced or rebuilt the instance), `btheal_snapshot`,
  `btheal_set_flag_durable(gen)`, `btheal_flush_flags`, `btheal_all_flags_durable`,
  `btheal_shutdown_wake`. Stage 1's startup table keeps its API; `btheal_replay_skip` also returns
  1 for a runtime entry with `flag_durable == 1`.
- Seams (TEST_BUILD ctl messages, inert unless armed): `btheal_test_quarantine(dir, obj)`,
  `btheal_test_hold(stage)` (healer parks at `before-flag`, `before-lock`, `after-lock`, released
  by ctl or shutdown), `btheal_test_fail_heal_n(n)`, `btheal_test_set_backoff_ms(ms)` (fixed,
  reschedules pending entries), `btheal_test_fail_flag_write_n(n[, path_substr])`,
  `btheal_test_set_gate_cap_ms(ms)`, `btheal_test_pending_markers(dir, obj)`,
  `dispatch_test_park(mode, dir, obj)` (parks a request after the gate and before its first object
  lock), `btheal_test_fail_sweep_n(n)`; in `btree.c` `btree_test_fail_sync(n, path_substr, err)`.

### Task 2: btree hooks, test first

Tests: `test-btheal-sync-failure` (daemon): `btree_test_fail_sync(1, "<obj>/indexes/", EIO)`; an
indexed insert errors; `BTHEAL-QUARANTINE ... fdatasync failed` is logged; the healer is held with `btheal_test_hold(after-lock)` so the assertions cannot race it: the flag file exists once the failing call has replied; then release; the heal completes; data and indexed `find` agree afterwards.
`test-btheal-read-damage`: clean stop; set the root internal page's leftmost-child pointer
(`next_leaf`) in one index shard to `0xFFFFFF00`; start (stage 1 verifies only marker-touched
shards, so none); an indexed `find` gets the existing index storage error (never a short result),
the object is quarantined, the heal runs, the same find is then complete; a cursor find ordered by
the field and an aggregate iterating the index each error and quarantine (the damage is re-applied for each sub-part: clean stop, re-corrupt, start; each assertion polls up to 30 s for the heal) (they return short results
without the stage-1 iterator check). `test-btheal-extract-mismatch`: clean stop; add 1 to a
shard's `entry_count`; start (marker-less, so not verified); a bulk insert taking the extract
branch fails once and quarantines ("extract walk mismatch"), after the heal the same bulk insert
succeeds. Each fails on base (no quarantine/no heal).

Behaviour:
- `btree.c`: `btree_set_live_hooks(blocked, damaged)`, registered by a constructor in `btheal.c`.
  `bt_acquire_impl`, for non-`init_temp` acquires and thread not suppressed: `blocked(path)` (checked before the `!bt_cache` fallback branch) ->
  `errno = EUCLEAN`, return -1 before touching the cache; this branch never calls `damaged`.
  `btree_set_fault_suppress(int)` thread-local (set by `btree_verify_file` and by the healer's
  own rebuild thread(s) via the `rebuilding` flag).
- `damaged(path, reason, err)` (I/O-free) is called at: the existing `damage0` wrappers' EUCLEAN
  point (`btree_search`, `btree_range_ex`, `btree_range_desc_ex`, `btree_guard_eq`,
  `btree_walk_all_values`, `btree_range_iter_next`) and stage 1's `btree_range_iter_open`
  check (the iterator stores its path; `BtRangeIter` gains `char path[PATH_MAX]`);
  `btree_insert`/`_batch`/`btree_delete` wrappers when the damage counter moved;
  `btree_sync_path_raw` only when `shard_fdatasync` itself failed (the flusher; peers do not); `bt_cache_evict_slot` when `durability_flush_dirty` fails on a live index path (the hook is I/O-free, safe under `bt_cache_lock`; the caller copies the path first and, after releasing `bt_cache_lock` and before returning from `bt_acquire_impl`'s LRU eviction or `bt_cache_drop_slot`, calls `btheal_ensure_flag(path)` exactly as for a failed sync);
  `bt_extract_all` count-mismatch/chain `EINVAL`. Never on `ENOMEM`, `ENOENT`, `EMSGSIZE`, or
  any acquire failure.
- A failed eviction flush: the same flag-before-return rule at its callers (above); test `test-btheal-evict-flush-failure` using a TEST_BUILD fault seam on `durability_flush_dirty` for live index paths (add one if Task 0 (n) finds none): the object is quarantined, the flag file exists once the failing call replied (healer held `after-lock`), then the heal completes.
- A failed sync: after `durability_epoch_sync_cb` returns and no btree lock is held,
  `btheal_ensure_flag(path)` before `btree_sync_path` returns its failure, so the flag is durable
  before the window can react.

### Task 3: healer thread, gate sites, post-lock re-check, lifecycle, test first

Tests (daemon; quarantine via `btheal_test_quarantine` unless stated):
`test-btheal-write-waits-during-heal` (healer held after lock; `insert` with `timeout_ms` 20000
gets no reply after 300 ms; release; it succeeds; `get` returns it);
`test-btheal-write-timeout-during-heal` (held 1 s; `timeout_ms` 200 -> `query_timeout`, key
missing, no active marker, retry succeeds); `test-btheal-gate-cap` (cap 300 ms, `TIMEOUT=0`,
`get` returns `query_timeout` in 300-1000 ms); `test-btheal-regate-after-lock` (healer held
`before-lock`, `dispatch_test_park` parks one `insert` after the gate; quarantine; release the
insert: it re-gates, no reply/marker, `get` missing; release the healer: heal runs, insert
succeeds; same with `add-index`; without the re-check the insert hits the blocked index and
replies "durability outcome pending"); `test-btheal-degraded-refuses` (`btheal_test_fail_heal_n(1)`;
`insert`/`update`/`delete`/`bulk-insert`/`bulk-update`/`bulk-delete`/`add-index`/`vacuum` and the
text-path `insert`/`bulk-insert` get the DEGRADED error; afterwards no active marker, segment
sizes and `count` unchanged; `get`, `put-file` succeed; `backup` is refused; with backoff 200 ms
the retry heals and writes resume); `test-btheal-heal-retry` (`fail_heal_n(2)`: two
`BTHEAL-REBUILD ... failed`, `index_heal_failures_total == 2`, then success, flag gone);
`test-btheal-sweep-fails` (`fail_sweep_n(1)`: the reindex is not run after a failed marker sweep,
flag stays; then it heals); `test-btheal-lifecycle` (a: drop + same-name create from DEGRADED
clears, writes succeed; b: create of the live name and `if_not_exists` leave the entry; c: a
failed drop leaves it; d: restore of a healthy flag-less backup clears; e: abandoned restore
leaves it; f: restore of a backup into which the test planted `.btheal-pending` by hand (backup refuses while an entry exists) registers QUARANTINED and heals; b, c, e fail if the
clear happens at command entry); `test-btheal-clean-stop-flag` (two quarantined objects: the
healer's flag pass writes both flags before an attempt; stop with a missing flag writes it, stamps
clean, next start heals before listen; stop with the flag write failing leaves no clean stamp and
logs `BTHEAL-SHUTDOWN`); `test-btheal-shutdown` (healer held with two gate waiters; `stop`;
waiters get the shutdown reply within 1 s; daemon exits within 10 s).

Behaviour (as rev 7 Task 4 with the cuts above):
- `btheal_thread`: binds `g_db = g_shard_db_instance`, `g_out` to `/dev/null`; waits on the
  condvar (100 ms slices re-checking `server_running`); each loop first runs a flag pass for every
  entry with `flag_durable == 0` (under `objlock_rdlock`, generation-checked; failure ->
  DEGRADED + backoff, `BTHEAL-FLAG` log), then for each due entry with `flag_durable == 1`: log `BTHEAL-QUARANTINE` once;
  DEGRADED -> QUARANTINED for the attempt; `objlock_wrlock`; re-snapshot (gone/gen changed ->
  unlock, continue); `load_schema` under the lock (missing object or shard id >= splits curve ->
  `btheal_clear_gen`, unlock, WARN); `marker_recovery_sweep_object` (failure = failed attempt, no
  reindex); set `rebuilding`; `reindex_object_durable_checked_ex` (as stage 1); clear
  `rebuilding`; on success remove the flag (a failed unlink/directory fsync = failed attempt, flag stays), `btheal_clear_gen`; unlock; log
  `BTHEAL-REBUILD ... rebuilt`, stats. Failure: `btheal_finish(gen, 0)`, `BTHEAL-REBUILD ...
  failed (errno=E); reads by scan, writes refused; retry in S s`. Never starts an attempt once
  `server_running == 0`. `bg_threads_start`/`_stop` start and join it (embedded mode too); a thread
  start failure is logged and objects stay QUARANTINED/DEGRADED until restart.
- Gate sites: before the first object lock in the JSON, NQL and text dispatch (join: every
  object). First entry saves `T0 = resolve_timeout_ms()` and `B = T0 ? min(T0, cap) : cap`
  (cap 30 s); total waited never exceeds `B`, including across re-gate loops; `ETIMEDOUT` -> the
  existing statement-timeout document; `ESHUTDOWN` -> `{"error":"server shutting down"}` (text
  `Error: server shutting down`); after waiting with `total_waited > 0` **and** `T0 > 0`, `g_request_timeout_ms = max(1, T0 - total_waited)` (with `T0 == 0`, `TIMEOUT=0` and no `timeout_ms`, nothing is set; test `test-btheal-gate-no-deadline`: `TIMEOUT=0`, a request that waited then succeeds). Waiters per object are capped at `max(1, WORKERS/2)` (a counter in the entry, decremented on every exit path of the wait); a request over the cap gets `query_timeout` immediately. Test `test-btheal-gate-waiters` (the test sets `WORKERS=8`: eight clients on a quarantined object, at most four wait, the rest get `query_timeout` at once, `stats` and a `get` on another object succeed meanwhile).
  Exempt modes as in the decision table.
- Post-lock re-check beside each bmfix post-lock gate, for `mode_is_write` modes (except
  put-file/delete-file/sequence) and `mode_is_schema` modes (except `backup`): QUARANTINED ->
  release locks as the bmfix branch does and re-gate; DEGRADED -> release and reply
  `{"error":"object writes paused: index rebuild failed and is retrying; retry later"}` (text
  `Error: ...`). Reads are not re-checked.
- Auto threads: auto-vacuum/auto-reshard skip an object with any btheal state before
  `objlock_wrlock` and re-check after it.
- Lifecycle (only on success paths, under the write lock the command already holds):
  `cmd_drop_object` and `cmd_create_object` `btheal_clear`; `cmd_restore` after `/* COMMITTED */`
  and its post-commit installs + invalidate: `btheal_clear`, then `btheal_rt_register_flagged(dir, obj)` if the
  restored tree has `.btheal-pending` (`cmd_restore` calls `btheal_reserve()` under its write lock before the COMMITTED point because `ensure_schema_conf_line` can add a new object; `btheal_ensure_flag` still writes the flag file when no entry can be inserted) (failure to make it durable: the reply names it, as the
  existing committed-but pattern); `cmd_backup`: if an entry exists, refuse with
  `{"error":"backup refused: index rebuild pending for this object; retry later"}` before copying.
- Clean shutdown: `shard_db_mark_clean_if_safe` calls `btheal_flush_flags()` and refuses the stamp
  (logging `BTHEAL-SHUTDOWN`) unless `btheal_all_flags_durable()`; `shard_db_close` calls
  `btheal_reset()` only after it. `bg_threads_stop` and the graceful shutdown path call
  `btheal_shutdown_wake()` before joining (not from the signal handler).
- Operator `reindex`: factor `cmd_reindex`'s inline per-object body (lock excluded) into
  `reindex_one_object_locked(eff_root, dir, obj, composites_only, &n, &skipped)` (identical bmfix
  handling; the caller holds `objlock_wrlock`). With an entry it sets `rebuilding` around the
  rebuild; on a full (not composites-only) success it removes `.btheal-pending` (a failed removal
  or directory fsync counts as a failed object, flag stays) and `btheal_clear`s the entry. The
  healer calls the same helper. Test `test-btheal-reindex-clears` (operator reindex of a
  quarantined object removes flag and entry; composites-only leaves both).
- `btheal_startup_heal` keeps going to the remaining objects after a failure and clears the startup table (`btheal_reset`) on every path, so a stale startup entry cannot make the runtime guard sweep skip btree edits after the object healed; its "cannot lock object" branch registers the object DEGRADED the same way; `btheal_rt_register_flagged` sets `flag_durable = 1` and the initial backoff. `btheal_init` clears any previous runtime table; `btheal_rt_reset` also turns the hooks off; `shard_db_close` calls `btheal_rt_reset` and `btheal_reset` after `shard_db_mark_clean_if_safe`; in-process `test-btheal-state` enables and disables the runtime itself.
- Startup heal failure (replaces stage 1's refusal): `btheal_startup_heal` leaves the flag, registers the object
  DEGRADED through the runtime table (`btheal_rt_register_flagged`), logs `BTHEAL-REBUILD ... failed;
  serving by scan, writes refused, retrying`, and startup continues; the healer retries after
  `btheal_runtime_enable()`. The sticky `BTHEAL_TEST_FAIL_HEAL` knob also fails every healer attempt (the healer checks the same flag as `btheal_startup_heal`), so the updated stage-1 test stays DEGRADED until the knob is removed and the daemon restarted. Stage 1's `test-btheal-rebuild-failure` is updated: a failed rebuild no
  longer refuses startup (the object is DEGRADED, `get` works, writes are refused); a flag that
  cannot be made durable still refuses (`test-btheal-flag-write-failure` unchanged).
- The healer is single-threaded and serial: one object's `objlock_wrlock` wait (a long scan, a
  vacuum) delays flags and heals of other objects; accepted and documented.

### Task 4: read fallback, test first

`test-btheal-read-fallback`: on a DEGRADED object, indexed `eq`, range and `contains` finds, an `order_by` find and an aggregate return
the same rows as before the damage and `explain` shows a scan; a direct `btree_search` on the live
shard (new TEST_BUILD ctl seam `btree_test_search_path(path)`) fails `EUCLEAN`; a join by the indexed field and a cursor find return
the existing error strings Task 0 (g) recorded. Gate at the choke points: `btree_idx_exists` in `index.c` returns 0 while `btheal_object_state` is non-zero (about 20 call sites in `query.c`, `query_aggregate.c`, `query_plan.c`, `query_join.c` call it directly and bypass `field_has_index_type`); `field_has_index_type` is gated for `IT_BTREE` and `IT_TRIGRAM` only (bitmap planning stays available; trigram availability comes only from this function); `field_index_type` has no "absent" value (it defaults to `IT_BTREE`), so Task 0 (g) audits its callers, and a gated object returns a value every caller maps to its existing no-index branch (add an explicit `IT_NONE` if an audit finds a caller that still takes the btree path). The test also covers `order_by` finds, an aggregate with `group_by` over the indexed field, `keys`/`fetch` ordering and a trigram `contains`.

### Task 5: audit, stats, docs, verification

- Audit per Task 0 (k); run those cases and record results.
- Stats (additive): `index_heal_active`, `index_heal_degraded`, `index_heal_quarantines_total`,
  `index_heals_total`/`index_heal_failures_total` (already exist from stage 1), gate waits and
  timeouts; docs: `docs/concepts/indexes.md` ("Damaged index files": runtime quarantine, gate,
  DEGRADED behaviour, backup refusal, residuals), `docs/concepts/concurrency.md` (leaf lock, gate
  before object locks), `error-codes.md` (new errors and `BTHEAL-*` log lines),
  `docs/query-protocol/diagnostics.md` (stats), changelog.
- Verification: happy-path sync-count tests unchanged (the existing sync-count guards), full suite
  `--jobs 8`, blind Opus diff review, A/B benches (no regression above noise; the only happy-path
  cost is one relaxed atomic load per acquire/dispatch/planner check; while any entry exists, every live btree acquire also takes the table read lock, which is cross-core cache-line traffic on all index I/O for the duration of a heal or DEGRADED period; accepted and documented). ASan/TSan at the end of
  the plan series.
