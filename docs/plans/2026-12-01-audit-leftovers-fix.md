# Audit leftovers: combined fix plan (2026-12-01, base `b385fbd` = main after PR #401)

Source ledger: `docs/plans/2026-11-30-audit-leftovers-verified.md` (every row verified against the
code). Branch: `fix/audit-leftovers`, off `main`. Execution mode: **uncommitted** for review.

## Brief

### Problem and root cause

Fourteen verified leftovers from the Phase 2/3 audit are still open. Two are silent damage:

1. **`cmd_drop_object` deletes before it records.** It `rmrf`s the tree, then rewrites `schema.conf`
   by `fopen`/`rename` with no lock and no checked publish; a failed rewrite is only logged, so the
   dead line survives into the next `create-object` of that name. The rewrite also races every other
   `schema.conf` writer (`create-object` appends with no lock, `ensure_schema_conf_line` and
   `update_schema_conf_splits_streams` take `flock` on the file that the rename then replaces, so a
   waiter holds a lock on a dead inode): a concurrent create/restore/reshard line can be lost.
2. **`restore --force` accepts a backup whose `splits`/`max_key` differ from the live line.** Shards
   are routed by `hash % splits`; the restored files under the unchanged line are unreachable or
   mis-routed.

The rest are wrong-reply and robustness bugs (single-write pending reply unreachable, ordered walk
returns a short page on a failed reopen, zeroed btree shard read as empty, CLI insert key, errno
text, planner estimate, tombstone location, add-token overwrite), documentation/test debt, two perf
minors, and one CI flake family (rebuild/reindex cases that never complete on loaded runners, now seen on
Linux ASan/TSan as well as macOS).

### Logical flow

1. One shared `schema.conf` editor (dedicated lock file, tmp + `durability_publish_replace`) becomes
   the only writer; create, drop, restore-install and reshard call it.
2. `cmd_drop_object`: journalled (D9): intent file, strip the line durably, move the tree to `.trash`, `rmrf`,
   remove the intent; startup replays any leftover intent, guarded by the tree's identity.
3. `cmd_restore`: geometry mismatch is refused even with `force`.
4. Single insert/update/delete reply "pending" only when their own marker was published (`out_published`),
   tested before `rc != 0`; drop is journalled (D9); add-token overwrite is persisted first and published
   by an atomic perm store (D10).
5. Smaller fixes, docs and tests as separate tasks (T4 to T13); CI flake family is a diagnostic
   task first (T14) because its cause is unproven.

### Decisions made

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| D1 | `restore` refuses a splits/`max_key`/streams mismatch **even with `force`** | rewrite the live line to the backup geometry after commit | A post-commit line rewrite is not covered by the restore rollback journal: a crash between commit and rewrite leaves data under the wrong geometry. Refusing is fail-closed; the operator can `drop-object` + `create-object` + restore. Breaking for callers that relied on `force` to change geometry | APPROVED 2026-12-01 |
| D2 | (superseded by D9) | | | |
| D3 | A failed reopen inside `btree_walk_ordered_ranges` after a release **fails the walk** (`-1`, errno kept) instead of retiring the cursor | keep today's documented "retire the cursor, return a short page" | A short page with no error is silent data loss for cursor pagination. The existing comment calls the retire behaviour a "documented contract", so this reverses a past choice | APPROVED 2026-12-01 |
| D4 | Zeroed/magic-0 btree shard: new shards are created as `<NNN>.idx.new`, initialised, fsynced and renamed into place, so a zero header can only mean damage and is `EINVAL` for readers too | keep "zero = absent" and rely on `reindex`; add a startup scan | Removes the ambiguity at its source instead of guessing. Larger change in `bt_open_file`/creation path and the O_DIRECT scanner | APPROVED 2026-12-01 |
| D5 | Pending reply only when **this write's own marker was published and not cleared**. New `out_published` result flag on the single-write opts (set from `published`/`windows[].published && !cleared`); `storage.c` tests it before `rc != 0` | reorder on `durability_pending` alone (rejected: review R1-M1 showed `bulk_commit_one_kf_window` sets the degraded flag on a *marker-gate* failure, i.e. a retained marker from a **different** write, where this write was never applied and a "do not retry" reply would make the client drop it) | Pending is only truthful when our own marker exists. The marker-gate case keeps `... failed` (safe to retry) | DEFAULT |
| D9 | Drop is journalled: intent file `.trash/<nonce>.drop` (written tmp+rename, fsynced, records the tree's `st_dev`/`st_ino`) → strip line → rename tree into `.trash/` → `rmrf` → unlink intent; startup replays any intent forward (idempotent strip; rename-or-rmrf **only if the tree's dev/ino still match the intent**; unlink). Round 2 B1: without the identity check a leftover intent would destroy a same-named object created later | strip-then-rename without a journal (R1-M4: a crash between them leaves a tree with `fields.conf` and no line, which makes `create-object` answer "already exists" forever); startup sweep of every line-less tree (rejected: would delete data on a damaged `schema.conf`) | Forward-replay matches how KFM2 recovery already works; a crash at any point either leaves the object whole or completes the drop | DEFAULT |
| D10 | `add-token` over a token that already exists in a **different scope** is refused ("token exists in another scope; remove it first") | rewrite the old scope's `tokens.conf` too | A cross-scope overwrite needs two file rewrites that cannot be atomic; refusing is fail-closed. Same-scope overwrite (perm change) is allowed. Breaking for callers that moved a token between scopes with add-token | APPROVED 2026-12-01 |
| D6 | errno text: ENOBUFS maps to the existing query-memory message; other errnos print `strerror` | keep one generic string | One helper used by the four `query.c` sites | DEFAULT |
| D7 | `card_est_leaf` returns "unknown" (planner falls back to table rows) when a walk errors | return the partial count | A partial count would under-estimate and pick a worse plan; unknown is the safe bound | DEFAULT |
| D8 | Perf minors (T12) are implemented but **not benchmarked here**; the user runs benches | skip them | They are correct changes with no behaviour change; measurement is the user's | DEFAULT |

### Blast radius

- `schema.conf` writers: `cmd_create_object`, `cmd_drop_object` (`query_schema.c`),
  `ensure_schema_conf_line` (`query_maint.c`), `update_schema_conf_splits_streams` (`query_find.c`,
  called from `objlock.c` rebuild commit). All move to the shared editor. Wire/on-disk format
  unchanged; new `schema.conf.lock` file and `.trash/` dir under `DB_ROOT` (ignored by older
  binaries; swept by this one).
- `restore --force` behaviour change is **breaking** (D1): document in `docs/query-protocol/schema-mutations.md`,
  `docs/operations/*` backup/restore pages, and the changelog.
- D3 changes cursor-walk errors for indexed find/count/exists callers of `btree_walk_ordered_ranges`
  (search for all callers; each must already handle `-1` from the first open pass).
- D4 changes the btree shard creation path (every writer of every index) and the O_DIRECT scanner;
  startup cleanup must remove stale `*.idx.new`.
- New files: `.trash/<nonce>.drop` intents, `schema.conf.lock` (add to `db_root_is_filesystem_empty`'s allowlist
  next to `.shard-db.lock`), `*.idx.new.<pid>.<n>` temps. `add-token` cross-scope overwrite is refused (D10, breaking).
- Error-string additions are additive.

### Test strategy

One line per behaviour; every test is written first and must fail on the base branch.

- Drop: forced `schema.conf` write failure leaves the tree intact and the object usable; crash after
  strip leaves no resurrectable line; concurrent create of another object while dropping keeps both lines.
- Restore: mismatch with `force` refused, live data untouched.
- Single write: fault-injected retained window returns the pending reply for insert, update, delete.
- Walk: injected reopen failure returns an error, not a short page.
- Btree: a zero-length/magic-0 shard that no writer is creating reports an error; concurrent first
  create still reads as absent.
- Others as listed per task.

### Out of scope

Engine chunk audit (window prepare/apply, index batch ingest, growth gates, `BULK_STAGE_UNGROWN`,
KFM2 replay, memory cap under load): separate plan and PR. Later mode slices.

### Review log

Round 1 (fresh reviewer, full): 0 blockers; 3 silent-damage majors, 5 clarity majors, 8 minors. All folded in:

| finding | resolution |
|---|---|
| M1 silent-damage: degraded flag also set on marker-gate failure (another write's marker) | D5 rewritten: `out_published` flag; marker-gate case keeps `... failed`; T4 test added. Verified in `bulk_commit_one_kf_window` |
| M2 silent-damage: add-token save rewrites only the new scope's file | D10 (NEEDS YOU): cross-scope overwrite refused; T10 persists a hypothetical state first |
| M3 clarity: T10 mechanism undecided/infeasible | superseded in round 2: atomic perm store, scope strings not rewritten; serialise-override for the save |
| M4 silent-damage: drop crash window leaves a line-less tree stuck | D9: intent journal + forward replay (`drop_recover_all`); T2 tests every crash point |
| M5 clarity: rename-to-trash failure | in-place `rmrf` fallback specified |
| M6 clarity: fsync work under `bt_cache_lock`, temp-name collisions | build outside the lock with unique temp, `link`+`unlink` publish, adopt on `EEXIST` |
| M7 clarity: mid-stream behaviour of walk `-1` | unterminated response convention specified; callers enumerated |
| M8 clarity: T1 types/root/tail/`fgets` | `SchemaConfOp`/`SchemaConfSpec`, explicit real root, caller-built tail, `getline` |
| m1, m2, m3, m4, m5, m6, m7, m8 | tmp sweep; lock-file switch in `schema_conf_line_present`; changelog note; error-codes text; delete count rule; `estimable=0` and `OP_IN`; `drop_recover_all` position and embedded; lsof for macOS |

Not verified by round 1: T9, T11, T12, T13, T15. A delta round (round 2) must cover the changed text
(D5, D9, D10, T1, T2, T4, T5, T6, T8, T10) and those unverified tasks.

## Plan

### Execution rules

`PLAN_NOTES.md` already exists at the repo root from earlier work: **append** a dated section for this plan; never overwrite it.

Branch `fix/audit-leftovers` off `main`. Tasks in order. Build `SKIP_TESTS=1 ./build.sh`; test
`./build/bin/shard-db-test run <case>`; full suite `./build/bin/shard-db-test run-all --jobs 8`, then
`rm -rf /tmp/shard-db-*`. Leave everything uncommitted. ASan+UBSan and TSan run once, after the last
task, per `AGENTS.md` (this diff touches locks and shared state: three runs each). Never run benches.
If a described symbol does not exist or behaves differently, write `PLAN_NOTES.md` and halt. If a
decision is not covered, stop and ask. Regression tests for bug fixes: temporarily revert the fix,
show the test failing for the expected reason, restore, show it passing; paste both outputs.

### T1 Shared `schema.conf` editor

Files: new `schema_conf_edit` helper in `config.c` (declared in `types.h`); call sites listed above.

- Interface:
  `int schema_conf_edit(const char *db_root, SchemaConfOp op, const char *dir, const char *object, const SchemaConfSpec *spec)`
  with `typedef enum { SCO_ADD_IF_ABSENT, SCO_REMOVE, SCO_UPDATE_SPLITS_STREAMS } SchemaConfOp;` and
  `typedef struct { int splits, max_key, streams; const char *tail; } SchemaConfSpec;` where `tail` is the
  caller-built trailing text (`:auto_key=...:layout=packed` for create, `:layout=packed` for restore
  install); for UPDATE, `splits`/`streams` are the new values (0 = keep) and `tail` is NULL (existing tokens are
  preserved). `db_root` is the **real DB root** passed explicitly (never derived from `g_db_root`), so embedded
  instances and test processes that repoint `g_db_root` stay correct; the tenant-path callers
  (`ensure_schema_conf_line`, `update_schema_conf_splits_streams`, and the objlock rollback) pass the real root = `dirname(tenant_root)` and `dir` = its last component; `cmd_drop_object`/`cmd_create_object` already receive the real root.
  Returns 0; -1 with errno on failure; **1 = change visible but the parent-dir sync failed** (`durability_publish_replace` > 0). Every caller treats 1 as failure except `SCO_REMOVE` in drop (T2), which keeps its intent and continues (round 2 M1). `cmd_create_object` on rc 1 (line visible, parent sync unconfirmed) proceeds as created and logs an error: unlinking `fields.conf` there would leave a stale line (round 3 M4). `SCO_UPDATE_SPLITS_STREAMS` on an absent line returns 0 and logs a warning (today's behaviour). `SCHEMA_CONF_TEST_FSYNC_FAIL_CALL` indexes the editor's own fsync calls; tests pin the call numbers.
- Read lines with `getline` (not a 512-byte `fgets`, which splits long lines); this is a deliberate fix, not
  a move. Sweep `schema.conf.tmp.*` in `drop_recover_all` (T2). `schema_conf_line_present` (`query_maint.c`) takes the
  shared lock on `schema.conf.lock` instead of `schema.conf`; if the lock file cannot be created (read-only root) it reads unlocked.
- Lock: `flock(LOCK_EX)` on a **dedicated** `$DB_ROOT/schema.conf.lock` (opened `O_CREAT|O_CLOEXEC`,
  never renamed), held across read → tmp write → publish. Never lock `schema.conf` itself (the rename
  replaces its inode).
- Publish: write `schema.conf.tmp.<pid>`, then `durability_publish_replace` exactly as
  `update_schema_conf_splits_streams` does today (return `>0` = visible but parent sync failed =
  failure). Keep the `SCHEMA_CONF_TEST_FSYNC_FAIL_CALL` test seam.
- Keep `update_schema_conf_splits_streams`'s trailing-token preservation (`auto_key=`, `layout=`) byte
  for byte; move it, do not rewrite it. `ADD_IF_ABSENT` appends via the same tmp+publish path (no
  `fopen("a")`), so create no longer bypasses the lock.
- Lock order: `objlock` (held by the caller) → `schema.conf.lock`; the editor never takes `objlock`.
- Tests first (`test-schema-conf-editor`): two threads alternate ADD/REMOVE on different objects for
  N iterations; the file always holds exactly the expected set; forced publish failure leaves the old
  file; trailing tokens survive UPDATE.

### T2 `cmd_drop_object` ordering (D2)

File: `query_schema.c`, `cmd_drop_object`; startup sweep in the same place that sweeps stale `*.new`/`*.old`.

- Journal (D9), in this order, under the caller's `objlock_wrlock`: (1) create `$DB_ROOT/.trash` (0700) and write
  `.trash/<nonce>.drop` via `<nonce>.drop.tmp` + `rename`, single line `v1 <st_dev> <st_ino> <fields_ino> <dir> <object> <trashname>\n`
  (from `stat(obj_dir)` and `stat(fields.conf)`); fsync file and dir, and fsync `DB_ROOT` when `.trash` was just created (failure → unlink the tmp, reply
  `{"error":"drop failed: cannot record intent"}`, nothing changed). (2) Invalidate caches (unchanged).
  (3) `schema_conf_edit(SCO_REMOVE)`; return 1 (visible, parent sync failed) keeps the intent and continues to step 4 (startup replay re-syncs);
  -1 → unlink the intent, reply
  `{"error":"drop failed: cannot update schema.conf"}`, tree untouched. (4) `rename(obj_dir,
  .trash/<dir>-<object>-<nonce>)`; if the rename fails (ENOSPC, EXDEV, EACCES) fall back to `rmrf(obj_dir)` in
  place and log; the line is already gone so this completes the drop. (5) `rmrf` the trash entry; (6) unlink the
  intent. Steps 4 to 6 failures after step 3 are logged and finished by startup replay; the reply is
  `dropped` once step 3 succeeded.
- Startup replay: new `drop_recover_all(db_root)` called after the single-instance `flock` and the layout gate and
  **before `shard_db_recover_before_stamp`** (so no KFM2 recovery runs on a doomed object), and from the embedded
  open path (`shard_db_open`) at the same relative position. `shard_db_open_internal` has already run at that point, so `LOG_*` is available (only `shard_db_layout_gate` precedes it). Intent format `v1 <dev> <ino> <fields_ino> <dir> <object> <trashname>\n`
  (the object dir's dev/ino plus the inode of its `fields.conf`; `fields_ino` is `0` when `fields.conf` is absent at step 1). **A match** is: dir dev/ino equal AND (`fields.conf` absent now OR its ino equals `fields_ino`), so a half-removed tree from an interrupted in-place `rmrf` still matches (round 4 M2). For each `.trash/*.drop`, **the identity
  decision gates every step** (round 3 B1):
  1. tree `<dir>/<object>` absent → `SCO_REMOVE` (idempotent), `rmrf` the trash entry, unlink the intent;
  2. tree present and matching → `SCO_REMOVE`, rename the tree to trash (in-place `rmrf`
     fallback), `rmrf` the trash entry, unlink the intent;
  3. tree present and its identity differs → it is a newer same-name object: **do not touch the line or the tree**, only
     `rmrf` the stale trash entry and unlink the intent.
  `SCO_REMOVE` on an absent `schema.conf` is success. `SCO_REMOVE` returning 1 proceeds; returning -1 retains the intent and refuses start with a named error
  (`docs/reference/error-codes.md`), since the line state is unknown. Validate `<trashname>` (no `/`, no `..`,
  prefix match to the object) before building any `rmrf` path. `*.drop.tmp` and `schema.conf.tmp.*` are deleted
  (a torn intent write never committed). A final `*.drop` that does not parse fails closed (named error); it
  can only be hand-damage because it is published by rename. Also `rmrf` any `.trash` entry that has no intent.
  Update the stale comment in `config.c` (`load_typed_schema`: "cmd_drop_object removes the tree before
  stripping the line").
- The `create-object` handler in `server.c` takes `objlock_wrlock` (new; it takes none today, only drop does), keyed like drop via `build_effective_root` for a tenant dir that may not exist yet; lock order `objlock` → `schema.conf.lock`. Under it, `cmd_create_object` removes any `.trash/*.drop` intent for its own name and fsyncs `.trash` before writing, so a stale intent can never act on a later object (round 4 m1). Test: leave an intent, create the same name, restart, the new object survives even when inode numbers coincide.
- Test seams (TEST_BUILD `db.env` knobs, existing knob pattern in `config.c`): `DROP_TEST_EXIT_AFTER_STEP=n` (daemon `_exit`s after drop step n) and `DROP_TEST_FAIL_STEP=n[,m...]` (each listed step returns failure). Tests (b), (c), (c2) use them. Add a test that removes `fields.conf` from a doomed tree before restart (M2), and a case that copies the intent aside before the same-name create and restores it before restart so replay case 3 (tree present, identity differs) is exercised. `-1` at step 3 followed by a failed intent unlink: log it and leave the intent; startup replay completes the drop.
- `.trash` is not a valid tenant name (`dir_name_ok` rejects a leading dot); `drop_recover_all` also ignores a
  hand-edited `dirs.conf` entry named `.trash`.
- Edge cases: `if_exists` path unchanged; a tree with no schema line drops cleanly (REMOVE of an absent line is
  success).
- Tests first: (a) `SCHEMA_CONF_TEST_FSYNC_FAIL_CALL` forces the strip to fail → object still readable;
  (b) park/kill the daemon after the intent write, after the strip, after the rename, and after the rmrf →
  restart each time: object absent, `.trash` empty, `create-object` of the same name succeeds with a fresh
  schema; (c) forced rename failure → in-place `rmrf`, drop reported done; (c2) **B1**: `DROP_TEST_FAIL_STEP` accepts a comma list; fail steps 4 and 6 (rename fails, in-place `rmrf` completes, the intent unlink fails) so the intent survives with the old tree gone, `create-object` the same name, restart: the new object, its **schema line** and
  its data all survive and the intent is gone;
  (c3) crash mid-intent-write leaves only a `*.drop.tmp` that startup deletes; (c4) forced `SCO_REMOVE` rc 1
  keeps the intent and the drop still completes; (d) concurrent `create-object` of
  another object during a drop keeps both lines.

### T3 `restore` geometry check (D1)

File: `query_maint.c`, `cmd_restore`, the `live.splits > 0 && (...) && !force` block.

- Remove `&& !force` from that condition; keep the message but drop "(use force=true to overwrite)"
  and say the object must be dropped and recreated.
- Edge: `live.splits == 0` (no live line) keeps today's behaviour (the line is installed from the
  backup after commit). Streams: refuse only when the backup's stream count is **greater** than the live line's (records carry their stream id; fewer is safe).
- Tests first: restore of a backup with a different `splits` and with `force:true` is refused and
  `get`/`count` on live data are unchanged; matching geometry with `force` still works.
- Docs: restore pages, `docs/reference/error-codes.md` (the "use force=true to overwrite" schema-mismatch
  text), and the changelog (breaking). The changelog also states that a backup taken before an auto-reshard
  widened the live splits cannot be restored (it never could be correctly under `force`).

### T4 Single-write pending reply (D5)

File: `storage.c`, the upsert/insert, update and delete tails (`single_write_error(... "upsert failed" /
"update failed" / "delete failed")` sites and the three `durability_pending` / `durability_degraded`
branches).

- Add `int *out_published` to **four** structs in `slotcask.h`: `SlotcaskUpsertOpts`, `SlotcaskDeleteOpts`,
  `SlotcaskBulkOpts`, `SlotcaskBulkDeleteOpts`, and copy it wherever `bopts.out_durability_degraded =
  opts->out_durability_degraded` is copied (`slotcask_upsert_with_hooks`, `slotcask_insert_with_hooks`,
  `slotcask_delete_with_hooks`). Zero it at entry. Single writes always run through
  `slotcask_bulk_mutation_transaction` → `bulk_commit_one_kf_window` (never `bulk_commit_chain_fold_member`,
  which serves the request-based bulk path). `published` is a local there and stays true after a successful
  replay, so set `*out_published = 1` only at the replay-failure tail where `published && rc != 0`. The
  marker-gate failure path (`kf_shard_marker_gate` != 0) must NOT set it. Add a test that a write that
  published and then replayed successfully replies normally.
- In `storage.c`, test `out_published` (the local `durability_pending`/`durability_degraded` is replaced or
  re-derived from it) before `rc != 0` in all three. Free the same resources as the existing pending branch.
- The wrappers map every nonzero bulk outcome, including the chain's retained `rc = -2`, to `-1`; that is why
  the CAS `rc == -2` branch is unaffected today. Pin it with a test, do not rely on it silently.
- `update_count`/`update_counts`: delete's `rc == 0` path keeps its existing count update; the pending path
  (`rc != 0`, published) does not touch counts (kf headers are the source of truth).
- Tests first: retained-window fault hook (fixture in `test_bulk_update_faults.c`) for single insert, update
  and delete: pending reply. **Marker-gate case** (plant a retained marker for another key on the same kf
  shard that replay cannot clear): reply is `... failed`, not pending, and a retry succeeds after the marker
  clears. Plain I/O failure before the marker still replies `... failed`.

### T5 Ordered-walk reopen failure (D3)

File: `btree.c`, `btree_walk_ordered_ranges` reopen branch (`if (!reopening) {...} resume[s].done = 1; continue;`).

- Make the reopen failure identical to the first-pass failure (`walk_rc = -1`, `errno` preserved,
  break). Update the comment that calls retire a contract; update the AGENTS.md concurrency bullet
  ("a failed reopen clears the buffered head and retires that cursor") and `docs/concepts/concurrency.md`.
- Client-visible behaviour: a reopen failure happens after rows were streamed (cursor-find, order-index and
  composite-prefix callers in `query.c`). There the `-1` becomes `predicate_error` and the response ends
  **unterminated** (no error object), the repo's existing mid-stream failure convention (as in the
  `QUERY_BUFFER_MB` paragraph of AGENTS.md). Do not invent a new framing. Callers that have not yet written
  output reply `{"error":"..."}` via the T7 text helper. Enumerate every caller in `PLAN_NOTES.md` with which
  of the two it gets.
- On abort the walk must leave `resume[]`, `h.released` and iterators consistent: the existing cleanup after
  the loop closes every open iterator; add no new early return that skips it.
- T5 defines `idx_err_text` (see T7) in `query.c`; T7 only reuses it at the four sites. Callers also exist in `query_aggregate.c` (top-N) and
  `query_plan.c`; for top-N the reply is a normal `{"error":...}`, not unterminated.
- `src/test/cases/test_ordered_walk_ordered_ranges.c` ("failed reopen retirement") asserts the old contract and
  is **rewritten** to the new one (not extended).
- Tests first: an injected open failure on the second pass; assert the walk returns -1 with errno set, and at protocol level that the response is unterminated
  after the delivered rows (not a short page presented as success).

### T6 Zeroed btree shard (D4)

Files: `btree.c` (`bt_open_file`, creation path, startup sweep), `io_direct.c` (`magic == 0` stop,
`size == 0` early return).

- Writers call `bt_open_file(path, 1, ...)` under the global `bt_cache_lock`, so the new fsync work must NOT
  run under it. Build outside the lock **on the cache-miss path only** (unlock, create, relock; no extra
  syscall on a cache hit). **After relocking, `bt_cache_probe` again** (the reader branch's `refound` pattern): if the path is now cached, **unlock `bt_cache_lock` first** (the label re-locks it), then `goto retry_bt_acquire` (nothing to dispose: the helper only created a file, which stays); otherwise use the fresh slot. The pre-unlock `slot`/`found` are stale (round 4 M1). Test: N threads doing a first writer-acquire of an existing but uncached shard, afterwards exactly one cache entry for the path, serialised writers, and (via a test counter) no temp creation or fsync for the existing shard: a helper `bt_create_shard_file(path)` that first `stat`s the path and **returns at once if it exists (any size; a size-0 or magic-0 file then gets `EINVAL` from `bt_open_file`)**, so the common cold-existing-shard miss does no temp or fsync work, then `mkdirp`s the parent like `bt_open_file` does, and writes a **unique** temp `<NNN>.idx.new.<pid>.<counter>`
  (`ftruncate`, `bt_init_file`, `msync`, `fsync`), then publishes with `link(temp, path)` + `unlink(temp)`
  (portable to macOS, unlike `RENAME_NOREPLACE`); `EEXIST` means another creator won: adopt theirs and unlink
  the temp. If `link` is unsupported (`EPERM`/`ENOTSUP`/`EXDEV`) fall back to `access()`-then-`rename` and adopt
  on a lost race. Parent-dir fsync after the table lock is released. The in-lock `bt_open_file` then only ever sees a
  fully initialised file for a fresh create.
- Two callers rely on the writer-side init of a zero-length file: `bt_rebuild_temp_path` (`mkstemp`) feeds
  `btree_bulk_build_locked` and `bt_stream_build_open`, which call `bt_acquire(tmp_path, 1)`. Keep an explicit
  private-temp mode: `bt_acquire_init_temp(path)` (or an `init_temp` flag on the internal open) that performs the
  `ftruncate` + `bt_init_file` and is called only from those two functions. It is unreachable for ordinary shard
  paths. Writers on an **absent** shard (insert, delete, update alike, all of which materialise an empty file
  today) run the creation helper on every writer cache miss, so behaviour for them is unchanged apart from the
  file now being initialised atomically. Update the O_CREAT comments in `index.c` and `query_bulk.c`.
- After the helper, ordinary `bt_open_file` no longer creates (`O_CREAT` and the writer-side `ftruncate`/`bt_init_file`
  for a size-0 file are removed): a **writer** on an existing size-0 or magic-0 file also gets `EINVAL` (no
  silent re-init that hides damage). A reader on size 0 or magic 0 returns `EINVAL` with a log line, same as a foreign magic;
  `io_direct.c`'s `magic == 0` stop and `file_size == 0` early return become errors the same way.
- Startup: remove `*.idx.new*` under every `indexes/` tree (and in the embedded open path).
- Writer callers to enumerate: `btree_insert_locked`, `btree_insert_batch_locked`, `btree_delete_locked`, `btree_sync_path_raw` (materialises an empty shard today; with the helper it gets an initialised one) and the two temp callers. The `bt_acquire_impl` stale-inode reopen branch calls `bt_open_file(path, writer, ...)` directly: with `O_CREAT` removed a writer there on an unlinked path gets `ENOENT` (intended: the helper handles absent paths on the miss path, so state this and test it).
  `test_failclosed_walkers.c` (zero-size and magic-0 fixtures) asserts the old "reads as absent" contract and is **rewritten**. Confirm `.rebuild-XXXXXX` leftovers are swept (add to the startup sweep if not).
- Task 0 (diagnostic): enumerate every `bt_acquire(path, 1)`/`bt_open_file(path, 1)` caller; each must be either
  an ordinary shard path or one of the two private-temp callers above. List the creators that hold no
  table lock (rebuild, reindex, publish) and confirm they use their own temp names. If any caller relies on
  opening an existing 0-size file, or `reindex` cannot repair a magic-0 shard, write `PLAN_NOTES.md` and halt.
- Edge: valid shards from earlier binaries are unaffected. Crash-leftover zero-size or magic-0 shards written
  by older binaries read as absent today and become `EINVAL` for readers and writers until `reindex` repairs
  them: say so in the changelog.
- Tests first: zero-length and magic-0 shard injected by the test → `find` errors (not empty); concurrent
  first-insert while a reader runs never errors; two concurrent creators of the same shard both succeed.

### T7 errno text (D6)

File: `query.c`, the four `index storage error` sites (count, three indexed-find sites; the string wraps
across two source lines, grep `index storage`).

- (Defined in T5.) `const char *idx_err_text(int e)` (use `strerror_r` into a thread-local buffer; it is called from many query threads) (non-static, declared in `query_internal.h`, because `query_aggregate.c` and `query_plan.c` use it too): `ENOBUFS` → "query memory buffer exceeded; narrow the
  query or raise QUERY_BUFFER_MB", else `strerror(e)`. Preserve the existing prefixes.
- Test first: a query that exhausts the buffer in the indexed path returns the memory message.
  Docs: `docs/reference/error-codes.md`.

### T8 Planner estimate on walk error (D7)

File: `query_plan.c`, `card_est_leaf`.

- Record the first non-zero `btree_idx_walk_ordered` return across every walk in the function (the
  `OP_IN` loop makes several; capture at all eight `btree_idx_walk_ordered` call sites in the function); a
  callback stop at `cap` returns 0 and is not an error. On error set `CardEst.estimable = 0` (the existing
  "unknown" marker). The planner consumer (`query_plan.c`, the `!estimable` handling) already treats it as
  unknown. The two **explain** emitters print `est.k` raw: `cmd_explain` in `query_plan.c` and the second
  `"role":"seed"` emitter in `query.c`; in **only the walk-error case** both print the table-row estimate.
  Existing `!estimable` output for unestimable operators is unchanged. Never drop the error silently.
- Test first: injected walk failure makes `explain` report the table-row estimate, not a partial one.

### T9 Reservation tombstone keeps the location

File: `slotcask.c`, `kf_write_tombstone_at_slot` and its caller `bulk_tombstone_abandoned_locked`.

- When `prior_flag == 2` and the hash matches (reused own tombstone), do not zero
  `stream_id/file_id/offset`. Fresh (`prior_flag == 0`) slots keep zero. Counter booking unchanged.
- The location kept is the pre-existing tombstone's own, and `slotcask_pool_rebuild_worker` re-validates
  `flag==2` and the hash at that location before pooling, so a stale pointer is rejected (verified round 2).
- Test first: reuse a tombstone, abandon the reservation, restart, `vacuum-check`/free-pool counters
  show the dead segment slot is re-pooled without a vacuum.

### T10 add-token overwrite

File: `server.c`, the add-token handler and `token_set_add_full`.

- `token_set_add_full` gains a mode: `TOKEN_ADD_LOAD` keeps today's overwrite semantics (last-loaded scope and
  perm together; `load_one_tokens_file` uses it, so a duplicate across hand-edited files cannot mix the first
  scope with a later perm: round 3 M1) and `TOKEN_ADD_PERM_ONLY` is used only by the same-scope add-token
  handler. The remove-token rollback re-add and the restore-tokens loop are fresh inserts and use `TOKEN_ADD_LOAD`. The handler detects a cross-scope overwrite by comparing the slot's scope strings under `g_token_lock` after `token_find_slot`. Add a loader test with the same token in two scope files.
- Cross-scope overwrite is refused (D10), so a same-scope overwrite changes only the perm byte
  (`g_token_perm[slot]`, one `uint8_t`). Do not rewrite the scope strings on overwrite (drop the in-place
  `strncpy`). Store perm with `__atomic_store_n(..., __ATOMIC_RELEASE)` and load it with `__ATOMIC_ACQUIRE` in
  every reader: `is_token_valid`, `is_authorized`, `save_token_line`, the `save_tokens_conf_full` loop, the
  remove-token slot walk and the list-tokens loop (grep the array to confirm none is missed). No seqlock.
- Persistence: give `save_tokens_conf_full` an optional `const TokenOverride *` (`{ int slot; uint8_t perm; }`)
  applied while serialising **that slot's scope file** (same scope, so one file), so the hypothetical state is
  written first. Only after the save succeeds is perm stored in memory. A failed save leaves memory untouched
  (the existing `!existed` rollback stays).
- Tests first: forced save failure leaves the old perm effective after the call and after restart;
  cross-scope overwrite refused; TSan case with concurrent `auth` readers during same-scope overwrites (and the
  final 3x TSan gate).

### T11 CLI insert key

File: `src/cli/main.c` single-insert form (`"data":{` in the request builder).

- Task 0 (diagnostic): send the current request to a daemon and record the reply. If the server
  accepts `data` for `insert`, record why and still align the CLI to the documented `value`; if it
  rejects or stores an empty record, that is the bug. Fix the key to `"value"`.
- Confirmed in review: the server's `insert` reads `"value"` (error "Missing value"); the CLI sends `"data"`.
- Test: extract the insert request builder into `src/cli/req.c` (`cli_build_insert_request(...)`, no ncurses),
  move `cli_json_key`, `SB_APPEND` and `xrealloc_or_free` (currently in `main.c`/`cli.h`) into `req.c`/a small header it owns, compile `req.c` into `shard-db-test` via `build.sh` with `-Isrc/cli` (it must not include `types.h`), also add `src/cli/req.c` to the `shard-cli` link line, and escape field **names** as well as values, and have the test call the builder and post its output to a
  daemon; it fails on the base branch because the builder emits `"data"`. Note in the hand-back that the TUI
  itself was exercised by hand (list exactly what was typed). Also add a case with a field value containing a quote and a backslash: the builder must JSON-escape field values (today it does not) and the daemon must store the exact value.

### T12 Perf minors (D8)

- `slotcask.c` `kfcache_sync_slots_locked_impl`: when `header_changed`, sync page 0 (header) plus `[lo, hi]`
  of the touched slots instead of `[0, hi]`. **Audit first**: list every `kfcache_sync_slots_locked(...,
  header_changed=1)` caller and confirm each passes every slot it wrote in `slots[]`; if any does not, write
  `PLAN_NOTES.md` and skip this sub-task (dropping the pages below `lo` would silently lose durability). When
  the slots are not on page 0 this issues two `msync`s: the test therefore asserts **bytes synced** (add a
  test counter of synced bytes), not call count; `test-win-sync-count-matrix` is not the oracle for this.
- `compact_one_stream`: `varlen_compact_cb` acquires the kf handle per record, and
  `compact_migrate_records_varlen` tracks only `kf_failed`, so add a per-donor shard bitmap (set in the callback
  via ctx) and pass it out; replace `compact_sync_all_kf` per donor with a sync of only those shards. Keep the
  `SHARD_TEST_BMFIX_COMPACT_KFSYNC` fault hook firing inside the narrowed sync.
- Existing durability/compaction suites must stay green. No benchmarks run here.

### T13 Test gaps

Definitions: `docs/plans/2026-11-25-audit-storage-k-reentry.md` (AUD-BULK-DEFER-CONT, AUD-QRY-11),
`docs/plans/2026-11-19-audit-index.md` (AUD-HARN-3).

- AUD-HARN-3 **diagnostic first**: the oracle already has `aud_model_resolve_all_pending`
  (`src/test/audit/audit_common.h`) and `test_audit_oracle_strictness.c`. Establish whether an
  unacknowledged-but-applied write is already classified as allowed. If yes: no test, mark the item fixed in
  the audit index (T16). If no: add the case to `test_audit_oracle_strictness.c`.
- AUD-QRY-11: the gap is the **deferred** `bulk_finalize_one_kf_window` retry (not the legacy window path).
  Use `test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, ...)` as `test_bulk_update_faults.c` does; assert
  the insert commit is booked once (kf header `total` equals the live count after the retry and after restart).
- AUD-BULK-DEFER-CONT: per the source doc, a bulk request with a duplicate key spanning a window boundary plus
  a K fault on the first window. Drive it through the **TCP bulk-insert path** with an array of `{key,value}` containing a repeated key (the direct `slotcask_bulk_upsert_in_kfshard` call bypasses request-level dedupe, which is what is under test). Force the boundary with more same-kf-shard keys than one window; copy `win_same_shard_keys` from `test_durability_ordering.c` (it is `static` there). Arm the K fault **sticky** until disarm, as `test_bulk_update_faults.c` does with `test_env_ctl_set_fail_phase(env, PHASE_K, 4, 1)`; a non-sticky `nth=1` fault is cleared by the single retry and leaves no retained marker. Assert last-wins value, exact count, no duplicates
  after restart. No bulk-delete variant.
- New cases go in new `test_*.c` files registered in `build.sh`. Each is shown red against a deliberately
  broken variant (mutate, show red, restore).

### T14 Rebuild/reindex CI flake family (diagnostic first)

Evidence: `test-rebuild-txn-*` "rebuild reaches the pause" (60 s `wait_for_path`) on ASan since 11-28
on main and other branches; TSan `test-rebuild-validation` hit the 1200 s watchdog in
`wait_daemon_ready`; TSan `test-bmfix-test-knobs-independent` #49 got no reindex reply for 313 s;
macOS `test-rebuild-recovery`/`test-rebuild-validation` hang. Passes alone, locally.

- Task 0: add evidence only (no behaviour change): on every pause-miss and `wait_daemon_ready`
  timeout print the listening PID(s) on the saved port (Linux: `/proc/net/tcp` or `ss -ltnp`; macOS:
  `lsof -nP -iTCP:<port> -sTCP:LISTEN`), whether the
  daemon we started is alive, and the tail of its log. Hypothesis to confirm or kill: the restart
  reuses a saved port that a parallel case has taken in the window between stop and restart, so the
  readiness probe and the request hit the wrong daemon.
- Then fix per the evidence (for the hypothesis: bind-retry/reserve the port for the test's
  lifetime, or restart on a fresh port and pass it through). If the evidence does not support the
  hypothesis, `PLAN_NOTES.md` and stop for the human.
- Do not mark it fixed on a green rerun; require the cause demonstrated from the added evidence.

### T15 Error-code docs

- Match rule (script and ledger scan identical): for each `{\"error\":\"<text>` literal in `src/db/*.c`, take
  the text up to the first `%` or closing quote; it is documented iff that prefix (trimmed, **non-empty**; literals that start with `%` are listed separately
  and need a manual doc line) appears as a substring in `docs/reference/error-codes.md`. Messages split across source lines are joined before
  matching. Round 3 measured about 299 distinct prefixes, roughly 223 undocumented: this is a large doc task. Regenerate the list with that rule and
  add each missing string to `docs/reference/error-codes.md` with cause and remedy, grouped by mode.
- Create `scripts/` and add `scripts/check-error-docs.sh` that fails when a string is missing; wire it into `build.sh` as an
  opt-in (`CHECK_DOCS=1`), not a CI gate.

### T16 Index and docs sync

- Update `docs/plans/2026-11-19-audit-index.md`: mark every row verified fixed in the ledger, mark these
  tasks, and add the T14 family as one entry.
- Changelog entries for D1 (breaking), D3, D4, D9 (new `.trash/*.drop`), D10 (breaking), T4, T6 crash-leftover
  note, T7.
- AGENTS.md: the walk-reopen sentence (T5) and the new `.trash`/`schema.conf.lock` files in the
  configuration list.

### Definition of done

Full suite fresh and green (`--jobs 8`); ASan+UBSan 3x and TSan 3x clean after the last task; no new
warnings; no leftover debug output; docs in the same diff; diff limited to the tasks above.

Round 2 (fresh delta reviewer): 1 blocker, 8 majors, 6 minors. All folded in:

| finding | resolution |
|---|---|
| B1 silent-damage: leftover drop intent replays onto a newly re-created same-name object | intent records `st_dev`/`st_ino`; replay acts only on a match; test c2 |
| M1 silent-damage: `SCO_REMOVE` publish rc>0 treated as failure, unlinks the intent | editor returns 1 = visible-not-durable; drop keeps the intent and continues; test c4 |
| M2 torn intent write refuses start | tmp+rename; `*.drop.tmp` deleted; format specified; test c3 |
| M3 seqlock is TSan-red and needless | atomic perm store; scope strings untouched; `TokenOverride` defined |
| M4 `out_published` plumbing wrong | four structs, three copy sites, set at the replay-failure tail only; single writes use `bulk_commit_one_kf_window` only |
| M5 silent-damage risk: narrower msync | audit of callers with a skip condition; bytes-synced test |
| M6 `compact_sync_all_kf` premise false | per-donor shard bitmap through ctx; fault hook kept |
| M7 T8 consumers wrong | two explain emitters named; only the error case shows table rows; 8 walk sites |
| M8 T6 gaps | miss-path only, `mkdirp`, `link` fallback, writer on zero file is `EINVAL`, changelog note |
| M9 T11/T13/T15 vacuous or vague | request builder extracted and tested; T13 cases specified; T15 match rule fixed |
| m1 to m6 | T7 before T5, test rewrite, `drop_recover_all` position and allowlist, streams direction, docs drift, T9 note |

Round 3 (delta) covers: D9/T2 identity guard and rc-1 handling, T1 return codes, T4 plumbing, T6 changes,
T8, T10, T11 builder, T12, T13, T15.

Round 3 (fresh delta reviewer): 2 blockers, 4 majors, 8 minors. All folded in:

| finding | resolution |
|---|---|
| B1 silent-damage: replay strips the line before the identity guard | identity decision now gates strip, rename and rmrf; three-case table; c2 asserts the new line survives; rc handling on replay |
| B2 clarity: T6 breaks the two private-temp callers | explicit `bt_acquire_init_temp` for `bt_rebuild_temp_path` callers; writer-on-absent behaviour specified |
| M1 silent-damage: loader would mix first scope with last perm | `TOKEN_ADD_LOAD` keeps overwrite semantics; perm-only mode for the handler; loader test |
| M2 T13 mismatched with code | HARN-3 diagnostic first; QRY-11 and DEFER-CONT rewritten to the source docs |
| M3 execution order | helper defined in T5, reused by T7 |
| M4 create-object rc 1 | proceeds and logs; fields.conf not unlinked |
| minors 1-8 | fields.conf inode added to identity; trashname validation; stale comment; root derivation; lock-file fallback; `cli_json_key` move and escape test; T15 empty-prefix rule |

Round 4 (last permitted) covers the round-3 changes.

Round 4 (fresh delta reviewer, last permitted): 0 blockers, 2 silent-damage majors, 3 clarity majors, 10 minors. **Not converged by the rule** (the cap is 4 rounds), so this is escalated to the human. The fixes were mechanical and are applied in place:

| finding | resolution |
|---|---|
| M1 silent-damage: writer cache-miss path used stale `slot`/`found` after relock | re-probe after relock, `goto retry_bt_acquire` if cached; N-thread test |
| M2 silent-damage: identity guard rejected a half-removed tree (permanent startup refusal) | match = dir dev/ino equal AND (`fields.conf` absent OR ino equal); `fields_ino=0` when absent; test |
| M3 `idx_err_text` was static | non-static, `query_internal.h` |
| M4 crash/fault seams unnamed | `DROP_TEST_EXIT_AFTER_STEP`, `DROP_TEST_FAIL_STEP` knobs |
| M5 T13 fixtures | TCP bulk path, copied fixture, sticky K fault |
| minors 1-10 | create removes a stale intent; fsync `DB_ROOT`; wording; absent `schema.conf`; `btree_sync_path_raw`; stale-inode branch; rewritten test; token modes; `shard-cli` link; `PLAN_NOTES.md` append |

The human may request a further round on these changes.

Round 5 (fresh delta reviewer, requested by the human): **converged** (0 blockers, 0 silent-damage majors); 4 clarity majors and 5 minors fixed in place without another round (they change no behaviour beyond the stated lock): `create-object` takes `objlock_wrlock` (new, order objlock then `schema.conf.lock`); unlock before `goto retry_bt_acquire`; `bt_create_shard_file` exists-fast-path; `DROP_TEST_FAIL_STEP` takes a list (c2 fails steps 4 and 6); identity-guard test via a copied-aside intent; fsync `.trash` after create removes an intent; step-3 -1 with failed unlink; `req.c` takes `SB_APPEND`/`xrealloc_or_free`; `strerror_r`.

Human approvals (2026-12-01): D1 (keep `force`, never override geometry), D3, D4, D10 approved as written. Execution approval and executor not yet given.
