# Bulk writes honour the request timeout before they start writing

## Brief

**Problem and root cause.** A bulk write that runs out of time still writes everything.
Insert/update check the deadline only while parsing; criteria update/delete check it only
while matching; delete by key list never checks it. Each chunk of a criteria update creates
its own deadline that nothing reads, so `bulk.md`'s "applies to ... each chunk separately"
is not true.

**Rule after this change.** Each bulk request has one deadline, checked once more
immediately before its first write. Expired: `{"error":"query_timeout"}`, nothing written.
Not expired: the request runs to completion and returns its normal reply, however long
that takes. A request with nothing to write replies normally. "Nothing written" means no
records or index entries; `auto_key: seq(...)` numbers may be skipped.

**Flow**

    parse / match  -->  build values, indexes, estimate  -->  [deadline gate]  -->  write all chunks
      (checked, as today)                                        (new)              (never aborted)

**Decisions**

| Decision | Alternative | Why | Tag |
|---|---|---|---|
| Writes obey the timeout, up to the first write | Timeouts for reads only | Agreed with the user | DEFAULT |
| A server with `TIMEOUT` set can now refuse large bulk writes it used to complete | Apply only to per-request `timeout_ms` | One meaning for both settings; `TIMEOUT` defaults to 0. `timeout_ms: 0` means "use `TIMEOUT`", so JSON callers can only raise `timeout_ms`; the text protocol has no override and can only raise `TIMEOUT` or split the load | NEEDS YOU |
| One gate before the write; no new checks while building values | Also check every 1024 rows while building | The gate alone gives the guarantee. Earlier checks only save CPU and add a partial-build failure path | DEFAULT |
| Once the first chunk passes, later chunks are never gated | Check between chunks | Stopping there leaves part of the request written | DEFAULT |

**Blast radius.** No wire or disk format change. Behaviour change: the new refusal above.
Internal signatures: `typed_bulk_update_matched` (one caller in `query_bulk.c`, three calls in
`test_typed_bulk_update.c`), `bulk_delete_chunks` (two callers).

**Tests.** A test-only switch makes the gate see an expired deadline, so nothing sleeps.
Nothing written for insert (JSON and CSV, with indexes), update by records, update and
delete by criteria, delete by keys; a later chunk is not gated; dry runs unaffected.

**Out of scope.** Single-record writes; dry runs; waits on writer gates inside the engine
(they happen after the gate); stopping preparation early; time spent waiting for an object
lock before the command starts; reading a source file (the clock starts after it).

**Review log.** Round 1 (Opus, blind): 0 blockers, 0 silent-damage majors, 1 clarity major
(the decision row omitted that there is no opt-out) and 9 minors (wording, tests, docs). All
fixed in place; no behaviour changed. Converged.

Diff review (Opus, blind): no blockers or majors, 6 minors, all fixed. After the fixes: full
suite, ASan+UBSan and TSan passed once each with no failures.

## Plan

Branch `fix/bulk-write-timeout` off `main`. Build: `SKIP_TESTS=1 ./build.sh`. Tests:
`./build/bin/shard-db-test run-all --jobs 8`, then remove `/tmp/shard-db-*`. Leave the work
uncommitted. Before any push: one ASan+UBSan and one TSan full run, as in `AGENTS.md`.
If an assumption here is wrong, write `PLAN_NOTES.md` and stop; if a decision
is not covered, ask.

### Task 1: shared helper and test switch

- Move `bulk_expired` (`typed_bulk_insert.c`) to `types.h` as
  `static inline int query_deadline_passed(const QueryDeadline *)`, same expression, and
  update its callers.
- `shard_test_ctl.h`: add `_Atomic int g_shard_test_bulk_gate_expire`, cleared by
  `shard_test_ctl_reset`. The write gates (not the parse checks) treat a deadline as expired
  when it is set **and** `timeout_ms != 0`. Put this in one gate helper,
  `bulk_write_gate_expired(const QueryDeadline *)`, returning 0 for NULL: declared in
  `typed_bulk_insert.h`, defined in `typed_bulk_insert.c`, reading the switch under
  `#ifdef TEST_BUILD` (it must compile without it). Define the variable beside
  `g_shard_test_bulk_worker_expire`.

### Task 2: tests first

New `src/test/cases/test_bulk_write_timeout.c`, embedded API, every request with
`"timeout_ms":60000`, object with a btree and a bitmap index:

- `insert_json`, `insert_csv`: switch on, `query_timeout`, count 0, indexed count 0.
- `update_records`: reply `query_timeout`, values unchanged.
- `update_criteria`: reply is exactly `{"error":"query_timeout"}`, values unchanged.
- `update_criteria_later_chunk`: budget small enough for two or more chunks; the
  `shard_db_test_set_bulk_check_gate_hook` callback turns the switch on at its second call;
  every row is updated.
- `delete_criteria`, `delete_keys`: `query_timeout`, count unchanged, indexed count unchanged.
- `dry_run`: switch on, dry-run insert, update and delete answer normally.
- After each refusal, the same request with the switch off succeeds.
- Set the switch **after** any `shard_test_ctl_reset()` (helpers such as `run_req` and
  `b_begin` call it right before the request). The reset does not clear the check-gate hook;
  unset it explicitly.
- `delete_criteria`, `delete_keys` also assert `g_shard_test_bulk_del_chunks == 0`.
- `update_criteria_later_chunk` asserts the hook ran at least twice.

Regression proof: with the switch in place and the gate calls absent, the refusal cases fail.
Paste both runs. `update_criteria_later_chunk` passes either way, so also prove it by
temporarily passing `&dl` to every chunk and showing it fails. "No check inside the delete
loop" has no test; it is checked in diff review.

### Task 3: insert and update (`typed_bulk_insert.c`)

- `BulkOpts`: add `const QueryDeadline *gate`, used in matched mode only.
- `typed_bulk_command`: the gate deadline is `o->nm ? o->gate : &dl`. Check it after
  `shard_db_test_bulk_check_gate()` and immediately before `b.memory.committing=1`. On expiry
  release the bridges, `bridge_array_bytes`, `inputs`, `cells`, `recs` as the neighbouring
  budget-refusal branch does, set `errno=ETIMEDOUT`, `goto fail`. `fail` already yields
  `query_timeout`, into `agg->fatal` in matched mode.
- `typed_bulk_update_matched` (and `typed_bulk_insert.h`): add a trailing
  `const QueryDeadline *gate`. Existing tests pass NULL.

### Task 4: criteria update (`cmd_bulk_update`, `query_bulk.c`)

- Pass `&dl` (from `bulk_criteria_run`, so matching time counts) to the first chunk only
  (`start == 0`), NULL afterwards.
- If the first chunk failed with `agg.fatal` equal to `query_timeout`, print the bare
  `{"error":"query_timeout"}` instead of the aggregate, free as the normal exit does,
  return 1.

### Task 5: delete (`query_bulk.c`)

- Add `BULK_DEL_TIMEOUT` and a `const QueryDeadline *gate` parameter to
  `bulk_delete_chunks`. Check once, after the boundary validation and allocations and before
  the execution loop. Never check inside the loop.
- `cmd_bulk_delete_criteria`: pass `&dl`; print `query_timeout` for the new code.
- Key-list delete (`bulk_delete_run`, which passes `sized=0`): create a `QueryDeadline` at
  its entry, before parsing the keys; same reply.

### Task 6: docs

- `docs/query-protocol/bulk.md`: state the rule once for all bulk writes; replace the
  "each chunk separately" sentence. Note that auto-key and `seq()` numbers may be skipped
  by a refused request.
- `docs/getting-started/configuration.md` (`TIMEOUT`), `docs/query-protocol/overview.md`
  (per-request timeout), `docs/reference/error-codes.md` (the general and the statement-deadline `query_timeout` rows),
  `docs/reference/changelog.md` (include: no per-request opt-out; text-protocol callers can
  only raise `TIMEOUT` or split the load), `docs/operations/tuning.md` (TIMEOUT section),
  `docs/concepts/concurrency.md` (statement timeout), `docs/reference/limits.md`, and the per-request knobs line in `AGENTS.md` (add
  bulk-insert).
