# Slice-8 executor handover (Tasks 2-9)

You are the **executor**. The approved plan is `docs/plans/2026-12-15-audit-slice8-fixes.md`; read its Brief and then execute the Plan section literally. The audit it fixes is `docs/plans/2026-12-15-audit-find-count.md`. Repo rules: `AGENTS.md` and `CORE-PROCESS.md` (read both first).

## Setup (do this first)

1. `git fetch origin && git checkout main && git pull --ff-only` (PR 419 is merged: `origin/main` is at `7a11e80`).
2. `git checkout -b fix/audit-slice8-find-count`. The two plan files above are untracked on purpose: leave them untracked unless the human says otherwise.
3. Build: `SKIP_TESTS=1 ./build.sh`. Single test: `./build/bin/shard-db-test run <name>`. Full suite: `./build/bin/shard-db-test run-all --jobs 8`. Remove `/tmp/shard-db-*` after every run (`/tmp` is RAM).

## Hard rules

- **Never** commit, push, merge, or open a PR. Leave everything **uncommitted** in the working tree; the human reviews the raw `git diff` first.
- **No sanitizer runs** (ASan/TSan) at any point. The human runs them after diff review and approval.
- **No benchmarks.**
- Tasks in order 2, 3, 4, 5, 6, 7, 8, 9. Task 1 is done (PR 419); skip it. Task 9 is independent: do it last.
- **Test first for every task**: write the test, run it on the unmodified code and paste the failing output, apply the fix, paste the passing output. If a test cannot be made red on base, report it; never weaken a test, never rerun until green.
- **Halt rule:** if the plan's description of the code is wrong (a named symbol missing or behaving differently), write `PLAN_NOTES.md` at the repo root describing the mismatch and **stop**. If a symbol merely moved, proceed and record it there. If a decision is not covered by the plan, stop and ask; do not improvise.
- New tests: `src/test/cases/test_<name>.c`, registered with `TEST_REGISTER`, added to the explicit list in `build.sh` (after `test_bool_literal_update_roundtrip.c`). Use the `TestEnv` fixture, no fixed ports/paths.
- Never claim a step passed without pasting the real command output.

## Decisions already made (do not reopen)

| Item | Decision |
|---|---|
| D2 | Full SQL LIKE: `%`, `_` (one UTF-8 character), `\` escape; `*` alias for `%` only in JSON `like`/`not_like` via a `star_alias` flag on `SearchCriterion`; NQL keeps `*` literal. Inline raw-byte matcher, no token array. |
| D3 | Sort tie-break on hash16 then key bytes, following the sort direction. **Unordered finds are NOT changed** (no top-K, no key-hash order). |
| D4 | `count` honours `excludedKeys` (subtract live, matching, distinct excluded keys after the normal count). |
| D6 | One error document before the first row (lazy envelope + `find_envelope_open_once`, `t_find_reply_written` thread-local, catch-all in the wrapper). Bitmap collector budget becomes an error; **no drain gating**. |
| D12 | `INDEX_PAGE_SIZE` parse stays byte-for-byte `atoi`-equivalent (WARN only); array capacities derived from the configured page size. **No clamp, no refusal.** |

Open items the plan assigns to you as diagnostics (record results in `PLAN_NOTES.md`, do not stop for them unless the halt rule applies): the request shape that reaches the deferred bitmap collector (Task 5), the list of every find-envelope writer and every silent `return -1` in `cmd_find_do_impl`, every `grep` hit listed in Task 2.

## Where the risk is

- **Task 5** (lazy envelope, error writers, timeout contract, embedded `-1`/`ETIMEDOUT`): touches every find emission path. Any missed path emits rows without a prefix or a second error document. Cover each shape (array, rows, dict, csv, join, cursor).
- **Task 2** (LIKE): every site that re-derives the pattern shape; also reaches aggregate, bulk criteria and CAS guards.
- **Task 9** (btree): heap scratch before `bt_alloc_page`, compaction before the append path; the test must include an insert at `pos == N`.

## Hand-back

When Tasks 2-9 are done: full suite green (`--jobs 8`), raw `git diff --stat`, the pasted red/green proofs per task, `PLAN_NOTES.md` (if any), the Definition of done checklist from `CORE-PROCESS.md` with each item ticked or explained, and the changelog/docs updates (Task 8). Then stop and wait for review.
