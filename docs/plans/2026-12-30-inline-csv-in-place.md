# Decode inline CSV `data` in place

## Brief

**Problem.** `bulk-insert-delimited` and `bulk-update-delimited` with inline `data`
decode the JSON string into a second heap copy (`bulk_data_parse` →
`json_obj_strdup_unescaped`) while the connection's request buffer still holds the
original. A large payload is held twice for the whole command.

**Flow.** Connection loop marks its line buffer writable → `bulk_data_parse`
decodes the `data` span over itself → the command reads the decoded bytes from the
request buffer → nothing is allocated or freed for `data`.

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| In place only for the server connection loop | every caller | The embedded API and tests pass `const` strings that must not change | DEFAULT |
| One decoder for both paths (core writes into a caller's buffer) | a second in-place decoder | Escape and surrogate rules must not diverge | DEFAULT |
| Slow-query log copies the first 511 bytes before dispatch | skip in-place when the log is on | The log is on by default (500 ms) | DEFAULT |

**Gain.** Peak memory per in-flight inline delimited request drops by about the
payload size. The connection buffer, idle memory and the largest payload that fits
`QUERY_BUFFER_MB` do not change.

**Blast radius.** No wire, format or config change; replies are identical.
`bulk_data_parse` has two callers (the two delimited modes).

**Tests.** Escaped payloads give the same rows as before; the caller's string is
unchanged through the embedded API; the slow log still shows the original request;
a bad escape replies `invalid data` and the connection keeps working.

**Out of scope.** JSON bulk requests, `file` input, the fixed-size request buffer.

**Review log.** Round 1 (Opus, blind): 0 blockers, 0 silent-damage majors, 3
clarity majors (test not listed in `build.sh`, counter unreadable across processes,
unnamed delay hook), 7 minors. All fixed in place; design unchanged.

## Plan

Branch `perf/inline-csv-in-place` off `main`. Build `SKIP_TESTS=1 ./build.sh`; test
`./build/bin/shard-db-test run-all --jobs 8`, then remove `/tmp/shard-db-*`. Leave
the work uncommitted. If the code does not match what is described here, write
`PLAN_NOTES.md` and stop. If a decision is not covered, ask.

### Task 1: tests first

New `src/test/cases/test_inline_csv_in_place.c`, against a test daemon. Add it to
the case list of the `shard-db-test` command in `build.sh`, and check that
`shard-db-test list` shows it. Only test 4 fails on the base branch; the others are
guards. Prove 5 bites by temporarily passing `trimmed` to `log_slow_query`, and 6
by temporarily making `bulk_data_parse` always decode in place.

1. `insert_escapes`: inline `data` using `\n`, `\t` (as delimiter), `\"`, `\\`,
   `\/`, `\u00e9`, a surrogate pair and raw UTF-8, with `\"` only mid-cell (at the
   start of a cell it opens a quoted CSV cell); `get` returns the exact values,
   written out literally in the test.
2. `update_escapes`: the same through `bulk-update-delimited`.
3. `bad_escape`: `\x` late in `data` and a lone surrogate each reply
   `{"error":"invalid data"}`, write nothing, and the next request on the same
   connection succeeds.
4. `decoded_in_place`: a daemon-side counter rises by one per successfully decoded
   inline delimited request. Plumbing, all test-build only: define and increment it
   in `server.c` under `TEST_BUILD`; add a `TEST_HOOK_GET_*` selector under
   `TEST_HOOK_GET_GLOBALS` in `test_control.c`; add a `test_env_ctl_get_*` wrapper
   in `fixtures.c`/`fixtures.h`. Follow `TEST_HOOK_GET_PASS1_PARALLEL_TAKEN` and
   `test_env_ctl_get_pass1_parallel`.
5. `slow_log_original`: start the daemon with `SCHEMA_WRLOCK_TEST_DELAY_MS` and
   `SLOW_QUERY_MS=100` in `db.env` and make the inline request wait on a concurrent
   schema mutation of the same object (pattern: `test_backup_objlock.c`). Put `data`
   first enough that its first `\n` falls within 500 characters. Poll
   `$LOG_DIR/<date>-slow.log` (written asynchronously); the `query=` text holds the
   two characters `\n`.
6. `embedded_unchanged`: `shard_db_query` with inline `data`; the input string
   compares equal to a copy taken before the call.

### Task 2: decoder (`util.c`)

Split `json_unescape_key` into `json_unescape_into(in, in_len, dst, &out_len,
validate)` and the existing allocating wrapper. `dst` may equal `in`: every escape
decodes to fewer bytes than it occupies, so the write position never passes the
read position. State that invariant in a comment. It writes `dst[out_len] = 0`;
`dst` needs `in_len + 1` bytes. In place, byte `in_len` is the closing quote or, for
an unterminated string, the line's own NUL; both are safe. It returns 0 or -1; only
the wrapper returns -2 (out of memory) and it keeps `*out = NULL` on any failure.
Declare it in `types.h`. On failure `dst` contents are unspecified.

### Task 3: server (`server.c`)

- `static __thread int t_request_writable`, set to 1 only around the
  `server_process_fast` call in the connection loop and cleared after it.
- `bulk_data_parse`: same validation as now. When writable, decode the unquoted
  span returned by `json_obj_unquoted` (not `dv + 1, dl - 2`) in place (cast away
  `const` at this one site) and report that the caller
  does not own the buffer; otherwise allocate as now. Both callers free only an
  owned buffer. Any other member spans of the request stay untouched.
- `server_process_fast`: for a JSON request with `g_slow_query_ms > 0`, copy at
  most 511 bytes of `trimmed` into a stack buffer (`strnlen` + `memcpy`) before
  dispatch into a zero-initialised 512-byte buffer and pass that to
  `log_slow_query`. Non-JSON requests keep passing `trimmed`.
- `typed_bulk_command`'s budget charge for the source stays as it is, so the point
  where a request exceeds `QUERY_BUFFER_MB` does not move.

Invariant: after `dispatch_preparsed` returns, nothing may read the request text
except through that prefix or member spans outside `data` (`mode`, `dir`,
`object`). `json_obj_strdup` on those is unaffected.

### Task 4: docs

One line under Unreleased in `docs/reference/changelog.md`, claiming only the lower
per-request peak.
