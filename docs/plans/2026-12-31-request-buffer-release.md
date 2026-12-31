# Release request buffer memory after large requests

## Brief

**Problem and root cause.** `worker_thread` (`src/db/server.c`) mallocs one
`MAX_REQUEST_SIZE` (default 32 MiB) line buffer per connection. Once a large
request has been read, those pages stay resident until the connection closes,
even if every later request is tiny. The bound is `WORKERS` x `MAX_REQUEST_SIZE`;
the case that matters is a persistent client that sends one big request and then
small ones (silent connections are closed after `IDLE_TIMEOUT_SEC`).

**Logical flow.**
1. Connection start: map the buffer with `mmap`, huge pages off.
2. Read a request and serve it, as today.
3. After a request under 1 MiB that follows one of 1 MiB or more, `munmap` the
   buffer and map a fresh one.
4. Connection end: `munmap`.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Release after the first smaller request that follows a large one | Right after the large reply; after N small requests; when idle; `MADV_HUGEPAGE` on the tail | Releasing right after the reply costs about 10 ms per 20 MB of refaults on THP `madvise`/`never` hosts (reviewer's probe). Deferred, back-to-back large requests pay nothing. Cost: large then silent holds the memory until `IDLE_TIMEOUT_SEC` or close (at most `WORKERS` x `MAX_REQUEST_SIZE`), as before this change | Approved |
| Release at 1 MiB and above | 64 KiB; 4 MiB; a config key | Ordinary requests never pay a syscall; no new config | DEFAULT |
| Unmap and map a new buffer | Remap only the tail (`MAP_FIXED`); `realloc`; `madvise` | Nothing points into the buffer between requests, so the address may change. A failed tail remap could leave a hole that another thread fills and our later `munmap` removes. glibc may keep a freed `malloc` buffer resident | DEFAULT |
| `MADV_NOHUGEPAGE` on the first 2 MiB only | Whole buffer; not at all | Without it, THP `always` costs 2 MiB per idle connection. On the whole buffer, a 20 MB touch takes 9-12 ms against 1.7 ms for the first 2 MiB only (probe, not run in the daemon) | DEFAULT |

**Blast radius.** `worker_thread` only. No wire, disk, config or CLI change. Not breaking.
Nothing keeps a pointer into the buffer after the reply (in-place decode, slow log
and legacy path all checked). The buffer loses its ASan redzone and LSan tracking.

**Test strategy.**
- One release per run of large requests, after the small request that follows.
- One connection still answers correctly: small, large, small, large, oversized, small.
- Linux: the daemon's resident memory falls after a large request, and small
  requests do not raise it by megabytes per connection.

**Out of scope.** Growing the buffer on demand; virtual size per connection; other
allocations glibc keeps; the idle timeout. Found in review, separate item: an
over-limit line with an early NUL byte gets past the size check and its remainder
is read as new requests.

**Review log.** Round 1 (Opus): 1 blocker (failed tail remap could unmap another
mapping), 1 silent-damage major (huge pages), 4 clarity majors (test order, log
race, harness setup, no memory check), 7 minors. All addressed below; the NUL
sentinel was dropped (a request with an early NUL keeps today's behaviour).
Round 2 (Opus): 0 blockers, 0 silent-damage majors, 2 clarity majors (small request
and RSS field in the memory test; which check fails before the change), 7 minors;
all addressed. The 2 MiB limit on `MADV_NOHUGEPAGE` was adopted after round 2 and
has not had its own plan review.
Diff review (Opus): 1 major (refault cost on THP `madvise`/`never`), 6 minors.
The major is resolved by releasing after the first smaller request (designed with
the reviewer, approved). This replaces the release timing described in Tasks 1-3:
the loop releases when `dirty && !big`; the test sends groups BS, BBSS, BS and
expects one release per group.

## Plan

**Superseded in part:** the release happens after the first request under 1 MiB
that follows a large one (see the Review log), not right after the large reply.

Branch `perf/request-buffer-release` off `main`. Build `SKIP_TESTS=1 ./build.sh`;
test `./build/bin/shard-db-test run-all --jobs 8`. Before push: ASan+UBSan
(`--jobs 6`) and TSan (`--jobs 3`), three runs each, per AGENTS.md. Leave work
uncommitted. If an assumption about the code is wrong, write `PLAN_NOTES.md` and halt.

### Task 1: test first

New `src/test/cases/test_request_buffer.c` (`test-request-buffer`), registered in
`build.sh`. It uses no new production symbols, so it compiles before Task 2 and
must fail there on the release-line checks and memory check (a). Check (b) passes
before the change: prove it instead by removing the `madvise` line after Task 2 on
a THP `always` host, where it must fail.

- **Setup:** follow `fa_t5_cap` / `fa_append_db_env` in
  `src/test/cases/test_files_audit.c`: `test_env_stop_keep`, append to
  `<base>/db.env`, `test_env_start_at`. Append `export LOG_LEVEL=4` and
  `export MAX_REQUEST_SIZE=33554432`.
- Set `io_timeout_ms = 60000` on every connection, as `fa_req` does.
- **Log checks:** DEBUG lines go to `<base>/logs/*-info.log` (glob; the date can
  roll). Logging is asynchronous: poll with a 10 s deadline for the expected
  count of `request buffer released`, counted as a delta from before the case (the
  log directory is shared across restarts). Check "no line" cases only after a later
  large request's line has appeared.
- **Correctness case,** one persistent connection: small, ~4 MiB, small, ~4 MiB,
  small, ~4 MiB. Every reply correct; exactly three release lines.
- **Oversized case:** restart with `MAX_REQUEST_SIZE=2097152`; a 3 MiB line gets
  "Request too large", one release line, and the next small request succeeds.
  (A cap of exactly 1 MiB would not release on an oversized line; harmless.)
- **Memory case (`#ifdef __linux__`; skipped when `__SANITIZE_ADDRESS__` or
  `__SANITIZE_THREAD__`):** restart with `MAX_REQUEST_SIZE=33554432` and
  `WORKERS=8` appended (the fixture sets 2; the last line wins). Read `RssAnon`
  from `/proc/<env.daemon_pid>/status`. The small request is `{"mode":"db-dirs"}`.
  (a) One connection: small, read baseline; send `{"mode":"nope","pad":"<20 MiB of x>"}`
  (reply is an error), then small; wait for the release line; growth under 10 MiB.
  Close the connection. (b) Read a new baseline, open 8 connections, one small
  request each, keep them all open; growth under 8 MiB.

### Task 2: `worker_thread` (`src/db/server.c`)

A static helper next to it:

```c
static char *conn_buf_map(size_t cap) {
    char *p = mmap(NULL, cap, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED) return NULL;
#ifdef MADV_NOHUGEPAGE
    size_t head = cap < ((size_t)2 << 20) ? cap : ((size_t)2 << 20);
    (void)madvise(p, head, MADV_NOHUGEPAGE);
#endif
    return p;
}
```

- `#define CONN_BUF_RELEASE_LEN (1 << 20)`.
- Replace `malloc(buf_size)` with `conn_buf_map`, and `free(line)` with
  `if (line) munmap(line, buf_size)`.
- A `int big = 0;` before the loop; set `big = len >= CONN_BUF_RELEASE_LEN` right
  after `len = strlen(line)`.
- The loop becomes `for (;;)`: first, if `big`, `munmap`, `line = conn_buf_map`,
  `big = 0`, and if the map succeeded
  `LOG_DEBUG(LOG_SUB_SERVER, "request buffer released")`, else a warning. Then
  `if (!line || !fgets(line, buf_size, cf)) break;`. This puts the release on all
  three paths back to `fgets` (oversized `continue`, empty-line `continue`, end of
  body) and before the blocking read.

### Task 3: docs

The buffer is reserved per connection when it starts; after a request of 1 MiB or
more it is returned to the OS once the reply is sent. Update:
`docs/reference/limits.md` (per-connection read buffer row, including "Allocated on
first request"), `docs/getting-started/configuration.md` (`MAX_REQUEST_SIZE` row),
`docs/operations/tuning.md` (top comment, WORKERS note, sizing rule and the
"resident" example), `docs/concepts/concurrency.md`,
`docs/query-protocol/files.md`, `docs/reference/changelog.md` ("Unreleased").
