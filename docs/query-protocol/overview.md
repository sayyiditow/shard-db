# Query protocol overview

shard-db accepts two query formats on the same TCP port: **JSON** (full expressiveness) and **NQL** (human-readable shorthand for `find` / `count` / `aggregate`). Both are newline-delimited, both respond with `\0\n`.

## Natural Query Language (NQL)

For interactive use and scripting, NQL is the simpler path:

```bash
# CLI
./shard-db find default users 'age > 25 and status = active' --limit 20

# Raw TCP — server auto-detects NQL when the line starts with f/c/a (not '{')
echo 'find default users "age > 25 and status = active" --limit 20' | nc localhost 9199
```

NQL supports AND/OR, BETWEEN, IN/NOT_IN, string ops, all 38 operators, and aggregate specs. Full reference: [Query protocol → NQL](nql.md).

## Wire format

### JSON request

```
{"mode":"...","dir":"...",...}\n
```

- One JSON object per line. No comments, no trailing comma.
- Maximum per-request size = `MAX_REQUEST_SIZE` (default 32 MB). Oversized requests are rejected with `{"error":"Request too large (max N bytes)"}`.
- You can pipeline multiple requests on the same connection — the server processes them in order.

### NQL request

```
find <dir> <obj> [filter] [--flags]\n
count <dir> <obj> [filter]\n
aggregate <dir> <obj> [filter] <agg-list> [--flags]\n
```

- One NQL command per line, exactly as you'd type it on the CLI.
- The server distinguishes JSON from NQL by the first character: `{` = JSON, `f`/`c`/`a` = NQL.
- Response framing is identical to JSON (`\0\n` terminator).

### Response

```
{"status":"ok",...}\n\0\n
```

- JSON object (or array) followed by `\0\n`.
- Clients **read until `\0`** to frame a response. The trailing `\n` is separator between responses; most clients can ignore it.
- For pipelined requests, responses come back in order, each terminated by `\0\n`.

## Minimal request shape

Every request has:

```json
{
  "mode": "<command-name>",
  "dir": "<tenant>",
  "object": "<object-name>",
  "...": "mode-specific fields"
}
```

Except for global modes (`stats`, `db-dirs`, `vacuum-check`, auth admin, `create-object`) that don't need `object`, or modes that explicitly accept `keys:[...]` instead of a single `key`.

## Authentication

From trusted IPs (`allowed_ips.conf` + default localhost), no credential is required. Otherwise, include a token:

```json
{"mode":"get","dir":"default","object":"users","key":"u1","auth":"<token>"}
```

Tokens carry both **scope** (global / per-tenant / per-object) and **permission** (`r` / `rw` / `rwx`). See [Concepts → Multi-tenancy](../concepts/multi-tenancy.md) for the full model and [Getting started → Configuration](../getting-started/configuration.md) for file layout.

## Native TLS

Set `TLS_ENABLE=1` (plus `TLS_CERT` / `TLS_KEY`) in db.env to require TLS 1.3 on `PORT`. Plaintext clients are rejected at handshake. Reverse-proxy termination (nginx `stream`, HAProxy, stunnel) remains supported as the alternative. Details: [Operations → Deployment](../operations/deployment.md).

## Per-request timeout

Any query can override the global `TIMEOUT` (db.env) for itself. Bulk writes check it for the
last time just before writing ([bulk timeouts](bulk.md#timeouts)):

```json
{"mode":"find", ..., "timeout_ms": 200}
```

Applies to `find`, `count`, `aggregate`, `bulk-delete`, `bulk-update`, and object-scope guard evaluation on guarded writes. `0` or absent → falls back to the global. Use it to give specific callers tighter deadlines without reconfiguring the server.

**Buffer and timeout error contract (2026.12).** For `find`/`fetch`, any
failure before the first row — including a query-buffer budget error or a
timeout — returns exactly one `{"error":"..."}` document and no response
envelope/header (a client branches on JSON type once; there is no trailing
error document after `[]`). A successful zero-row find still returns its
normal empty shape. Failures or timeouts after the first row leave JSON
formats unterminated (never a closed short array); a CSV timeout after rows
closes the connection without the frame separator. The embedded API reports
an after-rows timeout as `-1` with `errno = ETIMEDOUT` and discards the
partial buffer (see [embedded mode](../getting-started/embedded-mode.md)).

## Per-request return_record

`insert`, `update`, and `delete` accept `"return_record": true` — the success response then carries the committed record (insert/update; defaults and computed values already applied) or the removed record (delete) as a `"record":{...}` member. Default responses are unchanged. Details: [CAS → Returning records](cas.md#returning-records-return_record).

## Modes at a glance

### Natural Query Language (NQL shorthand)
- [`find` / `count` / `aggregate` via NQL](nql.md) — human-readable filter syntax; server auto-detects on the same port as JSON

### Data operations
- [`get`](#get-the-simplest-round-trip), `insert`, `update`, `delete`, `exists`, `not-exists`, `size` — per-record CRUD and existence checks. `insert`/`update`/`delete` accept `dry_run:true` ([CAS → Dry-run](cas.md#dry-run)); an empty `key` is rejected (`key must not be empty`), a `key` is JSON-decoded (bad escape, NUL or a byte below 0x20 -> `invalid key`), and `insert`/`update` reject a `value` member that names no live field (`unknown field '<name>'`, which includes a removed field)
- [`find`](find.md), [`count`](count.md), `keys`, `fetch` — queries
- [`explain`](explain.md) — return the query plan for `find`, `count`, or `aggregate` without executing

### Aggregation and joins
- [`aggregate`](aggregate.md) — count/sum/avg/min/max with group_by + having
- [Joins in `find`](joins.md) — inner/left, by PK or btree-indexed field; max 16; only on `find`; every joined object needs read access; `order_by` rejected with join; deterministic smallest-hash16 match

### Bulk
- [`bulk-insert`](bulk.md), `bulk-insert-delimited`, [`bulk-delete`](bulk.md), [`bulk-update`](bulk.md) — all with optional `dry_run`

### Conditional writes
- [CAS](cas.md) — `if_not_exists`, `if:[...]` (flat or nested `{and}/{or}` trees), object-scope guards (`if_match` / `if_no_match`), computed updates (`$incr` / `$copy`), opt-in `return_record` on insert/update/delete

### Schema
- [`create-object`](schema-mutations.md), [`add-field`](schema-mutations.md), [`remove-field`](schema-mutations.md), [`rename-field`](schema-mutations.md), [`vacuum`](schema-mutations.md), [`truncate`](schema-mutations.md#truncate), `backup`

### Indexes
- [`add-index`](index-management.md), [`remove-index`](index-management.md)

### Files
- [`put-file`](files.md), [`get-file`](files.md), `get-file-path`, `delete-file`, [`list-files`](diagnostics.md#list-files)

### Sequences (monotonic counters)
- `sequence` — `action: init | next | current | reset`; optional `batch` for bulk allocation

### Diagnostics
- [`stats`](diagnostics.md#stats), [`stats-prom`](diagnostics.md#stats-prom), [`shard-stats`](diagnostics.md#shard-stats), [`db-dirs`](diagnostics.md#db-dirs), [`vacuum-check`](diagnostics.md#vacuum-check), [`list-objects`](diagnostics.md#list-objects), [`describe-object`](diagnostics.md#describe-object)

### Auth admin (server scope: trusted-IP or global rwx token)
- `add-token`, `remove-token`, `list-tokens`, `add-ip`, `remove-ip`, `list-ips`, `add-dir`, `remove-dir`

## `get` — the simplest round-trip

```json
// Request
{"mode":"get","dir":"default","object":"users","key":"u1"}

// Response — bare value dict (no {key,value} wrapper, since the caller knows the key)
{"name":"Alice","email":"a@x.com","age":30}
```

Multi-get:

```json
// Request
{"mode":"get","dir":"default","object":"users","keys":["u1","u2","u3"]}

// Response — dict keyed by primary key. Missing keys map to null.
{"u1":{...},"u2":{...},"u3":null}
// Empty input ([]) → {}
// CSV format (format:"csv") emits one row per requested key, key column first.
```

With field projection:

```json
// Request
{"mode":"get","dir":"default","object":"users","key":"u1","fields":"name,email"}

// Response
{"name":"Alice","email":"a@x.com"}
```

Read-mode parameter rules: `key` must be a JSON string (`key must be a string`), and
`fields` must be a string or an array of field names with no duplicate and every
entry naming a live field (`unknown field '<name>' in projection`). Multi-get
(`keys:[...]`) does not accept `fields` (`fields is not supported with keys`).
`format` is validated on `get`, `exists`, `not-exists` and `keys` (`format must be
rows, csv, or dict`); `delimiter` is validated on all multi-key forms. A multi-key
element that cannot be accepted answers `invalid key at index N: <reason>`; a key
longer than the object's `max_key` answers `null`/`false` like the single form.
`keys` with `format:"rows"` or `"dict"` stays a plain array.

## Pagination patterns

| Pattern | Use when | Speed |
|---|---|---|
| `offset` + `limit` | UI-style page numbers | O(matches) — fine for shallow pages, expensive deep |
| `cursor` (returned by `fetch`) | Stream through an entire object | O(shard size) per page — flat in depth; one keyfile-shard pass, no segment reads for skipped rows |

## Error shape

```json
{"error":"<machine-readable-string>","..."}
```

Common errors:

| Error | Cause |
|---|---|
| `Unknown dir: <name>` | `dir` not in `dirs.conf`. |
| `Object [<name>] not found. Use create-object first.` | Object doesn't exist. |
| `Request too large (max N bytes)` | Request exceeded `MAX_REQUEST_SIZE`. |
| `condition_not_met` | CAS check on insert/update/delete failed. |
| `invalid filename` | Upload/download filename violated rules. |
| `file exists` | Upload with `if_not_exists:true` hit an existing file. |

See [Reference → Error codes](../reference/error-codes.md) for a full list.

## Clients

### Python

```python
import socket, json

def query(request, host="localhost", port=9199):
    s = socket.socket()
    s.connect((host, port))
    s.sendall((json.dumps(request) + "\n").encode())
    s.shutdown(socket.SHUT_WR)
    data = b""
    while True:
        chunk = s.recv(65536)
        if not chunk: break
        data += chunk
    s.close()
    text = data.decode().strip().rstrip("\x00").strip()
    return json.loads(text) if text else None
```

### Node.js

```javascript
const net = require("net");

function query(request, host = "localhost", port = 9199) {
  return new Promise((resolve, reject) => {
    const s = net.connect(port, host);
    let data = "";
    s.on("connect", () => { s.write(JSON.stringify(request) + "\n"); s.end(); });
    s.on("data", chunk => data += chunk.toString());
    s.on("end", () => {
      try { resolve(JSON.parse(data.replace(/\0/g, "").trim())); }
      catch { resolve(data); }
    });
    s.on("error", reject);
  });
}
```

### Pipelining

Send multiple requests on one socket — responses come back in order, each terminated by `\0\n`. See the README's Python/JavaScript sections for a `pipeline()` helper.

### Shell (diagnostic only)

```bash
echo '{"mode":"get","dir":"default","object":"users","key":"u1"}' | nc -q1 localhost 9199
```

## Where to go

- [`find`](find.md) — the most-used query mode; all 38 operators, joins, sorting, projection, cursor pagination.
- [`aggregate`](aggregate.md) — group-by + having.
- [`explain`](explain.md) — inspect the query plan before executing.
- [CAS](cas.md) — conditional writes.
- [Bulk](bulk.md) — bulk-insert, bulk-update, bulk-delete.
- [Schema mutations](schema-mutations.md) — evolve objects without downtime.
