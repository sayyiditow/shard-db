# shard-db

**Upgrading:** a populated data directory must carry clean-open evidence at
or after shard-db `2026.10.2` — older roots are refused with an upgrade
hint. In binding versions that means `1.3.0` or later (these embed the
`2026.10.2` engine); if your data was last opened by an older binding,
install `1.3.0` and open it once, close it cleanly, then upgrade. A
filesystem-empty directory initializes directly. The first `2026.11.1`
open of an existing root migrates every object to the packed record layout
before serving (crash-safe; leave the data directory untouched while it
runs); subsequent opens skip it. It refuses an unclean root or one with
pending commit markers, so close the previous version cleanly first.

Binding `1.6.1` embeds shard-db `2026.12.2` (a patch release over `1.6.0`: no
format or API change; see the [2026.12.2 release notes](../docs/release-notes/2026.12.2.md)).

Binding `1.6.0` embeds shard-db `2026.12.1` (the minimum supported source is
`2026.11.1`; roots written by `1.4.0` or `1.5.0` open normally; the first `1.6.0`
open re-stamps `.version`, after which `1.5.0` and earlier refuse it — no
rolling back; see the [2026.12.1 release notes](../docs/release-notes/2026.12.1.md)).

Binding `1.5.0` embedded shard-db `2026.11.2`, which fixed append-frontier
recovery over abandoned staged records (segment scans now step over them
hash-verified and only break at a verified-dead remainder — see the
[2026.11.2 release notes](../docs/release-notes/2026.11.2.md)). Roots
written by `1.4.0` open normally; the first `1.5.0` open re-stamps the
data directory's `.version`, after which `1.4.0` / `2026.11.1` refuse it —
no rolling back.

High-performance embedded database for Node.js and Bun. Runs entirely in-process — no daemon, no TCP socket, no external dependencies.

```bash
npm install shard-db
# or
bun add shard-db
```

Prebuilt binaries for **Linux x64**, **Linux arm64**, and **macOS Apple Silicon**. Node.js ≥ 18, Bun ≥ 1.0.

## Quick start

```js
const ShardDb = require('shard-db')

const db = new ShardDb('/path/to/data')

// Create a table
await db.query({
  mode: 'create-object',
  dir: 'myapp',
  object: 'users',
  splits: 16,
  max_key: 128,
  fields: ['name:varchar:100', 'email:varchar:200', 'age:int', 'active:bool'],
  indexes: ['email', 'age']
})

// Insert
await db.query({
  mode: 'insert',
  dir: 'myapp', object: 'users', key: 'u1',
  value: { name: 'Alice', email: 'alice@example.com', age: 30, active: true }
})

// Get
const user = JSON.parse(await db.query({
  mode: 'get', dir: 'myapp', object: 'users', key: 'u1'
}))
// { name: 'Alice', email: 'alice@example.com', age: 30, active: true }

db.close()
```

`query()` returns a `Promise<string>` — queries run on worker threads so the event loop is never blocked.

### Exact numerics and long strings

`query()` resolves to the **raw response text**. `numeric` and `currency` values are emitted as exact JSON number tokens
(`1234567890123456.1234567890`, `-98765432109876543210.123456789012345678`) and bare `varchar` values can be up to 4 MiB.
`JSON.parse()` turns a number token into an IEEE-754 double and silently drops digits, so for money:

- read the token from the raw text (or use a parser with a lossless number/BigInt hook) instead of `JSON.parse(...)`, or
- project the field as a string where your client allows it.

`npm/test/precision.js` demonstrates the exact round trip and asserts that `JSON.parse()` is lossy for a 26-digit decimal.

## CRUD

```js
// Insert / upsert
await db.query({ mode: 'insert', dir: 'myapp', object: 'users', key: 'u1',
  value: { name: 'Alice', email: 'alice@example.com', age: 30, active: true } })

// Update
await db.query({ mode: 'update', dir: 'myapp', object: 'users', key: 'u1',
  value: { age: 31 } })

// Get
const user = JSON.parse(await db.query({
  mode: 'get', dir: 'myapp', object: 'users', key: 'u1'
}))

// Exists
const exists = JSON.parse(await db.query({
  mode: 'exists', dir: 'myapp', object: 'users', key: 'u1'
}))  // true or false

// Delete
await db.query({ mode: 'delete', dir: 'myapp', object: 'users', key: 'u1' })
```

### Conditional writes

Single writes take CAS guards and computed values:

```js
// Atomic increment — only while the balance can cover it
const resp = JSON.parse(await db.query({
  mode: 'update', dir: 'myapp', object: 'accounts', key: 'a1',
  value: { balance: { $incr: -25 } },
  if: [{ field: 'balance', op: 'gte', value: 25 }],
  return_record: true
}))
// resp.record — the committed record with the computed balance applied

// Uniqueness guard — insert only while NO other record has that domain
await db.query({
  mode: 'insert', dir: 'myapp', object: 'domains', key: 'g1',
  value: { domain: 'd.io' },
  if_no_match: [{ field: 'domain', op: 'eq', value: 'd.io' }]
})
```

`$incr` is a checked add (overflow rejects the whole request) and `$copy`
copies a same-type field; guards check *other* records atomically with
the write and fail closed.

## Querying

### Find with criteria

```js
const users = JSON.parse(await db.query({
  mode: 'find',
  dir: 'myapp', object: 'users',
  criteria: { age: { gt: 25 } },
  order_by: 'age', order: 'desc',
  limit: 20
}))
// [ { name: 'Alice', age: 30, ... }, ... ]
```

Common operators: `eq`, `neq`, `lt`, `gt`, `lte`, `gte`, `between`, `in`, `starts`, `contains`, `like`, `exists`, `not_exists`. Criteria also accept nested `{ and: [...] }` / `{ or: [...] }` trees.

Typed fields are nullable since `2026.10.2`: an explicit JSON `null` stores NULL, an omitted insert field with no `:default` reads back as `null`, and value predicates never match NULL — use `exists` / `not_exists` to test nullness.

### Count

```js
const total = JSON.parse(await db.query({
  mode: 'count', dir: 'myapp', object: 'users',
  criteria: { active: { eq: true } }
}))
```

### Aggregate

```js
const stats = JSON.parse(await db.query({
  mode: 'aggregate',
  dir: 'myapp', object: 'users',
  aggregates: [
    { fn: 'count', alias: 'n' },
    { fn: 'avg',   field: 'age', alias: 'avg_age' },
    { fn: 'max',   field: 'age', alias: 'max_age' }
  ],
  group_by: 'active'
}))
// [ { active: true, n: 38, avg_age: 31.4, max_age: 55 }, ... ]
```

### Bulk operations

```js
// Bulk insert (acts as upsert)
await db.query({
  mode: 'bulk-insert', dir: 'myapp', object: 'users',
  records: [
    { key: 'u2', value: { name: 'Bob',   email: 'b@x.com', age: 22, active: true } },
    { key: 'u3', value: { name: 'Carol', email: 'c@x.com', age: 45, active: false } }
  ]
})

// Bulk delete
await db.query({
  mode: 'bulk-delete', dir: 'myapp', object: 'users',
  keys: ['u2', 'u3']
})
```

### Cursor pagination

Efficient keyset pagination — O(limit) per page regardless of depth.

```js
// First page
let page = JSON.parse(await db.query({
  mode: 'find', dir: 'myapp', object: 'users',
  order_by: 'age', order: 'asc',
  limit: 20, cursor: null   // null = first page
}))
// page.rows    — array of records
// page.cursor  — pass to the next call; null when exhausted

// Next page
page = JSON.parse(await db.query({
  mode: 'find', dir: 'myapp', object: 'users',
  order_by: 'age', order: 'asc',
  limit: 20, cursor: page.cursor
}))
```

`order_by` must be an indexed field.

## Files

`put-file` / `get-file` / `get-file-path` / `delete-file` / `list-files` work the same as over TCP. Two limits to know about in the embedded transport:

- `put-file` `data` must be a JSON string of canonical padded base64; `if_not_exists` is create-once (atomic `link`, needs a hard-link filesystem) and is refused with `path`.
- `get-file` refuses a file whose base64 reply is larger than `MAX_REQUEST_SIZE` — the embedded default is 32 MiB, so files over about 24 MiB are refused — even though `shard_db_query` has no request-size limit of its own. Raise `MAX_REQUEST_SIZE` in the embedding process's `db.env`, or read the file with `get-file-path` (which returns the absolute server path and discloses `DB_ROOT`).

```js
await db.query({ mode: 'put-file', dir: 'myapp', object: 'docs',
                 filename: 'a.bin', data: buf.toString('base64') })
const path = JSON.parse(await db.query({ mode: 'get-file-path', dir: 'myapp',
                 object: 'docs', filename: 'a.bin' })).path
```

## Log handler

Silent by default. Register a callback to receive errors, warnings, and slow-query events:

```js
db.setLogHandler((type, msg) => {
  // type: 1=error 2=warn 3=info 4=debug 5=audit 6=slow
  if (type <= 2) console.error('[shard-db]', msg.trim())
  if (type === 6) console.warn('[shard-db:slow]', msg.trim())
})

// Unregister
db.setLogHandler(null)
```

`msg` is pre-formatted: `"YYYY-MM-DD HH:MM:SS LEVEL [subsystem] text\n"`. The handler fires on the JS thread after each query completes.

## TypeScript

Full types included. `QueryBody` is a discriminated union with autocomplete for all query modes:

```ts
import ShardDb = require('shard-db')

const db = new ShardDb('/path/to/data')

db.setLogHandler((type, msg) => {
  if (ShardDb.LOG_TYPES[type] === 'error') console.error(msg.trim())
})

const count = JSON.parse(
  await db.query({ mode: 'count', dir: 'myapp', object: 'users' })
) as number
```

## Configuration

Place a `db.env` file in the process working directory to tune defaults:

```bash
SLOW_QUERY_MS=200    # slow-query threshold in ms (default 500)
GLOBAL_LIMIT=10000   # max records returned per query (default 100000)
LOG_LEVEL=3          # 1=ERROR 2=WARN 3=INFO 4=DEBUG
```

`DB_ROOT` is ignored — the constructor argument is always used. Settings must be set before `new ShardDb()` is called.

## Platform support

| Platform | Architecture | Prebuild |
|---|---|---|
| Linux | x64 | ✓ |
| Linux | arm64 | ✓ |
| macOS | arm64 (Apple Silicon) | ✓ |
| Windows | — | ✗ not supported |

## Links

- [GitHub](https://github.com/sayyiditow/shard-db)
- [Full documentation](https://github.com/sayyiditow/shard-db/tree/main/docs)
- [Changelog](https://github.com/sayyiditow/shard-db/blob/main/CHANGELOG.md)

### Exact decimal and CSV values

`query()` preserves response text. For finance fields, send numeric literals as
strings (for example `"1234567890123456.1234567890"`) and use a lossless JSON
parser that preserves number tokens when reading. JavaScript `Number` and
`JSON.parse` cannot preserve arbitrary decimal precision. Existing `JSON.parse`
examples above use bounded integers and are not a finance-decimal recipe.

Aggregate responses also preserve exact number lexemes: summing two `long`
values of `9007199254740993` returns `18014398509481986`, an integer
average renders at the PostgreSQL result scale (`1010.0000000000000000`),
and `float`/`double` aggregates print shortest round-trip lexemes (up to 17
digits, e.g. `0.30000000000000004`). Keep this response as text or read it
with a lossless JSON parser; `JSON.parse` converts number tokens to
JavaScript `Number` and can lose digits. `ShardDb#query()` returns the raw
response string; the package does not parse aggregate results.

Ordinary fetch/multi-get/keys/existence CSV cells escape literal backslash as `\\` and control bytes as `\u00xx`.
After normal CSV quote/delimiter decoding, `ShardDb.decodeCsvCellBytes(cell)`
returns the original bytes. A literal six-character `\u0000` and an actual NUL
remain distinct. Pass a `Uint8Array` from a byte-preserving transport for
non-UTF-8 content; the native `query()` string route is UTF-8 text. CSV still
conflates SQL NULL with an empty cell, so use JSON for typed record interchange.
The escape layer is not an instruction to feed rendered CSV directly into the
existing positional bulk-import grammar.
