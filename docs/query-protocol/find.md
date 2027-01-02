# find

The workhorse query mode. Filters records against a criteria array, with optional projection, sorting, pagination, and joins.

> **Simpler alternative:** For interactive use, `./shard-db find <dir> <obj> 'age > 25 and status = active'` accepts [NQL filter syntax](nql.md) directly — no JSON criteria array needed.

## Shape

```json
{
  "mode": "find",
  "dir": "<dir>",
  "object": "<obj>",
  "criteria": [ ... ],

  "offset": 0,
  "limit": 50,
  "fields": "name,email",
  "excludedKeys": "bot1,bot2",
  "order_by": "<field>",
  "order": "asc",
  "format": "rows",
  "join": [ ... ]
}
```

Required: `mode`, `dir`, `object`, `criteria`.

## Parameters

| Field | Type | Default | Meaning |
|---|---|---|---|
| `criteria` | array | required | AND-combined criterion objects (see [Operators](#operators)). Can be empty `[]` — returns all records. |
| `offset` | non-negative integer (JSON number or decimal string) | 0 | Skip the first N matches. Invalid/negative values answer `offset must be a non-negative integer`; values above `INT_MAX` answer `offset out of range`. Not allowed with `cursor`: positive `offset` answers `offset cannot be combined with cursor` (`offset:0`/absent unchanged). |
| `limit` | non-negative integer (JSON number or decimal string) | `GLOBAL_LIMIT` | Max records to return; `0` means the default. Invalid values answer `limit must be a non-negative integer` / `limit out of range`. |
| `fields` | string OR array | all | Projection. `"name,email"` or `["name","email"]`; `""` or `[]` means all fields. |
| `excludedKeys` | string OR array of strings | none | Skip these keys from results. Comma-separated string or array. Each piece is JSON-decoded like any key (a comma inside a key is written `\u002c` in the string form); a non-string/array value answers `excludedKeys must be a string or array of strings`, and an undecodable piece (bad escape, NUL) answers `{"error":"invalid key"}`. |
| `order_by` | string (CSV) or array of strings | — | Sort by one or more fields (`"a,b"` or `["a","b"]`, max 4, shared direction). Each part may carry its own `:asc`/`:desc` suffix. No empty part and no duplicate field (answers `order_by must not contain duplicate or empty fields`). Rejected with `join` (`order_by is not supported with join`). Without `cursor`, matches are buffered and sorted before pagination. Multi-field cursor pagination requires the exact composite index (see [Cursor rules](#cursor-rules)). |
| `order` | `"asc"` or `"desc"` (any case) | `"asc"` | Shared sort direction when `order_by` is set; per-field suffixes override it per part. Anything else answers `order must be asc or desc`. |
| `total` | bool | false | With `cursor` pagination, also return the total match count in a single round-trip; for `find` + `cursor` it is always numeric (falls back to a full count when no cheap count is available). In non-cursor finds it requests a total field (`rows`/dict envelope) where the plan can compute one. `mode:"fetch"` `total:true` adds the numeric live record count and keeps `cursor` (see [fetch](#fetch-full-object-streaming)). |
| `format` | `"rows"` / `"csv"` / `"dict"` or absent | JSON array | See response shapes below. With `join`, output is always the tabular `{"columns":[...],"rows":[...]}` shape (the default/`rows` are equivalent); `csv` is honored; `dict` is rejected with `format=dict is not supported with join`. Unknown values answer `format must be rows, csv, or dict`. |
| `delimiter` | one byte after JSON decoding (`\t` also accepts the two-character text `\t`) | `,` | CSV separator. `"` / CR / LF / empty / multi-byte values answer `delimiter must be a single character`. |
| `join` | array (max 16 entries) | none | Join other objects in the same `dir`; only on `find`. See [joins](joins.md). Every joined object must be readable by the caller's token. |
| `explain` | bool | false | Return the query plan without executing. See [explain](explain.md). |

Parameters are validated strictly: `limit:"5"` and `offset:"2"` are accepted
decimal spellings, while garbage, fractional values, booleans, `null`, arrays,
and negative numbers are rejected with an error naming the parameter.

## Explain mode

Set `"explain":true` to return the query plan without executing:

```json
{"mode":"find","dir":"default","object":"users",
 "criteria":[{"field":"score","op":"gt","value":"50"}],
 "explain":true}
```

Response is a JSON object with `plan`, `order`, `total_cheap`, `table_rows`, `source`, `postfilter`, and `hints` fields. No records are fetched. See [explain](explain.md).

## Response

**Default (JSON array of records):**

```json
[
  {"key":"u1","value":{"name":"Alice","email":"a@x.com","age":30}},
  {"key":"u2","value":{"name":"Bob","email":"b@x.com","age":22}}
]
```

**With `"format":"rows"`:**

```json
{
  "columns": ["key","name","email","age"],
  "rows": [
    ["u1","Alice","a@x.com",30],
    ["u2","Bob","b@x.com",22]
  ]
}
```

Rows form is ~30% smaller on the wire and drops directly into spreadsheets / charting libraries.

**With `"format":"dict"` (new in 2026.05.1):**

```json
{
  "u1":{"name":"Alice","email":"a@x.com","age":30},
  "u2":{"name":"Bob","email":"b@x.com","age":22}
}
```

Dict form gives O(1) lookup by primary key on the client side and round-trips with `bulk-insert`'s dict shape. Combine with `cursor` and the envelope becomes `{"results":{...},"cursor":...}`. Rejected with `join` (joins force tabular). With `order_by`, dict iteration order is parser-dependent — use the default array or `format:"rows"` if you need strict client-side iteration order.

**With `"format":"csv"`:** raw CSV text (no JSON envelope). Described below.

**With `"format":"csv"` (raw CSV, not JSON):**

```
key,name,email,age
u1,Alice,a@x.com,30
u2,Bob,b@x.com,22
```

Plain text body — no JSON wrapping. Optional `"delimiter":"|"` picks a single-char separator (a TAB byte or the two-character JSON text `\t` for tab; defaults to `,`). Values containing the delimiter or `"` are RFC-4180-quoted with internal `"` doubled; after CSV decoding the reversible byte-escape layer applies: a literal backslash doubles (`\` → `\\`), and C0 control bytes and DEL (including newline) become `\u00xx` (so newline is `\u000a`, and literal text `\u000a` is `\\u000a`). Errors still come as JSON `{"error":"..."}`. Combines with `join` (2026.05.1+) — emits the same column-prefixed tabular table as the JSON shape, just CSV-encoded. Same shape works on [`fetch`](#fetch-full-object-streaming) and [`aggregate`](aggregate.md); CSV cannot distinguish NULL from an empty string `""` (both render as an empty cell — use JSON or `rows` when they differ).

**Error and timeout framing (2026.12).** The response envelope (array `[`,
`{"rows":[`, dict `{`, the table `{"columns":...,"rows":[`, and the CSV
header) is opened lazily with the first row. Any error before the first row
is exactly one `{"error":"..."}` JSON document and nothing else; a successful
zero-row find still returns the empty shape (`[]`, `{"rows":[]}`, `{}` or a
header-only CSV). After the first row an error leaves an envelope format
unterminated (unclosed JSON, usually followed by a server error object not
part of a closed value), never a valid-looking short array. A timeout before
the first row returns `{"error":"query_timeout"}` alone. A timeout after rows
leave envelope formats unclosed (the `\0\n` frame separator is still written
so the connection remains usable) and for CSV closes the connection without
the separator so the client sees an incomplete frame.

## Criteria shape

Each element of `criteria` is a JSON object:

```json
{"field":"<field-name>","op":"<operator>","value":"<value>"}
```

For `between`:

```json
{"field":"age","op":"between","value":"18","value2":"65"}
```

Multiple criteria at the top level are **AND**-combined. Compose **OR** with a `{"or":[...]}` sub-node:

```json
"criteria":[
  {"field":"status","op":"eq","value":"paid"},
  {"or":[
    {"field":"region","op":"eq","value":"us"},
    {"field":"total","op":"gte","value":"1000"}
  ]}
]
```

Reads as: `status = 'paid' AND (region = 'us' OR total >= 1000)`.

- `{"or":[...]}` — branch matches if **any** child matches.
- `{"and":[...]}` — explicit AND sub-branch, useful when nesting.
- Flat arrays remain implicit AND (zero change to existing queries).
- Max nesting depth is **16**. Empty `or:[]` / `and:[]` returns `{"error":"empty or/and"}`.

### Execution paths

The planner selects automatically:

| Shape | Example | Strategy |
|---|---|---|
| Single indexed leaf | `[A]` where A is indexed | Primary-indexed-leaf scan. |
| **Pure AND, 2+ indexed leaves on rangeable ops** | `[{a=x}, {b>10}]` | **PRIMARY_INTERSECT** — walk each leaf's btree into a `KeySet`, intersect candidate hash sets, skip per-record fetch for `count`. Walks most-selective-first. Eligible ops: eq, lt, gt, lte, gte, between, in, starts. Caps at `MAX_INTERSECT_LEAVES=8`. |
| Pure AND, mixed | `[{a=x}, {bio contains x}]` | Primary-indexed-leaf for the indexed sibling; the rest post-filter via `criteria_match_tree`. |
| AND + OR, AND sibling indexed | `[{a=x}, {or:[{b},{c}]}]` | AND leaf drives candidates; OR sub-tree evaluated per record. OR children don't need indexes. |
| Pure OR, every child indexed | `[{or:[{a=x},{b=y}]}]` | Per-child B+ tree lookups unioned into a lock-free `KeySet`. Sublinear — no shard scan. Pure-OR `count` returns `\|KeySet\|` directly. |
| OR with any non-indexed child | `[{or:[{a=x},{b=y}]}]` (b not indexed) | Full parallel shard scan + tree match. |

Hybrid (non-indexed AND + fully-indexed OR sub-tree) uses the KeySet as primary-candidate source and applies the AND siblings as a post-filter.

Per-shard btree layout: each indexed field is sharded into `index_splits_for(splits)` btree files at `<obj>/indexes/<field>/<NNN>.idx` (non-linear curve: `8→2, 16→2, 32→4, 64→4, 128→8, 256→8, 512→16, 1024→16, 2048→32, 4096→64`). Reads fan out across all idx-shards via the parallel-for pool; writes route by record hash to one shard.

## Operators

**38 operators.** Every operator uses an index when the field is indexed (with the exceptions noted below for full-scan ops). Composite indexes (`field1+field2`) only assist `eq`, `starts`, and `between`-via-prefix; substring/range ops on composites fall back to leaf scan.

### Equality, range, set membership

| Operator | Description | Applies to | Example |
|---|---|---|---|
| `eq` / `equal` | Exact match | all types | `{"field":"status","op":"eq","value":"paid"}` |
| `neq` / `not_equal` | Not equal | all | `{"field":"status","op":"neq","value":"void"}` |
| `lt` / `less` | Strictly less than | numeric, date, datetime | `{"field":"age","op":"lt","value":"65"}` |
| `gt` / `greater` | Strictly greater than | numeric, date, datetime | `{"field":"age","op":"gt","value":"18"}` |
| `lte` / `less_eq` | `<=` | numeric, date, datetime | `{"field":"score","op":"lte","value":"999"}` |
| `gte` / `greater_eq` | `>=` | numeric, date, datetime | `{"field":"score","op":"gte","value":"100"}` |
| `between` | Inclusive range | numeric, date, datetime, varchar (lexicographic) | `{"field":"age","op":"between","value":"18","value2":"65"}` |
| `in` | Value in CSV set | all | `{"field":"status","op":"in","value":"active,pending"}` |
| `nin` / `not_in` | Value not in set | all | `{"field":"role","op":"nin","value":"bot,test"}` |
| `exists` | Field holds a non-NULL value | all | `{"field":"phone","op":"exists"}` |
| `nexists` / `not_exists` | Field is NULL | all | `{"field":"deleted_at","op":"nexists"}` (forces full scan) |

NULL semantics (2026.10.2): value predicates never match a NULL field,
and their negations (`neq`, `not_in`, `not_like`, …) don't either — a
NULL belongs to neither side. Raw unquoted JSON `null` is rejected as an
operand; quoted `"null"` is a string. Ordered finds place NULL rows last
ASC / first DESC, and cursor tokens carry a per-field `tiers` array so
pagination crosses the NULL boundary cleanly. See
[typed-records](../concepts/typed-records.md#null-values-2026102).

### Varchar matching — case-sensitive (default)

| Operator | Description | Notes |
|---|---|---|
| `like` | SQL-style LIKE — `%` any run (including empty), `_` one UTF-8 character, `\` escapes the next character (trailing lone `\` is a literal backslash); `*` is a JSON-only alias for `%` (`\*` is a literal `*`). Indexed shortcut uses the unescaped literal prefix before the first unescaped wildcard (`"foo"` → point lookup; `"foo%"` → prefix range; a leading wildcard → leaf scan); every entry is re-checked by the matcher. |
| `nlike` / `not_like` | LIKE negated | Same grammar (`*` alias also applies in JSON); always a leaf scan (no prefix shortcut). `_` over invalid UTF-8 is unspecified (an invalid lead byte consumes its declared length). |
| `contains` | Substring match | Leaf scan with per-entry filter |
| `ncontains` / `not_contains` | Not substring | Leaf scan |
| `starts` / `starts_with` | Prefix match | Indexed prefix range scan |
| `ends` / `ends_with` | Suffix match | Leaf scan |

**Breaking for existing `like` queries:** `_`, `\` and a middle `%` are no
longer literal — they now act as wildcard/escape operators. NQL does not gain
the `*` alias (`*` is a literal there). An empty-string operand is accepted
where well defined (e.g. `eq ""`, `like ""`, `contains ""`, `in ""`,
`regex ""`); `len_*` and numeric/date fields still require a parseable value.
Criterion parse errors are distinct: `criterion needs field and op`,
`criterion value missing`, `criterion value must not be null`, and
`unknown operator '<x>'`.

### Varchar matching — case-insensitive (ASCII tolower)

`ilike`, `not_ilike`, `icontains`, `not_icontains`, `istarts`, `iends` — same semantics as their case-sensitive counterparts but `tolower` per byte before compare. The full LIKE grammar (`%`, `_`, `\` escapes) applies to `ilike`/`not_ilike`; `*` is literal in the i-variants. Always leaf scan (no prefix shortcut).

### Length filters (varchar only — answered from btree leaf entry's vlen, no record fetch)

| Operator | Example |
|---|---|
| `len_eq` | `{"field":"name","op":"len_eq","value":"5"}` |
| `len_neq` | `{"field":"name","op":"len_neq","value":"5"}` |
| `len_lt`, `len_gt`, `len_lte`, `len_gte` | `{"field":"bio","op":"len_lt","value":"10"}` |
| `len_between` | `{"field":"name","op":"len_between","value":"3","value2":"8"}` |

### Field-vs-field (compare two fields on the same record — full scan only)

| Operator | Example |
|---|---|
| `eq_field`, `neq_field` | `{"field":"createdAt","op":"eq_field","value":"updatedAt"}` |
| `lt_field`, `gt_field`, `lte_field`, `gte_field` | `{"field":"used","op":"gt_field","value":"limit"}` |

The RHS is per-record so no btree shortcut is possible — these always full-scan.

### Regex (POSIX extended regex on varchar — full scan only)

| Operator | Example |
|---|---|
| `regex` | `{"field":"sku","op":"regex","value":"^[A-Z]{2}-[0-9]{4}$"}` |
| `not_regex` | `{"field":"phone","op":"not_regex","value":"^\\+1"}` |

Compiled once at criteria-parse time; matched per record with `REG_STARTEND` on the hot path. Indexed fields could in theory walk leaves only, but the per-entry `regexec` cost dominates the saving from skipping record fetch — kept on the full-scan path.

### Value formatting

- **varchar** — raw string.
- **int / long / short / numeric** — bare JSON numbers (`30`, `1500.75`) in the
  default array and `dict` forms; the same token text appears in CSV and in
  `rows` cells (which returns cell text as given by the typed renderer).
- **double / float** — bare JSON numbers with round-trip precision: `double`
  uses up to 17 significant digits and `float` up to 9 (`3.14` is emitted as
  `3.1400000000000001` for a double and `0.100000001` for a float value of 0.1);
  values round-trip exactly, only the text is longer.
- **bool** — a JSON boolean `true` / `false` in array/dict forms; `rows`
  renders it as the string `"true"` / `"false"`.
- **date** — `"yyyyMMdd"` (e.g., `"20260418"`).
- **datetime** — `"yyyyMMddHHmmss"` (e.g., `"20260418153012"`).
- **NULL vs empty string** — JSON and `rows` distinguish `null` from `""`;
  CSV renders both as an empty cell.

Types are enforced: passing a non-numeric string to `gt` on an `int` field returns an error.

## Sorting

`order_by` buffers every match into memory, sorts, then slices by `offset` / `limit`. Cost is `O(matches * log matches)` — fine for thousands of matches, not for millions.

- Numeric types (`int`, `long`, `short`, `double`, `numeric`, `date`, `datetime`, `bool`, `byte`) sort numerically.
- `varchar` sorts lexicographically.
- `order: "asc"` is the default; `"desc"` flips.
- Equal sort keys are tie-broken deterministically on the record's key hash (16-byte hash order) and then the primary key bytes, following the sort direction; mixed-direction multi-field sorts tie-break ascending.
- Rejected with `join` (`order_by is not supported with join`) — join paging is unordered `offset`/`limit`; narrow the driver criteria or sort client-side.

**Without `order_by` (or `cursor`), find order is unspecified** and can differ
between requests (parallel scans emit in arrival order). Offset paging is
therefore only repeatable when it is ordered: use `order_by` on an indexed
unique-ish field, or use `cursor` pagination for deep paging. Unordered finds
with `offset`/`limit` still stop early once enough rows are emitted.

For streaming through large result sets, use `fetch` with keyset `cursor` pagination (stable `(shard, hash16)` order; see [fetch](#fetch-full-object-streaming)).

## fetch (full-object streaming)

`fetch` streams an entire object without criteria:

```json
{"mode":"fetch","dir":"default","object":"users","limit":100,"cursor":null}
```

Parameters: `offset`, `limit`, `fields`, `format` (`rows`/`dict`/`csv`, absent =
default array), `delimiter`, `cursor`, `total`. `criteria` and `join` are rejected
(`fetch does not support criteria; use find` / `fetch does not support join; use find`).
`fields` is strict exactly like `find` (`unknown field '<name>' in projection`,
duplicates/shape -> `fields must be a string or array of field names`).

**Order.** Every `fetch` format (default array, `rows`, `dict`, `csv`, legacy
offset paging) uses the stable total order `(kf shard id, hash16 memcmp)`. A
key's shard and hash do not change when a shard grows/resplits or when other
keys are inserted/deleted, so the order is stable for as long as the object's
`splits` are unchanged. `keys` has no cursor and stays in keyfile slot order;
the two orders do not correspond.

**Cursor.** The returned `cursor` is an opaque token
`k1:<splits>:<shard>:<32 lowercase hex>` naming the position of the last row
served. Pass it back verbatim as `"cursor":"..."` to resume. `"cursor":null` or
an absent cursor starts a walk. Any other value (an old numeric cursor, `""`,
the string `"null"`, a number/bool/object/array, malformed hex, or a shard >=
splits) answers `{"error":"invalid cursor"}`. If `splits` differs from the live
object (a `vacuum --splits` or auto-reshard happened), the token answers
`{"error":"cursor is stale: object was resharded; restart the walk"}` — restart
the walk. `cursor` with a positive `offset` answers
`offset cannot be combined with cursor` (`offset:0` is allowed). A page whose
row count equals `limit` emits a token (even if it is the final full page); the
next call then returns no rows and `"cursor":null`. A response with fewer rows
than `limit` emits `"cursor":null`.

**Guarantee.** A walk started on an object with unchanged `splits` serves every
row that exists for the whole walk exactly once, never serves a row twice, and
may or may not serve rows inserted/updated during the walk (an insert whose
hash sorts after the cursor in the current or a later shard is served). A
`splits` change invalidates the token.

**Offset paging.** `offset` (without `cursor`) uses the same `(shard, hash16)`
order, so offset pages `0, N, 2N, ...` are contiguous and complete on a quiet
object, and the offset page's tail cursor is the token of its last row
(offset-then-cursor paging is contiguous). Skipping uses exact scanned live
counts (never the advisory keyfile header counters). Offset paging is inherently
approximate under concurrent writes — an insert/delete before the current
position shifts later offset pages; only the cursor walk carries the
exactly-once guarantee. A page beyond the end answers `"cursor":null`.

**Response shapes.** Default array and dict keep the `results` envelope and
always carry `cursor`:
`{"results":[...],"cursor":"k1:..."}` / `{"results":{"k1":{...}},"cursor":...}`.
`rows` carries `"columns"`, `"rows"`, and its additive `"cursor"` member:
`{"columns":[...],"rows":[...],"cursor":...}`. `total:true` adds the numeric
live record count from the keyfile headers (advisory, same as `count`) and
keeps `cursor` in all three JSON formats:
`{"results":[...],"cursor":...,"total":N}` (rows:
`{"columns":...,"rows":...,"cursor":...,"total":N}`). `csv` returns raw CSV
(header + rows) and is offset-only: `cursor` with `format:"csv"` answers
`cursor cannot be combined with format csv` (`cursor:null` is treated as
absent), and `total` with CSV stays an error.

**Cost and memory.** Each page scans the keyfile slots of the touched shard(s)
once (no segment reads for rows that are selected out), selects the smallest
`remaining + limit` entries with a bounded max-heap, then reads segment values
only for the emitted rows. Per-page cost is `O(shard size)` — flat in page
depth, not `O(limit)` — and the keyfile read lock is held from the scan through
emission of that shard's rows (a large scan can delay growth/resplit writers on
that shard). The heap holds at most `min(shard live entries, remaining+limit)`
24-byte entries and is charged to `QUERY_BUFFER_MB`; a very deep offset on a
very large shard can answer `query memory buffer exceeded`. Unlike `find`, the
slot scan loop has no per-slot deadline check.

## Cursor pagination (keyset)

For deep pagination on large result sets, offset-based paging pays `O(matches)` per page (the buffer-sort path above). A cursor driven off an indexed `order_by` field is **`O(limit)` regardless of page depth**.

### Basic cursor usage

```json
// Page 1 — signal cursor pagination with cursor:null (or cursor:{})
{"mode":"find","dir":"t","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"paid"}],
 "order_by":"amount","order":"asc","limit":100,"cursor":null}

// Response wraps rows and emits the next-page cursor
{"rows":[...], "cursor":{"amount":"500.00","key":"ord_4912"}}

// Page N+1 — hand back the previous page's cursor verbatim
{"mode":"find", ..., "order_by":"amount","limit":100,
 "cursor":{"amount":"500.00","key":"ord_4912"}}

// Last page returns "cursor":null
```

### Cursor with total count (`total`)

To get both the page results and the total match count in a single request:

```json
// Page 1 — add "total":true to get the total count
{"mode":"find","dir":"t","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"paid"}],
 "order_by":"amount","order":"asc","limit":100,"cursor":null,"total":true}

// Response includes both the page and the total count
{"rows":[...], "cursor":{"amount":"500.00","key":"ord_4912"}, "total":5234}
```

The `total` field contains the complete match count against the criteria (minus distinct existing `excludedKeys` that match the criteria), allowing UI pagination controls to render "Page 1 of N" immediately. It is always numeric for `find` + `cursor`: when the planner cannot compute a cheap indexed/KeySet count it falls back to a full count (which can be a full scan), so `total:true` on every page repeats that work — request it once (for example on page 1). It only applies when cursor pagination is active (`cursor:null` or `cursor:{...}`); `mode:"fetch"` `total:true` returns the numeric live record count and keeps the cursor (see [fetch](#fetch-full-object-streaming)). A timeout while computing it returns one `{"error":"query_timeout"}` document before any response bytes.

### Multi-field cursor

```json
{"mode":"find","dir":"default","object":"orders","criteria":[],
 "order_by":["tenant","day"],"order":"asc","limit":100,"cursor":null}
{"rows":[…],"cursor":{"tenant":"7","day":"2026-09-01","key":"ord_4912"}}
```

Paging is by the tuple `(tenant, day, key)` — O(limit) at any depth.
Create the composite first: `add-index default orders tenant+day`. Without
a cursor field in the request, multi-field `order_by` still works via the
buffered sort (no index needed), including mixed per-field directions
(`["tenant:asc","day:desc"]`); the cursor form requires one shared
direction across all fields.

### Cursor rules

- `order_by` field(s) **must be btree-indexed** — single-field cursor requires a btree index on that field (a bitmap-only field answers `cursor requires a btree index on the order_by field (this field has a bitmap index)`); multi-field cursor requires the exact composite index `f1+f2+…+fN` and rejects `varchar` in any non-final part (fixed-width parts keep byte order equal to tuple order). Errors name the index to add.
- A cursor order-field value that is not parseable as that field's type is rejected (`invalid cursor value for order_by field '<name>'`).
- Concurrent updates of the order_by field can re-serve or skip a row during a cursor walk (inherent keyset behaviour: a row updated to sort after the cursor is seen again; one updated before the cursor is skipped).
- Per-field directions (`"a:asc","b:desc"` or `["a:asc","b:desc"]`) are allowed; parts without a suffix inherit the shared `order`. Cursor pagination requires all fields to share one direction (the composite btree is a single byte order); mixed-direction queries fall back to the buffered sort (no cursor). More than 4 fields is rejected.
- Cursor tie-breaks on `hash16(primary_key)` when multiple rows share the same `order_by` value, so pagination is stable across ties.
- `cursor:null` or `cursor:{}` in the request opts into cursor mode (page 1, walks from start/end).
- Omitting `cursor` entirely keeps backward-compat behaviour (unwrapped array, buffer-sort for `order_by`).
- `format:"csv"` and `join` are not supported with cursor — use the non-cursor `find` path for those. Precedence: a cursor request with `join` answers `cursor with join is not supported` before the `order_by` + `join` check.
- `offset` is not allowed with `cursor`: a positive `offset` is rejected with `offset cannot be combined with cursor` (`offset:0` or omitting it is unchanged).
- `excludedKeys` is honored on every cursor page: excluded rows are skipped before criteria/offset/limit handling, so they neither count toward `limit` nor become the cursor resume point. They are also subtracted from a cursor `total`.
- Cursor tokens are opaque and stateless: hand them back verbatim. They are not validated against the request (a token from another criteria/order direction is not rejected); cross-field tokens and malformed token shapes are rejected.
- ASC + DESC both supported; the server-side k-way merge across per-shard btree iterators reconstructs global order.
- `total` adds a total field to cursor pages; it is always numeric for `find` + `cursor` (a cheap index/KeySet count when available, otherwise a full count). For non-cursor finds it requests a computed total where the plan can provide one (rows/dict envelope, `null` when unavailable).

## Projection

`fields` narrows the returned columns. Supports either CSV or JSON array:

```json
"fields": "name,email"
"fields": ["name","email"]
```

`key` is always included in the default form; in `rows` format, `key` is the first column.

## Excluding keys

`excludedKeys` drops matching records by key. Useful for "everything except these". It is honored by cursor pages (`find` with `cursor`) and subtracted from cursor `total`:

```json
{"mode":"find","dir":"default","object":"users",
 "criteria":[{"field":"active","op":"eq","value":"true"}],
 "excludedKeys":"bot1,bot2,system"}
```

## Bitmap-source errors and partial-result semantics

When a query's plan reads bitmap index sources, those sources are prepared
before the response starts: candidates and any requested bitmap-derived
`total` are built first, so a bitmap read failure (a damaged or unreadable
bitmap file — never a missing one; a shard that was never written is
logically empty) yields one complete `{"error":"bitmap index unavailable"}`
object before any response prefix. Candidate allocation that exceeds the
request budget retains the existing `query memory buffer exceeded` error.
Requests that previously qualified for small-limit streaming now prepare
their candidate set first under the same budget, so a broad candidate set
that does not fit produces that error before any bytes where the old path
would have streamed; preparation trades bounded latency and memory for the
pre-emission boundary, after which rows are still delivered one record at a
time. The framing stays usable: the
next request on the same connection is a normal response. Optional ordered/cursor
prefilter probes keep their whole-record fallback (exact rows from a record
scan instead of the prefilter); only required sources produce errors, and a
requested total reads its bitmap sources before the envelope too, validating
every candidate against the full criteria (a hard
total error is an error response, not `"total":null`). This is a
pre-emission boundary, not full output atomicity: record or serialization
errors after rows have been emitted keep their existing behavior. The bitmap
deferred collector's per-query candidate budget is a hard error
(`query memory buffer exceeded`), not a truncated success; it may emit rows
from another worker before the budget trips, in which case the response is
left unterminated.

Bitmap candidate collections prefer at least 8,192 actual hash slots when the
remaining request budget permits; otherwise they try ordinary estimate-based
sizing. Concurrent writes can still fill a collection between sizing and
enumeration. Actual insertion overflow discards all partial candidates and
recovers once through the original full-record criteria, preserving projection,
exclusions, joins, pagination, formatting and the original absolute deadline.
Ordered/cursor paths keep their ordered walk with full record filtering and
disable bitmap candidate probes for the remainder of the request. This can
require more scanning; it does not add snapshot isolation or lift memory limits.

## Unordered indexed pages

Unordered finds served from an index candidate set (OR unions, AND intersections, trigram matches, prepared bitmap candidates, and a single indexed leaf when the request has a `join`, `format:"rows"`, or `offset + limit` above 1,000) fetch candidate records in batches of up to 1,024 in candidate order. Each batch is filtered (remaining criteria, `excludedKeys`, inner joins) and paginated before the next is fetched, and fetching stops once `offset + limit` rows have qualified — so a page whose rows are found early reads only the batches it needs, while rare survivors or a large `offset` can still read every candidate. The index walk that collects candidates is unchanged. One batch of record copies counts against `QUERY_BUFFER_MB`; a batch that does not fit is retried at half size, and a single record larger than the budget fails the query — raise `QUERY_BUFFER_MB` (and the server's memory) if records that large must be returned. Page membership and order are unchanged on quiescent data. Allocation failures (batch setup, record copies, an error the fetch call returns), a missing storage handle and join failures fail the query instead of returning a shorter page, and, like other record errors after the response has started, leave the response unterminated. A keyfile or segment that cannot be opened during the fetch fails the query the same way; it is never answered with fewer rows. The same holds for count, aggregate, join, ordered and cursor finds, and bulk update and delete by criteria.

## Indexed vs full-scan

The planner picks an index automatically. Rules of thumb:

- **Indexed path** — used when any criterion's field has a matching index (single-field or the leading component of a composite). B+ tree scan + record re-filter. 1–3 ms on 1 M records.
- **Full scan** — used when no criterion is indexed. Parallel per-kf-shard slot walk; each live slot's segment payload is fetched only when the in-kf hash + `match_typed()` agree on a candidate. The kf slot array stays in page cache so the bulk of the scan is hash-rejection without touching segments.

See [Concepts → Indexes](../concepts/indexes.md) for the selection logic.

## Recipes

### Pagination with filter and projection

```json
{"mode":"find","dir":"acme","object":"invoices",
 "criteria":[
   {"field":"status","op":"eq","value":"paid"},
   {"field":"paid_at","op":"gte","value":"20260318000000"}
 ],
 "fields":["id","customer","total","paid_at"],
 "order_by":"paid_at","order":"desc",
 "offset":0,
 "limit":50}
```

### "Not in" a set

```json
{"mode":"find","dir":"default","object":"users",
 "criteria":[{"field":"role","op":"nin","value":"bot,spam,deleted"}]}
```

### Field presence

```json
{"mode":"find","dir":"default","object":"users",
 "criteria":[
   {"field":"phone","op":"exists"},
   {"field":"deleted_at","op":"nexists"}
 ]}
```

### Count only (no records returned)

Use [`count`](count.md) for this — same criteria shape, zero record materialization.

## Joins

Any `find` query can enrich results by joining other objects. See [joins](joins.md).
