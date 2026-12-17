# aggregate

Group-by aggregations with `count`, `sum`, `avg`, `min`, `max`. Supports `having` (post-aggregation filter), `order_by`, and `limit`. Numbers are accumulated directly in typed form — no string round-trip.

> **Simpler alternative:** `./shard-db aggregate default orders 'status = active' sum(amount),count() --group-by region` accepts [NQL syntax](nql.md) directly.

## Shape

```json
{
  "mode": "aggregate",
  "dir": "<dir>",
  "object": "<obj>",

  "criteria": [ ... ],
  "group_by": ["status", "currency"],
  "aggregates": [
    {"fn":"count", "alias":"total"},
    {"fn":"sum",   "field":"amount", "alias":"revenue"},
    {"fn":"avg",   "field":"amount", "alias":"avg_ticket"},
    {"fn":"min",   "field":"amount", "alias":"smallest"},
    {"fn":"max",   "field":"amount", "alias":"largest"}
  ],

  "having":   [{"field":"total","op":"gt","value":"100"}],
  "order_by": "revenue",
  "order":    "desc",
  "limit":    20
}
```

Required: `mode`, `dir`, `object`, `aggregates`.

## Parameters

| Field | Type | Default | Meaning |
|---|---|---|---|
| `criteria` | array | `[]` | WHERE — filter records before aggregating. Same shape as [`find`](find.md). |
| `group_by` | array of field names, or one field name string | none | Grouping keys. Members must be unique, non-empty field names; `[]` means no grouping. Omit for whole-table aggregation. |
| `aggregates` | array | required | List of aggregate specs (see below). Max 32; more answers `too many aggregates (max 32)`. |
| `having` | array | none | Filter groups after aggregation. Same shape as `criteria`, but fields are aggregate **aliases** (or group-by fields). |
| `order_by` | string | none | Sort groups by this alias (or group-by field). With `group_by` the name must be a group field or aggregate alias; without `group_by` a known field/alias is ignored (one-row result) and an unknown name is an error. Groups with equal sort values are ordered by group value ascending (numeric order for numbers, byte order for text, declaration order for enum, address order for IPs, time order for dates/timestamps), NULL group last, field by field; the direction does not flip this tie order. |
| `order` | `"asc"` / `"desc"` | `"asc"` | Sort direction. |
| `limit` | non-negative integer | `GLOBAL_LIMIT` | Max groups returned; `0` means the default. |
| `format` | `"rows"` / `"csv"` | `"rows"` | Output shape (`dict` is rejected). |
| `delimiter` | one character | `,` | CSV delimiter (for `format:"csv"`). |
| `total` | bool or `"true"`/`"false"` | false | Wrap the result as `{"rows":[...],"total":<distinct groups before limit>}`. |
| `explain` | bool or `"true"`/`"false"` | false | Return the query plan without executing. See [explain](explain.md). |

Parameters are validated strictly and **before** the `explain` branch (the same contract as `find`/`count`): invalid `limit` (`-1`, `"x"`, `1.5`, `true`, `null`, arrays, overflow), `order`, `format` (anything other than `rows`/`csv`, including `dict`), `delimiter` (not exactly one valid byte), `group_by` shape/duplicates/empty or ≥256-byte names, and `total`/`explain` values other than a boolean or the strings `"true"`/`"false"` return one error document. `limit:"5"` and `order:"DESC"` remain accepted; `"group_by":"status"` remains accepted.

## Explain mode

Set `"explain":true` to return the query plan without executing:

```json
{"mode":"aggregate","dir":"default","object":"users",
 "criteria":[{"field":"status","op":"eq","value":"active"}],
 "aggregates":[{"fn":"count","alias":"total"}],
 "explain":true}
```

Response is a JSON object with `plan`, `order`, `total_cheap`, `table_rows`, `source`, `postfilter`, and `hints` fields. No records are aggregated. See [explain](explain.md).

## Aggregate spec

```json
{"fn":"<function>","field":"<field-name>","alias":"<output-name>"}
```

| Function | Needs `field` | Notes |
|---|---|---|
| `count` | optional | Without `field`, counts all records. With a concrete field, counts present values: NULLs are excluded for **every** type (per-record null bitmap), and for varchar/date/datetime/datetimems/time/uuid the per-type unset markers (empty varchar, all-zero calendar values, midnight time `00:00:00`, all-zero uuid) are excluded as well. Numeric zero is a real value and counts. Composite field expressions are rejected. Whole-table `count(field)` is no longer an O(1) metadata shortcut — it walks the index or scans records like a criteria-filtered count. |
| `sum` | yes | Supports `int`, `long`, `short`, `float`, `double`, `numeric`, `bool`, `byte`, and `timestamp`; integer/decimal results are exact JSON numbers — integer sums stay exact beyond 2⁵³ and decimals keep declared/display scale; float/double retain binary floating-point semantics. |
| `avg` | yes | Same supported types as `sum`; integer/decimal averages use the PostgreSQL 18 exact result-scale policy (16 significant digits, ties away from zero) and render as an exact JSON number; float averages stay binary floating. No contributing value renders `null` (JSON) on every route, or the CSV cell `0`. |
| `min` | yes | Numeric types, varchar, and calendar types. Varchar/calendar results are lexicographic text. |
| `max` | yes | Numeric types, varchar, and calendar types. Varchar/calendar results are lexicographic text. |

`date`, `datetime`, and `datetimems` reject `sum` and `avg`. `time`, `uuid`,
`enum`, `ipv4`, and `ipv6` support `count` only. Unsupported combinations
return:

```json
{"error":"aggregate <function> unsupported for field type <type>"}
```

Calendar result representations are exact strings: `date` is `yyyyMMdd`,
`datetime` is `yyyyMMddHHmmss`, and `datetimems` is `yyyyMMddHHmmssfff`.
`timestamp` remains a JSON number containing epoch milliseconds. Empty textual
`min`/`max` results are JSON `null` and empty CSV cells.

Each spec must carry `fn` (missing `fn` errors: `aggregate spec requires fn`); `sum`, `avg`, `min`, and `max` require a non-empty `field` (`aggregate <fn> requires a field`). `alias` is **optional** — it defaults to `fn` for `count()` and `fn_field` otherwise (for example `sum(amount)` → `sum_amount`). The resolved alias must be non-empty, unique across the aggregate list (`duplicate aggregate alias '<a>'`), at most 255 bytes, free of `"`, `\` and control characters (`alias contains an unsupported character`), and must not equal a `group_by` field (`alias '<a>' collides with a group_by field`). `aggregates` must be a JSON array; a spec object longer than 1023 bytes is an error rather than being silently skipped. Two bare `count` specs therefore collide; alias one explicitly. NQL cannot express aliases, so `count(),count()` (or any two specs with the same derived alias) is rejected. More than 32 specs answer `too many aggregates (max 32)`.

## Response

### NULL semantics (2026.10.2)

`sum` / `avg` / `min` / `max` skip NULLs (SQL semantics); `avg` of an
all-NULL group renders `null`; `count(field)` counts non-NULL values
while bare `count` is a row count. `group_by` gives NULL its **own
group**, rendered as bare JSON `null` — `NULL`, `""`, and the literal
`"null"` are three distinct buckets, and indexed and scan paths return
identical buckets. Bitmap-indexed enum/bool group-bys also emit the
NULL group (via a `live − matched` remainder clamped at 0 for the
no-criteria popcount, and a slot-level remainder walk with criteria);
bitmap-indexed varchar group-bys decline to the record scan, so both
`""` and NULL get their own groups. Full semantics:
[typed-records](../concepts/typed-records.md#null-values-2026102).

### Whole-table (no `group_by`)

```json
// Request
{"mode":"aggregate","dir":"acme","object":"orders",
 "aggregates":[
   {"fn":"count","alias":"total"},
   {"fn":"sum","field":"amount","alias":"revenue"}
 ]}

// Response
{"total": 5000, "revenue": 1250000}
```

A whole-table aggregate (no `group_by`, no `having`) over zero matching
records always emits one row: `count` is `0`, `sum` is `0` at the
declared/display scale (`0.00` for `numeric(10,2)`), and `avg`/`min`/`max`
are JSON `null`. CSV emits the header plus one row (`0` for null numeric
cells, empty for null text cells), and `total:true` wraps it as
`{"rows":{...},"total":1}`. A `group_by` request over zero matches stays
`[]`; a `having` with no `group_by` keeps its existing filter behaviour
(no zero bucket is fabricated).

### With `group_by`

```json
// Request
{"mode":"aggregate","dir":"acme","object":"orders",
 "group_by":["status"],
 "aggregates":[
   {"fn":"count","alias":"n"},
   {"fn":"sum","field":"amount","alias":"total"}
 ]}

// Response
[
  {"status":"paid","n":3000,"total":800000},
  {"status":"pending","n":2000,"total":450000}
]
```

### Numeric exactness

- Integer-class and decimal aggregates are computed exactly (no binary
  floating point); a `sum` of `long` values may exceed 2⁵³ and still prints
  every digit. Clients must keep the number lexeme intact (a `JSON.parse`
  loses digits above 2⁵³ — see the npm notes).
- `float`/`double` sums and averages follow binary floating-point summation
  order, which depends on the execution plan (indexed vs scan vs group
  route). Results may differ in the last bit between plans (AG-6); they
  are not guaranteed reproducible across plans. Use `numeric(P,S)` when
  exact decimal totals are required.
- Decimal results keep scale: bounded `numeric(P,S)` results render at the
  declared scale (`0.3000`, not `0.3`). An empty group's `sum` is zero at
  that declared scale; an empty group's `min`/`max` render `null`, as `avg`
  always has. (Bare-numeric grouping — canonical shortest labels where `1.0`
  and `1.00` are one group labelled `1` — exists only on packed schemas,
  which have no production caller yet; it is not reachable on public
  objects.)
- `group_by` labels, `order_by` and `having` on numeric fields are exact and
  numeric (not lexicographic); `timestamp` groups render epoch-millis labels.
- A group value longer than 511 bytes, a composite key longer than 4096
  bytes, or a NUL inside either is an explicit error, never a truncated key:
  `{"error":"group_by value exceeds aggregate key limit (511 bytes per value, 4096 bytes per composite key) or contains NUL"}`.
- An invalid numeric literal in `having` is a validation error, checked
  before the operator is validated (so `regex` on a numeric having reports
  this, not an operator-support error):
  `{"error":"invalid numeric value 'abc' for having on 's'"}`. Float-class
  results validate the literal with the same `strtod` rule that evaluates
  it; integer/decimal results use the canonical number grammar (no
  surrounding whitespace). A literal like `1e400` is a valid exact decimal
  but is rejected on a float result as non-finite.
- `QUERY_BUFFER_MB` covers retained number strings and escaped aggregate
  text/group values. Exhausting the cap on any route — indexed, streaming,
  top-N or scan — returns one query-buffer error and no success body
  (allocation failures likewise never emit a partial success); reduce
  groups/limit or increase the configured cap. The one documented exception
  is the bitmap-dictionary deferred collector, which returns its partial
  result deadline-style.
- `find`/`count` pre-filters decode `timestamp` index keys to their
  epoch-millis text and compare with the raw query literal, so non-canonical
  integer literals (`001254980454000`, `+1254980454000`) still match; all
  epoch-millisecond values sit below 2⁵³, keeping the range pre-filter's
  floating-point comparisons exact.

## `having`

Post-aggregation filter. Fields referenced must be aggregate aliases (or group-by fields):

```json
"having": [
  {"field":"n","op":"gte","value":"100"},
  {"field":"total","op":"gt","value":"10000"}
]
```

Multiple `having` clauses are AND-combined.

`having` may reference aggregate aliases or group-by fields. Numeric values use
numeric comparison; varchar and calendar values use length-aware bytewise
lexicographic comparison for `eq`, `neq`, `lt`, `lte`, `gt`, `gte`, `between`,
`in`, and `not_in`. A missing textual aggregate never matches a `having`
condition, including `neq` and `not_in`. `having` leaves are validated before
scanning: an unknown field returns
`{"error":"unknown field '<field>' in having (no matching field, alias, or group_by)"}`
and pattern/length/regex operators on aggregate results return
`{"error":"aggregate having unsupported for field type <type>"}`.

## Bitmap-source errors

Aggregate group-by paths that read bitmap sources (dictionary discovery,
group popcounts, slot intersection) treat a never-written shard as logically
empty but fail the whole aggregate with a single error object when a bitmap
file cannot be read, instead of emitting buckets that silently miss that
shard's records. A deadline observed inside the popcount or slot-walk loop
answers `{"error":"query_timeout"}` (never a partial result or remainder).

## Cost

- **Whole-table, no criteria** — O(N) scan of every record. Parallelized across shards.
- **`count(field)`** — no longer O(1): any field-bearing count excludes NULL (and unset markers) and takes the indexed walk or record scan; only bare `count` reads the live metadata count.
- **With criteria** — same as [`find`](find.md): indexed candidate scan + per-record typed comparison.
- **With `group_by`** — accumulates into a hash table keyed by group values; final sort + limit. Per-worker hash tables fold into a global table at the end (lock-free hot path) — except eligible count-ranked top-N requests, which stream (see Streaming top-N).
- **Bitmap `group_by` routes** — bitmap-indexed enum/bool no-criteria count uses popcounts and bitmap-criteria count uses the slot walk, both now adding the NULL group via a remainder (`live − Σ bucket counts` for popcount, `live` read just before the popcounts; a slot-level walk of the first criteria bitmap for bitmap criteria). That remainder is **not atomic against concurrent writes**: the keyfile count and the bitmap bits are updated at different moments, so while writes to the same object are in flight a transient `null` group of at most the in-flight record count can appear (or be slightly off) even when no NULL rows exist; the next call is correct. It is clamped at 0. Quiet objects are exact, and the record-scan routes never invent a group.
  Two deliberate perf regressions are part of this audit fix: every bitmap-group `sum`/`avg`/`min`/`max` query (the former hbm route) now runs the exact record scan, and every **varchar** bitmap `group_by` now runs the record scan (so the `""` and NULL groups are exact).
- **AND of indexed leaves** — uses the same `PRIMARY_INTERSECT` planner branch as `find`/`count`: each leaf's btree walks into a `KeySet`, the sets intersect, and aggregation streams the survivors only. Order-of-magnitude wins when the intersection is far smaller than any single leaf's candidate set. See [find → AND index intersection](find.md#and-index-intersection).
- **NEQ algebraic shortcut** — `count(neq X)` is rewritten internally as `count(*) - count(eq X)`, turning a near-everything scan into two cheap counts. Applies inside `aggregate` too when the only criterion on an indexed field is `neq`.

Typical latency on 1 M records: 1–3 ms for indexed, 2–10 ms for full scans with aggregation.

## Recipes

### Top-10 products by revenue, min 100 units sold

```json
{"mode":"aggregate","dir":"acme","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"fulfilled"}],
 "group_by":["product_sku"],
 "aggregates":[
   {"fn":"count","alias":"units_sold"},
   {"fn":"sum","field":"line_total","alias":"revenue"},
   {"fn":"avg","field":"line_total","alias":"avg_ticket"}
 ],
 "having":[{"field":"units_sold","op":"gte","value":"100"}],
 "order_by":"revenue","order":"desc",
 "limit":10}
```

### Daily signup counts

```json
{"mode":"aggregate","dir":"default","object":"users",
 "group_by":["signup_date"],
 "aggregates":[{"fn":"count","alias":"new_users"}],
 "order_by":"signup_date","order":"desc"}
```

### Min/max balance by customer tier

```json
{"mode":"aggregate","dir":"default","object":"accounts",
 "group_by":["tier"],
 "aggregates":[
   {"fn":"min","field":"balance","alias":"smallest"},
   {"fn":"max","field":"balance","alias":"largest"},
   {"fn":"avg","field":"balance","alias":"avg_balance"}
 ]}
```

## OR in `criteria` and `having`

Both `criteria` and `having` accept the full AND/OR tree (see [find → OR criteria](find.md)):

```json
{"mode":"aggregate","dir":"acme","object":"orders",
 "criteria":[
   {"or":[
     {"field":"status","op":"eq","value":"paid"},
     {"field":"status","op":"eq","value":"refunded"}
   ]}
 ],
 "group_by":["region"],
 "aggregates":[{"fn":"count","alias":"n"},{"fn":"sum","field":"amount","alias":"total"}],
 "having":[{"or":[{"field":"n","op":"gte","value":"100"},{"field":"total","op":"gte","value":"10000"}]}]}
```

The planner paths from [find](find.md#execution-paths) apply here too — when the OR is fully indexed the aggregate source records come from a KeySet rather than a shard scan.

## CLI shortcut

```bash
./shard-db aggregate <dir> <obj> '<aggregates_json>' [group_by_csv] [criteria_json] [having_json]
```

`group_by` is a plain comma-separated field list (whitespace tolerated). Later positional slots can be skipped with an empty `''` argument — e.g. to pass `having` without `criteria`:

```bash
./shard-db aggregate acme orders \
  '[{"fn":"count","alias":"n"}]' \
  'status,region' \
  '' \
  '[{"field":"n","op":"gte","value":"100"}]'
```

## Streaming top-N

When the request has a single btree-indexed `group_by` field, `order_by` naming a `count(*)` alias, `limit` 1–10000, no `having`, not `format:"csv"`, criteria fully answerable from indexes, and every aggregate is `count(*)`, `count(<group field>)` (not on varchar/date/datetime/datetimems/time/uuid, whose `count` excludes unset values), or `sum/avg/min/max(<group field>)` (not `sum`/`avg` on `float`/`double`), the aggregate streams the group field's index and keeps only the top `limit` groups in memory; results (values, ties, `total`) are identical to the general path, except that a midnight `time` group is labelled `""` by the general path's record-scan route but `"00:00:00"` from the index (pre-existing; it only arises when the general path cannot use the index); anything else uses the general path; counts above 2^53 rows per group are outside the exact range of the ranking.

## Limitations

- Max **32 aggregates per query** (`MAX_AGG_SPECS`).
- `limit` defaults to `GLOBAL_LIMIT` (default 100,000) when omitted, but is **not** clamped to it — pass any value to override.
- No `DISTINCT` — emulate with `group_by` + `count`.
- No window functions — aggregate against a query, keep state in the app.
- No nested aggregates.

Bitmap candidate collections prefer 8,192 actual slots within the existing
request budget, falling back to ordinary estimate-based sizing if only the
floor does not fit. If concurrent growth exhausts the admitted collection,
partial candidates are discarded and the complete original criteria run once
through the full-record scan with the original deadline. Aggregate recovery
starts with empty groups. Allocation-budget failures and real bitmap read
errors retain their separate existing policies; they are not insertion overflow.
