# Joins

Read-only joins on [`find`](find.md). `join` is accepted only on `find` (JSON and NQL); any other mode carrying a `join` member answers `join is only supported with find` (`fetch` keeps its more specific `fetch does not support join; use find`). Inner and left types are supported, chainable, by the remote object's primary key or a btree-indexed field. Output is always tabular.

## Shape

```json
{
  "mode": "find",
  "dir": "acme",
  "object": "orders",
  "criteria": [{"field":"status","op":"eq","value":"paid"}],

  "join": [
    {
      "object": "users",
      "local":  "user_id",
      "remote": "key",
      "as":     "user",
      "type":   "inner",
      "fields": ["key","email","name"]
    },
    {
      "object": "products",
      "local":  "product_sku",
      "remote": "sku",
      "as":     "product",
      "type":   "left",
      "fields": ["title","price"]
    }
  ],

  "limit": 50
}
```

## Per-join options

The `join` value is strictly parsed: every malformed entry is a request error (nothing is silently dropped or reinterpreted).

| Field | Required | Meaning |
|---|---|---|
| `object` | yes | Remote object to join. Must live in the same `dir` as the driver and be a valid object name (`is_valid_object`: no `/`, `\`, `:`, leading dot or control characters, 1-255 bytes). |
| `local` | yes | Driver-side field whose value is looked up in the remote object. Every part must be a live driver field. Supports composite (`"country+zip"`) when the remote has a matching composite index and the same arity. `"key"` is not a driver field and is rejected; composite `local` cannot join `remote:"key"`. |
| `remote` | yes | Either `"key"` (primary-key lookup, O(1) hash) or a **btree-indexed** field on the remote object (O(log n) B+ tree). The check reads the index declaration (`index.conf`), so a btree-indexed remote with zero records matches nothing instead of erroring. Bitmap-only fields (enum/bool/varchar `:bitmap`), trigram-only fields and unindexed fields are rejected with `join remote field [<obj>.<field>] must be 'key' or have a btree index`. |
| `as` | no (default: remote object name) | Column prefix in the output. An explicit `as` must match `[A-Za-z0-9_-]{1,64}` and be unique — it can't collide with the driver object name or other `as` values. The default (object name) may be any valid object name; emitters escape it. |
| `type` | no (default `"inner"`) | Exactly `"inner"` or `"left"` (case-sensitive). Unknown values, `null` or non-strings are rejected. `"inner"` drops driver rows without a remote match; `"left"` emits nulls instead. |
| `fields` | no (default all) | A non-empty array of unique non-empty strings (1-255 bytes, no control characters). Remote fields to include in the output; `"key"` requests the matched remote record's primary key (rendered in wire form — dashed UUID / decimal sequence / raw key) as the column `<as>.key`, positioned first among that join's columns. `fields:["key"]` yields only that column. Tombstoned remote fields are skipped when `fields` is omitted; unknown names answer `join field [<obj>.<field>] not found`. |

Grammar rules:

- No unknown keys in an entry (`typ`, `feilds`, nested `join`, `criteria`, ... are rejected).
- `join` must be a non-empty array of objects (`join:[]`, `join:null`, `join:{}`, `join:""`, entries that are not objects, trailing garbage and unterminated arrays are errors).
- At most **16** joins per request (`too many joins (max 16)`); each entry must be shorter than `MAX_LINE` bytes (`join entry too long`).
- `fields` may contain at most 256 entries including `key`; `["key","key"]` is a duplicate error.
- 9 and 16 joins are valid (there is no 8-entry ceiling).

## Output shape

Always tabular:

```json
{
  "columns": [
    "orders.key", "orders.amount", "orders.status", "orders.user_id",
    "user.key", "user.email", "user.name",
    "product.title", "product.price"
  ],
  "rows": [
    ["o1", 99.50, "paid", "u42", "u42", "a@b.c", "Ana", "Widget",  9.99],
    ["o2", 39.00, "paid", "u51", "u51", null,    null,  "Gadget", 19.50]
  ]
}
```

- Driver columns are prefixed with the driver object name (`orders.*`).
- Each join's columns are prefixed with `as` (`user.*`, `product.*`); column names are JSON-escaped in the `columns` array and RFC-4180-quoted in the CSV header.
- Left-join no-match emits `null` for all the join's columns (including `<as>.key`).
- `key` is always included for the driver; a joined object emits only the fields you list, or all live fields when `fields` is omitted.
- `"key"` in a join's `fields` renders the matched remote record's key (wire form for `auto_key` uuid/seq objects) as `<as>.key`, first among that join's columns.

Joins always emit a tabular shape. By default that's the JSON `{"columns":[...],"rows":[...]}` envelope. `format:"csv"` emits the same table as raw CSV — header row first, then one row per match, RFC 4180-style quoting. Custom delimiter via `delimiter:"|"` etc.

```
j_orders.key,j_orders.amount,cust.key,cust.name,cust.city
ord_1,1500,u42,Alice,Berlin
ord_2,250,u51,Bob,
```

Left-join no-match → empty cell in CSV (parallels the `null` in JSON). Driver columns prefix with `<driver_object>.<field>`; each joined object's columns prefix with `<as>.<field>`.

`format:"dict"` is **rejected** with `format=dict is not supported with join` — a join produces wide rows that can't sensibly key on the driver alone. Unknown formats are rejected by the normal `format` validation. `cursor` pagination is also not supported with `join`; use `offset`/`limit`.

## Chaining

Joins apply in declaration order. Each subsequent join uses the same driver record; there's no "join a join" nesting. If you need two hops, chain them as two joins — both off the driver — not as nested joins.

```
driver ── join 1 → remote A
       ── join 2 → remote B
       ── join 3 → remote C
```

## Deterministic match rule (indexed-field joins)

Indexed-field joins keep **one output row per driver row** (no fan-out). When several remote records share the indexed value:

- btree entries within a shard are ordered by `(value, hash16)`; each index shard stops at its first hit, so that hit is the shard's smallest hash16;
- the join picks the match with the **smallest hash16** across all index shards (bytewise `memcmp`), deterministically across runs and across `vacuum --splits`;
- the remote row looked up is the record carrying that winning hash16.

Use a unique index (or `remote:"key"`) when you need a specific remote record; duplicate indexed values select the smallest-hash row. To see every match, query the remote object directly.

## Limit behavior

- **Inner-only (or no) joins** — `limit` is applied after the join. Records that inner-drop don't count toward the limit. You get up to `limit` rows that fully matched.
- **Left joins** — `limit` is applied during collection. Every match (including left-null fallbacks) counts.
- **Paging** — join ordering is unspecified; `order_by` is rejected with `order_by is not supported with join`. Use `offset`/`limit` and narrow the driver criteria for repeatable pages, or fetch the needed rows and page client-side. A pure-OR/keyset candidate build never pushes `offset+limit` down when an inner join or `excludedKeys` can still drop candidates; all-left joins keep the fast path.

## Sorting

Not supported with `join` (`order_by is not supported with join`). `order`/`order_dir` without `order_by` has no effect and is accepted. Sort in the app after fetching, or pre-filter the driver with sufficient selectivity that the result set fits a reasonable limit.

## Authorization and locking

- **Authorization**: every distinct joined object must be readable by the caller's token (`find` permission, same `is_authorized` check as a direct read) before any schema lookup runs. A token scoped to the driver object cannot use a join to read another object; an unauthorized remote answers `auth failed` uniformly (including unknown remote names, so existence does not leak). Trusted IPs bypass tokens as for direct reads.
- **Locking**: the driver and every distinct remote object (de-duplicated, including self-joins) are read-locked together at dispatch in canonical sorted order (`objlock_rdlock_many`) and held for the whole streamed response, released in reverse order on every exit. Remote rebuilds (`vacuum compact`/`--splits`, `add-field`, `edit-field`) and `drop-object` wait for in-flight joins; join responses never observe a half-rebuilt or dropped remote. Because rdlocks are held for the whole response, steady join traffic or a slow-reading client can delay a writer (vacuum/auto-reshard) on the remote, as it already can for the driver; see [concurrency](../concepts/concurrency.md). A malformed `join` is rejected before any lock is taken.

## Cost

- `remote: "key"` — O(1) hash lookup per driver row. As fast as `get` per record.
- `remote: "<indexed_field>"` — O(log n) B+ tree lookup per driver row, with a typed-equality filter; one first-hit probe per index shard, then the smallest hash16 wins.
- Composite `local` (e.g., `"country+zip"`) requires the remote object to have a matching composite btree index and the same number of parts.

Joins stream rows through the normal find envelope; there is no unbounded fan-out allocation per driver row.

## Recipes

### Enrich orders with customer + product

```json
{"mode":"find","dir":"acme","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"paid"}],
 "join":[
   {"object":"customers","local":"customer_id","remote":"key",
    "as":"cust","fields":["name","email","tier"]},
   {"object":"products","local":"product_sku","remote":"sku",
    "as":"prod","fields":["title","price"]}
 ],
 "limit":100}
```

### Left join to detect missing data

```json
{"mode":"find","dir":"default","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"paid"}],
 "join":[
   {"object":"users","local":"user_id","remote":"key",
    "as":"user","type":"left","fields":["email"]}
 ]}
```

Rows where `user.email` is `null` are orders referencing a user that's been deleted.

### Composite join

Driver has `country_code` and `zip_code`; remote has a composite index on `"country+zip"`:

```json
{"mode":"find","dir":"acme","object":"deliveries",
 "join":[
   {"object":"regions","local":"country_code+zip_code","remote":"country+zip",
    "as":"region","fields":["name","timezone"]}
 ]}
```

## Limitations

- Read-only. No joined writes or updates.
- Same-`dir` only. Cross-tenant joins are not supported; every joined object still needs read authorization for the caller's token.
- `join` is only supported on `find` (JSON and NQL).
- No nested/subquery joins — join targets are base objects, not query results.
- No right or full outer joins. Use left and reorder.
- No `order_by` with `join` (paging is unordered offset/limit).
- Bitmap-indexed and trigram-only remote fields are not supported as join keys; only `"key"` or a btree index.
- `local` must be a live driver field (not `"key"`).
- `format` forced to tabular — JSON-record / dict shapes are not produced when `join` is present. CSV is supported.
- Duplicate indexed remote values select the smallest-hash16 remote row (one row per driver row, no fan-out).
