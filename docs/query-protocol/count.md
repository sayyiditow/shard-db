# count

Returns the number of records matching the criteria, without materializing any record values. Uses the same criteria shape as [`find`](find.md).

> **Simpler alternative:** `./shard-db count <dir> <obj> 'age > 25'` accepts [NQL filter syntax](nql.md) directly.

## Shape

```json
{"mode":"count","dir":"<dir>","object":"<obj>","criteria":[...]}
```

## Parameters

| Field | Type | Default | Meaning |
|---|---|---|---|
| `criteria` | array/object | all records | Same criteria shape as [`find`](find.md). |
| `excludedKeys` | string OR array of strings | none | Subtract the distinct excluded keys whose record exists and matches the criteria. Invalid types answer `excludedKeys must be a string or array of strings`; undecodable pieces answer `invalid key`; malformed/over-long keys are treated as not present (matching `find`'s exact wire-string comparison). |

## Response

A bare integer (no JSON wrapper):

```
1234
```

Errors still come back as `{"error":"..."}`.

## Cost

- **Single-criterion indexed path** — uses `idx_count_cb`, the inline index-walk counter. Zero record fetches — O(1) per B+ tree hit. Fastest path.
- **`neq` algebraic shortcut** — `count(neq X)` rewrites to `count(*) - count(eq X)`: two cheap counts instead of a near-everything scan. Same trick applies inside `aggregate`.
- **AND of indexed leaves** — `PRIMARY_INTERSECT` planner branch (2026.05+). Each leaf's btree walks into a `KeySet` (xxh128 hashes, lock-free CAS inserts), sets intersect, and the count is just `|result|` — **no per-record fetch**. Big win when the intersection is small. See [find → AND index intersection](find.md#and-index-intersection).
- **Mixed AND (indexed + non-indexed)** — primary index picks candidates, other criteria filter via the criteria tree (`criteria_match_tree`). Still fast because segment-record payloads are read only for candidates that survive the primary index.
- **Pure-OR (all children indexed)** — B+ tree lookups unioned into a `KeySet`; count = `|KeySet|`. **No record fetch, no per-record match.**
- **Full scan** — parallel per-kf-shard slot walk; each live slot's segment payload is fetched only when its in-kf hash doesn't already disprove the criterion. Sub-millisecond per shard on warm caches.

See [find → OR criteria](find.md) for the full planner table.

`count` is always cheaper than `find` + ignoring results because it skips payload materialization and serialization.

## Empty criteria

```json
{"mode":"count","dir":"default","object":"users","criteria":[]}
```

Returns the total active record count (same as `size`). Uses the cached `metadata/counts` value — O(1). For the deleted-but-not-vacuumed slot count, use the `orphaned` mode.

## Explain mode

Set `"explain":true` to return the query plan without executing. Response is a JSON object with `plan`, `order`, `total_cheap`, `table_rows`, `source`, `postfilter`, and `hints` fields. No records are counted. See [explain](explain.md).

## Examples

### Count by status

```json
// Request
{"mode":"count","dir":"acme","object":"orders",
 "criteria":[{"field":"status","op":"eq","value":"paid"}]}

// Response (bare integer)
8432
```

### Range count

```json
{"mode":"count","dir":"default","object":"events",
 "criteria":[
   {"field":"severity","op":"gte","value":"3"},
   {"field":"created","op":"gte","value":"20260418000000"}
 ]}
```

### CLI shortcut

```bash
./shard-db count <dir> <obj> [criteria_json]
```

Omit the criteria argument to get the O(1) metadata count. Criteria must be a JSON array in a single shell-quoted argument:

```bash
./shard-db count acme orders '[{"field":"status","op":"eq","value":"paid"}]'
```

### When to prefer `aggregate`

If you want multiple counts (by status, by region, etc.) in one trip, use [`aggregate`](aggregate.md) with `group_by` instead of N round trips.

```json
{"mode":"aggregate","dir":"acme","object":"orders",
 "group_by":["status"],
 "aggregates":[{"fn":"count","alias":"n"}]}
```

## Bitmap-source errors

A count whose criteria drive through bitmap index sources fails with a single
error object when a bitmap file cannot be read; a shard that was never
written is logically empty and contributes zero. A raw popcount is never the
answer — bitmap candidates are validated through the record fetch as before.

Bitmap candidate collections prefer 8,192 actual slots within the existing
request budget, falling back to ordinary estimate-based sizing if only the
floor does not fit. If concurrent growth exhausts the admitted collection,
partial candidates are discarded and the complete original criteria run once
through the full-record scan with the original deadline. A btree-driven
single-leaf count whose candidate set exceeds `QUERY_BUFFER_MB` falls back to
a full-record count and returns the true number (never `0`). Allocation-budget
failures and real bitmap read errors retain their separate existing policies;
they are not insertion overflow.
