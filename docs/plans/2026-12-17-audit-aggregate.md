# Phase 3 slice 9: aggregate (count/sum/avg/min/max, group_by, having, order_by, limit, total, NQL aggregate)

Status: FIX PENDING REVIEW 2026-12-17 (executor deepseek, plan `2026-12-17-audit-slice9-fixes.md`); audit findings retained below.
Probes: `docs/plans/audit-artifacts/AUD-P9-probe1..6.py` (+ `.out`), live against scratch daemons (ports 49101-49106).

## Feature checklist (from aggregate.md)
- [x] probe1: 25 aggregate/field combinations x 9 group_by shapes x 7 criteria shapes, indexed (`ix`) vs unindexed (`nx`) object, plus all-32-aggregates and having/order_by/order/limit/total matrix (2578 cases), and a python model for count/sum groups
- [x] exactness, unsupported types, key-length limit, having validation, explain, NQL aggregate, CSV, ties, small top-N (probes 2-5)
- [x] scale (200k rows), `QUERY_BUFFER_MB`, timeouts, auth, concurrency (probe6)

## Findings

| ID | Sev | Area | Finding |
|---|---|---|---|
| AG-1 | **major (silent: rows missing from groups)** | `group_by` on a bitmap-indexed field (`enum`, `bool`) of an indexed object | LIVE-CONFIRMED (probe1). Records whose group field is NULL are dropped: `count` grouped by `e` on the indexed object returns 3 groups summing to 541 of 600 records; the identical unindexed object returns the extra `{"e":null,"a0":59}` group (same for `b`: 72 rows dropped). Applies to every aggregate function, with and without criteria, and to `having`/`order_by`/`total` (total undercounts groups). aggregate.md states NULL gets its own group and "indexed and scan paths return identical buckets". 70 of 2578 cases mismatch; every mismatch is a bitmap-indexed group field. Btree-indexed and unindexed group fields agree. |
| AG-2 | **major (silent: wrong shape)** | whole-table aggregate matching zero records, unindexed criteria field | LIVE-CONFIRMED (probe2/3). With no `group_by` and criteria that match nothing, the unindexed object answers `[]` (JSON) and a header-only CSV, while the indexed object answers `{"r":0,"a":null,"mi":null,"c":0}` / CSV row `0,0`. A client expecting the documented single object breaks on the unindexed path only. |
| AG-5 | **major (silent: wrong count)** | `count(field)` with no `group_by` and no criteria | LIVE-CONFIRMED (probe3, probe5; indexed and unindexed). Whole-table `count(field)` returns the record count for every fixed-width type (`int, short, long, float, double, numeric, bool, byte, enum, ipv4, ipv6, timestamp`): 100 where 40 records have the field. With a `group_by`, or with any criteria (even `k >= 0`), the answer is the correct 40, and `count` with `exists` also gives 40. varchar/date/datetime/datetimems/time/uuid are correct. Documented: "count(field) counts non-NULL values". Looks like a metadata shortcut for the empty-criteria whole-table case that ignores the field. |
| AG-3 | minor | `aggregates` cap | LIVE-CONFIRMED (probe2). 33 aggregates are accepted (docs: max 32, `MAX_AGG_SPECS`); the query succeeds on both objects. |
| AG-4 | minor (loud-ish / silent fallbacks) | parameter validation | LIVE-CONFIRMED (probe2/3/4). Silently accepted: `limit` 0/-1/"x"/null/[1]/true (default used), 1.5 (= 1), 3000000000; `order` "sideways"/5/null/""; `total:"yes"`, `explain:"yes"`; unknown `format` ("xml" -> JSON, "dict" -> JSON array), `delimiter` "ab" and the two-char text `\t` (falls back to comma); `group_by` as a string, duplicated fields (duplicate JSON keys, `{"g":..,"g":..}`) and 17+ fields; missing `alias` (defaults to the fn name, docs say required); duplicate aliases and an alias equal to a group field (duplicate JSON keys); `sum` with no field (answers 0; NQL `sum()` too); NQL `--order-by zz` (unknown alias ignored). Same family as FC-6/FC-7 (find/count strict-params fix in slice 8 did not cover aggregate). |
| AG-6 | note | float sums | probe2. `sum`/`avg` on `double` differ between indexed and unindexed objects in the last bit (0.6000000000000001 vs 0.6; 0.20000000000000004 vs 0.19999999999999998): summation order follows the scan. Docs say float retains binary-floating semantics; mention that results are not reproducible across plans. |

## Checked and fine (probe1)
- Indexed vs unindexed agree for every function/group/criteria combination except AG-1, including `count(field)`, int/long/double/numeric sums, avg, min/max on numeric, varchar and date, OR criteria, `having` with OR, `order_by` asc/desc with `limit` 1/3, and `total`.
- Python model: group counts and long/numeric sums agree for `g`, `h`, `e`, `b` apart from AG-1.

## Checked and fine (probes 2-5)
- Exact sums: long overflow cancel (`MAX+1-MAX = 1`), int/short/byte/bool/timestamp sums, numeric scale (`0.60`), avg int/long/numeric policy, empty-set `sum` 0 / `avg`,`min` null (indexed).
- Unsupported combinations error as documented (date/datetime/time/uuid/enum/ip sum/avg; varchar sum/avg); min/max on calendar and varchar; having validation (bad numeric, unknown field, missing value, null, non-array), unknown field/group_by/order_by errors, 511/512-byte group value limit error, unknown object/dir.
- NQL aggregate (raw wire) equals the JSON equivalent on 8 shapes x indexed/unindexed (count, sum/avg, filter, group-by, order-by `:desc`, limit, having, min/max, count(field)); NQL error messages are explicit.
- CSV: header row, group rows, empty-group-by, delimiter tab, `total` ignored. Explain returns a plan without executing; ties in `order_by` ordered by group value ascending; streaming top-N equals the general path on a small case; `total` with `limit`.

- Scale and caps (probe6, 200k rows, `QUERY_BUFFER_MB=8`): indexed and unindexed answers equal for whole-table sums, enum groups and filtered groups; high-cardinality group_by (200k and 50k groups, composite, CSV) answers the single query-buffer error, never a partial body; streaming top-N at limit 10000 succeeds within the cap while limit 10001 (general path) errors as documented; `timeout_ms` 1/5 answers `{"error":"query_timeout"}` on every shape.
- Auth (strict mode, JSON `auth` and NQL `--auth`): none/bogus refused; global rwx, global r, tenant rw all permitted for aggregate and explain.
- Concurrency (4 writers insert/update/delete + 4 readers, 20 s, ~43k-54k ops): zero reader errors, daemon alive, quiesced sum of group counts equals `count`.

## Not examined yet
macOS; multi-GB tables; TLS; bitmap-routed group-by on very large dictionaries; aggregate over joins (own slice); the AG-5 shortcut's source line (diagnostic is task 1 of the fix plan).
