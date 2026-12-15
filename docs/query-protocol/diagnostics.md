# Diagnostics

Observability endpoints — inspect server health, cache behavior, shard load, slow queries, tenant allowlist, schema catalog, file inventory.

## stats

Global server snapshot.

```json
{"mode":"stats"}
{"mode":"stats","format":"table"}
```

### Response (JSON)

```json
{
  "uptime_ms": 3612450,
  "marker_recovery_ran": 0,
  "connections": {"active": 4, "total": 18231},
  "in_flight_writes": 0,
  "ucache":    {"used": 0, "total": 0, "bytes": 0, "hits": 0, "misses": 0},
  "bt_cache":  {"used": 48,  "total": 1024, "bytes": 2097152,    "hits": 923104,  "misses": 847},
  "commit": {"count": 483102, "lock_hold_us_total": 19324080, "lock_hold_us_avg": 40, "sync_us_total": 8213904, "sync_us_avg": 17},
  "slow_queries": [
    {"mode":"find","object":"orders","duration_ms":1347,"at":"20260418153012"}
  ]
}
```

`bt_cache.total` is **derived** as `FCACHE_MAX / 4` since 2026.05.1 — it is no longer configurable. Setting `BT_CACHE_MAX` in db.env emits a stderr warning and is ignored.

`marker_recovery_ran` is `1` if the durability marker recovery sweep replayed at least one in-flight commit during this process's startup (i.e. the previous process was killed mid-commit), `0` otherwise. Check this after any unclean shutdown/restart.

`commit` covers durability-window instrumentation (single-record insert/update and each bulk window, up to `BULK_COMMIT_WINDOW` records): `count` is the number of commit windows executed since server start; `lock_hold_us_total`/`lock_hold_us_avg` is wall-clock time spent inside the commit call (a proxy for time under the per-shard kf writer lock — the caller-side timing spans the whole call, which for bulk workers sums every window in that call); `sync_us_total`/`sync_us_avg` is the subset of that time spent specifically inside marker publication/clear and targeted kf-slot-sync primitives. A commit whose lock-hold exceeds `SLOW_QUERY_MS` also logs a `durability`-subsystem WARN line, separate from the whole-request slow-query log.

### Response (table)

Human-readable block with the same numbers. Use `format:"table"` from the CLI; JSON from code.

### What to watch

- **`ucache` hit rate** — kept in the export for back-compat; idle on a slotcask install. Reads route through `kfcache` + `segcache` (under the same `FCACHE_MAX` budget) which aren't surfaced as separate JSON fields yet. Watch `bt_cache` instead.
- **`bt_cache` hit rate** — below 90% for indexed queries = `FCACHE_MAX` too low (raises bt_cache too, since it's derived). The universal read-cache metric.
- **`in_flight_writes`** — should drain quickly. Sustained high = bottleneck (disk, lock contention). A running `backup` counts.
- **`slow_queries` ring** — the last 64 queries exceeding `SLOW_QUERY_MS`. See also `slow-*.log` for history.
- **`commit.lock_hold_us_avg` / `sync_us_avg`** — rising average = growing contention or a slower disk under the kf writer lock. `sync_us_avg` isolates the marker-fsync/targeted-sync cost specifically; if it dominates `lock_hold_us_avg`, the bottleneck is fsync latency, not lock contention.
- **`marker_recovery_ran`** — `1` after a crash-recovered startup; correlate with logs around that restart to confirm what was replayed.

CLI:

```bash
./shard-db stats
```

Prints table format by default.

## stats-prom

Same counters as `stats`, but rendered as **Prometheus text-format exposition**. Drop straight into your scrape pipeline — no shim, no jq.

```json
{"mode":"stats-prom"}
```

### Response

```
# HELP shard_db_uptime_seconds Time since server start.
# TYPE shard_db_uptime_seconds gauge
shard_db_uptime_seconds 3612.450
# HELP shard_db_active_threads Worker threads currently servicing requests.
# TYPE shard_db_active_threads gauge
shard_db_active_threads 3
# HELP shard_db_in_flight_writes Write/schema requests currently executing.
# TYPE shard_db_in_flight_writes gauge
shard_db_in_flight_writes 0
shard_db_ucache_used 0
shard_db_ucache_capacity 0
shard_db_ucache_bytes 0
shard_db_ucache_hits_total 0
shard_db_ucache_misses_total 0
shard_db_bt_cache_used 48
shard_db_bt_cache_capacity 1024
shard_db_bt_cache_bytes 2097152
shard_db_bt_cache_hits_total 923104
shard_db_bt_cache_misses_total 847
shard_db_slow_query_threshold_milliseconds 500
shard_db_slow_query_total 17
shard_db_commit_total 483102
shard_db_commit_lock_hold_microseconds_total 19324080
shard_db_commit_sync_microseconds_total 8213904
```

CLI:

```bash
./shard-db stats-prom
```

Wire it into Prometheus with a small textfile-exporter cron, or expose `/metrics` from a thin sidecar that runs `stats-prom` on each scrape. See [Operations → Monitoring](../operations/monitoring.md).

## shard-stats

Per-keyfile load factor and slot count.

```json
{"mode":"shard-stats","dir":"<dir>","object":"<obj>"}
{"mode":"shard-stats","dir":"<dir>","object":"<obj>","format":"table"}
{"mode":"shard-stats","dir":"<dir>"}              // all objects in dir
{"mode":"shard-stats"}                            // all objects everywhere
```

### Response

```json
{
  "splits":128, "keyfiles":128,
  "total_records":25000000, "total_bytes":1610612736,
  "keyfiles": [
    {"keyfile":0,"slots":524289,"records":202573,"load":0.386,"bytes":12582936},
    {"keyfile":1,"slots":524289,"records":203451,"load":0.388,"bytes":12582936}
  ],
  "avg_rec_per_shard":195312, "max_grows":1
}
```

Each row describes one keyfile shard (`data/kf/NNN.kf`) — the key→location index. Data segments under `data/streams/NNN/*.dat` are not surfaced here. `slots` is kf entry capacity; `records` is live entries (= live record count); `load` is `records/slots`; the kf auto-resplits when `load` crosses 0.75. `max_grows` is doublings observed past the splits-tier initial capacity.

A `hint` member (a `hint:` line in table format) carries advice such as a recommended `vacuum --splits=N`. Since 2026.11.3, a shard whose header has `deleted > total` (wrapped counters) reports `records` 0 for that shard instead of a ~4e9 underflow, and the hint becomes `kf counters wrapped on N shard(s) (deleted > total); run vacuum` (it overrides other hints).

### What to watch

- **Load over 0.75** — kf shard about to resplit; doubling cost is paid inline by the next writer.
- **Large skew across rows** — hash isn't evenly distributing. Usually a sign of an adversarial key distribution; `vacuum --splits N` can rebalance.
- **`avg_rec_per_shard` steadily climbing** — re-split with `vacuum --splits=N`.

CLI:

```bash
./shard-db shard-stats default users
./shard-db shard-stats default
./shard-db shard-stats
```

## vacuum-check

Scan every object and flag ones that need `vacuum` — where tombstoned ≥10% AND total ≥1000. Counts and the recommendation are computed in 64-bit (2026.11.3; objects past ~21 million tombstones or ~214 million records used to overflow and were never recommended). The auto-vacuum thread uses the same rule.

```json
{"mode":"vacuum-check"}
```

### Response

```json
[
  {"dir":"acme","object":"orders","count":15203,"orphaned":2108,"vacuum":true},
  {"dir":"default","object":"users","count":1042,"orphaned":87,"vacuum":false}
]
```

CLI:

```bash
./shard-db vacuum-check
```

Use to build a nightly cron that vacuums objects flagged as needing it.

## db-dirs

List allowlisted tenant directories.

```json
{"mode":"db-dirs"}
```

Response: `["default","acme","engineering"]`.

CLI:

```bash
./shard-db db-dirs
```

## list-objects

Enumerate every object inside a tenant directory.

```json
{"mode":"list-objects","dir":"acme"}
```

Response:

```json
["customers","invoices","products"]
```

The result is alphabetical and reflects on-disk schema (any directory under `<dir>/` containing a `fields.conf`). Used by `shard-cli` to populate the object-picker; reach for it any time you need a programmatic catalog walk.

## describe-object

Read-only schema + index + count snapshot for a single object. No locks taken.

```json
{"mode":"describe-object","dir":"acme","object":"invoices"}
```

Response:

```json
{
  "dir": "acme",
  "object": "invoices",
  "splits": 64,
  "max_key": 128,
  "value_size": 412,
  "fields": [
    {"name":"customer","type":"varchar","size":80},
    {"name":"amount","type":"numeric","precision":12,"scale":2},
    {"name":"status","type":"varchar","size":16},
    {"name":"created","type":"datetime"}
  ],
  "indexes": ["customer","status","status+created"],
  "counts": {"live": 152031, "tombstoned": 412}
}
```

Tombstoned fields are reported with a `removed:true` flag so the caller can distinguish them from live columns.

## list-files

Paginated, alphabetical inventory of stored files for one object. Optional `prefix` filter.

```json
{"mode":"list-files","dir":"acme","object":"invoices","prefix":"2026-","offset":0,"limit":100}
```

Response:

```json
{
  "files": ["2026-01-summary.pdf","2026-02-summary.pdf", ...],
  "total": 245,
  "offset": 0,
  "limit": 100
}
```

`total` is the unpaginated match count (after `prefix` filtering). Single `opendir(<obj>/files)` + `readdir` loop — O(file count). Comfortable up to several million files on ext4/XFS; beyond that, use a separate index.

## size

Disk bytes used by one object's data and index files (same block accounting as `du -sb`).

```json
{"mode":"size","dir":"<dir>","object":"<obj>"}
```

Response: a bare integer (bytes). Since 2026.11.3 the object's `backup/` directory is **not** counted (a backup is not object data; `size` used to double after a backup). A leftover `<obj>/.rebuild_txn.done` from a failed post-commit cleanup is counted until the next rebuild of the object or the next start removes it.

Record counts: `count` (live records) and `orphaned` (tombstoned slots awaiting `vacuum`) answer bare integers from the keyfile headers (O(1), always current) and print 64-bit values. `recount` was removed in 2026.11.3; use `count`.

## Auth administration

Token + IP management. Always **server-admin scope** — callable only from a trusted IP or with a global `rwx` token, regardless of which scope the token being managed has.

### Tokens

```json
{"mode":"add-token","token":"<value>"}                                    // global rw (default)
{"mode":"add-token","token":"<value>","perm":"r"}                         // global read-only
{"mode":"add-token","token":"<value>","dir":"acme","perm":"rwx"}          // tenant admin
{"mode":"add-token","token":"<value>","dir":"acme","object":"invoices"}   // per-object rw
{"mode":"remove-token","token":"<value>"}
{"mode":"remove-token","fingerprint":"abcd...wxyz"}                       // remove by fingerprint
{"mode":"list-tokens"}
```

Default `perm` is `rw` (least-privilege — admins opt into `rwx`). Valid values: `r`, `rw`, `rwx`. `object` scope requires `dir`.

A token value must round-trip through `tokens.conf`: 1-255 bytes, no `:`, no control characters, not starting with `#`, no leading or trailing space or tab; otherwise `{"error":"invalid token value (...)"}` (such values used to be accepted and silently stop working at the next restart).

Calling `add-token` with a token that already exists **in the same scope** changes its perm: the new perm is written to that scope's `tokens.conf` first and takes effect only if the write succeeded (otherwise `{"error":"token not persisted: ..."}` and the old perm stays in force). Calling it with a token that exists in a **different scope** is refused with `{"error":"token exists in another scope; remove it first"}`; use `remove-token` then `add-token` to move a token.

`list-tokens` returns one entry per token:

```json
[
  {"token":"abcd...wxyz","scope":"global","perm":"rwx"},
  {"token":"e123...4567","scope":"acme","perm":"rw"},
  {"token":"f456...8901","scope":"acme/invoices","perm":"r"}
]
```

Full tokens are never echoed — just a 4-char-prefix-and-suffix fingerprint. Pass that fingerprint back as `fingerprint` in `remove-token` if you don't have the original token value.

See [Concepts → Multi-tenancy](../concepts/multi-tenancy.md) for the scope + permission model.

### Tenant directories

```json
{"mode":"add-dir","dir":"newtenant"}
{"mode":"remove-dir","dir":"oldtenant","check_empty":true}
```

`add-dir` creates the directory under `$DB_ROOT` and appends to `dirs.conf`. `remove-dir` defaults to refusing if the directory still has objects; pass `"check_empty":false` to force.

### IP allowlist

```json
{"mode":"add-ip","ip":"192.168.1.10"}
{"mode":"remove-ip","ip":"192.168.1.10"}
{"mode":"list-ips"}
```

IPs persist to `$DB_ROOT/allowed_ips.conf`. Localhost (`127.0.0.1`, `::1`) is trusted by default — set `DISABLE_LOCALHOST_TRUST=1` in db.env for strict mode.

### Security note

Token-management endpoints inherit auth: anyone with a global `rwx` token (or from a trusted IP) can rotate tokens or add IPs. Gate sensitive environments by:

1. Limiting `allowed_ips.conf` to your management host only.
2. Enabling native TLS (`TLS_ENABLE=1`) or fronting with a TLS proxy.
3. Issuing operator credentials as global `rwx` and downstream credentials as tenant- or object-scoped `r`/`rw`.

## Slow query log

Queries exceeding `SLOW_QUERY_MS` (default 500 ms, floor 100 ms) are logged to:

- **In-memory ring** — last 64, visible via `stats`.
- **On-disk** — `$LOG_DIR/YYYY-MM-DD-slow.log`, one line per slow query with timestamp, mode, object, duration, abridged criteria.

Disable with `SLOW_QUERY_MS=0`. Raise the floor if your baseline queries routinely cross 100 ms — otherwise the log drowns in noise.

## Log files

- `info-YYYY-MM-DD.log` — structured info events (server start/stop, schema mutations, vacuum runs).
- `error-YYYY-MM-DD.log` — errors (auth failures, malformed requests, write errors, crashes).
- `YYYY-MM-DD-slow.log` — slow query ring, persisted.

`LOG_RETAIN_DAYS` auto-prunes older files. `0` = keep forever.

## What's not here

- Historical metrics (time-series) — `stats` / `stats-prom` are snapshots. Scrape periodically into Prometheus, InfluxDB, etc.
- Alerting — no built-in. Pair with your existing stack.
- Per-query tracing — `slow-*.log` is the closest thing today.
