# Phase 3 slice 13: diagnostics (probe phase)

Status: PROBE PHASE COMPLETE 2026-12-19 (no fixes made; nothing under `src/` touched). Branch `fix/audit-diagnostics`, cut from main after PR #428.
Probes: `docs/plans/audit-artifacts/AUD-P13-probe1..5.py` (+ `.out`), harness `AUD_P13_common.py`; private scratch daemons on ports 28601-28607. Probe 1 = shapes/escaping, 2/2b = auth matrix (localhost trust off), 3 = slow-query ring, 4 = diagnostics racing create/insert/delete/vacuum/truncate/drop and token/IP churn (~10k requests), 5 = diagnostics during a 250k-record reshard.
Modes covered: `stats` (json/table), `stats-prom`, `shard-stats` (object, dir, all; json/table), `vacuum-check`, `db-dirs`, `list-objects`, `describe-object`, `list-tokens`, `list-ips`. `estimate-index` was fixed in slice 4 (E-1).
Code: `src/db/server.c` (`mode_admin_level`, `is_authorized`, stats / stats-prom / vacuum-check / shard-stats / db-dirs / list-tokens / list-ips branches, describe-object lock), `src/db/query_maint.c` `cmd_shard_stats`, `src/db/query_schema.c` `cmd_list_objects`/`cmd_describe_object`, `src/db/storage.c` `resolve_counts*`, `src/db/slotcask.c` `slotcask_sum_kf_totals`, `src/db/config.c` `log_slow_query`.

## Findings

| ID | Sev | Area | Finding |
|---|---|---|---|
| DG-1 | minor (availability) | `shard-stats <dir> <object>` | LIVE-CONFIRMED (probe5). The single-object form runs inside the generic per-object `objlock_rdlock` block, so during a rebuild (`vacuum --splits`, compact, add-field, truncate) it blocks until the rebuild commits: 11.3 s behind a 250k-record reshard, and for a large object it holds a worker thread for as long as the rebuild runs (a monitoring poll per minute can pin the pool). `shard-stats` (all/dir), `vacuum-check`, `stats`, `list-objects` answered in 0.00 s in the same window. `cmd_shard_stats` needs no registry or lock: it reads the schema cache and `pread`s kf headers (same lock-free contract as `slotcask_sum_kf_totals`). Fix: dispatch the single-object form before the lock block, like the all-objects form. |
| DG-2 | minor (race) | `shard-stats` all/dir | Code-read. The branch walks `g_dirs`/`g_dirs_used` without `g_dirs_lock`; `db-dirs` and `vacuum-check` snapshot under the lock, `add-dir`/`remove-dir` mutate under it. A concurrent `remove-dir` can tear a name mid-`strcmp`/`snprintf` (TSan finding in principle; no crash seen in probe4, which did not churn dirs). Fix: same snapshot as `vacuum-check`. |
| DG-3 | minor (docs) | `stats` | `diagnostics.md` and `operations/monitoring.md` document `connections`, `ucache`, `slow_queries[]`; the daemon emits `active_threads`, no `connections`/`ucache`, and `slow_query:{threshold_ms,count,recent:[{ts_ms,duration_ms,mode,dir,object,query}]}`, plus the `commit` phase counters (`windows_total`, `marker_publish_*`, `segment_*`, `bulk_*`, `index_sync_*`, `marker_clear_us_total`) the docs omit. |
| DG-4 | minor (docs) | `stats-prom` | Docs list `shard_db_ucache_*` (never emitted) and omit the 12 phase counters (`shard_db_commit_windows_total`, `..._marker_publish_*`, `..._segment_*`, `shard_db_bulk_*`, `..._index_sync_*`, `..._marker_clear_*`). |
| DG-5 | minor (docs) | `list-objects` | Docs: bare alphabetical array, "any directory containing `fields.conf`". Actual: `{"dir":"default","objects":["a","b","zeta","alpha","mid"]}` in `schema.conf` (creation) order, registered objects only. `shard-cli` reads the real shape; clients written to the docs fail. |
| DG-6 | minor (docs) | `describe-object` | Docs: "No locks taken", fields `value_size` and `counts:{live,tombstoned}`, `removed:true`. Actual: takes the object rdlock; fields `max_value`, `slot_size`, `streams`, `declaration_layout`, `auto_key`, `record_count`; per-field `spec`/`capacity`/`bare`. |
| DG-7 | minor (docs/shape) | `shard-stats` | Output has two members named `keyfiles` (count, then the array); strict-duplicate parsers reject it and last-wins parsers lose the count. Documented example shows it, so renaming the count is breaking: document it (and that unknown `dir` answers `[]`, all/dir form is `[{dir,object,stats}]`, table form is plain text not JSON). |
| DG-8 | minor | all-objects forms | probe4/5. `vacuum-check` / all `shard-stats` list an object, then it is dropped before the count read: each such race logs `slotcask_registry: open failed for <path>` (6 lines in probe4) and, mid-rebuild, `shard-stats` mixes states (`"splits":8,"keyfiles":16`). No crash, no invalid JSON, no leftover directory (the JN-3 file-recreation pattern did not reproduce: every dropped object left no tree and no `.trash` entry). Document as best-effort; optional: stat `fields.conf` again before reading counts. |

## Checked and fine
- Auth (probe2/2b, localhost trust off): `stats`, `stats-prom`, `db-dirs`, `vacuum-check`, `shard-stats` (every form), `list-tokens`, `list-ips` are denied to tenant, object and global `r`/`rw` tokens, and to anonymous callers; `list-objects` is scoped to the token's dir (denied for other dirs, no dir, and object tokens); `describe-object` honours dir/object scope. No cross-tenant name leak through `dir` on any server-scope mode.
- Concurrency (probe4, ~10k diagnostic requests against create/insert/delete/vacuum compact/truncate/drop and 300 add/remove token+IP cycles): zero invalid JSON replies, no crash, no hang, no leftover object directories or `.trash` entries, daemon healthy.
- `list-tokens` never echoes a token (first4...last4; tokens up to 16 bytes show `****`); `list-ips` shape; duplicate `add-token` in the same scope updates the perm.
- JSON/escaping: `list-objects`/`describe-object`/`shard-stats` errors for hostile `dir`/`object` (`a"b`, `../x`, NUL-free control cases) stay valid JSON; slow-query ring text is escaped for `query` and reachable only with a valid dir/object/mode (probe3: weird names are rejected before they can be slow; the `stats` caller is server-admin anyway).
- Counts: 64-bit paths (`get_live_count_ll`, `get_deleted_count_ll`), wrapped kf counters (SS-1) reported with a hint; `vacuum-check` thresholds via `vacuum_recommended`.

## Out of scope / not covered
Multi-billion-record shard-stats values (uint32 per-shard clamp is documented in the code), TLS transport, `shard-cli` panels beyond the request shapes, the embedded API.

## Proposed fixes (need approval)
1. DG-1 + DG-2: `shard-stats` single-object dispatched lock-free; snapshot `g_dirs` under `g_dirs_lock` in the all-objects form. Tests: `test-diag-shard-stats-no-block` (hold `objlock_wrlock` on the object, assert the request returns), a dirs-snapshot unit if feasible.
2. DG-3..DG-7: docs sync (`diagnostics.md`, `operations/monitoring.md`, `error-codes`/`changelog` entry).
3. DG-8: optional re-stat guard; otherwise document.
