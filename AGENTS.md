# AGENTS.md

User-facing docs live under `docs/`.

@CORE-PROCESS.md

## Standing exceptions for this repo

- **Execution mode:** leave work **uncommitted** after plan execution — the reviewing agent + human MUST review the raw `git diff` first; nothing is committed until that review pass is done.
- **String appends:** never `off += snprintf(buf + off, cap - off, ...)`; use `SB_APPEND` (db/cli), `BENCH_SB_APPEND` (bench) or `tappendf` (`src/test/bappend.h`). `scripts/check-unsafe-appends.sh` (run by `build.sh`) fails the build otherwise.
- **Build/test commands for plans:** build with `SKIP_TESTS=1 ./build.sh`; test with `./build/bin/shard-db-test run[-all]`.
- **Normal full-suite parallelism:** run the normal (non-sanitizer) suite as `./build/bin/shard-db-test run-all --jobs 8` (raised from 4 on 2026-11-16; watch `free -h`/`/tmp` on the first run and drop back to 4 on any OOM or unexplained empty-response failures; CI workflows stay at 4). Test scratch dirs under `/tmp` are tmpfs (RAM); an all-core run exhausts memory on this workstation. Remove `/tmp/shard-db-*` after every run. (The ASan+UBSan gate below uses `--jobs 6`; TSan uses `--jobs 3`; CI workflows stay at 4 / 4 / 2.)
- **Dynamic-safety tooling for this repo (pre-push gate; this local run is what discharges CORE-PROCESS.md's "Definition of done" gate at hand-back):** ASan+UBSan and TSan, via `BUILD_MODE`. Run both **once per branch, after ALL fixes are done, immediately before pushing to git / opening the PR — never between individual fix rounds.** A mid-loop sanitizer run is wasted work: the next fix invalidates it, and each intermediate round needs only the normal full suite (plus targeted case runs) — the full suite stays mandatory for every change. The gate still covers every diff that touches locks, shared/cached state (kfcache, segcache, bitmap cache, btree cache), object lifetimes, or background threads; those diffs must have a passing local run of both suites before the branch is pushed — not deferred to CI. ASan+UBSan uses `--jobs 6` (an all-core ASan run exhausted memory on this workstation on 2026-11-13: the kernel OOM-killed desktop processes and 35 checks failed with empty responses). TSan is resource-constrained on this workstation and must use `--jobs 3` for every full-suite invocation (raised from 2 on 2026-11-16). Run each full suite **three consecutive times when the diff touches locks, atomics, shared/cached state, object lifetimes or background threads** (races are probabilistic; repeats raise detection), and **once** otherwise (docs, test-only, dependency bumps, plain bounds/initialisation hardening). Load-sensitive timing failures are CI's job, not the local gate's — do not chase them by repeating local runs:
  - `BUILD_MODE=asan SKIP_TESTS=1 ./build.sh`, then fresh runs (one or three, per the rule above) of `./build/bin/shard-db-test run-all --jobs 6` (no env options needed — see below).
  - `BUILD_MODE=tsan SKIP_TESTS=1 ./build.sh`, then fresh runs (one or three, per the rule above) of `TSAN_OPTIONS="second_deadlock_stack=1:print_stacktrace=1" ./build/bin/shard-db-test run-all --jobs 3` (no suppressions file — `.tsan.supp` was eliminated 2026-08-30; every prior finding is fixed or restructured).
  - **Strictness is baked into the asan build** (`-fno-sanitize-recover=undefined`): UBSan runtime errors abort at the point of error, ASan halts on the first memory error, and LSan fails the exit code on leaks — a plain `run-all --jobs 4` (no env options) is the gate. **No `halt_on_error=0` anywhere in gate invocations**: findings must fail the run, not print and continue (a collect-all gate masks leaks/runtime errors behind tolerated child exit codes; the 2026-08-27 ASan gate passed 3× that way while `slotcask_bulk_fetch_resolved` leaked on every call). If a finding aborts a daemon mid-suite, that is the gate working; fix it, then rerun. Reruns after each fix surface subsequent findings. TSan needs no equivalent flag — its default already exits nonzero when any report fired (suppressed findings excluded). Debugging aid only: `UBSAN_OPTIONS=print_stacktrace=1` adds a call stack to UBSan's one-line report.
  - **How leaks fail a case:** workers leave through `_exit` and daemon exit status is not checked, so the test runner leak-checks each worker itself and collects daemon reports through `ASAN_OPTIONS=log_path` (`test-san-gate` proves both). A daemon that is SIGKILLed is not leak-checked.
  - New findings get root-caused and either fixed now (if simple — see CORE-PROCESS.md's "never paper over issues") or written up as a `docs/plans/<date>-<slug>.md` and, only if deliberately deferred, added to `.tsan.supp` with a named-function suppression and a full rationale paragraph — never a blanket suppression, never "not a real bug" without justification.
  - CI (`.github/workflows/sanitizers.yml`, `.github/workflows/tsan.yml`) runs both against the full suite as a backstop, not a substitute for the local run above.


## Overview

shard-db is a high-performance database in C. Single static binary, single process, no external dependencies. Typed binary records, B+ tree indexes, joins, aggregates, CAS, multi-threaded TCP server with optional native TLS 1.3. Linux x86_64 / ARM64 + macOS (Apple Silicon, 2026.05.4+).

## Build & test

```bash
./build.sh                                        # builds + runs the C test suite at the end (set SKIP_TESTS=1 to skip)
./build/bin/shard-db-test run-all                 # all registered C tests; transport varies by case
./build/bin/shard-db-test run-all --filter <substr>   # narrow the run
./build/bin/shard-db-test run <name>              # single case (e.g. test-or-logic)
./build/bin/shard-db-test list                    # list registered cases
```

C test cases live under `src/test/cases/test_*.c`. Each links via `TEST_REGISTER` static-init; names mirror the case file. `run-all` uses separate worker processes by default, while `--jobs 1` runs cases sequentially in one process. Cases that exercise the server or wire response start an isolated daemon on a free port and tmpdir. Setup-only and unit cases may instead reuse the process-local `ShardDb` initialized by the runner; those cases must remove any objects they create so the sequential path stays isolated. `SKIP_TESTS=1 ./build.sh` builds without running the suite.

Bench cases live in `src/bench/bench_*.c`, run via `./build/bin/shard-db-bench`. **The user runs benches**; do not run them to validate perf.

## Source layout

### Daemon (`src/db/`)

- `types.h` — shared types, externs, function declarations
- `util.c` — JSON helpers, `b64_encode/decode`, `valid_filename`
- `config.c` — db.env, schema/index/dirs caches, typed-field encode/decode (`encode_field_len`)
- `storage.c` — xxh128 hashing, GET/INSERT/DELETE, CAS helpers, slotcask registry access, `build_idx_path`, `compute_addr`
- `index.c` — per-shard B+ tree wrappers (`btree_idx_*`), parallel indexing, `reindex_clean_legacy`
- `query.c` — criteria matching, planner core, find/count orchestration
- `query_aggregate.c` — aggregate operations, group-by, having, top-N, hash tables
- `query_join.c` — join planning, resolution, lookup, and result emission
- `query_plan.c` — compiled criteria, match_typed*, criteria tree parser, planner (plan_filter), cmd_explain
- `query_maint.c` — maintenance ops (vacuum, truncate, backup/restore, size/orphaned, estimate-index, etc.)
- `query_schema.c` — schema mutations (create/drop object, edit/add/remove fields/indexes)
- `query_bulk.c` — bulk insert/delete/update
- `query_find.c` — scan helpers, fetch, keys, exists, CSV output, file ops
- `query_internal.h` — shared cross-TU prototypes, types, and enums
- `server.c` — multi-threaded TCP server (poll-based accept + thread pool), JSON dispatch, auth, stats, optional TLS
- `tls.c / tls.h` — OpenSSL wrapper; `tls_fopen()` wraps `SSL *` as a stdio `FILE *` via fopencookie/funopen so existing OUT() / fgets() call sites stay untouched
- `btree.c / btree.h` — B+ tree (page-based, prefix-compressed leaves, mmap'd, `BtRangeIter`, unified `bt_acquire/bt_release`)
- `objlock.c` — per-object rwlock (normal ops share; vacuum/rebuild exclusive)
- `pathidx.c / pathidx.h` — path → slot hash index shared by the four file caches
- `keyset.c` — lock-free open-addressed hash table of 16-byte xxh128 keys (OR-union + AND-intersect candidates)
- `main.c` — CLI entry point
- `slotcask.c / slotcask.h` — keyfile + segment storage engine (kfcache, KFM2 commit markers, free-slot pools, bulk commit windows)
- `durability.c`, `durability_epoch.c` — fsync/rename publish helpers and path-keyed durability epochs (coalesced syncs)
- `bitmap.c / bitmap.h`, `btheal.c / btheal.h` — bitmap indexes and the btree/bitmap self-heal (heal markers, planner gating)
- `trigram.c / trigram.h` — trigram index helpers for `like`/`contains`
- `typed_row.c`, `packed_record.c`, `type_desc.c`, `typed_index.c`, `scalar_grammar.c`, `schema_wire.c` — packed record layout, type descriptors, typed index keys, scalar/NULL grammar, schema wire form
- `typed_bulk_insert.c`, `packed_csv_command.c`, `typed_read_command.c` — typed bulk-insert (JSON/CSV sources, bounded by `QUERY_BUFFER_MB`), CSV commands and typed reads
- `decnum.c`, `decimal_order.c`, `agg_exact.c` — exact `numeric` arithmetic, order-preserving decimal keys, exact aggregates
- `nql.c` — NQL filter-string parser used by the CLI shortcuts
- `parallel.c`, `io_direct.c`, `simd.c` — compute thread pool, O_DIRECT aligned scan reads, AVX2 string primitives
- `connio.h` — shared TCP+TLS send/recv loops (daemon and shard-cli)
- `embedded.c`, `shard_db.h` — in-process embedded API (`shard_db_open` / `shard_db_query`), used by benches, tests and the npm package; `tls_stub.c` is its no-OpenSSL stub
- `test_control.c`, `btree_test.c` — test-build-only control channel and btree unit harness

### shard-cli (`src/cli/`)

Separate ncurses TUI binary; links no daemon source. Speaks the same TCP+TLS wire; reads `HOST`/`PORT`/`TLS_*`/`TOKEN` from env (source `db.env` first).

`cli.h` (decls), `conn.c` (self-contained TCP+TLS client), `req.c` (insert/update request builders + JSON escaping; also linked into the test binary), `widgets.c` (menu/picker/form/modals/status), `views.c` (panels + tiny JSON parser + `describe_object()` cache + criteria builder), `main.c` (entry, env load, top-level dispatch).

Top-level menus: Server / Browse / Query / Schema / Maintenance / Auth / Stats. Builds to `./shard-cli` and `build/bin/shard-cli`.

## Configuration files

- `db.env` — `DB_ROOT`, `PORT`, `TIMEOUT`, `LOG_*`, `THREADS`, `WORKERS`, `GLOBAL_LIMIT`, `MAX_CONCURRENT_QUERIES`, `MAX_REQUEST_SIZE`, `FCACHE_MAX`, `BT_CACHE_MAX = FCACHE_MAX/4`, `QUERY_BUFFER_MB`, `INDEX_BUILD_BUDGET_MB`, `DISABLE_LOCALHOST_TRUST`, `TOKEN_CAP`, `SLOW_QUERY_MS`, TLS knobs (`TLS_ENABLE`, `TLS_CERT`, `TLS_KEY`, `TLS_CA`, `TLS_SKIP_VERIFY`, `TLS_SERVER_NAME`). Full reference: [docs/getting-started/configuration.md](docs/getting-started/configuration.md).
- `$DB_ROOT/tokens.conf` — global tokens. Line format `token[:perm]`, `perm ∈ {r, rw, rwx}`, no suffix = `rwx`.
- `$DB_ROOT/<dir>/tokens.conf` — per-tenant tokens (same format).
- `$DB_ROOT/<dir>/<obj>/tokens.conf` — per-object tokens (same format).
- `$DB_ROOT/allowed_ips.conf` — global trusted IPs (skip token check).
- `$DB_ROOT/dirs.conf` — allowed tenant directories.
- `$DB_ROOT/schema.conf` — `dir:object:splits:max_key:2:streams[:auto_key=<mode>]`. The literal `2` is the engine-version slot, kept in the on-disk format for forward compatibility; this binary refuses any other value at load (legacy v1 objects must be upgraded via 2026.05.4's `./migrate` first). `auto_key=uuid` → 16-byte UUIDv4 keys; `auto_key=seq(<name>)` → 8-byte int64 BE keys from the named sequence. `max_value` is derived from `fields.conf` (sum of typed-field byte lengths) and `slot_size = 24 + max_key + max_value` rounded up to 8, floor 32.
- `$DB_ROOT/schema.conf.lock` — flock guard (never renamed) for the single `schema.conf` editor `schema_conf_edit` (create / drop / restore install / reshard; tmp + `durability_publish_replace`). `$DB_ROOT/.trash/` — `drop-object` journal: `<nonce>.drop` intents (tab-separated `v1 dev ino fields_ino dir object trashname`) plus the tree being removed; `drop_recover_all` replays leftovers forward at startup (identity-guarded), before any other recovery. Empty at rest.
- `$DB_ROOT/<dir>/<obj>/fields.conf` — `name:type[:size|P,S][:default=...]`.

## Storage model (high-level)

Two on-disk layers per object (under `<db_root>/<dir>/<object>/`):

- **Keyfile shards** (`data/kf/NNN.kf`, decimal, zero-padded to 3 digits — `%03d`, so ids ≥1000 take 4; bitmap files (`NNN.bm`) and `.bmfix` markers are lowercase hex, max `MAX_SPLITS=4096`): open-addressed hash table mapping each key's xxh128 hash to its segment location. Each entry is a 24-byte slot header (16B hash, 2B key_len, 1B flag, 1B stream_id, 4B file_id) + key bytes. `flag`: 0=empty, 1=live, 2=tombstone. Shard routed by `hash[0..1] % splits`.
- **Segment files** (`data/streams/NNN/NNNNNN.dat`): append-only rotating files, one stream per the object's `streams` schema field. Each segment record is 24B header (16B hash, 2B key_len, 1B flag, 1B reserved, 4B vlen) + key bytes + value bytes, at the record's **actual size** rounded up to 8 bytes (variable-length records); a rewrite may reuse a larger tombstoned slot from the stream's size-bucketed free pool, leaving zero-filled padding. This is what the sequential reindex scan reads via `seg_scan_o_direct`.
- **Addressing**: kf shard = `hash[0..1] % splits`; slot = `hash[2..5] % slots_per_shard`, linear probing; segment stream = `hash[15] % num_streams` (hash-routed so a key's insert/update history stays in one stream, maximising free-pool slot reuse).
- **Dynamic growth**: at a projected ≥75% kf load the shard doubles `slots_per_shard` **in place** (per-shard, no global rehash; pre-grow targets ≤75%, inline resplit fires at 75%) up to the **per-shard growth ceiling of 2^31 slots** (2026-12-02 ENG-13; a shard holds at most about 1.6 billion records at the 75% trigger, so an object at the `splits = 4` floor holds at most about 6.4 billion records — the ceiling scales as splits × 1.6 billion). At the cap, request-path writes that need a new slot on the shard are refused until the operator reshards (`vacuum --splits=N`) or uses a new object: bulk stages fail closed with a rate-limited `KF_SHARD_CAP` log line and a per-record "kf shard full" error naming the limit, and single NEW-key inserts (including ones that would reuse a tombstone) are refused at ≥75% load (single-write updates of existing keys and marker replay continue; bulk stages refuse every write to the shard, updates included). Below the cap the only refusal is the transient one (a failed bitmap remap puts growth on a 5 s back-off, or resplit I/O fails): the affected bulk-insert stage then fails closed with `BULK_STAGE_UNGROWN` and its records are retried by the client, rather than committing into an under-sized table. `MAX_SPLITS=4096` caps shard *files*, not slots; the nightly auto-reshard sweep (default on) widens objects whose record counts outgrow their splits, and a `RESHARD-HINT` log line fires inline when the sizing table says they have — at normal sizing the ceiling is never reached.
- **Bitmap slot coherence**: bitmap bit `i` of shard `s` is "kf slot `i`". Every keyfile rebuild (growth resplit, `slotcask_compact_kf`) goes through `kfcache_resplit_locked`, which, after the keyfile msync, takes the shard's bitmap writer locks in canonical path order (`bm_open_many_ro` order; every multi-bitmap lock holder except the bulk-insert window uses it), writes a slot-remapped, fsynced copy of each `.bm`, reserves space and maps it, writes a durable `indexes/.bmfix-NNN` marker, renames the keyfile, then copies the remapped images over the live mappings in place and msyncs them (no rename, nothing that can fail but the msync), and drops the marker. A leftover marker makes startup (`bmfix_recover_all`; before the KFM2 replay on an unclean start) rebuild only the named shards' bitmaps for every bitmap field (`bitmap_rebuild_shards_durable`: temp files + `bm_publish_replace`; a 1–8 lowercase-hex suffix below the object's splits names those shards, any other `.bmfix-*` name selects all). If that repair or the marker cleanup fails, the daemon still starts: with no pending KFM2 commit marker it writes `indexes/.bmfix-disabled` and serves the object with bitmap planning disabled — reads fall back to btree or scan, every record mutation and every `mode_is_schema` mutation (except `backup`) is refused up front (`{"error":"object writes disabled: bitmap repair failed at startup; run reindex"}`), background auto-vacuum/auto-reshard skip the object, and a full (non-composites-only) `reindex` runs the strict durable rebuild, clears the markers and re-enables (startup retries the repair first, and success there also clears both; a stale flag with no markers is removed at startup). The residual refuse-to-start cases: a repair failure with pending KFM2 markers for the object (replay would write the torn bitmap), a failed flag write, an unreadable marker directory, or an unloadable schema for a marked object. A failed remap prepare abandons the resplit and delays the next growth attempt of that shard by 5 s, so bitmap trouble can delay (not corrupt) kf growth. A marker left by an unconfirmed commit is never removed by a later rebuild — startup or a full `reindex` clears it.
- **Bitmap heal markers (stage 3b)**: `indexes/.bmfix-q<NNN>` (3 lowercase hex) / `.bmfix-qall` are written and fsynced by the runtime healer (`healer_attempt`, `btheal_flush_flags`, a failed `bm_sync`, a failed dirty flush at cache eviction or shutdown (`bm_cache_drop_slot`, `bm_cache_flush_all`), startup verify) before it skips any bitmap replay edit for those kf shards; only `slotcask_bmfix_clear_covered` (the bitmap-only heal; under `objlock_wrlock`, and only for markers whose every named shard that attempt just rebuilt durably; a marker written meanwhile for another shard by an eviction flush survives), `slotcask_bmfix_clear` (a full reindex, including the healer's full path) or `bmfix_recover_all` removes them. Distinct from the resplit's own `.bmfix-<NNN>` so `kf_bmfix_finish`/`_abort` cannot unlink them. The healer's bitmap replay skip is a healer-thread-local set (`btheal_replay_skip_bitmap`); outside an attempt nothing skips a bitmap edit. The btree `flag_durable` bit follows set-after-write / clear-before-remove with a per-entry `claim_epoch` (`btheal_claim_remove_begin/_end`). `field_has_index_type` is the planner gate (per kind via `btheal_kinds_eff`); `field_index_type` is the executor view and is not gated by the heal state, except that a field declared with both a bitmap and a btree index resolves to the btree while bitmaps are gated (a bitmap-only field keeps answering from the bitmap and fails `EUCLEAN`, never falling into the btree dispatch, which would read nothing).
- **I/O**: kf writes use slotcask's kfcache (mmap MAP_SHARED); segment writes append-only; reindex reads segments via O_DIRECT double-buffered scan.
- **Crash safety**: write flag=0 → activate batch flag=1; recovery sweeps stale `*.new`/`*.old` on startup. Since 2026.11.2, recovery, vacuum stat/compaction and the O_DIRECT scanner step over abandoned staged (flag=0 with content) records — hash-verified before each step or harvest — and a tail break requires a hole-aware full-remainder search to find no hash-valid record ahead (`docs/plans/2026-11-17-kf-grave-frontier-fix.md`).
- **Rebuild transactions** (`vacuum compact`/`splits`, add-field, edit-field, `truncate`, auto-vacuum/auto-reshard; `objlock.c` `rebuild_txn_*`): old `data/` staged under `.rebuild_txn.active`, commit = rename to `.rebuild_txn.done`; failure/crash before commit rolls back (runtime abort or startup `recover_transaction_layout`). A runtime rollback that fails fail-stops the process (`rebuild_txn_abort_or_fail_stop`, `REBUILD-TXN ... aborting`); startup completes it or refuses (`RECOVERY: rollback failed under ...`). The rollback's reindex is lenient (WARN `rollback reindex durability unconfirmed`); `reindex`, the reshard commit and `truncate` use the strict durable reindex. `truncate` (2026.12.1) is this transaction with an empty tree (valid empty `data/kf` + `data/streams`, every index republished empty) and resets sequences only after a durable commit (`rebuild_txn_commit_ex`). Rebuilds (not truncate) refuse up front without about `du(data)+du(indexes)`+5%+64 MiB free.
- **`index.conf` readers**: one 255-byte line limit (`INDEX_CONF_LINE_MAX`, `index_conf_read_line`); longer lines are skipped and logged by every build/runtime/display reader (reindex reports `skipped_invalid_specs`), copied through unchanged by rewriters, removable by exact text with `remove-index`. The runtime index list (`load_index_specs`, tombstoned open-addressing cache) returns `-1` on an unreadable `index.conf` (never cached): writes then fail with `cannot read index.conf`, reads fall back to a scan.
- **Indexed-write crash safety**: indexed mutations persist a durable commit-intent marker (KFM2 **V2** batch marker — 16-byte header + one 32-byte `KfMarkerSlot` per record, exact-size validated, `1 ≤ count ≤ 16384`; replay re-derives record bytes from the named segment records) before secondary-index apply. Bulk commands run as deferred requests (one IO-pool pipeline task per touched shard under per-kf-shard writer gates — a task holds only its own gate and never waits on another while holding it — see `docs/concepts/concurrency.md`); single writes keep per-window immediate durability. Per-file durability syncs coalesce across concurrent pipelines. Recovery is forward-replay-only: a crash at any point after the marker is durable causes startup to forward-replay it and apply the window to completion, never roll it back. Marker identity is the exact on-disk path (`MarkerRef`, nonce-bearing names); corrupt, unparseable, or pre-V2 marker evidence fails closed. Btree/trigram pages are edited in place, so an unclean start rebuilds every object with pending markers and such an index (`btheal_startup_flag_pending`) instead of trusting the pages.
- **Concurrency**: per-kf-shard rwlock; per-object rwlock for schema mutations; per-btree-file rwlock (`BT_CACHE_MAX`). Ordered-index callbacks must use `read_record_ref_try` via `BtOrderedWalkHandle` before falling back to a blocking record fetch, so they never wait on kfcache while holding bt_cache rdlocks. Every cursor that delivers a row continuously records its own resume point (not only the cursor that triggers release); a failed reopen after a release fails the walk (`-1`, errno kept) exactly like a failed first open, instead of retiring the cursor and returning a short page; callers treat it as `predicate_error` (rows already streamed: unterminated response; otherwise a `{"error":...}` reply).
- **Index layout**: each indexed field shards into `index_splits_for(splits)` btree files at `<obj>/indexes/<field>/<NNN>.idx`. Writes route by hash16 to one shard; reads fan out across all shards in parallel; cursor pagination uses k-way streaming merge across `BtRangeIter`s. Routing: `idx_shard_for_hash(hash16, splits)`. Shards are created lazily and atomically (`bt_create_shard_file`: unique `<shard>.new.<pid>.<n>` temp, fsync, `link` publish), so a zero-size or magic-0 shard is damage and answers `EINVAL` (repair: `reindex`); startup removes `*.idx.new.*` / `*.tg.new.*` / `.rebuild-*` leftovers. The `index_splits_for` curve caps idx fan-out at high split counts: `8→2, 16→2, 32→4, 64→4, 128→8, 256→8, 512→16, 1024→16, 2048→32, 4096→64` (see `src/db/types.h` for the rationale; objects built at a changed splits keep the old layout until a full `reindex`).
- **Record counts (v2)**: per-shard kf header (24 B at byte 0 of every kf shard) carries `total` (live + tombstoned) and `deleted`. `live = total − deleted`. Updated atomically inside `slotcask_put` / `slotcask_delete` under the kf wrlock — single source of truth, durable to mmap writeback (and so survives SIGKILL/OOM/crash without a flush window). `get_live_count` / `get_deleted_count` sum the kf headers via `slotcask_sum_kf_totals` (`pread` per shard, ~1ms cold even at splits=4096). The legacy `metadata/counts` text file is no longer written for v2 (the `recount` mode was removed in 2026.12.1; use `count`). `get_live_count` / `get_deleted_count` saturate at `INT_MAX`; anything that prints or compares large values uses the `_ll` forms (`count`/`orphaned`/`vacuum-check` print 64-bit).

Deep dives: [docs/concepts/storage-model.md](docs/concepts/storage-model.md), [docs/concepts/indexes.md](docs/concepts/indexes.md), [docs/concepts/concurrency.md](docs/concepts/concurrency.md).

## Typed binary record format

Driven by fields.conf. Every object uses the **packed layout** (2026.12.1 removed the legacy layout and its creation/loading paths); fixed-width scalars plus an 8-byte descriptor per varchar/numeric field whose payload is stored at its actual size (varchar up to 4 MiB; numeric:P,S exact up to P=1000; bare numeric up to 131 072 integer + 16 383 fractional digits). The widths in the table below are the legacy fixed widths. Every
record carries a per-record null bitmap (`1 + ceil(nfields/8)` bytes at
the head of the value region; bit set = NULL) — see
docs/concepts/typed-records.md for NULL write/read/index/aggregate
semantics.

| Type | Encoding |
|---|---|
| `varchar:N` | Legacy layout: `[uint16 BE length][content]` → N+2 bytes, max content **65535**. Packed layout (default): 8-byte descriptor + content at actual length, N up to **4 194 304**. |
| `int / long / short` | 4 / 8 / 2 bytes BE signed |
| `double` | 8 bytes IEEE 754 |
| `float` | 4 bytes IEEE 754 |
| `bool / byte` | 1 byte |
| `date` | 4 bytes BE int32 (`yyyyMMdd`) |
| `datetime` | 7 bytes (BE int32 yyyyMMdd + BE uint24 seconds-of-day, 0..86399) |
| `datetimems` | 8 bytes (BE int32 yyyyMMdd + BE uint32 ms-of-day) |
| `time` | 3 bytes BE uint24 seconds-of-day (`HH:MM:SS`) |
| `timestamp` | 8 bytes BE int64 (Unix epoch **ms**; the `auto_create`/`auto_update` carrier) |
| `uuid` | 16 bytes binary (36-char dashed wire form) |
| `ipv4` | 4 bytes, network byte order |
| `ipv6` | 16 bytes, network byte order |
| `numeric:P,S` | 8 bytes BE int64 × 10^S |
| `currency` | alias for `numeric:19,4` |
| `enum(v1,v2,...)` | 1 byte (≤256 values) or 2 bytes BE value index; wire format is the display string |

Field defaults (in fields.conf): `:default=<literal>`, `:auto_create`, `:auto_update`, `:default=seq(<name>)`, `:default=uuid()`, `:default=random(N)`. Reference: [docs/concepts/typed-records.md](docs/concepts/typed-records.md).

## Indexes (high-level)

- B+ tree, prefix-compressed leaves (anchors every K=16, two-stage bsearch).
- Per-shard layout — every indexed field is `index_splits_for(splits)` btree files; `splits` ∈ powers of 2 in [8, 4096]. The `index_splits_for()` mapping is non-linear (caps fan-out at high splits — see types.h for the table) and not separately configurable.
- Wrapper API (`index.c`, declared in `types.h`): `btree_idx_insert/delete` (single shard), `btree_idx_search/range/range_ex` (fan out, callbacks fire in arbitrary inter-shard order), `btree_idx_walk_ordered` (k-way streaming merge for cursor), `btree_idx_unlink_all/exists`.
- Composite indexes: literal `field1+field2` becomes the on-disk directory name.
- All **38 search operators** use index when available — eq family, range, between, in/not_in, like/not_like, contains/not_contains, starts/ends, exists/not_exists, len_* (varchar length, btree-leaf-only no record fetch), case-insensitive i-variants, eq_field family (full-scan only — RHS is per-record), regex/not_regex (POSIX, full-scan only).
- Case-sensitivity: `eq, neq, like, not_like, contains, not_contains, starts, ends` are byte-exact. The i-variants are ASCII tolower.

Deep dive: [docs/concepts/indexes.md](docs/concepts/indexes.md).

## CLI commands

```bash
# Lifecycle
./shard-db start | stop | status | server                       # server = foreground (debug)

# CRUD
./shard-db insert <dir> <obj> <key> <val>
./shard-db get | exists | delete <dir> <obj> <key>

# Query
./shard-db find <dir> <obj> '<criteria>' [off] [lim] [fields]
./shard-db count <dir> <obj> [criteria_json]                    # empty criteria = O(1) metadata
./shard-db aggregate <dir> <obj> <aggregates_json> [group_by_csv] [criteria_json] [having_json]
./shard-db keys | fetch <dir> <obj> [off] [lim] [fields]

# Bulk (JSON dict or array of {key,value} — see docs/query-protocol/bulk.md)
./shard-db bulk-insert <dir> <obj> [file]                       # acts as upsert
./shard-db bulk-delete <dir> <obj> [file]

# Files
./shard-db put-file <dir> <obj> <local-path> [--if-not-exists]
./shard-db get-file <dir> <obj> <filename> [<out-path>]
./shard-db delete-file <dir> <obj> <filename>
./shard-db list-files <dir> <obj> [pattern] [offset] [limit] [--match=<prefix|suffix|contains|glob>]

# Maintenance
./shard-db size <dir> <obj>                                     # disk bytes used by the object's data + index files (du -sb accounting, excluding <obj>/backup/)
./shard-db orphaned <dir> <obj>                                 # deleted record count (O(1) metadata)
./shard-db truncate | vacuum | backup <dir> <obj>              # truncate = rebuild txn: empties data + indexes, resets sequences
./shard-db add-index <dir> <obj> <field> [-f]                   # field or field1+field2
./shard-db remove-index <dir> <obj> <field>
./shard-db edit-field <dir> <obj> <name:type[:param]>           # same-type only, v2 only; JSON form covers batch
./shard-db reindex [dir] [obj]                                  # no args = all tenants

# Diagnostics
./shard-db version                                                # print compiled version + minimum supported source version
./shard-db stats | stats-prom | db-dirs | vacuum-check
./shard-db shard-stats <dir> <obj>

# JSON-only (advanced)
./shard-db query '{"mode":"create-object","dir":"...","object":"...","splits":N,"max_key":N,"fields":[...],"indexes":[...]}'
./shard-db query '{"mode":"create-object","dir":"...","object":"...","splits":N,"max_key":16,"fields":[...],"auto_key":"uuid"}'      # server-generated UUID keys
./shard-db query '{"mode":"create-object","dir":"...","object":"...","splits":N,"max_key":8,"fields":[...],"auto_key":"seq(my_seq)"}'  # server-generated seq keys
./shard-db query '{"mode":"list-objects","dir":"<dir>"}'
./shard-db query '{"mode":"describe-object","dir":"<dir>","object":"<obj>"}'
```

Operators upgrading from a pre-2026.05.5 install that still has v1
(legacy probe-into-slot) objects must first install 2026.05.4 and run
that release's `./migrate` to convert v1 → v2; this version refuses
any v1 object at load.

2026.05.5 also rolls B+ tree magic `'BTRG'` → `'BTRH'` for the
`(value, hash)` sort order. 2026.09.2 introduced strict compatibility
gating; 2026.10.1 removed the in-binary migration path, and the
standalone `./migrate`, `migrate-varlen` and storage migration JSON
modes are gone. 2026.10.2 added real NULL for typed fields (per-record
null bitmap, `1 + ceil(nfields/8)` bytes; see
docs/concepts/typed-records.md) and the `'BTRI'` index format.

The minimum supported source release is **2026.11.1**. A populated root
must carry 2026.11.1 clean-open evidence or start is refused with an
upgrade hint: install 2026.11.1, start it once to completion against
the DB_ROOT, then upgrade. 2026.12.1 removes the legacy object layout
and both startup migrations: every object is packed, `create-object`
refuses `declaration_layout:"legacy"` in every build, and startup runs
no layout or BTRI reindex migration (stale `.layout-migrated` /
`.btri-migrated` files are ignored). A root holding any non-packed
object, any token-less `schema.conf` line, or an unusable rebuild-txn
meta is refused at start with a named error (see
docs/reference/error-codes.md); the operator fix is to install 2026.11.1,
start it once to completion (it converts legacy objects), then upgrade.
2027.01.1 does reindex: a root stamped older than `BTHEAL_REINDEX_VERSION` gets every indexed object flagged and rebuilt before serving (`btheal_startup_flag_upgrade`), then is stamped; keep that step until the minimum source version reaches it. Use `./shard-db reindex` explicitly for unrelated index maintenance.

**Bulk-insert at scale**: pre-grow (2026.05.x) makes bulk-insert ~2× faster on every path. Parallel still wins for max throughput — C-bench (2026-09-14, post-B3b) shows CSV K/V at 2.09 M/sec single vs **3.17 M/sec at 5 conns × 2M** (1.52× single; absolute numbers sit ~2.5× below the pre-2026.09 headlines because every commit window now fsyncs markers, segments, and kf). The "single beats parallel" claim that briefly appeared in earlier docs was a bash-bench artifact (shell forked `$BIN query` subprocesses per chunk ×5; each fork costs 10–30 ms). With C pthreads, the original `R ≈ N/200K, 5 ≤ conns` rule still holds, and ingest peaks at `splits ≈ core count` — over-splitting taxes every request (see docs/operations/tuning.md).

**Indexed batch ingest (pattern guidance)**: at 1M / 5×200K with 14 indexes, pre-existing-indexes parallel beat load-then-index by ~1.3–1.7× on the pre-2026.09 tree (435 k/sec vs 331 k/sec and 263 k/sec — those absolutes predate the durability rework and will read lower today; the *ordering* is structural and unchanged). The earlier "load-then-index always wins" framing came from bash and is reversed in C bench at this scale. **Crossover rule of thumb:** at `R ≈ N/200K`, pre-existing-indexes parallel wins for `R ≤ ~10`, load-then-index wins for `R ≥ ~20` (per-(field, shard) merge cost scales `O(R²)`). Re-bench at your scale; both patterns are valid.

**Bench harness:** `./build/bin/shard-db-bench` (C, sub-µs precision via `clock_gettime(CLOCK_MONOTONIC)`). Twelve registered benches: `bench-kv`, `bench-kv-parallel`, `bench-grow`, `bench-invoice`, `bench-parallel`, `bench-queries`, `bench-joins`, `bench-incremental`, `bench-bitmap-vs-btree`, `bench-btree`, `bench-cache-pollution`, `bench-trigram-sizing`. Override scale via env vars (`SHARD_BENCH_COUNT` / `SHARD_BENCH_TOTAL` / `SHARD_BENCH_CHUNK` / `SHARD_BENCH_USERS` / `SHARD_BENCH_ORDERS`). Bench daemons run on the daemon's default compute pool (`THREADS=0`), unlike test daemons (pinned `THREADS=2`); `SHARD_BENCH_THREADS=<n>` overrides, and `2` reproduces the pre-2026-12-27 pin on the same binary — numbers recorded before that date were taken on two compute threads. Bash bench scripts under `bench/` are deprecated — delete after C-bench is the trusted source.

## JSON query protocol

All advanced queries: `./shard-db query '<json>'`. Wire format: newline-delimited JSON over TCP, response framed by `\0\n`. Full reference: [docs/query-protocol/overview.md](docs/query-protocol/overview.md).

### Modes

| Mode | Reference |
|---|---|
| `find`, `fetch` (criteria + offset/limit/fields/format/order_by/cursor) | [find.md](docs/query-protocol/find.md) |
| `count` | [count.md](docs/query-protocol/count.md) |
| `aggregate` (count/sum/avg/min/max + group_by + having + order_by) | [aggregate.md](docs/query-protocol/aggregate.md) |
| `find` + `join` (inner/left, by primary key or indexed field; tabular only) | [joins.md](docs/query-protocol/joins.md) |
| `bulk-insert / bulk-delete / bulk-update` | [bulk.md](docs/query-protocol/bulk.md) |
| `insert / update / delete` with `if` / `if_not_exists` (CAS); object-scope guards (if_match / if_no_match); computed updates ($incr/$copy); return_record | [cas.md](docs/query-protocol/cas.md) |
| `put-file / get-file / delete-file / list-files / get-file-path` | [files.md](docs/query-protocol/files.md) |
| `add-field / edit-field / remove-field / rename-field / vacuum / add-index / remove-index` | [schema-mutations.md](docs/query-protocol/schema-mutations.md) |
| `add-token / remove-token / list-tokens / add-ip / remove-ip / list-ips / stats / shard-stats / vacuum-check / list-objects / describe-object` | [diagnostics.md](docs/query-protocol/diagnostics.md) |
| `create-object / drop-object` | [overview.md](docs/query-protocol/overview.md) |

Cookbook: [docs/query-protocol/recipes.md](docs/query-protocol/recipes.md).

### Read response shapes (2026.05.1 — bare values)

| Mode | Response |
|---|---|
| `get` (single) | bare value dict (no `{key,value}` wrapper) |
| `get` (multi) | `{"k1":{...},"k2":{...},"missing":null}` |
| `exists` (single) | bare `true`/`false` |
| `exists` (multi) | `{"k1":true,"k2":false}` |
| `count`, `orphaned` | bare integer (record count) |
| `size` | bare integer (disk bytes, same accounting as `du -sb`) |
| `find`, `fetch` | array (default), or `format ∈ {rows, csv, dict}` |

Errors always: `{"error":"..."}` — clients branch on JSON type to disambiguate.

### Per-request knobs (any query)

- `"timeout_ms":N` — per-request override of global `TIMEOUT` (thread-local; doesn't leak across requests). 0/absent = global. Applies to find/count/aggregate/bulk-insert/bulk-delete/bulk-update; a bulk write checks it last just before its first write and is never stopped after that.
- `"format":"csv"` — raw CSV text (not JSON-wrapped) on find/fetch/aggregate/get-multi/keys/exists-multi. Optional `delimiter` (single char, default `,`, accepts `\t` literal). RFC 4180 minus multiline. `csv + join` → tabular CSV (`<driver>.<field>` and `<as>.<field>` columns).
- `"format":"dict"` — `{key:{...}}` on find/fetch. Rejects join.
- `"cursor":null` (or `{}`) — opt into keyset cursor on find. Requires indexed `order_by`; multi-field `order_by` (CSV/array, ≤4 fields, per-field `:asc/:desc` suffixes allowed) requires the exact composite index with fixed-width non-final parts, and one shared direction across fields (mixed directions fall back to the buffered sort without a cursor). Rejects `format:"csv"` and `join`. See [find.md](docs/query-protocol/find.md) for cursor protocol.

### Auth (scope × permission)

Token's location determines scope: `tokens.conf` at `$DB_ROOT` = global; at `$DB_ROOT/<dir>` = tenant; at `$DB_ROOT/<dir>/<obj>` = object. Suffix determines perm: `r`/`rw`/`rwx` (no suffix = `rwx`, backward-compat). Trusted IP (global only) bypasses tokens. Localhost trusted by default; `DISABLE_LOCALHOST_TRUST=1` for strict mode. Token storage: open-addressed hash table sized `TOKEN_CAP` (default 1024 buckets). Token management is always server-admin. Full admin-scope-per-command table: [docs/concepts/multi-tenancy.md](docs/concepts/multi-tenancy.md).

### Planner (find/count/aggregate criteria tree)

`criteria` is implicit AND. OR via `{"or":[...]}`, explicit AND via `{"and":[...]}`. `MAX_CRITERIA_DEPTH = 16`. `MAX_INTERSECT_LEAVES = 8`. The planner picks one of:

- `PRIMARY_LEAF` — single indexed AND leaf drives, post-filter siblings via `criteria_match_tree`.
- `PRIMARY_INTERSECT` — pure AND of 2+ indexed leaves on rangeable ops (eq, lt, gt, lte, gte, between, in, starts_with). Walks each leaf into a KeySet, intersects, **skips per-record fetch entirely for count**.
- `PRIMARY_KEYSET` — pure OR (every child indexed) → union into KeySet; pure-OR count returns `|KeySet|` directly.
- AND + OR hybrid → indexed AND leaf as primary, OR sub-tree as per-record post-filter.
- `PRIMARY_NONE` — full parallel shard scan (`scan_shards`).

Selectivity rank for intersect ordering: `eq < starts_with < between < in < range`. Cardinality estimation from index stats is future work. Substring/suffix ops (like, contains, ends, not_*) and large-set ops (neq, not_in) cannot drive intersection.

### Native TLS

Optional, off by default. `TLS_ENABLE=1` in db.env makes `PORT` TLS-only (single-port model). TLS 1.3 only. Client identity = tokens, not mTLS. SNI/verify defaults to `localhost`; override via `TLS_SERVER_NAME`. Cert hot-reload is not implemented (rotation = restart). Server refuses to start if cert/key missing/unreadable/mismatched. Reverse-proxy termination remains supported. Full config: [docs/getting-started/configuration.md](docs/getting-started/configuration.md).

### Single-instance guard

`cmd_server` takes `flock(LOCK_EX | LOCK_NB)` on `$DB_ROOT/.shard-db.lock` before daemonizing. Second `start` on the same DB_ROOT fails fast (different port / config / binary doesn't matter). Kernel releases on crash too — no manual cleanup. Lock file contains the PID for `lsof`/`cat`.

### Per-query memory cap

`QUERY_BUFFER_MB` (default 256) bounds intermediate buffers any single query can hold. 10 collection sites checked (ordered find buffer, aggregate buckets, bulk-delete/update key list, OR KeySet, `CollectCtx.entries`, `ShardWorkCtx.results`, per-worker agg hash tables, list-files names buffer, bitmap deferred candidate batches, unordered indexed-find record batches). Exceeded → query aborts with `{"error":"query memory buffer exceeded; ..."}` (the bitmap deferred collector instead stops collecting and returns the partial result, deadline-style); an indexed-find record batch that does not fit is halved and retried, and a single record over the budget fails the query mid-stream (unterminated response, no error object); server keeps serving.

`MAX_CONCURRENT_QUERIES` (default 0 = auto = `max(4, min(nproc, 32))`) hard-caps simultaneously-running queries. Implemented as an atomic free-slot counter with a non-blocking CAS try-acquire in `dispatch_json_query` (portable — the previous unnamed `sem_t` silently disabled the cap on macOS, where `sem_init` fails) — every request takes a slot at entry and releases via `__attribute__((cleanup))` on any return path. Exceeded → immediate `{"error":"server at capacity"}`, client retries. Worst-case query-buffer RAM ≈ `MAX_CONCURRENT_QUERIES × QUERY_BUFFER_MB` per collection site in use (an indexed find can hold its candidate set, one record batch and a per-row join/emit allowance, each up to `QUERY_BUFFER_MB`). Pair with whole-process containment (systemd MemoryMax, cgroup, ulimit -v) as a final backstop. See [docs/reference/limits.md](docs/reference/limits.md).

## Limits / constants

- `MAX_SPLITS = 4096` — max kf shards per object (decimal ids in `data/kf/NNN.kf`, `%03d`).
- `DEFAULT_SPLITS = 4`, `MIN_SPLITS = 4` — `create-object` default (2026.12.26 tiers: 512K slots/shard up to 16 splits, 256K to 256, 128K to 1024, 64K above; fresh keyfiles are block-reserved with `fallocate` on Linux and a non-empty keyfile is always mapped at its own file size, never extended to the tier). Sweet spot 78K–200K records/shard. Sizing table: [docs/operations/tuning.md](docs/operations/tuning.md).
- `MAX_KEY_CEILING = 1024` — hard ceiling on per-object `max_key`.
- `varchar` max content = **4 194 304 bytes** (4 MiB) on packed objects (the default); **65535** on legacy-layout objects (uint16 length prefix).
- `MAX_FIELDS = 256` (bumped from 64 in 2026.04.2).
- **Auto-key** (2026.05.5+): per-object opt-in flag at `create-object` (`"auto_key":"uuid"` or `"auto_key":"seq(<name>)"`). Server generates the key on insert when the client omits it; provided keys go through upsert (CAS modifiers respected). Stored as 16 bytes UUID binary or 8 bytes int64 BE; rendered as 36-char dashed / decimal string on every read. `update`/`delete` always require keys. Not retroactive — no schema mutation to add later. See [docs/query-protocol/schema-mutations.md → Auto-generated keys](docs/query-protocol/schema-mutations.md#auto-generated-keys).
- `MAX_AGG_SPECS = 32`.
- `MAX_CRITERIA_DEPTH = 16`, `MAX_INTERSECT_LEAVES = 8`.

Full reference: [docs/reference/limits.md](docs/reference/limits.md), [docs/reference/error-codes.md](docs/reference/error-codes.md), [docs/reference/changelog.md](docs/reference/changelog.md).
