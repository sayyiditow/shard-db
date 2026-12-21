# Write-path profile (speed audit, step 1: measure only)

Status: findings for approval. **No engine code has been changed.** Every item
below that touches a durability point is tagged `NEEDS YOU` and will not be
done without a decision. Rules for the work that follows: every kept change
needs a standalone before/after micro-benchmark (not in the CI suite), a
before/after flow, and a blind review; minimum gain to keep: 5 % on the
micro-benchmark with no regression elsewhere.

## Method

- Build: release `-O2 -g -fno-omit-frame-pointer`, unstripped copy of `main` at 2026.12.2 + #438.
- Driver: `docs/plans/audit-artifacts/AUD-SPEED-profile_write.py` (private daemon, persistent
  connection, one phase per run, `perf record -e cpu-clock` attached to the daemon).
  Object `flat` (no indexes) and `ind` (btree on `name`, `n`), 16 splits, 4 fields.
- Syscall sequence: `AUD-SPEED-trace_one.py` (`strace -f` around one insert).
- Limits: this environment forbids `perf -g`, so profiles are **flat self-time** (no
  call graphs); callers below come from reading the source. Two filesystems: `/tmp`
  (tmpfs, fsync is free, shows CPU cost) and the workstation NVMe (shows real durability cost).

## Headline numbers (this workstation)

| Phase | tmpfs µs/op (wall) | daemon CPU µs/op | real NVMe µs/op |
|---|---:|---:|---:|
| single insert, flat | 106 | 74 | **21,400** |
| single insert, indexed | 134 | 106 | not run |
| single update / delete, flat | 102 / 95 | 81 / 75 | not run |
| bulk insert, flat (10k chunks) | 2.9 (parallel, ~3.7 cores) | 10.5 | **204** |
| bulk insert, indexed | 4.1 | 18.6 | not run |
| bulk update / delete, indexed | 5.4 / 3.3 | 35 / 35 | not run |

**Finding 0 (changes how to read everything else).** On the real disk a single insert
spends ~99 % of its time waiting on durability syscalls (≈6 sync calls, below), and bulk
spends ~89 %. CPU-side optimisations are real but their *wall-clock* effect only shows on
storage with cheap fsync (tmpfs, enterprise NVMe with power-loss protection) or on bulk with
many shards in parallel. They cannot move a single insert on a slow-fsync disk. The only lever
for that is fewer or cheaper durability waits, which is ACID territory (C5).

## One single insert, annotated (flat object, `strace`)

```
read request
 newfstatat fields.conf                         schema freshness check
 newfstatat data/kf/009.kf                      shard file check
 openat/fstat/getdents64 x2/close  data/kf/     C4: directory scan (all entries)
 newfstatat segment file
 msync(seg,4096) + fdatasync(seg)               DURABLE #1: segment record (flag=0, staged)
 open tmp marker (O_EXCL) / write 48 B
 fsync(marker) / close                          DURABLE #2: commit-intent marker content
 link(tmp -> final) / unlink(tmp)               atomic publish
 open kf dir / fsync(dir) / close               DURABLE #3: marker name durable
 newfstatat segment file
 msync(seg) + fdatasync(seg)                    DURABLE #4: record activated (flag=1)
 msync(kf entry) + msync(kf header)             DURABLE #5: keyfile slot
 unlink(marker) / open kf dir / fsync(dir)      DURABLE #6: marker retired
write response
```

## Ranked candidates

| # | Candidate | Evidence | ACID impact | Tag |
|---|---|---|---|---|
| C1 | **Bulk insert: per-record schema re-validation, zero-row rebuild, allocation churn.** `packed_schema_ok` re-checks the whole schema on every typed-row call (5.7 %); `typed_prepared_zero` callocs one cell per fixed field and re-parses defaults for every record (10.2 %); `typed_insert_alloc_ex` 9.9 %; `cfree` 10.3 %; `replace_cell`/`typed_prepared_set` 6 %. About 40 % of daemon CPU in flat bulk insert. Fix shape: validate once at schema bind (cached flag), per-schema pre-built zero template copied per record, reuse the prepared-row buffers per worker. | `perf` flat profile, `binsert_flat` | none (pure CPU, bytes produced are identical; add byte-equality test) | DEFAULT |
| C2 | **Bulk update/delete: `fstatat64` is 7–12 % and `typed_row_open`/`typed_update_computed_alloc_ex` 4 % each.** A per-record `stat` in a batch loop looks hoistable to once per batch/segment. To verify in source before proposing a fix. | `bupdate_ind`, `bdelete_ind` | none expected | DEFAULT (verify) |
| C3 | **Indexed insert: btree leaf rewrite.** `leaf_rebuild` 5.6 %, `leaf_decode_value_at` 5.0 %, `page_insert_at_leaf` 4.6 %, `leaf_iter_next` 4.1 % ≈ 20 % of indexed bulk CPU: an insert into a leaf decodes and re-encodes the leaf. Fix shape: in-place insert when the entry fits and prefix chain is unaffected. | `binsert_ind` | page bytes must stay identical or equivalent; btree pages are replayed from the commit marker, so crash behaviour is unchanged, but this is page-format code | NEEDS YOU (review depth) |
| C4 | **Single write: per-request filesystem work.** `marker_refs_scan` opens the whole `data/kf/` directory and `sscanf`-parses **every** entry on every write to find this shard's markers (18 entries here; thousands at high splits, so cost scales with `splits`). Plus 4 `newfstatat`. Fix shape: keep the shard's marker state in memory under the shard gate (startup recovery still scans). | strace + `getdents64`/`open64` in profile | no sync removed; but a stray marker-namespace file appearing at *runtime* would no longer fail the next write closed (only at startup) | NEEDS YOU (semantic) |
| C5 | **Single write: six durability waits.** The candidate redundancies to analyse are the second `fdatasync(seg)`+`msync` after the marker, two directory `fsync`s (publish and retire), and two `msync`s. | strace | **removing or merging any is a durability-point change** | NEEDS YOU; proposed next step is a crash-invariant analysis of which waits are required, not a code change |

## Not proposed

- Anything that removes, reorders or weakens a sync, marker, gate or lock, except through C5's analysis and your decision.
- Read-path work (after write ops, as agreed).

## Next steps (after approval)

1. C1 first: write `micro-prepared-row` (standalone, in `shard-db-bench`, not in CI), record baseline, implement, A/B compare, blind review, ASan/UBSan/TSan, one PR.
2. C2 (verify, then same flow), then C3/C4 only on your decision.
3. C5 analysis document before any durability change.

## C5 proof results (standalone experiments, ext4 on NVMe, 2026-12-20)

Scripts: `AUD-SPEED-sync_proof.py` (raw sync experiments), `AUD-SPEED-trace_one.py` with
`RUN_DIR` on the real disk (per-syscall latency of one insert). Engine untouched.

**Weights of one single insert on the real disk (strace -T, 30.3 ms in syscalls):**

| Call | ms | Share |
|---|---:|---:|
| `fsync` x3 (marker file, dir publish, dir retire) | 5.7 + 5.3 + 5.0 | 53 % |
| `msync` kf entry page | 6.5 | 21 % |
| `msync` segment page x2 (each immediately followed by `fdatasync` on the same file) | 2.8 + 1.3 | 14 % |
| `msync` kf header | 1.5 | 5 % |
| `fdatasync` segment x2 | 0.65 + 0.64 | 4 % |

**Raw experiments:**

| Question | Result | Verdict |
|---|---|---|
| 1. Zero-fill / preallocate (item 1) | sequential segment append: 1055 -> 730 us (-31 %, with zero-fill 1 MB ahead of the head, no upfront cost). Keyfile random slots: 4.0 vs 4.25 ms, **no gain**. `fallocate` alone: no gain. | low value |
| 1b. Redundant `msync` before `fdatasync` on the same file | 1370 -> 840 us (-39 %) | candidate, ACID-neutral (same data, same file) |
| 1c. Keyfile slot update: mmap store + `msync` vs `pwrite` + `fdatasync` | 3200-4300 -> 950 us (-70 to -78 %) | strong, but changes how the slot is written (concurrent mmap readers): NEEDS YOU |
| 2. Parallel independent syncs (segment `fdatasync` ‖ marker-file `fsync`) | sparse segment 8.9 -> 5.9 ms (-34 %); zero-filled: no gain | needs the dependency proof below |
| 4. `fdatasync` instead of `fsync` on the marker file | 13.1 vs 14.0 ms: **no gain, drop** | dropped |
| 4. Skip the retire directory fsync | 13.1 -> 9.3 ms (-29 %) | **not ACID-safe unless proven** (a stale marker plus slot reuse could replay wrong bytes); not proposed |
| 4. Marker in a preallocated slot file (pwrite + fdatasync, no create/link/unlink/dir fsync) | not built; the raw cost of pwrite+fdatasync is ~1 ms vs 3 x 5 ms | on-disk format change: NEEDS YOU, design first |

**Item 2 ACID obligation (not yet discharged).** Parallel is only valid for steps with no
durable-before dependency between them. Candidate: segment staged record (D1) ‖ marker file
content (D2), then publish; and activate-segment (D4) ‖ keyfile (D5) since a durable marker makes
both forward-replayable. Required before any engine change: (1) read the commit code and write
the dependency graph with the reason for each edge; (2) model-check every durable subset the
parallel schedule allows against the recovery rule; (3) crash-inject (kill at each sync
boundary) against the changed engine and run the existing audit-crash-restart cases.


## Implemented optimizations (A/B results, interleaved, 5 rounds, median of medians)

Bench binaries: `shard-db-bench bench-single-write`, `bench-bulk-insert` (standalone, not in
the test suite or CI). Runner: `scripts/bench-ab.py <baseline-bin> <new-bin> <bench> <rounds>`.
Noise floor (A/A): 0.3 %. Rule: keep only if >= 5 %.

### OPT-1: no redundant `msync` before `fdatasync` (Linux only)

| phase | before | after | change |
|---|---|---|---|
| single insert | 19864 us | 18856 us | -5.1 % |
| single update | 20015 us | 18490 us | -7.6 % |
| single delete | 18557 us | 17973 us | -3.1 % (below bar; kept as the same code path) |

Flow, before: store into the segment mmap -> `msync(range, MS_SYNC)` -> `fdatasync(fd)`.
Flow, after (Linux): store into the segment mmap -> `fdatasync(fd)`. `fdatasync` flushes pages
dirtied through a shared mapping on Linux (proven via `/proc/self/smaps`; the engine already
relied on this in `bulk_seg_sync_one_group`). Same bytes, same file, same order, so the
durability point is unchanged. macOS keeps `msync` + `fdatasync` (no such documented guarantee).
The TEST_BUILD msync fault-injection seam still counts one step per sync.

### OPT-2 (C1): bulk-insert record build no longer O(nfields^2)

| phase | before | after | change |
|---|---|---|---|
| bulk insert, flat | 5494 us/chunk | 4720 us/chunk | -14.1 % |
| bulk insert, 2 indexes | 11861 us/chunk | 11149 us/chunk | -6.0 % |

Flow, before: for every field set in a `TypedPrepared` -> `packed_schema_ok(schema)` over all
fields -> `prepared_heap_used()` loop over all fields; `typed_prepared_zero` callocs one cell per
fixed field; `typed_prepared_free` frees and clears `MAX_FIELDS` slots.
Flow, after: schema validated once (`checked` set in `_zero`/`_old`); retained heap kept as a
running counter updated in `replace_cell`; zero cells for fixed/empty-varchar fields point at a
shared read-only zero buffer (no allocation); free walks only `nfields` slots.
Semantics identical; no durability, on-disk or wire change. Full normal suite 897/0.


## Item 2 proof: parallel A / I / K syncs (ACID dependency analysis)

Verdict: **A, I and K may be synced in parallel without changing any reachable crash state,
provided T is stored and synced strictly after all three syncs have returned success.**
T must NOT join the parallel set (that is exactly the ENG-5 defect).

### Dependency graph (window protocol, steps in `bulk_finalize_one_kf_window` + `bulk_commit_chain_flush_commit`)

| edge | kind | reason (code evidence) |
|---|---|---|
| P -> M | HARD | marker replay re-derives record bytes from the named segment records; a durable marker over a non-durable payload replays garbage. `bulk_commit_chain_flush_payloads` runs before publish. |
| M(content+link+dir fsync) -> A, I, K, T | HARD | recovery is forward-only and starts from the durable marker; a durable A/I/K/T effect with no durable marker is an unowned partial write. |
| T -> after {A, I, K} | HARD | `kf_marker_replay_upsert_entry_locked` Gap C and `kf_marker_replay_delete_entry_locked` Gap B read "OLD already tombstoned" as "the whole window converged" and skip the index diff. Hence T durable must imply A, I, K durable (ENG-5, enforced today by storing T only at the barrier after the three syncs). |
| K -> C (marker clear) and I -> C, A -> C, T -> C | HARD | the marker may be unlinked only after every effect is durable. |
| A vs I vs K | **NONE** | see below |

### Why A, I, K are mutually unordered

1. **The stores already precede every sync.** In the deferred/chain path `finalize` performs
   the A flag store (`bulk_seg_apply_flags(..., 1)`), the index apply and the K slot store into
   mmap/page cache before the barrier syncs anything. The barrier order I, K, A only chooses
   which already-dirty pages are forced to disk first. The kernel may write any dirty page back
   at any time, so every subset of {A, I, K} is **already a reachable post-crash state today**.
   Reordering or overlapping the syncs adds no new reachable state.
2. **Replay is idempotent for every subset.** `kf_marker_replay_upsert_entry_locked`: step 0
   activates a flag==0 NEW record; step 3 re-places/re-points the kf slot (ENG-4 identity
   check accepts an already-landed slot); steps 4-5 run the index diff unconditionally; T last.
   Delete replay: index diff, verify/tombstone kf (Gap B tolerates kf already tombstoned), T.
3. **Exhaustive model.** `docs/plans/audit-artifacts/AUD-SPEED-sync_order_model.py` enumerates
   every durable subset of {A, I, K, T} for insert, update and delete against a transcription of
   the replay code. Results: early-T (pre-ENG-5) = 9 bad states (3 silent-damage, 6 fail-closed,
   matching the ENG-5 audit text, which validates the model); current order = 0; parallel
   A|I|K with T after = 0. The reachable-state set for the last two is identical.

### Single writes and bulk

The same functions serve both (single write = window_cap 1; bulk = chain barrier), so the
result applies to bulk too. Single-write path already syncs A, I, K, T inline in sequence; the
parallel form would overlap those three, then T.

### Obligations before any engine change (not yet done)

- Failure join: if any of the three parallel syncs fails, T must not be stored; the window
  stays marker-owned and replay converges it (same as today's failure exit).
- The TEST_BUILD barrier-order assertions (`BULK_BARRIER_SEQ_*` in
  `test_deferred_tombstone_after_barrier.c`) must change from I < K < A < T to {I, K, A} < T.
- Run the three syncs on threads that hold no kf/bt/bm lock another sync needs (K takes the
  kf writer; index flush goes through `index_sync_path_set`): needs TSan, 3 runs.
- Crash-inject at each sync boundary against the changed engine (existing
  `SHARD_TEST_PHASE_{A,I,K,T}` fault seams cover each failing step), plus audit-crash-restart.
- Gain is unmeasured. Overlapping fsyncs on one ext4 journal partly serialise; the isolated
  proof showed -34 % only for sparse segment + marker, none for zero-filled files. Prototype and
  A/B with `bench-single-write` before deciding whether the complexity is worth it.

### Item 2 prototype result: parallel A || K sync, DROPPED (below the 5 % bar)

Prototype (single-write window, env-toggled, same binary, interleaved A/B, 5 rounds):
A and K stored without syncing, then both synced concurrently on the IO pool, T after the join.

| phase | serial | parallel A\|\|K | change |
|---|---|---|---|
| single insert | 18854 us | 18738 us | -0.6 % |
| single update | 18561 us | 18358 us | -1.1 % |
| single delete | 18074 us | 18310 us | +1.3 % |

`strace -c` confirms the path ran (identical syscall counts; per-call time of `fdatasync`/`msync`
roughly doubled, 142 -> 289/302 us): on ext4/NVMe the two overlapped syncs serialise in the
journal/device, so overlapping saves nothing. The ACID proof stands (it would be safe), but the
change is not worth its complexity here and was reverted. Revisit only for storage where
concurrent fsyncs to different files really overlap (benchmark first).
