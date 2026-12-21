# Design: preallocated per-shard marker slot for single writes

Status: DESIGN ONLY, awaiting approval. No engine code changed. Part of the write-path speed audit
(`2026-12-20-write-path-profile.md`, candidate 4). Not a WAL (see "Why this is not a WAL").

## Brief

**Problem.** Every single write publishes its commit-intent marker as a new file and retires it as a
new unlink: create tmp, write, `fsync` file, `link`, `unlink` tmp, `fsync` directory (publish);
`unlink`, `fsync` directory (retire). That is two directory fsyncs plus a file fsync plus four
metadata operations per write.

**Measured (ext4 NVMe, 64-byte marker, 400 ops, median):**

| marker implementation | publish + retire |
|---|---|
| current: file create/link/unlink + 2 directory fsyncs | **13114 us** |
| preallocated slot: `pwrite` + `fdatasync`, then `pwrite(cleared)` + `fdatasync` | **1359 us (-90 %)** |
| slot, publish only | 674 us |

Scratch: `docs/plans/audit-artifacts/AUD-SPEED-marker_slot.py`. A single insert is ~17 ms today, so the
marker is roughly 75 % of it; the expected result is a single write of about 5-6 ms.

### How it works

Each kf shard gets one small fixed-size file, `data/kf/NNN.mk` (one 4096-byte page), created and
fsynced once (with a directory fsync) when the shard is first written, and zero-filled so later
writes never allocate blocks. The shard writer gate already allows only one in-flight window per
shard, so one slot per shard is enough for single writes.

```
slot layout (4096 B, one page; only the first sector is used for small markers)
  [0..4)   magic 'KMSL'     [4]    version     [5]  state: 0 empty / 1 active
  [8..16)  generation u64 (monotonic per shard)
  [16..20) body length u32  [20..24) CRC32C over {state,generation,length,body}
  [24..)   body = the exact KFM2 V2 batch-marker bytes used today (header + 32 B per record)

PUBLISH (M)   build bytes -> pwrite(slot, 0, record with state=1) -> fdatasync(slot fd)
              durable when fdatasync returns; steps A/I/K/T follow only after that, as today
CLEAR  (C)    pwrite(slot, state=0 + new CRC) -> fdatasync(slot fd)   [replaces unlink + dir fsync]
RECOVERY      scan reports a slot marker iff magic ok, state==1 and CRC valid; then the
              existing forward replay runs unchanged and the clear above retires it
```

Current flow vs proposed (single write):

```
CURRENT   P  M[create+write+fsync file, link, unlink tmp, fsync dir]  A  I  K  T  C[unlink, fsync dir]
PROPOSED  P  M[pwrite slot, fdatasync]                                A  I  K  T  C[pwrite slot, fdatasync]
```

Everything but the two marker steps is untouched.

### Why this is not a WAL

There is no log, no sequence of records and no replay ordering: one fixed slot holds at most the one
in-flight window's intent, exactly like the one marker file it replaces, and it is cleared before the
next window can start. Recovery logic (forward replay of the named records) is unchanged.

### Crash analysis

- Crash before the publish `fdatasync` returns: the write was never acknowledged and no later step
  ran (A/I/K/T start only after M is durable). A torn slot fails the CRC and is ignored; a partial
  new body over a cleared header also fails the CRC. Same outcome as "marker never existed".
- Crash after publish: slot valid, state 1: startup/gate forward-replays it (existing code).
- Crash during clear: either state=1 (replayed again, idempotent as today) or state=0 (done).
- Stale marker plus slot reuse (the reason the retire sync cannot be dropped): C stays durable
  before the OLD capacity is reclaimed, as now; only the mechanism changes.

### Scope and decisions

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| D1 | **REVISED (bulk measured).** Use the slot when it is free and the marker fits; otherwise the existing marker file. The slot file grows on demand (powers of two, one sync per growth, cap ~512 KB = 16384 x 32 B + header). A per-shard in-memory busy flag (set at publish, cleared at clear) decides free vs busy | Single-record windows only (first draft); a ring of slots | Bulk counters (100k records, ext4): marker publish 8.2 ms + clear 9.0 ms per shard window = 12-20 % of request wall; typical bulk has one window per shard per request and fits the slot; multi-window requests keep files for the extra windows, so no log is needed | DEFAULT (you asked for bulk) |
| D2 | One 4096 B slot file per kf shard in `data/kf/`, extension `.mk` | One file per object; slot inside the `.kf` header page | Per-shard matches the per-shard writer gate; separate file leaves the keyfile format untouched | **NEEDS YOU** (an alternative is the spare room in the kf header page, but that couples markers to keyfile rewrites/resplit) |
| D3 | On-disk format change: new `.mk` files. Old binaries ignore them, so a downgrade after a clean shutdown is safe; an unclean shutdown must be recovered by the new version first (you already require a clean shutdown before upgrade) | Keep files only | Needed for the gain | **NEEDS YOU** (confirm) |
| D4 | CRC32C of the record; the existing hardware/software crc helper if present, else a small table CRC | No checksum | Detects torn writes; a torn marker must read as "never committed" | DEFAULT |
| D5 | The slot is created lazily on the first write to a shard and zero-filled + fsynced (plus one directory fsync) once; if creation fails the write falls back to the file marker | Create at object creation | Keeps object creation and tiny objects cheap; fallback keeps correctness | DEFAULT |

### Integration points (all in `slotcask.c` unless noted)

- `marker_refs_scan` (single scan for gate, startup sweep, shutdown check): also emits a `MarkerRef`
  for a valid slot marker (path = the `.mk` file, a flag marks it as a slot); the CRC validation lives
  there so the ref is trustworthy.
- `kfm2_read_batch_marker`: for a slot ref, read and CRC-check the slot body, then the existing
  parser runs unchanged.
- `kfm2_clear_by_path_sync`: for a slot ref, write state=0 + fdatasync instead of unlink + dir fsync.
- `object_has_pending_markers`: also reports a valid slot marker (so an unclean slot blocks a "clean"
  verdict like a marker file does).
- Publish: `bulk_publish_window_marker_locked` (monolithic/single path) uses the slot when D1 holds;
  the deferred request publisher keeps files.
- Directory-level consumers: `rebuild_txn`, vacuum, reshard, backup/restore and `drop-object` must
  treat `data/kf/*.mk` like they treat marker files today (they are empty at rest, so copy/skip and
  recreate-on-demand are both safe; I will enumerate them with `grep` before coding and add a test per
  consumer).

### Blast radius

On-disk: new `.mk` files (see D3). Wire/CLI/config: none. Internal: the marker publish/clear/scan
functions above. Documentation to update: `docs/concepts/storage-model.md`,
`docs/concepts/typed-records.md` n/a, `docs/reference/changelog.md`.

### Test strategy

- Crash model: extend `AUD-SPEED-sync_order_model.py` with the slot states {empty, torn, valid,
  cleared-torn}; assert every state replays correctly or is ignored.
- Engine: recovery tests for each existing marker phase (`SHARD_TEST_PHASE_M/A/I/K/T/C`) running with
  the slot path; kill-and-restart at each; a torn-slot test (corrupt CRC, truncated body) that must be
  ignored, never replayed; a leftover valid slot at startup must be replayed and cleared.
- Fallback: slot creation failure falls back to the file marker; marker larger than the slot uses a file.
- `bench-single-write` A/B: insert/update/delete must beat 5 % (expected ~60 %).
- Gates (once, before push): full suite, ASan+UBSan, TSan x3 (shared state), Opus blind review.

### Out of scope

Bulk/chain markers, the marker body format, group commit, segment/index paths, macOS `F_FULLFSYNC`.


## Bulk measurements (why bulk is in scope)

`bench-bulk-insert` with `SHARD_BENCH_PHASES=1`, 100k records, 5000 per request, 16 shards, ext4.
Counters are cumulative sums over shard windows that run in parallel.

| object | windows | marker publish | marker clear | request wall (median) |
|---|---|---|---|---|
| flat | 320 | 2.61 s total = 8.2 ms/window | 2.87 s total = 9.0 ms/window | ~85 ms |
| 2 indexes | 640 | 5.02 s = 7.8 ms/window | 5.59 s = 8.7 ms/window | ~140 ms |

## Single-write results (slot implemented for the monolithic/single window path)

Interleaved A/B on a pre-warmed object (200k records), same binary; A = `SHARD_DB_NO_MARKER_SLOT=1`
(marker files), B = marker slot. Median of per-round medians, ext4 NVMe.

| phase | marker files | marker slot | change |
|---|---|---|---|
| single insert | 17023 us | 5443 us | **-68.0 %** |
| single update | 18266 us | 6946 us | **-62.0 %** |
| single delete | 15580 us | 3815 us | **-75.5 %** |

Full normal suite: 899 cases, 0 failed (fresh binaries; seven cases that inspect marker files by
name run under `TEST_REGISTER_FILE_MARKERS`, which sets `SHARD_DB_NO_MARKER_SLOT=1`).

Accepted behaviour change (user decision): a slot whose checksum fails is ignored, not fail-closed,
because a torn publish and a corrupted active record cannot be told apart. To be documented in
`docs/concepts/storage-model.md` and the changelog, together with the `SHARD_DB_NO_MARKER_SLOT`
override. Still to do: bulk (deferred) publish via the slot, slot-specific tests (torn, busy fallback,
growth, replay, clear), Opus review.
