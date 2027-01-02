# Storage model

## Current segment contract (2026.12.1)

All objects use VARIABLE-length segment records directly. A fresh stream may
begin at `000000.dat`; a file beginning at `048000.dat` is also valid output
from the 2026.08.1 conversion. Filename ranges are not format markers, and
startup does not rename or convert segments. 2026.12.1 runs no startup
migration: a root must already carry 2026.11.1 clean-open evidence (that
release widened 6-byte `datetime` records and rebuilt their indexes).

shard-db's storage engine is **slotcask** — a bitcask-style key/value layout where keys and values live in separate files. Slotcask has been the default for new objects since 2026.05.1 and is the only supported engine as of 2026.05.5; the legacy probe-into-slot engine (historically "v1") was removed in that release. Operators upgrading from a pre-2026.05.5 install with v1 objects on disk must first run 2026.05.4's `./migrate` to convert them.

For the full on-disk tree, see [Configuration → Storage layout](../getting-started/configuration.md#storage-layout). This page walks through what actually happens when you insert, read, or delete a record.

## Objects, shards, streams

- An **object** is shard-db's table. Every object has a typed schema (`fields.conf`), a per-object keyfile (sharded), per-object segment files (streamed), and optional indexes.
- A **keyfile shard** is one `.kf` file under `<object>/data/kf/`. `splits` is configured per-object and locked to a power of 2 in `{4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}` (`MIN_SPLITS`–`MAX_SPLITS`); default is 4 when `create-object` doesn't pass `splits`. The 3-hex-digit filename (`NNN.kf`) caps the count at 4096. A shard's slot count always derives from its file size (`capacity = (size − 24) / 24`) — the tier table only sizes an empty or freshly created file, and a non-empty keyfile is mapped at its own size by readers and writers alike; a non-empty file whose size is not `24 + n*24` with `n ≥ 1` fails with `EINVAL`. On Linux a fresh (or rebuilt) keyfile is block-reserved with `fallocate(2)` — its full size is real disk use, a full disk fails with a clean `ENOSPC` instead of `SIGBUS`, and a failed allocation at `create-object` rolls the half-created object back through the journaled drop removal (filesystems without `fallocate`, and macOS, write zeros over the new file instead; backups copy data extents only, so restored keyfiles are sparse again). A sparse keyfile is reserved when a bulk window first wants to write through its mapping; if the disk has no room, that window uses `pwrite`, which fails cleanly.
- A **stream** is one append-write lane for value records. Streams have their own subdirectory under `<object>/data/streams/NNN/` containing the active segment file and any rotated-but-not-yet-compacted predecessors. The number of streams is fixed at `create-object` time from the host's CPU count (`SLOTCASK_MAX_STREAMS = 16`).
- A **segment** is one `.dat` file under a stream's directory, named `NNNNNN.dat` (6-digit zero-padded file id). Segments are append-only and rotate at `SLOTCASK_SEG_MAX_BYTES = 128 MB`. Linux zero-writes and syncs up to one 32 MiB chunk of the active segment ahead of the append head (ramped from 256 KiB for a young stream), so `size` counts allocated blocks that can exceed the data by up to a chunk per active file; zeros beyond the head are indistinguishable from the sparse hole they replace, so recovery and scans treat them as empty space.
- A **slot** is one 24-byte entry inside a keyfile shard. Slots point at value records in segment files via `(stream_id, file_id, offset)`.

### How a record routes

Each record's 128-bit xxh128 hash determines two things:

```
shard_id  = hash[0..1]  % splits      # which kf shard owns the slot
stream_id = hash[15]    % streams     # which stream's seg file holds the value
```

Within the chosen shard, the **slot index** is `hash[2..5] % slots_per_shard`; collisions (same slot, different key) are resolved by **linear probing** within the shard — scan forward until an empty slot or the same key is found. Probe chains stay short because shards auto-resplit (double capacity in place) once load crosses 75 %.

The stream choice is independent of the shard. Different writes hashing to the same kf shard but different streams append to different seg files in parallel — no per-shard write serialisation on the value path. Only the kf slot store contends, and that's a single atomic 8-byte instruction.

## Keyfile (kf) format

Every `.kf` file is laid out as:

```
[SlotcaskKfHeader: 24 bytes]
[SlotcaskKfEntry × slots_per_shard]
```

### File header (24 bytes)

```
Offset  Size  Field        Notes
 0       4    magic         'SKF1' (0x31464B53 little-endian)
 4       4    version       SLOTCASK_KF_VERSION (currently 1)
 8       8    total         non-empty slots (live + tombstoned)
16       8    deleted       tombstoned slots
```

`total` is the resplit trigger — tombstones still create probe-chain pressure, so the shard doubles based on `total`, not `total − deleted`. `live = total − deleted` is computed when callers need it (no separate counter).

Updates to the header happen under the shard's wrlock (acquired via `kfcache_acquire(writer=1)`); no atomics required. This is the single source of truth for record counts in v2 — `count` and `orphaned` read it directly (64-bit sums since 2026.12.1; the internal `int` getters saturate at `INT_MAX` instead of wrapping). It is durable in the page cache, so nothing needs rebuilding after a crash (the old `recount` mode was removed in 2026.12.1). The counters are derived from the slots and are re-derived when an interrupted commit could have left them off: the shard's header is recounted from its slots before any retained commit marker is replayed (live gate and startup), and on the request itself when a keyfile `pwrite` failed during a commit (single write or deferred bulk). A slot value outside 0..2 during that recount fails closed: the replay is refused and the marker kept (at startup the daemon refuses to start; the log names the slot and file; restore the object from backup, since vacuum skips a shard with pending markers and `reindex` does not rewrite the keyfile). The scan costs O(slots) of that one shard under its writer lock (seconds at hundreds of millions of slots). Residual: a crash in a window that never published a marker, with only the header page written back, can leave the counters off by that window's records until the next `vacuum` or growth resplit. `deleted` counts every tombstoned slot, including the reservation of a record a bulk insert rejected after reserving its slot (for example by a bitmap distinct-value cap): those records never existed, yet `orphaned`, `vacuum-check` and the auto-vacuum thresholds count them until the next `vacuum` (or reshard) rebuilds the header. `count` is unaffected (`live = total − deleted`).

### Slot entry (24 bytes)

```
Offset  Size  Field        Notes
 0      16    hash          full xxh128 of the key
16       1    flag          0=empty, 1=live, 2=tombstoned
17       1    stream_id     which stream holds the value
18       2    file_id       segment file id within that stream
20       4    offset        byte offset of the value record within that segment
```

The trailing 8 bytes (`flag + stream_id + file_id + offset`) are 8-byte aligned, so **a write or update commits via a single `__atomic_store_n` on that uint64** (`kf_repoint`). After that store is visible to other threads, the new value is the record's authoritative location; the old slot/segment bytes are orphaned (reclaimed on vacuum or by the snake-game pool).

Lookups read the slot and follow `(stream_id, file_id, offset)` into the segment cache to get the value. No data lives in the keyfile — only the pointer to where the data is.

## Segment format

Segment files are append-only. Each record laid down is preceded by an in-segment header that mirrors the keyfile entry's stable fields (so recovery can scan a seg byte-for-byte without needing the kf):

```
Offset  Size  Field
 0      16    hash             xxh128 of the key
16       2    klen             uint16 — key length
18       1    flag             0=empty, 1=live, 2=tombstoned (mirrors kf)
19       1    reserved
20       4    vlen             uint32 — value length
24    klen    key bytes
24+klen vlen  value bytes (typed-binary record)
```

Layout total per record: `24 + klen + vlen` bytes.

VARLEN records are rounded up to the next 8-byte boundary. When a new
record reuses a larger tombstoned slot, the bytes between the record's
natural end and that slot's old capacity are zero-filled padding. Scanners
must therefore advance by the record's natural size and, when they land in
that padding, resynchronize at the next 8-byte-aligned header whose
flag and key hash validate. Since 2026.11.2 the resync targets also
include structurally valid flag=0 records with content — abandoned staged
payloads ("graves": the durable P-phase bytes of a write whose marker and
activation never happened; inert until its segment rotates, and reclaimed
by vacuum; a staged record can also be live-pending until its KFM2 marker
replays, which is why stepping over it by declared size is safe) — and
every such target is hash-verified first. A desync search runs bounded by
the owning object's maximum slot size first, then (on a miss) hole-aware
over the rest of the segment: data extents found via
`lseek(SEEK_DATA/SEEK_HOLE)` on filesystems where a runtime probe trusts
`SEEK_DATA`, read with `pread` (never through the mapping) and padded by
one slot so a record spanning into a hole-punched region still parses;
other filesystems take a rolling `pread` scan. The scan only breaks as an
ordinary unwritten tail once that search proves no hash-valid record lies
ahead; an unrecoverable non-padding desync still aborts the scan so
compaction cannot mistake an unaccounted live record for an empty segment.

**flag at byte 18** mirrors the keyfile flag. A `pwrite()` of one byte tombstones a record without rewriting the value. The kf flag is the *commit truth*; the seg flag is a redundant mirror used by full-segment recovery scans.

### How writes land

1. The writer claims a `(stream_id, file_id, offset)` from the active segment of the target stream — either by appending past the segment's reserved tail or by popping a tombstoned slot from the stream's free pool (snake-game reuse). One mutex per stream serialises tail reservation; pool pops use try-lock.
2. Writer copies `[header][key][value]` into the reserved region via the mmap'd segment.
3. Writer takes the shard's wrlock and finds the slot for this hash (linear probe).
4. **Commit:** writer issues a single atomic 8-byte store on the slot's trailing 8 bytes, transitioning `(flag=0|2, _, _, _)` to `(flag=1, stream_id, file_id, offset)`.
5. Writer increments `header.total` (and `header.deleted--` if reusing a tombstone).

The atomic 8B store is the durability boundary. Page-cache writeback eventually persists everything, but for readers, the moment the store is visible is the moment the record exists.

### Direction-C segment compaction

Vacuum (`vacuum`, no flags) sweeps each stream and pair-merges sparse non-active segments. For every non-active seg in a stream:

1. Stat the seg's live count (segs cache the live count in-memory; recomputed on open if unknown).
2. Pick the two sparsest non-active segs as a (donor, recipient) pair.
3. Migrate the donor's live records into tombstoned holes in the recipient, in batches: write the copies, sync the recipient, then repoint the keyfile entries (`kf_repoint_at_slot`). Each record takes the tightest hole that holds it. A record with no such hole stays, and so does the donor; after the keyfile sync every old copy in that donor is tombstoned. A donor is tried against one recipient per run, so widely mixed record sizes can leave many sparse files; `vacuum --compact` reclaims them.
4. Sync the repointed keyfile shards and unlink the drained donor.

The active seg of each stream is never touched, so concurrent appends after vacuum returns are unaffected. This is the primary disk-reclaim path for delete-heavy workloads — the snake-game free pool reuses tombstone holes *within* the active seg, but only Direction-C compacts across segs.

## Dynamic shard growth — kf auto-resplit

When a kf shard's `header.total × 4 ≥ capacity × 3` (≥ 75 % fill), it doubles in place:

1. Build `<NNN>.kf.new` at twice the slot capacity (header + 2× slot array, sized and block-reserved — `fallocate` on Linux, zero-filled elsewhere).
2. Stream every flag=1 slot from the old file into the new one, computing each slot's new index from `hash[2..5] % new_capacity`. Tombstoned slots are dropped — `new.total = live_copied`, `new.deleted = 0`. Linear probing handles collisions in the larger space.
3. Atomically rename `.new` over the original.
4. Update the kfcache entry to point at the new mmap.

The resplit holds the shard's wrlock; concurrent inserts to that one shard pause for the duration (~80–160 ms at 16M slots, milliseconds at smaller sizes). Reads and inserts on every other shard continue uninterrupted.

Growth is capped at **2^31 slots per shard** (ENG-13, 2026-12-02: about 1.6 billion records at the 75% trigger; at the minimum `splits = 8` an object holds at most about 12.9 billion records, and the ceiling scales as splits × 1.6 billion). Past the cap the shard stops doubling, and request-path writes that need a new slot on it are refused until the operator reshards (`vacuum --splits=N`): bulk stages fail closed with a rate-limited `KF_SHARD_CAP` error line and a per-record "kf shard full" error, and single NEW-key inserts are refused at ≥75% load — single-write updates of existing keys and marker replay continue (bulk stages refuse every write to the shard, updates included; replay may fill toward 100%). At normal sizing the ceiling is unreachable: the sizing table + nightly auto-reshard sweep widen `splits` long before one shard approaches 2^31 slots. The transient exception below the cap: when a shard's growth is temporarily impossible (a failed bitmap remap puts that shard's growth on a 5 s back-off, or a resplit hits an I/O error), a bulk-insert shard stage that needs the growth fails closed — every record of that stage errors, nothing from it commits (`BULK_STAGE_UNGROWN` in the error log) — and the client retries (see [concurrency.md](concurrency.md)). At 80 % load a doubling tier holds ~12.8M live records per shard, and the resplit cost scales with the shard's entry count (~4–5 s at ~25M entries), which is the practical reason not to let one shard grow forever: when the object's live count outgrows its splits, the sizing table recommends more of them — the daemon logs a `RESHARD-HINT` line at the growth event, and the nightly auto-reshard sweep (default on; `AUTO_RESHARD_ENABLE=0` to disable) widens the object into the recommended `splits` automatically. A `splits=4096` object spans tens of billions of live records — well into "you should be partitioning" territory.

**What is capped:** `MAX_SPLITS = 4096` is the maximum number of kf shard *files* per object (`NNN.kf` is three hex digits). Beyond that, partition the object.

## Snake-game free-slot pool

Per stream, an in-memory free list holds `(file_id, offset)` of tombstoned slots ready for reuse. On insert, the writer first tries `pool_pop()` (try-lock; only one consumer at a time); if it gets a free slot, the new record overwrites the tombstoned bytes in place — no segment growth. If the pool is empty (or the try-lock fails), the writer falls through to the tail-append path. Plain bulk-insert staging that finds no free slot at all reserves the tail for up to 64 records (64 KiB) in one step instead of one record at a time.

This makes steady-state delete-then-insert workloads (e.g. a queue) free of fragmentation on the active seg. The pool is rebuilt on `slotcask_open` by scanning each segment's records for `flag=2` entries — done in parallel via `parallel_for_io`, one worker per stream.

The pool only covers the active seg's tombstones and any rotated-but-not-yet-compacted segs. Once Direction-C vacuum drains and unlinks a sparse seg, its tombstones are gone (the live records moved to a denser seg's holes).

## Typed binary records (segment payload)

The value bytes inside each segment record are **not JSON** — they're packed typed fields in the order declared in `fields.conf`. See [Concepts → Typed records](typed-records.md) for the full type list and on-disk sizes.

Because the layout is fixed by the schema, `match_typed()` (query.c) can compare a criterion against a record's payload **without parsing** — it knows at schema-load time where each field starts and how to interpret it. Zero allocations per record, direct byte compares.

## Crash safety

The slotcask engine is "commit on atomic 8B store" — every other byte may be in flight when the process dies:

- **A crash between writing the segment record and committing the kf slot** → the segment bytes are orphaned (no slot points at them). Disk space is wasted until the next vacuum, but no record is corrupted or visible-but-torn.
- **A crash between committing the kf slot and updating `header.total`** → the slot is live and readable; `header.total` is one behind. The next vacuum (or reshard) rebuilds the header. In practice the header is updated under the same kf wrlock and is durable in the page cache, so it survives SIGKILL.
- **A crash mid-resplit** → the `.kf.new` staging file is unlinked on startup before any shard is touched. Original kf stays intact.
- **A crash mid-Direction-C compaction** → either the kf slot's atomic store landed (donor record is now in the recipient) or it didn't (still in the donor). The startup recovery scan reads each segment's flags and rebuilds the free pool; no inconsistency window.

**Rebuild transactions** (`vacuum compact`/`splits`, add-field, edit-field, `truncate`, and the auto-vacuum / auto-reshard threads) stage the old `data/` aside under `.rebuild_txn.active` and commit by renaming it to `.rebuild_txn.done`. A failure or crash before the commit rolls back to the untouched object (at runtime: `<reason>; original data restored`; after a crash: startup recovery). `truncate` (2026.12.1) is the same transaction with an empty new tree: an empty keyfile shard per `splits`, one empty segment per stream, every index republished empty; sequences are reset only after the commit is proven durable.

- **A runtime rollback that itself fails stops the process** (2026.12.1). It used to reply `rollback incomplete, restart required` and keep serving a half-rolled-back object (for example restored records over a truncate's empty indexes, or under a reshard's new geometry). Now the process logs `REBUILD-TXN <db_root>/<object>: <op> failed (<why>) and the rollback could not be completed (<errno>); aborting, startup recovery finishes the rollback` and aborts; the client's connection closes without a reply. An embedded host (the npm package) is terminated too. The next start re-runs the rollback and either completes it or refuses to start with `RECOVERY: rollback failed under <obj_dir>; preserving active state` in the error log (`refusing to start: crash recovery failed`). This also applies to the unattended auto-vacuum and auto-reshard threads. **Exception — cleanup only:** when the rollback itself completed (the live `data/`, `fields.conf`, `schema.conf` geometry and, when flagged, the indexes are restored and `.rebuild_txn.active` is durably renamed to `.rebuild_txn.done`) and only removing that `.rebuild_txn.done` leftover fails, the process keeps serving: the client gets the normal `<reason>; original data restored` reply and the log carries a WARN `REBUILD-TXN <db_root>/<object>: <op> failed (<why>); the rollback completed (original data restored) but removing <path> failed; …`. The leftover holds no data the object depends on; the next rebuild of the object or the next start removes it. If removal keeps failing, every later rebuild or `truncate` of that object fails up front and the next start refuses to start until the leftover is removed (by hand if needed). A rebuild that finds a leftover `.rebuild_txn.done` syncs its parent directory before deleting it.
- **The rollback's index rebuild is lenient**: an index whose new files cannot be confirmed durable does not fail the rollback; it logs `rollback reindex durability unconfirmed for <db_root>/<object>; run reindex on it once storage is healthy`. After that WARN, run `reindex` on the named object (a power loss before writeback could otherwise bring back stale index files — for a truncate rollback, the empty ones — over the restored records).
- **A stale `index.conf` line** (naming a field that `fields.conf` does not declare; only possible by hand-editing) cannot be built. Every rebuild that runs a transaction (`vacuum compact`/`splits`, add-field, edit-field, `truncate`, and the auto-vacuum / auto-reshard threads) checks `index.conf` first and refuses before the transaction begins, with `index.conf names unknown field <f> (index spec <spec>); remove that spec with remove-index first`; nothing is staged and the object keeps serving. Every index rebuild — `reindex`, the rollback's reindex, startup crash recovery and the startup bitmap repair — skips such a line with a `WARN` naming it (counted in `reindex`'s `skipped_invalid_specs`), so a rollback can always complete. Clear the line with `remove-index` and the exact spec text.
- **A non-durable commit**: if the directory sync after the commit rename fails, `vacuum`/add-field/edit-field/reshard still answer success (unchanged), and `truncate` answers `truncate committed … could not be made durable …; sequences were not reset`. In both cases a power loss before the storage error is resolved can roll the operation back at the next start, discarding writes accepted since.
- A committed transaction whose cleanup failed leaves `.rebuild_txn.done` (the whole pre-rebuild `data/`) until the next rebuild of that object or the next start removes it; `size` counts it meanwhile.
- A write whose `index.conf` cannot be read (an open error other than "missing", or a read error) is refused with `cannot read index.conf: <strerror>` before anything changes (2026.12.1); marker replay fails closed the same way. Reads fall back to a scan. `index.conf` lines longer than 255 bytes, or holding a NUL byte, are skipped (logged) by every reader.
- A rebuild transaction needs a `fields.conf` that loads (2026.12.1): `truncate`, `vacuum` compact/splits, auto-vacuum, auto-reshard, add-field and edit-field run the loader's full parse and packed bind on the **live file on disk** (not the cached schema) before anything is staged, and `rebuild_txn_begin` runs it again on its copy (`fields.conf.rollback`, the file a rollback restores) and drops the staging if it fails, so nothing is left behind. A NUL byte, a line of 64 KiB or more (that error wins when both are on one line), a field line that does not parse (unknown type, contradictory modifiers) or a file that does not bind to a packed layout is refused with a named error and no transaction starts. Without the check the corrupt file became `.rebuild_txn.active/fields.conf.rollback`, the rollback reindex failed, the process stopped, and every start copied the corrupt rollback file back. If an object is already stuck that way (`RECOVERY: rollback failed under <obj_dir>`), repair `<obj_dir>/.rebuild_txn.active/fields.conf.rollback` — not the live `fields.conf` — and start again.
- A rebuild transaction needs `data/` to be a real directory: `vacuum compact`/`splits`, add-field, edit-field, `truncate`, auto-vacuum and auto-reshard refuse an object whose `data` is missing, a file, or a **symlink** (`lstat`, not followed) before anything is staged (`Failed to begin rebuild transaction`, or `truncate refused: <object>/data is not a directory` for `truncate`; reason in the error log). A symlinked `data/` (for example onto another volume) is not a supported layout: the staging rename would move the link, not the tree. Mount the volume at the object directory or `DB_ROOT` instead.

On startup, the daemon's `validate_metadata` pass sweeps `.shard-db.lock` (refuses two daemons on one root), validates that every object in `schema.conf` has a `fields.conf` + `data/` tree, and unlinks stale `.new`/`.old` rebuild artifacts. Before any other recovery it replays the `drop-object` journal (`$DB_ROOT/.trash/*.drop`) forward and deletes stray `schema.conf.tmp.*`, `.trash/*.drop.tmp` and orphaned `.trash` entries.

Indexed writes add a durable KFM2 batch commit-intent marker in `data/kf/`
before applying secondary-index changes, published via
`bulk_publish_window_marker_locked` for both single and bulk mutations. If the
process dies at any point after the marker is durable, startup forward-replays
it — driving the M/A/I/K/T/C window (plan → publish → activate → index apply →
kf commit → tombstone old → clear marker) through to completion — and then
clears it. There is no abort-sidecar path: recovery never rolls a marker back.
Marker cleanup (unlink + directory sync) is the sole cleanup step; corrupt or
unparseable marker evidence fails closed rather than being guessed at.

**Single writes overlap their syncs.** After the marker, a single insert,
update or delete applies in the usual order (segment flag, indexes, keyfile)
but runs the segment and keyfile syncs on the IO pool while it syncs the index
files. The old record is tombstoned and the marker cleared only after all of
them succeed. A failed index sync is not retried by that write: the new record
is visible, the reply is `durability outcome pending`, and the marker stays for
the next gate or startup replay. Replay syncs every flag, slot and tombstone it
finds already in place before clearing a marker.

**Per-shard marker slot (2026.12.3).** When a shard has no other marker in
flight and the marker fits (up to 1 MiB), the intent is published into a
preallocated slot file `data/kf/<shard %03x>.mk` instead of a new marker file:
one `pwrite` plus `fdatasync` to publish, and a zeroed header plus
`fdatasync` to clear, with no file creation, `link`, `unlink` or directory
sync (about 13 ms down to 1.4 ms per publish and clear on ext4). The slot holds
at most one window's intent; a window that finds it occupied (a request with
several windows on one shard) publishes a marker file as before, so no log is
needed. A slot is a 32-byte header (magic, version, state, batch id, length,
checksum) followed by the same KFM2 body; it is valid only when the magic,
state, bounds and checksum all match. **A slot that fails its checksum is
ignored, not treated as corruption:** a crash in the middle of a publish
leaves exactly such a record and is normal (nothing after the marker starts
until its sync returns), and a torn publish cannot be told apart from damage
to an active record. Corrupt marker *files* still fail closed. Setting
`SHARD_DB_NO_MARKER_SLOT=1` in the daemon's environment publishes marker files
only (a diagnostic override; slots left behind stay readable and are replayed).

Each window's caller-facing hooks release exactly once, chosen by on-disk
truth rather than the batch's return code: if no marker evidence exists
(pre-marker publication failure, or a window whose every record was
policy-rejected, so publication was skipped entirely) the coordinator fires
`abort_window` — the window was never committed. If the marker is durable and
the window converges, `commit_done` fires. If the marker is durable but the
in-process replay fails to converge (`EINPROGRESS`), the new `release_window`
fires: durable recovery belongs to the marker from that point, and both
`kf_shard_marker_gate` and the startup sweep re-derive every index mutation
from marker + segment bytes without ever re-entering the caller's hooks. A
failed `prepare_window` is self-cleaning and fires no release route.

A prior release (2026.08.1) persisted a matching abort sidecar on post-marker
index-apply failure and rolled the mutation back on recovery. That mechanism
was removed for this release: upgrading onto this version requires the data
directory to already be in a good, recovery-clean state (see
[release notes](../release-notes/) for the upgrade runbook) — this code no
longer interprets a prior release's abort-sidecar files.

### After a disk sync error

Linux reports a writeback error once per open file, so a later sync can succeed although pages were lost. A keyfile or segment whose sync fails is therefore flagged until the process ends: it is never synced or evicted again, writes that need it fail (`EIO`, or `EINPROGRESS` with the marker kept if the write had already committed), the keyfile is not grown, rebuilds (`vacuum --compact`/`--splits`, `truncate`, add-field, edit-field) and restore refuse the object, and shutdown records no clean stamp. The log names the file. Until then the server keeps the file open, so its disk space is not freed even if the object is dropped. Fix the disk, **reboot the machine** (so no unsaved page is read from memory), then start the server; marker replay completes the pending writes.

### Btree damage after a crash

Marker replay re-inserts a window's index entries but cannot restore what an interrupted in-place edit lost. At startup after an unclean stop, every object with pending markers and a btree or trigram index gets a durable `.btheal-pending` flag, its replay skips btree/trigram edits, and it is rebuilt before serving. Details: [Indexes → Damaged index files](indexes.md#damaged-index-files).

## Caches

Two LRU caches sit between the engine and disk:

- **kfcache** — path-keyed cache of mmap'd keyfile shards. Normal size `FCACHE_MAX` (default 4096 entries). The caches close idle files to stay at their normal size, and exceed it while more files are in use at once; each open file costs a file handle and a memory map. Each entry holds `(fd, mmap, header, slot_array, capacity, rwlock)`. Readers take rdlock; writers (inserts, updates, deletes, resplit) take wrlock. Per-entry locks mean a write to one shard blocks only that one shard — every other shard remains fully concurrent.
- **segcache** — path-keyed cache of mmap'd segment files. Same model; normal size `FCACHE_MAX`. Routine record writes take rdlock (each writer owns a unique reserved offset, so they don't conflict on bytes); eviction and recovery take wrlock.

All caches keep at most one entry per file. Both caches LRU-evict once half-full. mmap regions are `MAP_SHARED` so writes hit the page cache directly and become visible to other readers as soon as the atomic store lands.

See [Concepts → Concurrency](concurrency.md) for the full locking model.

## Indexes

Indexes are stored separately from the kf and seg files: `<object>/indexes/<field>/<NNN>.idx` (B+ trees with prefix-compressed leaves). Each indexed field is split into `index_splits_for(splits)` files (non-linear curve in `src/db/types.h`) so reads fan out across all idx-shards via the parallel-for worker pool. When a query can use an index, the server reads the idx-leaf bytes (and only the matching slots' kf entries + seg payloads), never scanning all kf shards.

Index maintenance is hooked into the kf commit: every `slotcask_upsert_with_hooks` or `slotcask_delete_with_hooks` call fires a `pre_commit` callback that resolves the per-field value and writes to (new value) or deletes from (old value) every relevant idx shard. Indexes are always in sync — there's no separate "build" phase for online inserts. The standalone `add-index` path scans every kf shard once, parallelising the field extraction + bulk btree build.

Full detail: [Concepts → Indexes](indexes.md).

## Files (stored blobs, not records)

`<object>/files/<filename>` — uploaded via [put-file](../query-protocol/files.md). Flat layout — basename is the lookup key. Not reachable through queries; fetched directly by filename. (Pre-2026.05.2 stored at `<object>/files/<XX>/<XX>/<filename>` with xxh128 hash buckets; those installs require the historical file-layout migration before upgrading to current releases.)

## Legacy v1 layout (pre-slotcask, removed in 2026.05.5)

Before 2026.05.1 the engine was probe-into-slot: each shard file (`data/NNN.bin`) held a 32-byte header, a Zone A region of 24-byte slot metadata, and a Zone B region of variable-size record payloads — keys and values interleaved within the same file. Writes flipped a `flag` byte in Zone A from 0 to 1 to commit; tombstones flipped it to 2. There was no kf/seg split, no streams, and no atomic 8-byte commit — durability relied on the OS page cache writeback ordering.

This layout was removed in 2026.05.5. Operators on a pre-2026.05.5 install with v1 objects on disk must run 2026.05.4's `./migrate` to convert them to slotcask before upgrading; this binary refuses v1 at load with a clear error.
