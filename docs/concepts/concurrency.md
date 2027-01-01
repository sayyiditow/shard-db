# Concurrency

shard-db is multi-threaded: a worker thread pool services TCP connections, scan paths parallelize across shards, and bulk writes parallelize across streams. The locking model is fine-grained and avoids a global write lock.

## Lock hierarchy (bottom up)

| Scope | Lock type | Purpose |
|---|---|---|
| Per kfcache entry (one kf shard mmap) | rwlock | Readers share; a writer takes exclusive. Commits go through here. |
| Per bitmap-cache entry (one bitmap shard mmap) | rwlock | Readers share; bitmap mutation and rebuild take exclusive. When both kfcache and bitmap are needed, kfcache is acquired first. |
| Per segcache entry (one seg file mmap) | rwlock | Routine record writes take rdlock (each owns a unique offset); eviction/recovery takes wrlock. |
| Per bt_cache entry (one btree mmap) | rwlock | Same model, separate cache. One entry per per-shard idx file. |
| Per stream (one append lane) | mutex + try-lock pool | Tail reservation serialised per stream; free-pool consumers use try-lock. |
| Per object (logical) | rwlock ("objlock") | Normal ops take read; schema mutations take write. |
| Global maps (schemas, indexes, dirs, slotcask registry) | mutex | Short-held, protects cache-lookup structures. |
| Process wide | atomic counters | `in_flight_writes`, `active_threads`, `server_running` — no locks, just atomics. |

### Cross-cache rule: kfcache before bitmap cache

Bitmap bit positions are kf slot numbers, so any operation that resolves
bitmap bits through the corresponding kf shard may need both cache entries at
once. Those paths always acquire the kfcache entry first and the bitmap-cache
entry second. That acquisition order is mandatory; release operations do not
block and therefore do not add lock-order edges. CRUD already has this shape:
the kfcache write lock is the commit lock and bitmap maintenance runs from the
pre-commit hook while it is held. Query emission, KeySet construction, and
bitmap rebuild use the same acquisition order.

Opening the bitmap first is forbidden even for read/read nesting. A concurrent
CRUD writer can hold the kfcache wrlock while waiting for the bitmap wrlock; a
reader holding the bitmap rdlock while waiting for the kfcache rdlock would
complete an AB-BA deadlock. The same holds after releasing a kfcache lock: a
path that dropped its kfcache entry must drop its bitmap handles too before it
takes any kfcache lock again. The indexed count with bitmap post-filters
(`shard_count_worker`) releases its pass-1 kf probe reader and its bitmap
readers together before the pass-2 record fetch, which takes kf readers.

Keyfile rebuilds (growth resplit, vacuum compaction) follow the same order: `kfcache_resplit_locked` holds the kf entry wrlock and takes each affected bitmap shard's wrlock, applying the slot-remapped images in place, so no reader can observe a new keyfile with old bitmap bits.

**Order between bitmaps.** Code that holds more than one bitmap shard lock at once (the keyfile-rebuild remap, the single-insert bitmap staging in `v2_insert_prepare_commit`, the bitmap-only AND-count `bm_intersect_shard_worker`, and the bitmap group-by aggregate) acquires them in one canonical order: ascending path of `<field>/NNN.bm` (`bm_open_many_ro`, `bm_field_lock_cmp`). Bitmap-only readers take no kf lock, so without a shared order a reader holding `kind` and waiting for `flag` would deadlock against a rebuild holding `flag` and waiting for `kind`. The bulk-insert window preopens every bitmap (field, shard) handle it can touch in the same canonical order (`bitmap_prepare_window_preopen`) and reopens parked handles in entry order at apply, so every multi-bitmap holder — readers, the keyfile-rebuild remap, the single-insert staging and the bulk window — shares one acquisition order.

### Returned lock errors in the bitmap cache (Plan C)

Cache-hit and cache-fill rwlock acquisition errors fail `bm_open` immediately
with the exact pthread error in `errno`: no handle is returned and no
unacquired lock is unlocked. A fill's installed fd/map remain cache-owned.
`bm_cache_invalidate_checked` also propagates acquisition errors as `-1`.

Eviction treats nonblocking `EBUSY` as ordinary contention. Other errors make
that candidate unusable, but another candidate may still be evicted
successfully. If no candidate succeeds, a writer waits on the selected busy
candidate; a returned blocking error overrides an earlier try error. Thus a
selected candidate write-held by the calling thread can return `EDEADLK`,
which fails the writer open instead of being retried forever. Ordinary
contention still waits for the other holder to release. Reader opens apply
the same error precedence (they have no selected blocking wait); see
"Cached-only bitmap handles" below for what happens when no error exists.

This is deliberately narrow. `EDEADLK` is a pthread result, not portable
ownership detection: a reader that self-upgrades from a read hold can still
block without an error, and a candidate held by a *different* thread can still
participate in cross-thread circular waits. The guarantee is only: **when an
open fails on a returned lock error it fails promptly with that errno;
ordinary contention still waits.** An error on one eviction candidate does not
by itself fail the open: a later candidate's successful eviction can still
satisfy it, and for writers a selected blocking-wait error is returned only
when no successful eviction remains (a failed try's error is reported only if
no later eviction succeeds either). The
`bm_cache_drop_slot` wait-return-0 identity-change path keeps its successful-
acquire verification and retry, and no error erasure: a blocking-wait failure
overrides an earlier try error, and busy/identity-change results never erase
one.


### Cached-only bitmap handles and checked corrupt-file retirement (Plan D)

**Cached-only handles.** Once the bitmap cache is initialized (always, in the
daemon and embedded mode) every handle `bm_open` returns holds its cache
entry's rwlock, so an in-place keyfile-rebuild remap — which takes the
entry's write lock — can never change the layout under a reader. The two
former uncached returns are gone:

- *Stale publication.* When a cached entry's inode no longer matches the path
  (a replacement was published), the acquirer retires the entry
  non-blockingly and retries. A retirement error fails the open with its exact
  errno; a busy entry (another holder still reads the old inode) consumes an
  admission retry.
- *Saturation.* When every evictable entry is busy and no acquisition error
  occurred, the private mapping is disposed and admission is retried.

Admission is bounded: an initial attempt plus 4 retries, 2 ms apart, shared by
both paths; exhaustion fails the open with `EBUSY`. The bound covers admission
retrying only — an individual lock acquisition (e.g. a writer waiting for a
reader to release, or the selected writer eviction wait) still blocks
normally, so total open latency is not time-bounded. The Plan C error
precedence is unchanged and applies to readers too: a returned acquisition
error with no successful eviction fails the open with that error (never
replaced by `EBUSY`); a later candidate's successful eviction can still
satisfy the open. Only an uninitialized cache (test fixtures) hands out
uncached reader handles; writers require the cache (`ENODEV`).

A file whose header does not describe it — short file, bad magic, invalid
stride/body bounds — fails the open with `EUCLEAN`; open/fstat/mmap failures
keep their real errno.

**Checked retirement before a corrupt skip.** A keyfile rebuild
(`kf_bmfix_prepare`, under the shard's kf write lock, bitmaps in canonical
path order) may skip a corrupt bitmap and leave it to the startup repair
(`.bmfix-NNN` kept; `bmfix_recover_all` rebuilds only the named shards'
bitmaps from kf + segments, and on repair failure with no pending KFM2
commit marker writes `.bmfix-disabled` and serves the object with bitmap
planning disabled and mutations refused until a full `reindex` heals it —
only a repair failure with pending KFM2 markers still refuses startup).
It now does so only after retiring that path's cache
entry with `bm_cache_invalidate_checked`:

- open failed: only an `EUCLEAN` open is skip-eligible (the on-disk corruption
  probe confirms it but never outranks an acquisition error such as
  `EDEADLK`/`EIO`/`EBUSY`, which abort the rebuild);
- prepare rejected the mapped header (`EUCLEAN`): the rebuild first releases
  its own writer handle for that entry (checked), then retires the entry —
  never while still holding that entry's write lock. Earlier retained paths
  precede it in canonical order, so the order is preserved.

`KF_BMFIX_SKIP` is logged only after a successful retirement. If the release
or the retirement fails, the rebuild of that shard is abandoned instead
(`KF_BMFIX_PREPARE_FAILED`, 5 s growth back-off): light vacuum reports
`keyfile compaction failed` and the refused shard's keyfile is unchanged
(vacuum compacts shards independently, so other shards may already have been
compacted). A growth resplit that cannot run keeps the shard ungrown, and a
bulk upsert stage needing that growth fails closed (`BULK_STAGE_UNGROWN`) for
the client to retry. This is the below-the-cap path only: at the ENG-13
2^31-slot growth ceiling the refusal is a capacity state, not a transient
failure — the stage reports `cap_reached`, the daemon logs the rate-limited
`KF_SHARD_CAP` line instead of `BULK_STAGE_UNGROWN`, and every failed record
carries the "kf shard full ... increase splits" operator text (see
[bulk.md](../query-protocol/bulk.md)).

**Bitmap read failures are errors, not missing rows.** Read consumers treat a
never-written shard file (`ENOENT`) as logically empty, but any other open
failure is a hard error that propagates out of every worker fan-out after all
workers join; KeySet collectors check every insert, and a full set (matches
grew between sizing and enumeration) discards the collection with `ENOBUFS`
rather than returning a truncated one. Bitmap handles are released before any
record fetch (kfcache-before-bitmap order is unchanged).

## Per-kfcache-entry rwlock — the commit lock

Every mmapped keyfile shard has its own rwlock. This is the hot path for both reads and writes:

- **Reads** (`get`, `find`, `count`, `aggregate`, scans) take **shared** (rdlock) on the kf shard they're touching. Multiple readers can probe the same shard simultaneously.
- **Writes** (`insert`, `update`, `delete`, kf auto-resplit) take **exclusive** (wrlock) on the shard they're modifying. A writer blocks readers only on that one shard.

Because records route by `hash[0..1] % splits`, every CRUD operation touches exactly one kf shard. Other shards remain fully concurrent. Full scans parallelize across shards — one task per shard — and each task locks only the shard it's reading.

The commit itself is a single `__atomic_store_n` on the slot's trailing 8 bytes (`flag + stream_id + file_id + offset`) while the wrlock is held. Other writers to *this* shard are blocked; readers on *other* shards continue unaffected.

## Per-segcache-entry rwlock — the value path

Segment writes use a different pattern. Each writer:

1. Reserves a `(stream_id, file_id, offset)` from the active segment's tail under the stream's mutex (a single contended mutex per stream, held for microseconds).
2. Takes **rdlock** on the segcache entry for the chosen segment.
3. Writes its record bytes at the reserved offset (no overlap with any other writer — each owns a unique region).
4. Releases rdlock.

The segcache **wrlock** is reserved for cache eviction (mmap teardown) and recovery scans. The rdlock-during-write pattern is safe because the kf commit is the publication step: until the atomic 8B store on the kf slot completes, no reader knows the segment bytes exist. After the store, readers acquire the same segcache rdlock to read them — but by then the bytes are fully written.

This means a typical concurrent-insert workload sees **two locks per write**, both shared: kf-shard wrlock (held for the slot store and counter bump, ~microseconds) and seg rdlock (held for the memcpy, ~microseconds). Different writers to different streams + different shards run truly in parallel.

## Per-bt_cache-entry rwlock (per-shard btree, 2026.05.1+)

Each indexed field is sharded into `index_splits_for(splits)` btree files (`<obj>/indexes/<field>/NNN.idx`). Every btree file has its own rwlock — same model as kfcache, separate cache (`BT_CACHE_MAX = FCACHE_MAX/4`, derived). Writes route by record hash to a single idx-shard; reads fan out across all shards in parallel via the `parallel_for` worker pool. A writer that misses the cache on an absent shard creates it **outside** `bt_cache_lock` (`bt_create_shard_file`: unique temp, fsync, `link` publish, parent fsync), then re-probes the cache under the lock and retries the acquire if another thread cached the path meanwhile; an existing shard costs one `stat` and no fsync work. The private `.rebuild-XXXXXX` temps of rebuild/reindex use their own init mode and never go through the creation helper.

This was the central reason for the per-shard layout. Pre-2026.05.1, a single `<field>.idx` file meant `bulk_build` (which truncates and rewrites the whole file) raced against in-flight readers holding an mmap of intermediate state. Per-file rwlocks give writers and readers proper isolation, and the parallel fan-out turns indexed lookups into N-way concurrent btree probes for free.

### Indexed-read lock rule: never block on kfcache while holding a btree lock

The write path takes `kfcache wrlock → bt_cache wrlock` (mutation windows run
phase-I index apply under the held kf writer). Therefore **no btree-lock-holding
context may block on kfcache** — that inversion AB-BA-deadlocks against any
concurrent indexed write. Every reader executor complies with one of two
patterns:

1. **Try-then-release (ordered walks, cursor pagination):** callbacks that
   need the record call `read_record_ref_try` through their
   `BtOrderedWalkHandle`; on `EBUSY` they release every iterator, perform
   the normal blocking fetch, and the walk reopens past the delivered
   `(value,hash)`. A reopen that fails
   fails the whole walk (`-1`, errno kept), the same as a failed first open: the
   cursor is never retired, because dropping it would return a short page that
   looks complete. When rows are already on the wire the response ends
   unterminated; otherwise the caller replies with a normal error.
2. **Owner-thread chunking (streaming find, composite key, min/max walk,
   varlen group-by):** fan-out workers own private `BtRangeIter`s and drain
   a bounded hash batch, **close their own iterator**, do the blocking bulk
   fetch outside any bt lock, then reopen past the last delivered
   entry using inclusive bounds plus the raw-hash16 tiebreak skip. Worker
   memory stays bounded (per-worker cap derived from `QUERY_BUFFER_MB`),
   and no cross-thread iterator state exists.
3. **Deferred drain (bitmap-primary streaming find):** the bitmap walk has
   no resume primitive and must hold the shard's kf reader + bitmap handle
   for the whole emit, so its collector **never flushes or fetches inside a
   callback** — `stream_find_defer_cb` only appends to a per-walk-thread
   batch (bounded by the `QUERY_BUFFER_MB` per-query budget), and each
   worker issues one blocking bulk fetch via `bm_defer_drain_if_armed`
   only after `bitmap_emit_*_for_shard` returned and both handles are
   released. An inline flush here would nest a second kfcache read
   acquire of the walked shard under the held one — a
   `PREFER_WRITER_NONRECURSIVE` self-deadlock against any queued window
   writer.

Calling blocking record-fetch helpers directly from any bt-callback context
recreates the deadlock; bitmap-walk callbacks must never flush at all.

Related liveness rule: object-wide counter sums (`slotcask_sum_kf_totals`,
used by counts and find-total hints) read shard headers via lock-free
`pread` **by design** — a mutation window legitimately holds one kf wrlock
for its entire M→C span, and taking per-shard readers there would stall
every unrelated read for the whole window. Counter values are advisory
metadata; each shard contributes an internally-consistent pre- or
post-window pair.

## Cache identity elision (2026.12+)

`kfcache_acquire` and `segcache_acquire` no longer `stat` the file on every warm hit. A hit skips the check only when no object-exclusive holder is active anywhere (`g_objlock_excl_active == 0`, read first) and the entry's `identity_epoch` equals `g_cache_identity_epoch` (read second). The epoch is bumped by `objlock_wrlock`, by `objlock_wrunlock` (before the rwlock is released), by the keyfile growth rename in `kfcache_resplit_locked` (the one replacement done under the shared objlock) and by `slotcask_close`. Every stamp is the epoch loaded *before* the open or `stat` that proved the identity. Consequence: anything that replaces or deletes a cached keyfile or segment path must do so inside `objlock_wrlock` (every rebuild, vacuum, truncate, restore, drop, reshard and reindex does) or bump the epoch itself; changing database files under a live daemon is unsupported.

## Writer preference on file-cache rwlocks (2026.07.x+)

`bt_cache`, `kfcache`, `segcache`, and the bitmap cache initialize their
per-file rwlocks writer-preferring on glibc/Linux
(`PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP`, via
`rwlock_init_writer_preferring()` in `shard_db_internal.h`). Default-attribute
`pthread_rwlock_t` on glibc/NPTL prefers readers indefinitely: a writer
blocked in `pthread_rwlock_wrlock()` on one of these per-file locks could be
starved by continuous concurrent reader traffic on that same file, since new
readers were always granted ahead of a waiting writer. The writer-preferring
attribute instead queues new readers behind an already-waiting writer, so a
writer is guaranteed to make progress once it starts waiting, at some cost
to peak reader throughput on a hot file under sustained write pressure.

On non-glibc platforms (macOS, other Linux libcs), `pthread_rwlockattr_setkind_np`
and the `_NONRECURSIVE_NP` attribute don't exist — there's no portable
equivalent to fall back to. These four caches keep the platform default
there (no writer-preference guarantee), same as before this change.

`objlock` (below) is unchanged everywhere, on every platform: it
deliberately keeps default-attribute (platform-default) rwlocks, because its
API permits a thread to hold a recursive read lock, which a nonrecursive
writer-preferring policy doesn't support safely — a recursive reader could
self-deadlock behind a queued writer.

## Per-stream mutex + free pool

Each of the (up-to-16) write streams has:

- **`rotation_lock`** — the mutex that serialises tail reservation in the active segment. Held only long enough to bump `reserve_off` by `(24 + klen + vlen)` bytes and check for segment rotation (≥ 128 MB → start a new seg file). Microseconds per write.
- **`pool_lock` + free_slots[]** — the snake-game pool of tombstoned slots ready for reuse. Consumers use `pthread_mutex_trylock`; only one consumer at a time. If the trylock fails, the writer falls through to tail reservation. The pool's been kept lock-light because contention here regresses sustained-delete workloads.

Two different writers hashing to the same stream contend on `rotation_lock` briefly. Two writers hashing to different streams don't share a stream-level lock at all — they only contend in kfcache, and only if their target shards happen to overlap (which is independent of stream choice — `shard_id = hash[0..1] % splits`, `stream_id = hash[15] % streams`).

## Per-object rwlock ("objlock")

Layered on top of the per-shard locks. Every JSON request gets classified:

- **Normal ops** (all CRUD, queries, bulk ops) → `objlock_rdlock()`. Many concurrent.
- **Schema mutations** (`add-field`, `remove-field`, `rename-field`, `vacuum --compact`, `vacuum --splits`, `truncate`, `add-index`, `remove-index`) and `backup` → `objlock_wrlock()`. Blocks everyone; held only for the duration of the rebuild. `backup` holds it for the whole copy.

`add-index`/`remove-index` take `objlock_wrlock()` (not `objlock_rdlock()`, despite mutating rather than restructuring schema) because both `unlink()` and rebuild index files in place — the same pattern `vacuum`/`truncate` use. Without the exclusive lock, a concurrent insert's on-the-fly index maintenance can land on the same file mid-rebuild and either get silently discarded or corrupt the B-tree pages being written (fixed in 2026.07.1 — see [changelog](../reference/changelog.md#2026071)).

This serializes schema rebuilds against everything else without holding a long-lived lock during normal traffic.

**Joins lock every participating object together.** A `find` with `join` replaces its single `objlock_rdlock` with `objlock_rdlock_many` over the driver plus every distinct remote object (de-duplicated, sorted by `db_root:object` key before acquisition; released in reverse by `objlock_rdunlock_many` on every exit). Because all locks are taken up front in one canonical order, join A→B and join B→A cannot deadlock against each other or against a pending writer on either object; a remote `vacuum`/`add-field`/`edit-field`/`drop-object` waits for in-flight joins instead of running through one. `objlock` deliberately stays default-attribute (reader-preferring), so steady join traffic or a slow-reading client can delay a writer on the remote as it already can on the driver. The lock set is held for the whole streamed response.

**Btree heal gate (before the object lock).** While the self-heal has an object QUARANTINED ([Indexes → Damaged index files](indexes.md#damaged-index-files)), every request on it waits in `btheal_gate_wait` **before taking any object lock** (JSON, NQL and text dispatch alike; a join gates every object it names). The wait holds no lock, so a stuck heal never pins an objlock reader, and at most `max(1, workers/2)` requests wait per object. After the gate the request takes its objlock as usual and then re-checks: a write or schema mode that finds the object QUARANTINED again (it was quarantined between the gate and the lock) releases its locks and re-gates, one that finds it DEGRADED is refused before any change. The healer takes `objlock_wrlock` like any rebuild, so it also waits out in-flight requests that passed the gate. The heal table is guarded by one leaf rwlock (`g_rt_rw`) that nothing is acquired under except the table's own fields; every fault hook called under `bt_cache_lock` or a btree lock only takes it, never an objlock. While any entry exists, every live btree acquire also takes the table's read lock (one cache line of cross-core traffic per acquire); with no entry the check is a single relaxed atomic load.

The lock table itself is a pointer-indirected, growable open-addressed directory (initial capacity 1024 `db_root:object` entries, doubling at 50% load). Each entry is individually heap-allocated and **never moved or freed until process shutdown**, so a directory grow only reallocates the array of pointers — no in-flight lock holder is ever invalidated, and because entries are immortal (no eviction), no pin/refcount/stale-name machinery is needed.

`objlock_rdlock()`/`objlock_wrlock()` return `int`: `0` on success, `-1` if growing the directory or allocating the entry failed (out of memory). Callers must abort the operation on `-1` rather than proceed unprotected. `objlock_rdunlock()`/`objlock_wrunlock()` remain `void` — they only ever resolve an entry that a successful lock created, so they cannot allocate and cannot practically fail.

At teardown, entries are freed under the same no-in-flight-operations quiescence the cache shutdowns (`bt_cache_shutdown`/`slotcask_shutdown`) already require: the daemon stop path joins the request-worker pool, drains in-flight writes, and stops background threads before teardown; embedded callers must ensure every `shard_db_query()` has returned before calling `shard_db_close()`.

## Guarded writes: all-shard writer reservation (2026.10)

Object-scope write guards (`if_match` / `if_no_match`, see
[cas.md](../query-protocol/cas.md#object-scope-guards-if_match-if_no_match))
must prove an existence/absence verdict over *all* of an object's live
records and commit the guarded mutation against that same state. They
keep the ordinary **shared** objlock — schema/maintenance changes stay
excluded — and additionally **reserve every existing per-shard writer
gate** for the object:

- **Acquisition.** `slotcask_write_reservation_begin` try-locks the
  gates in ascending shard order; on contention it releases the partial
  set before retrying (1 ms backoff). It never blocks on a later gate
  while retaining earlier ones, so an older multi-shard transaction can
  always finish: no pool-dependency cycle. Acquisition is not fair —
  sustained write traffic can delay a guard. The reservation requires a
  pinned same-instance registry handle and runs on one thread;
  nested reservations reject.
- **Borrowing.** While the reservation is live, the ordinary
  `writer_gate_lock`/`writer_gate_unlock` wrappers on that thread
  *borrow* the matching gate instead of re-locking the mutex — recovery,
  the guard search, and the single-write commit run inside one
  reservation without recursive locking. Other threads still take gates
  the normal way (i.e. they wait).
- **Scoped inline execution.** The reserving thread enters a TLS
  inline-execution scope (`parallel_inline_enter`) for the whole
  reservation: both the CPU and IO pools dispatch their sub-tasks inline
  on the calling thread while the scope is active, so no work is ever
  enqueued to pools whose workers may be blocked on the reserved gates
  (deadlock avoidance). This affects nested `parallel_for` /
  `parallel_for_io` calls too, and changes nothing for other threads.
- **Recovery first.** The guarded path replays retained KFM2 commit
  markers object-wide (`marker_recovery_sweep_object`) *after* the
  reservation and *before* the guard search — ordinary mutations replay
  only their touched shard, so an old retained marker on another shard
  could otherwise invalidate an absence proof. A corrupt or unreplayable
  marker rejects the guarded write (fail closed). Recovery may finish an
  earlier durable write even when the guarded request itself later fails
  its guard.
- **Readers.** Reader paths never acquire writer gates. Reads continue
  during a guard check — including reads of shards whose gates are
  reserved — subject to the existing per-shard kf/index/cache rwlocks
  (replay and the commit itself can briefly block reads of the affected
  shards, including durability I/O already performed under kf write
  locks). This is reader concurrency, not a lock-free read or a
  snapshot guarantee.
- **Release order.** Gates release in reverse acquisition order, then
  the inline scope ends, then the shared objlock and the registry pin.
- **No new primitives.** The reservation uses only the existing
  per-shard writer gates, objlock, and registry pin — no new mutex, no
  new thread. Ordinary gate instrumentation is unchanged.

Cost: guarded work runs serially on its request thread while every
competing writer on the object waits; full-scan fallbacks can be
expensive; and reserving all gates (up to `MAX_SPLITS`) plus retained
marker replay adds overhead. See the guard cost model in
[cas.md](../query-protocol/cas.md#object-scope-guards-if_match-if_no_match).

## Write drain on shutdown

`./shard-db stop` sets `server_running = 0` (atomic) to refuse new connections and waits up to 30 seconds for the `in_flight_writes` atomic to reach zero. This guarantees that every write that entered the server before shutdown either committed or returned an error — no half-written records.

Reads are not drained; they're safe to abandon mid-scan.

`AUTO_VACUUM`/`AUTO_RESHARD_ENABLE`'s background threads are joined (not detached) as part of this same shutdown sequence, before the live cache teardown (`slotcask_shutdown`/`kfcache_shutdown` and `bt_cache_shutdown`). If either thread is mid-sweep on an object when `stop` is issued, shutdown waits for that item to finish — unbounded in theory, but no worse in practice than the exclusive objlock that operation already holds against all other traffic on that object. This closes a use-after-free race: without the join, `kfcache_shutdown()` could free/destroy the kfcache array while a reshard/vacuum thread was still using it.

## Warmup thread vs. concurrent vacuum/rebuild

`warmup_thread` (`src/db/server.c`) walks the whole `db_root` tree at
startup and fans out one I/O-pool task per kf shard (`WarmupKfTask` /
`warmup_kf_task_fn`) to pre-fault pages into cache. Phase 1 (the tree walk
that collects tasks) and phase 2 (the pool actually running them) are not
atomic with each other — a task collected early in the walk can sit queued,
holding no lock at all, for as long as the rest of the walk takes, which is
easily long enough for a concurrent `vacuum --splits`/`--compact` to run to
full completion on that same object: take `objlock_wrlock()`, rewrite
`schema.conf`, call `slotcask_registry_invalidate` (which frees the old
`SlotcaskDb`), release the wrlock.

Because of that gap, `warmup_kf_task_fn` must never carry a `SlotcaskDb*`
(or the `SlotcaskSchemaInfo` used to obtain one) captured during phase 1
across into phase 2 — either can go stale mid-gap, and reusing stale info
on a subsequent registry miss would silently reopen the object at the
*wrong* shape (`rebuild_object_v2` invalidates the registry but never
repopulates it, so the first `registry_get` after a rebuild is the one that
determines the reopened shape). Instead, each task reloads the schema and
re-resolves the registry entry fresh, under its own `objlock_rdlock()`,
taken only at the point the task actually runs — not back in phase 1. That
lock is mutually exclusive with the vacuum's wrlock, so the reload always
observes either the fully-pre-rebuild or fully-post-rebuild schema, never a
torn one. This closed a real UAF (`docs/plans/2026-07-20-warmup-kftask-stale-sdb-uaf.md`):
the first-pass fix re-resolved the `SlotcaskDb*` but still reused a
phase-1-captured `SlotcaskSchemaInfo`, which is exactly as stale-able as the
pointer it replaced.

Two test-only delay knobs (`WARMUP_TEST_DELAY_MS`, inside the rdlock;
`WARMUP_TEST_PRELOCK_DELAY_MS`, before it's even taken) exist to
deterministically exercise both shapes of the race:
`test_warmup_vacuum_race.c` proves mutual exclusion while both are
in-flight (delay fires *inside* the rdlock, so the vacuum's wrlock request
necessarily overlaps in time); `test_warmup_vacuum_norace.c` proves the
no-overlap case — vacuum completes *entirely* before the delayed task ever
attempts the rdlock — still leaves the daemon crash-free and the object
correctly re-resolved to its new post-vacuum shape.

## Bulk mutations: two-epoch pipelining and per-shard writer gates

Bulk mutations (all six `bulk-insert` / `bulk-update` / `bulk-delete` forms)
execute as **one deferred request** spanning the whole command. The request
dispatches **one pipeline task per touched shard** to the I/O thread pool —
they run **concurrently**, and per-shard **writer gates** (plain per-shard
admission mutexes, `SlotcaskDb.writer_gates`) provide admission: each task
takes its shard's gate and holds it for that shard's complete commit
pipeline. Deadlock freedom is the hold-and-wait property (G1′): a task
holds exactly its own gate start-to-finish and never waits on another gate
while holding it, and a task waiting for a gate holds nothing. Ordinary
mutating writers (single
insert/update/delete, legacy bulk entries, pre-grow) take exactly one gate
around their mutation, via the central legacy transaction
(`slotcask_bulk_mutation_transaction`). Readers never touch the gates. So:

- requests on disjoint shards of one object run concurrently, and requests
  overlapping only partially pipeline: one request's untouched shards
  proceed while another is still mid-request;
- requests sharing a shard serialize on that shard's gate, for that shard's
  pipeline only;
- a single write to a shard stalls at most for that shard's current
  pipeline; a write to an untouched shard proceeds;
- the kf rwlock stays **step-local**: acquired and released inside the same
  pipeline step, so readers only ever see coherent states (old committed
  record before finalize, new committed record after);
- concurrent pipelines **coalesce durability syncs per file** (a sync runs
  once; overlapping syncers skip once a completed sync covered their
  bytes). Since B3a this coalescing is **process-wide** for index
  files (btree + trigram + bitmap-leg path syncs) and the marker
  directory via path-keyed durability epochs
  (`src/db/durability_epoch.c`): concurrent requests syncing the same
  file or the same `data/kf` dir share one raw fdatasync/fsync, and a
  failed raw op fails its whole registration window with a failed
  round's errno. Segments keep the B2 dirty-flag per-window coalescer;
  the K barrier needs none (only one window is ever in flight per
  shard).

Per shard the pipeline runs, in order (durability invariants I1–I5 below
are per-window properties and are unchanged):

```
gate          : writer gate of shard s (held by this shard's task)
replay+stage  : gate replay of retained markers → folded pre-grow → stage
barrier P     : this shard's staged payload bytes, deduped, one sync   [I2]
publish       : per window: plan → D5 fallback sync → no-replace link
barrier M     : ONE fsync(data/kf dir) — this shard's markers durable  [I4]
finalize      : per published window: A → I(apply) → K → T-record
                (ENG-3: stops behind a failed window; ENG-5: the deferred
                OLD tombstone flag is STORED by the commit barrier, after
                the index flush, the kf flush and the A sync — finalize only records it)
commit        : merged index flush [I1] + one kf sync + A segment sync +
                T store + T segment sync + batched marker unlink +
                ONE fsync(data/kf dir)
release       : terminal hooks (commit_done / release_window) and frees,
                then the writer gate
```

**B3b — commit-chain merge.** Before taking the gate, a bulk pipeline
task registers itself in its shard's bounded admission queue (5 slots).
The current gate holder — after its own stage, before its commit work —
admits up to four already-queued same-kind requests targeting the same
shard, stages each once under the gate it already holds, and runs ONE
owner-preserving commit chain over all members' windows: the P payload
sync, the M directory fsync, and the I/K/A/T/clear commit barriers are
each performed once for the whole chain over merged (sorted, deduped)
touch/location/slot sets, while stage, publish, finalize, fold, and
terminal cleanup stay per member through each member's own
`SlotcaskBulkRequest` / `BulkMutationTxn` / `ReqShard` (no window ever
moves between requests; marker identity keeps each member's own request
nonce). Uncontended requests are unchanged — a solo request is a
one-member chain performing exactly the passes listed above. Member
cleanup is per-owner: each member's fold writes its own
`SlotcaskBulkShardInput.rc`/`error_no` and its own release path runs
under the chain's single gate hold before any admitted waiter is
signalled; an admitted waiter's task returns without staging. Mixed
upsert/delete requests and queue-full overflow serialize normally
(own chain each). Failure scoping below is unchanged and applies per
member; a merged-barrier failure (e.g. the chain's P or K sync) marks
exactly the contributing members.

Failure stays shard- and window-scoped: a stage or payload-flush failure is
a hard error for that shard only (records report -1, no markers); one
window's publish failure doesn't stop its siblings; anything failing after a
window's marker publication (dir fsync, finalize, commit barriers, clear)
retains that window's marker and reports `EINPROGRESS` with
`out_durability_degraded` / per-shard `rc = -2`; sibling shards that already
completed stay committed. The next writer's gate replays any retained marker
before planning; startup recovery replays via the same exact-path
(`MarkerRef`) machinery.

## Single-record and legacy windows

Single-record writes and any remaining legacy bulk callers run the
per-window M/A/I/K/T/C protocol with immediate per-window durability (via
`marker_publish_and_sync_dir` and per-phase syncs), under one writer gate.
Marker format and replay machinery are shared with the deferred path.

## Durability invariants (bulk paths)

- **I1** — index mutations are durable before the marker that would
  re-apply them is cleared (the commit flush precedes every marker clear).
- **I2** — segment payload bytes are durable before any marker referencing
  them (epoch-1 flush for P-wave records; immediate pre-marker sync for
  OLD-derived fallback records).
- **I3** — a newly created segment file's directory entry is fsynced at
  creation, before any marker can reference the file.
- **I4** — each shard pipeline makes that shard's marker directory entries
  durable with `fsync(data/kf dir)` before any of its window mutations
  (A/I/K/T) run.
- **I5** — a touched shard is exclusively reserved against mutating writers
  from before its gate replay until after its batched clear, by the
  per-shard writer gate.

## Durability: window barriers and eviction-time flush

Durability is bounded synchronously by the per-window M/A/I/K/T/C marker protocol (see [storage-model.md](storage-model.md)), not by a periodic background sweep — a mutation's durability point is the fsync'd marker write, not a subsequent timed flush. There is no longer a mandatory background durability-sync thread; each cache entry's `dirty`/`dirty_since_ms` fields (`_Atomic`, on every kf/seg/bt/bm cache entry) are only consumed synchronously, at cache-eviction time.

`durability_flush_dirty()` (`src/db/durability.c`) is called inline whenever `kfcache_acquire`/`segcache_acquire`/the bt/bm cache pick an LRU victim to evict (`bitmap.c`, `btree.c`, `slotcask.c`): before a dirty mapping is dropped from the cache, it is `msync()`-ed so a crash after eviction can't lose it. A failed sync restores the entry's dirty state (and its earliest `dirty_since_ms`, via `durability_restore_earliest`). Bitmap and btree entries then record heal evidence; keyfile and segment entries are flagged and never synced or evicted again (see [storage-model.md](storage-model.md#after-a-disk-sync-error)). `durability_mark_dirty()` sets these fields at each of its call sites (`bitmap.c`, `btree.c`, `slotcask.c`) purely to feed this eviction-time flush — there is no other consumer.

## Commit semantics (v2)

A v2 write is sequenced as:

1. Reserve a segment offset under the stream's `rotation_lock`.
2. Take seg rdlock; write `[24B header][key][value]` to the reserved offset; release seg rdlock.
3. Take kf wrlock for the target shard; linear-probe to the slot for this hash.
4. **Commit:** `__atomic_store_n` on the slot's trailing 8 bytes — transitions `(flag=0|2, _, _, _)` to `(flag=1, stream_id, file_id, offset)`. Acquire/release ordering pairs with the reader's `__atomic_load_n` on the same bytes.
5. Bump `header.total` (and `header.deleted--` if this was a tombstone reuse).
6. Release kf wrlock.

If the process dies between steps 2 and 4, the segment bytes are orphaned (no kf slot points at them) but no record is visible-but-torn. If it dies after step 4, the record is durable in the page cache.

Tombstone (`delete`) is the same sequence with `flag=2` and no segment write. Update is read-old-then-write-new (the old segment bytes become orphaned + reclaimable by vacuum or the snake-game pool).

## Parallel bulk preparation

A bulk insert or update with at least 2 MiB of records, on a compute pool of at least 3 threads, is prepared on that pool before the storage engine starts (`typed_bulk_insert.c`), provided no other request of that size was preparing when it started; otherwise it is prepared on its own thread, as smaller requests are. The records text is cut at record boundaries (JSON) or line ends (CSV) into at most about 64 chunks. Workers share only a lock-free duplicate table and atomic budget counters; each writes its own rows. Sequence numbers are still drawn once, on the request thread, and assigned in input order. The request holds the object's read lock, as all of a bulk write does, but no kf-shard or index lock during this phase. The chunks queue behind other work on the pool and that wait counts against the request's timeout, so on a busy pool a short timeout can report `query_timeout` before anything is written.

## Parallel scan workers

For any `find` / `count` / `aggregate` without an index, the scan path spawns `THREADS` parallel workers (default `4 × nproc`). Each worker:

1. Takes a kf shard from the work queue.
2. Acquires the kf shard's rdlock; walks the slot array; for each `flag=1` slot, follows `(stream_id, file_id, offset)` into the segcache (rdlock).
3. Runs `match_typed()` against the segment payload — zero-malloc byte compares.

Aggregates accumulate into per-thread counters and fold at the end. No shared lock in the hot loop.

For indexed multi-criteria, the planner walks the primary index's hits in parallel via `parallel_for`, with each worker filtering remaining criteria against its slice. AND-intersect (`PRIMARY_INTERSECT`) builds candidate KeySets in parallel — one per indexed leaf — then intersects them lock-free via xxh128-keyed open addressing.

## Parallel index build

`cmd_add_indexes` with multiple fields does a **single** kf-and-seg scan and emits tuples to per-field sort buffers in parallel. Then runs **one worker per indexed field** (`idx_build_field_worker`) — each worker buckets entries by idx-shard locally and merges them sequentially. Replaces the pre-2026.05.1 dispatch shape (14 fields × N idx-shards = 100+ tasks) with a flat 14-task fan-out — fewer queue contention points, same total work.

The adaptive batcher introduced in 2026.05.3 groups fields into passes that fit `INDEX_BUILD_BUDGET_MB` — large-record schemas at 25M+ no longer OOM the host during reindex.

## Statement timeout

Set `TIMEOUT=<seconds>` in db.env for a global default, or pass `"timeout_ms":N` per request to override. Every scan loop calls `query_deadline_tick()` every 1024 iterations — coarse monotonic-clock check via `_Atomic int timed_out`. When exceeded, the query returns `{"error":"query_timeout"}`. Precision is millisecond-accurate for long scans; the check granularity means a query finishes its current 1024-record chunk before actually stopping.

Bulk writes check the deadline for the last time just before their first write (`bulk_write_gate_expired`). Past that point nothing checks it, so a request is never left partly written by a timeout.

## Per-query memory cap

`QUERY_BUFFER_MB` (default 256) caps the intermediate buffers any single query can hold. Checked at every collection site (ordered find buffer, aggregate hash tables, OR KeySet, AND-intersection KeySets, bulk-delete/update key list, btree hash collection, indexed-find record batches). When exceeded → `{"error":"query memory buffer exceeded; narrow criteria, add limit/offset, or stream via fetch+cursor"}`, except at the indexed-find record batch: a batch that does not fit is retried at half size, and a single record larger than the budget fails the query mid-stream (unterminated response, no error object). Prevents one bad query from monopolising RAM. Pair with whole-process containment (`MemoryMax=`, cgroup `memory.max`) as a backstop.

## Crash consistency

- **Writes** — atomic 8B store on the kf slot is the commit (see above). Crash before that = invisible record + orphaned segment bytes. Crash after = durable record.
- **kf resplits** — build `<NNN>.kf.new`, rename atomically. Crash before rename = original intact (staged file unlinked on startup). Crash after = new file in place.
- **Direction-C seg compaction** — each record's migration is a single `kf_repoint_at_slot` atomic store. Crash mid-compaction leaves a partially-drained donor seg, which the next vacuum picks up.
- **Schema mutations** (vacuum --compact, add-field, etc.) — build the new tree under `.new` paths, rename atomically. Same as v1.
- **Startup sweep** — any leftover `.new` files under any object are unlinked on startup before accepting connections.

## What's NOT transactional

shard-db is not a multi-statement ACID database. There are **no transactions across records**. CAS is per-record (`insert if_not_exists`, `update if:{...}`) and gives you optimistic concurrency control without locks.

If you need to update two records atomically, your options are:

- Write-ahead log your intent into a third record as a staging step.
- Use `bulk-update` with `criteria` — still per-record CAS, but batched.
- Combine `auto_update` with a `version:long:default=seq(...)` field and compare-and-swap on version.

## Connection scaling

Each connection runs on a worker thread (bounded by `WORKERS`, default = `max(nproc, 4)`). The accept loop in `src/db/server.c` uses `poll(2)` on both Linux and macOS — the listen socket is a single fd, so `epoll`'s selectivity has nothing to gain over the POSIX baseline `poll`, and one accept path runs everywhere. Ready connections are handed off to the worker queue. Single connection is not a bottleneck — pipelining multiple JSON requests over one socket gets close to per-connection line rate.

Memory: every connection a worker is serving (at most `WORKERS`) reserves a `MAX_REQUEST_SIZE`-byte read buffer, which uses memory only as a request fills it; after a request of 1 MiB or more it is returned to the OS once the next request under 1 MiB is answered, or when the connection closes. At the default 32 MB, 100 concurrent maximum-size requests = 3.2 GB. Raise `MAX_REQUEST_SIZE` deliberately.

## Sanitizer-clean as of 2026.05.4

The full 232-case suite runs cleanly under both AddressSanitizer and ThreadSanitizer (see the [2026.05.4 release notes](../release-notes/2026.05.4.md) for the bug list and per-site fixes). Notable patterns enforced:

- `_Atomic int` for every cross-thread stop flag (`g_log_running`, `server_running`, `active_threads`, `in_flight_writes`, `g_scan_stop`, `QueryDeadline.timed_out`).
- `localtime` → `localtime_r` everywhere (libc's non-reentrant `localtime` returned a shared static buffer, racing across concurrent log calls).
- `parallel_for`'s help-drain race fixed with an `_Atomic int finishing` counter — caller waits for both `remaining==0` AND `finishing==0` before destroying the pool group.

As of 2026-08-30 there is no suppression file: every previously
suppressed finding was fixed or restructured (registry lifetime is
refcounted and drop-object takes the object wrlock; the bulk-lookup
kf reader stays held across verify; the byte-18 flag is uniformly
release-store/acquire-load; the `bt_acquire` verify-retry report never
re-fired after the chunked-resumable fetch rework — no lock is ever
held across a `bt_cache_lock` re-probe). See
`docs/plans/2026-08-28-eliminate-tsan-supp.md` for the per-finding
rationale. Any new TSan report fails the gate and must be root-caused.

Bitmap candidate sizing prefers `next_power_of_two(max(8192, 2*m))` actual
slots for estimated matches `m`, subject to exact simultaneous request-budget
reservations. If that floor alone does not fit, ordinary sizing may be used;
allocation failures are not retried as smaller allocations. Actual insertion
overflow after concurrent growth discards the incomplete optimization and
recovers count/find/aggregate once from original record criteria, preserving
the original absolute deadline. Hard read errors outrank insertion overflow
after workers have joined. The floor is headroom, not a growth guarantee;
queries retain existing concurrent-generation semantics, not snapshot isolation.
