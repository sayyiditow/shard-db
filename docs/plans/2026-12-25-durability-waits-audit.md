# Durability waits audit: where a write blocks on the disk

Date: 2026-12-25. Audit only: no code changed. Base: `main` at `f598fa9` (after PR #453).
Method: read the commit sequence in `slotcask.c` (`bulk_commit_one_kf_window`, the single-record
chain flushes), `durability.c`, `durability_epoch.c`; traced a real daemon with `strace -f -y -T`
(syscall, file and latency per call); read the built-in `commit phases` counters from `stats`;
ran one standalone microbenchmark (`fdatasync` cost by file allocation state). Symbols, not line
numbers. All measurements: ext4 on NVMe, `splits=8`, object with 3 indexes (`n`, `amount`
btree, `cat` bitmap) unless stated, one client, daemon un-straced for the counter figures.
Not measured: XFS, macOS (`F_FULLFSYNC`), HDD, concurrent writers.

## The commit sequence, as traced

Single insert (8 `fdatasync`, 6 serial waits; the three index syncs run in parallel):

| # | Phase | Sync target | Median wait |
|---|---|---|---|
| 1 | P payload | segment `.dat` | 1.1 ms |
| 2 | M marker publish | `kf/NNN.mk` slot (`pwrite` + `fdatasync`) | 0.8 ms |
| 3 | A flag activate | same segment `.dat` again | 1.1 ms |
| 4 | I indexes | one `.idx` per btree/bitmap field, in parallel | about 2-3 ms wall |
| 5 | K kf slot + counters | `kf/NNN.kf` | **4.4 ms** |
| 6 | C marker clear | `kf/NNN.mk` | 0.8 ms |

Update (2 changed indexed fields): the same plus T (tombstone the old record's flag, a second
segment sync): 8 syncs, 7 serial waits. Delete: M, I, K, T, C = 7 syncs, 5 serial waits (no P/A).
Un-indexed insert: 5 syncs (the `I` row disappears). Counters from `stats` (300 inserts, no
strace): `lock_hold_avg` 9.2 ms un-indexed, 11.2 ms with 3 indexes; K alone is 4.2-4.4 ms of it
(about 40%).

Bulk insert, 20 000 records, 3 indexes, 8 windows (one per kf shard, run in parallel):
`pre_marker_p` 413 ms, `marker_publish` 246 ms, `kf sync` 174 ms, `index_sync` 56 ms,
`segment post` 14 ms, `marker_clear` 8 ms (thread-time summed over the 8 windows, not wall).
Request wall 1.05 s (these bulk figures were taken under `strace -c`, so read them as proportions). Syscalls: about 270 syncs but **60 049 `pwrite`**, exactly three per record
(1 B segment flag, 8 B kf header counter, 24 B kf slot). Bulk is `pwrite`-count bound before it
is sync bound; see finding 4.

## Findings

1. **The kf sync costs 4-6 times a segment or marker sync, because of the file's allocation
   state, not its size.** `fdatasync` after a 24 B slot write (plus the 8 B counter) into a
   sparse or `fallocate`d keyfile takes a median 4.4 ms (5.5 ms with the header counter write);
   the same write into a file whose blocks were really written (zero-filled) takes 0.7 ms.
   Standalone microbench, 25 MiB file, 300 random-slot writes:

   | file state | with header write | slot only |
   |---|---|---|
   | sparse (`ftruncate` only; what the daemon creates) | 5.50 ms | 4.41 ms |
   | `fallocate` (unwritten extents) | 4.54 ms | 4.30 ms |
   | zero-written | 0.70 ms | 0.69 ms |

   The kf files in the traced object are 25 MiB apparent, 2.1 MiB allocated; every insert that
   lands on a never-written page allocates (or converts an unwritten extent) and the sync waits for
   that journal commit. This cost therefore falls as an object fills: it is a young-object cost,
   not a steady-state one. Not verified: whether a mature object (most kf pages already written)
   shows the 0.7 ms figure in the daemon; the daemon measurement above is all young objects.
   Why segment syncs are cheap despite also being sparse (1.1 ms) is not established; appends are
   sequential, so a likely reason is that they extend one extent rather than create one per write.
2. **Two syncs of the same segment file bracket the marker publish (P, then A) and a third
   follows for T on updates and deletes.** P must precede M (the marker names the segment
   record), so that one is structural. A and T are flag-byte writes (`seg_flag_pwrite`) that
   the marker already covers on a crash: forward replay re-derives and re-applies them. That
   suggests A and T could share one later sync with K. Not verified: that replay re-applies
   the flag byte for every record kind and orders it correctly against a later reader; this is
   the check to make before any change.
3. **The marker clear (C) is one full sync (0.8 ms, about 7% of a commit) whose durability
   buys nothing on crash.** The slot is overwritten by the next window's publish and a stale
   active marker replays an already-applied window. Not verified: that replaying an applied
   window is exactly idempotent when later windows have changed the same keys (the slot holds
   only the latest window, so only the last window's clear could be lost, which suggests it
   is); needs a replay test with an update/delete before the crash.
4. **Bulk is not `pwrite`-bound** (corrected after A/B). The strace run counted 60 049
   `pwrite` calls (three per record) and strace inflated each to about 37 µs; un-straced they are
   1-2 µs each. Writing the keyfile header counter once per window through the mapping instead of
   one `pwrite` per record changed the 20 000-record request by -1% (inside noise) and added
   occasional 2-3.6 s tail stalls (the write-protect fault the kf pwrite design note warns about),
   so it was reverted.
5. **Instrumentation gap.** The single-record path never records the `I` phase:
   `index_sync_us` stays at about 17 µs with `index_ops=0` while three indexes are being
   synced, and the recorded phases (K, M, P/A, C) add up to 7.5-7.8 ms of an 11.2 ms
   `lock_hold_avg`. The missing 3-4 ms is index work. Bulk does record it (56 ms, 48 ops).
6. **Epoch coalescing (`durability_epoch.c`) only helps concurrent writers.** With one client
   every sync is its own round; the trace shows 8 raw `fdatasync` per insert. Under concurrency
   the same-path rounds coalesce (that was the point of B3a) but was not measured here.

## A/B results (`bench-write-path`, ext4 NVMe, 8 splits, 400 ops/phase, medians)

| Phase | main | eager kf zero-fill | skip marker-clear sync (upper bound) |
|---|---|---|---|
| `ins_plain` (young object) | 8 755 us | 5 216 us (-40%) | 7 811 us (-11%) |
| `ins_idx` (young object) | 11 503 us | 7 808 us (-32%) | 10 596 us (-8%) |
| `upd_idx` | 7 495 us | 7 319 us (-2%) | 6 615 us (-12%) |
| `del_idx` | 5 693 us | 5 477 us (-4%) | 4 787 us (-16%) |
| `ins_mature` (100k rows preloaded) | 7 703 us | 7 439 us (-3%) | 6 944 us (-10%) |
| `bulk_20k` request | 527 ms | 459 ms (-13%) | not measured |
| `create_obj` (8 splits) | 61 ms | 115 ms (+54 ms) | not measured |

Header counters once per window: bulk -1% median (noise), tail stalls; reverted.
The zero-fill gain is confined to young objects: after about one write per page (about 50 000
records at 8 splits) the keyfile is fully written and the cost is gone, which is why
`ins_mature`, updates and deletes do not move.

Cost of eager zero-fill: every keyfile is written up front, 25 MiB per shard at 16 splits or
fewer, 6 MiB per shard at 128, 3 MiB at 1024, 1.5 MiB at 4096: about 200 MB for an empty 8-split
object, about 3 GiB at 1024 splits, about 6 GiB at 4096 splits, written and `fsync`ed in
`create-object`. A mature object reaches the same size anyway; a small or unused object does not.

Marker-clear sync: the figures are an upper bound that skips the sync for every window. It is only
safe for windows with no OLD payload to reclaim: `bulk_reclaim_old_payloads_locked` pushes the old
segment slot to the free pool right after the clear, and the code comment there requires the
clear to be durable first (a crash with a stale marker would replay against a slot another
transaction has already reused). So the safe form covers new-key inserts only (about -7 to -10%
there), not updates or deletes.

Folding the two segment flag syncs (A, activate new; T, tombstone old) into one placed after K:
A and T need to be durable before C but not before K, because the marker is still present and
replay redoes them. That removes one segment sync (about 1.1 ms of 7.5 ms) on updates only;
inserts and deletes have one flag sync each and gain nothing. Not implemented or measured.

## Decisions that are the user's

- Eager kf zero-fill (measured above), or a lazy variant: on the first write into each 1 MiB
  chunk of a keyfile, zero-fill that chunk's holes under the shard writer lock (find them with
  `SEEK_HOLE`; never overwrite data). Same steady-state gain, no create-time cost, and tiny
  objects only allocate the chunks they touch. Not prototyped.
- Whether to change the sync count at all: A/T/C merging changes the order of durable
  events and needs its own plan, review and crash tests (the failure mode is silent).

## Out of scope / not done

- No code, test or doc outside this file changed. No benchmark in the repo was run.
- Not covered: macOS (`F_FULLFSYNC` makes every wait much larger), network filesystems,
  `O_DIRECT` scan, auto-vacuum and reshard syncs, `put-file`, schema mutations.
- The scratch harness (strace scripts, 20k-record JSON, microbench) was outside the repository and has been deleted; the microbench is 30 lines: `ftruncate` a 25 MiB file, optionally `fallocate` or zero-write it, then 300 times `pwrite` 24 B (plus 8 B at offset 8) at a random slot and time `fdatasync`.
