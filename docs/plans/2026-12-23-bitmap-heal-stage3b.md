# Bitmap self-heal, stage 3b: runtime quarantine and background heal

Status: DRAFT for review (2026-12-23, revision 9). Builds on stage 2 (`2026-12-22-btree-self-heal-stage2.md`, merged #450)
and stage 3a (`2026-12-23-bitmap-hardening-stage3a.md`, merged #451). Branch: `fix/bitmap-heal-stage3b`.

## Brief

**Problem.** 3a made every bitmap open reject a damaged header or dictionary with `EUCLEAN`, but
nothing reacts to it. The request that meets the damage fails, the next request meets it again, and
the only repair is an operator `reindex` or a restart. Worse, at startup the KFM2 replay opens bitmaps
for every record in a pending marker; one damaged `.bm` there fails the replay and refuses startup
(no operator path short of editing files). Resplit already skips a corrupt bitmap and leaves it "for
the startup rebuild", so the object serves wrong-or-failing bitmap answers until the next restart.

**Evidence rule (the core of this revision).** A replay may skip an index edit only if durable
on-disk evidence guarantees that the skipped file is rebuilt before it is trusted again. Revisions 1-5
tracked that evidence with in-memory "durable" bits, a damage sequence, a heal phase and a pinned
skip set, and every round found a way for them to disagree with the files (see Review log). This
revision removes the shared claim for bitmaps entirely and keeps one ordering rule for the btree
claim inherited from stage 2:
- **Bitmap: no shared claim.** A bitmap edit is skipped only by the heal attempt itself, only for
  shards whose heal marker that same attempt has just written and fsynced while holding the object
  write lock. The skip set is a local of that attempt. Outside an attempt nothing skips a bitmap edit.
- **Btree (`flag_durable`, stage 2): claim is a subset of evidence.** It is set only after
  `.btheal-pending` is durably written, and cleared before `.btheal-pending` is removed. Because one
  flag writer (the btree eviction flush, `bt_cache_evict_slot`) runs on any thread without the
  object lock, the setter is also guarded by a per-entry `claim_epoch` that the remover bumps before
  and after its removal, and the remover's closing step stores the bit 0 again: a writer whose
  snapshot predates either bump cannot set the bit, and a bit set inside the removal window is wiped
  when the window closes.
- **A heal marker is removed only under the object write lock, by an actor that rebuilt every shard
  named by every `.bmfix-*` file present at removal time.** Heal markers get their own name
  (`.bmfix-q<shard>`), so the resplit code, which only ever removes the `.bmfix-<shard>` marker it
  created, cannot remove them; and because a replayed marker without a planned slot (`kf_slot ==
  UINT32_MAX`: legacy or crafted only, since every live writer records its planned slot) would make
  the healer's own sweep resplit and create a resplit marker, the
  bitmap path rescans the markers after the sweep and rebuilds their shards too.

**Flow.**
1. Fault sites in `bitmap.c` (cold-open reject, cached-open reject, dictionary-poisoned `bm_dict_add`,
   `bm_slotmap_prepare` header-validation reject, a failed bitmap sync) call an I/O-free hook that marks the
   object QUARANTINED in the stage 2 table, adding kind BITMAP and the kf shard the file belongs to.
2. QUARANTINED is the stage 2 state: new requests on the object wait at the gate. Blocking is per
   kind: btree/trigram acquires fail `EUCLEAN` only while the BTREE kind is set, and a bitmap open
   fails `EUCLEAN` only for a listed damaged shard (every shard when `bm_all`) while the BITMAP kind
   is set. The planner stops planning bitmaps while BITMAP is set and btree/trigram while BTREE is set.
   During a heal attempt the entry is marked `rebuilding` (stage 2 bypass, per entry) so the healer's
   own replay and resplits can open any file.
3. A heal attempt: takes `objlock_wrlock`; **claims** the damage (one table-locked step: merges shards
   named by on-disk `.bmfix-*` markers into the entry and returns kinds, shard mask and `dmg_seq`);
   **writes the evidence** for everything it will skip (`.bmfix-q<shard>` per mask shard, or
   `.bmfix-qall`; plus `.btheal-pending` when the claim has BTREE), fsyncs it, and fails closed if it
   cannot; sets `rebuilding`; replays the object's kept commit markers, skipping bitmap edits for the
   mask shards only (btree edits are skipped only on the full path, as in stage 2); if the sweep
   succeeded, rescans the `.bmfix-*` markers (a defensive guard: only a legacy or crafted marker with no planned slot makes the sweep resplit, so it rarely finds anything) and widens the
   rebuild set by them; then rebuilds:
   BITMAP-only claim -> `bitmap_rebuild_shards_durable` for the rebuild set; claim with BTREE (or a
   `.bmfix-disabled` object) -> the stage 2 full strict reindex. Then fsync the kf directory, remove
   the markers, finish.
4. Finish: the bitmap path clears the entry only if `dmg_seq` still equals the claimed value
   (no new damage arrived during the attempt); otherwise it stays QUARANTINED and retries at once.
   The full path clears as stage 2 does (a full rebuild covers anything reported during it). A failed
   attempt is DEGRADED with the stage 2 backoff: bitmap fields read by scan, record writes and schema
   modes refused; markers that are still on disk stay as evidence.
5. Shutdown: heal markers for every BITMAP entry are written before the clean-stamp decision looks
   at pending commit markers, so they exist on every shutdown path.
6. Startup: `bmfix_recover_all` (already run on clean and unclean starts, before the replay) honours
   `.bmfix-q*` markers like resplit markers and rebuilds the named shards. Before it, on an unclean
   start, bitmaps that pending KFM2 markers will touch are checked (`bm_file_is_corrupt`); a damaged
   one gets a heal marker, so the replay never opens it damaged.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Heal evidence for bitmaps is a new marker name in the existing family: `.bmfix-q<shard>` (3 lowercase hex) or `.bmfix-qall`, parsed by `slotcask_bmfix_marked_shards` as that shard / all | Reuse the resplit's `.bmfix-<shard>` name (revisions 1-5) | `kf_bmfix_finish`/`kf_bmfix_abort` unlink the `.bmfix-<shard>` they created; a heal marker under the same name could be removed by a concurrent resplit (round 4 SD-B and its fix). A separate name makes the two lifetimes independent. No downgrade exposure: an older binary refuses a root stamped by a newer release (`SHARD_DB_VERSION_DOWNGRADE`, util.c), so it never meets `.bmfix-q*`; a same-version build without this change would read it as a non-hex name, i.e. "rebuild every shard" (existing rule). It is an additive on-disk name | DECIDED by the human 2026-12-23 |
| No shared "durable" state for bitmaps: the bitmap replay skip is a healer-thread-local set equal to the shards whose heal markers the current attempt wrote and fsynced under `objlock_wrlock` | Per-kind durable bits + `dmg_seq` gating + heal phase + pinned set (revisions 2-5) | Each round found a path where a shared bit outlived its marker. A skip set that only exists inside the attempt that wrote the markers cannot drift; outside an attempt a blocked bitmap open fails the write loudly instead of skipping | DEFAULT |
| Btree `flag_durable` keeps its stage 2 meaning (`.btheal-pending` durable) with one ordering rule: set after the durable write, cleared before the unlink, and a per-entry `claim_epoch` bumped by the remover before and after the unlink (`btheal_claim_remove_begin`/`_end` around `btheal_remove_flag` in `reindex_one_object_locked`); both `_begin` and `_end` store `flag_durable=0`; `btheal_set_flag_durable` sets the bit only if gen and epoch equal the writer's snapshot | Reset after a failed removal (revision 5 SD-A); rely on the object lock alone (revision 6); epoch without the closing clear (revision 7) | Clear-before-remove makes "claim implies evidence" hold even when the removal fails half way (also fixes a latent stage 2 case: unlink succeeded, directory fsync failed, bit stayed 1). The epoch plus the closing clear handles the one writer without the object lock (btree eviction flush), by when it snapshots: before `_begin` -> its set is refused (epoch moved); between `_begin` and `_end` -> its set may land, but `_end` wipes it; after `_end` -> it writes after the unlink, so the file exists when it sets the bit. Wiping a bit at `_end` can only make the flag pass rewrite an existing file | DEFAULT |
| Each attempt writes its own evidence after taking the object lock, before the sweep; failure = failed attempt (DEGRADED, backoff), nothing skipped | Rely on a flag pass having written it (revisions 1-5) | The attempt is the only actor that skips bitmap edits, so it is the one that must prove the evidence; writes are idempotent (create-or-open, fsync file, fsync `indexes/`) | DEFAULT |
| `dmg_seq` = version of the damage set: bumped only when the entry's kinds, shard list or `bm_all` grows. A re-report on a listed shard never changes anything | Phase-dependent bump (PRE/POST, revisions 2-5) | Under the object write lock the only reporters are the healer's own sweep (re-opening listed files: must not loop) and cache eviction. A listed shard's file is replaced by the rebuild; a fault on the new file is either re-detectable by the next open (header/dictionary) or impossible (nothing writes or dirties it under the write lock) | DEFAULT |
| Only the bitmap path checks `dmg_seq` at finish; the full path (BTREE in the claim, or `.bmfix-disabled`) clears as stage 2 does; operator `reindex` clears unconditionally (stage 2) | Seq check everywhere (revision 5 `btheal_clear_seq`, `reindex_one_object_locked` seq parameter) | A full rebuild replaces every index file after the claim, so damage reported during it is covered; only a shard-scoped rebuild can miss a newly reported shard | DEFAULT |
| A failed bitmap-path attempt whose `dmg_seq` changed stays QUARANTINED with `next_attempt_ms=now` and no backoff doubling | Normal backoff | The failure is explained by the new damage (typically the sweep met an unlisted damaged shard); the next claim includes it. Growth is bounded by `bm_all` and the two kinds | DEFAULT |
| One table entry per object with a kind mask (BTREE=1, BITMAP=2) and up to 8 damaged kf shard ids (`bm_all` beyond) | Separate bitmap entries; per-field state | Gate, waiter cap, DEGRADED, backoff, stats, drop/restore/backup refusal are per object and already tested | DEFAULT |
| Heal scope = shard-scoped `bitmap_rebuild_shards_durable` for a BITMAP-only claim; full strict reindex when the claim has BTREE or the object carries `.bmfix-disabled` (the full path is the one that removes that flag) | Always full reindex | A bitmap-only fault should not rebuild every btree and trigram | DEFAULT |
| Planner/read gating is per kind (`btheal_kinds_eff`); gate, DEGRADED write refusal, backup refusal and the background-job skip stay object-wide | Gate everything for any kind | A bitmap fault must not take btree-planned queries off their index; writes touch both index families | DEFAULT |
| Bitmap replay skip is per kf shard; btree/trigram skip stays per object (stage 2) | Per object for both | Kept markers can hold records in any kf shard; skipping an edit in a shard that is not rebuilt would leave that bitmap stale | DEFAULT |
| Entries created outside `btheal_quarantine_path` (startup flagged, failed startup heal, test seam) are kind BTREE (`rt_insert_locked` default); `kinds==0` reads as all kinds | kinds=0 | kinds=0 would mean "no damage" | DEFAULT |
| Triggers: cold-open reject, cached-open reject (header or dictionary checksum), `bm_dict_add` poisoned dictionary, `bm_slotmap_prepare` header-validation reject, failed bitmap sync | Also zero-size/magic-0 file, bit-level damage | Header and dictionary are the only validated structures (3a) | DEFAULT |
| Heal marker written synchronously by the faulting call only for a failed `bm_sync` (writeback error consumed: no later evidence); a failed `bm_slotmap_apply` msync on a live resplit also reports (its resplit keeps `.bmfix-<shard>`, which is the evidence); every other trigger is re-detectable by the next open. A failed synchronous marker write changes nothing in the entry: a QUARANTINED entry is already due for an attempt that writes markers itself, a DEGRADED one keeps its backoff | Always synchronous; DEGRADED backoff on a failed write (revision 6); force QUARANTINED+now (revision 7, would override an armed backoff) | Same rule as stage 2; the attempt is the actor that must write the evidence anyway | DEFAULT |
| Startup verify covers bitmaps touched by pending KFM2 markers only, before `bmfix_recover_all` | Verify every bitmap at every start | Cost scales with the database; an untouched damaged bitmap is found on first use | DEFAULT |
| The request that meets the damage fails with `EUCLEAN` (no in-request scan retry); a live write in flight whose kept-marker replay opens a quarantined bitmap fails `EUCLEAN` (no skip outside an attempt) | Retry by scan; skip | Same as stage 2; loud, and the kept marker stays for the heal sweep | DEFAULT |

**Blast radius.** `bitmap.c/h` (hooks, blocked check, fault sites), `btheal.c/h` (entry kinds/shards/
`dmg_seq`, `btheal_claim`, `btheal_finish_seq`, `btheal_claim_remove_begin`/`_end` (claim epoch), healer evidence step and BITMAP
branch, `btheal_kinds_eff`, `btheal_replay_skip_bitmap`, `btheal_startup_verify_bitmaps`, kind-aware
flag pass/flush, stats), `slotcask.c/h` (`slotcask_bmfix_heal_marker_write`, `q` parsing in
`slotcask_bmfix_marked_shards`, exported `slotcask_marker_pending_kf_shards`), `bitmap.c` `bm_slotmap_apply` failure reports, `btree.c` none
(the eviction flush already calls `btheal_ensure_flag`; the epoch check lives in btheal.c), `storage.c`
(`storage_recovery_index_diff` bitmap skip by kf shard; the live writer marker gate reaches the same
callback), `query.c` (`field_has_index_type`, `field_index_type`, 2610, 4267), `index.c`
(`btree_idx_exists` by kind; `reindex_one_object_locked` brackets the
flag removal with the claim-epoch calls), `query_plan.c` (3625), `embedded.c` (verify call before `bmfix_recover_all`;
`shard_db_mark_clean_if_safe` flushes heal markers before its pending-marker check), `server.c` (stats
arrays), `test_control.c`, docs. Wire: additive stats fields only. On disk: new marker names
`.bmfix-q<shard>`/`.bmfix-qall` in the existing `.bmfix-*` family (older binaries refuse a newer-stamped root; a same-version build would rebuild every bitmap
shard for them). Not breaking.

**Test strategy.** Each behaviour below has a named test that fails without its change (see Tasks).

**Out of scope.** Bit-level bitmap damage; keyfile damage; btree changes; healer cancellation at
shutdown; scan retry of the failing request; per-field heal; the `.bmfix-disabled` escape flag
semantics (unchanged; such objects heal by the full path). **Residuals (documented):** (a) a failed
`bm_sync` whose synchronous marker write also fails, or a failed eviction flush in
`bm_cache_drop_slot` (which only reports), followed by a crash before the next heal attempt writes
its markers, leaves no evidence until the next open of that file (logged at ERROR "run reindex").
The window can be long: on a DEGRADED entry nothing retries the bitmap marker write until the backoff
expires (the flag pass skips BITMAP-only entries), up to `RT_BACKOFF_MAX_MS` (1 h). The real loss is
smaller than the window suggests: a failed `bm_sync` fails its commit window, so its commit markers
stay kept (nothing skips bitmap edits outside an attempt, I1) and the startup replay re-applies them;
a clean shutdown is covered by `btheal_flush_flags`;
(b) reads already inside a request when the object switches fail `EUCLEAN`; (c) the `bm_sync`
failure site writes the marker (file create + fsyncs) under the bm entry write lock and, in bulk
paths, the kf write lock, as the btree sync site does. **Behaviour notes:** a BITMAP entry still
DEGRADED at a clean shutdown leaves `.bmfix-q*` markers; the next startup's `bmfix_recover_all`
repairs them, and if that repair fails it writes `.bmfix-disabled` (object read-only until an
operator `reindex`). A failed `bm_sync` now leaves `.bmfix-q<shard>`: on an unclean restart with
pending commit markers for that object, a failed startup rebuild of that shard refuses startup
(existing `bmfix_recover_all` rule), where before this change the replay would have met a valid-looking
file and continued; the operator path is the same as for a resplit marker. `btheal_stats2` changes from `out[5]` to `out[7]` (callers: server.c stats and
stats-prom).

**Review log.**
Round 8 (delta, on revision 8): 0 blockers, 0 silent-damage majors, 3 clarity majors, 4 minors; exit
rule met, fixed in place in revision 9, no further round. C1: no live writer produces a resplitting
replay marker (every writer, single writes included through the bulk coordinator, records its planned
slot; `kf_commit_planned_slot` never resplits), so the post-sweep rescan is reworded as a defensive
guard for legacy/crafted `kf_slot == UINT32_MAX` markers, and `test-bmheal-sweep-resplit-marker` and
`test-bmheal-btree-heal-with-resplit` build that state with
`kf_batch_marker_corrupt_first_kf_slot_for_test` (`has_old == 0`); Task 0.8 names the method. C2: the
growth trigger is `total*4 >= cap*3` on the pre-insert total, so tests fill exactly to the trigger.
C3: the DEGRADED variant of `test-bmheal-ensure-fail-quarantined` calls `btheal_ensure_bm_marker`
through a test-control op (no writer can be past the gate while a failed attempt holds the write
lock). Minors: `btheal_startup_heal` passes `flag_durable` 0 to `btheal_rt_register_degraded` when the
unlink succeeded (pre-existing stage 2 defect, new test `test-bmheal-startup-heal-bit`; that setter is
listed in I3); `healer_flag_pass` passes `s2`'s epoch; `test-bmheal-apply-msync` states that the
triggering insert fails `EUCLEAN`, that gate waiters time out while the healer is held, and the apply
seam gains a path filter; residual (a) states the backoff-long window on DEGRADED entries and why the
real loss is smaller (the commit markers stay kept and are replayed).
Round 7 (delta, on revision 7): 0 blockers, 1 narrow silent-damage major, 2 test-quality majors,
4 minors; applied in revision 8. SD: an evictor that snapshotted between `_begin` and `_end` could set
the btree bit before `_end`, then the unlink left bit 1 with no file (clean stamp written without
evidence after a failed removal) — `_end` now also stores the bit 0; `test-bmheal-claim-epoch` covers
the interleave; Decision row, Task 2 and I3 updated. T1: `test-bmheal-apply-msync` could not pass
(`SHARD_TEST_BMFIX_COMMIT_SYNC` fires after a successful apply) — new seam `bm_test_fail_apply_next`
inside `bm_slotmap_apply`'s msync branch. T2: `test-bmheal-sweep-resplit-marker` was vacuous — it now
asserts t's `.bm` inode changed after the first attempt and states how t grows during the sweep (only
the single-write insert replay resplits; Task 0.8 confirms and names the kept-marker method). Minors:
a failed synchronous heal-marker write changes nothing in the entry (no override of an armed
DEGRADED backoff, no table write so no gen check needed); `btheal_claim` takes the byte-per-shard
mask and converts it; `test-bmheal-ensure-fail-quarantined` holds the healer first and gains a
DEGRADED variant; `btheal_rt_register_flagged` sets the bit inside its own insert, safe because its
callers exclude removers (Task 0.8 confirms restore holds the write lock); `btheal_replay_skip_bitmap`
bounds-checks `kf_shard`. Self-review of revision 8: `_end` wiping a bit while `.btheal-pending` still
exists (failed unlink) only turns off the object-wide btree replay skip; live btree edits then meet
the blocked BTREE kind and fail loudly, and the flag pass/flush rewrite the flag and the bit. The
apply-failure report from inside the healer's own sweep adds t to the entry and bumps `dmg_seq`, so
the first attempt rebuilds t (rescan) yet stays QUARANTINED for one more cheap attempt; no damage.
No new finding.
Round 6 (full, fresh reviewer, on revision 6): 0 blockers, 2 silent-damage majors, 1 clarity major,
minors; applied in revision 7. SD1: the bitmap path's `slotcask_bmfix_clear` could unlink a
`.bmfix-<s>` that the attempt's own sweep created (a replayed window grows kf shard s outside the
mask; `kf_bmfix_commit` returns -1 on an apply msync failure, the resplit still succeeds and keeps the
marker) — fixed by a post-sweep marker rescan that widens the rebuild set (I2 restated: removal only
after rebuilding every shard named at removal time) and by reporting live `bm_slotmap_apply`
failures. SD2: `shard_db_mark_clean_if_safe` returns on pending commit markers before
`btheal_flush_flags`, so BITMAP heal markers were skipped exactly when kept markers exist — the flush
now runs first; a failed synchronous marker write keeps the entry QUARANTINED (`next_attempt_ms=now`)
instead of DEGRADED backoff. C1: I3's "flag writers hold the object lock" was false
(`bt_cache_evict_slot` calls `btheal_ensure_flag` from any thread) — closed with a per-entry
`claim_epoch` bumped by the remover before and after the unlink and checked by the setter; listed in
Task 0.8. Minors: downgrade argument replaced (newer-stamped roots are refused by older binaries);
step 7 runs only after a successful sweep; `test-bmheal-clear-fails`, `test-bmheal-kinds-merge` and
`test-bmheal-evidence-before-sweep` rewritten to assert real regressions; claim/skip-set storage
specified (fixed `MAX_SPLITS` bit arrays); behaviour note on startup refusal after a `bm_sync`
failure. Self-review of revision 7 (crash after the rescan, apply failure inside the healer's own
sweep, evictor racing the remover at each step, shutdown with kept markers): no new finding; the
apply-failure report inside the sweep bumps `dmg_seq`, which costs one extra attempt, not damage.
Round 5 (Opus, redesign; revision 6). Root cause of the recurring silent-damage class (rounds 1-4,
1-3 majors each): the skip decision read a *shared in-memory claim* ("evidence is durable") that
three independent actors could invalidate without updating it — the resplit (shared marker name),
`reindex_one_object_locked`/the healer's own marker removal, and damage merging mid-attempt — so each
fix added a bit/phase/check to resynchronise claim and disk, creating the next window. Redesign:
bitmap skips derive only from evidence the attempt itself wrote under the write lock (thread-local
set), a separate heal marker name decouples resplit lifetimes, and the one remaining shared claim
(stage 2's btree `flag_durable`) follows set-after-write / clear-before-remove under the object lock.
**Dropped as redundant:** `flag_durable_bt`/`flag_durable_bm` split and the derived accessor;
`heal_phase` (PRE/POST), `btheal_test_set_phase`, `heal_hold(3)`; bit resets on `dmg_seq` mismatch
and on clear failure; the post-lock "marker on disk for every listed shard" check; the
`kf_bmfix_finish`/`kf_bmfix_abort` "keep a marker the table lists" query; `btheal_set_flag_durable`'s
`(seq, kinds)` signature; `btheal_clear_seq` and the `seq` parameter of `reindex_one_object_locked`;
the btree part of the pinned skip set; `next_attempt_ms=now` on bit resets; tests
`test-bmheal-clear-failure` (as written), the POST variant of `test-bmheal-concurrent-merge`.
**Kept from rounds 1-4:** per-kind and per-shard blocking; per-kind planning; kf-shard-scoped bitmap
replay skip; evidence before the sweep; `rebuilding` set before the sweep; startup verify of
KFM2-touched bitmaps via `slotcask_marker_pending_kf_shards`; the five fault sites with errno
save/restore and live-path-only reporting; `rt_insert_locked` default BTREE; `dmg_seq` (narrowed);
`heal_hold(4)`; `kinds==0` as all. Adversarial self-review of the new design (crash at each attempt
step, concurrent faults, failed marker/flag writes, resplit marker overlap, operator reindex, eviction
faults, BTREE merged into a BITMAP entry) found two issues, fixed here: (1) the full path's sweep
would open listed damaged bitmaps and fail forever — it now skips the claimed bitmap mask with the
same in-attempt evidence; (2) with no flag pass for BITMAP, `btheal_flush_flags` at shutdown writes
heal markers for every BITMAP entry unconditionally (idempotent) so the clean stamp decision does
not depend on any bit. Marker name `.bmfix-q<shard>` approved by the human.
Round 4 (blind delta, Opus): 0 blockers, 2 silent-damage majors (SD-A failed marker clear left a bit
set; SD-B resplit could unlink a shared-name heal marker), 3 clarity majors, 5 minors — all
superseded by the round-5 redesign (SD-A: no bitmap bit; btree bit cleared before removal. SD-B:
separate marker name). Round 3 (blind delta, Opus): 0 blockers, 1 silent-damage major (SD1 BTREE
merged post-lock with no `.btheal-pending`: now the attempt writes its own evidence), 4 clarity
majors (real sync sites, hold point between sweep and rebuild: kept; phase setter: dropped; attempt
seq: now the claim), 6 minors. Round 2 (blind delta, Opus): 0 blockers, 3 silent-damage majors (S1
stale durable setter, S2 pruning dropped re-reported damage, S3 clearers delete evidence: all three
dissolve with no shared bitmap claim; nothing is pruned), 5 clarity majors, 7 minors. Round 1 (blind,
Opus): 2 blockers (B1 object-wide skip vs shard-scoped rebuild: per-shard skip kept; B2 blocking not
kind-aware and `rebuilding` too late: kept), 3 silent-damage majors (M1 repeated-shard faults: now
re-reports never bump; M3 reindex clears by seq: full path clears unconditionally, justified in
Decisions; M6 per-kind bits: dropped), 5 clarity majors, 14 minors.

## Plan

Execution rules: branch off `main` (done), tasks in order, build `SKIP_TESTS=1 ./build.sh`, tests
`./build/bin/shard-db-test run[-all]` (full suite `--jobs 8`), leave work uncommitted for review,
halt on a wrong plan assumption with `PLAN_NOTES.md`, stop and ask on an uncovered decision.
Test-first: each task adds its failing tests before the code. The executor runs the A/B benches (user
instruction 2026-12-22 overrides AGENTS.md "user runs benches" for this series;
`scripts/bench-ab.py`: `bench-bulk-insert`, `bench-bitmap-vs-btree`, `bench-single-write` indexed)
before and after and reports; the only hot-path addition is one relaxed load per bitmap open.
ASan/TSan run once at the end of the plan series. Kill leaked `shard-db-test-server` processes
before rebuilding.

### Task 0 (diagnostic; halt on mismatch; record in `PLAN_NOTES.md`)

Confirm each fact the plan relies on, in the tree:
1. `bm_build_path` (bitmap.c) spells files `<root>/<dir>/<obj>/indexes/<field>/%03x.bm` (lowercase
   hex); rebuild temps are `.rebuild-XXXXXX` and publish temps never end in `.bm`, so a shape check
   on `NNN.bm` cannot match a temp.
2. Every read caller of `bm_open`/`bm_open_many_ro` (query_plan.c, query_aggregate.c x2, query.c x4)
   treats a NULL/failed open as an error or a scan fallback, never as "empty bitmap". Any that does
   not is a silent-damage finding: fix in Task 4.
3. A failed `bitmap_update` after the commit-intent marker is durable leaves the marker in place for
   the replay (as for btree), single and bulk window.
4. `bm_sync` callers (index.c `bitmap_update` paths, `bitmap_sync_shard_path`), the
   `durability_flush_dirty` step in `bm_cache_drop_slot`, and the other msync/fdatasync points
   (`bm_slotmap_apply`, `bm_slotmap_prepare`, `bm_grow`) with what the caller does on failure; `bm_sync`
   is also called on temp handles (index.c ~2992, ~4755), harmless because the path-shape check rejects
   temp names.
5. `bm_publish_replace` over a path whose cache entry is damaged or stale: the swap works, readers
   afterwards see the new file.
6. `kfcache_resplit_locked` keeps its `.bmfix-<shard>` marker when `fix->skipped > 0`, and
   `kf_bmfix_finish`/`kf_bmfix_abort` only ever unlink `fix->marker` (the `.bmfix-%03x` name).
7. `slotcask_bmfix_marked_shards` treats a non-hex suffix as "every shard" (so `.bmfix-q0a3` on the
   current tree selects all shards: the downgrade claim), and `slotcask_bmfix_clear` removes every
   `.bmfix-*` except `.bmfix-disabled`. `bmfix_recover_all` runs on both the clean and unclean start
   paths before any replay.
8. **Lock facts the evidence rule rests on:** every live caller of `bm_sync` and every resplit (which
   creates `.bmfix-<shard>`) holds the object's objlock (read or write) for its duration, including
   bulk pipeline tasks and warmup; `bm_cache_drop_slot` writes no marker. Hence while the healer holds
   `objlock_wrlock`, nothing but the healer (including any resplit its own sweep triggers) writes or
   removes a `.bmfix-*` file of that object. Known exception for the btree flag, closed by the
   claim epoch rather than the lock: `bt_cache_evict_slot` (btree.c) calls `bt_fault_flag` ->
   `btheal_ensure_flag` from any evicting thread with no objlock; list any other caller of
   `btheal_ensure_flag`/`btheal_set_flag_durable` that holds no objlock (each must pass its snapshot's
   epoch); and confirm that `btheal_rt_register_flagged`'s runtime caller (restore, query_maint.c
   ~1855, via `btheal_register_flagged_eff`) holds the object's write lock. Confirm that replay can
   resplit only for a marker entry with `kf_slot == UINT32_MAX` (`kf_marker_replay_entry_locked` ->
   `kf_put_new` -> `kf_plan_insert_slot` -> `kfcache_resplit_locked`); every live writer (single
   writes included, through the bulk coordinator) records its planned slot (slotcask.c
   `e->slot.kf_slot = ...`; `test_durability_ordering.c` asserts it) and a planned slot replays through
   `kf_commit_planned_slot`, which never resplits. So no live writer produces a resplitting marker;
   tests build one by rewriting a kept fresh-insert marker with
   `kf_batch_marker_corrupt_first_kf_slot_for_test(path, UINT32_MAX, &has_old)` (slotcask.c) and
   requiring `has_old == 0`; name the existing test method that leaves a kept fresh-insert marker (e.g.
   in `test_kfm2_replay_own_slot.c` or `test_btheal_startup.c`). Confirm `kf_plan_insert_slot`'s
   trigger is `total*4 >= cap*3` evaluated on the total before the insert.
   Also confirm `kf_bmfix_commit` returning -1 (an `bm_slotmap_apply` msync failure) still lets
   `kfcache_resplit_locked` return 0 with the `.bmfix-<shard>` marker kept.
   Also: `marker_recovery_sweep_object` runs synchronously on the calling thread (no IO-pool hand-off
   of the replay callback), so a `__thread` skip set is visible to every replay callback of the sweep.
9. `btheal_startup_verify` runs after `bmfix_recover_all` in `shard_db_recover_before_stamp` (the
   plan adds the bitmap check before `bmfix_recover_all`). `verify_object` derives btree idx shards,
   NOT kf shards: the bitmap check takes kf shards from `marker_refs_scan` (`MarkerRef.kf_shard`; both
   `static` in slotcask.c, so Task 5 adds the exported wrapper
   `slotcask_marker_pending_kf_shards(data_dir, splits, mask)`).
10. Sites calling `btheal_state_eff`/`btheal_object_state` (query.c 2610/4267, index.c 387 and 5681,
    query_plan.c 3625, query_maint.c 794, server.c 2634/3821 write re-checks and 4598/4620/4772/4801
    background skips), classified as "btree/trigram" versus "any index". Object-wide ones stay.
11. Callers of `btheal_replay_skip` (`storage_recovery_index_diff`, `btheal_startup_verify`,
    `test_btheal_state.c`) and of `btheal_finish` (`test_btheal_state.c`), and that the live writer
    marker gate (`kf_shard_marker_gate` -> `kf_marker_replay_entry_locked`) reaches
    `storage_recovery_index_diff` with the record's `kf_shard`.
12. `bt_acquire_impl`'s use of `btheal_path_blocked`, and that no thread-wide fault suppression is
    wired: the bypass is the per-entry `rebuilding` flag only.
13. `btheal_flush_flags` runs at shutdown in `shard_db_mark_clean_if_safe` after the healer and
    request threads are stopped, currently AFTER the pending-commit-marker loop (which returns -1
    early); a `-1` from it withholds the clean stamp.

### Task 1: bitmap hooks and shard parse

Tests (`src/test/cases/test_bmheal_runtime.c`, new; register in `build.sh`; mirror the method of
`test_btheal_runtime.c` for damaging a live file and reading state):
- `test-bmheal-hooks`: with hooks installed and the table enabled, a cold open of a header-damaged
  `.bm` calls the damaged hook once with the file path and `EUCLEAN`; a cached-open dictionary
  checksum mismatch, a poisoned `bm_dict_add`, a `bm_slotmap_prepare` reject each do the same; with the
  object blocked, `bm_open` fails `EUCLEAN` before the cache lookup, cached or not; without hooks
  behaviour equals 3a.
- `test-bmheal-path-shape`: `btheal_path_shape` accepts `.../indexes/<field>/0a3.bm` and returns
  kind BITMAP with shard 0xa3; rejects uppercase hex, 2 or 4 digits, `.bm.new.1`, `.bm.remap`, other
  extensions; `.idx`/`.tg` still BTREE.

Code: `bm_set_live_hooks(blocked, damaged, ensure_flag)` in `bitmap.h/c` (mirror of
`btree_set_live_hooks`; hooks default NULL; registered from the same constructor in `btheal.c`).
`bm_fault(path, reason, err)` wraps the damaged hook (I/O-free; saves and restores errno, as `bt_fault`
does, because `kf_bmfix_prepare` tests `errno == EUCLEAN` after the failed open; safe under
`g_bm_cache_lock` and the entry locks: the table locks it takes are leaves). Fault sites, each passing
the LIVE file path (`bm->path`, never a temp or `.remap` path):
- the cold-open validation failure in `bm_file_open_mmap` (including the short-file `EUCLEAN`);
- the cache-hit header/dict-hash mismatch in `bm_open_impl`;
- `bm_dict_add` only in the `bm_dict_used_strict` failure branch (not the cardinality-cap return);
- `bm_slotmap_prepare` only on the `bm_hdr_validate` failure branch (not the `ns >= new_slots`
  map_fn error). `bm_slotmap_stage` validates a staged temp, so it is NOT a fault site.
The blocked check is the first statement of `bm_open_impl` (before the cache lookup) and fails
`EUCLEAN` when the hook says blocked for that path.
`btheal_path_shape` gains an out-param pair (`int *kind`, `unsigned *shard`) and accepts `NNN.bm`
(exactly three lowercase hex digits). Existing callers pass NULL. `btheal_path_blocked` becomes
kind-aware: a `.idx`/`.tg` path is blocked only when the entry has BTREE (kinds==0 counts as all) and
is not `rebuilding`; a `.bm` path only when the entry has BITMAP, the shard is listed or `bm_all`, and
the entry is not `rebuilding`.

### Task 2: table entry, claim, finish, heal markers

Tests:
- `test-bmheal-entry-merge`: quarantine a bitmap shard, then another shard, then a btree path: one
  entry, kinds=3, shards listed, `dmg_seq` advanced by each growth; a ninth distinct shard sets
  `bm_all` (bump); a repeated shard, and a new shard into a `bm_all` entry, change nothing (no bump);
  no merge changes `flag_durable`.
- `test-bmheal-claim`: with `.bmfix-005` and `.bmfix-q007` on disk and shard 3 in the entry,
  `btheal_claim` returns mask {3,5,7}, the entry now lists 3,5,7, and `dmg_seq` did not move; a
  BTREE-only entry with a disk marker gains kind BITMAP; a disk `.bmfix-qall` or a non-hex name gives
  `bm_all`; a scan error returns -1 and leaves the entry unchanged.
- `test-bmheal-finish-seq`: claim at `dmg_seq=N`, a new shard merges (`N+1`), `btheal_finish_seq(...,
  N, ok=1)`: the entry stays QUARANTINED with the full list, `next_attempt_ms <= now`, `fail_count`
  unchanged; with no merge it is cleared. `ok=0` with a merge: QUARANTINED, no backoff doubling;
  `ok=0` without: DEGRADED with the stage 2 backoff. A waiter that started before the merge decrements
  to 0 (gen unchanged).
- `test-bmheal-snapshot`: `BthealSnap` carries kinds, shard list, `bm_all`, `dmg_seq`; entries from
  `btheal_rt_register_flagged`/`_degraded`/`btheal_test_quarantine` are kind BTREE and block/plan
  exactly as before this change; `sn.flag_durable` keeps its stage 2 meaning.
- `test-bmheal-blocked-kind`: BITMAP-only entry: `.idx`/`.tg` acquires succeed, `.bm` of a listed shard
  fails `EUCLEAN`, `.bm` of an unlisted shard opens; BTREE-only entry: the reverse; `rebuilding`
  unblocks both.
- `test-bmheal-marker-name`: `slotcask_bmfix_heal_marker_write(data_dir, 0xa3)` creates
  `.bmfix-q0a3` (existing file: success, still fsynced); `-1` creates `.bmfix-qall`;
  `slotcask_bmfix_marked_shards` maps `.bmfix-q0a3` to shard 0xa3, `.bmfix-qall`, `.bmfix-q`,
  `.bmfix-qA3`, `.bmfix-q0a3x` and a q shard >= splits to every shard; a resplit of kf shard 0xa3 that
  creates and finishes its own `.bmfix-0a3` leaves `.bmfix-q0a3` in place.
- `test-bmheal-flag-pass-kinds`: a BITMAP-only entry: `healer_flag_pass` writes no `.btheal-pending`
  and `btheal_all_flags_durable` ignores it; `btheal_flush_flags` writes `.bmfix-q<shard>` for each
  listed shard and returns -1 when that write fails (seam); `shard_db_mark_clean_if_safe` with a
  BITMAP entry AND a pending commit marker on another object still leaves `.bmfix-q<shard>` on disk
  (fails on revision 6 ordering).
- `test-bmheal-claim-epoch`: unit, deterministic: snapshot an entry (epoch E), call
  `btheal_claim_remove_begin`, then `btheal_set_flag_durable(gen, E)`: bit stays 0; snapshot after
  `_begin` (E+1), call `_end`, then set with E+1: bit stays 0; snapshot after `_begin` (E+1), set with
  E+1 BEFORE `_end` (bit becomes 1), then `_end`: bit is 0 (revision 7 left it 1); snapshot after
  `_end`: set succeeds. Fails on main (no epoch: the stale setter sets the bit).
- `test-bmheal-ensure-fail-quarantined`: hold the healer at `heal_hold(1)` first (as
  `test-bmheal-sync-failure`), then make the synchronous `bm_sync` marker write fail (seam): the
  entry is QUARANTINED, `fail_count` 0, no `.bmfix-q<shard>` on disk; release: the attempt writes the
  marker and heals. Variant (unit, through a new `test_control` op that calls
  `btheal_ensure_bm_marker(path)` directly, since a failed attempt holds the write lock and no writer
  can reach `bm_sync` then): make an entry DEGRADED with backoff armed (`btheal_finish(..., 0)`), arm
  the marker-write failure, call the op: state stays DEGRADED, `next_attempt_ms` and `fail_count`
  unchanged.
- `test-bmheal-startup-heal-bit`: startup heal of a flagged object whose rebuild succeeds but whose
  flag-directory fsync fails after the unlink (`btheal_startup_heal` routes its unlink + fsync through
  `btheal_remove_flag` so the flag-remove seam applies): the object registers DEGRADED with
  `flag_durable` 0 and `btheal_replay_skip` 0; the flag pass rewrites the flag. Fails on main (bit 1,
  file gone).

Code:
- `RtEntry` + `BthealSnap` gain `uint8_t kinds; uint16_t bm_n; uint16_t bm_shards[8]; uint8_t bm_all;
  uint64_t dmg_seq; uint64_t claim_epoch`. `flag_durable` is unchanged and means only
  "`.btheal-pending` is durable" (BTREE). `rt_insert_locked` defaults `kinds=BTREE`.
- Claim epoch: `btheal_claim_remove_begin(dir,obj)` stores `flag_durable=0` and `claim_epoch++`;
  `btheal_claim_remove_end(dir,obj)` stores `flag_durable=0` and `claim_epoch++` (both under the table
  write lock, both called whether or not the removal succeeds; on a successful removal the entry is
  cleared right after anyway). `btheal_set_flag_durable(dir,obj,gen,epoch)` sets the bit only when
  `e->gen==gen && e->claim_epoch==epoch`. Writers that take a snapshot before writing
  (`btheal_ensure_flag`, `btheal_flush_flags`, the attempt's evidence step) pass that snapshot's
  epoch; `healer_flag_pass` passes the epoch of `s2`, the snapshot it takes under the object read lock
  (not the pre-lock `sn`). `btheal_rt_register_flagged` takes no snapshot: it writes the flag and then
  sets the bit inside its own table-locked insert; this is safe because its callers (startup, and the
  restore path in query_maint.c, which holds the object's write lock) exclude every remover, and Task
  0.8 confirms that. `btheal_rt_register_degraded(..., flag_durable)` also sets the bit; its caller
  `btheal_startup_heal` (startup, single-threaded) passes 1 today even when the flag unlink succeeded
  and only the directory fsync failed (pre-existing stage 2 defect: bit 1, file gone): it now passes 0
  when the unlink succeeded, 1 otherwise. `btheal_drop_claim` of revision 6 is replaced by the two
  epoch calls.
- `btheal_quarantine_path` derives kind/shard through `btheal_path_shape`. A new entry from a `.bm`
  path is kind BITMAP. Merge into an existing entry: add the kind, add the shard (raw id `< MAX_SPLITS`
  stored; no schema access under the cache lock; past 8 distinct ids set `bm_all`), and bump `dmg_seq`
  iff something grew. A merge never touches `flag_durable`, state, gen, waiters or backoff.
- `int btheal_claim(dir, obj, gen, const uint8_t *disk_mask, int splits, BthealClaim *out)`:
  `disk_mask` is the byte-per-shard array of `splits` bytes that `slotcask_bmfix_marked_shards` fills
  (1 = marked); `btheal_claim` converts it to bits itself. Under the
  table write lock, if the entry's gen matches: merge `disk_mask` shards into the entry (adding BITMAP;
  no bump), then fill `out` = {kinds, mask over `splits` (listed shards, ids >= splits or `bm_all` ->
  all), all flag, dmg_seq, claim_epoch}. 0 ok, 1 gen mismatch/gone, -1 errno. The caller builds
  `disk_mask` with `slotcask_bmfix_marked_shards(data_dir, splits, mask)` beforehand (a -1 fails the
  attempt). Storage: `BthealClaim` is a caller-stack struct holding `uint8_t mask[MAX_SPLITS/8]` (a
  512-byte bit array, bit s = kf shard s); the healer-thread-local skip is a `static __thread` struct
  of the same shape plus `dir[256]`, `obj[256]`, `all`, `active`. No heap. Callers that need the
  per-shard byte mask of `slotcask_bmfix_marked_shards`/`bitmap_rebuild_shards_durable` convert with
  a `calloc(splits,1)` buffer at the call site (failure = failed attempt).
- `btheal_finish_seq(dir, obj, gen, seq, ok)`: gen must match. `ok && e->dmg_seq == seq` -> clear the
  entry. `ok && seq differs` -> state QUARANTINED, `next_attempt_ms = now`. `!ok && seq differs` -> same
  (no `fail_count`/backoff change). `!ok && seq equal` -> stage 2 failure (DEGRADED, backoff doubling).
  Always `rt_notify`. `btheal_finish` stays as is for its existing callers.
- `slotcask_bmfix_heal_marker_write(data_dir, shard_or_-1)` (slotcask.c/h): `open(O_WRONLY|O_CREAT)`
  of `indexes/.bmfix-q%03x` or `indexes/.bmfix-qall`, fsync the file, close, fsync `indexes/`; 0 / -1
  errno. A TEST_BUILD counted failure seam reuses `btheal_test_fail_flag_write_n` (path substring).
- `slotcask_bmfix_marked_shards`: a `q` followed by exactly three lowercase hex digits below `splits`
  selects that shard; every other name keeps the existing rules (non-hex = all).
- `healer_flag_pass`, `btheal_ensure_flag` (btree hook) and the pre-lock check in `healer_attempt`
  consider `flag_durable` only for entries whose kinds include BTREE (kinds==0 counts); a BITMAP-only
  entry is skipped by the flag pass and does not need the bit to attempt. `btheal_all_flags_durable`
  likewise checks only BTREE entries.
- `btheal_flush_flags` (shutdown): for BTREE entries lacking the bit, as stage 2; for every entry with
  BITMAP, unconditionally `slotcask_bmfix_heal_marker_write` each listed shard (or `-1` for `bm_all`);
  any failure returns -1 (clean stamp withheld). `shard_db_mark_clean_if_safe` calls it (and records
  its result) BEFORE the pending-commit-marker loop, then runs the loop, then withholds the stamp if
  the flush failed or `!btheal_all_flags_durable()`. Writing evidence early is always safe.
- New bitmap ensure hook `btheal_ensure_bm_marker(path)` (registered via `bm_set_live_hooks`): shape
  the path, write `.bmfix-q<shard>` synchronously; on failure log ERROR and change nothing in the
  entry (no state, backoff or `fail_count` change): a QUARANTINED entry is already due for an attempt
  that writes the marker itself, and a DEGRADED entry keeps its backoff (a writer past the gate can hit
  this after a failed attempt). Sets no bit and needs no gen check, since it writes nothing to the
  table.

### Task 3: heal attempt (evidence step, BITMAP branch, full path)

Tests:
- `test-bmheal-heal-shard`: object with a bitmap field and a btree field; damage one `.bm` header,
  trigger a read: the object quarantines, the healer rebuilds only that shard's bitmaps, the other
  shards' files are byte-identical, no `.idx` file mtime changes, no `.bmfix-*` remains, the entry is
  cleared, the query answers correctly by bitmap afterwards.
- `test-bmheal-replay-other-shard`: a kept commit marker holds a record whose kf shard is NOT damaged
  and one whose shard is; after the heal both records are in their bitmaps (the undamaged shard's edit
  applied by the sweep, the damaged shard's by the rebuild).
- `test-bmheal-evidence-before-sweep`: with a kept commit marker touching the damaged shard, park at
  `heal_hold(4)` (after the sweep, before the rebuild): the commit marker has been consumed AND
  `.bmfix-q<shard>` exists on disk for every claimed shard (fails without the evidence step: the
  marker is consumed with no heal marker). Pin (not a regression test): `btheal_replay_skip_bitmap`
  called from the control thread returns 0 at the same point (thread-locality of the skip set).
- `test-bmheal-sweep-resplit-marker` (exercises the defensive post-sweep rescan): replay resplits only
  for a marker entry with no planned slot (`kf_slot == UINT32_MAX`), which no live writer produces, so
  the test builds one: fill an unclaimed kf shard t exactly to the growth trigger (`total*4 >= cap*3`
  on the pre-insert total) and stop inserting; leave a kept fresh-insert marker for a key absent from
  kf that routes to t (the method Task 0.8 names) and rewrite it with
  `kf_batch_marker_corrupt_first_kf_slot_for_test(path, UINT32_MAX, &has_old)`, asserting
  `has_old == 0`; then damage a different shard s to quarantine the object. Arm `bm_test_fail_apply_next(EIO, "<field>/<t>.bm")`
  for t's bitmap (Task 6 seam: the msync branch of `bm_slotmap_apply` fails, so `kf_bmfix_commit`
  returns -1 and the resplit keeps `.bmfix-<t>`). Hold the next attempt at `heal_hold(1)` and record
  the inode of t's `.bm` before the first attempt. Assert after the first attempt: t's `.bm` inode
  changed (it was rebuilt by `bm_publish_replace`), no `.bmfix-<t>` remains, and t's bitmap equals a
  fresh reindex. Fails on revision 6 (first attempt unlinks `.bmfix-<t>` without rebuilding t: inode
  unchanged).
- `test-bmheal-crash-after-sweep`: kill the daemon at `heal_hold(4)`; on start the `.bmfix-q<shard>`
  marker drives `bmfix_recover_all`, the record is in the bitmap, no marker remains.
- `test-bmheal-evidence-write-fails`: fail the heal-marker write (seam): the attempt fails before the
  sweep (kept commit markers still on disk, no edit skipped), the object is DEGRADED; after the seam
  is cleared the retry heals.
- `test-bmheal-clear-fails`: fail `slotcask_bmfix_clear` after it unlinked the heal marker (seam):
  the object is DEGRADED, the entry still lists the shard, bitmap planning stays off for the object
  and a record write is refused; after the backoff, the retry parked at `heal_hold(4)` shows
  `.bmfix-q<shard>` rewritten before its rebuild; released, the entry clears.
- `test-bmheal-heal-cached-damage`: the damaged file is cached open (dictionary checksum case); the
  heal publishes over it and later opens see the new file.
- `test-bmheal-degraded`: rebuild forced to fail: DEGRADED; bitmap-field find answers by scan, a record
  write is refused with the stage 2 error, a btree-field find still uses its index; the healer retries
  after backoff and clears.
- `test-bmheal-mixed`: BTREE and BITMAP damage together, with a kept commit marker touching the damaged
  bitmap shard: one attempt, full reindex path, its sweep does not fail on the damaged bitmap, both
  `.btheal-pending` and `.bmfix-q*` are gone, entry cleared.
- `test-bmheal-disabled-full-path`: a BITMAP fault on an object carrying `.bmfix-disabled` heals via
  the full path and the flag is removed.
- `test-bmheal-concurrent-merge`: park at `heal_hold(4)`, quarantine a second shard through the
  test-control op, release: the first attempt does not clear the entry; the second attempt heals the
  second shard and clears.
- `test-bmheal-kinds-merge`: park at `heal_hold(2)` with a BITMAP-only entry, merge a btree path,
  release: the attempt takes the full path, writes `.btheal-pending` itself before its sweep, heals.
  Second part: with `.btheal-pending` writes failing (`btheal_test_fail_flag_write_n` scoped to that
  path), merge a btree path into a BITMAP-only entry: `btheal_replay_skip` stays 0 and `sn.flag_durable`
  stays 0 across several healer loops (the merge set no bit); clear the seam: the flag pass writes the
  flag and `btheal_replay_skip` becomes 1.
- `test-bmheal-drop-claim`: `reindex_one_object_locked` on a BTREE entry with the flag removal forced
  to fail after the unlink (new seam `btheal_test_fail_flag_remove_n`): `flag_durable` is 0 afterwards
  and `btheal_replay_skip` returns 0; the flag pass rewrites the flag. (Fails on main: the bit stays 1.)
- `test-bmheal-btree-heal-with-resplit`: stage 2 regression: a BTREE heal whose sweep replays a marker
  that triggers a kf resplit succeeds (the healer's own bitmap opens are not blocked). Built as in
  `test-bmheal-sweep-resplit-marker` (shard at the trigger, kept fresh-insert marker rewritten to
  `kf_slot == UINT32_MAX`), with btree damage instead of bitmap damage and no apply seam.
- `test-bmheal-no-self-loop`: the sweep and a resplit re-open the listed damaged shard: `dmg_seq` does
  not move, the heal completes in one attempt.
- `test-bmheal-replay`: a kept commit marker whose record carries a bitmap field and a btree field is
  replayed by the heal sweep with the bitmap edit skipped and the btree edit applied; after the
  rebuild the bitmap holds the record.

Code. `healer_attempt(k)` becomes, for both branches:
1. Pre-lock (stage 2, unchanged except kind-aware): snapshot; return if gen differs, state NONE, or
   the entry has BTREE and `!flag_durable`; DEGRADED backoff check; log line (`BTHEAL-QUARANTINE`, or
   `BMHEAL-QUARANTINE` for a BITMAP-only entry); DEGRADED -> QUARANTINED; `heal_hold(1)`;
   `objlock_wrlock` (failure: `btheal_finish(...,0)`); `heal_hold(2)`.
2. Post-lock: object-gone check (as stage 2, clears by gen); load `splits` from the schema;
   `slotcask_bmfix_marked_shards(data_dir, splits, disk_mask)`; `btheal_claim` (1: unlock, return;
   -1 or scan -1: `ok=0`). The rest of the attempt uses only the claim `c` (kinds, mask, all, seq).
3. Path choice: full if `c.kinds & BTREE` or `slotcask_bmfix_disabled_exists(data_dir) != 0` (-1
   counts), else bitmap.
4. Evidence step (fail closed, before anything is skipped): if the mask is non-empty,
   `slotcask_bmfix_heal_marker_write` for each mask shard (or `-1` when `c.all`); if the full path and
   `c.kinds & BTREE`, `flag_make_durable` for `.btheal-pending` then
   `btheal_set_flag_durable(gen, c.claim_epoch)`. Any failure: `ok=0`, skip to 8.
5. `btheal_set_rebuilding(dir,obj,1)`; set the healer-thread-local skip
   `{dir, obj, mask, all}` (cleared on every exit below).
6. Sweep (`marker_recovery_sweep_object`, honouring `g_fail_sweep_n`); a non-zero return is
   `ok=0`, skip to 8 (step 7 runs only after a successful sweep). `heal_hold(4)`.
7. Bitmap path: rescan `slotcask_bmfix_marked_shards(data_dir, splits, post_mask)` (a -1 is `ok=0`);
   rebuild set R = mask ∪ post_mask (defensive: a replayed marker with no planned slot, legacy or
   crafted, makes the sweep resplit and may leave `.bmfix-<t>` outside the claim; in normal operation
   post_mask adds nothing; nothing else can create a marker under the write lock, Task 0.8). These extra
   shards are NOT merged into the entry and do not bump `dmg_seq` (their files are valid and covered by
   this rebuild); bitmap edits for them were applied by the sweep. Then `bm_cache_invalidate_checked` for
   every `NNN.bm` of every bitmap field in R (failure = `ok=0`), honour `g_fail_heal`/`g_fail_heal_n`,
   `bitmap_rebuild_shards_durable(eff, obj, R, &eno)`, `fsync_dir(<data>/data/kf)`,
   `slotcask_bmfix_clear(data_dir)` (new TEST_BUILD seam `g_fail_bmclear_n` makes it fail after
   unlinking). Full path: `reindex_one_object_locked` as stage 2 (its strict branch runs because the
   heal markers count as pending repair; it rebuilds every shard, so the post-sweep rescan is not
   needed; it clears markers, `.bmfix-disabled`, brackets `btheal_remove_flag` with the claim-epoch
   calls, clears the entry).
8. Exit, every path: clear the thread-local skip; `btheal_set_rebuilding(dir,obj,0)`. Bitmap path:
   `btheal_finish_seq(dir, obj, gen, c.seq, ok)`. Full path: on success nothing more (entry cleared by
   `reindex_one_object_locked`); on failure `btheal_finish_seq(..., c.seq, 0)`. Stats/logging as the
   stage 2 branch (`g_st_heals`/`g_st_heal_failures`, plus the bitmap counters of Task 7). Unlock.
`reindex_one_object_locked`: unchanged signature and `rebuilding` handling (it sets and clears the
flag itself; the healer's own set/clear around it is harmless because both run under the object
write lock); the only change is `btheal_claim_remove_begin(dir,obj)` immediately before
`btheal_remove_flag` and `btheal_claim_remove_end(dir,obj)` immediately after it (success or failure).
Invariants the executor must preserve: (I1) no code outside steps 5-8 of an attempt returns 1 from
`btheal_replay_skip_bitmap`; (I2) any `.bmfix-*` marker (heal or resplit) is removed at runtime only
by `slotcask_bmfix_clear` under `objlock_wrlock`, and only after a durable rebuild of every shard named
by every `.bmfix-*` file present after the sweep (bitmap path: R; full path: all shards); at startup
only by `bmfix_recover_all`; (I3) `flag_durable` is set only after `.btheal-pending` is durable, by a
writer whose snapshot's gen and `claim_epoch` are still current (or by `btheal_rt_register_flagged`
/ `btheal_rt_register_degraded` under a lock or startup phase that excludes removers, passing 1 only
when the flag file is known present), and is stored 0 with an epoch bump both immediately before
`.btheal-pending` is removed and immediately after the removal attempt.
New hold point: `heal_hold(4)` with its test-control op value. `test_control.c` gains ops for
`btheal_quarantine_path(text)`, `btheal_replay_skip_bitmap` query from the control thread, the
heal-marker write failure, the clear failure and the flag-remove failure seams.

### Task 4: planner, replay and read-site gating

Tests:
- `test-bmheal-plan-gate`: while QUARANTINED/DEGRADED with BITMAP only, `field_has_index_type(...,
  IT_BITMAP)` is 0 and IT_BTREE/IT_TRIGRAM stay 1; with BTREE only, the reverse; find, count,
  aggregate (group-by on a bitmap field), order_by and join on a bitmap field return the same rows as
  before the fault.
- `test-bmheal-read-sites`: one test per read caller found in Task 0.2 that did not already fail
  closed (damaged bitmap in flight -> error or scan, never an empty answer).
- `test-bmheal-live-replay-no-skip`: a writer in flight replays a kept commit marker of a quarantined
  bitmap shard through `kf_shard_marker_gate`: the write fails `EUCLEAN`, the commit marker stays.

Code: `btheal_kinds_eff(eff_root, object)` (0 when no entry; one relaxed load when the table is empty;
`kinds==0` on a live entry reads as all kinds). `field_has_index_type`, `field_index_type`,
`btree_idx_exists`, query.c 2610/4267 and query_plan.c 3625 use it per the Task 0.10 classification.
`btheal_replay_skip` keeps its stage 2 meaning (startup table, else `flag_durable`), unchanged.
`btheal_replay_skip_bitmap(eff_root, object, kf_shard)` is new and reads ONLY the healer-thread-local
skip: 1 iff it is set, its dir equals `eff_root_dir(eff_root)`, its object matches, and `kf_shard` is
in its mask (or `all`). A `kf_shard` outside `[0, MAX_SPLITS)` returns 0 without indexing the bit
array (the caller then applies the edit and meets the blocked file loudly). `storage_recovery_index_diff` (it has `kf_shard`) drops bitmap specs only when
that returns 1; the live writer marker gate reaches the same callback and therefore never skips.

### Task 5: startup verify

Tests:
- `test-bmheal-startup-verify`: kill the daemon with pending KFM2 markers for records whose bitmap
  shard is header-damaged; on start the damaged shard is rebuilt before the replay, startup succeeds,
  the record is in the bitmap, no `.bmfix-*` remains. (Fails today: replay errors, startup refuses.)
- `test-bmheal-startup-untouched`: a damaged bitmap no pending marker touches is not read at startup;
  the first query quarantines and heals it.
- `test-bmheal-startup-q-marker`: a `.bmfix-q<shard>` left on disk (clean stop while DEGRADED) is
  repaired by `bmfix_recover_all` on the next start, only that shard rebuilt.

Code: `btheal_startup_verify_bitmaps(db_root)` called in `shard_db_recover_before_stamp` on the
unclean-start branch only, before `bmfix_recover_all`: for every object with pending markers, take the
kf shards from `slotcask_marker_pending_kf_shards` (a scan or parse failure falls back to every shard
of the object, as `btheal_startup_verify` does); for each bitmap field and shard `bm_file_is_corrupt`;
damaged -> `slotcask_bmfix_heal_marker_write`. A marker write failure refuses startup (replay would
refuse anyway). Bool and non-bool files both go through `bm_file_is_corrupt`; shard ids are
bounds-checked against `splits`.

### Task 6: resplit and sync triggers

Tests:
- `test-bmheal-resplit-skip`: grow a shard with a header-damaged bitmap: the resplit completes and
  keeps its `.bmfix-<shard>`, the object quarantines, the heal's claim picks up that marker, rebuilds
  the bitmap against the new slots, and both markers are gone; answers are correct.
- `test-bmheal-sync-failure`: a failed `bm_sync` quarantines and writes `.bmfix-q<shard>` before the
  failing call returns (hold the healer at `heal_hold(1)` to observe it); the heal clears it.
- `test-bmheal-apply-msync`: arm `bm_test_fail_apply_next(EIO, "<field>/<t>.bm")` (seam below, path
  filtered) and fill kf shard t by normal single-write inserts until the insert that reaches the
  trigger (`kf_plan_insert_slot` resplits during planning): the resplit completes, keeps `.bmfix-<t>`,
  and the damaged hook fires once for t's live `.bm` path, so the object quarantines with t listed.
  That triggering insert itself then fails `EUCLEAN` (`v2_insert_prepare_commit` opens t's bitmap
  writer after planning, after the quarantine): assert the error. Hold the healer at `heal_hold(1)` to
  observe the marker and the entry; requests issued meanwhile wait at the gate and time out (set a
  short gate cap with the existing test-control op). Released, the heal rebuilds t (its `.bm` inode
  changes) and removes the marker. Fails without the `bm_fault` call in `bm_slotmap_apply` (no
  quarantine; the marker stays until restart).

Code: no extra call for the resplit skip (the hook fires from `bm_slotmap_prepare`'s validate branch
or the cold open). New TEST_BUILD seams in bitmap.h, cleared by `bm_test_fail_reset`, each with a
`test_control` op: `bm_test_fail_sync_next(errno)` (next live `bm_sync` fails) and
`bm_test_fail_apply_next(errno, path_substr)` (next `bm_slotmap_apply` on a path containing `path_substr`, empty = any, takes its msync-failure branch after the
in-place copy, exactly as a real msync failure would: the copy stays, the function returns -1 with
that errno). Sync-failure sites: `bm_sync` calls `bm_fault` then
the ensure hook (`btheal_ensure_bm_marker`) on the calling thread (file create and fsyncs under the bm
entry lock, and the kf lock in bulk paths; accepted). `bm_slotmap_apply`'s msync failure on a live
bitmap calls `bm_fault(bm->path, "remap msync failed", err)` only (no ensure hook: its resplit keeps
`.bmfix-<shard>`, which is durable evidence picked up by the claim or the post-sweep rescan; the
`SHARD_TEST_BMFIX_COMMIT_SYNC` fault in `kf_bmfix_commit` fires after a successful apply and so
reaches no fault site, which is why the new seam is needed). `bm_cache_drop_slot`'s dirty-flush failure (any
thread, under `g_bm_cache_lock` plus the entry lock) calls `bm_fault` only; the next attempt writes the
marker (residual (a)). `bm_cache_shutdown`'s msync failure logs only. A sync-failure quarantine leaves
a file valid on disk, so an in-flight bulk resplit that opens it fails `EUCLEAN` with
`bm_file_is_corrupt==0` and abandons the resplit (`BULK_STAGE_UNGROWN`, 5 s back-off): loud, retried by
the client, documented.

### Task 7: stats, docs, benches

`btheal_stats2` gains `bitmap quarantines` and `bitmap heals` (additive in `stats` and `stats-prom`;
update `server.c` arrays). Docs: `docs/concepts/indexes.md` (runtime heal paragraph),
`docs/reference/error-codes.md`, `docs/reference/changelog.md`, `docs/operations/` self-heal page if
present, `docs/concepts/storage-model.md` and AGENTS.md storage section (the `.bmfix-q<shard>` /
`.bmfix-qall` heal markers, who writes and who removes them). Benches: A/B before and after, report
per-query numbers.
