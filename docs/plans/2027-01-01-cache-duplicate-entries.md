# File caches: one entry per file, always locked, never "busy"

## Brief

### Problem and root cause
The keyfile, segment, btree and bitmap caches are linear-probed tables keyed by
path, and each breaks in two ways.

1. **One file, several entries.** Eviction installs the new file in the victim's
   slot, which need not be on the new path's probe chain. Later lookups miss it
   and open the file again, so one file has several entries with separate locks.
   This starts once more files are in use than a cache keeps (`FCACHE_MAX`, 4096,
   for keyfiles and segments; a quarter of that for btree and bitmap).
2. **Four different rules when the cache is full.** Depending on the cache, an
   opener gets an unlocked private copy, a "busy" error after about 50 ms (10 ms
   for bitmaps), or waits for an unrelated file while holding its own.

| Cache | Damage seen from 1 | Problem from 2 |
|---|---|---|
| Keyfile | committed updates read as not found after growth (reproduced at default settings) | readers get `EBUSY`; some callers treat that as an empty shard |
| Segment | `fdatasync` skipped, dirty flag on another entry (reproduced, cap 16): acknowledged write lost on power cut | unlocked private copies |
| Btree | missed lookups (cap 16) | unlocked private copies; a reader can miss keys |
| Bitmap | writer granted while a reader holds the file | `EBUSY`, also for writers; two writers can wait on each other forever |

A third defect, found in review: **a failed save is forgotten.** Linux reports a
write error once per open file. If closing an idle keyfile or segment fails to save
it, or one request's sync fails, the next sync of that file can return success
although data was lost, and a write would be acknowledged that is not on disk.
Bitmaps and btrees already record this; keyfiles and segments do not.

Present on main. Two writers with separate locks on one bitmap could damage it on
disk (not reproduced). No on-disk keyfile or segment damage was found short of
power loss or a disk write error. The 2027.01.1 upgrade reindex rebuilds older
roots' indexes; a root already stamped by a development build needs a manual
`reindex`.

### The one rule, for all four caches
1. Look the file up. If it is cached, take its lock and use it.
2. If not, open it. If the cache is over its normal size, first close up to two
   files nobody is using (saving their changes first). Files in use are skipped.
3. Look it up **again**, since another request may have added it meanwhile.
4. Put it in a free slot. **If none is free, use a new one**; the table has room for
   65,536.
5. Take its lock.

What a request can wait for: the lock of the file it wants (including while that
file is being saved and closed by someone else), and its own tidying, normally at
most two saves of idle files. It never waits for a slot or for a file somebody else is using.
Saving is done without blocking the rest of the cache. So "full" gives no error, no
unlocked copy and no new deadlock. The cache returns to its normal size as holders
finish.

**Why use extra slots instead of waiting or reserving.** Waiting for a slot can hang
forever when the holders are themselves waiting. Reserving every slot up front was
evaluated (see "Reservation evaluated") and cannot cover index updates inside a
commit, keyfile growth or crash replay, whose needs appear while locks are already
held. With extra slots nobody waits for one.

### How each cache works
Evidence: **T** = a test in this plan proves it (fails before, passes after);
**P** = shown by a scratch prototype only; **R** = by reading the code only;
**?** = not established.

**Normal sizes.** Keyfile, segment and bitmap: `FCACHE_MAX` each (4,096). Btree: a
quarter of it. Bitmap was a quarter too, but there is one bitmap file per keyfile and
indexed field, so it needs at least as many as the keyfile cache.

**Keyfile (which record is where)**
- *Creating:* built under a temporary name, synced, then given its real name, so a
  crash leaves either no keyfile or a complete empty one (see "A crash while a file is
  being created").
- *Opening:* the rule above. A point read that remembers its slot goes straight to
  it, as today.
- *Full:* close up to two unused keyfiles, then continue. *Every slot in use:* use
  new slots. (T)
- *Lock:* many readers or one writer per keyfile. A commit holds the write lock, so
  readers see a record before or after the change. (T for the exclusion)
- *Dirty data:* eviction saves the file to disk before closing it. If any save or
  sync fails, the file is marked **failed**: it stays open, and every later sync of
  it fails, so no write to that keyfile is acknowledged until a restart. Later writes
  are refused before anything is committed. Reads go on.
  (T) Dropping without saving happens only when the file is being deleted or has been
  replaced, under the exclusive object lock (R).
- *Replacement:* growth swaps the new file into the same entry under its write
  lock. With one entry, everybody sees it. (T: update readable after growth)
- *Why nothing is lost:* commits are synced by the commit protocol, not by the
  cache; the cache's job is that everyone uses the same copy and lock, and that a
  failed sync is never followed by a false success.

**Segment (the records)**
- *Opening:* same rule. The "private copy" option is deleted.
- *Full / every slot in use:* same. (T)
- *Lock:* record writers share the read lock, because each writes only bytes
  reserved for it; readers reach those bytes only after the keyfile points at them.
  The exclusive lock is for closing the file, and for creating an empty stream's
  first segment when an object is opened. (R)
- *Dirty data:* one "needs sync" flag per file. With one entry, a commit's sync
  always sees the flag its own write set. (T: same slot, flag seen.) Eviction saves
  first. A failed save or sync marks the file failed, as for keyfiles. Updating or
  deleting a record that lives in a failed segment is refused up front, because the old
  record could not be marked dead safely. (T)
- *Replacement:* only a rebuild or vacuum removes a segment, after its records were
  moved and synced. (R)
- *Why nothing is lost:* a write is acknowledged only after its segment was synced;
  the skipped sync was caused by duplicate entries. A real power cut was not tested. (?)

**Btree and trigram (indexes)**
- *Opening:* same rule. Both unlocked copies are deleted.
- *Full / every slot in use:* same. (T)
- *Lock:* readers share, one writer; writers of one file also queue on a per-file
  mutex.
- *Dirty data:* eviction saves first. A failed save keeps the entry and flags the
  index for rebuild (R).
- *Replacement:* a bulk load may replace an index file while a query reads the old
  one. The old entry is detached: that query finishes on the old file under its own
  lock, everyone else gets the new one. The new file was synced before the swap, so
  the old one needs no save. (T; also P, sanitizer-clean)
- *Why nothing is lost:* indexes are rebuilt from records if damaged; the risk was
  wrong answers from unlocked reads, which are gone.

**Bitmap (indexes)**
- *Opening:* same rule; the 10 ms limit and its `EBUSY` are deleted.
- *Full / every slot in use:* same. This also removes the deadlock where two bulk
  loads each hold bitmaps and wait for the other's. (T)
- *Lock:* readers share, one writer. Code holding several takes them in path order. (R)
- *Dirty data:* eviction saves first; a failed save keeps the entry and writes a
  durable repair marker (R; existing test covers the marker).
- *Replacement:* growth swaps the file inside the same entry under its write lock.
  A rebuild that replaces a file runs under the exclusive object lock. If an old
  entry is still held, the opener waits for that holder, then opens the new file. The
  old copy is thrown away without saving: saving it is useless, and a failure would
  wrongly mark the new file as damaged. (T)

**After a failed save: reboot, then restart.** The commit marker of a write that
did not finish is kept, and the restart writes that change again from its record and
syncs it (R). Writes that were acknowledged were synced before the error. One gap
remains: after a failed save Linux may keep showing the unsaved bytes until the memory
is reused, and restarting only the program does not clear that. Most of those bytes
belong to rejected writes, but a "deleted" mark in a keyfile may be among them, and
losing one later could hide records stored after it. **So after a disk sync error,
reboot the machine before starting the database again**: the log line says so, and the
docs will. The program does not enforce it. (?)

**A crash while a file is being created.** Found by reading, not reproduced. (R)

| File | Today | Change |
|---|---|---|
| Keyfile | created under its real name, header written later; a crash between leaves an empty or all-zero file that every open rejects | build, sync, then rename into place (T) |
| Segment | has no header, but a crash before it is sized leaves a zero-length last file, and the object no longer opens | complete it on open if no keyfile entry points into it (T) |
| Bitmap | built under a temporary name and synced, but the directory is not synced: a power cut can lose the file, and the next write would start an empty one | sync the directory (T for the error path; no power cut tested) |
| Btree, trigram | already safe | none |

Databases may already contain such a keyfile. **"Never used" is told apart from
"damaged" by evidence, never by the missing header alone.** A keyfile is replaced with
an empty one only if both hold:
1. it is missing, zero-length, or **every byte in it is zero**; and
2. no commit marker names it, and **no segment holds any record that belongs to it**,
   live, deleted or unfinished. Any segment that cannot be read fully counts as "holds".

Anything else is refused with a named error and not touched. So a keyfile that was
cut short, zeroed or deleted while its records still exist is reported, not
restarted empty. Today a *missing* keyfile is silently recreated empty and its records
disappear; this closes that too. What cannot be detected: the disk losing both the
keyfile and all its records. An old database that lost power during the very first
write to a keyfile may be refused although nothing acknowledged was lost; it is
refused today as well.

**Temporary files of a rebuild or add-index.** Safe as an exception (R):

| File | Opened how | Why it is safe |
|---|---|---|
| Btree, and single-field bitmap rebuild | through the cache, under a unique temp name | no other request knows the name; eviction just saves and closes it; its entry is dropped before the rename |
| Full-reindex bitmaps | private, one per keyfile shard (up to 4096) | owned by one thread and never cached; synced, then renamed |
| Keyfile `.new` | private | made under the keyfile's write lock, synced, then swapped into the entry |
| A keyfile being created | private | no other request knows the name; synced before it gets its real name |
| Segments | none | compaction, and the search for a blank keyfile's records, map them read-only; all writes go through the cache |

### Where "wait, never fail, never unlocked" does not hold
- **The disk fails.** After a write error on a keyfile or segment, writes that need
  that file fail until a restart. This is deliberate. Today one such failure is
  retried and reported as success.
- **The machine runs out of file handles or memory maps.** The plan closes unused
  cached files, from any of the four caches, and retries. If everything is in use
  the request fails. A failure before the commit point rejects the write. After it,
  the commit marker is kept and replayed; that handling exists and is not changed or
  re-proven here (R).
- **65,536 slots per cache is the ceiling**, treated the same way. The kernel's
  default limit is 65,530 maps per process, so there the maps run out first; many
  systems raise it (1,048,576 on this machine), and then the ceiling comes first.
- **Waiting for the wanted file itself has no time limit**, as today.
- **"No deadlock" between files** rests on the lock order in `concurrency.md`. I
  read the call sites but cannot prove every path. Task 11 adds a check to test
  builds that stops on a violation, so the whole suite exercises it.
- **With no cache at all** (low-level tests, after shutdown) read-only opens still
  use a private copy. The server creates the caches before recovery and before
  accepting requests (R).

### Could a real database hit "every slot in use"?
Rarely. On 16 cores there are about 100 threads. Each holds one keyfile and one
segment, against 8,192 slots each. An ordered query can hold 64 index files: 16
queries use about 1,000 of 2,048. A bulk load holds one bitmap per bitmap field:
64 tasks with 32 bitmap fields need 2,048, which is all of today's bitmap slots and a
quarter of the 8,192 after this plan. Large machines or many bitmap fields can still
get there, so the error was rare but real. These are calculated, not measured.

### Cost
A cached open does the same work as today (one lookup, one lock), and remembered-slot
reads are untouched. Only a miss changes. With every cached file in use, looking for
one to close took 0.03 ms at 4,096 files and 0.4 ms at 65,535 in a scratch program
(not the real caches). Each cache reserves about 280 MiB of address space; memory is used only for slots that were needed. No benchmark was
run.

With the larger bitmap cache the four normal sizes add up to 13,312 open files (was
10,240), and 53,248 at the largest `FCACHE_MAX`, which is close to the kernel's default
of 65,530 maps. They are reached only if that many files are used. The startup check on
the file-handle limit now asks for 13,376 instead of 8,256. It only warns.

Creating an object costs one disk sync per keyfile plus one for the directory, done in
parallel. At 4,096 keyfiles that may be noticeable, mostly on macOS; not measured.
Searching segments happens only when a blank or missing keyfile is found.

### Decisions

| # | Decision | Alternatives | Why | Tag |
|---|---|---|---|---|
| 1 | No free slot: use a new one | wait; `EBUSY`; reserve slots per request | only option with no error and no wait while holding locks | DEFAULT |
| 2 | One shared lookup and admission function, used by all four caches | four copies | the rule cannot drift apart; only "close this entry" differs per cache | DEFAULT |
| 3 | Ceiling of 65,536 slots per cache; past it, fail like "out of file handles" | wait forever there | waiting there could hang; either limit is far beyond normal use | NEEDS YOU |
| 4 | Out of handles or maps: close unused files and retry, then fail | fail at once | turns most such failures into successes | DEFAULT |
| 5 | Four PRs, in order, released together | one PR | see "Split" | NEEDS YOU |
| 6 | Include PR 3 (failed opens reported as missing data) | leave for later | wrong answers, and possibly a wrong rebuilt bitmap; found while writing this | NEEDS YOU |
| 7 | `FCACHE_MAX` becomes the normal size, not a hard limit | keep hard | a hard limit forces an error or a wait | DEFAULT |
| 8 | Lookup uses chained buckets with real deletion | tombstones; backward shift | entries cannot move while locked, and tombstones decay to full scans | DEFAULT |
| 9 | A replaced btree file's entry is detached; the other caches wait for its holder | wait everywhere | only btree files are replaced while queries run | DEFAULT |
| 10 | Failing to save another file no longer fails this request | fail it | the unsaved entry stays, and index damage is still recorded | DEFAULT |
| 11 | Include the ordered `IN` query self-deadlock | separate plan | nothing left behind | DEFAULT |
| 12 | No extra identity check on remembered-slot reads | add one | one entry per file makes it unnecessary; it would slow point reads | DEFAULT |
| 13 | Table storage: reserve all 65,536 entries once, set up each on first use | grow in steps with `mprotect` | no growth step that can fail or needs testing. Cost: with strict overcommit (`vm.overcommit_memory=2`) the reservation counts as used memory, so init retries with half the size down to the normal one | DEFAULT |
| 14 | If a cache cannot be created, startup fails with an error | `abort()` | an embedding program must not be killed | DEFAULT |
| 15 | After a failed sync, that keyfile or segment accepts no more syncs until restart (or until a full rebuild replaces the files). See "What a failed file blocks" | retry in place, as today | a retry can report success for lost data; the price is refused writes | NEEDS YOU |
| 16 | After a disk sync error the operator reboots before restarting; the log and docs say so | drop the cached copies at start | dropping cannot be shown to work on a failing disk and has no macOS equivalent; a reboot surely clears them | DEFAULT |
| 17 | Bitmap cache normal size = `FCACHE_MAX`; btree stays a quarter | keep a quarter | one bitmap file per keyfile and field. Decided by the user | DEFAULT |
| 18 | Create keyfiles under a temporary name, then publish | stamp the header sooner; only repair at open | the real name then never shows a half-made file. In scope by the user's decision | DEFAULT |
| 19 | Replace a blank keyfile only when no segment holds a record for it; otherwise refuse | recreate on a missing header; always refuse | the first can hide data, the second leaves the object unusable with nothing lost | DEFAULT |
| 20 | Apply the same check to a *missing* keyfile | recreate it empty, as today | the same silent loss. An object that opens today with records missing will report an error instead | DEFAULT |

**What a failed file blocks (#15), until restart.** All with a disk error, before
anything is committed:
- *Keyfile:* every insert, update and delete of the keys in that keyfile, about one in
  `splits` of the object's keys.
- *Segment:* every update and delete of a record stored in it, and every write whose
  new record would go into it. If it is the segment its stream is filling, that is every
  insert and update for that stream's keys: one in the number of streams, or the whole
  object if it has one stream.
- The write that was past its commit point when the sync failed is left pending (its
  marker is kept), and its keyfile takes no writes until the restart finishes it.

Reads, and other keyfiles and segments, go on. One bad sync can therefore stop most
writes to an object, and that is the price of never acknowledging a lost write.

### Added 2027-01-02: three hangs, the rebuild copy, and a missed row (PR 2)
Task 11's check and an Opus sweep found these. The three hangs are already on
`main`; Opus reproduced the worker, empty-string and self-join ones there.

| Problem | Cause | Change |
|---|---|---|
| Workers all blocked | A single write holds a keyfile write lock and waits for the shared CPU pool, whose workers wait for that keyfile | Lock holders use their own small pool whose tasks never take a keyfile |
| `= ""` / `>= ""` hang | The empty value leaves the chunked path and fetches records under an index read lock | Keep it on the chunked path |
| Join hang | The driver scan holds keyfile and segment locks while looking up the joined table | Copy a chunk of driver rows, release, then join |
| Rebuild holds old files while writing new | Safe today (exclusive object lock), but it breaks the one lock rule | The walk releases its locks for each write-out |
| A find can miss a row updated while it runs | `kf_reval_fetch_impl` drops a record that moved between lookup and fetch | Take the record's current location |

New decisions:

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Separate lock-holder pool | The submitting thread runs its own queued tasks in the shared pools (Opus prototype) | Does not move any task onto another thread, so thread-local state and query speed stay as they are; only lock-holding waits change | DEFAULT |
| Join scan copies every row of a chunk, then runs the existing `adv_search_cb` | Filter under the lock and copy only matches | `adv_search_cb` stays unchanged; costs one copy of non-matching rows, on full-scan joins only | DEFAULT |
| A join reads each driver chunk at its own moment; a row deleted mid-scan may be absent | Keep one shard snapshot (needs the locks) | Indexed finds already behave this way | DEFAULT |
| A moved record is returned with its current value; no new re-check | Re-check criteria on moved records in the three paths that do not | Those paths already read the current value when the update lands between the index read and the lookup | DEFAULT |

### Split
1. **PR 1, one entry per file, and failed syncs stay failed** (Tasks 1-5). Fixes the
   data problems. The old "full" behaviour stays.
2. **PR 2, the uniform rule** (Tasks 6-14). Needs PR 1's
   lookup. Changes locking, so it gets its own review and sanitizer runs.
3. **PR 3, failed opens are errors** (Task 15). Independent callers, easy to review.
4. **PR 4, crash while creating a file** (Task 16). Independent of the caches; touches
   what happens at startup, so it is reviewed alone.

PR 1 alone still has unlocked copies and `EBUSY`, so do not release between PR 1
and PR 2.

### Logical flow
Cached: lookup, lock, use. Not cached: open, trim up to two, look up again, take a
free or new slot, lock, use. Any failed sync: mark the file failed, refuse later ones.
Opening an object: for each missing or blank keyfile, look for its records; none:
create it (temporary name, sync, rename); any: refuse. Then open as today.

### Blast radius
All opens in the four caches; `segcache_acquire` loses its `must_cache` argument
(about 40 call sites in `slotcask.c`, 3 test files). No disk, wire or config format
change. Cache init functions return `int`. A disk sync error that is retried and
reported as success today becomes an error. `FCACHE_MAX` keeps its values; the process may briefly hold more files open.
The bitmap cache and the file-handle warning grow as under "Cost". An object whose
keyfile is missing or blank while its records exist is refused instead of opened
without them, and a keyfile that disappears while the server runs is an error, not a
new empty file (deliberate behaviour changes). No disk format change: older versions read
the new files. Existing tests that assert `EBUSY` or a blocked writer on a full cache change to
assert the new rule (Task 13); the sync-failure tests change in PR 1 (Task 4).

### Test strategy
- Lookup table against a simple model, including use past the normal size.
- Per cache, past capacity: never two entries for one file; a held lock excludes.
- Keyfile and segment: after one failed save, the next commit fails instead of being
  acknowledged, the file is not closed, and a restart replays the kept marker.
- After a failed segment sync, updating or deleting an old record in it is refused with
  no marker left behind, for single and bulk writes.
- Keyfile: a committed update is readable after growth with the cache full.
- Per cache, more files held than slots: every open succeeds, cached and locked.
- A writer finishes while unrelated files stay held; two multi-bitmap holders finish.
- Eviction finds the one idle file behind many busy ones; a slow save does not block
  other files.
- Replaced btree and bitmap files; the ordered `IN` walk, including its reopen order;
  low file-handle limit on all four caches.
- Bitmap cache normal size equals the keyfile one in server and embedded start.
- Kill during keyfile creation: the object opens. A blank or missing keyfile opens when
  it has no records, and is refused, untouched, when it has, also when a marker names it
  at startup or it disappears while running. A zero-length last segment.

### Out of scope
`g_counts_cache` (same pattern, but nothing answers queries from it); eviction
policy; time limits on waiting for a lock; WAL; rebuilding a lost keyfile from its
segments (it is reported, and restored from a backup).

### Review log
- Round 1 (Opus): 1 blocker, 2 test majors, 1 silent-damage major (btree unlocked
  reader on a lost install race), 2 clarity majors, 7 minors. All folded in; the
  chained index was the reviewer's suggestion.
- Round 2 (Opus): 0 blockers, 0 silent-damage; 1 clarity major, 5 minors, fixed.
  Scratch prototype: before the fix 22 of 64 files were cached twice and 3-4 of 32
  grown shards read stale; after it none. The btree replacement and ordered-walk
  tasks were added and prototyped (TSan and ASan clean).
- Round 3 (Opus): 0 blockers, 0 silent-damage; 2 clarity majors, 7 minors, folded
  in. Delta check: 3 minors, fixed.
- User decisions after that: all caches behave the same, no private opens, no
  "busy" errors. The earlier btree-only rule (spare slots, then wait or `EBUSY`) and
  the separate bitmap-deadlock plan are replaced by the uniform rule.
- Rewrite (Opus, the round-3 reviewer): uniform rule, reservation evaluated, PR
  split. Found while reading: a nested segment hold in bulk staging (Task 10) and
  opens whose failure is treated as missing data (Task 15).
- Round 5 (Opus, blind review of the rewrite): 0 blockers, 1 silent-damage major, 5
  majors, 9 minors. All confirmed in the code and folded in: failed syncs stay failed
  (Task 4); eviction looks past busy files and saves without the table mutex (Tasks
  6, 7); ordered-walk reopen order (Task 10); handle shortage covers every cache and
  every other open; cleanup of a half-created keyfile (now Task 16); simpler table (#13).
  Checking the first one showed that a restart alone does not clear unsaved cached
  bytes (now #16). Scratch run of the new table and eviction (16 threads, 400 files):
  exclusion held, no duplicates.
- Additions approved by the user after round 5: bitmap cache size (#17) and the crash
  while creating a keyfile (#18-#20, Task 16). Checking the other files found the
  zero-length segment, the unsynced bitmap directory, and a missing keyfile being
  recreated empty. All by reading; none reproduced.
- Round 6 (Opus, review of those changes): 1 silent-damage major, 2 majors, 5 minors.
  Checked in the code and folded in. S1: a keyfile lost while running would still have
  been recreated empty; only the open step creates now. M1: the old record's segment is
  checked before the marker (Task 4); #15 states the real reach. M2: the existing fault
  counter cannot hit the keyfile sync, which runs in parallel with the segment's; a hook
  by file is added. Minors: failed directory syncs, a named startup error, unreadable
  markers, all stream directories, tmpfs. Two fixes differ from the review: a published
  keyfile is not deleted when its directory sync fails, because another thread may
  already use it; the keyfile's own failed flag is also checked before the marker.
  The page-cache drop was removed and #16 reversed.
- Round 7 (delta review of the round-6 fixes): **converged**, 0 blockers, 0
  silent-damage majors; 1 clarity major, 6 minors, fixed in place. The failed-segment
  check skips records already rejected, so `if_not_exists` still reports "exists"; the
  locks of every bitmap creator were traced and hold, so that halt step is gone.
- One change made after round 7 and **not reviewed**: correcting the reader-safety reason
  in Task 16 d showed the old reason was wrong. Combined with Task 7, a slow reader could
  have put a deleted bitmap back in the cache and later bits would have been lost. Fixed
  with one step (advance the publish generation after the unlink) and a test. Found by
  reading, not reproduced.

PR 1 diff review and sanitizers (2027-01-02), changes beyond the plan text:
- A rebuild, truncate or restore dropped the failed flag. Failed files are now also kept
  for the process by (device, inode); rebuild begin and commit and restore refuse the
  object.
- `PathIdx` offers a path's home slot when free: a last-freed-first list let two btree
  files swap slots, which TSan reports as a lock-order inversion.
- Open for PR 2: a btree writer on a replaced file can run without an entry lock (Task 9).
- PR 2 plan to add, before it starts: a table of every place that creates, reads, drops
  or replaces each "stays until restart" state.
- 2027-01-02: Task 11's check tripped on joins and rebuild; an Opus sweep found the
  worker-pool and empty-value hangs. Brief section "Added 2027-01-02" and tasks
  H1-H5 written. Opus delta review: converged, 0 blockers, 0 silent-damage, 4
  clarity majors (second rebuild write-out site, ignored walk errors, join scan
  without a handle, unnamed test hooks) and 9 minors, folded in. Its quick
  prototype of H1-H5 passed 1158 cases with no rule trip and did not hang under the
  concurrent load that hangs the current work. No sanitizers run on it. Not covered and left as they are: maintenance can
  wait a long time under constant reads (object locks prefer readers on purpose);
  an "internal error" seen once with `order_by:"b+a"` is not investigated.

## Plan

PR 1 branch: `fix/cache-duplicate-entries`. PR 2, 3 and 4: `fix/cache-uniform-admission`,
`fix/failed-open-is-error` and `fix/crash-while-creating-files`, each from `main` after the previous one merges.
Build `SKIP_TESTS=1 ./build.sh`; test `./build/bin/shard-db-test run <name>` /
`run-all --jobs 8`. Do tasks in order, test first. Leave work uncommitted. If the
code does not match what is described, write `PLAN_NOTES.md` and halt; if a decision
is missing, stop and ask.

### PR 1

#### Task 1: `src/db/pathidx.c`, `src/db/pathidx.h`

```c
typedef struct {
    int32_t  *head;      /* [mask+1] first slot in the bucket, -1 none */
    int32_t  *next;      /* [max] bucket chain, free list, or -2 detached */
    uint32_t *slot_hash; /* [max] hash of the path installed in a slot */
    int32_t   free_head; /* returned slots, -1 none */
    int       used_to;   /* slots at or above this were never used */
    int       max;       /* slots available */
    uint32_t  mask;      /* bucket count (next power of two >= normal slots) - 1 */
    const char *path0;   /* &entries[0].path */
    size_t      stride;  /* sizeof(entries[0]) */
} PathIdx;

int  pathidx_init(PathIdx *ix, int buckets, int max, const char *path0, size_t stride); /* -1 on OOM */
void pathidx_destroy(PathIdx *ix);   /* frees and zeroes *ix */
int  pathidx_probe(const PathIdx *ix, uint32_t hash, const char *path, int *found);
void pathidx_insert(PathIdx *ix, uint32_t hash, int slot);  /* the slot probe returned */
void pathidx_detach(PathIdx *ix, int slot);    /* out of its chain, not free */
void pathidx_free_slot(PathIdx *ix, int slot); /* detached slot -> free list */
void pathidx_remove(PathIdx *ix, int slot);    /* detach + free_slot */
```

- `pathidx_probe`: found, returns the slot and `*found=1`. Else `*found=0` and the
  slot the next insert must use, without taking it: `free_head`, else `used_to` if
  below `max`, else -1. A zeroed or destroyed index returns -1 with `*found=0`:
  several paths test the cache pointer before locking and can run against a table
  shutdown has just freed.
- `pathidx_insert` at `used_to` advances it.
- Wrong use (insert at a slot other than the one probe returns, detaching a slot not
  in its chain, freeing a slot that is not detached): log and `abort()`.
- All calls run under the owning cache's table mutex.
- PR 1 passes the existing slot count as both `buckets` and `max`.
- Add `src/db/pathidx.c` to every source list naming `bitmap.c`: `build.sh`,
  `fuzz/build.sh`, `.github/workflows/coverity.yml`,
  `.github/workflows/scan-build.yml`, `npm/binding.gyp`, and any other that
  `grep -rn 'bitmap\.c'` shows.

Test first: `src/test/cases/test_pathidx.c` (`test-pathidx`): 100 000 random
operations on 64 slots with hashes chosen to collide, compared with a naive array;
each installed path is found at its slot, no removed path is found; a full table
returns -1 for an absent path; detach then free; `max` 256 with 64 buckets; after
destroy, probe returns -1.

#### Task 2: use it in the four caches

Add a `PathIdx` beside each entry array in `ShardDb`; init and destroy it where the
array is allocated and freed. `kfcache_init`, `segcache_init`, `bt_cache_init`,
`bm_cache_init` and `slotcask_init` return `int`: -1 with errno, with everything they
allocated freed. The callers (`server.c` startup, `embedded.c` and `config.c`) fail
their start or open with a named error and free what they had built. Each `*_probe`
becomes a wrapper with its existing hash function and `(path, &found)` contract.

- Install: after writing `e->path`, `pathidx_insert` in the same mutex hold as the
  probe that returned `found == 0`.
- Removal: `pathidx_remove` beside every store that clears `used`, in the same mutex
  hold: `kfcache_drop_slot`, `kfcache_invalidate_slot_if_prefix`,
  `segcache_drop_slot`, `bm_cache_drop_slot`, `bt_cache_evict_slot`. Not on the
  success return: `bm_cache_drop_slot` can return -1 after removing the entry
  (`close` failure), while its `munmap`-failure return keeps entry and index.
- Btree: `BT_CACHE_TOMBSTONE` is removed.
- Invariant: at most one `LIVE` entry per path, and it is in the index.

#### Task 3: re-probe after eviction

Never set `slot = lru`. After a successful eviction, probe again before installing.
What happens when nothing could be evicted is unchanged in PR 1.

- `kfcache_acquire_ex`: label before the post-open `kfcache_probe`; after a
  successful `kfcache_drop_slot`, `goto` it. The `found` branch handles a racing
  install. The in-flight slot stays held.
- `segcache_acquire`: same shape.
- `bm_open_impl`: after a successful eviction, probe again under the mutex. Found:
  unlock, dispose the private mapping, back off and retry as the other retries do.
  Else install at the returned slot; -1 takes the existing saturated path.
- `bt_acquire_impl`: after `BT_EVICT_DETACHED`, probe again under the mutex. Found:
  unlock, dispose the victim and the private mapping, `goto retry_bt_acquire`. The
  reader `refound` branch (lost install race) does the same instead of returning
  `slot = -1`. Both count against `recached_retries`. Else install at the returned
  slot and dispose the victim after unlock; -1 takes the existing full path.

#### Task 4: a failed keyfile or segment sync stays failed

Why: Linux reports a writeback error once per open file description; `msync` and
`fdatasync` on a cached entry share one. `durability_flush_dirty` restores `dirty`
after a failure, but the next `fdatasync` can return 0 for pages the kernel already
marked clean.

- Add `_Atomic int sync_failed` to `KfCacheEntry` and `SegCacheEntry`, zeroed at
  install.
- One helper per cache, `kf_entry_sync(...)` and `seg_entry_sync(...)`, the only
  way to sync through an entry. If `sync_failed` is set: `EIO`, no system call. On any
  failure: set it, then log one `LOG_ERROR` with the path and "writes to this file are
  refused until restart; reboot the machine before restarting".
- **The flag must be set before another sync of the same entry can return.** Syncs of
  a segment run concurrently under the shared lock, and one caller can receive the
  error while another gets 0. So every segment sync goes through the existing
  `sync_mu` / `sync_in_flight` claim: wait while one is in flight, test `sync_failed`,
  claim, sync, set the flag if it failed, release the claim. Test `sync_failed` before
  the "already clean, skip" test. Keyfile syncs run under the entry write lock.
- Route every sync through them: keyfile `kfcache_sync_slots_locked`,
  `compact_sync_all_kf`, `slotcask_sync_all_kf`; segment `bulk_seg_sync_one_group`,
  `bulk_seg_apply_flags`, `seg_write_flag_durable`, the `sync_now` branch of fallback
  staging, `varlen_compact_copy`, `varlen_compact_retire_copies`; and the eviction save
  of both caches. `grep` for `msync(`, `durability_msync`, `durability_sync_mapped_range`
  and `shard_fdatasync(` in `slotcask.c` and account for each remaining call: private
  descriptors (pre-extension, `compact_retire_stale_copies`, markers, the keyfile
  `.new`) keep their own.
- Eviction (`CACHE_DROP_EVICT`) of an entry with the flag returns -1 with `EIO` and
  keeps it. `CACHE_DROP_DISCARD` still drops it: the file is gone or replaced.
- Nothing clears the flag on an entry. `kfcache_resplit_locked` (growth and keyfile
  compaction) returns -1 with `EIO` for a flagged entry, like a failed resplit sync
  today: it copies from the mapping, where the kernel may by then have replaced
  unsaved pages with the older ones on disk, so a request still waiting for its sync
  could be told its slot is safe. A rebuild under the exclusive object lock writes
  new files and discards the entry; no request is in flight then.
- **Refuse before the marker.** Marking the old record dead (phase T) comes after the
  marker. With a failed old segment it can never succeed, so the marker would stay and
  the whole keyfile would be blocked. In `bulk_plan_window_locked`, which plans every
  window of single and bulk upserts and deletes (`bulk_commit_one_kf_window`,
  `bulk_publish_one_kf_window`):
  - Before the first allocation: if the keyfile entry's own `sync_failed` is set, set
    `errno = EIO` and return -1 (not `goto hard_fail`, which frees buffers). Callers
    handle it like any failed plan. The marker gate comes first in both paths, so a
    retained marker is still reported as today: single writes run it in
    `bulk_commit_one_kf_window` just before planning (-2, `EINPROGRESS`); bulk runs it
    once per shard in `slotcask_bulk_stage_shard`, and a shard that fails there is never
    published. `bulk_publish_one_kf_window` does not run it again and need not: the
    writer gate is held from staging to the end of the commit.
  - Once the old locations are known (after the lookup loop and the grouped delete
    check), before old values are read, slots are planned or hooks run: for each record
    with `status == 0 && needs_write && old_found`, if segment (`old_sid`, `old_fid`) is
    flagged, set `status = -1`, `stage_errno = EIO`, `needs_write = 0`. Other records of
    the window go on. A record already rejected (`if_not_exists` on an existing key sets
    `status = -2` with `old_found`) keeps its result: it writes nothing.
  - `seg_path_failed(path)`: look the path up under the segment table mutex and read the
    flag; not cached means not failed, since a flagged entry is never evicted. Skip it
    while a process-wide count of flagged segments is 0, so normal writes pay one load.
  - Single writes: `slotcask_upsert_with_hooks`, `slotcask_insert_with_hooks` and
    `slotcask_delete_with_hooks` set `errno` from `stage_errno` when `status` is -1.
    Bulk: the record is counted as failed, like any other `status = -1`; the responses
    do not change.
  - A sync that fails after this check still leaves the marker retained, as below.
- **Inline replay after a failed keyfile sync** (the coordinator's retry, and the
  marker gate in later writes) now fails too. The write returns the existing "marker
  retained" result (-2, `EINPROGRESS`), and later writes to that shard are refused by
  the gate.
- **Clean stop.** `shard_db_mark_clean_if_safe` must not stamp when data may be
  unsaved. Add `slotcask_cache_flush_all()`, called beside `bm_cache_flush_all`:
  save every dirty keyfile and segment entry, and return -1 if one fails or has the
  flag. Then withhold the stamp and log it. Today `kfcache_shutdown` and
  `segcache_shutdown` save after the stamp and ignore the result.

What the restart replays (checked by reading): the start is unclean, because a
retained marker or the flag withholds the stamp. `marker_recovery_sweep_object`
recounts the header and, per marker entry, stores the new record's live flag, the
keyfile slot (`kf_repoint_at_slot`, `kf_commit_planned_slot` or `kf_redirty_locked`)
and the old record's tombstone again, and syncs each on a new descriptor before
removing the marker. The record body was synced before its marker was written; that
sync can be trusted only with this task's flag. A write with no marker was rejected.

Not covered by replay: bytes that no marker names, above all tombstones written over
abandoned keyfile reservations. After a failed writeback they can stay visible in the
page cache across a process restart and vanish later, leaving an empty slot that
stops a probe before the records behind it. Only a reboot clears them (#16). Document it
under the log line in `error-codes.md`, in the crash-safety part of `storage-model.md`
and in `docs/operations/deployment.md`.

**Fault hook (do this first).** `durability_test_msync_fail_on_call` counts calls, but a
single write syncs its segment and its keyfile in parallel (`seg_sync_job`,
`kf_sync_job`), so "call 2" may be either. Add to `durability.c`, `TEST_BUILD` only:
`durability_test_sync_fail(kind, path_suffix, count, err)`, kind `KF` or `SEG`: the next
`count` syncs of a cached entry of that kind whose path ends in `path_suffix` (NULL: any)
fail with `err`, without the system call; plus a counter of injected failures and a
reset. Consult it with the entry's kind and path at every entry sync listed above, on the
base code first so the tests can be seen to fail, then inside the two helpers. The old
hooks stay for direct `durability.c` tests, btree and bitmap.

Tests (written first), in `test_cache_sync_failed.c`, child setup as in Task 5; every
fault uses the hook above:
- `test-sync-failed-seg-evict`: an object with one segment; stage bytes and mark it
  dirty, release; make one save fail; push it out with other files. The entry is still
  cached. Then a normal insert into that segment returns an error and leaves no
  acknowledged record. Before: the insert succeeds.
- `test-sync-failed-kf-evict`: the same for a keyfile, for an insert and an update.
- `test-sync-failed-concurrent`: two threads sync one segment with the first sync
  failing behind a test hold; neither returns 0.
- `test-sync-failed-commit`: fail only the keyfile sync of one insert. It returns the
  retained result, the marker exists, a second insert on the shard is refused, a read
  of an older key works, and no clean stamp is written. Close, reopen through
  `shard_db_recover_before_stamp`: the marker is gone, the record is there, a new
  insert works. Before: the first insert reports success.
- `test-sync-failed-growth-refused`: growth after a failed save returns an error and
  the keyfile is unchanged. Before: it grows.
- `test-sync-failed-old-segment`: put a key in a segment, rotate to a new one, fail one
  sync of the old segment. Then a single update, single delete, bulk update and bulk
  delete of that key each fail (single: `EIO`; bulk: that record counted as failed); no marker exists, no slot or hook state is
  left, the old value is still readable. In the bulk cases other keys of the same request,
  and afterwards new inserts on the same keyfile, succeed. An insert with
  `if_not_exists` of that key, single and bulk, still reports that it exists, not an
  error. Before (flag added, check not): the first write leaves a marker and the keyfile
  refuses the later inserts.
- `test-sync-failed-kf-flagged`: with the keyfile already flagged, an insert, update and
  delete fail with `EIO` and leave no marker.

Existing tests that change with this task, same rule as Task 13:
- `test_durability_sync_failures.c`: the five `assert_kf_sync_failure_recovers` cases
  expect the in-place retry to succeed, and today may hit the segment instead. Each now
  fails the sync of its key's keyfile by path, and expects the retained result, then the
  new value after a close and recovery. Each uses its own object or reopens in between,
  since a failed keyfile stays failed. The direct `durability_flush_dirty` checks stay.
- `test_durability_sync_cache_paths.c`: the keyfile whose save failed is never evicted
  later; the "evicts dirty entry after successful sync" part uses another dirty file.
  Faults and failure counts move to the new hook (kind `KF`); in the "every victim fails"
  part, count only entries not already flagged.

#### Task 5: PR 1 tests (written first; must fail before Tasks 2-3)

`src/test/cases/test_cache_single_entry.c`, added to `build.sh` with
`test_pathidx.c`. Each case forks a child which calls `parallel_inline_enter()` (an
inherited IO pool has no threads), sets a 60 s alarm, binds its own `ShardDb`
(`g_db`, in every thread too), shuts down any inherited cache, and initialises with
capacity 16 (bitmap also `bm_test_set_cache_cap(16)`, as
`test_bitmap_cache_lock_errors.c` does). Count entries by scanning the entry arrays
under their mutexes. Btree uses `btree_insert`, the range iterator and
`btree_test_hold_rdlock`; create all btree files first, since readers never create.

- `test-cache-single-entry-kf` / `-seg` / `-bm` / `-bt`: for each of 64 files: open,
  release, open, release; then exactly one entry for that path and (kf, seg, bm)
  both opens returned the same slot. One open per file does not reproduce the bug.
  The segment case also marks the entry dirty and finds the flag on the reopen.
- `test-cache-writer-excludes-kf` / `-bm` / `-bt`: for every file from the 17th to
  the 40th: hold a writer (btree: a reader), start a second thread that sets a
  "started" flag and opens for write, wait for the flag plus 200 ms, assert it has
  not completed, release, join. Then a held reader and a second writer (kf, bm).
- `test-cache-kf-growth-readable`: two objects, 16 splits;
  `g_shard_test_kf_initial_slots = 256` before `slotcask_open`; cache filled past 16
  by other files. For every shard: insert a key, `get` it (warms its `SlotRef`), call
  `slotcask_pregrow_kf_shard` with 200 records and assert the capacity changed,
  update the key, and require `get` to return the new value, with no other file
  opened in between.

### PR 2

#### Before Task 6: state that must survive admission and eviction

| State | Set by | Read by | Dropped by | PR 2 obligation |
|---|---|---|---|---|
| keyfile/segment `sync_failed` (entry) and failed-file set (device, inode) | every keyfile and segment sync | cache install, sync entry points, write planning, marker gates, growth, rebuild, restore, clean stamp | only process exit | `try_evict` and `cache_shed_any` skip a flagged entry; new open and map wrappers never sync; Task 7 removing uncached segment handles also removes their record-only branches, not the set |
| bitmap heal marker after a failed save | `bm_cache_drop_slot`, flush-all, healer | planner gate, startup | bitmap heal, full reindex | `try_evict` runs the fault hook before returning -1; `CACHE_DROP_DISCARD` is only for a replaced file |
| btree heal flag after a failed save | eviction and flush paths | planner gate, startup | rebuild of the index | same as above; an `ORPHAN` skips the save only because its file was replaced and synced |

Task 6 change from PR 1: `PathIdx` has no `used_to` and offers `hash % max` as the home
slot. `pathidx_init` takes a separate home range (the normal size) so entries stay
packed in the reserved array; slots above it are used only when the home is taken and
the lowest free one is not. `SlotTab` keeps its own high-water mark for loops and for
initialising entry locks on first use.

#### Task 6: entry arrays with spare room and the shared admission function

New `src/db/slottab.c`, `src/db/slottab.h` (same source lists as Task 1):

```c
#define SLOTTAB_MAX 65536
typedef struct {
    void   *base;               /* entry array; never moves */
    size_t  stride, mapped;
    int     threshold;          /* half the normal slots, fixed at init */
    void  (*init_entry)(void *entry);   /* lock init, fd = -1; on a slot's first use */
    PathIdx ix;                 /* ix.max = slots reserved */
} SlotTab;

typedef struct {
    int      (*in_use)(void *cache, int slot);       /* entry holds a file */
    uint64_t (*last_access)(void *cache, int slot);
    /* Table mutex held on entry and return, dropped inside. Never blocks on an
       entry lock. 1 = evicted and its mapping disposed, 0 = busy, changed or not
       evictable, -1 = save failed (entry kept). */
    int      (*try_evict)(void *cache, int slot);
} SlotTabOps;

int  slottab_init(SlotTab *t, int nslots, size_t stride, size_t path_off,
                  void (*init_entry)(void *));
void slottab_destroy(SlotTab *t);
/* Table mutex held on entry and return. Returns the slot of `path` (*found=1), a
   free slot for pathidx_insert (*found=0), or -1 with errno ENFILE/ENOMEM. */
int  slottab_admit(SlotTab *t, uint32_t hash, const char *path,
                   const int *count, const SlotTabOps *ops, void *cache, int *found);
/* Evict up to `want` idle entries. Returns how many. Stops early once *count is
   below `floor`. */
int  slottab_evict(SlotTab *t, const int *count, int floor, int want,
                   const SlotTabOps *ops, void *cache);
```

Storage: one `mmap(PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS|MAP_NORESERVE)`
of `SLOTTAB_MAX * stride` bytes at init (about 280 MiB of address space per cache; no
memory until an entry is used). If it fails, retry with half the slots, down to the
normal count, and log the size obtained; if that fails too, init returns -1. The
array never moves or grows, so `g_kfcache[slot]` and the others, `SlotRef` and held
handles stay valid. An entry's lock is initialised when `pathidx_insert` is about to
use the slot for the first time, under the table mutex; shutdown destroys only those.
`g_*_slots` becomes the number of slots ever used (`ix.used_to`) and is updated under
the table mutex. Every loop over it must hold the mutex; `kfcache_invalidate_prefix`
reads it under the mutex at the start (an entry installed later is for the new file,
as today).

```c
int slottab_evict(...) {
    int cand[8], ev = 0;
    int n = oldest_in_use(t, ops, cache, cand, 8);         /* one scan, oldest first */
    for (int i = 0; i < n && ev < want && *count >= floor; i++)
        if (ops->in_use(cache, cand[i]) && ops->try_evict(cache, cand[i]) > 0) ev++;
    /* The oldest were busy: try every other entry, in slot order. */
    for (int i = 0; i < t->ix.used_to && ev < want && *count >= floor; i++)
        if (ops->in_use(cache, i) && ops->try_evict(cache, i) > 0) ev++;
    return ev;
}

int slottab_admit(...) {
    int slot = pathidx_probe(&t->ix, hash, path, found);
    if (*found) return slot;
    if (*count >= t->threshold) {
        slottab_evict(t, count, t->threshold, 2, ops, cache);
        slot = pathidx_probe(&t->ix, hash, path, found);  /* mutex was dropped */
        if (*found) return slot;
    }
    if (slot < 0) errno = ENFILE;       /* all reserved slots hold files in use */
    return slot;
}
```

- **`try_evict`, the same steps in every cache**, table mutex held at the start:
  1. Try the entry's write lock. Busy: return 0. The try never blocks, so the mutex
     is kept and a scan over busy entries is cheap.
  2. Not evictable (`sync_failed`, Task 4): unlock, return 0.
  3. Drop the table mutex. Save if dirty. On failure run the cache's existing fault
     and heal hooks, retake the mutex, unlock, return -1. Else `munmap` and `close`
     (bitmap: a failed `munmap` keeps the entry, as today).
  4. Retake the mutex, clear the entry, `pathidx_remove`, unlock the entry, return 1.

  While the mutex is dropped the entry stays in the index with its path. An opener of
  that file finds it, waits for the entry lock, sees the entry is gone and retries.
  Nobody else can remove the entry, since that needs the entry lock. A btree entry can
  be detached by Task 9 meanwhile, so btree re-reads `used` after step 4's retake and
  uses `pathidx_free_slot` for an `ORPHAN`.
- The existing `*_drop_slot` functions follow the same order for their blocking form
  (wait for the lock with the mutex dropped, re-check the identity, then steps 3-4), so
  no save, unmap or close runs under a table mutex anywhere, the btree heal flag
  included.
- The caller installs at the returned slot before releasing the mutex.
- Log one `LOG_WARN` each time the count of open files passes a doubling of the normal
  size.
- A candidate reused between the scan and the attempt is harmless: `try_evict` only
  takes an entry nobody holds.
- A failed save is never returned to the opener; the existing fault and heal hooks
  run inside `try_evict`. Candidates whose lock returns an error other than `EBUSY`
  are skipped.

Unit test `test-slottab`: fake entries; hold all, admit 300 more paths, existing slot
numbers and contents unchanged; 20 oldest held and one newer idle: that one is evicted
(before, with a fixed candidate list: none); `try_evict` returning -1 or 0 always still
admits; two evictions at most per admit; while one `try_evict` is paused with the
mutex dropped, another path is admitted; with a small `max`, -1 and `ENFILE`; init
with a failing `mmap` (test hook) halves, then returns -1.

#### Task 7: convert the caches

All four: replace the evict/wait/full block between the open and the install with
`slottab_admit`. Found: unlock, dispose the private mapping, retry from the top.
Slot: install. -1: unlock, dispose, fail with errno. Remove the retry limits and
their errors: `KF_READER_RETRY_MAX`, `BM_OPEN_ADMISSION_RETRIES` and its backoff,
the btree `recached_retries` limit. Each remaining retry means another thread
changed the table; log once if one call passes 1000. No admission path makes a
blocking call on another file's entry lock.

- **Opens happen with no table mutex held.** `bm_open_impl` and the btree writer path
  open and map the file under it today. Move both out; the lookup in `slottab_admit`
  replaces the protection. Load the publish generation before the open, as today.
- **Keyfile.** The in-flight slot stays held through the open and admission, which
  no longer wait on entry locks. The nonblocking try keeps its internal `EBUSY`: it
  tells an ordered walk to release its index files and fetch normally, and never
  reaches a client.
- **Segment.** Remove `must_cache` from `segcache_acquire`, its callers and tests.
  Delete both private-mapping returns and the recursion. With no cache: read-only
  opens (`create == 0 && writer == 0`) keep the private mapping, others fail with
  `ENODEV`. Callers that modify bytes or sync through a handle
  (`bulk_seg_apply_flags`, `bulk_seg_sync_one_group`, `slotcask_tombstone_mark`,
  `seg_write_flag_durable`, `varlen_compact_copy`,
  `varlen_compact_retire_copies`, both bulk staging functions) release and fail with
  `ENODEV` if `h.slot < 0`; delete their `slot < 0` branches, including the direct
  range sync in `bulk_seg_apply_flags` and its `must_cache=0 on purpose` comment.
  The `sh.slot >= 0 || sh.fd >= 0` release checks stay.
- **Bitmap.** `bm_cache_drop_slot` gets the `CacheDropReason` the other caches have.
  `CACHE_DROP_DISCARD` skips the save and the fault hook. Use it only for an entry
  checked under its write lock to name a replaced file (the hit path and
  `bm_after_rename`); today such an entry is saved, and a failure marks the healthy new
  file damaged. Every other caller, including the temp-file drop before a rename, keeps
  saving. If an eviction save fails, first check whether the path now names another
  file; if so, discard without the fault hook. A stale entry on the hit path is retired
  with the blocking discard after re-checking that it is still that path and still
  stale, then retry. This waits for the wanted path itself, so
  the path order covers it. `bm_after_rename` stays non-blocking. The writer's
  blocking wait on an eviction candidate is deleted. `bm_open_private` stays, for
  full-reindex temporaries only. Errors from locking the wanted entry itself
  (`EDEADLK`) still fail the open.
- **Btree.** `bt_cache_evict_slot` follows the `try_evict` steps and disposes its own
  mapping, so the out-parameters for it go away and none can leak. `slot == -1` is returned only
  when `bt_cache` is NULL. `bt_extract_all`, which runs after the commit marker,
  needs no special case: admission never waits.

**Bitmap cache size.** Add `int shard_caches_init(void)` in `config.c`, called in place
of the init calls in `server.c` startup, `embedded.c` and `test_reset_caches`:
`bt_cache_init(g_btcache_cap)`, `bm_cache_init(g_fcache_cap)`,
`slotcask_init(g_fcache_cap, g_fcache_cap)`; -1 with errno after freeing what it built.
One function, so the three places cannot differ. A repeated call returns 0 and changes
nothing, as the init functions do today (the server makes one after
`shard_db_open_internal` already did). `g_btcache_cap` stays
`FCACHE_MAX / 4` and is now only the btree's. In the `RLIMIT_NOFILE` block of
`server.c`: `needed = 3 * FCACHE_MAX + FCACHE_MAX / 4 + 64` (13,376 by default); rewrite
its two comments and the one above `bm_cache_init`.

Test `test-cache-normal-sizes` (written first): after `shard_caches_init`, test
accessors report normal sizes `FCACHE_MAX` for keyfile, segment and bitmap and a quarter
for btree; the same after an embedded open, for 4096 and 8192. With 1,100 idle bitmaps
opened at the default, all stay cached. Before: bitmap is 1,024. Put the floor formula
in a small function and test its value for all four allowed sizes.

#### Task 8: running out of handles or maps

- `cache_shed_any()` in `slottab.c`: go through the four caches; for each that exists
  take its mutex, `slottab_evict` one entry (`floor` 0), release. Return 1 after the
  first success, 0 if nothing in any cache could be closed. Called with **no table
  mutex held**; the caller may hold entry locks, because eviction only tries them.
- `open_shed(path, flags, mode)` and `mmap_shed(...)`: call the system function; on
  `EMFILE`, `ENFILE` or `ENOMEM` call `cache_shed_any` and retry; when it returns 0,
  fail with the original errno. Each retry closes one file, so the loop ends.
- Use them for every open and map in `slotcask.c`, `btree.c`, `bitmap.c`,
  `durability.c` and `durability_epoch.c`, not only the four cache opens. In particular
  `kf_open_file`, `seg_open_file`, `seg_create_open`, `bt_open_file_ex`,
  `bt_create_shard_file`, `bt_grow`, `bm_file_open_mmap`, `bm_write_initial`, the bitmap
  growth and publish temporaries, the keyfile `.new`, `.bmfix` and KFM2 markers,
  directory syncs and the epoch syncs. Confirm by reading that none runs under a table
  mutex. Exempt: shutdown and test-only opens.

Tests: `test-cache-fd-limit`, per cache: fill it with 10 idle files, lower
`RLIMIT_NOFILE` so none is left, open an 11th: succeeds. Cross-cache, for each cache:
only another cache holds idle files; the open still succeeds. With every cached file
held: fails with `EMFILE`, and succeeds after one release. Also creating a btree shard,
a bitmap, a keyfile `.new` by growth and a marker under the same limit.

#### Task 9: replaced btree files

- `bt_entry_stale(fd, path)`: 1 if the inode differs or `stat` gives `ENOENT`, 0 if
  the same, -1 on another error. Not `durability_same_open_inode`, which reports
  every `stat` error as different and could detach a live file.
- `bt_cache_retire_stale(path)` replaces `btree_cache_invalidate_nowait` in
  `bt_after_rename` and the hit path. Under the mutex: probe, re-check staleness on
  the entry found; if stale: `pathidx_detach`, `last_access = 0`,
  `used = BT_CACHE_ORPHAN`. Release the mutex, then try to reclaim.
- `ORPHAN` entries are not in the index, name a replaced file, still count in
  `bt_cache_count`, and are never given to a new opener.
- `bt_reclaim_orphan(slot)`: under the mutex, if still `ORPHAN`, a non-blocking
  `bt_cache_evict_slot`.
- `bt_cache_evict_slot` accepts `ORPHAN`: no flush, and `pathidx_free_slot` instead
  of `pathidx_remove`. It re-reads `used` after taking the entry lock and chooses
  from that value; an `ORPHAN` is evicted whatever its path. Skipping the flush is
  crash-safe: writers of a path hold `bt_mutation_lock`, the replacement was fsynced
  before the rename, and `btree_sync_path_raw` syncs the current file regardless of
  the dirty flag. The LRU scan considers every non-empty slot.
- `bt_entry_unlock(slot)`: unlock, then reclaim if `ORPHAN`. Use it at every entry
  unlock in `bt_acquire_impl` and `bt_release`; a missed site leaks an entry that
  keeps a deleted file's disk blocks.
- Hit path when stale: `bt_entry_unlock`, retire, `goto retry_bt_acquire`; if
  staleness cannot be determined, return -1 with its errno. Delete the
  `bt_open_file_ex` call there.

#### Task 10: one thread never locks a file it already holds

- **Ordered walk** (`btree_walk_ordered_ranges`). An ordered `IN` query opens one
  iterator per value per shard, so one thread read-locks a file several times; a
  writer queued in between makes both wait forever. Add `int file_idx` in
  `[0, range_count)` to `BtOrderedRangeSpec`, equal if and only if the path is
  equal. **Every open pass, the first and each reopen after a release, locks files in
  ascending `file_idx`.** Today a reopen skips finished cursors, so the order changes:
  with cursors P, Q, P and the first finished, it locks Q before P, and two walks with
  waiting writers can then block each other. Two steps per pass:
  1. For each `file_idx` in ascending order that has an unfinished cursor: open that
     file's first unfinished cursor. It owns the handle.
  2. Open the remaining unfinished cursors, borrowing that handle.
  A file absent in step 1 is absent for the whole pass: its other cursors are empty
  too and do not open it again. Then fill the heap in cursor order as today. A borrower
  does not release the handle; all iterators close together. Callers number files so
  that ascending `file_idx` is the order every other holder of several index files
  uses (ascending shard). On
  borrow, `strcmp` the paths and fail with `EINVAL` on a mismatch. Set it in
  `btree_idx_walk_ordered` (the shard), `find_via_composite_prefix` (the shard, not
  the value loop counter), all six two-file arrays in
  `test_ordered_walk_ordered_ranges.c`, and `test_btheal_verify.c` (0).
- **Bulk staging** (`bulk_phase3_stage_pending`) calls `pool_split_leftover`, which
  acquires a segment while the loop may still hold another, or the same one. The
  leftover is always in the file of the reused slot. So remember its offset and length,
  let the loop acquire the target file as usual, zero the leftover through that handle
  before writing the record, then `pool_push_free_cap` it; the fallback staging already
  works this way. If the acquire fails, return the whole slot to the pool. This has no
  second acquire and cannot fail on its own. Delete `pool_split_leftover`; it has no
  other caller.

#### Task 11: lock-rule check in test builds

`#ifdef TEST_BUILD`, a thread-local list of held entries (cache, slot, path), updated
at acquire and release in all four caches. Before a **blocking** acquire, log both
paths and `abort()` if this thread:
- already holds the same path in the same cache;
- wants a keyfile while holding a keyfile, segment, btree or bitmap entry;
- wants a segment while holding a segment;
- wants a bitmap that does not come after every bitmap it holds, in
  `bm_field_lock_cmp` order of `<field>/NNN.bm`;
- wants an index file while holding one of the same field with an equal or higher
  shard number.

Non-blocking tries are exempt. Add a setter for tests that break the rules on
purpose (for example several keyfiles held by one thread). If an existing test or
product path trips it, that is a finding: write `PLAN_NOTES.md` and halt, do not
loosen the check.

2027-01-02 additions. No product path is exempt: Tasks H1-H5 remove every trip.
New rules, same abort:
- `parallel_for` or `parallel_for_io` is about to queue work (the pooled branch,
  not the inline one) while this thread holds any cache entry;
- a shared pool is about to queue work while `t_writer_gates_held > 0`;
- a lock-holder pool worker (Task H1) wants a keyfile or a writer gate.
`parallel_for_locked` and `parallel_io_start` / `parallel_io_finish` are exempt.
Deliberate holders call `lockrule_test_enable(0)`:
`test_bitmap_cache_lock_errors.c`, `run_bt_bulk_reindex_child` in
`test_bt_cache_writer_starvation.c`, `run_bitmap_holder_child` in
`test_durability_sync_cache_paths.c`, and `test_cache_admission.c` (already does).
Any other trip after H1-H5: write `PLAN_NOTES.md` and halt. The check does not see
object locks, writer gates, mutexes or try-locks.

#### Task 12: PR 2 tests (written first; same child setup, fresh cache each)

- `test-cache-full-grows-kf` / `-seg` / `-bm` / `-bt`: one thread holds 40 files (32
  slots). Every open succeeds with `slot >= 0` and one entry per path. Release all,
  open and release 64 others: the count is back to 16 or less. Before: `EBUSY`
  (kf, bm) or an unlocked handle (seg, bt).
- `test-cache-writer-ignores-others-kf` / `-bm` / `-bt`: another thread holds 16
  files; a writer on a 17th completes while they are still held. Before: blocks.
- `test-cache-bm-two-windows`: two threads each hold 8 bitmap writers, meet at a
  barrier, then each opens one more. Both finish. Before: watchdog.
- `test-cache-bm-flush-failure-elsewhere`: 15 held, one idle dirty entry whose save
  is made to fail; a reader on a 17th file succeeds and the dirty entry remains.
- `test-cache-bm-replaced-held`: a holder keeps the old file, the file is replaced,
  a reader starts and is not done after 200 ms; on release it gets the new content.
- `test-cache-bt-full-stays-locked`: hold 17 others, then F. A writer on F is not
  done after 200 ms; releasing only F lets it finish while the 17 are held.
- `test-cache-bt-replaced-file` (below capacity): hold reader 1, `btree_bulk_build`
  the same path, hold reader 2, start a writer, release reader 1: writer still
  blocked; release reader 2: it finishes and one entry remains. Without reader 2,
  the writer finishes while reader 1 is still held.
- `test-btree-ordered-walk-same-file`: ranges on P, Q, P. Hold Q with a writer
  queued, start the walk (it blocks on Q holding P), queue a writer on P, release Q.
  Order the steps with `btree_test_reader_pending_count()` and
  `btree_test_writer_pending_count()`. Before: hangs (glibc only, so no pre-fix
  proof on macOS).
- `test-btree-ordered-walk-reopen-order`: cursors P, Q, P where the first P range ends
  early; release inside the callback after it ended. A test trace of acquires shows P
  before Q in every pass, and all remaining rows are delivered. Before: Q first.
- `test-cache-evict-past-busy-kf` / `-seg` / `-bm` / `-bt`: hold 20 files, then open and
  release one more, newer than all held. Opening another closes that idle one and the
  count does not grow. Before (an eight-candidate list): it grows.
- `test-cache-slow-save`: pause the save of an idle dirty file through a test hook;
  opens of other files complete meanwhile; an open of the file being saved completes
  after the save, with its content.
- `test-cache-bm-replaced-flush`: a dirty cached bitmap is replaced and its save is made
  to fail; the next open returns the new file and no heal marker exists. Before: fails
  and writes one.
- `test-bulk-stage-split-leftover`: with Task 11's check active, a bulk upsert that
  reuses a larger freed slot after staging into the same segment; the leftover is
  zeroed and reusable. Before: aborts.

#### Task 13: existing tests whose expected result changes

These assert the old rule. Change them to assert the new one; delete no scenario
without an equivalent.
- `test_durability_sync_cache_paths.c`: "writer remains blocked" and "reader reports
  `EBUSY`" with every slot held become: both succeed with a cached handle while the
  slots are held. "Writer returns after every dirty victim fails sync" (-1, `EIO`)
  becomes: it succeeds and all failed entries stay. The cache-disabled segment case drops the argument, keeps `ENODEV`.
- `test_bitmap_open_failures.c`: the 17th open succeeds, cached; the stale-busy case
  becomes `test-cache-bm-replaced-held`.
- `test_bitmap_cache_lock_errors.c`: scenarios built on the writer's blocking wait
  for a candidate (`combined-wait-*`, `wait-edeadlk-only`, `busy-then-wait`) become:
  the open succeeds without entering `BM_TEST_LOCK_DROP_WAIT`. `drop-try-einval-self`
  succeeds. `fill-repeat-bounded` must still end without a handle when the injected
  error repeats; an injected mismatch retries until the injection stops.
- `test_cache_identity_epoch.c`, `test_segcache_staleness.c`: signature only.
- `test-bt-cache-writer-starvation` must stay green unchanged.

#### Task 14: docs

- PR 1 documents its own part in the same PR (`storage-model.md`, `error-codes.md`):
  a failed keyfile or segment sync refuses later writes to that file until restart;
  the log line; reboot after a disk sync error. The rest is PR 2's:
- `docs/concepts/concurrency.md`: one entry per file; the rule; replace "Returned
  lock errors in the bitmap cache" and "Cached-only bitmap handles" where they
  describe the candidate wait, the retry limit and `EBUSY`; one segment per thread,
  including that `slotcask_open` takes an empty stream's first segment exclusively
  while it creates it.
- `docs/concepts/storage-model.md`, `docs/getting-started/configuration.md`,
  `docs/operations/tuning.md`: `FCACHE_MAX` is the normal size and may be exceeded
  while files are in use; note file-handle and `vm.max_map_count` limits.
- Bitmap cache size. Every text that gives the bitmap cache a quarter, or the old
  file-handle figure: `docs/reference/limits.md` ("Indexes per object" and the
  `FCACHE_MAX` row), `docs/getting-started/configuration.md` (`FCACHE_MAX` row),
  `docs/getting-started/embedded-mode.md` (sample comment), `docs/operations/tuning.md`
  (`FCACHE_MAX` section, "doubles both caches"), `docs/operations/benchmarks.md` (8,256)
  and the comments in `db.env` and the `build.sh` template. Statements about
  `BT_CACHE_MAX` and `bt_cache` stay. `docs/operations/deployment.md`: `LimitNOFILE=65536`
  still suffices; add the `vm.max_map_count` note for `FCACHE_MAX=16384`.
- Stale comments: the publication contracts in `btree.c` and `bitmap.c`, the headers
  of `bt_cache_probe` and `bt_acquire_impl`, "serve them uncached" in
  `kfcache_acquire_ex`, and the one in `test_bt_cache_writer_starvation.c`.

#### Added 2027-01-02: tasks H1-H5 (do these before finishing Tasks 11-14)

Order: H1, H2, H3, H4, H5, then the three missing Task 10 tests, Task 11, Task 12,
Task 14. Each H task writes its test first and shows it failing without the fix.
Hang tests run the scenario in a child with a 30 s bound, as the Task 12 child
setup does.

##### Task H1: lock-holder pool (`src/db/parallel.c`)
- New `parallel_for_locked(fn, args, n, stride)`: same contract and same inline
  conditions as `parallel_for` (`n == 1`, pool not running, caller already a pool
  worker, inline depth > 0), but queues to a third bounded queue with its own
  workers, as many as the IO pool has (so segment syncs keep today's
  parallelism). Workers set `g_db` and
  `t_in_pool_worker` exactly as `pool_worker` does. Init and shutdown inside
  `parallel_pool_init` / `parallel_pool_shutdown`, so no caller changes.
- A full queue: the submitter runs the remaining tasks itself with
  `t_in_pool_worker` set, restoring its old value after (never waits for space
  while holding locks).
- Invariant: a task given to this pool takes only segment, btree and bitmap
  locks, never a keyfile, writer gate or object lock, and never waits on a pool.
  `parallel_io_start` / `parallel_io_finish` stay as they are (the submitter can
  take the job back).
- Use it at every submit that can happen while the submitter holds a keyfile
  lock or writer gate: the four `parallel_for(update_idx_fn, …)` calls in
  `storage.c`; `idx_sync_thread_fn`, `path_sync_thread_fn` and `index_thread_fn`
  in `index.c`; `bulk_seg_sync_group_worker` in `slotcask.c`. Before editing,
  confirm each task body against the invariant; one that does not meet it, or a
  further lock-holding submit found by the new Task 11 rule, is a `PLAN_NOTES.md`
  halt.
- Tests. Order matters: the writer first takes the keyfile write lock and pauses
  at the existing `SHARD_TEST_PHASE_A` / `"win-A"` point
  (`bulk_commit_single_overlapped`, `bulk_activate_new_payloads_locked`), then
  every pool worker blocks reading that keyfile, then the writer is released.
  `test-lockpool-cpu-busy`: CPU pool, an update of an object with 2+ indexes.
  `test-lockpool-io-busy`: IO pool, a bulk write to one keyfile shard that
  touches at least two segment files, so the request thread submits. Both hang
  before.

##### Task H2: empty values on the chunked path (`src/db/query.c`)
- `chunked_stream_dispatch`: remove the `len1 == 0` / `len2 == 0` early returns.
  `chunk_walk_fanout` already treats a non-null zero-length bound as the empty
  value and NULL as unbounded. For `OP_EQUAL` with `len1 == 0` pass the empty
  value as both bounds, inclusive, not the `0xff` upper bound.
- The same for the starts-with and both LIKE branches (prefix and complete
  literal: empty value as both bounds for a complete literal) that return 0 on an
  empty value, including non-varchar fields if they reach it.
- `btree_idx_full_leaf_scan_o_direct`: on `malloc` failure set `errno = ENOMEM`
  and return -1; delete the `btree_idx_range` fallback.
- `find_via_composite_key` and `idx_find_streaming`: their `sdb == NULL` paths
  return an error.
- A literal that cannot be the field's type also has length 0 and now walks the
  index; the record re-check rejects every row. Left so: correct, and only for
  such literals.
- Tests: `test-find-empty-value-hang` (`s = ""` and `s >= ""` on an indexed
  varchar with concurrent updates finishes; hangs before);
  `test-find-empty-value-results` (every operator the dispatcher handles, with
  `""`, equals the same query on an unindexed copy, including NULL and empty
  rows); a new one-shot `TEST_BUILD` allocation-failure hook in
  `btree_idx_full_leaf_scan_o_direct` makes it return an error.

##### Task H3: joins (`src/db/query_find.c`, `slotcask.c`, `query.c`)
- New `int slotcask_kf_shard_live_hashes(db, shard, uint8_t (**hashes)[16],
  size_t *n)`: under one keyfile read lock take
  `collect_live_kf_addresses_locked`, sort with `kf_live_addr_cmp` (segment
  order, as today's scan reads), copy the hashes; release; caller frees.
- New `scan_shards_v2_join(SlotcaskDb *db, scan_callback cb, void *ctx)`, same
  fan-out, `g_out`, stop and error contract as `scan_shards_v2_o_direct`. Per
  shard: take the hashes; for each chunk call `slotcask_kf_shard_fetch_checked`
  with a callback that only appends hash, flags, key and value to a per-worker
  buffer; after it returns, with no lock held, call `cb` for each buffered row in
  the same block shape `v2_scan_wrap_cb` builds; a nonzero return stops the scan.
  Fetch errors, including `EILSEQ`/`EUCLEAN`, fail the request. Check the stop
  flag between chunks.
- Chunk size: `clamp(g_query_buffer_max_bytes / (8 * workers * db->slot_size), 1,
  1024)`, where `workers = min(num_shards, IO pool size)`. Buffers therefore stay
  within an eighth of the budget (one row per worker at minimum) with no
  cross-worker waiting. It uses the declared `slot_size`, so wide varchar
  schemas get small chunks: correct, slower.
- `cmd_find_do_impl`: at both full-scan sites (`find_full_scan` and the
  `record_fallback` scan), when `njoins > 0` get `sdb` first and use
  `scan_shards_v2_join` whatever the limit or order, replacing both the streaming
  and non-streaming (`scan_dispatch`) branches. If `sdb` is NULL set
  `predicate_error` to errno or `EIO`. `adv_search_cb` is unchanged.
- Tests: `test-join-self-hang` (self-join by full scan with concurrent updates;
  hangs before); `test-join-opposite-hang` (A→B and B→A with writers on both);
  `test-join-scan-results` (inner and left; JSON, rows and CSV; offset and limit;
  same rows as the indexed-primary join; a budget small enough for chunk 1; a
  record updated between chunks appears once, using a new `TEST_BUILD` hook after
  each chunk's fetch returns). Compare row contents, not only counts.

##### Task H4: rebuild releases its locks to write out (`slotcask.c`, `query_find.c`)
- New `int slotcask_walk_live_paced(db, cb, flush, ctx)`, used only by
  `rebuild_object_v2`. `cb` returns 0 (go on), 1 (stop) or 2 (write out first).
  On 2 the walker releases the segment and keyfile handles, calls `flush(ctx)`,
  reacquires both, re-reads the map pointers and capacity, and continues at the
  next saved address. A nonzero `flush` or a failed reacquire stops the walk with
  an error. A segment that cannot be opened is also an error (not `continue`).
  On release reset the held stream/file ids and restore `madvise`; reapply it
  after reacquire. The malloc-failure fallback loop does the same by slot index.
  Other walkers are unchanged.
- `rebuild_object_v2` checks the paced walk's return (today it ignores
  `slotcask_walk_live`'s) and sets `walk_ctx.error` to the errno.
- `rebuild_batch_add` has two write-out sites: `rebuild_batch_flush_all` before
  queuing a row that would pass `REBUILD_BATCH_TOTAL_BYTES`, and
  `rebuild_batch_flush_shard` after queuing. Change both: always queue the row
  first, record in `V2RebuildCtx` what is pending (one shard, or all when the
  total is passed; it may overshoot by one row) and return 2. `flush` runs the
  matching function. In `v2_rebuild_walk_cb` and `packed_rebuild_walk` only a
  negative return is an error; on 0 or 2 free the temporary record, count the row
  and pass the value through. The final flush after the walk is unchanged.
- The old tree is read-only and the object lock is exclusive, so saved addresses
  stay valid even if the entry was evicted and mapped again.
- Tests: `test-rebuild-paced`: vacuum, reshard, add-field and edit-field with
  enough rows for several write-outs, record-by-record equal afterwards, with the
  Task 11 check on (aborts before); one run that evicts the old keyfile from a
  new `TEST_BUILD` hook between release and reacquire; the fallback branch under a
  new allocation-failure hook for `refs`.

##### Task H5: a moved record is not dropped (`slotcask.c`)
- `kf_reval_fetch_impl`: when `kf_lookup_no_verify_impl` finds the hash live at a
  different `sid`/`fid`/`off`, store that location in the record instead of setting
  `sid = 0xFF`. Drop only when the hash is gone or not live. The lock is held from
  the lookup to the copy, so the new location is valid. Update the comment above
  the function.
- Test `test-find-update-gap`: pause at a new one-shot `TEST_BUILD` hook between
  resolve and fetch, in both `slotcask_bulk_resolve_and_fetch` and
  `slotcask_bulk_resolve_and_fetch_checked`, update a matching record keeping it matching, resume: it is
  returned once. Before: missing. A deleted record stays absent. An existing test
  that asserts the skip is a halt.

### PR 3

#### Task 15: a failed open is an error, not missing data

Found by reading, not reproduced. First write the failing tests: inject an open
failure (`EMFILE`) per cache through a `TEST_BUILD` one-shot hook in `kf_open_file`
and `seg_open_file`, and confirm each site. `ENOENT` for a file never written stays
"empty". If a site turns out to be handled, record it in `PLAN_NOTES.md` and skip it.

| Site | Today | Change |
|---|---|---|
| `slotcask_walk_one_shard_slots_locked` | skips records whose segment cannot be opened; `bm_shard_walk_worker` then publishes a bitmap missing them | return -1 with errno; the rebuild fails and keeps the old file |
| `walk_one_shard_inner` (batched and fallback loops) | skips those records | return -1; check every caller handles it |
| `slotcask_lookup_scan_kf` | record reported as not found | return -1 |
| `bitmap_emit_for_shard`, `bitmap_emit_generic_for_shard` | a keyfile that cannot be opened counts as an empty shard | -1 unless `ENOENT` |

Leave as is: `slotcask_pool_rebuild_worker` and `bulk_reclaim_old_payloads_locked`
(only reusable space is lost until a vacuum), the trigram size estimate, and
`slotcask_count_live`, which only tests call.

Widened on 2027-01-02 after the Opus review (approved). The four sites were not where
most failures hid: the batched resolve and fetch skipped a keyfile it could not open,
and callers ignored its -1, so count, find, join, aggregate and bulk by criteria
returned short answers. So:

- Resolve and fetch always report a keyfile open failure; every caller puts it in the
  request's error. `read_record_ref_try` returns -1 on a failure, and the other
  fallbacks use `read_record_ref_status`.
- The slot walk used by bitmap rebuild skips a segment that is gone or shorter than a
  segment (`SEG_RECORDS_LOST`), decided by `stat`, so a lost file cannot refuse
  startup. Every other failure fails the walk.
- A checked lookup (`get`) reports a missing or short file as a storage error, not
  "Not found".
- `walk_one_shard_inner` is reached only from tests (`slotcask_walk_live`,
  `slotcask_walk_one_shard`); changed anyway.

### PR 4

#### Task 16: a crash while a file is being created

**a. Creating a keyfile.** New `kf_create_file(path, slots, sync_dir)` in `slotcask.c`,
the only place that creates one:

1. `slots == 0`: `EINVAL` (marker replay passes 0 and must never create).
2. Open `<NNN>.kf.new.<pid>.<n>` in the same directory with `O_CREAT|O_EXCL`; `n` from a
   process-wide counter. It cannot collide with the growth file `<NNN>.kf.new`.
3. `kf_alloc_file`, then `pwrite` the whole header (version, zero counters, magic),
   `shard_fsync`, close. Any failure: unlink the temporary, return the first errno.
4. Publish without replacing: `link` + unlink, or `bt_rename_noreplace` where links are
   not supported (make it non-static), as `bt_create_shard_file` does. `EEXIST`: another
   creator won; unlink the temporary and use the winner's file.
   Return whether this call published.
5. `fsync_dir` when `sync_dir`, also after `EEXIST`: the winner may not have synced yet.
6. Directory sync failed: return the error, and put the path on the existing
   `kf_dirsync_pending_add` list. The object's open fails now; if a later open finds the
   complete file, every commit to it must first get a successful directory sync
   (`kf_dirsync_pending_settle`, already called by `kfcache_sync_ranges_locked`, which
   single and bulk commits share). That failure is the directory's: it fails the commit
   but does not set the keyfile's `sync_failed`. Do **not** unlink the published file:
   another thread may have opened it, and its commits would go to a deleted file. The
   list is lost on restart, which the reboot rule (#16) covers.
   Keep one entry per keyfile. One per directory would also refuse commits to the
   object's other keyfiles, and would change growth, which shares the list. Cost: the
   list holds 64. Creating more than that while the directory sync fails overflows it,
   and then, as today, every keyfile sync in the process also syncs its directory until
   restart. Slower, never wrong.

**`kf_open_file` never creates**, for readers and writers alike: `ENOENT` is an error. Only
step b calls `kf_create_file`. Otherwise a keyfile deleted while the server runs, or
missing when `marker_recovery_sweep_object` opens it, would come back empty and skip the
evidence check. It also no longer sizes or stamps anything. A zero-length file or a missing magic returns
`EILSEQ` at once, without touching the file; the 100-step wait for the magic goes, since
no unfinished file has the real name. `KF_BAD_SIZE` is unchanged. A failed `mmap` now
leaves a valid empty keyfile. Move `g_kf_open_create_test_hold_ms` to between steps 3
and 4.

**b. Blank or missing keyfiles.** New step in `slotcask_open`, before the
`slotcask_open_kf_worker` loop; it makes `data/kf` itself if absent. This covers every path that opens an object: registry,
create-object, truncate, add/edit/remove field, vacuum and reshard (fresh tree and staged
old tree), restore and startup.

1. For each shard: `ENOENT` is *missing*. Size 0 is *blank*. A valid magic is fine, and
   costs one small read. Size `24 + n*24` with no magic: read the file; all zero is
   *blank*, any other byte is damage. Damage, a bad size or a read error is left for the
   open to refuse as today. Never repaired.
2. No missing or blank shard: done. Otherwise collect evidence once for all of them:
   - `marker_refs_scan` (no cleanup): a marker naming the shard is evidence. If the scan
     itself fails, fail the open with its errno and change nothing.
   - List `data/streams` and walk **every** stream directory found there, not only the
     `num_streams` of the schema: a hand-edited stream count must not hide records. A
     directory that cannot be listed is evidence for every candidate. Walk every segment
     read-only, stepping as `recover_one_stream` does
     (`seg_scan_varlen_struct_ok`, `seg_scan_varlen_hash_ok`, `seg_resync_graves_wide`).
     Every hash-valid record, **whatever its flag**, is evidence for the shard its hash
     routes to, using the routing function writes use. Flag 0 counts because activation
     is not synced separately, so an acknowledged record may read as 0 after a power cut;
     confirm by reading.
   - A zero-length segment holds nothing. Any other short segment, an I/O error, or bytes
     the walk cannot step over is evidence for **every** candidate.
   Judge all shards before changing any: if one is refused (step 4), change nothing.
3. No evidence: missing: `kf_create_file`. Blank: the same steps 2 and 3, then `rename`
   over the blank file. Keep the blank file's own slot count when its size is non-zero, so
   existing bitmaps still match; else the default. Log one WARN for a blank file.
4. Evidence: look at the file again first. It may have become valid, because
   create-object and a first request can open the same new object at once. Still blank or
   missing: log `KF_LOST path=... : keyfile is missing or blank but segments hold records
   for it; restore from a backup`, fail the open with `EUCLEAN`, change nothing.
5. Do the repair (the second look and the `rename`) under one process-wide mutex. Create
   missing files with `parallel_for_io` and `sync_dir = 0`, then one `fsync_dir` of
   `data/kf` before the open workers run, if any file was created, adopted or replaced.
   If it fails: as a.6, for each of those files.

**Startup with a marker.** `marker_recovery_sweep_object` opens the keyfile without going
through `slotcask_open`. When that open fails with `ENOENT` or `EILSEQ`, log `KF_LOST`
with the keyfile's path and "named by a commit marker", keep the marker, and return -1;
startup is refused. Today a missing one is created with zero slots.

Leftover `*.kf.new.<pid>.<n>` files: removed per object at the start of
`shard_db_recover_before_stamp`, before anything is served. **Not** in `slotcask_open`,
where they could belong to another thread creating the same object. Scans of `data/kf`
either match exact names or ignore unknown ones (`marker_refs_scan`; shard-stats matches
the `.kf` ending); confirm by reading.

**c. Segment.** `seg_create_open` is unchanged. In `slotcask_open`, before
`recover_streams`: if the highest-numbered segment of a stream has size 0, look through
all keyfile shards for an entry (live or deleted) naming that stream and file. None:
complete it with `seg_create_open`. Any: log `SEG_LOST`, fail with `EUCLEAN`, change
nothing. Any other short size is refused as today; make `seg_open_file` set `EUCLEAN`
there instead of leaving errno as it was. A pending marker naming a completed segment must
still fail closed in replay, because its record is not there; the test checks it. If it
does not, halt.

**d. Bitmap.** `bm_write_initial` syncs the parent directory after its `rename`. If that
fails: unlink the file, **then** advance `g_bm_publish_generation`, and return the error.
The next attempt creates and syncs the file again instead of finding it and skipping the
sync. If the unlink fails too, report it with `bm_fault` and the existing heal hook, as a
failed save does.

Why unlinking is safe:
- *Other creators:* none at the same time. Traced in the code:

  | Creator | Lock held |
  |---|---|
  | `bitmap_update`, through `update_idx_fn`: `v2_insert_apply_commit`, `apply_index_diff` (update, and marker replay), `v2_delete_apply_commit`, `v2_bulk_del_apply_window` | that keyfile's write lock, held by the commit, bulk finalize, marker gate or startup sweep around the hook; pool workers run while the holder waits |
  | `bitmap_open_shard`: `bitmap_prepare_set_add`, `bitmap_prepare_window_preopen` and its reopen | the same lock, held around planning and apply |
  | `create_bm_worker` | the exclusive object lock, taken for `create-object` |

  The other `update_idx_fn` calls (`v2_insert_apply_commit`'s second, and
  `v2_bulk_ins_apply_window`) pass trigram work only.
- *The file:* it is new and empty, so no bit is lost.
- *Readers* never create, but one may have opened the file before the unlink. It sees an
  empty bitmap, as it would have a moment earlier. The danger is its cache entry: since
  Task 7 a reader opens before it installs, so it can install the deleted file **after**
  the next creator dropped old entries and made a new one. A later writer would then set
  bits in the deleted file. The cache's identity check compares files only when the
  generation has moved, and `bm_write_initial` does not move it today. Advancing it after
  the unlink makes the next open compare, drop the stale entry and open the new file.

Skip the directory sync for rebuild temporaries, which are synced and renamed later: give
`bm_write_initial` a `sync_dir` argument, 0 from `bm_open_private` and from a new
`bm_open_temp` (`bm_open` with that one difference) used by `bm_shard_walk_worker`.

**Btree and trigram:** `bt_create_shard_file` already writes, syncs, links and syncs the
directory. No change.

Tests, each written first. "Before" is the result on the base code.

| Test | Steps | Before | After |
|---|---|---|---|
| `test-kf-create-crash` | child process creates an object and is killed by `SIGKILL` inside the hold hook; reopen, insert, read | `EILSEQ` | works, temporary file gone after recovery |
| `test-kf-blank-unused` | no records; shard file (i) zero-length, (ii) full size all zero, (iii) missing | (i), (ii) `EILSEQ` | opens, empty, own size kept in (ii) |
| `test-kf-blank-with-data` | records committed in that shard, clean close, then the file (i) zeroed, (ii) cut to zero length, (iii) deleted; then with only a deleted record, only a flag-0 record, only a marker | (iii) opens empty and the records are gone | every case refused with `EUCLEAN`, file unchanged byte for byte; putting the original file back restores every record |
| `test-kf-missing-while-running` | object open with records; drop the cached entry, delete the keyfile; insert and read a key of that shard | insert succeeds into a new empty keyfile | both fail; no file is created; putting it back restores every record |
| `test-kf-lost-at-startup` | a retained marker; its keyfile (i) deleted, (ii) zeroed; run `shard_db_recover_before_stamp` | (i) a 24-byte file is created, (ii) fails without naming the file | -1, `KF_LOST` with the path logged, marker and files unchanged |
| `test-kf-blank-evidence-scope` | blank keyfile whose only record is in a stream directory above the schema's count; separately, a `*_marker.dat` with a bad name | refused (`EILSEQ`) | still refused; nothing changed |
| `test-kf-dirsync-failure` | directory sync fails on creation, also when another creator won | not synced at all | open fails; the next open works; its first commit syncs the directory, and fails while that fails |
| `test-kf-damaged-header` | one non-zero byte anywhere; a size that is not `24 + n*24`; an empty object too | refused | still refused, unchanged |
| `test-kf-blank-bad-segment` | blank keyfile, and a segment with unreadable bytes or a short size | refused | refused |
| `test-kf-blank-other-shard` | blank shard without records, other shards full | `EILSEQ` | opens; the other shards' records all readable |
| `test-kf-create-failure` | allocation, header write, sync and publish each fail once (hooks); also `mmap` fails with `EIO` on a new keyfile | after the `mmap` failure: `EILSEQ` | no temporary left; the next open works |
| `test-seg-zero-length` | last segment zero-length: unreferenced; referenced by an entry; named by a marker | object does not open | opens and accepts writes; refused; fails closed |
| `test-bm-create-dirsync` | hook fails the directory sync once | success reported | creation fails, no file left; the next write creates and syncs it |
| `test-bm-create-dirsync-reader` | a reader is held (hook) between opening the new file and installing it; the directory sync fails and the file is removed; another write creates it again; release the reader; write and query | with the unlink but without the generation step: the second write's bits are missing | every record found |
| `test-bm-temp-no-dirsync` | full and per-shard bitmap rebuild with the creation directory sync set to fail | passes (no such sync) | still passes: temporaries do not use it |

Existing tests: `test-kf-alloc-cleanup` must stay green unchanged.
These tests create keyfiles by calling `kfcache_acquire(..., writer = 1)` on a path that
does not exist, and must first call a new `slotcask_test_kf_create(path, slots)` (a
wrapper of `kf_create_file`); their assertions stay: `test_cache_identity_epoch.c`,
`test_durability_sync_cache_paths.c` (including the blocked writer's file),
`test_durability_sync_failures.c`, `test_kfcache_staleness.c` (also for the file it puts in
place of the renamed one), `test_kfcache_sync_range.c`, and this plan's own tests from
Tasks 5 and 12. `test_kf_open_file_race.c` tested two openers of a half-made file, which
can no longer exist: now two threads call the helper and then acquire, the first held in
the hook; both succeed with zero counters, one file remains, no temporary is left, and
`kf_open_file` ran once. Find any others with
`grep` for `kfcache_acquire(` in `src/test`. Tests that delete, move or zero keyfiles of
an object with records (find them with `grep` for `data/kf/` and `.kf` in `src/test`) may
now see the refusal. Where the test meant "missing means empty", list it in
`PLAN_NOTES.md` and stop for a decision.

Test directories are on tmpfs, where syncs do nothing. So these tests prove the order of
steps, the error handling and survival of a killed process, not of a power cut, and the
suite's run time says nothing about the cost of the extra syncs.

Docs: `storage-model.md` (how keyfiles are created, the evidence rule),
`error-codes.md` (`KF_LOST`, `SEG_LOST`), the crash-safety text in `AGENTS.md`.

### Gates (each PR)
Paste failing output before and passing output after. Full suite. After diff review
and before pushing: ASan+UBSan and TSan, three runs each for PR 1 and PR 2 (shared
state and locks), one for PR 3, three for PR 4 (threads create files in parallel). Changelog under 2027.01.1, including the
`reindex` note, the new `FCACHE_MAX` meaning, the bitmap cache size and file-handle
figure, and that a missing keyfile with records is now an error.

### Reservation evaluated
The alternative: each request reserves every slot it needs, waiting while holding
nothing.

| Path | Count known before the first handle? | Problem |
|---|---|---|
| Point read, guard lookup | yes: 1 keyfile, 1 segment | none |
| Scan or batch fetch | yes, per worker: 1 keyfile, 1 segment, up to 8 bitmaps | workers run on shared pools, so the request must reserve for all of them |
| Ordered walk, group-by merge | after planning: up to 64 btrees per index | the callback also needs a keyfile and a segment while btrees are held; must be included |
| Bulk load | fields known, up to 256 bitmaps per task | tasks x fields can exceed the whole table, so it could never be admitted without splitting the request |
| Index apply, btree merge | roughly | runs after the commit marker, under the keyfile lock and writer gate |
| Keyfile growth | **no** | starts under the keyfile write lock; its bitmaps are found by listing a directory |
| Marker replay, healer | **no** | the marker's contents decide, while the gate and keyfile lock are held |
| Segment rotation | yes: one at a time once Task 10 is in | none |
| Startup | not needed | no competing requests |

For the two "no" rows every write would have to reserve the worst case (up to 256
bitmaps), or wait while holding locks, which is the deadlock again. Avoiding
starvation needs a first-come queue, so one large request would stall small ones. It
adds two shared-counter updates per cache to every request, including cached point
reads, and a missed release would lose capacity until restart. Extra slots cover
every row, cost nothing when the file is cached, and need no fairness rule because
nobody queues.

**Why no cycle comes from the caches.** Admission takes the table mutex and only
*tries* other entries' locks. The remaining blocking waits are for the wanted path,
or (prefix invalidation) for files being removed under the exclusive object lock or
by compaction. So cache waits follow the documented order: object lock, writer gate,
keyfile, then segment, btree or bitmaps in path order; no keyfile wait while holding
any of those.
