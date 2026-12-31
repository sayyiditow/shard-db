# Backup

Three overlapping strategies, each covering a different failure mode. Pick at least two.

## 1. Per-object logical backup

Use the built-in `backup` command.

```bash
./shard-db backup <dir> <object>
```

Or via JSON:

```json
{"mode":"backup","dir":"<dir>","object":"<obj>"}
```

### What it copies

Everything for that object: `data/` (kf + streams), `indexes/`, `metadata/`, `files/` (the stored files written by `put-file`), the object's `tokens.conf`, `fields.conf`, and an `object.json` manifest carrying the splits/max_key/storage_version/streams/auto_key the operator would need to recreate the object from scratch (plus a `"files":1` marker — see Restore below). Since 2026.12.1 the manifest records the object's `auto_key` (`"none"`, `"uuid"` or `"seq(<name>)"`, JSON-escaped); older backups lack the key. A backup is therefore enough to recreate the same object — records, indexes, sequences, stored files and access tokens — in another database later (the object directory must exist there first, and the backup folder goes inside it, as `restore` requires). Destination is a timestamped subdirectory under the object's own `backup/` directory:

```
$DB_ROOT/<dir>/<obj>/backup/20260418_153012/
  object.json          # schema manifest (splits, max_key, storage_version, streams, layout, files, auto_key)
  fields.conf
  tokens.conf          # the object's access tokens (copied 0600)
  data/
    kf/
    streams/
  indexes/
  metadata/
  files/               # put-file store (absent if the object has no stored files)
```

`tokens.conf` holds token secrets in plaintext — the backup copy is created with mode `0600`, but protecting the backup directory itself is the operator's responsibility. Backups accumulate under `<obj>/backup/` with no retention (list them with `ls`, remove old ones with `rm -r`); since 2026.12.1 the `size` mode does not count `<obj>/backup/`. Backup runs under the object's exclusive lock and the copy time now grows with the stored-file volume, so backups of objects holding large stored files take correspondingly longer.

### Known window (files/)

- A backup whose `<backup>/files/` was pruned but whose manifest still carries `"files":1` replaces the live `files/` with nothing: after a forced restore the live `files/` is absent (see the placeholder note under Restore).

### When to use

- Pre-schema-migration checkpoint (before `add-field` / `remove-field` on production data).
- Before a risky `vacuum --splits N` or manual shard edit.
- One-off snapshots of a single object for export.

### Consistency

`backup` holds the object's **exclusive lock for the whole copy** — every request on that object, reads included, waits until the backup finishes, so the copy cannot observe a write, resplit, bitmap-repair marker or `sequence` update in flight. Backup waits for in-flight operations to drain exactly as `vacuum` does and, because the object lock is a default-attribute (reader-preferring on glibc) rwlock, may itself wait a long time under continuous overlapping traffic — quiesce clients on busy objects (requests parked behind the backup occupy their dispatcher workers, as behind `vacuum`). `./shard-db stop` waits for a running backup like it waits for writes. Requests waiting behind the backup are not subject to the per-request `timeout_ms` while queued (same as behind `vacuum`), so clients with short I/O timeouts (shard-cli included) may time out and should retry. An object already flagged bitmap-disabled is copied as-is (flag and markers included) and `restore` re-arms the escape until `reindex`. Backups taken by releases before this change were not fenced — if one was taken on a live object, run `reindex` after restoring it. Filesystem snapshots remain the recommendation for very large or always-busy objects.

### Restore

Use the `restore` mode (shipped 2026.05.1):

```bash
./shard-db query '{
  "mode":"restore",
  "dir":"<dir>",
  "object":"<obj>",
  "from":"20260418_153012",
  "force":true
}'
```

- `from` is the timestamp directory name under `<obj>/backup/`.
- `force:true` is required if the live object isn't empty — without it `restore` refuses to overwrite live data and tells you to pass `force=true` to proceed.
- **Run `reindex <dir> <obj>` after restoring any backup taken before the index fan-out curve change** (see the changelog's Unreleased index fan-out curve note): restore swaps in the backed-up `indexes/` tree without reindexing, so an object at `splits` 16, 64, 128, 256, 512, 1024, 2048 or 4096 comes back with the old file layout even if the whole database was reindexed before the restore. Do not restore a backup taken by this version into an older binary's root; if done, run `reindex` there.
- **Run `reindex <dir> <obj>` after restoring a backup taken before the btree lookup fix** (see the changelog), and after copying an object out of an old filesystem snapshot: its index pages can still miss records that exist.
- **Stored files (`files/`):** a backup carrying the `"files":1` manifest marker replaces the live `files/` directory (with `force`, after the same non-empty refusal as `data/`); a backup taken before files support (no marker) leaves live `files/` untouched.
- **Symlinks are refused.** `restore` copies the backup with a strict copy: a symlink, FIFO or device node anywhere under `data/`, `indexes/`, `metadata/` or `files/` (or a top-level one in their place) fails the restore with `restore refused: backup contains an unsupported entry`, before the live object is touched. Copy backup directories with a tool that keeps real files (`cp -a` of the directory, `rsync -a` of regular files); a copy that turned the files into links used to restore as an empty object.
- `dir` must be a registered tenant dir (`Unknown dir: <dir>` otherwise; since 2026.12.1, like every other mode).
- **Tokens (opt-in since 2026.12.1):** by default restore leaves the object's tokens alone — a token revoked after the backup was taken stays revoked. Pass `"restore_tokens":true` to merge the backup's object tokens: restore then **adds** them to the running daemon immediately (no restart) and rewrites the object's `tokens.conf`. It adds only tokens that are not already present — an existing token is never changed — and never removes any, so with the flag a token revoked after the backup was taken comes back if the backup contains it. Live tokens absent from the backup are kept. The object's `tokens.conf` is rewritten from the in-memory token set, so hand edits made after startup are lost — same as `add-token`. A full token table (`TOKEN_CAP`) makes the merge skip the remaining tokens and log it. This merge runs on the JSON protocol only.
- **Authorization:** `restore` requires an object-admin (`rwx`) token whose scope covers the object on the JSON protocol. The legacy text-wire protocol has no authentication at all (pre-existing), never restores tokens (a text-path restore leaves the object's `tokens.conf` and the running token set untouched — use the JSON `restore` to bring tokens back), and is not covered by that requirement.
- The schema in the backup's `object.json` is reconciled with `schema.conf` and `fields.conf`. If the live versions were deleted (operator wiped metadata), restore recreates them from the backup manifest.
- **How it works (2026.12.1):** restore copies the backup into a staging directory `<obj>/.restore-<pid>-<n>/new/` first (free space about the size of the backup is required), writes a durable `SWAP` marker, renames each live entry (`data/`, `indexes/`, `metadata/`, `files/` when the backup governs it, `fields.conf`) aside into `old/`, and the staged entry in. The **commit point** is the durable removal of the `SWAP` marker after the object, `old/` and `new/` directories are synced. A crash before the commit rolls the object back at the next start; after it the restored data stays (the stage cleanup is best-effort).
- **`fields.conf` travels with the data** in the same swap, so a backup taken before an `add-field` restores the older field set — reads stop showing the dropped field.
- A live-absent `fields.conf`, or a missing `schema.conf` line, is installed only after the commit. If that write fails the reply is `restore committed but <file> could not be installed: …; the backup data is live; re-run restore with force=true` — the restored data is already live and a re-run is idempotent.
- If the `schema.conf` line must be recreated and the backup's `object.json` lacks a valid `storage_version`/`streams`, restore refuses before changing anything (`… lacks a valid storage_version/streams; cannot recreate the schema.conf line; restore refused`).
- **`auto_key` (2026.12.1):** a recreated `schema.conf` line carries the manifest's `auto_key` (it used to be dropped, so a restored auto-key object rendered its binary keys as garbage). The manifest value is validated exactly like `create-object` validates it (including the `max_key` minimum: 16 for uuid, 8 for seq); an invalid or tampered value refuses the restore before anything is staged, even with `force` (`backup manifest has an invalid auto_key (<why>); restore refused`). When the live line exists and its `auto_key` differs from the manifest's, restore refuses even with `force` (`schema mismatch: auto_key live=<x> backup=<y>; restore refused`). Backups without the key skip both checks.
- **After a `truncate`:** since 2026.12.1 `truncate` leaves a valid empty object tree in `data/`, so restoring into a truncated object without `force` is refused with `data/ is not empty (use force=true to overwrite)`; pass `force:true`.
- **Geometry must match, even with `force`:** a backup whose `splits` or `max_key` differs from the live `schema.conf` line (or that has more streams than the live line) is refused with `schema mismatch: …; restore refused`, and nothing is changed. Shards are routed by `hash % splits`, so restored files under another geometry would be unreachable or mis-routed. To restore such a backup: copy `<dir>/<object>/backup/<ts>` out of the object tree first (`drop-object` deletes the whole tree, backups included), `drop-object`, `create-object` with the backup's `splits`/`max_key`, copy the backup back under `<dir>/<object>/backup/`, then restore with `force:true` (the recreated object's `data/` is not empty). A backup taken before an auto-reshard widened the live splits can only be restored that way. `create-object` always uses this host's stream count, so a backup with more streams than the host cannot be restored on it; restore it on a host with at least as many streams. (Breaking since 2026.12.1: `force` used to restore the data and keep the live line.)
- Caches are invalidated post-restore so subsequent reads see the restored state — no daemon restart required.

### Interrupted restores

A restore that loses its process before the commit leaves a staging directory `<obj>/.restore-<pid>-<n>/` behind; the next start (or the next restore of that object) rolls it back automatically. While it exists, `old/<name>` holds the pre-restore copy and `new/`/`rb/` hold restored copies.

If the rollback itself cannot complete (an I/O error), the daemon aborts rather than serve a half-swapped object, and **startup refuses** the object until the stage can be rolled back. Manual recovery, with the daemon stopped:

1. Inside `<obj>/.restore-<pid>-<n>/`, for every `old/<name>`: move the live `<obj>/<name>` aside (or delete it — it is a restored copy), then move `old/<name>` back to `<obj>/<name>`.
2. Delete the staging directory.
3. Start the daemon.

A rolled-back restore into an object that was missing a subtree (typically `files/`) leaves that subtree as an empty live directory — an inert placeholder, safe to remove when the object has no stored files.

Listed backup directories:

```bash
ls $DB_ROOT/<dir>/<obj>/backup/
```

Errors you might see:

- `{"error":"backup not found ..."}` — bad `from` value.
- `{"error":"invalid from ..."}` — `from` contained `/`, `..`, or other unsafe characters.
- `{"error":"schema mismatch: live splits=… max_key=… streams=…, backup splits=… max_key=… streams=…; restore refused — …"}` — geometry differs; `force` does not override it (see above).
- `{"error":"files/ is not empty (use force=true to overwrite)"}` — the backup governs `files/` and live `files/` is non-empty; pass `force:true` to overwrite.
- `{"error":"refusing to overwrite non-empty live object; pass force=true to proceed"}` — no longer emitted; the refusal names the subdirectory: `{"error":"<sub>/ is not empty (use force=true to overwrite)"}`.

## 2. Filesystem snapshots

The strongest option for whole-database backup. Use ZFS, LVM, btrfs, or a SAN snapshot.

### ZFS example

```bash
# Hourly snapshot retained for 24 hours
zfs snapshot tank/shard-db@hourly-$(date +%Y%m%dT%H)
zfs list -t snapshot tank/shard-db

# Prune snapshots older than a day
zfs list -H -o name -t snapshot tank/shard-db \
  | while read snap; do
      ts=$(echo "$snap" | awk -F@ '{print $2}' | sed 's/hourly-//')
      if [[ "$ts" < "$(date -d '24 hours ago' +%Y%m%dT%H)" ]]; then
        zfs destroy "$snap"
      fi
    done
```

### Why it's the gold standard

- **Crash-consistent** — the snapshot captures whatever state the kernel had flushed at the moment, which is exactly what shard-db recovers from on crash anyway.
- **Instant** — COW, no copy cost.
- **Cross-object** — captures every tenant + object + log state atomically.

### Restore

Revert via `zfs rollback` (destroys later snapshots) or clone to a new filesystem for selective restore:

```bash
zfs clone tank/shard-db@hourly-20260418T14 tank/shard-db-restore
# mount tank/shard-db-restore and copy the bits you want
```

## 3. Offsite replication (cold)

For disaster recovery beyond a single host.

### Option A — `rsync` the whole root

Cheap, simple, good enough when a few minutes of data loss is acceptable:

```bash
rsync -aAX --delete \
  /opt/shard-db/db/ \
  backup-host:/var/backups/shard-db/
```

Run nightly from cron. `-aAX` preserves permissions, ACLs, xattrs. `--delete` prunes removed objects on the destination.

Caveat: `rsync` during active writes can race with kf resplits or vacuum (`.new` staging files mid-rename). Either pause writes, run on a filesystem snapshot, or accept occasional `.new` artifacts on the destination (they get swept on server startup).

### Option B — block-level replication

DRBD, GlusterFS replicated volume, or a SAN replication product. Higher complexity, near-zero RPO.

shard-db has **no native replication** — there's no leader/follower streaming protocol. If you need that, layer it at the block or filesystem level.

## Schedule

Suggested baseline:

| Layer | Cadence | Retention |
|---|---|---|
| Per-object `backup` | Ad-hoc, pre-migration | Keep until migration confirmed |
| Filesystem snapshot | Hourly | 24 h |
| Filesystem snapshot | Daily | 14 d |
| Offsite `rsync` | Daily | 30 d |
| Full cold archive | Weekly | 52 w |

Tune to your RPO and budget.

## Testing restores

A backup you haven't restored is not a backup.

- Once a month, spin up a scratch instance on a restore of yesterday's snapshot.
- Run a handful of reads to verify object integrity.
- Run `vacuum-check` — orphan counts should match what the live system reports.

## What shard-db already does on its own

- **Atomic writes (v2)** — value bytes land in the segment file first, then a single atomic 8-byte store on the keyfile slot publishes the record. A crash before the store orphans the segment bytes but never leaves a torn record visible to readers.
- **Atomic rebuilds** — `.new` + `rename()` for kf resplits, vacuum, and schema mutations.
- **Startup sweep** — stale `.new` artifacts (interrupted resplits, abandoned vacuum runs) are removed before accepting connections.

These protect against single-process crashes. They do **not** protect against disk failure, data center loss, or administrator error — hence the need for explicit backups above.
