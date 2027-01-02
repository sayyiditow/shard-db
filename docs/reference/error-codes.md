# Error codes

shard-db errors are JSON objects with a machine-readable `error` field. Most include contextual fields (`current`, `filename`, etc.) to help clients recover.

## Error response shape

```json
{"error":"<code>", "...context fields..."}
```

Clients should match on the `error` string, not on the full message.

## Common errors

### Infrastructure

| `error` | Cause | Recovery |
|---|---|---|
| `Cannot connect to port N` | Server not running or wrong port. | Check `./shard-db status`, verify `PORT` in `db.env`. |
| `Server shutting down` | Sent during graceful stop while draining. | Retry against the new instance or wait for restart. |
| `Request too large (max N bytes)` | JSON request exceeded `MAX_REQUEST_SIZE`. | Split into smaller requests, or raise `MAX_REQUEST_SIZE`. |
| `query_timeout` | Query exceeded `TIMEOUT` (db.env) or per-request `timeout_ms`. A bulk write that returns it wrote no records. | Add filters, add an index, raise the timeout; split a bulk write. |
| `query memory buffer exceeded; narrow criteria, add limit/offset, or stream via fetch+cursor` | Query intermediate buffers crossed `QUERY_BUFFER_MB`. | Narrow `criteria`, add `limit`, or stream via `fetch` + cursor. |
| `query memory buffer exceeded; narrow the query or raise QUERY_BUFFER_MB` | The indexed-path reply (`count failed: ` / `indexed find failed: ` prefix) when an index walk or candidate build was refused by the `QUERY_BUFFER_MB` budget. | Narrow `criteria`, add `limit`, or raise `QUERY_BUFFER_MB`. |
| `count failed: index storage error: <strerror>` / `indexed find failed: index storage error: <strerror>` | An index shard could not be opened or read (the OS error text follows the colon). | Check disk/permissions; `reindex` if the shard is damaged. |
| `count failed: index storage error: Invalid argument` / `indexed find failed: index storage error: Invalid argument` (and the same on writes) | An index shard file is zero-size, has an all-zero header, or a non-current format. Shards are created atomically, so this is damage (for example a crash-leftover shard from an older binary), not an empty shard. | `reindex` the object (it rebuilds each shard into a fresh file). |
| `durability outcome pending; do not retry blindly` | The server durably published an indexed mutation marker but could not synchronously converge it. | Do not retry the mutation. The retained marker blocks later writes on that shard until synchronous replay or startup recovery completes. |
| `object writes disabled: bitmap repair failed at startup; run reindex` | The object's bitmap repair failed at startup and the escape flag (`indexes/.bmfix-disabled`) is set: reads fall back to btree or scan, but every record mutation and every schema/maintenance mode (insert/update/delete/bulk-*, add-field, edit-field, rename-field, remove-field, add-index, remove-index, vacuum, truncate) is refused up front. | Run a full (non-composites-only) `reindex` — it repairs, clears the flag and re-enables writes. |
| `corrupt record or storage read failed` / `SEG_RECORDS_LOST path=…` in the log | A segment file that holds live records is missing, cut short or unreadable. Reads of those records fail. A bitmap rebuild skips a missing or short segment and logs it, so bitmap counts then omit its records without an error. | Restore the object from backup. For "too many open files" or a permission problem, fix that and retry: nothing is lost. |

After a log line `sync failed for <file>`, writes that need that keyfile or segment fail until restart, and rebuilds and restore refuse the object. Reboot the machine before restarting the server ([why](../concepts/storage-model.md#after-a-disk-sync-error)).

### Layout and startup compatibility

These refuse start (the daemon exits; an embedded `shard_db_open` returns NULL)
or the request that triggers them. 2026.12.1 removed the legacy layout and both
startup migrations, so a root must already be packed and carry 2026.11.1
clean-open evidence.

| `error` | Cause | Recovery |
|---|---|---|
| `object <dir>/<obj> is not in the packed layout; install shard-db 2026.11.1, start it once to completion, then upgrade` | The `schema.conf` line lacks `layout=packed` and the object exists (rule 1, no `.layout-migrated` stamp). | Install 2026.11.1, start it once to completion (it converts the object), stop, then install this version. |
| `object <dir>/<obj> is not in the packed layout. To convert it: remove stale schema.conf lines (lines with no object directory) and <db_root>/.layout-migrated, start shard-db 2026.11.1 once to completion, then upgrade` | Same, on a root carrying a stale `.layout-migrated` stamp (an interrupted conversion). | Delete the stale lines and the stamp, then run the 2026.11.1 conversion start. |
| `stale schema.conf line for <dir>/<obj> lacks layout=packed; stop shard-db, delete the line from schema.conf, then start it` | A token-less line whose object directory does not exist. | Delete the line (D10: the gate refuses every token-less line). |
| `invalid rebuild metadata under <dir>/<obj>; preserving it` | An active rebuild transaction whose `meta` is unusable or whose `old_layout` is absent/0 (a pre-2026.11.1 artifact). | Preserve the directory for inspection; restore the object from backup, or run 2026.11.2's recovery against the root. |
| `schema.conf is unreadable or malformed; fix or restore it` | `schema.conf` cannot be read or contains a malformed line/token. | Fix or restore the file. |
| `database was last opened by shard-db <v>; install shard-db 2026.11.1, start it once to completion against this DB_ROOT, then install this version.` | Version floor: the root's evidence is older than 2026.11.1. | Run 2026.11.1 once to completion, then upgrade. |
| `backup is not a packed v2 object; restore with shard-db 2026.11.1 first` | `restore` of a backup whose `object.json` lacks `"layout":"packed"` or whose `storage_version` is not 2. | Take the backup with 2026.11.1+ (it writes a packed v2 manifest). |
| `legacy layout objects can no longer be created` | `create-object` with `declaration_layout:"legacy"` (every build). | Omit it; objects are always packed. |
| `unknown declaration_layout; expected "packed"` | Any other `declaration_layout` value. | Use `"packed"` or omit the field. |

### Validation

| `error` | Cause | Recovery |
|---|---|---|
| `Unknown dir: <name>` | `dir` not in `dirs.conf`. | Register the dir or fix the typo. |
| `Object [<name>] not found. Use create-object first.` | Querying an object that doesn't exist. | Create it via `create-object`. |
| `Missing criteria` | `find` without a `criteria` field. | Pass `"criteria":[]` for all-records. |
| `fields is required` | `create-object` without `fields`. | Provide at least one field spec. |
| `fields array is empty` | Empty `fields` array in `create-object` or batch ops. | Provide at least one element. |
| `invalid field type: "<spec>"` | Unknown type or malformed size. | Check spelling; see [Typed records](../concepts/typed-records.md). |
| `invalid field name (no :, +, /, spaces)` | Reserved character in field name. | Use `[a-zA-Z0-9_-]`. |
| `default for field '<f>' cannot be stored: <reason>` | Packed `add-field`: a literal / `seq` / `uuid()` / `random(N)` default is not representable in the field's declared type. | Fix the default or the field type. |
| `random(N) requires 1 <= N <= 256` | `random(N)` outside 1..256 on a packed `add-field`. | Use `1 ≤ N ≤ 256`. |
| `Sequence values do not fit field: <reason>` | The reserved `seq` range's last value overflows the field. The range stays consumed. | Use a wider type. |
| `Pre-flight failed on field [<f>]: key '<k>': <reason>` | Packed `edit-field`: an existing row does not fit the new declaration (nothing changed). | Widen the declaration or fix the row. |
| `compact refused: every field is tombstoned; …` | `vacuum compact` would leave no field. | Keep or re-add a field first. |
| `Rebuild walk failed: field '<f>' key '<k>': <reason>` | Packed rebuild aborted mid-walk; original data restored. | Read the reason. |
| `Rebuild walk failed: insert into the rebuilt object failed: <strerror>; original data restored` | A rebuild (`vacuum compact`/`splits`, add-field, edit-field) could not write a record into the new object; the errno names the cause (2026.12.1; the text used to be generic). | Fix the named cause (space, permissions), then retry. |
| `Rebuild walk failed: kf shard full: 2^31 slot limit reached; vacuum or increase splits (vacuum --splits=N); original data restored` | The rebuilt object's keyfile shard hit its growth ceiling. | Rebuild with a larger `splits`. |
| `index.conf names unknown field <f> (index spec <spec>); remove that spec with remove-index first` | Rebuild preflight (2026.12.1): `<obj>/indexes/index.conf` has a line naming a field `fields.conf` does not declare (a hand edit). `vacuum compact`/`splits`, add-field, edit-field and `truncate` (also auto-vacuum / auto-reshard) refuse before the rebuild transaction begins; the object is unchanged. `cannot read index.conf: <strerror>` when the file cannot be read. | `remove-index` with the exact spec text, then retry. `reindex` skips such a line (`skipped_invalid_specs`) but does not remove it. |
| `insufficient free space for rebuild: need about <N> bytes, <M> available` | Rebuild preflight (2026.12.1): `vacuum compact`/`splits`, add-field and edit-field need about the size of `data/` + `indexes/` plus 5% plus 64 MiB free on the object's filesystem. Refused before anything is staged; the object is unchanged. | Free space (old backups under `<obj>/backup/`, a leftover `.rebuild_txn.done`), then retry. |
| `splits must be a positive integer` | `vacuum` `splits` is not a bare integer or a quoted string of digits ≥ 1 (e.g. `"abc"`, `0`, `-16`, `16.5`, `true`). Nothing is run (2026.12.1; malformed values used to fall back to a light vacuum). | Pass an integer, or omit `splits`. |
| `compact must be true or false` | `vacuum` `compact` is not `true`/`false`/`"true"`/`"false"`/`null`. | Pass a boolean. |
| `splits=<n> invalid; must be a power of 2 in {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}` | `create-object` or `vacuum` `splits` is not an allowed value. | Use one of the listed values. |
| `Invalid field name: <name>` | Same, from `remove-field`. | Fix the name. |
| `key must not be empty` | `insert`, `update` or `delete` with `"key":""`. | Supply a non-empty key. |
| `key exceeds max_key (N)` | `insert` key longer than the object's `max_key`. (`update`/`delete` of an oversize key report the key as not found.) | Use a shorter key. |
| `invalid NEW index key: Argument list too long` (bulk: `indexed value exceeds the ordered-index key limit`) | An indexed ordered key exceeds 544 encoded bytes (including tier components; a standalone varchar content is capped at 543 bytes). Nothing is written for that record. | Shorten the indexed value or stop indexing that field. |
| `unknown field '<name>'` | `insert`/`update` `value` has a member that matches no live field (typo, or a removed field). Nothing is written. `unknown field (name too long)` when the name exceeds 1530 encoded bytes. | Fix the name; drop members for removed fields. |
| `cannot render record` | `delete` with `return_record:true` could not render the record before committing (memory limit). The delete did not happen. | Retry, or delete without `return_record`. |
| `max_key N exceeds ceiling 1024` | `create-object` with a too-large `max_key`. | Use ≤ 1024 (UUIDs fit in 36B). |
| `too many fields (max 256)` | Schema exceeded `MAX_FIELDS`. | Consolidate or drop unused fields. |

- `invalid key` — a request key (or `excludedKeys` piece, bulk-delete key, `keys` element) has a bad
  escape, a lone surrogate, a NUL byte, or (except for the find cursor and `excludedKeys`) a byte
  below 0x20.
- `delimiter must be a single character` — `bulk-insert-delimited` `delimiter` decodes to more than one byte.
- `cursor pagination does not support keys containing NUL` is reported as a generic read error:
  a `find` cursor reached a stored key containing a NUL byte.

### NOT NULL constraint (2026.10.2)

| `error` | Cause | Recovery |
|---|---|---|
| `field '<name>' is not nullable` | A write would store NULL on a `:not_null` field: explicit JSON `null` or an omitted insert field with no default. Whole-request error on single insert/update and criteria-form bulk update; per-record JSON bulk paths skip and count the record instead (the field name goes to the log). | Supply a real value; a `:default=` covers omission only, never an explicit null. |
| `value for field '<name>' is not a valid <type>: <detail>` | R4 strict scalar grammar: the input text is not in the type's accepted forms (bool spellings, calendar date, datetime/datetimems shape, `HH:MM:SS`, UUID, IPv4/IPv6, enum member). Fires on every write route and on query comparison literals (criteria carry the generic `invalid criteria value` wire error instead). Malformed `uuid`/`ipv4`/`ipv6` no longer downgrade to NULL/zero, and an empty string is an error for these types (not member 0 / midnight / nil). | Send one of the accepted forms (see [typed records](../concepts/typed-records.md)); send explicit `null` for NULL. |
| `cannot add :not_null to field '<name>': N record(s) have NULL` | `edit-field` adding `:not_null` found N live records with that field NULL (legacy-generation records count when their next rewrite would make them NULL). | Backfill the NULLs (e.g. `bulk-update` the field), then re-run the edit. |
| `cannot add :not_null to field '<name>': record scan failed (unreadable record?) — run vacuum-check/reindex first` | The gate's strict live-record scan failed (unreadable record, invalid live reference, or unopenable object) — fail-closed. | Run `vacuum-check` / `reindex`, repair the object, retry. |

### File storage

| `error` | Cause | Recovery |
|---|---|---|
| `invalid filename` | Filename contained `/`, `\`, `..`, control chars, the reserved upload-temp shape `.upload-tmp.<digits>.<digits>`, or was empty / too long. | Use a plain basename ≤ 255 bytes. |
| `missing data` | `put-file` without `data` or `path`. | Provide one. |
| `filename is required when uploading via data` | base64 put-file with no `filename`. | Add it. |
| `filename is required` | `get-file` without filename. | Add it. |
| `file not found` | `get-file` on non-existent file (or an unopenable one). | Check filename (case-sensitive). |
| `file exists` | `put-file` with `if_not_exists:true` hit an existing file (atomic `link` publish). | Pick a new name or omit `if_not_exists`. |
| `data must be a base64 string` | `put-file` `data` was `null`, a number, a boolean, an array or an object. | Send a JSON string of padded base64. |
| `invalid base64` | `data` is not canonical base64 (length not a multiple of 4, `=` outside the final 0–2 positions, whitespace, or any non-alphabet byte). | Re-encode with standard padded base64. |
| `if_not_exists is not supported with path` | `put-file` combined the server-local `path` form with `if_not_exists:true`. | Drop the flag; the path form has no CAS. |
| `atomic create not supported on this filesystem` | `if_not_exists` publish via `link(2)` returned `EPERM`/`ENOTSUP`/`EOPNOTSUPP`/`EMLINK` (no hard-link support). | Omit `if_not_exists` (overwrite), or move the object to a filesystem with hard links. |
| `link failed: <strerror>` | `if_not_exists` publish failed for another reason (`ENOSPC`, `EIO`, …). | Fix the filesystem error and retry. |
| `not a regular file: <src>` | `put-file` `path` source is a directory, FIFO, device or other non-regular file. | Point at a regular file. |
| `not a regular file` | `get-file` target in `files/` is a directory, FIFO, device, or a symlink (not followed). | Use `get-file-path` / repair `files/`. |
| `file too large for get-file (<n> file bytes, max <m> base64 bytes); use get-file-path` | The base64 reply would exceed `MAX_REQUEST_SIZE` (or `MAX_LINE` when unset) — enforced on every transport, including embedded/npm. | Read it with `get-file-path`, or raise `MAX_REQUEST_SIZE`. |
| `invalid offset` / `invalid limit` | `list-files` `offset`/`limit` is not a JSON integer or digit-only string in `[0, INT_MAX]`. | Fix or drop the value (`limit:0` = `GLOBAL_LIMIT`). |
| `cannot create upload temp: <strerror>` | Server-side I/O error creating the upload temp file in `files/`. | Check disk space, permissions. |
| `cannot open source file: <src> (<strerror>)` | `put-file` `path` source exists but cannot be opened or stat'ed (permissions, too many open files, ...). | Fix the cause named in the parentheses. |
| `invalid pattern` | `list-files` `pattern`/`prefix` has an undecodable JSON escape or decodes to an embedded NUL. | Send a valid string. |
| `data and path are mutually exclusive` | `put-file` request carries both `data` and `path`. | Send one of them. |
| `write failed` | Short write to file descriptor. | Usually disk-full. |
| `close failed` | The path-variant upload's temp file could not be closed. | Check the filesystem. |
| `rename failed` | Atomic rename step failed. | Check filesystem consistency. |
| `read failed` | Short read from a source or stored file. | Indicates corruption — restore from backup. |
| `path too long` | `<db_root>/<dir>/<obj>/files/<filename>` would truncate `PATH_MAX`. | Shorten the directory, object or filename. |

### Conditional writes / CAS

| `error` | Cause | Recovery |
|---|---|---|
| `condition_not_met` | `if_not_exists` or `if:[...]` check failed. Response includes `"current"` with the actual record. Guards (below) add `"guard"` and `"matched"` members. | Inspect `current`, reconcile, retry. |
| `key already exists` | `insert` without `if_not_exists` when the key was just written by a concurrent request (rare race). | Use `if_not_exists:true` for idempotent inserts. |
| `invalid if condition` | `if` criteria failed parsing, field validation (unknown field), depth cap, or regex compilation. | Fix the criteria (see [cas.md](../query-protocol/cas.md#if-grammar-202610-full-filter-trees)). |
| `invalid guard criteria` | `if_match`/`if_no_match` guard is empty, unknown-field, malformed, or both guards were supplied non-null. | Fix or drop the guard (see [cas.md](../query-protocol/cas.md#object-scope-guards-if_match-if_no_match)). |
| `guard check failed` | The guard search could not prove a verdict (index unreadable, corrupt record, scan failure). Always fail-closed — nothing was written. | Retry; investigate the object if persistent. |
| `guards are not supported on bulk operations` | A `bulk-*` mode carried `if_match`/`if_no_match`. | Move the guard to the single-write path. |
| `computed updates are only valid on update` | A `{"$incr":…}`/`{"$copy":…}` span appeared on `insert`. (`bulk-update`, criteria form included, supports them.) | Compute after an initial insert, or use `update`/`bulk-update`. |
| `field '<name>' is NULL; cannot apply computed update` | `$incr` target, `$copy` target, or `$copy` source is NULL on the current record — copying never silently clears NULL. | Set the field first, or use `if` to gate on non-NULL. |
| `field '<name>' is not finite; cannot apply computed update` | `$copy` source float/double holds NaN/Infinity — non-finite bytes never move between fields. | Repair the source value first. |
| `field '<name>': computed update overflows <type>` | `$incr` literal or result exceeds the field's range/scale. | Smaller literal. |
| `field '<name>': unsupported type for computed update` | `$incr`/`$copy` on a non-numeric field (only short/int/long/numeric/currency/float/double). | — |
| `field '<name>': $copy type mismatch with '<name>'` | `$copy` source type (or numeric scale) differs from the target. | — |
| `field '<name>': malformed computed value object` | Computed span is not a one-member `{"$incr":…}`/`{"$copy":…}` object. | Fix the span grammar. |
| `field '<name>': bad computed literal` | `$incr` literal unparseable, empty, oversized, or has excess fractional digits. | Fix the literal. |

### Index management

| `error` | Cause | Recovery |
|---|---|---|
| `field is required` | `remove-index` with neither `field` nor `fields`. | Add one. |
| `fields must be a JSON array` | `fields` wasn't an array. | Pass `["a","b"]`. |
| `index spec too long (max 255 bytes)` | `add-index` (`field` or any `fields[]` element) longer than 255 bytes, or whose canonical `index.conf` line (with an auto-added `:bitmap` suffix) would be. Every `index.conf` reader skips a longer line, so it is refused up front (2026.12.1; `fields[]` entries of 255+ bytes used to be dropped silently). | Use shorter field names. |
| `Failed to rewrite index.conf: <strerror>` | `remove-index` could not read or rewrite `index.conf`; the original file is left untouched. | Fix the cause and retry. |
| `cannot read index.conf: <strerror>` | A write (`insert`, `update`, `delete`, any bulk write) could not read the object's `index.conf` (any open error other than "missing", or a read error). The write is refused before anything changes (2026.12.1; it used to proceed without index maintenance and cache "no indexes"). The failure is not cached: the next request re-reads. Reads fall back to a scan meanwhile. | Fix permissions/disk on `<obj>/indexes/index.conf`. |

The `remove-index` response `{"status":"not_indexed","field":"x"}` is **not an error** — it's the idempotent-no-op response when the field wasn't indexed.

### Bulk operations

| `error` | Cause | Recovery |
|---|---|---|
| `some_records_dropped` | `bulk-insert` rejected some records (type mismatch, missing required). Response includes `errors` count. | Check logs for detail; re-submit rejected rows. |
| `Missing criteria or value` | `bulk-update` without both. | Provide both. |
| (log) `kf header counters drifted on <path>: total A -> B, deleted C -> D` | A commit window failed or was interrupted and the shard header was recounted from its slots. Informational. | None. If the line repeats, check the disk for write errors. |
| (writes to a shard refused with a retained marker; no message change) after a recount found a slot flag outside 0..2 | The shard's keyfile holds a corrupt slot; replay fails closed and the marker is kept. | Restore the object from backup: vacuum skips a shard with pending markers and `reindex` does not rewrite the keyfile. The daemon logs `kf slot N of <path> has flag F`. At startup the same finding refuses to start the daemon (the marker sweep fails). |
| `kf shard full: 2^31 slot limit reached; vacuum or increase splits (vacuum --splits=N)` | Per-record `error_groups` / update `errors` text (ENG-13): the shard's stage refused at the per-shard growth ceiling of 2^31 slots — a capacity state, not a transient fault (the daemon logs the rate-limited `KF_SHARD_CAP` line, not `BULK_STAGE_UNGROWN`). Single new-key inserts get the same text at ≥75% load of the capped shard. | `vacuum --splits=N` to widen the object (or a new object). Re-sending the same request refuses again; single `update` of an existing key still works. |

### Drop and create object

`drop-object` is journalled (an intent file under `$DB_ROOT/.trash/`, see
[schema-mutations.md](../query-protocol/schema-mutations.md)); `create-object` serialises with it.

| `error` | Cause | Recovery |
|---|---|---|
| `drop failed: cannot record intent` | `drop-object` could not write its durable intent file under `$DB_ROOT/.trash/`. Nothing was changed. | Check disk space and permissions on `$DB_ROOT`, then retry. |
| `drop failed: cannot update schema.conf` | The `schema.conf` line could not be removed (publish or sync failure). The object tree was not touched and the object stays usable. | Fix the disk/permission problem and retry. |
| `cannot clear a stale drop intent for this object` (optionally followed by `; a previous drop did not finish removing its tree, re-run drop-object or restart the daemon to finish it`) | `create-object` found a leftover `.trash/*.drop` intent for the same name and could not remove it, or the previous drop left the object tree on disk (the intent is kept so replay can finish it). | Check permissions on `$DB_ROOT/.trash/`; with the suffix, re-run `drop-object` or restart the daemon, then retry. |
| `invalid dir name (no /,\\, :, leading dot, control chars; max 64 bytes)` | `create-object` with a `dir` that is not a plain tenant name (a leading dot is reserved, e.g. `.trash`; `* ? " < > |` and `..` are also refused). | Use a plain tenant name. |
| `objlock_wrlock failed for create-object` | The object lock could not be taken. | Retry. |

Startup refusals (on stderr and in the log): `DROP-RECOVER: malformed drop intent <path>` (a final `.drop` file
that does not parse, only possible by hand damage; inspect and remove it) and
`DROP-RECOVER <dir>/<object>: cannot update schema.conf` (the interrupted drop could not be finished because
`schema.conf` cannot be rewritten; fix permissions/disk and start again, the intent is replayed), `DROP-RECOVER <dir>/<object>: cannot remove the object tree` (the tree could not be deleted; fix permissions and start again, the intent is kept), and `DROP-RECOVER <dir>/<object>: cannot stat tree` / `cannot stat fields.conf: <err>` (an unexpected filesystem error while identifying the tree; fix it and start again).

### Restore (2026.12.1)

Restore is stage-then-swap with a durable commit point; see
[backup.md](../operations/backup.md#interrupted-restores) for the on-disk
staging layout and manual recovery.

| `error` | Cause | Recovery |
|---|---|---|
| `from is required` | `restore` without `from`. | Pass the backup directory name. |
| `invalid from (no slashes or '..' allowed)` | `from` contained `/` or `..`. | Pass a plain timestamp directory name. |
| `object not found` | The object directory does not exist. | Create the object first. |
| `backup not found: <from>` | No such directory under `<obj>/backup/`. | List `<obj>/backup/`. |
| `objlock_wrlock failed for restore` | The object lock could not be taken. | Retry. |
| `restore refused: an earlier interrupted restore of this object could not be rolled back; see the error log` | A leftover staging directory cannot be rolled back (e.g. a non-directory `rb/`). Nothing was changed by this call. | Recover manually (backup.md → Interrupted restores), then retry. |
| `<sub>/ is not empty (use force=true to overwrite)` | The live subtree is non-empty and `force` was not set. Since 2026.12.1 `truncate` leaves a valid empty tree in `data/` (empty keyfile shards and one empty segment per stream), so a non-force restore after a `truncate` is refused with `data/ is not empty`. | Pass `force:true`. |
| `files/ is not empty (use force=true to overwrite)` | The backup governs `files/` and live `files/` is non-empty. | Pass `force:true`. |
| `backup has no layout metadata (object.json); restore refused` | The backup predates layout capture. | Restore it with the release that wrote it. |
| `backup layout (<a>) does not match the live object's layout (<b>); restore refused — …` | A pre-migration backup into a migrated object. | Restore into a scratch object, then migrate. |
| `schema mismatch: live splits=… max_key=… streams=…, backup splits=… max_key=… streams=…; restore refused — copy the backup directory out of the object tree first (drop-object deletes it), drop the object, recreate it with the backup's geometry, put the backup back, then restore with force=true` | The backup's `splits` or `max_key` differs from the live `schema.conf` line, or the backup has more streams than the live line. Refused **even with `force`**: shards are routed by `hash % splits`, so data restored under another geometry would be unreachable. Nothing was changed. | Copy `<dir>/<object>/backup/<ts>` out of the tree (`drop-object` deletes it), `drop-object`, `create-object` with the backup's `splits`/`max_key`, copy the backup back, then restore with `force:true`. A backup with more streams than this host's stream count is not restorable here. |
| `live fields.conf is not a regular file; restore refused` | `fields.conf` exists but is not a regular file. | Repair the object directory. |
| `fields.conf differs between live and backup (use force=true to overwrite)` | Field sets differ and `force` was not set. | Pass `force:true`. |
| `cannot read schema.conf: <errno>; restore refused` | `schema.conf` is unreadable. | Check permissions/disk. |
| `backup manifest (object.json) lacks a valid storage_version/streams; cannot recreate the schema.conf line; restore refused` | The line is missing and the manifest cannot recreate it. | Repair `schema.conf` by hand or restore a newer backup. |
| `backup manifest has an invalid auto_key (<why>); restore refused` | The backup's `object.json` carries an `auto_key` that is not `none`, `uuid` or a valid `seq(<name>)`, is longer than 160 bytes, is not a decodable JSON string, or does not fit the manifest's `max_key` (uuid needs ≥ 16, seq ≥ 8). `<why>` is the `create-object` wording (e.g. `Unknown auto_key mode '...'`, `auto_key=uuid requires max_key>=16 (got N)`). Refused before anything is staged, even with `force`. | Repair the manifest from the live object's `schema.conf` line, or restore another backup. |
| `schema mismatch: auto_key live=<x> backup=<y>; restore refused` | The backup was taken with a different `auto_key` mode than the live object (2026.12.1 manifests record it; older backups skip this check). Refused even with `force`; nothing was changed. | Restore into an object created with the backup's `auto_key`. |
| `restore refused: backup contains an unsupported entry (symlink, fifo or device): <path>; the live object was not changed` | The backup directory holds a non-regular entry (typically a symlink-preserving copy). Nothing live was touched. | Copy the backup with a tool that keeps regular files (`cp -a` on the real directory, `rsync -a` without `--links`-only trees) and restore again. |
| `restore failed at <step>: <errno>; the live object was not changed` | A pre-commit step failed (staging directory/copy/sync, directory preparation, swap marker, fields.conf). | Fix the cause (disk space, permissions) and retry. |
| `restore failed at <step>: <errno>; rolled back, the live object was not changed` | A post-SWAP step failed (swap of `<name>`, directory sync, swap-marker removal/sync); the rollback completed. | Fix the cause and retry. |
| `restore committed but <file> could not be installed: <errno>; the backup data is live; re-run restore with force=true` | The data is committed but a live-absent `fields.conf` or the `schema.conf` line could not be written. | Fix the cause and re-run the same restore (idempotent). |

A daemon `abort()` during an unrecoverable rollback is logged as
`RESTORE …: <step> failed (…) and the rollback could not be completed (…);
aborting, startup recovery finishes the rollback`, and startup refuses the
object if it cannot finish it (`RESTORE-RECOVER …: startup refused`).

A crash inside an index edit can leave an index file torn or short; startup
rebuilds every object with pending commit markers
(see [Indexes → Damaged index files](../concepts/indexes.md#damaged-index-files)).
Startup log lines (stderr and the log, subsystem `reindex`):

| Log line | Meaning | Recovery |
|---|---|---|
| `BTHEAL <dir>/<obj>: pending commit markers; recording heal flag, object will be rebuilt before serving` | The last stop interrupted writes on an object with a btree or trigram index. It gets a durable heal flag, its marker replay skips btree/trigram edits, and it is rebuilt before the server accepts connections. | None; automatic. |
| `BTHEAL <dir>/<obj>: upgrading from <version>; object will be reindexed before serving` | First start of 2027.01.1 or later on an older database. | None; automatic. |
| `BTHEAL <dir>/<obj>: indexes rebuilt at startup` | Written to the log files for every object the startup rebuild finished. | None. |
| `BTHEAL <dir>/<obj>: heal flag present; object will be rebuilt before serving` | A heal flag from an earlier start was found (a rebuild that failed or was cut short). | None; automatic. |
| `BTHEAL-REBUILD <path>/<obj>: indexes rebuilt, heal flag cleared` | The startup rebuild finished. | None. |
| `BTHEAL <dir>/<obj>: heal flag could not be made durable (errno=N); startup refused` | The flag could not be written and fsynced, so replaying into a torn tree would be unsafe. Nothing was changed. | Fix the cause (disk space, permissions, I/O) and start again. |

| `BTHEAL-QUARANTINE <dir>/<obj>: <reason> (errno=N); rebuilding indexes` | A live index file failed a sync, an eviction flush, a decoder check or a merge check. The object is quarantined; the healer rebuilds it. | None; automatic. Requests wait at the gate meanwhile. |
| `BMHEAL-QUARANTINE <dir>/<obj>: <reason> (errno=N); rebuilding indexes` | A live bitmap file failed validation, a sync, an eviction flush or a remap sync. The object's bitmap kind is quarantined for the listed shards; the healer rebuilds them. | None; automatic. |
| `BMHEAL-REBUILD <dir>/<obj>: indexes rebuilt` / `failed (errno=N); ...` | A bitmap heal attempt finished or failed (the failed form leaves the object DEGRADED, as `BTHEAL-REBUILD`). The `BMHEAL-` label is used only when the claimed damage is bitmap-only; an attempt that also covers btree damage, or that fails before it claims anything, logs as `BTHEAL-REBUILD`. A runtime attempt's success line carries no `heal flag cleared` suffix (only the startup rebuild above does). | None; automatic; or `reindex <dir> <obj>`. |
| `BMHEAL <dir>/<obj>: cannot read <path> (errno=N); startup refused` | Startup verification could not list an index directory, so it cannot tell which bitmaps need a heal marker. | Fix the cause (permissions, descriptors, I/O) and start again. |
| `BMHEAL <dir>/<obj>: heal marker could not be made durable (errno=N); startup refused` | A damaged bitmap was found but its heal marker could not be written and fsynced. | Fix the cause and start again. |
| `BMHEAL <dir>/<obj>: heal marker for bitmap shard N not written (errno=E); ...` | A failed bitmap sync, eviction flush or shutdown flush could not record its heal marker synchronously; the next attempt writes it. | Fix the I/O cause; run `reindex <dir> <obj>` if the process stops first. |
| `BMHEAL <dir>/<obj>: bitmap <path> damaged; recording heal marker, shard will be rebuilt before the replay` | Startup found a damaged bitmap that a pending commit marker touches. | None; automatic. |
| `BTHEAL-QUARANTINE <dir>/<obj>: index apply of a committed write failed (errno=N)` (also `index replay …`, `committed write did not converge`) | A committed write could not reach an index, for example on a full disk. The object is served by scan and refuses writes until rebuilt. | Fix the cause (free space); the rebuild retries, or run `reindex <dir> <obj>`. |
| `BTHEAL-REBUILD <dir>/<obj>: failed (errno=N); reads by scan, writes refused; retry in S s` | A heal attempt failed (marker sweep, rebuild or flag removal). The object is DEGRADED and retried. | Fix the cause (disk space, I/O); or run `reindex <dir> <obj>`. |
| `BTHEAL-REBUILD <dir>/<obj>: object no longer exists; entry dropped` | The object was dropped while quarantined. | None. |
| `BTHEAL-REBUILD <path>/<obj>: rebuild failed (errno=N); serving by scan, writes refused, retrying` | The startup rebuild failed. Startup continues with the object DEGRADED and the flag kept. | As above. |
| `BTHEAL-FLAG <dir>/<obj>: heal flag write failed (errno=N); retrying` | The healer could not make the flag durable. The object is DEGRADED until a write succeeds. | Fix the I/O cause. |
| `BMHEAL-SHUTDOWN: a bitmap flush failed; clean-shutdown stamp withheld` | At clean stop a cached bitmap could not be flushed; a heal marker is written for it and the stamp is withheld, so the next start verifies and rebuilds that shard. If the marker write also failed (the log then says so), run `reindex <dir> <obj>`. | None; or `reindex`. |
| `BTHEAL-SHUTDOWN: a heal flag could not be made durable; clean-shutdown stamp withheld` | At clean stop a flag could not be written; the next start treats the stop as unclean. | None. |
| `BTHEAL-OVERFLOW <dir>/<obj>: no table slot to quarantine (<reason>); run reindex <dir> <obj>` | More objects were damaged than the heal table holds (object count + 64). The fault is reported, nothing quarantines the object. | Run `reindex <dir> <obj>`. |
| `BTHEAL: healer thread not started (<err>); quarantined objects wait for a restart` | The thread could not be created. | Restart; check thread limits. |

Request errors while an object is being healed:

| Reply | Meaning |
|---|---|
| `{"error":"query_timeout"}` | The request waited at the heal gate for its whole budget, or more than `max(1, workers/2)` requests were already waiting on the object. Retry. |
| `{"error":"object writes paused: index rebuild failed and is retrying; retry later"}` | The object is DEGRADED. Writes and schema modes are refused until the rebuild succeeds. |
| `{"error":"backup refused: index rebuild pending for this object; retry later"}` | `backup` on a quarantined or degraded object. |
| `{"error":"server shutting down"}` | A request waiting at the gate when the server stopped. |

| `retained marker <path> could not be made durable (<err>); replay refused, marker kept` | Before replaying a retained commit marker the marker slot and directory are fsynced; that failed, so nothing was replayed and the marker stays. Startup refuses while it persists. | Fix the I/O cause and start again. |

A btree file damaged while the daemon is serving fails the indexed request
with `EUCLEAN` (an iterator that cannot open its seek position now fails
instead of returning an empty result); run `reindex <dir> <obj>`.

A bitmap file (`NNN.bm`) whose header or dictionary is inconsistent (unknown
version or flag, offsets out of order, body past the end of the file, more
values than the cap, a dictionary that does not fill its region) is refused
with `EUCLEAN` on open, cold or cached; run `reindex <dir> <obj>`.

### Auth

| `error` | Cause | Recovery |
|---|---|---|
| `auth failed` | No matching token, IP not allowlisted, or token's scope/perm doesn't cover the request. | Check token scope (`global`/tenant/object), permission (`r`/`rw`/`rwx`), and the request's `dir`/`object`. |
| `object scope requires dir` | `add-token` with `object` but no `dir`. | Provide both. |
| `invalid perm: must be r, rw, or rwx` | `add-token` with an unrecognized perm. | Use `r`, `rw`, or `rwx`. |
| `object not found: <dir>/<obj>` | `add-token` referencing a non-existent object. | Create the object first. |
| `token exists in another scope; remove it first` | `add-token` for a token string that is already issued in a different scope (global, tenant or object). | `remove-token` it, then `add-token` in the new scope. A same-scope `add-token` just changes the perm. |
| `token not persisted: <strerror>` | `add-token` could not write the scope's `tokens.conf`; nothing changed in memory (a new token is not added, an existing token keeps its old perm). | Fix the file-system error (permissions, space) and retry. |
| `invalid dir name (no /,\\,..,control chars; max 64 bytes)` | `add-dir` with an unsafe name. | Use `[a-zA-Z0-9_-]`, ≤ 64 bytes. |
| `invalid dir name: <reason>` | `add-dir` with a name that would stop the next start: leading/trailing whitespace, leading `#`, or a name reserved for a root file. | Pick another name. |
| `add-dir refused: <reason>` | The tenant path is not a directory / not creatable, or it already holds objects without `schema.conf` entries (named in the message). | Add the objects' `schema.conf` lines (see multi-tenancy "Moving tenants") or remove the stray path, then retry. |
| `invalid sequence name` | `sequence` (or an `auto_key=seq(...)` / `default=seq(...)` at creation) with a name that is empty, over 128 bytes, or contains `/ \ : + "`, control characters, a leading `.`, a `.lock` suffix or `.tmp.`. | Use a plain name such as `invoice_no`. |
| `invalid value (digits only, 0 to 9223372036854775806)` | `sequence` `set` without a `value`, or with one that is not digits in that range. | Send a non-negative integer. |
| `invalid batch size` | `sequence` `batch` is not digits in 1..2147483647. | Send a positive integer or omit `batch`. |
| `sequence state corrupt or exhausted` | The counter file is empty, non-numeric, negative or at the maximum. | Find the highest value already handed out, then `{"mode":"sequence","action":"set","value":<that>}`. Do not `reset` a sequence that has been used: it writes 0 and the next inserts reissue existing keys, overwriting those records. |
| `invalid token value (...)` | `add-token` with a value `tokens.conf` cannot round-trip. | Use 1-255 bytes with no `:`, no control characters, no leading `#` and no leading/trailing whitespace. |
| `dir is not empty — drop objects first or pass check_empty:false` | `remove-dir` while objects still live under the tenant. | Truncate/remove objects, or pass `check_empty:false`. |

## Non-error status values

Some responses look error-ish but are normal:

- `{"status":"not_found","key":"..."}` — `delete` on a missing key. Not an error; your delete is a no-op.
- `{"status":"would_insert|would_update|would_delete",...}` — a `dry_run:true` single write ([CAS → Dry-run](../query-protocol/cas.md#dry-run)); nothing was written.
- `{"status":"not_indexed","field":"..."}` — `remove-index` on a non-existent index. Idempotent no-op.
- `{"status":"exists","field":"..."}` — `add-index` without `force:true` on an already-indexed field.
- `{"count":0}` — a count/find with no matches. Normal.
- `{"status":"noop","reason":"no change requested"}` — `vacuum` with `splits` equal to the current value and no `compact`. Nothing was rebuilt.
- `"segments_skipped":"pending-markers"` / `"kf_skipped":"pending-markers"` in a `{"status":"vacuumed",...}` reply — the light vacuum skipped segment or keyfile compaction because commit markers are pending; run `vacuum` again later.
- `"skipped_invalid_specs":N` in a `reindex` reply — `N` `index.conf` lines longer than 255 bytes were skipped (logged with file and line number). They are neither built nor maintained; remove each with `remove-index` and its exact text.
- `shard-stats` hint `kf counters wrapped on N shard(s) (deleted > total); run vacuum` — a shard's keyfile header has `deleted > total`; its `records` value is clamped to 0 instead of a ~4e9 underflow. `vacuum` rebuilds the counters.

## Debugging

1. **Check the error string verbatim** — they're stable across versions.
2. **Check `error-YYYY-MM-DD.log`** in `$LOG_DIR` for the server-side context.
3. **For mysterious hangs** — `./shard-db stats` shows in-flight writes and active threads.
4. **For slow queries** — `slow-YYYY-MM-DD.log` + the in-memory ring via `stats`.
5. **For suspected corruption** — stop the server, run `vacuum-check`, back up before any repair attempts.

## Bulk delete / bulk update request errors (audit slice 3)

| Error | Cause | Fix |
|---|---|---|
| `conflicting selectors` | More than one of `keys`/`file`/`criteria` (bulk-delete), `records`/`file`/`criteria` (bulk-update) or `data`/`file` (bulk-update-delimited) is present (a `null` counts). | Send exactly one selector. |
| `unexpected member '<name>'` | A member that does not belong to the chosen form (`limit`/`if`/`value` without `criteria`, `if_by_key` on a criteria update, `bulk-delete` or `bulk-update-delimited`, `data` on bulk-delete, ...). | Remove it. |
| `if_by_key must be an object` / `if_by_key is not valid JSON` / `duplicate key in if_by_key` / `invalid key in if_by_key` | bulk-update `if_by_key` is not a JSON object, is malformed, repeats a key, or has an empty/invalid key. | Send `{"<key>":[<if>],...}` with distinct keys. |
| `if_by_key key not in records: <key>` | An `if_by_key` entry names a key that is not in the dict-form `records`. | Fix the key or drop the entry. |
| `if_by_key requires the dict form of records` | `if_by_key` sent with array-form `records` (or an array `file`). | Use the array form's per-record `if`, or send dict-form records. |
| `invalid limit` | `limit` is not an integer / digit string in `[0, 2147483647]`. | Fix or drop it (absent = unlimited). |
| `keys must be an array` | Inline `keys` is not a JSON array. | Send `["k1","k2"]`. |
| `invalid key` | A key-list element is not a string, is empty, has control bytes, or an `auto_key` object key does not parse. | Fix the element. |
| `invalid data` | `bulk-*-delimited` `data` is not a JSON string. | Send a JSON string. |
| `delimiter must be a single character` | `delimiter` decodes to other than one byte, or to NUL, `\n` or `\r`. | Use one other character (`"\t"` is a tab). |
| `invalid dry_run` | `dry_run` is not `true`, `false`, `"true"` or `"false"` on a write mode. | Send a JSON boolean. |
| `unknown field '<name>'` | A criteria field or a patch member names no live field. | Fix the name. |
| `value must be an object` | bulk-update `value` is not a JSON object. | Send `{"field":...}`. |
| `copy source is computed: '<field>'` | A `$copy` source is itself a computed member of the same patch. | Use separate requests. |
| `storage read failed` | A dry run could not read a record (I/O error). | Retry; check the disk. |
| `cannot read file` | The `bulk-delete` file could not be read. | Check the path and permissions. |
| `bulk update failed; outcome may be partial` | A chunk of a criteria update failed; see `not_attempted_keys` and `errors`. | Resend only those keys (see [bulk.md](../query-protocol/bulk.md#criteria-driven-mass-update)). |


## Complete per-mode error reference

Every `{"error":"..."}` literal in the daemon has a row here or in the sections above. `scripts/check-error-docs.sh` (run with `CHECK_DOCS=1 ./build.sh` or directly) fails when a literal's static prefix (text up to the first `%` or escape) is missing from this file. Placeholders in angle brackets stand for runtime values.

### Request envelope and dispatch (`server.c`)

Raised before a mode runs.

| `error` | Cause | Recovery |
|---|---|---|
| `unauthorized` | A request that needs an admin or trusted caller (server-local file paths, token management) came from an untrusted address without a global token. | Use a global `rwx` token or a trusted IP. |
| `server at capacity` plus `max_concurrent_queries` | `MAX_CONCURRENT_QUERIES` queries are already running. | Retry with backoff, or raise `MAX_CONCURRENT_QUERIES`. |
| `request too long` | The CLI built a `get-file` request longer than its buffer (dir/object/filename too long). | Shorten the names. |
| `Unknown mode: <mode>` | `mode` names no known command. | Fix the spelling; see the mode list in [overview](../query-protocol/overview.md). |
| `Missing mode, dir, or object` | The request lacks one of the three required members. | Add it. |
| `Missing dir` | `dir` absent where required. | Add `dir`. |
| `dir is required` | A schema mode (for example `list-objects`, `create-object`) had no `dir`. | Add `dir`. |
| `object is required` | A schema/maintenance mode had no `object`. | Add `object`. |
| `unknown dir`, `"dir":"<name>"` | `dir` is not in `dirs.conf`. | `add-dir` it, or fix the name. |
| `object not open` | The object exists in `schema.conf` but its slotcask handle is not open (it failed to load at startup). | Check the startup log; `reindex` or restore the object. |
| `object lock unavailable` | The per-object lock could not be taken for the request. | Retry. |
| `objlock_rdlock failed for <mode>` | The shared object lock could not be taken (shutdown in progress or resource exhaustion). | Retry. |
| `objlock_rdlock failed for describe-object` | `describe-object` could not take the shared object lock. | Retry. |
| `objlock_wrlock failed for drop-object` | `drop-object` could not take the exclusive object lock. | Retry. |
| `offset must be a non-negative integer` | `offset` below zero on a read mode. | Send `0` or a positive offset. |
| `json build failed` | The CLI could not assemble a JSON request or response (allocation failure). | Retry; check memory. |
| `cannot connect to port <N>` | The CLI could not reach the daemon. | Check `./shard-db status` and `PORT`. |
| `cannot open output <path>` | The CLI `get-file` could not create its output file. | Check the path and permissions. |
| `cannot set output mode <path>` | The CLI `get-file` could not copy the existing destination file's mode onto its temp file. | Check ownership/permissions. |
| `source file not found: <path>` | The CLI `put-file` source path does not exist. | Fix the path. |
| `server-local file paths require a trusted address or a global admin token; send the data inline` | `path`/`file` (server-local file) was supplied by an untrusted caller. | Send the data inline, or use a trusted address or global admin token. |
| `out of memory` | An allocation failed while serving the request (also used by many query and schema paths). | Reduce the request size; check server memory. |
| `oom` | Same, from a path that does not name its site. | Same. |
| `invalid base64 in response` | The CLI could not decode a `get-file` response. | Retry; report if reproducible. |

### Single-record writes and reads (insert / update / delete / get / exists)

| `error` | Cause | Recovery |
|---|---|---|
| `Missing key` | `insert`/`update`/`delete`/`get` without `key`. | Add `key`. |
| `Missing key or value` | A write without `key` or `value`. | Add both. |
| `Missing value` | `insert`/`update` without `value` (the CLI used to send `data`; the field is `value`). | Send `value`. |
| `Missing keys` | A multi-key read without `keys`. | Add `keys`. |
| `Missing key or keys` | `get`/`exists` with neither `key` nor `keys`. | Provide one. |
| `Missing key for auto_key=uuid object` | `update`/`delete` (or an insert with a CAS guard) on an `auto_key=uuid` object without a key. | Send the key; only `insert` can omit it. |
| `Missing key for auto_key=seq object` | Same for `auto_key=seq(...)`. | Send the key. |
| `Missing key for update (auto_key never fires on update)` | `update` always needs the key, even on an auto-key object. | Send the key. |
| `Invalid key for auto_key=uuid: must be 36-char dashed UUID` | A supplied key on an `auto_key=uuid` object is not a dashed UUID. | Use the 36-character form. |
| `Invalid key for auto_key=seq(...): must be strict decimal int64` | A supplied key on an `auto_key=seq` object is not a strict decimal int64. | Send digits only. |
| `if predicate not compatible with auto-generated key` | An `if` guard that needs an existing record was combined with a key the server must generate. | Supply the key, or drop the guard. |
| `random source unavailable (uuid key generation failed)` | The OS random source failed while generating a UUID key. | Retry; check `/dev/urandom` access. |
| `sequence_next failed for [<name>]` | The sequence file could not be advanced (lock or filesystem error). | Check `$DB_ROOT/<dir>/<obj>/sequences` permissions and space. |
| `auto_key_generate called on AK_NONE object` | Internal: key generation was requested on an object without `auto_key`. | Report as a bug. |
| `Not found` | `update` of a key that does not exist (missing handle or dry-run lookup; older plain-text form of the `not_found` status). | Treat as absent. |
| `Object not found` | The object handle could not be resolved for a read. | Check the dir/object names. |
| `upsert failed` | The single-write transaction did not commit and was safe to retry (no marker of this write was published). | Retry. |
| `invalid OLD generation or value` | An `if` guard's old-value form could not be decoded. | Fix the guard (see [CAS](../query-protocol/cas.md)). |
| `invalid typed condition` | An `if` guard condition is malformed for the field type. | Fix the condition. |
| `invalid typed record` | A stored or supplied record does not match the object's packed schema. | Check the value; `vacuum-check` if stored data is suspect. |
| `Cannot open shard` | The kf shard for the key could not be opened. | Check disk and permissions; restart. |
| `corrupt record or storage read failed` | A read hit a malformed record or an I/O error. | Check the disk; `vacuum-check`. |
| `invalid read request` | A typed read request had a malformed member. | Fix the request. |
| `key must be a string` | A single-key `get`/`exists`/write request carried `key` as a non-string JSON value. | Send the key as a JSON string. |
| `fields must be a string or array of field names` | `fields` on `get`/`fetch` was not a string or array of strings, was empty/odd (empty part), or repeated a field. | Send a comma-separated string or unique field-name array. |
| `unknown field '<name>' in projection` | A projected field in `get`/`fetch` names no live schema field. | Fix the name or omit `fields`. |
| `fields is not supported with keys` | Multi-get (`keys:[...]`) carried `fields`. | Drop `fields`; project single-key `get` only. |
| `keys must be an array of strings` | Multi-key `get`/`exists`/`not-exists` `keys` is not a JSON array of strings. | Send `["k1","k2"]`. |
| `invalid key at index <N>: <reason>` | Multi-key `get`/`exists`/`not-exists` element N is not a valid key (`key must be a string`, `key must not be empty`, `invalid key`, an `auto_key` uuid/seq parse reason, or `key too long`). | Fix that element. Keys longer than `max_key` (but within the storage ceiling) instead answer `null`/`false` like the single form. |
| `invalid JSON string` | A quoted field value has a malformed JSON escape, including a lone or mispaired surrogate. Nothing is stored. | Send valid UTF-8 or a complete surrogate pair. |
| `query timed out` | The read exceeded `TIMEOUT`/`timeout_ms` (this wording is used by the typed read and CSV paths). | Narrow the request or raise the timeout. |
| `query memory buffer exceeded or allocation failed` | The typed read buffer crossed `QUERY_BUFFER_MB` or an allocation failed (including a `fetch` keyset selection heap over budget). | Request fewer fields/rows; use a smaller page/offset. |

### Bulk insert, delete and update

Complements the table above for bulk modes.

| `error` | Cause | Recovery |
|---|---|---|
| `bulk-insert requires records or file` | Neither `records` nor `file` given. | Provide one. |
| `bulk-delete requires keys or file` | Neither `keys`, `file` nor `criteria` given. | Provide one. |
| `bulk-update requires criteria+value, records, or file` | None of the three bulk-update forms was given. | Provide one. |
| `bulk-update-json requires typed fields (fields.conf)` | The object has no typed schema. | Create the object with `fields`. |
| `Delimited import requires typed fields (fields.conf)` | Delimited bulk insert on an object without a typed schema. | Create the object with `fields`. |
| `Delimited update requires typed fields (fields.conf)` | Same for delimited update. | Same. |
| `file is required` | A file-based bulk mode had no `file`. | Add `file`. |
| `Cannot open file` | The bulk `file` could not be opened. | Check path and permissions. |
| `Cannot stat file` | The bulk `file` could not be stat'ed. | Check path and permissions. |
| `Empty file` | The bulk file is empty. | Send data. |
| `Empty input` | The bulk body is empty. | Send data. |
| `invalid packed bulk input` | The packed bulk-insert parser rejected the payload. | Fix the records; see [bulk.md](../query-protocol/bulk.md). |
| `invalid packed update source` | The packed update source is malformed. | Fix the source. |
| `cannot read packed insert source within query memory limit` | The bulk source exceeds the memory budget. | Split the file. |
| `out of memory (query memory budget exceeded: needs about N MB, raise QUERY_BUFFER_MB or reduce the request size)` | A bulk insert/update (or criteria-update chunk) was refused by the up-front reserve check before any record was written. `N` is the rounded-up need. | Split the request, reduce record sizes, or raise `QUERY_BUFFER_MB`. |
| `typed condition evaluation failed`, with `matched`/`deleted`/`skipped`/`errors` | A criteria evaluation failed part-way through a bulk delete. | Inspect the counters, then retry the remainder. |
| `oom: bulk_delete_criteria` | Allocation failed while planning a criteria delete. | Narrow the criteria; retry. |
| `oom: bulk_delete_criteria buckets` | Same, in the bucket table. | Same. |
| `oom: bulk_delete_criteria workers` | Same, in the worker contexts. | Same. |
| `bad criteria: <detail>` | The `criteria` tree failed to parse (shared by find, count, aggregate, bulk modes). Distinct detail messages: `criterion needs field and op` (missing field or op), `criterion value missing` (required value/value2 absent), `criterion value must not be null` (raw JSON `null` operand), `unknown operator '<x>'`, `invalid criterion: missing field, op or value` (other malformed criterion). | Fix the criteria. |

### Find, count, fetch and cursor

| `error` | Cause | Recovery |
|---|---|---|
| `offset must be a non-negative integer` / `offset out of range` | `offset` is not a non-negative JSON integer or decimal string, or exceeds `INT_MAX`. | Pass a valid offset. |
| `offset cannot be combined with cursor` | `find` or `fetch` with both `cursor` and a positive `offset` (`offset:0` or absent is allowed; CSV + `cursor:null` treats the cursor as absent). | Drop `offset` (use the cursor token to resume) or use offset paging without `cursor`. |
| `invalid cursor` | `fetch` cursor is not an opaque `k1:<splits>:<shard>:<32 lowercase hex>` token: an old numeric cursor, `""`, `"null"`, a non-string non-null JSON value, malformed hex/length/case, or shard >= splits. | Use the `cursor` string from the previous response verbatim (or `null`/omit for page 1). |
| `cursor is stale: object was resharded; restart the walk` | A well-formed `fetch` token names a different `splits` count than the live object (vacuum `--splits` or auto-reshard happened). | Restart the walk from the beginning. |
| `cursor cannot be combined with format csv` | `fetch` with `format:"csv"` and any non-null cursor. CSV is offset-only. | Drop `cursor`, or use a JSON format. |
| `fetch does not support criteria; use find` | `fetch` carried `criteria`. | Use `find` (which supports criteria) or drop `criteria`. |
| `fetch does not support join; use find` | `fetch` carried `join`. | Use `find` or drop `join`. |
| `limit must be a non-negative integer` / `limit out of range` | `limit` is not a non-negative JSON integer or decimal string, or exceeds `INT_MAX`. `limit:0` still means the default. | Pass a valid limit. |
| `order must be asc or desc` | `order` is not `asc`/`desc` (case-insensitive). | Use `asc` or `desc`. |
| `format must be rows, csv, or dict` | `format` on `find`/`fetch`/`keys`/`get`/`exists`/`not-exists` is not one of those values (or is JSON `null`). | Use a supported format or omit it. |
| `delimiter must be a single character` | `delimiter` on `find`/`fetch`/`keys` or multi-key `get`/`exists`/`not-exists` does not decode to one byte other than `"`/CR/LF (two-character `\t` text and a real TAB both mean TAB). | Use one delimiter character. |
| `excludedKeys must be a string or array of strings` | `excludedKeys` is a number/boolean/null/object, or an array with a non-string element. | Send a key string or an array of key strings. |
| `order_by must not contain duplicate or empty fields` | `order_by` is empty, has an empty part, or repeats a field (ignoring per-part `:asc`/`:desc`). | Remove the empty/duplicate field. |
| `invalid cursor value for order_by field '<name>'` | A cursor component is not parseable as that order_by field's type. | Use the cursor exactly as returned. |
| `query_timeout` | Statement deadline expired. Before the first find row it is the only response document; after rows envelope formats stay unterminated and CSV closes. For a bulk write: time ran out before the first write; nothing was written. | Raise `TIMEOUT`/`timeout_ms` or narrow the query. |
| `internal error` | A find failure with no specific error document before the first row. | Retry; report if persistent. |
| `cursor requires order_by` | `cursor` set without `order_by`. | Add an indexed `order_by`. |
| `cursor requires order_by field to be indexed` | `order_by` is not an indexed field. | Add the index. |
| `cursor requires a btree index on the order_by field (this field has a bitmap index)` | Cursor `order_by` has only a bitmap index (no ordered walk). | Add a btree index on the field. |
| `cursor with format=csv is not supported` | Cursor pagination cannot stream CSV. | Drop `format` or the cursor. |
| `cursor with join is not supported` | Cursor pagination does not combine with `join`. | Drop one. |
| `cursor pagination requires one shared order direction across all order_by fields` | Mixed `:asc`/`:desc` in a cursor request. | Use one direction. |
| `cursor order_by value has a malformed JSON escape` | A cursor token's value could not be unescaped. | Use the cursor exactly as returned. |
| `multi-field order_by requires a composite index` | No exact composite index for the `order_by` fields. | Create it with `add-index a+b`. |
| `multi-field order_by requires all but the last field to be fixed-width (non-varchar)` | Variable-width leading fields cannot be cursor-ordered. | Reorder or drop the cursor. |
| `format=dict is not supported with join` | `format:dict` with `join`. | Use the default or `rows` format. |
| `total with format=csv is not supported` | `total` requested with CSV output. | Drop one. |
| `invalid join array` | `join` is not an array of join objects. | Fix the request. |
| `invalid index criterion` | An indexed criterion could not be evaluated against its index. | `reindex` the field. |
| `index candidate construction failed` | Building the candidate set from an index failed (allocation or shard error). | Retry; narrow the criteria. |
| `bitmap index unavailable` | A bitmap-planned query lost its bitmap (repair disabled). | `reindex` the object. |
| `ordered query failed: <strerror>` | An ordered index walk failed with the OS error shown. | Check the disk; `reindex` if the index is damaged. |
| `query memory buffer exceeded; narrow the criteria` | A `find`/`count` buffer crossed `QUERY_BUFFER_MB`. | Narrow or paginate. |
| `CSV response allocation or buffer limit exceeded` | The CSV buffer exceeded its limit. | Select fewer rows/fields. |
| `CSV selector or key exceeds limit` | A CSV field selector or key is over the length limit. | Shorten it. |
| `CSV storage read failed` | A record read failed while producing CSV. | Retry; check the disk. |
| `invalid packed CSV record or schema` | A stored record does not decode against the packed schema. | `vacuum-check`. |
| `invalid packed CSV request` | The CSV request has a malformed member. | Fix the request. |
| `query memory buffer exceeded; reduce CSV rows or projection` | CSV output crossed `QUERY_BUFFER_MB`. | Reduce rows or fields. |

### Joins

Precedence: join grammar validation and the remote-object existence check run at
dispatch, after the mode/auth checks and before the find parameter errors
(offset, limit, order, format, `excludedKeys`, `order_by` syntax), so a missing
remote answers `join remote object [x] not found` ahead of those; inside `cmd_find_do_impl` schema resolution runs before the
cursor branch, so an invalid join answers its join error first, then
`cursor with join is not supported`, then `order_by is not supported with join`
(or `format=dict is not supported with join`). A cursor request with `join`
still gets `cursor with join is not supported`.

| `error` | Cause | Recovery |
|---|---|---|
| `join is only supported with find` | A `join` member (any value, including `null`) is present on a JSON mode other than `find`/`fetch`, or on NQL count/aggregate/`--explain`; JSON `find` with `explain:true` too. | Use `join` only on `find` (drop `explain` for joined queries). |
| `fetch does not support join; use find` | `fetch` carried `join`. | Use `find` or drop `join`. |
| `order_by is not supported with join` | `order_by` (string, array or with `order`) combined with `join` (JSON or NQL). | Drop `order_by`; join paging is unordered `offset`/`limit`. |
| `format=dict is not supported with join` | `format:dict` with `join` (JSON or NQL). | Use the default/`rows`/`csv` format. |
| `cursor with join is not supported` | Cursor pagination combined with `join`. | Drop one. |
| `join must be a non-empty array` | `join` is `[]`, `null`, `{}`, `""` or not an array. | Send a non-empty array of join objects (or omit `join`). |
| `join entries must be objects` | A join array element is not a JSON object. | Fix the entry. |
| `invalid join entry` | A join object is not valid JSON: unterminated, a missing or doubled comma, a raw control character in a string, or a malformed `fields` array. | Fix the JSON. |
| `invalid join array` | Missing/extra comma or malformed separator between join entries. | Fix the array. |
| `unterminated join array` | The join array is not closed. | Fix the JSON. |
| `trailing garbage after join array` | Data follows the closing `]` of the join value. | Remove it. |
| `too many joins (max 16)` | More than 16 join entries (JSON or NQL). | Split into multiple queries or drop joins. |
| `join entry too long` | One JSON join entry is at least `MAX_LINE` (65536) bytes. | Shorten the entry. |
| `join token too long` | An object/local/remote/`as` token or NQL field name exceeds 255 bytes. | Shorten it. |
| `too many fields` | A join's `fields` has more than 256 entries (including `key`). | Project fewer fields. |
| `join fields too long` | An NQL join `fields` list exceeds 1023 bytes. | Shorten the list or use the JSON form. |
| `duplicate key in join entry` | A JSON join entry repeats a member name. | Send each member once. |
| `join entry requires object, local, and remote` | A required key is missing or empty. | Provide all three. |
| `invalid join object` / `invalid join object [<name>]` | `object` is not a string, empty, too long, or fails `is_valid_object` (no `/`, `\`, `:`, leading dot, control chars; <=255 bytes). | Use a valid object name. |
| `invalid join local field` / `join local field [<name>] not found` | `local` is not a string, empty, or not a live driver field (or a composite part is unknown/empty; `"key"` is not a field). | Fix the driver field name(s). |
| `invalid join remote field` / `join remote field [<name>] invalid` | `remote` is not a string, empty, or has an empty composite part. | Fix the remote field name. |
| `invalid join 'as'` / `invalid join 'as' [<name>]` | Explicit `as` is not a string, empty, longer than 64 chars, or contains characters outside `[A-Za-z0-9_-]`. | Use `[A-Za-z0-9_-]{1,64}`. |
| `invalid join type` | `type` is not the exact string `inner` or `left` (absent defaults to inner; `null`/other values rejected). | Use `inner` or `left`. |
| `unknown key in join entry` | A join object contains a key other than `object`/`local`/`remote`/`as`/`type`/`fields` (e.g. `typ`, `feilds`, nested `join`/`criteria`). | Remove/fix the key. |
| `join fields must be an array` | `fields` is not a JSON array (string, number, object, null). | Send an array of strings. |
| `join fields must be a non-empty array` | `fields:[]`. | List at least one field/`key` or omit `fields`. |
| `join field must be a string` / `join field must be a non-empty string` | A `fields` element is not a string / is `""`. | Use unique non-empty field-name strings. |
| `join field too long` / `invalid join field` | A `fields` name is longer than 255 bytes or contains a control character, or (NQL) the list has an empty element such as a trailing comma. | Use a valid field name (1-255 bytes, no control chars). |
| `invalid join fields array` | Malformed `fields` array that still passes the entry-level JSON check (rare: JSON syntax errors inside `fields` are now reported as `invalid join entry`). | Fix the array. |
| `duplicate join field [<name>]` | The same field appears twice in `fields` (including `["key","key"]`, JSON or NQL). | Remove the duplicate. |
| `join composite field arity mismatch` | Composite `local` and `remote` have different `+` part counts. | Match the arities. |
| `composite local field cannot join remote 'key'` | Composite `local` paired with `remote:"key"`. | Use a single driver field for key joins or a composite remote field. |
| `join 'as' [<as>] collides with driver object name` | A join alias equals the driver object's name. | Rename the alias. |
| `duplicate join 'as' [<as>]` | Two joins share an alias. | Use distinct aliases. |
| `join remote object [<obj>] not found` | The joined object does not exist in the same `dir`. | Fix the name or create it. |
| `join remote field [<obj>.<field>] must be 'key' or have a btree index` | The remote join field is neither `key` nor declared as a btree index (bitmap-only, trigram-only, unindexed, or after `remove-index`). Unreadable `index.conf` fails closed with this error. A btree index with zero records is valid and matches nothing. | Use `key` or add a btree index (`add-index <field>`). |
| `join field [<obj>.<field>] not found` | A projected remote field does not exist (or the quoted name is not found in the remote schema). | Fix the projection. |
| `composite projection field [<name>] not supported` | A composite-index field was named in the join projection. | Project the plain fields. |
| `invalid join specification` | Fallback when an escaped join error fragment does not fit its buffer. | Shorten the offending name. |

### Aggregate

| `error` | Cause | Recovery |
|---|---|---|
| `Missing aggregates` | `aggregate` without `aggregates`. | Provide at least one. |
| `unknown aggregate function '<fn>'` | An aggregate spec's `fn` is not count/sum/avg/min/max (the name is echoed with non-printable and quote characters replaced by `?`). | Use a supported function. |
| `No valid aggregates` | `aggregates` is `[]` (or the NQL aggregate list is empty). | Fix the entries. |
| `too many aggregates (max 32)` | More than `MAX_AGG_SPECS` (32) aggregate specs (JSON or NQL). | Split the query or drop specs. |
| `aggregates must be an array` | `aggregates` is present but not a JSON array. | Send an array of spec objects. |
| `aggregate spec requires fn` | A spec entry omits `fn` (or has `"fn":""`). | Add `fn: count/sum/avg/min/max`. |
| `aggregate spec object too long (max 1023 bytes)` | One spec object exceeds the 1024-byte parser buffer. | Shorten the spec/alias. |
| `invalid aggregate spec` | A spec entry is malformed/truncated JSON or has an empty list member. | Fix the JSON. |
| `aggregate field name too long` | A spec's `field` exceeds 255 bytes. | Use a real field name. |
| `unknown aggregate function '<fn>'` | Not one of count/sum/avg/min/max. | Fix the function. |
| `aggregate <fn> requires a field` | `sum`/`avg`/`min`/`max` has an empty or missing `field` (including NQL `sum()`). | Name the field to aggregate. |
| `aggregate alias must not be empty` | An explicit `alias` is `""` (and cannot default). | Give a non-empty alias or omit it. |
| `aggregate alias too long (max 255 bytes)` | An explicit or derived alias exceeds 255 bytes. | Shorten the field/alias. |
| `duplicate aggregate alias '<a>' (give one of the specs a distinct alias)` | Two aggregate specs resolve to the same alias (including two bare `count` specs and NQL `count(),count()`). | Give each spec a unique `alias` (JSON only; NQL cannot alias). |
| `alias contains an unsupported character` | An alias contains `"`, `\`, or a control character (aliases are printed unescaped). | Rename the alias. |
| `alias '<a>' collides with a group_by field` | An aggregate alias equals a `group_by` field name. | Rename the alias or the group field. |
| `group_by must be an array of unique field names` | `group_by` is not an array of unique non-empty (<256-byte) field strings, or a single non-empty string (also returned for `"group_by":""`, `null`, objects, numbers, duplicates, empty/non-string members). | Fix `group_by`. |
| `limit must be a non-negative integer` / `limit out of range` | `limit` is not a JSON integer or digit-only string in `[0, INT_MAX]`. | Send a non-negative integer. |
| `order must be asc or desc` | `order` is not `"asc"`/`"desc"` (case-insensitive). | Fix the direction. |
| `format must be rows or csv` | Aggregate `format` is neither `rows` nor `csv` (`dict` is rejected). | Fix the format. |
| `delimiter must be a single character` | `delimiter` is not a single valid CSV delimiter byte. | Use one character (or `\t`). |
| `total must be true or false` / `explain must be true or false` | `total`/`explain` is not a JSON boolean or the strings `"true"`/`"false"` (null, numbers, `"yes"` etc. error). | Send a boolean or `"true"`/`"false"`. |
| `bad having: <detail>` | `having` failed to parse. | Fix it. |
| `invalid having condition` | A `having` condition is malformed. | Fix it. |
| `unknown field '<name>' in order_by (no matching field, alias, or group_by)` | `order_by` names no known field, aggregate alias, or group_by field (now checked on every path, including whole-table fast paths). | Order by a known alias/field. |
| `order_by '<name>' is not a group_by field or aggregate alias` | With `group_by`, `order_by` names a typed field that is not in `group_by` and not an alias. | Add it to `group_by` or order by an alias/group field. |
| `group_by value exceeds aggregate key limit (511 bytes per value, 4096 bytes per composite key) or contains NUL` | A group key is too long or has a NUL byte. | Group on a shorter field. |
| `aggregate result out of range` | A sum/avg overflowed the result type. | Narrow the rows or cast to a wider type. |
| `aggregate storage access failed` | A record read failed during the scan. | Retry; check the disk. |

### Schema: create-object, fields and indexes

| `error` | Cause | Recovery |
|---|---|---|
| `object already exists` | `create-object` for a name that has a `schema.conf` line or a leftover tree. | Pick another name or `drop-object` first. |
| `fields is required — e.g. [...]` | `create-object` without `fields`. | Provide fields. |
| `fields array is empty — at least one typed field required` | `fields` is `[]`. | Provide at least one. |
| `invalid fields array, duplicate field or field definition longer than limit` | A field spec is malformed, duplicated or too long. | Fix the specs. |
| `Missing 'fields' array` | `add-field`/`edit-field` batch without `fields`. | Add it. |
| `No fields in 'fields' array` | Empty batch. | Add entries. |
| `Missing field or fields` | `remove-field`/`rename-field` without a target. | Add one. |
| `Missing 'old' or 'new' field name` | `rename-field` missing a name. | Add both. |
| `Old and new names are identical` | `rename-field` to the same name. | Pick a new name. |
| `No fields specified` | No field names supplied (index/field batch). | Add fields. |
| `Invalid field name (no :, +, /, spaces)` | Reserved character in a field name. | Use `[a-zA-Z0-9_-]`. |
| `Field name too long` | Field name over the limit. | Shorten it. |
| `Invalid field declaration: <spec>` | A field declaration does not parse. | Fix the spec. |
| `Invalid field line: <line>` | A `fields.conf` line does not parse. | Repair `fields.conf`. |
| `Invalid field line, Duplicate field or field definition longer than limit` | A batch element failed the same checks. | Fix the batch. |
| `Invalid packed field declarations: <detail>` | The declared fields cannot form a packed schema. | Fix the declarations. |
| `invalid packed field declarations: <detail>` | Same, at `create-object`. | Same. |
| `packed schema exceeds the maximum slot size` | The summed field widths exceed the slot-size limit. | Drop or shrink fields. |
| `random(N) requires 1 <= N <= 256 in: <spec>` | `default=random(N)` out of range. | Use 1..256. |
| `Duplicate field [<name>] in request` | The same name twice in one batch. | Remove the duplicate. |
| `Field [<name>] already exists / is already removed / ...` | The named field already exists, was already removed, or is otherwise unusable for the operation (the message after the bracket says which). | Choose another name or skip the step. |
| `Field '<name>' is NOT NULL and has no default; existing rows cannot be backfilled` | `add-field` of a NOT NULL field without a default on a non-empty object. | Give it a default. |
| `Cannot add field with ':removed' marker` | A field spec carries the reserved `:removed` marker. | Remove the marker. |
| `Cannot edit with ':removed' marker; use remove-field` | `edit-field` tried to tombstone a field. | Use `remove-field`. |
| `Cross-type edit refused for [<name>]; ...` | `edit-field` changing the type family. | Add a new field and migrate. |
| `Duplicate edit for field [<name>]` | Two edits for one field in a batch. | Merge them. |
| `enum edit refused for [<name>]: ...` | An enum edit that removes/shrinks values or narrows 2 bytes to 1. | Append values only. |
| `enum edit for [<name>]: internal value list corrupt at position N` | The stored enum list is inconsistent. | Restore from backup; report. |
| `enum field [<name>]: default value "..." is not in the declared value list` | An enum default is not one of its values. | Fix the default. |
| `Too many fields (max N)` | More than `MAX_FIELDS` fields. | Fewer fields. |
| `Too many fields in one edit (max N)` | Batch over the per-edit limit. | Split it. |
| `compact refused: every field is tombstoned; an object needs at least one field` | `vacuum`/compaction would leave zero live fields. | Add a field first. |
| `fields.conf missing for [<obj>]` | The object has no `fields.conf` (`vacuum` used to answer the unnamed `fields.conf missing`). Other load failures have their own rows below. | Restore it from backup. |
| `fields.conf not found for object [<obj>]` | Same, in the loader. | Same. |
| `fields.conf line exceeds N bytes` | A line is over the length limit. | Shorten it. |
| `fields.conf contains a NUL byte; object [<obj>] is refused until the file is repaired` | A `fields.conf` line holds an embedded NUL byte (corruption or a bad hand edit). The line is never truncated or merged with the next one; describe-object, rename-field and remove-field refuse too, and nothing is rewritten. `truncate`, `vacuum` compact/splits (incl. auto-vacuum/auto-reshard), add-field and edit-field check the **live file on disk** with the loader's full parse (so a change made after the schema was cached is caught) and refuse before any rebuild transaction starts; `rebuild_txn_begin` also checks its copy (`fields.conf.rollback`) and refuses, leaving nothing staged. Requests on the object fail because the schema does not load. | Stop the daemon, remove the NUL byte from `fields.conf` (for example `tr -d '\000'` into a copy, then check the lines), restart. |
| `fields.conf line exceeds 65535 bytes; object [<obj>] is refused until the file is repaired` | `fields.conf` holds a line of 64 KiB or more. When the same line also holds a NUL byte, this error is the one reported. `truncate`, `vacuum` compact/splits (incl. auto-vacuum/auto-reshard), add-field and edit-field check the **live file on disk** with the loader's full parse (so a change made after the schema was cached is caught) and refuse before any rebuild transaction starts; `rebuild_txn_begin` also checks its copy (`fields.conf.rollback`) and refuses, leaving nothing staged. Requests on the object fail because the schema does not load. | Stop the daemon, shorten or remove the line, restart. |
| `fields.conf of object [<obj>] cannot be read or parsed (see the error log); refusing` | `fields.conf` cannot be opened or read (I/O error), the object's `schema.conf` line is unusable, or the schema cache is full; the error log names the cause. `truncate`, `vacuum` compact/splits (incl. auto-vacuum/auto-reshard), add-field and edit-field check the **live file on disk** with the loader's full parse (so a change made after the schema was cached is caught) and refuse before any rebuild transaction starts; `rebuild_txn_begin` also checks its copy (`fields.conf.rollback`) and refuses, leaving nothing staged. Requests on the object fail because the schema does not load. | Fix the cause named in the error log, retry. |
| `fields.conf has a field line that does not parse (unknown type or invalid modifier); object [<obj>] is refused until the file is repaired` | A field line reads fine but does not parse: an unknown type, a zero size, or a contradictory nullability modifier (for example `b:int:not_null:nullable`). `truncate`, `vacuum` compact/splits (incl. auto-vacuum/auto-reshard), add-field and edit-field check the **live file on disk** with the loader's full parse (so a change made after the schema was cached is caught) and refuse before any rebuild transaction starts; `rebuild_txn_begin` also checks its copy (`fields.conf.rollback`) and refuses, leaving nothing staged. Requests on the object fail because the schema does not load. | Fix the line by hand (the error log names the field), restart. |
| `fields.conf does not bind to a valid packed layout; object [<obj>] is refused until the file is repaired` | Every line parses but the declarations do not form a valid packed layout (for example a file with no field line at all). `truncate`, `vacuum` compact/splits (incl. auto-vacuum/auto-reshard), add-field and edit-field check the **live file on disk** with the loader's full parse (so a change made after the schema was cached is caught) and refuse before any rebuild transaction starts; `rebuild_txn_begin` also checks its copy (`fields.conf.rollback`) and refuses, leaving nothing staged. Requests on the object fail because the schema does not load. | Restore `fields.conf` from a backup or fix the declarations, restart. |
| `fields.conf does not match the loaded schema; refusing to rebuild` | The on-disk `fields.conf` differs from the loaded schema. | Restart or `reindex`; do not hand-edit while running. |
| `Cannot write fields.conf.new` | The temp file for a field edit could not be created. | Check space and permissions. |
| `cannot write fields.conf` | `create-object` could not write `fields.conf`. | Same. |
| `Failed to rename fields.conf` | The atomic replace failed. | Same. |
| `Failed to rewrite fields.conf` | The rewrite failed. | Same. |
| `fields.conf was replaced but its directory sync failed; durability unconfirmed, retry the edit` | The new file is in place but the directory fsync failed. | Retry the edit. |
| `cannot write schema.conf` | The `schema.conf` editor could not publish the new line. | Check `DB_ROOT` space and permissions. |
| `cannot open schema.conf` | `schema.conf` could not be opened for index metadata. | Check permissions. |
| `invalid or unreadable schema declaration` | The schema declaration on `create-object` is malformed. | Fix the request. |
| `invalid field name [<name>]: ASCII letters, digits, '_', '-', '.'; must start with a letter, digit or '_'; at most 127 bytes` | A NEW field name (`create-object`, `add-field`, `rename-field` target) is outside the allow-list, is empty, longer than 127 bytes, or equals `index.conf` / starts with `index.conf.` (ignoring case). Names with `/`, `..`, `#`, spaces, quotes, `+`, `:` and non-ASCII are refused: a `../` name became an index directory outside the object, and a `#` name was dropped by the loader as a comment line. Existing fields with other names keep loading and can still be removed or renamed. | Choose a conforming name. |
| `Field [<name>] already exists (names are compared ignoring case)` / `duplicate field [<name>] (names are compared ignoring case)` | A new name equals an existing active field, or another name in the same request, ignoring ASCII case (`Name` and `name` share one index directory on case-insensitive filesystems). A case-only rename (`name` to `Name`) is refused for the same reason. | Pick a different name; to change case, add a new field, copy the data and remove the old one. |
| `duplicate index spec [<spec>]` | `create-object` lists the same canonical index twice (`["a","a"]`, `["a","a:btree"]`, or a bool field bare and as `:bitmap`). | Remove the duplicate. |
| `indexes must be an array of strings` | `create-object` `indexes` is not a JSON array of strings (it used to be silently ignored or half-parsed). | Send `["a","b:bitmap"]`. |
| `max_key must be >= 0 (0 or absent uses the default)` / `splits must be >= 0 (0 or absent uses the default)` | `create-object` got a negative `max_key` or `splits` (it used to be silently replaced by the default). | Omit it or send a valid value. |
| `index field [<field>] not found` / `invalid index spec [<spec>]: empty or oversized field name` / `composite index [<spec>] repeats field [<field>]` | Wire `add-index` / `add-indexes` (and `create-object` indexes) name a missing or tombstoned field, a composite with an empty part, or a composite repeating a field. A missing field used to answer `index build failed ...: Input/output error`. Existing `index.conf` lines are never re-validated, so the internal rebuilds (`add-field`, `edit-field`, `vacuum`, `reindex`) keep working on legacy specs. | Fix the spec. |
| `ambiguous index [<name>]: matches <spec>, <spec>; name one of them exactly` | `remove-index <name>` (no suffix) matches several index lines (`name:bitmap` and `name:trigram`) and none is exactly `<name>`; a batch with one ambiguous item changes nothing. A request WITH a suffix matches exactly only. | Name the exact line (`name:trigram`). |
| `cannot update index.conf: <reason>` | `remove-field` / `rename-field` could not publish `index.conf`; nothing was changed. | Fix the cause (disk space, permissions) and retry. |
| `cannot write fields.conf: <reason>` | `remove-field` / `rename-field` could not publish `fields.conf` (checked write plus durable publish); `fields.conf` is unchanged and the original `index.conf` was restored. If the restore also failed the text adds `index specs could not be restored: run add-index`. | Fix the cause and retry; run `add-index` for lost specs if told to. |
| `renamed field; index [<dir>] could not be moved (<reason>); run add-index for: <specs>` / `renamed; index specs not restored (<reason>): run add-index for: <specs>` | `rename-field` renamed the field but could not move an index directory or publish the new specs. Nothing is renamed back: the field is unindexed (queries scan and stay correct). | Run `add-index` for each listed spec. |
| `cannot clear stale index entries for [<name>]: <reason>` / `cannot clear stale index entries for the new field: <reason>` | Before a name becomes a live field (`add-field`, `rename-field` target) stale `index.conf` lines and index directories naming it are removed (including `.spill_*` leftovers of crashed builds); this failed and the command did nothing. | Fix the cause and retry. |
| `Failed to read index.conf: <reason>` | `remove-index` could not read `index.conf`. | Fix the cause and retry. |
| `invalid or unreadable index declaration` | The index declaration is malformed. | Fix it. |
| `invalid dir name (no /,...)` | `create-object` `dir` is not a plain name. | Use a plain tenant name. |
| `invalid object name` | Object name empty or reserved. | Pick another. |
| `invalid object name (no /,...)` | Unsafe object name (slash, colon, leading dot, control chars, over 255 bytes). | Use a plain name. |
| `storage_version is not configurable; objects are always v2 (slotcask)` | `create-object` set `storage_version`. | Omit it. |
| `Unknown auto_key mode '<mode>'` | `auto_key` is not `uuid` or `seq(<name>)`. | Fix it. |
| `Invalid auto_key=seq(...) form; expected seq(<name>)` | Malformed `seq(...)`. | Use `seq(name)`. |
| `auto_key=seq(): sequence name is empty` | `seq()` without a name. | Name it. |
| `Invalid sequence name in auto_key=seq(...)` | Disallowed characters in the sequence name. | Use `[a-zA-Z0-9_-]`. |
| `auto_key=seq(<name>): name too long (max N)` | Sequence name over the limit. | Shorten it. |
| `auto_key=seq(...) requires max_key>=8 (got N)` | Seq keys are 8 bytes. | Raise `max_key`. |
| `auto_key=uuid requires max_key>=16 (got N)` | UUID keys are 16 bytes. | Raise `max_key`. |
| `bitmap cap N out of range [2, M] in "<spec>"` | A bitmap `cap` is outside its allowed range. | Use a value in range. |
| `bitmap index requires bool, varchar or enum field (got ...)` | A bitmap index on another type. | Use a btree index. |
| `trigram index requires varchar field (got ...)` | Trigram on a non-varchar. | Use varchar. |
| `composite indexes are btree-only (got ...)` | A composite index with a `:bitmap`/`:trigram` kind. | Use a btree composite. |
| `index field "<f>" ...` | An index spec names a missing or unsuitable field. | Fix the spec. |
| `invalid index spec "<s>"` | An index spec is malformed. | Fix it. |
| `invalid index spec (empty or >255 chars)` | Empty or over-long spec. | Fix it. |
| `too many index specs (max N)` | Over the per-request limit. | Split. |
| `add-indexes: unknown field "<f>"` | `add-indexes` names a missing field. | Fix it. |
| `unknown field "<f>"` | An index operation names a missing field. | Fix it. |
| `OOM building bitmap prealloc task list` | Allocation failed while preparing bitmaps. | Retry. |
| `Failed to open slotcask for pre-flight` | A pre-flight check on `edit-field` could not open the store. | Check the object. |
| `slotcask_open failed for <dir>/<obj> (<errno text>); the half-created object was removed …` | `create-object` could not build the keyfiles (for example `No space left on device` from the block reservation). The half-created object was removed through the drop-object journal; a leftover that could not be removed immediately is finished at the next start. | Free space and retry; if the name is still reported busy, restart first. |
| `slotcask_open failed for <dir>/<obj> and the rollback failed; remove the object manually` | The same failure, and the rollback itself failed. | Remove the object directory and its `schema.conf` line manually. |
| `slotcask_open failed for <obj>` | The store could not be opened. | Check the object directory. |
| `slotcask open failed` | Same, in a maintenance mode. | Same. |
| `Failed to begin rebuild transaction` | A field rebuild could not start its transaction directory. | Check space and permissions. |
| `Object path too long` | Path exceeds the OS limit. | Shorten dir/object names. |
| `Failed to rewrite index.conf` | `index.conf` could not be rewritten. | Check space. |
| `Cannot write index.conf.new` | Temp file failed. | Same. |
| `cannot read index metadata: <strerror>` | `index.conf` is unreadable. | Check permissions. |
| `cannot allocate index build descriptors` | Allocation failure at `add-index`. | Retry. |
| `cannot load object schema for index build` | The schema for the index build could not load. | Check the object. |
| `index build failed for <field>: ...` | One field's build failed. | Retry; check the error text. |
| `index build failed; index metadata was not changed; one or more shards may already have been published` | A multi-field build failed after publishing some shards; metadata unchanged. | Rerun `add-index`/`reindex`. |
| `index shards published but index metadata update failed; retry add-index` | Shards are published but `index.conf` was not updated. | Retry `add-index`. |
| `reindex failed` | The reindex run failed. | Check the log; retry. |

### Maintenance (backup, vacuum, sequences, trigram)

| `error` | Cause | Recovery |
|---|---|---|
| `backup failed: cannot create backup directory: <strerror>` | The backup directory could not be created. | Check space and permissions. |
| `backup failed at <step>: <strerror>` | A backup step failed; the partial backup is removed. | Fix and retry. |
| `keyfile compaction failed` | `vacuum`'s keyfile compaction failed. | Check the log; retry. |
| `segment compaction failed` | Segment compaction failed. | Same. |
| `truncate refused: <reason>` | The object has an unfinished rebuild transaction, an interrupted restore stage or a legacy rebuild state (`restart the daemon to recover it, then truncate`), or `<obj>/data` is not a directory. Nothing was changed. | Restart so startup recovery finishes the earlier operation, then truncate again; repair a non-directory `data`. |
| `truncate failed: <strerror>` / `truncate failed: cannot begin rebuild transaction: <strerror>` | A check or the transaction start failed before any data moved. | Fix the cause and retry. |
| `truncate failed: <why>; original data restored` | A step of the truncate transaction failed (`cannot create the empty object: …`, `cannot rebuild empty indexes: …`, `cannot commit`); the rollback restored the old records, indexes and sequences. | Fix the cause and retry. |
| `truncate committed (all records and index entries removed) but the commit could not be made durable (directory sync failed: <strerror>); the object is already truncated, but a power loss before the storage error is resolved can roll it back, losing writes made after this truncate, until it is re-run successfully; sequences were not reset; re-run truncate once the storage error is resolved` | The object is empty but a power loss now could still roll the truncate back (and discard writes accepted since). Sequences keep their values so both outcomes stay consistent. | Resolve the storage error, then re-run `truncate`. |
| `truncate committed (all records and index entries removed) but the sequence reset failed: <strerror>; re-run truncate` | The data is gone; the sequences were not reset. | Re-run `truncate`. |
| `object has no typed schema` | A mode that needs `fields.conf` ran on an object without one. | Check the object. |
| `Unknown sequence action: <a>` | `sequence` action is not a known one. | Fix it. |
| `sequence reset failed: <strerror>` | The sequence file could not be reset. | Check permissions. |
| `sequence: fopen(<path>) failed: <strerror>` | The sequence file could not be opened. | Same. |
| `sequence: open(<path>) failed: <strerror>` | Same, low-level. | Same. |
| `missing spec; expected <field>:trigram` | `add-index` form needs `<field>:trigram`. | Fix the spec. |
| `only :trigram supported (got '<kind>')` | Unknown kind after the colon. | Use `:trigram`. |
| `invalid field name in spec` | The spec's field name is invalid. | Fix it. |
| `trigram requires varchar; field '<f>' ...` | Trigram on a non-varchar. | Use varchar. |
| `fsync failed` | A file operation's fsync failed. | Retry; check the disk. |
| `stat failed` | A file operation's `fstat` failed. | Retry. |
| `stored but durability unconfirmed` | `put-file` stored the file but could not fsync it. | Retry the put. |
| `deleted but durability unconfirmed`, `"filename"` | `delete-file` removed it but the directory sync failed. | Retry. |
| `unlink failed: <strerror>, "filename"` | `delete-file` could not remove the file. | Check permissions. |
| `put-file requires "data" (base64) or "path" (server-local)` | Neither source given. | Provide one. |
| `Missing file or data` | A delimited `bulk-insert`/`bulk-update` request with neither `file` nor `data`. | Provide one. |
| `invalid match mode (use prefix\|suffix\|contains\|glob)` | `list-files` `match` is not one of the four. | Use one. |

`recount` was removed in 2026.12.1 (use `count`); a `recount` request answers `Unknown mode: recount`.

A rebuild transaction (`vacuum compact`/`splits`, add-field, edit-field, `truncate`, auto-vacuum, auto-reshard) that fails
and whose rollback then also fails no longer replies `rollback incomplete, restart required` and keeps serving: the process
logs `REBUILD-TXN <db_root>/<object>: <op> failed (<why>) and the rollback could not be completed (<errno>); aborting,
startup recovery finishes the rollback` and aborts (the client sees the connection close with no reply; an embedded host
such as the npm package is terminated too). The next start completes the rollback or refuses to start with
`RECOVERY: rollback failed under <obj_dir>; preserving active state` in the error log (the line also names the
`.rebuild_txn.active/fields.conf.rollback` copy to repair when `fields.conf` does not load). **Stuck because the rolled-back
`fields.conf` does not load** (a `fields.conf` that does not load — NUL byte, a line of 64 KiB or more, an unparsable line — reached a transaction before
2026.12.1's checks; the rollback reindex then cannot run): repair `<obj_dir>/.rebuild_txn.active/fields.conf.rollback`, not the live
`fields.conf` — recovery copies the rollback file over the live one on every start — then start again; the rollback
completes and reindexes. Exception: when the rollback
completed and only removing the `.rebuild_txn.done` leftover failed, the process keeps serving, the client gets the
normal `<reason>; original data restored` reply, and the log carries the WARN `REBUILD-TXN <db_root>/<object>: <op>
failed (<why>); the rollback completed (original data restored) but removing <path> failed; the next rebuild of this
object or the next start removes it. While it cannot be removed, every later rebuild/truncate of this object fails and
the next start refuses to start; remove it by hand if the failure persists` (a start that still cannot remove it logs `RECOVERY: rollback completed under
<obj_dir> but <path> could not be removed` and refuses). A rollback whose index rebuild
could not be confirmed durable logs the WARN `rollback reindex durability unconfirmed for <db_root>/<object>; run
reindex on it once storage is healthy`.

### Auth, tenants and addresses

| `error` | Cause | Recovery |
|---|---|---|
| `Missing token` | `add-token`/`remove-token` without `token`. | Add it. |
| `Missing token or fingerprint` | `remove-token` needs one. | Add it. |
| `ambiguous fingerprint — multiple tokens match` | A fingerprint prefix matches several tokens. | Use a longer prefix. |
| `token store full (raise TOKEN_CAP)` | The token table is at `TOKEN_CAP`. | Raise `TOKEN_CAP`. |
| `token not removed (could not persist): <strerror>` | The token was kept because `tokens.conf` could not be rewritten. | Fix the file system; retry. |
| `Missing ip` | `add-ip`/`remove-ip` without `ip`. | Add it. |
| `IP table full` | The trusted-IP table is full. | Remove an entry. |
| `ip not persisted: <strerror>` | `add-ip` could not write `allowed_ips.conf`. | Fix the file system. |
| `ip not removed (could not persist): <strerror>` | `remove-ip` could not write it. | Same. |
| `Missing name or action` | `sequence` needs both. | Add them. |
| `add-dir failed` | The tenant directory could not be created. | Check permissions. |
| `remove-dir failed` | The tenant directory could not be removed. | Same. |
| `imported stream count differs from this host; explicit geometry import awaits migration integration` | `create-object` carried `declaration_layout` together with a `streams` value that differs from this host's stream count. | Omit `streams`, or use this host's count. |

### Dynamic error text (starts with a formatted value)

Dynamic error text (starts with a formatted value): some replies are built entirely from a runtime string (`{"error":"%s"}`), so there is no stable prefix. The text always comes from one of the families above: a criteria or index error from the planner, a validation message from the packed row/bulk parser, a cursor or order_by diagnostic, or `<sub>/ is not empty (use force=true to overwrite)` from restore. Match on the substring, not the start.

Replies whose text contains a pipe (cannot sit in a table cell):

- `invalid match mode (use prefix|suffix|contains|glob)`: `list-files` `match` is not one of `prefix`, `suffix`, `contains`, `glob`. Use one.

