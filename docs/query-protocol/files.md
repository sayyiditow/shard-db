# File storage

Upload and download arbitrary files (PDFs, images, CSVs, blobs) keyed by filename. Files live flat under `<obj>/files/<filename>` — the basename is the lookup key.

> **Upgrading from pre-2026.05.2?** Storage was previously bucketed at `<obj>/files/<XX>/<XX>/<filename>`. Current supported releases use the flat layout. Complete the documented 2026.08.2 compatibility step before opening with 2026.09.1; this release performs no startup migration.

Two variants for both upload and download:

1. **Bytes-in-JSON (base64) — remote-safe.** The default. Works from any host with TCP access to the server.
2. **Server-local path — zero-copy admin fast path.** Only useful when the caller can touch the server's filesystem.

Pick #1 unless you have a specific reason.

## Where files live

```
$DB_ROOT/<dir>/<obj>/files/
  hello.txt
  medium.bin
  small.bin
```

Flat — basename is the lookup key. No bucketing or sub-directories. `get-file` / `delete-file` / `get-file-path` all open `<files_dir>/<filename>` directly, no hashing.

Stored files are included in `backup` / `restore`: `backup` copies the `files/` directory, and `restore` replaces live `files/` from backups that carry the `"files":1` manifest marker (see [docs/operations/backup.md](../operations/backup.md)).

## put-file — bytes in JSON (remote-safe)

### Shape

```json
{
  "mode": "put-file",
  "dir": "<dir>",
  "object": "<obj>",
  "filename": "invoice.pdf",
  "data": "<base64-encoded-bytes>",
  "if_not_exists": true
}
```

- `filename` — plain basename. No `/`, `\`, `..`, control chars, ≤255 bytes. The reserved upload-temp shape `.upload-tmp.<digits>.<digits>` is refused. Path-traversal attempts return `{"error":"invalid filename"}`.
- `data` — a JSON **string** holding standard RFC 4648 base64 with `+/=`. Strict: the encoded length must be a multiple of 4, `=` may appear only as the final one or two characters, and whitespace is invalid. A non-string value (`null`, a number, a boolean, an array or an object) answers `{"error":"data must be a base64 string"}` and stores nothing. JSON escapes are decoded first, so `\/` is accepted.
- `if_not_exists` (optional) — CAS. Published with `link(2)` so exactly one concurrent caller can create the name: the losers get `{"error":"file exists",...}`. The filesystem must support hard links (otherwise `{"error":"atomic create not supported on this filesystem"}`).

### Response

```json
{"status":"stored","filename":"invoice.pdf","bytes":12345}
```

On CAS conflict:
```json
{"error":"file exists","filename":"invoice.pdf"}
```

### Atomicity

Writes go to a unique exclusive temp in the destination directory named `.upload-tmp.<pid>.<nonce>` (created `O_EXCL`, so concurrent uploads never share a temp and the name length is independent of the target filename), `fsync`ed, then published, and the parent directory is fsynced — a mid-upload crash leaves no partial file, and a durability failure surfaces as an error instead of silent success. Without `if_not_exists` the publish is `rename` (silent overwrite); with it the publish is `link` (`EEXIST` = another caller won). The reserved temp shape is rejected by `valid_filename`, hidden from `list-files`, and swept from `<obj>/files/` at startup (the sweep logs each name it removes on stderr); an interrupted upload's temp therefore never becomes a listed or fetchable file. Any other name beginning `.upload-tmp.` (for example `.upload-tmp.report`) is an ordinary user file.

### Size cap

Inherited from `MAX_REQUEST_SIZE` (default 32 MB). Base64 inflates by 4/3, so the effective file-size cap is **~24 MB** at default config. Raise `MAX_REQUEST_SIZE` in `db.env` to lift it.

Every connection being served by a worker reserves a read buffer of `MAX_REQUEST_SIZE`, filled as requests arrive — see [Operations → Tuning](../operations/tuning.md) before setting very high values.

### CLI

```bash
./shard-db put-file <dir> <obj> <local-path> [--if-not-exists]
```

The CLI reads the file, base64-encodes, sends the JSON. Works from any host with TCP access to the server.

## put-file — server-local path (admin fast path)

### Shape

```json
{"mode":"put-file","dir":"<dir>","object":"<obj>","path":"/srv/incoming/invoice.pdf"}
```

- `path` is read **on the server's filesystem** — not the client's. The server opens the path and copies it into `<obj>/files/<filename>` (filename = basename of the path, validated by the same filename rules).
- No base64 overhead. Good for batch ingestion from a shared volume.
- **Only useful for same-host callers** — a remote client has no way to place a file on the server's filesystem without a separate transport (scp, rsync, shared FS).
- The source must be a regular file; a directory, FIFO or device answers `{"error":"not a regular file: <src>"}` (the open is non-blocking, so a FIFO never wedges a worker). A missing source answers `{"error":"source file not found: <src>"}`. All failures are JSON replies, never an empty response.

Response: `{"status":"stored","path":"<dest-path>"}`.

No CAS on this variant: `if_not_exists:true` is **refused** with `{"error":"if_not_exists is not supported with path"}` (before any file work), never silently ignored. Silent overwrite otherwise.

## get-file — bytes in JSON (remote-safe)

### Shape

```json
{"mode":"get-file","dir":"<dir>","object":"<obj>","filename":"invoice.pdf"}
```

### Response

```json
{"status":"ok","filename":"invoice.pdf","bytes":12345,"data":"<base64>"}
```

Not found:
```json
{"error":"file not found","filename":"invoice.pdf"}
```

### Size cap

`get-file` refuses a file whose base64 reply would exceed `MAX_REQUEST_SIZE` (or `MAX_LINE`, 64 KiB, when unset) — **on every transport**, TCP/TLS and embedded/npm alike:

```json
{"error":"file too large for get-file (300000000 file bytes, max 33554432 base64 bytes); use get-file-path","filename":"big.bin"}
```

At the default 32 MB request cap that is about 24 MB of file bytes. Files over the cap stay readable through `get-file-path`. This bounds the daemon's memory: the reply holds the file and its base64 at once.

Only regular files are served. A directory, FIFO or device in `files/` answers `{"error":"not a regular file"}`, and a symlink is **not followed** (`O_NOFOLLOW`; the same error).

### CLI

```bash
./shard-db get-file <dir> <obj> <filename> [<out-path>]
```

- With `<out-path>`: decodes base64 and writes raw bytes to the file. An absent destination, or a single-link regular file you own and can write, is replaced atomically (temp + rename, preserving its mode and group); a hard-linked, symlinked, device, read-only or foreign-owned destination is written through in place; a symlink, FIFO, device or hard-linked destination is written through directly.
- Without: writes raw bytes to stdout.

## get-file-path — server path (admin fast path)

### Shape

```json
{"mode":"get-file-path","dir":"<dir>","object":"<obj>","filename":"invoice.pdf"}
```

### Response

```json
{"path":"<db_root>/<dir>/<obj>/files/invoice.pdf"}
```

No bytes on the wire. The caller is expected to read the returned path directly from the server's filesystem. Useful for:

- Admin/debug: "where is this file?"
- Colocated services with shared-FS access.
- Large files where you want to stream via `cat` / `sendfile` instead of base64 over the socket.

**It discloses `DB_ROOT`**: the reply is the absolute server path, and it is available to any caller allowed to read the object (including `r` tokens). Do not expose it to untrusted clients.

## delete-file

### Shape

```json
{"mode":"delete-file","dir":"<dir>","object":"<obj>","filename":"invoice.pdf"}
```

### Response

```json
{"status":"deleted","filename":"invoice.pdf"}
```

Not found:
```json
{"error":"file not found","filename":"invoice.pdf"}
```

Same filename rules as `put-file` / `get-file` — `{"error":"invalid filename"}` on `/`, `\`, `..`, control chars, or > 255 bytes.

### CLI

```bash
./shard-db delete-file <dir> <obj> <filename>
```

## list-files

Paginated, alphabetical inventory of stored files for one object. Optional pattern match, returns total + page.

### Shape

```json
{
  "mode":"list-files",
  "dir":"<dir>",
  "object":"<obj>",
  "pattern":"2026-",
  "match":"prefix",
  "offset":0,
  "limit":100
}
```

- `pattern` — optional. JSON escapes are decoded server-side; an undecodable escape or `\u0000` answers `{"error":"invalid pattern"}`. Pattern to match filenames against (byte-exact for prefix/suffix/contains, glob syntax for `glob`). Missing or empty = match all.
- `match` — optional, one of `prefix` (default), `suffix`, `contains`, `glob`. `glob` uses `fnmatch(3)` — supports `*`, `?`, `[abc]` character classes.
- `prefix` — legacy field, still accepted; equivalent to `pattern:"..."` + `match:"prefix"`. Use `pattern` + `match` for new code.
- `offset` / `limit` — standard pagination. Each must be a JSON integer or a digit-only string in `[0, INT_MAX]`; anything else (negative, fractional, non-numeric, `null`, > `INT_MAX`) answers `{"error":"invalid offset"}` / `{"error":"invalid limit"}`. Absent keeps the historical meaning, and `limit:0` means `GLOBAL_LIMIT`.
- Only regular files are listed. Dot-led user files (`.hidden`) **are** listed; the reserved upload-temp shape `.upload-tmp.<digits>.<digits>` is hidden, and symlinks/subdirectories in `files/` are hidden.

### Examples

```json
{"mode":"list-files","dir":"acme","object":"invoices","pattern":".pdf","match":"suffix"}
{"mode":"list-files","dir":"acme","object":"invoices","pattern":"2026-Q4","match":"contains"}
{"mode":"list-files","dir":"acme","object":"invoices","pattern":"INV-*.pdf","match":"glob"}
```

### CLI

```bash
./shard-db list-files <dir> <obj> [pattern] [offset] [limit] [--match=<mode>]
```

### Response

```json
{
  "files": ["2026-01-summary.pdf","2026-02-summary.pdf", ...],
  "total": 245,
  "offset": 0,
  "limit": 100
}
```

`total` is the unpaginated match count (after pattern filtering, before pagination). Single `opendir(<obj>/files)` + `readdir` loop — O(file count). Comfortable up to several million files on ext4/XFS; past that, maintain your own index in a regular object.

Invalid match mode returns `{"error":"invalid match mode (use prefix|suffix|contains|glob)"}`.

## Filename rules

Enforced by `valid_filename()`:

- Non-empty, ≤ 255 bytes.
- No `/` or `\` (plain basename only).
- No literal `..` as the whole name.
- No control characters (bytes `< 0x20` or `0x7F`).
- Not the reserved upload-temp shape `.upload-tmp.<digits>.<digits>` (rejected on put/get/delete; any other `.upload-tmp.*` name is ordinary).

Invalid filenames get `{"error":"invalid filename"}`.

On macOS (case-insensitive HFS+/APFS) `A.TXT` and `a.txt` are the same file: they share one stored name, so a `put-file` of one overwrites the other and `list-files` shows whichever name created the inode.

## Choosing a variant

| Scenario | Recommendation |
|---|---|
| Remote client (Python, JS, Java, anywhere over TCP) | `put-file` with `data`, `get-file`. |
| Same-host admin script, batch ingestion | `put-file` with `path` — no base64 overhead. |
| Need to stream a large existing server-side file to another process | `get-file-path`, then `sendfile()`/`cat` the path. |
| Very large files (> 24 MB at default config) | Raise `MAX_REQUEST_SIZE` **or** use server-local path / `get-file-path`. |

## CLI examples

### Upload a PDF from a remote machine

```bash
./shard-db put-file acme invoices /home/me/Invoice-001.pdf
# → {"status":"stored","filename":"Invoice-001.pdf","bytes":183721}
```

### Download and verify

```bash
./shard-db get-file acme invoices Invoice-001.pdf /tmp/invoice.pdf
md5sum /home/me/Invoice-001.pdf /tmp/invoice.pdf
```

### CAS upload (refuse overwrite)

```bash
./shard-db put-file acme invoices /home/me/Invoice-001.pdf --if-not-exists
# → {"error":"file exists","filename":"Invoice-001.pdf"}
```

### Admin fast path (same host)

```bash
./shard-db query '{"mode":"put-file","dir":"acme","object":"invoices","path":"/srv/ingest/new.pdf"}'
./shard-db query '{"mode":"get-file-path","dir":"acme","object":"invoices","filename":"new.pdf"}'
# → {"path":"../db/acme/invoices/files/6b/7a/new.pdf"}
```

## Limitations

- File content isn't indexed or queryable — it's opaque storage. Use [`list-files`](#list-files) for inventory by filename prefix.
- No ranged reads — every `get-file` returns the whole file.
