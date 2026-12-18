# Multi-tenancy

shard-db is a single-process server that partitions data by **tenant directory** (`dir`). Every data query carries a `dir` parameter, which the server validates against an allowlist before touching any disk. As of 2026.05, tokens layer on top of that with **scoped permissions** — a token can be limited to one tenant or even one object, and granted only the rights it needs.

## Two independent dimensions

| Dimension | What it controls | Where it lives |
|---|---|---|
| **Scope** | Which `(dir, object)` pairs a token can touch | The `tokens.conf` file the token sits in |
| **Permission** | Which actions are allowed (read / write / admin) | Suffix on the token line: `:r`, `:rw`, `:rwx` |

Both apply on every request. A `r`-scope-`acme` token can read anything in `acme` and nothing else.

### Scope

Determined by which file the token lives in:

| Scope | File | Covers |
|---|---|---|
| global | `$DB_ROOT/tokens.conf` | any `dir`, any object |
| tenant | `$DB_ROOT/<dir>/tokens.conf` | any object within `<dir>` |
| object | `$DB_ROOT/<dir>/<object>/tokens.conf` | only `<dir>/<object>` |

### Permission

| Perm | Reads | Writes | Admin commands |
|---|---|---|---|
| `r` | ✓ | ✗ | ✗ |
| `rw` | ✓ | ✓ | ✗ |
| `rwx` | ✓ | ✓ | scope-dependent (see below) |
| _(no suffix)_ | same as `rwx` | backward-compat for pre-2026.05 tokens.conf | |

### Admin command scope

Admin commands themselves have a scope. A token needs `rwx` AND scope at least as broad as the command's admin scope:

| Command | Admin scope | Who can run it |
|---|---|---|
| `stats`, `stats-prom`, `db-dirs`, `vacuum-check`, `shard-stats`, `add-ip`/`remove-ip`/`list-ips`, `add-token`/`remove-token`/`list-tokens`, `add-dir`/`remove-dir`, `reindex` (all-tenants form) | server | global `rwx` or trusted IP only |
| `create-object`, `drop-object`, `list-objects`, `describe-object` | tenant | global `rwx` or tenant `rwx` on that dir |
| `truncate`, `vacuum`, `backup`, `restore`, `add-field`, `remove-field`, `rename-field`, `add-index`, `remove-index`, `reindex` (per-object form) | object | any `rwx` whose scope covers that object |

**Token management is always server-admin** — tenant admins cannot issue new tokens. The platform operator owns all credential issuance.

A token string belongs to exactly one scope. `add-token` on an existing token in the same scope changes its perm (persisted first, then applied); on a token in another scope it is refused (`token exists in another scope; remove it first`) — remove it, then add it again. If hand-edited `tokens.conf` files list the same token in two scopes, the file loaded last (global, then `dirs.conf` order, then objects) wins, scope and perm together.

## Precedence on each request

1. Trusted IP (global `allowed_ips.conf`) → bypass all token checks.
2. Token match with sufficient scope + perm → allow.
3. Otherwise → `{"error":"auth failed"}`.

Localhost (`127.0.0.1`, `::1`) is trusted by default. Set `DISABLE_LOCALHOST_TRUST=1` in db.env to require tokens from same-host callers too.

## dirs.conf

Allowlist of valid tenant names — one per line:

```text
# $DB_ROOT/dirs.conf
default
acme
beta
engineering
```

The `default` dir is auto-registered. New dirs:

- Auto-registered on first `create-object` against them.
- Added at runtime via `{"mode":"add-dir","dir":"newtenant"}` (server-admin scope).
- Or edited directly + server reload.

List the current allowlist:

```bash
./shard-db db-dirs
```

Remove a dir:

```bash
./shard-db query '{"mode":"remove-dir","dir":"oldtenant","check_empty":true}'
```

`check_empty:true` (default) refuses if the dir still contains objects.

## On-disk layout per tenant

```
$DB_ROOT/
  tokens.conf                          # global tokens
  dirs.conf                            # allowlist
  default/
    tokens.conf                        # tenant tokens (optional)
    users/
      tokens.conf                      # per-object tokens (optional)
      fields.conf
      data/                            # v2 slotcask: kf/ + streams/
        kf/...
        streams/...
      indexes/...
      files/...
    products/ ...
  acme/
    tokens.conf
    invoices/
      tokens.conf
      ...
```

`backup` copies an object's `tokens.conf` (as `0600`) and `restore` adds the backup's tokens to the running token set — existing tokens are never changed — so a restored object keeps its access; `restore` itself requires an `rwx` token covering the object (the table above is accurate).

Objects are identified by the **pair** `(dir, object)`. Two tenants can each have an `invoices` object with completely different schemas — they're isolated directories.

## Validation

Every query that takes a `dir` parameter (all data CRUD + queries + schema mutations) gets its `dir` run through `is_valid_dir()`. This is an O(1) hash lookup against `g_dirs_cache`. Rejection happens **before any object lookup or disk I/O**, so probing an unregistered dir has zero cost and zero information leakage.

## Cross-tenant boundaries

Nothing automatic. **Joins** (`find` with `join`) are same-dir only — a driver object can only join to objects in the same `dir`. Cross-tenant data needs two queries and an app-side merge.

**Join authorization:** for non-trusted callers, `is_authorized(token, dir, remote, "find")` must pass for **every** distinct joined object (object/tenant/global scope and at least `r` permission) before any remote schema lookup or lock is taken. A token scoped to the driver object cannot join into another object in the same `dir`, even one with its own `tokens.conf`; an unauthorized or unknown remote answers the same `auth failed` (no existence leak). Trusted IPs bypass tokens as for direct reads. All joined objects are also read-locked together with the driver for the whole response.

## What still doesn't isolate

- **CPU / memory** — all tenants share the same worker pool and caches. A tenant with a heavy scan affects others. The `TIMEOUT` / per-request `timeout_ms` and `QUERY_BUFFER_MB` are the main levers; `SLOW_QUERY_MS` log surfaces offenders.
- **Disk** — all tenants share `$DB_ROOT`'s filesystem. Set up per-tenant quotas at the OS level if that matters.

## Moving tenants

A tenant's directory is self-contained: schemas, indexes, stored files, and per-tenant tokens travel with it. To move one:

1. Stop the destination daemon (preferred: `schema.conf` is rewritten by `create-object`/`drop-object`, which can drop a line you append while they run).
2. Copy `<dir>/` into the destination root.
3. Copy the tenant's lines from the source `schema.conf` verbatim (they start with `<dir>:`, and must keep `layout=packed`) into the destination `schema.conf`.
4. Start the daemon and `{"mode":"add-dir","dir":"<dir>"}`, or add the name to `dirs.conf` before starting.

`add-dir` refuses a directory that already holds objects with no `schema.conf` entry and names them: starting the daemon in that state would refuse the whole instance.

## Deleting a tenant

To retire a tenant cleanly:

1. Stop client traffic to that dir.
2. `truncate` (or rm -rf) every object within it.
3. `{"mode":"remove-dir","dir":"<name>"}` — drops the entry from `dirs.conf`.

`remove-dir` with `check_empty:false` will also blow away non-empty trees if you really mean it.

## Naming

`add-dir` also refuses names that would stop the next start: leading or trailing whitespace, a leading `#`, names equal to files the daemon keeps at the DB root (`tokens.conf`, `schema.conf`, `schema.conf.lock`, `dirs.conf`, `dirs.conf.new`, `allowed_ips.conf`, `db.env`, `shard-db.pid`, the log directory's name), and paths that are not directories.

Tenant names must be valid filesystem directory names — no `/`, no `..`, no control chars, ≤64 bytes. Short alphanumerics + hyphens + underscores recommended. `add-dir` enforces these rules and rejects invalid names with `{"error":"invalid dir name (no /,\\,..,control chars; max 64 bytes)"}`.
