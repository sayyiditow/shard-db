# shard-cli audit (src/cli)

Date: 2026-12-25. Audit only: no code changed. Base: `main` at `f598fa9`.
Method: read all of `conn.c`, `req.c`, `cli.h`, `widgets.c`, `views.c`, and the risky parts of `main.c`
(request building, export, token, file ops, bulk ops, arg parsing); grepped the rest of `main.c` for unsafe
calls. Everything below is from reading code; nothing was run against a terminal. Symbols, not line numbers.
Not read line by line: the remaining menu glue in `main.c` (schema, tenants, schema transfer).

Severity: **major** = wrong or unsafe in normal use; **minor** = polish or needs unusual input.

## Major

1. **Idle disconnect is not handled; the next request can kill the TUI.** The daemon closes a connection after
   `IDLE_TIMEOUT_SEC` (default 300). `cli_query` has no reconnect. The first request after the drop writes
   successfully and reads EOF, which is returned as success with an empty body (see 2). The next `write()`
   hits a closed socket; `connio_send_all` uses plain `write()` (no `MSG_NOSIGNAL`) and nothing in `src/cli`
   ignores `SIGPIPE`, so the process is terminated. See 3 for the terminal state.
2. **`cli_query` treats EOF and recv errors as a complete response.** The loop ends on `n <= 0` and returns 0
   with whatever was read (possibly nothing). There is no receive timeout (a hung daemon freezes the TUI), no
   cap on response size, and no distinction between a closed connection and a short answer.
3. **No signal handling.** Ctrl-C (`SIGINT`, still delivered in cbreak mode), `SIGTERM` and `SIGPIPE` terminate
   the process without `endwin()` (`atexit(tui_shutdown)` does not run on signal death), leaving the terminal
   in raw/no-echo mode.
4. **Criteria and bulk-update JSON are built without escaping.** `pack_criteria` (field, op, value, `in`
   list items) and the bulk-update `value_json` splice raw text into JSON. A value containing `"` or `\`
   makes the request invalid or changes its meaning (a typed `x","op":"neq` rewrites the criterion). The
   bulk-update value object is a fixed 4096-byte buffer that truncates silently. Single insert/update and the
   file ops already use the escaping builders in `req.c`; these paths do not.
5. **Pickers do not scroll.** `tui_menu_at` (used by `tui_pick` for tenants and objects), `tui_multi_pick`
   and `tui_list_input` stop drawing at the bottom of the screen but still let the selection move past it.
   On a 24-row terminal about 18 entries show; the rest are selectable blind (only 1-9 have number keys).
6. **Silent truncation of what the user sees and can edit.** `MAX_FIELDS_CACHED` is 32 while the engine allows
   256 fields: fields 33+ never appear in insert/update forms, the criteria builder or group-by. The table
   view caps at 4096 rows and 16 columns without saying so (the title shows the capped counts). `ObjectInfo`
   names are 64 bytes, types 16.
7. **CSV export is unsafe.** Default path is `/tmp/shard-cli-export.csv`; `fopen(path, "w")` follows
   symlinks and creates the file with the default umask (database contents readable by other users). An error
   response (`{"error":...}`) is written to the file as if it were CSV and reported as "exported";
   `fwrite`/`fclose` results are not checked.
8. **bulk-update by criteria runs with no confirmation.** bulk-delete confirms a wet run; bulk-update with
   `dry_run=no` goes straight to the daemon.

## Minor

- **Auth.** `--token` on the command line is visible in `ps`. `inject_auth` does not JSON-escape the token and
  silently sends the request without `auth` if it does not end in `}` (for example trailing whitespace).
- **Unsafe `sprintf`.** Aggregate, count and find build the request with `sprintf` into a buffer sized
  `strlen(parts) + 1024`. The aggregate `order` field is a choice field that still accepts typed text up to
  1023 bytes, so a long paste overruns the buffer (the fixed template adds about 100 bytes). `grp_json` is a
  512-byte buffer that truncates with many group fields. Use `snprintf` into a computed size.
- **Input.** Forms and the list input accept only printable ASCII (32-126): UTF-8 keys and values cannot be
  typed or pasted. No cursor movement. Values cap at 1023 bytes (criteria values 255) although varchar allows
  4 MiB. `FF_NUMBER` accepts `-` and `.` anywhere.
- **Update semantics.** Empty form values are skipped, so a field cannot be set to an empty string, and the CLI
  has no way to write or clear a NULL.
- **Display.** `tui_alert` writes one signed `char` at a time with `mvwaddch`, which garbles non-ASCII bytes
  (a `get` on a UTF-8 value shows junk). `json_string_into` does not decode `\uXXXX`. The parsers
  (`cli_json_find_key`, dict-of-dicts, stats) do not honour escaped quotes in object keys, so a record key
  containing `"` or `\` mis-parses in get-many results. Duplicate column names in one row leak the earlier
  cell. `tui_show_text` reads the terminal size once (no resize), and text over 4095 lines folds into one line.
- **Shelling out.** Server start/stop/status and put-file/get-file run `./shard-db` from the current directory
  through `run_capture_argv`: they fail when started elsewhere, ignore `--host/--port/--token`, and have no
  timeout. (Argv is passed without a shell, so there is no injection.)
- **Robustness.** Unchecked `malloc`/`calloc` in `tui_pick`, `query_insert`, `query_update`, table cells and the
  explain request; several `if (!req) continue;` inside loops spin on OOM. `tui_alert` loops forever or gets a
  NULL window on terminals of 8 columns or fewer. `source_cb`/`postfilter_cb` pass a possibly NULL pointer to
  `json_string_into` (not reachable with the current explain output, which always emits the keys).
  `tui_stats_live` shows at most 64 rows (not checked against the current stats output), lets `top` scroll
  past the end, and retries a dead connection forever.
- **Network.** `gethostbyname` (IPv4 only, not thread-safe); the loopback check accepts `::1` but the socket is
  `AF_INET`. `PORT`/`--port` use `atoi` with no range check. `db.env` lines longer than 1023 bytes split.
  `SSL_set1_host` return value unchecked.
- **Cleanup.** Dead block in `describe_object` (the first `cli_json_find_key(..., "name")` branch that only
  does `(void)fvlen`); `cli.h` header comment still describes "Phase 1 menus".

## Test coverage

Only `req.c` (the insert/update builders) is linked into the test binary (`test_cli_insert_request.c`).
The JSON parser and table shapes (`views.c`), `pack_criteria`, `inject_auth`, `cli_query` framing and
`conn.c` have no tests. cppcheck covers `src/cli`.

## Suggested fix order (needs your decision)

1. Connection robustness: ignore `SIGPIPE`, handle signals with `endwin()`, receive timeout, error vs EOF in
   `cli_query`, one reconnect on a dead connection (findings 1-3).
2. Escaping and buffer safety: move criteria packing and bulk-update value building onto the escaping helpers,
   replace the `sprintf` calls, add unit tests for them and for the JSON parser (4, minor sprintf).
3. Scrolling pickers and truthful truncation notices; raise `MAX_FIELDS_CACHED` to the engine limit (5, 6).
4. Export: safe default path, `O_EXCL|O_NOFOLLOW`, mode 0600, check errors (7). bulk-update confirm (8).
5. Remaining minors as one cleanup branch.

## Fix status (branch `fix/shard-cli-hardening`)

All major findings and the minors below are fixed in this branch; nothing is deferred except where noted.

- **Connection (1-3):** `conn.c` reconnects before a request when the peer closed an idle connection
  (never after: a sent request is not retried), ignores `SIGPIPE`, uses 600 s receive / 60 s send timeouts,
  rejects EOF or error before the `\0` terminator and responses over 512 MiB, and refuses a request it cannot
  authenticate. `tui_init` installs `SIGINT/SIGTERM/SIGHUP/SIGQUIT` handlers that restore the terminal with
  async-signal-safe calls. Checked with a harness against a real daemon (idle 2 s): the original `conn.c`
  died of `SIGPIPE` (exit 141) on the first query after the idle close; the new one reconnects, and a dead
  daemon gives `-1` with the process alive. Ctrl-C through a pty exits 130 with the restore sequence.
- **Escaping and buffers (4, sprintf):** criteria, bulk-update values, keys arrays, field lists, aggregates and the
  explain/format members are built by growable helpers in `req.c` (`cli_pack_criteria`, `cli_build_value_object`,
  `cli_build_keys_array`, `cli_json_add_member`, `cli_inject_auth`, `cli_asprintf`); typed text in the remaining
  fixed-buffer requests goes through `esc()` and an over-long request is refused instead of truncated.
  No `sprintf` remains in `src/cli`. Choice fields no longer accept typed text.
- **Pickers and forms (5):** menu, multi-pick, list input and forms scroll with the selection.
- **Truncation (6):** `MAX_FIELDS_CACHED` is 256, names are 256 bytes, form values 4095 bytes; the table view
  states when it dropped rows (4096) or columns (16); text views index lines dynamically.
- **Export (7):** `O_NOFOLLOW`, mode 0600, `./shard-cli-export.csv` default, error replies and write failures
  reported. Verified through a pty (mode 0600; a symlink at the path is refused and its target untouched).
- **bulk-update confirm (8):** added.
- **Minors:** `--token` blanked in argv and flags override the environment, `--port` validated, `db.env` long
  lines skipped, `getaddrinfo` (IPv4/IPv6), `SSL_set1_host` checked, UTF-8 input and display (alert, line
  trimming, `\uXXXX` decoding), escaped-quote keys in every parser, duplicate-column cell leak, OOM paths,
  tiny-terminal alert, stats rows (2048) and scroll clamp, spawned `./shard-db` gets the session's
  nothing (it targets the local daemon from its own `db.env`; the TUI refuses Server/put-file/get-file when
  connected to another host) and is found next to `shard-cli`, update can write NULL / empty (`<null>`, `<empty>`),
  field lists accept `;`, dead code and stale comments removed.
- **Tests:** `test-cli-pack-criteria`, `test-cli-value-object-keys`, `test-cli-auth-members`,
  `test-cli-json-reader` (new, `test_cli_req_helpers.c`) plus the existing insert-request tests. The ncurses
  views and `conn.c` are covered by the manual pty and harness runs above, not by the suite.
- **Blind review (Opus) round 1:** 16 findings, all addressed: spawn_env removed (the daemon's client never read
  HOST/PORT/TOKEN; it also leaked the token into children), `CritRow.value`/`AggRow.alias` no longer cut typed
  text, `conn_is_stale` / reconnect / frame handling now covered by `test_cli_conn.c` (fake daemon; the test found
  a stray leading `\n` in the next reply, fixed), `conn_drop` on the OOM path and no `SSL_shutdown` after errors,
  `cols > 4` guard, export overwrite confirm + `fchmod`, `esc()` aborts on OOM, signal handler re-raises,
  multibyte/`\t` CSV delimiter, `in`/`between` trimming, column-name cut on a UTF-8 boundary. Not changed: a
  failed over-long request shows two alerts; column names that share a 31-byte prefix still merge.
- **Known remaining:** table columns are padded by bytes (non-ASCII cells misalign); the spawned
  `./shard-db` calls have no timeout.
