# Bitmap rebuild fails above 1024 splits

## Brief

**Problem and root cause.** `resolve_bitmaps` (`src/db/index.c`) holds a writer handle from the shared bitmap cache for every split's temporary bitmap of one field at once. The cache holds `FCACHE_MAX/4` entries (1024 by default) and starts evicting at that count, so the 1025th open finds only entries this thread already holds and fails (`EDEADLK` by code reading; reported as `EIO`). Reproduced: `reindex` and the 2027.01.1 upgrade rebuild fail at `splits=2048`; the object then refuses writes. By code reading, rebuild transactions (`truncate`, `vacuum --compact`, add-field) would fail the same way, their rollback too, and the server would abort and refuse to start.

**Flow.**
1. The rebuild opens each temporary bitmap with a private handle (own fd and mapping, no cache slot, no cache lock).
2. It sets bits, syncs, closes.
3. It publishes by rename, as today.

**Decisions.**

| Decision | Alternatives | Why | Tag |
|---|---|---|---|
| Private handles for `resolve_bitmaps` temporaries | batches; bigger cache; bits in memory | smallest change; removes the limit and stops the rebuild evicting other objects' bitmaps | DEFAULT (agreed) |
| Up to `splits` extra fds per bitmap field during a rebuild, no new limit check | raise the startup `RLIMIT_NOFILE` warning floor | peak is cache plus `splits` (at most about 5k more than today); a low hard limit fails the rebuild with `EMFILE`, which inside a rebuild transaction fail-stops; documented | DEFAULT |
| Report the real errno from `resolve_bitmaps` | leave `EIO` | the cause was hidden | DEFAULT |
| Other callers of `bm_open` unchanged | also move `build_bitmap_pass` | they hold one handle per worker | DEFAULT |

**Blast radius.** `resolve_bitmaps` is reached by full reindex, multi-field `add-index`, rebuild transactions and their rollback, reshard, `truncate`, the startup/upgrade rebuild and the healer. All change only in how the temporaries are held. No wire, on-disk, config or CLI change.

**Tests.** With the test cache capped at 16 and `splits=32`: reindex, multi-field add-index, compact, add-field, reshard, truncate and the upgrade start succeed with exact counts; a failed temporary open reports its errno. Rollback and the healer's full path use the same function and are not tested separately.

**Out of scope (follow-up).** Bulk-insert and resplit windows hold one handle per bitmap field per IO worker while waiting for more; with a full cache they can deadlock each other. Needs many bitmap fields and workers to pass 1024 (by code reading; not reproduced).

**Review log.** Round 1 (Opus, blind): 0 blockers, 0 silent-damage, 5 clarity majors (bulk insert under the small cap could hang the test; bare `tag` would add a btree; missing twin fields; path coverage; errno for non-syscall failures) and 6 minors, all folded into the Plan. Converged.

## Plan

Branch `fix/bitmap-rebuild-large-splits`, from `main`. Build `SKIP_TESTS=1 ./build.sh`; tests `./build/bin/shard-db-test run <name>`, `run-all --jobs 8`. Leave uncommitted. If an assumption below is wrong, write `PLAN_NOTES.md` and stop.

### Task 1 (test first): `src/test/cases/test_bitmap_rebuild_large.c`, added to `build.sh`

Daemon-backed. Object `splits=32`, fields `flag:bool`, `tag:varchar:8`, `flag2:bool`, `tag2:varchar:8`, indexes `"flag:bitmap","tag:bitmap"`; `flag2`/`tag2` carry the same values and are not indexed. About 600 rows, 8 distinct tags.

Setup order matters: create and seed under the default cache, then stop, append `BM_TEST_CACHE_CAP=16` to `db.env`, restart, and assert the log has `BM_TEST_CACHE_CAP=16: effective cap=16`. **No bulk insert while the cap is active** (it can deadlock, see Out of scope); single inserts only.

- `test-bitmap-rebuild-small-cache`: one fresh object and daemon per path, so each path is red on its own: `reindex`; `add-index` with `"fields":["flag:bitmap","tag:bitmap"],"force":true`; `vacuum` with `"compact":true`; `add-field`; `vacuum` with `"splits":64`; `truncate` (then a few single inserts); upgrade start (write `2026.12.2` to `.version`, restart, then a single insert succeeds). For each: no error reply, the daemon still answers, and `count` on `flag`/`tag` per value equals the count on `flag2`/`tag2`. Client timeouts bounded; return early if the daemon is gone.
- `test-bitmap-rebuild-open-error`: after the last restart, arm `test_env_ctl_set_bm_falloc_sticky(env, ENOSPC)`, run `reindex`: error reply; the log has a `resolve_bitmaps` line containing `No space left`; no `.rebuild-*` file remains under `indexes/`; the live `.bm` files are byte-identical. Disarm; `reindex` succeeds.

### Task 2: `src/db/bitmap.c`, `bitmap.h`

- Move the body of the `!g_bm_cache` branch in `bm_open_impl` into a static helper `bm_open_uncached(path, writer)`; `bm_open_impl` calls it there. Behaviour unchanged.
- Add `BitmapShard *bm_open_private(const char *path, uint32_t slots, int bool_fastpath, uint32_t max_values)`: create the parent directory, `bm_write_initial`, then `bm_open_uncached(path, 1)`. It always creates (the path must not be live); on failure return NULL with errno set and leave no file. Header comment: only for unpublished temporaries that no other thread can name; such a handle takes no lock, the cache never sees it, and it skips `bm_open`'s heal block and existence check (neither applies to `.rebuild-*`). `bm_handle_cached` returns 0 for it.
- `bm_sync`: on non-Linux, for `slot < 0`, `msync(MS_SYNC)` the mapping before `shard_fdatasync` and treat its failure like the fdatasync failure (the later `bm_cache_invalidate_checked` no longer flushes these mappings; same pattern as `bm_slotmap_apply`).
- Confirm by reading that `bm_set`, `bm_dict_add`/`bm_publish`, grow, and `bm_close_checked` handle `slot == -1`; `bm_publish` must not touch a cache entry.

### Task 3: `src/db/index.c` `resolve_bitmaps`

- Use `bm_open_private` for `bm[s]`.
- Keep one `int field_errno` per field, set at the first failure, before any cleanup call, and logged once (`LOG_ERROR` naming db_root/object/field and `strerror`); return `index_build_failed(field_errno)`. Values: syscall-backed failures (allocation, temp path, open, fstat, mmap, spill open, `bm_sync`, close, invalidate, publish before rename) use `errno`; malformed spill or keyfile miss (`st_size < 0`, bad record, `kf_probe_slot < 0`, `pos != sz`) use `EUCLEAN`; `bm_set` is called with `errno = 0` and uses `errno`, or `EIO` if still 0.
- The early returns in the keyfile mapping section pass their syscall `errno` (`EUCLEAN` for a malformed shard) and already log.
- Keep the existing `bm_cache_invalidate_checked(temps[s])` loop (its fault injection is tested by `test-bitmap-temp-teardown-failures`) and the publish order: all temporaries complete before the first rename.

### Invariants

- A failure leaves every live bitmap untouched and no temporary behind (existing `field_cleanup`).
- Crash safety unchanged: temporaries are `.rebuild-*`, removed at startup; publish is the existing durable replace.
- Every private handle is closed on every path.

### Task 4: docs

`docs/reference/changelog.md`, unreleased 2027.01.1 section: fixed entry (what failed, and that a rebuild opens up to `splits` extra files while building each bitmap field).

### Task 5: verification

Full suite; then by hand on a scratch root: `splits=2048` and `4096`, default `FCACHE_MAX`, `reindex` and an upgrade start. Opus review of the diff, then ASan+UBSan and TSan, three runs each (cache and handle lifetime).
