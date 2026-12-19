# Security audit round 2, slices A–E: on-disk trust, damaged files, boundary values

Scope so far: every reader that trusts a keyfile slot's `(stream_id, file_id, offset)` or a commit
marker's address, and the shard-scan fan-out that consumes them. Remaining slice A work
(io_direct.c scanner, segment/kf open parsers, marker parsers beyond the checksum) continues on top.

## Findings

| ID | Severity | Finding | Status |
|---|---|---|---|
| SC-1 | blocker (availability) | Eight readers dereferenced `map + offset` and the record's own `klen`/`vlen` without checking them against the segment mapping size: `verify_stored_key`, `marker_record_read_live` (startup replay), `slotcask_get_ex`, `bulk_reclaim_old_payloads_locked`, `kf_reval_fetch_one`, `fetch_live_addresses_grouped_locked`, `kf_skip_emit_entry`, `slotcask_lookup_scan_kf`. A keyfile slot whose offset lies past its segment (damage, truncated segment, bad restore) made a full-scan `find` die with SIGSEGV (ASan: `fetch_live_addresses_grouped_locked`), and a marker with such an address would crash-loop startup replay. | Fixed: `seg_rec_extent_ok()` guards all eight; scans fail with `EILSEQ`. |
| SC-2 | blocker (silent damage) | Every shard-scan fan-out discarded `slotcask_scan_live_kf_one`'s failure: `scan_shards_v2_o_direct` (find, ordered find, bulk criteria), the inline-match count (`scan_shards_v2_o_direct_match_checked`) and the aggregate scan. A shard whose scan failed (missing segment file, unreadable kf, bad extent) just contributed no rows, so criteria `count`, `aggregate`, `find` and — worst — `bulk-delete`/`bulk-update` criteria scans acted on a partial candidate set and reported success. | Fixed: scan failure propagates (`scan_dispatch`, `scan_shards_v2_streaming`, per-shard `scan_errno`); count/aggregate answer an error, bulk criteria fail before any write, find errors or (rows already streamed) ends unterminated like other mid-stream failures. |
| SC-3 | minor | `kf_reval_fetch_one` (unchecked bulk fetch) dropped records whose segment could not be opened without a trace; now an error like its `_checked` sibling. | Fixed with SC-2. |
| SC-4 | minor | A criteria `count` scan failure answers `{"error":"invalid typed record"}` (the pre-existing catch-all for any `scan_shards_v2_o_direct_match_checked` failure), and a full-scan `find` answers `{"error":"internal error"}`: the cause (`corrupt record or storage read failed`) is lost. | Open (message mapping only). |

## Checked and fine
- A damaged record header (`klen`/`vlen` rewritten in the segment) is caught at open: the object refuses to open (`slotcask_registry_get failed`), fail-closed.
- `kfm2_read_batch_marker`: exact-size validation, count cap 16384, per-slot XXH32 checksum, `O_NOFOLLOW`. The marker address itself was the gap (SC-1).
- `kf_open_file`: header magic is awaited/validated; a short or foreign file is refused.

## Evidence
`docs/plans/audit-artifacts/AUD-S1-probe1.py/.out` (record-header damage: fail-closed at open), `AUD-S1-probe2.py` (kf slot damage; before the fix `find` killed the daemon, rc -11).
Regression: `test-segment-bounds` (5 of 11 assertions fail on the base: count/sum/bulk-delete succeeded silently, fetch and the final liveness check failed after the daemon died; all pass with the fix).

## Out of scope / next
`io_direct.c` scanner and the segment/kf open parsers (rest of slice A); SC-4 message mapping.


---

## Slice B: index files (btree.c, bitmap.c)

Method: random byte corruption / header overwrite / zeroed and 0xFF-filled pages / truncation of every `.idx` and `.bm` file of an indexed object, then indexed `find`/`count`/`aggregate`/cursor queries (`AUD-S2-probe1.py`, ASan build).

| ID | Severity | Finding | Status |
|---|---|---|---|
| BT-1 | major (availability) | `leaf_iter_next` trusted the slot offset, entry length, prefix length and entry count of a leaf page: a flipped byte made `memcpy` overflow a stack/heap buffer (ASan: stack/heap-buffer-overflow, negative-size-param) and killed the daemon (9 of 10 seeds with 400 flips per file). `bt_page` also followed `next_leaf`/child ids past the mapping. | Fixed (cheap parts only): leaf decoder bounds-checked, page-id bounds check in `bt_page`, nine public btree entry points fail `EUCLEAN` via a thread-local damage counter. Repair is `reindex`. |
| BT-2 | accepted | The binary-search and internal-page paths (`page_bsearch`, `page_entry`) still trust the file: 1 crash in 20 runs (ASan: SEGV in `page_bsearch`). Hardening them adds compares to the hottest read loop; deliberately not done (no speed regressions). Documented in `docs/concepts/indexes.md`. | Documented |
| BT-3 | note | Bitmap `.bm` damage produced no crash in 80+ runs (small files). | Checked |

Regression: `test-index-damage` (4 seeds x 400 flips; daemon dies on the base).

## Slice C: config files and input parsing

150 variants of damaged `schema.conf`, `fields.conf`, `index.conf`, `tokens.conf`, `dirs.conf`, `allowed_ips.conf` (flips, junk lines, huge lines, NUL, truncation) started against an ASan build (`AUD-S3-probe1.py`): 0 crashes; the daemon either refused to start or ran. Nothing to fix.

## Slice E: boundary-value matrix (indexed vs unindexed twin vs Python oracle)

`AUD-S4-probe1.py`: 17 scalar types x boundary values x {eq, neq, lt, lte, gt, gte, between, in, not_in, exists, order_by} on an indexed object and an unindexed twin, checked against an independent oracle. 423 checks, 67 wrong answers before the fix, 0 after.

| ID | Severity | Finding | Status |
|---|---|---|---|
| BV-1 | blocker (silent wrong results) | `BETWEEN` on the scan path ignored its bounds for `time`, `ipv4`, `ipv6`, `uuid` (the matcher read bound flags `i1`/`i2` that the compiler never set, so every non-zero value matched), matched nothing for `byte`, and was not implemented for `enum`. Unindexed or post-filtered `between` returned wrong rows. | Fixed in `match_typed_field`; `CompiledCriterion.b2` added. |
| BV-2 | blocker (silent wrong results) | Zero-valued `ipv4` (0.0.0.0), `ipv6` (::) and `uuid` (nil) were treated as "absent" by the scan matcher, so `eq`/`neq`/`lt`/`between` never matched them although `typed-records.md` says zeros are values, not NULL (`time` and `date` already honoured the nullmap flag). | Fixed (nullmap records: always present). |
| BV-3 | blocker (silent wrong results) | Open-ended index ranges (`gt`/`gte`/`neq`, `lt` bounds) used the 4-byte sentinel `ff ff ff ff` (5 bytes with the tier byte) as "+infinity". A key that starts with those bytes and is longer sorts after it, so an indexed `long`/`timestamp` holding the maximum value, an all-ff `uuid` or an `ipv6` starting `ffff:ffff` was silently cut off every open-ended range. | Fixed: `val_cmp_max` treats the sentinel as +infinity. |
| BV-4 | note | `order_by` with `cursor` on `bool`/`enum` reports `cursor requires a btree index on the order_by field (this field has a bitmap index)`: bare bool/enum auto-index as bitmap by design. | By design |

Regression: `test-boundary-values` (8 types x indexed/unindexed x 5 operator shapes; 25 failures without the matcher fixes, 8 without the sentinel fix).
