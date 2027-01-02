#!/bin/bash
set -e

# Reject the unsafe `off += snprintf(...)` idiom before CodeQL does.
"$(dirname "$0")/scripts/check-unsafe-appends.sh"

# OpenSSL detection — Linux uses system paths; macOS uses Homebrew openssl@3
# (Apple's bundled LibreSSL has no public headers and is deprecated for app use).
# Override with OPENSSL_PREFIX=... if you installed elsewhere (MacPorts, source).
OSSL_CFLAGS=""
OSSL_LDFLAGS=""
case "$(uname)" in
    Darwin)
        if [ -n "$OPENSSL_PREFIX" ]; then
            OSSL="$OPENSSL_PREFIX"
        elif command -v brew >/dev/null 2>&1; then
            OSSL="$(brew --prefix openssl@3 2>/dev/null || true)"
        fi
        if [ -z "$OSSL" ] || [ ! -d "$OSSL/include" ]; then
            echo "build.sh: OpenSSL not found. brew install openssl@3 or set OPENSSL_PREFIX=/path/to/openssl" >&2
            exit 1
        fi
        OSSL_CFLAGS="-I$OSSL/include"
        OSSL_LDFLAGS="-L$OSSL/lib"
        ;;
    *)
        # Linux — rely on system libssl-dev / openssl-devel
        :
        ;;
esac

# BUILD_MODE selects compilation flavour. Default `release` is what ships;
# the others are for CI sanitizer runs and never produce a stripped binary.
#   release - -O2 -flto, stripped (default; what users get)
#   asan    - -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=undefined
#             -fno-omit-frame-pointer. UBSan errors abort at the point of
#             error (baked-in strictness: no env options needed at the gate).
#   tsan    - -O1 -g -fsanitize=thread        -fno-omit-frame-pointer
#   debug   - -O0 -g (no sanitizers; just for stepping in gdb)
#   lint    - audit triage build: -Wall -Wextra -Wconversion -Wshadow, no -Wno-*
# The sanitizer modes use -O1 (not -O2) because aggressive optimisation
# sometimes hides the very bugs the sanitizer is meant to find.
# Common warning flags: -Wall -Wextra catch a wide net of real bugs (typos
# in conditionals, sign-mixing in arithmetic, dead stores). We disable
# -Wformat-truncation because GCC fires it conservatively on every
# `snprintf(buf[PATH_MAX], "%s/x", path)` even though snprintf truncates
# safely and we never act on the truncated result. The CodeQL +
# scan-build + cppcheck CI workflows catch real format-string issues
# more reliably than -Wformat-truncation does.
WARN_CFLAGS="-Wall -Wextra -Wno-format-truncation -Wno-unused-parameter -Wno-address-of-packed-member -Wno-unused-result"

BUILD_MODE="${BUILD_MODE:-release}"
# BUILD_MARCH (opt-in): pass through as -march=$BUILD_MARCH. Defaults to
# unset (portable baseline) so prebuilt binaries shipped from CI run on
# any x86-64 / aarch64 host. Self-built deployments can set
# BUILD_MARCH=native (or e.g. x86-64-v3) for MOVBE/BMI2/AVX2 codegen at
# the cost of CPU-microarchitecture portability.
MARCH_CFLAGS=""
[ -n "$BUILD_MARCH" ] && MARCH_CFLAGS="-march=$BUILD_MARCH"
case "$BUILD_MODE" in
    release)
        # -ffunction-sections/-fdata-sections put each symbol in its own
        # section so the linker can drop unreferenced ones. Linux uses
        # --gc-sections; macOS ld64 uses -dead_strip (the section flags are
        # harmless there). This is on top of -flto + strip.
        GC_CFLAGS="-ffunction-sections -fdata-sections"
        if [ "$(uname)" = "Darwin" ]; then
            GC_LDFLAGS="-Wl,-dead_strip"
        else
            GC_LDFLAGS="-Wl,--gc-sections"
        fi
        MODE_CFLAGS="-O2 -g -fno-omit-frame-pointer -flto=auto $GC_CFLAGS $MARCH_CFLAGS $WARN_CFLAGS"
        MODE_LDFLAGS="-flto=auto $GC_LDFLAGS"
        DO_STRIP=${DO_STRIP:-1}
        ;;
    asan)
        MODE_CFLAGS="-O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-PIE -no-pie -DBUILD_ASAN=1 $WARN_CFLAGS"
        MODE_LDFLAGS="-fsanitize=address,undefined -no-pie"
        DO_STRIP=0
        ;;
    tsan)
        MODE_CFLAGS="-O1 -g -fno-omit-frame-pointer -fsanitize=thread -fno-PIE -no-pie -DBUILD_TSAN=1 $WARN_CFLAGS"
        MODE_LDFLAGS="-fsanitize=thread -no-pie"
        DO_STRIP=0
        ;;
    debug)
        MODE_CFLAGS="-O0 -g -fno-PIE -no-pie $WARN_CFLAGS"
        MODE_LDFLAGS="-no-pie"
        DO_STRIP=0
        ;;
    coverage)
        # gcov-style line/branch coverage. Each compiled .o gets a sibling
        # .gcno (control-flow graph); each test run produces .gcda counters.
        # Codecov collects both via lcov.
        #
        # -fprofile-update=atomic is required because the daemon spawns
        # parallel-for worker threads that hit the same .gcda counters
        # concurrently. Without atomics, racing increments produce
        # impossible negative deltas and gcov refuses to read the data
        # ("Unexpected negative count for branch ..." in lcov).
        MODE_CFLAGS="-O0 -g --coverage -fprofile-arcs -ftest-coverage -fprofile-update=atomic $WARN_CFLAGS"
        MODE_LDFLAGS="--coverage"
        DO_STRIP=0
        ;;
    lint)
        # Audit-only: a stricter warning set for triage (docs/plans/
        # 2026-11-19-audit-campaign.md, Phase 1 step 1). Drops the -Wno-*
        # suppressions and adds -Wconversion/-Wshadow; the deliberate
        # big-endian narrowing makes -Wconversion noisy, so triage is by
        # class x file, not zero-warning. Never used for shipping builds.
        SKIP_TESTS=1
        MODE_CFLAGS="-O1 -g -fno-PIE -no-pie -Wall -Wextra -Wconversion -Wshadow"
        MODE_LDFLAGS="-no-pie"
        DO_STRIP=0
        ;;
    *)
        echo "build.sh: unknown BUILD_MODE=$BUILD_MODE (release|asan|tsan|debug|coverage|lint)" >&2
        exit 1
        ;;
esac

# -flto: link-time optimization (cross-TU inlining; usually helps perf, definitely
#        shrinks the binary by eliminating dead code visible only across files).
# strip: remove symbol/debug tables from the shipped binary (~25K cut). Skipped
#        for sanitizer/debug builds — symbols are needed for readable stack traces.
gcc $MODE_CFLAGS -o shard-db src/db/util.c src/db/durability.c src/db/durability_epoch.c src/db/parallel.c src/db/storage.c src/db/index.c src/db/keyset.c src/db/btree.c src/db/btheal.c src/db/bitmap.c src/db/pathidx.c src/db/slottab.c src/db/trigram.c src/db/objlock.c src/db/tls.c src/db/slotcask.c src/db/simd.c src/db/io_direct.c src/db/query.c src/db/query_aggregate.c src/db/query_join.c src/db/query_plan.c src/db/query_maint.c src/db/query_schema.c src/db/query_bulk.c src/db/query_find.c src/db/server.c src/db/main.c src/db/config.c src/db/decnum.c src/db/decimal_order.c src/db/agg_exact.c src/db/scalar_grammar.c src/db/typed_index.c src/db/packed_record.c src/db/typed_row.c src/db/typed_bulk_insert.c src/db/packed_csv_command.c src/db/typed_read_command.c src/db/schema_wire.c src/db/type_desc.c src/db/nql.c src/db/embedded.c -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS -lpthread -lssl -lcrypto
[ "$DO_STRIP" = 1 ] && strip shard-db

# libshard-db.a — embedded mode static library (all daemon sources except main.c)
LIB_SRCS="src/db/util.c src/db/durability.c src/db/durability_epoch.c src/db/parallel.c src/db/storage.c src/db/index.c \
          src/db/keyset.c src/db/btree.c src/db/btheal.c src/db/bitmap.c src/db/pathidx.c src/db/slottab.c src/db/trigram.c \
          src/db/objlock.c src/db/tls.c src/db/slotcask.c src/db/simd.c \
          src/db/io_direct.c src/db/query.c src/db/query_aggregate.c src/db/query_join.c src/db/query_plan.c src/db/query_maint.c src/db/query_schema.c src/db/query_bulk.c src/db/query_find.c src/db/server.c src/db/config.c src/db/decnum.c src/db/decimal_order.c src/db/agg_exact.c src/db/scalar_grammar.c src/db/typed_index.c src/db/packed_record.c src/db/typed_row.c src/db/typed_bulk_insert.c src/db/packed_csv_command.c src/db/typed_read_command.c src/db/schema_wire.c src/db/type_desc.c \
          src/db/nql.c src/db/embedded.c"
LIB_OBJS=""
mkdir -p build/bin build/obj
for f in $LIB_SRCS; do
    obj="build/obj/$(basename "${f%.c}").o"
    gcc $MODE_CFLAGS -c "$f" -Isrc/db $OSSL_CFLAGS -o "$obj"
    LIB_OBJS="$LIB_OBJS $obj"
done
ar rcs build/bin/libshard-db.a $LIB_OBJS
cp src/db/shard_db.h build/bin/shard_db.h
gcc $MODE_CFLAGS -o build/bin/embedded_lock_harness \
    src/test/embedded_lock_harness.c build/bin/libshard-db.a \
    -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS \
    -lpthread -lssl -lcrypto
gcc $MODE_CFLAGS -o build/bin/embedded_bg_harness \
    src/test/embedded_bg_harness.c build/bin/libshard-db.a \
    -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS \
    -lpthread -lssl -lcrypto
gcc $MODE_CFLAGS -o build/bin/reservation_harness \
    src/test/reservation_harness.c build/bin/libshard-db.a \
    -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS \
    -lpthread -lssl -lcrypto
# Embedded timeout harness: a TEST_BUILD query.o overrides the archive's
# production query.o so the in-process timeout-after-row seam is available.
gcc $MODE_CFLAGS -DTEST_BUILD -c src/db/query.c -Isrc/db $OSSL_CFLAGS \
    -o build/obj/query_embedded_test.o
gcc $MODE_CFLAGS -DTEST_BUILD -c src/db/slotcask.c -Isrc/db $OSSL_CFLAGS \
    -o build/obj/slotcask_embedded_test.o
gcc $MODE_CFLAGS -DTEST_BUILD -c src/db/bitmap.c -Isrc/db $OSSL_CFLAGS \
    -o build/obj/bitmap_embedded_test.o
gcc $MODE_CFLAGS -DTEST_BUILD -c src/db/durability.c -Isrc/db $OSSL_CFLAGS \
    -o build/obj/durability_embedded_test.o
gcc $MODE_CFLAGS -DTEST_BUILD -c src/db/slottab.c -Isrc/db $OSSL_CFLAGS \
    -o build/obj/slottab_embedded_test.o
gcc $MODE_CFLAGS -o build/bin/embedded_timeout_harness \
    src/test/embedded_timeout_harness.c build/obj/query_embedded_test.o \
    build/obj/slotcask_embedded_test.o build/obj/bitmap_embedded_test.o \
    build/obj/durability_embedded_test.o build/obj/slottab_embedded_test.o \
    build/bin/libshard-db.a \
    -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS \
    -lpthread -lssl -lcrypto
echo "  -> build/bin/libshard-db.a + build/bin/shard_db.h"

# shard-cli — separate ncurses TUI client. Links the same OpenSSL but no
# pthread/daemon code. Self-contained connection helper in src/cli/conn.c.
# ncurses lib name: Linux has libncursesw (wide-char); macOS's bundled
# ncurses is built with wide-char baked into -lncurses, no -w suffix.
NCURSES_LDFLAGS="-lncursesw"
case "$(uname)" in
    Darwin) NCURSES_LDFLAGS="-lncurses" ;;
esac
gcc $MODE_CFLAGS -o shard-cli src/cli/main.c src/cli/widgets.c src/cli/views.c src/cli/conn.c src/cli/req.c -Isrc/cli $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS $NCURSES_LDFLAGS -lssl -lcrypto
[ "$DO_STRIP" = 1 ] && strip shard-cli

# shard-db-test-server — TEST_BUILD-only daemon for deterministic
# cross-process test control. Same source list as the production shard-db
# target plus src/db/test_control.c, compiled with -DTEST_BUILD (which also
# enables the slotcask pause-hook seam). Test fixtures prefer this binary so
# TCP cases reach the deterministic seam; the production shard-db binary and
# its flags are never built from TEST_BUILD.
gcc $MODE_CFLAGS -DTEST_BUILD -o shard-db-test-server \
    src/db/util.c src/db/durability.c src/db/durability_epoch.c src/db/parallel.c src/db/storage.c src/db/index.c src/db/keyset.c src/db/btree.c src/db/btheal.c src/db/bitmap.c src/db/pathidx.c src/db/slottab.c src/db/trigram.c src/db/objlock.c src/db/tls.c src/db/slotcask.c src/db/simd.c src/db/io_direct.c src/db/query.c src/db/query_aggregate.c src/db/query_join.c src/db/query_plan.c src/db/query_maint.c src/db/query_schema.c src/db/query_bulk.c src/db/query_find.c src/db/server.c src/db/main.c src/db/config.c src/db/decnum.c src/db/decimal_order.c src/db/agg_exact.c src/db/scalar_grammar.c src/db/typed_index.c src/db/packed_record.c src/db/typed_row.c src/db/typed_bulk_insert.c src/db/packed_csv_command.c src/db/typed_read_command.c src/db/schema_wire.c src/db/type_desc.c src/db/nql.c src/db/embedded.c src/db/test_control.c -Isrc/db $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS -lpthread -lssl -lcrypto
[ "$DO_STRIP" = 1 ] && strip shard-db-test-server

# shard-db-test — TAP-style C test runner. Links daemon's JSON helpers
# (src/db/util.c) for response parsing; otherwise self-contained (TCP/TLS
# client + assertion macros + per-test daemon fixtures). Future test cases
# under src/test/cases/ get listed here.
gcc $MODE_CFLAGS -DTEST_BUILD -o shard-db-test \
    src/test/shard-db-test.c \
    src/db/decnum.c src/db/decimal_order.c src/db/agg_exact.c src/db/scalar_grammar.c src/db/typed_index.c \
    src/db/packed_record.c \
    src/db/typed_row.c src/db/typed_bulk_insert.c src/db/packed_csv_command.c src/db/typed_read_command.c src/db/schema_wire.c \
    src/test/test_client.c \
    src/test/test_runner.c \
    src/test/fixtures.c \
    src/test/cases/test_bool_literal_update_roundtrip.c \
    src/test/cases/test_like_full_grammar.c \
    src/test/cases/test_offset_paging_ties.c \
    src/test/cases/test_count_excluded_keys.c \
    src/test/cases/test_parallel_io_job.c \
    src/test/cases/test_single_write_overlap.c \
    src/test/cases/test_query_error_contracts.c \
    src/test/cases/test_find_timeout_after_rows.c \
    src/test/cases/test_criteria_empty_value.c \
    src/test/cases/test_find_param_validation.c \
    src/test/cases/test_btree_all_tombstone_leaf.c \
    src/test/cases/test_btree_tombstone_order.c \
    src/test/cases/test_full_disk.c \
    src/test/cases/test_bitmap_rebuild_large.c \
    src/test/cases/test_btree_page_size.c \
    src/test/cases/test_btree_oversize_batch.c \
    src/test/cases/test_btree_subtree_min_key.c \
    src/test/cases/test_btree_bulk_merge_completeness.c \
    src/test/cases/test_sequence_name_validation.c \
    src/test/cases/test_sequence_state_validation.c \
    src/test/cases/test_add_dir_reserved_names.c \
    src/test/cases/test_token_value_validation.c \
    src/test/cases/test_restore_symlink_backup.c \
    src/test/cases/test_trim_compact_oob_fields.c \
    src/test/cases/test_or_logic_packed.c \
    src/test/cases/test_crash_safety.c \
    src/test/cases/test_rename_field.c \
    src/test/cases/test_edit_field.c \
    src/test/cases/test_packed_recompose.c \
    src/test/cases/test_edit_field_polish.c \
    src/test/cases/test_add_field_computed_defaults.c \
    src/test/cases/test_auto_key.c \
    src/test/cases/test_auto_create.c \
    src/test/cases/test_object_name_validation.c \
    src/test/cases/test_auto_key_multi.c \
    src/test/cases/test_varchar_overflow.c \
    src/test/cases/test_bulk_upsert.c \
    src/test/cases/test_joins.c \
    src/test/cases/test_join_hardening.c \
    src/test/cases/test_describe.c \
    src/test/cases/test_tenant_mgmt.c \
    src/test/cases/test_regex_packed.c \
    src/test/cases/test_bare_shapes.c \
    src/test/cases/test_list_files.c \
    src/test/cases/test_bulk_update_json_packed.c \
    src/test/cases/test_alloc_error_propagation_packed.c \
    src/test/cases/test_indexed_zero_exists.c \
    src/test/cases/test_agg_exact_routes.c \
    src/test/cases/test_agg_empty_avg_order.c \
    src/test/cases/test_agg_spec_cap.c \
    src/test/cases/test_agg_count_field_null.c \
    src/test/cases/test_agg_empty_whole_table.c \
    src/test/cases/test_agg_bitmap_null_group.c \
    src/test/cases/test_agg_param_validation.c \
    src/test/cases/test_agg_ht_resize.c \
    src/test/cases/test_agg_ht_budget.c \
    src/test/cases/test_agg_packed_routes.c \
    src/test/cases/test_bulk_update_delimited.c \
    src/test/cases/test_kf_deleted_underflow.c \
    src/test/cases/test_abort_pre_marker_holes.c \
    src/test/cases/test_failclosed_walkers.c \
    src/test/cases/test_audit_oracle_strictness.c \
    src/test/cases/test_remove_field.c \
    src/test/cases/test_length_ops_packed.c \
    src/test/cases/test_unknown_field_validation.c \
    src/test/cases/test_idx_cache_tenants.c \
    src/test/cases/test_index_oversized_varchar_packed.c \
    src/test/cases/test_odirect_single_shot.c \
    src/test/cases/test_cursor_with_total.c \
    src/test/cases/test_reindex_long_varchar.c \
    src/test/cases/test_cursor_signed_zero.c \
    src/test/cases/test_cursor_excluded_keys.c \
    src/test/cases/test_cursor_total_and_offset.c \
    src/test/cases/test_small_prefilter_orderby.c \
    src/test/cases/test_cursor_bitmap_intersect.c \
    src/test/cases/test_cursor_prefilter_skip.c \
    src/test/cases/test_float_field_type.c \
    src/test/cases/test_all_field_types.c \
    src/test/cases/test_case_sensitivity.c \
    src/test/cases/test_objlock.c \
    src/test/cases/test_field_vs_field_packed.c \
    src/test/cases/test_binary_index.c \
    src/test/cases/test_stats_prom.c \
    src/test/cases/test_parallel_index_integrity.c \
    src/test/cases/test_parallel_cross_pool_nesting.c \
    src/test/cases/test_cli_shortcuts.c \
    src/test/cases/test_agg_neq_shortcut.c \
    src/test/cases/test_agg_indexed_groupby.c \
    src/test/cases/test_agg_int_groupby_multi.c \
    src/test/cases/test_agg_int_groupby_resize.c \
    src/test/cases/test_agg_leaf_only_walk.c \
    src/test/cases/test_agg_varchar_groupby_limit.c \
    src/test/cases/test_agg_varchar_groupby_sum_packed.c \
    src/test/cases/test_aggregate_type_matrix.c \
    src/test/cases/test_igb_bitmap_group_fallback.c \
    src/test/cases/test_agg_or_subtree_full_tree.c \
    src/test/cases/test_agg_subtree_flag_fields.c \
    src/test/cases/test_composite_exact_count_agg.c \
    src/test/cases/test_igb_bitmap_dict_cap.c \
    src/test/cases/test_igb_bitmap_long_value.c \
    src/test/cases/test_igb_pass1_open_fail.c \
    src/test/cases/test_igb_agg_open_fail_routes.c \
    src/test/cases/test_composite_exact_formats.c \
    src/test/cases/test_composite_exact_nocover.c \
    src/test/cases/test_keyset_intersect_envelope.c \
    src/test/cases/test_wfc_chunk_open_fail.c \
    src/test/cases/test_idx_absent_shard.c \
    src/test/cases/test_runner_include_audit.c \
    src/test/cases/test_temporal_in_criteria.c \
    src/test/cases/test_find_indexed_orderby.c \
    src/test/cases/test_find_filter_first_orderby.c \
    src/test/cases/test_find_timestamp_criteria.c \
    src/test/cases/test_or_keyset_cap.c \
    src/test/cases/test_agg_walk_fetch_check.c \
    src/test/cases/test_regex_anchor_prefilter.c \
    src/test/cases/test_request_flush_batching.c \
    src/test/cases/test_and_intersection.c \
    src/test/cases/test_find_cursor.c \
    src/test/cases/test_multi_order_cursor.c \
    src/test/cases/test_schema_export.c \
    src/test/cases/test_bulk_cas_packed.c \
    src/test/cases/test_token_perms.c \
    src/test/cases/test_csv_export.c \
    src/test/cases/test_cursor_sparse_prefetch.c \
    src/test/cases/test_vacuum_addfield.c \
    src/test/cases/test_vacuum_rebuild_batch.c \
    src/test/cases/test_vacuum_streams_mismatch.c \
    src/test/cases/test_rebuild_recovery.c \
    src/test/cases/test_rebuild_validation.c \
    src/test/cases/test_rebuild_txn_recovery.c \
    src/test/cases/test_truncate_txn.c \
    src/test/cases/test_rebuild_space_preflight.c \
    src/test/cases/test_rebuild_failure_text.c \
    src/test/cases/test_slotcask_resplit.c \
    src/test/cases/test_kf_tier_table.c \
    src/test/cases/test_kf_open_own_size.c \
    src/test/cases/test_kf_fallocate_create.c \
    src/test/cases/test_kf_fallocate_enospc.c \
    src/test/cases/test_kf_fallocate_fallback.c \
    src/test/cases/test_kf_resplit_fallocate_fail.c \
    src/test/cases/test_kf_compact_fallocate_fail.c \
    src/test/cases/test_kf_alloc_cleanup.c \
    src/test/cases/test_reshard_target_floor.c \
    src/test/cases/test_create_object_default_splits.c \
    src/test/cases/test_splits_4_lifecycle.c \
    src/test/cases/test_per_tenant_auth.c \
    src/test/cases/test_stress_no_hang.c \
    src/test/cases/test_tls.c \
    src/test/cases/test_restore.c \
    src/test/cases/test_auto_vacuum.c \
    src/test/cases/test_reshard_target.c \
    src/test/cases/test_auto_reshard.c \
    src/test/cases/test_auto_reshard_shutdown_race.c \
    src/test/cases/test_warmup_vacuum_race.c \
    src/test/cases/test_warmup_vacuum_norace.c \
    src/test/cases/test_warmup_add_field_deadlock.c \
    src/test/cases/test_bench_stats.c \
    src/test/cases/test_durability_ordering.c \
    src/test/cases/test_marker_v2.c \
    src/test/cases/test_window_release_routes.c \
    src/test/cases/test_pregrow_marker_gate.c \
    src/test/cases/test_legacy_window_delete_terminal_hooks.c \
    src/test/cases/test_durability_sync_failures.c \
    src/test/cases/test_durability_epoch_sync.c \
    src/test/cases/test_durability_epoch_marker_dir.c \
    src/test/cases/test_commit_phase_metrics.c \
    src/test/cases/test_bulk_idx_sync_batching.c \
    src/test/cases/test_bulk_idx_types_batching.c \
    src/test/cases/test_sequence_durability.c \
    src/test/cases/test_file_ops_roundtrip.c \
    src/test/cases/test_bulk_commit_window_default.c \
    src/test/cases/test_durability_sync_cache_paths.c \
    src/test/cases/test_embedded_bg_threads.c \
    src/test/cases/test_read_objlock_contention.c \
    src/test/cases/test_backup_objlock.c \
    src/test/cases/test_backup_files.c \
    src/test/cases/test_backup_copy_sparse.c \
    src/test/cases/test_restore_tokens.c \
    src/test/cases/test_restore_tokens_opt_in.c \
    src/test/cases/test_backup_restore_auto_key.c \
    src/test/cases/test_token_overwrite.c \
    src/test/cases/test_cli_insert_request.c \
    src/test/cases/test_cli_req_helpers.c \
    src/test/cases/test_cli_conn.c \
    src/test/cases/test_kfcache_sync_range.c \
    src/test/cases/test_kf_pwrite_window.c \
    src/test/cases/test_kf_counter_recount.c \
    src/test/cases/test_btheal_verify.c \
    src/test/cases/test_btheal_startup.c \
    src/test/cases/test_btheal_state.c \
    src/test/cases/test_btheal_runtime.c \
    src/test/cases/test_bmheal_unit.c \
    src/test/cases/test_bmheal_runtime.c \
    src/test/cases/test_marker_slot.c \
    src/test/cases/test_kfcache_reader_eviction.c \
    src/test/cases/test_deferred_window_faults.c \
    src/test/cases/test_bulk_activation_synced.c \
    src/test/cases/test_idx_touch_long_name.c \
    src/test/cases/test_idx_touch_type_collapse.c \
    src/test/cases/test_bulk_res_map_alloc_fail.c \
    src/test/cases/test_finalize_index_apply_fail_once.c \
    src/test/cases/test_finalize_stops_after_failure.c \
    src/test/cases/test_kfm2_replay_own_slot.c \
    src/test/cases/test_deferred_tombstone_after_barrier.c \
    src/test/cases/test_shard_stats_hint.c \
    src/test/cases/test_count_saturation.c \
    src/test/cases/test_vacuum_recommend_overflow.c \
    src/test/cases/test_estimate_index_packed.c \
    src/test/cases/test_startup_validator.c \
    src/test/cases/test_legacy_root_refused.c \
    src/test/cases/test_index_splits_curve.c \
    src/test/cases/test_index_fanout_reindex.c \
    src/test/cases/test_range_coalesce.c \
    src/test/cases/test_count_varchar_field.c \
    src/test/cases/test_get_fields.c \
    src/test/cases/test_vacuum_recount_validation.c \
    src/test/cases/test_vacuum_param_validation.c \
    src/test/cases/test_slotcask_basic.c \
    src/test/cases/test_slotcask_v2_object.c \
    src/test/cases/test_slotcask_cas.c \
    src/test/cases/test_slotcask_v2_wire.c \
    src/test/cases/test_slotcask_v2_query.c \
    src/test/cases/test_bulk_update_criteria.c \
    src/test/cases/test_bulk_update_if_by_key.c \
    src/test/cases/test_audit_minors.c \
    src/test/cases/test_segment_bounds.c \
    src/test/cases/test_index_damage.c \
    src/test/cases/test_boundary_values.c \
    src/test/cases/test_cursor_autokey.c \
    src/test/cases/test_bulk_delete_slice3.c \
    src/test/cases/test_bulk_update_slice3.c \
    src/test/cases/test_bulk_update_chunking.c \
    src/test/cases/test_bulk_update_faults.c \
    src/test/cases/test_slotcask_v2_bulk_packed.c \
    src/test/cases/test_bulk_delete_criteria_indexed.c \
    src/test/cases/test_bulk_delete_budget.c \
    src/test/cases/test_slotcask_v2_parity.c \
    src/test/cases/test_slotcask_v2_schema.c \
    src/test/cases/test_slotcask_v2_crash.c \
    src/test/cases/test_slotcask_active_recovery_resync.c \
    src/test/cases/test_slotcask_grave_run_frontier.c \
    src/test/cases/test_slotcask_v2_concurrent.c \
    src/test/cases/test_varlen_pool_donation_stride.c \
    src/test/cases/test_single_op_index_sync.c \
    src/test/cases/test_v2_index_leak_on_clear.c \
    src/test/cases/test_btree.c \
    src/test/cases/test_btree_bulk_merge_delete_race.c \
    src/test/cases/test_ordered_walk_kfcache_deadlock.c \
    src/test/cases/test_ordered_walk_kfcache_deadlock_single_write.c \
    src/test/cases/test_ordered_walk_multishard_skip.c \
    src/test/cases/test_ordered_walk_ordered_ranges.c \
    src/test/cases/test_composite_in_multishard_duplicate.c \
    src/test/cases/test_btree_bulk_merge_tie_duplicate.c \
    src/test/cases/test_btree_inplace_leaf.c \
    src/test/cases/test_btcache_evict_race.c \
    src/test/cases/test_btree_value_hash_sort.c \
    src/test/cases/test_bt_cache_writer_starvation.c \
    src/test/cases/test_json_escape.c \
    src/test/cases/test_index_varchar_unescape.c \
    src/test/cases/test_varchar_malformed_escape_policies_packed.c \
    src/test/cases/test_timestamp.c \
    src/test/cases/test_datetimems.c \
    src/test/cases/test_bitmap_index.c \
    src/test/cases/test_bitmap_kfcache_lock_order.c \
    src/test/cases/test_bm_intersect_count.c \
    src/test/cases/test_enum.c \
    src/test/cases/test_null_bugs.c \
    src/test/cases/test_null_storage.c \
    src/test/cases/test_null_criteria.c \
    src/test/cases/test_null_index.c \
    src/test/cases/test_null_bulk.c \
    src/test/cases/test_null_agg_order.c \
    src/test/cases/test_null_review_fixes.c \
    src/test/cases/test_not_null_schema.c \
    src/test/cases/test_cas_tree_if_packed.c \
    src/test/cases/test_return_record.c \
    src/test/cases/test_computed_update_packed.c \
    src/test/cases/test_write_reservation.c \
    src/test/cases/test_cas_guards.c \
    src/test/cases/test_cas_guard_race.c \
    src/test/cases/test_guard_corrupt_flag.c \
    src/test/cases/test_guard_proof.c \
    src/test/cases/test_guard_condition_proof.c \
    src/test/cases/test_not_null_edit_modifiers.c \
    src/test/cases/test_not_null_writes.c \
    src/test/cases/test_not_null_updates_packed.c \
    src/test/cases/test_not_null_edit_gate.c \
    src/test/cases/test_long_field_def.c \
    src/test/cases/test_edit_long_default.c \
    src/test/cases/test_ipv4.c \
    src/test/cases/test_ipv6.c \
    src/test/cases/test_kf_auto_defaults.c \
    src/test/cases/test_kf_uncapped_growth.c \
    src/test/cases/test_kf_resplit_cap.c \
    src/test/cases/test_trigram_index.c \
    src/test/cases/test_config_encode.c \
    src/test/cases/test_scalar_conversion_safety.c \
    src/test/cases/test_type_correctness_acceptance.c \
    src/test/cases/test_finance_routes.c \
    src/test/cases/test_predicate_equivalence.c \
    src/test/cases/test_bulk_stage_ungrown.c \
    src/test/cases/test_bulk_chain_pregrow.c \
    src/test/cases/test_bulk_res_count.c \
    src/test/cases/test_bitmap_window_order.c \
    src/test/cases/test_bitmap_window_duplicates.c \
    src/test/cases/test_bitmap_resplit.c \
    src/test/cases/test_bitmap_cache_lock_errors.c \
    src/test/cases/test_bitmap_open_failures.c \
    src/test/cases/test_bitmap_hardening.c \
    src/test/cases/test_bulk_chain_bitmap_path.c \
    src/test/cases/test_scalar_routes_checked.c \
    src/test/cases/test_scalar_csv_update.c \
    src/test/cases/test_scalar_grammar_routes.c \
    src/test/cases/test_decnum_core.c \
    src/test/cases/test_scalar_grammar_core.c \
    src/test/cases/test_layout_manifest.c \
    src/test/cases/test_schema_conf_editor.c \
    src/test/cases/test_drop_object_journal.c \
    src/test/cases/test_restore_geometry_refused.c \
    src/test/cases/test_single_write_pending.c \
    src/test/cases/test_idx_err_text.c \
    src/test/cases/test_btree_atomic_create.c \
    src/test/cases/test_tombstone_keeps_location.c \
    src/test/cases/test_explain_walk_error.c \
    src/test/cases/test_decimal_order_decode.c \
    src/test/cases/test_agg_exact_core.c \
    src/test/cases/test_packed_record_codec.c \
    src/test/cases/test_packed_record_storage.c \
    src/test/cases/test_typed_row_adapter.c \
    src/test/cases/test_owning_write_hooks.c \
    src/test/cases/test_single_write_integration.c \
    src/test/cases/test_single_write_key_validation.c \
    src/test/cases/test_key_escape_roundtrip.c \
    src/test/cases/test_key_invalid_escape.c \
    src/test/cases/test_key_control_byte_hatch.c \
    src/test/cases/test_bulk_insert_error_groups.c \
    src/test/cases/test_bulk_insert_delimited_shape.c \
    src/test/cases/test_bulk_insert_dry_run.c \
    src/test/cases/test_bulk_insert_response_shape.c \
    src/test/cases/test_bulk_insert_budget_reject.c \
    src/test/cases/test_bulk_criteria_cap_overflow.c \
    src/test/cases/test_single_write_unknown_field.c \
    src/test/cases/test_single_write_dry_run.c \
    src/test/cases/test_single_write_delete_guard.c \
    src/test/cases/test_typed_bulk_insert.c \
    src/test/cases/test_typed_bulk_prebuild.c \
    src/test/cases/test_bulk_budget_accounting.c \
    src/test/cases/test_bulk_reserve.c \
    src/test/cases/test_bulk_memory_diet.c \
    src/test/cases/test_bulk_prep_passes.c \
    src/test/cases/test_bulk_prep_parallel.c \
    src/test/cases/test_bulk_write_timeout.c \
    src/test/cases/test_request_buffer.c \
    src/test/cases/test_bulk_merge_budget.c \
    src/test/cases/test_seg_preextend.c \
    src/test/cases/test_slotcask_block_reserve.c \
    src/test/cases/test_typed_bulk_update.c \
    src/test/cases/test_whole_record_readers.c \
    src/test/cases/test_packed_json_projection.c \
    src/test/cases/test_packed_named_projection.c \
    src/test/cases/test_packed_csv.c \
    src/test/cases/test_packed_csv_commands.c \
    src/test/cases/test_r1_routes.c src/test/cases/test_r2_predicate_verification.c \
    src/test/cases/test_get_multi_matching.c \
    src/test/cases/test_read_buffer.c \
    src/test/cases/test_inline_csv_in_place.c \
    src/test/cases/test_version_gate.c \
    src/test/cases/test_version_gate_2026_11.c \
    src/test/cases/test_datetime_evening.c \
    src/test/cases/test_error_paths.c \
    src/test/cases/test_explain.c \
    src/test/cases/test_dispatch_leak_paths.c \
    src/test/cases/test_removed_storage_surfaces.c \
    src/test/cases/test_keyset.c \
    src/test/cases/test_kef_batches.c \
    src/test/cases/test_objlock_dynamic_growth.c \
    src/test/cases/test_objlock_unit.c \
    src/test/cases/test_query_plan_in_oom.c \
    src/test/cases/test_parallel.c \
    src/test/cases/test_planner_edge_cases.c \
    src/test/cases/test_signal_handling.c \
    src/test/cases/test_simd.c \
    src/test/cases/test_cache_identity_epoch.c \
    src/test/cases/test_pathidx.c \
    src/test/cases/test_cache_admission.c \
    src/test/cases/test_slottab.c \
    src/test/cases/test_lockpool.c \
    src/test/cases/test_find_empty_value.c \
    src/test/cases/test_join_scan.c \
    src/test/cases/test_rebuild_paced.c \
    src/test/cases/test_find_update_gap.c \
    src/test/cases/test_btree_walk_order.c \
    src/test/cases/test_bulk_split_leftover.c \
    src/test/cases/test_cache_single_entry.c \
    src/test/cases/test_cache_sync_failed.c \
    src/test/cases/test_kfcache_staleness.c \
    src/test/cases/test_kf_open_file_race.c \
    src/test/cases/test_segcache_staleness.c \
    src/test/cases/test_slotcask_api.c \
    src/test/cases/test_tls_unit.c \
    src/test/cases/test_variable_length.c \
    src/test/cases/test_nql.c \
    src/test/cases/test_nql_quoted_literals.c \
    src/test/cases/test_nql_joins.c \
    src/test/cases/test_util.c \
    src/test/cases/test_agg_topn_stream.c \
    src/test/cases/test_agg_topn_exact.c \
    src/test/cases/test_find_orderby_selective.c \
    src/test/cases/test_planner_trigram_selectivity.c \
    src/test/cases/test_cardinality_estimate.c \
    src/test/cases/test_order_walk_range_bounds.c \
    src/test/cases/test_planner_broad_ordered_walk.c \
    src/test/cases/test_planner_sort_vs_walk.c \
    src/test/cases/test_planner_cost_model.c \
    src/test/cases/test_planner_materialization_guard.c \
    src/test/cases/test_planner_op_capability.c \
    src/test/cases/test_d1_composite_executor.c \
    src/test/cases/test_composite_in_fold.c \
    src/test/cases/test_composite_typed.c \
    src/test/cases/test_composite_selectivity_guard.c \
    src/test/cases/test_composite_range_fold.c \
    src/test/cases/test_composite_prefix_routing.c \
    src/test/cases/test_d3_order_walk_executor.c \
    src/test/cases/test_ft_float_consistency.c \
    src/test/cases/test_reindex_spill_collision.c \
    src/test/cases/test_slow_query_log.c \
    src/test/cases/test_find_with_total.c \
    src/test/cases/test_fetch_keyset_walk.c \
    src/test/cases/test_value_surrogate_pairs.c \
    src/test/cases/test_read_param_validation.c \
    src/test/cases/test_find_subtree_totals.c \
    src/test/cases/test_o_direct_scan.c \
    src/test/cases/test_odirect_carry_record.c \
    src/test/cases/test_registry_single_flight.c \
    src/test/cases/test_add_indexes_single_scan.c \
    src/test/cases/test_secure_random_keys.c \
    src/test/cases/test_coverity_disk_corruption_segments.c \
    src/test/cases/test_coverity_disk_corruption_btree.c \
    src/test/cases/test_coverity_disk_corruption_bitmap.c \
    src/test/cases/test_coverity_seg_scan_varlen_overflow.c \
    src/test/cases/test_coverity_encode_criterion_overflow.c \
    src/test/cases/test_coverity_group_by_overflow.c \
    src/test/cases/test_coverity_join_buf_overflow.c \
    src/test/cases/test_server_dispatch_validation.c \
    src/test/cases/test_agg_input_validation.c \
    src/test/cases/test_nql_agg_filter_flag.c \
    src/test/cases/test_nql_input_validation.c \
    src/test/cases/test_criteria_operator_alias.c \
    src/test/cases/test_criteria_op_tree_error.c \
    src/test/cases/test_criteria_field_value_validation.c \
    src/test/cases/test_agg_having_or.c \
    src/test/cases/test_agg_having_nested.c \
    src/test/cases/test_agg_having_json_or.c \
    src/test/cases/test_agg_having_json_and.c \
    src/test/cases/test_agg_having_no_group_regression.c \
    src/test/cases/test_criteria_in_then_invalid_leak.c \
    src/test/cases/test_criteria_between_missing_value2.c \
    src/test/cases/test_nql_agg_filter_override_leak.c \
    src/test/cases/test_nql_filter_parse_error_leak.c \
    src/test/cases/test_kf_window_replay_double_booking.c \
    src/test/cases/test_marker_replay_unlocked.c \
    src/test/cases/test_nql_order_by_direction.c \
    src/test/cases/test_json_aggregate_order_case.c \
    src/test/cases/test_runner_parallel.c \
    src/test/cases/test_san_gate.c \
    src/test/cases/test_update_partial_concurrent.c \
    src/test/cases/test_version_compare.c \
    src/test/cases/test_version_compat.c \
    src/test/cases/test_reindex_bitmap_resplit.c \
    src/test/cases/test_drop_object_read_wire.c \
    src/test/cases/test_registry_uaf_invalidate.c \
    src/test/cases/test_slotcask_registry_tombstone.c \
    src/test/cases/test_idx_cache_tombstone.c \
    src/test/cases/test_typed_cache_scale.c \
    src/test/cases/test_field_name_validation.c \
    src/test/cases/test_edit_field_single_reply.c \
    src/test/cases/test_index_spec_validation.c \
    src/test/cases/test_remove_field_typed_index.c \
    src/test/cases/test_schema_publish_failure.c \
    src/test/cases/test_files_audit.c \
    src/test/cases/test_index_conf_read_line.c \
    src/test/cases/test_index_conf_nul_rewriters.c \
    src/test/cases/test_fields_conf_nul.c \
    src/test/cases/test_reindex_strict_durable.c \
    src/test/cases/test_index_conf_stale_field.c \
    src/test/cases/test_auto_reshard_failed_list.c \
    src/test/cases/test_compact_tail_probe.c \
    src/test/cases/test_bulk_lookup_kf_held_gap.c \
    src/test/cases/test_varlen_scan_resync.c \
    src/test/cases/test_varlen_scan_resync_odirect.c \
    src/test/cases/test_varlen_compact_stat_resync.c \
    src/test/cases/test_slotcask_vacuum_grave_run.c \
    src/test/cases/test_slotcask_compact_pool_consumed.c \
    src/test/cases/test_od_scan_healthy_tail.c \
    src/test/cases/test_varlen_compact_recipient_resync.c \
    src/test/cases/test_varlen_compact_donor_resync.c \
    src/test/cases/test_varlen_compact_donor_preserved_on_desync.c \
    src/test/cases/test_version_startup_paths.c \
    src/test/cases/test_varlen_compact_crash_mid_migration.c \
    src/test/cases/test_bt_kf_inversion_stream_find.c \
    src/test/cases/test_stream_find_chunk_resume.c \
    src/test/cases/test_shard_count_nested_kf_read.c \
    src/test/cases/test_count_bitmap_bulk_lock_order.c \
    src/test/cases/test_bitmap_stream_find_flush_gate.c \
    src/test/cases/test_backup_restore_errors.c \
    src/test/cases/test_restore_swap_commit.c \
    src/test/cases/test_query_slot_all_grammars.c \
    src/test/cases/test_query_slot_counter.c \
    src/test/cases/test_compact_donor_kf_sync.c \
    src/test/audit/audit_crash_restart.c \
    src/test/audit/audit_planner_diff.c \
    src/test/audit/audit_fault_inject.c \
    src/test/audit/audit_craft_grave_frontier.c \
    src/test/audit/audit_gate_resplit_bitmap.c \
    src/test/audit/audit_repro_resplit_msync.c \
    src/test/audit/audit_repro_vacuum_marker.c \
    src/test/audit/audit_repro_text_protocol_auth.c \
    src/test/audit/audit_repro_token_chain.c \
    src/test/audit/audit_repro_idle_connections.c \
    src/test/audit/audit_repro_server_file_read.c \
    src/db/util.c \
    src/db/durability.c \
    src/db/durability_epoch.c \
    src/bench/bench_stats.c \
    src/bench/bench_common.c \
    src/db/slotcask.c \
    src/db/parallel.c \
    src/db/storage.c \
    src/db/index.c \
    src/db/keyset.c \
    src/db/simd.c \
    src/db/tls.c \
    src/db/btree.c src/db/btheal.c \
    src/db/bitmap.c \
    src/db/pathidx.c \
    src/db/slottab.c \
    src/db/trigram.c \
    src/db/objlock.c \
    src/db/io_direct.c \
    src/db/query.c \
    src/db/query_aggregate.c \
    src/db/query_join.c \
    src/db/query_plan.c \
    src/db/query_maint.c \
    src/db/query_schema.c \
    src/db/query_bulk.c \
    src/db/query_find.c \
    src/db/server.c \
    src/db/config.c \
    src/db/type_desc.c \
    src/db/embedded.c \
    src/db/nql.c \
    src/cli/req.c \
    src/cli/conn.c \
    -Isrc/db -Isrc/test -Isrc/bench -Isrc/cli \
    $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS -lpthread -lssl -lcrypto
[ "$DO_STRIP" = 1 ] && strip shard-db-test

# audit fault-injection interposer — LD_PRELOAD'd into shard-db-test-server
# by the audit campaign's fault harness (src/test/audit/audit_fault_inject.c).
# Tool artifact: never linked into a shipped binary, never preloaded outside
# audit runs. Linux-only: the harness interposes ELF symbols via LD_PRELOAD
# (a Mach-O preload needs DYLD_INSERT_LIBRARIES and different semantics), so
# the fault harness fails closed with a clear message on other platforms.
if [ "$(uname -s)" = "Linux" ]; then
    gcc -shared -fPIC -O1 -g -Wall -o build/bin/audit-faultlib.so audit/faultlib.c -ldl
fi

# SKIP_BENCH=1 skips the bench runner (CodeQL builds set it: the benches take
# their data dir from getenv and are not shipped code, so they stay out of the
# analysed program).
if [ -z "$SKIP_BENCH" ]; then
# shard-db-bench — bench runner. Same TCP+TLS client as shard-db-test,
# different output format (latency histograms + throughput). Future bench
# files under src/bench/ get listed here.
gcc $MODE_CFLAGS -o shard-db-bench \
    src/bench/shard-db-bench.c \
    src/bench/bench_common.c \
    src/bench/bench_stats.c \
    src/bench/bench_table.c \
    src/bench/bench_kv.c \
    src/bench/bench_kv_parallel.c \
    src/bench/bench_grow.c \
    src/bench/bench_invoice.c \
    src/bench/bench_parallel.c \
    src/bench/bench_queries.c \
    src/bench/bench_cache_pollution.c \
    src/bench/bench_joins.c \
    src/bench/bench_incremental.c \
    src/bench/bench_btree.c \
    src/bench/bench_single_write.c \
    src/bench/bench_read_path.c \
    src/bench/bench_write_path.c \
    src/bench/bench_bulk_insert.c \
    src/bench/bench_bulk_update.c \
    src/bench/bench_bitmap_vs_btree.c \
    src/bench/bench_trigram_sizing.c \
    src/test/test_client.c \
    src/test/test_runner.c \
    src/test/fixtures.c \
    src/db/util.c \
    src/db/durability.c \
    src/db/durability_epoch.c \
    src/db/parallel.c \
    src/db/storage.c \
    src/db/index.c \
    src/db/keyset.c \
    src/db/btree.c src/db/btheal.c \
    src/db/bitmap.c \
    src/db/pathidx.c \
    src/db/slottab.c \
    src/db/trigram.c \
    src/db/objlock.c \
    src/db/tls.c \
    src/db/slotcask.c \
    src/db/simd.c \
    src/db/io_direct.c \
    src/db/query.c \
    src/db/query_aggregate.c \
    src/db/query_join.c \
    src/db/query_plan.c \
    src/db/query_maint.c \
    src/db/query_schema.c \
    src/db/query_bulk.c \
    src/db/query_find.c \
    src/db/server.c \
    src/db/config.c src/db/decnum.c src/db/decimal_order.c src/db/agg_exact.c src/db/scalar_grammar.c src/db/typed_index.c src/db/packed_record.c src/db/typed_row.c src/db/typed_bulk_insert.c src/db/packed_csv_command.c src/db/typed_read_command.c src/db/schema_wire.c \
    src/db/type_desc.c \
    src/db/embedded.c \
    src/db/nql.c \
    -Isrc/db -Isrc/test -Isrc/bench \
    $OSSL_CFLAGS $OSSL_LDFLAGS $MODE_LDFLAGS -lpthread -lssl -lcrypto
[ "$DO_STRIP" = 1 ] && strip shard-db-bench
fi

mkdir -p build/bin

# Purge any dev-run artifacts so `./build.sh` always emits a clean tree.
# When the daemon is exercised from build/bin during local testing it
# creates build/db (DB_ROOT="../db") + build/logs (LOG_DIR="../logs") +
# possibly a build/bin/db.env if the operator copied from the example.
# Strip those here so `cp build/bin/ <prod>:/opt/shard-db/bin/` upgrades
# don't accidentally drag dev state along.
rm -rf build/db build/logs
rm -f  build/bin/db.env

cp shard-db shard-cli shard-db-test shard-db-test-server build/bin/
[ -f shard-db-bench ] && cp shard-db-bench build/bin/
cp src/db/shard_db.h build/bin/

# Ship as db.env.example — operator copies to db.env on first deploy. Avoids
# overwriting the existing config when an upgrade tarball lands on top.
cat > build/bin/db.env.example << 'EOF'
# Server identity + networking
export DB_ROOT="../db"
export PORT=9199
export TIMEOUT=0

# Logging
export LOG_DIR="../logs"
export LOG_LEVEL=3
export LOG_RETAIN_DAYS=7
export SLOW_QUERY_MS=500
# Cost-model: random-read penalty vs sequential (fetch-and-check beats full
# scan when matches < live_rows / RANDOM_SEQ_COST_RATIO). Higher = prefer scan.
export RANDOM_SEQ_COST_RATIO=8

# Threading + concurrency
export THREADS=0
export POOL_CHUNK=0
export WORKERS=0
# I/O thread pool size. 0 = auto = 4 × nproc. Separate from the CPU pool
# (THREADS) — I/O threads wait on page faults and benefit from
# oversubscription without starving CPU-bound queries.
export IO_THREADS=0
# Max queries in flight. 0 = auto = max(4, min(nproc, 32)).
# Worst-case query-buffer RAM = MAX_CONCURRENT_QUERIES × QUERY_BUFFER_MB.
# Clients hitting the cap get {"error":"server at capacity"} immediately
# and should retry. Lower to leave more headroom for OS page cache;
# raise on a beefy box with many short-lived queries.
export MAX_CONCURRENT_QUERIES=0
# Record count per synchronous indexed durability window.
export BULK_COMMIT_WINDOW=4096

# Request + query limits
export GLOBAL_LIMIT=100000
export MAX_REQUEST_SIZE=33554432
export IDLE_TIMEOUT_SEC=300      # close connections idle this long (0 = off)
export HANDSHAKE_TIMEOUT_SEC=10   # TLS handshake timeout (0 = off)
# Per-query intermediate buffer. With MAX_CONCURRENT_QUERIES bounding
# fan-in, worst-case RAM stays predictable. 256 MB is sized for ~16
# concurrent queries on a 16 GB host; auto-tunes upward on big-RAM
# hosts with low slot counts.
export QUERY_BUFFER_MB=256

# Indexes + cache
export INDEX_PAGE_SIZE=4096
export FCACHE_MAX=4096
# BT_CACHE_MAX is no longer configurable — derived as FCACHE_MAX/4 since 2026.05.1.
# Per-pass memory budget for cmd_add_indexes / reindex. Multi-field builds
# group fields into passes that fit under this budget; an oversized single
# field still runs alone. Crank up on big-RAM hosts to fit more fields per
# pass (faster) or down on small VPS to cap peak.
export INDEX_BUILD_BUDGET_MB=1024

# Full-scan O_DIRECT chunk size (MB). Each parallel worker reads shard data
# in chunks of this size using O_DIRECT (cache-bypassing pread). Larger chunks
# reduce syscall overhead on fast NVMe; smaller chunks reduce peak RAM.
# Default 32 MB if unset. Peak O_DIRECT RAM ~ 2 × DB_ODIRECT_BUF_MB × workers.
export DB_ODIRECT_BUF_MB=32

# Auth + access
export TOKEN_CAP=1024
export DISABLE_LOCALHOST_TRUST=0

# Startup warmup — primes userspace caches (schema, slotcask registry,
# kfcache) and the OS page cache for kf + index shards so the first
# user query is O(1).
#   async (default)  joinable background thread races first queries
#   sync             block startup until warmup completes
#   off              skip entirely (rely on lazy cache populate)
# Warmup itself fans out per-shard / per-file through the global pool
# (THREADS), so its parallelism scales with pool size.
export WARMUP=async

# Auto-vacuum — opt-in background thread that runs plain `vacuum` on
# objects exceeding the recommendation thresholds below. Same thresholds
# drive the manual `vacuum-check` command's "vacuum":true output, so
# operator and daemon agree on what needs cleaning.
#   AUTO_VACUUM=1                         to enable
#   AUTO_VACUUM_INTERVAL_SEC>=60          poll cadence (1-min floor)
#   VACUUM_RECOMMEND_TOMBSTONE_PCT=N      vacuum when deleted/total >= N%
#   VACUUM_RECOMMEND_MIN_DELETED=N        absolute floor on deleted count
# Defaults match the historic hardcoded values (10% / 1000) so existing
# operators see no behaviour change.
export AUTO_VACUUM=0
export AUTO_VACUUM_INTERVAL_SEC=3600
export VACUUM_RECOMMEND_TOMBSTONE_PCT=10
export VACUUM_RECOMMEND_MIN_DELETED=1000

# Native TLS — set TLS_ENABLE=1 + TLS_CERT/TLS_KEY (server) and TLS_CA (client)
# to require TLS 1.3 on PORT. Default 0 = plaintext TCP. Front the daemon
# with nginx/HAProxy if you already have an existing cert pipeline.
export TLS_ENABLE=0
export TLS_CERT=""
export TLS_KEY=""
export TLS_CA=""
export TLS_SKIP_VERIFY=0
EOF

echo "Built: build/bin/"

# Opt-in documentation gate (not part of CI): CHECK_DOCS=1 fails the build when
# an {"error":"..."} literal in src/db/*.c is missing from
# docs/reference/error-codes.md.
if [ "${CHECK_DOCS:-}" = "1" ]; then
    echo ""
    echo "Checking error-code docs..."
    sh scripts/check-error-docs.sh || { echo "BUILD FAILED: undocumented error strings" >&2; exit 1; }
fi

# Run the C test suite after every build unless explicitly skipped.
# Each test self-spawns its own daemon (fork+exec) on a free port and
# tears down on exit, so they're safe to run from anywhere. Set
# SKIP_TESTS=1 to suppress (e.g. during quick edit/compile loops).
if [ -z "$SKIP_TESTS" ]; then
    echo ""
    echo "Running C tests..."
    if ! ./build/bin/shard-db-test run-all 2>&1 | tee /tmp/shard-db-build-tests.log; then
        echo ""
        echo "BUILD FAILED: tests reported failures (see output above and /tmp/shard-db-build-tests.log)" >&2
        exit 1
    fi
    # `run-all` exits 0 even when individual cases fail unless we check the
    # final summary. Grep for failures in the log to be safe.
    if grep -q "not ok " /tmp/shard-db-build-tests.log; then
        echo ""
        echo "BUILD FAILED: tests reported assertion failures (see /tmp/shard-db-build-tests.log)" >&2
        exit 1
    fi
fi

echo "Deploy: copy build/bin/ contents to your install dir (e.g. /opt/shard-db/bin/)."
echo "First-time setup: cp db.env.example db.env, edit, then ./shard-db start."
BUILD_VERSION=$(sed -n 's/^#define SHARD_DB_VERSION "\(.*\)"/\1/p' src/db/version.h)
BUILD_REQUIRED_SOURCE_VERSION=$(sed -n 's/^#define SHARD_DB_REQUIRED_SOURCE_VERSION "\(.*\)"/\1/p' src/db/version.h)
echo "Upgrades: this build is shard-db $BUILD_VERSION. A filesystem-empty DB_ROOT initializes directly; every non-empty root must have valid clean-open evidence at or after shard-db $BUILD_REQUIRED_SOURCE_VERSION (the minimum supported source). The first start on a database older than 2027.01.1 reindexes every indexed object before serving. There is no layout migration: install 2026.11.1, start it once to completion against the DB_ROOT, stop it cleanly, then install this version. Startup also refuses any non-packed object, any token-less schema.conf line, and any unusable rebuild-txn metadata. Run './shard-db version' to inspect a binary without starting it. Legacy v1 objects (pre-2026.05.5) still require the historical 2026.05.4 ./migrate upgrade path before this binary can open them."
