/* src/test/cases/test_index_splits_curve.c
 * Smoke test for the non-linear index_splits_for() curve. Pins the
 * full table so a future "fix" that accidentally drops a tier or
 * inverts the plateau pattern fails loudly.
 *
 * No daemon needed — pure unit test against the inline helper.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include <stdio.h>

static int test_index_splits_curve_run(void) {
    /* The full proposed curve. Don't change this table without
       coordinating with reindex behaviour: objects built at a changed
       splits keep the old file layout until a full reindex rewrites it. */
    struct { int splits; int expected_idx; } cases[] = {
        { 4,      1 },
        { 8,      2 },
        { 16,     2 },
        { 32,     4 },
        { 64,     4 },
        { 128,    8 },
        { 256,    8 },
        { 512,   16 },
        { 1024,  16 },
        { 2048,  32 },
        { 4096,  64 },
    };

    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int got = index_splits_for(cases[i].splits);
        char desc[64];
        snprintf(desc, sizeof(desc), "splits=%d → idx=%d",
                 cases[i].splits, cases[i].expected_idx);
        ASSERT_EQ_INT(got, cases[i].expected_idx, desc);
    }

    /* Invariant: every result is a power of 2 (so per-file mod math stays cheap). */
    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int n = index_splits_for(cases[i].splits);
        char desc[64];
        snprintf(desc, sizeof(desc), "splits=%d idx is power of 2", cases[i].splits);
        ASSERT_TRUE((n & (n - 1)) == 0, desc);
    }

    /* Invariant: idx_splits divides splits (every data shard maps cleanly
       to one idx shard, no leftover shards orphaned). */
    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int s = cases[i].splits;
        int n = index_splits_for(s);
        char desc[64];
        snprintf(desc, sizeof(desc), "splits=%d idx_splits divides splits", s);
        ASSERT_TRUE(s % n == 0, desc);
    }

    /* Invariant: monotonic — bigger splits never produces fewer idx files. */
    int prev = 0;
    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int n = index_splits_for(cases[i].splits);
        char desc[64];
        snprintf(desc, sizeof(desc), "splits=%d idx >= prev (%d >= %d)",
                 cases[i].splits, n, prev);
        ASSERT_TRUE(n >= prev, desc);
        prev = n;
    }

    /* Invariant: distribution — with the real idx_shard_for_hash, every
       data shard routes into [0, idx_n) and each idx shard receives
       exactly splits / idx_n data shards (contiguous-locality mapping). */
    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int s = cases[i].splits;
        int n = index_splits_for(s);
        int per = s / n;
        int counts[4096] = { 0 };   /* max idx count is bounded by splits <= 4096 */
        for (int d = 0; d < s; d++) {
            uint8_t hash16[16] = { 0 };
            hash16[0] = (uint8_t)(d >> 8);   /* big-endian data shard id */
            hash16[1] = (uint8_t)(d & 0xff);
            int idx = idx_shard_for_hash(hash16, s);
            char desc[64];
            snprintf(desc, sizeof(desc), "splits=%d data shard %d routes to idx %d in [0,%d)",
                     s, d, idx, n);
            ASSERT_TRUE(idx >= 0 && idx < n, desc);
            counts[idx]++;
        }
        for (int j = 0; j < n; j++) {
            char desc[64];
            snprintf(desc, sizeof(desc), "splits=%d idx shard %d holds %d data shards (want %d)",
                     s, j, counts[j], per);
            ASSERT_EQ_INT(counts[j], per, desc);
        }
    }

    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-index-splits-curve", test_index_splits_curve_run)
