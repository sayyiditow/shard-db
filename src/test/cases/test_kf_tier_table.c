/* test_kf_tier_table.c — pins the kf slot tier table (2026-12-26 tiers).
 *
 * The tier must keep total capacity at the 75 % growth trigger
 * non-decreasing as splits double, with equality exactly at the three
 * tier-step pairs (16/32, 256/512, 1024/2048). Standalone; no daemon. */
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

static int test_kf_tier_table_run(void) {
    static const int all_splits[] = { 4, 8, 16, 32, 64, 128, 256, 512,
                                      1024, 2048, 4096 };
    const int n = (int)(sizeof(all_splits) / sizeof(all_splits[0]));
    size_t slots[11];
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)0);

    for (int i = 0; i < n; i++)
        slots[i] = slotcask_default_slots_for_splits(all_splits[i]);

    atomic_store(&g_shard_test_kf_initial_slots, saved);

    /* Exact tiers. */
    ASSERT_EQ_INT((long long)slots[0], (long long)(512u * 1024), "splits=4 -> 512K");
    ASSERT_EQ_INT((long long)slots[1], (long long)(512u * 1024), "splits=8 -> 512K");
    ASSERT_EQ_INT((long long)slots[2], (long long)(512u * 1024), "splits=16 -> 512K");
    ASSERT_EQ_INT((long long)slots[3], (long long)(256u * 1024), "splits=32 -> 256K");
    ASSERT_EQ_INT((long long)slots[4], (long long)(256u * 1024), "splits=64 -> 256K");
    ASSERT_EQ_INT((long long)slots[5], (long long)(256u * 1024), "splits=128 -> 256K");
    ASSERT_EQ_INT((long long)slots[6], (long long)(256u * 1024), "splits=256 -> 256K");
    ASSERT_EQ_INT((long long)slots[7], (long long)(128u * 1024), "splits=512 -> 128K");
    ASSERT_EQ_INT((long long)slots[8], (long long)(128u * 1024), "splits=1024 -> 128K");
    ASSERT_EQ_INT((long long)slots[9], (long long)(64u * 1024),  "splits=2048 -> 64K");
    ASSERT_EQ_INT((long long)slots[10], (long long)(64u * 1024), "splits=4096 -> 64K");

    /* Total capacity at the 75 % trigger: splits * slots, non-decreasing
       as splits double; equal exactly at (16,32), (256,512), (1024,2048). */
    for (int i = 1; i < n; i++) {
        size_t prev_cap = (size_t)all_splits[i - 1] * slots[i - 1];
        size_t cap      = (size_t)all_splits[i] * slots[i];
        ASSERT_TRUE(cap >= prev_cap, "capacity non-decreasing");
        int flat_pair = (all_splits[i - 1] == 16 || all_splits[i - 1] == 256 ||
                         all_splits[i - 1] == 1024);
        if (flat_pair)
            ASSERT_EQ_INT((long long)cap, (long long)prev_cap, "capacity flat at tier step");
        else
            ASSERT_EQ_INT((long long)cap, (long long)prev_cap * 2, "capacity doubles off a tier step");
    }
    return 0;
}

TEST_REGISTER("test-kf-tier-table", test_kf_tier_table_run)
