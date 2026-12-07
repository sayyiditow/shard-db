/* src/test/cases/test_vacuum_recommend_overflow.c
 * VC-1 (audit slice 4, T6): the vacuum recommendation must be computed in
 * 64-bit. With int arithmetic, deleted * 100 overflows past ~21M tombstones
 * and (live + deleted) * pct past ~214M records, so large objects were
 * never recommended. Pure unit test of the shared vacuum_recommended()
 * helper (vacuum-check and the auto-vacuum sweep both use it).
 */
#include "test_runner.h"
#include "test_assert.h"
#include "../db/types.h"

static int test_vacuum_recommend_overflow_run(void) {
    ASSERT_EQ_INT(vacuum_recommended(100000000LL, 30000000LL, 1000, 10), 1,
                  "100M live + 30M deleted at 10% is recommended");
    ASSERT_EQ_INT(vacuum_recommended(100000000LL, 1000LL, 1000, 10), 0,
                  "100M live + 1000 deleted at 10% is not recommended");
    ASSERT_EQ_INT(vacuum_recommended(0, 0, 1000, 10), 0,
                  "empty object is not recommended");
    ASSERT_EQ_INT(vacuum_recommended(3000000000LL, 2500000000LL, 1000, 10), 1,
                  "objects past INT_MAX records are still evaluated");
    ASSERT_EQ_INT(vacuum_recommended(9000, 999, 1000, 10), 0,
                  "below the absolute floor is not recommended");
    ASSERT_EQ_INT(vacuum_recommended(9000, 1000, 1000, 10), 1,
                  "exactly 10% at the floor is recommended");
    ASSERT_EQ_INT(vacuum_recommended(9001, 1000, 1000, 10), 0,
                  "just under 10% is not recommended");
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-vacuum-recommend-overflow", test_vacuum_recommend_overflow_run)
