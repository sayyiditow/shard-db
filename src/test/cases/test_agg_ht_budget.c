/* ENG-10: the aggregate hash-table head arrays (AggCtx.ht, 8 B per slot)
 * were invisible to QUERY_BUFFER_MB accounting — only bucket contents were
 * charged — so a query's true peak could exceed the budget by up to the
 * head-array size (128 MB at AGG_HT_MAX). The head charge now rides the
 * same shared counter at lazy init and every resize. This case drives the
 * private charge path through the TEST_BUILD wrapper with a counter of its
 * own; red on base by compile failure (the wrapper does not exist there,
 * and the counter stays 0 because no charge is ever taken). */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "query_internal.h"
#include "../db/shard_db.h"

#include <stdatomic.h>
#include <stdio.h>

static int test_agg_ht_budget_run(void) {
    ShardDb *pdb = test_get_process_db();
    ASSERT_NOT_NULL(pdb, "process db");
    if (!pdb) return 1;

    _Atomic size_t ctr = 0;
    int be = -1;

    /* Lazy init alone: the 256-slot head array must land on the counter
       (256 * 8 B = 2048). */
    ASSERT_EQ_INT(agg_test_ht_charge(256, &ctr, (size_t)1 << 30, &be), 0,
                  "init-only charge succeeds");
    ASSERT_EQ_INT(be, 0, "init-only is within budget");
    ASSERT_EQ_INT((int)atomic_load(&ctr), 256 * 8,
                  "lazy init charges the 256-slot head array");

    /* Growth to 4096 (init + four doublings) telescopes to 4096 * 8 B on
       the same counter. */
    atomic_store(&ctr, 0);
    be = -1;
    ASSERT_EQ_INT(agg_test_ht_charge(4096, &ctr, (size_t)1 << 30, &be), 0,
                  "growth to 4096 succeeds");
    ASSERT_EQ_INT(be, 0, "growth is within budget");
    ASSERT_EQ_INT((int)atomic_load(&ctr), 4096 * 8,
                  "growth charges every resize delta (4096*8 total)");

    /* One byte under the growth total: the final resize must refuse,
       refund, and leave the table (and its charge) at the last good cap
       (D2 — same contract as the bucket charge). */
    atomic_store(&ctr, 0);
    be = -1;
    ASSERT_EQ_INT(agg_test_ht_charge(4096, &ctr, 4096 * 8 - 1, &be), -1,
                  "over-budget growth returns -1");
    ASSERT_EQ_INT(be, 1, "budget_exceeded set on the refused resize");
    ASSERT_EQ_INT((int)atomic_load(&ctr), 2048 * 8,
                  "refused resize refunded; intermediate charges remain");

    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-agg-ht-budget", test_agg_ht_budget_run)
