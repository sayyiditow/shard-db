/* ENG-9: bulk_criteria_append doubles an `int cap` (`cap * 2`), which wraps
 * to a negative value once cap passes INT_MAX/2 — reachable only with an
 * absurdly large QUERY_BUFFER_MB, but the wrap would then hand realloc a
 * negative size. The overflow check lives in a pure helper,
 * bulk_criteria_next_cap, so the boundary is unit-testable without
 * materialising a 2^31-entry append (D4 in
 * docs/plans/2026-12-02-engine-hardening.md). Red on base by compile
 * failure: the helper does not exist there. */
#include "test_runner.h"
#include "test_assert.h"
#include "query_internal.h"

#include <limits.h>

static int test_bulk_criteria_cap_overflow_run(void) {
    int out = 0;

    /* Overflow refusals. */
    ASSERT_EQ_INT(bulk_criteria_next_cap(INT_MAX / 2 + 1, &out), -1,
                  "INT_MAX/2 + 1 refused");
    ASSERT_EQ_INT(bulk_criteria_next_cap(INT_MAX, &out), -1,
                  "INT_MAX refused");

    /* First allocation: 0 -> 1024. */
    out = 12345;
    ASSERT_EQ_INT(bulk_criteria_next_cap(0, &out), 0, "0 accepted");
    ASSERT_EQ_INT(out, 1024, "0 doubles to the 1024 initial cap");

    /* Ordinary doubling. */
    ASSERT_EQ_INT(bulk_criteria_next_cap(1024, &out), 0, "1024 accepted");
    ASSERT_EQ_INT(out, 2048, "1024 doubles to 2048");

    /* Boundary: INT_MAX/2 is the largest cap whose doubling still fits. */
    ASSERT_EQ_INT(bulk_criteria_next_cap(INT_MAX / 2, &out), 0,
                  "INT_MAX/2 accepted");
    ASSERT_EQ_INT(out, INT_MAX - 1, "INT_MAX/2 doubles to INT_MAX-1");

    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-criteria-cap-overflow", test_bulk_criteria_cap_overflow_run)
