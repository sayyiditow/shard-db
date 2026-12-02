/* ENG-8 (docs/plans/2026-12-01-audit-engine-fixes.md Task 8): the query
 * concurrency cap must be enforced by a portable atomic try-acquire
 * counter, not an unnamed POSIX semaphore — sem_init of an unnamed
 * semaphore is not portable (macOS returns ENOSYS), which silently
 * disabled the cap there.
 *
 * Honesty note (per the plan): the CAS-contract assertions below pass on
 * BOTH trees on Linux — sem_trywait and the CAS loop are behaviourally
 * identical here — so red-on-base is only provable on macOS CI. The
 * platform-independent assertion is that slot_init never leaves the cap
 * disabled (g_slots_inited == 1 and the resolved cap == N): red on any
 * platform where sem_init fails. test-query-slot-all-grammars stays the
 * Linux behavioural pin for the dispatcher's "server at capacity" path.
 *
 * Choreography: the runner's process-local ShardDb already ran slot_init
 * (TEST_BUILD pins 32 slots). Save the resolved cap, clear slots_inited,
 * re-init with N, run the assertions, then restore the saved cap the same
 * way. On base this re-runs sem_init over a semaphore that was never
 * destroyed — POSIX leaves that undefined (harmless on glibc); the atomic
 * implementation has no such issue. The test must not call sem_destroy
 * itself so it links unchanged on base.
 */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "shard_db_internal.h"

/* Assertions run against a re-initialised cap of 7. A failed assertion
   can leave the process-shared counter unbalanced (ASSERTs do not stop
   the body), so the caller restores the runner's cap unconditionally
   afterwards. */
static int slot_counter_body(void) {
    g_slots_inited = 0;
    g_max_concurrent_queries = 7;
    slot_init();
    /* Platform-independent red: slot_init must never leave the cap
       disabled (on macOS base, sem_init fails and both would be 0). */
    ASSERT_EQ_INT(g_slots_inited, 1, "slot_init enables the cap");
    ASSERT_EQ_INT(g_max_concurrent_queries, 7,
                  "slot_init resolves the operator cap");

    /* CAS contract at cap N = 7. */
    int held = 0;
    for (int i = 0; i < 7; i++)
        if (slot_try_acquire() == 0) held++;
    ASSERT_EQ_INT(held, 7, "all N acquires succeed at cap N");
    ASSERT_EQ_INT(slot_try_acquire(), -1, "acquire N+1 refuses");
    slot_release();
    ASSERT_EQ_INT(slot_try_acquire(), 0, "release frees exactly one slot");
    ASSERT_EQ_INT(slot_try_acquire(), -1, "cap still exhausted after that one");

    /* slot_cleanup releases only when the held flag is set. */
    int h1 = 1;
    slot_cleanup(&h1);
    ASSERT_EQ_INT(slot_try_acquire(), 0, "cleanup released the held slot");
    int h2 = 0;
    slot_cleanup(&h2);
    ASSERT_EQ_INT(slot_try_acquire(), -1,
                  "cleanup without a held flag releases nothing");
    slot_release();                       /* balance the acquire above */
    return 0;
}

static int test_query_slot_counter(void) {
    ASSERT_TRUE(g_slots_inited != 0, "runner pre-inited the slot cap");
    int saved_cap = g_max_concurrent_queries;
    ASSERT_TRUE(saved_cap > 0, "resolved cap is positive");

    int body_rc = slot_counter_body();

    /* Restore the runner's cap the same save/clear/re-init way, on every
       path (also after a failed assertion in the body). */
    g_slots_inited = 0;
    g_max_concurrent_queries = saved_cap;
    slot_init();
    ASSERT_EQ_INT(g_slots_inited, 1, "cap re-enabled after restore");
    ASSERT_EQ_INT(g_max_concurrent_queries, saved_cap, "resolved cap restored");
    return (body_rc != 0 || t_ctx->failed > 0) ? 1 : 0;
}
TEST_REGISTER("test-query-slot-counter", test_query_slot_counter)
