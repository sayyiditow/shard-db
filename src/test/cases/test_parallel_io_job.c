/* parallel_io_start/finish: a job its submitter can take back. */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <unistd.h>

static _Atomic int g_blocked, g_release;
static void *block_worker(void *arg) {
    (void)arg;
    atomic_fetch_add(&g_blocked, 1);
    while (!atomic_load(&g_release)) usleep(1000);
    return NULL;
}
static void *fill_pool(void *arg) {
    int n = *(int *)arg;
    char *slots = calloc((size_t)n, 1);
    parallel_for_io(block_worker, slots, n, 1);
    free(slots);
    return NULL;
}
static void *count_run(void *arg) {
    atomic_fetch_add((_Atomic int *)arg, 1);
    return NULL;
}
static void *note_thread(void *arg) {
    *(pthread_t *)arg = pthread_self();
    return NULL;
}

static int test_parallel_io_job_run(void) {
    (void)test_get_process_db();
    if (parallel_io_pool_size() == 0) parallel_io_pool_init(4);
    int n = parallel_io_pool_size();
    ASSERT_TRUE(n > 0, "io pool is up");

    static _Atomic int runs;
    atomic_store(&runs, 0);
    for (int i = 0; i < 2000; i++)
        parallel_io_finish(parallel_io_start(count_run, &runs));
    ASSERT_EQ_INT(atomic_load(&runs), 2000, "each job runs exactly once");

    pthread_t ran = 0;
    parallel_inline_enter();
    struct IoJob *j = parallel_io_start(note_thread, &ran);
    ASSERT_TRUE(j == NULL && pthread_equal(ran, pthread_self()), "inline scope runs on the caller");
    parallel_inline_leave();

    /* Every worker blocked: finish() must run the job itself. */
    atomic_store(&g_blocked, 0);
    atomic_store(&g_release, 0);
    pthread_t filler;
    int all = n;
    pthread_create(&filler, NULL, fill_pool, &all);
    for (int i = 0; i < 5000 && atomic_load(&g_blocked) < n; i++) usleep(1000);
    ASSERT_EQ_INT(atomic_load(&g_blocked), n, "all io workers blocked");
    ran = 0;
    j = parallel_io_start(note_thread, &ran);
    ASSERT_TRUE(j != NULL, "job queued");
    parallel_io_finish(j);
    ASSERT_TRUE(pthread_equal(ran, pthread_self()), "submitter ran the unclaimed job");
    atomic_store(&g_release, 1);
    pthread_join(filler, NULL);
    /* the stale queue entry is popped and dropped */
    for (int i = 0; i < 100; i++) parallel_io_finish(parallel_io_start(count_run, &runs));
    ASSERT_EQ_INT(atomic_load(&runs), 2100, "queue still works");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-parallel-io-job", test_parallel_io_job_run)
