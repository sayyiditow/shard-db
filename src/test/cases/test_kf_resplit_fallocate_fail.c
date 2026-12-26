/* test_kf_resplit_fallocate_fail.c — a failed kf allocation in resplit
 * phase A abandons the rebuild with the old keyfile intact, leaves no
 * staging file, and applies no back-off: the very next attempt retries the
 * allocation immediately (the existing bmfix_retry back-off covers
 * bitmap-remap failures only). The resplit is driven directly through the
 * ENG-13 test API so the one-shot injection hits exactly the phase-A
 * allocation. In-process. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "shard_test_ctl.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static void rm_rf(const char *path) {
    char cmd[1024];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", path);
    int rc = system(cmd); (void)rc;
}

static int test_kf_resplit_fallocate_fail_run(void) {
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    char dir[256];
    char kf[512], kf_new[520];
    SlotcaskDb db;

    atomic_store(&g_shard_test_kf_initial_slots, (size_t)1024);
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_resplit_alloc_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    slotcask_init(64, 64);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "open");
    ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, -1, "live-key", 8, "v", 1,
                                             NULL, NULL), 0, "seed insert");

    snprintf(kf, sizeof(kf), "%s/data/kf/000.kf", dir);
    struct stat st_pre;
    ASSERT_EQ_INT(stat(kf, &st_pre), 0, "stat 000.kf pre");

    /* Arm the one-shot ENOSPC and drive the doubling directly. */
    atomic_store(&g_shard_test_kf_alloc_fail, ENOSPC);
    errno = 0;
    int rc = slotcask_test_resplit(&db, 0, 2048);
    ASSERT_TRUE(rc != 0, "resplit fails when allocation fails");
    ASSERT_EQ_INT(errno, ENOSPC, "resplit fails with ENOSPC");

    /* Old keyfile intact, no .new staging file left. */
    struct stat st_post;
    ASSERT_EQ_INT(stat(kf, &st_post), 0, "old keyfile still exists");
    ASSERT_EQ_INT((long long)st_post.st_size, (long long)st_pre.st_size,
                  "old keyfile size unchanged (resplit abandoned)");
    snprintf(kf_new, sizeof(kf_new), "%s.new", kf);
    struct stat st_new;
    ASSERT_TRUE(stat(kf_new, &st_new) != 0, "no .new staging file left");

    /* No back-off: a second armed attempt fails immediately (the bitmap
       back-off would answer EAGAIN instead of retrying the allocation),
       and after disarming the same doubling succeeds right away. */
    atomic_store(&g_shard_test_kf_alloc_fail, ENOSPC);
    errno = 0;
    rc = slotcask_test_resplit(&db, 0, 2048);
    ASSERT_TRUE(rc != 0, "second armed attempt retries the allocation");
    ASSERT_EQ_INT(errno, ENOSPC, "second attempt fails with ENOSPC (not EAGAIN)");
    atomic_store(&g_shard_test_kf_alloc_fail, 0);
    ASSERT_EQ_INT(slotcask_test_resplit(&db, 0, 2048), 0,
                  "disarmed retry succeeds immediately");
    struct stat st_retry;
    ASSERT_EQ_INT(stat(kf, &st_retry), 0, "stat after retry");
    ASSERT_EQ_INT((long long)st_retry.st_size, 24 + 2048 * 24,
                  "retry doubled the shard");

    slotcask_close(&db);
    atomic_store(&g_shard_test_kf_initial_slots, saved);
    rm_rf(dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-resplit-fallocate-fail",
              test_kf_resplit_fallocate_fail_run)
