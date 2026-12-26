/* test_kf_alloc_cleanup.c — a failed allocation on a FRESH kf create
 * unlinks the file this call created; a pre-existing zero-size file is
 * left alone. Deterministic via slotcask_open at splits=1. In-process. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "shard_test_ctl.h"
#include "fixtures.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <fcntl.h>
#include <unistd.h>

static void rm_rf(const char *path) {
    char cmd[1024];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", path);
    int rc = system(cmd); (void)rc;
}

static int test_kf_alloc_cleanup_run(void) {
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    char dir[256], kf[512];
    SlotcaskDb db;

    /* Fresh create: the failed allocation unlinks the file it made. */
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_cleanup_fresh_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    slotcask_init(64, 64);
    atomic_store(&g_shard_test_kf_alloc_fail, ENOSPC);
    ASSERT_TRUE(slotcask_open(&db, dir, 1, 1, 256) != 0,
                "fresh open fails on allocation failure");
    snprintf(kf, sizeof(kf), "%s/data/kf/000.kf", dir);
    struct stat st;
    ASSERT_TRUE(stat(kf, &st) != 0, "failed fresh create leaves no kf file");

    rm_rf(dir);

    /* Pre-existing zero-size file: NOT unlinked by the failed open. */
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_cleanup_zero_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    char kfdir[512];
    snprintf(kfdir, sizeof(kfdir), "%s/data/kf", dir);
    snprintf(kf, sizeof(kf), "%s/000.kf", kfdir);
    ASSERT_EQ_INT(test_mkdir_p(kfdir), 0, "mkdir data/kf");
    int fd = open(kf, O_RDWR | O_CREAT, 0644);
    ASSERT_TRUE(fd >= 0, "pre-create empty 000.kf");
    close(fd);
    atomic_store(&g_shard_test_kf_alloc_fail, ENOSPC);
    ASSERT_TRUE(slotcask_open(&db, dir, 1, 1, 256) != 0,
                "open over zero-size file fails");
    ASSERT_EQ_INT(stat(kf, &st), 0, "pre-existing zero-size file kept");
    ASSERT_EQ_INT((long long)st.st_size, 0, "and still zero-size");

    atomic_store(&g_shard_test_kf_alloc_fail, 0);
    atomic_store(&g_shard_test_kf_initial_slots, saved);
    rm_rf(dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-alloc-cleanup", test_kf_alloc_cleanup_run)
