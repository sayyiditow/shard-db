/* test_kf_compact_fallocate_fail.c — a failed kf allocation in the
 * same-capacity rebuild (slotcask_compact_kf's phase A) fails the
 * compaction cleanly with every old keyfile intact. In-process. */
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

static long long kf_size(const char *dir, int shard) {
    char p[512];
    struct stat st;
    snprintf(p, sizeof(p), "%s/data/kf/%03d.kf", dir, shard);
    if (stat(p, &st) != 0) return -1;
    return (long long)st.st_size;
}

static int test_kf_compact_fallocate_fail_run(void) {
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    char dir[256];
    SlotcaskDb db;

    atomic_store(&g_shard_test_kf_initial_slots, (size_t)1024);
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_compact_alloc_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    slotcask_init(64, 64);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "open");

    long long sizes_before[8];
    for (int s = 0; s < 8; s++) {
        sizes_before[s] = kf_size(dir, s);
        ASSERT_TRUE(sizes_before[s] > 0, "kf file exists pre-compact");
    }

    /* Create at least one tombstone so compaction has work to do. */
    ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, -1, "dead-key", 8, "v", 1,
                                             NULL, NULL), 0, "insert");
    ASSERT_EQ_INT(slotcask_delete_with_hooks(&db, "dead-key", 8, NULL, NULL),
                  0, "delete (tombstone)");

    /* Arm the one-shot ENOSPC: phase A of the same-capacity rebuild fails. */
    atomic_store(&g_shard_test_kf_alloc_fail, ENOSPC);
    int skipped = -1;
    ASSERT_EQ_INT(slotcask_compact_kf(&db, &skipped), -1,
                  "compaction fails on allocation failure");

    /* Every old keyfile intact, same size. */
    for (int s = 0; s < 8; s++)
        ASSERT_EQ_INT(kf_size(dir, s), (int)sizes_before[s],
                      "old keyfile unchanged after failed compaction");

    /* Disarm: compaction completes. */
    atomic_store(&g_shard_test_kf_alloc_fail, 0);
    ASSERT_EQ_INT(slotcask_compact_kf(&db, &skipped), 0,
                  "compaction succeeds after disarm");

    slotcask_close(&db);
    atomic_store(&g_shard_test_kf_initial_slots, saved);
    rm_rf(dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-compact-fallocate-fail",
              test_kf_compact_fallocate_fail_run)
