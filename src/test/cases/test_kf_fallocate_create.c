#define _GNU_SOURCE
/* kf fallocate at create is Linux-only (other platforms stay sparse), so
   these tests are too. */
#ifdef __linux__
/* test_kf_fallocate_create.c — a freshly created keyfile is block-reserved
 * when the fallocate seam is on, sparse under the test-build default, and
 * an existing non-empty keyfile is left untouched by an open (own-size
 * rule never re-allocates). In-process; splits=8 only (fallocate on tmpfs
 * commits RAM). */
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "shard_test_ctl.h"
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

static long long allocated_bytes(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return -1;
    return (long long)st.st_blocks * 512;
}

/* Flush the process-global kfcache so a reopen really reaches kf_open_file. */
static void flush_kf_cache(const char *dir) {
    char parent[256], obj[256];
    snprintf(parent, sizeof(parent), "%s", dir);
    char *slash = strrchr(parent, '/');
    if (!slash) return;
    *slash = 0;
    snprintf(obj, sizeof(obj), "%s", slash + 1);
    slotcask_registry_invalidate(parent, obj);
}

static long long file_size(const char *path) {
    struct stat st;
    if (stat(path, &st) != 0) return -1;
    return (long long)st.st_size;
}

static int test_kf_fallocate_create_run(void) {
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    int saved_fa = atomic_load(&g_shard_test_kf_fallocate);
    char dir[256];
    char kf[300];
    SlotcaskDb db;

    /* Fresh create WITH the fallocate seam: fully allocated. */
    atomic_store(&g_shard_test_kf_fallocate, 1);
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_falloc_on_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    slotcask_init(64, 64);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "alloc: open");
    slotcask_close(&db);
    snprintf(kf, sizeof(kf), "%s/data/kf/000.kf", dir);
    long long sz = file_size(kf), al = allocated_bytes(kf);
    ASSERT_EQ_INT(sz, 24 + 512 * 1024 * 24, "alloc: file is tier-sized");
    ASSERT_TRUE(al >= sz, "alloc: fresh kf blocks fully reserved");
    rm_rf(dir);

    /* Fresh create WITHOUT it (test-build default): sparse. */
    atomic_store(&g_shard_test_kf_fallocate, 0);
    snprintf(dir, sizeof(dir), "/tmp/shard_kf_falloc_off_%d_%ld",
             (int)getpid(), (long)time(NULL));
    rm_rf(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "sparse: open");
    slotcask_close(&db);
    snprintf(kf, sizeof(kf), "%s/data/kf/000.kf", dir);
    sz = file_size(kf);
    al = allocated_bytes(kf);
    ASSERT_EQ_INT(sz, 24 + 512 * 1024 * 24, "sparse: file is tier-sized");
    ASSERT_TRUE(al >= 0 && al < sz, "sparse: fresh kf stays sparse");

    /* An existing non-empty keyfile is never re-allocated: reopen the
       sparse db with the seam on — size AND allocation unchanged. */
    atomic_store(&g_shard_test_kf_fallocate, 1);
    flush_kf_cache(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "reopen: open");
    slotcask_close(&db);
    snprintf(kf, sizeof(kf), "%s/data/kf/000.kf", dir);
    ASSERT_EQ_INT(file_size(kf), sz, "reopen: size unchanged");
    ASSERT_TRUE(allocated_bytes(kf) < sz, "reopen: sparse file NOT allocated");
    rm_rf(dir);

    atomic_store(&g_shard_test_kf_fallocate, saved_fa);
    atomic_store(&g_shard_test_kf_initial_slots, saved);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-fallocate-create", test_kf_fallocate_create_run)
#endif /* __linux__ */
