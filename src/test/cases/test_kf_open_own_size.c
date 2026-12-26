/* test_kf_open_own_size.c — a non-empty keyfile is mapped at its OWN size
 * by readers and writers alike; the tier only sizes an empty/fresh file.
 *
 * Phases (standalone slotcask, small shards via the W1 initial-slots seam):
 *   A. smaller-than-tier: a db created at 1024 slots/shard (tier 512K) is
 *      populated, closed, and reopened with the real tier — the file must
 *      NOT be extended and every record must still be found.
 *   B. larger-than-tier: a db created at 1M slots/shard is reopened against
 *      the 512K tier — size kept, records found.
 *   C. invalid size: a non-empty file whose size is not 24 + n*24 (or is
 *      below 48 bytes) fails the open with EINVAL instead of being
 *      silently re-sized.
 */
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

#define NKEYS 50

static void rm_rf(const char *path) {
    char cmd[1024];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", path);
    int rc = system(cmd); (void)rc;
}

static void unique_tmpdir(char out[256], const char *tag) {
    const char *base = getenv("SHARD_TEST_TMPDIR");
    if (!base || !*base) base = "/tmp";
    snprintf(out, 256, "%s/shard_kf_own_size_%s_%d_%ld",
             base, tag, (int)getpid(), (long)time(NULL));
}

static int kf_size(const char *dir, const char *shard, long long *out) {
    char p[512];
    struct stat st;
    snprintf(p, sizeof(p), "%s/data/kf/%s", dir, shard);
    if (stat(p, &st) != 0) return -1;
    *out = (long long)st.st_size;
    return 0;
}

static int insert_keys(SlotcaskDb *db) {
    for (int i = 0; i < NKEYS; i++) {
        char k[32], v[64];
        snprintf(k, sizeof(k), "key-%05d", i);
        snprintf(v, sizeof(v), "value-%d", i);
        if (slotcask_insert_with_hooks(db, -1, k, strlen(k), v, strlen(v),
                                       NULL, NULL) != 0)
            return -1;
    }
    return 0;
}

/* Flush the process-global kfcache/segcache entries for `dir` so the next
   slotcask_open really reaches kf_open_file instead of aliasing the stale
   mapping left behind by the previous open of the same paths. */
static void flush_kf_cache(const char *dir) {
    char parent[256], obj[256];
    snprintf(parent, sizeof(parent), "%s", dir);
    char *slash = strrchr(parent, '/');
    if (!slash) return;
    *slash = 0;
    snprintf(obj, sizeof(obj), "%s", slash + 1);
    slotcask_registry_invalidate(parent, obj);
}

static int all_keys_found(SlotcaskDb *db, const char *what) {
    for (int i = 0; i < NKEYS; i++) {
        char k[32], want[64];
        snprintf(k, sizeof(k), "key-%05d", i);
        snprintf(want, sizeof(want), "value-%d", i);
        void *val = NULL; size_t vlen = 0;
        int rc = slotcask_get(db, k, strlen(k), &val, &vlen);
        if (rc != 0) {
            TAP_DIAG("%s: key %s NOT found (rc=%d errno=%s)\n",
                     what, k, rc, strerror(errno));
            return -1;
        }
        int ok = vlen == strlen(want) && memcmp(val, want, vlen) == 0;
        free(val);
        if (!ok) {
            TAP_DIAG("%s: key %s found but wrong value\n", what, k);
            return -1;
        }
    }
    return 0;
}

static int test_kf_open_own_size_run(void) {
    size_t saved = atomic_load(&g_shard_test_kf_initial_slots);
    char dir[256];
    long long sz_before = 0, sz_after = 0;
    SlotcaskDb db;

    /* --- Phase A: populated file SMALLER than the tier --- */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)1024);
    unique_tmpdir(dir, "small");
    rm_rf(dir);
    slotcask_init(64, 64);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "A: open at 1024 slots");
    ASSERT_EQ_INT(insert_keys(&db), 0, "A: insert 50 keys");
    slotcask_close(&db); /* A: close */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)0);

    ASSERT_EQ_INT(kf_size(dir, "000.kf", &sz_before), 0, "A: stat 000.kf");
    ASSERT_EQ_INT(sz_before, 24 + 1024 * 24, "A: file is 24 + 1024*24");
    flush_kf_cache(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "A: reopen at real tier");
    ASSERT_EQ_INT(kf_size(dir, "000.kf", &sz_after), 0, "A: stat after reopen");
    ASSERT_EQ_INT(sz_after, sz_before, "A: writer open did NOT extend the file");
    ASSERT_EQ_INT(all_keys_found(&db, "A"), 0, "A: all 50 keys found after reopen");
    slotcask_close(&db); /* A: close 2 */
    rm_rf(dir);

    /* --- Phase B: populated file LARGER than the tier --- */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)(1024u * 1024));
    unique_tmpdir(dir, "large");
    rm_rf(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "B: open at 1M slots");
    ASSERT_EQ_INT(insert_keys(&db), 0, "B: insert 50 keys");
    slotcask_close(&db); /* B: close */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)0);

    ASSERT_EQ_INT(kf_size(dir, "000.kf", &sz_before), 0, "B: stat 000.kf");
    ASSERT_EQ_INT(sz_before, 24 + 1024 * 1024 * 24, "B: file is 24 + 1M*24");
    flush_kf_cache(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "B: reopen at 512K tier");
    ASSERT_EQ_INT(kf_size(dir, "000.kf", &sz_after), 0, "B: stat after reopen");
    ASSERT_EQ_INT(sz_after, sz_before, "B: larger-than-tier file keeps its size");
    ASSERT_EQ_INT(all_keys_found(&db, "B"), 0, "B: all 50 keys found after reopen");
    slotcask_close(&db); /* B: close 2 */
    rm_rf(dir);

    /* --- Phase C: non-empty file with an INVALID size fails EINVAL --- */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)1024);
    unique_tmpdir(dir, "invalid");
    rm_rf(dir);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "C: open");
    ASSERT_EQ_INT(insert_keys(&db), 0, "C: insert 50 keys");
    slotcask_close(&db); /* C: close */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)0);

    /* Mis-aligned size (not 24 + n*24) on every shard. */
    for (int s = 0; s < 8; s++) {
        char p[512];
        snprintf(p, sizeof(p), "%s/data/kf/%03d.kf", dir, s);
        ASSERT_EQ_INT(truncate(p, 24 + 100 * 24 + 5), 0, "C: mis-align 000.kf");
    }
    flush_kf_cache(dir);
    errno = 0;
    int rc = slotcask_open(&db, dir, 8, 1, 256);
    ASSERT_TRUE(rc != 0, "C: mis-aligned size refuses the open");
    ASSERT_EQ_INT(errno, EINVAL, "C: mis-aligned size fails EINVAL");
    rm_rf(dir);

    /* Below the 48-byte floor (header + at least one slot). */
    unique_tmpdir(dir, "tiny");
    rm_rf(dir);
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)1024);
    ASSERT_EQ_INT(slotcask_open(&db, dir, 8, 1, 256), 0, "C2: open");
    ASSERT_EQ_INT(insert_keys(&db), 0, "C2: insert 50 keys");
    slotcask_close(&db); /* C2: close */
    atomic_store(&g_shard_test_kf_initial_slots, (size_t)0);
    for (int s = 0; s < 8; s++) {
        char p[512];
        snprintf(p, sizeof(p), "%s/data/kf/%03d.kf", dir, s);
        ASSERT_EQ_INT(truncate(p, 30), 0, "C2: truncate to 30 bytes");
    }
    flush_kf_cache(dir);
    errno = 0;
    rc = slotcask_open(&db, dir, 8, 1, 256);
    ASSERT_TRUE(rc != 0, "C2: 30-byte file refuses the open");
    ASSERT_EQ_INT(errno, EINVAL, "C2: 30-byte file fails EINVAL");
    rm_rf(dir);

    atomic_store(&g_shard_test_kf_initial_slots, saved);
    return 0;
}

TEST_REGISTER("test-kf-open-own-size", test_kf_open_own_size_run)
