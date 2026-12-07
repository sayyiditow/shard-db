/* src/test/cases/test_idx_cache_tombstone.c
 *
 * Audit slice 4, T8 (D17): the runtime index-list cache is an open-addressed
 * table with linear probing. Invalidation used to clear a slot to EMPTY in
 * the middle of a probe chain, and both lookup and invalidation stop at the
 * first EMPTY slot. With A and B sharing a home slot h (A at h, B at h+1):
 * invalidate(A) empties h; invalidate(B) (what add-index does) stops at the
 * empty h and leaves B's OLD list cached at h+1; a lookup of A refills h;
 * every later lookup of B then walks h (A) and h+1 and returns the STALE
 * list, so writes skip the new index and finds through it miss rows.
 *
 * In-process unit case using the runner's process-local ShardDb.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_assert.h"
#include "test_runner.h"
#include "fixtures.h"
#include "types.h"
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#define ICT_MAX_NAMES 4096

extern void test_reset_caches(void);

static int ict_write_conf(const char *root, const char *obj, const char *text) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/%s", root, obj);
    if (mkdir(p, 0755) != 0 && errno != EEXIST) return -1;
    snprintf(p, sizeof(p), "%s/%s/indexes", root, obj);
    if (mkdir(p, 0755) != 0 && errno != EEXIST) return -1;
    snprintf(p, sizeof(p), "%s/%s/indexes/index.conf", root, obj);
    FILE *fp = fopen(p, "w");
    if (!fp) return -1;
    fputs(text, fp);
    return fclose(fp);
}

static int ict_load(const char *root, const char *obj,
                    char fields[][256], enum IndexType *types) {
    return load_index_specs(root, obj, fields, types, MAX_FIELDS);
}

static int test_idx_cache_tombstone_run(void) {
    if (!test_get_process_db()) {
        ASSERT_TRUE(0, "process-local db available");
        return 1;
    }
    test_reset_caches();

    char root[] = "/tmp/shard-db-ict-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(root), "mkdtemp root");

    static int home_of[ICT_MAX_NAMES];
    char a[32] = {0}, b[32] = {0};
    for (int i = 0; i < ICT_MAX_NAMES && !a[0]; i++) {
        char nm[32];
        snprintf(nm, sizeof(nm), "o%d", i);
        home_of[i] = idx_cache_test_home_slot(root, nm);
        for (int j = 0; j < i; j++) {
            if (home_of[j] == home_of[i]) {
                snprintf(a, sizeof(a), "o%d", j);
                snprintf(b, sizeof(b), "o%d", i);
                break;
            }
        }
    }
    ASSERT_TRUE(a[0] && b[0], "found two object names sharing a home slot");
    if (!a[0]) goto out;

    ASSERT_EQ_INT(ict_write_conf(root, a, "a\n"), 0, "write A index.conf");
    ASSERT_EQ_INT(ict_write_conf(root, b, "x\n"), 0, "write B index.conf");

    char (*fields)[256] = calloc(MAX_FIELDS, 256);
    enum IndexType *types = calloc(MAX_FIELDS, sizeof(*types));
    ASSERT_TRUE(fields && types, "allocate lists");
    if (!fields || !types) { free(fields); free(types); goto out; }

    ASSERT_EQ_INT(ict_load(root, a, fields, types), 1, "load A (installs at h)");
    ASSERT_EQ_INT(ict_load(root, b, fields, types), 1, "load B (installs at h+1)");
    invalidate_idx_cache(root, a);
    ASSERT_EQ_INT(ict_write_conf(root, b, "x\ny\n"), 0, "rewrite B (add-index)");
    invalidate_idx_cache(root, b);
    ASSERT_EQ_INT(ict_load(root, a, fields, types), 1, "load A again (refills h)");

    int n = ict_load(root, b, fields, types);
    ASSERT_EQ_INT(n, 2, "B returns its NEW 2-spec list (not the stale 1-spec list)");
    if (n == 2) {
        ASSERT_EQ_STR(fields[0], "x", "B spec 0 is x");
        ASSERT_EQ_STR(fields[1], "y", "B spec 1 is y");
    }

    invalidate_idx_cache(root, b);
    ASSERT_EQ_INT(ict_write_conf(root, b, "x\ny\nz\n"), 0, "rewrite B again");
    n = ict_load(root, b, fields, types);
    ASSERT_EQ_INT(n, 3, "B returns 3 specs after a second invalidation (no duplicate LIVE copy)");
    n = ict_load(root, b, fields, types);
    ASSERT_EQ_INT(n, 3, "B cached lookup still returns 3 specs");

    free(fields);
    free(types);
out:
    test_rm_rf(root);
    test_reset_caches();
    return 0;
}

TEST_REGISTER("test-idx-cache-tombstone", test_idx_cache_tombstone_run)
