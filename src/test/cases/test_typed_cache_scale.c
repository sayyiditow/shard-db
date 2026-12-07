/* src/test/cases/test_typed_cache_scale.c
 *
 * Typed-schema cache (load_typed_schema): it used to be 256 fixed slots with
 * no tombstones. The 257th live object could not load its schema at all
 * (every request on it failed with "typed schema cache full"), and an
 * invalidation cleared a slot in the middle of a probe chain, hiding the
 * entries behind it, which were then re-parsed into duplicate slots.
 *
 * In-process unit case: 330 objects with a schema.conf line and a one-field
 * fields.conf each (a few KB on disk), loaded through load_typed_schema.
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
#include <unistd.h>

#define TCS_N 330

extern void test_reset_caches(void);

static int tcs_write_object(const char *tenant_root, const char *obj) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/%s", tenant_root, obj);
    if (mkdir(p, 0755) != 0 && errno != EEXIST) return -1;
    snprintf(p, sizeof(p), "%s/%s/fields.conf", tenant_root, obj);
    FILE *f = fopen(p, "w");
    if (!f) return -1;
    fputs("v:int\n", f);
    return fclose(f);
}

static int test_typed_cache_scale(void) {
    if (!test_get_process_db()) {
        ASSERT_TRUE(0, "process-local db available");
        return 1;
    }
    test_reset_caches();

    char tenant[PATH_MAX], conf[PATH_MAX], conf_bak[PATH_MAX];
    snprintf(tenant, sizeof(tenant), "%s/tcsdir", g_db_root);
    snprintf(conf, sizeof(conf), "%s/schema.conf", g_db_root);
    snprintf(conf_bak, sizeof(conf_bak), "%s/schema.conf.tcs-bak", g_db_root);
    /* Set the real schema.conf aside with link(): it fails with EEXIST when
       a backup from a crashed earlier run is still there (never replacing
       it), without a separate check that could race the operation. */
    int had_conf = 0;
    if (link(conf, conf_bak) == 0) {
        had_conf = 1;
        if (unlink(conf) != 0) {
            ASSERT_TRUE(0, "move schema.conf aside");
            unlink(conf_bak);
            test_reset_caches();
            return 1;
        }
    } else if (errno != ENOENT) {
        ASSERT_TRUE(0, "back up schema.conf (a leftover backup from an earlier run, or an error)");
        test_reset_caches();
        return 1;
    }
    ASSERT_TRUE(mkdir(tenant, 0755) == 0 || errno == EEXIST, "tenant dir");

    FILE *cf = fopen(conf, "w");
    ASSERT_NOT_NULL(cf, "write schema.conf");
    if (!cf) goto out;
    for (int i = 0; i < TCS_N; i++)
        fprintf(cf, "tcsdir:o%d:8:16:2:1:layout=packed\n", i);
    ASSERT_EQ_INT(fclose(cf), 0, "close schema.conf");
    for (int i = 0; i < TCS_N; i++) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        if (tcs_write_object(tenant, obj) != 0) {
            ASSERT_TRUE(0, "write object files");
            goto out;
        }
    }

    static TypedSchema *first[TCS_N];
    int loaded = 0;
    for (int i = 0; i < TCS_N; i++) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        first[i] = load_typed_schema(tenant, obj);
        if (first[i] && first[i]->nfields == 1) loaded++;
    }
    ASSERT_EQ_INT(loaded, TCS_N, "all 330 live objects load their schema (cap was 256)");

    /* Survivors keep their entry (no duplicate, same pointer); invalidated
       objects reload into recycled tombstone entries. */
    int dropped = 0;
    for (int i = 0; i < TCS_N; i += 3) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        invalidate_schema_caches(tenant, obj);
        dropped++;
    }
    int survivors_same = 0, survivors = 0, reloaded = 0;
    for (int i = 0; i < TCS_N; i++) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        TypedSchema *ts = load_typed_schema(tenant, obj);
        if (i % 3 == 0) {
            if (ts && ts->nfields == 1) reloaded++;
        } else {
            survivors++;
            if (ts == first[i] && ts && ts->nfields == 1) survivors_same++;
        }
    }
    ASSERT_EQ_INT(reloaded, dropped, "invalidated objects reload from disk");
    ASSERT_EQ_INT(survivors_same, survivors,
                  "untouched objects keep their cache entry across invalidations");

    /* Repeated invalidate/reload cycles must not grow the table or fail. */
    int cycles_ok = 1;
    for (int r = 0; r < 20 && cycles_ok; r++) {
        for (int i = 0; i < TCS_N; i += 7) {
            char obj[32];
            snprintf(obj, sizeof(obj), "o%d", i);
            invalidate_schema_caches(tenant, obj);
            TypedSchema *ts = load_typed_schema(tenant, obj);
            if (!ts || ts->nfields != 1) { cycles_ok = 0; break; }
        }
    }
    ASSERT_TRUE(cycles_ok, "20 invalidate/reload cycles keep every object loadable");

out:
    for (int i = 0; i < TCS_N; i++) {
        char p[PATH_MAX];
        snprintf(p, sizeof(p), "%s/o%d/fields.conf", tenant, i);
        unlink(p);
        snprintf(p, sizeof(p), "%s/o%d", tenant, i);
        rmdir(p);
    }
    rmdir(tenant);
    unlink(conf);
    if (had_conf)
        ASSERT_TRUE(rename(conf_bak, conf) == 0, "restore the original schema.conf");
    test_reset_caches();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-typed-cache-scale", test_typed_cache_scale)
