/* src/test/cases/test_auto_reshard_failed_list.c
 *
 * Audit slice 4, T10 (AR-1): the nightly auto-reshard sweep remembers, for
 * the rest of the process, every object whose `vacuum --splits` failed and
 * skips it on later sweeps (instead of retrying a failing rebuild every
 * night). (1) Unit test of the bounded list: add / contains / duplicate /
 * overflow drops the oldest. (2) Wiring, in-process on the runner's
 * ShardDb: a failing sweep of an over-threshold object notes it, and a
 * second sweep skips it without attempting the reshard.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_assert.h"
#include "test_runner.h"
#include "fixtures.h"
#include "slotcask.h"
#include "types.h"
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int arf_set_total(const char *eff_root, const char *object,
                         uint64_t total) {
    Schema sch = load_schema(eff_root, object);
    SlotcaskSchemaInfo info = { .splits = sch.splits, .slot_size = sch.slot_size,
                                .streams = sch.streams };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(eff_root, object, &info);
    if (!sdb) return -1;
    return slotcask_test_set_kf_total(sdb, 0, total, 0);
}

static int arf_schema_splits(const char *root, const char *dir, const char *obj) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/schema.conf", root);
    char *s = tu_read_file(path);
    if (!s) return -1;
    char pat[256];
    snprintf(pat, sizeof(pat), "%s:%s:", dir, obj);
    char *p = strstr(s, pat);
    int splits = p ? atoi(p + strlen(pat)) : -1;
    free(s);
    return splits;
}

static int test_auto_reshard_failed_list_run(void) {
    /* ---- (1) the list itself */
    auto_reshard_test_failed_reset();
    ASSERT_EQ_INT(ar_failed_contains("d", "a"), 0, "empty list contains nothing");
    ar_failed_note("d", "a");
    ASSERT_EQ_INT(ar_failed_contains("d", "a"), 1, "noted object is contained");
    ASSERT_EQ_INT(ar_failed_contains("d", "b"), 0, "other object is not");
    ASSERT_EQ_INT(ar_failed_contains("e", "a"), 0, "same object in another dir is not");
    ar_failed_note("d", "a");
    ASSERT_EQ_INT(auto_reshard_test_failed_count(), 1, "duplicate note does not add an entry");
    for (int i = 0; i < 63; i++) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        ar_failed_note("d", obj);
    }
    ASSERT_EQ_INT(auto_reshard_test_failed_count(), 64, "list holds 64 entries");
    ASSERT_EQ_INT(ar_failed_contains("d", "a"), 1, "oldest still present at capacity");
    ar_failed_note("d", "late");
    ASSERT_EQ_INT(auto_reshard_test_failed_count(), 64, "count stays at capacity");
    ASSERT_EQ_INT(ar_failed_contains("d", "a"), 0, "overflow drops the oldest");
    ASSERT_EQ_INT(ar_failed_contains("d", "o0"), 1, "second oldest kept");
    ASSERT_EQ_INT(ar_failed_contains("d", "late"), 1, "newest present");
    auto_reshard_test_failed_reset();
    ASSERT_EQ_INT(auto_reshard_test_failed_count(), 0, "reset empties the list");

    /* ---- (2) wiring through auto_reshard_sweep_one */
    ShardDb *db = test_get_process_db();
    const char *root = test_get_process_db_root();
    if (!db || !root) {
        ASSERT_TRUE(0, "process-local db available");
        return 1;
    }
    const char *dir = "arfl", *obj = "ar";
    char eff[PATH_MAX];
    snprintf(eff, sizeof(eff), "%s/%s", root, dir);
    tu_pdb_drop_object(db, dir, obj);
    char *r = NULL;
    tu_pdb_request(db, "{\"mode\":\"add-dir\",\"dir\":\"arfl\"}", &r);
    free(r); r = NULL;
    tu_pdb_request(db, "{\"mode\":\"create-object\",\"dir\":\"arfl\",\"object\":\"ar\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"v:int\"],"
                       "\"indexes\":[\"v\"]}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create fixture");
    free(r); r = NULL;
    tu_pdb_request(db, "{\"mode\":\"insert\",\"dir\":\"arfl\",\"object\":\"ar\","
                       "\"key\":\"k1\",\"value\":{\"v\":1}}", &r);
    free(r); r = NULL;

    /* Live count past the 16-split threshold (1M) via the kf-header seam;
       the free-space seam makes the reshard's rebuild refuse cheaply
       before anything is staged. */
    ASSERT_EQ_INT(arf_set_total(eff, obj, 6000000), 0, "fake 6M live records (5M-10M band, target 16 > 8)");
    rebuild_test_set_free_bytes(1);

    FILE *saved_out = g_out;
    char *out1 = NULL, *out2 = NULL;
    size_t out1_len = 0, out2_len = 0;
    FILE *m1 = open_memstream(&out1, &out1_len);
    if (m1) g_out = m1;
    long long skips0 = auto_reshard_test_skips();
    auto_reshard_test_sweep_object(dir, eff, obj);
    long long skips1 = auto_reshard_test_skips();
    int noted = ar_failed_contains(dir, obj);
    if (m1) fclose(m1);
    /* The free-space refusal is gone: a non-skipping sweep would now run
       (and reply) the reshard again. */
    rebuild_test_set_free_bytes(0);
    FILE *m2 = open_memstream(&out2, &out2_len);
    g_out = m2 ? m2 : saved_out;
    auto_reshard_test_sweep_object(dir, eff, obj);
    long long skips2 = auto_reshard_test_skips();
    if (m2) fclose(m2);
    g_out = saved_out;

    ASSERT_TRUE(out1 && strstr(out1, "insufficient free space for rebuild"),
                "first sweep ran the reshard and it failed (space preflight)");
    if (out1 && !strstr(out1, "insufficient free space")) TAP_DIAG("# first reply: %s\n", out1);
    ASSERT_EQ_INT(noted, 1, "failed reshard noted in the list");
    ASSERT_EQ_INT(skips1 - skips0, 0, "first sweep is not a skip");
    ASSERT_EQ_INT(skips2 - skips1, 1, "second sweep skips the failed object");
    ASSERT_TRUE(out2 && out2_len == 0, "second sweep did not run vacuum (no reply)");
    if (out2 && out2_len) TAP_DIAG("# second reply: %s\n", out2);
    ASSERT_EQ_INT(arf_schema_splits(root, dir, obj), 8, "object still at 8 splits");
    free(out1);
    free(out2);

    ASSERT_EQ_INT(arf_set_total(eff, obj, 1), 0, "restore real counters");
    auto_reshard_test_failed_reset();
    tu_pdb_drop_object(db, dir, obj);
    return 0;
}

TEST_REGISTER("test-auto-reshard-failed-list", test_auto_reshard_failed_list_run)
