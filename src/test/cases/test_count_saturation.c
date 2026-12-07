/* src/test/cases/test_count_saturation.c
 * C-1 / VC-1 / SS-1 / SZ-1 (audit slice 4, T6), on the process-local
 * ShardDb with the kf-header TEST seam (slotcask_test_set_kf_total):
 *   - get_live_count / get_deleted_count saturate at INT_MAX (never wrap);
 *     the _ll getters return the true 64-bit value;
 *   - count / orphaned / describe-object / aggregate count(*) print the
 *     64-bit value;
 *   - vacuum-check lists and recommends objects past 21M tombstones and
 *     past INT_MAX deleted;
 *   - shard-stats flags a shard whose deleted > total instead of printing a
 *     ~4e9 underflow;
 *   - size does not count <obj>/backup/.
 * The fabricated counters are reset before the object is dropped.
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

static int cs_set(const char *eff_root, const char *object, uint64_t total, uint64_t deleted) {
    Schema sch = load_schema(eff_root, object);
    SlotcaskSchemaInfo info = { .splits = sch.splits, .slot_size = sch.slot_size,
                                .streams = sch.streams };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(eff_root, object, &info);
    if (!sdb) return -1;
    return slotcask_test_set_kf_total(sdb, 0, total, deleted);
}

static char *cs_req(ShardDb *db, const char *json) {
    char *r = NULL;
    tu_pdb_request(db, json, &r);
    return r;
}

static int test_count_saturation_run(void) {
    ShardDb *db = test_get_process_db();
    const char *root = test_get_process_db_root();
    if (!db || !root) {
        ASSERT_TRUE(0, "process-local db available");
        return 1;
    }
    const char *dir = "csat", *object = "cs";
    char eff[PATH_MAX];
    snprintf(eff, sizeof(eff), "%s/%s", root, dir);
    tu_pdb_drop_object(db, dir, object);
    free(cs_req(db, "{\"mode\":\"add-dir\",\"dir\":\"csat\"}"));
    char *r = cs_req(db, "{\"mode\":\"create-object\",\"dir\":\"csat\",\"object\":\"cs\","
                         "\"splits\":8,\"max_key\":16,\"fields\":[\"v:int\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create fixture");
    free(r);

    /* ---- C-1: 3,000,000,000 live records on shard 0. */
    ASSERT_EQ_INT(cs_set(eff, object, 3000000000ULL, 0), 0, "fabricate total=3e9");
    ASSERT_EQ_INT(get_live_count(eff, object), INT_MAX, "get_live_count saturates at INT_MAX");
    ASSERT_TRUE(get_live_count_ll(eff, object) == 3000000000LL, "get_live_count_ll is exact");
    r = cs_req(db, "{\"mode\":\"count\",\"dir\":\"csat\",\"object\":\"cs\"}");
    ASSERT_TRUE(r && strncmp(r, "3000000000\n", 11) == 0, "count prints 3000000000");
    free(r);
    r = cs_req(db, "{\"mode\":\"describe-object\",\"dir\":\"csat\",\"object\":\"cs\"}");
    ASSERT_CONTAINS(r, "\"record_count\":3000000000", "describe-object record_count is 64-bit");
    free(r);
    r = cs_req(db, "{\"mode\":\"aggregate\",\"dir\":\"csat\",\"object\":\"cs\","
                   "\"aggregates\":[{\"fn\":\"count\",\"alias\":\"n\"}]}");
    ASSERT_CONTAINS(r, "\"n\":3000000000", "aggregate count(*) fast path is 64-bit");
    free(r);

    /* ---- C-1: 2,500,000,000 deleted (live 500M). */
    ASSERT_EQ_INT(cs_set(eff, object, 3000000000ULL, 2500000000ULL), 0, "fabricate deleted=2.5e9");
    ASSERT_EQ_INT(get_deleted_count(eff, object), INT_MAX, "get_deleted_count saturates at INT_MAX");
    ASSERT_TRUE(get_deleted_count_ll(eff, object) == 2500000000LL, "get_deleted_count_ll is exact");
    r = cs_req(db, "{\"mode\":\"orphaned\",\"dir\":\"csat\",\"object\":\"cs\"}");
    ASSERT_TRUE(r && strncmp(r, "2500000000\n", 11) == 0, "orphaned prints 2500000000");
    free(r);
    r = cs_req(db, "{\"mode\":\"vacuum-check\"}");
    ASSERT_CONTAINS(r, "\"object\":\"cs\",\"count\":500000000,\"orphaned\":2500000000,\"vacuum\":true",
                    "vacuum-check lists and recommends an object past INT_MAX deleted");
    free(r);

    /* ---- VC-1: 100M live + 30M deleted (deleted * 100 overflows int). */
    ASSERT_EQ_INT(cs_set(eff, object, 130000000ULL, 30000000ULL), 0, "fabricate 100M live + 30M deleted");
    r = cs_req(db, "{\"mode\":\"vacuum-check\"}");
    ASSERT_CONTAINS(r, "\"object\":\"cs\",\"count\":100000000,\"orphaned\":30000000,\"vacuum\":true",
                    "vacuum-check recommends 30M tombstones over 130M records");
    free(r);

    /* ---- SS-1: deleted > total on shard 0. */
    ASSERT_EQ_INT(cs_set(eff, object, 100ULL, 200ULL), 0, "fabricate wrapped counters");
    r = cs_req(db, "{\"mode\":\"shard-stats\",\"dir\":\"csat\",\"object\":\"cs\"}");
    ASSERT_CONTAINS(r, "kf counters wrapped on 1 shard(s) (deleted > total); run vacuum",
                    "shard-stats flags the wrapped shard");
    ASSERT_CONTAINS(r, "\"keyfile\":0,", "shard 0 row present");
    ASSERT_TRUE(r && !strstr(r, "4294967"), "no ~4e9 underflowed record count");
    ASSERT_CONTAINS(r, "\"total_records\":0,", "total_records is 0, not wrapped");
    free(r);

    /* Restore the real (empty) counters before size/backup and drop. */
    ASSERT_EQ_INT(cs_set(eff, object, 0, 0), 0, "reset counters");

    /* ---- SZ-1: size excludes <obj>/backup/. */
    free(cs_req(db, "{\"mode\":\"insert\",\"dir\":\"csat\",\"object\":\"cs\","
                    "\"key\":\"k1\",\"value\":{\"v\":1}}"));
    r = cs_req(db, "{\"mode\":\"size\",\"dir\":\"csat\",\"object\":\"cs\"}");
    long long before = r ? atoll(r) : -1;
    ASSERT_TRUE(before > 0, "size before backup is positive");
    free(r);
    r = cs_req(db, "{\"mode\":\"backup\",\"dir\":\"csat\",\"object\":\"cs\"}");
    ASSERT_CONTAINS(r, "\"status\":\"backed_up\"", "backup");
    free(r);
    r = cs_req(db, "{\"mode\":\"size\",\"dir\":\"csat\",\"object\":\"cs\"}");
    long long after = r ? atoll(r) : -1;
    free(r);
    ASSERT_TRUE(after == before, "size is unchanged by a backup");

    tu_pdb_drop_object(db, dir, object);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-count-saturation", test_count_saturation_run)
