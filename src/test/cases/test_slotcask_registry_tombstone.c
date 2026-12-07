/* D21 (audit slice 4, T13): the slotcask object registry (g_reg) is an
 * open-addressed table with linear probing. Invalidating an entry in the
 * middle of a probe chain used to clear it to EMPTY, so a later
 * slotcask_registry_invalidate() of an object stored BEHIND it stopped at the
 * hole and left that object's old SlotcaskDb registered; once another key
 * refilled the hole, slotcask_registry_get() returned the STALE db.
 *
 * Fixture: three objects A, B, C whose registry keys share one home bucket h
 * (with h..h+3 currently EMPTY so other cases' entries cannot interfere).
 * Order (red on base only in this order): get A, get B (B lands behind A),
 * invalidate A, invalidate B, get C (takes the freed home slot), get B again.
 * The second get(B) must return a DIFFERENT SlotcaskDb than the first, and B
 * must not be registered between its invalidate and the second get. */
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

#define RT_MAX_NAMES 20000
#define RT_BUCKETS_PROBE 4

static int rt_create(ShardDb *db, const char *object) {
    char req[512];
    char *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"%s\","
             "\"splits\":8,\"max_key\":32,\"fields\":[\"value:int\"]}",
             object);
    tu_pdb_request(db, req, &resp);
    int ok = resp && SAFE_STRSTR(resp, "\"status\":\"created\"") != NULL;
    free(resp);
    return ok;
}

static int test_slotcask_registry_tombstone_run(void) {
    ShardDb *db = test_get_process_db();
    const char *root = test_get_process_db_root();
    if (!db || !root) {
        ASSERT_TRUE(0, "process-local db available");
        return 1;
    }

    char *resp = NULL;
    tu_pdb_request(db, "{\"mode\":\"add-dir\",\"dir\":\"d\"}", &resp);
    free(resp); resp = NULL;

    char eff[PATH_MAX];
    snprintf(eff, sizeof(eff), "%s/d", root);

    /* Find three names with one home bucket h whose run h..h+3 is EMPTY. */
    static int home_of[RT_MAX_NAMES];
    char name[3][32] = {{0}};
    int h = -1;
    for (int i = 0; i < RT_MAX_NAMES && h < 0; i++) {
        char nm[32];
        snprintf(nm, sizeof(nm), "regtomb_%d", i);
        home_of[i] = slotcask_test_reg_home_slot(eff, nm);
        int run_empty = 1;
        for (int k = 0; k < RT_BUCKETS_PROBE; k++)
            if (slotcask_test_reg_slot_state(home_of[i] + k) != 0) run_empty = 0;
        if (!run_empty) continue;
        int found = 0;
        int idx[3];
        for (int j = 0; j <= i && found < 3; j++)
            if (home_of[j] == home_of[i]) idx[found++] = j;
        if (found == 3) {
            h = home_of[i];
            for (int k = 0; k < 3; k++)
                snprintf(name[k], sizeof(name[k]), "regtomb_%d", idx[k]);
        }
    }
    ASSERT_TRUE(h >= 0, "found three colliding object names with an empty run");
    if (h < 0) return 1;
    const char *A = name[0], *B = name[1], *C = name[2];

    for (int k = 0; k < 3; k++) {
        slotcask_registry_invalidate(eff, name[k]);
        tu_pdb_drop_object(db, "d", name[k]);
        ASSERT_TRUE(rt_create(db, name[k]), "create colliding fixture object");
    }
    /* create-object must not have left registry entries in the run. */
    for (int k = 0; k < 3; k++) slotcask_registry_invalidate(eff, name[k]);

    Schema sch = load_schema(eff, A);
    SlotcaskSchemaInfo info = {
        .splits = sch.splits, .slot_size = sch.slot_size, .streams = sch.streams,
    };

    SlotcaskDb *dbA = slotcask_registry_get(eff, A, &info);
    SlotcaskDb *dbB = slotcask_registry_get(eff, B, &info);
    ASSERT_NOT_NULL(dbA, "get A");
    ASSERT_NOT_NULL(dbB, "get B");
    ASSERT_EQ_INT(slotcask_test_registry_slot_of(eff, A), h, "A at home slot");
    ASSERT_EQ_INT(slotcask_test_registry_slot_of(eff, B),
                  (h + 1) % 1024, "B lands behind A");

    slotcask_registry_invalidate(eff, A);
    slotcask_registry_invalidate(eff, B);
    ASSERT_EQ_INT(slotcask_test_registry_contains(eff, B), 0,
                  "B unregistered after invalidate behind a freed slot");
    ASSERT_EQ_INT(slotcask_test_registry_contains(eff, A), 0,
                  "A unregistered after invalidate");
    /* Backward cleanup: the chain ended at h+1 and h+2 is EMPTY, so both
       freed slots are EMPTY again (no tombstone build-up). */
    ASSERT_EQ_INT(slotcask_test_reg_slot_state(h), 0, "slot h EMPTY again");
    ASSERT_EQ_INT(slotcask_test_reg_slot_state(h + 1), 0, "slot h+1 EMPTY again");

    SlotcaskDb *dbC = slotcask_registry_get(eff, C, &info);
    ASSERT_NOT_NULL(dbC, "get C");
    ASSERT_EQ_INT(slotcask_test_registry_slot_of(eff, C), h,
                  "C takes the freed home slot");

    SlotcaskDb *dbB2 = slotcask_registry_get(eff, B, &info);
    ASSERT_NOT_NULL(dbB2, "get B again");
    ASSERT_TRUE(dbB2 != dbB, "second get(B) returns a fresh db, not the stale one");
    ASSERT_TRUE(dbB2 != dbC && dbB2 != dbA, "get(B) returns B's own db");
    ASSERT_EQ_INT(slotcask_test_registry_contains(eff, B), 1,
                  "exactly one LIVE entry for B");

    /* Tombstone path: invalidate C (head of the chain, B behind it) leaves a
       TOMB at h; B must still be found and invalidated through it. */
    slotcask_registry_invalidate(eff, C);
    ASSERT_EQ_INT(slotcask_test_reg_slot_state(h), 3, "slot h is a tombstone");
    SlotcaskDb *dbB3 = slotcask_registry_get(eff, B, &info);
    ASSERT_TRUE(dbB3 == dbB2, "get(B) finds B past the tombstone");
    slotcask_registry_put(dbB3);
    slotcask_registry_invalidate(eff, B);
    ASSERT_EQ_INT(slotcask_test_registry_contains(eff, B), 0,
                  "B unregistered through the tombstone");
    ASSERT_EQ_INT(slotcask_test_reg_slot_state(h), 0,
                  "trailing tombstones cleaned: slot h EMPTY");
    ASSERT_EQ_INT(slotcask_test_reg_slot_state(h + 1), 0,
                  "trailing tombstones cleaned: slot h+1 EMPTY");

    /* Release every reference this test took. */
    slotcask_registry_put(dbA);
    slotcask_registry_put(dbB);
    slotcask_registry_put(dbC);
    slotcask_registry_put(dbB2);

    for (int k = 0; k < 3; k++) {
        slotcask_registry_invalidate(eff, name[k]);
        tu_pdb_drop_object(db, "d", name[k]);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-slotcask-registry-tombstone",
              test_slotcask_registry_tombstone_run)
