/* Marker replay must not hold a segment-cache lock while it updates indexes:
 * index maintenance takes bitmap locks, and other paths take a segment lock
 * while holding a bitmap lock. */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "fixtures.h"
#include "shard_test_ctl.h"
#include "shard_db_internal.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

extern void compute_hash_raw(const char *key, size_t key_len,
                             uint8_t hash_out[16]);

static int mu_calls, mu_held, mu_bad_bytes, mu_op;

/* Insert passes NEW only, update both, delete OLD only. */
static void mu_check(const uint8_t *value, size_t vlen, const char *want) {
    if (!want ? value != NULL
              : !value || vlen != 6 || memcmp(value, want, 6) != 0)
        mu_bad_bytes++;
}

static int mu_diff(const char *eff_root, const char *object, int kf_shard,
                   uint32_t kf_slot, const uint8_t *hash,
                   const uint8_t *old_value, size_t old_vlen, uint8_t old_hdr2,
                   const uint8_t *new_value, size_t new_vlen, uint8_t new_hdr2,
                   char *err_buf, size_t err_buf_len) {
    (void)eff_root; (void)object; (void)kf_shard; (void)kf_slot; (void)hash;
    (void)old_hdr2; (void)new_hdr2; (void)err_buf; (void)err_buf_len;
    mu_calls++;
    for (int i = 0; i < g_segcache_slots; i++) {
        int rc = pthread_rwlock_trywrlock(&g_segcache[i].rwlock);
        if (rc == 0) pthread_rwlock_unlock(&g_segcache[i].rwlock);
        else mu_held++;
    }
    mu_check(old_value, old_vlen, mu_op == 0 ? NULL : "before");
    mu_check(new_value, new_vlen, mu_op == 2 ? NULL : "after!");
    return 0;
}

static int mu_prepare(SlotcaskBulkRec *r, const size_t *a, size_t n, void *c,
                      void **ws) {
    (void)r; (void)a; (void)n; (void)c;
    *ws = NULL;
    return 0;
}
static int mu_apply(SlotcaskBulkRec *r, const size_t *a, size_t n, void *c,
                    void *ws) {
    (void)r; (void)a; (void)n; (void)c; (void)ws;
    return 0;
}

static int mu_upsert(SlotcaskDb *db, int shard, uint64_t key, const char *v) {
    SlotcaskBulkRec rec;
    memset(&rec, 0, sizeof(rec));
    rec.key = &key; rec.klen = sizeof(key);
    rec.value = (void *)v; rec.vlen = 6;
    SlotcaskBulkOpts o;
    memset(&o, 0, sizeof(o));
    o.has_indexed_fields = 1;
    o.prepare_window = mu_prepare;
    o.apply_window   = mu_apply;
    return slotcask_bulk_upsert_in_kfshard(db, shard, &rec, 1, &o);
}

static int mu_delete(SlotcaskDb *db, int shard, uint64_t key) {
    SlotcaskBulkRec rec;
    SlotcaskBulkDeleteOpts o;
    memset(&rec, 0, sizeof(rec));
    memset(&o, 0, sizeof(o));
    rec.key = &key; rec.klen = sizeof(key);
    o.has_indexed_fields = 1;
    o.prepare_window = mu_prepare;
    o.apply_window   = mu_apply;
    return slotcask_bulk_delete_in_kfshard(db, shard, &rec, 1, &o);
}

/* Retain one marker with a sticky K fault, then replay it under the probe.
 * op: 0 = insert, 1 = update, 2 = delete. */
static void mu_case(int op) {
    static const char *names[] = { "insert", "update", "delete" };
    char base[PATH_MAX] = "/tmp/shard-db-mu-XXXXXX";
    char data[PATH_MAX], kf[PATH_MAX], msg[160];
    SlotcaskDb db;

    slotcask_init(64, 64);
    int made = mkdtemp(base) != NULL;
    ASSERT_TRUE(made, "scratch dir");
    if (!made) { slotcask_shutdown(); return; }
    snprintf(data, sizeof(data), "%s/data", base);
    snprintf(kf, sizeof(kf), "%s/data/kf", base);
    int opened = mkdir(data, 0755) == 0 && mkdir(kf, 0755) == 0 &&
                 slotcask_open(&db, base, 8, 1, 64) == 0;
    ASSERT_TRUE(opened, "open db");
    if (!opened) { test_rm_rf(base); slotcask_shutdown(); return; }
    db.bulk_commit_window = 0;
    shard_test_ctl_reset();

    uint64_t key = 777;
    uint8_t h[16];
    compute_hash_raw((const char *)&key, sizeof(key), h);
    int shard = compute_record_shard(h, 8);
    if (op != 0)
        ASSERT_EQ_INT(mu_upsert(&db, shard, key, "before"), 0, "seed row");

    g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
    g_shard_test_fail_occurrence = 1;
    g_shard_test_fail_sticky = 1;
    if (op == 2) (void)mu_delete(&db, shard, key);
    else (void)mu_upsert(&db, shard, key, "after!");
    shard_test_ctl_reset();
    snprintf(msg, sizeof(msg), "%s: marker retained", names[op]);
    ASSERT_EQ_INT(object_has_pending_markers(base), 1, msg);

    RecoveryIndexDiffFn real = g_recovery_index_diff_fn;
    g_recovery_index_diff_fn = mu_diff;
    mu_calls = mu_held = mu_bad_bytes = 0;
    mu_op = op;
    int replayed = 0;
    int rc = marker_recovery_sweep_object(base, base, "mu", &replayed);
    g_recovery_index_diff_fn = real;

    snprintf(msg, sizeof(msg), "%s: replay succeeds (errno=%d)", names[op],
             rc ? errno : 0);
    ASSERT_EQ_INT(rc, 0, msg);
    snprintf(msg, sizeof(msg), "%s: marker cleared", names[op]);
    ASSERT_EQ_INT(object_has_pending_markers(base), 0, msg);
    uint64_t total = 0, deleted = 0;
    ASSERT_EQ_INT(slotcask_sum_kf_totals(&db, &total, &deleted), 0, "totals read");
    snprintf(msg, sizeof(msg), "%s: live count after replay", names[op]);
    ASSERT_EQ_INT((int)(total - deleted), op == 2 ? 0 : 1, msg);
    snprintf(msg, sizeof(msg), "%s: index diff ran", names[op]);
    ASSERT_TRUE(mu_calls > 0, msg);
    snprintf(msg, sizeof(msg), "%s: no segment lock held during index diff", names[op]);
    ASSERT_EQ_INT(mu_held, 0, msg);
    snprintf(msg, sizeof(msg), "%s: record bytes intact", names[op]);
    ASSERT_EQ_INT(mu_bad_bytes, 0, msg);

    slotcask_close(&db);
    ASSERT_EQ_INT(test_rm_rf(base), 0, "remove scratch dir");
    slotcask_shutdown();
}

static int test_marker_replay_unlocked(void) {
    for (int op = 0; op < 3; op++) mu_case(op);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-marker-replay-unlocked", test_marker_replay_unlocked)
