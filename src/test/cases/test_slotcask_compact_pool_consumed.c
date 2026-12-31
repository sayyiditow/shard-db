/* Regression: free pool must drop slots consumed by compaction —
 * docs/plans/2026-11-17-kf-grave-frontier-fix.md, Task 9 (M3).
 *
 * At open the free pool is rebuilt from the recipient segment's kf
 * tombstones. varlen_compact_cb migrates a donor record into such a
 * tombstone slot but (base) never removes the slot from the pool, so a
 * later insert pops it and overwrites the migrated record.
 *
 * Stock varlen_compact_fixture_build, reopen, compact, 12 inserts: kA
 * and kkeyC must still read back and validate_live_refs must stay 0.
 * On base: kA/kkeyC are overwritten by pool-popped inserts and
 * validate reports 1.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "types.h"
#include "shard_test_ctl.h"
#include <dirent.h>
#include <stdatomic.h>
#include "varlen_compact_fixture.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define N_NEW_KEYS 12

static int test_slotcask_compact_pool_consumed_run(void) {
    char tmpdir[256];
    snprintf(tmpdir, sizeof(tmpdir), "/tmp/shard-db-compact-pool-%d",
             (int)getpid());
    char rmcmd[512];
    snprintf(rmcmd, sizeof(rmcmd), "rm -rf \"%s\"", tmpdir);
    system(rmcmd);
    mkdir(tmpdir, 0755);

    slotcask_init(64, 64);
    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);

    SlotcaskDb db;
    memset(&db, 0, sizeof(db));
    int ret = slotcask_open(&db, tmpdir, 8, 1, 8192);
    ASSERT_EQ_INT(ret, 0, "slotcask_open");
    ret = varlen_compact_fixture_build(&db);
    ASSERT_EQ_INT(ret, 0, "build stock rotated fixture");
    slotcask_close(&db);

    /* Reopen: the free pool is rebuilt from kf tombstones — including
       the recipient slots the compaction is about to consume. */
    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);
    memset(&db, 0, sizeof(db));
    ret = slotcask_open(&db, tmpdir, 8, 1, 8192);
    ASSERT_EQ_INT(ret, 0, "reopen");

    /* A pending KFM2 marker means a flag=0 record may be live-pending
       (replayed later from that exact slot): compaction must not reuse
       flag=0 space, so it skips the object entirely. */
    char kfdir[300], mpath[400];
    snprintf(kfdir, sizeof(kfdir), "%s/data/kf", tmpdir);
    snprintf(mpath, sizeof(mpath), "%s/000_batch_1_0000000000000001_marker.dat",
             kfdir);
    {
        FILE *mf = fopen(mpath, "w");
        ASSERT_NOT_NULL(mf, "create placeholder pending marker");
        if (mf) fclose(mf);
    }
    int dropped = 0;
    ret = slotcask_compact_segs(&db, &dropped);
    ASSERT_EQ_INT(ret, 0, "compact_segs with pending marker completes");
    ASSERT_EQ_INT(dropped, 0, "pending marker: compaction skipped, no file dropped");
    ASSERT_EQ_INT(unlink(mpath), 0, "remove placeholder marker");

    ret = slotcask_compact_segs(&db, &dropped);
    ASSERT_EQ_INT(ret, 0, "compact_segs completes");
    ASSERT_TRUE(dropped > 0, "no pending marker: compaction drops the donor");

    char val[100];
    memset(val, 'n', sizeof(val));
    static char new_keys[N_NEW_KEYS][32];
    for (int i = 0; i < N_NEW_KEYS; i++) {
        snprintf(new_keys[i], 32, "pc-%02d-0123456789", i);
        ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, 0, new_keys[i],
                                      strlen(new_keys[i]), val, sizeof(val),
                                      NULL, NULL), 0,
                      "post-compaction insert");
    }

    /* The migrated records must survive the post-compaction inserts. */
    void *val_out = NULL;
    size_t vlen_out = 0;
    ret = slotcask_get(&db, "kA", 2, &val_out, &vlen_out);
    ASSERT_EQ_INT(ret, 0, "kA survives post-compaction inserts");
    if (ret == 0) {
        ASSERT_EQ_INT((int)vlen_out, 1, "kA vlen intact");
        ASSERT_TRUE(memcmp(val_out, "v", 1) == 0, "kA value intact");
        free(val_out);
        val_out = NULL;
    }
    ret = slotcask_get(&db, "kkeyC", 5, &val_out, &vlen_out);
    ASSERT_EQ_INT(ret, 0, "kkeyC survives post-compaction inserts");
    if (ret == 0) {
        ASSERT_EQ_INT((int)vlen_out, 6, "kkeyC vlen intact");
        ASSERT_TRUE(memcmp(val_out, "cvalue", 6) == 0, "kkeyC value intact");
        free(val_out);
        val_out = NULL;
    }
    for (int i = 0; i < N_NEW_KEYS; i++) {
        ret = slotcask_get(&db, new_keys[i], strlen(new_keys[i]),
                           &val_out, &vlen_out);
        ASSERT_EQ_INT(ret, 0, "new key reads back");
        if (ret == 0) {
            ASSERT_TRUE(vlen_out == sizeof(val) &&
                        memcmp(val_out, val, sizeof(val)) == 0,
                        "new key value intact");
            free(val_out);
            val_out = NULL;
        }
    }

    uint64_t inv = 0;
    ASSERT_EQ_INT(slotcask_validate_live_refs(&db, &inv), 0,
                  "refs valid after post-compaction inserts");
    ASSERT_EQ_INT((int)inv, 0, "no invalid refs after post-compaction inserts");

    slotcask_close(&db);
    slotcask_test_set_seg_max_bytes(0);
    slotcask_shutdown();
    system(rmcmd);

    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-slotcask-compact-pool-consumed",
              test_slotcask_compact_pool_consumed_run)

/* A failed consumed-range allocation stops the migration before anything is
 * written, leaving every record and the pool usable, and a stale flag=1 copy left in a donor by an
 * interrupted update must not replace the record the keyfile names. */
static int compact_variant(const char *tag, int fail_alloc, int stale_copy) {
    char tmpdir[256], rmcmd[512];
    snprintf(tmpdir, sizeof(tmpdir), "/tmp/shard-db-compact-%s-%d", tag,
             (int)getpid());
    snprintf(rmcmd, sizeof(rmcmd), "rm -rf \"%s\"", tmpdir);
    system(rmcmd);
    mkdir(tmpdir, 0755);
    slotcask_init(64, 64);
    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);

    SlotcaskDb db;
    memset(&db, 0, sizeof(db));
    ASSERT_EQ_INT(slotcask_open(&db, tmpdir, 8, 1, 8192), 0, "open");
    uint32_t first_fid = db.streams[0].active_file_id;
    if (stale_copy)
        /* First record of the donor, kept live while the fixture runs so
           nothing reuses its slot; turned into an old copy of kA below. */
        ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, 0, "kZ", 2, "o", 1,
                                                 NULL, NULL), 0, "placeholder");
    ASSERT_EQ_INT(varlen_compact_fixture_build(&db), 0, "build fixture");
    if (stale_copy)
        ASSERT_EQ_INT(slotcask_delete_with_hooks(&db, "kZ", 2, NULL, NULL), 0,
                      "delete placeholder");
    slotcask_close(&db);

    if (stale_copy) {
        char seg[400];
        snprintf(seg, sizeof(seg), "%s/data/streams/000/%06u.dat", tmpdir,
                 first_fid);
        uint8_t hash[16];
        compute_hash_raw("kA", 2, hash);
        FILE *f = fopen(seg, "r+");
        ASSERT_NOT_NULL(f, "open donor file");
        if (f) {
            ASSERT_EQ_INT((int)fwrite(hash, 1, 16, f), 16, "hash of kA");
            fseek(f, 18, SEEK_SET);
            ASSERT_EQ_INT(fputc(1, f), 1, "live flag");
            fseek(f, 24, SEEK_SET);
            ASSERT_EQ_INT((int)fwrite("kA", 1, 2, f), 2, "key kA");
            fclose(f);
        }
    }

    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);
    memset(&db, 0, sizeof(db));
    ASSERT_EQ_INT(slotcask_open(&db, tmpdir, 8, 1, 8192), 0, "reopen");

    int dropped = 0;
    if (fail_alloc) slotcask_test_fail_compact_range_alloc(1);
    int ret = slotcask_compact_segs(&db, &dropped);
    slotcask_test_fail_compact_range_alloc(0);
    ASSERT_EQ_INT(ret, fail_alloc ? -1 : 0, "compact result");

    char val[100];
    memset(val, 'n', sizeof(val));
    for (int i = 0; i < N_NEW_KEYS; i++) {
        char key[32];
        snprintf(key, sizeof(key), "pc-%02d-0123456789", i);
        ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, 0, key, strlen(key), val,
                                                 sizeof(val), NULL, NULL), 0,
                      "insert after compaction");
    }
    void *out = NULL;
    size_t outlen = 0;
    ret = slotcask_get(&db, "kA", 2, &out, &outlen);
    ASSERT_EQ_INT(ret, 0, "kA readable");
    if (ret == 0) {
        ASSERT_TRUE(outlen == 1 && memcmp(out, "v", 1) == 0, "kA is current");
        free(out);
        out = NULL;
    }
    ret = slotcask_get(&db, "kkeyC", 5, &out, &outlen);
    ASSERT_EQ_INT(ret, 0, "kkeyC readable");
    if (ret == 0) {
        ASSERT_TRUE(outlen == 6 && memcmp(out, "cvalue", 6) == 0,
                    "kkeyC intact");
        free(out);
    }
    uint64_t inv = 0;
    ASSERT_EQ_INT(slotcask_validate_live_refs(&db, &inv), 0, "validate refs");
    ASSERT_EQ_INT((int)inv, 0, "no invalid refs");

    slotcask_close(&db);
    slotcask_test_set_seg_max_bytes(0);
    slotcask_shutdown();
    system(rmcmd);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_compact_range_alloc_failure_run(void) {
    return compact_variant("oom", 1, 0);
}
static int test_compact_stale_donor_copy_run(void) {
    return compact_variant("stale", 0, 1);
}

TEST_REGISTER("test-slotcask-compact-alloc-failure",
              test_compact_range_alloc_failure_run)
TEST_REGISTER("test-slotcask-compact-stale-copy",
              test_compact_stale_donor_copy_run)

/* Records flagged live across the stream's files. Equals the live count when
   no old copy is left looking current. */
static long cm_flag_live(const char *dir) {
    char sdir[320];
    snprintf(sdir, sizeof(sdir), "%s/data/streams/000", dir);
    DIR *d = opendir(sdir);
    if (!d) return -1;
    long n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strstr(e->d_name, ".dat")) continue;
        char p[600];
        snprintf(p, sizeof(p), "%s/%s", sdir, e->d_name);
        FILE *f = fopen(p, "rb");
        if (!f) { n = -1; break; }
        size_t cap = VARLEN_FIXTURE_TEST_SEG_BYTES + 16384;
        uint8_t *b = malloc(cap);
        size_t len = b ? fread(b, 1, cap, f) : 0;
        fclose(f);
        for (size_t o = 0; o + 24 <= len;) {
            uint16_t klen;
            uint32_t vlen;
            memcpy(&klen, b + o + 16, 2);
            memcpy(&vlen, b + o + 20, 4);
            uint8_t h[16];
            if (klen == 0 || klen > 64 || vlen > 9000 || b[o + 18] > 2 ||
                o + 24 + klen > len) { o += 8; continue; }
            compute_hash_raw((const char *)b + o + 24, klen, h);
            if (memcmp(h, b + o, 16) != 0) { o += 8; continue; }
            if (b[o + 18] == 1) n++;
            o += (24u + klen + vlen + 7u) & ~7u;
        }
        free(b);
    }
    closedir(d);
    return n;
}

static int cm_put(SlotcaskDb *db, const char *k, char c, size_t n) {
    static char v[9000];
    memset(v, c, n);
    return slotcask_upsert_with_hooks(db, 0, k, strlen(k), v, n, NULL, NULL);
}

static int cm_is(SlotcaskDb *db, const char *k, char c, size_t n) {
    void *v = NULL;
    size_t len = 0;
    int ok = slotcask_get(db, k, strlen(k), &v, &len) == 0 && len == n &&
             ((char *)v)[0] == c && ((char *)v)[n - 1] == c;
    free(v);
    return ok;
}

static int cm_open(SlotcaskDb *db, char *dir, const char *tag) {
    snprintf(dir, 256, "/tmp/shard-db-compact-%s-%d", tag, (int)getpid());
    char cmd[320];
    snprintf(cmd, sizeof(cmd), "rm -rf \"%s\"", dir);
    system(cmd);
    mkdir(dir, 0755);
    slotcask_init(64, 64);
    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);
    memset(db, 0, sizeof(*db));
    return slotcask_open(db, dir, 8, 1, 8192);
}

static void cm_close(SlotcaskDb *db, const char *dir) {
    slotcask_close(db);
    slotcask_test_set_seg_max_bytes(0);
    slotcask_shutdown();
    char cmd[320];
    snprintf(cmd, sizeof(cmd), "rm -rf \"%s\"", dir);
    system(cmd);
}

#define CM_SMALL 100

/* A donor record larger than every recipient hole, plus small ones that
   fit. Returns the number of records the workload leaves live. */
static long long cm_build_too_big(SlotcaskDb *dbp, int *out_y) {
    SlotcaskDb db = *dbp;
    char k[32];
    uint32_t first = db.streams[0].active_file_id;
    for (int i = 0; i < CM_SMALL; i++) {
        snprintf(k, sizeof(k), "s%04d", i);
        cm_put(&db, k, 's', 10);
    }
    cm_put(&db, "BIG", 'b', 4000);
    int x = 0, y = 0;
    while (db.streams[0].active_file_id == first) {
        snprintf(k, sizeof(k), "x%04d", x++);
        cm_put(&db, k, 'x', 4000);
    }
    while (db.streams[0].active_file_id == first + 1) {
        snprintf(k, sizeof(k), "y%06d", y++);
        cm_put(&db, k, 'y', 200);
    }
    for (int i = 0; i < x - 1; i++) {
        snprintf(k, sizeof(k), "x%04d", i);
        slotcask_delete_with_hooks(&db, k, strlen(k), NULL, NULL);
    }
    for (int i = 0; i < 1200 && i < y; i += 3) {
        snprintf(k, sizeof(k), "y%06d", i);
        slotcask_delete_with_hooks(&db, k, strlen(k), NULL, NULL);
    }
    *out_y = y;
    *dbp = db;
    return (long long)slotcask_count_live(dbp);
}

/* It must not be written into a smaller hole: it stays in the donor, nothing
   else is touched, and vacuum succeeds. With `interrupt`, the first vacuum
   stops after its keyfile sync, leaving old copies for the next to retire. */
static int cm_too_big(const char *tag, int interrupt) {
    char dir[256], k[32];
    SlotcaskDb db;
    ASSERT_EQ_INT(cm_open(&db, dir, tag), 0, "open");
    int y = 0;
    long long live = cm_build_too_big(&db, &y);

    if (interrupt) {
        int dropped = 0;
        atomic_store(&g_shard_test_bmfix_fault_mode,
                     SHARD_TEST_BMFIX_COMPACT_KFSYNC);
        atomic_store(&g_shard_test_bmfix_fault_count, 1000);
        ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), -1,
                      "interrupted compaction fails");
        atomic_store(&g_shard_test_bmfix_fault_mode, 0);
        ASSERT_TRUE(cm_flag_live(dir) > live, "old copies left behind");
    }

    for (int round = 0; round < 3; round++) {
        int dropped = 0, bad = 0;
        ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), 0, "compact");
        for (int i = 0; i < CM_SMALL; i++) {
            snprintf(k, sizeof(k), "s%04d", i);
            bad += !cm_is(&db, k, 's', 10);
        }
        bad += !cm_is(&db, "BIG", 'b', 4000);
        for (int i = 0; i < y; i++) {
            if (i < 1200 && i % 3 == 0) continue;
            snprintf(k, sizeof(k), "y%06d", i);
            bad += !cm_is(&db, k, 'y', 200);
        }
        ASSERT_EQ_INT(bad, 0, "every live record intact");
        ASSERT_EQ_INT((int)((long long)slotcask_count_live(&db) - live), 0,
                      "live count unchanged");
        uint64_t inv = 0;
        ASSERT_EQ_INT(slotcask_validate_live_refs(&db, &inv), 0, "validate");
        ASSERT_EQ_INT((int)inv, 0, "no invalid refs");
        ASSERT_EQ_INT((int)(cm_flag_live(dir) - live), 0,
                      "no old copy left flagged live");
    }
    cm_close(&db, dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_compact_record_too_big_run(void) {
    return cm_too_big("big", 0);
}
static int test_compact_interrupted_copies_run(void) {
    return cm_too_big("intr", 1);
}

/* A failure after some copies are written must not leave them flagged live. */
static int test_compact_late_failure_run(void) {
    char dir[256];
    SlotcaskDb db;
    ASSERT_EQ_INT(cm_open(&db, dir, "late"), 0, "open");
    int y = 0, dropped = 0;
    long long live = cm_build_too_big(&db, &y);
    slotcask_test_fail_compact_range_alloc(65);   /* after 64 copies */
    ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), -1, "compaction fails");
    slotcask_test_fail_compact_range_alloc(0);
    ASSERT_EQ_INT((int)(cm_flag_live(dir) - live), 0,
                  "unreferenced copies tombstoned");
    cm_close(&db, dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Mixed record sizes must still free files. */
static int test_compact_mixed_sizes_run(void) {
    char dir[256], k[32];
    SlotcaskDb db;
    ASSERT_EQ_INT(cm_open(&db, dir, "mixed"), 0, "open");
    static size_t len[4000];
    srand(5);
    for (int i = 0; i < 4000; i++) {
        snprintf(k, sizeof(k), "m%05d", i);
        len[i] = 100u + (size_t)(rand() % 1900);
        cm_put(&db, k, 'm', len[i]);
    }
    for (int i = 0; i < 4000; i++) {
        if (i % 5 == 0) continue;
        snprintf(k, sizeof(k), "m%05d", i);
        slotcask_delete_with_hooks(&db, k, strlen(k), NULL, NULL);
    }
    int dropped = 0, bad = 0;
    ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), 0, "compact");
    ASSERT_TRUE(dropped >= 3, "sparse files freed");
    for (int i = 0; i < 4000; i += 5) {
        snprintf(k, sizeof(k), "m%05d", i);
        bad += !cm_is(&db, k, 'm', len[i]);
    }
    ASSERT_EQ_INT(bad, 0, "survivors intact");
    ASSERT_EQ_INT((int)(cm_flag_live(dir) - (long)slotcask_count_live(&db)), 0,
                  "no old copy left flagged live");
    cm_close(&db, dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Several donors into one recipient, more than one batch per donor. */
#define CM_N 20000
static int test_compact_many_batches_run(void) {
    static char state[CM_N];
    char dir[256], k[32];
    SlotcaskDb db;
    ASSERT_EQ_INT(cm_open(&db, dir, "many"), 0, "open");
    for (int i = 0; i < CM_N; i++) {
        snprintf(k, sizeof(k), "k%06d", i);
        cm_put(&db, k, 'a', 100);
        state[i] = 'a';
    }
    for (int i = 0; i < CM_N; i++) {
        if (i % 8 >= 5) continue;   /* delete 5 of 8 */
        snprintf(k, sizeof(k), "k%06d", i);
        slotcask_delete_with_hooks(&db, k, strlen(k), NULL, NULL);
        state[i] = 0;
    }
    int dropped = 0, bad = 0;
    ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), 0, "compact");
    ASSERT_TRUE(dropped > 1, "several donors merged");
    ASSERT_EQ_INT(slotcask_compact_kf(&db, NULL), 0, "keyfile compaction");
    for (int i = 0; i < CM_N; i++) {
        snprintf(k, sizeof(k), "k%06d", i);
        if (state[i]) bad += !cm_is(&db, k, 'a', 100);
        else {
            void *v = NULL;
            size_t len = 0;
            bad += slotcask_get(&db, k, strlen(k), &v, &len) == 0;
            free(v);
        }
    }
    ASSERT_EQ_INT(bad, 0, "survivors intact, deleted stay gone");
    uint64_t inv = 0;
    ASSERT_EQ_INT(slotcask_validate_live_refs(&db, &inv), 0, "validate");
    ASSERT_EQ_INT((int)inv, 0, "no invalid refs");
    cm_close(&db, dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-slotcask-compact-interrupted-copies",
              test_compact_interrupted_copies_run)
TEST_REGISTER("test-slotcask-compact-late-failure",
              test_compact_late_failure_run)
TEST_REGISTER("test-slotcask-compact-mixed-sizes",
              test_compact_mixed_sizes_run)
TEST_REGISTER("test-slotcask-compact-record-too-big",
              test_compact_record_too_big_run)
TEST_REGISTER("test-slotcask-compact-many-batches",
              test_compact_many_batches_run)
