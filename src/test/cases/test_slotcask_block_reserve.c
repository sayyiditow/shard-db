/* Bulk staging reserves segment space for a block of records at once, but only
 * while the free pool is empty: freed slots must still be reused, and a block
 * must leave no hole behind, across segment rotations too. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define N 1500
#define M 1000
static char K[N][24];
static uint8_t V[N][1000];
static size_t L[N];
static SlotcaskBulkRec R[N];

static void head_of(SlotcaskDb *db, uint32_t *fid, uint64_t *off) {
    slotcask_test_stream_state(db, 0, fid, off, NULL, NULL);
}

static void fresh_dir(const char *d, int make) {
    char cmd[300];
    snprintf(cmd, sizeof cmd, "rm -rf %s", d);
    if (system(cmd)) {}
    if (make) mkdir(d, 0755);
}

static int run(void) {
    char d[200];
    snprintf(d, sizeof d, "/tmp/shard-db-blockres-%d", (int)getpid());
    fresh_dir(d, 1);
    slotcask_init(64, 64);
    SlotcaskBulkOpts o = {0};
    SlotcaskDb db;

    /* Mixed sizes over small segments: everything reads back, and reopening
       finds the same append head (no hole). */
    slotcask_test_set_seg_max_bytes(200 * 1024);
    ASSERT_EQ_INT(slotcask_open(&db, d, 1, 1, 2048), 0, "open");
    for (int i = 0; i < N; i++) {
        snprintf(K[i], sizeof K[i], "key-%d", i);
        L[i] = 10 + (size_t)(i * 37) % 900;
        memset(V[i], 'a' + i % 26, L[i]);
        R[i] = (SlotcaskBulkRec){.key = K[i], .klen = strlen(K[i]), .value = V[i], .vlen = L[i]};
    }
    ASSERT_EQ_INT(slotcask_bulk_upsert_in_kfshard(&db, 0, R, N, &o), 0, "bulk");
    uint32_t f1, f2;
    uint64_t o1, o2;
    head_of(&db, &f1, &o1);
    ASSERT_TRUE(f1 > 1, "the batch rotated segments");
    for (int pass = 0; pass < 2; pass++) {
        int bad = 0;
        for (int i = 0; i < N; i++) {
            void *v = NULL;
            size_t n = 0;
            if (slotcask_get(&db, K[i], strlen(K[i]), &v, &n) || n != L[i] || memcmp(v, V[i], n)) bad++;
            free(v);
        }
        ASSERT_EQ_INT(bad, 0, "readback");
        uint64_t invalid = 0;
        ASSERT_EQ_INT(slotcask_validate_live_refs(&db, &invalid), 0, "live refs walk");
        ASSERT_EQ_INT((int)invalid, 0, "no invalid refs");
        slotcask_close(&db);
        ASSERT_EQ_INT(slotcask_open(&db, d, 1, 1, 2048), 0, "reopen");
        head_of(&db, &f2, &o2);
        ASSERT_TRUE(f1 == f2 && o1 == o2, "append head unchanged by reopen");
    }
    slotcask_close(&db);

    /* A non-empty pool stops blocks, including when one record does not fit:
       only the 20 large records of the second batch may grow the segment. */
    fresh_dir(d, 1);
    slotcask_test_set_seg_max_bytes(0);
    ASSERT_EQ_INT(slotcask_open(&db, d, 1, 1, 2048), 0, "open for reuse");
    for (int i = 0; i < M; i++)
        R[i] = (SlotcaskBulkRec){.key = K[i], .klen = strlen(K[i]), .value = V[0], .vlen = 100};
    ASSERT_EQ_INT(slotcask_bulk_upsert_in_kfshard(&db, 0, R, M, &o), 0, "seed");
    SlotcaskBulkDeleteOpts dl = {0};
    for (int i = 0; i < M; i++) R[i] = (SlotcaskBulkRec){.key = K[i], .klen = strlen(K[i])};
    ASSERT_EQ_INT(slotcask_bulk_delete_in_kfshard(&db, 0, R, M, &dl), 0, "delete");
    head_of(&db, &f1, &o1);
    for (int i = 0; i < M; i++)
        R[i] = (SlotcaskBulkRec){.key = K[i], .klen = strlen(K[i]), .value = V[1],
                                 .vlen = i % 50 == 0 ? 900 : 100};
    ASSERT_EQ_INT(slotcask_bulk_upsert_in_kfshard(&db, 0, R, M, &o), 0, "reinsert");
    head_of(&db, &f2, &o2);
    TAP_DIAG("reuse growth=%llu\n", (unsigned long long)(o2 - o1));
    ASSERT_TRUE(f1 == f2 && o2 - o1 < 20000, "freed slots reused: only large records appended");

    slotcask_close(&db);
    slotcask_shutdown();
    fresh_dir(d, 0);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-slotcask-block-reserve", run)
