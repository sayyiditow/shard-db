/* src/test/cases/test_btree_oversize_batch.c
 *
 * btree_insert_batch and btree_bulk_build must refuse a batch
 * containing an entry over BT_MAX_VAL_LEN with -1 / errno EMSGSIZE before
 * touching the tree or publishing anything (no half-applied batch, no
 * silent skip).
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "btree.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static int search_count(const char *path, const char *key, size_t klen) {
    int n = 0;
    btree_search(path, key, klen, count_cb, &n);
    return n;
}

static int test_btree_oversize_batch_run(void) {
    char tmpl[] = "/tmp/shard-db-bt-oversize-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return 1; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 8];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);

    uint8_t hseed[BT_HASH_SIZE], hnew[BT_HASH_SIZE], hbig[BT_HASH_SIZE];
    memset(hseed, 0x11, sizeof(hseed));
    memset(hnew, 0x22, sizeof(hnew));
    memset(hbig, 0x33, sizeof(hbig));
    char *big = malloc(BT_MAX_VAL_LEN + 32);
    if (!big) { ASSERT_TRUE(0, "malloc big"); return 1; }
    memset(big, 'X', BT_MAX_VAL_LEN + 32);

    ASSERT_EQ_INT(btree_insert(path, "seed", 4, hseed), 0, "seed existing entry");

    BtEntry batch[2];
    batch[0].value = "new"; batch[0].vlen = 3;
    memcpy(batch[0].hash, hnew, BT_HASH_SIZE);
    batch[1].value = big; batch[1].vlen = BT_MAX_VAL_LEN + 1;
    memcpy(batch[1].hash, hbig, BT_HASH_SIZE);

    errno = 0;
    int rc = btree_insert_batch(path, batch, 2);
    ASSERT_EQ_INT(rc, -1, "insert_batch with oversize entry refused");
    ASSERT_EQ_INT(errno, EMSGSIZE, "insert_batch errno EMSGSIZE");
    ASSERT_EQ_INT(search_count(path, "seed", 4), 1,
                  "insert_batch refusal leaves existing entry untouched");
    ASSERT_EQ_INT(search_count(path, "new", 3), 0,
                  "insert_batch refusal does not apply earlier entries");

    errno = 0;
    rc = btree_bulk_build(path, batch, 2);
    ASSERT_EQ_INT(rc, -1, "bulk_build with oversize entry refused");
    ASSERT_EQ_INT(errno, EMSGSIZE, "bulk_build errno EMSGSIZE");
    ASSERT_EQ_INT(search_count(path, "seed", 4), 1,
                  "bulk_build refusal leaves existing tree untouched");
    ASSERT_EQ_INT(search_count(path, "new", 3), 0,
                  "bulk_build refusal does not publish earlier entries");

    /* A pure valid batch still works. */
    ASSERT_EQ_INT(btree_insert_batch(path, batch, 1), 0, "valid insert_batch succeeds");
    ASSERT_EQ_INT(search_count(path, "new", 3), 1, "valid batch entry present");

    free(big);
    unlink(path);
    bt_cache_shutdown();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btree-oversize-batch", test_btree_oversize_batch_run)
