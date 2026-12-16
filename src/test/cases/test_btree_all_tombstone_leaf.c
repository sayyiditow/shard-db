/* src/test/cases/test_btree_all_tombstone_leaf.c
 *
 * Task 9.1: a full leaf whose entries are all tombstoned must be compacted
 * in place by page_insert_at_leaf (before the append fast path and before
 * any split decision), never passed to bt_split_leaf with live == 0.
 * Fill one 4 KiB leaf with 193 identical 1-byte keys (distinct hashes),
 * delete every entry, then insert at pos == 0, in the middle, and at
 * pos == N (append). Each insert must keep the tree a single leaf
 * (height 1, page_count 2) and expose the new entry.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "btree.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static void fill_hash(uint8_t h[BT_HASH_SIZE], unsigned v) {
    memset(h, 0, BT_HASH_SIZE);
    h[14] = (uint8_t)((v >> 8) & 0xff);
    h[15] = (uint8_t)(v & 0xff);
}

static int read_header(const char *path, BtFileHeader *fh) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    ssize_t n = read(fd, fh, sizeof(*fh));
    close(fd);
    return n == (ssize_t)sizeof(*fh) ? 0 : -1;
}

static int count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static void run_pos_case(const char *label, int mode) {
    char tmpl[] = "/tmp/shard-db-bt-tomb-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { ASSERT_TRUE(0, "mkstemp"); return; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 8];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);

    const char key = 'k';
    uint8_t h[BT_HASH_SIZE];
    int ins_bad = 0;
    for (unsigned i = 1; i <= 193; i++) {
        fill_hash(h, i * 2);
        if (btree_insert(path, &key, 1, h) != 0) ins_bad++;
    }
    char desc[160];
    snprintf(desc, sizeof(desc), "%s: filled 193-entry leaf without split", label);
    ASSERT_EQ_INT(ins_bad, 0, desc);

    BtFileHeader fh;
    memset(&fh, 0, sizeof(fh));
    ASSERT_EQ_INT(read_header(path, &fh), 0, "read filled header");
    snprintf(desc, sizeof(desc), "%s: filled tree is one leaf (page_count=%u height=%u)",
             label, fh.page_count, fh.height);
    ASSERT_TRUE(fh.page_count == 2 && fh.height == 1, desc);
    snprintf(desc, sizeof(desc), "%s: filled leaf holds 193 entries (entry_count=%llu)",
             label, (unsigned long long)fh.entry_count);
    ASSERT_EQ_INT(fh.entry_count, 193, desc);

    int del_bad = 0;
    for (unsigned i = 1; i <= 193; i++) {
        fill_hash(h, i * 2);
        if (btree_delete(path, &key, 1, h) != 0) del_bad++;
    }
    snprintf(desc, sizeof(desc), "%s: deleted every leaf entry", label);
    ASSERT_EQ_INT(del_bad, 0, desc);

    const char *nv;
    char newval_buf[1];
    uint8_t nh[BT_HASH_SIZE];
    memset(nh, 0, sizeof(nh));
    if (mode == 0) {
        newval_buf[0] = 'a';
        nv = newval_buf;
    } else if (mode == 1) {
        newval_buf[0] = 'k';
        nv = newval_buf;
        fill_hash(nh, 201); /* between stored hashes 200 and 202 */
    } else {
        newval_buf[0] = 'z';
        nv = newval_buf;
    }

    errno = 0;
    int irc = btree_insert(path, nv, 1, nh);
    snprintf(desc, sizeof(desc), "%s: insert into all-tombstoned leaf succeeds (rc=%d errno=%d)",
             label, irc, errno);
    ASSERT_EQ_INT(irc, 0, desc);

    memset(&fh, 0, sizeof(fh));
    ASSERT_EQ_INT(read_header(path, &fh), 0, "read header after insert");
    snprintf(desc, sizeof(desc), "%s: insert compacted in place, no split (page_count=%u height=%u)",
             label, fh.page_count, fh.height);
    ASSERT_TRUE(fh.page_count == 2 && fh.height == 1, desc);
    snprintf(desc, sizeof(desc), "%s: entry_count after insert", label);
    ASSERT_EQ_INT(fh.entry_count, 1, desc);

    int n = 0;
    btree_search(path, nv, 1, count_cb, &n);
    snprintf(desc, sizeof(desc), "%s: new entry searchable exactly once (got %d)", label, n);
    ASSERT_EQ_INT(n, 1, desc);

    n = 0;
    char lo[1] = {0};
    char hi[1] = {(char)0xff};
    btree_range(path, lo, 1, hi, 1, count_cb, &n);
    snprintf(desc, sizeof(desc), "%s: range walk sees only the new entry (got %d)", label, n);
    ASSERT_EQ_INT(n, 1, desc);

    unlink(path);
}

static int test_btree_all_tombstone_leaf_run(void) {
    int saved_ps = bt_page_size;
    bt_page_size = 4096;
    run_pos_case("pos=0", 0);
    run_pos_case("pos=middle", 1);
    run_pos_case("pos=N", 2);
    bt_cache_shutdown();
    bt_page_size = saved_ps;
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btree-all-tombstone-leaf", test_btree_all_tombstone_leaf_run)
