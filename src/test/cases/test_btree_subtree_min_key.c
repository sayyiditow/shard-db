/* src/test/cases/test_btree_subtree_min_key.c
 *
 * Characterisation test (passes on the old code too): bt_subtree_min_key's contract (only called on freshly built
 * bottom-up trees whose linked subtrees' leftmost leaves are non-empty).
 * Builds a height >= 3 tree at 1 KiB pages so the bulk builder calls
 * bt_subtree_min_key on an internal child and the TEST_BUILD assertion
 * guards the invariant; verifies the result is complete.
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
#include <unistd.h>

static int sk_count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static int test_btree_subtree_min_key_run(void) {
    int saved_ps = bt_page_size;
    bt_page_size = 1024;
    char tmpl[] = "/tmp/shard-db-bt-submin-XXXXXX";
    int fd = mkstemp(tmpl);
    if (fd < 0) { bt_page_size = saved_ps; ASSERT_TRUE(0, "mkstemp"); return 1; }
    close(fd); unlink(tmpl);
    char path[sizeof(tmpl) + 8];
    snprintf(path, sizeof(path), "%s.idx", tmpl);
    unlink(path);

    enum { N = 3000 };
    BtEntry *ent = calloc(N, sizeof(*ent));
    unsigned char (*vals)[2] = malloc((size_t)N * 2);
    if (!ent || !vals) {
        free(ent); free(vals); bt_page_size = saved_ps;
        ASSERT_TRUE(0, "allocate entries");
        return 1;
    }
    for (int i = 0; i < N; i++) {
        vals[i][0] = (unsigned char)((i >> 8) & 0xff);
        vals[i][1] = (unsigned char)(i & 0xff);
        ent[i].value = (const char *)vals[i];
        ent[i].vlen = 2;
        memset(ent[i].hash, 0, BT_HASH_SIZE);
        ent[i].hash[0] = (uint8_t)(i >> 8);
        ent[i].hash[1] = (uint8_t)(i & 0xff);
    }
    int rc = btree_bulk_build(path, ent, N);
    ASSERT_EQ_INT(rc, 0, "bulk build height >= 3 tree at 1 KiB pages");

    BtFileHeader fh;
    memset(&fh, 0, sizeof(fh));
    int hfd = open(path, O_RDONLY);
    int got_header = hfd >= 0 && read(hfd, &fh, sizeof(fh)) == (ssize_t)sizeof(fh);
    if (hfd >= 0) close(hfd);
    ASSERT_TRUE(got_header, "read built header");
    char d[128];
    snprintf(d, sizeof(d), "built tree height >= 3 (height=%u, entry_count=%llu)",
             fh.height, (unsigned long long)fh.entry_count);
    ASSERT_TRUE(fh.height >= 3 && fh.entry_count == N, d);

    int n = 0;
    const char lo[2] = {0, 0};
    const char hi[2] = {(char)0xff, (char)0xff};
    btree_range(path, lo, 2, hi, 2, sk_count_cb, &n);
    snprintf(d, sizeof(d), "range walk finds every built entry (got %d want %d)", n, N);
    ASSERT_EQ_INT(n, N, d);

    int missing = 0;
    for (int i = 0; i < N; i += 97) {
        int one = 0;
        btree_search(path, (const char *)vals[i], 2, sk_count_cb, &one);
        if (one != 1) missing++;
    }
    ASSERT_EQ_INT(missing, 0, "sample searches find their entries");

    free(ent); free(vals);
    unlink(path);
    bt_cache_shutdown();
    bt_page_size = saved_ps;
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btree-subtree-min-key", test_btree_subtree_min_key_run)
