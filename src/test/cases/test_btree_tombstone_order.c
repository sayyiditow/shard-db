/* test_btree_tombstone_order.c — leaf search must compare every physical slot,
 * tombstoned or not. A search that skips tombstones can place a key after a
 * tombstone with a larger key, after which the anchor binary search looks in
 * the wrong place and live entries are missed. */

#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "btree.h"
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define TO_PAIRS 1200
#define TO_PER_VALUE 4
#define TO_VALUES (TO_PAIRS / TO_PER_VALUE)
#define TO_OPS 8000

typedef struct {
    uint8_t live[TO_PAIRS];
    int     nlive;
} Model;

static void to_value(int i, char *out, size_t cap) {
    snprintf(out, cap, "val-%05d", i / TO_PER_VALUE);
}

static void to_hash(int i, uint8_t h[16]) {
    memset(h, 0, 16);
    h[0] = (uint8_t)(i >> 8);
    h[1] = (uint8_t)i;
    h[15] = 0xA5;
}

typedef struct {
    uint8_t seen[TO_PAIRS];
    int     n, bad;
} Seen;

static int seen_add(Seen *s, const uint8_t *h) {
    int i = (h[0] << 8) | h[1];
    if (i >= TO_PAIRS || s->seen[i]) s->bad++;
    else { s->seen[i] = 1; s->n++; }
    return 0;
}

static int seen_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl;
    return seen_add(ctx, h);
}

/* 1 when `s` holds exactly the live pairs in [lo, hi). */
static int seen_matches(const Seen *s, const Model *m, int lo, int hi) {
    if (s->bad) return 0;
    for (int i = 0; i < TO_PAIRS; i++) {
        int want = i >= lo && i < hi && m->live[i];
        if (s->seen[i] != want) return 0;
    }
    return 1;
}

static int to_iter(const char *path, int desc, Seen *s) {
    BtRangeIter *it = btree_range_iter_open(path, "", 0, 0,
                                            "\xff\xff\xff\xff", 4, 0, desc);
    if (!it) return -1;
    const char *v;
    size_t vl;
    const uint8_t *h;
    while (btree_range_iter_next(it, &v, &vl, &h) == 1) seen_add(s, h);
    btree_range_iter_close(it);
    return 0;
}

/* Returns the number of views that disagree with the model. */
static int to_check(const char *path, const Model *m, int with_search) {
    int bad = 0;
    char lo[16], hi[16];

    Seen s;
    memset(&s, 0, sizeof(s));
    btree_range(path, "", 0, "\xff\xff\xff\xff", 4, seen_cb, &s);
    bad += !seen_matches(&s, m, 0, TO_PAIRS);

    int a = TO_PAIRS / 4, b = TO_PAIRS / 2;
    to_value(a, lo, sizeof(lo));
    to_value(b - 1, hi, sizeof(hi));
    memset(&s, 0, sizeof(s));
    btree_range(path, lo, strlen(lo), hi, strlen(hi), seen_cb, &s);
    bad += !seen_matches(&s, m, a, b);

    memset(&s, 0, sizeof(s));
    btree_range_desc_ex(path, "", 0, 0, "\xff\xff\xff\xff", 4, 0, seen_cb, &s);
    bad += !seen_matches(&s, m, 0, TO_PAIRS);

    for (int desc = 0; desc < 2; desc++) {
        memset(&s, 0, sizeof(s));
        if (to_iter(path, desc, &s) != 0) bad++;
        else bad += !seen_matches(&s, m, 0, TO_PAIRS);
    }

    if (with_search) {
        for (int v = 0; v < TO_VALUES; v++) {
            int first = v * TO_PER_VALUE;
            to_value(first, lo, sizeof(lo));
            memset(&s, 0, sizeof(s));
            btree_search(path, lo, strlen(lo), seen_cb, &s);
            if (!seen_matches(&s, m, first, first + TO_PER_VALUE)) bad++;
        }
    }

    bt_verify_result res = BT_VERIFY_DAMAGED;
    BtVerifyReport rep;
    memset(&rep, 0, sizeof(rep));
    if (btree_verify_file(path, 0, &res, &rep) != 0 || res != BT_VERIFY_OK ||
        rep.live_entries != (uint64_t)m->nlive)
        bad++;
    return bad;
}

static int test_tombstone_churn_run(void) {
    char path[] = "/tmp/shard-db-bt-tomb-XXXXXX";
    int fd = mkstemp(path);
    ASSERT_TRUE(fd >= 0, "temp file");
    close(fd);
    unlink(path);

    static Model m;
    memset(&m, 0, sizeof(m));
    unsigned int seed = 20261231u;
    int first_bad = 0;

    for (int op = 1; op <= TO_OPS; op++) {
        int i = rand_r(&seed) % TO_PAIRS;
        char v[16];
        uint8_t h[16];
        to_value(i, v, sizeof(v));
        to_hash(i, h);
        if (m.live[i]) {
            btree_delete(path, v, strlen(v), h);
            m.live[i] = 0;
            m.nlive--;
        } else {
            btree_insert(path, v, strlen(v), h);
            m.live[i] = 1;
            m.nlive++;
        }
        if (op % 50 == 0 && to_check(path, &m, op % 200 == 0) != 0) {
            first_bad = op;
            break;
        }
    }
    ASSERT_EQ_INT(first_bad, 0, "first op after which a view disagreed");

    btree_cache_invalidate(path);
    unlink(path);
    return 0;
}

/* Find the two entries carrying `hash` in the single leaf and make the one in
   the lower slot the tombstone, the higher one live. Returns the lower slot,
   or -1. */
static int to_force_tomb_first(const char *path, const uint8_t hash[16]) {
    int fd = open(path, O_RDWR);
    if (fd < 0) return -1;
    struct stat st;
    int result = -1;
    uint8_t *page = malloc((size_t)bt_page_size);
    if (page && fstat(fd, &st) == 0) {
        for (off_t off = bt_page_size; off + bt_page_size <= st.st_size;
             off += bt_page_size) {
            if (pread(fd, page, (size_t)bt_page_size, off) != bt_page_size) break;
            BtPageHeader *ph = (BtPageHeader *)page;
            if (ph->page_type != 1) continue;
            uint16_t *slots = (uint16_t *)(page + sizeof(BtPageHeader));
            int found[2], n = 0;
            for (uint32_t s = 0; s < ph->count && n < 2; s++) {
                uint16_t len;
                memcpy(&len, page + slots[s], 2);
                const uint8_t *h = page + slots[s] + 2 + (len & 0x7FFF) - 16;
                if (memcmp(h, hash, 16) == 0) found[n++] = (int)s;
            }
            if (n != 2) continue;
            for (int k = 0; k < 2; k++) {
                uint16_t len;
                memcpy(&len, page + slots[found[k]], 2);
                len = k == 0 ? (uint16_t)(len | 0x8000) : (uint16_t)(len & 0x7FFF);
                memcpy(page + slots[found[k]], &len, 2);
            }
            if (pwrite(fd, page, (size_t)bt_page_size, off) == bt_page_size)
                result = found[0];
            break;
        }
    }
    free(page);
    close(fd);
    return result;
}

/* `before` smaller entries put the tombstone/live pair at slots before and
   before+1. */
static void to_directed(int before) {
    char path[] = "/tmp/shard-db-bt-tomb-XXXXXX";
    int fd = mkstemp(path);
    if (fd < 0) { ASSERT_TRUE(0, "temp file"); return; }
    close(fd);
    unlink(path);

    static Model m;
    memset(&m, 0, sizeof(m));
    int target = 100 * TO_PER_VALUE + 1;
    char v[16];
    uint8_t h[16];
    for (int i = 0; i < before; i++) {
        to_value(i, v, sizeof(v));
        to_hash(i, h);
        btree_insert(path, v, strlen(v), h);
        m.live[i] = 1;
        m.nlive++;
    }
    to_value(target, v, sizeof(v));
    to_hash(target, h);
    btree_insert(path, v, strlen(v), h);
    btree_delete(path, v, strlen(v), h);
    btree_insert(path, v, strlen(v), h);
    m.live[target] = 1;
    m.nlive++;
    for (int i = target + 4; i < target + 8; i++) {
        char w[16];
        uint8_t g[16];
        to_value(i, w, sizeof(w));
        to_hash(i, g);
        btree_insert(path, w, strlen(w), g);
        m.live[i] = 1;
        m.nlive++;
    }
    btree_cache_invalidate(path);
    ASSERT_EQ_INT(to_force_tomb_first(path, h), before,
                  "tombstone placed before its live twin");

    Seen s;
    memset(&s, 0, sizeof(s));
    btree_search(path, v, strlen(v), seen_cb, &s);
    ASSERT_EQ_INT(s.n, 1, "live entry found behind a tombstone");
    btree_insert(path, v, strlen(v), h);
    ASSERT_EQ_INT(to_check(path, &m, 1), 0,
                  "re-inserting a live entry behind a tombstone adds nothing");
    btree_delete(path, v, strlen(v), h);
    m.live[target] = 0;
    m.nlive--;
    ASSERT_EQ_INT(to_check(path, &m, 1), 0, "delete removed the live twin");

    btree_cache_invalidate(path);
    unlink(path);
}

static int test_tombstone_twin_run(void) {
    to_directed(0);
    to_directed(7);
    to_directed(15);
    return 0;
}

TEST_REGISTER("test-btree-tombstone-order", test_tombstone_churn_run)
TEST_REGISTER("test-btree-tombstone-twin", test_tombstone_twin_run)
