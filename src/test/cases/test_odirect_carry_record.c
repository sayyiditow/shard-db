/* Regression test for seg_scan_o_direct()'s split-header carry path.
 *
 * A record starting < 24 bytes before a chunk boundary has its header split
 * across chunks. Stage 1 takes the missing header bytes from the next chunk
 * and advances pos; stage 2 must then copy the body from chunk + pos. It
 * copied from chunk, so the callback received shifted key and value bytes.
 *
 * Each layout is a crafted segment: a tombstone up to the straddling record,
 * that record, then one more live record. The callback must receive both,
 * byte for byte. The -24 layouts are controls with a whole header in the
 * first chunk.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "io_direct.h"
#include "btree.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <stdatomic.h>
#include <unistd.h>

#define OD_TEST_CHUNK ((size_t)1 << 20)
#define OD_TEST_KLEN  12

typedef struct {
    const uint8_t *expect[2];
    size_t len[2];
    int seen[2];
    int bad;
} CarryCtx;

static int capture_cb(const uint8_t *rec, size_t vlen,
                      const uint8_t hash16[16], void *raw) {
    CarryCtx *ctx = (CarryCtx *)raw;
    for (int i = 0; i < 2; i++) {
        if (memcmp(hash16, ctx->expect[i], 16) != 0) continue;
        ctx->seen[i]++;
        if (ctx->len[i] != 24 + OD_TEST_KLEN + vlen ||
            memcmp(rec, ctx->expect[i], ctx->len[i]) != 0)
            ctx->bad++;
        return 0;
    }
    ctx->bad++;
    return 0;
}

/* Header, key and patterned value, zero-padded to 8 bytes. */
static uint8_t *make_record(uint8_t id, uint32_t vlen, uint8_t flag,
                            size_t *padded) {
    *padded = (24 + OD_TEST_KLEN + (size_t)vlen + 7) & ~(size_t)7;
    uint8_t *rec = calloc(1, *padded);
    if (!rec) return NULL;
    for (int i = 0; i < 16; i++) rec[i] = (uint8_t)(id + i);
    uint16_t klen = OD_TEST_KLEN;
    memcpy(rec + 16, &klen, 2);
    rec[18] = flag;
    memcpy(rec + 20, &vlen, 4);
    for (int i = 0; i < OD_TEST_KLEN; i++) rec[24 + i] = (uint8_t)('a' + i);
    for (uint32_t i = 0; i < vlen; i++)
        rec[24 + OD_TEST_KLEN + i] = (uint8_t)(id + i % 251);
    return rec;
}

static void run_layout(const char *path, size_t before, uint32_t vlen) {
    size_t target = OD_TEST_CHUNK - before;
    size_t pad_len = 0, a_len = 0, b_len = 0;
    uint8_t *pad = make_record(0x80, (uint32_t)(target - 24 - OD_TEST_KLEN),
                               2, &pad_len);
    uint8_t *a = make_record(0x10, vlen, 1, &a_len);
    uint8_t *b = make_record(0x40, 40, 1, &b_len);
    FILE *f = fopen(path, "wb");
    int built = pad && a && b && f && pad_len == target &&
                fwrite(pad, 1, pad_len, f) == pad_len &&
                fwrite(a, 1, a_len, f) == a_len &&
                fwrite(b, 1, b_len, f) == b_len;
    if (f && fclose(f) != 0) built = 0;
    ASSERT_TRUE(built, "build crafted segment");
    if (built) {
        CarryCtx ctx = { .expect = { a, b },
                         .len = { 24 + OD_TEST_KLEN + (size_t)vlen,
                                  24 + OD_TEST_KLEN + 40 } };
        int rc = seg_scan_o_direct(path, 4 * OD_TEST_CHUNK, capture_cb, &ctx);
        char msg[96];
        snprintf(msg, sizeof(msg), "start=-%zu vlen=%u: exact records once",
                 before, vlen);
        ASSERT_TRUE(rc == 0 && ctx.seen[0] == 1 && ctx.seen[1] == 1 &&
                    ctx.bad == 0, msg);
    }
    unlink(path);
    free(pad); free(a); free(b);
}

static int test_odirect_carry_record_run(void) {
    if (atomic_load(&odirect_buf_size) == 0) odirect_init_buf_size();
    size_t old_buf = atomic_load(&odirect_buf_size);
    atomic_store(&odirect_buf_size, OD_TEST_CHUNK);

    char path[256];
    snprintf(path, sizeof(path), "/tmp/shard-db-od-carry-%d.dat", (int)getpid());
    const size_t before[] = { 8, 16, 24 };
    /* inside one chunk, ending within the next, past it, past two */
    const uint32_t vlen[] = { 68, OD_TEST_CHUNK - 12, OD_TEST_CHUNK + 8,
                              2 * OD_TEST_CHUNK + 16 };
    for (size_t i = 0; i < sizeof(before) / sizeof(before[0]); i++)
        for (size_t j = 0; j < sizeof(vlen) / sizeof(vlen[0]); j++)
            run_layout(path, before[i], vlen[j]);

    atomic_store(&odirect_buf_size, old_buf);
    return t_ctx->failed ? 1 : 0;
}

TEST_REGISTER("test-odirect-carry-record", test_odirect_carry_record_run)

/* A read may return less than asked (a bad sector partway through it): the
   scan must read the rest, and a 0 return before the file's end is an I/O
   error, never a clean end of data. */
#define OD_TEST_RECS 40

static int count_cb(const uint8_t *rec, size_t vlen,
                    const uint8_t hash16[16], void *raw) {
    (void)rec; (void)vlen; (void)hash16;
    (*(int *)raw)++;
    return 0;
}

static int test_odirect_short_read_run(void) {
    if (atomic_load(&odirect_buf_size) == 0) odirect_init_buf_size();
    size_t old_buf = atomic_load(&odirect_buf_size);

    char path[256];
    snprintf(path, sizeof(path), "/tmp/shard-db-od-short-%d.dat", (int)getpid());
    size_t len = 0;
    FILE *f = fopen(path, "wb");
    int built = f != NULL;
    for (int i = 0; built && i < OD_TEST_RECS; i++) {
        size_t n = 0;
        uint8_t *r = make_record((uint8_t)i, 100 * 1024, 1, &n);
        built = r && fwrite(r, 1, n, f) == n;
        len += n;
        free(r);
    }
    if (f && fclose(f) != 0) built = 0;
    ASSERT_TRUE(built, "build segment");

    /* double-buffered, then single-shot */
    const size_t bufs[] = { OD_TEST_CHUNK, 8 * OD_TEST_CHUNK };
    for (size_t i = 0; built && i < 2; i++) {
        atomic_store(&odirect_buf_size, bufs[i]);
        int seen = 0;
        od_test_read_faults(i == 0 ? 64 * 1024 : 5000, 0);
        int rc = seg_scan_o_direct(path, 4 * OD_TEST_CHUNK, count_cb, &seen);
        ASSERT_EQ_INT(rc, 0, "short reads: scan succeeds");
        ASSERT_EQ_INT(seen, OD_TEST_RECS, "short reads: every record");

        seen = 0;
        od_test_read_faults(64 * 1024, (off_t)(len / 2 / 4096 * 4096));
        rc = seg_scan_o_direct(path, 4 * OD_TEST_CHUNK, count_cb, &seen);
        ASSERT_TRUE(rc < 0, "0 before end of file is an error");
        od_test_read_faults(0, 0);
    }

    atomic_store(&odirect_buf_size, old_buf);
    unlink(path);
    return t_ctx->failed ? 1 : 0;
}

TEST_REGISTER("test-odirect-short-read", test_odirect_short_read_run)

/* A bulk merge renames a new shard over the live one while scans run: a scan
   must size the file it opened, not whatever the path named a moment before. */
static const char *g_live, *g_next;

static void republish_cb(void) {
    if (rename(g_next, g_live) != 0) perror("rename");
}

static int leaf_count_cb(const uint8_t *value, size_t vlen,
                         const uint8_t hash16[16], void *raw) {
    (void)value; (void)vlen; (void)hash16;
    (*(size_t *)raw)++;
    return 0;
}

static int build_shard(const char *path, size_t count) {
    BtEntry *e = calloc(count, sizeof(*e));
    char (*v)[16] = calloc(count, sizeof(*v));
    int rc = -1;
    if (e && v) {
        for (size_t i = 0; i < count; i++) {
            snprintf(v[i], sizeof(v[i]), "v%08zu", i);
            e[i].value = v[i];
            e[i].vlen = strlen(v[i]);
            memcpy(e[i].hash, &i, sizeof(i));
        }
        rc = btree_bulk_build(path, e, count);
    }
    free(e);
    free(v);
    return rc;
}

static int test_odirect_leaf_scan_republish_run(void) {
    if (atomic_load(&odirect_buf_size) == 0) odirect_init_buf_size();
    char live[256], next[256];
    snprintf(live, sizeof(live), "/tmp/shard-db-od-live-%d.idx", (int)getpid());
    snprintf(next, sizeof(next), "/tmp/shard-db-od-next-%d.idx", (int)getpid());

    const size_t sizes[][2] = { { 200, 200000 }, { 200000, 200 } };
    for (size_t i = 0; i < 2; i++) {
        int built = build_shard(live, sizes[i][0]) == 0 &&
                    build_shard(next, sizes[i][1]) == 0;
        ASSERT_TRUE(built, "build shards");
        if (!built) break;
        g_live = live;
        g_next = next;
        size_t seen = 0;
        od_test_leaf_scan_hook(republish_cb);
        int rc = btree_leaf_scan_o_direct(live, leaf_count_cb, &seen);
        od_test_leaf_scan_hook(NULL);
        ASSERT_EQ_INT(rc, 0, "scan succeeds across a republish");
        ASSERT_TRUE(seen == sizes[i][0] || seen == sizes[i][1],
                    "one whole shard, old or new");
    }
    unlink(live);
    unlink(next);
    return t_ctx->failed ? 1 : 0;
}

TEST_REGISTER("test-odirect-leaf-scan-republish",
              test_odirect_leaf_scan_republish_run)
