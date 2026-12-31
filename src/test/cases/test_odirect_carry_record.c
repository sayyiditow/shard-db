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
