/* src/test/cases/test_compact_tail_probe.c
 *
 * Audit slice 4, T11 (M-1): light-vacuum segment compaction migrates a live
 * donor record of size S into a recipient tombstone of capacity C > S
 * (varlen_compact_cb). The probe checks the bytes after the migrated record
 * up to the old slot capacity, and whether that remainder is reachable for
 * reuse, the same invariant the normal insert reuse path keeps (zero the
 * tail, return [S, C) to the stream's free pool).
 *
 * Diagnostic result (2026-12-06): M-1 CONFIRMED on the base — the tail held
 * the old tombstone's bytes (8000 non-zero bytes for kA) and no pool entry
 * covered the remainder. The local fix in varlen_compact_cb zeroes the
 * tail and pushes the remainder to the pool; this probe is its regression
 * test.
 *
 * Fixture (varlen_compact_fixture.h): the donor holds two tiny live records
 * (kA = "v", kkeyC = "cvalue"); the recipient's free slots are four
 * tombstoned 8000-byte filler records. After compaction each tiny record
 * sits at the start of a ~8 KB slot.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"
#include "varlen_compact_fixture.h"

#include <dirent.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    int found;
    uint16_t fid;
    size_t off;
    size_t rec_size;      /* migrated record's size (8-byte rounded) */
    size_t zero_run;      /* zero bytes right after the record */
    size_t nonzero_tail;  /* non-zero bytes in [rec_size, rec_size + 8000) */
} TailProbe;

static unsigned char *ctp_read(const char *path, size_t *len) {
    FILE *f = fopen(path, "rb");
    if (!f) return NULL;
    if (fseek(f, 0, SEEK_END) != 0) { fclose(f); return NULL; }
    long n = ftell(f);
    if (n <= 0) { fclose(f); return NULL; }
    rewind(f);
    unsigned char *b = malloc((size_t)n);
    if (b && fread(b, 1, (size_t)n, f) != (size_t)n) { free(b); b = NULL; }
    fclose(f);
    if (b) *len = (size_t)n;
    return b;
}

/* Find the live record with `key` in stream 000 (8-byte aligned headers,
   flag 1, klen match, key bytes match) and measure the bytes behind it. */
static TailProbe ctp_probe(const char *base, const char *key, size_t klen) {
    TailProbe p = {0};
    char dir[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/data/streams/000", base);
    DIR *d = opendir(dir);
    if (!d) return p;
    struct dirent *e;
    while (!p.found && (e = readdir(d))) {
        size_t l = strlen(e->d_name);
        if (l <= 4 || strcmp(e->d_name + l - 4, ".dat") != 0) continue;
        char path[PATH_MAX + 300];
        snprintf(path, sizeof(path), "%s/%s", dir, e->d_name);
        size_t n = 0;
        unsigned char *b = ctp_read(path, &n);
        if (!b) continue;
        for (size_t off = 0; off + 24 + klen <= n; off += 8) {
            uint16_t kl;
            memcpy(&kl, b + off + 16, 2);
            if (kl != klen || b[off + 18] != 1) continue;
            if (memcmp(b + off + 24, key, klen) != 0) continue;
            uint32_t vl;
            memcpy(&vl, b + off + 20, 4);
            if (vl > 64) continue;   /* the migrated records are tiny */
            p.found = 1;
            p.fid = (uint16_t)strtoul(e->d_name, NULL, 10);
            p.off = off;
            p.rec_size = (24 + klen + vl + 7) & ~(size_t)7;
            size_t end = off + p.rec_size + VARLEN_FIXTURE_VALUE_LEN;
            if (end > n) end = n;
            size_t i = off + p.rec_size;
            while (i < end && b[i] == 0) i++;
            p.zero_run = i - (off + p.rec_size);
            for (size_t j = off + p.rec_size; j < end; j++)
                if (b[j] != 0) p.nonzero_tail++;
            break;
        }
        free(b);
    }
    closedir(d);
    return p;
}

/* Does the stream's free pool hold an entry starting right behind the
   migrated record (the slot remainder)? */
static int ctp_pool_has(SlotcaskDb *db, uint16_t fid, size_t off) {
    SlotcaskStream *s = &db->streams[0];
    int hit = 0;
    pthread_mutex_lock(&s->pool_lock);
    for (int b = 0; b < SLOTCASK_POOL_BUCKETS; b++)
        for (size_t i = 0; i < s->free_count[b]; i++)
            if (s->free_slots[b][i].file_id == fid &&
                s->free_slots[b][i].offset == (uint32_t)off &&
                s->free_slots[b][i].capacity > 0)
                hit = 1;
    pthread_mutex_unlock(&s->pool_lock);
    return hit;
}

static int ctp_readable(SlotcaskDb *db, const char *key, size_t klen,
                        const char *want, size_t wlen) {
    void *v = NULL; size_t vl = 0;
    int rc = slotcask_get(db, key, klen, &v, &vl);
    int ok = rc == 0 && vl == wlen && memcmp(v, want, wlen) == 0;
    free(v);
    return ok;
}

static int test_compact_tail_probe(void) {
    char base[] = "/tmp/shard-db-ctp-XXXXXX";
    ASSERT_TRUE(mkdtemp(base) != NULL, "mkdtemp");
    if (t_ctx->failed) return 1;
    slotcask_init(64, 64);
    shard_test_ctl_reset();
    slotcask_test_set_seg_max_bytes(VARLEN_FIXTURE_TEST_SEG_BYTES);
    SlotcaskDb db;
    memset(&db, 0, sizeof(db));
    ASSERT_EQ_INT(slotcask_open(&db, base, 8, 1, 8192), 0, "open db");
    if (t_ctx->failed) goto out;
    ASSERT_EQ_INT(varlen_compact_fixture_build(&db), 0, "fixture built");
    if (t_ctx->failed) goto close;

    int dropped = 0;
    ASSERT_EQ_INT(slotcask_compact_segs(&db, &dropped), 0, "compaction succeeds");
    ASSERT_TRUE(dropped >= 1, "a donor was dropped (records migrated)");

    const struct { const char *k; size_t kl; } keys[] = { {"kA", 2}, {"kkeyC", 5} };
    for (int i = 0; i < 2; i++) {
        TailProbe p = ctp_probe(base, keys[i].k, keys[i].kl);
        char d[160];
        snprintf(d, sizeof(d), "%s: migrated record located in the recipient", keys[i].k);
        ASSERT_TRUE(p.found, d);
        if (!p.found) continue;
        TAP_DIAG("# %s: fid=%u off=%zu rec=%zu zero_run=%zu nonzero_tail=%zu\n",
                 keys[i].k, (unsigned)p.fid, p.off, p.rec_size, p.zero_run,
                 p.nonzero_tail);
        snprintf(d, sizeof(d), "%s: old slot bytes after the record are zeroed", keys[i].k);
        ASSERT_EQ_INT((long long)p.nonzero_tail, 0, d);
        snprintf(d, sizeof(d), "%s: slot remainder returned to the free pool", keys[i].k);
        ASSERT_TRUE(ctp_pool_has(&db, p.fid, p.off + p.rec_size), d);
    }
    ASSERT_TRUE(ctp_readable(&db, "kA", 2, "v", 1) &&
                ctp_readable(&db, "kkeyC", 5, "cvalue", 6),
                "records stay readable after compaction");
close:
    slotcask_close(&db);
out:
    slotcask_test_set_seg_max_bytes(0);
    {
        char cmd[PATH_MAX + 16];
        snprintf(cmd, sizeof(cmd), "rm -rf %s", base);
        if (system(cmd) != 0) { /* best effort */ }
    }
    slotcask_shutdown();
    shard_test_ctl_reset();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-compact-tail-probe", test_compact_tail_probe)
