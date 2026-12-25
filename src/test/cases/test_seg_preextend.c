#define _GNU_SOURCE
/* Segment pre-extension is Linux-only (other platforms keep the plain reservation), so these tests are too. */
#ifdef __linux__
#include "test_runner.h"
#include "test_assert.h"
#include "slotcask.h"
#include "shard_test_ctl.h"
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>

/* Segment pre-extension (docs/plans/2026-12-26-segment-preextend.md):
   invariant I1 (no returned range ends above ready_end), waiting, failed
   claims, rotation discarding an in-flight prefetch. In-process unit tests;
   the ENOSPC row-error test is test-seg-preextend-enospc in test_typed_bulk_prebuild.c.
   The crash/restart seams (g_seg_ext_crash_after, pause_when=2) are not exercised yet. */

#define SEG_BYTES (1024u * 1024u)
#define CHUNK     (256u * 1024u)

typedef struct { SlotcaskDb db; char dir[256]; } PX;

static int px_open(PX *x, const char *tag) {
    snprintf(x->dir, sizeof x->dir, "/tmp/shard-db-preext-%s-%d", tag, (int)getpid());
    char cmd[300];
    snprintf(cmd, sizeof cmd, "rm -rf \"%s\"", x->dir);
    if (system(cmd)) {}
    mkdir(x->dir, 0755);
    slotcask_init(64, 64);
    slotcask_test_set_seg_max_bytes(SEG_BYTES);
    slotcask_test_set_ext_chunk(CHUNK);
    shard_test_ctl_reset();
    memset(&x->db, 0, sizeof x->db);
    return slotcask_open(&x->db, x->dir, 8, 1, 8192);
}

static void px_close(PX *x) {
    slotcask_close(&x->db);
    slotcask_test_set_seg_max_bytes(0);
    slotcask_test_set_ext_chunk(0);
    shard_test_ctl_reset();
    slotcask_shutdown();
    char cmd[300];
    snprintf(cmd, sizeof cmd, "rm -rf \"%s\"", x->dir);
    if (system(cmd)) {}
}

static int px_bytes_zero(PX *x, uint32_t fid, uint32_t off, size_t n) {
    char path[400];
    snprintf(path, sizeof path, "%s/data/streams/000/%06u.dat", x->dir, fid);
    int fd = open(path, O_RDONLY);
    if (fd < 0) return 0;
    uint8_t *b = malloc(n);
    ssize_t r = b ? pread(fd, b, n, (off_t)off) : -1;
    int ok = r == (ssize_t)n;
    for (size_t i = 0; ok && i < n; i++) if (b[i]) ok = 0;
    free(b);
    close(fd);
    return ok;
}

static int test_seg_preextend_bounds_run(void) {
    PX x;
    ASSERT_EQ_INT(px_open(&x, "bounds"), 0, "open");
    uint32_t last_fid = 0;
    int rotated = 0;
    for (int i = 0; i < 40; i++) {
        uint32_t fid = 0, off = 0;
        size_t rec = 4096;
        ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, rec, &fid, &off), 0, "reserve");
        uint64_t ro, re, ce; uint32_t sfid;
        slotcask_test_stream_state(&x.db, 0, &sfid, &ro, &re, &ce);
        ASSERT_TRUE(fid == sfid, "range names the active file");
        ASSERT_TRUE((uint64_t)off + rec <= re, "I1: range ends at or below ready_end");
        ASSERT_TRUE(re <= SEG_BYTES, "ready_end never above seg_max");
        ASSERT_TRUE(ce >= re, "claim_end >= ready_end");
        ASSERT_TRUE(px_bytes_zero(&x, fid, off, rec), "handed-out bytes are zero");
        {   /* the zero-written region is really allocated (a sparse hole would not be) */
            char path[400];
            snprintf(path, sizeof path, "%s/data/streams/000/%06u.dat", x.dir, fid);
            struct stat st;
            ASSERT_TRUE(stat(path, &st) == 0 && (uint64_t)st.st_blocks * 512 >= (uint64_t)off + rec,
                        "blocks allocated up to the handed-out end");
        }
        if (i && fid != last_fid) rotated = 1;
        last_fid = fid;
    }
    ASSERT_TRUE(!rotated, "40 x 4 KiB stays inside the first 1 MiB file");
    /* fill to the end: last chunk is clamped to seg_max, then rotation */
    for (int i = 0; i < 400 && !rotated; i++) {
        uint32_t fid = 0, off = 0;
        ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 4096, &fid, &off), 0, "reserve");
        uint64_t re; slotcask_test_stream_state(&x.db, 0, NULL, NULL, &re, NULL);
        ASSERT_TRUE(re <= SEG_BYTES, "clamped to seg_max");
        if (fid != last_fid) { rotated = 1; ASSERT_EQ_INT((int)off, 0, "new file starts at 0"); }
    }
    ASSERT_TRUE(rotated, "rotation happened at seg_max");
    uint64_t ro, re, ce;
    slotcask_test_stream_state(&x.db, 0, NULL, &ro, &re, &ce);
    ASSERT_TRUE(ro <= re && re <= SEG_BYTES, "state valid on the new file");
    px_close(&x);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-seg-preextend-bounds", test_seg_preextend_bounds_run)

typedef struct { PX *x; size_t rec; uint32_t fid, off; int rc; _Atomic int done; } RJob;

static void *rjob_main(void *a) {
    RJob *j = a;
    j->rc = slotcask_test_reserve(&j->x->db, 0, j->rec, &j->fid, &j->off);
    atomic_store(&j->done, 1);
    return NULL;
}

/* A parks inside its first (step-3) claim; B must stall behind it and
   proceed after the release; ranges are distinct. */
static int test_seg_preextend_wait_run(void) {
    PX x;
    ASSERT_EQ_INT(px_open(&x, "wait"), 0, "open");
    atomic_store(&g_seg_ext_pause_when, 1);
    atomic_store(&g_seg_ext_pause_nth, 1);
    RJob a = { .x = &x, .rec = 4096 }, b = { .x = &x, .rec = 4096 };
    pthread_t ta, tb;
    pthread_create(&ta, NULL, rjob_main, &a);
    for (int i = 0; i < 5000 && atomic_load(&g_seg_ext_parked) < 1; i++) usleep(1000);
    ASSERT_EQ_INT((int)atomic_load(&g_seg_ext_parked), 1, "A parked in its claim");
    pthread_create(&tb, NULL, rjob_main, &b);
    usleep(150 * 1000);
    ASSERT_EQ_INT(atomic_load(&b.done), 0, "B stalls while the claim is in flight");
    atomic_store(&g_seg_ext_release, 1);
    pthread_join(ta, NULL); pthread_join(tb, NULL);
    ASSERT_EQ_INT(a.rc, 0, "A ok");
    ASSERT_EQ_INT(b.rc, 0, "B ok");
    ASSERT_TRUE(a.fid == b.fid && a.off != b.off, "distinct ranges, same file");
    uint64_t re; slotcask_test_stream_state(&x.db, 0, NULL, NULL, &re, NULL);
    ASSERT_TRUE((uint64_t)(a.off > b.off ? a.off : b.off) + 4096 <= re, "I1");
    px_close(&x);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-seg-preextend-wait", test_seg_preextend_wait_run)

/* A failed claim fails the reservation that needed it with its errno, and a
   later reservation is not poisoned by the stale errno. */
static int test_seg_preextend_fail_run(void) {
    PX x;
    ASSERT_EQ_INT(px_open(&x, "fail"), 0, "open");
    atomic_store(&g_seg_ext_fail_errno, ENOSPC);
    atomic_store(&g_seg_ext_fail_nth, 1);
    uint32_t fid = 0, off = 0;
    errno = 0;
    ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 4096, &fid, &off), -1, "first reserve fails");
    ASSERT_EQ_INT(errno, ENOSPC, "errno is the claim's errno");
    uint64_t re, ce; slotcask_test_stream_state(&x.db, 0, NULL, NULL, &re, &ce);
    ASSERT_EQ_INT((int)re, 0, "ready_end unchanged by a failed claim");
    ASSERT_EQ_INT((int)ce, 0, "claim_end rolled back");
    ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 4096, &fid, &off), 0, "next reserve succeeds");
    ASSERT_EQ_INT((int)off, 0, "failed claim consumed no space");
    px_close(&x);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-seg-preextend-fail", test_seg_preextend_fail_run)

/* A rotation while a prefetch claim is in flight discards the claim: the late
   publish touches no state of the new file, and the prefetch claimant still
   returns the range it already held. */
static int test_seg_preextend_rotation_discard_run(void) {
    PX x;
    ASSERT_EQ_INT(px_open(&x, "rot"), 0, "open");
    uint32_t fid0 = 0, off0 = 0;
    ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 100 * 1024, &fid0, &off0), 0, "first (claim #1)");
    atomic_store(&g_seg_ext_pause_when, 1);
    atomic_store(&g_seg_ext_pause_nth, 2);       /* the prefetch claim */
    RJob a = { .x = &x, .rec = 100 * 1024 };
    pthread_t ta;
    pthread_create(&ta, NULL, rjob_main, &a);
    for (int i = 0; i < 5000 && atomic_load(&g_seg_ext_parked) < 1; i++) usleep(1000);
    ASSERT_EQ_INT((int)atomic_load(&g_seg_ext_parked), 1, "prefetch claim parked");
    /* a record too big for the rest of the file forces a rotation */
    uint32_t fid1 = 0, off1 = 0;
    ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 900 * 1024, &fid1, &off1), 0, "rotating reserve");
    ASSERT_TRUE(fid1 == fid0 + 1 && off1 == 0, "rotated to the next file");
    uint64_t re_before; slotcask_test_stream_state(&x.db, 0, NULL, NULL, &re_before, NULL);
    atomic_store(&g_seg_ext_release, 1);
    pthread_join(ta, NULL);
    ASSERT_EQ_INT(a.rc, 0, "prefetch claimant returns its range");
    ASSERT_TRUE(a.fid == fid0, "range is on the old file");
    uint32_t sfid; uint64_t ro, re, ce;
    slotcask_test_stream_state(&x.db, 0, &sfid, &ro, &re, &ce);
    ASSERT_TRUE(sfid == fid1, "active file unchanged by the late publish");
    ASSERT_EQ_INT((int)re, (int)re_before, "late publish did not move ready_end");
    ASSERT_TRUE(ro + 4096 <= SEG_BYTES + 4096, "reserve_off sane");
    /* the stream keeps working */
    uint32_t f2, o2;
    ASSERT_EQ_INT(slotcask_test_reserve(&x.db, 0, 4096, &f2, &o2), 0, "reserve after rotation");
    px_close(&x);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-seg-preextend-rotation-discard", test_seg_preextend_rotation_discard_run)

#endif /* __linux__ */
