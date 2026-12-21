/* src/test/cases/test_marker_slot.c
 * The per-shard marker slot (<kf_dir>/<shard>.mk): publish / read / clear,
 * busy fallback, growth, size cap, torn and invalid records read as "no
 * marker", and the engine path: a single write whose K sync is defeated
 * leaves an ACTIVE SLOT marker that the next write's gate replays and clears.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <dirent.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int count_marker_files(const char *kf_dir) {
    DIR *d = opendir(kf_dir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) n++;
    }
    closedir(d);
    return n;
}

static void rm_rf(const char *p) {
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", p);
    if (system(cmd) != 0) { /* best effort */ }
}

/* Part 1: the slot primitives. */
static void primitives(void) {
    char dir[] = "/tmp/shard-db-mkslot-XXXXXX";
    if (!mkdtemp(dir)) { ASSERT_TRUE(0, "mkdtemp"); return; }
    char out[PATH_MAX], out2[PATH_MAX];
    uint8_t body[64];
    memset(body, 0x5a, sizeof body);

    ASSERT_EQ_INT(marker_slot_test_publish(dir, 3, 42, body, sizeof body, out), 0,
                  "publish creates the slot and is durable");
    ASSERT_TRUE(strstr(out, "/003.mk") != NULL, "slot path is <shard %03x>.mk");
    uint32_t batch = 0; size_t blen = 0;
    ASSERT_EQ_INT(marker_slot_test_read(out, &batch, &blen), 0, "active slot reads back");
    ASSERT_EQ_INT((int)batch, 42, "batch id round-trips");
    ASSERT_EQ_INT((int)blen, (int)sizeof body, "body length round-trips");

    ASSERT_EQ_INT(marker_slot_test_publish(dir, 3, 43, body, sizeof body, out2), 2,
                  "occupied slot is not overwritten (caller falls back to a file)");

    ASSERT_EQ_INT(marker_slot_test_clear(out), 0, "clear is durable");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, NULL), 1, "cleared slot reads as no marker");
    ASSERT_EQ_INT(marker_slot_test_clear(out), 0, "clear is idempotent");

    /* torn / invalid records are inert */
    ASSERT_EQ_INT(marker_slot_test_publish(dir, 3, 44, body, sizeof body, out), 0, "republish");
    int fd = open(out, O_RDWR);
    uint8_t flip = 0;
    ASSERT_TRUE(fd >= 0 && pread(fd, &flip, 1, 32 + 10) == 1, "read a body byte");
    flip ^= 0xff;
    ASSERT_TRUE(pwrite(fd, &flip, 1, 32 + 10) == 1, "flip a body byte");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, NULL), 1,
                  "checksum mismatch (torn or rotted) is inert, not an error");
    flip ^= 0xff;
    ASSERT_TRUE(pwrite(fd, &flip, 1, 32 + 10) == 1, "restore the byte");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, NULL), 0, "restored record is valid again");
    uint8_t bad_magic[4] = {0, 0, 0, 0};
    ASSERT_TRUE(pwrite(fd, bad_magic, 4, 0) == 4, "zero the magic");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, NULL), 1, "bad magic is inert");
    ASSERT_EQ_INT(ftruncate(fd, 16), 0, "truncate below one header");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, NULL), 1, "short file is inert");
    close(fd);

    /* a short/zero file is regrown and reused */
    ASSERT_EQ_INT(marker_slot_test_publish(dir, 3, 45, body, sizeof body, out), 0,
                  "a truncated slot file is regrown on publish");
    ASSERT_EQ_INT(marker_slot_test_read(out, &batch, NULL), 0, "regrown slot is valid");
    ASSERT_EQ_INT((int)batch, 45, "regrown slot holds the new batch");
    marker_slot_test_clear(out);

    /* growth: a body larger than the initial page doubles the file */
    uint8_t *big = malloc(20000);
    memset(big, 0x11, 20000);
    ASSERT_EQ_INT(marker_slot_test_publish(dir, 5, 7, big, 20000, out), 0, "large body fits after growth");
    struct stat st;
    ASSERT_EQ_INT(stat(out, &st), 0, "stat grown slot");
    ASSERT_EQ_INT((int)st.st_size, 32768, "slot grew to the next power of two");
    ASSERT_EQ_INT(marker_slot_test_read(out, NULL, &blen), 0, "grown slot reads back");
    ASSERT_EQ_INT((int)blen, 20000, "large body length round-trips");
    marker_slot_test_clear(out);
    ASSERT_EQ_INT(marker_slot_test_publish(dir, 5, 8, big, 2 * 1024 * 1024, out2), 2,
                  "a body over the cap is not applicable (file fallback)");
    free(big);

    /* leftovers of a crash mid-create (size 0 and a partial page) are adopted,
       grown to the initial page and usable */
    for (int sz = 0; sz <= 100; sz += 100) {
        char lp[PATH_MAX];
        snprintf(lp, sizeof lp, "%s/007.mk", dir);
        int lfd = open(lp, O_RDWR | O_CREAT | O_TRUNC, 0644);
        ASSERT_TRUE(lfd >= 0 && ftruncate(lfd, sz) == 0, "create short leftover slot");
        if (lfd >= 0) close(lfd);
        ASSERT_EQ_INT(marker_slot_test_publish(dir, 7, 9, body, sizeof body, out), 0,
                      "short leftover slot is adopted and published");
        ASSERT_EQ_INT(stat(lp, &st), 0, "stat adopted slot");
        ASSERT_TRUE(st.st_size >= 4096, "adopted slot grown to the initial page");
        ASSERT_EQ_INT(marker_slot_test_read(out, &batch, NULL), 0, "adopted slot valid");
        marker_slot_test_clear(out);
    }

    /* the portable sync helpers (F_FULLFSYNC on macOS) work on files and
       directories and report a bad descriptor */
    {
        int sfd = open(out, O_RDWR);
        ASSERT_TRUE(sfd >= 0, "open slot for sync");
        ASSERT_EQ_INT(shard_fsync(sfd), 0, "shard_fsync on a file");
        ASSERT_EQ_INT(shard_fdatasync(sfd), 0, "shard_fdatasync on a file");
        if (sfd >= 0) close(sfd);
        int dfd = open(dir, O_RDONLY | O_DIRECTORY);
        ASSERT_TRUE(dfd >= 0, "open dir for sync");
        ASSERT_EQ_INT(shard_fsync(dfd), 0, "shard_fsync on a directory");
        if (dfd >= 0) close(dfd);
        errno = 0;
        ASSERT_EQ_INT(shard_fsync(-1), -1, "shard_fsync(-1) fails");
        ASSERT_EQ_INT(errno, EBADF, "with EBADF");
    }

    /* a non-slot directory entry never counts */
    ASSERT_EQ_INT(count_marker_files(dir), 0, "no marker files were created");
    rm_rf(dir);
}

/* Part 2: engine path. A sticky K fault leaves the single write's marker in
   the slot; the next clean write replays it forward and clears the slot. */
static int noop_prepare(const uint8_t *v, size_t n, uint32_t s, void *c) {
    (void)v; (void)n; (void)s; (void)c; return 0;
}

static void engine_path(void) {
    char base[] = "/tmp/shard-db-mkslot-eng-XXXXXX";
    if (!mkdtemp(base)) { ASSERT_TRUE(0, "mkdtemp"); return; }
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof d, "%s/data", base);
    snprintf(k, sizeof k, "%s/data/kf", base);
    mkdir(d, 0755); mkdir(k, 0755);
    slotcask_shutdown();
    slotcask_init(64, 64);
    SlotcaskDb db;
    memset(&db, 0, sizeof db);
    ASSERT_EQ_INT(slotcask_open(&db, base, 8, 1, 64), 0, "open db");

    SlotcaskUpsertOpts so;
    memset(&so, 0, sizeof so);
    so.has_indexed_fields = 1;
    so.prepare_commit = noop_prepare;
    so.apply_commit = noop_prepare;
    uint64_t key = 777;
    ASSERT_EQ_INT(slotcask_upsert_with_hooks(&db, 0, &key, sizeof key, "v0", 2, &so, NULL), 0,
                  "clean single write succeeds");
    ASSERT_EQ_INT(object_has_pending_markers(base), 0, "nothing pending after a clean write");
    ASSERT_EQ_INT(count_marker_files(k), 0, "single write used the slot, not a marker file");

    g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
    g_shard_test_fail_occurrence = 1;
    g_shard_test_fail_sticky = 1;
    ASSERT_EQ_INT(slotcask_upsert_with_hooks(&db, 0, &key, sizeof key, "v1", 2, &so, NULL), -1,
                  "write fails while K is defeated");
    ASSERT_EQ_INT(object_has_pending_markers(base), 1, "the retained marker is the ACTIVE SLOT");
    ASSERT_EQ_INT(count_marker_files(k), 0, "no marker file exists, only the slot");

    g_shard_test_fail_phase = -1;
    g_shard_test_fail_occurrence = 0;
    g_shard_test_fail_sticky = 0;
    ASSERT_EQ_INT(slotcask_upsert_with_hooks(&db, 0, &key, sizeof key, "v2", 2, &so, NULL), 0,
                  "next write replays the slot marker forward and succeeds");
    ASSERT_EQ_INT(object_has_pending_markers(base), 0, "slot cleared after replay");
    void *v = NULL; size_t n = 0;
    ASSERT_EQ_INT(slotcask_get(&db, &key, sizeof key, &v, &n), 0, "key readable");
    ASSERT_TRUE(n == 2 && v && memcmp(v, "v2", 2) == 0, "latest value wins");
    free(v);

    slotcask_close(&db);
    slotcask_shutdown();
    shard_test_ctl_reset();
    rm_rf(base);
}

static int test_marker_slot_run(void) {
    primitives();
    engine_path();
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-marker-slot", test_marker_slot_run)
