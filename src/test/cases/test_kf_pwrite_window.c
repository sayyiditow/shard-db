/* src/test/cases/test_kf_pwrite_window.c
 * Window-commit keyfile stores go through pwrite (not the mapping). Verifies,
 * against an independent pread of the .kf files, that insert/update/delete leave
 * exactly the entries and header counters the operations imply, and that a
 * failed pwrite is surfaced by the kf sync and converged by forward replay.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"

#include <fcntl.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define NSHARDS 4
#define NKEYS 300

/* Count live/tombstone entries and header counters straight from the files. */
static void scan_kf(const char *data_dir, long *live, long *tomb,
                    uint64_t *htotal, uint64_t *hdeleted) {
    *live = *tomb = 0; *htotal = *hdeleted = 0;
    for (int s = 0; s < NSHARDS; s++) {
        char path[PATH_MAX];
        snprintf(path, sizeof path, "%s/data/kf/%03d.kf", data_dir, s);
        int fd = open(path, O_RDONLY);
        if (fd < 0) continue;
        off_t sz = lseek(fd, 0, SEEK_END);
        uint8_t hdr[SLOTCASK_KF_HDR_SIZE];
        if (pread(fd, hdr, sizeof hdr, 0) == (ssize_t)sizeof hdr) {
            uint64_t t, d;
            memcpy(&t, hdr + 8, 8); memcpy(&d, hdr + 16, 8);
            *htotal += t; *hdeleted += d;
        }
        for (off_t off = SLOTCASK_KF_HDR_SIZE; off + (off_t)sizeof(SlotcaskKfEntry) <= sz;
             off += (off_t)sizeof(SlotcaskKfEntry)) {
            SlotcaskKfEntry e;
            if (pread(fd, &e, sizeof e, off) != (ssize_t)sizeof e) break;
            if (e.flag == 1) (*live)++;
            else if (e.flag == 2) (*tomb)++;
        }
        close(fd);
    }
}

static int get_eq(SlotcaskDb *db, const char *k, const char *want) {
    void *v = NULL; size_t n = 0;
    int rc = slotcask_get(db, k, strlen(k), &v, &n);
    int ok = rc == 0 && n == strlen(want) && memcmp(v, want, n) == 0;
    free(v);
    return ok;
}

static int test_kf_pwrite_window_run(void) {
    char dir[] = "/tmp/shard-db-kfpw-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "scratch dir");
    char data[PATH_MAX];
    snprintf(data, sizeof data, "%s/obj", dir);

    slotcask_shutdown();
    slotcask_init(16, 16);
    SlotcaskDb db;
    ASSERT_EQ_INT(slotcask_open(&db, data, NSHARDS, 1, 256), 0, "open");

    char k[32], v[32];
    int bad = 0;
    for (int i = 0; i < NKEYS; i++) {
        snprintf(k, sizeof k, "key%05d", i); snprintf(v, sizeof v, "v1-%d", i);
        if (slotcask_insert_with_hooks(&db, 0, k, strlen(k), v, strlen(v), NULL, NULL) != 0) bad++;
    }
    ASSERT_EQ_INT(bad, 0, "inserts succeed");
    for (int i = 0; i < NKEYS; i += 3) {
        snprintf(k, sizeof k, "key%05d", i); snprintf(v, sizeof v, "v2-%d", i);
        if (slotcask_upsert_with_hooks(&db, 0, k, strlen(k), v, strlen(v), NULL, NULL) != 0) bad++;
    }
    ASSERT_EQ_INT(bad, 0, "updates succeed");
    int ndel = 0;
    for (int i = 1; i < NKEYS; i += 6) {
        snprintf(k, sizeof k, "key%05d", i);
        if (slotcask_delete_with_hooks(&db, k, strlen(k), NULL, NULL) != 0) bad++;
        ndel++;
    }
    ASSERT_EQ_INT(bad, 0, "deletes succeed");

    int wrong = 0;
    for (int i = 0; i < NKEYS; i++) {
        snprintf(k, sizeof k, "key%05d", i);
        int deleted = (i % 6) == 1;
        if (deleted) { if (slotcask_exists(&db, k, strlen(k)) != 0) wrong++; continue; }
        snprintf(v, sizeof v, (i % 3) == 0 ? "v2-%d" : "v1-%d", i);
        if (!get_eq(&db, k, v)) wrong++;
    }
    ASSERT_EQ_INT(wrong, 0, "every key reads its latest value (or is gone)");

    long live, tomb; uint64_t ht, hd;
    scan_kf(data, &live, &tomb, &ht, &hd);
    ASSERT_EQ_INT((int)live, NKEYS - ndel, "kf file holds the expected live entries");
    ASSERT_EQ_INT((int)tomb, ndel, "kf file holds the expected tombstones");
    ASSERT_EQ_INT((int)hd, ndel, "header deleted counter matches");
    ASSERT_EQ_INT((int)(ht - hd), NKEYS - ndel, "header live count (total - deleted) matches");

    /* A failed pwrite is reported by the kf sync; forward replay then redoes it. */
    int before = slotcask_test_kf_pwrite_surfaced();
    slotcask_test_kf_pwrite_fail_next(EIO);
    int irc = slotcask_insert_with_hooks(&db, 0, "failkey", 7, "fv", 2, NULL, NULL);
    slotcask_test_kf_pwrite_fail_next(0);
    ASSERT_EQ_INT(slotcask_test_kf_pwrite_surfaced() - before, 1,
                  "the failed kf pwrite was surfaced by the kf sync");
    ASSERT_TRUE(irc == 0 || irc == -2, "insert converged or left a retained marker");
    ASSERT_TRUE(get_eq(&db, "failkey", "fv") || irc == -2,
                "the faulted record reads back after replay (or marker owns it)");

    slotcask_close(&db);
    slotcask_shutdown();
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) { /* best effort */ }
    return 0;
}

TEST_REGISTER("test-kf-pwrite-window", test_kf_pwrite_window_run)
