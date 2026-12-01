/* D4 / T6: atomic btree shard creation.
 *
 * A btree shard is created as a unique temp (`<shard>.new.<pid>.<n>`),
 * fully initialised and fsynced, then published with link()+unlink(). Once
 * that holds, a zero-size or magic-0 shard can only be damage, so readers
 * and writers answer EINVAL (never "absent", never a silent re-init).
 *
 *   1. absent path: a writer creates a fully initialised shard, leaves no
 *      temp behind; a reader on the absent path still reads as absent
 *   2. zero-size and magic-0 shards: writer, reader and the O_DIRECT leaf
 *      scan all fail with EINVAL
 *   3. N threads doing the first create of the same absent shard while a
 *      reader runs: every writer succeeds, the reader never errors, one
 *      file, no leftover temp
 *   4. N threads doing the first writer-acquire of an EXISTING but uncached
 *      shard: no temp creation (fast path), exactly one cache entry
 *   5. bulk-merge into an absent shard still works (private-temp mode)
 *   6. a stale temp planted by a crash is never mistaken for the shard
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "btree.h"
#include "io_direct.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static int od_count_cb(const uint8_t *v, size_t vl, const uint8_t h[16], void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static int dir_entries(const char *dir, const char *needle) {
    DIR *d = opendir(dir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)))
        if (e->d_name[0] != '.' || e->d_name[1]) {
            if (!needle || strstr(e->d_name, needle)) n++;
        }
    closedir(d);
    return n;
}

static void rm_dir(const char *dir) {
    DIR *d = opendir(dir);
    if (d) {
        struct dirent *e;
        while ((e = readdir(d))) {
            if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
            char p[PATH_MAX];
            snprintf(p, sizeof(p), "%s/%s", dir, e->d_name);
            btree_cache_invalidate(p);
            unlink(p);
        }
        closedir(d);
    }
    rmdir(dir);
}

static int test_atomic_create_basic(void) {
    char dir[] = "/tmp/shard-db-btac-basic-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/000.idx", dir);

    /* a reader on an absent shard reads as absent and creates nothing */
    int seen = 0;
    ASSERT_EQ_INT(btree_search(path, "x", 1, count_cb, &seen), 0,
                  "reader on absent shard answers empty");
    ASSERT_TRUE(access(path, F_OK) != 0, "reader did not create the shard");

    uint8_t h[16] = {1};
    ASSERT_EQ_INT(btree_insert(path, "v1", 2, h), 0, "writer creates absent shard");
    struct stat st;
    ASSERT_EQ_INT(stat(path, &st), 0, "shard exists");
    ASSERT_TRUE(st.st_size >= (off_t)bt_page_size * 2, "shard fully sized");
    int fd = open(path, O_RDONLY);
    uint32_t magic = 0;
    ASSERT_TRUE(fd >= 0 && pread(fd, &magic, 4, 0) == 4 && magic != 0,
                "header stamped");
    if (fd >= 0) close(fd);
    ASSERT_EQ_INT(dir_entries(dir, ".new"), 0, "no temp left behind");
    seen = 0;
    ASSERT_EQ_INT(btree_search(path, "v1", 2, count_cb, &seen), 0, "search ok");
    ASSERT_EQ_INT(seen, 1, "entry found");

    /* a stale crash leftover temp is neither the shard nor in the way */
    char stale[PATH_MAX];
    snprintf(stale, sizeof(stale), "%s/001.idx.new.99999.1", dir);
    int sfd = open(stale, O_WRONLY | O_CREAT, 0644);
    if (sfd >= 0) close(sfd);
    char path1[PATH_MAX];
    snprintf(path1, sizeof(path1), "%s/001.idx", dir);
    ASSERT_EQ_INT(btree_insert(path1, "v2", 2, h), 0, "create beside stale temp");
    seen = 0;
    ASSERT_EQ_INT(btree_search(path1, "v2", 2, count_cb, &seen), 0, "search ok");
    ASSERT_EQ_INT(seen, 1, "entry found beside stale temp");

    rm_dir(dir);
    return 0;
}

static int test_atomic_create_damaged_shard(void) {
    char dir[] = "/tmp/shard-db-btac-bad-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    static const char zeros[16384] = {0};
    uint8_t h[16] = {2};

    for (int variant = 0; variant < 2; variant++) {
        char path[PATH_MAX];
        snprintf(path, sizeof(path), "%s/00%d.idx", dir, variant);
        FILE *f = fopen(path, "wb");
        ASSERT_NOT_NULL(f, "plant damaged shard");
        if (variant) fwrite(zeros, 1, sizeof(zeros), f);   /* sized, magic 0 */
        fclose(f);                                           /* else zero-size */
        const char *what = variant ? "magic-0" : "zero-size";
        char msg[160];

        int seen = 0;
        errno = 0;
        int rc = btree_search(path, "k", 1, count_cb, &seen);
        snprintf(msg, sizeof(msg), "%s: reader fails closed (rc=%d errno=%d)",
                 what, rc, errno);
        ASSERT_TRUE(rc == -1 && errno == EINVAL, msg);

        errno = 0;
        rc = btree_insert(path, "k", 1, h);
        snprintf(msg, sizeof(msg), "%s: writer refuses, no silent re-init (rc=%d errno=%d)",
                 what, rc, errno);
        ASSERT_TRUE(rc == -1 && errno == EINVAL, msg);
        struct stat st;
        ASSERT_EQ_INT(stat(path, &st), 0, "damaged shard still there");
        ASSERT_EQ_INT(st.st_size, variant ? (int)sizeof(zeros) : 0,
                      "damaged shard left untouched");

        errno = 0;
        seen = 0;
        rc = btree_leaf_scan_o_direct(path, od_count_cb, &seen);
        snprintf(msg, sizeof(msg), "%s: O_DIRECT leaf scan fails closed (rc=%d)",
                 what, rc);
        ASSERT_TRUE(rc == -EINVAL, msg);
    }
    rm_dir(dir);
    return 0;
}

#define NT 8
typedef struct {
    ShardDb *db;
    const char *path;
    int idx;
    atomic_int *go;
    int rc;
    int err;
} WArg;

static void *writer_thread(void *p) {
    WArg *a = p;
    g_db = a->db;
    while (!atomic_load(a->go)) sched_yield();
    char v[16];
    snprintf(v, sizeof(v), "val%02d", a->idx);
    uint8_t h[16] = {0};
    h[0] = (uint8_t)(a->idx + 1);
    a->rc = btree_insert(a->path, v, strlen(v), h);
    a->err = errno;
    return NULL;
}

typedef struct {
    ShardDb *db;
    const char *path;
    atomic_int *stop;
    int bad;
    int ok;
} RArg;

static void *reader_thread(void *p) {
    RArg *a = p;
    g_db = a->db;
    while (!atomic_load(a->stop)) {
        int n = 0;
        if (btree_search(a->path, "val00", 5, count_cb, &n) != 0) a->bad++;
        else a->ok++;
    }
    return NULL;
}

static int test_atomic_create_concurrent_first(void) {
    char dir[] = "/tmp/shard-db-btac-conc-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/000.idx", dir);

    atomic_int go = 0, stop = 0;
    pthread_t wt[NT], rt;
    WArg wa[NT];
    RArg ra = { .db = g_db, .path = path, .stop = &stop };
    pthread_create(&rt, NULL, reader_thread, &ra);
    for (int i = 0; i < NT; i++) {
        wa[i] = (WArg){ .db = g_db, .path = path, .idx = i, .go = &go };
        pthread_create(&wt[i], NULL, writer_thread, &wa[i]);
    }
    atomic_store(&go, 1);
    for (int i = 0; i < NT; i++) pthread_join(wt[i], NULL);
    atomic_store(&stop, 1);
    pthread_join(rt, NULL);

    for (int i = 0; i < NT; i++) {
        char msg[80];
        snprintf(msg, sizeof(msg), "concurrent creator %d succeeded (errno=%d)",
                 i, wa[i].err);
        ASSERT_EQ_INT(wa[i].rc, 0, msg);
    }
    ASSERT_EQ_INT(ra.bad, 0, "reader never errors while the shard is created");
    int found = 0;
    for (int i = 0; i < NT; i++) {
        char v[16];
        snprintf(v, sizeof(v), "val%02d", i);
        int n = 0;
        ASSERT_EQ_INT(btree_search(path, v, strlen(v), count_cb, &n), 0, "search");
        found += n;
    }
    ASSERT_EQ_INT(found, NT, "every creator's entry landed");
    ASSERT_EQ_INT(dir_entries(dir, ".idx"), 1, "exactly one shard file");
    ASSERT_EQ_INT(dir_entries(dir, ".new"), 0, "no temp left behind");
    rm_dir(dir);
    return 0;
}

static int test_atomic_create_existing_uncached(void) {
    char dir[] = "/tmp/shard-db-btac-unc-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/000.idx", dir);
    uint8_t h[16] = {9};
    ASSERT_EQ_INT(btree_insert(path, "seed", 4, h), 0, "seed the shard");
    btree_cache_invalidate(path);   /* existing on disk, not in the cache */

    int used0 = 0;
    bt_cache_stats(&used0, NULL, NULL);
    int creates0 = btree_test_shard_create_count();

    atomic_int go = 0;
    pthread_t wt[NT];
    WArg wa[NT];
    for (int i = 0; i < NT; i++) {
        wa[i] = (WArg){ .db = g_db, .path = path, .idx = i, .go = &go };
        pthread_create(&wt[i], NULL, writer_thread, &wa[i]);
    }
    atomic_store(&go, 1);
    for (int i = 0; i < NT; i++) pthread_join(wt[i], NULL);
    for (int i = 0; i < NT; i++)
        ASSERT_EQ_INT(wa[i].rc, 0, "serialised writer on existing shard succeeded");

    int used1 = 0;
    bt_cache_stats(&used1, NULL, NULL);
    ASSERT_EQ_INT(used1 - used0, 1, "exactly one cache entry for the path");
    ASSERT_EQ_INT(btree_test_shard_create_count() - creates0, 0,
                  "existing shard: no temp creation or fsync work");
    int n = 0;
    ASSERT_EQ_INT(btree_search(path, "seed", 4, count_cb, &n), 0, "search");
    ASSERT_EQ_INT(n, 1, "seed entry intact");
    rm_dir(dir);
    return 0;
}

static int test_atomic_create_bulk_merge_absent(void) {
    char dir[] = "/tmp/shard-db-btac-bulk-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/000.idx", dir);
    BtEntry entries[3];
    memset(entries, 0, sizeof(entries));
    const char *vals[3] = {"a1", "a2", "a3"};
    for (int i = 0; i < 3; i++) {
        entries[i].value = vals[i];
        entries[i].vlen = strlen(vals[i]);
        entries[i].hash[0] = (uint8_t)(i + 1);
    }
    ASSERT_EQ_INT(btree_bulk_merge(path, entries, 3), 0, "bulk merge into absent shard");
    int n = 0;
    ASSERT_EQ_INT(btree_search(path, "a2", 2, count_cb, &n), 0, "search");
    ASSERT_EQ_INT(n, 1, "merged entry present");
    ASSERT_EQ_INT(dir_entries(dir, ".rebuild-"), 0, "no rebuild temp left");
    ASSERT_EQ_INT(dir_entries(dir, ".new"), 0, "no creation temp left");
    rm_dir(dir);
    return 0;
}

static int test_atomic_create_run(void) {
    if (test_atomic_create_basic()) return 1;
    if (test_atomic_create_damaged_shard()) return 1;
    if (test_atomic_create_concurrent_first()) return 1;
    if (test_atomic_create_existing_uncached()) return 1;
    if (test_atomic_create_bulk_merge_absent()) return 1;
    return 0;
}

TEST_REGISTER("test-btree-atomic-create", test_atomic_create_run)
