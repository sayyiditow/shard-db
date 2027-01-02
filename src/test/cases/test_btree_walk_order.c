/* The ordered walk takes the index files in one order, once each, so a queued
 * writer cannot close a cycle with it. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "btree.h"

#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

static char g_p[PATH_MAX], g_q[PATH_MAX];

static int add_row(const char *path, const char *v) {
    uint8_t h[16] = { (uint8_t)v[0], (uint8_t)v[1], 1 };
    return btree_insert(path, v, 2, h) < 0 ? -1 : 0;
}

static BtOrderedRangeSpec range(const char *path, const char *lo, const char *hi,
                                int file, int tie) {
    return (BtOrderedRangeSpec){ .path = path, .min_val = lo, .min_len = 2,
        .max_val = hi, .max_len = 2, .tie_id = tie, .file_idx = file };
}

typedef struct {
    char rows[32];
    int n, release_at;
} Walk;

static int walk_cb(const char *value, size_t vlen, const uint8_t *hash,
                   BtOrderedWalkHandle *h, void *raw) {
    (void)hash;
    (void)vlen;
    Walk *w = raw;
    if (w->n < 15) {
        memcpy(w->rows + 2 * w->n, value, 2);
        w->n++;
    }
    if (w->n == w->release_at) btree_ordered_walk_release_for_blocking(h);
    return 0;
}

typedef struct {
    ShardDb *db;
    const char *path, *value;
    atomic_int done;
    int rc;
} Job;

static void *walk_job(void *raw) {
    Job *j = raw;
    g_db = j->db;
    BtOrderedRangeSpec r[3] = { range(g_p, "01", "01", 0, 0),
        range(g_q, "02", "05", 1, 1), range(g_p, "03", "04", 0, 2) };
    Walk w = {0};
    j->rc = btree_walk_ordered_ranges(r, 3, 0, walk_cb, &w) == 0 && w.n == 7 ? 0 : 1;
    atomic_store(&j->done, 1);
    return NULL;
}

static void *insert_job(void *raw) {
    Job *j = raw;
    g_db = j->db;
    j->rc = add_row(j->path, j->value);
    atomic_store(&j->done, 1);
    return NULL;
}

static int wait_count(int (*fn)(void), int want) {
    for (int i = 0; i < 3000; i++) {
        if (fn() >= want) return 0;
        usleep(1000);
    }
    return -1;
}

/* Q is held with a writer waiting, so the walk stops there holding P; then a
   writer waits on P. */
static int same_file(void) {
    static atomic_int attempted, acquired, release;
    BtTestHoldRdlockArgs hold = { g_q, g_db, &attempted, &acquired, &release };
    pthread_t th, tq, tw, tp;
    if (pthread_create(&th, NULL, btree_test_hold_rdlock, &hold) != 0) return 2;
    for (int i = 0; i < 3000 && !atomic_load(&acquired); i++) usleep(1000);
    if (!atomic_load(&acquired)) return 3;
    Job wq = { .db = g_db, .path = g_q, .value = "09" };
    Job walk = { .db = g_db };
    Job wp = { .db = g_db, .path = g_p, .value = "09" };
    pthread_create(&tq, NULL, insert_job, &wq);
    if (wait_count(btree_test_writer_pending_count, 1) != 0) return 4;
    pthread_create(&tw, NULL, walk_job, &walk);
    if (wait_count(btree_test_reader_pending_count, 1) != 0) return 5;
    pthread_create(&tp, NULL, insert_job, &wp);
    if (wait_count(btree_test_writer_pending_count, 2) != 0) return 6;
    atomic_store(&release, 1);
    pthread_join(th, NULL);
    pthread_join(tq, NULL);
    pthread_join(tw, NULL);
    pthread_join(tp, NULL);
    return walk.rc ? 7 : (wq.rc || wp.rc) ? 8 : 0;
}

/* The first range of P ends, the walk releases, and P's second range and Q
   reopen: P before Q (the lock-rule check aborts on the other order). */
static int reopen_order(void) {
    BtOrderedRangeSpec r[3] = { range(g_p, "01", "01", 0, 0),
        range(g_q, "02", "05", 1, 1), range(g_p, "03", "04", 0, 2) };
    Walk w = { .release_at = 2 };
    if (btree_walk_ordered_ranges(r, 3, 0, walk_cb, &w) != 0) return 2;
    return w.n == 7 && memcmp(w.rows, "01020303040405", 14) == 0 ? 0 : 3;
}

static int run(int (*fn)(void), const char *what) {
    int __failed = 0;
    char dir[] = "/tmp/shard-db-walk-order-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "temp dir");
    snprintf(g_p, sizeof(g_p), "%s/000.idx", dir);
    snprintf(g_q, sizeof(g_q), "%s/001.idx", dir);
    static const char *const in_p[] = { "01", "03", "04" };
    static const char *const in_q[] = { "02", "03", "04", "05" };
    pid_t pid = fork();
    if (pid == 0) {
        alarm(30);
        bt_cache_shutdown();
        bt_cache_init(16);
        for (int i = 0; i < 3; i++) if (add_row(g_p, in_p[i]) != 0) _exit(20);
        for (int i = 0; i < 4; i++) if (add_row(g_q, in_q[i]) != 0) _exit(21);
        int rc = fn();
        fflush(NULL);
        _exit(rc);
    }
    int st = 0;
    ASSERT_TRUE(pid > 0 && waitpid(pid, &st, 0) == pid, "child ran");
    ASSERT_EQ_INT(WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st), 0, what);
    unlink(g_p);
    unlink(g_q);
    rmdir(dir);
    return __failed;
}

static int t_same_file(void) { return run(same_file, "no deadlock on a repeated file"); }
static int t_reopen_order(void) { return run(reopen_order, "reopened in file order"); }
TEST_REGISTER("test-btree-ordered-walk-same-file", t_same_file)
TEST_REGISTER("test-btree-ordered-walk-reopen-order", t_reopen_order)
