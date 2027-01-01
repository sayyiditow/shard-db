/* A failed keyfile or segment sync stays failed.
 *
 * Linux reports a writeback error once per open file, so a later sync of the
 * same cached file can succeed although pages were lost. The entry keeps the
 * failure: no later sync succeeds, it is not evicted, and writes that would
 * depend on it are refused. Each case forks a child with 16-entry caches. */
#define _GNU_SOURCE
#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "shard_db_internal.h"
#include "shard_test_ctl.h"
#include "slotcask.h"

#define CAP 16
#define SPLITS 4

#define CHECK(c, code)                                                   \
    do {                                                                 \
        if (!(c)) {                                                      \
            fprintf(stderr, "  check failed line %d: %s (errno %d)\n",   \
                    __LINE__, #c, errno);                                \
            return code;                                                 \
        }                                                                \
    } while (0)

static char g_root[256], g_obj[300];
static SlotcaskDb g_sc;

static int child_setup(void) {
    parallel_inline_enter();
    alarm(60);
    slotcask_shutdown();
    slotcask_init(CAP, CAP);
    durability_test_sync_reset();
    return slotcask_open(&g_sc, g_obj, SPLITS, 1, 256);
}

static int key_shard(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, SPLITS);
}

/* The n-th key "<tag><i>" that routes to `shard`. */
static const char *key_on(const char *tag, int shard, int n) {
    static char buf[8][32];
    static int turn;
    char *k = buf[turn = (turn + 1) % 8];
    for (int i = 0, seen = 0;; i++) {
        snprintf(k, 32, "%s%d", tag, i);
        if (key_shard(k) == shard && seen++ == n) return k;
    }
}

static int put(const char *key, const char *val) {
    return slotcask_upsert_with_hooks(&g_sc, -1, key, strlen(key), val,
                                      strlen(val), NULL, NULL);
}
static int add(const char *key, const char *val) {
    return slotcask_insert_with_hooks(&g_sc, -1, key, strlen(key), val,
                                      strlen(val), NULL, NULL);
}
static int del(const char *key) {
    return slotcask_delete_with_hooks(&g_sc, key, strlen(key), NULL, NULL);
}
static int has(const char *key, const char *val) {
    void *v = NULL;
    size_t n = 0;
    if (slotcask_get(&g_sc, key, strlen(key), &v, &n) != 0) return 0;
    int ok = n == strlen(val) && memcmp(v, val, n) == 0;
    free(v);
    return ok;
}

static void seg_file(char *out, size_t n, int fid) {
    snprintf(out, n, "%s/data/streams/000/%06d.dat", g_obj, fid);
}

static int cached(int seg, const char *path) {
    int n = 0;
    if (seg) {
        pthread_mutex_lock(&g_db->segcache_lock);
        for (int i = 0; i < g_db->segcache_slots; i++)
            n += g_db->segcache[i].used && !strcmp(g_db->segcache[i].path, path);
        pthread_mutex_unlock(&g_db->segcache_lock);
    } else {
        pthread_mutex_lock(&g_db->kfcache_lock);
        for (int i = 0; i < g_db->kfcache_slots; i++)
            n += g_db->kfcache[i].used && !strcmp(g_db->kfcache[i].path, path);
        pthread_mutex_unlock(&g_db->kfcache_lock);
    }
    return n;
}

/* Leave `path` cached and dirty, fail the save an eviction makes, and push
   enough other files through the cache to evict it. */
static int fail_eviction_save(int seg, const char *path) {
    if (seg) {
        SlotcaskSegHandle h;
        CHECK(segcache_acquire(&h, path, 0, 0, 1) == 0, 30);
        atomic_store(&g_db->segcache[h.slot].dirty, 1);
        segcache_release(&h);
    } else {
        SlotcaskKfHandle h;
        CHECK(kfcache_acquire(&h, path, 8, 1) == 0, 31);
        atomic_store(&g_db->kfcache[h.slot].dirty, 1);
        kfcache_release(&h);
    }
    int before = durability_test_sync_failed_count();
    durability_test_sync_fail(seg ? DUR_SYNC_SEG : DUR_SYNC_KF, path, 1, EIO);
    for (int i = 0; i < 48; i++) {
        char p[360];
        snprintf(p, sizeof(p), "%s/other%02d", g_root, i);
        if (seg) {
            SlotcaskSegHandle h;
            CHECK(segcache_acquire(&h, p, 1, 0, 1) == 0, 32);
            segcache_release(&h);
        } else {
            SlotcaskKfHandle h;
            CHECK(kfcache_acquire(&h, p, 8, 1) == 0, 33);
            kfcache_release(&h);
        }
    }
    CHECK(durability_test_sync_failed_count() == before + 1, 34);
    CHECK(cached(seg, path) == 1, 35);
    return 0;
}

static int seg_evict_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    char seg[360];
    seg_file(seg, sizeof(seg), 0);
    int rc = fail_eviction_save(1, seg);
    if (rc) return rc;
    CHECK(add("second", "v") != 0, 4);
    CHECK(!has("second", "v"), 5);
    CHECK(has("first", "v"), 6);
    return 0;
}

/* A flagged keyfile: insert, update and delete fail and leave no marker. */
static int kf_evict_child(void) {
    CHECK(child_setup() == 0, 2);
    const char *old = key_on("a", 1, 0);
    CHECK(add(old, "v") == 0, 3);
    char kf[360];
    slotcask_kf_path(kf, sizeof(kf), g_obj, 1);
    int rc = fail_eviction_save(0, kf);
    if (rc) return rc;
    errno = 0;
    CHECK(add(key_on("b", 1, 0), "v") != 0 && errno == EIO, 4);
    errno = 0;
    CHECK(put(old, "new") != 0 && errno == EIO, 5);
    errno = 0;
    CHECK(del(old) != 0 && errno == EIO, 6);
    CHECK(object_has_pending_markers(g_obj) == 0, 7);
    CHECK(has(old, "v"), 8);
    CHECK(add(key_on("c", 2, 0), "v") == 0, 9);
    CHECK(slotcask_sync_all_kf(&g_sc) != 0, 10);
    return 0;
}

static int growth_child(void) {
    atomic_store(&g_shard_test_kf_initial_slots, 256);
    CHECK(child_setup() == 0, 2);
    CHECK(add(key_on("a", 1, 0), "v") == 0, 3);
    char kf[360];
    slotcask_kf_path(kf, sizeof(kf), g_obj, 1);
    int rc = fail_eviction_save(0, kf);
    if (rc) return rc;
    /* Pre-growth is best effort: it returns 0 but must leave the file. */
    (void)slotcask_pregrow_kf_shard(&g_sc, 1, 200);
    SlotcaskKfHandle h;
    CHECK(kfcache_acquire(&h, kf, 256, 0) == 0, 5);
    size_t cap = h.capacity;
    kfcache_release(&h);
    CHECK(cap == 256, 6);
    return 0;
}

typedef struct {
    ShardDb *db;
    const char *key;
    int rc;
} Put;

static void *put_thread(void *arg) {
    Put *p = arg;
    g_db = p->db;
    parallel_inline_enter();
    p->rc = add(p->key, "v");
    return NULL;
}

/* Two writes whose records share a segment: when one sync of it fails,
   neither may be acknowledged from a later sync. */
static int concurrent_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    durability_test_sync_fail(DUR_SYNC_SEG, "000000.dat", 1, EIO);
    Put a = { g_db, key_on("a", 1, 0), 0 }, b = { g_db, key_on("b", 2, 0), 0 };
    pthread_t ta, tb;
    CHECK(pthread_create(&ta, NULL, put_thread, &a) == 0, 4);
    usleep(50000);   /* the injected failure holds the sync claim */
    CHECK(pthread_create(&tb, NULL, put_thread, &b) == 0, 5);
    pthread_join(ta, NULL);
    pthread_join(tb, NULL);
    CHECK(durability_test_sync_failed_count() == 1, 6);
    CHECK(a.rc != 0 && b.rc != 0, 7);
    return 0;
}

static int commit_child(void) {
    CHECK(child_setup() == 0, 2);
    const char *old = key_on("a", 1, 0), *k = key_on("b", 1, 0);
    CHECK(add(old, "v") == 0, 3);
    char kf[360];
    slotcask_kf_path(kf, sizeof(kf), g_obj, 1);
    durability_test_sync_fail(DUR_SYNC_KF, kf, 1, EIO);
    errno = 0;
    CHECK(add(k, "new") != 0 && errno == EINPROGRESS, 4);
    CHECK(durability_test_sync_failed_count() == 1, 5);
    CHECK(object_has_pending_markers(g_obj) == 1, 6);
    CHECK(add(key_on("c", 1, 0), "v") != 0, 7);
    CHECK(has(old, "v"), 8);
    CHECK(shard_db_mark_clean_if_safe(g_root) != 0, 9);
    slotcask_close(&g_sc);
    slotcask_shutdown();
    slotcask_test_sync_failed_reset();   /* stands for the reboot and restart */
    slotcask_init(CAP, CAP);
    CHECK(slotcask_open(&g_sc, g_obj, SPLITS, 1, 256) == 0, 10);
    CHECK(add(key_on("c", 1, 0), "v") == 0, 11);
    CHECK(object_has_pending_markers(g_obj) == 0, 12);
    CHECK(has(k, "new"), 13);
    return 0;
}

/* Keys whose current copy is in a segment with a failed save. */
static int old_segment_child(void) {
    slotcask_test_set_seg_max_bytes(64 * 1024);
    CHECK(child_setup() == 0, 2);
    const char *k = key_on("old", 1, 0), *k2 = key_on("old", 1, 1);
    CHECK(add(k, "v") == 0 && add(k2, "v") == 0, 3);
    char seg0[360], seg1[360], val[150];
    seg_file(seg0, sizeof(seg0), 0);
    seg_file(seg1, sizeof(seg1), 1);
    memset(val, 'x', sizeof(val) - 1);
    val[sizeof(val) - 1] = '\0';
    struct stat st;
    for (int i = 0; i < 2000 && stat(seg1, &st) != 0; i++) {
        char key[32];
        snprintf(key, sizeof(key), "fill%d", i);
        CHECK(add(key, val) == 0, 4);
    }
    CHECK(stat(seg1, &st) == 0, 5);
    int rc = fail_eviction_save(1, seg0);
    if (rc) return rc;

    errno = 0;
    CHECK(put(k, "new") != 0 && errno == EIO, 6);
    errno = 0;
    CHECK(del(k) != 0 && errno == EIO, 7);
    CHECK(object_has_pending_markers(g_obj) == 0, 8);
    CHECK(has(k, "v"), 9);
    CHECK(add(k, "new") == -2, 10);   /* if_not_exists: still "exists" */

    const char *fresh = key_on("new", 1, 0);
    SlotcaskBulkRec r[2] = {{0}};
    r[0].key = k;     r[0].klen = strlen(k);     r[0].value = "up"; r[0].vlen = 2;
    r[1].key = fresh; r[1].klen = strlen(fresh); r[1].value = "up"; r[1].vlen = 2;
    SlotcaskBulkOpts bo = {0};
    CHECK(slotcask_bulk_upsert_in_kfshard(&g_sc, 1, r, 2, &bo) == 0, 11);
    CHECK(r[0].status == -1 && r[1].status == 0, 12);

    SlotcaskBulkRec n[1] = {{0}};
    n[0].key = k; n[0].klen = strlen(k); n[0].value = "up"; n[0].vlen = 2;
    bo.if_not_exists = 1;
    CHECK(slotcask_bulk_upsert_in_kfshard(&g_sc, 1, n, 1, &bo) == 0, 13);
    CHECK(n[0].status == -2, 14);

    SlotcaskBulkRec d[2] = {{0}};
    d[0].key = k2;    d[0].klen = strlen(k2);
    d[1].key = fresh; d[1].klen = strlen(fresh);
    SlotcaskBulkDeleteOpts dopt = {0};
    CHECK(slotcask_bulk_delete_in_kfshard(&g_sc, 1, d, 2, &dopt) == 0, 15);
    CHECK(d[0].status == -1 && d[1].status == 0, 16);

    CHECK(object_has_pending_markers(g_obj) == 0, 17);
    CHECK(has(k, "v") && has(k2, "v"), 18);
    CHECK(add(key_on("later", 1, 0), "v") == 0, 19);
    return 0;
}

/* Dropping the cached entries must not forget the failure: rebuilds refuse
   the object, and a reopened file is still refused. */
static int rebuild_child(void) {
    CHECK(child_setup() == 0, 2);
    const char *old = key_on("a", 1, 0);
    CHECK(add(old, "v") == 0, 3);
    char kf[360];
    slotcask_kf_path(kf, sizeof(kf), g_obj, 1);
    int rc = fail_eviction_save(0, kf);
    if (rc) return rc;
    errno = 0;
    CHECK(rebuild_txn_begin(g_root, "obj", SPLITS, 1, 1) == NULL &&
          errno == EIO, 4);
    slotcask_close(&g_sc);
    slotcask_shutdown();
    slotcask_init(CAP, CAP);
    CHECK(slotcask_open(&g_sc, g_obj, SPLITS, 1, 256) == 0, 5);
    errno = 0;
    CHECK(add(key_on("b", 1, 0), "v") != 0 && errno == EIO, 6);
    CHECK(has(old, "v"), 7);
    CHECK(shard_db_mark_clean_if_safe(g_root) != 0, 8);
    return 0;
}

/* Another path records the failure while the file is cached. */
static int recorded_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    char seg[360];
    seg_file(seg, sizeof(seg), 0);
    CHECK(cached(1, seg) == 1, 4);
    CHECK(slotcask_test_record_sync_failed(seg) == 0, 5);
    CHECK(add("second", "v") != 0, 6);
    return 0;
}

/* A sync with no cache entry: a failure is remembered, and a later success
   on the same file is not believed. */
static int uncached_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    char seg[360], data[320];
    seg_file(seg, sizeof(seg), 0);
    snprintf(data, sizeof(data), "%s/data", g_obj);
    CHECK(slotcask_test_uncached_sync_end(seg, 0) == 0, 4);
    CHECK(slotcask_test_uncached_sync_end(seg, -1) == -1, 5);
    CHECK(slotcask_sync_failed_under(data) == 1, 6);
    CHECK(slotcask_test_uncached_sync_end(seg, 0) == -1, 7);
    return 0;
}

/* The failed file is in the new tree of a rebuild: no commit. A healthy file
   later at the same path is not refused. */
static int commit_refused_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    char fields[360], seg[360];
    snprintf(fields, sizeof(fields), "%s/fields.conf", g_obj);
    FILE *f = fopen(fields, "w");
    CHECK(f && fputs("v:varchar:8\n", f) >= 0 && fclose(f) == 0, 4);
    slotcask_close(&g_sc);
    slotcask_shutdown();
    slotcask_init(CAP, CAP);
    RebuildTxn *txn = rebuild_txn_begin(g_root, "obj", SPLITS, 1, 1);
    CHECK(txn != NULL, 5);
    char data[320], streams[340], dir[360];
    snprintf(data, sizeof(data), "%s/data", g_obj);
    snprintf(streams, sizeof(streams), "%s/streams", data);
    snprintf(dir, sizeof(dir), "%s/000", streams);
    seg_file(seg, sizeof(seg), 0);
    mkdir(data, 0755);
    mkdir(streams, 0755);
    mkdir(dir, 0755);
    FILE *n = fopen(seg, "w");
    CHECK(n && fclose(n) == 0, 6);
    CHECK(slotcask_test_record_sync_failed(seg) == 0, 7);
    CHECK(rebuild_txn_commit(txn) != 0, 8);
    /* Replaced by a healthy file: the path no longer counts. */
    char next[380];
    snprintf(next, sizeof(next), "%s.new", seg);
    FILE *r = fopen(next, "w");
    CHECK(r && fclose(r) == 0 && rename(next, seg) == 0, 9);
    CHECK(slotcask_sync_failed_under(data) == 0, 10);
    return 0;
}

/* Recorded while a rebuild had the tree staged, then renamed back. */
static int staged_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    slotcask_close(&g_sc);
    slotcask_shutdown();
    slotcask_init(CAP, CAP);
    char data[320], held[360], staged[380], seg[460];
    snprintf(data, sizeof(data), "%s/data", g_obj);
    snprintf(held, sizeof(held), "%s/.rebuild_txn.active", g_obj);
    snprintf(staged, sizeof(staged), "%s/data", held);
    mkdir(held, 0755);
    CHECK(rename(data, staged) == 0, 4);
    snprintf(seg, sizeof(seg), "%s/streams/000/000000.dat", staged);
    CHECK(slotcask_test_record_sync_failed(seg) == 0, 5);
    CHECK(rename(staged, data) == 0, 6);
    CHECK(slotcask_sync_failed_under(data) == 1, 7);
    return 0;
}

static int restore_child(void) {
    CHECK(child_setup() == 0, 2);
    CHECK(add("first", "v") == 0, 3);
    char path[360], seg[360], out[512] = {0};
    snprintf(path, sizeof(path), "%s/backup", g_obj);
    mkdir(path, 0755);
    snprintf(path, sizeof(path), "%s/backup/b1", g_obj);
    mkdir(path, 0755);
    seg_file(seg, sizeof(seg), 0);
    CHECK(slotcask_test_record_sync_failed(seg) == 0, 4);
    FILE *reply = tmpfile();
    CHECK(reply != NULL, 5);
    g_out = reply;
    int rc = cmd_restore(g_root, "obj", "b1", 0);
    g_out = NULL;
    rewind(reply);
    size_t got = fread(out, 1, sizeof(out) - 1, reply);
    fclose(reply);
    CHECK(rc != 0 && got > 0 && strstr(out, "earlier disk sync"), 6);
    return 0;
}

static int run_child(int (*fn)(void), const char *tag) {
    snprintf(g_root, sizeof(g_root), "/tmp/shard-db-syncfail-%s-%d", tag,
             (int)getpid());
    snprintf(g_obj, sizeof(g_obj), "%s/obj", g_root);
    mkdir(g_root, 0755);
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        int rc = fn();
        fflush(NULL);
        _exit(rc);
    }
    int st = 0;
    int rc = waitpid(pid, &st, 0) != pid ? -1
             : WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
    char cmd[320];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", g_root);
    if (system(cmd) != 0) fprintf(stderr, "cleanup failed: %s\n", g_root);
    return rc;
}

#define CASE(name, fn, tag, what)                          \
    static int name(void) {                                \
        int __failed = 0;                                  \
        ASSERT_EQ_INT(run_child(fn, tag), 0, what);        \
        return __failed;                                   \
    }
CASE(t_seg, seg_evict_child, "seg", "a failed segment save refuses writes")
CASE(t_kf, kf_evict_child, "kf", "a flagged keyfile refuses writes, no marker")
CASE(t_conc, concurrent_child, "conc", "no sync succeeds after a failed one")
CASE(t_commit, commit_child, "commit", "failed commit sync keeps the marker")
CASE(t_grow, growth_child, "grow", "a flagged keyfile is not grown")
CASE(t_old, old_segment_child, "old", "records in a failed segment are refused")
CASE(t_rebuild, rebuild_child, "rebuild", "a reopened failed file stays refused")
CASE(t_rec, recorded_child, "rec", "a cached entry honours a recorded failure")
CASE(t_uncached, uncached_child, "uncached", "an uncached sync failure sticks")
CASE(t_nocommit, commit_refused_child, "nocommit", "a failed new tree is not committed")
CASE(t_restore, restore_child, "restore", "restore refuses a failed file")
CASE(t_staged, staged_child, "staged", "a failed file counts after rollback")
TEST_REGISTER("test-sync-failed-seg-evict", t_seg)
TEST_REGISTER("test-sync-failed-kf-evict", t_kf)
TEST_REGISTER("test-sync-failed-concurrent", t_conc)
TEST_REGISTER("test-sync-failed-commit", t_commit)
TEST_REGISTER("test-sync-failed-growth-refused", t_grow)
TEST_REGISTER("test-sync-failed-old-segment", t_old)
TEST_REGISTER("test-sync-failed-rebuild", t_rebuild)
TEST_REGISTER("test-sync-failed-recorded", t_rec)
TEST_REGISTER("test-sync-failed-uncached", t_uncached)
TEST_REGISTER("test-sync-failed-commit-refused", t_nocommit)
TEST_REGISTER("test-sync-failed-restore", t_restore)
TEST_REGISTER("test-sync-failed-staged", t_staged)
