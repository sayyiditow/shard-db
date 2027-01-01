/* One cache entry per file, in all four caches.
 *
 * With a linear-probed table, eviction installed the new file in the victim's
 * slot, which need not be on the new path's probe chain: later lookups missed
 * it and opened the file again, giving one file several entries with separate
 * locks. Each case forks a child with 16-entry caches and cycles more files
 * than fit. */
#define _GNU_SOURCE
#include <pthread.h>
#include <signal.h>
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
#include "btree.h"
#include "bitmap.h"

#define NFILES 64
#define CAP 16

typedef enum { C_KF, C_SEG, C_BM, C_BT } Kind;

static char g_dir[256];

static void file_path(char *out, size_t n, Kind k, int i) {
    static const char *const ext[] = { "kf", "dat", "bm", "idx" };
    snprintf(out, n, "%s/f%03d.%s", g_dir, i, ext[k]);
}

static void child_caches(void) {
    parallel_inline_enter();   /* an inherited IO pool has no threads */
    alarm(60);
    slotcask_shutdown();
    bm_cache_shutdown();
    bt_cache_shutdown();
    bm_test_set_cache_cap(CAP);
    slotcask_init(CAP, CAP);
    bm_cache_init(CAP);
    bt_cache_init(CAP);
}

static int count_entries(Kind k, const char *path) {
    int n = 0;
    ShardDb *db = g_db;
    if (k == C_KF) {
        pthread_mutex_lock(&db->kfcache_lock);
        for (int i = 0; i < db->kfcache_slots; i++)
            n += db->kfcache[i].used && !strcmp(db->kfcache[i].path, path);
        pthread_mutex_unlock(&db->kfcache_lock);
    } else if (k == C_SEG) {
        pthread_mutex_lock(&db->segcache_lock);
        for (int i = 0; i < db->segcache_slots; i++)
            n += db->segcache[i].used && !strcmp(db->segcache[i].path, path);
        pthread_mutex_unlock(&db->segcache_lock);
    } else if (k == C_BM) {
        pthread_mutex_lock(&db->bm_cache_lock);
        for (int i = 0; i < db->bm_cache_slots; i++)
            n += db->bm_cache[i].used && !strcmp(db->bm_cache[i].path, path);
        pthread_mutex_unlock(&db->bm_cache_lock);
    } else {
        /* bt_cache* are macros over g_db. */
        pthread_mutex_lock(&bt_cache_lock);
        for (int i = 0; i < bt_cache_slots; i++)
            n += bt_cache[i].used == 1 && !strcmp(bt_cache[i].path, path);
        pthread_mutex_unlock(&bt_cache_lock);
    }
    return n;
}

typedef struct {
    SlotcaskKfHandle kf;
    SlotcaskSegHandle seg;
    BitmapShard *bm;
    BtRangeIter *bt;
    int slot;
} Handle;

static int open_file(Kind k, const char *path, int writer, Handle *h) {
    h->slot = -1;
    if (k == C_KF) {
        if (kfcache_acquire(&h->kf, path, 8, writer) != 0) return -1;
        h->slot = h->kf.slot;
    } else if (k == C_SEG) {
        if (segcache_acquire(&h->seg, path, 1, writer, 1) != 0) return -1;
        h->slot = h->seg.slot;
    } else if (k == C_BM) {
        h->bm = bm_open(path, 64, 1, 1, 2, writer);
        if (!h->bm) return -1;
    } else {
        h->bt = btree_range_iter_open(path, "", 0, 0,
                                      "\xff\xff\xff\xff", 4, 0, 0);
        if (!h->bt) return -1;
    }
    return 0;
}

static void close_file(Kind k, Handle *h) {
    if (k == C_KF) kfcache_release(&h->kf);
    else if (k == C_SEG) segcache_release(&h->seg);
    else if (k == C_BM) bm_close(h->bm);
    else btree_range_iter_close(h->bt);
}

/* Create file i of kind k (keyfile, segment and bitmap opens create). */
static int create_file(Kind k, int i) {
    char p[300];
    file_path(p, sizeof(p), k, i);
    if (k == C_BT) {
        uint8_t hash[16] = { (uint8_t)i, 1 };
        return btree_insert(p, "v1", 2, hash) < 0 ? -1 : 0;
    }
    Handle h;
    if (open_file(k, p, 1, &h) != 0) return -1;
    close_file(k, &h);
    return 0;
}

static int single_entry(Kind k) {
    child_caches();
    if (k == C_BT)
        for (int i = 0; i < NFILES; i++)
            if (create_file(k, i) != 0) return 2;
    int writer = k == C_KF;
    for (int i = 0; i < NFILES; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        Handle a, b;
        if (open_file(k, p, writer, &a) != 0) return 3;
        if (k == C_SEG)
            atomic_store(&g_db->segcache[a.slot].dirty, 1);
        close_file(k, &a);
        if (open_file(k, p, 0, &b) != 0) return 4;
        int dirty_seen = k != C_SEG ||
                         atomic_load(&g_db->segcache[b.slot].dirty) == 1;
        close_file(k, &b);
        int n = count_entries(k, p);
        if (n != 1) {
            fprintf(stderr, "  file %d: %d entries\n", i, n);
            return 5;
        }
        if (k != C_BT && k != C_BM && a.slot != b.slot) return 6;
        if (!dirty_seen) return 7;
    }
    return 0;
}

typedef struct {
    ShardDb *db;
    Kind k;
    const char *path;
    _Atomic int started, done;
} Opener;

static void *writer_thread(void *arg) {
    Opener *o = arg;
    g_db = o->db;
    atomic_store(&o->started, 1);
    if (o->k == C_BT) {
        uint8_t hash[16] = { 200, 2 };
        (void)btree_insert(o->path, "v2", 2, hash);
    } else {
        Handle h;
        if (open_file(o->k, o->path, 1, &h) == 0) close_file(o->k, &h);
    }
    atomic_store(&o->done, 1);
    return NULL;
}

/* 0 when a second thread's write waits for the held handle. */
static int writer_waits(Kind k, const char *path, int hold_writer) {
    Handle held;
    if (open_file(k, path, hold_writer, &held) != 0) return 10;
    Opener o = { .db = g_db, .k = k, .path = path };
    pthread_t t;
    if (pthread_create(&t, NULL, writer_thread, &o) != 0) return 11;
    while (!atomic_load(&o.started)) usleep(1000);
    usleep(200000);
    int early = atomic_load(&o.done);
    close_file(k, &held);
    pthread_join(t, NULL);
    return early ? 12 : 0;
}

static int writer_excludes(Kind k) {
    child_caches();
    if (k == C_BT)
        for (int i = 0; i < 40; i++)
            if (create_file(k, i) != 0) return 2;
    /* Fill the cache, so every later file is installed by eviction. */
    for (int i = 0; i < CAP; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        Handle h;
        if (open_file(k, p, k != C_BT && k != C_SEG, &h) != 0) return 3;
        close_file(k, &h);
    }
    for (int i = CAP; i < 40; i++) {
        char p[300];
        file_path(p, sizeof(p), k, i);
        if (k != C_BT && create_file(k, i) != 0) return 4;
        /* A btree iterator holds the read lock for its whole life. */
        int rc = writer_waits(k, p, k != C_BT);
        if (rc == 0 && k != C_BT) rc = writer_waits(k, p, 0);
        if (rc != 0) {
            fprintf(stderr, "  file %d: rc %d\n", i, rc);
            return rc;
        }
    }
    return 0;
}

static int in_child(int (*fn)(Kind), Kind k) {
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        int rc = fn(k);
        fflush(NULL);
        _exit(rc);
    }
    int st = 0;
    if (waitpid(pid, &st, 0) != pid) return -1;
    return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
}

static void make_dir(const char *tag) {
    snprintf(g_dir, sizeof(g_dir), "/tmp/shard-db-single-%s-%d", tag,
             (int)getpid());
    mkdir(g_dir, 0755);
}

static void remove_dir(void) {
    char cmd[320];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", g_dir);
    if (system(cmd) != 0) fprintf(stderr, "cleanup failed: %s\n", g_dir);
}

static int run_case(int (*fn)(Kind), Kind k, const char *tag,
                    const char *what) {
    int __failed = 0;
    make_dir(tag);
    ASSERT_EQ_INT(in_child(fn, k), 0, what);
    remove_dir();
    return __failed;
}

#define CASE(name, fn, kind, tag, what)                        \
    static int name(void) { return run_case(fn, kind, tag, what); }
CASE(test_single_kf, single_entry, C_KF, "kf", "keyfile: one entry per file")
CASE(test_single_seg, single_entry, C_SEG, "seg", "segment: one entry per file")
CASE(test_single_bm, single_entry, C_BM, "bm", "bitmap: one entry per file")
CASE(test_single_bt, single_entry, C_BT, "bt", "btree: one entry per file")
CASE(test_excl_kf, writer_excludes, C_KF, "xkf", "keyfile: writer waits")
CASE(test_excl_bm, writer_excludes, C_BM, "xbm", "bitmap: writer waits")
CASE(test_excl_bt, writer_excludes, C_BT, "xbt", "btree: writer waits")
TEST_REGISTER("test-cache-single-entry-kf", test_single_kf)
TEST_REGISTER("test-cache-single-entry-seg", test_single_seg)
TEST_REGISTER("test-cache-single-entry-bm", test_single_bm)
TEST_REGISTER("test-cache-single-entry-bt", test_single_bt)
TEST_REGISTER("test-cache-writer-excludes-kf", test_excl_kf)
TEST_REGISTER("test-cache-writer-excludes-bm", test_excl_bm)
TEST_REGISTER("test-cache-writer-excludes-bt", test_excl_bt)

/* Keyfile growth must be visible to a reader that remembers its slot. */
static int growth_child(Kind unused) {
    (void)unused;
    child_caches();
    atomic_store(&g_shard_test_kf_initial_slots, 256);
    for (int obj = 0; obj < 2; obj++) {
        char dir[300];
        snprintf(dir, sizeof(dir), "%s/obj%d", g_dir, obj);
        SlotcaskDb db;
        if (slotcask_open(&db, dir, 16, 1, 128) != 0) return 2;
        /* Other files already fill the keyfile cache. */
        for (int i = 0; i < NFILES; i++)
            if (create_file(C_KF, i) != 0) return 3;
        int seen[16] = { 0 };
        for (int j = 0, left = 16; left > 0 && j < 2000; j++) {
            char key[32];
            int klen = snprintf(key, sizeof(key), "k%d-%d", obj, j);
            uint8_t h[16];
            compute_hash_raw(key, (size_t)klen, h);
            int shard = compute_record_shard(h, 16);
            if (seen[shard]) continue;
            seen[shard] = 1;
            left--;
            void *val = NULL;
            size_t vlen = 0;
            if (slotcask_insert_with_hooks(&db, -1, key, (size_t)klen, "old",
                                           3, NULL, NULL) != 0) return 4;
            if (slotcask_get(&db, key, (size_t)klen, &val, &vlen) != 0) return 5;
            free(val);
            char kf[PATH_MAX];
            slotcask_kf_path(kf, sizeof(kf), db.data_dir, shard);
            SlotcaskKfHandle kh;
            if (kfcache_acquire(&kh, kf, 256, 0) != 0) return 6;
            size_t before = kh.capacity;
            kfcache_release(&kh);
            if (slotcask_pregrow_kf_shard(&db, shard, 200) != 0) return 7;
            if (kfcache_acquire(&kh, kf, 256, 0) != 0) return 8;
            size_t after = kh.capacity;
            kfcache_release(&kh);
            if (after == before) return 9;
            if (slotcask_upsert_with_hooks(&db, -1, key, (size_t)klen, "newer",
                                           5, NULL, NULL) != 0) return 10;
            val = NULL;
            if (slotcask_get(&db, key, (size_t)klen, &val, &vlen) != 0) {
                fprintf(stderr, "  obj %d shard %d: updated key not found\n",
                        obj, shard);
                return 11;
            }
            int ok = vlen == 5 && memcmp(val, "newer", 5) == 0;
            free(val);
            if (!ok) return 12;
        }
        slotcask_close(&db);
    }
    return 0;
}

static int test_growth_readable(void) {
    return run_case(growth_child, C_KF, "grow",
                    "updates after keyfile growth are readable");
}
TEST_REGISTER("test-cache-kf-growth-readable", test_growth_readable)
