/* test_full_disk.c — a full disk must end in an error, never in SIGBUS: index
 * space is reserved before a tree is modified, and a failed reservation leaves
 * the tree untouched. */

#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include "bappend.h"
#include "slotcask.h"
#include "types.h"
#include "shard_test_ctl.h"
#include <stdarg.h>
#include "btree.h"
#include "bitmap.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define FD_STEP ((size_t)64 * 1024)

/* 1 when fallocate shows up in st_blocks, so the block counts mean something. */
static int fd_blocks_visible(const char *dir) {
#ifdef __linux__
    char p[600];
    snprintf(p, sizeof p, "%s/probe", dir);
    int fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return 0;
    struct stat st;
    int ok = fallocate(fd, 0, 0, 1 << 20) == 0 && fstat(fd, &st) == 0 &&
             (size_t)st.st_blocks * 512 >= (1 << 20);
    close(fd);
    unlink(p);
    return ok;
#else
    (void)dir;
    return 0;
#endif
}

static void fd_key(int i, char *v, size_t cap, uint8_t h[16]) {
    snprintf(v, cap, "value-%08d", i);
    memset(h, 0, 16);
    memcpy(h, &i, sizeof i);
    h[15] = 0x5A;
}

/* Header fields are the first u32s: magic, root_page, page_count. */
static size_t fd_page_count(const char *path) {
    uint32_t h[3] = {0};
    int fd = open(path, O_RDONLY);
    if (fd < 0) return 0;
    if (pread(fd, h, sizeof h, 0) != (ssize_t)sizeof h) h[2] = 0;
    close(fd);
    return h[2];
}

static size_t fd_allocated(const char *path) {
    struct stat st;
    return stat(path, &st) == 0 ? (size_t)st.st_blocks * 512 : 0;
}

/* Open descriptors pointing at a deleted file under `dir`. */
static int fd_deleted_open(const char *dir) {
    int n = 0;
    DIR *d = opendir("/proc/self/fd");
    if (!d) return 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        char link[600], to[600];
        snprintf(link, sizeof link, "/proc/self/fd/%s", e->d_name);
        ssize_t l = readlink(link, to, sizeof to - 1);
        if (l <= 0) continue;
        to[l] = '\0';
        if (strncmp(to, dir, strlen(dir)) == 0 && strstr(to, " (deleted)")) n++;
    }
    closedir(d);
    return n;
}

static int fd_temp_files(const char *dir) {
    int n = 0;
    DIR *d = opendir(dir);
    if (!d) return -1;
    struct dirent *e;
    while ((e = readdir(d)))
        if (strstr(e->d_name, ".rebuild-") || strstr(e->d_name, ".new.")) n++;
    closedir(d);
    return n;
}

static int test_btree_growth_reserved(void) {
    char dir[] = "/tmp/shard-db-fulldisk-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir) != NULL, "mkdtemp(dir) != NULL");
    if (!fd_blocks_visible(dir)) {
        printf("  SKIP: fallocate does not show in st_blocks here\n");
        test_rm_rf(dir);
        return 0;
    }
    int saved_ps = bt_page_size;
    for (int big = 0; big < 2; big++) {
        bt_page_size = big ? 16384 : 4096;
        char path[600], v[64];
        uint8_t h[16];
        snprintf(path, sizeof path, "%s/%d.idx", dir, big);
        fd_key(0, v, sizeof v, h);
        ASSERT_EQ_INT(btree_insert(path, v, strlen(v), h), 0, "btree_insert(path, v, strlen(v), h), 0");

        /* n=2 stays inside the file, n=600 makes it grow. */
        uint32_t wants[] = {2, 600};
        for (int w = 0; w < 2; w++) {
            size_t target = 0;
            ASSERT_EQ_INT(btree_test_reserve_pages(path, wants[w], &target), 0, "btree_test_reserve_pages(path, wants[w], &target), 0");
            ASSERT_TRUE(fd_allocated(path) >= target, "fd_allocated(path) >= target");
        }

        /* Fresh file again: many inserts, reservation driven by the writer. */
        snprintf(path, sizeof path, "%s/%d-many.idx", dir, big);
        for (int i = 0; i < 20000; i++) {
            fd_key(i, v, sizeof v, h);
            ASSERT_EQ_INT(btree_insert(path, v, strlen(v), h), 0, "btree_insert(path, v, strlen(v), h), 0");
        }
        size_t used = fd_page_count(path) * (size_t)bt_page_size;
        size_t want = (used + FD_STEP - 1) / FD_STEP * FD_STEP;
        struct stat st;
        ASSERT_EQ_INT(stat(path, &st), 0, "stat(path, &st), 0");
        if (want > (size_t)st.st_size) want = (size_t)st.st_size;
        ASSERT_TRUE(fd_allocated(path) >= want, "fd_allocated(path) >= want");
        btree_cache_invalidate(path);
    }
    bt_page_size = saved_ps;
    test_rm_rf(dir);
    return 0;
}
TEST_REGISTER("test-btree-growth-reserved", test_btree_growth_reserved);

static int fd_count_cb(const char *v, size_t vl, const uint8_t *h, void *ctx) {
    (void)v; (void)vl; (void)h;
    (*(int *)ctx)++;
    return 0;
}

static int fd_count(const char *path) {
    int n = 0;
    btree_range_ex(path, "", 0, 0, "\xff\xff\xff\xff", 4, 0, fd_count_cb, &n);
    return n;
}

static int fd_clean(const char *path) {
    bt_verify_result res = BT_VERIFY_DAMAGED;
    BtVerifyReport rep;
    return btree_verify_file(path, 0, &res, &rep) == 0 && res == BT_VERIFY_OK;
}

/* One writer: 0 = single insert, 1 = batch, 2 = bulk build, 3 = stream. */
static int fd_write(int kind, const char *path, int from, int n) {
    char (*v)[64] = malloc((size_t)n * sizeof *v);
    uint8_t (*h)[16] = malloc((size_t)n * sizeof *h);
    BtEntry *e = calloc((size_t)n, sizeof *e);
    if (!v || !h || !e) { free(v); free(h); free(e); return -2; }
    for (int i = 0; i < n; i++) {
        fd_key(from + i, v[i], sizeof v[i], h[i]);
        e[i].value = v[i];
        e[i].vlen = strlen(v[i]);
        memcpy(e[i].hash, h[i], 16);
    }
    int rc = 0;
    if (kind == 0) {
        for (int i = 0; i < n && rc == 0; i++)
            rc = btree_insert(path, v[i], e[i].vlen, h[i]);
    } else if (kind == 1) {
        rc = btree_insert_batch(path, e, (size_t)n);
    } else if (kind == 2) {
        rc = btree_bulk_build(path, e, (size_t)n);
    } else {
        BtStreamBuilder *b = bt_stream_build_open(path);
        if (!b) rc = -1;
        else {
            for (int i = 0; i < n && rc == 0; i++)
                rc = bt_stream_build_add(b, v[i], e[i].vlen, h[i]);
            if (bt_stream_build_finish(b) != BT_PUBLISH_OK) rc = -1;
        }
    }
    int saved = errno;
    free(v); free(h); free(e);
    errno = saved;
    return rc;
}

static int test_btree_reserve_failure(void) {
    static const char *names[] = {"single", "batch", "bulk", "stream"};
    char dir[] = "/tmp/shard-db-fulldisk-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir) != NULL, "mkdtemp(dir) != NULL");
    for (int kind = 0; kind < 4; kind++) {
        /* after = how many reservations succeed first: 0 fails at once, 3
           fails part way through the work. */
        for (int after = 0; after <= 3; after += 3) {
            char path[600];
            snprintf(path, sizeof path, "%s/%s-%d.idx", dir, names[kind], after);
            ASSERT_EQ_INT(fd_write(1, path, 0, 3000), 0, "fd_write(1, path, 0, 3000), 0");
            btree_cache_invalidate(path);
            int before = fd_count(path);
            ASSERT_EQ_INT(before, 3000, "before, 3000");
            btree_cache_invalidate(path);

            btree_test_fail_reserve(after);
            errno = 0;
            int rc = fd_write(kind, path, 100000, 30000);
            int err = errno;
            btree_test_fail_reserve(-1);

            ASSERT_EQ_INT(rc, -1, "rc, -1");
            ASSERT_EQ_INT(err, ENOSPC, "err, ENOSPC");
            ASSERT_TRUE(fd_clean(path), "fd_clean(path)");
            /* Single inserts keep what succeeded; the others change nothing
               before their first successful reservation. */
            if (kind >= 2 || after == 0) ASSERT_EQ_INT(fd_count(path), before, "fd_count(path), before");
            else ASSERT_TRUE(fd_count(path) >= before, "fd_count(path) >= before");
            ASSERT_EQ_INT(fd_temp_files(dir), 0, "fd_temp_files(dir), 0");
#ifdef __linux__
            ASSERT_EQ_INT(fd_deleted_open(dir), 0, "fd_deleted_open(dir), 0");
#endif
            ASSERT_EQ_INT(fd_write(kind, path, 100000, 30000), 0, "fd_write(kind, path, 100000, 30000), 0");
            ASSERT_TRUE(fd_clean(path), "fd_clean(path)");
            btree_cache_invalidate(path);
        }
    }
    test_rm_rf(dir);
    return 0;
}
TEST_REGISTER("test-btree-reserve-failure", test_btree_reserve_failure);

/* ---- a committed write that cannot reach an index ---- */

typedef struct {
    TestEnv env;
    TestClient *tc;
    char root[256];
    int port;
} Fd;

static char *fd_q(Fd *f, const char *req) {
    char *resp = NULL;
    if (tc_request(f->tc, req, &resp) != 0) { free(resp); return NULL; }
    return resp;
}

static int fd_connect(Fd *f) {
    TestClientCfg cfg = { .port = f->env.port, .io_timeout_ms = 60000 };
    f->tc = tc_connect(&cfg);
    return f->tc ? 0 : -1;
}

static int fd_restart(Fd *f) {
    tc_close(f->tc);
    f->tc = NULL;
    test_env_stop_keep(&f->env);
    if (test_env_start_at(&f->env, f->root, f->port) != 0) return -1;
    return fd_connect(f);
}

/* Each indexed field has an unindexed twin (suffix 2), so a scan of the twin
   is the truth the index must agree with. */
static void fd_record(char *out, size_t cap, int i, const char *tag) {
    snprintf(out, cap,
             "{\"s\":\"%s%05d\",\"s2\":\"%s%05d\",\"n\":%d,\"n2\":%d,"
             "\"b\":\"text %s %d\",\"b2\":\"text %s %d\",\"g\":\"%s\",\"g2\":\"%s\"}",
             tag, i, tag, i, i, i, tag, i, tag, i, tag, tag);
}

static int fd_bulk(Fd *f, int from, int n, const char *tag) {
    size_t cap = (size_t)n * 320 + 256, len = 0;
    char *req = malloc(cap);
    if (!req) return -1;
    len = tappendf(req, cap, len, "{\"mode\":\"bulk-insert\",\"dir\":\"hs\","
                                      "\"object\":\"t\",\"records\":[");
    for (int i = 0; i < n; i++) {
        char rec[240];
        fd_record(rec, sizeof rec, from + i, tag);
        len = tappendf(req, cap, len, "%s{\"key\":\"k%05d\",\"value\":%s}",
                 i ? "," : "", from + i, rec);
    }
    len = tappendf(req, cap, len, "]}");
    char *resp = fd_q(f, req);
    int ok = resp && !strstr(resp, "\"error\"") && !strstr(resp, "pending");
    free(resp);
    free(req);
    return ok ? 0 : -1;
}

static int fd_open(Fd *f) {
    memset(f, 0, sizeof *f);
    if (test_env_start(&f->env) != 0) return -1;
    snprintf(f->root, sizeof f->root, "%s", f->env.db_root);
    f->port = f->env.port;
    if (fd_connect(f) != 0) return -1;
    free(fd_q(f, "{\"mode\":\"add-dir\",\"dir\":\"hs\"}"));
    char *c = fd_q(f,
        "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,"
        "\"max_key\":16,\"fields\":[\"s:varchar:40\",\"s2:varchar:40\",\"n:int\","
        "\"n2:int\",\"b:varchar:100\",\"b2:varchar:100\",\"g:varchar:8\",\"g2:varchar:8\"],"
        "\"indexes\":[\"s\",\"n\",\"s+n\",\"b:trigram\",\"g:bitmap\"]}");
    int ok = c && strstr(c, "\"status\":\"created\"");
    free(c);
    return ok ? fd_bulk(f, 0, 500, "old") : -1;
}

static void fd_close(Fd *f) {
    if (f->tc) tc_close(f->tc);
    f->tc = NULL;
    test_env_stop(&f->env);
}

static long fd_count_where(Fd *f, const char *field, const char *op, const char *value) {
    char req[512];
    snprintf(req, sizeof req,
             "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
             "[{\"field\":\"%s\",\"op\":\"%s\",\"value\":\"%s\"}]}", field, op, value);
    char *resp = fd_q(f, req);
    long n = -1;
    if (resp && (resp[0] >= '0' && resp[0] <= '9')) n = atol(resp);
    else fprintf(stderr, "count %s: %s\n", field, resp ? resp : "(no response)");
    free(resp);
    return n;
}

/* 1 when every index agrees with a scan of its twin field. */
static int fd_agrees(Fd *f) {
    static const char *q[][3] = {
        {"s", "starts", "new"}, {"s", "starts", "old"}, {"n", "gte", "0"},
        {"b", "contains", "text new"}, {"b", "contains", "text old"},
        {"g", "eq", "new"}, {"g", "eq", "old"},
    };
    int ok = 1;
    for (size_t i = 0; i < sizeof q / sizeof q[0]; i++) {
        char twin[8];
        snprintf(twin, sizeof twin, "%s2", q[i][0]);
        long a = fd_count_where(f, q[i][0], q[i][1], q[i][2]);
        long b = fd_count_where(f, twin, q[i][1], q[i][2]);
        if (a < 0 || a != b) {
            fprintf(stderr, "%s %s %s: index %ld, scan %ld\n",
                    q[i][0], q[i][1], q[i][2], a, b);
            ok = 0;
        }
    }
    return ok;
}

static long fd_quarantines(Fd *f) {
    char *resp = fd_q(f, "{\"mode\":\"stats\"}");
    char *p = resp ? strstr(resp, "\"quarantines_total\":") : NULL;
    long n = p ? atol(p + 20) : -1;
    free(resp);
    return n;
}

static int fd_flag(Fd *f) {
    char p[600];
    snprintf(p, sizeof p, "%s/hs/t/indexes/.btheal-pending", f->root);
    return access(p, F_OK) == 0;
}

static int fd_healed(Fd *f) {
    for (int i = 0; i < 1500; i++) {
        if (test_env_ctl_btheal(&f->env, 10 /* OP_STATE */, 0, "hs/t") == 0) return 1;
        usleep(20000);
    }
    return 0;
}

/* fault: 0 = btree reservation, 1 = bitmap reservation, 2 = keyfile write
   (the window is applied to the indexes but never converges). bulk: 0 = one update,
   1 = bulk upsert. flagfail: the heal flag cannot be written either. */
static void fd_case(int fault, int bulk, int flagfail) {
    Fd f;
    fprintf(stderr, "case fault=%d bulk=%d flagfail=%d\n", fault, bulk, flagfail);
    ASSERT_EQ_INT(fd_open(&f), 0, "open object");
    if (!f.tc) return;
    ASSERT_EQ_INT(fd_restart(&f), 0, "restart with cold caches");
    ASSERT_TRUE(fd_agrees(&f), "indexes agree before the fault");
    if (flagfail) test_env_ctl_btheal(&f.env, 3 /* OP_FAIL_FLAG */, 1000, "hs/t");
    if (fault == 0) ASSERT_EQ_INT(test_env_ctl_set_bt_reserve_fail(&f.env, 1, 0), 0, "arm btree");
    else if (fault == 1)
        ASSERT_EQ_INT(test_env_ctl_set_bm_falloc_sticky(&f.env, ENOSPC), 0, "arm bitmap");
    else ASSERT_EQ_INT(test_env_ctl_set_kf_pwrite_fail(&f.env, EIO), 0,
                       "arm sticky keyfile fault");

    if (bulk) {
        /* The keyfile case only updates existing keys, so the fault hits the
           commit and not the slot reservation before it. */
        ASSERT_EQ_INT(fd_bulk(&f, fault == 2 ? 100 : 250, fault == 2 ? 200 : 1000, "new"),
                      -1, "bulk reports a problem");
    } else {
        char rec[240], req[400];
        fd_record(rec, sizeof rec, 7, "new");
        snprintf(req, sizeof req, "{\"mode\":\"update\",\"dir\":\"hs\",\"object\":\"t\","
                                  "\"key\":\"k00007\",\"value\":%s}", rec);
        char *resp = fd_q(&f, req);
        ASSERT_TRUE(resp && (strstr(resp, "\"error\"") || strstr(resp, "pending")),
                    "update reports a problem");
        free(resp);
    }
    ASSERT_TRUE(fd_quarantines(&f) >= 1, "object quarantined");
    ASSERT_TRUE(fd_agrees(&f), "indexes agree while the fault is active");

    ASSERT_EQ_INT(test_env_ctl_set_bt_reserve_fail(&f.env, 0, 0), 0, "disarm btree");
    ASSERT_EQ_INT(test_env_ctl_set_bm_falloc_sticky(&f.env, 0), 0, "disarm bitmap");
    ASSERT_EQ_INT(test_env_ctl_set_kf_pwrite_fail(&f.env, 0), 0, "disarm keyfile");
    ASSERT_EQ_INT(fd_restart(&f), 0, "restart without the fault");
    ASSERT_TRUE(fd_healed(&f), "rebuilt");
    ASSERT_TRUE(fd_agrees(&f), "indexes agree after the rebuild");
    ASSERT_TRUE(!fd_flag(&f), "no flag left");
    fd_close(&f);
}

static int test_full_disk_limited_mode(void) {
    for (int fault = 0; fault < 2; fault++)
        for (int bulk = 0; bulk < 2; bulk++)
            fd_case(fault, bulk, 0);
    fd_case(2, 0, 0);
    fd_case(2, 1, 0);
    fd_case(0, 1, 1);
    fd_case(1, 1, 1);

    /* A startup rebuild that cannot reserve serves the object limited. */
    Fd f;
    ASSERT_EQ_INT(fd_open(&f), 0, "open object");
    if (!f.tc) return 0;
    tc_close(f.tc);
    f.tc = NULL;
    test_env_stop_keep(&f.env);
    ASSERT_EQ_INT(tu_run_cmd("echo 2026.12.2 > '%s/.version' && "
                             "echo BT_TEST_FAIL_RESERVE=0 >> \"$(dirname '%s')/db.env\"",
                             f.root, f.root), 0, "force a failing startup rebuild");
    ASSERT_EQ_INT(test_env_start_at(&f.env, f.root, f.port), 0, "start");
    ASSERT_EQ_INT(fd_connect(&f), 0, "connect");
    ASSERT_TRUE(fd_flag(&f), "flag kept");
    ASSERT_TRUE(fd_agrees(&f), "limited mode answers by scan");
    fd_close(&f);
    return 0;
}
TEST_REGISTER("test-full-disk-limited-mode", test_full_disk_limited_mode);

/* ---- keyfiles with holes ---- */

#ifdef __linux__
#define SP_SPLITS 4

/* Upsert `n` new records that all live in kf shard 0, in one window. */
static int sp_bulk(SlotcaskDb *db, uint64_t *next, int n) {
    SlotcaskBulkRec *recs = calloc((size_t)n, sizeof *recs);
    uint64_t *keys = malloc((size_t)n * sizeof *keys);
    static char value[] = "sparse";
    if (!recs || !keys) { free(recs); free(keys); return -2; }
    for (int i = 0; i < n; i++) {
        uint8_t h[16];
        do {
            /* Hash a byte copy: hashing the integer in place lets the
               optimiser reorder the hash library's reads before the store. */
            char bytes[sizeof keys[i]];
            keys[i] = (*next)++;
            memcpy(bytes, &keys[i], sizeof bytes);
            compute_hash_raw(bytes, sizeof bytes, h);
        } while (compute_record_shard(h, SP_SPLITS) != 0);
        recs[i].key = &keys[i];
        recs[i].klen = sizeof keys[i];
        recs[i].value = value;
        recs[i].vlen = sizeof value;
    }
    SlotcaskBulkOpts o;
    memset(&o, 0, sizeof o);
    int rc = slotcask_bulk_upsert_in_kfshard(db, 0, recs, (size_t)n, &o);
    free(recs);
    free(keys);
    return rc;
}

static int test_kf_sparse_full_disk(void) {
    char dir[] = "/tmp/shard-db-sparsekf-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir) != NULL, "tmpdir");
    size_t saved_slots = atomic_load(&g_shard_test_kf_initial_slots);
    int saved_fa = atomic_load(&g_shard_test_kf_fallocate);
    atomic_store(&g_shard_test_kf_initial_slots, 1024);
    atomic_store(&g_shard_test_kf_fallocate, 0);       /* keyfiles with holes */
    SlotcaskDb db;
    uint64_t next = 1;
    slotcask_init(64, 64);
    ASSERT_EQ_INT(slotcask_open(&db, dir, SP_SPLITS, 1, 256), 0, "open");

    /* No space to reserve: the window must not store through the mapping. */
    atomic_store(&g_shard_test_kf_fallocate, 1);
    atomic_store(&g_shard_test_kf_alloc_fail_sticky, ENOSPC);
    atomic_store(&g_shard_test_mapstore_windows, 0);
    ASSERT_EQ_INT(sp_bulk(&db, &next, 100), 0, "bulk succeeds by pwrite");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_mapstore_windows), 0,
                  "no mapping store into an unreserved keyfile");

    atomic_store(&g_shard_test_kf_alloc_fail_sticky, 0);
    ASSERT_EQ_INT(sp_bulk(&db, &next, 100), 0, "bulk with space");
    ASSERT_TRUE(atomic_load(&g_shard_test_mapstore_windows) > 0,
                "mapping stores once reserved");
    char kf[600];
    struct stat st;
    snprintf(kf, sizeof kf, "%s/data/kf/000.kf", dir);
    ASSERT_EQ_INT(stat(kf, &st), 0, "stat keyfile");
    ASSERT_TRUE(st.st_blocks * 512 >= st.st_size, "keyfile reserved");

    /* A fresh cache entry finds the file already reserved. */
    slotcask_close(&db);
    char parent[600];
    snprintf(parent, sizeof parent, "%s", dir);
    char *slash = strrchr(parent, '/');
    *slash = '\0';
    slotcask_registry_invalidate(parent, slash + 1);
    ASSERT_EQ_INT(slotcask_open(&db, dir, SP_SPLITS, 1, 256), 0, "reopen");
    atomic_store(&g_shard_test_mapstore_windows, 0);
    ASSERT_EQ_INT(sp_bulk(&db, &next, 100), 0, "bulk after reopen");
    ASSERT_TRUE(atomic_load(&g_shard_test_mapstore_windows) > 0,
                "mapping stores after reopen");
    slotcask_close(&db);
    slotcask_shutdown();

    atomic_store(&g_shard_test_kf_fallocate, saved_fa);
    atomic_store(&g_shard_test_kf_initial_slots, saved_slots);
    test_rm_rf(dir);
    return 0;
}
TEST_REGISTER("test-kf-sparse-full-disk", test_kf_sparse_full_disk)
#endif /* __linux__ */

/* ---- bitmaps where posix_fallocate is unavailable ---- */

static uint32_t fd_identity_slot(uint32_t slot, void *ctx) {
    (void)ctx;
    return slot;
}

static int test_bm_reserve_fallback(void) {
    char dir[] = "/tmp/shard-db-bmres-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir) != NULL, "tmpdir");
    char path[600], tmp[700];
    snprintf(path, sizeof path, "%s/000.bm", dir);
    bm_test_force_no_falloc(1);

    /* Create, a new dictionary value, then growth: all reserve. */
    BitmapShard *bm = bm_open(path, 1024, 1, 0, 0, 1);
    ASSERT_TRUE(bm != NULL, "create");
    if (!bm) return 0;
    ASSERT_EQ_INT(bm_set(bm, (const uint8_t *)"a", 1, 5), 0, "set a");
    struct stat st;
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_TRUE(st.st_blocks * 512 >= st.st_size, "created file has no hole");
    ASSERT_EQ_INT(bm_grow(bm, 1u << 20), 0, "grow");
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_TRUE(st.st_blocks * 512 >= st.st_size, "grown file has no hole");

    uint32_t stride = 0;
    const uint8_t *bits = bm_get_value_bitmap(bm, (const uint8_t *)"a", 1, &stride);
    ASSERT_TRUE(bits && bits[0] == (1u << 5), "old bits kept");

    /* Slot remap staging grows the live file in place. */
    ASSERT_EQ_INT(bm_slotmap_prepare(bm, 1u << 23, fd_identity_slot, NULL,
                                     tmp, sizeof tmp), 0, "prepare");
    BmSlotmapStage stage = {0};
    ASSERT_EQ_INT(bm_slotmap_stage(bm, tmp, &stage), 0, "stage");
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_TRUE(st.st_blocks * 512 >= st.st_size, "staged file has no hole");
    bits = bm_get_value_bitmap(bm, (const uint8_t *)"a", 1, &stride);
    ASSERT_TRUE(bits && bits[0] == (1u << 5), "old bits kept while staged");
    bm_slotmap_stage_release(&stage);
    bm_slotmap_discard(tmp);
    bm_close(bm);

    bm_test_force_no_falloc(0);
    test_rm_rf(dir);
    return 0;
}
TEST_REGISTER("test-bm-reserve-fallback", test_bm_reserve_fallback)

/* ---- holes left by a failed attempt or a sparse copy ---- */

#ifdef __linux__
static int punch(const char *path, off_t off, off_t len) {
    int fd = open(path, O_RDWR);
    if (fd < 0) return -1;
    int r = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, off, len);
    close(fd);
    return r;
}

static int test_reserve_holes(void) {
    char dir[] = "/tmp/shard-db-holes-XXXXXX";
    ASSERT_TRUE(mkdtemp(dir) != NULL, "tmpdir");
    char path[600], tmp[700];
    struct stat st, before;

    /* A failed stage must not leave the live bitmap longer and unreserved. */
    snprintf(path, sizeof path, "%s/000.bm", dir);
    BitmapShard *bm = bm_open(path, 1u << 20, 1, 0, 0, 1);
    ASSERT_TRUE(bm != NULL, "create bitmap");
    if (!bm) return 0;
    ASSERT_EQ_INT(bm_set(bm, (const uint8_t *)"a", 1, 5), 0, "set a");
    ASSERT_EQ_INT(bm_slotmap_prepare(bm, 1u << 23, fd_identity_slot, NULL,
                                     tmp, sizeof tmp), 0, "prepare");
    ASSERT_EQ_INT(stat(path, &before), 0, "stat");
    bm_test_fail_falloc_sticky(ENOSPC);
    BmSlotmapStage stage = {0};
    ASSERT_EQ_INT(bm_slotmap_stage(bm, tmp, &stage), -1, "stage fails");
    bm_test_fail_falloc_sticky(0);
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_EQ_INT((long long)st.st_size, (long long)before.st_size,
                  "failed stage restores the size");
    bm_slotmap_discard(tmp);

    /* A same-size rewrite reserves holes left by a sparse copy. */
    ASSERT_EQ_INT(bm_slotmap_prepare(bm, 1u << 20, fd_identity_slot, NULL,
                                     tmp, sizeof tmp), 0, "prepare same size");
    ASSERT_EQ_INT(punch(path, 65536, 65536), 0, "punch bitmap");
    ASSERT_EQ_INT(bm_slotmap_stage(bm, tmp, &stage), 0, "stage");
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_TRUE(st.st_blocks * 512 >= st.st_size, "bitmap holes reserved");
    bm_slotmap_stage_release(&stage);
    bm_slotmap_discard(tmp);
    bm_close(bm);

    /* A btree page larger than the fs block can have a hole in its middle. */
    int old_ps = bt_page_size;
    bt_page_size = 16384;
    snprintf(path, sizeof path, "%s/000.idx", dir);
    uint8_t h1[16] = {1}, h2[16] = {2};
    ASSERT_EQ_INT(btree_insert(path, "a", 1, h1), 0, "first insert");
    btree_cache_invalidate(path);
    ASSERT_EQ_INT(stat(path, &before), 0, "stat");
    ASSERT_EQ_INT(punch(path, 16384 + 4096, 4096), 0, "punch leaf middle");
    ASSERT_EQ_INT(btree_insert(path, "b", 1, h2), 0, "second insert");
    btree_cache_invalidate(path);
    ASSERT_EQ_INT(stat(path, &st), 0, "stat");
    ASSERT_TRUE(st.st_blocks >= before.st_blocks, "leaf hole reserved");
    bt_page_size = old_ps;

    test_rm_rf(dir);
    return 0;
}
TEST_REGISTER("test-reserve-holes", test_reserve_holes)
#endif

/* ---- an object without indexes is never quarantined ---- */

static void test_unindexed_not_quarantined(void) {
    Fd f;
    ASSERT_EQ_INT(fd_open(&f), 0, "open");
    if (!f.tc) return;
    free(fd_q(&f, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"u\","
                  "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"]}"));
    free(fd_q(&f, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"u\",\"key\":\"k\","
                  "\"value\":{\"n\":1}}"));
    ASSERT_EQ_INT(test_env_ctl_set_kf_pwrite_fail(&f.env, EIO), 0, "arm");
    char *resp = fd_q(&f, "{\"mode\":\"update\",\"dir\":\"hs\",\"object\":\"u\","
                          "\"key\":\"k\",\"value\":{\"n\":2}}");
    ASSERT_TRUE(resp && (strstr(resp, "\"error\"") || strstr(resp, "pending")),
                "update reports a problem");
    free(resp);
    ASSERT_EQ_INT(fd_quarantines(&f), 0, "nothing to quarantine");
    test_env_ctl_set_kf_pwrite_fail(&f.env, 0);
    fd_close(&f);
}

static int test_full_disk_unindexed(void) {
    test_unindexed_not_quarantined();
    return 0;
}
TEST_REGISTER("test-full-disk-unindexed", test_full_disk_unindexed)
