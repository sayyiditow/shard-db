/* src/test/cases/test_kfcache_reader_eviction.c
 * Readers never get an unlocked private keyfile mapping (kf window stores are
 * pwrite, which is not an atomic store). With a tiny keyfile cache, many shards
 * keep evicting the hot shard while one thread updates a key and others read
 * it: a live key must never read as missing, and every read must return one of
 * the written values.
 */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"

#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define NSHARDS 16
#define NKEYS 64
#define ROUNDS 400

static SlotcaskDb t_db;
static atomic_int g_stop;
static atomic_int g_missing, g_bad;

static void *updater(void *arg) {
    (void)arg;
    char v[32];
    for (int i = 0; i < ROUNDS && !atomic_load(&g_stop); i++) {
        snprintf(v, sizeof v, "val-%06d", i);
        if (slotcask_upsert_with_hooks(&t_db, 0, "hotkey", 6, v, strlen(v), NULL, NULL) != 0)
            atomic_fetch_add(&g_bad, 1);
    }
    atomic_store(&g_stop, 1);
    return NULL;
}

static void *reader(void *arg) {
    unsigned seed = (unsigned)(uintptr_t)arg;
    char k[32];
    while (!atomic_load(&g_stop)) {
        void *v = NULL; size_t n = 0;
        if (slotcask_get(&t_db, "hotkey", 6, &v, &n) != 0) atomic_fetch_add(&g_missing, 1);
        else if (n != 10 || memcmp(v, "val-", 4) != 0) atomic_fetch_add(&g_bad, 1);
        free(v);
        /* touch other shards so the tiny cache keeps evicting the hot one */
        snprintf(k, sizeof k, "other%03d", (int)(rand_r(&seed) % NKEYS));
        v = NULL; n = 0;
        (void)slotcask_get(&t_db, k, strlen(k), &v, &n);
        free(v);
    }
    return NULL;
}

static int test_kfcache_reader_eviction_run(void) {
    char dir[] = "/tmp/shard-db-kfevict-XXXXXX";
    ASSERT_NOT_NULL(mkdtemp(dir), "scratch dir");
    char data[PATH_MAX];
    snprintf(data, sizeof data, "%s/obj", dir);

    slotcask_shutdown();
    slotcask_init(4, 16);               /* 4-entry keyfile cache for 16 shards */
    ASSERT_EQ_INT(slotcask_open(&t_db, data, NSHARDS, 1, 256), 0, "open");
    char k[32];
    for (int i = 0; i < NKEYS; i++) {
        snprintf(k, sizeof k, "other%03d", i);
        ASSERT_EQ_INT(slotcask_insert_with_hooks(&t_db, 0, k, strlen(k), "x", 1, NULL, NULL), 0, "seed");
    }
    ASSERT_EQ_INT(slotcask_insert_with_hooks(&t_db, 0, "hotkey", 6, "val-000000", 10, NULL, NULL), 0,
                  "seed hot key");

    atomic_store(&g_stop, 0); atomic_store(&g_missing, 0); atomic_store(&g_bad, 0);
    pthread_t up, rd[3];
    pthread_create(&up, NULL, updater, NULL);
    for (int i = 0; i < 3; i++) pthread_create(&rd[i], NULL, reader, (void *)(uintptr_t)(i + 1));
    pthread_join(up, NULL);
    for (int i = 0; i < 3; i++) pthread_join(rd[i], NULL);

    ASSERT_EQ_INT(atomic_load(&g_missing), 0, "a live key never reads as missing while updated under eviction");
    ASSERT_EQ_INT(atomic_load(&g_bad), 0, "every read returns a complete written value");

    slotcask_close(&t_db);
    slotcask_shutdown();
    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
    if (system(cmd) != 0) { /* best effort */ }
    return 0;
}

TEST_REGISTER("test-kfcache-reader-eviction", test_kfcache_reader_eviction_run)
