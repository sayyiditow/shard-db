/* A writer that holds a keyfile lock or writer gate must not depend on a free
 * worker in a pool whose workers can be waiting for that lock. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "bappend.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static _Atomic int g_blocked, g_release, g_done;
static int g_io;

static void *block_worker(void *arg) {
    (void)arg;
    atomic_fetch_add(&g_blocked, 1);
    while (!atomic_load(&g_release)) usleep(1000);
    return NULL;
}

static void *fill_pool(void *arg) {
    int n = *(int *)arg;
    char *slots = calloc((size_t)n, 1);
    if (g_io) parallel_for_io(block_worker, slots, n, 1);
    else parallel_for(block_worker, slots, n, 1);
    free(slots);
    return NULL;
}

typedef struct { ShardDb *db; const char *req; char reply[256]; } Req;

static void *run_query(void *arg) {
    Req *r = arg;
    char *out = NULL;
    size_t len = 0;
    shard_db_query(r->db, r->req, &out, &len);
    snprintf(r->reply, sizeof(r->reply), "%.*s", (int)(len < 200 ? len : 200),
             out ? out : "");
    shard_db_free_result(out);
    atomic_store(&g_done, 1);
    return NULL;
}

static int query_ok(ShardDb *db, const char *req) {
    Req r = { .db = db, .req = req };
    run_query(&r);
    return strstr(r.reply, "\"error\"") == NULL;
}

/* Fill one shared pool, then run `req`; returns 1 when it finished meanwhile. */
static int finishes_with_pool_busy(ShardDb *db, const char *req, int io,
                                   char *reply, size_t reply_cap) {
    g_io = io;
    int n = io ? parallel_io_pool_size() : parallel_pool_size();
    atomic_store(&g_blocked, 0);
    atomic_store(&g_release, 0);
    atomic_store(&g_done, 0);
    pthread_t filler, writer;
    db_thread_create(&filler, fill_pool, &n);
    for (int i = 0; i < 5000 && atomic_load(&g_blocked) < n; i++) usleep(1000);
    Req r = { .db = db, .req = req };
    db_thread_create(&writer, run_query, &r);   /* queries need 8 MB */
    for (int i = 0; i < 5000 && !atomic_load(&g_done); i++) usleep(1000);
    int done = atomic_load(&g_done);
    atomic_store(&g_release, 1);
    pthread_join(filler, NULL);
    pthread_join(writer, NULL);
    snprintf(reply, reply_cap, "%s", r.reply);
    return done;
}

static int test_lockpool_cpu_busy_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    ASSERT_TRUE(query_ok(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"lpcpu\",\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\",\"b:varchar:16\"],"
        "\"indexes\":[\"a\",\"b\"]}"), "create");
    ASSERT_TRUE(query_ok(db, "{\"mode\":\"insert\",\"dir\":\"default\","
        "\"object\":\"lpcpu\",\"key\":\"k\",\"value\":{\"a\":\"1\",\"b\":\"1\"}}"),
        "seed");
    char reply[256];
    ASSERT_TRUE(finishes_with_pool_busy(db,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"lpcpu\","
        "\"key\":\"k\",\"value\":{\"a\":\"2\",\"b\":\"2\"}}", 0, reply,
        sizeof(reply)), "indexed update completes with every CPU worker busy");
    ASSERT_TRUE(strstr(reply, "\"error\"") == NULL, reply);
    query_ok(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"lpcpu\"}");
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-lockpool-cpu-busy", test_lockpool_cpu_busy_run)

static int test_lockpool_io_busy_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    ASSERT_TRUE(query_ok(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"lpio\",\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\"]}"), "create");
    ASSERT_TRUE(query_ok(db, "{\"mode\":\"insert\",\"dir\":\"default\","
        "\"object\":\"lpio\",\"key\":\"open\",\"value\":{\"a\":\"v\"}}"),
        "open the object");
    /* One kf shard, several streams, so one window syncs several segments. */
    char req[4096];
    size_t off = 0;
    off = tappendf(req, sizeof(req), off, "{\"mode\":\"bulk-insert\","
             "\"dir\":\"default\",\"object\":\"lpio\",\"records\":{");
    int n = 0, target = -1;
    for (int i = 0; n < 16 && i < 100000; i++) {
        char key[16];
        int len = snprintf(key, sizeof(key), "k%d", i);
        uint8_t h[16];
        compute_hash_raw(key, (size_t)len, h);
        int s = compute_record_shard(h, 4);
        if (target < 0) target = s;
        if (s != target) continue;
        off = tappendf(req, sizeof(req), off, "%s\"%s\":{\"a\":\"v\"}",
                 n ? "," : "", key);
        n++;
    }
    off = tappendf(req, sizeof(req), off, "}}");
    char reply[256];
    ASSERT_TRUE(finishes_with_pool_busy(db, req, 1, reply, sizeof(reply)),
                "one-shard bulk write completes with every IO worker busy");
    ASSERT_TRUE(strstr(reply, "\"error\"") == NULL, reply);
    query_ok(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"lpio\"}");
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-lockpool-io-busy", test_lockpool_io_busy_run)
