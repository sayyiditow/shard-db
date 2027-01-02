/* A record rewritten between a lookup's resolve and fetch steps is still
 * returned if it still matches; one deleted there, or no longer matching, is
 * not. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "shard_test_ctl.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>

extern _Atomic size_t odirect_buf_size;

static int run_req(ShardDb *db, const char *req, char *reply, size_t cap) {
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, req, &out, &len);
    int ok = out && !strstr(out, "\"error\"");
    if (reply) snprintf(reply, cap, "%s", out ? out : "");
    if (!ok) printf("# %s -> %.200s\n", req, out ? out : "(no reply)");
    shard_db_free_result(out);
    return ok;
}

typedef struct { ShardDb *db; const char *req; } Gap;

static void *run_gap(void *raw) {
    Gap *g = raw;
    run_req(g->db, g->req, NULL, 0);
    return NULL;
}

/* On its own thread: a request sets per-thread output state, and needs the
   daemon's 8 MB stack (macOS threads default to 512 KB). */
static void in_gap(void *raw) {
    pthread_t t;
    db_thread_create(&t, run_gap, raw);
    pthread_join(t, NULL);
}

/* Filtered min stops at the first batch with a match, so it must not take a
   record that moved ahead: its value may no longer be the smallest. */
static void check_min(ShardDb *db) {
    char req[256], reply[4096];
    ASSERT_TRUE(run_req(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"fum\",\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"n:int\",\"m:int\"],\"indexes\":[\"n\"]}", NULL, 0), "create fum");
    for (int i = 0; i < 400; i++) {
        snprintf(req, sizeof(req), "{\"mode\":\"insert\",\"dir\":\"default\","
            "\"object\":\"fum\",\"key\":\"k%d\",\"value\":{\"n\":%d,\"m\":%d}}",
            i, i, i == 0 || i == 390);
        ASSERT_TRUE(run_req(db, req, NULL, 0), "insert fum");
    }
    Gap gap = { db, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fum\","
        "\"key\":\"k0\",\"value\":{\"n\":5000}}" };
    shard_db_test_set_resolve_gap_hook(in_gap, &gap);
    ASSERT_TRUE(run_req(db, "{\"mode\":\"aggregate\",\"dir\":\"default\","
        "\"object\":\"fum\",\"aggregates\":[{\"fn\":\"min\",\"field\":\"n\","
        "\"alias\":\"t\"}],\"criteria\":[{\"field\":\"m\",\"op\":\"eq\","
        "\"value\":1}]}", reply, sizeof(reply)), "min");
    ASSERT_TRUE(strstr(reply, "5000") == NULL, reply);
    run_req(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"fum\"}", NULL, 0);
}

/* A leaf scan fetches while it is still reading the index, so it does not
   follow moved records: it would meet them again further on. */
static void check_leaf_scan(ShardDb *db) {
    enum { N = 6000 };
    static char reply[1 << 20];
    char req[512], pad[301];
    ASSERT_TRUE(run_req(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"fus\",\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"s:varchar:400\",\"m:int\"],\"indexes\":[\"s\"]}", NULL, 0), "create fus");
    char *bulk = malloc((size_t)N * 400 + 256);
    size_t o = (size_t)sprintf(bulk, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
        "\"object\":\"fus\",\"records\":[");
    for (int i = 0; i < N; i++) {
        for (int c = 0; c < 300; c++)      /* little shared prefix per leaf */
            pad[c] = (char)('a' + (((unsigned)i * 7919u +
                            (unsigned)c * (unsigned)(i + 13) * 31u) >> 3) % 26u);
        pad[300] = 0;
        o += (size_t)sprintf(bulk + o, "%s{\"key\":\"k%d\",\"value\":{\"s\":\"%06d%s\","
            "\"m\":%d}}", i ? "," : "", i, i, pad, i < 8);
    }
    sprintf(bulk + o, "]}");
    ASSERT_TRUE(run_req(db, bulk, NULL, 0), "bulk fus");
    free(bulk);
    size_t old = atomic_exchange(&odirect_buf_size, (size_t)64 * 1024);
    for (int i = 0; i < 4; i++) {
        snprintf(req, sizeof(req), "{\"mode\":\"update\",\"dir\":\"default\","
            "\"object\":\"fus\",\"key\":\"k%d\",\"value\":{\"s\":\"zzz%d\"}}", i, i);
        Gap gap = { db, req };
        shard_db_test_set_resolve_gap_hook(in_gap, &gap);
        ASSERT_TRUE(run_req(db, "{\"mode\":\"find\",\"dir\":\"default\","
            "\"object\":\"fus\",\"criteria\":[{\"field\":\"s\",\"op\":\"not_in\","
            "\"value\":[\"q\"]},{\"field\":\"m\",\"op\":\"eq\",\"value\":1}],"
            "\"limit\":50}", reply, sizeof(reply)), "not_in find");
        char k[16];
        snprintf(k, sizeof(k), "\"k%d\"", i);
        const char *first = strstr(reply, k);
        ASSERT_TRUE(!first || !strstr(first + 1, k), "row returned at most once");
    }
    atomic_store(&odirect_buf_size, old);
    shard_db_test_set_resolve_gap_hook(NULL, NULL);
    run_req(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"fus\"}", NULL, 0);
}

static int test_find_update_gap_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    char req[512], reply[4096];
    ASSERT_TRUE(run_req(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"fug\",\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"s:varchar:8\",\"n:int\"],\"indexes\":[\"s\",\"n\"]}", NULL, 0), "create");
    for (int i = 0; i < 8; i++) {
        snprintf(req, sizeof(req), "{\"mode\":\"insert\",\"dir\":\"default\","
            "\"object\":\"fug\",\"key\":\"k%d\",\"value\":{\"s\":\"x\",\"n\":%d}}", i, i);
        ASSERT_TRUE(run_req(db, req, NULL, 0), "insert");
    }
    static const char *const find = "{\"mode\":\"find\",\"dir\":\"default\","
        "\"object\":\"fug\",\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"x\"}],"
        "\"limit\":100}";
    static const char *const ops[2] = {
        "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\",\"key\":\"k3\","
        "\"value\":{\"n\":300}}",
        "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"fug\",\"key\":\"k5\"}",
    };
    for (int o = 0; o < 2; o++) {
        Gap gap = { db, ops[o] };
        shard_db_test_set_resolve_gap_hook(in_gap, &gap);
        ASSERT_TRUE(run_req(db, find, reply, sizeof(reply)), "find");
        for (int i = 0; i < 8; i++) {
            char key[8], msg[64];
            snprintf(key, sizeof(key), "\"k%d\"", i);
            int want = !(o == 1 && i == 5);
            snprintf(msg, sizeof(msg), "%s %s after %s", key,
                     want ? "present" : "absent", o ? "delete" : "update");
            ASSERT_TRUE((strstr(reply, key) != NULL) == want, msg);
        }
        if (o == 0) ASSERT_TRUE(strstr(reply, "300") != NULL, "new value returned");
    }
    /* Updated out of the filter: searches that trust the index (OR) and an
       AND across two indexes test the moved record again. */
    static const struct { const char *req, *update, *gone; } out[] = {
        { "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"fug\",\"criteria\":"
          "[{\"or\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":7},{\"field\":\"s\","
          "\"op\":\"eq\",\"value\":\"zz\"}]}],\"limit\":100}",
          "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\",\"key\":\"k7\","
          "\"value\":{\"n\":700}}", "\"k7\"" },
        { "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"fug\",\"criteria\":"
          "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"x\"},{\"field\":\"n\","
          "\"op\":\"eq\",\"value\":2}],\"limit\":100}",
          "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\",\"key\":\"k2\","
          "\"value\":{\"s\":\"y\"}}", "\"k2\"" },
        { "{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"fug\","
          "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"t\"}],"
          "\"criteria\":[{\"or\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":1},"
          "{\"field\":\"n\",\"op\":\"eq\",\"value\":4}]}]}",
          "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\",\"key\":\"k4\","
          "\"value\":{\"n\":400}}", "40" },
    };
    for (size_t o = 0; o < sizeof(out) / sizeof(out[0]); o++) {
        Gap gap = { db, out[o].update };
        shard_db_test_set_resolve_gap_hook(in_gap, &gap);
        ASSERT_TRUE(run_req(db, out[o].req, reply, sizeof(reply)), "query");
        char msg[300];
        snprintf(msg, sizeof(msg), "no longer matching, got %.200s", reply);
        ASSERT_TRUE(strstr(reply, out[o].gone) == NULL, msg);
    }
    /* Moved ahead of the walk and still matching: returned once. */
    ASSERT_TRUE(run_req(db, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\","
        "\"key\":\"k1\",\"value\":{\"n\":1}}", NULL, 0), "reset");
    Gap ahead = { db, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"fug\","
        "\"key\":\"k1\",\"value\":{\"n\":900}}" };
    shard_db_test_set_resolve_gap_hook(in_gap, &ahead);
    ASSERT_TRUE(run_req(db, "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"fug\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"in\",\"value\":[1,900]}],"
        "\"limit\":100}", reply, sizeof(reply)), "in find");
    const char *first = strstr(reply, "\"k1\"");
    ASSERT_TRUE(first != NULL, "moved row returned");
    ASSERT_TRUE(first && !strstr(first + 1, "\"k1\""), "moved row returned once");
    run_req(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"fug\"}", NULL, 0);
    check_min(db);
    check_leaf_scan(db);
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-find-update-gap", test_find_update_gap_run)
