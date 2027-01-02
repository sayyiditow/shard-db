/* A rebuild writes out with no handle on the old files held (the lock-rule
 * check aborts otherwise), also when those files are evicted meanwhile or the
 * walk's address list cannot be allocated. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "shard_test_ctl.h"
#include "slottab.h"
#include "bappend.h"

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NROWS 40000          /* over one write-out batch per shard at 8 splits */

static char *run_req(ShardDb *db, const char *req) {
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, req, &out, &len);
    return out;
}

static int req_ok(ShardDb *db, const char *req) {
    char *out = run_req(db, req);
    int ok = out && !strstr(out, "\"error\"");
    if (!ok) printf("# %.120s -> %.300s\n", req, out ? out : "(no reply)");
    shard_db_free_result(out);
    return ok;
}

/* Every row's id and value, summarised so that a lost, doubled or changed row
   shows up. */
static int contents_match(ShardDb *db) {
    char *out = run_req(db, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"rbp\"}");
    int ok = out && atoi(out) == NROWS;
    shard_db_free_result(out);
    for (int i = 0; ok && i < NROWS; i += 137) {
        char req[160], want[64];
        snprintf(req, sizeof(req), "{\"mode\":\"get\",\"dir\":\"default\","
                 "\"object\":\"rbp\",\"key\":\"k%d\"}", i);
        snprintf(want, sizeof(want), "\"s\":\"v%d\",\"n\":%d", i, i);
        out = run_req(db, req);
        ok = out && strstr(out, want) != NULL;
        shard_db_free_result(out);
    }
    out = run_req(db, "{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"rbp\","
                  "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"alias\":\"t\"}]}");
    char sum[32];
    snprintf(sum, sizeof(sum), "%lld", (long long)NROWS * (NROWS - 1) / 2);
    ok = ok && out && strstr(out, sum) != NULL;
    shard_db_free_result(out);
    return ok;
}

static _Atomic int g_pauses;

static void evict_idle(void *ctx) {
    (void)ctx;
    atomic_fetch_add(&g_pauses, 1);
    while (cache_shed_any()) {}
}

static int load(ShardDb *db) {
    if (!req_ok(db, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rbp\","
                "\"splits\":4,\"max_key\":16,\"fields\":[\"s:varchar:16\",\"n:int\"],"
                "\"indexes\":[\"s\"]}"))
        return 0;
    size_t cap = NROWS * 64 + 256;
    char *req = malloc(cap);
    int ok = req != NULL;
    size_t off = 0;
    off = tappendf(req, cap, off, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
                   "\"object\":\"rbp\",\"records\":{");
    for (int i = 0; i < NROWS; i++)
        off = tappendf(req, cap, off, "%s\"k%d\":{\"s\":\"v%d\",\"n\":%d}",
                       i ? "," : "", i, i, i);
    off = tappendf(req, cap, off, "}}");
    ok = ok && req_ok(db, req);
    free(req);
    return ok;
}

static int test_rebuild_paced_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    ASSERT_TRUE(load(db), "load");
    static const char *const ops[] = {
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"rbp\",\"compact\":true}",
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"rbp\",\"splits\":8}",
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"rbp\",\"fields\":[\"z:int\"]}",
        "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"rbp\",\"fields\":[\"s:varchar:32\"]}",
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"rbp\",\"splits\":4}",
    };
    atomic_store(&g_pauses, 0);
    shard_db_test_set_walk_pause_hook(evict_idle, NULL);
    for (size_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
        if (i == 4) atomic_store(&g_shard_test_fail_walk_list, 1);
        int before = atomic_load(&g_pauses);
        ASSERT_TRUE(req_ok(db, ops[i]), ops[i]);
        ASSERT_TRUE(atomic_load(&g_pauses) > before, "wrote out during the walk");
        ASSERT_TRUE(contents_match(db), ops[i]);
    }
    shard_db_test_set_walk_pause_hook(NULL, NULL);
    ASSERT_EQ_INT(atomic_load(&g_shard_test_fail_walk_list), 0, "fallback walk used");
    req_ok(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"rbp\"}");
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-rebuild-paced", test_rebuild_paced_run)
