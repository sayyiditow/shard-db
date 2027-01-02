/* A bulk write that reuses a larger freed slot while appending to the same
 * segment returns the rest of the slot without a second segment handle (the
 * lock-rule check aborts on one). */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "shard_test_ctl.h"
#include "bappend.h"

#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define N 300

static int run_req(ShardDb *db, const char *req, const char *want) {
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, req, &out, &len);
    int ok = out && !strstr(out, "\"error\"") && (!want || strstr(out, want));
    if (!ok) printf("# %.120s -> %.200s\n", req, out ? out : "(no reply)");
    shard_db_free_result(out);
    return ok;
}

/* Keys <prefix>0..N-1; every `big_every`th value is `big` bytes, the rest 5. */
static int bulk(ShardDb *db, const char *prefix, int big_every, int big) {
    static char req[1 << 17];
    size_t off = tappendf(req, sizeof(req), 0, "{\"mode\":\"bulk-insert\","
        "\"dir\":\"default\",\"object\":\"bsl\",\"records\":{");
    for (int i = 0; i < N; i++)
        off = tappendf(req, sizeof(req), off, "%s\"%s%d\":{\"s\":\"%0*d\"}",
                       i ? "," : "", prefix, i,
                       i % big_every == 0 ? big : 5, i);
    tappendf(req, sizeof(req), off, "}}");
    return run_req(db, req, NULL);
}

static int test_bulk_split_leftover_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    ASSERT_TRUE(run_req(db, "{\"mode\":\"create-object\",\"dir\":\"default\","
        "\"object\":\"bsl\",\"splits\":4,\"max_key\":16,\"fields\":[\"s:varchar:250\"]}",
        NULL), "create");
    ASSERT_TRUE(bulk(db, "a", 1, 200), "large records");
    for (int i = 0; i < N; i++) {
        char req[160];
        snprintf(req, sizeof(req), "{\"mode\":\"delete\",\"dir\":\"default\","
                 "\"object\":\"bsl\",\"key\":\"a%d\"}", i);
        ASSERT_TRUE(run_req(db, req, NULL), "delete");
    }
    atomic_store(&g_shard_test_leftover_splits, 0);
    /* Appends (larger than any freed slot) mixed with small reusers. */
    ASSERT_TRUE(bulk(db, "b", 4, 245), "mixed records");
    ASSERT_TRUE(atomic_load(&g_shard_test_leftover_splits) > 0, "a freed slot was split");
    ASSERT_TRUE(bulk(db, "c", 1, 5), "the rest is reused");
    ASSERT_TRUE(run_req(db, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"bsl\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"exists\",\"value\":\"\"}]}", "600"),
        "a full scan sees every record");
    ASSERT_TRUE(run_req(db, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"bsl\","
        "\"key\":\"b299\"}", "00299"), "read back");
    run_req(db, "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"bsl\"}", NULL);
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-bulk-stage-split-leftover", test_bulk_split_leftover_run)
