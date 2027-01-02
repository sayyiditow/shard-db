/* Searches with an empty value on an indexed field: the same rows as without
 * the index, and no record fetch while an index file is locked (the lock-rule
 * check aborts on that; limit 1 makes the fetch happen inside the walk). */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "shard_test_ctl.h"

#include <stdatomic.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int run_req(ShardDb *db, const char *req, unsigned *rows) {
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, req, &out, &len);
    int ok = out && !strstr(out, "\"error\"");
    if (rows) {
        *rows = 0;
        for (int i = 0; out && i < 12; i++) {
            char key[8];
            snprintf(key, sizeof(key), "\"k%d\"", i);
            if (strstr(out, key)) *rows |= 1u << i;
        }
    }
    if (!ok) printf("# %s -> %.200s\n", req, out ? out : "(no reply)");
    shard_db_free_result(out);
    return ok;
}

static int test_find_empty_value_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    static const char *const obj[2] = { "fev_idx", "fev_plain" };
    static const char *const rows[] = {
        "\"s\":\"\",\"n\":0", "\"s\":\"\",\"n\":1", "\"s\":\"\",\"n\":2",
        "\"s\":\"a\",\"n\":3", "\"s\":\"b\",\"n\":4", "\"s\":\"ab\",\"n\":5",
        "\"n\":6", "\"s\":\"c\"",
    };
    char req[512];
    for (int o = 0; o < 2; o++) {
        snprintf(req, sizeof(req), "{\"mode\":\"create-object\",\"dir\":\"default\","
            "\"object\":\"%s\",\"splits\":4,\"max_key\":16,"
            "\"fields\":[\"s:varchar:8\",\"n:int\"]%s}", obj[o],
            o == 0 ? ",\"indexes\":[\"s\",\"n\"]" : "");
        ASSERT_TRUE(run_req(db, req, NULL), "create");
        for (int i = 0; i < (int)(sizeof(rows) / sizeof(rows[0])); i++) {
            snprintf(req, sizeof(req), "{\"mode\":\"insert\",\"dir\":\"default\","
                "\"object\":\"%s\",\"key\":\"k%d\",\"value\":{%s}}", obj[o], i, rows[i]);
            ASSERT_TRUE(run_req(db, req, NULL), "insert");
        }
    }
    static const char *const ops[] = {
        "eq", "neq", "lt", "lte", "gt", "gte", "between", "in", "not_in",
        "like", "not_like", "contains", "not_contains", "starts", "ends",
        "ilike", "inot_like", "icontains", "inot_contains", "istarts", "iends",
    };
    static const char *const fields[] = { "s", "n" };
    for (size_t f = 0; f < 2; f++) {
        for (size_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
            unsigned got[2] = { 0, 0 };
            int ok[2];
            const char *extra = !strcmp(ops[i], "between") ? ",\"value2\":\"\"" : "";
            for (int o = 0; o < 2; o++) {
                snprintf(req, sizeof(req), "{\"mode\":\"find\",\"dir\":\"default\","
                    "\"object\":\"%s\",\"criteria\":[{\"field\":\"%s\",\"op\":\"%s\","
                    "\"value\":\"\"%s}],\"limit\":100}", obj[o], fields[f], ops[i], extra);
                ok[o] = run_req(db, req, &got[o]);
            }
            char msg[128];
            snprintf(msg, sizeof(msg), "%s %s \"\": indexed %#x plain %#x",
                     fields[f], ops[i], got[0], got[1]);
            ASSERT_TRUE(ok[0] == ok[1] && got[0] == got[1], msg);
            snprintf(req, sizeof(req), "{\"mode\":\"find\",\"dir\":\"default\","
                "\"object\":\"fev_idx\",\"criteria\":[{\"field\":\"%s\",\"op\":\"%s\","
                "\"value\":\"\"%s}],\"limit\":1}", fields[f], ops[i], extra);
            ASSERT_TRUE(run_req(db, req, NULL) == ok[0], "same outcome with limit 1");
        }
    }
    /* A failed allocation in the index leaf scan is an error, not a fetch
       under an index lock. */
    atomic_store(&g_shard_test_fail_od_alloc, 1);
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"fev_idx\","
        "\"criteria\":[{\"field\":\"s\",\"op\":\"contains\",\"value\":\"a\"}],"
        "\"limit\":1}", &out, &len);
    ASSERT_EQ_INT(atomic_load(&g_shard_test_fail_od_alloc), 0, "leaf scan reached");
    ASSERT_TRUE(out && strstr(out, "\"error\""), "allocation failure is reported");
    shard_db_free_result(out);
    for (int o = 0; o < 2; o++) {
        snprintf(req, sizeof(req), "{\"mode\":\"drop-object\",\"dir\":\"default\","
            "\"object\":\"%s\"}", obj[o]);
        run_req(db, req, NULL);
    }
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-find-empty-value", test_find_empty_value_run)
