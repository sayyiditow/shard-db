/* test_splits_4_lifecycle.c — splits=4 is a first-class floor: create,
 * insert, bulk insert, find, count, btree + bitmap index, vacuum,
 * no auto-reshard for a small object, reshard to 8, backup + restore.
 * splits=2 and splits=6 stay refused. Daemon-backed. */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *lc_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = env->port,
                          .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

static int lc_kf_count(const char *db_root, const char *obj) {
    char p[600];
    snprintf(p, sizeof(p), "%s/d/%s/data/kf", db_root, obj);
    DIR *d = opendir(p);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t l = strlen(e->d_name);
        if (l > 3 && strcmp(e->d_name + l - 3, ".kf") == 0) n++;
    }
    closedir(d);
    return n;
}

static int test_splits_4_lifecycle_run(void) {
    TestEnv env;
    ASSERT_EQ_INT(test_env_start(&env), 0, "daemon start");
    char *r;
    int n;

    /* Refusals first: 2 and 6 are not valid floors. */
    r = lc_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"bad2\","
        "\"splits\":2,\"max_key\":16,\"fields\":[\"n:int\"]}");
    ASSERT_NOT_NULL(r, "splits=2 answers");
    ASSERT_CONTAINS(r, "\"error\"", "splits=2 refused");
    free(r);
    r = lc_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"bad6\","
        "\"splits\":6,\"max_key\":16,\"fields\":[\"n:int\"]}");
    ASSERT_NOT_NULL(r, "splits=6 answers");
    ASSERT_CONTAINS(r, "\"error\"", "splits=6 refused");
    ASSERT_CONTAINS(r, "{4, 8, 16", "error lists the new floor");
    free(r);

    /* Create at 4 with btree + bitmap indexes. */
    r = lc_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"life4\","
        "\"splits\":4,\"max_key\":16,"
        "\"fields\":[\"name:varchar:24\",\"n:int\",\"flag:bool\"],"
        "\"indexes\":[\"name\",\"n\",\"flag\"]}");
    ASSERT_NOT_NULL(r, "create life4 answers");
    ASSERT_CONTAINS(r, "\"created\"", "splits=4 object created");
    free(r);
    n = lc_kf_count(env.db_root, "life4");
    ASSERT_EQ_INT(n, 4, "4 keyfiles on disk");

    /* Single + bulk inserts. */
    r = lc_req(&env,
        "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"life4\","
        "\"key\":\"solo\",\"value\":{\"name\":\"solo\",\"n\":1,\"flag\":true}}");
    ASSERT_NOT_NULL(r, "insert answers");
    ASSERT_TRUE(r && strstr(r, "error") == NULL, "single insert ok");
    free(r);

    /* Bulk: 400 records across the 4 shards. */
    {
        const size_t cap = 400 * 128 + 256;
        char *full = malloc(cap);
        ASSERT_NOT_NULL(full, "bulk buffer");
        size_t off = 0;
        ASSERT_EQ_INT(tu_appendf(full, cap, &off,
            "{\"mode\":\"bulk-insert\",\"dir\":\"d\",\"object\":\"life4\",\"records\":["), 0,
            "bulk header fits");
        for (int i = 0; i < 400; i++) {
            ASSERT_EQ_INT(tu_appendf(full, cap, &off,
                "%s{\"key\":\"b%04d\",\"value\":{\"name\":\"n%04d\",\"n\":%d,\"flag\":%s}}",
                i ? "," : "", i, i, i, i % 2 ? "true" : "false"), 0, "bulk row fits");
        }
        ASSERT_EQ_INT(tu_appendf(full, cap, &off, "]}"), 0, "bulk trailer fits");
        r = lc_req(&env, full);
        ASSERT_NOT_NULL(r, "bulk answers");
        ASSERT_TRUE(r && strstr(r, "error") == NULL, "bulk insert ok");
        free(r);
        free(full);
    }

    /* find + count via btree (n) and bitmap (flag). */
    r = lc_req(&env,
        "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"life4\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":390}]}");
    ASSERT_NOT_NULL(r, "count answers");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 10, "count via btree = 10");
    free(r);
    r = lc_req(&env,
        "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"life4\","
        "\"criteria\":[{\"field\":\"flag\",\"op\":\"eq\",\"value\":true}]}");
    ASSERT_NOT_NULL(r, "bitmap count answers");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 201, "count via bitmap = 201 (200 bulk + solo)");
    free(r);
    r = lc_req(&env,
        "{\"mode\":\"find\",\"dir\":\"d\",\"object\":\"life4\","
        "\"criteria\":[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"solo\"}],"
        "\"fields\":[\"name\"]}");
    ASSERT_NOT_NULL(r, "find answers");
    ASSERT_CONTAINS(r, "solo", "find via btree returns the row");
    free(r);

    /* Vacuum (same splits) keeps the object consistent. */
    r = lc_req(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"d\",\"object\":\"life4\"}");
    ASSERT_NOT_NULL(r, "vacuum answers");
    ASSERT_CONTAINS(r, "\"vacuumed\"", "vacuum ok");
    free(r);
    r = lc_req(&env,
        "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"life4\"}");
    ASSERT_NOT_NULL(r, "post-vacuum count answers");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 401, "401 records survive vacuum");
    free(r);

    /* Reshard to 8. */
    r = lc_req(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"d\",\"object\":\"life4\",\"splits\":8}");
    ASSERT_NOT_NULL(r, "reshard answers");
    ASSERT_CONTAINS(r, "\"rebuilt\"", "reshard to 8 ok");
    free(r);
    n = lc_kf_count(env.db_root, "life4");
    ASSERT_EQ_INT(n, 8, "8 keyfiles after reshard");
    r = lc_req(&env,
        "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"life4\","
        "\"criteria\":[{\"field\":\"flag\",\"op\":\"eq\",\"value\":true}]}");
    ASSERT_NOT_NULL(r, "post-reshard bitmap count answers");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 201, "bitmap counts survive reshard");
    free(r);

    /* Backup + restore: capture the backup path's tail (timestamp). */
    r = lc_req(&env,
        "{\"mode\":\"backup\",\"dir\":\"d\",\"object\":\"life4\"}");
    ASSERT_NOT_NULL(r, "backup answers");
    ASSERT_CONTAINS(r, "\"status\":\"backed_up\"", "backup ok");
    char ts[128] = {0};
    if (r) {
        const char *pp = strstr(r, "\"path\":\"");
        if (pp) {
            pp += strlen("\"path\":\"");
            const char *end = strchr(pp, '"');
            if (!end) end = pp + strlen(pp);
            const char *tail = end;
            while (tail > pp && tail[-1] != '/') tail--;
            size_t tl = (size_t)(end - tail);
            if (tl >= sizeof(ts)) tl = sizeof(ts) - 1;
            memcpy(ts, tail, tl);
        }
    }
    free(r);
    ASSERT_TRUE(ts[0] != '\0', "backup timestamp captured");
    /* The backup lives inside the object tree, so the object is NOT
       dropped before restore; restore into the live (non-empty) object
       with force. */
    char restore_req[512];
    snprintf(restore_req, sizeof(restore_req),
             "{\"mode\":\"restore\",\"dir\":\"d\",\"object\":\"life4\","
             "\"from\":\"%s\",\"force\":true}",
             ts);
    r = lc_req(&env, restore_req);
    ASSERT_NOT_NULL(r, "restore answers");
    ASSERT_TRUE(r && strstr(r, "error") == NULL, "restore ok");
    free(r);
    r = lc_req(&env,
        "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"life4\","
        "\"criteria\":[{\"field\":\"flag\",\"op\":\"eq\",\"value\":true}]}");
    ASSERT_NOT_NULL(r, "post-restore count answers");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 201, "records survive backup+restore");
    free(r);

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-splits-4-lifecycle", test_splits_4_lifecycle_run)
