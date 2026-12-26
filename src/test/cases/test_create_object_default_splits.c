/* test_create_object_default_splits.c — create-object with `splits` omitted
 * creates 4 keyfiles (DEFAULT_SPLITS=4); an explicit splits=8 still works. */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *ds_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = env->port,
                          .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

static int ds_count_kf(const char *db_root, const char *obj, int *out) {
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
    *out = n;
    return 0;
}

static int test_create_object_default_splits_run(void) {
    TestEnv env;
    ASSERT_EQ_INT(test_env_start(&env), 0, "daemon start");

    /* Omitted splits → DEFAULT_SPLITS (4), reported in the reply. */
    char *r = ds_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"dflt\","
        "\"max_key\":16,\"fields\":[\"n:int\"]}");
    ASSERT_NOT_NULL(r, "default create answers");
    ASSERT_CONTAINS(r, "\"splits\":4", "omitted splits defaults to 4");
    free(r);
    int n = -1;
    ASSERT_EQ_INT(ds_count_kf(env.db_root, "dflt", &n), 0, "list kf files");
    ASSERT_EQ_INT(n, 4, "omitted splits creates 4 keyfiles");

    /* Explicit 8 still works. */
    r = ds_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"expl8\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"]}");
    ASSERT_NOT_NULL(r, "explicit-8 create answers");
    ASSERT_CONTAINS(r, "\"splits\":8", "explicit 8 honored");
    free(r);
    ASSERT_EQ_INT(ds_count_kf(env.db_root, "expl8", &n), 0, "list kf files (8)");
    ASSERT_EQ_INT(n, 8, "explicit 8 creates 8 keyfiles");

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-create-object-default-splits",
              test_create_object_default_splits_run)
