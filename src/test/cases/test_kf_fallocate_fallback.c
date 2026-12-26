#define _GNU_SOURCE
/* kf fallocate is Linux-only; the fallback behavior under test is too. */
#ifdef __linux__
/* test_kf_fallocate_fallback.c — a filesystem without fallocate (the seam
 * injects EOPNOTSUPP into the daemon's kf_alloc_file) falls back to the
 * plain sparse ftruncate: create-object succeeds and the keyfiles stay
 * sparse. Daemon-backed. */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static char *fb_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = env->port,
                          .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

static int test_kf_fallocate_fallback_run(void) {
    TestEnv env;
    ASSERT_EQ_INT(test_env_start(&env), 0, "daemon start");

    /* Arm: the next kf_alloc_file behaves as if fallocate returned
       EOPNOTSUPP (fallback). The fallocate flag stays 0 so every other
       shard of the same create also takes the sparse path — the one-shot
       injection hits exactly one of the eight parallel shard opens, and
       this keeps the on-disk state deterministic on tmpfs (where a real
       fallocate would succeed and commit RAM). */
    ASSERT_EQ_INT(test_env_ctl_set_kf_alloc(&env, EOPNOTSUPP, 0), 0,
                  "arm EOPNOTSUPP");

    char req[512];
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"dd\",\"object\":\"fb\","
             "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:20\"]}");
    char *r = fb_req(&env, req);
    ASSERT_NOT_NULL(r, "create-object answers");
    ASSERT_CONTAINS(r, "\"created\"", "unsupported fs falls back, not fails");
    free(r);

    /* Keyfile stays sparse (the fallback is the plain ftruncate). */
    char kf[600];
    snprintf(kf, sizeof(kf), "%s/dd/fb/data/kf/000.kf", env.db_root);
    struct stat st;
    ASSERT_EQ_INT(stat(kf, &st), 0, "kf 000 exists");
    long long sz = (long long)st.st_size;
    ASSERT_EQ_INT(sz, 24 + 512 * 1024 * 24, "kf 000 is tier-sized");
    ASSERT_TRUE((long long)st.st_blocks * 512 < sz,
                "fallback leaves the keyfile sparse");

    /* Insert still works through the sparse mapping. */
    snprintf(req, sizeof(req),
             "{\"mode\":\"insert\",\"dir\":\"dd\",\"object\":\"fb\","
             "\"key\":\"k1\",\"value\":{\"name\":\"n1\"}}");
    r = fb_req(&env, req);
    ASSERT_NOT_NULL(r, "insert answers");
    ASSERT_TRUE(r && strstr(r, "error") == NULL, "insert succeeds");
    free(r);

    test_env_ctl_set_kf_alloc(&env, 0, 0);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-fallocate-fallback", test_kf_fallocate_fallback_run)
#endif /* __linux__ */
