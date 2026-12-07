/* T9 R-2: a rebuild whose re-insert hits the kf growth ceiling reports the
   shard-full text instead of a generic walk failure. Source records are
   inserted with the kf tier seams off; the seams (64 initial, 64 max) are
   armed only before the vacuum, so the rebuilt object's shard is capped. */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "../../db/types.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define RFT_N 60

static char *rft_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int test_rebuild_failure_text(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    free(rft_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    char *r = rft_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rf\",\"splits\":8,"
        "\"max_key\":16,\"fields\":[\"n:int\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create object");
    free(r);

    /* RFT_N keys routed to one kf shard (> 75% of the 64-slot cap). */
    int target = -1, n = 0;
    for (int i = 0; n < RFT_N && i < 20000; i++) {
        char cand[32];
        snprintf(cand, sizeof(cand), "rf-%05d", i);
        uint8_t h[16];
        compute_hash_raw(cand, strlen(cand), h);
        int shard = compute_record_shard(h, 8);
        if (target < 0) target = shard;
        if (shard != target) continue;
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rf\",\"key\":\"%s\","
            "\"value\":{\"n\":%d}}", cand, n);
        r = rft_req(&env, req);
        ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "same-shard insert");
        free(r);
        n++;
    }
    ASSERT_EQ_INT(n, RFT_N, "same-shard keys inserted");

    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(&env, 64, 64), 0, "arm kf tier seams (64, 64)");
    r = rft_req(&env, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"rf\",\"compact\":true}");
    ASSERT_CONTAINS(r, "kf shard full", "rebuild failure names the shard-full cause");
    ASSERT_CONTAINS(r, "original data restored", "rebuild rolled back");
    free(r);
    ASSERT_EQ_INT(test_env_ctl_set_kf_seams(&env, 0, 0), 0, "disarm kf tier seams");
    r = rft_req(&env, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"rf\"}");
    ASSERT_EQ_INT(r ? tu_parse_count(r) : -1, RFT_N, "all records restored");
    free(r);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-rebuild-failure-text", test_rebuild_failure_text)
