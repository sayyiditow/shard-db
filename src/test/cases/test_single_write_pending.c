/* Single insert/update/delete: a write whose OWN marker was published but
 * could not converge replies "durability outcome pending; do not retry
 * blindly". A write that failed at the marker gate (another write's retained
 * marker on the same kf shard) never applied and keeps the retryable
 * "... failed" reply. A published window that replays successfully replies
 * normally. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "shard_test_ctl.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DO(req) do { free(resp); resp = NULL; tc_request(tc, req, &resp); } while (0)
#define PENDING "durability outcome pending; do not retry blindly"

static void mk(TestClient *tc, const char *obj) {
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"tag:varchar:8\",\"n:int\"],\"indexes\":[\"tag\"]}", obj);
    tc_request(tc, req, &resp);
    free(resp);
}

static int test_single_write_pending_run(void) {
    TestEnv env = {0};
    /* This case covers the marker gate. With runtime heal on, the first
       unconverged write pauses writes on the whole object (covered by
       test-full-disk-limited-mode), so the gate would never be reached. */
    setenv("BT_TEST_NO_RUNTIME_HEAL", "1", 1);
    int started = test_env_start(&env);
    unsetenv("BT_TEST_NO_RUNTIME_HEAL");
    if (started != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    mk(tc, "wi"); mk(tc, "wu"); mk(tc, "wd"); mk(tc, "wg"); mk(tc, "wr");

    /* seed for update/delete */
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wu\",\"key\":\"u1\",\"value\":{\"tag\":\"a\",\"n\":1}}");
    ASSERT_CONTAINS(resp, "inserted", "seed update target");
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wd\",\"key\":\"d1\",\"value\":{\"tag\":\"a\",\"n\":1}}");
    ASSERT_CONTAINS(resp, "inserted", "seed delete target");

    /* Retained own window (sticky K fault: the window and its replay both fail). */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K");
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wi\",\"key\":\"i1\",\"value\":{\"tag\":\"a\",\"n\":1}}");
    ASSERT_CONTAINS(resp, PENDING, "insert replies pending");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);

    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K (update)");
    DO("{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"wu\",\"key\":\"u1\",\"value\":{\"n\":2}}");
    ASSERT_CONTAINS(resp, PENDING, "update replies pending");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);

    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K (delete)");
    DO("{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"wd\",\"key\":\"d1\"}");
    ASSERT_CONTAINS(resp, PENDING, "delete replies pending");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);

    /* Marker-gate case: A leaves a retained marker; a later write whose kf
       shard is the same fails at the gate (never applied): retryable failure,
       not pending. Keys on other shards publish their own marker (pending). */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 1), 0, "arm sticky K (gate)");
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wg\",\"key\":\"gA\",\"value\":{\"tag\":\"a\",\"n\":1}}");
    ASSERT_CONTAINS(resp, PENDING, "gate case: first write pending");
    int failed = 0, pending = 0;
    char failed_keys[64][16]; int nfk = 0;
    for (int i = 0; i < 48; i++) {
        char req[256], key[16];
        snprintf(key, sizeof(key), "g%02d", i);
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wg\",\"key\":\"%s\",\"value\":{\"tag\":\"b\",\"n\":2}}", key);
        DO(req);
        if (resp && strstr(resp, PENDING)) pending++;
        else if (resp && strstr(resp, "upsert failed")) { failed++; if (nfk < 64) snprintf(failed_keys[nfk++], 16, "%s", key); }
    }
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    ASSERT_TRUE(failed > 0, "same-shard writes fail at the gate with the retryable reply");
    ASSERT_TRUE(pending > 0, "other-shard writes publish their own marker: pending");
    for (int i = 0; i < nfk; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wg\",\"key\":\"%s\",\"value\":{\"tag\":\"b\",\"n\":2}}", failed_keys[i]);
        DO(req);
        ASSERT_CONTAINS(resp, "inserted", "gate-failed write succeeds on retry once the marker clears");
    }

    /* Published, then replayed successfully: normal reply. */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 1, 0), 0, "arm one-shot K");
    DO("{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wr\",\"key\":\"r1\",\"value\":{\"tag\":\"a\",\"n\":1}}");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "published+replayed window replies normally");
    DO("{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"wr\",\"key\":\"r1\"}");
    ASSERT_CONTAINS(resp, "\"n\":1", "record present after replay");

    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-single-write-pending", test_single_write_pending_run)
