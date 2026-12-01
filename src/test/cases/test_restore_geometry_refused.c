/* restore refuses a backup whose splits/max_key differ from the live
 * schema.conf line, even with force:true. Shards are routed by
 * hash % splits, so data restored under an unchanged line with another
 * geometry would be unreachable or mis-routed. The refusal must leave the
 * live object untouched; a matching-geometry forced restore still works. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int backup_ts(TestClient *tc, const char *obj, char *ts, size_t cap) {
    char req[200], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"backup\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    if (tc_request(tc, req, &resp) != 0 || !resp) return -1;
    const char *p = strstr(resp, "\"path\":\"");
    int ok = 0;
    if (p) {
        p += 8;
        const char *q = strchr(p, '"');
        if (q) {
            const char *slash = p;
            for (const char *s = p; s < q; s++) if (*s == '/') slash = s + 1;
            snprintf(ts, cap, "%.*s", (int)(q - slash), slash);
            ok = 1;
        }
    }
    free(resp);
    return ok ? 0 : -1;
}

static char *req(TestClient *tc, const char *json) {
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) return NULL;
    return r;
}

static int test_restore_geometry_refused_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    free(req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    char *r = req(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"geo\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:32\"]}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create object at splits=8");
    free(r);
    for (int i = 1; i <= 3; i++) {
        char q[256];
        snprintf(q, sizeof(q),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"geo\","
            "\"key\":\"k%d\",\"value\":{\"name\":\"n%d\"}}", i, i);
        free(req(tc, q));
    }
    char ts8[64];
    ASSERT_EQ_INT(backup_ts(tc, "geo", ts8, sizeof(ts8)), 0, "backup at splits=8");

    free(req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"geo\","
                 "\"key\":\"k4\",\"value\":{\"name\":\"n4\"}}"));
    r = req(tc, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"geo\",\"splits\":16}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "reshard to splits=16");
    free(r);

    char rq[300];
    snprintf(rq, sizeof(rq),
        "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"geo\","
        "\"from\":\"%s\",\"force\":true}", ts8);
    r = req(tc, rq);
    ASSERT_TRUE(r && strstr(r, "schema mismatch"), "forced restore of a splits=8 backup into splits=16 is refused");
    ASSERT_TRUE(r && !strstr(r, "use force=true"), "the refusal no longer advertises force");
    ASSERT_TRUE(r && strstr(r, "drop"), "the refusal tells the operator to drop and recreate");
    free(r);

    r = req(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"geo\"}");
    ASSERT_TRUE(r && r[0] == '4', "live count unchanged (4)");
    free(r);
    r = req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"geo\",\"key\":\"k4\"}");
    ASSERT_TRUE(r && strstr(r, "n4"), "post-backup record still readable");
    free(r);
    r = req(tc, "{\"mode\":\"describe-object\",\"dir\":\"default\",\"object\":\"geo\"}");
    ASSERT_TRUE(r && strstr(r, "\"splits\":16"), "live geometry still splits=16");
    free(r);

    /* matching geometry with force still restores */
    char ts16[64];
    ASSERT_EQ_INT(backup_ts(tc, "geo", ts16, sizeof(ts16)), 0, "backup at splits=16");
    free(req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"geo\","
                 "\"key\":\"k5\",\"value\":{\"name\":\"n5\"}}"));
    snprintf(rq, sizeof(rq),
        "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"geo\","
        "\"from\":\"%s\",\"force\":true}", ts16);
    r = req(tc, rq);
    ASSERT_TRUE(r && strstr(r, "\"restored\""), "forced restore with matching geometry succeeds");
    free(r);
    r = req(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"geo\"}");
    ASSERT_TRUE(r && r[0] == '4', "matching restore returned the object to 4 records");
    free(r);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-restore-geometry-refused", test_restore_geometry_refused_run)
