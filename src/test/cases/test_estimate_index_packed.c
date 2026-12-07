/* src/test/cases/test_estimate_index_packed.c
 * E-1 (audit slice 4, T7): estimate-index must read the varchar through the
 * packed-record accessors. The legacy decode (fixed offset + uint16 length
 * prefix) reads garbage on packed records. 50 records with body "abcdefg"
 * have exactly 5 distinct trigrams each (abc bcd cde def efg); a NULL body
 * is not sampled but still counts as a record.
 */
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

static char *eip_req(TestClient *tc, const char *json) {
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) { free(r); return NULL; }
    return r;
}

static int test_estimate_index_packed_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    free(eip_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));
    char *r = eip_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ei\","
                          "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\",\"body:varchar:200\"]}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create packed object");
    free(r);
    for (int i = 0; i < 50; i++) {
        char q[256];
        snprintf(q, sizeof(q), "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ei\","
                               "\"key\":\"k%d\",\"value\":{\"n\":%d,\"body\":\"abcdefg\"}}", i, i);
        r = eip_req(tc, q);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "insert");
        free(r);
    }
    r = eip_req(tc, "{\"mode\":\"estimate-index\",\"dir\":\"default\",\"object\":\"ei\","
                    "\"spec\":\"body:trigram\"}");
    ASSERT_CONTAINS(r, "\"records\":50,", "records=50");
    ASSERT_CONTAINS(r, "\"sample_size\":50,", "sample_size=50");
    ASSERT_CONTAINS(r, "\"avg_distinct_trigrams\":5.0,", "avg_distinct_trigrams=5.0");
    ASSERT_CONTAINS(r, "\"estimated_entries\":250,", "estimated_entries=250");
    free(r);

    r = eip_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ei\","
                    "\"key\":\"knull\",\"value\":{\"n\":99,\"body\":null}}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "insert NULL body");
    free(r);
    r = eip_req(tc, "{\"mode\":\"estimate-index\",\"dir\":\"default\",\"object\":\"ei\","
                    "\"spec\":\"body:trigram\"}");
    ASSERT_CONTAINS(r, "\"records\":51,", "records=51 with the NULL row");
    ASSERT_CONTAINS(r, "\"sample_size\":50,", "NULL body is not sampled");
    ASSERT_CONTAINS(r, "\"avg_distinct_trigrams\":5.0,", "average unchanged by the NULL row");
    ASSERT_CONTAINS(r, "\"estimated_entries\":255,", "estimated_entries=floor(51*5.0)=255");
    free(r);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-estimate-index-packed", test_estimate_index_packed_run)
