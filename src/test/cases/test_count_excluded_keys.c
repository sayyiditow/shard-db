/* src/test/cases/test_count_excluded_keys.c
 * FC-3 / D4: count honours excludedKeys (string and array), matching find's
 * row count across count paths, with duplicates, missing/non-matching keys,
 * malformed/over-long keys and auto-key objects.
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

static int count_rows_in_find(const char *resp) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    int n = 0;
    const char *p = resp;
    while ((p = strstr(p, "\"key\":\"")) != NULL) { n++; p += 7; }
    return n;
}

static void check_pair(TestClient *tc, const char *obj, const char *criteria,
                       const char *excl_part, const char *desc) {
    char req[2048];
    char *resp = NULL;
    int expect_find;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"%s\",\"criteria\":%s%s,\"limit\":1000}",
        obj, criteria, excl_part);
    tc_request(tc, req, &resp);
    expect_find = count_rows_in_find(resp);
    char d1[256];
    snprintf(d1, sizeof(d1), "%s: find not error", desc);
    ASSERT_TRUE(expect_find >= 0, d1);
    free(resp); resp = NULL;

    snprintf(req, sizeof(req),
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\",\"criteria\":%s%s}",
        obj, criteria, excl_part);
    tc_request(tc, req, &resp);
    char ebuf[64];
    snprintf(ebuf, sizeof(ebuf), "%d\n", expect_find);
    char d2[256];
    snprintf(d2, sizeof(d2), "%s: count=%s find=%d resp=%s", desc,
             ebuf, expect_find, resp ? resp : "(null)");
    ASSERT_EQ_STR(resp, ebuf, d2);
    free(resp); resp = NULL;
}

static void insert_rows(TestClient *tc, const char *obj, int n) {
    char body[65536]; size_t off = 0;
    body[off++] = '{';
    for (int i = 0; i < n; i++) {
        int k = snprintf(body + off, sizeof(body) - off,
            "%s\"k%02d\":{\"n\":%d,\"s\":\"%s\",\"t\":%d}",
            i ? "," : "", i, i % 5, (i % 2 == 0) ? "alpha" : "beta", i % 3);
        off += (size_t)k;
    }
    body[off++] = '}';
    body[off] = '\0';
    char *req = malloc(off + 512);
    if (!req) return;
    snprintf(req, off + 512,
        "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\",\"records\":%s}",
        obj, body);
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(resp); free(req);
}

static int test_count_excluded_keys_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-count-excluded-keys: daemon spawn failed\n");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;

    const char *objs[2] = { "ce_u", "ce_i" };
    const char *idxs[2] = { "", ",\"indexes\":[\"n\",\"s\",\"t\"]" };
    for (int o = 0; o < 2; o++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\",\"s:varchar:16\",\"t:int\"]%s}",
            objs[o], idxs[o]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
        free(resp); resp = NULL;
        insert_rows(tc, objs[o], 50);
    }

    const char *crit_parts[] = {
        "[]",
        "[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"2\"}]",
        "[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"1\"},{\"field\":\"s\",\"op\":\"eq\",\"value\":\"alpha\"}]",
        "{\"or\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"0\"},{\"field\":\"s\",\"op\":\"eq\",\"value\":\"beta\"}]}",
        "[{\"field\":\"s\",\"op\":\"regex\",\"value\":\"^al\"}]",
    };
    const char *crit_desc[] = { "empty", "single-leaf", "intersect", "or", "regex" };
    const char *excl_parts[] = {
        "",
        ",\"excludedKeys\":[\"k02\",\"k07\",\"k00\"]",
        ",\"excludedKeys\":\"k02,k07,k00\"",
        ",\"excludedKeys\":[\"k02\",\"k02\",\"k07\",\"k07\"]",
        ",\"excludedKeys\":[\"k02\",\"no-such-key\",\"k07\"]",
        ",\"excludedKeys\":[\"no-such-a\",\"no-such-b\"]",
        ",\"excludedKeys\":\"k02,k00\"",
    };
    for (int o = 0; o < 2; o++) {
        for (int ci = 0; ci < 5; ci++) {
            for (int ei = 0; ei < 7; ei++) {
                char desc[256];
                snprintf(desc, sizeof(desc), "%s %s excl%d",
                         objs[o], crit_desc[ci], ei);
                check_pair(tc, objs[o], crit_parts[ci], excl_parts[ei], desc);
            }
        }
    }

    /* Undecodable excluded key mirrors find's error. */
    {
        char req[512];
        const char *bad = ",\"excludedKeys\":[\"bad\\ud800\"]";
        tc_request(tc,
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"ce_u\","
            "\"criteria\":[],\"excludedKeys\":[\"bad\\ud800\"]}", &resp);
        ASSERT_CONTAINS(resp, "\"error\":\"invalid key\"",
                        "count undecodable excludedKeys -> invalid key");
        free(resp); resp = NULL;
        (void)req; (void)bad;
    }

    /* Auto-key uuid object. */
    {
        char req[512];
        tc_request(tc,
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ce_uuid\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],"
            "\"indexes\":[\"n\"],\"auto_key\":\"uuid\"}", &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "create uuid auto_key");
        free(resp); resp = NULL;
        const char *uuid_keys[6] = {
            "00000000-0000-4000-8000-000000000001",
            "00000000-0000-4000-8000-000000000002",
            "00000000-0000-4000-8000-000000000003",
            "00000000-0000-4000-8000-000000000004",
            "00000000-0000-4000-8000-000000000005",
            "00000000-0000-4000-8000-000000000006",
        };
        for (int i = 0; i < 6; i++) {
            snprintf(req, sizeof(req),
                "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"ce_uuid\","
                "\"key\":\"%s\",\"value\":{\"n\":%d}}", uuid_keys[i], i % 3);
            tc_request(tc, req, &resp);
            ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "insert uuid key");
            free(resp); resp = NULL;
        }
        check_pair(tc, "ce_uuid", "[]",
            ",\"excludedKeys\":[\"00000000-0000-4000-8000-000000000001\","
            "\"00000000-0000-4000-8000-000000000001\","
            "\"00000000-0000-4000-8000-000000000003\"]",
            "uuid array dup");
        check_pair(tc, "ce_uuid", "[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"0\"}]",
            ",\"excludedKeys\":\"00000000-0000-4000-8000-000000000003\"",
            "uuid string criteria");
        check_pair(tc, "ce_uuid", "[]",
            ",\"excludedKeys\":[\"not-a-uuid\","
            "\"00000000-0000-4000-8000-000000000001\","
            "\"00000000-0000-4000-8000-000000000001-extra-overlong\"]",
            "uuid malformed/overlong");
        /* Non-canonical case: find compares wire strings exactly, so the
         * uppercase spelling excludes nothing; count must agree. */
        check_pair(tc, "ce_uuid", "[]",
            ",\"excludedKeys\":[\"00000000-0000-4000-8000-00000000000A\"]",
            "uuid malformed hex/case");
    }

    /* Auto-key seq object. */
    {
        char req[512];
        tc_request(tc,
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"ce_seq\","
            "\"splits\":8,\"max_key\":8,\"fields\":[\"n:int\"],"
            "\"indexes\":[\"n\"],\"auto_key\":\"seq(myseq)\"}", &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "create seq auto_key");
        free(resp); resp = NULL;
        for (int i = 1; i <= 6; i++) {
            snprintf(req, sizeof(req),
                "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"ce_seq\","
                "\"key\":\"%d\",\"value\":{\"n\":%d}}", i, i % 3);
            tc_request(tc, req, &resp);
            ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "insert seq key");
            free(resp); resp = NULL;
        }
        check_pair(tc, "ce_seq", "[]",
            ",\"excludedKeys\":[\"1\",\"1\",\"3\"]", "seq array dup");
        check_pair(tc, "ce_seq", "[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"0\"}]",
            ",\"excludedKeys\":\"3,1\"", "seq string criteria");
        check_pair(tc, "ce_seq", "[]",
            ",\"excludedKeys\":[\"notanumber\",\"2\",\"999999999999999999999999999\"]",
            "seq malformed/overlong");
        check_pair(tc, "ce_seq", "[]",
            ",\"excludedKeys\":[\"02\",\"5\"]", "seq leading-zero malformed");
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-count-excluded-keys", test_count_excluded_keys_run)
