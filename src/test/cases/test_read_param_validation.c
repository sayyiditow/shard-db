/* src/test/cases/test_read_param_validation.c
 * Audit slice 11 tasks 2/5 (FKE-4, FKE-5, FKE-6, FKE-9): strict read-mode
 * parameter validation and precise multi-key/fetch errors.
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

static void reqq(TestClient *tc, const char *q, char **r) {
    *r = NULL;
    tc_request(tc, q, r);
}
static int expect_err(TestClient *tc, const char *q, const char *needle,
                      const char *desc) {
    char *r = NULL;
    reqq(tc, q, &r);
    int ok = r && strstr(r, "\"error\"") && strstr(r, needle);
    if (!ok) {
        if (r) fprintf(stderr, "REQ: %s\nRESP: %s\n", q, r);
        ASSERT_TRUE(0, desc);
    } else {
        ASSERT_TRUE(1, desc);
    }
    free(r);
    return ok;
}
static int test_read_param_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r = NULL;
    reqq(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &r); free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rv\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"n:int\",\"s:varchar:16\"]}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "rv object created");
    free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rv\","
        "\"key\":\"k1\",\"value\":{\"n\":7,\"s\":\"hello\"}}", &r);
    ASSERT_CONTAINS(r, "\"status\":\"inserted\"", "rv seeded");
    free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"uobj\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],\"auto_key\":\"uuid\"}",
        &r);
    free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sobj\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"n:int\"],\"auto_key\":\"seq(rv_seq)\"}",
        &r);
    free(r); r = NULL;

    /* ---- FKE-4 / D8: fields strictness and key type ---- */
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"fields\":[\"zz\"]}",
        "unknown field 'zz' in projection", "get unknown projection field");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"fields\":[\"zz\"]}",
        "unknown field 'zz' in projection", "fetch unknown projection field");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"fields\":[\"n+\"]}",
        "unknown field 'n+' in projection", "fetch composite projection trailing plus");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"fields\":5}",
        "fields must be a string or array of field names", "get fields number rejected");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"fields\":[1]}",
        "fields must be a string or array of field names", "fetch fields array non-string rejected");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"fields\":null}",
        "fields must be a string or array of field names", "get fields null rejected");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"fields\":\"n,n\"}",
        "fields must be a string or array of field names", "get duplicate fields rejected");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":5}",
        "key must be a string", "get numeric key rejected");
    expect_err(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"rv\",\"key\":5}",
        "key must be a string", "exists numeric key rejected");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"fields\":[\"n\"]}",
        "fields is not supported with keys", "multi-get fields rejected");

    /* ---- FKE-5 / D9: multi-key granularity, over-long null/false ---- */
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\",5]}",
        "invalid key at index 1: key must be a string", "multi-get non-string element named");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"\"]}",
        "invalid key at index 0: key must not be empty", "multi-get empty key named");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"keys\":\"k1\"}",
        "keys must be an array of strings", "multi-get keys non-array named");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"uobj\","
        "\"keys\":[\"not-a-uuid\"]}",
        "invalid key at index 0: Invalid key for auto_key=uuid",
        "multi-get invalid uuid named");
    expect_err(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"sobj\","
        "\"keys\":[\"01\"]}",
        "invalid key at index 0: Invalid key for auto_key=seq",
        "multi-exists invalid seq named");
    reqq(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\",\"123456789\"]}", &r);
    ASSERT_CONTAINS(r, "\"k1\":", "multi-get over-long: valid key present");
    ASSERT_CONTAINS(r, "\"123456789\":null", "multi-get over-long key answers null");
    free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\",\"123456789\"]}", &r);
    ASSERT_CONTAINS(r, "\"k1\":true", "multi-exists over-long: valid key true");
    ASSERT_CONTAINS(r, "\"123456789\":false", "multi-exists over-long key answers false");
    free(r); r = NULL;
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"cursor\":\"100\"}",
        "invalid cursor", "fetch bad cursor names invalid cursor");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"cursor\":\"k1:8:0:00000000000000000000000000000000\\u0000junk\"}",
        "invalid cursor", "fetch cursor with embedded NUL is invalid");

    /* ---- FKE-6 / D10: format/delimiter validation ---- */
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"format\":\"xml\"}",
        "format must be rows, csv, or dict", "single get format validated");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"format\":\"xml\"}",
        "format must be rows, csv, or dict", "multi get format validated");
    expect_err(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"rv\",\"key\":\"k1\","
        "\"format\":\"xml\"}",
        "format must be rows, csv, or dict", "single exists format validated");
    expect_err(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"format\":null}",
        "format must be rows, csv, or dict", "multi exists format validated");
    expect_err(tc,
        "{\"mode\":\"not-exists\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"format\":\"xml\"}",
        "format must be rows, csv, or dict", "not-exists format validated");
    expect_err(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"format\":\"csv\",\"delimiter\":\"ab\"}",
        "delimiter must be a single character", "multi-get delimiter validated");
    expect_err(tc,
        "{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"rv\","
        "\"keys\":[\"k1\"],\"format\":\"csv\",\"delimiter\":\"\\n\"}",
        "delimiter must be a single character", "multi-exists delimiter validated");
    reqq(tc,
        "{\"mode\":\"keys\",\"dir\":\"default\",\"object\":\"rv\","
        "\"format\":\"rows\"}", &r);
    ASSERT_TRUE(r && r[0] == '[', "keys format rows stays a plain array");
    ASSERT_CONTAINS(r, "\"k1\"", "keys format rows contains key");
    free(r); r = NULL;
    reqq(tc,
        "{\"mode\":\"keys\",\"dir\":\"default\",\"object\":\"rv\","
        "\"format\":\"dict\"}", &r);
    ASSERT_TRUE(r && r[0] == '[', "keys format dict stays a plain array");
    ASSERT_CONTAINS(r, "\"k1\"", "keys format dict contains key");
    free(r); r = NULL;

    /* ---- FKE-9 / D12: fetch rejects criteria/join ---- */
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"criteria\":[{\"field\":\"n\",\"op\":\"eq\",\"value\":\"7\"}]}",
        "fetch does not support criteria; use find", "fetch rejects criteria");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"criteria\":[]}",
        "fetch does not support criteria; use find", "fetch rejects empty criteria");
    expect_err(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"rv\",\"limit\":5,"
        "\"join\":[{\"object\":\"rv\",\"local\":\"n\",\"remote\":\"key\",\"as\":\"x\"}]}",
        "fetch does not support join; use find", "fetch rejects join");

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-read-param-validation", test_read_param_validation_run)
