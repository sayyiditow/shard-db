/* Small audit-minor regressions: rename-field refuses an embedded NUL in a
 * field name (it used to truncate and rename a different field), and the
 * object lock refuses a key that would not fit its buffer (a truncated key
 * would let two objects share one lock). */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int test_audit_minors_rename_nul_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rn\",\"splits\":8,\"max_key\":16,"
                   "\"fields\":[\"a:int\",\"b:int\"]}", &resp);
    free(resp); resp = NULL;

    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\\u0000x\",\"new\":\"c\"}", &resp);
    ASSERT_CONTAINS(resp, "invalid field name", "NUL in old name refused");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\",\"new\":\"c\\u0000x\"}", &resp);
    ASSERT_CONTAINS(resp, "invalid field name", "NUL in new name refused");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"describe-object\",\"dir\":\"default\",\"object\":\"rn\"}", &resp);
    ASSERT_CONTAINS(resp, "\"a\"", "field a was not renamed");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"rn\","
                   "\"old\":\"a\",\"new\":\"c\"}", &resp);
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "a plain rename still works");
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-audit-minors-rename-nul", test_audit_minors_rename_nul_run)

static int test_audit_minors_objlock_key_run(void) {
    /* A legal long root (dir 64 + object 255 under a 600-byte root) must lock, and
       two objects that differ only past byte 511 must not share a lock. */
    char longroot[600];
    memset(longroot, 'r', sizeof longroot - 1);
    longroot[sizeof longroot - 1] = '\0';
    char objA[256], objB[256];
    memset(objA, 'o', 254); objA[254] = 'a'; objA[255] = '\0';
    memset(objB, 'o', 254); objB[254] = 'b'; objB[255] = '\0';
    ASSERT_EQ_INT(objlock_wrlock(longroot, objA), 0, "long key locks (not truncated away)");
    int tr = objlock_try_rdlock(longroot, objB);
    ASSERT_EQ_INT(tr, 0,
                  "an object differing only in the tail has its own lock (a shared lock would be held for write)");
    if (tr == 0) objlock_rdunlock(longroot, objB);   /* never unlock a lock we did not get */
    objlock_wrunlock(longroot, objA);
    /* beyond any legal key the lock is refused, never truncated */
    char absurd[PATH_MAX + 400];
    memset(absurd, 'x', sizeof absurd - 1);
    absurd[sizeof absurd - 1] = '\0';
    errno = 0;
    ASSERT_EQ_INT(objlock_rdlock(absurd, "a"), -1, "absurd key refused");
    ASSERT_EQ_INT(errno, ENAMETOOLONG, "refusal reports ENAMETOOLONG");
    objlock_rdunlock(absurd, "a");   /* no lock was taken: must be a harmless no-op */
    ASSERT_EQ_INT(objlock_rdlock("short-root", "a"), 0, "a normal key still locks");
    objlock_rdunlock("short-root", "a");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-audit-minors-objlock-key", test_audit_minors_objlock_key_run)
