/* src/test/cases/test_schema_publish_failure.c
 *
 * Audit slice 5, T4: remove-field and rename-field publish fields.conf with
 * the checked, durable path and follow a forward-only order, so every
 * failure leaves a safe state:
 *   (a) index specs off, (b) fields.conf published, (c) index files moved or
 *   unlinked, (d) new specs published.
 * TEST_BUILD seam SCHEMA_TEST_FAIL_PUBLISH=<which>:<errno>:<skip>:<n>
 * (which = fields | index | sync) fails the chosen publishes. Each scenario
 * restarts the daemon with its own seam value.
 *
 * Base behaviour pinned: fields.conf was written with an unchecked
 * fprintf/fclose and a plain rename (a write error published a truncated
 * file; no failure was ever reported).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static char *spf_req(TestEnv *env, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *spf_req(TestEnv *env, const char *fmt, ...) {
    char q[4096];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); r = NULL; }
    tc_close(tc);
    return r;
}
static int spf_has(const char *r, const char *n) { return r && strstr(r, n) != NULL; }

static char *spf_file(const char *root, const char *obj, const char *rel) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/d/%s/%s", root, obj, rel);
    FILE *f = fopen(p, "rb");
    char *b = calloc(1, 4096);
    if (!b) { if (f) fclose(f); return NULL; }
    if (f) { size_t n = fread(b, 1, 4095, f); b[n] = '\0'; fclose(f); }
    return b;
}

static void spf_mk(TestEnv *env, const char *obj) {
    char *r = spf_req(env, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
                           "\"fields\":[\"name:varchar:20\",\"age:int\",\"tag:varchar:8\"],"
                           "\"indexes\":[\"name\",\"tag:bitmap\",\"name+age\"]}", obj);
    ASSERT_TRUE(spf_has(r, "\"status\":\"created\""), "object created");
    free(r);
    for (int i = 0; i < 8; i++) {
        r = spf_req(env, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"%s\",\"key\":\"k%d\","
                         "\"value\":{\"name\":\"n%d\",\"age\":%d,\"tag\":\"t%d\"}}", obj, i, i % 4, i, i % 3);
        free(r);
    }
}

/* Restart the daemon on the same root/port with SCHEMA_TEST_FAIL_PUBLISH=<v>. */
static int spf_arm(TestEnv *env, const char *root, int port, const char *value) {
    test_env_stop_keep(env);
    tu_run_cmd("grep -v SCHEMA_TEST_FAIL_PUBLISH \"$(dirname '%s')/db.env\" > \"$(dirname '%s')/db.env.tmp\"; "
               "mv \"$(dirname '%s')/db.env.tmp\" \"$(dirname '%s')/db.env\"", root, root, root, root);
    if (value && value[0])
        tu_run_cmd("echo 'export SCHEMA_TEST_FAIL_PUBLISH=%s' >> \"$(dirname '%s')/db.env\"", value, root);
    return test_env_start_at(env, root, port);
}

static int spf_count(TestEnv *env, const char *obj, const char *field, const char *val) {
    char *r = spf_req(env, "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"%s\","
                           "\"criteria\":[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"%s\"}]}", obj, field, val);
    int n = r ? atoi(r) : -1;
    free(r);
    return n;
}

static int test_schema_publish_failure(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    free(spf_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"d\"}"));
    const char *objs[] = { "x1", "x2", "x3", "x4", "x5" };
    for (int i = 0; i < 5; i++) spf_mk(&env, objs[i]);

    /* ---- 1. fields.conf publish fails (twice): both commands refuse, files
       byte-identical, index still answers; seam exhausted -> retries work ---- */
    ASSERT_EQ_INT(spf_arm(&env, root, port, "fields:5:0:2"), 0, "arm fields:5:0:2");
    char *fc0 = spf_file(root, "x1", "fields.conf"), *ic0 = spf_file(root, "x1", "indexes/index.conf");
    char *r = spf_req(&env, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"x1\",\"fields\":[\"tag\"]}");
    ASSERT_TRUE(spf_has(r, "cannot write fields.conf"), "remove-field reports the publish failure");
    free(r);
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x1\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "cannot write fields.conf"), "rename-field reports the publish failure");
    free(r);
    char *fc1 = spf_file(root, "x1", "fields.conf"), *ic1 = spf_file(root, "x1", "indexes/index.conf");
    ASSERT_TRUE(fc0 && fc1 && strcmp(fc0, fc1) == 0, "fields.conf byte-identical after both failures");
    ASSERT_TRUE(ic0 && ic1 && strcmp(ic0, ic1) == 0, "index.conf restored byte-identical after both failures");
    ASSERT_EQ_INT(spf_count(&env, "x1", "name", "n1"), 2, "name index still answers");
    ASSERT_EQ_INT(spf_count(&env, "x1", "tag", "t1"), 3, "bitmap index still answers");
    free(fc0); free(fc1); free(ic0); free(ic1);
    r = spf_req(&env, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"x1\",\"fields\":[\"tag\"]}");
    ASSERT_TRUE(spf_has(r, "\"status\":\"removed\""), "retry of remove-field succeeds (seam exhausted)");
    free(r);
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x1\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "\"status\":\"renamed\""), "retry of rename-field succeeds");
    free(r);
    ASSERT_EQ_INT(spf_count(&env, "x1", "title", "n1"), 2, "renamed index answers");

    /* ---- 2. step (a) publish fails: nothing changed ---- */
    ASSERT_EQ_INT(spf_arm(&env, root, port, "index:5:0:1"), 0, "arm index:5:0:1");
    fc0 = spf_file(root, "x3", "fields.conf"); ic0 = spf_file(root, "x3", "indexes/index.conf");
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x3\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "cannot update index.conf"), "step (a) failure reported");
    free(r);
    fc1 = spf_file(root, "x3", "fields.conf"); ic1 = spf_file(root, "x3", "indexes/index.conf");
    ASSERT_TRUE(fc0 && fc1 && strcmp(fc0, fc1) == 0 && ic0 && ic1 && strcmp(ic0, ic1) == 0,
                "fields.conf and index.conf unchanged after a step (a) failure");
    free(fc0); free(fc1); free(ic0); free(ic1);
    ASSERT_EQ_INT(spf_count(&env, "x3", "name", "n1"), 2, "index still answers");

    /* ---- 3. step (d) publish fails: renamed, unindexed, queries correct,
       add-index restores ---- */
    ASSERT_EQ_INT(spf_arm(&env, root, port, "index:5:1:1"), 0, "arm index:5:1:1");
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x2\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "\"error\"") && spf_has(r, "index specs not restored") && spf_has(r, "title"),
                "step (d) failure reply names the lost specs");
    free(r);
    char *ic = spf_file(root, "x2", "indexes/index.conf");
    ASSERT_TRUE(ic && !strstr(ic, "title") && !strstr(ic, "name"), "no spec names the old or the new name");
    free(ic);
    ASSERT_EQ_INT(spf_count(&env, "x2", "title", "n1"), 2, "queries through the new name are correct (scan)");
    r = spf_req(&env, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"x2\",\"field\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "\"status\":\"indexed\""), "add-index title restores the index");
    free(r);
    ASSERT_EQ_INT(spf_count(&env, "x2", "title", "n1"), 2, "indexed count correct");

    /* ---- 4. step (a) publishes but the parent sync is unconfirmed: continue
       with a warning ---- */
    ASSERT_EQ_INT(spf_arm(&env, root, port, "sync:0:0:1"), 0, "arm sync:0:0:1");
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x4\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "\"status\":\"renamed\"") && spf_has(r, "directory sync unconfirmed"),
                "rc>0 at step (a): rename continues with a warning");
    free(r);
    ic = spf_file(root, "x4", "indexes/index.conf");
    ASSERT_TRUE(ic && strstr(ic, "title") && !strstr(ic, "name"), "new specs published, no old-name spec");
    free(ic);
    ASSERT_EQ_INT(spf_count(&env, "x4", "title", "n1"), 2, "indexed count correct after the continue");

    /* ---- 5. step (d) publishes with an unconfirmed sync: success + warning ---- */
    ASSERT_EQ_INT(spf_arm(&env, root, port, "sync:0:1:1"), 0, "arm sync:0:1:1");
    r = spf_req(&env, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"x5\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(spf_has(r, "\"status\":\"renamed\"") && spf_has(r, "directory sync unconfirmed"),
                "rc>0 at step (d): success with a warning");
    free(r);
    r = spf_req(&env, "{\"mode\":\"describe-object\",\"dir\":\"d\",\"object\":\"x5\"}");
    ASSERT_TRUE(spf_has(r, "\"title\"") && !spf_has(r, "\"name\":\"name\""), "describe shows the new name (caches invalidated)");
    free(r);

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-schema-publish-failure", test_schema_publish_failure)
