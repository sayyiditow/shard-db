/* src/test/cases/test_sequence_name_validation.c
 * Slice-7 MM-1: the `sequence` mode used its `name` unvalidated as a
 * filename, so a tenant token could read/advance/overwrite other files
 * (docs/plans/2026-12-15-audit-slice7-fixes.md Task 1). Names are now
 * checked at the creation sites (sequence mode, create-object auto_key,
 * create/add-field defaults); load-time paths keep accepting legacy names.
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
#include <sys/stat.h>
#include <unistd.h>

static char *rq(TestClient *tc, const char *json) {
    char *resp = NULL;
    tc_request(tc, json, &resp);
    return resp;
}

static void seq_bad(TestClient *tc, const char *name, const char *action,
                    const char *desc) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
        "\"name\":\"%s\",\"action\":\"%s\"}", name, action);
    char *resp = rq(tc, req);
    ASSERT_CONTAINS(resp, "\"error\"", desc);
    free(resp);
}

static int write_sentinel(const char *path) {
    FILE *f = fopen(path, "w");
    if (!f) return -1;
    fputs("SENTINEL-DO-NOT-TOUCH\n", f);
    fclose(f);
    return 0;
}

static int sentinel_intact(const char *path) {
    char *c = tu_read_file(path);
    int ok = c && strcmp(c, "SENTINEL-DO-NOT-TOUCH\n") == 0;
    free(c);
    return ok;
}

static int test_sequence_name_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp;
    resp = rq(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"); free(resp);
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sq\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"]}");
    free(resp);

    char sentinel_root[300], sentinel_default[300], sentinel_obj[300];
    snprintf(sentinel_root, sizeof(sentinel_root), "%s/sentinel.txt", env.db_root);
    snprintf(sentinel_default, sizeof(sentinel_default), "%s/default/sentinel.txt", env.db_root);
    snprintf(sentinel_obj, sizeof(sentinel_obj), "%s/default/sq/sentinel.txt", env.db_root);
    ASSERT_TRUE(write_sentinel(sentinel_root) == 0, "plant root sentinel");
    ASSERT_TRUE(write_sentinel(sentinel_default) == 0, "plant tenant sentinel");
    ASSERT_TRUE(write_sentinel(sentinel_obj) == 0, "plant object sentinel");

    /* Traversal stimuli: each of these overwrote a file outside
       <obj>/metadata/sequences/ before the fix. */
    static const char *actions[] = { "next", "reset", "current", "next-batch" };
    static const char *bad_names[] = {
        "../x", "a/b", "..", ".hidden", "x.lock", "x.tmp.1", "a:b", "a\\\\b",
        "../../../../sentinel.txt", "../../../sentinel.txt", "../../sentinel.txt",
        "a\\\"b", "",
    };
    for (size_t n = 0; n < sizeof(bad_names) / sizeof(bad_names[0]); n++)
        for (size_t a = 0; a < sizeof(actions) / sizeof(actions[0]); a++) {
            char desc[200];
            snprintf(desc, sizeof(desc), "name [%s] action %s refused",
                     bad_names[n], actions[a]);
            seq_bad(tc, bad_names[n], actions[a], desc);
        }
    {
        char longname[200];
        memset(longname, 'a', 129); longname[129] = '\0';
        seq_bad(tc, longname, "next", "129-byte name refused");
    }
    ASSERT_TRUE(sentinel_intact(sentinel_root), "root sentinel intact");
    ASSERT_TRUE(sentinel_intact(sentinel_default), "tenant sentinel intact");
    ASSERT_TRUE(sentinel_intact(sentinel_obj), "object sentinel intact");

    /* The text protocol shares cmd_sequence: same refusal, same sentinel. */
    {
        char *r = rq(tc, "sequence\tsq\t../../../../sentinel.txt\treset");
        ASSERT_TRUE(r != NULL, "text protocol answered");
        ASSERT_TRUE(r && (strstr(r, "error") || strstr(r, "Error")),
                    "text protocol traversal name refused");
        free(r);
        ASSERT_TRUE(sentinel_intact(sentinel_root), "root sentinel intact after text protocol");
    }

    /* A refused name creates nothing: no sequences dir entries named x.lock etc. */
    {
        char p[400];
        snprintf(p, sizeof(p), "%s/default/sq/metadata/sequences/x.lock", env.db_root);
        ASSERT_TRUE(!tu_file_exists(p), "refused x.lock created no file");
    }

    /* Valid names still work. */
    resp = rq(tc,
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
        "\"name\":\"inv_1\",\"action\":\"next\"}");
    ASSERT_CONTAINS(resp, "\"value\":1", "valid next works");
    free(resp);
    resp = rq(tc,
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
        "\"name\":\"inv_1\",\"action\":\"current\"}");
    ASSERT_CONTAINS(resp, "\"value\":1", "valid current works");
    free(resp);
    resp = rq(tc,
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
        "\"name\":\"inv_1\",\"action\":\"reset\"}");
    ASSERT_CONTAINS(resp, "\"value\":0", "valid reset works");
    free(resp);

    /* Creation sites refuse the dangerous names. */
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ak\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"name:varchar:16\"],"
        "\"auto_key\":\"seq(..)\"}");
    ASSERT_CONTAINS(resp, "\"error\"", "create-object auto_key=seq(..) refused");
    free(resp);
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"fd\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"sid:long:default=seq(.x)\"]}");
    ASSERT_CONTAINS(resp, "\"error\"", "create-object field default=seq(.x) refused");
    free(resp);
    resp = rq(tc,
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"sq\","
        "\"fields\":[\"sid:long:default=seq(.x)\"]}");
    ASSERT_CONTAINS(resp, "\"error\"", "add-field default=seq(.x) refused");
    free(resp);

    /* Compat: a hand-written field default with a legacy name must keep
       loading and inserting. Build the object with a safe name, stop the
       daemon, rewrite fields.conf to the legacy name, restart. */
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"legacy\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\",\"sid:long:default=seq(okname)\"]}");
    free(resp);
    tc_close(tc);
    test_env_stop_keep(&env);
    {
        char fc[400];
        snprintf(fc, sizeof(fc), "%s/default/legacy/fields.conf", env.db_root);
        char *c = tu_read_file(fc);
        ASSERT_TRUE(c && strstr(c, "seq(okname)"), "fields.conf carries the default");
        if (c) {
            tu_run_cmd("sed -i 's/seq(okname)/seq(.x)/' %s", fc);
            free(c);
        }
    }
    ASSERT_TRUE(test_env_start_at(&env, env.db_root, env.port) == 0, "restart after hand edit");
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect");
    if (tc) {
        resp = rq(tc,
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"legacy\","
            "\"key\":\"k1\",\"value\":{\"name\":\"n1\"}}");
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "insert with legacy-named seq default still works");
        free(resp);
        resp = rq(tc,
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"legacy\",\"key\":\"k1\"}");
        ASSERT_CONTAINS(resp, "\"sid\":1", "legacy default assigned");
        free(resp);
        tc_close(tc);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-sequence-name-validation", test_sequence_name_validation_run)
