/* src/test/cases/test_index_conf_nul_rewriters.c
 *
 * Audit slice 4 follow-up (D15): the index.conf rewriters (remove-field ->
 * drop_indexes_for_fields, rename-field -> rename_indexes_for_field,
 * remove-index -> index_conf_remove_line) must never merge a line holding
 * an embedded NUL byte with the line after it. Such a line is copied through
 * byte-exact (like an over-long line) and every valid spec after it keeps
 * its own line: it is still removed, renamed or kept as the request says.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *nul_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int nul_write(const char *path, const char *data, size_t len) {
    FILE *f = fopen(path, "wb");
    if (!f) return -1;
    int rc = fwrite(data, 1, len, f) == len ? 0 : -1;
    if (fclose(f) != 0) rc = -1;
    return rc;
}

/* Reads the whole file; returns its length or -1. */
static long nul_read(const char *path, char *buf, size_t cap) {
    FILE *f = fopen(path, "rb");
    if (!f) return -1;
    size_t n = fread(buf, 1, cap, f);
    fclose(f);
    return (long)n;
}

static int test_index_conf_nul_rewriters_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    char *r = nul_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    r = nul_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"b:int\",\"c:int\"],"
        "\"indexes\":[\"a\",\"b\",\"c\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create object");
    free(r);
    r = nul_req(&env,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"key\":\"k1\",\"value\":{\"a\":1,\"b\":2,\"c\":3}}");
    ASSERT_CONTAINS(r, "\"status\":\"inserted\"", "insert");
    free(r);
    test_env_stop_keep(&env);

    char conf[PATH_MAX];
    snprintf(conf, sizeof(conf), "%s/default/nulrw/indexes/index.conf", root);
    /* Each NUL line is directly followed by a valid spec. */
    static const char initial[] = "a\nx\0y\nb\nx\0z\nc\n";
    ASSERT_EQ_INT(nul_write(conf, initial, sizeof(initial) - 1), 0,
                  "write index.conf with embedded-NUL lines");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }

    char got[512];
    long n;

    /* remove-field a: drops the "a" line only. */
    r = nul_req(&env,
        "{\"mode\":\"remove-field\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"fields\":[\"a\"]}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "remove-field a succeeds");
    if (r && strstr(r, "\"error\"")) fprintf(stderr, "remove-field reply: %s\n", r);
    free(r);
    static const char after_rm_field[] = "x\0y\nb\nx\0z\nc\n";
    n = nul_read(conf, got, sizeof(got));
    ASSERT_TRUE(n == (long)sizeof(after_rm_field) - 1 &&
                memcmp(got, after_rm_field, (size_t)n) == 0,
                "remove-field keeps NUL lines byte-exact and b, c on their own lines");

    /* rename-field b -> bb: rewrites the "b" line only. */
    r = nul_req(&env,
        "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"old\":\"b\",\"new\":\"bb\"}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "rename-field b succeeds");
    if (r && strstr(r, "\"error\"")) fprintf(stderr, "rename-field reply: %s\n", r);
    free(r);
    static const char after_rename[] = "x\0y\nbb\nx\0z\nc\n";
    n = nul_read(conf, got, sizeof(got));
    ASSERT_TRUE(n == (long)sizeof(after_rename) - 1 &&
                memcmp(got, after_rename, (size_t)n) == 0,
                "rename-field renames b and keeps NUL lines byte-exact");

    /* remove-index c: deletes the "c" line only. */
    r = nul_req(&env,
        "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"field\":\"c\"}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "remove-index c succeeds");
    if (r && strstr(r, "\"error\"")) fprintf(stderr, "remove-index reply: %s\n", r);
    free(r);
    static const char after_rm_index[] = "x\0y\nbb\nx\0z\n";
    n = nul_read(conf, got, sizeof(got));
    ASSERT_TRUE(n == (long)sizeof(after_rm_index) - 1 &&
                memcmp(got, after_rm_index, (size_t)n) == 0,
                "remove-index deletes c and keeps NUL lines byte-exact");

    /* A spec that is only the prefix of a NUL line must not match it. */
    r = nul_req(&env,
        "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"field\":\"x\"}");
    ASSERT_CONTAINS(r, "\"status\":\"not_indexed\"",
                    "remove-index x does not match the NUL line x\\0y");
    free(r);
    n = nul_read(conf, got, sizeof(got));
    ASSERT_TRUE(n == (long)sizeof(after_rm_index) - 1 &&
                memcmp(got, after_rm_index, (size_t)n) == 0,
                "index.conf unchanged by the non-matching remove-index");

    /* The surviving valid index still serves queries. */
    r = nul_req(&env,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"nulrw\","
        "\"criteria\":[{\"field\":\"bb\",\"op\":\"eq\",\"value\":\"2\"}]}");
    ASSERT_CONTAINS(r, "\"key\":\"k1\"", "find through the renamed index");
    free(r);

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-index-conf-nul-rewriters", test_index_conf_nul_rewriters_run)
