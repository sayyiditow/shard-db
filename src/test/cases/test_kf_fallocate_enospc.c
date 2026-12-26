/* test_kf_fallocate_enospc.c — a kf allocation failure fails create-object
 * loudly and rolls the half-created object back: no object tree, no
 * schema.conf line, no fields.conf, the tenant dirs.conf line stays (it is
 * shared by the tenant), the client sees exactly one JSON reply, and a
 * retry after disarming the seam succeeds. Daemon-backed (the rollback runs
 * inside the daemon's create-object path). */
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static char *en_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = env->port,
                          .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

static int en_file_exists(const char *path) {
    struct stat st;
    return stat(path, &st) == 0;
}

static int en_schema_has(const char *db_root, const char *obj) {
    char p[512], line[256];
    snprintf(p, sizeof(p), "%s/schema.conf", db_root);
    FILE *f = fopen(p, "r");
    if (!f) return 0;
    int found = 0;
    while (fgets(line, sizeof(line), f)) {
        /* dir:object:... — match the object field. */
        char *t = strchr(line, ':');
        if (!t) continue;
        char *t2 = strchr(t + 1, ':');
        if (!t2) continue;
        if ((size_t)(t2 - t - 1) == strlen(obj) &&
            strncmp(t + 1, obj, strlen(obj)) == 0) { found = 1; break; }
    }
    fclose(f);
    return found;
}

static int en_dirs_has(const char *db_root, const char *dir) {
    char p[512], line[256];
    snprintf(p, sizeof(p), "%s/dirs.conf", db_root);
    FILE *f = fopen(p, "r");
    if (!f) return 0;
    int found = 0;
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\r\n")] = '\0';
        if (strcmp(line, dir) == 0) { found = 1; break; }
    }
    fclose(f);
    return found;
}

static int test_kf_fallocate_enospc_run(void) {
    TestEnv env;
    ASSERT_EQ_INT(test_env_start(&env), 0, "daemon start");
    const char *db_root = env.db_root;

    ASSERT_EQ_INT(test_env_ctl_set_kf_alloc(&env, ENOSPC, 0), 0,
                  "arm one-shot ENOSPC");

    char req[512], path[600];
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"dd\",\"object\":\"roll\","
             "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:20\"]}");
    char *r = en_req(&env, req);
    ASSERT_NOT_NULL(r, "create-object answers");
    ASSERT_CONTAINS(r, "\"error\"", "create-object reports an error");
    /* Exactly one JSON reply: one line, one error object. */
    int lines = 0;
    if (r) for (const char *p = r; *p; p++) if (*p == '\n') lines++;
    ASSERT_EQ_INT(lines, 1, "exactly one reply line (rollback emitted nothing)");
    free(r);

    snprintf(path, sizeof(path), "%s/dd/roll", db_root);
    ASSERT_TRUE(!en_file_exists(path), "object tree gone");
    snprintf(path, sizeof(path), "%s/dd/roll/fields.conf", db_root);
    ASSERT_TRUE(!en_file_exists(path), "fields.conf gone");
    ASSERT_TRUE(!en_schema_has(db_root, "roll"), "schema.conf line gone");
    ASSERT_TRUE(en_dirs_has(db_root, "dd"), "dirs.conf tenant line untouched");

    /* Disarm and retry: the same name creates cleanly. */
    ASSERT_EQ_INT(test_env_ctl_set_kf_alloc(&env, 0, 0), 0, "disarm");
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"dd\",\"object\":\"roll\","
             "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:20\"]}");
    r = en_req(&env, req);
    ASSERT_NOT_NULL(r, "retry answers");
    ASSERT_CONTAINS(r, "\"created\"", "retry creates the object");
    free(r);

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-kf-fallocate-enospc", test_kf_fallocate_enospc_run)
