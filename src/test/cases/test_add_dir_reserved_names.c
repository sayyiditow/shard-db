/* src/test/cases/test_add_dir_reserved_names.c
 * Slice-7 MM-3/MM-9 (docs/plans/2026-12-15-audit-slice7-fixes.md Task 3):
 * add-dir refuses names and states that would make the next startup refuse
 * the whole instance (leading/trailing whitespace, leading '#', names equal
 * to root files, non-directories, dirs holding objects with no schema.conf
 * entry), and registers nothing when it refuses.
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

static char *add_dir(TestClient *tc, const char *name) {
    char req[400];
    snprintf(req, sizeof(req), "{\"mode\":\"add-dir\",\"dir\":\"%s\"}", name);
    return rq(tc, req);
}

static void expect_refused(TestClient *tc, const char *name, const char *dirs_path,
                           const char *before) {
    char desc[200];
    char *resp = add_dir(tc, name);
    snprintf(desc, sizeof(desc), "add-dir [%s] refused", name);
    ASSERT_CONTAINS(resp, "\"error\"", desc);
    free(resp);
    char *after = tu_read_file(dirs_path);
    snprintf(desc, sizeof(desc), "dirs.conf unchanged after refusing [%s]", name);
    ASSERT_TRUE(after && before && strcmp(after, before) == 0, desc);
    free(after);
}

static int test_add_dir_reserved_names_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char dirs_path[300];
    snprintf(dirs_path, sizeof(dirs_path), "%s/dirs.conf", env.db_root);
    char *resp = add_dir(tc, "default"); free(resp);

    /* Names the startup loaders treat specially. */
    char *before = tu_read_file(dirs_path);
    static const char *bad[] = {
        " lead", "trail ", "#x", "tokens.conf", "SCHEMA.CONF", "dirs.conf",
        "allowed_ips.conf", "schema.conf.lock", "dirs.conf.new", "logs",
        "tokens.conf.tmp.1", "db.env",
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++)
        expect_refused(tc, bad[i], dirs_path, before);

    /* A non-directory or dangling link at the root: startup would opendir()
       it and refuse. */
    char p[400];
    snprintf(p, sizeof(p), "%s/afile", env.db_root);
    { FILE *f = fopen(p, "w"); if (f) { fputs("x", f); fclose(f); } }
    expect_refused(tc, "afile", dirs_path, before);
    snprintf(p, sizeof(p), "%s/dangle", env.db_root);
    ASSERT_TRUE(symlink("/nonexistent-shard-db-target", p) == 0, "plant dangling symlink");
    expect_refused(tc, "dangle", dirs_path, before);

    /* A symlink to a directory is a valid tenant. */
    snprintf(p, sizeof(p), "%s/realempty", env.db_root);
    ASSERT_TRUE(mkdir(p, 0755) == 0, "mkdir realempty");
    char link[400];
    snprintf(link, sizeof(link), "%s/linkdir", env.db_root);
    ASSERT_TRUE(symlink(p, link) == 0, "plant dir symlink");
    resp = add_dir(tc, "linkdir");
    ASSERT_CONTAINS(resp, "dir_added", "symlink to a directory accepted");
    free(resp);
    free(before);

    /* Ordinary names. */
    resp = add_dir(tc, "tenant-a");
    ASSERT_CONTAINS(resp, "dir_added", "tenant-a accepted");
    free(resp);
    resp = add_dir(tc, "a.b");
    ASSERT_CONTAINS(resp, "dir_added", "a.b accepted");
    free(resp);
    resp = add_dir(tc, "tenant-a");
    ASSERT_CONTAINS(resp, "dir_exists", "re-add of a registered tenant is dir_exists");
    free(resp);

    /* Moving tenants: an object tree whose schema.conf line is missing. */
    resp = add_dir(tc, "srcdir"); free(resp);
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"srcdir\",\"object\":\"o1\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"]}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "create srcdir/o1");
    free(resp);
    tu_run_cmd("cp -a %s/srcdir %s/moved", env.db_root, env.db_root);
    before = tu_read_file(dirs_path);
    {
        char desc[100] = "add-dir moved refused";
        resp = add_dir(tc, "moved");
        ASSERT_CONTAINS(resp, "\"error\"", desc);
        ASSERT_CONTAINS(resp, "o1", "refusal names the unregistered object");
        free(resp);
        char *after = tu_read_file(dirs_path);
        ASSERT_TRUE(after && before && strcmp(after, before) == 0, "dirs.conf unchanged after moved refusal");
        free(after);
    }
    free(before);

    /* An object dir with data/ but no fields.conf is what startup checks. */
    snprintf(p, sizeof(p), "%s/nofields/obj1/data", env.db_root);
    ASSERT_TRUE(test_mkdir_p(p) == 0, "mkdir nofields/obj1/data");
    resp = add_dir(tc, "nofields");
    ASSERT_CONTAINS(resp, "obj1", "data/-only object dir is refused too");
    free(resp);

    /* Add the schema line (copied from the source tenant) while the daemon
       runs, then the move is accepted and the root restarts cleanly. */
    tu_run_cmd("grep '^srcdir:o1:' %s/schema.conf | sed 's/^srcdir:/moved:/' >> %s/schema.conf",
               env.db_root, env.db_root);
    resp = add_dir(tc, "moved");
    ASSERT_CONTAINS(resp, "dir_added", "moved accepted once its schema line exists");
    free(resp);
    tc_close(tc);
    test_env_stop_keep(&env);
    tu_run_cmd("rm -rf %s/nofields", env.db_root);   /* not registered; fixture dir */
    ASSERT_TRUE(test_env_start_at(&env, env.db_root, env.port) == 0, "daemon restarts cleanly");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-add-dir-reserved-names", test_add_dir_reserved_names_run)
