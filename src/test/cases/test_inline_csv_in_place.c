/* Inline CSV `data` is decoded inside the server's request buffer
 * (docs/plans/2026-12-30-inline-csv-in-place.md): the rows must not change, the
 * embedded API's const request must not be modified, and the slow-query log
 * still shows the request as sent. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <errno.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define OBJ "\"dir\":\"default\",\"object\":\"csv\""
#define CREATE "{\"mode\":\"create-object\"," OBJ ",\"splits\":8,\"max_key\":16," \
               "\"fields\":[\"s:varchar:64\",\"n:int\"]}"
#define TABBED "{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"delimiter\":\"\\t\",\"data\":\""

static void expect(TestClient *tc, const char *req, const char *want, const char *what) {
    char *resp = NULL;
    int rc = tc_request(tc, req, &resp);
    int ok = rc == 0 && resp && strstr(resp, want);
    ASSERT_TRUE(ok, what);
    if (!ok) TAP_DIAG("# response: %s\n", resp ? resp : "(none)");
    free(resp);
}

static void get_is(TestClient *tc, const char *key, const char *want, const char *what) {
    char req[256];
    snprintf(req, sizeof(req), "{\"mode\":\"get\"," OBJ ",\"key\":\"%s\"}", key);
    expect(tc, req, want, what);
}

static int test_inline_escapes(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) { ASSERT_TRUE(0, "start daemon"); return 1; }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (tc) {
        expect(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", "\"status\"", "add dir");
        expect(tc, CREATE, "\"status\":\"created\"", "create object");
        int before = test_env_ctl_get_inline_in_place(&env);

        expect(tc, TABBED "k1\\ta\\\\b\\t1\\nk2\\tsay \\\"hi\\\"\\t2\\n"
                   "k3\\ta\\/b\\t3\\nk4\\t\\u00e9\\ud83d\\ude00\xc3\xa9\\t4\\n\"}",
               "\"inserted\":4", "insert escaped payload");
        get_is(tc, "k1", "\"s\":\"a\\\\b\",\"n\":1", "backslash value");
        get_is(tc, "k2", "\"s\":\"say \\\"hi\\\"\",\"n\":2", "quoted value");
        get_is(tc, "k3", "\"s\":\"a/b\",\"n\":3", "slash value");
        get_is(tc, "k4", "\"s\":\"\xc3\xa9\xf0\x9f\x98\x80\xc3\xa9\",\"n\":4", "unicode value");

        expect(tc, "{\"mode\":\"bulk-update-delimited\"," OBJ ",\"delimiter\":\"\\t\","
                   "\"data\":\"k1\\tc\\\\d\\t11\\nk4\\t\\u00fc\\t14\\n\"}",
               "\"updated\":2", "update escaped payload");
        get_is(tc, "k1", "\"s\":\"c\\\\d\",\"n\":11", "updated backslash value");
        get_is(tc, "k4", "\"s\":\"\xc3\xbc\",\"n\":14", "updated unicode value");

        ASSERT_EQ_INT(test_env_ctl_get_inline_in_place(&env) - before, 2,
                      "both inline requests decoded in place");

        expect(tc, TABBED "k8\\tx\\t8\\nk9\\t\\x\\t9\\n\"}",
               "{\"error\":\"invalid data\"}", "bad escape refused");
        expect(tc, TABBED "k8\\tx\\t8\\nk9\\t\\ud800\\t9\\n\"}",
               "{\"error\":\"invalid data\"}", "lone surrogate refused");
        get_is(tc, "k8", "Not found", "nothing written by a refused request");
        ASSERT_EQ_INT(test_env_ctl_get_inline_in_place(&env) - before, 2,
                      "refused requests are not counted");
        expect(tc, TABBED "k8\\tx\\t8\\n\"}", "\"inserted\":1", "connection still usable");
        tc_close(tc);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-inline-csv-in-place", test_inline_escapes)

static int test_inline_embedded(void) {
    ShardDb *db = test_get_process_db();
    ASSERT_NOT_NULL(db, "process db");
    if (!db) return 1;
    char *r = NULL;
    tu_pdb_request(db, "{\"mode\":\"add-dir\",\"dir\":\"icsv\"}", &r);
    shard_db_free_result(r); r = NULL;
    tu_pdb_request(db, "{\"mode\":\"create-object\",\"dir\":\"icsv\",\"object\":\"csv\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"s:varchar:64\"]}", &r);
    shard_db_free_result(r); r = NULL;
    static const char request[] =
        "{\"mode\":\"bulk-insert-delimited\",\"dir\":\"icsv\",\"object\":\"csv\","
        "\"data\":\"k1,a\\\\b\\n\"}";
    char copy[sizeof(request)];
    memcpy(copy, request, sizeof(request));
    size_t len = 0;
    ASSERT_EQ_INT(shard_db_query(db, copy, &r, &len), 0, "embedded request");
    ASSERT_TRUE(r && strstr(r, "\"inserted\":1"), "embedded insert");
    ASSERT_TRUE(memcmp(copy, request, sizeof(request)) == 0, "embedded request unchanged");
    shard_db_free_result(r);
    tu_pdb_drop_object(db, "icsv", "csv");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-inline-csv-embedded", test_inline_embedded)

static void stop_daemon(pid_t pid) {
    if (pid <= 0) return;
    (void)kill(pid, SIGTERM);
    int status = 0;
    for (int i = 0; i < 100; i++) {
        pid_t w = waitpid(pid, &status, WNOHANG);
        if (w == pid || (w < 0 && errno == ECHILD)) return;
        usleep(100000);
    }
    (void)kill(pid, SIGKILL);
    while (waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
}

static TestClient *connect_ready(int port) {
    TestClientCfg cfg = { .port = port, .connect_timeout_ms = 200, .io_timeout_ms = 30000 };
    for (int i = 0; i < 100; i++) {
        TestClient *tc = tc_connect(&cfg);
        if (tc) return tc;
        usleep(50000);
    }
    return NULL;
}

/* The `query=` text of the slow log line for the inline request, or 0. */
static int slow_line(const char *logs, char *line, size_t cap) {
    char cmd[PATH_MAX + 128];
    snprintf(cmd, sizeof(cmd),
             "grep -h 'mode=bulk-insert-delimited' %s/*-slow.log 2>/dev/null", logs);
    FILE *f = popen(cmd, "r");
    if (!f) return 0;
    int got = fgets(line, (int)cap, f) != NULL;
    pclose(f);
    return got;
}

static int test_inline_slow_log(void) {
    char base[] = "/tmp/shard-db-inline-slow-XXXXXX";
    if (!mkdtemp(base)) { ASSERT_TRUE(0, "mkdtemp"); return 1; }
    char path[PATH_MAX], root[PATH_MAX], logs[PATH_MAX], marker[PATH_MAX], bin[PATH_MAX];
    int port = test_pick_port();
    snprintf(root, sizeof(root), "%s/root", base);
    snprintf(logs, sizeof(logs), "%s/logs", base);
    snprintf(marker, sizeof(marker), "%s/default/.schema-wrlock-test-delay-csv.active", root);
    mkdir(root, 0755);
    snprintf(path, sizeof(path), "%s/db.env", base);
    FILE *ef = fopen(path, "w");
    ASSERT_NOT_NULL(ef, "write db.env");
    if (!ef) { test_rm_rf(base); return 1; }
    fprintf(ef, "DB_ROOT=%s\nPORT=%d\nTIMEOUT=0\nTHREADS=4\nFCACHE_MAX=4096\nTLS_ENABLE=0\n"
                "LOG_DIR=%s\nLOG_LEVEL=3\nSLOW_QUERY_MS=100\nSCHEMA_WRLOCK_TEST_DELAY_MS=2000\n",
            root, port, logs);
    fclose(ef);
    if (port < 0 || !realpath("./build/bin/shard-db", bin)) {
        ASSERT_TRUE(0, "port and shard-db binary");
        test_rm_rf(base);
        return 1;
    }
    pid_t pid = fork();
    if (pid == 0) {
        if (chdir(base) != 0) _exit(126);
        execl(bin, bin, "server", (char *)NULL);
        _exit(127);
    }
    TestClient *tc = pid > 0 ? connect_ready(port) : NULL;
    ASSERT_NOT_NULL(tc, "daemon ready");
    TestClient *bc = tc ? connect_ready(port) : NULL;
    if (tc && bc) {
        expect(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", "\"status\"", "add dir");
        expect(tc, CREATE, "\"status\":\"created\"", "create object");
        /* Hold the object's write lock so the insert below waits and is slow. */
        ASSERT_EQ_INT(tc_send(bc, "{\"mode\":\"backup\"," OBJ "}"), 0, "send backup");
        int held = 0;
        for (int i = 0; i < 1000 && !held; i++) {
            held = access(marker, F_OK) == 0;
            if (!held) usleep(10000);
        }
        ASSERT_TRUE(held, "write lock held");
        expect(tc, "{\"mode\":\"bulk-insert-delimited\"," OBJ ",\"data\":\"s1,a,1\\n\"}",
               "\"inserted\":1", "slow inline insert");
        char *resp = NULL;
        tc_recv(bc, &resp);
        free(resp);
        char line[2048] = {0};
        int found = 0;
        for (int i = 0; i < 100 && !found; i++) {
            found = slow_line(logs, line, sizeof(line));
            if (!found) usleep(100000);
        }
        ASSERT_TRUE(found, "slow log line written");
        ASSERT_TRUE(strstr(line, "\"data\":\"s1,a,1\\n\"}") != NULL,
                    "slow log shows the request as sent");
        if (found) TAP_DIAG("# %s", line);
    }
    if (bc) tc_close(bc);
    if (tc) tc_close(tc);
    stop_daemon(pid);
    test_rm_rf(base);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-inline-csv-slow-log", test_inline_slow_log)
