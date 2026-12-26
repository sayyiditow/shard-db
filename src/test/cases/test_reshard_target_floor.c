/* test_reshard_target_floor.c — reshard_target_for_count's bands drop to
 * 4 below 1M and step 8 at 1M and 16 at 5M; callers skip when
 * target <= splits, so no existing object is ever lowered. Covers the
 * sizing table (unit), the shard-stats hint (daemon), and the nightly
 * auto-reshard sweep leaving a small 4-split object alone (daemon). */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include "types.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* ---- Unit: the band table (no TEST_BUILD scaling at scale 1). ---- */
static int test_reshard_target_floor_bands_run(void) {
    ASSERT_EQ_INT(reshard_target_for_count(0), 4, "0 live -> 4");
    ASSERT_EQ_INT(reshard_target_for_count(999999LL), 4, "999999 -> 4");
    ASSERT_EQ_INT(reshard_target_for_count(1000000LL), 8, "1M -> 8");
    ASSERT_EQ_INT(reshard_target_for_count(4999999LL), 8, "4999999 -> 8");
    ASSERT_EQ_INT(reshard_target_for_count(5000000LL), 16, "5M -> 16");
    ASSERT_EQ_INT(reshard_target_for_count(9999999LL), 16, "9999999 -> 16");
    ASSERT_EQ_INT(reshard_target_for_count(10000000LL), 64, "10M -> 64 (unchanged)");
    ASSERT_EQ_INT(reshard_target_for_count(50000000LL), 256, "50M -> 256 (unchanged)");
    ASSERT_EQ_INT(reshard_target_for_count(100000000LL), 256, "100M -> 256 (unchanged, 50M-200M band)");
    ASSERT_EQ_INT(reshard_target_for_count(200000000LL), 1024, "200M -> 1024 (unchanged)");
    ASSERT_EQ_INT(reshard_target_for_count(1000000000LL), 2048, "1B -> 2048 (unchanged)");
    ASSERT_EQ_INT(reshard_target_for_count(5000000000LL), 4096, "5B -> 4096 (unchanged)");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-reshard-target-floor-bands", test_reshard_target_floor_bands_run)

/* ---- Daemon: shard-stats hint + sweep leave small objects alone. ---- */

static char *rf_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = env->port,
                          .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

/* Create <dir>/<obj> with the given splits and seed `rows` int records in
   one bulk insert (JSON array of {key,value}). */
static int rf_seed(TestEnv *env, const char *dir, const char *obj, int splits,
                   int rows) {
    char req[256];
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"%s\","
             "\"splits\":%d,\"max_key\":16,\"fields\":[\"n:int\"]}",
             dir, obj, splits);
    char *r = rf_req(env, req);
    int ok = r && strstr(r, "\"created\"");
    free(r);
    if (!ok) return -1;
    if (rows <= 0) return 0;
    /* Chunked bulk insert (tu_appendf, never a bare snprintf return). */
    char *body = malloc((size_t)rows * 48 + 64);
    if (!body) return -1;
    int pos = 0;
    const size_t body_cap = (size_t)rows * 48 + 64;
    while (pos < rows) {
        size_t off2 = 0;
        int chunk_end = pos + 2000 > rows ? rows : pos + 2000;
        body[off2++] = '[';
        for (int i = pos; i < chunk_end; i++) {
            if (tu_appendf(body, body_cap, &off2,
                           "%s{\"key\":\"k%06d\",\"value\":{\"n\":%d}}",
                           i > pos ? "," : "", i, i) != 0) { free(body); return -1; }
        }
        if (off2 + 2 > body_cap) { free(body); return -1; }
        body[off2++] = ']';
        body[off2] = '\0';
        char hdr[256];
        snprintf(hdr, sizeof(hdr),
                 "{\"mode\":\"bulk-insert\",\"dir\":\"%s\",\"object\":\"%s\",\"records\":",
                 dir, obj);
        size_t cap = strlen(hdr) + off2 + 4;
        char *full = malloc(cap);
        if (!full) { free(body); return -1; }
        snprintf(full, cap, "%s%s}", hdr, body);
        r = rf_req(env, full);
        ok = r && strstr(r, "error") == NULL;
        free(r);
        free(full);
        if (!ok) { free(body); return -1; }
        pos = chunk_end;
    }
    free(body);
    return 0;
}

static int rf_splits_of(TestEnv *env, const char *dir, const char *obj) {
    char req[256];
    snprintf(req, sizeof(req),
             "{\"mode\":\"describe-object\",\"dir\":\"%s\",\"object\":\"%s\"}",
             dir, obj);
    char *r = rf_req(env, req);
    int splits = -1;
    if (r) {
        const char *p = strstr(r, "\"splits\":");
        if (p) splits = atoi(p + strlen("\"splits\":"));
    }
    free(r);
    return splits;
}

static int test_reshard_target_floor_hint_run(void) {
    TestEnv env;
    ASSERT_EQ_INT(test_env_start(&env), 0, "daemon start");

    /* The count-scale knob is a daemon-env setting; test_env_start does not
       set it, so these checks fabricate live counts through the one seam
       the daemon DOES expose on the request path: real rows. The bands
       themselves are pinned by test-reshard-target-floor-bands; here we
       need only PROPORTIONS: target(small) <= 4 = splits of obj_a (no
       hint), and an 8-split object must never be hinted to widen for a
       count whose target is below 8. Real row counts that stay in the <1M
       band keep target=4: 4-split small object -> no hint; 8-split object
       -> no hint (4 <= 8, never lowered/widened). */
    ASSERT_EQ_INT(rf_seed(&env, "d", "a4_empty", 4, 0), 0, "empty 4-split object");
    ASSERT_EQ_INT(rf_seed(&env, "d", "a4_small", 4, 100), 0, "small 4-split object");
    ASSERT_EQ_INT(rf_seed(&env, "d", "a8_small", 8, 100), 0, "small 8-split object");

    char req[256];
    char *r;
    snprintf(req, sizeof(req),
             "{\"mode\":\"shard-stats\",\"dir\":\"d\",\"object\":\"a4_empty\"}");
    r = rf_req(&env, req);
    ASSERT_NOT_NULL(r, "shard-stats empty answers");
    ASSERT_TRUE(r && strstr(r, "\"hint\"") == NULL, "empty 4-split: no widening hint");
    free(r);

    snprintf(req, sizeof(req),
             "{\"mode\":\"shard-stats\",\"dir\":\"d\",\"object\":\"a4_small\"}");
    r = rf_req(&env, req);
    ASSERT_NOT_NULL(r, "shard-stats small answers");
    ASSERT_TRUE(r && strstr(r, "\"hint\"") == NULL,
                "small 4-split object: no widening hint (target 4 <= 4)");
    free(r);

    snprintf(req, sizeof(req),
             "{\"mode\":\"shard-stats\",\"dir\":\"d\",\"object\":\"a8_small\"}");
    r = rf_req(&env, req);
    ASSERT_NOT_NULL(r, "shard-stats 8-split answers");
    ASSERT_TRUE(r && strstr(r, "\"hint\"") == NULL,
                "small 8-split object: left at 8 (target 4 <= 8)");
    free(r);

    ASSERT_EQ_INT(rf_splits_of(&env, "d", "a4_small"), 4, "4-split still 4");
    ASSERT_EQ_INT(rf_splits_of(&env, "d", "a8_small"), 8, "8-split still 8");

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-reshard-target-floor-hint", test_reshard_target_floor_hint_run)

/* ---- Daemon: the nightly sweep must not widen a small 4-split object. ----
 * Own db.env (AUTO_RESHARD_HOUR pinned to the current hour so the daily
 * sweep fires ~5s after start), fork/exec like test_auto_reshard.c. */
#define FLOOR_SCALE 250        /* live*250: 3000 rows -> 750K, inside <1M */
#define FLOOR_SEED_ROWS 3000

static int floor_local_hour(void) {
    time_t now = time(NULL);
    struct tm tmv;
    if (!localtime_r(&now, &tmv)) return 0;
    return tmv.tm_hour;
}

static int floor_write_env(const char *base, const char *db_root, int port) {
    char env_path[300];
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    FILE *f = fopen(env_path, "w");
    if (!f) return -1;
    fprintf(f,
        "export DB_ROOT=\"%s\"\n"
        "export PORT=%d\n"
        "export TIMEOUT=0\n"
        "export LOG_DIR=\"%s/logs\"\n"
        "export LOG_LEVEL=3\n"
        "export AUTO_RESHARD_ENABLE=1\n"
        "export AUTO_RESHARD_HOUR=%d\n"
        "export RESHARD_TEST_COUNT_SCALE=%d\n",
        db_root, port, base, floor_local_hour(), FLOOR_SCALE);
    fclose(f);
    return 0;
}

static int floor_start_daemon(const char *base, int port, pid_t *out_pid) {
    char sdb_abs[PATH_MAX];
    const char *rel = "./build/bin/shard-db-test-server";
    if (access(rel, X_OK) != 0) rel = "./build/bin/shard-db";
    if (access(rel, X_OK) != 0) rel = "./shard-db";
    if (!realpath(rel, sdb_abs)) return -1;
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        if (chdir(base) != 0) _exit(127);
        execl(sdb_abs, sdb_abs, "server", (char *)NULL);
        _exit(127);
    }
    *out_pid = pid;
    /* Readiness: wait for the port to answer (plain connect probe). */
    for (int i = 0; i < 400; i++) {
        TestClientCfg cfg = { .host = "127.0.0.1", .port = port,
                              .io_timeout_ms = 1000 };
        TestClient *tc = tc_connect(&cfg);
        if (tc) { tc_close(tc); return 0; }
        usleep(100000);
    }
    return -1;
}

static int test_reshard_target_floor_sweep_run(void) {
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    if (!tmpdir || !tmpdir[0]) tmpdir = "/tmp";
    char tmpl[512];
    snprintf(tmpl, sizeof(tmpl), "%s/shard-db-floor-XXXXXX", tmpdir);
    char *base = mkdtemp(tmpl);
    ASSERT_NOT_NULL(base, "mkdtemp");
    if (!base) return 1;
    char db_root[600];
    snprintf(db_root, sizeof(db_root), "%s/data", base);
    ASSERT_EQ_INT(mkdir(db_root, 0755), 0, "mkdir db_root");
    int port = test_pick_port();
    ASSERT_TRUE(port > 0, "pick port");
    ASSERT_EQ_INT(floor_write_env(base, db_root, port), 0, "write db.env");

    pid_t pid = -1;
    ASSERT_EQ_INT(floor_start_daemon(base, port, &pid), 0, "daemon start");
    if (pid <= 0) {   /* never signal pid -1 (every process we may signal) or 0 (our group) */
        char cmd0[700];
        snprintf(cmd0, sizeof(cmd0), "rm -rf %s", base);
        int rc0 = system(cmd0); (void)rc0;
        return 1;
    }

    /* Seed a small 4-split object (scale 250 -> 750K live, target 4). */
    TestEnv env;
    memset(&env, 0, sizeof(env));
    env.port = port;
    snprintf(env.db_root, sizeof(env.db_root), "%s", db_root);
    ASSERT_EQ_INT(rf_seed(&env, "d", "floor4", 4, FLOOR_SEED_ROWS), 0,
                  "seed 750K-scaled 4-split object");

    /* The sweep fires once ~5s after thread start (hour matches now).
       Wait well past it, then assert the object is STILL 4-split. */
    sleep(40);
    ASSERT_EQ_INT(rf_splits_of(&env, "d", "floor4"), 4,
                  "sweep does not widen a 750K 4-split object");

    kill(pid, SIGTERM);
    int wstatus;
    waitpid(pid, &wstatus, 0);
    char cmd[700];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", base);
    int rc = system(cmd); (void)rc;
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-reshard-target-floor-sweep", test_reshard_target_floor_sweep_run)
