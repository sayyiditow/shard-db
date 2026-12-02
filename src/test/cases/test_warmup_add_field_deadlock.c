/* src/test/cases/test_warmup_add_field_deadlock.c
 *
 * Regression for the IO-pool deadlock between startup warmup and a schema
 * rebuild. warmup_kf_task_fn runs on IO-pool workers; it used to block in
 * objlock_rdlock. A rebuild (add-field) holds the object's wrlock and, in
 * rebuild_object -> slotcask_open, waits on parallel_for_io tasks queued
 * behind the warmup tasks. With every IO worker parked on the rdlock the
 * queued tasks never ran and the request hung forever (observed on macOS
 * CI; on this fixture it reproduces on glibc too).
 *
 * Fixture: the IO pool is floored at nproc workers, so the object gets at
 * least 2x nproc shards (more warmup tasks than workers);
 * WARMUP_TEST_PRELOCK_DELAY_MS holds the tasks in an unlocked sleep while
 * the add-field takes the wrlock; the tasks then wake into the held lock.
 * Fixed build: they try-lock, skip, and the add-field completes. Base build:
 * the add-field times out (resp == NULL).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>
#include <time.h>

#define PRELOCK_DELAY_MS 2000

static long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

/* Same log-routing note as test_warmup_vacuum_race.c: LOG_INFO goes to
   -info.log. Polls for the PRELOCK variant's "starting" marker, proving
   at least one warmup kf task is currently in its unlocked sleep. */
static int wait_for_prelock_delay_start(const char *db_root,
                                         const char *date_str, int timeout_s) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/logs/%s-info.log", db_root, date_str);
    for (int i = 0; i < timeout_s * 10; i++) {
        FILE *f = fopen(path, "r");
        if (f) {
            char line[1024];
            while (fgets(line, sizeof(line), f)) {
                if (strstr(line, "WARMUP-PRELOCK-TEST-DELAY") && strstr(line, "starting")) {
                    fclose(f);
                    return 1;
                }
            }
            fclose(f);
        }
        usleep(100000);
    }
    return 0;
}

static int write_env(const char *env_path, const char *db_root, int port,
                      int with_delay) {
    FILE *ef = fopen(env_path, "w");
    if (!ef) return -1;
    fprintf(ef,
        "DB_ROOT=%s\nPORT=%d\nTIMEOUT=0\nTHREADS=2\nIO_THREADS=2\nFCACHE_MAX=4096\nTLS_ENABLE=0\n",
        db_root, port);
    if (with_delay) fprintf(ef, "WARMUP_TEST_PRELOCK_DELAY_MS=%d\n", PRELOCK_DELAY_MS);
    fclose(ef);
    return 0;
}

static pid_t spawn_daemon(const char *base, const char *shard_db_abs) {
    pid_t pid = fork();
    if (pid == 0) {
        chdir(base);
        execl(shard_db_abs, shard_db_abs, "server", (char *)NULL);
        _exit(127);
    }
    return pid;
}

static int wait_ready(int port, int tries) {
    for (int i = 0; i < tries; i++) {
        TestClientCfg pc = { .port = port, .connect_timeout_ms = 200 };
        TestClient *probe = tc_connect(&pc);
        if (probe) {
            char *r = NULL;
            if (tc_request(probe, "{\"mode\":\"db-dirs\"}", &r) == 0 && r) {
                free(r); tc_close(probe); return 1;
            }
            free(r); tc_close(probe);
        }
        struct timespec ts = { 0, 50 * 1000000L }; nanosleep(&ts, NULL);
    }
    return 0;
}


static int test_warmup_add_field_deadlock_run(void) {
    time_t now = time(NULL);
    struct tm tmv;
    localtime_r(&now, &tmv);
    char date_str[16];
    strftime(date_str, sizeof(date_str), "%Y-%m-%d", &tmv);

    char base[] = "/tmp/shard-db-warmup-addfield-XXXXXX";
    if (!mkdtemp(base)) { ASSERT_TRUE(0, "mkdtemp"); return 1; }
    int port = test_pick_port();
    char db_root[PATH_MAX], env_path[PATH_MAX], shard_db_abs[PATH_MAX], c[600];
    snprintf(db_root, sizeof(db_root), "%s/root", base);
    mkdir(db_root, 0755);
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    snprintf(c, sizeof(c), "rm -rf %s", base);
    ASSERT_TRUE(write_env(env_path, db_root, port, 0) == 0, "write db.env");
    const char *sdb_rel = "./build/bin/shard-db";
    if (access(sdb_rel, X_OK) != 0) sdb_rel = "./shard-db";
    if (!realpath(sdb_rel, shard_db_abs)) { ASSERT_TRUE(0, "shard-db not found"); system(c); return 1; }

    /* Round 1: create the object, then stop cleanly. */
    pid_t pid = spawn_daemon(base, shard_db_abs);
    ASSERT_TRUE(pid > 0 && wait_ready(port, 100), "daemon ready (round 1)");
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 20000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_TRUE(0, "connect"); kill(pid, SIGKILL); waitpid(pid, NULL, 0); system(c); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    long nproc = sysconf(_SC_NPROCESSORS_ONLN);
    int splits = 8;
    while (splits < 2 * (int)nproc && splits < 4096) splits *= 2;
    char creq[256];
    snprintf(creq, sizeof(creq),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"wafd\","
        "\"splits\":%d,\"max_key\":16,\"fields\":[\"name:varchar:16\"]}", splits);
    tc_request(tc, creq, &resp);
    free(resp); resp = NULL;
    for (int i = 0; i < 5; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"wafd\","
            "\"key\":\"k%d\",\"value\":{\"name\":\"v%d\"}}", i, i);
        tc_request(tc, req, &resp); free(resp); resp = NULL;
    }
    tc_close(tc);
    kill(pid, SIGTERM);
    for (int i = 0; i < 100; i++) { if (waitpid(pid, NULL, WNOHANG) == pid) break; usleep(100000); }

    /* Round 2: warmup tasks sit in their unlocked prelock sleep. */
    ASSERT_TRUE(write_env(env_path, db_root, port, 1) == 0, "write db.env with prelock delay");
    pid = spawn_daemon(base, shard_db_abs);
    ASSERT_TRUE(pid > 0 && wait_ready(port, 100), "daemon ready (round 2)");
    ASSERT_TRUE(wait_for_prelock_delay_start(db_root, date_str, 10),
        "warmup tasks observed in their prelock sleep");

    TestClient *ac = tc_connect(&cfg);
    ASSERT_NOT_NULL(ac, "connect for add-field");
    if (ac) {
        char *aresp = NULL;
        tc_request(ac,
            "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"wafd\","
            "\"fields\":[\"extra:varchar:8\"]}", &aresp);
        ASSERT_TRUE(aresp != NULL && !SAFE_STRSTR(aresp, "\"error\""),
            "add-field completes while warmup tasks wake into the held wrlock (no IO-pool deadlock)");
        if (aresp) TAP_DIAG("# add-field response: %s\n", aresp);
        free(aresp);
        tc_close(ac);
    }

    kill(pid, SIGTERM);
    int exited = 0;
    for (int i = 0; i < 100; i++) { if (waitpid(pid, NULL, WNOHANG) == pid) { exited = 1; break; } usleep(100000); }
    if (!exited) { kill(pid, SIGKILL); waitpid(pid, NULL, 0); }
    system(c);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-warmup-add-field-deadlock", test_warmup_add_field_deadlock_run)
