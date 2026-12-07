#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "bappend.h"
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
#include <sys/wait.h>
#include <unistd.h>

static int create_object_with_records(TestEnv *env, const char *object,
                                      int count) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return -1;

    char *resp = NULL;
    if (tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}",
                   &resp) != 0) {
        tc_close(tc);
        return -1;
    }
    free(resp);

    char req[768];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"declaration_layout\":\"packed\",\"dir\":\"default\","
        "\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"score:int\",\"title:varchar:64\"]}", object);
    resp = NULL;
    if (tc_request(tc, req, &resp) != 0 ||
        !SAFE_STRSTR(resp, "\"status\":\"created\"")) {
        free(resp);
        tc_close(tc);
        return -1;
    }
    free(resp);

    for (int i = 0; i < count; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\","
            "\"object\":\"%s\",\"key\":\"item%04d\","
            "\"value\":{\"score\":%d,\"title\":\"t%d\"}}",
            object, i, i * 5, i);
        resp = NULL;
        if (tc_request(tc, req, &resp) != 0 ||
            !SAFE_STRSTR(resp, "\"status\":\"inserted\"")) {
            free(resp);
            tc_close(tc);
            return -1;
        }
        free(resp);
    }

    tc_close(tc);
    return 0;
}

static int request_count(TestEnv *env, const char *object) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return -1;
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\"}",
        object);
    char *resp = NULL;
    int result = -1;
    if (tc_request(tc, req, &resp) == 0) result = tu_parse_count(resp);
    free(resp);
    tc_close(tc);
    return result;
}

static int read_schema_splits(const char *db_root, const char *object) {
    char conf_path[PATH_MAX];
    snprintf(conf_path, sizeof(conf_path), "%s/schema.conf", db_root);
    FILE *f = fopen(conf_path, "r");
    if (!f) return -1;
    char prefix[300];
    snprintf(prefix, sizeof(prefix), "default:%s:", object);
    size_t plen = strlen(prefix);
    char line[512];
    int splits = -1;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, prefix, plen) == 0) {
            sscanf(line + plen, "%d", &splits);
            break;
        }
    }
    fclose(f);
    return splits;
}

/* Stream count recorded for the object in schema.conf (host-derived at create
   time; the hand-written 2026.11.2 meta must match it). */
static int read_schema_streams(const char *db_root, const char *object) {
    char conf_path[PATH_MAX];
    snprintf(conf_path, sizeof(conf_path), "%s/schema.conf", db_root);
    FILE *f = fopen(conf_path, "r");
    if (!f) return -1;
    char prefix[300];
    snprintf(prefix, sizeof(prefix), "default:%s:", object);
    size_t plen = strlen(prefix);
    char line[512];
    int splits = -1, max_key = -1, engine = -1, streams = -1;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, prefix, plen) == 0) {
            if (sscanf(line + plen, "%d:%d:%d:%d", &splits, &max_key, &engine,
                       &streams) != 4)
                streams = -1;
            break;
        }
    }
    fclose(f);
    return streams;
}

static int append_pause_config(const char *db_root, const char *phase) {
    char base[PATH_MAX], env_path[PATH_MAX];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (!slash) return -1;
    *slash = '\0';
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    FILE *f = fopen(env_path, "a");
    if (!f) return -1;
    fprintf(f, "export REBUILD_TEST_PAUSE_PHASE=%s\n"
               "export REBUILD_TEST_PAUSE_MS=30000\n", phase);
    return fclose(f);
}

static int wait_for_path(const char *path, int timeout_ms) {
    for (int elapsed = 0; elapsed < timeout_ms; elapsed += 20) {
        if (access(path, F_OK) == 0) return 0;
        usleep(20000);
    }
    return -1;
}

static pid_t trigger_splits_rebuild(TestEnv *env, const char *object) {
    pid_t child = fork();
    if (child != 0) return child;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) _exit(2);
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"vacuum\",\"dir\":\"default\","
             "\"object\":\"%s\",\"splits\":16}", object);
    int rc = tc_request(tc, req, &resp);
    free(resp);
    tc_close(tc);
    _exit(rc == 0 ? 0 : 3);
}

static pid_t trigger_edit_rebuild(TestEnv *env, const char *object) {
    pid_t child = fork();
    if (child != 0) return child;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) _exit(2);
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"edit-field\",\"dir\":\"default\","
             "\"object\":\"%s\",\"fields\":[\"title:varchar:128\"]}",
             object);
    int rc = tc_request(tc, req, &resp);
    free(resp);
    tc_close(tc);
    _exit(rc == 0 ? 0 : 3);
}

static char *request_get(TestEnv *env, const char *object, const char *key) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"%s\","
             "\"key\":\"%s\"}", object, key);
    if (tc_request(tc, req, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int test_legacy_stage1(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;

    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);

    ASSERT_EQ_INT(create_object_with_records(&env, "legacys1", 50), 0,
                  "create object and records");
    test_env_stop_keep(&env);

    char data_dir[PATH_MAX], legacy_dir[PATH_MAX];
    snprintf(data_dir, sizeof(data_dir), "%s/default/legacys1/data",
             saved_db_root);
    snprintf(legacy_dir, sizeof(legacy_dir), "%s/default/legacys1/data.legacy",
             saved_db_root);
    ASSERT_EQ_INT(rename(data_dir, legacy_dir), 0,
                  "construct pre-stage legacy crash layout");
    ASSERT_TRUE(access(data_dir, F_OK) != 0,
                "live data path absent before restart");

    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "daemon restarts after unambiguous legacy crash");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, "legacys1"), 50,
                      "all records restored before requests are served");
        ASSERT_TRUE(access(data_dir, F_OK) == 0,
                    "recovery restores live data path");
        ASSERT_TRUE(access(legacy_dir, F_OK) != 0,
                    "recovery consumes data.legacy");
        test_env_stop(&env);
    }

    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_legacy_stage2_no_data(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;

    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);

    ASSERT_EQ_INT(create_object_with_records(&env, "legacys2", 50), 0,
                  "create object and records");
    test_env_stop_keep(&env);

    char data_dir[PATH_MAX], legacy_root[PATH_MAX], legacy_data[PATH_MAX];
    snprintf(data_dir, sizeof(data_dir), "%s/default/legacys2/data",
             saved_db_root);
    snprintf(legacy_root, sizeof(legacy_root),
             "%s/default/legacys2/.rebuild_legacy_root", saved_db_root);
    snprintf(legacy_data, sizeof(legacy_data), "%s/data", legacy_root);
    ASSERT_EQ_INT(mkdir(legacy_root, 0755), 0,
                  "create legacy rebuild root");
    ASSERT_EQ_INT(rename(data_dir, legacy_data), 0,
                  "construct post-stage legacy crash layout");
    ASSERT_TRUE(access(data_dir, F_OK) != 0,
                "live data path absent before restart");

    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "daemon restarts after unambiguous post-stage crash");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, "legacys2"), 50,
                      "all post-stage records restored before requests");
        ASSERT_TRUE(access(data_dir, F_OK) == 0,
                    "recovery restores post-stage live data path");
        ASSERT_TRUE(access(legacy_root, F_OK) != 0,
                    "recovery consumes legacy rebuild root");
        test_env_stop(&env);
    }

    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_legacy_ambiguous(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;

    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);

    ASSERT_EQ_INT(create_object_with_records(&env, "legacyamb", 20), 0,
                  "create ambiguous-layout fixture");
    test_env_stop_keep(&env);

    char data_dir[PATH_MAX], legacy_root[PATH_MAX], legacy_data[PATH_MAX];
    snprintf(data_dir, sizeof(data_dir), "%s/default/legacyamb/data",
             saved_db_root);
    snprintf(legacy_root, sizeof(legacy_root),
             "%s/default/legacyamb/.rebuild_legacy_root", saved_db_root);
    snprintf(legacy_data, sizeof(legacy_data), "%s/data", legacy_root);
    ASSERT_EQ_INT(mkdir(legacy_root, 0755), 0,
                  "create ambiguous legacy root");
    ASSERT_EQ_INT(tu_run_cmd("cp -a '%s' '%s'", data_dir, legacy_data), 0,
                  "copy data into ambiguous legacy root");

    int start_rc = test_env_start_at(&env, saved_db_root, saved_port);
    ASSERT_TRUE(start_rc != 0,
                "daemon refuses ambiguous legacy crash layout");
    ASSERT_TRUE(access(data_dir, F_OK) == 0,
                "startup refusal preserves live data");
    ASSERT_TRUE(access(legacy_data, F_OK) == 0,
                "startup refusal preserves legacy data");
    if (start_rc == 0) test_env_stop(&env);
    else tu_run_cmd("rm -rf '%s'", saved_db_root);

    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_txn_crash_phase(const char *phase, const char *object) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);
    ASSERT_EQ_INT(create_object_with_records(&env, object, 60), 0,
                  "create transaction-crash fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_pause_config(saved_db_root, phase), 0,
                  "enable deterministic rebuild pause");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "restart with pause hook");
    if (env.daemon_pid <= 0) return 1;

    pid_t request_pid = trigger_splits_rebuild(&env, object);
    ASSERT_TRUE(request_pid > 0, "spawn rebuild request");
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/%s/.rebuild-test-%s.active",
             saved_db_root, object, phase);
    int marker_rc = wait_for_path(marker, 60000);
    if (marker_rc != 0) {
        char base[PATH_MAX];
        snprintf(base, sizeof(base), "%s", saved_db_root);
        char *slash = strrchr(base, '/');
        if (slash) { *slash = '\0'; tu_run_cmd("tail -50 '%s/daemon.log'", base); }
    }
    if (marker_rc != 0) test_env_diag_port(&env, "pause-miss");
    ASSERT_EQ_INT(marker_rc, 0,
                  "rebuild reaches deterministic pause");
    /* Kill unconditionally: on timeout the daemon is still running (paused
       or not) and holds the DB lock, so leaving it up here would make every
       later test_env_start_at() in this process fail and cascade. */
    test_env_kill(&env);
    unlink(marker);
    if (request_pid > 0) waitpid(request_pid, NULL, 0);

    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "restart rolls back active transaction");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, object), 60,
                      "rollback restores all pre-rebuild records");
        char active[PATH_MAX];
        snprintf(active, sizeof(active), "%s/default/%s/.rebuild_txn.active",
                 saved_db_root, object);
        ASSERT_TRUE(access(active, F_OK) != 0,
                    "successful recovery consumes active transaction");
        ASSERT_EQ_INT(read_schema_splits(saved_db_root, object), 8,
                      "schema.conf splits reverted to pre-rebuild value");
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_txn_crash_after_stage(void) {
    return test_txn_crash_phase("after-stage", "txnstage");
}

static int test_txn_crash_after_walk(void) {
    return test_txn_crash_phase("after-walk", "txnwalk");
}

static int test_txn_crash_after_metadata_splits(void) {
    return test_txn_crash_phase("after-metadata", "txnmetasplits");
}

static int write_text_file(const char *path, const char *text) {
    FILE *f = fopen(path, "w");
    if (!f) return -1;
    int rc = fputs(text, f) < 0 ? -1 : 0;
    if (fclose(f) != 0) rc = -1;
    return rc;
}

static int test_done_cleanup(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(create_object_with_records(&env, "txndone", 40), 0,
                  "create committed-cleanup fixture");
    test_env_stop_keep(&env);

    char done[PATH_MAX], bad_data[PATH_MAX], sentinel[PATH_MAX];
    snprintf(done, sizeof(done),
             "%s/default/txndone/.rebuild_txn.done", root);
    snprintf(bad_data, sizeof(bad_data), "%s/data", done);
    snprintf(sentinel, sizeof(sentinel), "%s/incomplete", bad_data);
    ASSERT_EQ_INT(mkdir(done, 0755), 0, "create committed transaction state");
    ASSERT_EQ_INT(mkdir(bad_data, 0755), 0, "create deliberately incomplete backup");
    ASSERT_EQ_INT(write_text_file(sentinel, "never restore\n"), 0,
                  "write incomplete backup sentinel");

    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "restart cleans committed state");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, "txndone"), 40,
                      "complete live data remains authoritative");
        ASSERT_TRUE(access(done, F_OK) != 0,
                    "committed transaction directory is cleanup-only");
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_edit_crash_after_metadata(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(create_object_with_records(&env, "txnedit", 3), 0,
                  "create edit-field crash fixture");
    char *before = request_get(&env, "txnedit", "item0001");
    ASSERT_TRUE(before && SAFE_STRSTR(before, "\"score\":5") &&
                SAFE_STRSTR(before, "\"title\":\"t1\""),
                "original record decodes before edit");
    free(before);
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_pause_config(root, "after-metadata"), 0,
                  "enable after-metadata pause");
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "restart edit fixture with pause hook");
    if (env.daemon_pid <= 0) return 1;

    pid_t request_pid = trigger_edit_rebuild(&env, "txnedit");
    ASSERT_TRUE(request_pid > 0, "spawn edit-field request");
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker),
             "%s/default/txnedit/.rebuild-test-after-metadata.active", root);
    int marker_rc = wait_for_path(marker, 60000);
    if (marker_rc != 0) test_env_diag_port(&env, "pause-miss");
    ASSERT_EQ_INT(marker_rc, 0,
                  "edit rebuild reaches metadata pause");
    /* Kill unconditionally: on timeout the daemon is still running (paused
       or not) and holds the DB lock, so leaving it up here would make every
       later test_env_start_at() in this process fail and cascade. */
    test_env_kill(&env);
    unlink(marker);
    if (request_pid > 0) waitpid(request_pid, NULL, 0);

    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "restart rolls edit-field transaction back");
    if (env.daemon_pid > 0) {
        char fields_path[PATH_MAX];
        snprintf(fields_path, sizeof(fields_path),
                 "%s/default/txnedit/fields.conf", root);
        char *fields = tu_read_file(fields_path);
        ASSERT_TRUE(fields && SAFE_STRSTR(fields, "title:varchar:64") &&
                    !SAFE_STRSTR(fields, "title:varchar:128"),
                    "rollback restores original fields.conf");
        free(fields);
        char *after = request_get(&env, "txnedit", "item0001");
        ASSERT_TRUE(after && SAFE_STRSTR(after, "\"score\":5") &&
                    SAFE_STRSTR(after, "\"title\":\"t1\""),
                    "rollback restores original record encoding and value");
        free(after);
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_recovery_idempotent(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(create_object_with_records(&env, "txnidempotent", 35), 0,
                  "create idempotent-recovery fixture");
    test_env_stop_keep(&env);

    char obj[PATH_MAX], active[PATH_MAX], rollback[PATH_MAX], fields[PATH_MAX],
         meta[PATH_MAX];
    snprintf(obj, sizeof(obj), "%s/default/txnidempotent", root);
    snprintf(active, sizeof(active), "%s/.rebuild_txn.active", obj);
    snprintf(rollback, sizeof(rollback), "%s/fields.conf.rollback", active);
    snprintf(fields, sizeof(fields), "%s/fields.conf", obj);
    snprintf(meta, sizeof(meta), "%s/meta", active);
    ASSERT_EQ_INT(mkdir(active, 0755), 0,
                  "construct rollback-after-data-rename state");
    ASSERT_EQ_INT(tu_run_cmd("cp '%s' '%s'", fields, rollback), 0,
                  "retain fields rollback copy");
    int idem_streams = read_schema_streams(root, "txnidempotent");
    ASSERT_TRUE(idem_streams > 0, "schema.conf records the object stream count");
    char idem_meta[256];
    snprintf(idem_meta, sizeof(idem_meta),
             "version=1\nold_splits=8\nold_streams=%d\n"
             "indexes_may_change=0\nold_layout=1\n", idem_streams);
    ASSERT_EQ_INT(write_text_file(meta, idem_meta), 0,
                  "write valid transaction manifest");

    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "first restart finishes interrupted rollback");
    if (env.daemon_pid > 0) test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "second restart is a no-op");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, "txnidempotent"), 35,
                      "repeated recovery preserves all records");
        ASSERT_TRUE(access(active, F_OK) != 0,
                    "active state remains consumed after repeated recovery");
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_embedded_open_respects_daemon_lock(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    ASSERT_EQ_INT(create_object_with_records(&env, "txnlock", 5), 0,
                  "create embedded-lock fixture");
    char preparing[PATH_MAX], sentinel[PATH_MAX];
    snprintf(preparing, sizeof(preparing),
             "%s/default/txnlock/.rebuild_txn.preparing", env.db_root);
    snprintf(sentinel, sizeof(sentinel), "%s/preserve", preparing);
    ASSERT_EQ_INT(mkdir(preparing, 0755), 0,
                  "create recovery artifact while daemon owns root");
    ASSERT_EQ_INT(write_text_file(sentinel, "preserve\n"), 0,
                  "write recovery artifact sentinel");

    ASSERT_EQ_INT(tu_run_cmd("./build/bin/embedded_lock_harness '%s'",
                             env.db_root), 0,
                  "embedded open is refused while daemon owns DB root");
    ASSERT_TRUE(access(sentinel, F_OK) == 0,
                "refused embedded open does not mutate recovery artifacts");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- R5b: packed recompose crash states (S1,S2,S3,S5) ---- */

static int create_packed_fixture(TestEnv *env, const char *object, int count, const char *extra_remove) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return -1;
    char req[1024], *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp);
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"declaration_layout\":\"packed\",\"dir\":\"default\","
        "\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"title:varchar:64\",\"amt:numeric:12,4\",\"junk:int\"],\"indexes\":[\"amt\"]}", object);
    resp = NULL;
    if (tc_request(tc, req, &resp) != 0 || !SAFE_STRSTR(resp, "\"status\":\"created\"")) { free(resp); tc_close(tc); return -1; }
    free(resp);
    for (int i = 0; i < count; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\",\"key\":\"item%04d\","
            "\"value\":{\"title\":\"t%d\",\"amt\":\"%d.1250\",\"junk\":%d}}", object, i, i, i, i);
        resp = NULL;
        if (tc_request(tc, req, &resp) != 0 || !SAFE_STRSTR(resp, "\"status\":\"inserted\"")) { free(resp); tc_close(tc); return -1; }
        free(resp);
    }
    if (extra_remove) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"remove-field\",\"dir\":\"default\",\"object\":\"%s\",\"fields\":[\"%s\"]}", object, extra_remove);
        resp = NULL;
        if (tc_request(tc, req, &resp) != 0 || !SAFE_STRSTR(resp, "\"status\":\"removed\"")) { free(resp); tc_close(tc); return -1; }
        free(resp);
    }
    tc_close(tc);
    return 0;
}

static pid_t trigger_request_child(TestEnv *env, const char *json) {
    pid_t child = fork();
    if (child != 0) return child;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) _exit(2);
    char *resp = NULL;
    int rc = tc_request(tc, json, &resp);
    free(resp);
    tc_close(tc);
    _exit(rc == 0 ? 0 : 3);
}

static int packed_find_amt(TestEnv *env, const char *object, const char *value, const char *want_key) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return 0;
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\","
        "\"criteria\":[{\"field\":\"amt\",\"op\":\"eq\",\"value\":\"%s\"}]}", object, value);
    int ok = tc_request(tc, req, &resp) == 0 && SAFE_STRSTR(resp, want_key);
    free(resp);
    tc_close(tc);
    return ok;
}

/* op: 0 = add-field, 1 = edit-field (rescale, indexed), 2 = vacuum compact (tombstoned field) */
static int packed_crash_case(int op, const char *phase) {
    static const char *const request[3] = {
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"%s\",\"fields\":[\"extra:int:default=7\"]}",
        "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"%s\",\"fields\":[\"amt:numeric:12,2\"]}",
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"%s\",\"compact\":true}",
    };
    char object[32];
    snprintf(object, sizeof(object), "pk%d%.6s", op, phase);
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(create_packed_fixture(&env, object, 40, op == 2 ? "junk" : NULL), 0, "create packed crash fixture");
    char fpath[PATH_MAX];
    snprintf(fpath, sizeof(fpath), "%s/default/%s/fields.conf", root, object);
    char *conf0 = tu_read_file(fpath);
    char *row0 = request_get(&env, object, "item0007");
    ASSERT_TRUE(conf0 && row0, "baseline captured");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_pause_config(root, phase), 0, "enable pause");
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0, "restart with pause hook");
    if (env.daemon_pid <= 0) { free(conf0); free(row0); return 1; }
    char req[512];
    snprintf(req, sizeof(req), request[op], object);
    pid_t child = trigger_request_child(&env, req);
    ASSERT_TRUE(child > 0, "spawn request");
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/%s/.rebuild-test-%s.active", root, object, phase);
    int pause_rc = wait_for_path(marker, 60000);
    if (pause_rc != 0) {
        /* Evidence for a CI-only failure: did the request already finish
           (and with what status), and what does the daemon log say? */
        int wst = 0;
        pid_t w = waitpid(child, &wst, WNOHANG);
        fprintf(stderr, "pause-miss: child pid=%d waitpid=%d exited=%d status=%d port=%d\n",
                (int)child, (int)w, w > 0 && WIFEXITED(wst), w > 0 && WIFEXITED(wst) ? WEXITSTATUS(wst) : -1,
                saved_port);
        char base[PATH_MAX];
        snprintf(base, sizeof(base), "%s", root);
        char *sl = strrchr(base, '/');
        if (sl) { *sl = '\0'; tu_run_cmd("tail -30 '%s/daemon.log' 2>&1; ls -la '%s/default/%s' 2>&1", base, root, object); }
    }
    if (pause_rc != 0) test_env_diag_port(&env, "pause-miss");
    ASSERT_EQ_INT(pause_rc, 0, "rebuild reaches the pause");
    test_env_kill(&env);          /* unconditional: a live paused daemon would hold the DB lock */
    unlink(marker);
    if (child > 0) waitpid(child, NULL, 0);
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0, "restart recovers");
    if (env.daemon_pid > 0) {
        char *conf1 = tu_read_file(fpath);
        char *row1 = request_get(&env, object, "item0007");
        char act[PATH_MAX];
        snprintf(act, sizeof(act), "%s/default/%s/.rebuild_txn.active", root, object);
        ASSERT_EQ_INT(request_count(&env, object), 40, "all rows present");
        ASSERT_TRUE(access(act, F_OK) != 0, "no active transaction after recovery");
        if (strcmp(phase, "after-commit") != 0) {
            ASSERT_TRUE(conf1 && strcmp(conf0, conf1) == 0, "rollback restores fields.conf byte-for-byte");
            ASSERT_TRUE(row1 && strcmp(row0, row1) == 0, "rollback restores the original record");
            ASSERT_TRUE(op != 1 || packed_find_amt(&env, object, "7.1250", "item0007"), "index consistent after rollback");
        } else if (op == 0) {
            ASSERT_TRUE(conf1 && strstr(conf1, "extra:int") && SAFE_STRSTR(row1, "\"extra\":7"), "committed add-field is complete");
        } else if (op == 1) {
            ASSERT_TRUE(conf1 && strstr(conf1, "amt:numeric:12,2") && packed_find_amt(&env, object, "7.13", "item0007"),
                        "committed edit-field is complete, index rebuilt (7.1250 -> 7.13)");
        } else {
            ASSERT_TRUE(conf1 && !strstr(conf1, "junk") && SAFE_STRSTR(row1, "\"title\":\"t7\""), "committed compact is complete");
        }
        free(conf1); free(row1);
        test_env_stop(&env);
    }
    free(conf0); free(row0);
    return t_ctx->failed > 0 ? 1 : 0;
}


/* Bitmaps are rebuilt against the NEW keyfile before commit. A crash after
   that rebuild but before commit rolls the keyfile back, so recovery must
   rebuild the bitmaps again (the transaction records indexes_may_change). */
/* Resolve the bitmap's slots back to records: `find` through the bitmap on
   `field`. Returns the number of rows returned when EVERY returned row really
   has `value` in `field`, else -1. A popcount cannot see a misplaced bit. */
static int bitmap_count(TestEnv *env, const char *field, const char *value) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return -1;
    char req[384], *resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"bmc\",\"format\":\"dict\",\"limit\":100000,"
        "\"criteria\":[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"%s\"}]}", field, value);
    int n = -1;
    if (tc_request(tc, req, &resp) == 0 && resp) {
        char hit[48], any[48];
        snprintf(hit, sizeof(hit), "\"%s\":\"%s\"", field, value);
        snprintf(any, sizeof(any), "\"%s\":\"", field);
        int matching = 0, all = 0;
        for (const char *p = resp; (p = strstr(p, hit)); p += strlen(hit)) matching++;
        for (const char *p = resp; (p = strstr(p, any)); p += strlen(any)) all++;
        n = matching == all ? matching : -1;
    }
    free(resp);
    tc_close(tc);
    return n;
}

static int append_kf_seam_config(const char *db_root, int slots) {
    char base[PATH_MAX], env_path[PATH_MAX];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (!slash) return -1;
    *slash = '\0';
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    FILE *f = fopen(env_path, "a");
    if (!f) return -1;
    fprintf(f, "export KF_TEST_INITIAL_SLOTS=%d\n", slots);
    return fclose(f);
}

/* Shared body of the packed-bitmap crash tests. pause_wait_ms selects where
   the SIGKILL lands:
   - 60000: wait for the after-indexes pause marker (the designated crash
     point the transaction guards with its own durable evidence), then kill.
   - short (10): deliberately mistime the wait so the kill lands while the
     rebuild walk is still running — BEFORE rebuild_bitmap_indexes has
     durably recorded indexes_may_change. Regression window for the
     walk-time kf-growth bitmap remap: growth (kfcache_resplit_locked)
     rewrites the live .bm files against the NEW keyfile numbering, and a
     rollback without a recorded indexes_may_change used to restore the
     keyfile but skip the index rebuild, leaving stale bitmaps (bitmap
     finds short by hundreds of rows). expect_pause_reached distinguishes
     the two kill policies for assertion 14. */
static int pk_bitmap_after_indexes_run(int pause_wait_ms, int expect_pause_reached) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    /* Shrink the kf tier for this daemon AND every restart (db.env), so 2400
       rows grow the shards: after a re-insert the slot numbers genuinely
       differ, and a bitmap left at the new numbering is wrong against the
       restored keyfile. */
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_kf_seam_config(root, 64), 0, "persist the kf tier seam");
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0, "restart under the small kf tier");
    if (env.daemon_pid <= 0) return 1;
    {
        TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
        TestClient *tc = tc_connect(&cfg);
        ASSERT_NOT_NULL(tc, "connect");
        if (!tc) { test_env_stop(&env); return 1; }
        char *resp = NULL;
        tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
        tc_request(tc,
            "{\"mode\":\"create-object\",\"declaration_layout\":\"packed\",\"dir\":\"default\",\"object\":\"bmc\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"kind:varchar:8\",\"kind2:varchar:8\"],"
            "\"indexes\":[\"kind:bitmap\"]}", &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create bitmap fixture");
        free(resp); resp = NULL;
        size_t cap = 2400 * 80 + 256;
        char *bulk = malloc(cap);
        ASSERT_NOT_NULL(bulk, "alloc bulk request");
        if (!bulk) { tc_close(tc); test_env_stop(&env); return 1; }
        size_t n = (size_t)snprintf(bulk, cap, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"bmc\",\"records\":{");
        for (int i = 0; i < 2400; i++)
            n = tappendf(bulk, cap, n, "%s\"r%05d\":{\"kind\":\"c%d\",\"kind2\":\"c%d\"}", i ? "," : "", i, i % 4, i % 4);
        snprintf(bulk + n, cap - n, "}}");
        tc_request(tc, bulk, &resp);
        ASSERT_CONTAINS(resp, "inserted", "bulk insert fixture rows");
        free(bulk); free(resp); resp = NULL;
        for (int i = 0; i < 2400; i += 3) {
            char req[160];
            snprintf(req, sizeof(req), "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"bmc\",\"key\":\"r%05d\"}", i);
            tc_request(tc, req, &resp); free(resp); resp = NULL;
        }
        tc_close(tc);
    }
    char fpath[PATH_MAX];
    snprintf(fpath, sizeof(fpath), "%s/default/bmc/fields.conf", root);
    char *conf0 = tu_read_file(fpath);
    int base[4];
    for (int c = 0; c < 4; c++) {
        char v[8]; snprintf(v, sizeof(v), "c%d", c);
        base[c] = bitmap_count(&env, "kind2", v);
        ASSERT_TRUE(base[c] > 0 && bitmap_count(&env, "kind", v) == base[c], "baseline bitmap equals scan");
    }
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_pause_config(root, "after-indexes"), 0, "enable pause");
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0, "restart with pause hook");
    if (env.daemon_pid <= 0) { free(conf0); return 1; }
    pid_t child = trigger_request_child(&env,
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"bmc\",\"fields\":[\"extra:int:default=7\"]}");
    ASSERT_TRUE(child > 0, "spawn request");
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/bmc/.rebuild-test-after-indexes.active", root);
    int pause_rc = wait_for_path(marker, pause_wait_ms);
    if (pause_rc != 0 && expect_pause_reached) test_env_diag_port(&env, "pause-miss");
    if (expect_pause_reached)
        ASSERT_EQ_INT(pause_rc, 0, "rebuild reaches the post-index pause");
    test_env_kill(&env);
    unlink(marker);
    if (child > 0) waitpid(child, NULL, 0);
    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0, "restart recovers");
    if (env.daemon_pid > 0) {
        char *conf1 = tu_read_file(fpath);
        /* The early kill can land after the commit point on a fast host: the
           transaction then completed and fields.conf legitimately carries the
           added field. Both outcomes must leave every bitmap consistent with
           the served keyfile and every row intact. */
        ASSERT_TRUE(conf0 && conf1 &&
                    (strcmp(conf0, conf1) == 0 || strstr(conf1, "extra:int")),
                    "fields.conf is either rolled back or committed");
        for (int c = 0; c < 4; c++) {
            char v[8]; snprintf(v, sizeof(v), "c%d", c);
            ASSERT_EQ_INT(bitmap_count(&env, "kind", v), base[c], "bitmap rebuilt against the restored keyfile");
        }
        free(conf1);
        test_env_stop(&env);
    }
    free(conf0);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* 2026.11.2 wrote every rebuild-txn meta with `old_layout=1`. A root
   upgraded from that release can still carry an interrupted vacuum, so the
   hand-written 2026.11.2 manifest must recover. Must pass before and after
   the T3 tightening (parse_meta requires old_layout=1; the gate's raw reader
   keeps treating absent/0 as a pre-2026.11.1 artifact). */
static int test_2026_11_2_meta(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(create_object_with_records(&env, "txn112", 12), 0,
                  "create packed fixture");
    test_env_stop_keep(&env);

    char obj[PATH_MAX], active[PATH_MAX], rollback[PATH_MAX], fields[PATH_MAX],
         meta[PATH_MAX], data[PATH_MAX], staged[PATH_MAX];
    snprintf(obj, sizeof(obj), "%s/default/txn112", root);
    snprintf(active, sizeof(active), "%s/.rebuild_txn.active", obj);
    snprintf(rollback, sizeof(rollback), "%s/fields.conf.rollback", active);
    snprintf(fields, sizeof(fields), "%s/fields.conf", obj);
    snprintf(meta, sizeof(meta), "%s/meta", active);
    snprintf(data, sizeof(data), "%s/data", obj);
    snprintf(staged, sizeof(staged), "%s/data", active);
    ASSERT_EQ_INT(mkdir(active, 0755), 0,
                  "stage the interrupted 2026.11.2 transaction");
    ASSERT_EQ_INT(tu_run_cmd("cp '%s' '%s'", fields, rollback), 0,
                  "retain fields rollback copy");
    ASSERT_EQ_INT(tu_run_cmd("mv '%s' '%s'", data, staged), 0,
                  "move data into the active transaction");
    int streams = read_schema_streams(root, "txn112");
    ASSERT_TRUE(streams > 0, "schema.conf records the object stream count");
    char m[256];
    snprintf(m, sizeof(m),
             "version=1\nold_splits=8\nold_streams=%d\n"
             "indexes_may_change=0\nold_layout=1\n", streams);
    ASSERT_EQ_INT(write_text_file(meta, m), 0,
                  "write the exact 2026.11.2 manifest");

    ASSERT_EQ_INT(test_env_start_at(&env, root, saved_port), 0,
                  "restart recovers the interrupted 2026.11.2 transaction");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(request_count(&env, "txn112"), 12,
                      "every record is served after recovery");
        ASSERT_TRUE(access(active, F_OK) != 0,
                    "the active state is consumed");
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_pk_bitmap_after_indexes(void) {
    return pk_bitmap_after_indexes_run(60000, 1);
}

/* SIGKILL during the rebuild walk, before rebuild_bitmap_indexes records
   indexes_may_change — the exact window where the walk's kf-growth remap
   leaves live .bm files at the new slot numbering while the meta still
   promises the indexes never changed. */
static int test_pk_bitmap_before_index_flag(void) {
    return pk_bitmap_after_indexes_run(10, 0);
}

static int append_env_line(const char *db_root, const char *line) {
    char base[PATH_MAX], env_path[PATH_MAX + 16];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (!slash) return -1;
    *slash = '\0';
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    FILE *f = fopen(env_path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

/* D18 (vacuum side): a reshard whose index rebuild fails and whose rollback
   then fails must end the daemon (no reply), and the next start without the
   knobs completes the rollback to the untouched object. */
static int test_vacuum_abort_failure_fail_stops(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);
    const char *object = "vabortfs";

    char *resp = NULL;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"vabortfs\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"score:int\",\"title:varchar:64\"],"
        "\"indexes\":[\"score\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create indexed object");
    free(resp); resp = NULL;
    for (int i = 0; i < 20; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"vabortfs\","
            "\"key\":\"k%02d\",\"value\":{\"score\":%d,\"title\":\"t%d\"}}", i, i, i);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "insert");
        free(resp); resp = NULL;
    }
    tc_close(tc);
    test_env_stop_keep(&env);

    ASSERT_EQ_INT(append_env_line(saved_db_root, "export INDEX_TEST_FAIL_NEXT_BUILD=5"), 0,
                  "arm reindex failure");
    ASSERT_EQ_INT(append_env_line(saved_db_root,
                                  "export REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA=5"), 0,
                  "arm rollback failure");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0, "restart");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", saved_db_root); return 1; }

    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect");
    resp = NULL;
    if (tc) {
        (void)tc_request(tc,
            "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vabortfs\",\"splits\":16}",
            &resp);
        tc_close(tc);
    }
    ASSERT_TRUE(!resp || (!strstr(resp, "\"status\"") && !strstr(resp, "\"error\"")),
                "no reply: the connection closed");
    if (resp && (strstr(resp, "\"status\"") || strstr(resp, "\"error\"")))
        fprintf(stderr, "vacuum reply: %s\n", resp);
    free(resp);

    int exited = 0;
    for (int t = 0; t < 30000 && !exited; t += 20) {
        siginfo_t si;
        memset(&si, 0, sizeof(si));
        if (waitid(P_PID, (id_t)env.daemon_pid, &si, WEXITED | WNOHANG | WNOWAIT) == 0 &&
            si.si_pid == env.daemon_pid) exited = 1;
        else usleep(20000);
    }
    ASSERT_TRUE(exited, "the daemon process exited");
    test_env_kill(&env);   /* reaps (or kills, on failure) */
    env.daemon_pid = 0;
    char base[PATH_MAX];
    snprintf(base, sizeof(base), "%s", saved_db_root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    ASSERT_EQ_INT(tu_run_cmd("grep -rqF -- 'REBUILD-TXN' '%s/logs'", base), 0,
                  "error log names REBUILD-TXN");
    ASSERT_EQ_INT(tu_run_cmd("grep -rqF -- 'aborting, startup recovery finishes the rollback' '%s/logs'",
                             base), 0, "error log carries the fail-stop text");

    ASSERT_EQ_INT(tu_run_cmd("sed -i.bak -e '/^export INDEX_TEST_FAIL_NEXT_BUILD/d' "
                             "-e '/^export REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA/d' "
                             "'%s/db.env' && rm -f '%s/db.env.bak'", base, base), 0,
                  "remove knobs");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "restart completes the rollback");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(read_schema_splits(saved_db_root, object), 8,
                      "schema.conf splits is still 8");
        ASSERT_EQ_INT(request_count(&env, object), 20, "count 20");
        tc = tc_connect(&cfg);
        resp = NULL;
        if (tc) {
            tc_request(tc,
                "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"vabortfs\","
                "\"criteria\":[{\"field\":\"score\",\"op\":\"eq\",\"value\":\"7\"}]}", &resp);
            tc_close(tc);
        }
        ASSERT_CONTAINS(resp, "\"key\":\"k07\"", "indexed find returns its record");
        free(resp);
        test_env_stop(&env);
    } else {
        tu_run_cmd("rm -rf '%s'", saved_db_root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

/* D18 narrowing: a reshard whose index rebuild fails rolls back completely,
   but the rollback's final cleanup (rmrf of .rebuild_txn.done) fails. That
   cleanup-only failure must NOT fail-stop: the daemon replies with the
   normal "original data restored" error, logs a REBUILD-TXN WARN, keeps
   serving, and the next start removes the leftover .done. The cleanup
   failure is forced by planting an unremovable entry (a 0500 directory with
   a file) inside .rebuild_txn.active during the after-stage pause; root
   ignores directory permissions, so the cleanup-failure assertions only
   apply to a non-root run. */
static int test_vacuum_abort_cleanup_only_no_fail_stop(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);
    const char *object = "vabortcl";
    int as_root = geteuid() == 0;

    char *resp = NULL;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"vabortcl\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"score:int\",\"title:varchar:64\"],"
        "\"indexes\":[\"score\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create indexed object");
    free(resp); resp = NULL;
    for (int i = 0; i < 20; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"vabortcl\","
            "\"key\":\"k%02d\",\"value\":{\"score\":%d,\"title\":\"t%d\"}}", i, i, i);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "insert");
        free(resp); resp = NULL;
    }
    tc_close(tc);
    test_env_stop_keep(&env);

    ASSERT_EQ_INT(append_env_line(saved_db_root, "export INDEX_TEST_FAIL_NEXT_BUILD=5"), 0,
                  "arm reindex failure");
    ASSERT_EQ_INT(append_env_line(saved_db_root,
                                  "export REBUILD_TEST_PAUSE_PHASE=after-stage\n"
                                  "export REBUILD_TEST_PAUSE_MS=5000"), 0,
                  "arm after-stage pause");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0, "restart");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", saved_db_root); return 1; }

    char base[PATH_MAX];
    snprintf(base, sizeof(base), "%s", saved_db_root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    char resp_path[PATH_MAX + 32];
    snprintf(resp_path, sizeof(resp_path), "%s/vacuum-reply.txt", base);

    pid_t child = fork();
    if (child == 0) {
        TestClient *c = tc_connect(&cfg);
        if (!c) _exit(2);
        char *r = NULL;
        (void)tc_request(c,
            "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"vabortcl\",\"splits\":16}",
            &r);
        tc_close(c);
        FILE *f = fopen(resp_path, "w");
        if (f) { if (r) fputs(r, f); fclose(f); }
        free(r);
        _exit(0);
    }
    ASSERT_TRUE(child > 0, "spawn vacuum request");

    char marker[PATH_MAX], active[PATH_MAX], pin[PATH_MAX], pin_file[PATH_MAX],
         done[PATH_MAX], done_pin[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/%s/.rebuild-test-after-stage.active",
             saved_db_root, object);
    snprintf(active, sizeof(active), "%s/default/%s/.rebuild_txn.active",
             saved_db_root, object);
    snprintf(done, sizeof(done), "%s/default/%s/.rebuild_txn.done",
             saved_db_root, object);
    snprintf(pin, sizeof(pin), "%s/pin", active);
    snprintf(pin_file, sizeof(pin_file), "%s/keep", pin);
    snprintf(done_pin, sizeof(done_pin), "%s/pin", done);
    int marker_rc = wait_for_path(marker, 60000);
    if (marker_rc != 0) test_env_diag_port(&env, "pause-miss");
    ASSERT_EQ_INT(marker_rc, 0, "rebuild reaches the after-stage pause");
    ASSERT_EQ_INT(mkdir(pin, 0755), 0, "plant directory in the active txn");
    ASSERT_EQ_INT(write_text_file(pin_file, "pin\n"), 0, "plant file");
    ASSERT_EQ_INT(chmod(pin, 0500), 0, "make planted directory unremovable");
    if (child > 0) waitpid(child, NULL, 0);

    FILE *rf = fopen(resp_path, "r");
    char reply[1024] = {0};
    if (rf) { size_t n = fread(reply, 1, sizeof(reply) - 1, rf); reply[n] = '\0'; fclose(rf); }
    ASSERT_CONTAINS(reply, "original data restored",
                    "vacuum replies with the normal rollback error");

    siginfo_t si;
    memset(&si, 0, sizeof(si));
    int exited = waitid(P_PID, (id_t)env.daemon_pid, &si,
                        WEXITED | WNOHANG | WNOWAIT) == 0 && si.si_pid == env.daemon_pid;
    ASSERT_TRUE(!exited, "the daemon keeps running (no fail-stop)");
    ASSERT_EQ_INT(request_count(&env, object), 20, "count 20 after the rollback");
    ASSERT_EQ_INT(read_schema_splits(saved_db_root, object), 8,
                  "schema.conf splits restored to 8");
    if (!as_root) {
        ASSERT_TRUE(access(done_pin, F_OK) == 0,
                    "the .done leftover remains after the cleanup failure");
        ASSERT_EQ_INT(tu_run_cmd("grep -rqF -- 'the rollback completed (original data restored) "
                                 "but removing' '%s/logs'", base), 0,
                      "log carries the REBUILD-TXN cleanup WARN");
        ASSERT_TRUE(tu_run_cmd("grep -rqF -- 'aborting, startup recovery finishes the rollback' "
                               "'%s/logs'", base) != 0,
                    "no fail-stop line was logged");
    } else {
        /* The harness has no skip counter: report the three assertions as
           TAP SKIP directives (not counted as passes). */
        TAP_DIAG("# SKIP running as root: directory permissions do not block "
                 "removal, so the cleanup-only failure path is not exercised "
                 "(.done-remains / WARN / no-fail-stop assertions skipped)\n");
    }
    chmod(done_pin, 0755);
    chmod(pin, 0755);

    test_env_stop_keep(&env);
    ASSERT_EQ_INT(tu_run_cmd("sed -i.bak -e '/^export INDEX_TEST_FAIL_NEXT_BUILD/d' "
                             "-e '/^export REBUILD_TEST_PAUSE_/d' "
                             "'%s/db.env' && rm -f '%s/db.env.bak'", base, base), 0,
                  "remove knobs");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0,
                  "restart removes the .done leftover");
    if (env.daemon_pid > 0) {
        ASSERT_TRUE(access(done, F_OK) != 0, "startup recovery removed .rebuild_txn.done");
        ASSERT_EQ_INT(request_count(&env, object), 20, "count 20 after restart");
        tc = tc_connect(&cfg);
        resp = NULL;
        if (tc) {
            tc_request(tc,
                "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"vabortcl\","
                "\"criteria\":[{\"field\":\"score\",\"op\":\"eq\",\"value\":\"7\"}]}", &resp);
            tc_close(tc);
        }
        ASSERT_CONTAINS(resp, "\"key\":\"k07\"", "indexed find returns its record");
        free(resp);
        test_env_stop(&env);
    } else {
        tu_run_cmd("rm -rf '%s'", saved_db_root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A single insert issued while a reshard (vacuum splits) holds the object's
   rebuild write lock must block until the rebuild commits, then succeed and
   land in the rebuilt object. Replaces the auto-vacuum streams-mismatch
   variant dropped from test_auto_vacuum.c when plain vacuum stopped turning
   into a rebuild (audit slice 4 D-2/AV-1). The rebuild is held at the
   after-stage pause seam (REBUILD_TEST_PAUSE_*), so the insert is in flight
   while the wrlock is held. */
static int test_rebuild_blocks_concurrent_insert(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int saved_port = env.port;
    char saved_db_root[256];
    snprintf(saved_db_root, sizeof(saved_db_root), "%s", env.db_root);
    const char *object = "rbinsert";
    ASSERT_EQ_INT(create_object_with_records(&env, object, 30), 0,
                  "create concurrent-insert fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(append_env_line(saved_db_root,
                                  "export REBUILD_TEST_PAUSE_PHASE=after-stage\n"
                                  "export REBUILD_TEST_PAUSE_MS=3000"), 0,
                  "arm after-stage pause");
    ASSERT_EQ_INT(test_env_start_at(&env, saved_db_root, saved_port), 0, "restart");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", saved_db_root); return 1; }

    pid_t vac_pid = trigger_splits_rebuild(&env, object);
    ASSERT_TRUE(vac_pid > 0, "spawn reshard request");
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/%s/.rebuild-test-after-stage.active",
             saved_db_root, object);
    int marker_rc = wait_for_path(marker, 60000);
    if (marker_rc != 0) test_env_diag_port(&env, "pause-miss");
    ASSERT_EQ_INT(marker_rc, 0, "reshard reaches the after-stage pause");

    pid_t ins_pid = -1;
    if (marker_rc == 0) {
        ins_pid = fork();
        if (ins_pid == 0) {
            TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
            TestClient *tc = tc_connect(&cfg);
            if (!tc) _exit(2);
            char *resp = NULL;
            int rc = tc_request(tc,
                "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rbinsert\","
                "\"key\":\"concurrent\",\"value\":{\"score\":999,\"title\":\"c\"}}", &resp);
            int ok = rc == 0 && resp && SAFE_STRSTR(resp, "\"status\":\"inserted\"");
            free(resp);
            tc_close(tc);
            _exit(ok ? 0 : 3);
        }
    }
    ASSERT_TRUE(ins_pid > 0, "spawn concurrent insert");
    if (ins_pid > 0) {
        struct timespec blocked_wait = { 0, 500 * 1000000L };
        nanosleep(&blocked_wait, NULL);
        int status = 0;
        int early = waitpid(ins_pid, &status, WNOHANG);
        /* The marker is unlinked when the pause ends, so its presence after
           the check proves the rebuild still held the lock throughout. */
        int still_paused = access(marker, F_OK) == 0;
        if (still_paused)
            ASSERT_EQ_INT(early, 0, "insert blocks while the rebuild holds the write lock");
        int reaped = early == ins_pid;
        for (int i = 0; i < 600 && !reaped; i++) {
            if (waitpid(ins_pid, &status, WNOHANG) == ins_pid) { reaped = 1; break; }
            struct timespec poll = { 0, 100 * 1000000L };
            nanosleep(&poll, NULL);
        }
        if (!reaped) { kill(ins_pid, SIGKILL); waitpid(ins_pid, NULL, 0); }
        ASSERT_TRUE(reaped && WIFEXITED(status) && WEXITSTATUS(status) == 0,
                    "insert completes after the rebuild releases the write lock");
    }
    int vac_status = 0;
    if (vac_pid > 0) waitpid(vac_pid, &vac_status, 0);
    ASSERT_TRUE(WIFEXITED(vac_status) && WEXITSTATUS(vac_status) == 0, "reshard request completed");
    ASSERT_EQ_INT(read_schema_splits(saved_db_root, object), 16, "reshard committed (splits 16)");
    ASSERT_EQ_INT(request_count(&env, object), 31, "count includes the concurrent insert");
    char *got = request_get(&env, object, "concurrent");
    ASSERT_CONTAINS(got, "\"score\":999", "concurrent insert readable after the reshard");
    free(got);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

#define PACKED_CRASH(name, op, phase) \
    static int name(void) { return packed_crash_case(op, phase); }
PACKED_CRASH(test_pk_add_stage,    0, "after-stage")
PACKED_CRASH(test_pk_add_walk,     0, "after-walk")
PACKED_CRASH(test_pk_add_meta,     0, "after-metadata")
PACKED_CRASH(test_pk_add_commit,   0, "after-commit")
PACKED_CRASH(test_pk_edit_stage,   1, "after-stage")
PACKED_CRASH(test_pk_edit_walk,    1, "after-walk")
PACKED_CRASH(test_pk_edit_meta,    1, "after-metadata")
PACKED_CRASH(test_pk_edit_commit,  1, "after-commit")
PACKED_CRASH(test_pk_compact_stage,  2, "after-stage")
PACKED_CRASH(test_pk_compact_walk,   2, "after-walk")
PACKED_CRASH(test_pk_compact_meta,   2, "after-metadata")
PACKED_CRASH(test_pk_compact_commit, 2, "after-commit")

TEST_REGISTER("test-rebuild-legacy-stage1-safe-restore", test_legacy_stage1)
TEST_REGISTER("test-rebuild-legacy-stage2-no-data-safe-restore", test_legacy_stage2_no_data)
TEST_REGISTER("test-rebuild-legacy-ambiguous-refuses-start", test_legacy_ambiguous)
TEST_REGISTER("test-rebuild-txn-crash-after-stage", test_txn_crash_after_stage)
TEST_REGISTER("test-rebuild-txn-crash-after-walk", test_txn_crash_after_walk)
TEST_REGISTER("test-rebuild-txn-crash-after-metadata-splits", test_txn_crash_after_metadata_splits)
TEST_REGISTER("test-rebuild-txn-edit-field-after-metadata", test_edit_crash_after_metadata)
TEST_REGISTER("test-rebuild-txn-done-cleanup-never-restores", test_done_cleanup)
TEST_REGISTER("test-rebuild-txn-recovery-idempotent", test_recovery_idempotent)
TEST_REGISTER("test-rebuild-txn-2026-11-2-meta", test_2026_11_2_meta)
TEST_REGISTER("test-rebuild-txn-embedded-lock", test_embedded_open_respects_daemon_lock)
TEST_REGISTER("test-rebuild-txn-packed-add-after-stage", test_pk_add_stage)
TEST_REGISTER("test-rebuild-txn-packed-add-after-walk", test_pk_add_walk)
TEST_REGISTER("test-rebuild-txn-packed-add-after-metadata", test_pk_add_meta)
TEST_REGISTER("test-rebuild-txn-packed-add-after-commit", test_pk_add_commit)
TEST_REGISTER("test-rebuild-txn-packed-edit-after-stage", test_pk_edit_stage)
TEST_REGISTER("test-rebuild-txn-packed-edit-after-walk", test_pk_edit_walk)
TEST_REGISTER("test-rebuild-txn-packed-edit-after-metadata", test_pk_edit_meta)
TEST_REGISTER("test-rebuild-txn-packed-edit-after-commit", test_pk_edit_commit)
TEST_REGISTER("test-rebuild-txn-packed-compact-after-stage", test_pk_compact_stage)
TEST_REGISTER("test-rebuild-txn-packed-compact-after-walk", test_pk_compact_walk)
TEST_REGISTER("test-rebuild-txn-packed-compact-after-metadata", test_pk_compact_meta)
TEST_REGISTER("test-rebuild-txn-packed-compact-after-commit", test_pk_compact_commit)
TEST_REGISTER("test-rebuild-txn-packed-bitmap-after-indexes", test_pk_bitmap_after_indexes)
TEST_REGISTER("test-rebuild-txn-packed-bitmap-before-index-flag", test_pk_bitmap_before_index_flag)
TEST_REGISTER("test-vacuum-abort-failure-fail-stops", test_vacuum_abort_failure_fail_stops)
TEST_REGISTER("test-vacuum-abort-cleanup-only-no-fail-stop", test_vacuum_abort_cleanup_only_no_fail_stop)
TEST_REGISTER("test-rebuild-blocks-concurrent-insert", test_rebuild_blocks_concurrent_insert)
