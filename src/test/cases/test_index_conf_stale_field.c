/* src/test/cases/test_index_conf_stale_field.c
 *
 * A stale index.conf line (one naming a field that fields.conf does not
 * declare) must never wedge an object:
 *  - preflight: `vacuum` with `splits` (reshard) and `truncate` refuse up
 *    front with `index.conf names unknown field <f>` and never begin the
 *    rebuild transaction (the daemon keeps serving, nothing staged);
 *  - `reindex` skips the stale lines (reported as `skipped_invalid_specs`)
 *    and still rebuilds every valid index; `remove-index` clears the lines,
 *    after which the reshard runs;
 *  - the bmfix startup repair skips a stale bitmap line instead of disabling
 *    writes to the object (remove-index then clears the line and writes
 *    resume);
 *  - a stale line that appears after the preflight (here: written while the
 *    rebuild is paused) does not break the rollback: the runtime rollback
 *    completes (`original data restored`, daemon alive) and startup crash
 *    recovery finishes the rollback instead of refusing to start.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

static char *sf_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int sf_env_path(const char *db_root, char *out, size_t cap) {
    char base[PATH_MAX];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (!slash) return -1;
    *slash = '\0';
    snprintf(out, cap, "%s/db.env", base);
    return 0;
}

static int sf_append_env(const char *db_root, const char *line) {
    char path[PATH_MAX];
    if (sf_env_path(db_root, path, sizeof(path)) != 0) return -1;
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

static int sf_drop_env(const char *db_root, const char *name) {
    char path[PATH_MAX];
    if (sf_env_path(db_root, path, sizeof(path)) != 0) return -1;
    return tu_run_cmd("sed -i.bak '/^export %s/d' '%s' && rm -f '%s.bak'",
                      name, path, path);
}

static int sf_append_conf(const char *db_root, const char *obj, const char *line) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/%s/indexes/index.conf", db_root, obj);
    FILE *f = fopen(p, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

static int sf_create(TestEnv *env, const char *obj, int nrec) {
    char *r = sf_req(env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"age:int\",\"name:varchar:32\",\"flag:bool\"],"
        "\"indexes\":[\"age\",\"name\",\"flag\"]}", obj);
    r = sf_req(env, req);
    int ok = r && strstr(r, "\"status\":\"created\"");
    if (!ok) fprintf(stderr, "create-object reply: %s\n", r ? r : "(null)");
    free(r);
    if (!ok) return -1;
    for (int i = 0; i < nrec; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
            "\"key\":\"k%d\",\"value\":{\"age\":%d,\"name\":\"n%d\",\"flag\":%s}}",
            obj, i, i, i, (i % 2) ? "true" : "false");
        r = sf_req(env, req);
        ok = r && strstr(r, "\"status\":\"inserted\"");
        if (!ok) fprintf(stderr, "insert %d reply: %s\n", i, r ? r : "(null)");
        free(r);
        if (!ok) return -1;
    }
    return 0;
}

static int sf_count(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    if (criteria)
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s}",
            obj, criteria);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    char *r = sf_req(env, req);
    int n = r ? tu_parse_count(r) : -1;
    free(r);
    return n;
}

static int sf_find_n(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s,"
        "\"limit\":1000}", obj, criteria);
    char *r = sf_req(env, req);
    int n = 0;
    for (const char *p = r; p && (p = strstr(p, "\"key\":")); p += 6) n++;
    if (!r) n = -1;
    free(r);
    return n;
}

static int sf_schema_splits(const char *db_root, const char *obj) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/schema.conf", db_root);
    char *s = tu_read_file(path);
    if (!s) return -1;
    char pat[256];
    snprintf(pat, sizeof(pat), "default:%s:", obj);
    char *p = strstr(s, pat);
    int splits = p ? atoi(p + strlen(pat)) : -1;
    free(s);
    return splits;
}

static int sf_txn_active(const char *db_root, const char *obj) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/%s/.rebuild_txn.active", db_root, obj);
    return access(p, F_OK) == 0;
}

static int sf_wait_for_path(const char *path, int timeout_ms) {
    for (int elapsed = 0; elapsed < timeout_ms; elapsed += 20) {
        if (access(path, F_OK) == 0) return 0;
        usleep(20000);
    }
    return -1;
}

/* Child process: vacuum --splits=16 on `obj`; exit 0 when the reply
   contains `expect`, 4 when it does not, 2/3 on transport failure. */
static pid_t sf_fork_reshard(TestEnv *env, const char *obj, const char *expect) {
    pid_t child = fork();
    if (child != 0) return child;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) _exit(2);
    char req[512], *resp = NULL;
    snprintf(req, sizeof(req),
             "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"%s\","
             "\"splits\":16}", obj);
    int rc = tc_request(tc, req, &resp);
    int ok = rc == 0 && resp && strstr(resp, expect);
    if (rc == 0 && !ok)
        fprintf(stderr, "reshard reply: %s\n", resp ? resp : "(null)");
    free(resp);
    tc_close(tc);
    _exit(rc != 0 ? 3 : (ok ? 0 : 4));
}

#define C_AGE5 "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"5\"}]"
#define C_FLAG "[{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"true\"}]"

/* ------------------------------------------------------------------ */

static int test_index_conf_stale_preflight_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(sf_create(&env, "sp", 20), 0, "fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(sf_append_conf(root, "sp", "ghost"), 0, "append stale single-field line");
    ASSERT_EQ_INT(sf_append_conf(root, "sp", "age+phantom"), 0, "append stale composite line");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart with stale lines");
    if (env.daemon_pid <= 0) goto out;

    /* Reshard: refused before the transaction begins. */
    char *r = sf_req(&env, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"sp\",\"splits\":16}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") &&
                strstr(r, "index.conf names unknown field ghost"),
                "reshard refused naming the stale field");
    if (!r || !strstr(r, "unknown field")) fprintf(stderr, "vacuum reply: %s\n", r ? r : "(null)");
    free(r);
    ASSERT_TRUE(!sf_txn_active(root, "sp"), "no rebuild transaction left behind");
    ASSERT_EQ_INT(sf_schema_splits(root, "sp"), 8, "splits unchanged");
    ASSERT_EQ_INT(sf_count(&env, "sp", NULL), 20, "daemon serving, count unchanged");

    /* Truncate: refused the same way, data kept. */
    r = sf_req(&env, "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"sp\"}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") &&
                strstr(r, "index.conf names unknown field ghost"),
                "truncate refused naming the stale field");
    if (!r || !strstr(r, "unknown field")) fprintf(stderr, "truncate reply: %s\n", r ? r : "(null)");
    free(r);
    ASSERT_TRUE(!sf_txn_active(root, "sp"), "no rebuild transaction left behind (truncate)");
    ASSERT_EQ_INT(sf_count(&env, "sp", NULL), 20, "truncate kept every record");

    /* reindex skips the stale lines and rebuilds the valid indexes. */
    r = sf_req(&env, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"sp\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"reindexed\""), "reindex succeeds");
    ASSERT_TRUE(r && strstr(r, "\"skipped_invalid_specs\":2"),
                "reindex reports both stale lines");
    if (!r || !strstr(r, "\"skipped_invalid_specs\":2")) fprintf(stderr, "reindex reply: %s\n", r ? r : "(null)");
    free(r);
    ASSERT_EQ_INT(sf_find_n(&env, "sp", C_AGE5), 1, "age index answers after reindex");
    ASSERT_EQ_INT(sf_count(&env, "sp", C_FLAG), 10, "flag bitmap answers after reindex");

    /* remove-index clears the stale lines; the reshard then runs. */
    r = sf_req(&env, "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"sp\",\"field\":\"ghost\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"removed\""), "remove-index ghost");
    free(r);
    r = sf_req(&env, "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"sp\",\"field\":\"age+phantom\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"removed\""), "remove-index age+phantom");
    free(r);
    r = sf_req(&env, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"sp\",\"splits\":16}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "reshard succeeds once index.conf is clean");
    if (r && strstr(r, "\"error\"")) fprintf(stderr, "vacuum reply: %s\n", r);
    free(r);
    ASSERT_EQ_INT(sf_schema_splits(root, "sp"), 16, "resharded to 16");
    ASSERT_EQ_INT(sf_count(&env, "sp", NULL), 20, "count after reshard");
    ASSERT_EQ_INT(sf_find_n(&env, "sp", C_AGE5), 1, "age index after reshard");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "clean restart");
    if (env.daemon_pid <= 0) goto out;
    ASSERT_EQ_INT(sf_count(&env, "sp", NULL), 20, "count after restart");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The bmfix startup repair resolves bitmap fields from index.conf; a stale
   explicit `:bitmap` line must be skipped, not turn the repair into a
   failure that disables writes to the object. */
static int test_index_conf_stale_bmfix_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(sf_create(&env, "sb", 20), 0, "fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(sf_append_conf(root, "sb", "spectre:bitmap"), 0, "append stale bitmap line");
    char marker[PATH_MAX], disabled[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/sb/indexes/.bmfix-000", root);
    snprintf(disabled, sizeof(disabled), "%s/default/sb/indexes/.bmfix-disabled", root);
    ASSERT_EQ_INT(tu_run_cmd(": > '%s'", marker), 0, "plant a bmfix marker");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart with a pending marker");
    if (env.daemon_pid <= 0) goto out;
    ASSERT_TRUE(!tu_file_exists(marker), "marker consumed by the repair");
    ASSERT_TRUE(!tu_file_exists(disabled), "object writes not disabled");
    /* remove-index is a schema mutation: refused on a disabled object. */
    char *r = sf_req(&env, "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"sb\",\"field\":\"spectre:bitmap\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"removed\""), "remove-index of the stale spec accepted");
    if (!r || !strstr(r, "removed")) fprintf(stderr, "remove-index reply: %s\n", r ? r : "(null)");
    free(r);
    r = sf_req(&env,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"sb\","
        "\"key\":\"k20\",\"value\":{\"age\":20,\"name\":\"n20\",\"flag\":true}}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "writes accepted after the repair");
    if (!r || !strstr(r, "inserted")) fprintf(stderr, "insert reply: %s\n", r ? r : "(null)");
    free(r);
    ASSERT_EQ_INT(sf_count(&env, "sb", C_FLAG), 11, "flag bitmap correct after the repair");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Runtime rollback: a stale line written after the preflight passed (while
   the reshard is paused after staging), then the strict commit reindex fails
   (BT_TEST_PUBLISH_FAIL_STAGE=2, unconfirmed btree publication). The
   lenient rollback reindex must skip the stale line and complete — the
   daemon must not fail-stop. */
static int test_index_conf_stale_rollback_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(sf_create(&env, "sr", 20), 0, "fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(sf_append_env(root, "export REBUILD_TEST_PAUSE_PHASE=after-stage"), 0, "pause phase");
    ASSERT_EQ_INT(sf_append_env(root, "export REBUILD_TEST_PAUSE_MS=3000"), 0, "pause length");
    ASSERT_EQ_INT(sf_append_env(root, "export BT_TEST_PUBLISH_FAIL_STAGE=2"), 0, "arm commit failure");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart armed");
    if (env.daemon_pid <= 0) goto out;

    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/sr/.rebuild-test-after-stage.active", root);
    pid_t child = sf_fork_reshard(&env, "sr", "original data restored");
    ASSERT_TRUE(child > 0, "spawn reshard request");
    int mrc = sf_wait_for_path(marker, 60000);
    ASSERT_EQ_INT(mrc, 0, "reshard reaches the after-stage pause");
    ASSERT_EQ_INT(sf_append_conf(root, "sr", "ghost"), 0, "stale line appears mid-rebuild");
    int status = -1;
    if (child > 0) waitpid(child, &status, 0);
    ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                "reshard rolled back with original data restored");
    ASSERT_TRUE(!sf_txn_active(root, "sr"), "rollback consumed the transaction");
    ASSERT_EQ_INT(sf_schema_splits(root, "sr"), 8, "splits unchanged");
    ASSERT_EQ_INT(sf_count(&env, "sr", NULL), 20, "daemon still serving (no fail-stop), count unchanged");
    ASSERT_EQ_INT(sf_find_n(&env, "sr", C_AGE5), 1, "age index answers after rollback");
    ASSERT_EQ_INT(sf_count(&env, "sr", C_FLAG), 10, "flag bitmap answers after rollback");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(sf_drop_env(root, "REBUILD_TEST_PAUSE"), 0, "disarm pause");
    ASSERT_EQ_INT(sf_drop_env(root, "BT_TEST_PUBLISH_FAIL_STAGE"), 0, "disarm commit failure");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after rollback");
    if (env.daemon_pid <= 0) goto out;
    ASSERT_EQ_INT(sf_count(&env, "sr", NULL), 20, "count after restart");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Startup recovery: crash while the reshard is staged with a stale line in
   index.conf; the next start must finish the rollback (the recovery
   reindex skips the stale line) instead of refusing to start. */
static int test_index_conf_stale_recovery_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(sf_create(&env, "sc", 20), 0, "fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(sf_append_env(root, "export REBUILD_TEST_PAUSE_PHASE=after-stage"), 0, "pause phase");
    ASSERT_EQ_INT(sf_append_env(root, "export REBUILD_TEST_PAUSE_MS=30000"), 0, "pause length");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart armed");
    if (env.daemon_pid <= 0) goto out;

    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/sc/.rebuild-test-after-stage.active", root);
    pid_t child = sf_fork_reshard(&env, "sc", "\"");
    ASSERT_TRUE(child > 0, "spawn reshard request");
    ASSERT_EQ_INT(sf_wait_for_path(marker, 60000), 0, "reshard reaches the after-stage pause");
    ASSERT_EQ_INT(sf_append_conf(root, "sc", "ghost"), 0, "stale line");
    ASSERT_EQ_INT(sf_append_conf(root, "sc", "spectre:bitmap"), 0, "stale bitmap line");
    test_env_kill(&env);
    unlink(marker);
    if (child > 0) waitpid(child, NULL, 0);
    ASSERT_TRUE(sf_txn_active(root, "sc"), "crash left an active transaction");

    ASSERT_EQ_INT(sf_drop_env(root, "REBUILD_TEST_PAUSE"), 0, "disarm pause");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                  "startup recovery completes the rollback");
    if (env.daemon_pid <= 0) goto out;
    ASSERT_TRUE(!sf_txn_active(root, "sc"), "recovery consumed the transaction");
    ASSERT_EQ_INT(sf_schema_splits(root, "sc"), 8, "splits reverted");
    ASSERT_EQ_INT(sf_count(&env, "sc", NULL), 20, "count after recovery");
    ASSERT_EQ_INT(sf_find_n(&env, "sc", C_AGE5), 1, "age index after recovery");
    ASSERT_EQ_INT(sf_count(&env, "sc", C_FLAG), 10, "flag bitmap after recovery");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-index-conf-stale-preflight", test_index_conf_stale_preflight_run)
TEST_REGISTER("test-index-conf-stale-bmfix", test_index_conf_stale_bmfix_run)
TEST_REGISTER("test-index-conf-stale-rollback", test_index_conf_stale_rollback_run)
TEST_REGISTER("test-index-conf-stale-recovery", test_index_conf_stale_recovery_run)
