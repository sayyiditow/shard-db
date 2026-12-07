/* truncate on the rebuild transaction (docs/plans/2026-12-03-audit-slice4-
 * maintenance-fixes.md, T4: T-1, T-2, T-3, T-5, D18, D19).
 *
 * Fixture: an auto-key seq(sq) object with a btree (age), an explicit
 * bitmap (name), an auto-bitmap bool declared in `indexes` (flag), a trigram
 * (body) and a seq-defaulted field (n). Record i (0-based, inserted with an
 * auto key, so its key is i+1): age=i, name=g<i%3>, flag=(i even),
 * body="abcdef<i>" for even i else "zz<i>", n=i+1.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

static char *tt_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static void tt_base(const char *db_root, char *out, size_t cap) {
    snprintf(out, cap, "%s", db_root);
    char *slash = strrchr(out, '/');
    if (slash) *slash = '\0';
}

static int tt_append_env(const char *db_root, const char *line) {
    char base[PATH_MAX], path[PATH_MAX + 16];
    tt_base(db_root, base, sizeof(base));
    snprintf(path, sizeof(path), "%s/db.env", base);
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

/* Remove every db.env line starting with `export <name>` (portable sed). */
static int tt_drop_env(const char *db_root, const char *name) {
    char base[PATH_MAX];
    tt_base(db_root, base, sizeof(base));
    return tu_run_cmd("sed -i.bak '/^export %s/d' '%s/db.env' && rm -f '%s/db.env.bak'",
                      name, base, base);
}

static int tt_create(TestEnv *env, const char *obj, int nrec) {
    char *r = tt_req(env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
        "\"splits\":8,\"max_key\":8,\"auto_key\":\"seq(sq)\","
        "\"fields\":[\"age:int\",\"name:varchar:32\",\"flag:bool\","
        "\"body:varchar:64\",\"n:long:default=seq(s2)\"],"
        "\"indexes\":[\"age\",\"name:bitmap\",\"flag\",\"body:trigram\"]}", obj);
    r = tt_req(env, req);
    int ok = r && strstr(r, "\"status\":\"created\"");
    if (!ok) fprintf(stderr, "create-object reply: %s\n", r ? r : "(null)");
    free(r);
    if (!ok) return -1;
    for (int i = 0; i < nrec; i++) {
        char body[32];
        if (i % 2 == 0) snprintf(body, sizeof(body), "abcdef%d", i);
        else snprintf(body, sizeof(body), "zz%d", i);
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
            "\"value\":{\"age\":%d,\"name\":\"g%d\",\"flag\":%s,\"body\":\"%s\"}}",
            obj, i, i % 3, i % 2 == 0 ? "true" : "false", body);
        r = tt_req(env, req);
        char want[32];
        snprintf(want, sizeof(want), "\"key\":\"%d\"", i + 1);
        ok = r && strstr(r, "\"status\":\"inserted\"") && strstr(r, want);
        if (!ok) fprintf(stderr, "insert %d reply: %s\n", i, r ? r : "(null)");
        free(r);
        if (!ok) return -1;
    }
    return 0;
}

static int tt_count(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    if (criteria)
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s}",
            obj, criteria);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    char *r = tt_req(env, req);
    int n = r ? tu_parse_count(r) : -1;
    free(r);
    return n;
}

static char *tt_find(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s,"
        "\"limit\":1000}", obj, criteria);
    return tt_req(env, req);
}

static int tt_count_keys(const char *resp) {
    int n = 0;
    for (const char *p = resp; p && (p = strstr(p, "\"key\":")); p += 6) n++;
    return n;
}

static char *tt_agg_by_name(TestEnv *env, const char *obj) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"%s\","
        "\"group_by\":[\"name\"],\"aggregates\":[{\"fn\":\"count\",\"alias\":\"n\"}],"
        "\"order_by\":\"name\"}", obj);
    return tt_req(env, req);
}

#define C_AGE1  "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"1\"}]"
#define C_NAMEA "[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"g0\"}]"
#define C_FLAGT "[{\"field\":\"flag\",\"op\":\"eq\",\"value\":\"true\"}]"
#define C_BODY  "[{\"field\":\"body\",\"op\":\"contains\",\"value\":\"bcd\"}]"

/* Every fixture index answers exactly for `nrec` fixture records. */
static void tt_check_indexes(TestEnv *env, const char *obj, int nrec,
                             const char *label) {
    char m[256];
    int even = (nrec + 1) / 2;
    int g[3] = { (nrec + 2) / 3, (nrec + 1) / 3, nrec / 3 };

    snprintf(m, sizeof(m), "%s: count age=1 (btree)", label);
    ASSERT_EQ_INT(tt_count(env, obj, C_AGE1), nrec > 1 ? 1 : 0, m);
    char *r = tt_find(env, obj, C_AGE1);
    snprintf(m, sizeof(m), "%s: find age=1 returns key 2", label);
    ASSERT_TRUE(r && strstr(r, "\"key\":\"2\"") && tt_count_keys(r) == 1, m);
    free(r);

    snprintf(m, sizeof(m), "%s: count name=g0 (bitmap)", label);
    ASSERT_EQ_INT(tt_count(env, obj, C_NAMEA), g[0], m);
    snprintf(m, sizeof(m), "%s: count flag=true (auto bitmap)", label);
    ASSERT_EQ_INT(tt_count(env, obj, C_FLAGT), even, m);
    snprintf(m, sizeof(m), "%s: count body contains bcd (trigram)", label);
    ASSERT_EQ_INT(tt_count(env, obj, C_BODY), even, m);

    r = tt_find(env, obj, C_BODY);
    int keys_ok = r && tt_count_keys(r) == even;
    for (int i = 0; keys_ok && i < nrec; i += 2) {
        char want[32];
        snprintf(want, sizeof(want), "\"key\":\"%d\"", i + 1);
        if (!strstr(r, want)) keys_ok = 0;
    }
    snprintf(m, sizeof(m), "%s: trigram find returns exactly the even records", label);
    ASSERT_TRUE(keys_ok, m);
    if (!keys_ok) fprintf(stderr, "%s trigram find: %s\n", label, r ? r : "(null)");
    free(r);

    r = tt_agg_by_name(env, obj);
    for (int k = 0; k < 3; k++) {
        char want[64];
        snprintf(want, sizeof(want), "\"name\":\"g%d\",\"n\":%d", k, g[k]);
        snprintf(m, sizeof(m), "%s: aggregate group g%d = %d", label, k, g[k]);
        ASSERT_TRUE(r && strstr(r, want), m);
    }
    if (r && !strstr(r, "\"name\":\"g0\"")) fprintf(stderr, "%s agg: %s\n", label, r);
    free(r);
}

/* After a truncate with no write: every index answer is empty. */
static void tt_check_empty(TestEnv *env, const char *obj, const char *label) {
    char m[256];
    const char *crit[] = { C_AGE1, C_NAMEA, C_FLAGT, C_BODY };
    const char *nm[] = { "age", "name", "flag", "body" };
    for (int i = 0; i < 4; i++) {
        snprintf(m, sizeof(m), "%s: count via %s index is 0", label, nm[i]);
        ASSERT_EQ_INT(tt_count(env, obj, crit[i]), 0, m);
        char *r = tt_find(env, obj, crit[i]);
        snprintf(m, sizeof(m), "%s: find via %s index is empty", label, nm[i]);
        ASSERT_TRUE(r && tt_count_keys(r) == 0 && !strstr(r, "\"error\""), m);
        if (!(r && tt_count_keys(r) == 0)) fprintf(stderr, "%s find %s: %s\n", label, nm[i], r ? r : "(null)");
        free(r);
    }
    char *r = tt_agg_by_name(env, obj);
    snprintf(m, sizeof(m), "%s: aggregate has no groups", label);
    ASSERT_TRUE(r && !strstr(r, "\"name\":") && !strstr(r, "\"error\""), m);
    if (r && strstr(r, "\"name\":")) fprintf(stderr, "%s agg: %s\n", label, r);
    free(r);
}

/* Auto-key insert; returns the generated key as an int, -1 on failure.
   Also checks the seq-defaulted `n` equals `want_n` when want_n > 0. */
static long tt_insert_auto(TestEnv *env, const char *obj, long want_n) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
        "\"value\":{\"age\":900,\"name\":\"zz\",\"flag\":false,\"body\":\"q\"}}", obj);
    char *r = tt_req(env, req);
    long key = -1;
    const char *p = r ? strstr(r, "\"key\":\"") : NULL;
    if (p) key = strtol(p + 7, NULL, 10);
    if (key < 0) fprintf(stderr, "auto insert reply: %s\n", r ? r : "(null)");
    free(r);
    if (key > 0 && want_n > 0) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"%s\",\"key\":\"%ld\"}",
            obj, key);
        r = tt_req(env, req);
        char want[48];
        snprintf(want, sizeof(want), "\"n\":%ld", want_n);
        ASSERT_TRUE(r && strstr(r, want), "seq-defaulted n has the expected value");
        if (!(r && strstr(r, want))) fprintf(stderr, "get %ld: %s\n", key, r ? r : "(null)");
        free(r);
    }
    return key;
}

static char *tt_truncate(TestEnv *env, const char *obj) {
    char req[256];
    snprintf(req, sizeof(req),
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    return tt_req(env, req);
}

static int tt_path_exists(const char *db_root, const char *obj, const char *rel) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/%s/%s", db_root, obj, rel);
    struct stat st;
    return lstat(p, &st) == 0;
}

static int tt_no_txn(const char *db_root, const char *obj) {
    return !tt_path_exists(db_root, obj, ".rebuild_txn.active") &&
           !tt_path_exists(db_root, obj, ".rebuild_txn.done") &&
           !tt_path_exists(db_root, obj, ".rebuild_txn.preparing");
}

/* ------------------------------------------------------------------ */

static int test_truncate_restart_no_write(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(tt_create(&env, "trn", 3), 0, "fixture");
    char *r = tt_truncate(&env, "trn");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""), "truncate ok");
    free(r);
    test_env_stop_keep(&env);

    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                  "restart after truncate with no write succeeds");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(tt_count(&env, "trn", NULL), 0, "count 0 after restart");
        test_env_stop_keep(&env);
        ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                      "second restart succeeds");
    }
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_phantom_groups(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    const char *o = "tph";
    ASSERT_EQ_INT(tt_create(&env, o, 0), 0, "fixture (empty)");
    char req[512];
    const char *vals[2] = {
        "{\"age\":1,\"name\":\"a\",\"flag\":true,\"body\":\"abcdef\"}",
        "{\"age\":2,\"name\":\"b\",\"flag\":false,\"body\":\"abcdef\"}" };
    for (int i = 0; i < 2; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\",\"value\":%s}",
            o, vals[i]);
        char *r = tt_req(&env, req);
        ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "insert");
        free(r);
    }
    const char *ca = "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"1\"}]";
    const char *cn = "[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"a\"}]";
    const char *cf = C_FLAGT;
    const char *cb = C_BODY;
    const char *crit[4] = { ca, cn, cf, cb };
    /* Warm every index (mmaps cached) before the truncate. */
    for (int i = 0; i < 4; i++) {
        char *r = tt_find(&env, o, crit[i]);
        ASSERT_TRUE(r && tt_count_keys(r) >= 1, "pre-truncate find via index");
        free(r);
    }
    char *r = tt_agg_by_name(&env, o);
    ASSERT_TRUE(r && strstr(r, "\"name\":\"a\""), "pre-truncate aggregate");
    free(r);

    r = tt_truncate(&env, o);
    ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""), "truncate ok");
    free(r);

    for (int i = 0; i < 4; i++) {
        ASSERT_EQ_INT(tt_count(&env, o, crit[i]), 0, "post-truncate count via index is 0");
        r = tt_find(&env, o, crit[i]);
        ASSERT_TRUE(r && tt_count_keys(r) == 0, "post-truncate find via index is empty");
        free(r);
    }
    r = tt_agg_by_name(&env, o);
    ASSERT_TRUE(r && !strstr(r, "\"name\":"), "post-truncate aggregate has no groups");
    free(r);

    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
        "\"value\":{\"age\":3,\"name\":\"c\",\"flag\":true,\"body\":\"xyz\"}}", o);
    r = tt_req(&env, req);
    ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "insert after truncate");
    char newkey[64] = {0};
    const char *kp = r ? strstr(r, "\"key\":\"") : NULL;
    if (kp) snprintf(newkey, sizeof(newkey), "\"key\":\"%.*s\"",
                     (int)strcspn(kp + 7, "\""), kp + 7);
    free(r);

    r = tt_agg_by_name(&env, o);
    ASSERT_TRUE(r && strstr(r, "\"name\":\"c\",\"n\":1") &&
                !strstr(r, "\"name\":\"a\"") && !strstr(r, "\"name\":\"b\""),
                "aggregate returns exactly one group c (no phantom groups)");
    if (r && (strstr(r, "\"name\":\"a\"") || strstr(r, "\"name\":\"b\"")))
        fprintf(stderr, "phantom aggregate: %s\n", r);
    free(r);
    ASSERT_EQ_INT(tt_count(&env, o, ca), 0, "count age=1 is 0 after a new insert");
    r = tt_find(&env, o, cf);
    ASSERT_TRUE(r && tt_count_keys(r) == 1 && newkey[0] && strstr(r, newkey),
                "find flag=true returns only the new key");
    free(r);
    r = tt_find(&env, o, cb);
    ASSERT_TRUE(r && tt_count_keys(r) == 0, "body contains bcd is empty");
    free(r);
    snprintf(req, sizeof(req),
        "{\"mode\":\"describe-object\",\"dir\":\"default\",\"object\":\"%s\"}", o);
    r = tt_req(&env, req);
    ASSERT_TRUE(r && strstr(r, "\"age\"") && strstr(r, "name:bitmap") &&
                strstr(r, "\"flag\"") && strstr(r, "body:trigram"),
                "describe-object still lists the four indexes");
    if (!(r && strstr(r, "name:bitmap"))) fprintf(stderr, "describe: %s\n", r ? r : "(null)");
    free(r);
    const char *cnew[4] = {
        "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"3\"}]",
        "[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"c\"}]",
        C_FLAGT,
        "[{\"field\":\"body\",\"op\":\"contains\",\"value\":\"xyz\"}]" };
    for (int i = 0; i < 4; i++) {
        r = tt_find(&env, o, cnew[i]);
        ASSERT_TRUE(r && tt_count_keys(r) == 1 && newkey[0] && strstr(r, newkey),
                    "new record found through each index");
        free(r);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_sequence_reset(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    const char *o = "tsq";
    ASSERT_EQ_INT(tt_create(&env, o, 2), 0, "fixture with 2 auto-key records");
    char *r = tt_truncate(&env, o);
    ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""), "truncate ok");
    free(r);
    ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 1), 1, "next auto key is 1 after truncate");
    r = tt_req(&env, "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"tsq\","
                     "\"name\":\"sq\",\"action\":\"current\"}");
    ASSERT_TRUE(r && strstr(r, "\"value\":1"), "sequence sq current is 1");
    free(r);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

static pid_t tt_fork_truncate(TestEnv *env, const char *obj) {
    pid_t child = fork();
    if (child != 0) return child;
    char *r = tt_truncate(env, obj);
    free(r);
    _exit(0);
}

/* Crash at `phase`: returns 0 when the pause was reached and the daemon was
   killed there (pause config removed again for the restart). */
static int tt_crash_at(TestEnv *env, const char *root, int port, const char *obj,
                       const char *phase) {
    test_env_stop_keep(env);
    char line[128];
    snprintf(line, sizeof(line), "export REBUILD_TEST_PAUSE_PHASE=%s", phase);
    if (tt_append_env(root, line) != 0 ||
        tt_append_env(root, "export REBUILD_TEST_PAUSE_MS=30000") != 0) return -1;
    if (test_env_start_at(env, root, port) != 0) return -1;
    pid_t child = tt_fork_truncate(env, obj);
    char marker[PATH_MAX];
    snprintf(marker, sizeof(marker), "%s/default/%s/.rebuild-test-%s.active",
             root, obj, phase);
    int rc = -1;
    for (int i = 0; i < 3000; i++) {
        if (access(marker, F_OK) == 0) { rc = 0; break; }
        usleep(20000);
    }
    if (rc != 0) test_env_diag_port(env, "truncate pause-miss");
    test_env_kill(env);
    unlink(marker);
    if (child > 0) waitpid(child, NULL, 0);
    tt_drop_env(root, "REBUILD_TEST_PAUSE");
    return rc;
}

static int tt_crash_before_commit(const char *phase, const char *obj) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    ASSERT_EQ_INT(tt_create(&env, obj, 40), 0, "fixture with 40 records");
    ASSERT_EQ_INT(tt_crash_at(&env, root, port, obj, phase), 0,
                  "truncate reaches the pause point");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                  "restart rolls the truncate back");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(tt_count(&env, obj, NULL), 40, "all 40 records restored");
        tt_check_indexes(&env, obj, 40, phase);
        ASSERT_TRUE(tt_no_txn(root, obj), "no .rebuild_txn.* remains");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, obj, 41), 41,
                      "sequence untouched: next auto key is 41");
        test_env_stop(&env);
    } else {
        test_rm_rf(root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_crash_after_stage(void) {
    return tt_crash_before_commit("after-stage", "tcs");
}

static int test_truncate_crash_after_indexes(void) {
    return tt_crash_before_commit("after-indexes", "tci");
}

static int test_truncate_crash_after_commit(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    const char *o = "tcc";
    ASSERT_EQ_INT(tt_create(&env, o, 40), 0, "fixture with 40 records");
    ASSERT_EQ_INT(tt_crash_at(&env, root, port, o, "after-commit"), 0,
                  "truncate reaches after-commit");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                  "restart after a committed truncate succeeds");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(tt_count(&env, o, NULL), 0, "object is empty");
        ASSERT_TRUE(tt_no_txn(root, o), "no .rebuild_txn.* remains");
        ASSERT_TRUE(tt_path_exists(root, o, "data/kf") &&
                    tt_path_exists(root, o, "data/streams"),
                    "data/kf and data/streams exist");
        tt_check_empty(&env, o, "after-commit");
        test_env_stop_keep(&env);
        ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                      "second restart succeeds");
    }
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 41), 41,
                      "sequences not yet reset: next auto key is 41");
        char *r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""), "truncate again");
        free(r);
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 1), 1,
                      "re-run truncate resets sequences: next auto key is 1");
        test_env_stop(&env);
    } else {
        test_rm_rf(root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_refused_states(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    const char *o = "trf";
    ASSERT_EQ_INT(tt_create(&env, o, 4), 0, "fixture with 4 records");
    struct { const char *rel; const char *why; } cases[] = {
        { ".rebuild_txn.active", "truncate refused: an unfinished rebuild transaction exists" },
        { ".restore-1-1", "truncate refused: an interrupted restore stage exists" },
        { "data.legacy", "truncate refused: a legacy rebuild state exists" },
    };
    for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        char p[PATH_MAX];
        snprintf(p, sizeof(p), "%s/default/%s/%s", env.db_root, o, cases[i].rel);
        ASSERT_EQ_INT(mkdir(p, 0755), 0, "create the blocking directory");
        char *r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, cases[i].why), cases[i].why);
        if (!(r && strstr(r, cases[i].why))) fprintf(stderr, "reply: %s\n", r ? r : "(null)");
        free(r);
        ASSERT_EQ_INT(tt_count(&env, o, NULL), 4, "count unchanged after refusal");
        rmdir(p);
    }
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_failed_reindex_rolls_back(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    const char *o = "tfr";
    ASSERT_EQ_INT(tt_create(&env, o, 5), 0, "fixture with 5 records");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(tt_append_env(root, "export INDEX_TEST_FAIL_NEXT_BUILD=5"), 0,
                  "arm one-shot reindex failure");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid > 0) {
        char *r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, "truncate failed: cannot rebuild empty indexes") &&
                    strstr(r, "original data restored"),
                    "truncate fails and restores the original data");
        if (!(r && strstr(r, "original data restored"))) fprintf(stderr, "reply: %s\n", r ? r : "(null)");
        free(r);
        ASSERT_EQ_INT(tt_count(&env, o, NULL), 5, "count 5");
        tt_check_indexes(&env, o, 5, "failed-reindex");
        ASSERT_TRUE(tt_no_txn(root, o), "no .rebuild_txn.* remains");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 6), 6, "next auto key is 6");
        r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""),
                    "second truncate (seam consumed) succeeds");
        free(r);
        test_env_stop(&env);
    } else {
        test_rm_rf(root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_truncate_commit_not_durable(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    const char *o = "tnd";
    ASSERT_EQ_INT(tt_create(&env, o, 0), 0, "fixture");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(tt_append_env(root, "export REBUILD_TXN_TEST_COMMIT_SYNC_FAIL=5"), 0,
                  "arm one-shot commit sync failure");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 1), 1, "auto insert 1");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 2), 2, "auto insert 2");
        char *r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, "could not be made durable") &&
                    strstr(r, "sequences were not reset"),
                    "truncate replies the not-durable error");
        ASSERT_TRUE(r && strstr(r, "the object is already truncated") &&
                    strstr(r, "losing writes made after this truncate, until it is re-run successfully"),
                    "not-durable reply says the object is truncated and later writes may be lost");
        if (!(r && strstr(r, "could not be made durable") &&
              strstr(r, "the object is already truncated")))
            fprintf(stderr, "reply: %s\n", r ? r : "(null)");
        free(r);
        ASSERT_EQ_INT(tt_count(&env, o, NULL), 0, "count 0");
        ASSERT_TRUE(tt_path_exists(root, o, ".rebuild_txn.done"),
                    ".rebuild_txn.done is kept");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 3), 3,
                      "sequences not reset: next auto key is 3");
        r = tt_truncate(&env, o);
        ASSERT_TRUE(r && strstr(r, "\"status\":\"truncated\""),
                    "truncate again (seam consumed) succeeds");
        free(r);
        ASSERT_TRUE(tt_no_txn(root, o), "no .rebuild_txn.* remains");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 1), 1, "next auto key is 1");
        test_env_stop(&env);
    } else {
        test_rm_rf(root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Waits up to timeout_ms for the daemon to exit; reaps it. 1 = exited. */
static int tt_wait_daemon_exit(TestEnv *env, int timeout_ms) {
    for (int t = 0; t < timeout_ms; t += 20) {
        siginfo_t si;
        memset(&si, 0, sizeof(si));
        if (waitid(P_PID, (id_t)env->daemon_pid, &si,
                   WEXITED | WNOHANG | WNOWAIT) == 0 &&
            si.si_pid == env->daemon_pid) {
            test_env_kill(env);   /* reaps the exited daemon, closes the control fd */
            env->daemon_pid = 0;
            return 1;
        }
        usleep(20000);
    }
    return 0;
}

static int tt_logs_contain(const char *root, const char *needle) {
    char base[PATH_MAX];
    tt_base(root, base, sizeof(base));
    return tu_run_cmd("grep -rqF -- '%s' '%s/logs'", needle, base) == 0;
}

static int test_truncate_abort_failure_fail_stops(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    const char *o = "tab";
    ASSERT_EQ_INT(tt_create(&env, o, 5), 0, "fixture with 5 records");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(tt_append_env(root, "export INDEX_TEST_FAIL_NEXT_BUILD=5"), 0, "arm reindex failure");
    ASSERT_EQ_INT(tt_append_env(root, "export REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA=5"), 0,
                  "arm rollback failure");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) { test_rm_rf(root); return 1; }

    char *r = tt_truncate(&env, o);
    ASSERT_TRUE(!r || (!strstr(r, "\"status\"") && !strstr(r, "\"error\"")),
                "no reply: the connection closed");
    if (r && (strstr(r, "\"status\"") || strstr(r, "\"error\""))) fprintf(stderr, "reply: %s\n", r);
    free(r);
    ASSERT_TRUE(tt_wait_daemon_exit(&env, 30000), "the daemon process exited");
    if (env.daemon_pid > 0) test_env_kill(&env);
    ASSERT_TRUE(tt_logs_contain(root, "REBUILD-TXN"), "error log names REBUILD-TXN");
    ASSERT_TRUE(tt_logs_contain(root, "aborting, startup recovery finishes the rollback"),
                "error log carries the fail-stop text");
    ASSERT_TRUE(tt_path_exists(root, o, ".rebuild_txn.active"),
                ".rebuild_txn.active is left for startup recovery");

    /* With the knobs still in db.env, startup's rollback fails: the lenient
       rollback reindex consumes the re-armed INDEX_TEST_FAIL_NEXT_BUILD, and
       the abort seam also fires once the live data/ is already back. */
    /* Startup logs before the log files exist go to the daemon's stderr
       (inherited): capture it in a file under the test base for this one
       start (the case runs single-threaded in its process). */
    char base[PATH_MAX], cap_path[PATH_MAX + 32];
    tt_base(root, base, sizeof(base));
    snprintf(cap_path, sizeof(cap_path), "%s/refused-start.stderr", base);
    fflush(stderr);
    int saved_fd = dup(2);
    int cap_fd = open(cap_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (saved_fd >= 0 && cap_fd >= 0) dup2(cap_fd, 2);
    int start_rc = test_env_start_at(&env, root, port);
    fflush(stderr);
    if (saved_fd >= 0) { dup2(saved_fd, 2); close(saved_fd); }
    if (cap_fd >= 0) close(cap_fd);
    ASSERT_TRUE(start_rc != 0, "start with the knobs still armed is refused");
    if (start_rc == 0) test_env_kill(&env);
    char *cap = tu_read_file(cap_path);
    ASSERT_TRUE((cap && strstr(cap, "RECOVERY: rollback failed under")) ||
                tt_logs_contain(root, "RECOVERY: rollback failed under"),
                "stderr/log name the refused rollback");
    if (cap) fprintf(stderr, "%s", cap);
    free(cap);

    ASSERT_EQ_INT(tt_drop_env(root, "INDEX_TEST_FAIL_NEXT_BUILD"), 0, "remove reindex knob");
    ASSERT_EQ_INT(tt_drop_env(root, "REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA"), 0,
                  "remove rollback knob");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0,
                  "start without the knobs completes the rollback");
    if (env.daemon_pid > 0) {
        ASSERT_EQ_INT(tt_count(&env, o, NULL), 5, "count 5");
        tt_check_indexes(&env, o, 5, "after fail-stop recovery");
        ASSERT_TRUE(tt_no_txn(root, o), "no .rebuild_txn.* remains");
        ASSERT_EQ_INT((int)tt_insert_auto(&env, o, 6), 6, "next auto key is 6");
        test_env_stop(&env);
    } else {
        test_rm_rf(root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-truncate-restart-no-write", test_truncate_restart_no_write)
TEST_REGISTER("test-truncate-phantom-groups", test_truncate_phantom_groups)
TEST_REGISTER("test-truncate-sequence-reset", test_truncate_sequence_reset)
TEST_REGISTER("test-truncate-crash-before-commit-after-stage", test_truncate_crash_after_stage)
TEST_REGISTER("test-truncate-crash-before-commit-after-indexes", test_truncate_crash_after_indexes)
TEST_REGISTER("test-truncate-crash-after-commit", test_truncate_crash_after_commit)
TEST_REGISTER("test-truncate-refused-states", test_truncate_refused_states)
TEST_REGISTER("test-truncate-failed-reindex-rolls-back", test_truncate_failed_reindex_rolls_back)
TEST_REGISTER("test-truncate-commit-not-durable", test_truncate_commit_not_durable)
TEST_REGISTER("test-truncate-abort-failure-fail-stops", test_truncate_abort_failure_fail_stops)
