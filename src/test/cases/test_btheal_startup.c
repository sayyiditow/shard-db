/* Btree self-heal, stage 1: crash in the middle of an in-place btree edit,
   then restart. An object with pending markers and a btree index is rebuilt
   before serving and answers exactly; a clean stop, an idle kill and a
   bitmap-only object are not rebuilt; a heal flag on disk is honoured; a
   failed flag write refuses startup; a failed rebuild serves the object
   degraded with the flag kept.
   Each case runs in its own daemon and tmpdir. */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

typedef struct {
    TestEnv env;
    TestClient *tc;
    int acked;      /* inserts the daemon acknowledged */
} Hs;

static char *hs_q(Hs *h, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *hs_q(Hs *h, const char *fmt, ...) {
    char req[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(req, sizeof(req), fmt, ap);
    va_end(ap);
    char *resp = NULL;
    if (tc_request(h->tc, req, &resp) != 0) { free(resp); return NULL; }
    return resp;
}

static int hs_connect(Hs *h) {
    TestClientCfg cfg = { .port = h->env.port, .io_timeout_ms = 300000 };
    h->tc = tc_connect(&cfg);
    return h->tc ? 0 : -1;
}

static void hs_root(Hs *h, char *root, size_t cap) {
    snprintf(root, cap, "%s", h->env.db_root);
}

static void hs_env_append(const char *root, const char *line) {
    ASSERT_EQ_INT(tu_run_cmd("echo '%s' >> \"$(dirname '%s')/db.env\"", line, root),
                  0, "append db.env knob");
}

static void hs_env_remove(const char *root, const char *pattern) {
    ASSERT_EQ_INT(tu_run_cmd("grep -v '%s' \"$(dirname '%s')/db.env\" > \"$(dirname '%s')/db.env.tmp\" && mv \"$(dirname '%s')/db.env.tmp\" \"$(dirname '%s')/db.env\"",
                             pattern, root, root, root, root),
                  0, "remove db.env knob");
}

static int hs_open(Hs *h) {
    memset(h, 0, sizeof(*h));
    if (test_env_start(&h->env) != 0) return -1;
    if (hs_connect(h) != 0) { test_env_stop(&h->env); return -1; }
    char *r = hs_q(h, "{\"mode\":\"add-dir\",\"dir\":\"hs\"}");
    free(r);
    r = hs_q(h, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,"
                "\"max_key\":16,\"fields\":[\"s:varchar:200\"],\"indexes\":[\"s\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create object");
    free(r);
    return 0;
}

static void hs_close(Hs *h) {
    if (h->tc) tc_close(h->tc);
    h->tc = NULL;
    test_env_stop(&h->env);
}

static void hs_val(char *val, size_t cap, int i) {
    int n = snprintf(val, cap, "v%06d-", i);
    for (; n < 180; n++) val[n] = (char)('a' + (i + n) % 26);
    val[n] = '\0';
}

/* One single insert; 0 acknowledged, -1 connection lost or error reply. */
static int hs_insert(Hs *h, int i) {
    char val[200];
    hs_val(val, sizeof(val), i);
    char *r = hs_q(h, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\","
                      "\"key\":\"k%05d\",\"value\":{\"s\":\"%s\"}}", i, val);
    int ok = r && !strstr(r, "\"error\"");
    free(r);
    if (ok) h->acked++;
    return ok ? 0 : -1;
}

/* Insert until the armed seam kills the daemon (or `max` inserts). */
static int hs_insert_until_crash(Hs *h, int max) {
    for (int i = 0; i < max; i++)
        if (hs_insert(h, i) != 0) return 1;
    return 0;
}

static int hs_count_indexed(Hs *h) {
    char *r = hs_q(h, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\","
                      "\"criteria\":[{\"field\":\"s\",\"op\":\"starts\",\"value\":\"v\"}]}");
    int n = r ? atoi(r) : -1;
    free(r);
    return n;
}

static int hs_count_all(Hs *h) {
    char *r = hs_q(h, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\"}");
    int n = r ? atoi(r) : -1;
    free(r);
    return n;
}

static int hs_log_has(Hs *h, const char *file, const char *what) {
    return tu_run_cmd("grep -Fq -- '%s' \"$(dirname '%s')/%s\" 2>/dev/null",
                      what, h->env.db_root, file) == 0;
}

static int hs_flag_exists(Hs *h) {
    char p[700];
    snprintf(p, sizeof(p), "%s/hs/t/indexes/.btheal-pending", h->env.db_root);
    return tu_file_exists(p);
}

static int hs_stderr_capture(const char *root) {
    fflush(stderr);
    int saved = dup(2);
    if (saved < 0) return -1;
    char base[600];
    snprintf(base, sizeof(base), "%s", root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    char p[700];
    snprintf(p, sizeof(p), "%s/daemon-restart.log", base);
    int fd = open(p, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { close(saved); return -1; }
    if (dup2(fd, 2) < 0) { close(fd); close(saved); return -1; }
    close(fd);
    return saved;
}

static void hs_stderr_restore(int saved) {
    if (saved < 0) return;
    fflush(stderr);
    dup2(saved, 2);
    close(saved);
}

/* Restart on the same root, capturing the startup log. 0 = serving. */
static int hs_restart(Hs *h) {
    char root[256];
    int port = h->env.port;
    hs_root(h, root, sizeof(root));
    int saved = hs_stderr_capture(root);
    int rc = test_env_start_at(&h->env, root, port);
    hs_stderr_restore(saved);
    if (rc != 0) return -1;
    return hs_connect(h);
}

/* Raw spawn of a start that is expected to be refused; the child's output
   goes to <base>/refuse.log. Returns the exit status, -1 on timeout. */
static int hs_spawn_expect_exit(const char *root) {
    const char *cands[] = { "./build/bin/shard-db-test-server",
                            "./build/bin/shard-db", "./shard-db", NULL };
    char bin[PATH_MAX];
    int found = 0;
    for (int i = 0; cands[i]; i++)
        if (access(cands[i], X_OK) == 0 && realpath(cands[i], bin)) { found = 1; break; }
    ASSERT_TRUE(found, "locate daemon binary for raw spawn");
    if (!found) return -1;
    pid_t pid = fork();
    ASSERT_TRUE(pid >= 0, "fork raw daemon");
    if (pid > 0) {
        int status = -1;
        for (int elapsed = 0; elapsed < 60000; elapsed += 100) {
            if (waitpid(pid, &status, WNOHANG) == pid) return status;
            usleep(100000);
        }
        kill(pid, SIGKILL);
        waitpid(pid, NULL, 0);
        return -1;
    }
    if (pid < 0) return -1;
    char base[600];
    snprintf(base, sizeof(base), "%s", root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    if (chdir(base) != 0) _exit(126);
    char logp[700];
    snprintf(logp, sizeof(logp), "%s/refuse.log", base);
    int lfd = open(logp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (lfd >= 0) { dup2(lfd, 1); dup2(lfd, 2); close(lfd); }
    execl(bin, bin, "server", (char *)NULL);
    _exit(127);
}

/* Arm the crash seam, restart, insert until the daemon dies, kill it, and
   disarm. Leaves the root stopped with pending markers. */
static int hs_crash_at(Hs *h, const char *knob, int max_inserts) {
    char root[256];
    int port = h->env.port;
    hs_root(h, root, sizeof(root));
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    hs_env_append(root, knob);
    if (test_env_start_at(&h->env, root, port) != 0) return -1;
    if (hs_connect(h) != 0) return -1;
    int crashed = hs_insert_until_crash(h, max_inserts);
    ASSERT_TRUE(crashed, "the seam killed the daemon mid-edit");
    tc_close(h->tc);
    h->tc = NULL;
    test_env_kill(&h->env);
    hs_env_remove(root, "BT_TEST_EXIT_AT");
    return crashed ? 0 : -1;
}

static void hs_check_exact(Hs *h, const char *when) {
    /* The insert in flight at the crash was durable (marker + segment) before
       the index edit, so it must be there after recovery. */
    int want = h->acked + 1;
    char msg[160];
    snprintf(msg, sizeof(msg), "%s: record count (want %d)", when, want);
    ASSERT_EQ_INT(hs_count_all(h), want, msg);
    snprintf(msg, sizeof(msg), "%s: indexed count equals record count", when);
    ASSERT_EQ_INT(hs_count_indexed(h), want, msg);
    /* Point lookups descend the tree, so a leaf the tree no longer references
       is missed even when a leaf-chain walk still finds it. The in-flight
       insert was key index `acked` when keys were inserted in order. */
    int missed = 0;
    for (int i = 0; i < want; i++) {
        char val[200];
        hs_val(val, sizeof(val), i);
        char *r = hs_q(h, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\","
                          "\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"%s\"}]}", val);
        if (!r || atoi(r) != 1) missed++;
        free(r);
    }
    snprintf(msg, sizeof(msg), "%s: every key found by an indexed eq lookup (missed %d)", when, missed);
    ASSERT_EQ_INT(missed, 0, msg);
}

static int hs_run_crash(const char *knob, int max_inserts) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    if (hs_crash_at(h, knob, max_inserts) != 0) { test_env_stop(&h->env); free(h); return 1; }
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart after the crash");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "pending commit markers"),
                "flag reason logged");
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "indexes rebuilt, heal flag cleared"),
                "rebuild logged");
    ASSERT_TRUE(!hs_flag_exists(h), "no heal flag left");
    hs_check_exact(h, "after restart");
    ASSERT_EQ_INT(hs_insert(h, 100000), 0, "writes work after recovery");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_crash_leaf_split(void) {
    return hs_run_crash("export BT_TEST_EXIT_AT=1", 200);
}

static int test_btheal_crash_internal_split(void) {
    return hs_run_crash("export BT_TEST_EXIT_AT=2", 2500);
}

static int test_btheal_crash_counter_lag(void) {
    return hs_run_crash("export BT_TEST_EXIT_AT=3:5", 200);
}

/* A flag found on disk is honoured on a clean start too. */
static int test_btheal_flag_honoured(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    for (int i = 0; i < 120; i++) ASSERT_EQ_INT(hs_insert(h, i), 0, "insert");
    char root[256], flag[700];
    hs_root(h, root, sizeof(root));
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    snprintf(flag, sizeof(flag), "%s/hs/t/indexes/.btheal-pending", root);
    ASSERT_EQ_INT(tu_run_cmd(": > '%s'", flag), 0, "plant the heal flag");
    h->acked--;                       /* hs_check_exact adds the in-flight one */
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart with a heal flag");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "heal flag present"), "flag honoured");
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "indexes rebuilt, heal flag cleared"),
                "rebuild logged");
    ASSERT_TRUE(!hs_flag_exists(h), "flag removed after the rebuild");
    hs_check_exact(h, "after flag rebuild");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The flag cannot be made durable: startup refuses (never replays into a
   torn tree), the markers stay, and the next start with the fault gone heals. */
static int test_btheal_flag_write_failure(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    if (hs_crash_at(h, "export BT_TEST_EXIT_AT=1", 200) != 0) { test_env_stop(&h->env); free(h); return 1; }
    char root[256];
    hs_root(h, root, sizeof(root));
    hs_env_append(root, "export BTHEAL_TEST_FAIL_FLAG_WRITE=5");
    int st = hs_spawn_expect_exit(root);
    ASSERT_TRUE(st != -1 && !(WIFEXITED(st) && WEXITSTATUS(st) == 0), "startup refused");
    ASSERT_TRUE(hs_log_has(h, "refuse.log", "heal flag could not be made durable"),
                "refusal names the flag");
    hs_env_remove(root, "BTHEAL_TEST_FAIL_FLAG_WRITE");
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart after the fault clears");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(!hs_flag_exists(h), "no heal flag left");
    hs_check_exact(h, "after the retried start");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The startup rebuild fails: startup refuses and keeps the flag; the next
   start heals. */
static int test_btheal_rebuild_failure(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    if (hs_crash_at(h, "export BT_TEST_EXIT_AT=1", 200) != 0) { test_env_stop(&h->env); free(h); return 1; }
    char root[256];
    hs_root(h, root, sizeof(root));
    hs_env_append(root, "export BTHEAL_TEST_FAIL_HEAL=5");
    /* Stage 2: a failed startup rebuild no longer refuses to start; the object
       is served DEGRADED (reads by scan, writes refused) with the flag kept. */
    int up = hs_restart(h) == 0;
    ASSERT_TRUE(up, "startup continues with the object degraded");
    if (!up) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(hs_flag_exists(h), "heal flag kept");
    char *wr = hs_q(h, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\","
                       "\"key\":\"kz\",\"value\":{\"s\":\"x\"}}");
    ASSERT_CONTAINS(wr, "object writes paused", "writes refused while degraded");
    free(wr);
    ASSERT_EQ_INT(hs_count_all(h), h->acked + 1, "reads still served");
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "serving by scan"), "degraded start logged");
    hs_env_remove(root, "BTHEAL_TEST_FAIL_HEAL");
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart after the fault clears");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(!hs_flag_exists(h), "flag removed after the rebuild");
    hs_check_exact(h, "after the retried start");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

#define HS_CHURN_KEYS 200

static void hs_churn_val(char *val, size_t cap, int key, int gen) {
    int n = snprintf(val, cap, "v%05d-g%05d-", key, gen);
    for (; n < 180; n++) val[n] = (char)('a' + (key + gen + n) % 26);
    val[n] = '\0';
}

/* Update and delete random keys until the daemon dies inside a leaf
   compaction. The operation in flight has a durable marker, so the model
   applies it too. gen[k] < 0 = deleted. */
static int hs_churn_until_crash(Hs *h, int *gen) {
    char val[200];
    unsigned int seed = 7u;
    for (int k = 0; k < HS_CHURN_KEYS; k++) gen[k] = -1;
    for (int op = 0; op < 20000; op++) {
        int k = op < HS_CHURN_KEYS ? op : rand_r(&seed) % HS_CHURN_KEYS;
        int del = gen[k] >= 0 && rand_r(&seed) % 5 == 0;
        char *r;
        if (del) {
            gen[k] = -1;
            r = hs_q(h, "{\"mode\":\"delete\",\"dir\":\"hs\",\"object\":\"t\","
                        "\"key\":\"k%05d\"}", k);
        } else {
            gen[k] = op;
            hs_churn_val(val, sizeof(val), k, op);
            r = hs_q(h, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\","
                        "\"key\":\"k%05d\",\"value\":{\"s\":\"%s\"}}", k, val);
        }
        int ok = r && !strstr(r, "\"error\"");
        free(r);
        if (!ok) return 1;
    }
    return 0;
}

static int test_btheal_crash_compaction(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    char root[256];
    int port = h->env.port;
    hs_root(h, root, sizeof(root));
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    hs_env_append(root, "export BT_TEST_EXIT_AT=4");
    ASSERT_EQ_INT(test_env_start_at(&h->env, root, port), 0, "start armed");
    ASSERT_EQ_INT(hs_connect(h), 0, "connect");
    static int gen[HS_CHURN_KEYS];
    ASSERT_TRUE(hs_churn_until_crash(h, gen), "the seam killed the daemon in a compaction");
    tc_close(h->tc);
    h->tc = NULL;
    test_env_kill(&h->env);
    hs_env_remove(root, "BT_TEST_EXIT_AT");
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart after the crash");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }

    int live = 0, missed = 0;
    for (int k = 0; k < HS_CHURN_KEYS; k++) {
        if (gen[k] < 0) continue;
        live++;
        char val[200];
        hs_churn_val(val, sizeof(val), k, gen[k]);
        char *r = hs_q(h, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\","
                          "\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"%s\"}]}", val);
        if (!r || atoi(r) != 1) missed++;
        free(r);
    }
    ASSERT_EQ_INT(hs_count_all(h), live, "record count");
    ASSERT_EQ_INT(hs_count_indexed(h), live, "indexed count equals record count");
    ASSERT_EQ_INT(missed, 0, "every live value found by eq");
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "indexes rebuilt, heal flag cleared"),
                "rebuild logged");
    ASSERT_EQ_INT(tu_run_cmd("grep -rFq 'BTHEAL hs/t: indexes rebuilt at startup' "
                             "\"$(dirname '%s')/logs\"", root),
                  0, "rebuild reaches the log files");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Neither a clean stop nor a kill of an idle daemon leaves markers. */
static int test_btheal_no_marker_no_rebuild(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    for (int i = 0; i < 100; i++) ASSERT_EQ_INT(hs_insert(h, i), 0, "insert");
    for (int idle_kill = 0; idle_kill < 2; idle_kill++) {
        tc_close(h->tc);
        h->tc = NULL;
        if (idle_kill) test_env_kill(&h->env);
        else test_env_stop_keep(&h->env);
        int started = hs_restart(h) == 0;
        ASSERT_TRUE(started, "restart");
        if (!started) { test_env_stop(&h->env); free(h); return 1; }
        ASSERT_TRUE(!hs_log_has(h, "daemon-restart.log", "BTHEAL"), "no rebuild");
        ASSERT_EQ_INT(hs_count_indexed(h), 100, "index intact");
    }
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Pending markers on a bitmap-only object do not flag it. */
static int test_btheal_bitmap_only_not_flagged(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    char *r = hs_q(h, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"b\","
                      "\"splits\":8,\"max_key\":16,\"fields\":[\"c:varchar:10\"],"
                      "\"indexes\":[\"c:bitmap\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create bitmap object");
    free(r);
    char root[256];
    int port = h->env.port;
    hs_root(h, root, sizeof(root));
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    hs_env_append(root, "export DURABILITY_TEST_PAUSE_PHASE=win-A");
    hs_env_append(root, "export DURABILITY_TEST_PAUSE_MS=60000");
    ASSERT_EQ_INT(test_env_start_at(&h->env, root, port), 0, "start paused");
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 2000 };
    h->tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(h->tc, "connect");
    r = hs_q(h, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"b\","
                "\"key\":\"k1\",\"value\":{\"c\":\"red\"}}");
    ASSERT_TRUE(r == NULL, "insert still paused");
    free(r);
    tc_close(h->tc);
    h->tc = NULL;
    test_env_kill(&h->env);
    ASSERT_EQ_INT(tu_run_cmd("ls '%s/hs/b/data/kf' | grep -qv '[.]kf$'", root), 0,
                  "a commit marker is pending");
    hs_env_remove(root, "DURABILITY_TEST_PAUSE");
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(!hs_log_has(h, "daemon-restart.log", "BTHEAL"), "not flagged");
    r = hs_q(h, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"b\","
                "\"criteria\":[{\"field\":\"c\",\"op\":\"eq\",\"value\":\"red\"}]}");
    ASSERT_EQ_INT(r ? atoi(r) : -1, 1, "replayed record in the bitmap");
    free(r);
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Stop, plant an old version stamp and drop one index shard (a silently
   short index, like one damaged before this release). */
static int hs_prepare_upgrade(Hs *h, char *root, size_t cap) {
    char *r = hs_q(h, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"plain\","
                      "\"splits\":8,\"max_key\":16,\"fields\":[\"c:varchar:10\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create unindexed object");
    free(r);
    for (int i = 0; i < 100; i++) ASSERT_EQ_INT(hs_insert(h, i), 0, "insert");
    hs_root(h, root, cap);
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    ASSERT_EQ_INT(tu_run_cmd("echo 2026.12.2 > '%s/.version'", root), 0, "old stamp");
    ASSERT_EQ_INT(tu_run_cmd("rm '%s'/hs/t/indexes/s/000.idx", root), 0, "drop a shard");
    return 0;
}

static void hs_check_upgraded(Hs *h, const char *root) {
    ASSERT_TRUE(!hs_flag_exists(h), "no heal flag left");
    ASSERT_EQ_INT(hs_count_indexed(h), 100, "index complete again");
    ASSERT_EQ_INT(tu_run_cmd("grep -qv '^2026' '%s/.version'", root), 0, "new stamp");
}

static int test_btheal_upgrade_reindex(void) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    char root[256];
    hs_prepare_upgrade(h, root, sizeof(root));
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "upgrade start");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(hs_log_has(h, "daemon-restart.log", "upgrading"), "reason logged");
    ASSERT_TRUE(!hs_log_has(h, "daemon-restart.log", "hs/plain"),
                "unindexed object left alone");
    hs_check_upgraded(h, root);
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "second start");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(!hs_log_has(h, "daemon-restart.log", "BTHEAL"), "rebuilt once only");
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A rebuild that fails during the upgrade keeps its flag, so the next start
   repairs it even though the version is already stamped. */
static int hs_upgrade_failure(const char *knob) {
    Hs *h = calloc(1, sizeof(*h));
    ASSERT_NOT_NULL(h, "alloc");
    if (!h) return 1;
    if (hs_open(h) != 0) { free(h); return 1; }
    char root[256];
    hs_prepare_upgrade(h, root, sizeof(root));
    char line[128];
    snprintf(line, sizeof(line), "export %s", knob);
    hs_env_append(root, line);
    int started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "starts degraded");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    ASSERT_TRUE(hs_flag_exists(h), "heal flag kept");
    ASSERT_EQ_INT(hs_count_indexed(h), 100, "reads scan, not the short index");
    hs_env_remove(root, "_TEST_FAIL_");
    tc_close(h->tc);
    h->tc = NULL;
    test_env_stop_keep(&h->env);
    started = hs_restart(h) == 0;
    ASSERT_TRUE(started, "restart after the fault clears");
    if (!started) { test_env_stop(&h->env); free(h); return 1; }
    hs_check_upgraded(h, root);
    hs_close(h);
    free(h);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_upgrade_rebuild_failure(void) {
    return hs_upgrade_failure("BTHEAL_TEST_FAIL_HEAL=5");
}
static int test_btheal_upgrade_spill_create_failure(void) {
    return hs_upgrade_failure("INDEX_TEST_FAIL_SPILL=1");
}
static int test_btheal_upgrade_spill_write_failure(void) {
    return hs_upgrade_failure("INDEX_TEST_FAIL_SPILL=2");
}

TEST_REGISTER("test-btheal-crash-leaf-split", test_btheal_crash_leaf_split)
TEST_REGISTER("test-btheal-crash-internal-split", test_btheal_crash_internal_split)
TEST_REGISTER("test-btheal-crash-counter-lag", test_btheal_crash_counter_lag)
TEST_REGISTER("test-btheal-flag-honoured", test_btheal_flag_honoured)
TEST_REGISTER("test-btheal-flag-write-failure", test_btheal_flag_write_failure)
TEST_REGISTER("test-btheal-rebuild-failure", test_btheal_rebuild_failure)
TEST_REGISTER("test-btheal-upgrade-reindex", test_btheal_upgrade_reindex)
TEST_REGISTER("test-btheal-upgrade-rebuild-failure",
              test_btheal_upgrade_rebuild_failure)
TEST_REGISTER("test-btheal-upgrade-spill-create-failure",
              test_btheal_upgrade_spill_create_failure)
TEST_REGISTER("test-btheal-upgrade-spill-write-failure",
              test_btheal_upgrade_spill_write_failure)
TEST_REGISTER("test-btheal-crash-compaction", test_btheal_crash_compaction)
TEST_REGISTER("test-btheal-no-marker-no-rebuild", test_btheal_no_marker_no_rebuild)
TEST_REGISTER("test-btheal-bitmap-only-not-flagged", test_btheal_bitmap_only_not_flagged)
