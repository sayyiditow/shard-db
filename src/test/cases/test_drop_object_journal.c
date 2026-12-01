/* drop-object is journalled: an intent file under $DB_ROOT/.trash is made
 * durable first, the schema.conf line is stripped before any data is removed,
 * and startup replays a leftover intent forward. Daemon-backed.
 *
 *   a   forced strip failure leaves the object readable and the line intact
 *   b   a crash after drop step 1 / 3 / 4 / 5 leaves no resurrectable line:
 *       after restart the object is absent, .trash is empty and the same
 *       name can be created afresh
 *   c   a failed rename-to-trash falls back to an in-place rmrf
 *   c2  fail steps 4 and 6 (intent survives, old tree gone), recreate the
 *       name, copy the intent back before restart: replay case 3 (identity
 *       differs) leaves the new object, its line and its data alone
 *   c3  torn intent (.drop.tmp), stray trash entries and schema.conf.tmp.*
 *       are swept at startup
 *   c4  a visible-but-unsynced strip (editor rc 1) keeps the intent, the
 *       drop still completes, and the next start clears the intent
 *   m2  a doomed tree whose fields.conf was removed still matches the intent
 *   d   create-object of other names during drops keeps every line
 *
 * Knobs (TEST_BUILD db.env): DROP_TEST_EXIT_AFTER_STEP=n,
 * DROP_TEST_FAIL_STEP=n[,m...]; steps: 1 intent, 2 invalidate, 3 strip,
 * 4 rename to .trash, 5 rmrf, 6 unlink intent. */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include <dirent.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    char base[256];
    char db_root[300];
    int  port;
    TestEnv env;
} Dj;

static void dj_env(Dj *m, const char *extra) {
    char path[400];
    snprintf(path, sizeof(path), "%s/db.env", m->base);
    FILE *f = fopen(path, "w");
    if (!f) return;
    fprintf(f, "export DB_ROOT=\"%s\"\nexport PORT=%d\nexport TIMEOUT=0\n"
               "export LOG_DIR=\"%s/logs\"\nexport LOG_LEVEL=2\n",
            m->db_root, m->port, m->base);
    if (extra && extra[0]) fprintf(f, "%s", extra);
    fclose(f);
}

static int dj_init(Dj *m, const char *extra) {
    memset(m, 0, sizeof(*m));
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    if (!tmpdir || !tmpdir[0]) tmpdir = "/tmp";
    char tmpl[512];
    snprintf(tmpl, sizeof(tmpl), "%s/shard-db-dj-XXXXXX", tmpdir);
    char *d = mkdtemp(tmpl);
    if (!d) return -1;
    snprintf(m->base, sizeof(m->base), "%s", d);
    snprintf(m->db_root, sizeof(m->db_root), "%s/data", d);
    if (mkdir(m->db_root, 0755) != 0) return -1;
    m->port = test_pick_port();
    dj_env(m, extra);
    return m->port > 0 ? 0 : -1;
}

static int dj_start(Dj *m) { return test_env_start_at(&m->env, m->db_root, m->port); }

static void dj_destroy(Dj *m) { tu_run_cmd("rm -rf %s", m->base); }

static TestClient *dj_conn(Dj *m) {
    TestClientCfg cfg = { .host = "127.0.0.1", .port = m->port, .io_timeout_ms = 60000 };
    return tc_connect(&cfg);
}

/* one request on a fresh connection; NULL on transport failure */
static char *dj_req(Dj *m, const char *json) {
    TestClient *tc = dj_conn(m);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, json, &r) != 0) r = NULL;
    tc_close(tc);
    return r;
}

static int dj_ok(Dj *m, const char *json, const char *needle) {
    char *r = dj_req(m, json);
    int ok = r && strstr(r, needle) != NULL;
    free(r);
    return ok;
}

static int dj_create(Dj *m, const char *obj, const char *field) {
    char req[512];
    snprintf(req, sizeof(req),
             "{\"mode\":\"create-object\",\"dir\":\"dd\",\"object\":\"%s\","
             "\"splits\":8,\"max_key\":16,\"fields\":[\"%s\"]}", obj, field);
    return dj_ok(m, req, "\"created\"");
}

/* start a daemon, add dir dd, create dd/o1 with three records, stop */
static int dj_seed(Dj *m) {
    if (dj_start(m) != 0) return -1;
    int ok = dj_ok(m, "{\"mode\":\"add-dir\",\"dir\":\"dd\"}", "") &&
             dj_create(m, "o1", "name:varchar:20");
    for (int i = 1; ok && i <= 3; i++) {
        char req[256];
        snprintf(req, sizeof(req),
                 "{\"mode\":\"insert\",\"dir\":\"dd\",\"object\":\"o1\","
                 "\"key\":\"k%d\",\"value\":{\"name\":\"n%d\"}}", i, i);
        ok = dj_ok(m, req, "");
    }
    test_env_stop_keep(&m->env);
    return ok ? 0 : -1;
}

static char *dj_path(Dj *m, const char *rel, char *buf, size_t cap) {
    snprintf(buf, cap, "%s/%s", m->db_root, rel);
    return buf;
}

static char *dj_schema(Dj *m) {
    char p[512];
    char *s = tu_read_file(dj_path(m, "schema.conf", p, sizeof(p)));
    return s ? s : strdup("");
}

static int dj_has_line(Dj *m, const char *prefix) {
    char *s = dj_schema(m);
    int n = 0;
    for (const char *p = s; (p = strstr(p, prefix)); p += strlen(prefix))
        if (p == s || p[-1] == '\n') n++;
    free(s);
    return n;
}

/* entries in .trash (excluding . and ..) whose name ends with `suffix`
   (NULL = any) */
static int dj_trash_count(Dj *m, const char *suffix) {
    char p[512];
    DIR *d = opendir(dj_path(m, ".trash", p, sizeof(p)));
    if (!d) return 0;
    int n = 0;
    for (struct dirent *e = readdir(d); e; e = readdir(d)) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        size_t l = strlen(e->d_name), sl = suffix ? strlen(suffix) : 0;
        if (!suffix || (l >= sl && !strcmp(e->d_name + l - sl, suffix))) n++;
    }
    closedir(d);
    return n;
}

static int dj_exists(Dj *m, const char *rel) {
    char p[600];
    return access(dj_path(m, rel, p, sizeof(p)), F_OK) == 0;
}

/* after a restart with no knobs: object gone, nothing left in .trash, the
   same name can be created with a different schema and starts empty */
static void dj_expect_clean_and_recreatable(Dj *m, const char *what) {
    char msg[200];
    snprintf(msg, sizeof(msg), "%s: schema.conf line gone", what);
    ASSERT_EQ_INT(dj_has_line(m, "dd:o1:"), 0, msg);
    snprintf(msg, sizeof(msg), "%s: object tree gone", what);
    ASSERT_TRUE(!dj_exists(m, "dd/o1"), msg);
    snprintf(msg, sizeof(msg), "%s: .trash empty", what);
    ASSERT_EQ_INT(dj_trash_count(m, NULL), 0, msg);
    snprintf(msg, sizeof(msg), "%s: same name creatable afresh", what);
    ASSERT_TRUE(dj_create(m, "o1", "z:int"), msg);
    char *r = dj_req(m, "{\"mode\":\"count\",\"dir\":\"dd\",\"object\":\"o1\"}");
    snprintf(msg, sizeof(msg), "%s: recreated object is empty", what);
    ASSERT_TRUE(r && r[0] == '0', msg);
    free(r);
    r = dj_req(m, "{\"mode\":\"describe-object\",\"dir\":\"dd\",\"object\":\"o1\"}");
    snprintf(msg, sizeof(msg), "%s: recreated object has the fresh schema", what);
    ASSERT_TRUE(r && strstr(r, "\"name\":\"z\"") && !strstr(r, "\"name\":\"name\""), msg);
    free(r);
}

static void dj_restart_plain(Dj *m) {
    dj_env(m, NULL);
    ASSERT_EQ_INT(dj_start(m), 0, "restart without knobs");
}

/* a: forced strip failure */
static void case_strip_failure(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "a: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "a: seed");
    dj_env(&m, "export SCHEMA_CONF_TEST_FSYNC_FAIL_CALL=1\n");
    ASSERT_EQ_INT(dj_start(&m), 0, "a: start with fsync fault armed");
    char *r = dj_req(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}");
    ASSERT_TRUE(r && strstr(r, "drop failed: cannot update schema.conf"),
                "a: strip failure is reported");
    free(r);
    ASSERT_EQ_INT(dj_has_line(&m, "dd:o1:"), 1, "a: schema line intact");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"get\",\"dir\":\"dd\",\"object\":\"o1\",\"key\":\"k1\"}", "n1"),
                "a: record still readable after the failed drop");
    ASSERT_EQ_INT(dj_trash_count(&m, ".drop"), 0, "a: no intent left behind");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}", "\"dropped\""),
                "a: a retry (fault consumed) drops cleanly");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* b: crash after step n */
static void case_crash_after_step(int step) {
    Dj m;
    char what[64], knob[96];
    snprintf(what, sizeof(what), "b(step %d)", step);
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "b: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "b: seed");
    snprintf(knob, sizeof(knob), "export DROP_TEST_EXIT_AFTER_STEP=%d\n", step);
    dj_env(&m, knob);
    ASSERT_EQ_INT(dj_start(&m), 0, "b: start with exit knob");
    char *r = dj_req(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}");
    char msg[100];
    snprintf(msg, sizeof(msg), "%s: the daemon died mid-drop (no dropped reply)", what);
    ASSERT_TRUE(r == NULL || !strstr(r, "\"dropped\""), msg);
    free(r);
    test_env_kill(&m.env);
    dj_restart_plain(&m);
    dj_expect_clean_and_recreatable(&m, what);
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* c: rename failure falls back to in-place rmrf */
static void case_rename_fallback(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "c: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "c: seed");
    dj_env(&m, "export DROP_TEST_FAIL_STEP=4\n");
    ASSERT_EQ_INT(dj_start(&m), 0, "c: start");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}", "\"dropped\""),
                "c: drop reports dropped after the in-place fallback");
    ASSERT_TRUE(!dj_exists(&m, "dd/o1"), "c: tree gone");
    ASSERT_EQ_INT(dj_has_line(&m, "dd:o1:"), 0, "c: line gone");
    ASSERT_EQ_INT(dj_trash_count(&m, NULL), 0, "c: .trash empty");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* c2 + replay case 3 */
static void case_stale_intent_new_object(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "c2: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "c2: seed");
    dj_env(&m, "export DROP_TEST_FAIL_STEP=4,6\n");
    ASSERT_EQ_INT(dj_start(&m), 0, "c2: start");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}", "\"dropped\""),
                "c2: drop completes");
    ASSERT_EQ_INT(dj_trash_count(&m, ".drop"), 1, "c2: the intent survived (unlink failed)");

    /* keep a copy of the intent */
    char tp[512], ip[1024], saved_name[256] = {0};
    DIR *d = opendir(dj_path(&m, ".trash", tp, sizeof(tp)));
    char *saved = NULL;
    for (struct dirent *e = d ? readdir(d) : NULL; e; e = readdir(d)) {
        size_t l = strlen(e->d_name);
        if (l > 5 && !strcmp(e->d_name + l - 5, ".drop")) {
            snprintf(saved_name, sizeof(saved_name), "%s", e->d_name);
            snprintf(ip, sizeof(ip), "%s/%s", tp, e->d_name);
            saved = tu_read_file(ip);
            break;
        }
    }
    if (d) closedir(d);
    ASSERT_NOT_NULL(saved, "c2: read the intent");

    ASSERT_TRUE(dj_create(&m, "o1", "z:int"), "c2: same name created while the intent lingered");
    ASSERT_EQ_INT(dj_trash_count(&m, ".drop"), 0, "c2: create-object removed the stale intent");
    {
        char *ins = dj_req(&m, "{\"mode\":\"insert\",\"dir\":\"dd\",\"object\":\"o1\",\"key\":\"n1\","
                               "\"value\":{\"z\":7}}");
        ASSERT_TRUE(ins && !strstr(ins, "error"), "c2: new record inserted");
        if (!ins || strstr(ins, "error")) TAP_DIAG("# insert replied: %s\n", ins ? ins : "(null)");
        free(ins);
    }
    test_env_stop_keep(&m.env);

    /* put the intent back: replay must see the identity differs and leave
       the new object, its line and its data alone */
    if (saved) {
        FILE *f = fopen(ip, "w");
        if (f) { fputs(saved, f); fclose(f); }
    }
    free(saved);
    dj_restart_plain(&m);
    ASSERT_EQ_INT(dj_has_line(&m, "dd:o1:"), 1, "c2: the new object's schema line survived replay");
    {
        char *g = dj_req(&m, "{\"mode\":\"get\",\"dir\":\"dd\",\"object\":\"o1\",\"key\":\"n1\"}");
        ASSERT_TRUE(g && strstr(g, "\"z\":7"), "c2: the new object's data survived replay");
        if (!g || !strstr(g, "\"z\":7")) TAP_DIAG("# get replied: %s\n", g ? g : "(null)");
        free(g);
    }
    ASSERT_EQ_INT(dj_trash_count(&m, NULL), 0, "c2: intent and trash entries cleared");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* c3: torn intent, strays, tmp files */
static void case_sweep_strays(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "c3: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "c3: seed");
    char p[700];
    ASSERT_EQ_INT(mkdir(dj_path(&m, ".trash", p, sizeof(p)), 0700), 0, "c3: mkdir .trash");
    FILE *f = fopen(dj_path(&m, ".trash/abc.drop.tmp", p, sizeof(p)), "w");
    if (f) { fputs("v1\t1", f); fclose(f); }
    ASSERT_EQ_INT(mkdir(dj_path(&m, ".trash/dd-gone-1", p, sizeof(p)), 0700), 0, "c3: stray trash entry");
    f = fopen(dj_path(&m, ".trash/dd-gone-1/x", p, sizeof(p)), "w");
    if (f) { fputs("x", f); fclose(f); }
    f = fopen(dj_path(&m, "schema.conf.tmp.4242", p, sizeof(p)), "w");
    if (f) { fputs("dd:bogus:8:16:2:4:layout=packed\n", f); fclose(f); }
    ASSERT_EQ_INT(dj_start(&m), 0, "c3: start sweeps");
    ASSERT_EQ_INT(dj_trash_count(&m, NULL), 0, "c3: torn intent and stray trash entry removed");
    ASSERT_TRUE(!dj_exists(&m, "schema.conf.tmp.4242"), "c3: schema.conf.tmp.* removed");
    ASSERT_EQ_INT(dj_has_line(&m, "dd:bogus:"), 0, "c3: tmp content never adopted");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"get\",\"dir\":\"dd\",\"object\":\"o1\",\"key\":\"k1\"}", "n1"),
                "c3: live object untouched");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* c4: editor rc 1 (visible, parent sync failed) keeps the intent */
static void case_rc1_keeps_intent(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "c4: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "c4: seed");
    dj_env(&m, "export SCHEMA_CONF_TEST_FSYNC_FAIL_CALL=2\n");
    ASSERT_EQ_INT(dj_start(&m), 0, "c4: start");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}", "\"dropped\""),
                "c4: drop still completes on rc 1");
    ASSERT_TRUE(!dj_exists(&m, "dd/o1"), "c4: tree gone");
    ASSERT_EQ_INT(dj_has_line(&m, "dd:o1:"), 0, "c4: line gone");
    ASSERT_EQ_INT(dj_trash_count(&m, ".drop"), 1, "c4: intent kept so a restart can re-sync");
    test_env_stop_keep(&m.env);
    dj_restart_plain(&m);
    dj_expect_clean_and_recreatable(&m, "c4");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* m2: fields.conf removed from the doomed tree before restart */
static void case_missing_fields_conf(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "m2: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "m2: seed");
    dj_env(&m, "export DROP_TEST_EXIT_AFTER_STEP=3\n");
    ASSERT_EQ_INT(dj_start(&m), 0, "m2: start");
    char *r = dj_req(&m, "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"o1\"}");
    free(r);
    test_env_kill(&m.env);
    char p[600];
    ASSERT_EQ_INT(unlink(dj_path(&m, "dd/o1/fields.conf", p, sizeof(p))), 0,
                  "m2: remove fields.conf from the half-dropped tree");
    dj_restart_plain(&m);
    dj_expect_clean_and_recreatable(&m, "m2");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* d: concurrent creates during drops */
typedef struct { Dj *m; int n; int errors; } DArg;

static void *creator(void *vp) {
    DArg *a = vp;
    for (int i = 0; i < a->n; i++) {
        char name[16];
        snprintf(name, sizeof(name), "c%d", i);
        if (!dj_create(a->m, name, "v:int")) a->errors++;
    }
    return NULL;
}

static void case_concurrent_create(void) {
    enum { N = 8 };
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "d: init");
    ASSERT_EQ_INT(dj_start(&m), 0, "d: start");
    ASSERT_TRUE(dj_ok(&m, "{\"mode\":\"add-dir\",\"dir\":\"dd\"}", ""), "d: add-dir");
    int made = 1;
    for (int i = 0; i < N; i++) {
        char name[16];
        snprintf(name, sizeof(name), "d%d", i);
        made &= dj_create(&m, name, "v:int");
    }
    ASSERT_TRUE(made, "d: pre-create the drop targets");
    DArg arg = { &m, N, 0 };
    pthread_t th;
    pthread_create(&th, NULL, creator, &arg);
    int drop_errors = 0;
    for (int i = 0; i < N; i++) {
        char req[160];
        snprintf(req, sizeof(req),
                 "{\"mode\":\"drop-object\",\"dir\":\"dd\",\"object\":\"d%d\"}", i);
        if (!dj_ok(&m, req, "\"dropped\"")) drop_errors++;
    }
    pthread_join(th, NULL);
    ASSERT_EQ_INT(arg.errors, 0, "d: every concurrent create succeeded");
    ASSERT_EQ_INT(drop_errors, 0, "d: every drop succeeded");
    int have = 0, stale = 0;
    for (int i = 0; i < N; i++) {
        char pfx[32];
        snprintf(pfx, sizeof(pfx), "dd:c%d:", i);
        have += dj_has_line(&m, pfx);
        snprintf(pfx, sizeof(pfx), "dd:d%d:", i);
        stale += dj_has_line(&m, pfx);
    }
    ASSERT_EQ_INT(have, N, "d: every created object's line survived the concurrent drops");
    ASSERT_EQ_INT(stale, 0, "d: no dropped object's line remains");
    ASSERT_EQ_INT(dj_trash_count(&m, NULL), 0, "d: .trash empty");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

/* A tenant dir that fails dir_name_ok never reaches the journal: no intent is
   written (replay refuses to parse one for such a dir and would block start).
   The dispatcher's own dir validation already refuses these on the wire, so
   this pins the end-to-end outcome; cmd_drop_object's dir_name_ok check is a
   second line of defence for in-process callers. */
static void case_invalid_dir(void) {
    Dj m;
    ASSERT_EQ_INT(dj_init(&m, NULL), 0, "i: init");
    ASSERT_EQ_INT(dj_seed(&m), 0, "i: seed");
    ASSERT_EQ_INT(dj_start(&m), 0, "i: start");
    const char *dirs[] = { "..", ".trash", "a:b", "x/y" };
    for (int i = 0; i < 4; i++) {
        char req[256];
        snprintf(req, sizeof(req), "{\"mode\":\"drop-object\",\"dir\":\"%s\",\"object\":\"o1\"}", dirs[i]);
        char *r = dj_req(&m, req);
        ASSERT_TRUE(r && strstr(r, "\"error\"") && !strstr(r, "\"dropped\""), "i: bad dir refused");
        free(r);
        ASSERT_EQ_INT(dj_trash_count(&m, ".drop"), 0, "i: no intent written");
    }
    ASSERT_EQ_INT(dj_has_line(&m, "dd:o1:"), 1, "i: schema line untouched");
    test_env_stop_keep(&m.env);
    dj_destroy(&m);
}

static int test_drop_object_journal_run(void) {
    case_invalid_dir();
    case_strip_failure();
    case_crash_after_step(1);
    case_crash_after_step(3);
    case_crash_after_step(4);
    case_crash_after_step(5);
    case_rename_fallback();
    case_stale_intent_new_object();
    case_sweep_strays();
    case_rc1_keeps_intent();
    case_missing_fields_conf();
    case_concurrent_create();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-drop-object-journal", test_drop_object_journal_run)
