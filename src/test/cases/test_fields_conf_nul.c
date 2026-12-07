/* src/test/cases/test_fields_conf_nul.c
 *
 * A fields.conf line holding an embedded NUL byte must never be merged with
 * the next line (the old fgets + strlen reader joined "b:int\0x\n" and
 * "c:int\n" into "b:intc:int", silently dropping or reshaping fields). Every
 * fields.conf reader refuses the object with the named error
 * "fields.conf contains a NUL byte" instead: schema load (reads/writes),
 * describe-object, add-field, rename-field, remove-field and edit-field.
 * The file is left untouched by every refused mutation.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define FCN_ERR "fields.conf contains a NUL byte"

static char *fcn_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static long fcn_read(const char *path, char *buf, size_t cap) {
    FILE *f = fopen(path, "rb");
    if (!f) return -1;
    size_t n = fread(buf, 1, cap, f);
    fclose(f);
    return (long)n;
}

static int fcn_write(const char *path, const char *data, size_t len) {
    FILE *f = fopen(path, "wb");
    if (!f) return -1;
    int rc = fwrite(data, 1, len, f) == len ? 0 : -1;
    if (fclose(f) != 0) rc = -1;
    return rc;
}

/* Expect `req` to answer the named NUL error. */
static void fcn_expect_refused(TestEnv *env, const char *req, const char *desc) {
    char *r = fcn_req(env, req);
    ASSERT_CONTAINS(r, FCN_ERR, desc);
    if (!r || !strstr(r, FCN_ERR)) TAP_DIAG("# reply: %s\n", r ? r : "(null)");
    free(r);
}

static int test_fields_conf_nul_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    char *r = fcn_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    r = fcn_req(&env,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"fnul\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"b:int\",\"c:int\"]}");
    ASSERT_CONTAINS(r, "\"status\":\"created\"", "create object");
    free(r);
    r = fcn_req(&env,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"fnul\","
        "\"key\":\"k1\",\"value\":{\"a\":1,\"b\":2,\"c\":3}}");
    ASSERT_CONTAINS(r, "\"status\":\"inserted\"", "insert");
    free(r);
    test_env_stop_keep(&env);

    /* Inject "\0x" at the end of the b line; the valid c line follows. */
    char fpath[PATH_MAX];
    snprintf(fpath, sizeof(fpath), "%s/default/fnul/fields.conf", root);
    char orig[4096], mod[4200];
    long n = fcn_read(fpath, orig, sizeof(orig));
    ASSERT_TRUE(n > 0, "read fields.conf");
    const char *b = n > 0 ? strstr(orig, "b:int") : NULL;
    const char *bnl = b ? memchr(b, '\n', (size_t)(n - (b - orig))) : NULL;
    ASSERT_TRUE(b && bnl && (b == orig || b[-1] == '\n') && strstr(bnl, "c:int"),
                "fields.conf has a b line followed by a c line");
    if (!b || !bnl) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    size_t head = (size_t)(bnl - orig);
    memcpy(mod, orig, head);
    memcpy(mod + head, "\0x", 2);
    memcpy(mod + head + 2, bnl, (size_t)n - head);
    size_t mlen = (size_t)n + 2;
    ASSERT_EQ_INT(fcn_write(fpath, mod, mlen), 0, "inject NUL into the b line");

    /* Startup does not parse fields.conf; it starts and refuses the object
       on first use. */
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }

    fcn_expect_refused(&env,
        "{\"mode\":\"describe-object\",\"dir\":\"default\",\"object\":\"fnul\"}",
        "describe-object refuses with the named error");
    r = fcn_req(&env, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"fnul\",\"key\":\"k1\"}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") && !strstr(r, "\"c\""),
                "get is refused (no record decoded through a merged schema)");
    if (r && !strstr(r, "\"error\"")) TAP_DIAG("# get reply: %s\n", r);
    free(r);
    fcn_expect_refused(&env,
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"fnul\",\"fields\":[\"d:int\"]}",
        "add-field refuses with the named error");
    fcn_expect_refused(&env,
        "{\"mode\":\"rename-field\",\"dir\":\"default\",\"object\":\"fnul\","
        "\"old\":\"c\",\"new\":\"cc\"}",
        "rename-field refuses with the named error");
    fcn_expect_refused(&env,
        "{\"mode\":\"remove-field\",\"dir\":\"default\",\"object\":\"fnul\",\"fields\":[\"c\"]}",
        "remove-field refuses with the named error");
    fcn_expect_refused(&env,
        "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"fnul\",\"fields\":[\"a:int:default=5\"]}",
        "edit-field refuses with the named error");

    char after[4200];
    long an = fcn_read(fpath, after, sizeof(after));
    ASSERT_TRUE(an == (long)mlen && memcmp(after, mod, mlen) == 0,
                "fields.conf left byte-exact by every refused mutation");

    test_env_stop_keep(&env);
    /* Repair by hand; the object serves again with all three fields. */
    ASSERT_EQ_INT(fcn_write(fpath, orig, (size_t)n), 0, "restore fields.conf");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after repair");
    if (env.daemon_pid > 0) {
        r = fcn_req(&env, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"fnul\",\"key\":\"k1\"}");
        ASSERT_CONTAINS(r, "\"c\":3", "record readable after repair");
        free(r);
        test_env_stop(&env);
    } else {
        tu_run_cmd("rm -rf '%s'", root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-fields-conf-nul", test_fields_conf_nul_run)

/* Lock-out regression: truncate and vacuum (reshard) of an object whose
   fields.conf does not load must refuse BEFORE a rebuild transaction begins.
   Before the fix, truncate began the transaction, its reindex and the
   rollback's reindex both failed, the daemon fail-stopped, and startup
   recovery copied the corrupt fields.conf.rollback back over the live file,
   so even a hand repair could not unlock startup. Covers a NUL line
   (EBADMSG) and a > 64 KiB line (EOVERFLOW); a healthy neighbour object keeps
   serving, a restart works, and a hand repair restores each object. */
static int fcn_create(TestEnv *env, const char *obj) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"b:int\",\"c:int\"],"
        "\"indexes\":[\"a\"]}", obj);
    char *r = fcn_req(env, req);
    int ok = r && strstr(r, "\"status\":\"created\"");
    free(r);
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
        "\"key\":\"k1\",\"value\":{\"a\":1,\"b\":2,\"c\":3}}", obj);
    r = fcn_req(env, req);
    ok = ok && r && strstr(r, "\"status\":\"inserted\"");
    free(r);
    return ok ? 0 : -1;
}

static void fcn_expect_get_c3(TestEnv *env, const char *obj, const char *desc) {
    char req[256];
    snprintf(req, sizeof(req),
             "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"%s\",\"key\":\"k1\"}", obj);
    char *r = fcn_req(env, req);
    ASSERT_CONTAINS(r, "\"c\":3", desc);
    free(r);
}

static void fcn_expect_named(TestEnv *env, const char *req, const char *needle,
                             const char *desc) {
    char *r = fcn_req(env, req);
    ASSERT_CONTAINS(r, needle, desc);
    if (!r || !strstr(r, needle)) TAP_DIAG("# reply: %s\n", r ? r : "(null)");
    free(r);
}

static int test_fields_conf_unloadable_no_txn_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    char *r = fcn_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    ASSERT_EQ_INT(fcn_create(&env, "unul"), 0, "create NUL object");
    ASSERT_EQ_INT(fcn_create(&env, "ulong"), 0, "create over-long object");
    ASSERT_EQ_INT(fcn_create(&env, "uok"), 0, "create healthy neighbour");
    test_env_stop_keep(&env);

    char nul_path[PATH_MAX], long_path[PATH_MAX];
    snprintf(nul_path, sizeof(nul_path), "%s/default/unul/fields.conf", root);
    snprintf(long_path, sizeof(long_path), "%s/default/ulong/fields.conf", root);
    static char orig_nul[4096], orig_long[4096];
    long nn = fcn_read(nul_path, orig_nul, sizeof(orig_nul));
    long nl = fcn_read(long_path, orig_long, sizeof(orig_long));
    ASSERT_TRUE(nn > 0 && nl > 0, "read both fields.conf files");
    if (nn <= 0 || nl <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }

    /* NUL: "\0x" appended to the b line. */
    const char *b = strstr(orig_nul, "b:int");
    const char *bnl = b ? memchr(b, '\n', (size_t)(nn - (b - orig_nul))) : NULL;
    ASSERT_TRUE(bnl != NULL, "locate b line");
    if (!bnl) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    static char mod_nul[4200];
    size_t head = (size_t)(bnl - orig_nul);
    memcpy(mod_nul, orig_nul, head);
    memcpy(mod_nul + head, "\0x", 2);
    memcpy(mod_nul + head + 2, bnl, (size_t)nn - head);
    ASSERT_EQ_INT(fcn_write(nul_path, mod_nul, (size_t)nn + 2), 0, "inject NUL");

    /* Over-long: a 70000-byte comment line ahead of the field lines. */
    size_t long_len = 70000 + 2 + (size_t)nl;
    char *mod_long = malloc(long_len);
    ASSERT_NOT_NULL(mod_long, "alloc over-long fields.conf");
    if (!mod_long) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    mod_long[0] = '#';
    memset(mod_long + 1, 'x', 69999);
    mod_long[70000] = '\n';
    memcpy(mod_long + 70001, orig_long, (size_t)nl);
    long_len = 70001 + (size_t)nl;
    ASSERT_EQ_INT(fcn_write(long_path, mod_long, long_len), 0, "inject over-long line");
    free(mod_long);

    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart with unloadable schemas");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }

    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"unul\"}",
        FCN_ERR, "truncate of a NUL fields.conf refused with the named error");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"unul\",\"splits\":16}",
        FCN_ERR, "vacuum splits of a NUL fields.conf refused with the named error");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"unul\",\"compact\":true}",
        FCN_ERR, "vacuum compact of a NUL fields.conf refused with the named error");
    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"ulong\"}",
        "fields.conf line exceeds", "truncate of an over-long fields.conf refused (named)");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"ulong\",\"splits\":16}",
        "fields.conf line exceeds", "vacuum splits of an over-long fields.conf refused (named)");

    char active[PATH_MAX];
    snprintf(active, sizeof(active), "%s/default/unul/.rebuild_txn.active", root);
    ASSERT_TRUE(access(active, F_OK) != 0, "no rebuild transaction was started (unul)");
    snprintf(active, sizeof(active), "%s/default/ulong/.rebuild_txn.active", root);
    ASSERT_TRUE(access(active, F_OK) != 0, "no rebuild transaction was started (ulong)");
    fcn_expect_get_c3(&env, "uok", "daemon keeps serving the healthy neighbour");

    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart still works");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "uok", "neighbour readable after restart");
    test_env_stop_keep(&env);

    ASSERT_EQ_INT(fcn_write(nul_path, orig_nul, (size_t)nn), 0, "hand-repair NUL fields.conf");
    ASSERT_EQ_INT(fcn_write(long_path, orig_long, (size_t)nl), 0, "hand-repair over-long fields.conf");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after repair");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "unul", "NUL object restored by the hand repair");
    fcn_expect_get_c3(&env, "ulong", "over-long object restored by the hand repair");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-fields-conf-unloadable-no-txn", test_fields_conf_unloadable_no_txn_run)

/* ---- Cached schema, then fields.conf corrupted on disk while running ----
   load_typed_schema answers from its cache, so a schema cached before the
   corruption still "loads". Every rebuild entry point must check the LIVE
   file on disk before staging anything (otherwise the corrupt file becomes
   .rebuild_txn.active/fields.conf.rollback, the rollback reindex fails,
   the daemon fail-stops and every later start restores the corrupt copy). */

/* Replace fields.conf: NUL appended to the b line. */
static int fcn_corrupt_nul(const char *path, char *orig, size_t cap, long *orig_len) {
    long n = fcn_read(path, orig, cap);
    if (n <= 0) return -1;
    *orig_len = n;
    const char *b = strstr(orig, "b:int");
    const char *bnl = b ? memchr(b, '\n', (size_t)(n - (b - orig))) : NULL;
    if (!bnl) return -1;
    char *mod = malloc((size_t)n + 2);
    if (!mod) return -1;
    size_t head = (size_t)(bnl - orig);
    memcpy(mod, orig, head);
    memcpy(mod + head, "\0x", 2);
    memcpy(mod + head + 2, bnl, (size_t)n - head);
    int rc = fcn_write(path, mod, (size_t)n + 2);
    free(mod);
    return rc;
}

/* Prepend a 70000-byte comment line that ALSO holds a NUL: over-long wins
   (EOVERFLOW is reported, not EBADMSG). */
static int fcn_corrupt_long_nul(const char *path, char *orig, size_t cap, long *orig_len) {
    long n = fcn_read(path, orig, cap);
    if (n <= 0) return -1;
    *orig_len = n;
    size_t len = 70001 + (size_t)n;
    char *mod = malloc(len);
    if (!mod) return -1;
    mod[0] = '#';
    memset(mod + 1, 'x', 69999);
    mod[100] = '\0';
    mod[70000] = '\n';
    memcpy(mod + 70001, orig, (size_t)n);
    int rc = fcn_write(path, mod, len);
    free(mod);
    return rc;
}

static int fcn_active_absent(const char *root, const char *obj) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/%s/.rebuild_txn.active", root, obj);
    return access(p, F_OK) != 0;
}

static int fcn_corrupt_parse(const char *path, int kind, char *orig, size_t cap, long *orig_len);

static int test_fields_conf_cached_then_corrupt_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    char *r = fcn_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    ASSERT_EQ_INT(fcn_create(&env, "cnul"), 0, "create cnul");
    ASSERT_EQ_INT(fcn_create(&env, "cboth"), 0, "create cboth");
    ASSERT_EQ_INT(fcn_create(&env, "cok"), 0, "create healthy neighbour");
    /* Cache every schema. */
    fcn_expect_get_c3(&env, "cnul", "cnul cached");
    fcn_expect_get_c3(&env, "cboth", "cboth cached");

    char p_nul[PATH_MAX], p_both[PATH_MAX];
    snprintf(p_nul, sizeof(p_nul), "%s/default/cnul/fields.conf", root);
    snprintf(p_both, sizeof(p_both), "%s/default/cboth/fields.conf", root);
    static char o_nul[4096], o_both[4096];
    long n_nul = 0, n_both = 0;
    ASSERT_EQ_INT(fcn_corrupt_nul(p_nul, o_nul, sizeof(o_nul), &n_nul), 0,
                  "corrupt cnul fields.conf on disk while cached");
    ASSERT_EQ_INT(fcn_corrupt_long_nul(p_both, o_both, sizeof(o_both), &n_both), 0,
                  "corrupt cboth with an over-long line holding a NUL");

    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"cnul\",\"splits\":16}",
        FCN_ERR, "cached: vacuum splits refused (named)");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"cnul\",\"compact\":true}",
        FCN_ERR "; object [cnul] is refused until the file is repaired",
        "cached: vacuum compact refused (exact named text)");
    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"cnul\"}",
        FCN_ERR, "cached: truncate refused (named)");
    fcn_expect_named(&env,
        "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"cnul\",\"fields\":[\"d:int\"]}",
        FCN_ERR, "cached: add-field refused (named)");
    fcn_expect_named(&env,
        "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"cnul\",\"fields\":[\"a:int:default=5\"]}",
        FCN_ERR, "cached: edit-field refused (named)");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"cboth\",\"splits\":16}",
        "fields.conf line exceeds", "cached: over-long+NUL line reports over-long (vacuum)");
    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"cboth\"}",
        "fields.conf line exceeds", "cached: over-long+NUL line reports over-long (truncate)");
    ASSERT_TRUE(fcn_active_absent(root, "cnul"), "cached: no transaction left (cnul)");
    ASSERT_TRUE(fcn_active_absent(root, "cboth"), "cached: no transaction left (cboth)");
    fcn_expect_get_c3(&env, "cok", "cached: daemon keeps serving the neighbour");

    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "cached: restart works");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "cok", "cached: neighbour after restart");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(fcn_write(p_nul, o_nul, (size_t)n_nul), 0, "hand-fix cnul");
    ASSERT_EQ_INT(fcn_write(p_both, o_both, (size_t)n_both), 0, "hand-fix cboth");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after repair");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "cnul", "cnul restored by the hand repair");
    fcn_expect_get_c3(&env, "cboth", "cboth restored by the hand repair");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The rebuild_txn_begin backstop on its own: the TEST_BUILD knob
   REBUILD_TEST_SKIP_FIELDS_PREFLIGHT=1 disables the per-command fields.conf
   preflights (truncate, vacuum/add-field rebuild, edit-field), so only the
   on-disk check inside rebuild_txn_begin stands between a cached schema and
   a corrupt file. Removing that check makes the daemon fail-stop here. */
static int test_rebuild_txn_begin_fields_backstop_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    char *r = fcn_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    ASSERT_EQ_INT(fcn_create(&env, "bnul"), 0, "create bnul");
    ASSERT_EQ_INT(fcn_create(&env, "bok"), 0, "create healthy neighbour");
    test_env_stop_keep(&env);
    char base[PATH_MAX], envp[PATH_MAX + 16];
    snprintf(base, sizeof(base), "%s", root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    snprintf(envp, sizeof(envp), "%s/db.env", base);
    FILE *ef = fopen(envp, "a");
    ASSERT_NOT_NULL(ef, "open db.env");
    if (ef) { fputs("export REBUILD_TEST_SKIP_FIELDS_PREFLIGHT=1\n", ef); fclose(ef); }
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart with preflights skipped");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "bnul", "bnul cached");

    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/bnul/fields.conf", root);
    static char o[4096];
    long n = 0;
    ASSERT_EQ_INT(fcn_corrupt_nul(p, o, sizeof(o), &n), 0, "corrupt bnul on disk while cached");

    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"bnul\"}",
        "cannot begin rebuild transaction",
        "backstop: truncate refused at rebuild_txn_begin");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"bnul\",\"splits\":16}",
        "Failed to begin rebuild transaction",
        "backstop: vacuum splits refused at rebuild_txn_begin");
    ASSERT_TRUE(fcn_active_absent(root, "bnul"), "backstop: no transaction left");
    /* A line that reads but does not parse (unknown type): only the full
       parse of the copied fields.conf.rollback catches it. */
    ASSERT_EQ_INT(fcn_create(&env, "bbog"), 0, "create bbog");
    fcn_expect_get_c3(&env, "bbog", "bbog cached");
    char pb[PATH_MAX];
    snprintf(pb, sizeof(pb), "%s/default/bbog/fields.conf", root);
    static char ob[4096];
    long nb = 0;
    ASSERT_EQ_INT(fcn_corrupt_parse(pb, 0, ob, sizeof(ob), &nb), 0, "b:int -> b:bogus on disk");
    fcn_expect_named(&env,
        "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"bbog\"}",
        "cannot begin rebuild transaction",
        "backstop: truncate of an unparsable copy refused at rebuild_txn_begin");
    fcn_expect_named(&env,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"bbog\",\"splits\":16}",
        "Failed to begin rebuild transaction",
        "backstop: vacuum of an unparsable copy refused at rebuild_txn_begin");
    ASSERT_TRUE(fcn_active_absent(root, "bbog"), "backstop: no transaction left (bbog)");
    char prep[PATH_MAX];
    snprintf(prep, sizeof(prep), "%s/default/bbog/.rebuild_txn.preparing", root);
    ASSERT_TRUE(access(prep, F_OK) != 0, "backstop: staging removed (bbog)");
    fcn_expect_get_c3(&env, "bok", "backstop: daemon keeps serving the neighbour");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(fcn_write(p, o, (size_t)n), 0, "hand-fix bnul");
    ASSERT_EQ_INT(fcn_write(pb, ob, (size_t)nb), 0, "hand-fix bbog");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after repair");
    if (env.daemon_pid > 0) {
        fcn_expect_get_c3(&env, "bnul", "bnul restored by the hand repair");
        fcn_expect_get_c3(&env, "bbog", "bbog restored by the hand repair");
        test_env_stop(&env);
    } else {
        tu_run_cmd("rm -rf '%s'", root);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-fields-conf-cached-then-corrupt", test_fields_conf_cached_then_corrupt_run)
TEST_REGISTER("test-rebuild-txn-begin-fields-backstop", test_rebuild_txn_begin_fields_backstop_run)

/* ---- Lines that READ fine but do not PARSE (round-5 review) ----
   A schema cached before fields.conf was edited still loads from the cache;
   the on-disk check must run the loader's full parse + packed bind, and
   rebuild_txn_begin must check the copied fields.conf.rollback. Variants:
   unknown type (EILSEQ), contradictory nullability modifiers (EILSEQ), and
   a file with no field line at all, which fails the packed bind (EPROTO). */
#define FCN_PARSE "fields.conf has a field line that does not parse (unknown type or invalid modifier)"
#define FCN_BIND  "fields.conf does not bind to a valid packed layout"

/* Rewrites fields.conf: kind 0 b:int -> b:bogus, kind 1 b:int ->
   b:int:not_null:nullable, kind 2 the whole file -> "# no fields\n". */
static int fcn_corrupt_parse(const char *path, int kind, char *orig, size_t cap, long *orig_len) {
    long n = fcn_read(path, orig, cap);
    if (n <= 0 || (size_t)n >= cap) return -1;
    *orig_len = n;
    orig[n] = '\0';
    if (kind == 2) return fcn_write(path, "# no fields\n", 12);
    const char *b = strstr(orig, "b:int");
    if (!b) return -1;
    const char *rep = kind == 0 ? "b:bogus" : "b:int:not_null:nullable";
    char mod[4300];
    size_t head = (size_t)(b - orig), tail = (size_t)n - head - 5;
    size_t rl = strlen(rep);
    if (head + rl + tail > sizeof(mod)) return -1;
    memcpy(mod, orig, head);
    memcpy(mod + head, rep, rl);
    memcpy(mod + head + rl, b + 5, tail);
    return fcn_write(path, mod, head + rl + tail);
}

static int test_fields_conf_cached_unparsable_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    char *r = fcn_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    static const char *objs[3] = { "pbogus", "pmod", "pbind" };
    static const char *want[3] = { FCN_PARSE, FCN_PARSE, FCN_BIND };
    static char orig[3][4096];
    long olen[3] = {0};
    char path[3][PATH_MAX];
    for (int i = 0; i < 3; i++) {
        ASSERT_EQ_INT(fcn_create(&env, objs[i]), 0, "create object");
        fcn_expect_get_c3(&env, objs[i], "schema cached");
    }
    ASSERT_EQ_INT(fcn_create(&env, "pok"), 0, "create healthy neighbour");
    for (int i = 0; i < 3; i++) {
        snprintf(path[i], sizeof(path[i]), "%s/default/%s/fields.conf", root, objs[i]);
        ASSERT_EQ_INT(fcn_corrupt_parse(path[i], i, orig[i], sizeof(orig[i]), &olen[i]), 0,
                      "edit fields.conf on disk while cached");
    }
    for (int i = 0; i < 3; i++) {
        char req[512], d[160], full[300];
        snprintf(full, sizeof(full), "%s; object [%s] is refused until the file is repaired",
                 want[i], objs[i]);
        const char *ops[5] = {
            "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"%s\",\"splits\":16}",
            "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"%s\",\"compact\":true}",
            "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"%s\"}",
            "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"%s\",\"fields\":[\"d:int\"]}",
            "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"%s\",\"fields\":[\"a:int:default=5\"]}",
        };
        static const char *names[5] = { "vacuum splits", "vacuum compact", "truncate", "add-field", "edit-field" };
        for (int k = 0; k < 5; k++) {
            snprintf(req, sizeof(req), ops[k], objs[i]);
            snprintf(d, sizeof(d), "%s: %s refused with the named error", objs[i], names[k]);
            fcn_expect_named(&env, req, full, d);
        }
        snprintf(d, sizeof(d), "%s: no transaction left", objs[i]);
        ASSERT_TRUE(fcn_active_absent(root, objs[i]), d);
    }
    fcn_expect_get_c3(&env, "pok", "daemon keeps serving the neighbour");
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart works");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    fcn_expect_get_c3(&env, "pok", "neighbour after restart");
    test_env_stop_keep(&env);
    for (int i = 0; i < 3; i++)
        ASSERT_EQ_INT(fcn_write(path[i], orig[i], (size_t)olen[i]), 0, "hand-fix fields.conf");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after repair");
    if (env.daemon_pid <= 0) { tu_run_cmd("rm -rf '%s'", root); return 1; }
    for (int i = 0; i < 3; i++) fcn_expect_get_c3(&env, objs[i], "object restored by the hand repair");
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-fields-conf-cached-unparsable", test_fields_conf_cached_unparsable_run)
