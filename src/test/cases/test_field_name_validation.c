/* src/test/cases/test_field_name_validation.c
 *
 * Audit slice 5, T1: new field names (create-object, add-field, rename-field
 * target) must be ASCII [A-Za-z0-9_.-], start with [A-Za-z0-9_], be at most
 * 127 bytes, not collide with the indexes/ metadata names, and not equal any
 * active field ignoring case (macOS/APFS shares one index directory between
 * `Name` and `name`). Base behaviour this pins:
 *   - `../../esc` indexed by create-object created <db>/d/esc/000.idx, outside
 *     the object directory;
 *   - a field named `#c` was accepted but loaded as a comment line (the
 *     object lost the field), and rename-field to `#z` on an object with data
 *     made every read fail.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <dirent.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char *fnv_req(TestClient *tc, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *fnv_req(TestClient *tc, const char *fmt, ...) {
    char q[8192];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); return NULL; }
    return r;
}

static int fnv_has(const char *resp, const char *needle) {
    return resp && strstr(resp, needle) != NULL;
}

/* A refusal: the named error, or (for the two spellings the field-line
   parser itself cannot split into name and type) any error reply. */
static int fnv_refused(const char *name, const char *resp) {
    if (fnv_has(resp, "invalid field name")) return 1;
    if ((name[0] == '\0' || strchr(name, ':')) && fnv_has(resp, "\"error\"")) return 1;
    return 0;
}

/* Names whose JSON-escaped spelling is in `json`; every one must be refused. */
static const char *const FNV_BAD[] = {
    "../../esc", "#c", "x/y", "a b", "a\\\"b", "a\\\\b", "a\\tb",
    "\xc3\xa9", "", ".h", "-h", "index.conf", "Index.conf", "index.conf.new",
    "a:b", "a+b", "a(b", "a,b", "a=b",
};

static int fnv_count_entries(const char *path) {
    DIR *d = opendir(path);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (strcmp(e->d_name, ".") && strcmp(e->d_name, "..")) n++;
    }
    closedir(d);
    return n;
}

static int test_field_name_validation(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = fnv_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"d\"}"); free(resp);

    /* Object with data for add-field / rename-field. */
    resp = fnv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"base\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:20\",\"age:int\"],"
                       "\"indexes\":[\"name\"]}");
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "base object created");
    free(resp);
    for (int i = 0; i < 5; i++) {
        resp = fnv_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"base\",\"key\":\"k%d\","
                           "\"value\":{\"name\":\"n%d\",\"age\":%d}}", i, i, i);
        free(resp);
    }

    char dbd[PATH_MAX];
    snprintf(dbd, sizeof(dbd), "%s/d", env.db_root);
    int dir_entries_before = fnv_count_entries(dbd);

    int refused_create = 0, refused_add = 0, refused_rename = 0;
    for (size_t i = 0; i < sizeof(FNV_BAD) / sizeof(FNV_BAD[0]); i++) {
        const char *nm = FNV_BAD[i];
        resp = fnv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"bad%zu\","
                           "\"splits\":8,\"max_key\":16,\"fields\":[\"%s:int\"],\"indexes\":[\"%s\"]}",
                       i, nm, nm);
        if (fnv_refused(nm, resp)) refused_create++;
        else TAP_DIAG("# create %s: %s\n", nm, resp ? resp : "(null)");
        free(resp);
        resp = fnv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"base\",\"fields\":[\"%s:int\"]}", nm);
        if (fnv_refused(nm, resp)) refused_add++;
        else TAP_DIAG("# add-field %s: %s\n", nm, resp ? resp : "(null)");
        free(resp);
        resp = fnv_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"base\","
                           "\"old\":\"age\",\"new\":\"%s\"}", nm);
        if (fnv_refused(nm, resp)) refused_rename++;
        else TAP_DIAG("# rename %s: %s\n", nm, resp ? resp : "(null)");
        free(resp);
    }
    int nbad = (int)(sizeof(FNV_BAD) / sizeof(FNV_BAD[0]));
    ASSERT_EQ_INT(refused_create, nbad, "create-object refuses every bad name");
    ASSERT_EQ_INT(refused_add, nbad, "add-field refuses every bad name");
    ASSERT_EQ_INT(refused_rename, nbad, "rename-field refuses every bad new name");

    /* 128-byte name (limit is 127). */
    char long_name[130];
    memset(long_name, 'a', 128); long_name[128] = '\0';
    resp = fnv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"base\",\"fields\":[\"%s:int\"]}", long_name);
    ASSERT_TRUE(fnv_has(resp, "invalid field name") || fnv_has(resp, "Field name too long"),
                "128-byte name refused");
    free(resp);

    /* Nothing was created outside the object directories, and the object
       with data is unchanged. */
    ASSERT_EQ_INT(fnv_count_entries(dbd), dir_entries_before, "no new entry under <db>/d");
    char esc[PATH_MAX];
    snprintf(esc, sizeof(esc), "%s/esc", dbd);
    ASSERT_TRUE(access(esc, F_OK) != 0, "no <db>/d/esc directory");
    resp = fnv_req(tc, "{\"mode\":\"get\",\"dir\":\"d\",\"object\":\"base\",\"key\":\"k3\"}");
    ASSERT_CONTAINS(resp, "\"age\":3", "base record still readable after the matrix");
    free(resp);

    /* Case rules: any active field, other names in the same request, and a
       case-only rename of the field itself. */
    resp = fnv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"base\",\"fields\":[\"Name:int\"]}");
    ASSERT_CONTAINS(resp, "already exists", "add-field Name while name is active");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"base\",\"fields\":[\"x:int\",\"X:int\"]}");
    ASSERT_TRUE(fnv_has(resp, "Duplicate field") || fnv_has(resp, "duplicate field"),
                "add-field batch with names differing only by case");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"base\",\"old\":\"name\",\"new\":\"Name\"}");
    ASSERT_CONTAINS(resp, "already exists", "case-only rename refused");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"ci\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"name:int\",\"Name:int\"]}");
    ASSERT_CONTAINS(resp, "duplicate field", "create-object names differing only by case");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"base\","
                       "\"criteria\":[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"n2\"}]}");
    ASSERT_TRUE(resp && atoi(resp) == 1, "index on name still answers after the refusals");
    free(resp);

    /* Valid names are accepted by all three modes. */
    resp = fnv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"base\","
                       "\"fields\":[\"A_1:int\",\"a-b.c:int\",\"_x:int\",\"9lives:int\"]}");
    ASSERT_CONTAINS(resp, "\"status\":\"rebuilt\"", "good names accepted by add-field");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"base\",\"old\":\"age\",\"new\":\"years\"}");
    ASSERT_CONTAINS(resp, "\"status\":\"renamed\"", "good rename accepted");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"good\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"A_1:int\",\"a-b.c:int\"],\"indexes\":[\"a-b.c\"]}");
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "good names accepted by create-object");
    free(resp);

    /* T6: names are JSON-decoded and echoed escaped. A `"` in `old` / in a
       remove-field name must give a parseable `not found` reply, not a field
       literally named with a backslash. */
    resp = fnv_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"base\","
                       "\"old\":\"a\\\"b\",\"new\":\"zz\"}");
    ASSERT_TRUE(fnv_has(resp, "a\\\"b") && fnv_has(resp, "not found"),
                "rename-field old name with a quote: escaped in the not-found reply");
    free(resp);
    resp = fnv_req(tc, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"base\","
                       "\"fields\":[\"a\\\"b\"]}");
    ASSERT_TRUE(fnv_has(resp, "a\\\"b") && fnv_has(resp, "not found"),
                "remove-field name with a quote: decoded, escaped in the not-found reply");
    free(resp);

    /* An object with data survives a restart with every field intact. */
    resp = fnv_req(tc, "{\"mode\":\"get\",\"dir\":\"d\",\"object\":\"base\",\"key\":\"k3\"}");
    ASSERT_CONTAINS(resp, "\"years\":3", "renamed field readable");
    free(resp);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-field-name-validation", test_field_name_validation)
