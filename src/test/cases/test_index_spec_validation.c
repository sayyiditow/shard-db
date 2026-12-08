/* src/test/cases/test_index_spec_validation.c
 *
 * Audit slice 5, T2: index specs are checked the same way at every WIRE entry
 * point (create-object, add-index, add-indexes, and the tab-separated text
 * path): the field must exist and be active, bitmap needs bool/varchar/enum,
 * trigram needs varchar, composites are btree-only with distinct non-empty
 * parts, the bitmap cap is in range, and a request cannot name the same
 * canonical index twice. Existing index.conf lines are never re-validated:
 * the internal rebuild paths (add-field, edit-field, vacuum compact, reindex)
 * keep working on legacy specs such as `age:bitmap` on an int.
 * Also pins CO-4/CO-5: a non-array `indexes`, negative max_key/splits, and a
 * create-object refused for its auto_key leaves NOTHING behind (the name can
 * be created again).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static char *isv_req(TestClient *tc, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *isv_req(TestClient *tc, const char *fmt, ...) {
    char q[4096];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); return NULL; }
    return r;
}

static int isv_has(const char *r, const char *needle) { return r && strstr(r, needle) != NULL; }
static int isv_created(const char *r) { return isv_has(r, "\"status\":\"created\""); }

static char *isv_slurp(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) return NULL;
    char *b = calloc(1, 8192);
    if (b) { size_t n = fread(b, 1, 8191, f); b[n] = '\0'; }
    fclose(f);
    return b;
}

static void isv_create_refused(TestClient *tc, const char *obj, const char *extra,
                               const char *needle, const char *label) {
    char *r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"%s\","
                          "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\",\"b:int\",\"flag:bool\"]%s}",
                      obj, extra);
    int ok = isv_has(r, "\"error\"") && !isv_created(r) && (!needle || isv_has(r, needle));
    ASSERT_TRUE(ok, label);
    if (!ok) TAP_DIAG("# %s -> %s\n", label, r ? r : "(null)");
    free(r);
}

static int test_index_spec_validation(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r = isv_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"d\"}"); free(r);

    /* ---- create-object ---- */
    isv_create_refused(tc, "c1", ",\"indexes\":[\"a\",\"a\"]", "duplicate index spec", "duplicate plain spec");
    isv_create_refused(tc, "c2", ",\"indexes\":[\"a\",\"a:btree\"]", "duplicate index spec", "a vs a:btree");
    isv_create_refused(tc, "c3", ",\"indexes\":[\"a+a\"]", "repeats field", "composite repeating a field");
    isv_create_refused(tc, "c4", ",\"indexes\":[\"a+\"]", "empty or oversized", "composite with empty tail part");
    isv_create_refused(tc, "c5", ",\"indexes\":[\"+a\"]", "empty or oversized", "composite with empty head part");
    isv_create_refused(tc, "c6", ",\"indexes\":[\"a++b\"]", "empty or oversized", "composite with empty middle part");
    isv_create_refused(tc, "c7", ",\"indexes\":[\"flag\",\"flag:bitmap\"]", "duplicate index spec",
                       "bool field listed bare and as :bitmap (same canonical line)");
    isv_create_refused(tc, "c8", ",\"indexes\":\"a\"", "indexes must be an array", "indexes not an array");
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"c9\",\"splits\":8,"
                    "\"max_key\":-5,\"fields\":[\"a:int\"]}");
    ASSERT_TRUE(isv_has(r, "max_key must be >= 0") && !isv_created(r), "negative max_key refused");
    free(r);
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"c10\",\"splits\":-1,"
                    "\"max_key\":16,\"fields\":[\"a:int\"]}");
    ASSERT_TRUE(isv_has(r, "splits must be >= 0") && !isv_created(r), "negative splits refused");
    free(r);

    /* A refused auto_key leaves nothing behind: the same name can be created. */
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"ak1\",\"splits\":8,"
                    "\"max_key\":8,\"fields\":[\"a:int\"],\"auto_key\":\"uuid\"}");
    ASSERT_TRUE(isv_has(r, "requires max_key>=16"), "uuid auto_key with max_key 8 refused");
    free(r);
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/d/ak1/fields.conf", env.db_root);
    ASSERT_TRUE(access(p, F_OK) != 0, "refused create left no fields.conf behind");
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"ak1\",\"splits\":8,"
                    "\"max_key\":16,\"fields\":[\"a:int\"]}");
    ASSERT_TRUE(isv_created(r), "same name created after the refusal");
    free(r);
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"ak2\",\"splits\":8,"
                    "\"max_key\":16,\"fields\":[\"a:int\"],\"auto_key\":\"seq(a b)\"}");
    ASSERT_TRUE(isv_has(r, "Invalid sequence name"), "bad sequence name refused");
    free(r);
    snprintf(p, sizeof(p), "%s/d/ak2", env.db_root);
    ASSERT_TRUE(access(p, F_OK) != 0, "refused seq create left no directory behind");

    /* ---- wire add-index / add-indexes ---- */
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"o\",\"splits\":8,\"max_key\":16,"
                    "\"fields\":[\"name:varchar:20\",\"age:int\",\"flag:bool\",\"gone:int\"],\"indexes\":[\"name\"]}");
    ASSERT_TRUE(isv_created(r), "object o created");
    free(r);
    for (int i = 0; i < 20; i++) {
        r = isv_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"o\",\"key\":\"k%d\","
                        "\"value\":{\"name\":\"n%d\",\"age\":%d,\"flag\":%s,\"gone\":%d}}",
                    i, i % 4, i, (i & 1) ? "true" : "false", i);
        free(r);
    }
    r = isv_req(tc, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"gone\"]}");
    free(r);
    struct { const char *spec, *needle, *label; } bad[] = {
        { "zzz", "index field [zzz] not found", "missing field named (not an I/O error)" },
        { "gone", "index field [gone] not found", "tombstoned field" },
        { "age:bitmap", "bitmap index requires", "bitmap on an int" },
        { "age:trigram", "trigram index requires", "trigram on an int" },
        { "age+age", "repeats field", "composite repeating a field" },
        { "+age", "empty or oversized", "composite with an empty head part" },
        { "name:bitmap(1)", "out of range", "bitmap cap below 2" },
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        r = isv_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"o\",\"field\":\"%s\"}", bad[i].spec);
        int ok = isv_has(r, "\"error\"") && !isv_has(r, "\"status\":\"indexed\"") &&
                 !isv_has(r, "Input/output error") && (!bad[i].needle || isv_has(r, bad[i].needle));
        ASSERT_TRUE(ok, bad[i].label);
        if (!ok) TAP_DIAG("# add-index %s -> %s\n", bad[i].spec, r ? r : "(null)");
        free(r);
    }
    /* The tab-separated text path applies the same checks. */
    {
        char *resp = NULL;
        tc_request(tc, "add-index\to\tage:bitmap", &resp);
        ASSERT_TRUE(isv_has(resp, "bitmap index requires") || isv_has(resp, "\"error\""),
                    "text path refuses bitmap on an int");
        free(resp);
    }
    snprintf(p, sizeof(p), "%s/d/o/indexes/index.conf", env.db_root);
    char *conf_before = isv_slurp(p);
    r = isv_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"name:trigram\",\"zzz\"]}");
    ASSERT_TRUE(isv_has(r, "\"error\""), "batch with one bad spec refused");
    free(r);
    char *conf_after = isv_slurp(p);
    ASSERT_TRUE(conf_before && conf_after && strcmp(conf_before, conf_after) == 0,
                "refused batch changed nothing (index.conf identical)");
    free(conf_before); free(conf_after);

    r = isv_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"name:trigram\",\"name:trigram\"]}");
    ASSERT_TRUE(isv_has(r, "duplicate index spec"), "add-indexes batch naming one canonical index twice is refused");
    free(r);

    /* Valid specs still work. */
    const char *good[] = { "name:trigram", "flag", "age+name", "name:bitmap" };
    for (size_t i = 0; i < sizeof(good) / sizeof(good[0]); i++) {
        r = isv_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"o\",\"field\":\"%s\"}", good[i]);
        ASSERT_TRUE(isv_has(r, "\"status\":\"indexed\"") || isv_has(r, "\"status\":\"exists\""), good[i]);
        free(r);
    }

    /* ---- legacy: an existing `age:bitmap` line (int field) must not lock the
       object out of add-field / edit-field / vacuum / reindex ---- */
    r = isv_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"leg\",\"splits\":8,\"max_key\":16,"
                    "\"fields\":[\"name:varchar:20\",\"age:int\"]}");
    free(r);
    for (int i = 0; i < 10; i++) {
        r = isv_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"leg\",\"key\":\"k%d\","
                        "\"value\":{\"name\":\"n%d\",\"age\":%d}}", i, i, i);
        free(r);
    }
    snprintf(p, sizeof(p), "%s/d/leg/indexes/index.conf", env.db_root);
    FILE *f = fopen(p, "a");
    ASSERT_NOT_NULL(f, "open leg index.conf");
    if (f) { fputs("age:bitmap\n", f); fclose(f); }
    r = isv_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"leg\",\"fields\":[\"extra:int\"]}");
    ASSERT_TRUE(isv_has(r, "\"status\":\"rebuilt\""), "add-field on an object with a legacy age:bitmap line");
    free(r);
    r = isv_req(tc, "{\"mode\":\"edit-field\",\"dir\":\"d\",\"object\":\"leg\",\"fields\":[\"name:varchar:30\"]}");
    ASSERT_TRUE(isv_has(r, "\"status\":\"edited\""), "edit-field with the legacy line");
    free(r);
    r = isv_req(tc, "{\"mode\":\"vacuum\",\"dir\":\"d\",\"object\":\"leg\",\"compact\":true}");
    ASSERT_TRUE(!isv_has(r, "\"error\""), "vacuum compact with the legacy line");
    free(r);
    r = isv_req(tc, "{\"mode\":\"reindex\",\"dir\":\"d\",\"object\":\"leg\"}");
    ASSERT_TRUE(isv_has(r, "\"status\":\"reindexed\""), "reindex with the legacy line");
    free(r);
    /* force-rebuilding an existing legacy line is still allowed */
    r = isv_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"leg\",\"field\":\"age:bitmap\",\"force\":true}");
    ASSERT_TRUE(!isv_has(r, "bitmap index requires"), "add-index force on an existing legacy line is not re-validated");
    free(r);

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-index-spec-validation", test_index_spec_validation)
