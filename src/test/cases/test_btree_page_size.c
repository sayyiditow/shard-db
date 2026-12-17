/* src/test/cases/test_btree_page_size.c
 *
 * INDEX_PAGE_SIZE >= 8192 must not overflow/truncate the split
 * and leaf-patch arrays. Exercises the config end-to-end: restart the
 * daemon with 8192 and 65536 page sizes, bulk-fill an indexed object, then
 * insert keys that land inside full leaves (mid-leaf inserts) and verify
 * index completeness plus shard-file size being a multiple of the page size.
 * Also verifies a default-page-size root still restarts and verifies.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static int ps_env_set_page_size(const TestEnv *env, int ps) {
    char base[300];
    const char *slash = strrchr(env->db_root, '/');
    if (!slash) return -1;
    size_t bl = (size_t)(slash - env->db_root);
    if (bl >= sizeof(base)) return -1;
    memcpy(base, env->db_root, bl);
    base[bl] = '\0';
    char ep[320];
    snprintf(ep, sizeof(ep), "%s/db.env", base);
    FILE *f = fopen(ep, "a");
    if (!f) return -1;
    int rc = fprintf(f, "export INDEX_PAGE_SIZE=%d\n", ps) > 0 ? 0 : -1;
    fclose(f);
    return rc;
}

static long ps_count(TestClient *tc) {
    char *resp = NULL;
    if (tc_request(tc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"pg\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"0\"}]}",
        &resp) != 0 || !resp) {
        free(resp);
        return -1;
    }
    char *end = NULL;
    long v = strtol(resp, &end, 10);
    if (end == resp) v = -1;
    if (strstr(resp, "\"error\"")) v = -2;
    free(resp);
    return v;
}

static int ps_seed(TestClient *tc, int total, int chunk) {
    char *body = malloc((size_t)chunk * 96 + 64);
    if (!body) return -1;
    int bad = 0;
    for (int base = 0; base < total; base += chunk) {
        size_t off = 0;
        const size_t bcap = (size_t)chunk * 96 + 64;
        int fits = tu_appendf(body, bcap, &off, "[") == 0;
        for (int i = base; fits && i < base + chunk && i < total; i++) {
            fits = tu_appendf(body, bcap, &off,
                "%s{\"key\":\"k%06d\",\"value\":{\"n\":%d}}",
                i == base ? "" : ",", i, i * 2) == 0;
        }
        if (fits) fits = tu_appendf(body, bcap, &off, "]") == 0;
        if (!fits) { bad = 1; break; }
        char *req = malloc(off + 512);
        if (!req) { bad = 1; break; }
        snprintf(req, off + 512,
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"pg\",\"records\":%s}",
            body);
        char *resp = NULL;
        int trc = tc_request(tc, req, &resp);
        if (trc != 0 || !resp || strstr(resp, "\"error\"")) {
            TAP_DIAG("# bulk seed error: %.160s\n", resp ? resp : "(null)");
            bad = 1;
        }
        free(resp); free(req);
        if (bad) break;
    }
    free(body);
    return bad ? -1 : 0;
}

static int ps_insert_probe(TestClient *tc, int idx, int nval) {
    char req[256];
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"pg\","
        "\"key\":\"p%04d\",\"value\":{\"n\":%d}}", idx, nval);
    char *resp = NULL;
    int trc = tc_request(tc, req, &resp);
    int bad = trc != 0 || !resp || strstr(resp, "\"error\"");
    if (bad) TAP_DIAG("# probe insert %d error: %.160s\n", nval, resp ? resp : "(null)");
    free(resp);
    return bad ? -1 : 0;
}

static int ps_check_shard_sizes(const TestEnv *env, int ps, const char *label) {
    char dir[400];
    snprintf(dir, sizeof(dir), "%s/a/pg/indexes/n", env->db_root);
    DIR *d = opendir(dir);
    char desc[200];
    snprintf(desc, sizeof(desc), "%s: index shard dir opens", label);
    ASSERT_NOT_NULL(d, desc);
    if (!d) return 1;
    int files = 0, bad = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t l = strlen(e->d_name);
        if (l < 5 || strcmp(e->d_name + l - 4, ".idx") != 0) continue;
        char p[600];
        snprintf(p, sizeof(p), "%s/%s", dir, e->d_name);
        struct stat st;
        if (stat(p, &st) != 0) { bad++; continue; }
        files++;
        if (st.st_size <= 0 || st.st_size % ps != 0) bad++;
    }
    closedir(d);
    snprintf(desc, sizeof(desc), "%s: shard files exist (%d)", label, files);
    ASSERT_TRUE(files > 0, desc);
    snprintf(desc, sizeof(desc), "%s: shard sizes are multiples of %d (bad=%d)", label, ps, bad);
    ASSERT_EQ_INT(bad, 0, desc);
    return bad ? 1 : 0;
}

static int ps_run_one(int ps, int seed_n) {
    TestEnv env = {0};
    char label[64];
    snprintf(label, sizeof(label), "page size %d", ps);
    if (test_env_start(&env) != 0) {
        char d[128]; snprintf(d, sizeof(d), "%s: initial spawn", label);
        ASSERT_TRUE(0, d);
        return 1;
    }
    test_env_stop_keep(&env);
    {
        char d[128]; snprintf(d, sizeof(d), "%s: rewrite db.env", label);
        ASSERT_EQ_INT(ps_env_set_page_size(&env, ps), 0, d);
    }
    {
        char d[128]; snprintf(d, sizeof(d), "%s: restart with configured page size", label);
        ASSERT_EQ_INT(test_env_start_at(&env, env.db_root, env.port), 0, d);
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 180000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, label); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"pg\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],\"indexes\":[\"n\"]}",
        &resp);
    char d[160];
    snprintf(d, sizeof(d), "%s: create object with indexed int", label);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", d);
    free(resp); resp = NULL;

    snprintf(d, sizeof(d), "%s: seed %d rows", label, seed_n);
    ASSERT_EQ_INT(ps_seed(tc, seed_n, 2000), 0, d);
    snprintf(d, sizeof(d), "%s: seeded count == %d (got %ld)", label, seed_n, ps_count(tc));
    ASSERT_EQ_INT(ps_count(tc), seed_n, d);

    /* Odd values between the seeded even values land inside existing leaves
       (mid-leaf inserts across the key range, including full leaves). */
    static const int probes[] = { 1, 101, 501, 1001, 2001, 4001, 7001, 10001 };
    int np = 0, bad = 0;
    for (int i = 0; i < (int)(sizeof(probes)/sizeof(probes[0])); i++) {
        if (probes[i] >= seed_n * 2) continue;
        if (ps_insert_probe(tc, i, probes[i]) != 0) bad++;
        np++;
    }
    snprintf(d, sizeof(d), "%s: %d probe inserts succeed (bad=%d)", label, np, bad);
    ASSERT_EQ_INT(bad, 0, d);
    snprintf(d, sizeof(d), "%s: final indexed count == %d (got %ld)",
             label, seed_n + np, ps_count(tc));
    ASSERT_EQ_INT(ps_count(tc), seed_n + np, d);

    ps_check_shard_sizes(&env, ps, label);
    tc_close(tc);
    test_env_stop(&env);
    return 0;
}

static int ps_run_default_restart(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) { ASSERT_TRUE(0, "default spawn"); return 1; }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "default connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"pg\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],\"indexes\":[\"n\"]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "default create object");
    free(resp); resp = NULL;
    ASSERT_EQ_INT(ps_seed(tc, 2000, 1000), 0, "default seed rows");
    ASSERT_EQ_INT(ps_insert_probe(tc, 0, 1), 0, "default mid-leaf probe");
    ASSERT_EQ_INT(ps_count(tc), 2001, "default indexed count before restart");
    ps_check_shard_sizes(&env, 4096, "default page size");
    tc_close(tc);
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, env.db_root, env.port), 0,
                  "default root restarts with same setting");
    tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "default reconnect"); test_env_stop(&env); return 1; }
    ASSERT_EQ_INT(ps_count(tc), 2001, "default indexed count after restart");
    tc_close(tc);
    test_env_stop(&env);
    return 0;
}

static void ps_run_parser(void) {
    static const struct {
        const char *value;
        int size;
        int warn;
        const char *label;
    } cases[] = {
        { "8192 # c", 8192, 1, "8192 with comment" },
        { "\"8192\"", 4096, 1, "quoted 8192 falls back" },
        { "8192kb", 8192, 1, "8192 with trailing text" },
        { "0", 4096, 1, "0 out of range" },
        { "512", 4096, 1, "512 below range" },
        { "70000", 4096, 1, "70000 above range" },
        { "1024", 1024, 0, "1024 in range" },
        { "4096", 4096, 0, "4096 in range" },
        { "65536", 65536, 0, "65536 in range" },
        { "8192\n", 8192, 0, "trailing newline" },
        { "8192 \r\n", 8192, 0, "trailing space and CRLF" },
    };
    for (size_t i = 0; i < sizeof(cases)/sizeof(cases[0]); i++) {
        int size = -1, warn = -1;
        int rc = index_page_size_parse(cases[i].value, &size, &warn);
        char d[160];
        snprintf(d, sizeof(d), "parser %s -> size %d warn %d (rc=%d)",
                 cases[i].label, cases[i].size, cases[i].warn, rc);
        ASSERT_TRUE(size == cases[i].size && warn == cases[i].warn, d);
    }
}

static int test_btree_page_size_run(void) {
    ps_run_parser();
    ps_run_one(8192, 2000);
    ps_run_one(65536, 12000);
    ps_run_default_restart();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btree-page-size", test_btree_page_size_run)
