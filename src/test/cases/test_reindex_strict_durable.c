/* src/test/cases/test_reindex_strict_durable.c
 *
 * Audit slice 4, T8 (I-2, I-3, D15, D16):
 *  - reindex and the reshard commit use the strict durable reindex: an index
 *    publication whose durability is unconfirmed (BT_TEST_PUBLISH_FAIL_STAGE=2,
 *    the btree post-rename parent-fsync seam) fails `reindex`, and a
 *    `vacuum --splits` rolls back with `original data restored`.
 *  - index.conf lines longer than 255 bytes are skipped (never split, never
 *    fatal) by reindex and by the runtime index-list loader; reindex reports
 *    them as `skipped_invalid_specs`; remove-index can delete such a line by
 *    its exact text; a 255-byte line is valid (with or without a trailing
 *    newline); add-index refuses a 256-byte spec.
 *  - an unreadable index.conf fails writes (`cannot read index.conf`) instead
 *    of silently skipping index maintenance, is not cached, and reads fall
 *    back to a scan.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <dirent.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char *rs_req(TestEnv *env, const char *json) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, json, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int rs_append_env(const char *db_root, const char *line) {
    char base[PATH_MAX], path[PATH_MAX + 16];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    snprintf(path, sizeof(path), "%s/db.env", base);
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f);
}

static int rs_drop_env(const char *db_root, const char *name) {
    char base[PATH_MAX];
    snprintf(base, sizeof(base), "%s", db_root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    return tu_run_cmd("sed -i.bak '/^export %s/d' '%s/db.env' && rm -f '%s/db.env.bak'",
                      name, base, base);
}

/* 4 fixed-width parts of 63-char names: "c1xxx+c2xxx+c3xxx+c4xxx" = 255
   bytes; the 4th name one char longer gives 256. */
static void rs_long_name(char *out, int idx, int len) {
    out[0] = 'c';
    out[1] = (char)('0' + idx);
    for (int i = 2; i < len; i++) out[i] = 'x';
    out[len] = '\0';
}

static int rs_create(TestEnv *env, const char *obj, int nrec) {
    char *r = rs_req(env, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    free(r);
    char c1[80], c2[80], c3[80], c4[80], c5[80];
    rs_long_name(c1, 1, 63); rs_long_name(c2, 2, 63);
    rs_long_name(c3, 3, 63); rs_long_name(c4, 4, 63);
    rs_long_name(c5, 5, 64);
    char req[2048];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"age:int\",\"name:varchar:32\",\"%s:int\",\"%s:int\","
        "\"%s:int\",\"%s:int\",\"%s:int\"],"
        "\"indexes\":[\"age\",\"name\"]}", obj, c1, c2, c3, c4, c5);
    r = rs_req(env, req);
    int ok = r && strstr(r, "\"status\":\"created\"");
    if (!ok) fprintf(stderr, "create-object reply: %s\n", r ? r : "(null)");
    free(r);
    if (!ok) return -1;
    for (int i = 0; i < nrec; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
            "\"key\":\"k%d\",\"value\":{\"age\":%d,\"name\":\"n%d\","
            "\"%s\":%d,\"%s\":1,\"%s\":1,\"%s\":1,\"%s\":1}}",
            obj, i, i, i % 3, c1, i, c2, c3, c4, c5);
        r = rs_req(env, req);
        ok = r && strstr(r, "\"status\":\"inserted\"");
        if (!ok) fprintf(stderr, "insert %d reply: %s\n", i, r ? r : "(null)");
        free(r);
        if (!ok) return -1;
    }
    return 0;
}

static int rs_count(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    if (criteria)
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s}",
            obj, criteria);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    char *r = rs_req(env, req);
    int n = r ? tu_parse_count(r) : -1;
    free(r);
    return n;
}

static int rs_find_n(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s,"
        "\"limit\":1000}", obj, criteria);
    char *r = rs_req(env, req);
    int n = 0;
    for (const char *p = r; p && (p = strstr(p, "\"key\":")); p += 6) n++;
    if (!r) n = -1;
    free(r);
    return n;
}

static char *rs_explain(TestEnv *env, const char *obj, const char *criteria) {
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\",\"criteria\":%s,"
        "\"explain\":true}",
        obj, criteria);
    return rs_req(env, req);
}

static int rs_schema_splits(const char *db_root, const char *obj) {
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

static char *rs_conf_path(const char *db_root, const char *obj, char *out, size_t cap) {
    snprintf(out, cap, "%s/default/%s/indexes/index.conf", db_root, obj);
    return out;
}

static int rs_append_conf(const char *db_root, const char *obj,
                          const char *line, int newline) {
    char p[PATH_MAX];
    FILE *f = fopen(rs_conf_path(db_root, obj, p, sizeof(p)), "a");
    if (!f) return -1;
    fputs(line, f);
    if (newline) fputc('\n', f);
    return fclose(f);
}

/* Entries of indexes/ other than index.conf, dot-files and `allowed`
   (a NULL-terminated list). */
static int rs_unexpected_index_dirs(const char *db_root, const char *obj,
                                    const char *const *allowed) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/default/%s/indexes", db_root, obj);
    DIR *d = opendir(p);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (e->d_name[0] == '.') continue;
        if (strcmp(e->d_name, "index.conf") == 0) continue;
        int ok = 0;
        for (int i = 0; allowed[i]; i++)
            if (strcmp(e->d_name, allowed[i]) == 0) ok = 1;
        if (!ok) {
            fprintf(stderr, "unexpected index entry: %.80s...\n", e->d_name);
            n++;
        }
    }
    closedir(d);
    return n;
}

static int rs_dir_has_files(const char *path) {
    DIR *d = opendir(path);
    if (!d) return 0;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d))) if (e->d_name[0] != '.') n++;
    closedir(d);
    return n;
}

/* 600-byte composite spec "age+age+...+age" of existing field names. */
static void rs_long_line(char *out, size_t len) {
    size_t i = 0;
    while (i < len) {
        const char *part = i ? "+age" : "age";
        size_t pl = strlen(part);
        if (i + pl > len) break;
        memcpy(out + i, part, pl);
        i += pl;
    }
    while (i < len) out[i++] = 'e';
    out[len] = '\0';
}

#define C_AGE5 "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"5\"}]"

/* ------------------------------------------------------------------ */

static int test_reindex_strict_durable_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(rs_create(&env, "sd", 20), 0, "fixture");
    test_env_stop_keep(&env);

    /* reindex: durability-unconfirmed publication is a failure. */
    ASSERT_EQ_INT(rs_append_env(root, "export BT_TEST_PUBLISH_FAIL_STAGE=2"), 0,
                  "arm unconfirmed btree publication");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart armed");
    if (env.daemon_pid <= 0) goto out;
    char *r = rs_req(&env, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"sd\"}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "reindex failed"),
                "reindex with an unconfirmed index publication replies an error");
    if (r && !strstr(r, "\"error\"")) fprintf(stderr, "reindex reply: %s\n", r);
    free(r);
    test_env_stop_keep(&env);

    /* reshard: the commit's reindex is strict too -> rolled back. */
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart re-armed");
    if (env.daemon_pid <= 0) goto out;
    r = rs_req(&env, "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"sd\",\"splits\":16}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "original data restored"),
                "vacuum --splits with an unconfirmed index publication rolls back");
    if (r && !strstr(r, "original data restored")) fprintf(stderr, "vacuum reply: %s\n", r);
    free(r);
    ASSERT_EQ_INT(rs_schema_splits(root, "sd"), 8, "schema.conf splits unchanged");
    ASSERT_EQ_INT(rs_count(&env, "sd", NULL), 20, "count unchanged");
    ASSERT_EQ_INT(rs_find_n(&env, "sd", C_AGE5), 1, "indexed find still answers");
    test_env_stop_keep(&env);

    ASSERT_EQ_INT(rs_drop_env(root, "BT_TEST_PUBLISH_FAIL_STAGE"), 0, "disarm");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart disarmed");
    if (env.daemon_pid <= 0) goto out;
    r = rs_req(&env, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"sd\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"reindexed\""), "reindex succeeds when healthy");
    free(r);

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_reindex_index_conf_long_line_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(rs_create(&env, "ll", 10), 0, "fixture");
    test_env_stop_keep(&env);

    char longl[601];
    rs_long_line(longl, 600);
    char c1[80], c2[80], c3[80], c4[80], c5[80];
    rs_long_name(c1, 1, 63); rs_long_name(c2, 2, 63);
    rs_long_name(c3, 3, 63); rs_long_name(c4, 4, 63);
    rs_long_name(c5, 5, 64);
    char comp255[300], comp256[300];
    snprintf(comp255, sizeof(comp255), "%s+%s+%s+%s", c1, c2, c3, c4);
    snprintf(comp256, sizeof(comp256), "%s+%s+%s+%s", c1, c2, c3, c5);
    ASSERT_EQ_INT((int)strlen(comp255), 255, "255-byte composite spec");
    ASSERT_EQ_INT((int)strlen(comp256), 256, "256-byte composite spec");

    ASSERT_EQ_INT(rs_append_conf(root, "ll", longl, 1), 0, "append 600-byte line");
    ASSERT_EQ_INT(rs_append_conf(root, "ll", comp255, 1), 0, "append 255-byte line");

    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) goto out;

    char *r = rs_req(&env, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"ll\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"reindexed\""), "reindex succeeds");
    ASSERT_TRUE(r && strstr(r, "\"skipped_invalid_specs\":1"),
                "reindex reports the skipped over-long line");
    ASSERT_TRUE(r && strstr(r, "\"indexes\":3"), "age, name and the 255-byte composite rebuilt");
    if (r && !strstr(r, "\"skipped_invalid_specs\":1")) fprintf(stderr, "reindex reply: %s\n", r);
    free(r);

    const char *allowed[] = { "age", "name", comp255, NULL };
    ASSERT_EQ_INT(rs_unexpected_index_dirs(root, "ll", allowed), 0,
                  "no index directory for fragments of the long line");
    char cp[PATH_MAX];
    snprintf(cp, sizeof(cp), "%s/default/ll/indexes/%s", root, comp255);
    ASSERT_TRUE(rs_dir_has_files(cp) > 0, "255-byte composite index built");
    ASSERT_EQ_INT(rs_find_n(&env, "ll", C_AGE5), 1, "age index answers");

    /* remove-index by the exact over-long text removes the line. */
    char req[1200];
    snprintf(req, sizeof(req),
             "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"ll\","
             "\"field\":\"%s\"}", longl);
    r = rs_req(&env, req);
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "remove-index of the exact long spec succeeds");
    if (r && strstr(r, "\"error\"")) fprintf(stderr, "remove-index reply: %s\n", r);
    free(r);
    char ip[PATH_MAX];
    char *conf = tu_read_file(rs_conf_path(root, "ll", ip, sizeof(ip)));
    ASSERT_TRUE(conf && !strstr(conf, longl), "the long line is gone from index.conf");
    ASSERT_TRUE(conf && strstr(conf, comp255), "the 255-byte line is kept");
    ASSERT_TRUE(conf && strstr(conf, "age\n"), "age line kept");
    free(conf);

    r = rs_req(&env, "{\"mode\":\"reindex\",\"dir\":\"default\",\"object\":\"ll\"}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"reindexed\"") &&
                !strstr(r, "skipped_invalid_specs"),
                "reindex after removal reports nothing skipped");
    free(r);

    /* add-index of a 256-byte spec is refused up front. */
    snprintf(req, sizeof(req),
             "{\"mode\":\"add-index\",\"dir\":\"default\",\"object\":\"ll\","
             "\"field\":\"%s\"}", comp256);
    r = rs_req(&env, req);
    ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "too long"),
                "add-index of a 256-byte spec is refused");
    if (r && !strstr(r, "too long")) fprintf(stderr, "add-index 256 reply: %.200s\n", r);
    free(r);
    snprintf(req, sizeof(req),
             "{\"mode\":\"add-index\",\"dir\":\"default\",\"object\":\"ll\","
             "\"fields\":[\"%s\"]}", comp256);
    r = rs_req(&env, req);
    ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "too long"),
                "add-index fields[] with a 256-byte spec is refused");
    free(r);
    conf = tu_read_file(rs_conf_path(root, "ll", ip, sizeof(ip)));
    ASSERT_TRUE(conf && !strstr(conf, c5), "index.conf unchanged by the refused add-index");
    free(conf);

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Runtime loader: an over-long line is skipped, not split. */
static int test_index_conf_loader_long_line_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(rs_create(&env, "ld", 3), 0, "fixture");
    test_env_stop_keep(&env);
    char longl[601];
    rs_long_line(longl, 600);
    ASSERT_EQ_INT(rs_append_conf(root, "ld", longl, 1), 0, "append 600-byte line");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) goto out;

    char *r = rs_req(&env, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ld\","
                           "\"key\":\"new\",\"value\":{\"age\":77,\"name\":\"z\"}}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "insert succeeds");
    if (r && !strstr(r, "inserted")) fprintf(stderr, "insert reply: %s\n", r);
    free(r);
    ASSERT_EQ_INT(rs_find_n(&env, "ld", "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"77\"}]"),
                  1, "find on age returns the new record");
    r = rs_explain(&env, "ld", "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"77\"}]");
    ASSERT_TRUE(r && strstr(r, "\"plan\":\"leaf\""), "explain shows the age index plan");
    if (r && !strstr(r, "\"plan\":\"leaf\"")) fprintf(stderr, "explain: %s\n", r);
    free(r);
    const char *allowed[] = { "age", "name", NULL };
    ASSERT_EQ_INT(rs_unexpected_index_dirs(root, "ld", allowed), 0,
                  "no index directory for fragments of the long line");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Runtime loader: exactly 255 bytes at EOF without '\n' is a valid line. */
static int test_index_conf_loader_255_eof_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(rs_create(&env, "le", 0), 0, "fixture");
    test_env_stop_keep(&env);
    char c1[80], c2[80], c3[80], c4[80];
    rs_long_name(c1, 1, 63); rs_long_name(c2, 2, 63);
    rs_long_name(c3, 3, 63); rs_long_name(c4, 4, 63);
    char comp255[300];
    snprintf(comp255, sizeof(comp255), "%s+%s+%s+%s", c1, c2, c3, c4);
    ASSERT_EQ_INT(rs_append_conf(root, "le", comp255, 0), 0,
                  "append 255-byte composite as last line without newline");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart");
    if (env.daemon_pid <= 0) goto out;

    char req[1200];
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"le\","
        "\"key\":\"k\",\"value\":{\"age\":1,\"name\":\"a\",\"%s\":42,\"%s\":1,"
        "\"%s\":1,\"%s\":1}}", c1, c2, c3, c4);
    char *r = rs_req(&env, req);
    ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""), "insert succeeds");
    free(r);
    char cp[PATH_MAX];
    snprintf(cp, sizeof(cp), "%s/default/le/indexes/%s", root, comp255);
    ASSERT_TRUE(rs_dir_has_files(cp) > 0,
                "the insert maintained the 255-byte composite (line not skipped)");
    char crit[400];
    snprintf(crit, sizeof(crit), "[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"42\"}]", c1);
    ASSERT_EQ_INT(rs_find_n(&env, "le", crit), 1, "find on the leading field returns the record");

out:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Runtime loader: an unreadable index.conf fails writes, is not cached,
   and reads fall back to a scan. */
static int test_index_conf_loader_unreadable_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);

    ASSERT_EQ_INT(rs_create(&env, "lu", 10), 0, "fixture");
    test_env_stop_keep(&env);

    char ip[PATH_MAX], saved[PATH_MAX + 8];
    rs_conf_path(root, "lu", ip, sizeof(ip));
    snprintf(saved, sizeof(saved), "%s.saved", ip);
    ASSERT_EQ_INT(rename(ip, saved), 0, "move index.conf aside");
    ASSERT_EQ_INT(mkdir(ip, 0755), 0, "replace index.conf with a directory");

    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart (cold cache)");
    if (env.daemon_pid <= 0) goto out;

    char *r = rs_req(&env, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"lu\","
                           "\"key\":\"x1\",\"value\":{\"age\":5,\"name\":\"q\"}}");
    ASSERT_TRUE(r && strstr(r, "\"error\"") && strstr(r, "cannot read index.conf"),
                "insert replies cannot read index.conf");
    if (r && !strstr(r, "cannot read index.conf")) fprintf(stderr, "insert reply: %s\n", r);
    free(r);
    ASSERT_EQ_INT(rs_count(&env, "lu", NULL), 10, "count unchanged");
    ASSERT_EQ_INT(rs_find_n(&env, "lu", C_AGE5), 1, "find on age answers (scan fallback)");

    ASSERT_EQ_INT(rmdir(ip), 0, "remove the directory");
    ASSERT_EQ_INT(rename(saved, ip), 0, "restore index.conf");

    r = rs_req(&env, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"lu\","
                     "\"key\":\"x1\",\"value\":{\"age\":55,\"name\":\"q\"}}");
    ASSERT_TRUE(r && strstr(r, "\"status\":\"inserted\""),
                "insert succeeds once index.conf is readable (failure not cached)");
    free(r);
    const char *c55 = "[{\"field\":\"age\",\"op\":\"eq\",\"value\":\"55\"}]";
    r = rs_explain(&env, "lu", c55);
    ASSERT_TRUE(r && strstr(r, "\"plan\":\"leaf\""), "age find uses the index");
    free(r);
    ASSERT_EQ_INT(rs_find_n(&env, "lu", c55), 1, "the new record is found through the age index");
    goto done;

out:
    /* Best effort: put the file back so teardown is clean. */
    rmdir(ip);
    rename(saved, ip);
done:
    if (env.daemon_pid > 0) test_env_stop(&env);
    else test_rm_rf(root);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-reindex-strict-durable", test_reindex_strict_durable_run)
TEST_REGISTER("test-reindex-index-conf-long-line", test_reindex_index_conf_long_line_run)
TEST_REGISTER("test-index-conf-loader-long-line", test_index_conf_loader_long_line_run)
TEST_REGISTER("test-index-conf-loader-255-eof", test_index_conf_loader_255_eof_run)
TEST_REGISTER("test-index-conf-loader-unreadable", test_index_conf_loader_unreadable_run)
