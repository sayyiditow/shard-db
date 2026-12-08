/* src/test/cases/test_remove_field_typed_index.c
 *
 * Audit slice 5, T3: index.conf lines carry a type suffix (`tag:bitmap`,
 * `name:trigram`, `bitmap(N)`) and composites (`name+age`). remove-field and
 * rename-field matched lines by RAW token (`tag:bitmap` never equalled `tag`):
 *   - remove-field said `indexes_dropped:1` but left `tag:bitmap` in index.conf
 *     and `indexes/tag/` on disk; the object then refused add-field;
 *   - rename-field renamed the directory but kept the old line, so the renamed
 *     field lost its bitmap/trigram index.
 * remove-index <name> without a suffix could not remove `tag:bitmap` at all.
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
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char *rft_req(TestClient *tc, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *rft_req(TestClient *tc, const char *fmt, ...) {
    char q[4096];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); return NULL; }
    return r;
}
static int rft_has(const char *r, const char *n) { return r && strstr(r, n) != NULL; }

static char *rft_conf(const char *root, const char *obj) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/d/%s/indexes/index.conf", root, obj);
    FILE *f = fopen(p, "rb");
    char *b = calloc(1, 4096);
    if (!b) { if (f) fclose(f); return NULL; }
    if (f) { size_t n = fread(b, 1, 4095, f); b[n] = '\0'; fclose(f); }
    return b;
}
static int rft_dir(const char *root, const char *obj, const char *name) {
    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/d/%s/indexes/%s", root, obj, name);
    struct stat st;
    return stat(p, &st) == 0 && S_ISDIR(st.st_mode);
}
/* index.conf holds exactly this line (whole-line match). */
static int rft_line(const char *conf, const char *line) {
    size_t L = strlen(line);
    for (const char *p = conf; p && *p; ) {
        const char *e = strchr(p, '\n');
        size_t n = e ? (size_t)(e - p) : strlen(p);
        if (n == L && memcmp(p, line, L) == 0) return 1;
        p = e ? e + 1 : NULL;
    }
    return 0;
}
static int rft_count(TestClient *tc, const char *obj, const char *field, const char *val) {
    char *r = rft_req(tc, "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"%s\","
                          "\"criteria\":[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"%s\"}]}", obj, field, val);
    int n = r ? atoi(r) : -1;
    free(r);
    return n;
}
static void rft_mk(TestClient *tc, const char *obj, const char *fields, const char *indexes, int rows) {
    char *r = rft_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"%s\",\"splits\":8,\"max_key\":16,"
                          "\"fields\":%s,\"indexes\":%s}", obj, fields, indexes);
    ASSERT_TRUE(rft_has(r, "\"status\":\"created\""), "object created");
    free(r);
    for (int i = 0; i < rows; i++) {
        r = rft_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"%s\",\"key\":\"k%d\","
                        "\"value\":{\"name\":\"n%d\",\"age\":%d,\"tag\":\"t%d\",\"flag\":%s}}",
                    obj, i, i % 4, i, i % 3, (i & 1) ? "true" : "false");
        free(r);
    }
}

static int test_remove_field_typed_index(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r = rft_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"d\"}"); free(r);
    const char *root = env.db_root;
    const char *F = "[\"name:varchar:20\",\"age:int\",\"tag:varchar:8\",\"flag:bool\"]";

    /* ---- remove-field with typed + composite specs ---- */
    rft_mk(tc, "o", F, "[\"name\",\"age\",\"tag:bitmap\",\"name:trigram\",\"name+age\"]", 20);
    ASSERT_TRUE(rft_dir(root, "o", "tag"), "tag index dir exists before");
    r = rft_req(tc, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"tag\"]}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"removed\"") && rft_has(r, "\"indexes_dropped\":1"), "remove-field tag");
    free(r);
    char *conf = rft_conf(root, "o");
    ASSERT_TRUE(conf && !strstr(conf, "tag"), "index.conf no longer names tag (typed spec removed)");
    ASSERT_TRUE(!rft_dir(root, "o", "tag"), "indexes/tag/ removed from disk");
    free(conf);
    r = rft_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"extra:int\"]}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"rebuilt\""), "add-field works after removing a typed-indexed field");
    free(r);
    r = rft_req(tc, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"o\",\"fields\":[\"name\"]}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-field name (plain + trigram + composite)");
    free(r);
    conf = rft_conf(root, "o");
    ASSERT_TRUE(conf && !strstr(conf, "name") && rft_line(conf, "age"), "name lines gone, age kept");
    ASSERT_TRUE(!rft_dir(root, "o", "name") && !rft_dir(root, "o", "name+age"), "name and name+age dirs removed");
    free(conf);

    /* ---- rename-field keeps typed and composite specs ---- */
    rft_mk(tc, "q", F, "[\"name\",\"age\",\"tag:bitmap\",\"name:trigram\",\"name+age\"]", 20);
    r = rft_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"q\",\"old\":\"tag\",\"new\":\"label\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"renamed\""), "rename tag -> label");
    free(r);
    r = rft_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"q\",\"old\":\"name\",\"new\":\"title\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"renamed\""), "rename name -> title");
    free(r);
    conf = rft_conf(root, "q");
    ASSERT_TRUE(conf && rft_line(conf, "label:bitmap"), "label:bitmap line");
    ASSERT_TRUE(conf && rft_line(conf, "title") && rft_line(conf, "title:trigram") && rft_line(conf, "title+age"),
                "title, title:trigram, title+age lines");
    ASSERT_TRUE(conf && !strstr(conf, "tag") && !strstr(conf, "name"), "no old-name line survives");
    free(conf);
    ASSERT_TRUE(rft_dir(root, "q", "label") && rft_dir(root, "q", "title") && rft_dir(root, "q", "title+age"),
                "renamed index directories exist");
    ASSERT_TRUE(!rft_dir(root, "q", "tag") && !rft_dir(root, "q", "name") && !rft_dir(root, "q", "name+age"),
                "old index directories are gone");
    ASSERT_EQ_INT(rft_count(tc, "q", "title", "n1"), 5, "indexed count through the new name");
    ASSERT_EQ_INT(rft_count(tc, "q", "label", "t1"), 7, "bitmap count through the new name");
    r = rft_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"q\",\"fields\":[\"extra:int\"]}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"rebuilt\""), "add-field works after renaming typed-indexed fields");
    free(r);
    ASSERT_EQ_INT(rft_count(tc, "q", "label", "t1"), 7, "bitmap count survives the add-field rebuild");

    /* rename on an indexed object with NO data (index dirs never created) */
    rft_mk(tc, "e", F, "[\"name\",\"tag:bitmap\"]", 0);
    r = rft_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"e\",\"old\":\"name\",\"new\":\"nm\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"renamed\""), "rename on an object with no data");
    free(r);
    conf = rft_conf(root, "e");
    ASSERT_TRUE(conf && rft_line(conf, "nm") && rft_line(conf, "tag:bitmap"), "empty object keeps its specs, renamed");
    free(conf);

    /* ---- remove-index name resolution ---- */
    rft_mk(tc, "r", F, "[\"tag:bitmap\",\"name\",\"name:trigram\",\"age:btree\"]", 8);
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"r\",\"field\":\"tag\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-index tag removes the single tag:bitmap line");
    free(r);
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"r\",\"field\":\"name\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-index name removes the exact line");
    free(r);
    conf = rft_conf(root, "r");
    ASSERT_TRUE(conf && rft_line(conf, "name:trigram") && !rft_line(conf, "name") && !strstr(conf, "tag"),
                "name:trigram kept, name and tag removed");
    free(conf);
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"r\",\"field\":\"age:bitmap\"}");
    ASSERT_TRUE(rft_has(r, "not_indexed"), "a request with a suffix matches exactly only (age:bitmap vs age:btree)");
    free(r);

    rft_mk(tc, "s", F, "[\"name:bitmap\",\"name:trigram\",\"age\"]", 8);
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"s\",\"field\":\"name\"}");
    ASSERT_TRUE(rft_has(r, "\"error\"") && rft_has(r, "ambiguous") &&
                rft_has(r, "name:bitmap") && rft_has(r, "name:trigram"),
                "two typed lines and no exact one: refused, both listed");
    free(r);
    char *before = rft_conf(root, "s");
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"s\",\"fields\":[\"age\",\"name\"]}");
    ASSERT_TRUE(rft_has(r, "\"error\"") && rft_has(r, "ambiguous"), "batch with one ambiguous item refused");
    free(r);
    char *after = rft_conf(root, "s");
    ASSERT_TRUE(before && after && strcmp(before, after) == 0, "refused batch changed nothing");
    free(before); free(after);

    /* a bool field indexed bare is stored as flag:bitmap by create-object:
       remove-index flag leaves no files */
    rft_mk(tc, "b", F, "[\"flag\",\"age\"]", 8);
    r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"b\",\"field\":\"flag\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-index flag");
    free(r);
    ASSERT_TRUE(!rft_dir(root, "b", "flag"), "no flag directory (bitmap files) left behind");

    /* ---- purge-on-revive (D4): a stale spec and a stale directory (with the
       `.spill_<n>/` subdirectory a crashed build leaves) naming a NEW field
       name are removed before the name becomes live ---- */
    rft_mk(tc, "pr", F, "[\"name\",\"age\"]", 8);
    {
        char p[PATH_MAX];
        snprintf(p, sizeof(p), "%s/d/pr/indexes/index.conf", root);
        FILE *cf = fopen(p, "a");
        ASSERT_NOT_NULL(cf, "open index.conf");
        if (cf) { fputs("fresh:bitmap\nage+fresh\n", cf); fclose(cf); }
        {
            const char *dirs[] = {"fresh", "fresh/.spill_0", "age+fresh"};
            int okp = 1;
            for (int k = 0; k < 3; k++) {
                snprintf(p, sizeof(p), "%s/d/pr/indexes/%s", root, dirs[k]);
                if (mkdir(p, 0755) != 0 && errno != EEXIST) okp = 0;
            }
            const char *files[] = {"fresh/.spill_0/w0_s0.bin", "fresh/000.idx"};
            for (int k = 0; k < 2; k++) {
                snprintf(p, sizeof(p), "%s/d/pr/indexes/%s", root, files[k]);
                FILE *xf = fopen(p, "w");
                if (!xf) { okp = 0; continue; }
                fputs("x\n", xf); fclose(xf);
            }
            ASSERT_TRUE(okp, "plant stale index entries");
        }
    }
    r = rft_req(tc, "{\"mode\":\"add-field\",\"dir\":\"d\",\"object\":\"pr\",\"fields\":[\"fresh:varchar:8\"]}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"rebuilt\""), "add-field of a name with stale index entries");
    free(r);
    conf = rft_conf(root, "pr");
    ASSERT_TRUE(conf && !strstr(conf, "fresh") && rft_line(conf, "name") && rft_line(conf, "age"),
                "stale specs gone, live specs kept");
    free(conf);
    ASSERT_TRUE(!rft_dir(root, "pr", "fresh") && !rft_dir(root, "pr", "age+fresh"),
                "stale directories (incl. .spill_0) removed");
    r = rft_req(tc, "{\"mode\":\"add-index\",\"dir\":\"d\",\"object\":\"pr\",\"field\":\"fresh\"}");
    ASSERT_TRUE(rft_has(r, "\"status\":\"indexed\""), "add-index on the revived name");
    free(r);

    /* ---- blind-review blocker 2: `flag:btree` is stored as the bare line
       `flag` and maintained as a btree; `flag:bitmap` is a separate bitmap.
       remove-index flag / remove-field flag must unlink each by ITS type and
       never take the live bitmap's files with the btree ---- */
    {
        const char *FB = "[\"flag:bool\",\"n:int\"]";
        r = rft_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"fb\",\"splits\":8,\"max_key\":16,"
                        "\"fields\":%s,\"indexes\":[\"flag:btree\",\"flag:bitmap\"]}", FB);
        ASSERT_TRUE(rft_has(r, "\"status\":\"created\""), "bool field with btree + bitmap indexes");
        free(r);
        for (int i = 0; i < 6; i++) {
            r = rft_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"fb\",\"key\":\"k%d\","
                            "\"value\":{\"flag\":%s,\"n\":%d}}", i, (i & 1) ? "true" : "false", i);
            free(r);
        }
        conf = rft_conf(root, "fb");
        ASSERT_TRUE(conf && rft_line(conf, "flag") && rft_line(conf, "flag:bitmap"), "index.conf: flag + flag:bitmap");
        free(conf);
        r = rft_req(tc, "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"fb\",\"criteria\":[{\"field\":\"flag\",\"op\":\"eq\",\"value\":true}]}");
        ASSERT_TRUE(r && atoi(r) == 3, "count flag=true before");
        free(r);
        r = rft_req(tc, "{\"mode\":\"remove-index\",\"dir\":\"d\",\"object\":\"fb\",\"field\":\"flag\"}");
        ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-index flag (the btree line)");
        free(r);
        conf = rft_conf(root, "fb");
        ASSERT_TRUE(conf && !rft_line(conf, "flag") && rft_line(conf, "flag:bitmap"), "only the bare line removed");
        free(conf);
        r = rft_req(tc, "{\"mode\":\"count\",\"dir\":\"d\",\"object\":\"fb\",\"criteria\":[{\"field\":\"flag\",\"op\":\"eq\",\"value\":true}]}");
        ASSERT_TRUE(r && atoi(r) == 3, "live bitmap still answers after removing the btree");
        free(r);
        {
            char bm[PATH_MAX];
            snprintf(bm, sizeof(bm), "%s/d/fb/indexes/flag/000.bm", root);
            ASSERT_TRUE(access(bm, F_OK) == 0, "the live bitmap's .bm files survive removing the btree line");
        }
        r = rft_req(tc, "{\"mode\":\"remove-field\",\"dir\":\"d\",\"object\":\"fb\",\"fields\":[\"flag\"]}");
        ASSERT_TRUE(rft_has(r, "\"status\":\"removed\""), "remove-field flag");
        free(r);
        ASSERT_TRUE(!rft_dir(root, "fb", "flag"), "no flag directory (no .idx/.bm leftovers) after remove-field");
    }

    /* ---- blind-review blocker 1: a rename whose composite spec would exceed
       the 255-byte index.conf line limit is refused up front (it used to
       drop a part, collide with a live composite and delete its index) ---- */
    {
        char P[130], N[130], fields[512], idx[512];
        memset(P, 'p', 127); P[127] = '\0';
        memset(N, 'n', 127); N[127] = '\0';
        snprintf(fields, sizeof(fields), "[\"%s:int\",\"a:int\",\"q:int\"]", P);
        snprintf(idx, sizeof(idx), "[\"%s+a+q\",\"%s+q\"]", P, P);
        r = rft_req(tc, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"lc\",\"splits\":8,\"max_key\":16,"
                        "\"fields\":%s,\"indexes\":%s}", fields, idx);
        ASSERT_TRUE(rft_has(r, "\"status\":\"created\""), "object with two long composites");
        free(r);
        for (int i = 0; i < 6; i++) {
            r = rft_req(tc, "{\"mode\":\"insert\",\"dir\":\"d\",\"object\":\"lc\",\"key\":\"k%d\","
                            "\"value\":{\"%s\":1,\"a\":%d,\"q\":%d}}", i, P, 5 - i, i);
            free(r);
        }
        char *before = rft_conf(root, "lc");
        r = rft_req(tc, "{\"mode\":\"rename-field\",\"dir\":\"d\",\"object\":\"lc\",\"old\":\"a\",\"new\":\"%s\"}", N);
        ASSERT_TRUE(rft_has(r, "\"error\"") && !rft_has(r, "\"status\":\"renamed\""),
                    "rename that would overflow a composite spec is refused");
        free(r);
        char *after = rft_conf(root, "lc");
        ASSERT_TRUE(before && after && strcmp(before, after) == 0, "index.conf unchanged by the refusal");
        free(before); free(after);
        char pq[300];
        snprintf(pq, sizeof(pq), "%s+q", P);
        ASSERT_TRUE(rft_dir(root, "lc", pq), "the live P+q index directory still exists");
        r = rft_req(tc, "{\"mode\":\"describe-object\",\"dir\":\"d\",\"object\":\"lc\"}");
        ASSERT_TRUE(rft_has(r, "\"a\"") && !rft_has(r, N), "field a keeps its name");
        free(r);
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-remove-field-typed-index", test_remove_field_typed_index)
