/* src/test/cases/test_backup_restore_auto_key.c
 * B-1 (audit slice 4, T5): the backup manifest (object.json) records the
 * object's auto_key, and restore recreates a missing schema.conf line with
 * it, refuses a live object whose auto_key differs, and refuses a tampered
 * manifest auto_key before anything is staged (even with force). Also pins
 * create-object's unknown-auto_key reply: the echoed value is JSON-escaped
 * and cut at 64 bytes.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "../db/types.h"
#include <dirent.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static char *bk_req(TestClient *tc, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *bk_req(TestClient *tc, const char *fmt, ...) {
    char q[4096];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); return NULL; }
    return r;
}

/* Backup `obj`; copy the timestamp directory name into ts. */
static int bk_backup(TestClient *tc, const char *obj, char *ts, size_t cap) {
    char *resp = bk_req(tc, "{\"mode\":\"backup\",\"dir\":\"default\",\"object\":\"%s\"}", obj);
    int ok = 0;
    const char *p = resp ? strstr(resp, "\"path\":\"") : NULL;
    if (p) {
        p += 8;
        const char *q = strchr(p, '"');
        if (q) {
            const char *slash = p;
            for (const char *s = p; s < q; s++) if (*s == '/') slash = s + 1;
            snprintf(ts, cap, "%.*s", (int)(q - slash), slash);
            ok = 1;
        }
    }
    free(resp);
    return ok ? 0 : -1;
}

static char *bk_slurp(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) return NULL;
    char *buf = malloc(65536);
    if (!buf) { fclose(f); return NULL; }
    size_t n = fread(buf, 1, 65535, f);
    fclose(f);
    buf[n] = '\0';
    return buf;
}

static int bk_write(const char *path, const char *text) {
    FILE *f = fopen(path, "wb");
    if (!f) return -1;
    int ok = fputs(text, f) >= 0;
    if (fclose(f) != 0) ok = 0;
    return ok ? 0 : -1;
}

/* The object's schema.conf line (prefix "default:<obj>:"), or "" when absent. */
static void bk_schema_line(const char *db_root, const char *obj, char *out, size_t cap) {
    out[0] = '\0';
    char path[PATH_MAX], prefix[160];
    snprintf(path, sizeof(path), "%s/schema.conf", db_root);
    snprintf(prefix, sizeof(prefix), "default:%s:", obj);
    FILE *f = fopen(path, "r");
    if (!f) return;
    char line[1024];
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, prefix, strlen(prefix)) == 0) {
            line[strcspn(line, "\n")] = '\0';
            snprintf(out, cap, "%s", line);
            break;
        }
    }
    fclose(f);
}

static int bk_drop_schema_line(const char *db_root, const char *obj) {
    return tu_run_cmd("sed -i.bak '/^default:%s:/d' %s/schema.conf && rm -f %s/schema.conf.bak",
                      obj, db_root, db_root);
}

/* Sorted, '|'-joined top-level entry names of a directory. */
static int bk_name_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}
static void bk_listing(const char *dir, char *out, size_t cap) {
    out[0] = '\0';
    DIR *d = opendir(dir);
    if (!d) return;
    char *names[256]; int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) && n < 256) {
        if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0) continue;
        names[n++] = strdup(e->d_name);
    }
    closedir(d);
    qsort(names, (size_t)n, sizeof(names[0]), bk_name_cmp);
    size_t used = 0;
    for (int i = 0; i < n; i++) {
        int w = snprintf(out + used, cap - used, "%s|", names[i] ? names[i] : "?");
        if (w > 0 && (size_t)w < cap - used) used += (size_t)w;
        free(names[i]);
    }
}

/* 1 when `s` holds a quoted 36-char dashed UUID. */
static int bk_has_dashed_uuid(const char *s) {
    for (const char *p = s ? strchr(s, '"') : NULL; p; p = strchr(p + 1, '"')) {
        const char *v = p + 1;
        int ok = 1;
        for (int i = 0; i < 36 && ok; i++) {
            char c = v[i];
            if (i == 8 || i == 13 || i == 18 || i == 23) ok = c == '-';
            else ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
        }
        if (ok && v[36] == '"') return 1;
    }
    return 0;
}

/* Decoded "error" member of a JSON reply (malloc'd), or NULL when the reply
   does not parse as a JSON object with a string error. */
static char *bk_error_text(const char *resp) {
    if (!resp) return NULL;
    size_t len = strlen(resp);
    while (len > 0 && (resp[len - 1] == '\n' || resp[len - 1] == '\0')) len--;
    JsonObj o;
    if (json_parse_object(resp, len, &o) < 0) return NULL;
    return json_obj_strdup_unescaped(&o, "error", NULL);
}

/* The manifest text without its auto_key member and closing brace: up to
   `,"auto_key"` when present (this binary writes it last), else up to the
   final '}' (a manifest without the key). Appending `,"auto_key":...}`
   then yields a manifest with exactly one auto_key member. */
static int bk_manifest_head(const char *man, char *head, size_t cap) {
    if (!man) return -1;
    const char *end = strstr(man, ",\"auto_key\"");
    if (!end) end = strrchr(man, '}');
    if (!end) return -1;
    snprintf(head, cap, "%.*s", (int)(end - man), man);
    return 0;
}

static int test_backup_restore_auto_key_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r;
    char line[1024], ts[128], path[PATH_MAX];

    free(bk_req(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"));

    /* ---- 1. uuid object: backup records auto_key, restore recreates it. */
    r = bk_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"aku\","
                   "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"],"
                   "\"auto_key\":\"uuid\"}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create uuid object");
    free(r);
    for (int i = 0; i < 3; i++) {
        r = bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"aku\","
                       "\"value\":{\"name\":\"n%d\"}}", i);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "auto-key insert");
        free(r);
    }
    ASSERT_EQ_INT(bk_backup(tc, "aku", ts, sizeof(ts)), 0, "backup uuid object");
    snprintf(path, sizeof(path), "%s/default/aku/backup/%s/object.json", env.db_root, ts);
    char *man = bk_slurp(path);
    ASSERT_TRUE(man && strstr(man, "\"auto_key\":\"uuid\""), "manifest records auto_key uuid");
    free(man);

    ASSERT_EQ_INT(bk_drop_schema_line(env.db_root, "aku"), 0, "remove aku schema.conf line");
    r = bk_req(tc, "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"aku\","
                   "\"from\":\"%s\",\"force\":true}", ts);
    ASSERT_CONTAINS(r, "\"status\":\"restored\"", "uuid restore succeeds");
    free(r);
    bk_schema_line(env.db_root, "aku", line, sizeof(line));
    ASSERT_TRUE(strstr(line, "auto_key=uuid") != NULL, "recreated line carries auto_key=uuid");
    ASSERT_TRUE(strstr(line, "auto_key=uuid:layout=packed") != NULL, "tail order auto_key then layout");
    r = bk_req(tc, "{\"mode\":\"keys\",\"dir\":\"default\",\"object\":\"aku\"}");
    ASSERT_TRUE(bk_has_dashed_uuid(r), "keys renders the restored uuid keys dashed");
    free(r);

    /* ---- 2. seq name with JSON-significant characters round-trips. */
    r = bk_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"aks\","
                   "\"splits\":8,\"max_key\":8,\"fields\":[\"name:varchar:16\"],"
                   "\"auto_key\":\"seq(a,b})\"}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create seq(a,b}) object");
    free(r);
    for (int i = 0; i < 2; i++) {
        r = bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"aks\","
                       "\"value\":{\"name\":\"s%d\"}}", i);
        ASSERT_TRUE(r && !strstr(r, "\"error\""), "seq auto-key insert");
        free(r);
    }
    ASSERT_EQ_INT(bk_backup(tc, "aks", ts, sizeof(ts)), 0, "backup seq object");
    ASSERT_EQ_INT(bk_drop_schema_line(env.db_root, "aks"), 0, "remove aks schema.conf line");
    r = bk_req(tc, "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"aks\","
                   "\"from\":\"%s\",\"force\":true}", ts);
    ASSERT_CONTAINS(r, "\"status\":\"restored\"", "seq restore succeeds");
    free(r);
    bk_schema_line(env.db_root, "aks", line, sizeof(line));
    ASSERT_TRUE(strstr(line, ":auto_key=seq(a,b}):layout=packed") != NULL,
                "recreated line carries auto_key=seq(a,b})");
    r = bk_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"aks\",\"key\":\"2\"}");
    ASSERT_CONTAINS(r, "s1", "seq key 2 resolves after restore");
    free(r);
    r = bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"aks\","
                   "\"value\":{\"name\":\"s2\"}}");
    ASSERT_TRUE(r && !strstr(r, "\"error\""), "seq insert after restore");
    free(r);
    r = bk_req(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"aks\",\"key\":\"3\"}");
    ASSERT_CONTAINS(r, "s2", "restored sequence continues at 3");
    free(r);

    /* ---- 3. live auto_key differs from the manifest: refused even with force. */
    r = bk_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"akm\","
                   "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"],"
                   "\"auto_key\":\"uuid\"}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create akm");
    free(r);
    free(bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"akm\",\"value\":{\"name\":\"m\"}}"));
    ASSERT_EQ_INT(bk_backup(tc, "akm", ts, sizeof(ts)), 0, "backup akm");
    snprintf(path, sizeof(path), "%s/default/akm/backup/%s/object.json", env.db_root, ts);
    man = bk_slurp(path);
    ASSERT_TRUE(man && strstr(man, ",\"auto_key\":\"uuid\"}"), "akm manifest ends with the uuid auto_key");
    {
        char head[2048], edited[4096];
        ASSERT_EQ_INT(bk_manifest_head(man, head, sizeof(head)), 0, "akm manifest head");
        snprintf(edited, sizeof(edited), "%s,\"auto_key\":\"seq(zz)\"}\n", head);
        ASSERT_EQ_INT(bk_write(path, edited), 0, "rewrite akm manifest to seq(zz)");
    }
    free(man);
    free(bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"akm\",\"value\":{\"name\":\"m2\"}}"));
    r = bk_req(tc, "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"akm\","
                   "\"from\":\"%s\",\"force\":true}", ts);
    ASSERT_CONTAINS(r, "schema mismatch: auto_key live=uuid backup=seq(zz); restore refused",
                    "differing live auto_key is refused with force");
    free(r);
    r = bk_req(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"akm\"}");
    ASSERT_TRUE(r && r[0] == '2', "akm unchanged (2 records)");
    free(r);

    /* ---- 4. tampered manifests are refused before anything is staged. */
    r = bk_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"akt\","
                   "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"],"
                   "\"auto_key\":\"uuid\"}");
    ASSERT_TRUE(r && strstr(r, "\"created\""), "create akt");
    free(r);
    free(bk_req(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"akt\",\"value\":{\"name\":\"t\"}}"));
    ASSERT_EQ_INT(bk_backup(tc, "akt", ts, sizeof(ts)), 0, "backup akt");
    snprintf(path, sizeof(path), "%s/default/akt/backup/%s/object.json", env.db_root, ts);
    char *orig = bk_slurp(path);
    ASSERT_TRUE(orig && strstr(orig, ",\"auto_key\":\"uuid\"}"), "akt manifest ends with the uuid auto_key");
    char ohead[2048];
    int have_head = bk_manifest_head(orig, ohead, sizeof(ohead)) == 0;
    ASSERT_TRUE(have_head, "akt manifest head");
    ASSERT_EQ_INT(bk_drop_schema_line(env.db_root, "akt"), 0, "remove akt schema.conf line");
    char objdir[PATH_MAX], before[8192], after[8192];
    snprintf(objdir, sizeof(objdir), "%s/default/akt", env.db_root);
    bk_listing(objdir, before, sizeof(before));

    char long_seq[200];
    memcpy(long_seq, "seq(", 4);
    memset(long_seq + 4, 'x', 156);
    long_seq[160] = ')';
    long_seq[161] = '\0';   /* 161 bytes */
    struct { const char *val; int max_key8; const char *why; } bad[] = {
        { "seq(a:b)", 0, "Invalid sequence name" },
        { "seq()",    0, "auto_key=seq" },
        { "bogus",    0, "Unknown auto_key mode 'bogus'" },
        { long_seq,   0, NULL },
        { "uuid",     1, "auto_key=uuid requires max_key>=16" },
        { "bo\\\"gus", 0, "Unknown auto_key mode 'bo\"gus'" },
    };
    for (size_t i = 0; have_head && i < sizeof(bad) / sizeof(bad[0]); i++) {
        char edited[4096], head[2048];
        snprintf(head, sizeof(head), "%s", ohead);
        if (bad[i].max_key8) {
            /* "max_key":16 -> "max_key":8 */
            char *mk = strstr(head, "\"max_key\":16");
            ASSERT_NOT_NULL(mk, "manifest has max_key 16");
            if (mk) {
                char tmp[2048];
                snprintf(tmp, sizeof(tmp), "%.*s\"max_key\":8%s", (int)(mk - head), head,
                         mk + strlen("\"max_key\":16"));
                snprintf(head, sizeof(head), "%s", tmp);
            }
        }
        snprintf(edited, sizeof(edited), "%s,\"auto_key\":\"%s\"}\n", head, bad[i].val);
        ASSERT_EQ_INT(bk_write(path, edited), 0, "write tampered manifest");
        r = bk_req(tc, "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"akt\","
                       "\"from\":\"%s\",\"force\":true}", ts);
        char label[128];
        snprintf(label, sizeof(label), "tampered auto_key #%zu refused", i);
        ASSERT_CONTAINS(r, "backup manifest has an invalid auto_key", label);
        ASSERT_TRUE(r && strstr(r, "restore refused"), "refusal names restore refused");
        char *err = bk_error_text(r);
        ASSERT_NOT_NULL(err, "refusal parses as JSON with an error string");
        if (bad[i].why) {
            snprintf(label, sizeof(label), "tampered auto_key #%zu reason", i);
            ASSERT_TRUE(err && strstr(err, bad[i].why), label);
        }
        free(err);
        free(r);
        bk_schema_line(env.db_root, "akt", line, sizeof(line));
        ASSERT_TRUE(line[0] == '\0', "schema.conf line still absent");
        bk_listing(objdir, after, sizeof(after));
        ASSERT_EQ_STR(after, before, "object directory unchanged");
    }
    free(orig);
    r = bk_req(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"akt\"}");
    ASSERT_TRUE(r && r[0] == '1', "akt data unchanged (1 record)");
    free(r);

    /* ---- 5. create-object unknown auto_key reply: escaped, cut at 64 bytes. */
    {
        char zs[201];
        memset(zs, 'z', 200);
        zs[200] = '\0';
        r = bk_req(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"akx\","
                       "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"],"
                       "\"auto_key\":\"%s\"}", zs);
        char *err = bk_error_text(r);
        ASSERT_NOT_NULL(err, "unknown auto_key reply parses as JSON");
        char want[160];
        snprintf(want, sizeof(want), "Unknown auto_key mode '%.64s...'", zs);
        ASSERT_TRUE(err && strstr(err, want) != NULL,
                    "200-byte unknown value is echoed as 64 bytes plus ...");
        free(err);
        free(r);
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-backup-restore-auto-key", test_backup_restore_auto_key_run)
