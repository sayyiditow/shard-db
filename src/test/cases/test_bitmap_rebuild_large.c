/* A bitmap rebuild must not need more bitmap-cache entries than the cache
 * has: it builds one temporary bitmap per split. The test cache holds 16
 * entries, the objects have 32 splits. No bulk insert runs under the small
 * cache (bulk windows hold cache entries while waiting for more). */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "test_client.h"
#include "bappend.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define BR_ROWS 600
#define BR_TAGS 8

typedef struct {
    TestEnv env;
    TestClient *tc;
    char root[256];
    int port;
} Br;

static char *br_q(Br *b, const char *req) {
    char *resp = NULL;
    if (!b->tc || tc_request(b->tc, req, &resp) != 0) { free(resp); return NULL; }
    return resp;
}

/* 1 when the request was answered without an error. */
static int br_ok(Br *b, const char *req) {
    char *r = br_q(b, req);
    int ok = r && !strstr(r, "\"error\"");
    if (!ok) fprintf(stderr, "# %.120s -> %.300s\n", req, r ? r : "(no reply)");
    free(r);
    return ok;
}

static int br_connect(Br *b) {
    TestClientCfg cfg = { .port = b->port, .io_timeout_ms = 60000 };
    b->tc = tc_connect(&cfg);
    return b->tc ? 0 : -1;
}

static void br_record(char *out, size_t cap, int i) {
    size_t off = 0;
    const char *flag = i % 3 ? "true" : "false";
    off = tappendf(out, cap, off,
             "{\"flag\":%s,\"tag\":\"t%d\",\"flag2\":%s,\"tag2\":\"t%d\"}",
             flag, i % BR_TAGS, flag, i % BR_TAGS);
}

static int br_insert(Br *b, int i) {
    char rec[160], req[320];
    br_record(rec, sizeof rec, i);
    snprintf(req, sizeof req,
             "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\","
             "\"key\":\"k%05d\",\"value\":%s}", i, rec);
    return br_ok(b, req);
}

static int br_seed(Br *b) {
    size_t cap = 256 * BR_ROWS, off = 0;
    char *req = malloc(cap);
    if (!req) return 0;
    off = tappendf(req, cap, off,
             "{\"mode\":\"bulk-insert\",\"dir\":\"hs\",\"object\":\"t\",\"records\":[");
    for (int i = 0; i < BR_ROWS; i++) {
        char rec[160];
        br_record(rec, sizeof rec, i);
        off = tappendf(req, cap, off, "%s{\"key\":\"k%05d\",\"value\":%s}",
                 i ? "," : "", i, rec);
    }
    off = tappendf(req, cap, off, "]}");
    int ok = br_ok(b, req);
    free(req);
    return ok;
}

static long br_count(Br *b, const char *field, const char *value) {
    char req[320];
    snprintf(req, sizeof req,
             "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
             "[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"%s\"}]}", field, value);
    char *r = br_q(b, req);
    long n = r && !strstr(r, "error") ? strtol(r, NULL, 10) : -1;
    free(r);
    return n;
}

/* Every bitmap count equals the scan count on the unindexed twin field. */
static int br_agrees(Br *b, long expect_rows) {
    long t = br_count(b, "flag", "true"), f = br_count(b, "flag", "false");
    int ok = t == br_count(b, "flag2", "true") &&
             f == br_count(b, "flag2", "false") && t + f == expect_rows;
    for (int i = 0; ok && i < BR_TAGS; i++) {
        char v[8];
        snprintf(v, sizeof v, "t%d", i);
        long a = br_count(b, "tag", v);
        ok = a >= 0 && a == br_count(b, "tag2", v);
    }
    return ok;
}

/* The log writer is asynchronous: wait up to 5 s for `pattern` to reach the
 * log files. */
static int br_logged(const Br *b, const char *pattern) {
    return tu_run_cmd("i=0; while [ $i -lt 50 ]; do grep -rhs '%s' "
                      "\"$(dirname '%s')/logs\" | grep -q . && exit 0; "
                      "sleep 0.1; i=$((i+1)); done; exit 1",
                      pattern, b->root) == 0;
}

/* Create and seed under the default cache, then restart with 16 entries. */
static int br_open(Br *b) {
    memset(b, 0, sizeof *b);
    if (test_env_start(&b->env) != 0) return 0;
    snprintf(b->root, sizeof b->root, "%s", b->env.db_root);
    b->port = b->env.port;
    if (br_connect(b) != 0) return 0;
    if (!br_ok(b, "{\"mode\":\"add-dir\",\"dir\":\"hs\"}") ||
        !br_ok(b, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\","
                  "\"splits\":32,\"max_key\":16,\"fields\":[\"flag:bool\","
                  "\"tag:varchar:8\",\"flag2:bool\",\"tag2:varchar:8\"],"
                  "\"indexes\":[\"flag:bitmap\",\"tag:bitmap\"]}") ||
        !br_seed(b))
        return 0;
    tc_close(b->tc);
    b->tc = NULL;
    test_env_stop_keep(&b->env);
    if (tu_run_cmd("echo BM_TEST_CACHE_CAP=16 >> \"$(dirname '%s')/db.env\"",
                   b->root) != 0)
        return 0;
    /* The cap is announced on the daemon's stderr, before the log files
       are the only sink: capture it across this one start. */
    char cap_log[600];
    snprintf(cap_log, sizeof cap_log, "%s/../cap.log", b->root);
    int saved = dup(2);
    int fd = open(cap_log, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (saved < 0 || fd < 0 || dup2(fd, 2) < 0) return 0;
    int started = test_env_start_at(&b->env, b->root, b->port) == 0;
    dup2(saved, 2);
    close(saved);
    close(fd);
    return started && br_connect(b) == 0 &&
           tu_run_cmd("grep -q 'BM_TEST_CACHE_CAP=16: effective cap=16' '%s'",
                      cap_log) == 0;
}

/* The restarted daemon's stderr went to cap.log: pass it on (sanitizer
 * reports included) before removing the tree. */
static void br_close(Br *b) {
    if (b->tc) tc_close(b->tc);
    b->tc = NULL;
    test_env_stop_keep(&b->env);
    if (!b->root[0]) return;
    tu_run_cmd("cat '%s/../cap.log' >&2 2>/dev/null", b->root);
    char base[300];
    snprintf(base, sizeof base, "%s", b->root);
    char *slash = strrchr(base, '/');
    if (slash) *slash = '\0';
    test_rm_rf(base);
}

static void br_case(const char *name, const char *req) {
    Br b;
    char msg[96];
    int opened = br_open(&b);
    snprintf(msg, sizeof msg, "%s: object with a 16-entry bitmap cache", name);
    ASSERT_TRUE(opened, msg);
    if (!opened) { br_close(&b); return; }
    long rows = BR_ROWS;
    int ok;
    if (!req) { /* upgrade start */
        tc_close(b.tc);
        b.tc = NULL;
        test_env_stop_keep(&b.env);
        ok = tu_run_cmd("echo 2026.12.2 > '%s/.version'", b.root) == 0 &&
             test_env_start_at(&b.env, b.root, b.port) == 0 &&
             br_connect(&b) == 0 && br_insert(&b, BR_ROWS);
        rows = BR_ROWS + 1;
    } else {
        ok = br_ok(&b, req);
        if (ok && strstr(req, "truncate")) {
            rows = 10;
            for (int i = 0; ok && i < rows; i++) ok = br_insert(&b, i);
        }
    }
    snprintf(msg, sizeof msg, "%s: succeeds", name);
    ASSERT_TRUE(ok, msg);
    if (ok) {
        snprintf(msg, sizeof msg, "%s: bitmap counts equal scan counts", name);
        ASSERT_TRUE(br_agrees(&b, rows), msg);
    }
    br_close(&b);
}

#define BR_REQ(mode, rest) \
    "{\"mode\":\"" mode "\",\"dir\":\"hs\",\"object\":\"t\"" rest "}"

static int test_bitmap_rebuild_small_cache(void) {
    br_case("reindex", BR_REQ("reindex", ""));
    br_case("add-index", BR_REQ("add-index",
            ",\"fields\":[\"flag:bitmap\",\"tag:bitmap\"],\"force\":true"));
    br_case("compact", BR_REQ("vacuum", ",\"compact\":true"));
    br_case("add-field", BR_REQ("add-field", ",\"fields\":[\"x:int\"]"));
    br_case("reshard", BR_REQ("vacuum", ",\"splits\":64"));
    br_case("truncate", BR_REQ("truncate", ""));
    br_case("upgrade start", NULL);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bitmap-rebuild-small-cache", test_bitmap_rebuild_small_cache)

static int test_bitmap_rebuild_open_error(void) {
    Br b;
    int opened = br_open(&b);
    ASSERT_TRUE(opened, "object with a 16-entry bitmap cache");
    if (!opened) { br_close(&b); return 1; }
    char *before = tu_capture_cmd("cat '%s'/hs/t/indexes/flag/*.bm "
                                  "'%s'/hs/t/indexes/tag/*.bm | cksum",
                                  b.root, b.root);
    ASSERT_EQ_INT(test_env_ctl_set_bm_falloc_sticky(&b.env, ENOSPC), 0, "arm bitmap");
    char *r = br_q(&b, BR_REQ("reindex", ""));
    ASSERT_TRUE(r && strstr(r, "\"error\""), "reindex reports an error");
    free(r);
    ASSERT_EQ_INT(test_env_ctl_set_bm_falloc_sticky(&b.env, 0), 0, "disarm bitmap");
    ASSERT_TRUE(br_logged(&b, "resolve_bitmaps.*No space left"),
                "the log names the real error");
    ASSERT_EQ_INT(tu_run_cmd("test -z \"$(find '%s/hs/t/indexes' -name '.rebuild-*')\"",
                             b.root), 0, "no temporary left");
    char *after = tu_capture_cmd("cat '%s'/hs/t/indexes/flag/*.bm "
                                 "'%s'/hs/t/indexes/tag/*.bm | cksum",
                                 b.root, b.root);
    ASSERT_TRUE(before && after && strcmp(before, after) == 0,
                "live bitmaps untouched");
    free(before);
    free(after);
    ASSERT_TRUE(br_ok(&b, BR_REQ("reindex", "")), "reindex succeeds afterwards");
    ASSERT_TRUE(br_agrees(&b, BR_ROWS), "bitmap counts equal scan counts");
    br_close(&b);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bitmap-rebuild-open-error", test_bitmap_rebuild_open_error)
