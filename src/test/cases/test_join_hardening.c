/* src/test/cases/test_join_hardening.c
 * Audit slice 12: find + join hardening (docs/plans/2026-12-18-audit-join-fixes.md).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include "query_internal.h"
#include "nql.h"
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <signal.h>
#include <stdatomic.h>
#include <time.h>
#include <unistd.h>

/* ── shared helpers ─────────────────────────────────────────────── */

static int jn_error_text(const char *resp, char *buf, size_t cap) {
    if (!resp || !buf || cap == 0) return -1;
    buf[0] = '\0';
    const char *p = json_skip(resp);
    if (*p != '{') return -1;
    const char *end = resp + strlen(resp);
    while (end > resp && (end[-1] == '\n' || end[-1] == '\r' ||
                          end[-1] == ' ' || end[-1] == '\t')) end--;
    if (end <= resp || end[-1] != '}') return -1;
    if (strstr(resp, "\"rows\"") || strstr(resp, "\"columns\"") ||
        strstr(resp, "\"records\"")) return -1;
    JsonObj o;
    if (json_parse_object(resp, strlen(resp), &o) < 1) return -1;
    const char *v; size_t vl;
    if (!json_obj_get(&o, "error", &v, &vl)) return -1;
    if (vl < 2 || v[0] != '"' || v[vl - 1] != '"') return -1;
    char *dec = NULL; size_t dl = 0;
    if (json_unescape_cstring(v + 1, vl - 2, &dec, &dl) != 0) {
        free(dec);
        return -1;
    }
    if (dl + 1 > cap) { free(dec); return -1; }
    memcpy(buf, dec, dl);
    buf[dl] = '\0';
    free(dec);
    return 0;
}

static void jn_expect_err_exact(TestClient *tc, const char *req,
                                const char *want, const char *desc) {
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0) resp = NULL;
    char got[2048];
    int ok = resp && jn_error_text(resp, got, sizeof(got)) == 0 &&
             strcmp(got, want) == 0;
    if (!ok) TAP_DIAG("#   got: %s\n#   raw: %s\n", got, resp ? resp : "(null)");
    ASSERT_TRUE(ok, desc);
    free(resp);
}

static int jn_req_ok(TestClient *tc, const char *req, char **out) {
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0) { *out = NULL; return 0; }
    char err[512];
    int is_err = jn_error_text(resp, err, sizeof(err)) == 0;
    if (is_err) {
        TAP_DIAG("#   unexpected error: %s\n", err);
        free(resp);
        *out = NULL;
        return 0;
    }
    *out = resp;
    return 1;
}

static void jn_send(TestClient *tc, const char *req) {
    char *resp = NULL;
    tc_request(tc, req, &resp);
    free(resp);
}

static int jn_start(TestEnv *env, TestClient **tc) {
    if (test_env_start(env) != 0) return -1;
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 30000 };
    *tc = tc_connect(&cfg);
    if (!*tc) { test_env_stop(env); return -1; }
    return 0;
}

static void jn_close(TestEnv *env, TestClient *tc) {
    if (tc) tc_close(tc);
    test_env_stop(env);
}

/* Standard driver d(a,b,ref) + remote r(a,b,v; indexes a and a+b). */
static int jn_setup_basic(TestClient *tc) {
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"d\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\",\"b:varchar:16\",\"ref:varchar:16\"]}",
        &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"r\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\",\"b:varchar:16\",\"v:varchar:16\"],"
        "\"indexes\":[\"a\",\"a+b\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"d\","
        "\"key\":\"d1\",\"value\":{\"a\":\"x\",\"b\":\"y\",\"ref\":\"rk1\"}}",
        &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"r\","
        "\"key\":\"rk1\",\"value\":{\"a\":\"x\",\"b\":\"y\",\"v\":\"val\"}}",
        &resp);
    free(resp); resp = NULL;
    return ok;
}

/* ── Task 1: strict grammar, cap, escaping, local/arity validation ── */

static int jn_grammar_json_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_setup_basic(tc), "setup driver/remote");

    const char *prefix =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"d\","
        "\"criteria\":[],\"join\":";
    char req[4096];

#define JN_GRAMMAR_CASE(join_json, want, desc) do { \
    snprintf(req, sizeof(req), "%s%s}", prefix, (join_json)); \
    jn_expect_err_exact(tc, req, (want), (desc)); \
} while (0)

    /* an empty value after "join": used to run as a plain find with no join */
    snprintf(req, sizeof(req), "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"d\",\"criteria\":[],\"join\":,\"limit\":5}");
    jn_expect_err_exact(tc, req, "invalid join", "empty join value rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\" \"local\":\"ref\",\"remote\":\"key\"}]",
        "invalid join entry", "missing comma between join members");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",,\"local\":\"ref\",\"remote\":\"key\"}]",
        "invalid join entry", "double comma between join members");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\"}]",
        "duplicate key in join entry", "duplicate join member");
    JN_GRAMMAR_CASE("[]", "join must be a non-empty array", "join:[] rejected");
    JN_GRAMMAR_CASE("{}", "join must be a non-empty array", "join:{} rejected");
    JN_GRAMMAR_CASE("null", "join must be a non-empty array", "join:null rejected");
    JN_GRAMMAR_CASE("\"\"", "join must be a non-empty array", "join:\"\" rejected");

    JN_GRAMMAR_CASE("[1]", "join entries must be objects", "join entry 1 rejected");
    JN_GRAMMAR_CASE("[null]", "join entries must be objects", "join entry null rejected");
    JN_GRAMMAR_CASE("[[]]", "join entries must be objects", "join entry [] rejected");

    JN_GRAMMAR_CASE("[{\"local\":\"ref\",\"remote\":\"key\"}]",
                    "join entry requires object, local, and remote", "missing object");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"remote\":\"key\"}]",
                    "join entry requires object, local, and remote", "missing local");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\"}]",
                    "join entry requires object, local, and remote", "missing remote");

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"\"}]",
                    "invalid join 'as'", "empty as rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"u,x\"}]",
                    "invalid join 'as' [u,x]", "as with comma rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"a.b\"}]",
                    "invalid join 'as' [a.b]", "as with dot rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"\xC3\xA9\"}]",
                    "invalid join 'as' [\xC3\xA9]", "as with non-ascii rejected");
    {
        char as65[66]; memset(as65, 'a', 65); as65[65] = 0;
        char jbuf[512];
        snprintf(jbuf, sizeof(jbuf),
                 "[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"%s\"}]", as65);
        char want[256]; snprintf(want, sizeof(want), "invalid join 'as' [%s]", as65);
        JN_GRAMMAR_CASE(jbuf, want, "65-char as rejected");
    }
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":[\"x\"]}]",
                    "invalid join 'as'", "as array rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":1}]",
                    "invalid join 'as'", "as number rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":null}]",
                    "invalid join 'as'", "as null rejected");

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"type\":\"LEFT\"}]",
                    "invalid join type", "type LEFT rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"type\":\"right\"}]",
                    "invalid join type", "type right rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"type\":\"\"}]",
                    "invalid join type", "type empty rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"type\":1}]",
                    "invalid join type", "type number rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"type\":null}]",
                    "invalid join type", "type null rejected");

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"typ\":\"left\"}]",
                    "unknown key in join entry", "unknown key typ rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"feilds\":[\"v\"]}]",
                    "unknown key in join entry", "unknown key feilds rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"join\":[]}]",
                    "unknown key in join entry", "nested join key rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"criteria\":[]}]",
                    "unknown key in join entry", "criteria key rejected");

    JN_GRAMMAR_CASE("[{\"object\":{\"x\":1},\"local\":\"ref\",\"remote\":\"key\"}]",
                    "invalid join object", "object object rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"../x\",\"local\":\"ref\",\"remote\":\"key\"}]",
                    "invalid join object [../x]", "object traversal rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"a/b\",\"local\":\"ref\",\"remote\":\"key\"}]",
                    "invalid join object [a/b]", "object slash rejected");

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":\"name\"}]",
                    "join fields must be an array", "fields string rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":5}]",
                    "join fields must be an array", "fields number rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[]}]",
                    "join fields must be a non-empty array", "fields empty rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[1,2]}]",
                    "join field must be a string", "fields numeric elems rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[\"a\",null]}]",
                    "join field must be a string", "fields null elem rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[\"v\",\"v\"]}]",
                    "duplicate join field [v]", "duplicate fields rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[\"key\",\"key\"]}]",
                    "duplicate join field [key]", "duplicate fields key rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":[\"i\\\"x\"]}]",
                    "join field [r.i\"x] not found", "fields quote unescaped and error escaped");

    /* trailing garbage (parser unit: wire span stops at ']') and unterminated array */
    {
        JoinSpec *joins = NULL; int n = 0; char jerr[256];
        const char *tg = "[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\"}] garbage";
        int trc = parse_joins_json(tg, &joins, &n, jerr, sizeof(jerr));
        ASSERT_TRUE(trc < 0 && strcmp(jerr, "trailing garbage after join array") == 0,
                    "trailing garbage rejected");
        free_joins(joins, n);
        snprintf(req, sizeof(req),
                 "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"d\",\"criteria\":[],"
                 "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\"}");
        jn_expect_err_exact(tc, req, "unterminated join array", "unterminated array rejected");
    }

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"nope\",\"remote\":\"key\"}]",
                    "join local field [nope] not found", "unknown local rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"key\",\"remote\":\"key\"}]",
                    "join local field [key] not found", "local key rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"a+nope\",\"remote\":\"a+b\"}]",
                    "join local field [nope] not found", "composite local part unknown rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"a+b\",\"remote\":\"a\"}]",
                    "join composite field arity mismatch", "composite local with single remote rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"a\",\"remote\":\"a+b\"}]",
                    "join composite field arity mismatch", "single local with composite remote rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"a+b\",\"remote\":\"key\"}]",
                    "composite local field cannot join remote 'key'", "composite local with key rejected");

    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"d\"}]",
                    "join 'as' [d] collides with driver object name", "as collision rejected");
    JN_GRAMMAR_CASE("[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"j\"},"
                    "{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"j\"}]",
                    "duplicate join 'as' [j]", "duplicate as rejected");

    /* cap: 17 rejected, 16 and 9 accepted */
    {
        char jbuf[8192]; size_t off = 0;
        jbuf[off++] = '[';
        for (int i = 0; i < 17; i++) {
            if (i) jbuf[off++] = ',';
            tu_appendf(jbuf, sizeof(jbuf), &off,
                "{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"j%d\",\"fields\":[\"v\"]}", i);
        }
        jbuf[off++] = ']'; jbuf[off] = 0;
        JN_GRAMMAR_CASE(jbuf, "too many joins (max 16)", "17 joins rejected");

        for (int n = 9; n <= 16; n += 7) {
            off = 0; jbuf[off++] = '[';
            for (int i = 0; i < n; i++) {
                if (i) jbuf[off++] = ',';
                tu_appendf(jbuf, sizeof(jbuf), &off,
                    "{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"j%d\",\"fields\":[\"v\"]}", i);
            }
            jbuf[off++] = ']'; jbuf[off] = 0;
            char rq[9000];
            snprintf(rq, sizeof(rq), "%s%s}", prefix, jbuf);
            char *resp = NULL;
            int ok = jn_req_ok(tc, rq, &resp);
            ASSERT_TRUE(ok, n == 9 ? "9 joins accepted" : "16 joins accepted");
            if (resp) {
                char col[64];
                for (int i = 0; i < n; i++) {
                    snprintf(col, sizeof(col), "\"j%d.v\"", i);
                    ASSERT_TRUE(strstr(resp, col) != NULL, "join column present");
                }
                ASSERT_TRUE(strstr(resp, "\"val\"") != NULL, "joined row value present");
            }
            free(resp); resp = NULL;
        }
    }

    /* 257 fields rejected */
    {
        char fbuf[8192]; size_t off = 0;
        fbuf[off++] = '[';
        for (int i = 0; i < 257; i++) {
            if (i) fbuf[off++] = ',';
            tu_appendf(fbuf, sizeof(fbuf), &off, "\"f%d\"", i);
        }
        fbuf[off++] = ']'; fbuf[off] = 0;
        char jbuf[8500];
        snprintf(jbuf, sizeof(jbuf),
            "[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"fields\":%s}]", fbuf);
        JN_GRAMMAR_CASE(jbuf, "too many fields", "257 fields rejected");
    }

    /* entry >= MAX_LINE rejected */
    {
        size_t cap = MAX_LINE + 1024;
        char *big = malloc(cap);
        ASSERT_NOT_NULL(big, "alloc big join request");
        if (big) {
            size_t off = 0;
            tu_appendf(big, cap, &off,
                "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"d\",\"criteria\":[],"
                "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\",\"pad\":\"");
            while (off < MAX_LINE + 100 && off + 4 < cap) big[off++] = 'A';
            tu_appendf(big, cap, &off, "\"}]}");
            jn_expect_err_exact(tc, big, "join entry too long", "oversize join entry rejected");
            free(big);
        }
    }

#undef JN_GRAMMAR_CASE

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_grammar_nql_run(void) {
    NqlCommand cmd;
    memset(&cmd, 0, sizeof(cmd));
    int r = nql_parse_command(
        "find default orders 'status = paid' --join j_cust cust_id=key as cust", &cmd);
    ASSERT_EQ_INT(r, 0, "NQL basic join parses");
    ASSERT_EQ_INT(cmd.njoins, 1, "NQL one join");
    if (cmd.njoins == 1) ASSERT_EQ_INT(cmd.joins[0].as_explicit, 1, "explicit as flagged");
    nql_free_command(&cmd);

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join j_cust cust_id=key", &cmd);
    ASSERT_EQ_INT(r, 0, "NQL implicit as parses");
    ASSERT_EQ_INT(cmd.njoins, 1, "NQL one join implicit");
    if (cmd.njoins == 1) {
        ASSERT_EQ_INT(cmd.joins[0].as_explicit, 0, "implicit as not explicit");
        ASSERT_EQ_STR(cmd.joins[0].as_name, "j_cust", "implicit as object name");
    }
    nql_free_command(&cmd);

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join j_cust cust_id=key fields key,name", &cmd);
    ASSERT_EQ_INT(r, 0, "NQL fields key parses");
    ASSERT_EQ_INT(cmd.njoins, 1, "NQL fields key nj");
    if (cmd.njoins == 1) {
        ASSERT_EQ_INT(cmd.joins[0].include_remote_key, 1, "NQL fields key maps to include_remote_key");
        ASSERT_EQ_INT(cmd.joins[0].proj_count, 1, "NQL fields key counts once");
        ASSERT_EQ_STR(cmd.joins[0].proj_fields[0], "name", "NQL fields after key");
    }
    nql_free_command(&cmd);

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join j_cust cust_id=key fields name,", &cmd);
    ASSERT_TRUE(r != 0, "NQL trailing comma in join fields rejected");
    ASSERT_CONTAINS(cmd.err, "invalid join field", "NQL trailing comma message");
    nql_free_command(&cmd);

    {
        char longq[1400];
        size_t ql = 0;
        longq[0] = '\0';
        tu_appendf(longq, sizeof longq, &ql, "find default orders --join j_cust cust_id=key fields ");
        for (int q = 0; q < 1100; q++) tu_appendf(longq, sizeof longq, &ql, "a");
        memset(&cmd, 0, sizeof(cmd));
        r = nql_parse_command(longq, &cmd);
        ASSERT_TRUE(r != 0, "NQL over-long join fields rejected");
        ASSERT_CONTAINS(cmd.err, "join fields too long", "NQL long fields message is not 'too many fields'");
        nql_free_command(&cmd);
    }

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join j_cust cust_id=key fields key,key", &cmd);
    ASSERT_TRUE(r < 0, "NQL duplicate key field rejected");
    ASSERT_CONTAINS(cmd.err, "duplicate join field [key]", "NQL duplicate key message");
    nql_free_command(&cmd);

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join j_cust cust_id=key as a.b", &cmd);
    ASSERT_TRUE(r < 0, "NQL invalid as rejected");
    ASSERT_CONTAINS(cmd.err, "invalid join 'as' [a.b]", "NQL invalid as message");
    nql_free_command(&cmd);

    memset(&cmd, 0, sizeof(cmd));
    r = nql_parse_command("find default orders --join ../x cust_id=key", &cmd);
    ASSERT_TRUE(r < 0, "NQL invalid object rejected");
    ASSERT_CONTAINS(cmd.err, "invalid join object [../x]", "NQL invalid object message");
    nql_free_command(&cmd);

    {
        char line[4096]; size_t off = (size_t)snprintf(line, sizeof(line),
            "find default orders 'status = paid'");
        for (int i = 0; i < 17; i++)
            tu_appendf(line, sizeof(line), &off,
                " --join j_cust cust_id=key as j%d", i);
        memset(&cmd, 0, sizeof(cmd));
        r = nql_parse_command(line, &cmd);
        ASSERT_TRUE(r < 0, "NQL 17 joins rejected");
        ASSERT_CONTAINS(cmd.err, "too many joins (max 16)", "NQL cap message");
        nql_free_command(&cmd);
    }

    {
        char longname[320]; memset(longname, 'o', 300); longname[300] = 0;
        char line[1024];
        snprintf(line, sizeof(line), "find default orders --join %s cust_id=key", longname);
        memset(&cmd, 0, sizeof(cmd));
        r = nql_parse_command(line, &cmd);
        ASSERT_TRUE(r < 0, "NQL overlong object rejected");
        ASSERT_CONTAINS(cmd.err, "join token too long", "NQL overlong token message");
        nql_free_command(&cmd);
    }

    {
        char fields[4096]; size_t off = 0;
        for (int i = 0; i < 300; i++)
            tu_appendf(fields, sizeof(fields), &off, "%sf%d", i ? "," : "", i);
        char line[8192];
        snprintf(line, sizeof(line), "find default orders --join j_cust cust_id=key fields %s", fields);
        memset(&cmd, 0, sizeof(cmd));
        r = nql_parse_command(line, &cmd);
        ASSERT_TRUE(r < 0, "NQL 300 fields rejected (over the 1023-byte list cap)");
        ASSERT_CONTAINS(cmd.err, "join fields too long", "NQL 300 long names hit the 1023-byte cap first");
        nql_free_command(&cmd);
    }
    {
        /* 257 distinct two-letter names are ~770 bytes: under the byte cap, over the count cap. */
        char fields[1024]; size_t off = 0;
        for (int i = 0; i < 257; i++)
            tu_appendf(fields, sizeof(fields), &off, "%s%c%c", i ? "," : "", 'a' + i / 26, 'a' + i % 26);
        char line[2048];
        snprintf(line, sizeof(line), "find default orders --join j_cust cust_id=key fields %s", fields);
        memset(&cmd, 0, sizeof(cmd));
        r = nql_parse_command(line, &cmd);
        ASSERT_TRUE(r < 0, "NQL 257 short fields rejected");
        ASSERT_CONTAINS(cmd.err, "too many fields", "NQL count cap message");
        nql_free_command(&cmd);
    }

    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_grammar_alloc_run(void) {
    JoinSpec *joins = (JoinSpec *)0x1;
    int n = 99;
    char err[256] = "x";
    const char *valid = "[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\"}]";
    join_test_set_fail_alloc(1);
    int rc = parse_joins_json(valid, &joins, &n, err, sizeof(err));
    join_test_set_fail_alloc(0);
    ASSERT_TRUE(rc < 0, "parse_joins_json calloc failure returns -1");
    ASSERT_TRUE(joins == NULL, "parse_joins_json calloc failure leaves out NULL");
    ASSERT_EQ_INT(n, 0, "parse_joins_json calloc failure leaves count 0");
    ASSERT_TRUE(err[0] != '\0', "parse_joins_json calloc failure sets error");

    joins = NULL; n = 0; err[0] = 0;
    rc = parse_joins_json(valid, &joins, &n, err, sizeof(err));
    ASSERT_EQ_INT(rc, 0, "parse_joins_json success after reset");
    ASSERT_EQ_INT(n, 1, "parse_joins_json count 1");
    ASSERT_NOT_NULL(joins, "parse_joins_json out non-null");
    free_joins(joins, n);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* join_errf must never write past its buffer, including when the escaped
   message exactly fills it (json_escape_into does not reserve a NUL). */
static int jn_grammar_errbound_run(void) {
    for (int quotes = 200; quotes <= 255; quotes++) {
        char *heap = malloc(512 + 16);
        ASSERT_NOT_NULL(heap, "alloc");
        if (!heap) return 1;
        memset(heap, 'x', 512);
        memset(heap + 512, 'Z', 16);
        char as[600], json[1400];
        size_t o = 0;
        for (int i = 0; i < quotes; i++) tu_appendf(as, sizeof(as), &o, "\\\"");
        for (int i = quotes; i < 255; i++) as[o++] = 'a';
        as[o] = '\0';
        snprintf(json, sizeof(json),
                 "[{\"object\":\"r\",\"local\":\"x\",\"remote\":\"key\",\"as\":\"%s\"}]", as);
        JoinSpec *joins = NULL; int n = 0;
        int rc = parse_joins_json(json, &joins, &n, heap, 512);
        free_joins(joins, n);
        int intact = 1;
        for (size_t i = 0; i < 16; i++) if (heap[512 + i] != 'Z') intact = 0;
        int term = memchr(heap, '\0', 512) != NULL;
        free(heap);
        ASSERT_TRUE(rc < 0, "oversized as rejected");
        ASSERT_TRUE(intact, "error buffer canary intact");
        ASSERT_TRUE(term, "error buffer NUL-terminated");
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 2: remote key column and fields:["key"] ──────────────── */

static int jn_setup_key_fixture(TestClient *tc) {
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"o\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:40\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"r\","
        "\"splits\":8,\"max_key\":40,"
        "\"fields\":[\"v:varchar:32\",\"k:varchar:40\"],\"indexes\":[\"k\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"r\","
        "\"key\":\"r1\",\"value\":{\"v\":\"alpha\",\"k\":\"r1\"}}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"o\","
        "\"key\":\"d1\",\"value\":{\"ref\":\"r1\"}}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"o\","
        "\"key\":\"d2\",\"value\":{\"ref\":\"missing\"}}", &resp);
    free(resp); resp = NULL;
    return ok;
}

static int jn_key_basic_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_setup_key_fixture(tc), "setup key fixture");

    char *resp = NULL;
    const char *req1 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"key\",\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req1, &resp), "key join fields key,v ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"j.key\",\"j.v\"", "key first among join columns");
        ASSERT_CONTAINS(resp, "[\"d1\",\"r1\",\"r1\",\"alpha\"]", "key join renders remote key");
    }
    free(resp); resp = NULL;

    const char *req2 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"fields\":[\"key\",\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req2, &resp), "indexed join fields key,v ok");
    if (resp) ASSERT_CONTAINS(resp, "[\"d1\",\"r1\",\"r1\",\"alpha\"]",
                              "indexed join renders remote key");
    free(resp); resp = NULL;

    const char *req3 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"key\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req3, &resp), "fields key alone ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"o.key\",\"o.ref\",\"j.key\"]", "key alone column list");
        ASSERT_TRUE(strstr(resp, "\"j.v\"") == NULL, "fields key alone excludes other fields");
        ASSERT_CONTAINS(resp, "[\"d1\",\"r1\",\"r1\"]", "fields key alone row");
    }
    free(resp); resp = NULL;

    const char *req4 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"type\":\"left\",\"fields\":[\"key\",\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req4, &resp), "left join key,v ok");
    if (resp) ASSERT_CONTAINS(resp, "[\"d2\",\"missing\",null,null]",
                              "left join miss renders null key");
    free(resp); resp = NULL;

    const char *req5 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
        "\"format\":\"csv\","
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"key\",\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req5, &resp), "csv key join ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "o.key,o.ref,j.key,j.v\n", "csv header key first");
        ASSERT_CONTAINS(resp, "d1,r1,r1,alpha\n", "csv key cell rendered");
    }
    free(resp); resp = NULL;

    const char *req6 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"format\":\"csv\","
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"type\":\"left\",\"fields\":[\"key\",\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req6, &resp), "csv left key join ok");
    if (resp) ASSERT_CONTAINS(resp, "d2,missing,,\n", "csv left miss empty key cell");
    free(resp); resp = NULL;

    const char *req7 =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
        "\"join\":[{\"object\":\"r\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"v\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req7, &resp), "fields without key ok");
    if (resp) {
        ASSERT_TRUE(strstr(resp, "\"j.key\"") == NULL, "fields without key no key column");
        ASSERT_CONTAINS(resp, "[\"d1\",\"r1\",\"alpha\"]", "fields without key row unchanged");
    }
    free(resp); resp = NULL;

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static char *jn_extract_key(const char *resp) {
    const char *p = resp ? strstr(resp, "\"key\":\"") : NULL;
    if (!p) return NULL;
    p += 7;
    const char *e = strchr(p, '"');
    if (!e) return NULL;
    size_t n = (size_t)(e - p);
    char *out = malloc(n + 1);
    if (!out) return NULL;
    memcpy(out, p, n);
    out[n] = 0;
    return out;
}

static int jn_key_auto_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"du\","
        "\"splits\":8,\"max_key\":64,\"fields\":[\"ref:varchar:64\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ru\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:32\"],\"auto_key\":\"uuid\"}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ds\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rs\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"v:varchar:16\"],\"auto_key\":\"seq(s1)\"}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup auto key objects");

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ru\","
        "\"value\":{\"v\":\"uval\"}}", &resp), "insert uuid remote");
    char *ukey = jn_extract_key(resp);
    free(resp); resp = NULL;
    ASSERT_NOT_NULL(ukey, "extract uuid key");
    ASSERT_TRUE(ukey && strlen(ukey) == 36, "uuid key 36 chars");

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rs\","
        "\"value\":{\"v\":\"sval\"}}", &resp), "insert seq remote");
    char *skey = jn_extract_key(resp);
    free(resp); resp = NULL;
    ASSERT_NOT_NULL(skey, "extract seq key");

    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"du\","
        "\"key\":\"u1\",\"value\":{\"ref\":\"%s\"}}", ukey ? ukey : "");
    ASSERT_TRUE(jn_req_ok(tc, req, &resp), "insert uuid driver row");
    free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"du\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"%s\"}],"
        "\"join\":[{\"object\":\"ru\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"key\",\"v\"]}]}", ukey ? ukey : "");
    ASSERT_TRUE(jn_req_ok(tc, req, &resp), "uuid key join ok");
    if (resp) {
        snprintf(req, sizeof(req), "[\"u1\",\"%s\",\"%s\",\"uval\"]", ukey, ukey);
        ASSERT_CONTAINS(resp, req, "uuid remote key rendered dashed");
    }
    free(resp); resp = NULL;

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ds\","
        "\"key\":\"s1\",\"value\":{\"ref\":\"1\"}}", &resp), "insert seq driver row");
    free(resp); resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ds\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"1\"}],"
        "\"join\":[{\"object\":\"rs\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"key\",\"v\"]}]}", &resp), "seq key join ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "[\"s1\",\"1\",\"1\",\"sval\"]", "seq remote key rendered decimal");
    }
    free(resp); resp = NULL;

    free(ukey); free(skey);
    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_key_escape_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"de\","
        "\"splits\":8,\"max_key\":64,\"fields\":[\"ref:varchar:64\"]}", &resp);
    free(resp); resp = NULL;
    /* remote object name contains a comma: default as copies it, so the CSV
       header must RFC-4180 quote the column name. */
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"r,x\","
        "\"splits\":8,\"max_key\":64,\"fields\":[\"v:varchar:32\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup escaping fixture");

    for (int i = 0; i < 4; i++) {
        char req[1024];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"r,x\","
            "\"key\":\"%s\",\"value\":{\"v\":\"v%d\"}}",
            i == 0 ? "a,b" : i == 1 ? "q\\\"x" : i == 2 ? "b\\\\s" : "\\u00e9u", i);
        ASSERT_TRUE(jn_req_ok(tc, req, &resp), "insert escaped remote key");
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"de\","
            "\"key\":\"k%d\",\"value\":{\"ref\":\"%s\"}}", i,
            i == 0 ? "a,b" : i == 1 ? "q\\\"x" : i == 2 ? "b\\\\s" : "\xC3\xA9u");
        ASSERT_TRUE(jn_req_ok(tc, req, &resp), "insert escaped driver row");
        free(resp); resp = NULL;
    }

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"de\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"q\\\"x\"}],"
        "\"join\":[{\"object\":\"r,x\",\"local\":\"ref\",\"remote\":\"key\","
        "\"fields\":[\"key\",\"v\"]}]}", &resp), "quote key JSON join ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"r,x.key\",\"r,x.v\"",
                        "JSON column header escapes quote/comma");
        ASSERT_CONTAINS(resp, "[\"k1\",\"q\\\"x\",\"q\\\"x\",\"v1\"]",
                        "JSON key renders escaped quote");
    }
    free(resp); resp = NULL;

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"de\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"q\\\"x\"}],"
        "\"format\":\"csv\","
        "\"join\":[{\"object\":\"r,x\",\"local\":\"ref\",\"remote\":\"key\","
        "\"fields\":[\"key\",\"v\"]}]}", &resp), "quote key CSV join ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"r,x.key\",\"r,x.v\"",
                        "CSV header RFC4180 quotes comma");
        ASSERT_CONTAINS(resp, "\"q\"\"x\"", "CSV key cell RFC4180 quoted");
    }
    free(resp); resp = NULL;

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"de\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"a,b\"}],"
        "\"format\":\"csv\","
        "\"join\":[{\"object\":\"r,x\",\"local\":\"ref\",\"remote\":\"key\","
        "\"fields\":[\"key\"]}]}", &resp), "comma key CSV join ok");
    if (resp) ASSERT_CONTAINS(resp, "\"a,b\"", "CSV comma key cell quoted");
    free(resp); resp = NULL;

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 3: deterministic indexed-field match (smallest hash16) ─── */

static int jn_hash_cmp(const uint8_t a[16], const uint8_t b[16]) {
    return memcmp(a, b, 16);
}

static int jn_pick_deterministic_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"dp\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"],"
        "\"indexes\":[\"ref\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rp\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"k:varchar:16\",\"v:varchar:32\"],\"indexes\":[\"k\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup pick objects");

    /* Compute a deterministic key set: global minimum hash among matching keys
       lives in idx shard 1 while shard 0 also has matches. */
    char sel[10][16];
    int nsel = 0;
    char k1[16] = {0};
    uint8_t h1[16] = {0};
    int found_k1 = 0;
    char cand[4000][16];
    uint8_t candh[4000][16];
    int ncand = 0;
    for (int i = 0; i < 4000; i++) {
        char key[16];
        snprintf(key, sizeof(key), "pk%03d", i);
        uint8_t h[16];
        compute_hash_raw(key, strlen(key), h);
        memcpy(cand[ncand], key, strlen(key) + 1);
        memcpy(candh[ncand], h, 16);
        ncand++;
    }
    for (int i = 0; i < ncand; i++) {
        if (idx_shard_for_hash(candh[i], 8) != 1) continue;
        if (!found_k1 || jn_hash_cmp(candh[i], h1) < 0) {
            memcpy(h1, candh[i], 16);
            memcpy(k1, cand[i], strlen(cand[i]) + 1);
            found_k1 = 1;
        }
    }
    if (found_k1) {
        memcpy(sel[nsel++], k1, strlen(k1) + 1);
        for (int i = 0; i < ncand && nsel < 10; i++) {
            if (idx_shard_for_hash(candh[i], 8) != 0) continue;
            if (jn_hash_cmp(candh[i], h1) <= 0) continue;
            memcpy(sel[nsel++], cand[i], strlen(cand[i]) + 1);
        }
    }
    ASSERT_TRUE(found_k1 && nsel == 10, "constructed shard1-min key set");

    for (int i = 0; i < nsel; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rp\","
            "\"key\":\"%s\",\"value\":{\"k\":\"shared\",\"v\":\"%s\"}}", sel[i], sel[i]);
        if (!jn_req_ok(tc, req, &resp)) {
            ASSERT_TRUE(0, "insert remote pick row");
            free(resp); resp = NULL;
            break;
        }
        free(resp); resp = NULL;
    }
    ok = jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"dp\","
        "\"key\":\"d1\",\"value\":{\"ref\":\"shared\"}}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "insert driver pick row");

    char wantrow[256];
    snprintf(wantrow, sizeof(wantrow), "[\"d1\",\"shared\",\"%s\"]", k1);

    const char *scan_req =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"dp\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"rp\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"fields\":[\"v\"]}]}";
    int scan_fail = 0;
    for (int i = 0; i < 5; i++) {
        if (!jn_req_ok(tc, scan_req, &resp)) { scan_fail++; free(resp); resp = NULL; continue; }
        if (!strstr(resp, wantrow)) scan_fail++;
        free(resp); resp = NULL;
    }
    ASSERT_EQ_INT(scan_fail, 0, "scan-path indexed join picks global smallest hash");

    const char *idx_req =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"dp\","
        "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"shared\"}],"
        "\"join\":[{\"object\":\"rp\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"fields\":[\"v\"]}]}";
    int idx_fail = 0;
    for (int i = 0; i < 20; i++) {
        if (!jn_req_ok(tc, idx_req, &resp)) { idx_fail++; free(resp); resp = NULL; continue; }
        if (!strstr(resp, wantrow)) idx_fail++;
        free(resp); resp = NULL;
    }
    ASSERT_EQ_INT(idx_fail, 0, "request-path indexed join picks global smallest hash (20 runs)");

    ok = jn_req_ok(tc,
        "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"rp\",\"splits\":16}",
        &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "reshard remote splits=16");
    ASSERT_TRUE(jn_req_ok(tc, scan_req, &resp), "join after reshard ok");
    if (resp) ASSERT_CONTAINS(resp, wantrow, "join after reshard still picks smallest hash");
    free(resp); resp = NULL;

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 4: no offset+limit pushdown below a post-filter ──────── */

static int jn_orcap_setup_join(TestClient *tc, const char *obj,
                               const char *idx_a, const char *idx_b) {
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\",\"b:varchar:16\",\"ref:varchar:16\"],"
        "\"indexes\":[\"%s\",\"%s\"]}", obj, idx_a, idx_b);
    int ok = jn_req_ok(tc, req, &resp);
    free(resp); resp = NULL;
    if (strcmp(obj, "orc_bt") == 0) {
        ok = ok && jn_req_ok(tc,
            "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"orc_rm\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:16\"]}", &resp);
        free(resp); resp = NULL;
        ok = ok && jn_req_ok(tc,
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"orc_rm\","
            "\"key\":\"good\",\"value\":{\"v\":\"ok\"}}", &resp);
        free(resp); resp = NULL;
    }
    const char *rows[4][3] = {
        {"d1", "x", ""}, {"d2", "x", ""}, {"d3", "x", ""}, {"d4", "z", "y"}
    };
    for (int i = 0; i < 4; i++) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\","
            "\"key\":\"%s\",\"value\":{\"a\":\"%s\",\"b\":\"%s\",\"ref\":\"%s\"}}",
            obj, rows[i][0], rows[i][1], rows[i][2],
            i == 3 ? "good" : "bad");
        ok = ok && jn_req_ok(tc, req, &resp);
        free(resp); resp = NULL;
    }
    return ok;
}

static int jn_orcap_join_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_orcap_setup_join(tc, "orc_bt", "a", "b"), "setup btree OR join fixture");
    ASSERT_TRUE(jn_orcap_setup_join(tc, "orc_bm", "a:bitmap", "b:bitmap"), "setup bitmap OR join fixture");

    const char *objs[2] = { "orc_bt", "orc_bm" };
    for (int oi = 0; oi < 2; oi++) {
        const char *obj = objs[oi];
        struct { int off, lim; int expect_row; } cases[4] = {
            {0, 1, 1}, {0, 2, 1}, {0, 3, 1}, {1, 2, 0}
        };
        for (int ci = 0; ci < 4; ci++) {
            char req[1024];
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\","
                "\"offset\":%d,\"limit\":%d,"
                "\"criteria\":[{\"or\":[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"x\"},"
                "{\"field\":\"b\",\"op\":\"eq\",\"value\":\"y\"}]}],"
                "\"join\":[{\"object\":\"orc_rm\",\"local\":\"ref\",\"remote\":\"key\","
                "\"as\":\"j\",\"fields\":[\"v\"]}]}",
                obj, cases[ci].off, cases[ci].lim);
            char *resp = NULL;
            int ok = jn_req_ok(tc, req, &resp);
            char desc[128];
            snprintf(desc, sizeof(desc), "%s OR+inner join off=%d lim=%d",
                     obj, cases[ci].off, cases[ci].lim);
            ASSERT_TRUE(ok, desc);
            if (resp) {
                if (cases[ci].expect_row) {
                    ASSERT_CONTAINS(resp, "[\"d4\",\"z\",\"y\",\"good\",\"ok\"]",
                                    "orcap join returns oracle row");
                    ASSERT_TRUE(strstr(resp, "[\"d1\"") == NULL &&
                                strstr(resp, "[\"d2\"") == NULL &&
                                strstr(resp, "[\"d3\"") == NULL,
                                "orcap join rejects dropped rows");
                } else {
                    ASSERT_TRUE(strstr(resp, "[\"d4\"") == NULL,
                                "orcap join offset past oracle is empty");
                }
            }
            free(resp); resp = NULL;
        }
    }

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_orcap_excluded_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"orc_ex\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"a:varchar:16\",\"b:varchar:16\"],"
        "\"indexes\":[\"a\",\"b\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup excluded OR fixture");
    for (int i = 1; i <= 6; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"orc_ex\","
            "\"key\":\"e%d\",\"value\":{\"a\":\"%s\",\"b\":\"%s\"}}",
            i, i <= 5 ? "x" : "z", i == 6 ? "y" : "");
        ok = ok && jn_req_ok(tc, req, &resp);
        free(resp); resp = NULL;
    }
    ASSERT_TRUE(ok, "insert excluded OR rows");

    const char *req =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orc_ex\","
        "\"limit\":1,\"excludedKeys\":\"e1,e2,e3,e4,e5\","
        "\"criteria\":[{\"or\":[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"x\"},"
        "{\"field\":\"b\",\"op\":\"eq\",\"value\":\"y\"}]}]}";
    ASSERT_TRUE(jn_req_ok(tc, req, &resp), "excluded OR find ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"key\":\"e6\"", "excluded OR returns one non-excluded row");
        ASSERT_TRUE(strstr(resp, "\"e1\"") == NULL && strstr(resp, "\"e2\"") == NULL &&
                    strstr(resp, "\"e3\"") == NULL && strstr(resp, "\"e4\"") == NULL &&
                    strstr(resp, "\"e5\"") == NULL, "excluded keys omitted");
    }
    free(resp); resp = NULL;

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_orcap_left_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_orcap_setup_join(tc, "orc_bt", "a", "b"), "setup left OR fixture");
    const char *req =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orc_bt\","
        "\"limit\":2,"
        "\"criteria\":[{\"or\":[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"x\"},"
        "{\"field\":\"b\",\"op\":\"eq\",\"value\":\"y\"}]}],"
        "\"join\":[{\"object\":\"orc_rm\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"type\":\"left\",\"fields\":[\"v\"]}]}";
    char *resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc, req, &resp), "OR+left join ok");
    if (resp) {
        int rows = 0;
        for (const char *p = resp; (p = strstr(p, "[\"d")); p++) rows++;
        ASSERT_EQ_INT(rows, 2, "OR+left join keeps requested row count");
    }
    free(resp); resp = NULL;
    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 5: authorize and lock every remote object ─────────────── */

typedef struct {
    char base[256];
    char db_root[300];
    int port;
    TestEnv env;
} JnAuthEnv;

static int jn_auth_start(JnAuthEnv *a, char *gtok, size_t gcap) {
    memset(a, 0, sizeof(*a));
    char tmpl[] = "/tmp/shard-db-jna-XXXXXX";
    if (!mkdtemp(tmpl)) return -1;
    snprintf(a->base, sizeof(a->base), "%s", tmpl);
    snprintf(a->db_root, sizeof(a->db_root), "%s/db", a->base);
    mkdir(a->db_root, 0755);
    a->port = test_pick_port();
    if (a->port <= 0) return -1;
    snprintf(gtok, gcap, "sdb_jng_%d", (int)getpid());

    char path[600];
    snprintf(path, sizeof(path), "%s/dirs.conf", a->db_root);
    FILE *f = fopen(path, "w");
    if (!f) return -1;
    fputs("default\n", f); fclose(f);
    snprintf(path, sizeof(path), "%s/tokens.conf", a->db_root);
    f = fopen(path, "w");
    if (!f) return -1;
    fprintf(f, "%s\n", gtok); fclose(f);
    snprintf(path, sizeof(path), "%s/logs", a->base);
    mkdir(path, 0755);
    snprintf(path, sizeof(path), "%s/db.env", a->base);
    f = fopen(path, "w");
    if (!f) return -1;
    fprintf(f,
        "export DB_ROOT=\"%s\"\n"
        "export PORT=%d\n"
        "export TIMEOUT=0\n"
        "export LOG_DIR=\"%s/logs\"\n"
        "export LOG_LEVEL=2\n"
        "export THREADS=2\n"
        "export MAX_CONCURRENT_QUERIES=32\n"
        "export FCACHE_MAX=4096\n"
        "export TLS_ENABLE=0\n"
        "export DISABLE_LOCALHOST_TRUST=1\n",
        a->db_root, a->port, a->base);
    fclose(f);

    char abs[PATH_MAX];
    const char *rel = "./build/bin/shard-db";
    if (access(rel, X_OK) != 0) rel = "./shard-db";
    if (!realpath(rel, abs)) return -1;
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        if (chdir(a->base) != 0) _exit(126);
        snprintf(path, sizeof(path), "%s/daemon.log", a->base);
        int lfd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (lfd >= 0) { dup2(lfd, 1); dup2(lfd, 2); close(lfd); }
        execl(abs, abs, "server", (char *)NULL);
        _exit(127);
    }
    a->env.daemon_pid = pid;
    a->env.port = a->port;
    a->env.test_control_fd = -1;
    snprintf(a->env.db_root, sizeof(a->env.db_root), "%s", a->db_root);
    for (int i = 0; i < 200; i++) {
        TestClientCfg pc = { .port = a->port, .connect_timeout_ms = 300 };
        TestClient *probe = tc_connect(&pc);
        if (probe) {
            char req[512], *r = NULL;
            snprintf(req, sizeof(req),
                "{\"mode\":\"db-dirs\",\"auth\":\"%s\"}", gtok);
            int ok = tc_request(probe, req, &r) == 0 && r &&
                     strstr(r, "\"error\"") == NULL;
            free(r); tc_close(probe);
            if (ok) return 0;
        }
        struct timespec ts = { 0, 50 * 1000000L };
        nanosleep(&ts, NULL);
    }
    return -1;
}

static void jn_auth_stop(JnAuthEnv *a) {
    test_env_stop_keep(&a->env);
    test_rm_rf(a->base);
}

static int jn_auth_scope_run(void) {
    JnAuthEnv a;
    char gtok[64];
    if (jn_auth_start(&a, gtok, sizeof(gtok)) != 0) return 1;
    TestClientCfg cfg = { .port = a.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { jn_auth_stop(&a); return 1; }

    char otok[64], ttok[64], stok[64];
    snprintf(otok, sizeof(otok), "jn_otok_%d", (int)getpid());
    snprintf(ttok, sizeof(ttok), "jn_ttok_%d", (int)getpid());
    snprintf(stok, sizeof(stok), "jn_stok_%d", (int)getpid());
    char req[2048], *resp = NULL;
    int ok = 1;

    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"auth\":\"%s\",\"dir\":\"default\",\"object\":\"orders\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\",\"status:varchar:16\"],"
        "\"indexes\":[\"status\"]}", gtok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"auth\":\"%s\",\"dir\":\"default\",\"object\":\"secrets\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:16\"],\"indexes\":[\"v\"]}", gtok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"auth\":\"%s\",\"dir\":\"default\",\"object\":\"orders\","
        "\"key\":\"o1\",\"value\":{\"ref\":\"s1\",\"status\":\"open\"}}", gtok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"auth\":\"%s\",\"dir\":\"default\",\"object\":\"secrets\","
        "\"key\":\"s1\",\"value\":{\"v\":\"sec\"}}", gtok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    ASSERT_TRUE(ok, "auth fixture objects created");

    snprintf(req, sizeof(req),
        "{\"mode\":\"add-token\",\"auth\":\"%s\",\"token\":\"%s\",\"dir\":\"default\","
        "\"object\":\"orders\",\"perm\":\"r\"}", gtok, otok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"add-token\",\"auth\":\"%s\",\"token\":\"%s\",\"dir\":\"default\","
        "\"perm\":\"r\"}", gtok, ttok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"add-token\",\"auth\":\"%s\",\"token\":\"%s\",\"dir\":\"default\","
        "\"object\":\"secrets\",\"perm\":\"r\"}", gtok, stok);
    ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    ASSERT_TRUE(ok, "auth tokens added");

    /* Object-scoped token on orders cannot join secrets (key/indexed/csv). */
    const char *bad_joins[3] = {
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"secrets\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}",
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"secrets\",\"local\":\"ref\","
        "\"remote\":\"v\",\"as\":\"x\",\"fields\":[\"v\"]}]}",
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"format\":\"csv\",\"join\":[{\"object\":\"secrets\","
        "\"local\":\"ref\",\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}"
    };
    for (int i = 0; i < 3; i++) {
        snprintf(req, sizeof(req), bad_joins[i], otok);
        jn_expect_err_exact(tc, req, "auth failed", "scoped token unauthorized remote rejected");
    }

    /* Same token self-join orders->orders passes. */
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"orders\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"status\"]}]}", otok);
    ok = jn_req_ok(tc, req, &resp);
    ASSERT_TRUE(ok, "object token self join passes");
    free(resp); resp = NULL;

    /* Tenant and global tokens pass. */
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"secrets\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}", ttok);
    ok = jn_req_ok(tc, req, &resp);
    ASSERT_TRUE(ok, "tenant token join passes");
    free(resp); resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"secrets\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}", gtok);
    ok = jn_req_ok(tc, req, &resp);
    ASSERT_TRUE(ok, "global token join passes");
    free(resp); resp = NULL;

    /* Unknown remote: scoped caller sees auth failed, global sees not found. */
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"nope\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}", otok);
    jn_expect_err_exact(tc, req, "auth failed", "unknown remote with scoped token is auth failed");
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"orders\",\"auth\":\"%s\","
        "\"criteria\":[],\"join\":[{\"object\":\"nope\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"x\",\"fields\":[\"v\"]}]}", gtok);
    jn_expect_err_exact(tc, req, "join remote object [nope] not found",
                        "unknown remote with global token is not-found");

    /* NQL find with a join into an unauthorized object. */
    snprintf(req, sizeof(req),
        "find default orders --auth %s --join secrets ref=key fields v", otok);
    jn_expect_err_exact(tc, req, "auth failed", "NQL join unauthorized remote rejected");

    tc_close(tc);
    jn_auth_stop(&a);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 5: locking regression tests ───────────────────────────── */

static void jn_bulk_insert_rows(TestClient *tc, const char *object,
                                int n, const char *kind) {
    size_t cap = (size_t)n * 180 + 1024;
    char *buf = malloc(cap);
    if (!buf) return;
    size_t len = (size_t)snprintf(buf, cap,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"%s\",\"records\":[", object);
    for (int i = 0; i < n; i++) {
        if (i) buf[len++] = ',';
        if (kind[0] == 'd') {
            tu_appendf(buf, cap, &len,
                "{\"key\":\"d%05d\",\"value\":{\"ref\":\"r%05d\",\"pad\":\"p%05d\"}}",
                i, i, i);
        } else {
            tu_appendf(buf, cap, &len,
                "{\"key\":\"r%05d\",\"value\":{\"v\":\"val_%05d\",\"rid\":\"r%05d\"}}",
                i, i, i);
        }
    }
    tu_appendf(buf, cap, &len, "]}");
    char *resp = NULL;
    tc_request(tc, buf, &resp);
    free(resp);
    free(buf);
}

typedef struct {
    int port;
    _Atomic int done;
    _Atomic int sent;
    _Atomic int failures;
} JnVacThreads;

static void *jn_vac_join_thread(void *arg) {
    JnVacThreads *v = (JnVacThreads *)arg;
    TestClientCfg cfg = { .port = v->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { atomic_store(&v->failures, 999); atomic_store(&v->done, 1); return NULL; }
    const char *req_inner =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"lvd\","
        "\"criteria\":[],\"format\":\"csv\",\"limit\":5000,"
        "\"join\":[{\"object\":\"lvr\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"fields\":[\"v\"]}]}";
    const char *req_left =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"lvd\","
        "\"criteria\":[],\"format\":\"csv\",\"limit\":5000,"
        "\"join\":[{\"object\":\"lvr\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"type\":\"left\",\"fields\":[\"v\"]}]}";
    int sent = 0;
    for (;;) {
        int done = atomic_load(&v->done);
        if (done && sent >= 40) break;
        if (sent >= 600) break;
        int use_left = (sent % 5 == 4);
        char *resp = NULL;
        if (tc_request(tc, use_left ? req_left : req_inner, &resp) != 0 || !resp) {
            atomic_fetch_add(&v->failures, 1);
        } else if (strstr(resp, "\"error\"")) {
            atomic_fetch_add(&v->failures, 1);
        } else {
            int nl = 0;
            for (const char *p = resp; *p; p++) if (*p == '\n') nl++;
            if (nl != 2001) atomic_fetch_add(&v->failures, 1);
            if (use_left && strstr(resp, ",\n")) atomic_fetch_add(&v->failures, 1);
            if (!strstr(resp, "val_01999")) atomic_fetch_add(&v->failures, 1);
        }
        free(resp);
        sent++;
        atomic_fetch_add(&v->sent, 1);
    }
    tc_close(tc);
    return NULL;
}

static void *jn_vac_writer_thread(void *arg) {
    JnVacThreads *v = (JnVacThreads *)arg;
    TestClientCfg cfg = { .port = v->port, .io_timeout_ms = 120000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { atomic_store(&v->failures, 999); atomic_store(&v->done, 1); return NULL; }
    for (int c = 0; c < 6; c++) {
        char req[512];
        const char *body;
        if (c == 0) {
            body = "{\"mode\":\"add-field\",\"dir\":\"default\",\"object\":\"lvr\","
                   "\"fields\":[\"extra:int\"]}";
        } else if (c % 2) {
            body = "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"lvr\","
                   "\"fields\":[\"v:varchar:64\"]}";
        } else {
            body = "{\"mode\":\"edit-field\",\"dir\":\"default\",\"object\":\"lvr\","
                   "\"fields\":[\"v:varchar:32\"]}";
        }
        char *resp = NULL;
        if (tc_request(tc, body, &resp) != 0 || !resp || strstr(resp, "\"error\""))
            atomic_fetch_add(&v->failures, 1);
        free(resp); resp = NULL;
        body = "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"lvr\","
               "\"compact\":true}";
        if (tc_request(tc, body, &resp) != 0 || !resp || strstr(resp, "\"error\""))
            atomic_fetch_add(&v->failures, 1);
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"vacuum\",\"dir\":\"default\",\"object\":\"lvr\",\"splits\":%d}",
            (c % 2 == 0) ? 16 : 8);
        if (tc_request(tc, req, &resp) != 0 || !resp || strstr(resp, "\"error\""))
            atomic_fetch_add(&v->failures, 1);
        free(resp); resp = NULL;
    }
    atomic_store(&v->done, 1);
    tc_close(tc);
    return NULL;
}

static int jn_lock_vacuum_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"lvd\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"ref:varchar:16\",\"pad:varchar:32\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"lvr\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"v:varchar:32\",\"rid:varchar:16\"],\"indexes\":[\"rid\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup lock vacuum objects");
    jn_bulk_insert_rows(tc, "lvd", 2000, "d");
    jn_bulk_insert_rows(tc, "lvr", 2000, "r");
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"lvr\"}", &resp),
        "remote count after bulk");
    if (resp) ASSERT_EQ_STR(resp, "2000\n", "remote has 2000 rows");
    free(resp); resp = NULL;

    JnVacThreads vt;
    memset(&vt, 0, sizeof(vt));
    vt.port = env.port;
    pthread_t jt, wt;
    pthread_create(&jt, NULL, jn_vac_join_thread, &vt);
    while (atomic_load(&vt.sent) == 0) usleep(1000);
    pthread_create(&wt, NULL, jn_vac_writer_thread, &vt);
    pthread_join(wt, NULL);
    pthread_join(jt, NULL);
    ASSERT_EQ_INT(atomic_load(&vt.failures), 0, "all join responses full during remote rebuilds");

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

typedef struct {
    int port;
    _Atomic int stop;
    _Atomic int ops;
} JnDropThread;

static void *jn_drop_join_thread(void *arg) {
    JnDropThread *d = (JnDropThread *)arg;
    TestClientCfg cfg = { .port = d->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { atomic_store(&d->stop, 1); return NULL; }
    const char *req =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ld\","
        "\"criteria\":[],\"join\":[{\"object\":\"ldr\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"j\",\"fields\":[\"rid\"]}]}";
    while (!atomic_load(&d->stop)) {
        char *resp = NULL;
        tc_request(tc, req, &resp);
        free(resp);
        atomic_fetch_add(&d->ops, 1);
        struct timespec ts = { 0, 1000000L };
        nanosleep(&ts, NULL);
    }
    tc_close(tc);
    return NULL;
}

static int jn_lock_drop_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ld\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ldr\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"rid:varchar:16\",\"v:varchar:16\"],\"indexes\":[\"rid\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup lock drop objects");
    for (int i = 0; i < 50; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ld\","
            "\"key\":\"d%d\",\"value\":{\"ref\":\"r%d\"}}", i, i);
        ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ldr\","
            "\"key\":\"r%d\",\"value\":{\"rid\":\"r%d\",\"v\":\"v%d\"}}", i, i, i);
        ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    }
    ASSERT_TRUE(ok, "seed lock drop rows");

    JnDropThread dt;
    memset(&dt, 0, sizeof(dt));
    dt.port = env.port;
    pthread_t jt;
    pthread_create(&jt, NULL, jn_drop_join_thread, &dt);
    while (atomic_load(&dt.ops) < 2) usleep(1000);
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"ldr\"}", &resp),
        "drop remote during join loop");
    free(resp); resp = NULL;
    /* While the join loop keeps issuing requests against the dropped name,
       it must not regrow the dropped object tree. */
    usleep(50000);
    char path[600]; struct stat st;
    snprintf(path, sizeof(path), "%s/default/ldr", env.db_root);
    ASSERT_TRUE(stat(path, &st) != 0 && errno == ENOENT,
                "dropped remote has no directory regrowth before recreate");
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ldr\","
        "\"splits\":16,\"max_key\":24,\"fields\":[\"other:varchar:10\"]}", &resp),
        "recreate remote with different schema");
    free(resp); resp = NULL;
    usleep(50000);
    atomic_store(&dt.stop, 1);
    pthread_join(jt, NULL);

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"ldr\","
        "\"records\":[{\"key\":\"n1\",\"value\":{\"other\":\"hello\"}}]}", &resp),
        "bulk insert into recreated remote");
    free(resp); resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"ldr\",\"key\":\"n1\"}", &resp),
        "get recreated remote row");
    free(resp); resp = NULL;

    /* Assert load_schema of a never-created remote leaves no directory. */
    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ld\","
        "\"criteria\":[],\"join\":[{\"object\":\"neverobj\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"j\",\"fields\":[\"v\"]}]}",
        "join remote object [neverobj] not found",
        "never-created remote join not found");
    snprintf(path, sizeof(path), "%s/default/neverobj", env.db_root);
    ASSERT_TRUE(stat(path, &st) != 0 && errno == ENOENT,
                "never-created remote has no directory");

    /* Restart succeeds and the recreated row is still readable. */
    tc_close(tc); tc = NULL;
    TestEnv env2 = {0};
    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env2, env.db_root, env.port), 0, "daemon restart succeeds");
    TestClientCfg cfg = { .port = env2.port, .io_timeout_ms = 30000 };
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect after restart");
    if (tc) {
        ASSERT_TRUE(jn_req_ok(tc,
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"ldr\",\"key\":\"n1\"}", &resp),
            "recreated row survives restart");
        if (resp) ASSERT_CONTAINS(resp, "hello", "recreated row value survives restart");
        free(resp); resp = NULL;
        tc_close(tc);
    }
    test_env_stop(&env2);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_lock_drop_seq_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ds_d\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ds_r\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup sequential drop objects");
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"ds_r\"}", &resp),
        "drop remote");
    free(resp); resp = NULL;
    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ds_d\","
        "\"criteria\":[],\"join\":[{\"object\":\"ds_r\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"j\",\"fields\":[\"v\"]}]}",
        "join remote object [ds_r] not found",
        "join after drop answers not found");
    char path[600]; struct stat st;
    snprintf(path, sizeof(path), "%s/default/ds_r", env.db_root);
    ASSERT_TRUE(stat(path, &st) != 0 && errno == ENOENT,
                "dropped remote directory not recreated");
    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ds_d\","
        "\"criteria\":[],\"join\":[{\"object\":\"ds_never\",\"local\":\"ref\","
        "\"remote\":\"key\",\"as\":\"j\",\"fields\":[\"v\"]}]}",
        "join remote object [ds_never] not found",
        "join never-created remote answers not found");
    snprintf(path, sizeof(path), "%s/default/ds_never", env.db_root);
    ASSERT_TRUE(stat(path, &st) != 0 && errno == ENOENT,
                "never-created remote directory absent");
    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

typedef struct {
    int port;
    const char *query;
    int loops;
    TuJoinSignal js;
    int failures;
    char first_err[300];
} JnOrderThread;

static void *jn_order_join_thread(void *arg) {
    JnOrderThread *o = (JnOrderThread *)arg;
    TestClientCfg cfg = { .port = o->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { o->failures++; tu_join_signal_mark_done(&o->js); return NULL; }
    for (int i = 0; i < o->loops; i++) {
        char *resp = NULL;
        if (tc_request(tc, o->query, &resp) != 0 || !resp || strstr(resp, "\"error\"")) {
            if (!o->failures) snprintf(o->first_err, sizeof(o->first_err), "iter %d: %.200s", i, resp ? resp : "(no response)");
            o->failures++;
        }
        free(resp);
    }
    tc_close(tc);
    tu_join_signal_mark_done(&o->js);
    return NULL;
}

static void *jn_order_writer_thread(void *arg) {
    JnOrderThread *o = (JnOrderThread *)arg;
    TestClientCfg cfg = { .port = o->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { o->failures++; tu_join_signal_mark_done(&o->js); return NULL; }
    for (int i = 0; i < o->loops; i++) {
        const char *objs[2] = { "oa", "ob" };
        for (int k = 0; k < 2; k++) {
            char req[256];
            snprintf(req, sizeof(req),
                "{\"mode\":\"vacuum\",\"compact\":true,\"dir\":\"default\",\"object\":\"%s\"}",
                objs[k]);
            char *resp = NULL;
            if (tc_request(tc, req, &resp) != 0 || !resp || strstr(resp, "\"error\"")) {
                if (!o->failures) snprintf(o->first_err, sizeof(o->first_err), "loop %d %s: %.200s", i, objs[k], resp ? resp : "(no response)");
                o->failures++;
            }
            free(resp);
        }
    }
    tc_close(tc);
    tu_join_signal_mark_done(&o->js);
    return NULL;
}

static int jn_lock_order_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"oa\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"ob\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    for (int i = 0; i < 20; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"oa\","
            "\"key\":\"a%d\",\"value\":{\"ref\":\"b%d\"}}", i, i);
        ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"ob\","
            "\"key\":\"b%d\",\"value\":{\"ref\":\"a%d\"}}", i, i);
        ok = ok && jn_req_ok(tc, req, &resp); free(resp); resp = NULL;
    }
    ASSERT_TRUE(ok, "setup lock order objects");

    JnOrderThread t1, t2, t3;
    memset(&t1, 0, sizeof(t1)); memset(&t2, 0, sizeof(t2)); memset(&t3, 0, sizeof(t3));
    t1.port = t2.port = t3.port = env.port;
    t1.query = "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"oa\","
               "\"criteria\":[],\"limit\":100,"
               "\"join\":[{\"object\":\"ob\",\"local\":\"ref\",\"remote\":\"key\","
               "\"as\":\"j\",\"fields\":[\"ref\"]}]}";
    t2.query = "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"ob\","
               "\"criteria\":[],\"limit\":100,"
               "\"join\":[{\"object\":\"oa\",\"local\":\"ref\",\"remote\":\"key\","
               "\"as\":\"j\",\"fields\":[\"ref\"]}]}";
    t3.query = NULL;
    t1.loops = 40; t2.loops = 40; t3.loops = 4;
    tu_join_signal_init(&t1.js); tu_join_signal_init(&t2.js); tu_join_signal_init(&t3.js);
    pthread_t p1, p2, p3;
    pthread_create(&p1, NULL, jn_order_join_thread, &t1);
    pthread_create(&p2, NULL, jn_order_join_thread, &t2);
    pthread_create(&p3, NULL, jn_order_writer_thread, &t3);
    int j1 = tu_timed_join(p1, &t1.js, 170);
    int j2 = tu_timed_join(p2, &t2.js, 170);
    int j3 = tu_timed_join(p3, &t3.js, 170);
    /* Failure-only diagnostics, kept on purpose: this test guards a deadlock that
       reproduced only on CI runners, where the first error, a stack dump of the
       hung daemon and its log tail are the only evidence available. */
    if (j1 != 0 || j2 != 0 || j3 != 0 || t3.failures) {
        fprintf(stderr, "jn_lock_order diag: j1=%d j2=%d j3=%d f1=%d f2=%d f3=%d\n  t1: %s\n  t2: %s\n  t3: %s\n",
                j1, j2, j3, t1.failures, t2.failures, t3.failures, t1.first_err, t2.first_err, t3.first_err);
        tu_dump_hung_process(env.daemon_pid, 0);
        tu_run_cmd("tail -n 60 %s/../logs/* 1>&2 2>/dev/null", env.db_root);
    }
    ASSERT_EQ_INT(j1, 0, "join A->B loop completes (no deadlock)");
    ASSERT_EQ_INT(j2, 0, "join B->A loop completes (no deadlock)");
    ASSERT_EQ_INT(j3, 0, "writer loop completes (no deadlock)");
    if (j1 == 0) { ASSERT_EQ_INT(t1.failures, 0, "A->B joins succeed"); tu_join_signal_destroy(&t1.js); }
    if (j2 == 0) { ASSERT_EQ_INT(t2.failures, 0, "B->A joins succeed"); tu_join_signal_destroy(&t2.js); }
    if (j3 == 0) { ASSERT_EQ_INT(t3.failures, 0, "writer succeeds"); tu_join_signal_destroy(&t3.js); }
    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 6: reject order_by with join; reject join elsewhere ─── */

static int jn_modes_setup(TestClient *tc) {
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"ref:varchar:16\",\"v:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"m_r\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"key\":\"d1\",\"value\":{\"ref\":\"r1\",\"v\":\"dv1\"}}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"key\":\"d2\",\"value\":{\"ref\":\"r2\",\"v\":\"dv2\"}}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"m_r\","
        "\"key\":\"r1\",\"value\":{\"v\":\"rv1\"}}", &resp);
    free(resp); resp = NULL;
    return ok;
}

static int jn_modes_json_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_modes_setup(tc), "setup modes fixture");

    const char *join_ok =
        "[{\"object\":\"m_r\",\"local\":\"ref\",\"remote\":\"key\",\"as\":\"j\","
        "\"fields\":[\"v\"]}]";
    char req[2048];

    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"criteria\":[],\"order_by\":\"ref\",\"join\":%s}", join_ok);
    jn_expect_err_exact(tc, req, "order_by is not supported with join",
                        "order_by string with join rejected");
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"criteria\":[],\"order_by\":\"ref\",\"order\":\"desc\",\"join\":%s}", join_ok);
    jn_expect_err_exact(tc, req, "order_by is not supported with join",
                        "order_by + order with join rejected");
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"criteria\":[],\"order_by\":[\"ref\",\"v\"],\"join\":%s}", join_ok);
    jn_expect_err_exact(tc, req, "order_by is not supported with join",
                        "multi-field order_by with join rejected");

    char *resp = NULL;
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"criteria\":[],\"order\":\"desc\",\"join\":%s}", join_ok);
    ASSERT_TRUE(jn_req_ok(tc, req, &resp), "order without order_by + join accepted");
    free(resp); resp = NULL;

    /* join present (any value) on every non-find/non-fetch mode. */
    struct { const char *body; const char *desc; } bad[] = {
        {"{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"m_d\",\"join\":[]}", "count"},
        {"{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"m_d\",\"join\":null}", "count join:null"},
        {"{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"m_d\",\"criteria\":[],"
         "\"aggregates\":[{\"fn\":\"count\"}],\"join\":[]}", "aggregate"},
        {"{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"m_d\",\"key\":\"d1\",\"join\":[]}", "get"},
        {"{\"mode\":\"exists\",\"dir\":\"default\",\"object\":\"m_d\",\"key\":\"d1\",\"join\":[]}", "exists"},
        {"{\"mode\":\"keys\",\"dir\":\"default\",\"object\":\"m_d\",\"join\":[]}", "keys"},
        {"{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"m_d\","
         "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],\"join\":[]}", "bulk-delete"},
        {"{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"m_d\","
         "\"criteria\":[{\"field\":\"ref\",\"op\":\"eq\",\"value\":\"r1\"}],"
         "\"value\":{\"v\":\"changed\"},\"join\":[]}", "bulk-update"},
        {"{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"m_d\","
         "\"records\":[{\"key\":\"nx\",\"value\":{\"ref\":\"r3\",\"v\":\"new\"}}],\"join\":[]}", "bulk-insert"},
        {"{\"mode\":\"size\",\"dir\":\"default\",\"object\":\"m_d\",\"join\":[]}", "size"}
    };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        jn_expect_err_exact(tc, bad[i].body, "join is only supported with find", bad[i].desc);
    }

    /* Object untouched after rejected bulk-delete/update/insert. */
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"m_d\"}", &resp),
        "count after rejected bulk ops");
    if (resp) ASSERT_EQ_STR(resp, "2\n", "records unchanged after rejected bulk ops");
    free(resp); resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"m_d\",\"key\":\"d1\"}", &resp),
        "get d1 after rejected bulk ops");
    if (resp) ASSERT_CONTAINS(resp, "\"v\":\"dv1\"", "d1 value unchanged");
    free(resp); resp = NULL;

    jn_expect_err_exact(tc,
        "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"m_d\",\"limit\":5,\"join\":[]}",
        "fetch does not support join; use find", "fetch keeps specific join error");
    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\",\"criteria\":[],\"join\":null}",
        "join must be a non-empty array", "find join:null error");
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"m_d\","
        "\"criteria\":[],\"explain\":true,\"join\":%s}", join_ok);
    jn_expect_err_exact(tc, req, "join is only supported with find",
                        "find explain:true + join rejected");

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_modes_nql_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    ASSERT_TRUE(jn_modes_setup(tc), "setup NQL modes fixture");

    jn_expect_err_exact(tc,
        "count default m_d --join m_r ref=key fields v",
        "join is only supported with find", "NQL count + join rejected");
    jn_expect_err_exact(tc,
        "aggregate default m_d count(*) --join m_r ref=key",
        "join is only supported with find", "NQL aggregate + join rejected");
    jn_expect_err_exact(tc,
        "find default m_d --explain --join m_r ref=key fields v",
        "join is only supported with find", "NQL explain find + join rejected");
    jn_expect_err_exact(tc,
        "find default m_d --order-by ref --join m_r ref=key fields v",
        "order_by is not supported with join", "NQL order-by + join rejected");
    jn_expect_err_exact(tc,
        "find default m_d --format dict --join m_r ref=key fields v",
        "format=dict is not supported with join", "NQL format dict + join rejected");

    char *resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "find default m_d --order asc --join m_r ref=key fields v", &resp),
        "NQL --order direction without order_by + join accepted");
    free(resp); resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "find default m_d --join m_r ref=key fields v", &resp),
        "NQL valid find join accepted");
    if (resp) ASSERT_CONTAINS(resp, "rv1", "NQL find join returns joined row");
    free(resp); resp = NULL;

    jn_expect_err_exact(tc,
        "find default m_nodriver",
        "Object [m_nodriver] not found. Use create-object first.",
        "NQL find on missing driver not found");
    jn_expect_err_exact(tc,
        "count default m_nodriver",
        "Object [m_nodriver] not found. Use create-object first.",
        "NQL count on missing driver not found");
    jn_expect_err_exact(tc,
        "find default m_d --join m_norem ref=key fields v",
        "join remote object [m_norem] not found",
        "NQL join on missing remote not found");

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ── Task 7: remote index check by spec; accurate error ────────── */

static int jn_idx_lazy_shard_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_d\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_r0\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"k:varchar:16\"],\"indexes\":[\"k\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"id_d\","
        "\"key\":\"d1\",\"value\":{\"ref\":\"x\"}}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup lazy shard fixture");

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"id_d\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"id_r0\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"fields\":[\"k\"]}]}", &resp),
        "inner join on empty indexed remote ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "\"rows\":[]", "inner join empty indexed remote yields 0 rows");
    }
    free(resp); resp = NULL;

    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"id_d\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"id_r0\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"type\":\"left\",\"fields\":[\"k\"]}]}", &resp),
        "left join on empty indexed remote ok");
    if (resp) {
        ASSERT_CONTAINS(resp, "[\"d1\",\"x\",null]", "left join empty indexed remote yields nulls");
    }
    free(resp); resp = NULL;

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_idx_errors_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_d2\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_rb\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"f:bool\"],\"indexes\":[\"f\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_ru\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"f:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup index error fixtures");

    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"id_d2\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"id_rb\",\"local\":\"ref\",\"remote\":\"f\","
        "\"as\":\"j\",\"fields\":[\"f\"]}]}",
        "join remote field [id_rb.f] must be 'key' or have a btree index",
        "bitmap-indexed remote field rejected with accurate message");
    jn_expect_err_exact(tc,
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"id_d2\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"id_ru\",\"local\":\"ref\",\"remote\":\"f\","
        "\"as\":\"j\",\"fields\":[\"f\"]}]}",
        "join remote field [id_ru.f] must be 'key' or have a btree index",
        "unindexed remote field rejected with accurate message");

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int jn_idx_remove_midrun_run(void) {
    TestEnv env = {0}; TestClient *tc = NULL;
    if (jn_start(&env, &tc) != 0) return 1;
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) return 1;
    jn_send(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    char *resp = NULL;
    int ok = jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_d3\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"ref:varchar:16\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"id_rm\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"k:varchar:16\"],\"indexes\":[\"k\"]}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"id_rm\","
        "\"key\":\"r1\",\"value\":{\"k\":\"x\"}}", &resp);
    free(resp); resp = NULL;
    ok = ok && jn_req_ok(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"id_d3\","
        "\"key\":\"d1\",\"value\":{\"ref\":\"x\"}}", &resp);
    free(resp); resp = NULL;
    ASSERT_TRUE(ok, "setup remove-index fixture");

    const char *q =
        "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"id_d3\","
        "\"criteria\":[],"
        "\"join\":[{\"object\":\"id_rm\",\"local\":\"ref\",\"remote\":\"k\","
        "\"as\":\"j\",\"fields\":[\"k\"]}]}";
    ASSERT_TRUE(jn_req_ok(tc, q, &resp), "join works before remove-index");
    free(resp); resp = NULL;
    ASSERT_TRUE(jn_req_ok(tc,
        "{\"mode\":\"remove-index\",\"dir\":\"default\",\"object\":\"id_rm\",\"field\":\"k\"}",
        &resp), "remove-index mid-run");
    free(resp); resp = NULL;
    jn_expect_err_exact(tc, q,
        "join remote field [id_rm.k] must be 'key' or have a btree index",
        "join after remove-index reports btree-index error");

    jn_close(&env, tc);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("jn_grammar_json", jn_grammar_json_run);
TEST_REGISTER("jn_grammar_nql", jn_grammar_nql_run);
TEST_REGISTER("jn_grammar_alloc", jn_grammar_alloc_run);
TEST_REGISTER("jn_grammar_errbound", jn_grammar_errbound_run);
TEST_REGISTER("jn_key_basic", jn_key_basic_run);
TEST_REGISTER("jn_key_auto", jn_key_auto_run);
TEST_REGISTER("jn_key_escape", jn_key_escape_run);
TEST_REGISTER("jn_pick_deterministic", jn_pick_deterministic_run);
TEST_REGISTER("jn_orcap_join", jn_orcap_join_run);
TEST_REGISTER("jn_orcap_excluded", jn_orcap_excluded_run);
TEST_REGISTER("jn_orcap_left", jn_orcap_left_run);
TEST_REGISTER("jn_auth_scope", jn_auth_scope_run);
TEST_REGISTER("jn_lock_vacuum", jn_lock_vacuum_run);
TEST_REGISTER("jn_lock_drop", jn_lock_drop_run);
TEST_REGISTER("jn_lock_drop_seq", jn_lock_drop_seq_run);
TEST_REGISTER("jn_lock_order", jn_lock_order_run);
TEST_REGISTER("jn_modes_json", jn_modes_json_run);
TEST_REGISTER("jn_modes_nql", jn_modes_nql_run);
TEST_REGISTER("jn_idx_lazy_shard", jn_idx_lazy_shard_run);
TEST_REGISTER("jn_idx_errors", jn_idx_errors_run);
TEST_REGISTER("jn_idx_remove_midrun", jn_idx_remove_midrun_run);
