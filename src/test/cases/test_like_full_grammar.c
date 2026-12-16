/* src/test/cases/test_like_full_grammar.c
 * FC-1 / D2: full SQL-style LIKE grammar (`%`, `_`, `\` escape; `*` alias
 * for JSON like/not_like only, literal in NQL and i-variants), against an
 * independent reference matcher on unindexed, btree-indexed and
 * trigram-indexed objects.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct { const char *s; size_t len; } RefVal;

static const RefVal like_vals[] = {
    { "alpha", 5 }, { "Alpha", 5 }, { "alphabet", 8 }, { "a%b", 3 },
    { "a*b", 3 }, { "a_b", 3 }, { "ab", 2 }, { "aXb", 3 }, { "aXXb", 4 },
    { "xalpha", 6 }, { "ha", 2 }, { "hah", 3 }, { "", 0 }, { "b", 1 },
    { "a", 1 }, { "a\\b", 3 }, { "a\xc3\xa9" "b", 4 }, { "a\xe6\x97\xa5" "b", 5 },
    { "a\xff" "b", 3 }, { "\xe2\x82\xac" "xy", 5 }, { "\xf0\x9f\x98\x80" "xy", 6 },
    { "xy", 2 }, { "z\xe2\x82\xac" "xy", 6 },
};
#define LIKE_NVALS ((int)(sizeof(like_vals) / sizeof(like_vals[0])))

static size_t ref_utf8_step(const unsigned char *h, size_t hi, size_t hlen) {
    unsigned char b = h[hi];
    size_t n = 1;
    if (b >= 0xC2 && b <= 0xDF) n = 2;
    else if (b >= 0xE0 && b <= 0xEF) n = 3;
    else if (b >= 0xF0 && b <= 0xF7) n = 4;
    if (hi + n > hlen) n = hlen - hi;
    return n;
}

static int ref_eq_byte(unsigned char h, unsigned char p, int ci) {
    if (ci) { h = (unsigned char)tolower(h); p = (unsigned char)tolower(p); }
    return h == p;
}

/* Independent reference: anchored walk with recursive % backtracking. */
static int ref_match_rec(const char *pat, size_t plen, size_t pi,
                         const char *hay, size_t hlen, size_t hi,
                         int ci, int star_alias) {
    while (pi < plen) {
        unsigned char c = (unsigned char)pat[pi];
        if (c == '\\') {
            unsigned char lit;
            if (pi + 1 < plen) { lit = (unsigned char)pat[pi + 1]; pi += 2; }
            else { lit = '\\'; pi++; }
            if (hi >= hlen) return 0;
            if (!ref_eq_byte((unsigned char)hay[hi], lit, ci)) return 0;
            hi++;
            continue;
        }
        if (c == '%' || (star_alias && c == '*')) {
            while (pi < plen &&
                   ((unsigned char)pat[pi] == '%' ||
                    (star_alias && (unsigned char)pat[pi] == '*')))
                pi++;
            if (pi == plen) return 1;
            for (size_t k = hi; k <= hlen;
                 k += (k < hlen ? ref_utf8_step((const unsigned char *)hay, k, hlen) : 1))
                if (ref_match_rec(pat, plen, pi, hay, hlen, k, ci, star_alias))
                    return 1;
            return 0;
        }
        if (c == '_') {
            if (hi >= hlen) return 0;
            hi += ref_utf8_step((const unsigned char *)hay, hi, hlen);
            pi++;
            continue;
        }
        if (hi >= hlen) return 0;
        if (!ref_eq_byte((unsigned char)hay[hi], c, ci)) return 0;
        hi++;
        pi++;
    }
    return hi == hlen;
}

static int ref_match(const char *pat, size_t plen,
                     const char *hay, size_t hlen, int ci, int star_alias) {
    if (!pat || !plen) return hlen == 0;
    return ref_match_rec(pat, plen, 0, hay, hlen, 0, ci, star_alias);
}

/* JSON escape into a malloc'd buffer (raw bytes >= 0x80 pass through). */
static char *json_escape_dup(const char *s, size_t len) {
    char *out = malloc(len * 2 + 1);
    if (!out) return NULL;
    size_t o = 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c == '"' || c == '\\') { out[o++] = '\\'; out[o++] = (char)c; }
        else if (c == '\n') { out[o++] = '\\'; out[o++] = 'n'; }
        else if (c == '\r') { out[o++] = '\\'; out[o++] = 'r'; }
        else if (c == '\t') { out[o++] = '\\'; out[o++] = 't'; }
        else out[o++] = (char)c;
    }
    out[o] = '\0';
    return out;
}

static int parse_key_set(const char *resp, int *seen) {
    if (!resp) return -1;
    const char *p = resp;
    int n = 0;
    while ((p = strstr(p, "\"key\":\"")) != NULL) {
        p += strlen("\"key\":\"");
        const char *e = strchr(p, '"');
        if (!e) return -1;
        char kb[64];
        size_t kl = (size_t)(e - p);
        if (kl >= sizeof(kb)) kl = sizeof(kb) - 1;
        memcpy(kb, p, kl); kb[kl] = '\0';
        int idx = -1;
        if (sscanf(kb, "w%d", &idx) == 1 && idx >= 0 && idx < LIKE_NVALS) {
            if (seen[idx]) return -2;
            seen[idx] = 1;
            n++;
        } else {
            return -2;
        }
    }
    return n;
}

static int check_response(const char *resp, const int *want, int nwant, const char *desc) {
    int seen[LIKE_NVALS];
    memset(seen, 0, sizeof(seen));
    char msg[256];
    if (!resp) {
        snprintf(msg, sizeof(msg), "%s: null response", desc);
        ASSERT_TRUE(0, msg);
        return -1;
    }
    if (strstr(resp, "\"error\"")) {
        snprintf(msg, sizeof(msg), "%s: error response %.120s", desc, resp);
        ASSERT_TRUE(0, msg);
        return -1;
    }
    int n = parse_key_set(resp, seen);
    int ok = (n == nwant);
    for (int i = 0; i < LIKE_NVALS && ok; i++)
        if (seen[i] != want[i]) ok = 0;
    if (!ok) {
        snprintf(msg, sizeof(msg), "%s: got %d want %d", desc, n, nwant);
        ASSERT_TRUE(0, msg);
        return -1;
    }
    return 0;
}

static const char *const ops[] = { "like", "not_like", "ilike", "not_ilike" };
static const char *const json_patterns[] = {
    "%ha", "ha%", "%ha%", "ha", "a_b", "a%b", "a\\%b", "a\\_b",
    "a\\\\b", "a\\", "%", "%%", "_", "__", "*", "a*b", "_%", "%_", "h_%",
    "%__xy", "%_xy", "_xy", "%___xy",
};
#define NPAT ((int)(sizeof(json_patterns) / sizeof(json_patterns[0])))

static int test_like_full_grammar_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-like-full-grammar: daemon spawn failed\n");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;

    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;
    const char *objs[3] = { "lk", "lki", "lkt" };
    const char *idxs[3] = { "", ",\"indexes\":[\"s\"]", ",\"indexes\":[\"s:trigram\"]" };
    for (int i = 0; i < 3; i++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":8,\"fields\":[\"s:varchar:24\"]%s}",
            objs[i], idxs[i]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
        free(resp); resp = NULL;
    }
    /* Bulk-insert into each object. */
    for (int oi = 0; oi < 3; oi++) {
        size_t cap = 65536;
        char *body = malloc(cap);
        size_t off = 0;
        if (!body) { tc_close(tc); test_env_stop(&env); return 1; }
        for (int i = 0; i < LIKE_NVALS; i++) {
            char *ev = json_escape_dup(like_vals[i].s, like_vals[i].len);
            if (!ev) { free(body); tc_close(tc); test_env_stop(&env); return 1; }
            int n = snprintf(body + off, cap - off,
                "%s{\"key\":\"w%02d\",\"value\":{\"s\":\"%s\"}}",
                i ? "," : "", i, ev);
            free(ev);
            if (n < 0 || (size_t)n >= cap - off) {
                free(body); tc_close(tc); test_env_stop(&env); return 1;
            }
            off += (size_t)n;
        }
        char *req = malloc(off + 512);
        if (!req) { free(body); tc_close(tc); test_env_stop(&env); return 1; }
        snprintf(req, off + 512,
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\",\"records\":[%s]}",
            objs[oi], body);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "bulk insert ok");
        free(resp); resp = NULL;
        free(req); free(body);
    }

    for (int pi = 0; pi < NPAT; pi++) {
        const char *pat = json_patterns[pi];
        size_t plen = strlen(pat);
        for (int oi = 0; oi < 4; oi++) {
            int op_is_not = (oi == 1 || oi == 3);
            int op_is_ci = (oi == 2 || oi == 3);
            int star_alias = !op_is_ci; /* JSON like/not_like only */
            int want[LIKE_NVALS];
            int nwant = 0;
            for (int v = 0; v < LIKE_NVALS; v++) {
                int m = ref_match(pat, plen, like_vals[v].s, like_vals[v].len,
                                  op_is_ci, star_alias);
                if (op_is_not) m = !m;
                want[v] = m;
                nwant += m;
            }
            char *epat = json_escape_dup(pat, plen);
            if (!epat) { tc_close(tc); test_env_stop(&env); return 1; }

            /* JSON find + count on all 3 objects */
            for (int oi2 = 0; oi2 < 3; oi2++) {
                char req[2048];
                snprintf(req, sizeof(req),
                    "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"%s\","
                    "\"criteria\":[{\"field\":\"s\",\"op\":\"%s\",\"value\":\"%s\"}],\"limit\":100}",
                    objs[oi2], ops[oi], epat);
                tc_request(tc, req, &resp);
                char desc[256];
                snprintf(desc, sizeof(desc), "find %s %s on %s",
                         ops[oi], pat, objs[oi2]);
                check_response(resp, want, nwant, desc);
                free(resp); resp = NULL;

                snprintf(req, sizeof(req),
                    "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"%s\","
                    "\"criteria\":[{\"field\":\"s\",\"op\":\"%s\",\"value\":\"%s\"}]}",
                    objs[oi2], ops[oi], epat);
                tc_request(tc, req, &resp);
                char cbuf[64];
                snprintf(cbuf, sizeof(cbuf), "%d\n", nwant);
                snprintf(desc, sizeof(desc), "count %s %s on %s = %d (got %s)",
                         ops[oi], pat, objs[oi2], nwant, resp ? resp : "(null)");
                ASSERT_EQ_STR(resp, cbuf, desc);
                free(resp); resp = NULL;
            }
            free(epat);

            /* NQL: `*` literal, same reference with star_alias=0. */
            for (int v = 0; v < LIKE_NVALS; v++) {
                int m = ref_match(pat, plen, like_vals[v].s, like_vals[v].len,
                                  op_is_ci, 0);
                if (op_is_not) m = !m;
                want[v] = m;
                nwant += 0;
            }
            nwant = 0;
            for (int v = 0; v < LIKE_NVALS; v++) nwant += want[v];
            /* NQL patterns have no single quote; backslashes are literal. */
            char nreq[2048];
            snprintf(nreq, sizeof(nreq),
                "find a lk \"s %s '%s'\"", ops[oi], pat);
            tc_request(tc, nreq, &resp);
            {
                char desc[256];
                snprintf(desc, sizeof(desc), "NQL find %s %s on lk", ops[oi], pat);
                check_response(resp, want, nwant, desc);
            }
            free(resp); resp = NULL;
            snprintf(nreq, sizeof(nreq),
                "count a lk \"s %s '%s'\"", ops[oi], pat);
            tc_request(tc, nreq, &resp);
            {
                char cbuf[64];
                snprintf(cbuf, sizeof(cbuf), "%d\n", nwant);
                char desc[256];
                snprintf(desc, sizeof(desc), "NQL count %s %s on lk = %d (got %s)",
                         ops[oi], pat, nwant, resp ? resp : "(null)");
                ASSERT_EQ_STR(resp, cbuf, desc);
            }
            free(resp); resp = NULL;
        }
    }

    /* Long pattern: hundreds of KB with many wildcards/escapes. */
    {
        size_t plen = 150 * 1024;
        char *lpat = malloc(plen);
        if (!lpat) { tc_close(tc); test_env_stop(&env); return 1; }
        for (size_t i = 0; i < plen; i++) {
            switch (i % 7) {
                case 0: lpat[i] = 'a'; break;
                case 1: lpat[i] = '%'; break;
                case 2: lpat[i] = '_'; break;
                case 3: lpat[i] = '\\'; break;
                case 4: lpat[i] = 'b'; break;
                case 5: lpat[i] = '%'; break;
                default: lpat[i] = 'a'; break;
            }
        }
        /* A long literal-ish prefix followed by wildcards that cannot match
         * the short values, plus a matchable tail; compare unindexed vs
         * indexed for agreement on both. */
        lpat[plen - 1] = '%';
        char *epat = json_escape_dup(lpat, plen);
        if (!epat) { free(lpat); tc_close(tc); test_env_stop(&env); return 1; }
        char *req = malloc(plen * 2 + 512);
        if (!req) { free(lpat); free(epat); tc_close(tc); test_env_stop(&env); return 1; }
        snprintf(req, plen * 2 + 512,
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"lk\","
            "\"criteria\":[{\"field\":\"s\",\"op\":\"like\",\"value\":\"%s\"}]}",
            epat);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "long pattern unindexed count ok");
        free(resp); resp = NULL;
        snprintf(req, plen * 2 + 512,
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"lki\","
            "\"criteria\":[{\"field\":\"s\",\"op\":\"like\",\"value\":\"%s\"}]}",
            epat);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "long pattern indexed count ok");
        if (resp) {
            char *second = NULL;
            char *req2 = malloc(plen * 2 + 512);
            if (req2) {
                snprintf(req2, plen * 2 + 512,
                    "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"lk\","
                    "\"criteria\":[{\"field\":\"s\",\"op\":\"like\",\"value\":\"%s\"}]}",
                    epat);
                tc_request(tc, req2, &second);
                ASSERT_EQ_STR(resp, second, "long pattern indexed == unindexed count");
                free(second); free(req2);
            }
        }
        free(resp); resp = NULL;
        free(req); free(epat); free(lpat);
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-like-full-grammar", test_like_full_grammar_run)
