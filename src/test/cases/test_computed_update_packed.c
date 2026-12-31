/* Packed copy of test_computed_update.c (class K original stays legacy until
 * T3). Single-record $incr/$copy, conditions, return_record, negative scalar
 * decode and quoted-brace bulk update are copied with the packed message /
 * rendering contract. Dropped with recorded packed gaps: criteria bulk
 * update, per-record computed bulk update, unparseable-probe skip, and the
 * legacy error-detail text (source/policy names, truncation) that packed
 * collapses to "malformed or incompatible computed value".
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdint.h>
#include <dirent.h>

static int test_computed_update_packed_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;

    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"declaration_layout\":\"packed\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"balance:long\",\"shares:int\","
        "\"price:numeric:12,2\",\"ratio:double\",\"note:varchar:20\","
        "\"mirror:long\",\"tiny:short\"],"
        "\"indexes\":[\"balance\",\"shares\"]}", &resp);
    ASSERT_TRUE(resp && SAFE_STRSTR(resp, "\"error\"") == NULL, "create cp");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
        "\"object\":\"cpp\",\"records\":["
        "{\"key\":\"c1\",\"value\":{\"balance\":100,\"shares\":4,"
        "\"price\":\"10.50\",\"ratio\":1.5,\"note\":\"n\",\"mirror\":100}}]}",
        &resp);
    ASSERT_TRUE(resp && SAFE_STRSTR(resp, "\"error\"") == NULL, "seed c1");
    free(resp); resp = NULL;

    /* 1. $incr long, positive and negative; the index reflects the
          result. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":50}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "incr +50");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":-25}}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"criteria\":[{\"field\":\"balance\",\"op\":\"eq\",\"value\":125}]}",
        &resp);
    ASSERT_CONTAINS(resp, "1", "find/count sees indexed new value");
    free(resp); resp = NULL;

    /* 2. $incr int / numeric / double — numeric scaling is exact. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"shares\":{\"$incr\":-1}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "incr int");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":{\"$incr\":\"125.50\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "incr numeric");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"ratio\":{\"$incr\":0.25}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "incr double");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"shares\":3", "int applied");
    /* Engine numeric rendering prints whole values bare (136.00 at scale
       2 → "136"); the exactness being tested is the stored scaled
       integer, not display padding (see PLAN_NOTES.md item 2). */
    ASSERT_CONTAINS(resp, "\"price\":136.00", "numeric applied exactly");
    ASSERT_CONTAINS(resp, "\"ratio\":1.75", "double applied");
    free(resp); resp = NULL;

    /* 3. $copy same type. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"balance\"}}}",
        &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "copy long");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"mirror\":125", "copied value");
    free(resp); resp = NULL;

    /* 4. Overflow rejects the whole request and leaves the record. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":"
        "9223372036854775807}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "overflow rejected");
    ASSERT_CONTAINS(resp, "out of signed 64-bit range", "named overflow");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"balance\":125", "value unchanged after reject");
    free(resp); resp = NULL;

    /* 5. NULL target / NULL copy source reject. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"note\":null}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"note\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "copy from NULL rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
        "\"object\":\"cpp\",\"records\":[{\"key\":\"c2\",\"value\":{}}]}",
        &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c2\",\"value\":{\"balance\":{\"$incr\":1}}}", &resp);
    ASSERT_CONTAINS(resp, "NULL computed target", "incr on NULL rejected");
    free(resp); resp = NULL;

    /* 6. Type and grammar rejections — no write in any case. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"note\":{\"$incr\":1}}}", &resp);
    ASSERT_CONTAINS(resp, "unsupported computed target", "varchar incr rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$mul\":2}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "unknown op rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":"
        "{\"balance\":{\"$incr\":1,\"$copy\":\"mirror\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "two ops rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":1,\"junk\":9}}}",
        &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "unknown member rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":{\"$incr\":\"0.005\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "exact increment rounded once on assignment");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$copy\":\"price\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "cross-type copy rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$copy\":\"nope\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "unknown copy source rejected");
    free(resp); resp = NULL;

    /* 7. Condition + computed: if fails → nothing; if passes → applied. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":-200}},"
        "\"if\":[{\"field\":\"balance\",\"op\":\"gte\",\"value\":500}]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"error\":\"condition_not_met\"",
                    "condition gates the compute");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"balance\":125", "no compute on failed if");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":-25}},"
        "\"if\":[{\"field\":\"balance\",\"op\":\"gte\",\"value\":100}]}",
        &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "condition passes");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"balance\":100", "computed under condition");
    free(resp); resp = NULL;

    /* 8. Computed + return_record agree. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"balance\":{\"$incr\":1}},"
        "\"return_record\":true}", &resp);
    ASSERT_CONTAINS(resp, "\"record\":", "record returned");
    ASSERT_CONTAINS(resp, "\"balance\":101", "record shows computed value");
    free(resp); resp = NULL;

    /* 9. D8 boundary — computed spans outside single update reject. */
    tc_request(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c3\",\"value\":{\"balance\":{\"$incr\":1}}}", &resp);
    ASSERT_CONTAINS(resp, "invalid record JSON", "insert rejected");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c3\"}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "c3 was never written");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"bulk-insert\",\"dir\":\"default\","
        "\"object\":\"cpp\",\"records\":[{\"key\":\"c4\","
        "\"value\":{\"balance\":{\"$incr\":1}}}]}", &resp);
    ASSERT_CONTAINS(resp, "\"errors\":1", "bulk-insert record rejected");
    free(resp); resp = NULL;
    /* Criteria bulk-update dropped: packed once refused criteria updates (now implemented, see test-bulk-update-criteria)
       (AUD-PACKED-BULKUPDATE). */

    /* 10. Negative int/short decode and decimal padding regressions. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"shares\":-1,\"tiny\":-1,\"price\":\"0.00\"}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"shares\":{\"$incr\":1},\"tiny\":{\"$incr\":1},"
        "\"price\":{\"$incr\":\"1.5\"},\"note\":\"{hello}\"},\"return_record\":true}", &resp);
    ASSERT_CONTAINS(resp, "\"shares\":0", "negative int increment");
    ASSERT_CONTAINS(resp, "\"tiny\":0", "negative short increment");
    ASSERT_CONTAINS(resp, "1.50", "fraction padded to scale");
    ASSERT_CONTAINS(resp, "{hello}", "varchar brace stays literal");
    free(resp); resp = NULL;

    /* Zero plus a delta far below half a cent, written with more
       fraction digits than the fast path can scale: stays 0.00. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":\"0.00\"}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":{\"$incr\":"
        "\"0.000069999999999999999999999999999999999999\"}},"
        "\"return_record\":true}", &resp);
    ASSERT_CONTAINS(resp, "\"price\":0.00",
                    "long-fraction increment rounds to zero");
    ASSERT_TRUE(resp && SAFE_STRSTR(resp, "0.01") == NULL,
                "long-fraction increment does not add a cent");
    free(resp); resp = NULL;

    /* 11. $copy source names are escaped — the error response stays
           valid JSON (a raw quote in the name must not break the wire). */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"bad\\\"name\"}}}",
        &resp);
    ASSERT_CONTAINS(resp, "error", "source name error rejected");
    ASSERT_TRUE(SAFE_STRSTR(resp, "bad\"name") == NULL,
                "no raw quote in error response");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"note\":\"after-esc\"}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "writer progress after escape error");
    free(resp); resp = NULL;

    /* 12. $copy onto a NULL destination rejects (D4: current NULL is an
           error for every computed op — copying would silently clear
           NULL). */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":null}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"balance\"}}}",
        &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "NULL destination rejected");
    ASSERT_CONTAINS(resp, "NULL computed target", "NULL destination named");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"mirror\":null", "mirror still NULL after reject");
    free(resp); resp = NULL;

    /* 13. New non-finite literals reject at the write boundary. Existing
           roots may still carry old NaN/Infinity bytes; the separate
           legacy fixture below preserves coverage of that $copy guard.
           Keep a finite-source $copy check here as well. */
    tc_request(tc,
        "{\"mode\":\"create-object\",\"declaration_layout\":\"packed\",\"dir\":\"default\",\"object\":\"cxp\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"s:double\",\"t:double\"]}",
        &resp);
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"cxp\","
        "\"key\":\"n1\",\"value\":{\"s\":NaN,\"t\":1}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "NaN seed rejected");
    ASSERT_CONTAINS(resp, "invalid record JSON", "NaN rejection is generic on packed");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"cxp\","
        "\"key\":\"n1\",\"value\":{\"s\":1.5,\"t\":1}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"inserted\"", "finite seed stored");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cxp\","
        "\"key\":\"n1\",\"value\":{\"s\":Infinity}}", &resp);
    ASSERT_CONTAINS(resp, "\"error\"", "Infinity update rejected");
    ASSERT_CONTAINS(resp, "invalid record JSON", "Infinity rejection is generic on packed");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cxp\","
                   "\"key\":\"n1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"t\":1", "target unchanged after NaN reject");
    ASSERT_CONTAINS(resp, "\"s\":1.5", "s unchanged after rejects");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cxp\","
        "\"key\":\"n1\",\"value\":{\"t\":{\"$copy\":\"s\"}}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\"", "finite $copy applied");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cxp\","
                   "\"key\":\"n1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"t\":1.5", "copy mirrored the finite source");
    free(resp); resp = NULL;

    /* 14. Per-record computed bulk update dropped: packed returns
       "invalid packed update" for the record (packed gap). The quoted brace
       case is kept. */
    tc_request(tc, "{\"mode\":\"bulk-update\",\"dir\":\"default\","
        "\"object\":\"cpp\",\"records\":[{\"key\":\"c1\","
        "\"value\":{\"note\":\"{quoted brace}\"}}]}", &resp);
    ASSERT_CONTAINS(resp, "\"updated\":1", "quoted brace bulk update applies");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"cpp\","
                   "\"key\":\"c1\"}", &resp);
    ASSERT_CONTAINS(resp, "\"note\":\"{quoted brace}\"",
                    "quoted brace stays literal in bulk");
    free(resp); resp = NULL;

    /* 15. Long $copy source names cannot break the wire: the raw message
           is formatted (and, if needed, truncated) first, and JSON
           escaping happens exactly once at emission. Pre-escaping the
           name and then truncating at err_buf's boundary used to cut an
           escape sequence in half, swallowing the response's closing
           quote and emitting invalid JSON. */
    {
        char req[1024]; size_t off = 0;
        int req_ok = tu_appendf(req, sizeof(req), &off,
            "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
            "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"") == 0;
        for (int i = 0; i < 200 && req_ok; i++)
            req_ok = tu_appendf(req, sizeof(req), &off, "\\\"") == 0;
        if (req_ok) req_ok = tu_appendf(req, sizeof(req), &off,
            "tail\"}}}") == 0;
        ASSERT_TRUE(req_ok, "build long-name $copy request");
        if (!req_ok) { tc_close(tc); test_env_stop(&env); return 1; }
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "malformed or incompatible computed value",
                        "long-name message is generic on packed");
        ASSERT_TRUE(resp && SAFE_STRSTR(resp, "\\\"}") == NULL,
                    "no dangling escape before the closing quote");
        free(resp); resp = NULL;
        tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
            "\"key\":\"c1\",\"value\":{\"note\":\"post-15\"}}", &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "writer healthy after long-name error");
        free(resp); resp = NULL;
    }

    /* 16. Per-record unparseable-probe skip dropped: packed reports an
       error for the record instead of a skip (packed gap). */

    /* 17. Escaping failure must fall back to a static error: raw
           client-controlled text never rides the wire, even when the
           escape itself fails (fault-injected over the test-control
           channel; the fallback replaces the whole message). */
    ASSERT_TRUE(test_env_ctl_set_json_escape_fail(&env, 1) == 0,
                "arm escape fault");
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"bad\\\"name\"}}}",
        &resp);
    ASSERT_CONTAINS(resp, "\"error\":\"update failed\"",
                    "static fallback on escape failure");
    ASSERT_TRUE(resp && SAFE_STRSTR(resp, "bad\"name") == NULL,
                "raw client text absent from fallback");
    free(resp); resp = NULL;
    ASSERT_TRUE(test_env_ctl_set_json_escape_fail(&env, 0) == 0,
                "clear escape fault");
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"note\":\"post-17\"}}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"updated\"", "writer healthy after fault");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"mirror\":{\"$copy\":\"bad\\\"name\"}}}",
        &resp);
    ASSERT_CONTAINS(resp, "malformed or incompatible computed value", "escape restored after fault cleared");
    ASSERT_TRUE(resp && SAFE_STRSTR(resp, "update failed") == NULL,
                "fallback no longer used after fault cleared");
    free(resp); resp = NULL;

    /* 18. Numeric $incr long-fraction / double-sign regressions.
           A delta with >38 fractional digits must not overflow the fast
           scaling divisor (SIGFPE) or round to a wrong stored value; a
           quoted delta with two signs must be rejected; and a bounded
           numeric field must still refuse >16,383 fractional digits. */
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":\"0.00\"}}", &resp);
    free(resp); resp = NULL;
    {
        static const int pads[] = {41, 80, 129};
        for (size_t pi = 0; pi < sizeof(pads)/sizeof(pads[0]); pi++) {
            char delta[256], req[1024];
            size_t d = 0;
            delta[d++] = '0'; delta[d++] = '.';
            for (int z = 0; z < pads[pi]; z++) delta[d++] = '0';
            delta[d++] = '1'; delta[d] = '\0';
            int n = snprintf(req, sizeof(req),
                "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
                "\"key\":\"c1\",\"value\":{\"price\":{\"$incr\":\"%s\"}}}",
                delta);
            ASSERT_TRUE(n > 0 && (size_t)n < sizeof(req), "build long-fraction $incr");
            if (n > 0 && (size_t)n < sizeof(req)) {
                tc_request(tc, req, &resp);
                ASSERT_CONTAINS(resp, "\"status\":\"updated\"",
                                "long-fraction $incr accepted");
                free(resp); resp = NULL;
                tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\","
                    "\"object\":\"cpp\",\"key\":\"c1\"}", &resp);
                ASSERT_CONTAINS(resp, "\"price\":0.00",
                                "long-fraction $incr stays 0.00");
                free(resp); resp = NULL;
            }
        }
    }
    tc_request(tc, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
        "\"key\":\"c1\",\"value\":{\"price\":\"10.00\"}}", &resp);
    free(resp); resp = NULL;
    {
        static const char *bad_signs[] = {"+-5", "-+5", "++5", "--5"};
        for (size_t si = 0; si < sizeof(bad_signs)/sizeof(bad_signs[0]); si++) {
            char req[512];
            int n = snprintf(req, sizeof(req),
                "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
                "\"key\":\"c1\",\"value\":{\"price\":{\"$incr\":\"%s\"}}}",
                bad_signs[si]);
            ASSERT_TRUE(n > 0 && (size_t)n < sizeof(req), "build double-sign $incr");
            if (n > 0 && (size_t)n < sizeof(req)) {
                tc_request(tc, req, &resp);
                ASSERT_CONTAINS(resp, "\"error\"", "double-sign $incr rejected");
                free(resp); resp = NULL;
            }
        }
        tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\","
            "\"object\":\"cpp\",\"key\":\"c1\"}", &resp);
        ASSERT_CONTAINS(resp, "\"price\":10.00", "double-sign left value unchanged");
        free(resp); resp = NULL;
    }
    {
        const int frac = 16384;
        size_t cap = (size_t)frac + 256;
        char *req = malloc(cap);
        ASSERT_NOT_NULL(req, "allocate over-wide fraction request");
        if (req) {
            size_t off = 0;
            int ok = tu_appendf(req, cap, &off,
                "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"cpp\","
                "\"key\":\"c1\",\"value\":{\"price\":\"0.") == 0;
            for (int z = 0; ok && z < frac; z++)
                ok = tu_appendf(req, cap, &off, "0") == 0;
            if (ok) ok = tu_appendf(req, cap, &off, "1\"}}") == 0;
            ASSERT_TRUE(ok, "build over-wide fraction request");
            if (ok) {
                tc_request(tc, req, &resp);
                ASSERT_CONTAINS(resp, "\"error\"",
                                "bounded numeric refuses >16383 fraction digits");
                free(resp); resp = NULL;
            }
            free(req);
        }
        tc_request(tc, "{\"mode\":\"get\",\"dir\":\"default\","
            "\"object\":\"cpp\",\"key\":\"c1\"}", &resp);
        ASSERT_CONTAINS(resp, "\"price\":10.00",
                        "over-wide fraction left value unchanged");
        free(resp); resp = NULL;
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-computed-update-packed", test_computed_update_packed_run)
