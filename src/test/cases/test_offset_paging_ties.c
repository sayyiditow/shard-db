/* src/test/cases/test_offset_paging_ties.c
 * FC-2 / D3: buffered ordered finds tie-break on key hash then key bytes
 * in the sort direction, so offset paging is deterministic across pages and
 * across repeated requests. Unordered finds are intentionally not tested.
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

#define PT_ROWS 300

static int parse_keys(const char *resp, int *seen, int *out_n) {
    if (!resp || strstr(resp, "\"error\"")) return -1;
    const char *p = resp;
    int n = 0;
    while ((p = strstr(p, "\"key\":\"")) != NULL) {
        p += strlen("\"key\":\"");
        const char *e = strchr(p, '"');
        if (!e) return -1;
        int idx = -1;
        if (sscanf(p, "k%d", &idx) != 1 || idx < 0 || idx >= PT_ROWS) return -1;
        if (seen[idx]) return -2;
        seen[idx] = 1;
        n++;
        p = e;
    }
    *out_n = n;
    return 0;
}

static int fetch_page(TestClient *tc, const char *obj, const char *order_by_json,
                      const char *order, int off, int lim, int *keys_out, int *n_out) {
    char req[1024];
    snprintf(req, sizeof(req),
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"%s\",\"criteria\":[],"
        "\"order_by\":%s,\"order\":\"%s\",\"offset\":%d,\"limit\":%d}",
        obj, order_by_json, order, off, lim);
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0) { free(resp); return -1; }
    int seen[PT_ROWS]; memset(seen, 0, sizeof(seen));
    int n = 0;
    int rc = parse_keys(resp, seen, &n);
    free(resp);
    if (rc != 0) return rc;
    int k = 0;
    for (int i = 0; i < PT_ROWS; i++) if (seen[i]) keys_out[k++] = i;
    *n_out = n;
    return 0;
}

static int walk_pages(TestClient *tc, const char *obj, const char *order_by_json,
                      const char *order, int lim, const char *desc) {
    int seen[PT_ROWS]; memset(seen, 0, sizeof(seen));
    int total = 0, off = 0;
    char msg[256];
    for (int guard = 0; guard < PT_ROWS + 2; guard++) {
        int page[PT_ROWS]; int n = 0;
        if (fetch_page(tc, obj, order_by_json, order, off, lim, page, &n) != 0) {
            snprintf(msg, sizeof(msg), "%s: page error at offset %d", desc, off);
            ASSERT_TRUE(0, msg);
            return 1;
        }
        /* Repeat the same request three times: identical page. */
        for (int r = 0; r < 2; r++) {
            int page2[PT_ROWS]; int n2 = 0;
            if (fetch_page(tc, obj, order_by_json, order, off, lim, page2, &n2) != 0 ||
                n2 != n || memcmp(page, page2, (size_t)n * sizeof(int)) != 0) {
                snprintf(msg, sizeof(msg), "%s: unstable repeat at offset %d", desc, off);
                ASSERT_TRUE(0, msg);
                return 1;
            }
        }
        for (int i = 0; i < n; i++) {
            if (seen[page[i]]) {
                snprintf(msg, sizeof(msg), "%s: duplicate key k%d at offset %d", desc, page[i], off);
                ASSERT_TRUE(0, msg);
                return 1;
            }
            seen[page[i]] = 1;
        }
        total += n;
        if (n < lim) break;
        off += lim;
    }
    if (total != PT_ROWS) {
        snprintf(msg, sizeof(msg), "%s: got %d rows want %d", desc, total, PT_ROWS);
        ASSERT_TRUE(0, msg);
        return 1;
    }
    return 0;
}

static int test_offset_paging_ties_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-offset-paging-ties: daemon spawn failed\n");
        return 1;
    }
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;

    const char *objs[3] = { "pt_u", "pt_i", "pt_sw" };
    const char *idxs[3] = { "", ",\"indexes\":[\"n\"]", "" };
    for (int o = 0; o < 3; o++) {
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"%s\","
            "\"splits\":8,\"max_key\":8,\"fields\":[\"n:int\",\"s:varchar:8\"]%s}",
            objs[o], idxs[o]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
        free(resp); resp = NULL;
    }
    for (int o = 0; o < 3; o++) {
        char *body = malloc(PT_ROWS * 80 + 64);
        size_t off = 0;
        if (!body) { tc_close(tc); test_env_stop(&env); return 1; }
        for (int i = 0; i < PT_ROWS; i++) {
            int n = snprintf(body + off, PT_ROWS * 80 + 64 - off,
                "%s{\"key\":\"k%03d\",\"value\":{\"n\":%d,\"s\":\"%s\"}}",
                i ? "," : "", i, (i * 17) % 23, (i % 3 == 0) ? "a" : "b");
            off += (size_t)n;
        }
        char *req = malloc(off + 512);
        if (!req) { free(body); tc_close(tc); test_env_stop(&env); return 1; }
        snprintf(req, off + 512,
            "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"%s\",\"records\":[%s]}",
            objs[o], body);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "bulk insert ok");
        free(resp); resp = NULL;
        free(req); free(body);
    }

    const char *orders[2] = { "asc", "desc" };
    const int lims[3] = { 37, 41, 100 };
    const char *order_fields[2] = { "\"n\"", "[\"n\",\"s\"]" };
    for (int oi = 0; oi < 2; oi++) {
        for (int fi = 0; fi < 2; fi++) {
            for (int di = 0; di < 2; di++) {
                for (int li = 0; li < 3; li++) {
                    char desc[160];
                    snprintf(desc, sizeof(desc), "%s %s %s limit %d",
                             objs[oi], order_fields[fi], orders[di], lims[li]);
                    if (walk_pages(tc, objs[oi], order_fields[fi], orders[di],
                                   lims[li], desc))
                        goto done;
                }
            }
        }
    }

    /* Mid-walk path switch: page 1 buffered, then add an index on n so the
     * remaining desc pages use the indexed ordered walk. The combined walk
     * must still visit every key once. */
    {
        int seen[PT_ROWS]; memset(seen, 0, sizeof(seen));
        int page[PT_ROWS]; int n = 0;
        if (fetch_page(tc, "pt_sw", "\"n\"", "desc", 0, 37, page, &n) != 0) {
            ASSERT_TRUE(0, "switch page 1");
            goto done;
        }
        for (int i = 0; i < n; i++) seen[page[i]] = 1;
        int total = n;
        tc_request(tc,
            "{\"mode\":\"add-index\",\"dir\":\"a\",\"object\":\"pt_sw\",\"field\":\"n\"}",
            &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "add-index mid-walk");
        free(resp); resp = NULL;
        int off = 37;
        for (int guard = 0; guard < PT_ROWS; guard++) {
            if (fetch_page(tc, "pt_sw", "\"n\"", "desc", off, 37, page, &n) != 0) {
                ASSERT_TRUE(0, "switch later page error");
                goto done;
            }
            for (int i = 0; i < n; i++) {
                if (seen[page[i]]) {
                    char msg[128];
                    snprintf(msg, sizeof(msg), "switch duplicate key k%d at offset %d",
                             page[i], off);
                    ASSERT_TRUE(0, msg);
                    goto done;
                }
                seen[page[i]] = 1;
            }
            total += n;
            if (n < 37) break;
            off += 37;
        }
        ASSERT_EQ_INT(total, PT_ROWS, "switch: every key seen once");
    }

done:
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-offset-paging-ties", test_offset_paging_ties_run)
