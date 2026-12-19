/* Keyset cursor walks over auto_key=uuid / auto_key=seq objects. The stored
 * key is raw bytes (16 for uuid, 8 big-endian for seq) but the cursor carries
 * the wire rendering (uuid text / decimal). The tie-break hashed whichever form
 * it was handed, so inside a tie group (every row has the same order_by value)
 * it compared a stored-key hash against a wire-text hash: rows were skipped or
 * repeated and a page-size-1 walk never advanced. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CA_ROWS 8
#define CA_MAX_PAGES 40

/* Copies the cursor object ({...}) from a find response into out. 0 on success. */
static int ca_extract_cursor(const char *resp, char *out, size_t cap) {
    const char *p = strstr(resp, "\"cursor\":");
    if (!p) return -1;
    p += 9;
    if (*p != '{') return -1;
    int depth = 0;
    size_t n = 0;
    for (; *p && n + 1 < cap; p++) {
        out[n++] = *p;
        if (*p == '{') depth++;
        else if (*p == '}' && --depth == 0) { out[n] = 0; return 0; }
    }
    return -1;
}

/* Counts the rows before the cursor object (keys only occur as "key":"). */
static int ca_count_rows(const char *resp) {
    const char *end = strstr(resp, "\"cursor\":");
    int n = 0;
    for (const char *p = resp; (p = strstr(p, "\"key\":\"")) && (!end || p < end); p += 7) n++;
    return n;
}

/* Returns rows seen (-1 on a request error, -2 when the walk never ends). */
static int ca_walk(TestClient *tc, const char *obj, int page, int desc, int *dups) {
    char cursor[512] = "null";
    char seen[CA_ROWS * 4][48];
    int nseen = 0;
    *dups = 0;
    for (int pages = 0; pages < CA_MAX_PAGES; pages++) {
        char req[1024], *resp = NULL;
        snprintf(req, sizeof req,
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"g\",\"op\":\"gte\",\"value\":0}],"
            "\"order_by\":\"g%s\",\"limit\":%d,\"cursor\":%s}",
            obj, desc ? ":desc" : "", page, cursor);
        tc_request(tc, req, &resp);
        if (!resp || strstr(resp, "\"error\"")) { free(resp); return -1; }
        int rows = ca_count_rows(resp);
        const char *p = resp;
        const char *end = strstr(resp, "\"cursor\":");
        for (int i = 0; i < rows; i++) {
            p = strstr(p, "\"key\":\"") + 7;
            char key[48]; size_t k = 0;
            while (*p && *p != '"' && k < sizeof key - 1) key[k++] = *p++;
            key[k] = 0;
            for (int j = 0; j < nseen; j++) if (strcmp(seen[j], key) == 0) (*dups)++;
            if (nseen < CA_ROWS * 4) snprintf(seen[nseen++], sizeof seen[0], "%s", key);
        }
        (void)end;
        int more = rows > 0 && ca_extract_cursor(resp, cursor, sizeof cursor) == 0;
        free(resp);
        if (!more) return nseen;
    }
    return -2;
}

static int test_cursor_autokey_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;

    static const char *kinds[][2] = { { "u", "\"auto_key\":\"uuid\"" },
                                      { "s", "\"auto_key\":\"seq(ca_seq)\"" } };
    for (int k = 0; k < 2; k++) {
        char req[512];
        snprintf(req, sizeof req,
                 "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"%s\",\"splits\":8,"
                 "\"max_key\":16,\"fields\":[\"g:int\"],\"indexes\":[\"g\"],%s}",
                 kinds[k][0], kinds[k][1]);
        tc_request(tc, req, &resp); free(resp); resp = NULL;
        for (int i = 0; i < CA_ROWS; i++) {
            snprintf(req, sizeof req,
                     "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"%s\",\"value\":{\"g\":7}}",
                     kinds[k][0]);
            tc_request(tc, req, &resp); free(resp); resp = NULL;
        }
        for (int page = 1; page <= 3; page++) {
            for (int desc = 0; desc <= 1; desc++) {
                int dups = 0;
                int n = ca_walk(tc, kinds[k][0], page, desc, &dups);
                char what[96];
                snprintf(what, sizeof what, "%s page=%d %s: every row once, walk ends",
                         kinds[k][1], page, desc ? "desc" : "asc");
                ASSERT_TRUE(n == CA_ROWS && dups == 0, what);
            }
        }
        /* A cursor whose key is not a valid key for this object fails closed. */
        snprintf(req, sizeof req,
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\","
            "\"criteria\":[{\"field\":\"g\",\"op\":\"gte\",\"value\":0}],\"order_by\":\"g\",\"limit\":2,"
            "\"cursor\":{\"g\":\"7\",\"tiers\":[0],\"key\":\"not-a-valid-key\"}}", kinds[k][0]);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\""), "malformed cursor key is refused, not mis-seeked");
        free(resp); resp = NULL;
    }
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cursor-autokey", test_cursor_autokey_run)
