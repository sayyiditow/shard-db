/* IDX-1: spill reader value buffer must hold BT_MAX_VAL_LEN (544) bytes,
 * so reindex and add-index work for indexed varchars up to the 543-byte
 * payload cap (tier byte + payload <= 544) and 544 is refused at insert. */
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

static int extract_cursor_json(const char *resp, char *out, size_t out_sz) {
    if (!resp) return 0;
    const char *p = SAFE_STRSTR(resp, "\"cursor\":{");
    if (!p) return 0;
    p += strlen("\"cursor\":");
    const char *start = p;
    int depth = 0;
    const char *c = p;
    while (*c) {
        if (*c == '{') depth++;
        else if (*c == '}') { depth--; if (depth == 0) { c++; break; } }
        c++;
    }
    size_t n = (size_t)(c - start);
    if (n + 1 > out_sz) return 0;
    memcpy(out, start, n);
    out[n] = '\0';
    return 1;
}

static void row_key_list(const char *resp, char keys[][16], int *n, int maxn) {
    if (!resp) return;
    const char *rows = strstr(resp, "\"rows\":");
    if (!rows) return;
    const char *end = strstr(rows, "\"cursor\":");
    if (!end) end = resp + strlen(resp);
    const char *p = rows;
    while ((p = strstr(p, "\"key\":\"")) != NULL && p < end) {
        p += strlen("\"key\":\"");
        const char *e = strchr(p, '"');
        if (!e || e > end) break;
        size_t len = (size_t)(e - p);
        if (*n < maxn && len < 16) {
            memcpy(keys[*n], p, len);
            keys[*n][len] = '\0';
            (*n)++;
        }
        p = e + 1;
    }
}

static int test_reindex_long_varchar_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"lv\"}", &resp);
    free(resp); resp = NULL;

    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"lv\",\"object\":\"obj\","
        "\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"tag:varchar:600\",\"alt:varchar:600\"],"
        "\"indexes\":[\"tag\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create object");
    free(resp); resp = NULL;

    const int lens[] = {255, 256, 257, 300, 543};
    char values[5][601];
    char keys[5][16] = {"k255", "k256", "k257", "k300", "k543"};
    for (int i = 0; i < 5; i++) {
        memset(values[i], 'a' + i, (size_t)lens[i]);
        values[i][lens[i]] = '\0';
        char req[4096];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"key\":\"%s\",\"value\":{\"tag\":\"%s\",\"alt\":\"%s\"}}",
            keys[i], values[i], values[i]);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                    "insert long varchar row");
        free(resp); resp = NULL;
    }
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"lv\",\"object\":\"obj\","
        "\"key\":\"ks0\",\"value\":{\"tag\":\"s0\",\"alt\":\"s0\"}}", &resp);
    free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"lv\",\"object\":\"obj\","
        "\"key\":\"ks1\",\"value\":{\"tag\":\"s1\",\"alt\":\"s1\"}}", &resp);
    free(resp); resp = NULL;

    /* 544-byte payload + tier byte exceeds ORDERED_KEY_CAP 544: refused. */
    {
        char too_long[601];
        memset(too_long, 'z', 544);
        too_long[544] = '\0';
        char req[4096];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"key\":\"k544\",\"value\":{\"tag\":\"%s\",\"alt\":\"%s\"}}",
            too_long, too_long);
        tc_request(tc, req, &resp);
        ASSERT_TRUE(resp && strstr(resp, "\"error\"") != NULL,
                    "544-byte indexed varchar refused at insert");
        free(resp); resp = NULL;
        tc_request(tc,
            "{\"mode\":\"exists\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"key\":\"k544\"}", &resp);
        ASSERT_CONTAINS(resp, "false", "refused 544 row not stored");
        free(resp); resp = NULL;
    }

    tc_request(tc, "{\"mode\":\"reindex\",\"dir\":\"lv\",\"object\":\"obj\"}", &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                "reindex with long indexed varchars succeeds");
    if (resp && strstr(resp, "\"error\"")) TAP_DIAG("# reindex response: %s\n", resp);
    free(resp); resp = NULL;

    for (int i = 0; i < 5; i++) {
        char req[4096];
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"%s\"}]}",
            values[i]);
        tc_request(tc, req, &resp);
        ASSERT_EQ_INT(tu_parse_count(resp), 1, "post-reindex eq finds long value");
        free(resp); resp = NULL;
        snprintf(req, sizeof(req),
            "{\"mode\":\"find\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"%s\"}],"
            "\"limit\":10}", values[i]);
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, keys[i], "post-reindex eq returns its key");
        free(resp); resp = NULL;
    }

    tc_request(tc,
        "{\"mode\":\"add-index\",\"dir\":\"lv\",\"object\":\"obj\",\"field\":\"alt\"}",
        &resp);
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                "add-index on long varchar column succeeds");
    if (resp && strstr(resp, "\"error\"")) TAP_DIAG("# add-index response: %s\n", resp);
    free(resp); resp = NULL;

    for (int i = 0; i < 5; i++) {
        char req[4096];
        snprintf(req, sizeof(req),
            "{\"mode\":\"count\",\"dir\":\"lv\",\"object\":\"obj\","
            "\"criteria\":[{\"field\":\"alt\",\"op\":\"eq\",\"value\":\"%s\"}]}",
            values[i]);
        tc_request(tc, req, &resp);
        ASSERT_EQ_INT(tu_parse_count(resp), 1, "post-add-index eq finds long value");
        free(resp); resp = NULL;
    }

    /* Cursor walk over the indexed long-varchar field returns all 7 rows once. */
    {
        char keys_seen[32][16];
        int nseen = 0;
        char cursor[4096] = "null";
        const char *expected[] = {"k255", "k256", "k257", "k300", "k543", "ks0", "ks1"};
        int pages = 0;
        for (; pages < 20; pages++) {
            char req[8192];
            snprintf(req, sizeof(req),
                "{\"mode\":\"find\",\"dir\":\"lv\",\"object\":\"obj\","
                "\"criteria\":[],\"order_by\":\"tag\",\"order\":\"asc\","
                "\"limit\":3,\"cursor\":%s}", cursor);
            tc_request(tc, req, &resp);
            ASSERT_TRUE(resp && strstr(resp, "\"error\"") == NULL,
                        "cursor page has no error");
            row_key_list(resp, keys_seen, &nseen, 32);
            char next[4096];
            if (extract_cursor_json(resp, next, sizeof(next))) {
                snprintf(cursor, sizeof(cursor), "%s", next);
                free(resp); resp = NULL;
            } else if (resp && strstr(resp, "\"cursor\":null")) {
                free(resp); resp = NULL;
                break;
            } else {
                free(resp); resp = NULL;
                break;
            }
        }
        ASSERT_EQ_INT(nseen, 7, "cursor walk returned every row");
        for (int i = 0; i < 7; i++) {
            int count = 0;
            for (int j = 0; j < nseen; j++)
                if (strcmp(keys_seen[j], expected[i]) == 0) count++;
            ASSERT_EQ_INT(count, 1, "cursor walk row appears exactly once");
        }
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-reindex-long-varchar", test_reindex_long_varchar_run)
