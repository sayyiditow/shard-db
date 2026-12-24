/* A cursor find must not build a prefilter KeySet that is certain to be
 * discarded: a saturated, estimable, non-trigram, non-bitmap single seed whose
 * N/8 budget already reaches the keyset cap. The predicate and the call site
 * (a TEST_BUILD skip counter) are pinned directly; unestimable seeds, seeds
 * below the cap and requests for a total must still build the set; and the
 * pages must still equal the non-cursor ordered result in both directions. */
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>

extern void set_ordered_find_keyset_max_for_test(size_t v);
extern int cursor_prefilter_wasted_for_test(const char *db_root, const char *object,
                                            const char *criteria_json,
                                            const char *order_by, int limit);

#define CPS_N 400

static int cps_row(int i, char *key, size_t kcap, char *val, size_t vcap, void *ctx) {
    (void)ctx;
    snprintf(key, kcap, "k%04d", i);
    snprintf(val, vcap, "{\"a\":\"%s\",\"score\":%d,\"t\":\"tx%d\"}", (i % 2) ? "x" : "y", i, i);
    return 0;
}

/* Append every `"key":"..."` in resp[0..end) to out as "k;" tokens. */
static void cps_collect(const char *resp, const char *end, char *out, size_t cap) {
    const char *p = resp;
    size_t n = strlen(out);
    while ((p = strstr(p, "\"key\":\"")) != NULL && p < end) {
        p += 7;
        const char *q = strchr(p, '"');
        if (!q || q >= end) break;
        size_t l = (size_t)(q - p);
        if (n + l + 2 >= cap) return;
        memcpy(out + n, p, l); n += l; out[n++] = ';'; out[n] = 0;
        p = q;
    }
}

static int cps_paged(TestClient *tc, const char *crit, const char *dir, char *out, size_t cap) {
    char cursor[256] = "null", req[1024];
    out[0] = 0;
    for (int page = 0; page < 200; page++) {
        char *resp = NULL;
        snprintf(req, sizeof req,
            "{\"mode\":\"find\",\"dir\":\"c\",\"object\":\"ob\",\"criteria\":%s,"
            "\"order_by\":\"score\",\"order\":\"%s\",\"limit\":37,\"cursor\":%s}", crit, dir, cursor);
        if (tc_request(tc, req, &resp) != 0 || !resp) return -1;
        const char *cur = strstr(resp, "\"cursor\":");
        const char *end = cur ? cur : resp + strlen(resp);
        cps_collect(resp, end, out, cap);
        int more = cur && strncmp(cur + 9, "null", 4) != 0 && cur[9] == '{';
        if (more) {
            const char *close = strchr(cur + 9, '}');
            size_t l = close ? (size_t)(close - (cur + 9)) + 1 : 0;
            if (!l || l >= sizeof cursor) { free(resp); return -1; }
            memcpy(cursor, cur + 9, l); cursor[l] = 0;
        }
        free(resp);
        if (!more) return 0;
    }
    return -1;
}

static int cps_plain(TestClient *tc, const char *crit, const char *dir, char *out, size_t cap) {
    char req[1024];
    char *resp = NULL;
    out[0] = 0;
    snprintf(req, sizeof req,
        "{\"mode\":\"find\",\"dir\":\"c\",\"object\":\"ob\",\"criteria\":%s,"
        "\"order_by\":\"score\",\"order\":\"%s\",\"limit\":1000}", crit, dir);
    if (tc_request(tc, req, &resp) != 0 || !resp) return -1;
    cps_collect(resp, resp + strlen(resp), out, cap);
    free(resp);
    return 0;
}

static int test_cursor_prefilter_skip(void) {
    TestEnv env; TestClient *tc; char *resp = NULL;
    if (test_env_start(&env) != 0) { ASSERT_TRUE(0, "spawn"); return 1; }
    TestClientCfg cfg = { .port = env.port };
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"c\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"c\",\"object\":\"ob\",\"splits\":8,\"max_key\":16,"
        "\"fields\":[\"a:varchar:4\",\"score:int\",\"t:varchar:16\"],\"indexes\":[\"score\",\"a:bitmap\",\"t\"]}", &resp);
    ASSERT_CONTAINS(resp, "\"status\":\"created\"", "create"); free(resp); resp = NULL;
    ASSERT_EQ_INT(tc_bulk_insert(tc, "c", "ob", CPS_N, cps_row, NULL), 0, "load");

    const char *broad = "[{\"field\":\"score\",\"op\":\"gt\",\"value\":\"20\"}]";
    const char *narrow = "[{\"field\":\"score\",\"op\":\"lt\",\"value\":\"5\"}]";
    const char *bitmap = "[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"x\"}]";
    const char *unest = "[{\"field\":\"t\",\"op\":\"contains\",\"value\":\"x39\"}]";

    /* N=400 -> budget 50. Default cap (100000) is above it: nothing is skipped. */
    ASSERT_EQ_INT(cursor_prefilter_wasted_for_test(env.db_root, "c/ob", broad, "score", 37), 0,
                  "budget below the keyset cap: the set may be used, so it is built");
    set_ordered_find_keyset_max_for_test(20);   /* this process: the plan hook */
    ASSERT_EQ_INT(test_env_ctl_set_keyset_max(&env, 20), 0, "daemon cap lowered");
    ASSERT_EQ_INT(cursor_prefilter_wasted_for_test(env.db_root, "c/ob", broad, "score", 37), 1,
                  "saturated btree seed, budget reaches the cap: prefilter skipped");
    ASSERT_EQ_INT(cursor_prefilter_wasted_for_test(env.db_root, "c/ob", narrow, "score", 37), 0,
                  "selective btree range (not saturated): prefilter still built");
    ASSERT_EQ_INT(cursor_prefilter_wasted_for_test(env.db_root, "c/ob", bitmap, "score", 37), 0,
                  "bitmap seed: not skipped");
    ASSERT_EQ_INT(cursor_prefilter_wasted_for_test(env.db_root, "c/ob", unest, "score", 37), 0,
                  "unestimable seed (btree contains): not skipped");

    /* The call site: the counter moves for a broad cursor find, not with a total. */
    long before = test_env_ctl_get_cursor_prefilter_skips(&env);
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"c\",\"object\":\"ob\",\"criteria\":[{\"field\":\"score\",\"op\":\"gt\",\"value\":\"20\"}],"
        "\"order_by\":\"score\",\"limit\":5,\"cursor\":null}", &resp);
    ASSERT_CONTAINS(resp, "\"rows\":", "broad cursor find answers"); free(resp); resp = NULL;
    ASSERT_EQ_INT((int)(test_env_ctl_get_cursor_prefilter_skips(&env) - before), 1, "cursor path skipped the build once");
    tc_request(tc,
        "{\"mode\":\"find\",\"dir\":\"c\",\"object\":\"ob\",\"criteria\":[{\"field\":\"score\",\"op\":\"gt\",\"value\":\"20\"}],"
        "\"order_by\":\"score\",\"limit\":5,\"cursor\":null,\"total\":true}", &resp);
    ASSERT_CONTAINS(resp, "\"total\":379", "cursor total unchanged (scores 21..399)"); free(resp); resp = NULL;
    ASSERT_EQ_INT((int)(test_env_ctl_get_cursor_prefilter_skips(&env) - before), 1, "a requested total does not skip");

    static char a[40000], b[40000];
    for (int d = 0; d < 2; d++) {
        const char *dir = d ? "desc" : "asc";
        ASSERT_EQ_INT(cps_paged(tc, broad, dir, a, sizeof a), 0, "paged broad");
        ASSERT_EQ_INT(cps_plain(tc, broad, dir, b, sizeof b), 0, "plain broad");
        ASSERT_TRUE(a[0] && strcmp(a, b) == 0, "cursor pages equal the non-cursor ordered result (broad)");
        ASSERT_EQ_INT(cps_paged(tc, narrow, dir, a, sizeof a), 0, "paged narrow");
        ASSERT_EQ_INT(cps_plain(tc, narrow, dir, b, sizeof b), 0, "plain narrow");
        ASSERT_TRUE(a[0] && strcmp(a, b) == 0, "cursor pages equal the non-cursor ordered result (narrow)");
    }

    /* A pure-OR find with a limit stops its index walks once the candidate set
       holds offset+limit keys; the shard walks of one OR leg run concurrently,
       so the stop count must never overshoot: every page must be full. This
       loop catches an overcount that stops the walks early; a lost-update or
       double-count RACE needs two shard threads to overlap on the very first
       insert, which only the TSan gate reliably reports. Both legs
       are ranges on a multi-shard btree, 400 rows, 150 matches per leg. */
    {
        int short_pages = 0;
        for (int it = 0; it < 60; it++) {
            tc_request(tc,
                "{\"mode\":\"find\",\"dir\":\"c\",\"object\":\"ob\",\"criteria\":[{\"or\":["
                "{\"field\":\"score\",\"op\":\"lt\",\"value\":\"150\"},"
                "{\"field\":\"score\",\"op\":\"gt\",\"value\":\"249\"}]}],\"limit\":37}", &resp);
            int rows = 0;
            for (const char *q = resp; q && (q = strstr(q, "\"key\":\"")) != NULL; q += 7) rows++;
            if (rows != 37) short_pages++;
            free(resp); resp = NULL;
        }
        ASSERT_EQ_INT(short_pages, 0, "OR find with limit returns a full page every time");
    }

    set_ordered_find_keyset_max_for_test(100000);
    test_env_ctl_set_keyset_max(&env, 100000);
    tc_close(tc); test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cursor-prefilter-skip", test_cursor_prefilter_skip)
