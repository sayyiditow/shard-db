/* Joins driven by a full scan look up the joined rows with no keyfile or
 * segment held (the lock-rule check aborts otherwise) and return the same rows
 * as the indexed-driver join. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "shard_db.h"
#include "shard_test_ctl.h"
#include "bappend.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NROWS 60

static char *run_req(ShardDb *db, const char *req) {
    char *out = NULL;
    size_t len = 0;
    shard_db_query(db, req, &out, &len);
    return out;
}

static int req_ok(ShardDb *db, const char *req) {
    char *out = run_req(db, req);
    int ok = out && !strstr(out, "\"error\"");
    if (!ok) printf("# %s -> %.300s\n", req, out ? out : "(no reply)");
    shard_db_free_result(out);
    return ok;
}

static int str_cmp(const void *a, const void *b) {
    return strcmp(*(char *const *)a, *(char *const *)b);
}

/* Rows of a tabular reply, sorted, one per line. Returns the row count. */
static int sorted_rows(const char *reply, int csv, char *out, size_t cap) {
    char *copy = strdup(reply), *rows[NROWS * 2];
    int n = 0;
    out[0] = '\0';
    char *p = copy;
    if (!csv) {
        p = strstr(copy, "\"rows\":[");
        if (!p) { free(copy); return -1; }
        p += strlen("\"rows\":[");
    } else {
        p = strchr(copy, '\n');        /* header */
        if (p) p++;
    }
    while (p && *p && n < NROWS * 2) {
        char *end;
        if (csv) {
            end = strchr(p, '\n');
            if (end) *end = '\0';
            if (*p) rows[n++] = p;
            p = end ? end + 1 : NULL;
        } else {
            if (*p != '[') break;
            end = strchr(p, ']');
            if (!end) break;
            *end = '\0';
            rows[n++] = p + 1;
            p = end[1] == ',' ? end + 2 : NULL;
        }
    }
    qsort(rows, (size_t)n, sizeof(rows[0]), str_cmp);
    size_t off = 0;
    for (int i = 0; i < n; i++) off = tappendf(out, cap, off, "%s\n", rows[i]);
    free(copy);
    return n;
}

/* join of `driver` to `remote`, driver rows chosen by `field` = "x". */
static void join_req(char *req, size_t cap, const char *driver, const char *remote,
                     const char *field, const char *type, const char *tail) {
    snprintf(req, cap, "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"%s\","
        "\"criteria\":[{\"field\":\"%s\",\"op\":\"eq\",\"value\":\"x\"}],"
        "\"join\":[{\"object\":\"%s\",\"local\":\"ref\",\"remote\":\"key\","
        "\"as\":\"j\",\"type\":\"%s\",\"fields\":[\"name\"]}]%s}",
        driver, field, remote, type, tail);
}

typedef struct { ShardDb *db; int fired; } Between;

static void *update_d8(void *p) {
    req_ok(p, "{\"mode\":\"update\",\"dir\":\"default\",\"object\":\"js_d\","
        "\"key\":\"d8\",\"value\":{\"n\":\"changed\"}}");
    return NULL;
}

/* On its own thread: a request sets per-thread output state. The scan is
   waiting here with nothing locked, so the update completes. */
static void update_between(void *p) {
    Between *b = p;
    if (__atomic_fetch_add(&b->fired, 1, __ATOMIC_SEQ_CST)) return;
    pthread_t t;
    db_thread_create(&t, update_d8, b->db);   /* requests need 8 MB */
    pthread_join(t, NULL);
}

static int test_join_scan_run(void) {
    ShardDb *db = test_get_process_db();
    /* Stop only what this case started: later cases in the same process
       expect to find no pools (and fork). */
    int own_cpu = parallel_pool_size() == 0;
    if (own_cpu) parallel_pool_init(4);
    int own_io = parallel_io_pool_size() == 0;
    if (own_io) parallel_io_pool_init(4);
    char req[1024];
    static const char *const obj[2] = { "js_d", "js_t" };
    for (int o = 0; o < 2; o++) {
        snprintf(req, sizeof(req), "{\"mode\":\"create-object\",\"dir\":\"default\","
            "\"object\":\"%s\",\"splits\":4,\"max_key\":16,\"fields\":[\"ref:varchar:16\","
            "\"g:varchar:4\",\"gi:varchar:4\",\"name:varchar:16\",\"n:varchar:16\"],"
            "\"indexes\":[\"gi\"]}", obj[o]);
        ASSERT_TRUE(req_ok(db, req), "create");
    }
    for (int i = 0; i < NROWS; i++) {
        /* Every fifth reference has no target; some rows are filtered out. */
        const char *g = i % 7 ? "x" : "y";
        snprintf(req, sizeof(req), "{\"mode\":\"insert\",\"dir\":\"default\","
            "\"object\":\"js_d\",\"key\":\"d%d\",\"value\":{\"ref\":\"%s%d\",\"g\":\"%s\","
            "\"gi\":\"%s\",\"name\":\"dn%d\",\"n\":\"%d\"}}",
            i, i % 5 ? "t" : "none", i % 9, g, g, i, i);
        ASSERT_TRUE(req_ok(db, req), "driver row");
    }
    for (int i = 0; i < 9; i++) {
        snprintf(req, sizeof(req), "{\"mode\":\"insert\",\"dir\":\"default\","
            "\"object\":\"js_t\",\"key\":\"t%d\",\"value\":{\"name\":\"tn%d\"}}", i, i);
        ASSERT_TRUE(req_ok(db, req), "target row");
    }

    static char want[16384], got[16384];
    const char *const remotes[] = { "js_t", "js_d" };      /* js_d: self-join */
    const char *const types[] = { "inner", "left" };
    const char *const tails[] = { "", ",\"format\":\"csv\"", ",\"limit\":2000" };
    for (int r = 0; r < 2; r++) for (int t = 0; t < 2; t++) for (int f = 0; f < 3; f++) {
        int csv = f == 1;
        join_req(req, sizeof(req), "js_d", remotes[r], "gi", types[t], tails[f]);
        char *a = run_req(db, req);
        join_req(req, sizeof(req), "js_d", remotes[r], "g", types[t], tails[f]);
        char *b = run_req(db, req);
        int na = sorted_rows(a, csv, want, sizeof(want));
        int nb = sorted_rows(b, csv, got, sizeof(got));
        ASSERT_TRUE(na >= 0 && na == nb && strcmp(want, got) == 0, req);
        if (r == 0 && t == 1) ASSERT_EQ_INT(nb, NROWS - 9, "left join keeps every row");
        shard_db_free_result(a);
        shard_db_free_result(b);
    }

    join_req(req, sizeof(req), "js_d", "js_t", "g", "left", ",\"offset\":3,\"limit\":5");
    char *page = run_req(db, req);
    ASSERT_EQ_INT(sorted_rows(page, 0, got, sizeof(got)), 5, "offset and limit");
    shard_db_free_result(page);

    /* A budget that allows one row per chunk; a row updated between chunks
       still appears exactly once. */
    join_req(req, sizeof(req), "js_d", "js_t", "g", "left", "");
    size_t saved = g_query_buffer_max_bytes;
    g_query_buffer_max_bytes = 8192;
    Between between = { .db = db };
    shard_db_test_set_join_chunk_hook(update_between, &between);
    char *small = run_req(db, req);
    shard_db_test_set_join_chunk_hook(NULL, NULL);
    g_query_buffer_max_bytes = saved;
    ASSERT_TRUE(between.fired > 4, "several chunks");
    ASSERT_EQ_INT(sorted_rows(small, 0, got, sizeof(got)), NROWS - 9, "all rows, small budget");
    char *first = small ? strstr(small, "[\"d8\"") : NULL;
    ASSERT_TRUE(first && !strstr(first + 1, "[\"d8\""), "updated row appears once");
    shard_db_free_result(small);

    for (int o = 0; o < 2; o++) {
        snprintf(req, sizeof(req), "{\"mode\":\"drop-object\",\"dir\":\"default\","
            "\"object\":\"%s\"}", obj[o]);
        req_ok(db, req);
    }
    if (own_cpu) parallel_pool_shutdown();
    if (own_io) parallel_io_pool_shutdown();
    return t_ctx->failed;
}
TEST_REGISTER("test-join-scan", test_join_scan_run)
