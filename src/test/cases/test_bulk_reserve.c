/* src/test/cases/test_bulk_reserve.c
 *
 * Bulk reserve-upfront (docs/plans/2026-12-26-bulk-reserve-upfront.md).
 * A request that does not fit QUERY_BUFFER_MB is refused once, before any
 * record is written; the estimate covers the commit-time engine/index
 * memory; sampling is skipped when the schema-maximum estimate fits.
 * Runs in-process against the process-local ShardDb.
 */
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <errno.h>
#include <time.h>

#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include "shard_test_ctl.h"

#define DIR "brv"
#define MIB (1024ull * 1024ull)

static ShardDb *pdb;
static size_t saved_budget;

static void b_begin(size_t limit) {
    saved_budget = pdb->query_buffer_max_bytes;
    pdb->query_buffer_max_bytes = limit;
    shard_test_ctl_reset();
}
static void b_end(void) { pdb->query_buffer_max_bytes = saved_budget; }

static int pdb_req(const char *json, char **out) {
    char *r = NULL;
    if (tu_pdb_request(pdb, json, &r) != 0) { *out = NULL; return -1; }
    *out = r;
    return 0;
}
static int pdb_ok(size_t limit, const char *json, char **out, int *rc_out) {
    b_begin(limit);
    int rc = pdb_req(json, out);
    if (out && *out) {
        int bad = strstr(*out, "\"error\"") != NULL;
        if (rc_out) *rc_out = bad ? 1 : 0;
        b_end();
        return !bad && rc == 0;
    }
    if (rc_out) *rc_out = 1;
    b_end();
    return 0;
}
static void pdb_setup(void) {
    char *r = NULL;
    pdb_req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"plain\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"a:int\"]}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"auto\","
            "\"splits\":8,\"max_key\":16,"
            "\"fields\":[\"a:int\",\"p:varchar:2048\",\"ts:timestamp:auto_create\"]}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"idx\","
            "\"splits\":8,\"max_key\":16,"
            "\"fields\":[\"a:int\",\"s:varchar:64\",\"flag:bool\",\"body:varchar:128\"],"
            "\"indexes\":[\"a:btree\",\"s:btree\",\"flag:bitmap\",\"body:trigram\"]}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"samp\","
            "\"splits\":4,\"max_key\":16,"
            "\"fields\":[\"a:int\",\"p:varchar:65536\"]}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"grow\","
            "\"splits\":4,\"max_key\":16,"
            "\"fields\":[\"a:int\",\"p:varchar:2048\",\"ts:timestamp:auto_create\"]}", &r);
    shard_db_free_result(r); r = NULL;
    pdb_req("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"autobig\","
            "\"splits\":4,\"max_key\":16,"
            "\"fields\":[\"a:int\",\"p:varchar:1048576\",\"ts:timestamp:auto_create\"]}", &r);
    shard_db_free_result(r); r = NULL;
}

/* Build an array-form bulk insert/update request. pad>0 adds a padded
 * varchar field p. auto_ts=1 supplies the auto_create timestamp member. */
static char *build_bulk(const char *mode, const char *obj, size_t n, size_t pad, int auto_ts) {
    size_t cap = n * (pad + 128) + 512;
    char *b = malloc(cap); if (!b) return NULL;
    size_t u = 0;
    if (tu_appendf(b, cap, &u, "{\"mode\":\"%s\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"records\":[",
                   mode, obj)) { free(b); return NULL; }
    char *pb = pad ? malloc(pad + 1) : NULL;
    if (pad) { memset(pb, 'x', pad); pb[pad] = 0; }
    for (size_t i = 0; i < n; i++) {
        if (auto_ts) {
            if (tu_appendf(b, cap, &u, "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu,\"p\":\"%s\",\"ts\":1}}",
                           i ? "," : "", i, i, pb ? pb : "")) break;
        } else if (pad) {
            if (tu_appendf(b, cap, &u, "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu,\"p\":\"%s\"}}",
                           i ? "," : "", i, i, pb)) break;
        } else {
            if (tu_appendf(b, cap, &u, "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu}}",
                           i ? "," : "", i, i)) break;
        }
    }
    tu_appendf(b, cap, &u, "]}");
    free(pb);
    return b;
}

static void t_unindexed_fixed(void) {
    char *req = build_bulk("bulk-insert", "plain", 1000, 0, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(req, "plain build");
    int ok = pdb_ok(256 * MIB, req, &resp, &bad);
    size_t need = atomic_load(&g_shard_test_bulk_need);
    size_t est_e = atomic_load(&g_shard_test_bulk_est_engine);
    size_t est_i = atomic_load(&g_shard_test_bulk_est_index);
    size_t hwm_e = atomic_load(&g_shard_test_bulk_hwm_engine);
    size_t hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    unsigned long long samples = atomic_load(&g_shard_test_bulk_samples);
    TAP_DIAG("plain need=%zu est_e=%zu est_i=%zu hwm_e=%zu hwm_i=%zu samples=%llu resp=%.*s\n",
             need, est_e, est_i, hwm_e, hwm_i, samples, resp ? 90 : 0, resp ? resp : "");
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"inserted\":1000") != NULL,
                "plain insert commits all rows");
    ASSERT_TRUE(samples == 0, "unindexed insert does not sample");
    ASSERT_TRUE(est_e > 0 && hwm_e <= est_e, "plain engine hwm within estimate");
    ASSERT_TRUE(est_i == 0 && hwm_i == 0, "no index memory without indexes");
    ASSERT_TRUE(hwm_e > 0, "plain engine hwm recorded");
    /* Estimate within 3x on this fixed-width case (actual commit live peak
     * is the engine + index hwm; the estimate carries a small fixed slack). */
    ASSERT_TRUE(est_e <= 3 * (hwm_e ? hwm_e : 1), "plain estimate within 3x of engine hwm");
    free(resp); free(req);
}

/* The fixed floor of a one-row write, for the documented minimum budget. */
static void t_one_row_floor(void) {
    char *req = build_bulk("bulk-insert", "plain", 1, 0, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(req, "floor build");
    int ok = pdb_ok(1 * MIB, req, &resp, &bad);
    TAP_DIAG("floor need=%zu\n", (size_t)atomic_load(&g_shard_test_bulk_need));
    ASSERT_TRUE(ok && !bad, "a one-row insert fits a 1 MiB budget");
    free(resp); free(req);
}

static void t_indexed_kinds(void) {
    size_t n = 300;
    char *req = malloc(n * 256 + 512); size_t u = 0;
    ASSERT_NOT_NULL(req, "idx build");
    tu_appendf(req, n * 256 + 512, &u, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\","
               "\"object\":\"idx\",\"records\":[");
    char pad[64]; memset(pad, 'z', sizeof(pad) - 1); pad[sizeof(pad) - 1] = 0;
    for (size_t i = 0; i < n; i++)
        tu_appendf(req, n * 256 + 512, &u,
                   "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu,\"s\":\"s%zu\","
                   "\"flag\":%s,\"body\":\"haystack%zu%s\"}}",
                   i ? "," : "", i, i, i, (i & 1) ? "true" : "false", i, pad);
    tu_appendf(req, n * 256 + 512, &u, "]}");
    char *resp = NULL; int bad = 1;
    int ok = pdb_ok(256 * MIB, req, &resp, &bad);
    size_t est_e = atomic_load(&g_shard_test_bulk_est_engine);
    size_t est_i = atomic_load(&g_shard_test_bulk_est_index);
    size_t hwm_e = atomic_load(&g_shard_test_bulk_hwm_engine);
    size_t hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    unsigned long long samples = atomic_load(&g_shard_test_bulk_samples);
    TAP_DIAG("idx est_e=%zu est_i=%zu hwm_e=%zu hwm_i=%zu samples=%llu\n",
             est_e, est_i, hwm_e, hwm_i, samples);
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"inserted\":300") != NULL,
                "indexed insert of every index kind commits");
    ASSERT_TRUE(samples == 0, "fixed-width indexed insert that fits does not sample");
    ASSERT_TRUE(est_e > 0 && hwm_e <= est_e, "indexed engine hwm within estimate");
    ASSERT_TRUE(est_i > 0 && hwm_i <= est_i, "indexed index hwm within estimate");
    free(resp);
    /* Upsert the same keys back (update path, old+new staged). */
    free(req);
    req = malloc(n * 256 + 512);
    ASSERT_NOT_NULL(req, "idx upsert build");
    u = 0;
    tu_appendf(req, n * 256 + 512, &u, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\","
               "\"object\":\"idx\",\"records\":[");
    for (size_t i = 0; i < n; i++)
        tu_appendf(req, n * 256 + 512, &u,
                   "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu,\"s\":\"t%zu\","
                   "\"flag\":%s,\"body\":\"updated%zu\"}}",
                   i ? "," : "", i, i + 1, i, (i & 1) ? "false" : "true", i);
    tu_appendf(req, n * 256 + 512, &u, "]}");
    resp = NULL; bad = 1;
    ok = pdb_ok(256 * MIB, req, &resp, &bad);
    est_e = atomic_load(&g_shard_test_bulk_est_engine);
    est_i = atomic_load(&g_shard_test_bulk_est_index);
    hwm_e = atomic_load(&g_shard_test_bulk_hwm_engine);
    hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    TAP_DIAG("idx-upsert est_e=%zu est_i=%zu hwm_e=%zu hwm_i=%zu\n",
             est_e, est_i, hwm_e, hwm_i);
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"inserted\":0") != NULL,
                "indexed upsert commits");
    ASSERT_TRUE(est_e > 0 && hwm_e <= est_e, "upsert engine hwm within estimate");
    ASSERT_TRUE(est_i > 0 && hwm_i <= est_i, "upsert index hwm within estimate");
    free(resp); free(req);
}

static void t_update_and_sampling(void) {
    /* Seed small records into samp (large varchar schema). */
    char *seed = build_bulk("bulk-insert", "samp", 1000, 1, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(seed, "samp seed build");
    ASSERT_TRUE(pdb_ok(256 * MIB, seed, &resp, &bad), "samp seed commits");
    free(resp); resp = NULL; free(seed);

    char *upd = build_bulk("bulk-update", "samp", 1000, 1, 0);
    ASSERT_NOT_NULL(upd, "samp update build");
    int ok = pdb_ok(8 * MIB, upd, &resp, &bad);
    size_t est_e = atomic_load(&g_shard_test_bulk_est_engine);
    size_t hwm_e = atomic_load(&g_shard_test_bulk_hwm_engine);
    unsigned long long samples = atomic_load(&g_shard_test_bulk_samples);
    TAP_DIAG("samp est_e=%zu hwm_e=%zu samples=%llu resp=%.*s\n",
             est_e, hwm_e, samples, resp ? 100 : 0, resp ? resp : "");
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"updated\":1000") != NULL,
                "update commits every row after sampling");
    ASSERT_TRUE(samples > 0, "large schema max triggers old-size sampling");
    ASSERT_TRUE(est_e > 0 && hwm_e <= est_e, "sampled update engine hwm within estimate");
    free(resp); free(upd);
}

/* Fixed limit at which main reported partial success for this exact request:
 * 2688 KiB, N=2000, pad=512, auto_create schema. */
static void t_limit_clean_refusal(void) {
    char *req = build_bulk("bulk-insert", "auto", 2000, 512, 1);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(req, "auto build");
    int ok = pdb_ok(2688 * 1024, req, &resp, &bad);
    TAP_DIAG("limit refusal resp=%.*s\n", resp ? 180 : 0, resp ? resp : "");
    ASSERT_TRUE(!ok && bad, "request over the limit is refused");
    ASSERT_TRUE(resp && strstr(resp, "out of memory (query memory budget exceeded: needs about") != NULL,
                "refusal carries the new needed-size error text");
    ASSERT_TRUE(resp && strstr(resp, "\"inserted\"") == NULL, "refusal is not a partial success");
    free(resp); resp = NULL;
    char *cnt = NULL;
    pdb_req("{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"auto\"}", &cnt);
    ASSERT_TRUE(cnt && atoi(cnt) == 0, "nothing written by the refused request");
    free(cnt);
    /* A limit above the need commits every row. */
    resp = NULL; bad = 1;
    ok = pdb_ok(64 * MIB, req, &resp, &bad);
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"inserted\":2000") != NULL,
                "limit above the need commits every row");
    free(resp);
    /* One-row limit/12 auto_create insert and update-by-key of a record of
     * about limit/9 succeed at this fixed budget (1 MiB). */
    {
        size_t lim = 8 * MIB;
        size_t json_len = lim / 12;
        char *one = malloc(json_len + 256); size_t u = 0;
        ASSERT_NOT_NULL(one, "one-row build");
        tu_appendf(one, json_len + 256, &u,
                   "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"autobig\","
                   "\"records\":[{\"key\":\"one1\",\"value\":{\"a\":1,\"p\":\"");
        while (u < json_len - 80) one[u++] = 'y';
        tu_appendf(one, json_len + 256, &u, "\",\"ts\":1}}]}");
        resp = NULL; bad = 1;
        ok = pdb_ok(lim, one, &resp, &bad);
        ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"inserted\":1") != NULL,
                    "one-row auto_create insert with JSON about limit/12 succeeds");
        free(resp); free(one);
    }
    {
        size_t lim = 8 * MIB;
        size_t pad = lim / 9 - 8192;
        char *seed = malloc(pad + 512); size_t su = 0;
        ASSERT_NOT_NULL(seed, "seed build");
        tu_appendf(seed, pad + 512, &su,
                   "{\"mode\":\"insert\",\"dir\":\"" DIR "\",\"object\":\"autobig\","
                   "\"key\":\"k000000\",\"value\":{\"a\":1,\"ts\":1,\"p\":\"");
        char *sp = malloc(pad + 1); memset(sp, 'q', pad); sp[pad] = 0;
        tu_appendf(seed, pad + 512, &su, "%s\"}}", sp);
        free(sp);
        resp = NULL; bad = 1;
        ok = pdb_ok(lim, seed, &resp, &bad);
        TAP_DIAG("limit/9 seed resp=%.*s\n", resp ? 120 : 0, resp ? resp : "");
        ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"error\"") == NULL,
                    "seed record about limit/9");
        free(resp); free(seed);
        char *upd = malloc(pad + 256); size_t u = 0;
        ASSERT_NOT_NULL(upd, "update build");
        tu_appendf(upd, pad + 256, &u,
                   "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"autobig\","
                   "\"records\":[{\"key\":\"k000000\",\"value\":{\"a\":2}}]}");
        resp = NULL; bad = 1;
        ok = pdb_ok(lim, upd, &resp, &bad);
        TAP_DIAG("limit/9 update resp=%.*s\n", resp ? 160 : 0, resp ? resp : "");
        ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"updated\":1") != NULL,
                    "one-row update by key of a record about limit/9 succeeds");
        free(resp); free(upd);
    }
    free(req);
}

/* Concurrent gate: after the check passes, another writer grows the records;
 * the request commits every row with no memory accounting at commit time. */
typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int reached, release;
} GateCtx;
static GateCtx gate;
static void gate_fn(void *ctx) {
    GateCtx *g = ctx;
    pthread_mutex_lock(&g->mu);
    g->reached = 1;
    pthread_cond_broadcast(&g->cv);
    while (!g->release) pthread_cond_wait(&g->cv, &g->mu);
    pthread_mutex_unlock(&g->mu);
}
typedef struct { char *req; char *resp; int rc; } ReqThread;
static void *req_thread(void *arg) {
    ReqThread *t = arg;
    size_t out_len = 0;
    t->rc = shard_db_query(pdb, t->req, &t->resp, &out_len);
    return NULL;
}
static void t_concurrent_growth(void) {
    char *seed = build_bulk("bulk-insert", "grow", 100, 1, 1);
    char *resp = NULL; int bad = 1;
    ASSERT_TRUE(pdb_ok(256 * MIB, seed, &resp, &bad), "grow seed commits");
    free(resp); free(seed);
    /* Update 100 rows at a budget just above the need; gate after check. */
    size_t n = 100;
    char *upd = malloc(n * 96 + 512); size_t u = 0;
    ASSERT_NOT_NULL(upd, "grow update build");
    tu_appendf(upd, n * 96 + 512, &u, "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\","
               "\"object\":\"grow\",\"records\":[");
    for (size_t i = 0; i < n; i++)
        tu_appendf(upd, n * 96 + 512, &u,
                   "%s{\"key\":\"k%06zu\",\"value\":{\"a\":%zu}}",
                   i ? "," : "", i, i + 5);
    tu_appendf(upd, n * 96 + 512, &u, "]}");
    /* Learn the need from an identical run, then gate a run just above it. */
    resp = NULL; bad = 1;
    ASSERT_TRUE(pdb_ok(256 * MIB, upd, &resp, &bad), "grow dry sizing run commits");
    free(resp);
    size_t tight = atomic_load(&g_shard_test_bulk_need) + 256 * 1024;
    memset(&gate, 0, sizeof(gate));
    pthread_mutex_init(&gate.mu, NULL); pthread_cond_init(&gate.cv, NULL);
    b_begin(tight);
    shard_db_test_set_bulk_check_gate_hook(gate_fn, &gate);
    ReqThread rt = { .req = upd };
    pthread_t th;
    /* 8 MB stack like the daemon's threads: macOS defaults to 512 KB. */
    ASSERT_EQ_INT(db_thread_create(&th, req_thread, &rt), 0, "request thread starts");
    pthread_mutex_lock(&gate.mu);
    {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 5;
        while (!gate.reached) {
            if (pthread_cond_timedwait(&gate.cv, &gate.mu, &ts) == ETIMEDOUT) break;
        }
        ASSERT_TRUE(gate.reached, "request reached the check-to-execute gate");
    }
    pthread_mutex_unlock(&gate.mu);
    /* Another writer grows every record to ~1.5 KB while the request waits. */
    char *growpad = malloc(1600); memset(growpad, 'g', 1599); growpad[1599] = 0;
    for (size_t i = 0; i < n; i++) {
        char q[2400];
        snprintf(q, sizeof(q),
                 "{\"mode\":\"insert\",\"dir\":\"" DIR "\",\"object\":\"grow\","
                 "\"key\":\"k%06zu\",\"value\":{\"a\":%zu,\"p\":\"%s\",\"ts\":1}}",
                 i, i, growpad);
        char *r2 = NULL; pdb_req(q, &r2); shard_db_free_result(r2);
    }
    free(growpad);
    pthread_mutex_lock(&gate.mu); gate.release = 1;
    pthread_cond_broadcast(&gate.cv); pthread_mutex_unlock(&gate.mu);
    pthread_join(th, NULL);
    b_end();
    shard_db_test_set_bulk_check_gate_hook(NULL, NULL);
    pthread_mutex_destroy(&gate.mu); pthread_cond_destroy(&gate.cv);
    TAP_DIAG("grow resp=%.*s\n", rt.resp ? 120 : 0, rt.resp ? rt.resp : "");
    ASSERT_TRUE(rt.rc == 0 && rt.resp && strstr(rt.resp, "\"updated\":100") != NULL,
                "every row commits after concurrent growth");
    ASSERT_TRUE(rt.resp && strstr(rt.resp, "\"error\"") == NULL, "no error after concurrent growth");
    shard_db_free_result(rt.resp);
    free(upd);
}

static int count_of(const char *obj) {
    char q[160], *r = NULL;
    snprintf(q, sizeof(q), "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"%s\"}", obj);
    pdb_req(q, &r);
    int n = r ? atoi(r) : -1;
    shard_db_free_result(r);
    return n;
}
static void mk(const char *json) {
    char *r = NULL;
    pdb_req(json, &r);
    shard_db_free_result(r);
}

/* A CSV row that runs out of budget while being prebuilt must fail the whole
 * request, not be dropped from an otherwise successful one. */
static void t_csv_prebuild_refusal(void) {
    mk("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"csv\",\"splits\":8,"
       "\"max_key\":16,\"fields\":[\"p:varchar:524288\"]}");
    size_t n = 20, pad = 256 * 1024, cap = n * (pad + 32) + 512, u = 0;
    char *req = malloc(cap);
    ASSERT_NOT_NULL(req, "csv build");
    if (!req) return;
    tu_appendf(req, cap, &u, "{\"mode\":\"bulk-insert-delimited\",\"dir\":\"" DIR "\","
               "\"object\":\"csv\",\"delimiter\":\",\",\"data\":\"");
    for (size_t i = 0; i < n; i++) {
        tu_appendf(req, cap, &u, "k%06zu,", i);
        memset(req + u, 'c', pad); u += pad;
        tu_appendf(req, cap, &u, "\\n");
    }
    tu_appendf(req, cap, &u, "\"}");
    char *resp = NULL; int bad = 0;
    pdb_ok(11776 * 1024, req, &resp, &bad);
    TAP_DIAG("csv resp=%.*s\n", resp ? 200 : 0, resp ? resp : "");
    ASSERT_TRUE(resp && strstr(resp, "out of memory (query memory budget exceeded") != NULL,
                "CSV over budget during prebuild is one request-level error");
    ASSERT_TRUE(resp && strstr(resp, "\"inserted\"") == NULL, "CSV refusal is not partial success");
    ASSERT_EQ_INT(count_of("csv"), 0, "nothing written by the refused CSV request");
    free(resp); free(req);
}

/* Fixed-width bitmap indexes must not be charged the whole record. */
static void t_bitmap_estimate_bounded(void) {
    mk("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"bm\",\"splits\":8,"
       "\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:2048\",\"f1:bool\",\"f2:bool\","
       "\"f3:bool\",\"f4:bool\"],\"indexes\":[\"f1:bitmap\",\"f2:bitmap\",\"f3:bitmap\",\"f4:bitmap\"]}");
    char *req = build_bulk("bulk-insert", "bm", 2000, 1024, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(req, "bm build");
    int ok = pdb_ok(256 * MIB, req, &resp, &bad);
    size_t est_i = atomic_load(&g_shard_test_bulk_est_index);
    size_t hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    TAP_DIAG("bm est_i=%zu hwm_i=%zu\n", est_i, hwm_i);
    ASSERT_TRUE(ok && !bad, "bitmap insert commits");
    ASSERT_TRUE(hwm_i <= est_i, "bitmap index hwm within estimate");
    ASSERT_TRUE(est_i <= 6 * hwm_i, "bitmap index estimate is not charged whole records");
    free(resp); free(req);
}

/* A prebuilt upsert that replaces large indexed text with short text stages
 * the old keys too. */
static void t_old_index_payload(void) {
    mk("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"tri\",\"splits\":8,"
       "\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:8192\"],\"indexes\":[\"p:trigram\"]}");
    char *seed = build_bulk("bulk-insert", "tri", 400, 8000, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(seed, "tri seed build");
    ASSERT_TRUE(pdb_ok(256 * MIB, seed, &resp, &bad), "tri seed commits");
    free(resp); resp = NULL; free(seed);
    char *req = build_bulk("bulk-insert", "tri", 400, 4, 0);
    ASSERT_NOT_NULL(req, "tri upsert build");
    int ok = pdb_ok(256 * MIB, req, &resp, &bad);
    size_t est_i = atomic_load(&g_shard_test_bulk_est_index);
    size_t hwm_i = atomic_load(&g_shard_test_bulk_hwm_index);
    TAP_DIAG("tri est_i=%zu hwm_i=%zu\n", est_i, hwm_i);
    ASSERT_TRUE(ok && !bad, "tri upsert commits");
    ASSERT_TRUE(hwm_i <= est_i, "upsert index hwm covers the old values");
    free(resp); free(req);
}

/* A criteria update that cannot fit is refused before its first chunk, and one
 * that needs several chunks updates every row. */
static void t_criteria_chunks(void) {
    mk("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"crit\",\"splits\":8,"
       "\"max_key\":16,\"fields\":[\"a:int\",\"p:varchar:65536\"]}");
    char *seed = build_bulk("bulk-insert", "crit", 600, 2048, 0);
    char *resp = NULL; int bad = 1;
    ASSERT_NOT_NULL(seed, "crit seed build");
    ASSERT_TRUE(pdb_ok(256 * MIB, seed, &resp, &bad), "crit seed commits");
    free(resp); resp = NULL; free(seed);
    const char *upd = "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"crit\","
        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],\"value\":{\"a\":7}}";
    int ok = pdb_ok(2 * MIB, upd, &resp, &bad);
    TAP_DIAG("crit chunked resp=%.*s\n", resp ? 200 : 0, resp ? resp : "");
    ASSERT_TRUE(ok && !bad && resp && strstr(resp, "\"updated\":600") != NULL,
                "chunked criteria update commits every row");
    free(resp); resp = NULL;
    /* One matched row that can never fit refuses the whole update up front. */
    size_t pad = 60000, cap = pad + 256, u = 0;
    char *big = malloc(cap);
    ASSERT_NOT_NULL(big, "big row build");
    if (!big) return;
    tu_appendf(big, cap, &u, "{\"mode\":\"insert\",\"dir\":\"" DIR "\",\"object\":\"crit\","
               "\"key\":\"big\",\"value\":{\"a\":1,\"p\":\"");
    memset(big + u, 'b', pad); u += pad;
    tu_appendf(big, cap, &u, "\"}}");
    mk(big);
    free(big);
    pdb_ok(384 * 1024, upd, &resp, &bad);
    TAP_DIAG("crit refuse resp=%.*s\n", resp ? 200 : 0, resp ? resp : "");
    ASSERT_TRUE(resp && strstr(resp, "\"error\"") != NULL, "criteria update over budget is refused");
    ASSERT_TRUE(resp && strstr(resp, "\"updated\"") == NULL, "criteria refusal wrote no chunk");
    free(resp);
}

static int run(void) {
    pdb = test_get_process_db();
    ASSERT_NOT_NULL(pdb, "process db");
    if (!pdb) return t_ctx->failed > 0 ? 1 : 0;
    pdb_setup();
    t_unindexed_fixed();
    t_one_row_floor();
    t_indexed_kinds();
    t_update_and_sampling();
    t_limit_clean_refusal();
    t_concurrent_growth();
    t_csv_prebuild_refusal();
    t_bitmap_estimate_bounded();
    t_old_index_payload();
    t_criteria_chunks();
    tu_pdb_drop_object(pdb, DIR, "plain");
    tu_pdb_drop_object(pdb, DIR, "auto");
    tu_pdb_drop_object(pdb, DIR, "idx");
    tu_pdb_drop_object(pdb, DIR, "samp");
    tu_pdb_drop_object(pdb, DIR, "grow");
    tu_pdb_drop_object(pdb, DIR, "autobig");
    tu_pdb_drop_object(pdb, DIR, "csv");
    tu_pdb_drop_object(pdb, DIR, "bm");
    tu_pdb_drop_object(pdb, DIR, "tri");
    tu_pdb_drop_object(pdb, DIR, "crit");
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-reserve", run)
