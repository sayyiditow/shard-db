/* Btree self-heal, stage 2: runtime quarantine, the request gate, the
   background healer and the DEGRADED state, driven through a real daemon.
   Quarantine is forced through the test control channel unless a case says
   otherwise. Each case runs its own daemon and tmpdir. */
#include "test_runner.h"
#include "test_assert.h"
#include <errno.h>

/* Darwin has no EUCLEAN; the engine maps it to EIO there. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include "btree.h"
#include <stddef.h>
#include <stdint.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/wait.h>

/* btheal_test_ctl ops (src/db/btheal.c) */
enum {
    OP_QUARANTINE = 1, OP_FAIL_SYNC = 2, OP_FAIL_FLAG = 3, OP_BACKOFF = 4,
    OP_HOLD = 5, OP_RELEASE = 6, OP_FAIL_HEAL_N = 7, OP_FAIL_SWEEP_N = 8,
    OP_FAIL_EVICT = 9, OP_STATE = 10, OP_HELD = 11, OP_SEARCH = 12,
    OP_STAT = 13, OP_GATE_CAP = 14, OP_PARK_ARM = 15, OP_PARKED = 16,
    OP_PARK_RELEASE = 17
};

typedef struct {
    TestEnv env;
    TestClient *tc;
} Rt;

static unsigned long long rt_ctl(Rt *r, int op, unsigned long long b, const char *text) {
    return test_env_ctl_btheal(&r->env, op, b, text);
}

static long long rt_now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static char *rt_q(Rt *r, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static char *rt_q(Rt *r, const char *fmt, ...) {
    char req[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(req, sizeof req, fmt, ap);
    va_end(ap);
    char *resp = NULL;
    if (tc_request(r->tc, req, &resp) != 0) { free(resp); return NULL; }
    return resp;
}

static int rt_connect(Rt *r) {
    TestClientCfg cfg = { .port = r->env.port, .io_timeout_ms = 60000 };
    r->tc = tc_connect(&cfg);
    return r->tc ? 0 : -1;
}

static void rt_env_append(const char *root, const char *line) {
    ASSERT_EQ_INT(tu_run_cmd("echo '%s' >> \"$(dirname '%s')/db.env\"", line, root), 0,
                  "append db.env knob");
}

/* Start a daemon with one indexed object hs/t holding `n` records. */
static int rt_open_env(Rt *r, const char *extra_env, int n) {
    memset(r, 0, sizeof *r);
    if (test_env_start(&r->env) != 0) return -1;
    if (extra_env) {
        char root[256];
        snprintf(root, sizeof root, "%s", r->env.db_root);
        int port = r->env.port;
        test_env_stop_keep(&r->env);
        rt_env_append(root, extra_env);
        if (test_env_start_at(&r->env, root, port) != 0) return -1;
    }
    if (rt_connect(r) != 0) { test_env_stop(&r->env); return -1; }
    free(rt_q(r, "{\"mode\":\"add-dir\",\"dir\":\"hs\"}"));
    char *c = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,"
                      "\"max_key\":16,\"fields\":[\"s:varchar:40\",\"n:int\",\"b:varchar:100\"],"
                      "\"indexes\":[\"s\",\"n\",\"b:trigram\"]}");
    ASSERT_CONTAINS(c, "\"status\":\"created\"", "create object");
    free(c);
    for (int i = 0; i < n; i++) {
        char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k%05d\","
                          "\"value\":{\"s\":\"v%05d\",\"n\":%d,\"b\":\"loves shard %d\"}}", i, i, i, i);
        free(x);
    }
    return 0;
}

static int rt_open(Rt *r, int n) { return rt_open_env(r, NULL, n); }

static void rt_close(Rt *r) {
    if (r->tc) tc_close(r->tc);
    r->tc = NULL;
    test_env_stop(&r->env);
}

static int rt_flag_exists(Rt *r) {
    char p[700];
    snprintf(p, sizeof p, "%s/hs/t/indexes/.btheal-pending", r->env.db_root);
    return tu_file_exists(p);
}

static int rt_log_has(Rt *r, const char *what) {
    return tu_run_cmd("cat \"$(dirname '%s')\"/logs/* \"$(dirname '%s')\"/*.log 2>/dev/null | grep -Fq -- '%s'",
                      r->env.db_root, r->env.db_root, what) == 0;
}

/* Wait until the object has no heal state (up to ms). 1 = healed. */
static int rt_wait_state(Rt *r, int want, int ms) {
    long long end = rt_now_ms() + ms;
    for (;;) {
        if ((int)rt_ctl(r, OP_STATE, 0, "hs/t") == want) return 1;
        if (rt_now_ms() > end) return 0;
        usleep(20000);
    }
}

static int rt_wait_held(Rt *r, int point, int ms) {
    long long end = rt_now_ms() + ms;
    for (;;) {
        if ((int)rt_ctl(r, OP_HELD, 0, "") == point) return 1;
        if (rt_now_ms() > end) return 0;
        usleep(10000);
    }
}

static int rt_count_all(Rt *r) {
    char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\"}");
    int n = x ? atoi(x) : -1;
    free(x);
    return n;
}

static int rt_count_eq(Rt *r, int i) {
    char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                      "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v%05d\"}]}", i);
    int n = x ? atoi(x) : -1;
    free(x);
    return n;
}

/* A request on a second connection, run in a thread. */
typedef struct {
    Rt *rt;
    char req[512];
    char *resp;
    _Atomic int done;
    long long took_ms;
} Bg;

static void *bg_main(void *p) {
    Bg *b = p;
    TestClientCfg cfg = { .port = b->rt->env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    long long t0 = rt_now_ms();
    if (tc) {
        tc_request(tc, b->req, &b->resp);
        tc_close(tc);
    }
    b->took_ms = rt_now_ms() - t0;
    atomic_store(&b->done, 1);
    return NULL;
}

static void bg_start(Bg *b, pthread_t *t, Rt *r, const char *req) {
    memset(b, 0, sizeof *b);
    b->rt = r;
    snprintf(b->req, sizeof b->req, "%s", req);
    pthread_create(t, NULL, bg_main, b);
}

/* ---- cases ---- */

static int test_btheal_write_waits_during_heal(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 50) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked after taking the lock");
    ASSERT_TRUE(rt_flag_exists(r), "heal flag durable before the attempt");
    Bg b; pthread_t t;
    bg_start(&b, &t, r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kw\","
                        "\"value\":{\"s\":\"vw\",\"n\":9999},\"timeout_ms\":20000}");
    usleep(300000);
    ASSERT_TRUE(!atomic_load(&b.done), "write waits while the object is quarantined");
    rt_ctl(r, OP_RELEASE, 0, "");
    pthread_join(t, NULL);
    ASSERT_TRUE(b.resp && !strstr(b.resp, "\"error\""), "the waiting write succeeds after the heal");
    free(b.resp);
    char *g = rt_q(r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kw\"}");
    ASSERT_CONTAINS(g, "vw", "the write is readable");
    free(g);
    ASSERT_TRUE(rt_wait_state(r, 0, 10000), "object healed");
    ASSERT_TRUE(!rt_flag_exists(r), "flag removed");
    ASSERT_EQ_INT(rt_count_eq(r, 7), 1, "indexed lookup after the rebuild");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_write_timeout_during_heal(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked");
    long long t0 = rt_now_ms();
    char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kt\","
                      "\"value\":{\"s\":\"vt\",\"n\":8888},\"timeout_ms\":200}");
    long long took = rt_now_ms() - t0;
    ASSERT_CONTAINS(x, "query_timeout", "gate timeout reply");
    ASSERT_TRUE(took >= 150 && took < 3000, "timed out near the request timeout");
    free(x);
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 10000), "healed");
    char *g = rt_q(r, "{\"mode\":\"exists\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kt\"}");
    ASSERT_CONTAINS(g, "false", "timed-out write did not happen");
    free(g);
    x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kt\","
                "\"value\":{\"s\":\"vt\",\"n\":8888}}");
    ASSERT_TRUE(x && !strstr(x, "\"error\""), "retry succeeds");
    free(x);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_gate_cap(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open_env(r, "export TIMEOUT=0", 10) != 0) { free(r); return 1; }
    rt_ctl(r, OP_GATE_CAP, 300, "");
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked");
    long long t0 = rt_now_ms();
    char *x = rt_q(r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\"}");
    long long took = rt_now_ms() - t0;
    ASSERT_CONTAINS(x, "query_timeout", "gate cap reply with TIMEOUT=0");
    ASSERT_TRUE(took >= 250 && took < 2000, "capped at the gate cap");
    free(x);
    rt_ctl(r, OP_RELEASE, 0, "");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_gate_no_deadline(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open_env(r, "export TIMEOUT=0", 10) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked");
    Bg b; pthread_t t;
    bg_start(&b, &t, r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\"}");
    usleep(300000);
    ASSERT_TRUE(!atomic_load(&b.done), "read waits");
    rt_ctl(r, OP_RELEASE, 0, "");
    pthread_join(t, NULL);
    ASSERT_TRUE(b.resp && strstr(b.resp, "v00001"), "a request that waited then succeeds (no deadline set)");
    free(b.resp);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_degraded_refuses(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 30) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 700, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "failed heal leaves the object DEGRADED");
    {
        char *st = rt_q(r, "{\"mode\":\"stats\"}");
        ASSERT_CONTAINS(st, "\"degraded\":1", "stats shows one degraded object");
        ASSERT_CONTAINS(st, "\"quarantines_total\":1", "stats counts the quarantine");
        free(st);
        st = rt_q(r, "{\"mode\":\"stats-prom\"}");
        ASSERT_CONTAINS(st, "shard_db_index_heal_degraded 1", "prom gauge for degraded objects");
        free(st);
    }
    int before = rt_count_all(r);
    static const char *writes[] = {
        "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kd\",\"value\":{\"s\":\"vd\",\"n\":1}}",
        "{\"mode\":\"update\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\",\"value\":{\"n\":5}}",
        "{\"mode\":\"delete\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\"}",
        "{\"mode\":\"bulk-insert\",\"dir\":\"hs\",\"object\":\"t\",\"records\":{\"kb\":{\"s\":\"vb\",\"n\":2}}}",
        "{\"mode\":\"add-index\",\"dir\":\"hs\",\"object\":\"t\",\"field\":\"s\"}",
        "{\"mode\":\"vacuum\",\"dir\":\"hs\",\"object\":\"t\"}",
    };
    for (size_t i = 0; i < sizeof writes / sizeof *writes; i++) {
        char *x = rt_q(r, "%s", writes[i]);
        ASSERT_CONTAINS(x, "object writes paused", "write refused while DEGRADED");
        free(x);
    }
    ASSERT_EQ_INT(rt_count_all(r), before, "no record changed");
    char *g = rt_q(r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00002\"}");
    ASSERT_CONTAINS(g, "v00002", "reads still served");
    free(g);
    g = rt_q(r, "{\"mode\":\"backup\",\"dir\":\"hs\",\"object\":\"t\"}");
    ASSERT_CONTAINS(g, "backup refused", "backup refused until healed");
    free(g);
    ASSERT_EQ_INT(rt_count_eq(r, 5), 1, "indexed read answers by scan while DEGRADED");
    ASSERT_TRUE(rt_wait_state(r, 0, 15000), "the retry heals");
    char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kd\","
                      "\"value\":{\"s\":\"vd\",\"n\":1}}");
    ASSERT_TRUE(x && !strstr(x, "\"error\""), "writes resume after the heal");
    free(x);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_heal_retry(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 30) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 150, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed after two failures");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STAT, 4, ""), 2, "two failed attempts counted");
    ASSERT_TRUE(rt_log_has(r, "BTHEAL-REBUILD hs/t: failed"), "failure logged");
    ASSERT_TRUE(!rt_flag_exists(r), "flag gone");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_sweep_fails(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 30) != 0) { free(r); return 1; }
    /* Long enough for this process to see the state before the retry. */
    rt_ctl(r, OP_BACKOFF, 2000, "");
    rt_ctl(r, OP_FAIL_SWEEP_N, 1, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "failed sweep leaves DEGRADED");
    ASSERT_TRUE(rt_flag_exists(r), "flag stays");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STAT, 3, ""), 0, "no rebuild ran after the failed sweep");
    ASSERT_TRUE(rt_wait_state(r, 0, 15000), "then it heals");
    ASSERT_TRUE(!rt_flag_exists(r), "flag gone");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_reindex_clears(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 30) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 1, "");              /* healer parks before taking the lock */
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 1, 10000), "healer parked before the lock");
    ASSERT_TRUE(rt_flag_exists(r), "flag durable");
    char *x = rt_q(r, "{\"mode\":\"reindex\",\"dir\":\"hs\",\"object\":\"t\",\"composites_only\":true}");
    ASSERT_CONTAINS(x, "reindexed", "composites-only reindex ran");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 1, "composites-only leaves the entry");
    ASSERT_TRUE(rt_flag_exists(r), "composites-only leaves the flag");
    x = rt_q(r, "{\"mode\":\"reindex\",\"dir\":\"hs\",\"object\":\"t\"}");
    ASSERT_CONTAINS(x, "reindexed", "operator reindex ran");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 0, "operator reindex clears the entry");
    ASSERT_TRUE(!rt_flag_exists(r), "and the flag");
    rt_ctl(r, OP_RELEASE, 0, "");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static char *rt_snap(Rt *r, const char *req) {
    char *x = rt_q(r, "%s", req);
    return x ? x : strdup("(null)");
}

static int test_btheal_read_fallback(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 60) != 0) { free(r); return 1; }
    static const char *qs[] = {
        "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v00007\"}]}",
        "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"n\",\"op\":\"between\",\"value\":[10,29]}]}",
        "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"b\",\"op\":\"contains\",\"value\":\"shard 1\"}]}",
        "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":50}],\"order_by\":\"n\",\"limit\":20}",
        "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],\"order_by\":\"n\",\"cursor\":null,\"limit\":5}",
        "{\"mode\":\"aggregate\",\"dir\":\"hs\",\"object\":\"t\",\"aggregates\":[{\"fn\":\"count\",\"as\":\"c\"}],\"group_by\":\"s\"}",
        "{\"mode\":\"aggregate\",\"dir\":\"hs\",\"object\":\"t\",\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"as\":\"s\"}],\"criteria\":[{\"field\":\"s\",\"op\":\"starts\",\"value\":\"v0\"}]}",
        "{\"mode\":\"keys\",\"dir\":\"hs\",\"object\":\"t\",\"limit\":10}",
    };
    enum { NQ = sizeof qs / sizeof *qs };
    char *before[NQ];
    for (int i = 0; i < NQ; i++) before[i] = rt_snap(r, qs[i]);
    rt_ctl(r, OP_BACKOFF, 600000, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1000, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "DEGRADED");
    for (int i = 0; i < NQ; i++) {
        char *after = rt_snap(r, qs[i]);
        if (i == 4) {   /* a cursor needs the btree: the documented error, never a short page */
            ASSERT_CONTAINS(after, "cursor requires order_by field to be indexed",
                            "cursor find reports the existing error while DEGRADED");
            free(after);
            free(before[i]);
            continue;
        }
        char msg[96];
        snprintf(msg, sizeof msg, "query %d answers the same while DEGRADED", i);
        ASSERT_TRUE(strcmp(before[i], after) == 0, msg);
        if (strcmp(before[i], after) != 0)
            fprintf(stderr, "# before: %.200s\n# after:  %.200s\n", before[i], after);
        free(after);
        free(before[i]);
    }
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/hs/t/indexes/s/000.idx", r->env.db_root);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_SEARCH, 0, path), EUCLEAN,
                  "a direct btree search on the live shard fails EUCLEAN");
    char *x = rt_q(r, "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                      "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v00007\"}],\"explain\":true}");
    ASSERT_TRUE(x && !strstr(x, "\"plan\":\"leaf\""), "explain shows a scan, not an index leaf");
    free(x);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Corrupt an index shard of hs/t: field `field`, the first non-empty shard.
   mode 0: the root page's entry count is garbage (decoders flag damage);
   mode 1: the file header entry_count is one too high (counter-only). */
static int rt_corrupt(Rt *r, const char *field, int mode) {
    for (int sh = 0; sh < 8; sh++) {
        char p[PATH_MAX];
        snprintf(p, sizeof p, "%s/hs/t/indexes/%s/%03x.idx", r->env.db_root, field, sh);
        int fd = open(p, O_RDWR);
        if (fd < 0) continue;
        BtFileHeader fh;
        if (pread(fd, &fh, sizeof fh, 0) != (ssize_t)sizeof fh || fh.entry_count == 0) { close(fd); continue; }
        int ok;
        if (mode == 2) {
            uint32_t bad = 0x7ffffff0u;
            off_t off = (off_t)fh.last_leaf_page * (off_t)bt_page_size + (off_t)offsetof(BtPageHeader, count);
            ok = fh.last_leaf_page != fh.root_page && pwrite(fd, &bad, 4, off) == 4;
            if (!ok) { close(fd); continue; }
        } else if (mode == 0) {
            uint32_t bad = 0x7ffffff0u;
            off_t off = (off_t)fh.root_page * (off_t)bt_page_size + (off_t)offsetof(BtPageHeader, count);
            ok = pwrite(fd, &bad, 4, off) == 4;
        } else {
            uint64_t bad = fh.entry_count + 1;
            ok = pwrite(fd, &bad, 8, (off_t)offsetof(BtFileHeader, entry_count)) == 8;
        }
        fsync(fd);
        close(fd);
        return ok ? 0 : -1;
    }
    return -1;
}

static int rt_restart(Rt *r) {
    char root[256];
    int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    if (r->tc) tc_close(r->tc);
    r->tc = NULL;
    test_env_stop_keep(&r->env);
    if (test_env_start_at(&r->env, root, port) != 0) return -1;
    return rt_connect(r);
}

static int test_btheal_read_damage(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 60) != 0) { free(r); return 1; }
    /* 1. an eq lookup over a damaged shard errors (never a short result),
          quarantines, and is complete once the heal has run. */
    {
        char root[256]; int port = r->env.port;
        snprintf(root, sizeof root, "%s", r->env.db_root);
        tc_close(r->tc); r->tc = NULL;
        test_env_stop_keep(&r->env);
        ASSERT_EQ_INT(rt_corrupt(r, "s", 0), 0, "plant damage in an s shard");
        if (test_env_start_at(&r->env, root, port) != 0 || rt_connect(r) != 0) { free(r); return 1; }
    }
    rt_ctl(r, OP_BACKOFF, 200, "");
    int saw_error = 0, wrong = 0;
    for (int i = 0; i < 60; i++) {
        char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                          "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v%05d\"}]}", i);
        if (x && strstr(x, "\"error\"")) saw_error = 1;
        else if (!x || atoi(x) != 1) wrong = 1;
        free(x);
    }
    ASSERT_TRUE(saw_error || (int)rt_ctl(r, OP_STATE, 0, "hs/t") != 0 ||
                rt_log_has(r, "BTHEAL-QUARANTINE"), "damage detected by a read");
    ASSERT_TRUE(!wrong, "no read returned a wrong count (error or exact only)");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "object healed");
    ASSERT_TRUE(rt_log_has(r, "BTHEAL-QUARANTINE hs/t"), "quarantine logged");
    for (int i = 0; i < 60; i++)
        if (rt_count_eq(r, i) != 1) { ASSERT_TRUE(0, "every lookup exact after the heal"); break; }
    ASSERT_EQ_INT(rt_count_all(r), 60, "records intact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_extract_mismatch(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 300) != 0) { free(r); return 1; }
    char root[256]; int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_EQ_INT(rt_corrupt(r, "n", 1), 0, "entry_count + 1 in an n shard");
    if (test_env_start_at(&r->env, root, port) != 0 || rt_connect(r) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 200, "");
    /* a large bulk insert merges into the existing tree (extract branch) */
    static char body[262144];
    size_t off = 0;
    tu_appendf(body, sizeof body, &off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"hs\",\"object\":\"t\",\"records\":{");
    for (int i = 1000; i < 3000; i++)
        tu_appendf(body, sizeof body, &off,
            "%s\"k%05d\":{\"s\":\"v%05d\",\"n\":%d,\"b\":\"x\"}", i > 1000 ? "," : "", i, i, i);
    tu_appendf(body, sizeof body, &off, "}}");
    char *x = NULL;
    tc_request(r->tc, body, &x);
    int quarantined = rt_log_has(r, "extract walk mismatch") || (int)rt_ctl(r, OP_STATE, 0, "hs/t") != 0;
    if (x && strstr(x, "\"error\"")) {
        ASSERT_TRUE(quarantined, "a failed bulk insert quarantined the object");
        ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
        free(x);
        x = NULL;
        tc_request(r->tc, body, &x);
    }
    ASSERT_TRUE(x && !strstr(x, "\"error\""), "the bulk insert succeeds (after the heal if it failed once)");
    free(x);
    ASSERT_EQ_INT(rt_count_all(r), 2300, "all records present");
    ASSERT_EQ_INT(rt_count_eq(r, 2500), 1, "indexed lookup exact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_sync_failure(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 40) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_FAIL_SYNC, 1, "/hs/t/indexes/");
    char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"ks\","
                      "\"value\":{\"s\":\"vs\",\"n\":777,\"b\":\"sync\"}}");
    ASSERT_TRUE(x != NULL, "the failing call replied");
    ASSERT_TRUE(rt_flag_exists(r), "the heal flag is durable once the failing call has replied");
    free(x);
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked after taking the lock");
    ASSERT_TRUE((int)rt_ctl(r, OP_STATE, 0, "hs/t") != 0, "object quarantined");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    ASSERT_TRUE(rt_log_has(r, "fdatasync failed"), "reason logged");
    int have = rt_count_all(r);
    ASSERT_TRUE(have == 40 || have == 41, "data intact (the failed write is either applied or absent)");
    for (int i = 0; i < 40; i++)
        if (rt_count_eq(r, i) != 1) { ASSERT_TRUE(0, "indexed lookups agree with the data"); break; }
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_regate_after_lock(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_PARK_ARM, 1, "");
    Bg b; pthread_t t;
    bg_start(&b, &t, r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kr\","
                        "\"value\":{\"s\":\"vr\",\"n\":4242,\"b\":\"regate\"},\"timeout_ms\":30000}");
    long long end = rt_now_ms() + 10000;
    while (rt_ctl(r, OP_PARKED, 0, "") != 1 && rt_now_ms() < end) usleep(10000);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_PARKED, 0, ""), 1, "the insert parked after the gate");
    rt_ctl(r, OP_HOLD, 1, "");              /* healer waits before taking the lock */
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 1, 10000), "healer parked before the lock");
    rt_ctl(r, OP_PARK_RELEASE, 0, "");
    usleep(300000);
    ASSERT_TRUE(!atomic_load(&b.done), "the released insert re-gates instead of writing");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 1, "still quarantined (the insert did not slip through)");
    rt_ctl(r, OP_RELEASE, 0, "");
    pthread_join(t, NULL);
    ASSERT_TRUE(b.resp && !strstr(b.resp, "\"error\""), "the insert succeeds after the heal");
    if (b.resp && strstr(b.resp, "\"error\"")) fprintf(stderr, "# resp: %.300s\n", b.resp);
    free(b.resp);
    ASSERT_EQ_INT(rt_count_all(r), 21, "exactly one new record");
    ASSERT_EQ_INT(rt_count_eq(r, 5), 1, "index intact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_lifecycle(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 600000, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1000, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "DEGRADED");
    /* b: create of the live name, and if_not_exists, leave the entry */
    char *x = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,\"max_key\":16,"
                      "\"fields\":[\"s:varchar:40\"],\"if_not_exists\":true}");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 2, "if_not_exists create leaves the entry");
    x = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,\"max_key\":16,"
                "\"fields\":[\"s:varchar:40\"]}");
    ASSERT_CONTAINS(x, "error", "create of an existing name fails");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 2, "failed create leaves the entry");
    /* a: drop + same-name create clears it */
    x = rt_q(r, "{\"mode\":\"drop-object\",\"dir\":\"hs\",\"object\":\"t\"}");
    ASSERT_CONTAINS(x, "dropped", "drop");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 0, "drop clears the entry");
    x = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,\"max_key\":16,"
                "\"fields\":[\"s:varchar:40\",\"n:int\"],\"indexes\":[\"s\"]}");
    ASSERT_CONTAINS(x, "created", "re-create");
    free(x);
    x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"a\",\"value\":{\"s\":\"x\",\"n\":1}}");
    ASSERT_TRUE(x && !strstr(x, "\"error\""), "writes succeed on the re-created object");
    free(x);
    /* d/e/f: restore */
    x = rt_q(r, "{\"mode\":\"backup\",\"dir\":\"hs\",\"object\":\"t\"}");
    ASSERT_CONTAINS(x, "backed_up", "healthy backup");
    char bname[128] = "", bpath[PATH_MAX] = "";
    {
        const char *pp = x ? strstr(x, "\"path\":\"") : NULL;
        if (pp) {
            pp += 8;
            const char *q = strchr(pp, '"');
            if (q && (size_t)(q - pp) < sizeof bpath) { memcpy(bpath, pp, (size_t)(q - pp)); bpath[q - pp] = 0; }
            const char *sl = strrchr(bpath, '/');
            if (sl) snprintf(bname, sizeof bname, "%s", sl + 1);
        }
    }
    free(x);
    ASSERT_TRUE(bname[0] != 0, "backup name parsed");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "DEGRADED again");
    /* e: an abandoned restore leaves the entry */
    x = rt_q(r, "{\"mode\":\"restore\",\"dir\":\"hs\",\"object\":\"t\",\"from\":\"no-such-backup\"}");
    ASSERT_CONTAINS(x, "error", "restore from a missing backup fails");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 2, "abandoned restore leaves the entry");
    /* d: restore of the healthy backup clears it */
    x = rt_q(r, "{\"mode\":\"restore\",\"dir\":\"hs\",\"object\":\"t\",\"from\":\"%s\",\"force\":true}", bname);
    ASSERT_CONTAINS(x, "restored", "restore ran");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 0, "restore of a healthy backup clears the entry");
    /* f: a backup carrying a heal flag registers and heals */
    rt_ctl(r, OP_FAIL_HEAL_N, 0, "");
    rt_ctl(r, OP_BACKOFF, 100, "");
    {
        char fp[PATH_MAX];
        snprintf(fp, sizeof fp, "%s/indexes/.btheal-pending", bpath);
        FILE *f = fopen(fp, "w");
        ASSERT_TRUE(f != NULL, "plant a heal flag in the backup");
        if (f) fclose(f);
    }
    x = rt_q(r, "{\"mode\":\"restore\",\"dir\":\"hs\",\"object\":\"t\",\"from\":\"%s\",\"force\":true}", bname);
    ASSERT_CONTAINS(x, "restored", "restore of the flagged backup ran");
    free(x);
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the restored flag was honoured and healed");
    ASSERT_TRUE(!rt_flag_exists(r), "flag gone after the heal");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_clean_stop_flag(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 600000, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1000, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "DEGRADED");
    ASSERT_TRUE(rt_flag_exists(r), "flag written before the attempt");
    char root[256]; int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_TRUE(rt_flag_exists(r), "flag survives a clean stop");
    if (test_env_start_at(&r->env, root, port) != 0 || rt_connect(r) != 0) { free(r); return 1; }
    ASSERT_TRUE(!rt_flag_exists(r), "next start heals before listening");
    ASSERT_EQ_INT(rt_count_all(r), 20, "records intact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_shutdown(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked");
    Bg b1, b2; pthread_t t1, t2;
    bg_start(&b1, &t1, r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\",\"timeout_ms\":60000}");
    bg_start(&b2, &t2, r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00002\",\"timeout_ms\":60000}");
    usleep(300000);
    long long t0 = rt_now_ms();
    tc_close(r->tc); r->tc = NULL;
    rt_ctl(r, OP_RELEASE, 0, "");           /* the healer finishes its attempt, then stop */
    test_env_stop(&r->env);
    pthread_join(t1, NULL);
    pthread_join(t2, NULL);
    ASSERT_TRUE(rt_now_ms() - t0 < 20000, "daemon and waiters finished promptly");
    free(b1.resp); free(b2.resp);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_gate_waiters(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open_env(r, "export WORKERS=8", 10) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked");
    Bg b[8]; pthread_t t[8];
    for (int i = 0; i < 8; i++)
        bg_start(&b[i], &t[i], r, "{\"mode\":\"get\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k00001\",\"timeout_ms\":20000}");
    usleep(800000);
    int done = 0, waiting = 0;
    for (int i = 0; i < 8; i++) {
        if (atomic_load(&b[i].done)) { done++; if (b[i].resp && !strstr(b[i].resp, "query_timeout")) done += 100; }
        else waiting++;
    }
    ASSERT_EQ_INT(waiting, 4, "at most WORKERS/2 requests wait on one object");
    ASSERT_EQ_INT(done, 4, "the rest got an immediate query_timeout");
    char *st = rt_q(r, "{\"mode\":\"stats\"}");
    ASSERT_TRUE(st != NULL, "stats answers while the gate is busy");
    free(st);
    rt_ctl(r, OP_HOLD, 0, "");
    rt_ctl(r, OP_RELEASE, 0, "");
    for (int i = 0; i < 8; i++) { pthread_join(t[i], NULL); free(b[i].resp); }
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_evict_flush_failure(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 20) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_FAIL_EVICT, 1, "/hs/t/indexes/");
    char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"ke\","
                      "\"value\":{\"s\":\"ve\",\"n\":555,\"b\":\"evict\"}}");
    free(x);
    char path[PATH_MAX];
    int evicted = -2;
    for (int sh = 0; sh < 2 && evicted != -1; sh++) {
        snprintf(path, sizeof path, "%s/hs/t/indexes/s/%03d.idx", r->env.db_root, sh);
        evicted = (int)(int64_t)rt_ctl(r, 18, 0, path);
    }
    ASSERT_EQ_INT(evicted, -1, "the eviction flush of a live index shard failed");
    ASSERT_TRUE((int)rt_ctl(r, OP_STATE, 0, "hs/t") != 0, "a failed eviction flush quarantined the object");
    ASSERT_TRUE(rt_flag_exists(r), "the heal flag is durable when the failing call returns");
    ASSERT_TRUE(rt_wait_held(r, 2, 10000), "healer parked after the lock");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    ASSERT_TRUE(rt_log_has(r, "dirty page flush failed"), "reason logged");
    ASSERT_TRUE(!rt_flag_exists(r), "flag gone");
    ASSERT_EQ_INT(rt_count_eq(r, 5), 1, "index exact after the heal");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_lifecycle_failed_drop(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open_env(r, "export DROP_TEST_FAIL_STEP=1", 10) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 600000, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1000, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 10000), "DEGRADED");
    char *x = rt_q(r, "{\"mode\":\"drop-object\",\"dir\":\"hs\",\"object\":\"t\"}");
    ASSERT_CONTAINS(x, "error", "the drop failed before its commit point");
    free(x);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 2, "a failed drop leaves the entry");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_btheal_ordered_walk_damage(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r, 0) != 0) { free(r); return 1; }
    static char body[400000];
    size_t off = 0;
    tu_appendf(body, sizeof body, &off,
        "{\"mode\":\"bulk-insert\",\"dir\":\"hs\",\"object\":\"t\",\"records\":{");
    for (int i = 0; i < 4000; i++)
        tu_appendf(body, sizeof body, &off,
            "%s\"k%05d\":{\"s\":\"v%05d\",\"n\":%d,\"b\":\"x\"}", i ? "," : "", i, i, i);
    tu_appendf(body, sizeof body, &off, "}}");
    char *x = NULL;
    tc_request(r->tc, body, &x);
    ASSERT_CONTAINS(x, "4000", "bulk loaded");
    free(x);
    char root[256]; int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_EQ_INT(rt_corrupt(r, "n", 2), 0, "damage the last leaf of an n shard");
    if (test_env_start_at(&r->env, root, port) != 0 || rt_connect(r) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 200, "");
    x = rt_q(r, "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],"
                "\"order_by\":\"n\",\"cursor\":null,\"limit\":5000,\"fields\":\"n\"}");
    /* rows already streamed when the damage is hit: the reply is left
       unterminated (no closing bracket) so the client cannot take it as complete. */
    int is_err = x && (strstr(x, "\"error\"") != NULL || x[strlen(x) - 1] != ']');
    int full = x && !is_err && strstr(x, "\"n\":3999") != NULL;
    ASSERT_TRUE(is_err || full, "an ordered walk over a damaged leaf errors or is complete, never short");
    free(x);
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "healed");
    x = rt_q(r, "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],"
                "\"order_by\":\"n\",\"limit\":5000,\"fields\":\"n\"}");
    ASSERT_TRUE(x && strstr(x, "\"n\":3999") && strstr(x, "\"n\":0"), "complete after the heal");
    free(x);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btheal-write-waits-during-heal", test_btheal_write_waits_during_heal)
TEST_REGISTER("test-btheal-write-timeout-during-heal", test_btheal_write_timeout_during_heal)
TEST_REGISTER("test-btheal-gate-cap", test_btheal_gate_cap)
TEST_REGISTER("test-btheal-gate-no-deadline", test_btheal_gate_no_deadline)
TEST_REGISTER("test-btheal-degraded-refuses", test_btheal_degraded_refuses)
TEST_REGISTER("test-btheal-heal-retry", test_btheal_heal_retry)
TEST_REGISTER("test-btheal-sweep-fails", test_btheal_sweep_fails)
TEST_REGISTER("test-btheal-reindex-clears", test_btheal_reindex_clears)
TEST_REGISTER("test-btheal-read-fallback", test_btheal_read_fallback)
TEST_REGISTER("test-btheal-read-damage", test_btheal_read_damage)
TEST_REGISTER("test-btheal-extract-mismatch", test_btheal_extract_mismatch)
TEST_REGISTER("test-btheal-sync-failure", test_btheal_sync_failure)
TEST_REGISTER("test-btheal-regate-after-lock", test_btheal_regate_after_lock)
TEST_REGISTER("test-btheal-lifecycle", test_btheal_lifecycle)
TEST_REGISTER("test-btheal-clean-stop-flag", test_btheal_clean_stop_flag)
TEST_REGISTER("test-btheal-shutdown", test_btheal_shutdown)
TEST_REGISTER("test-btheal-gate-waiters", test_btheal_gate_waiters)
TEST_REGISTER("test-btheal-evict-flush-failure", test_btheal_evict_flush_failure)
TEST_REGISTER("test-btheal-lifecycle-failed-drop", test_btheal_lifecycle_failed_drop)
TEST_REGISTER("test-btheal-ordered-walk-damage", test_btheal_ordered_walk_damage)
