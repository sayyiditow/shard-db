/* Bitmap self-heal, stage 3b: quarantine, the heal attempt and the per-shard
   rebuild, driven through a real daemon. Each case runs its own daemon and
   tmpdir. Plan: docs/plans/2026-12-23-bitmap-heal-stage3b.md. */
#include "test_runner.h"
#include "test_assert.h"
#include <errno.h>

#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum {
    OP_QUARANTINE = 1, OP_FAIL_FLAG = 3, OP_BACKOFF = 4, OP_HOLD = 5, OP_RELEASE = 6,
    OP_FAIL_HEAL_N = 7, OP_FAIL_SWEEP_N = 8, OP_STATE = 10, OP_HELD = 11,
    OP_GATE_CAP = 14, OP_QUARANTINE_PATH = 19, OP_SKIP_BM = 20,
    OP_FAIL_MARKER = 21, OP_FAIL_BMCLEAR = 22, OP_FAIL_FLAG_REMOVE = 23,
    OP_FAIL_BM_SYNC = 24, OP_FAIL_BM_APPLY = 25, OP_ENSURE_BM = 26,
    OP_ENTRY = 27, OP_STAT2 = 28, OP_FAIL_FLUSH = 29
};
enum { E_KINDS = 0, E_BMN = 1, E_BMALL = 2, E_SEQ = 3, E_FLAG = 4, E_EPOCH = 5,
       E_STATE = 6, E_FAILS = 7 };

typedef struct { TestEnv env; TestClient *tc; } Rt;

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

#define NREC 120
static const char *COLORS[] = { "red", "green", "blue", "amber", "teal", "pink" };

static int rt_open_kf(Rt *r, size_t kf_initial) {
    memset(r, 0, sizeof *r);
    if (test_env_start(&r->env) != 0) return -1;
    if (kf_initial && test_env_ctl_set_kf_seams(&r->env, kf_initial, 0) != 0) { test_env_stop(&r->env); return -1; }
    if (rt_connect(r) != 0) { test_env_stop(&r->env); return -1; }
    free(rt_q(r, "{\"mode\":\"add-dir\",\"dir\":\"hs\"}"));
    char *c = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"t\",\"splits\":8,"
                      "\"max_key\":16,\"fields\":[\"s:varchar:40\",\"n:int\",\"c:varchar:10\"],"
                      "\"indexes\":[\"s\",\"n\",\"c:bitmap\"]}");
    ASSERT_CONTAINS(c, "\"status\":\"created\"", "create object");
    free(c);
    for (int i = 0; i < NREC; i++)
        free(rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k%05d\","
                     "\"value\":{\"s\":\"v%05d\",\"n\":%d,\"c\":\"%s\"}}", i, i, i, COLORS[i % 6]));
    return 0;
}
static int rt_open(Rt *r) { return rt_open_kf(r, 0); }

static void rt_close(Rt *r) {
    if (r->tc) tc_close(r->tc);
    r->tc = NULL;
    test_env_stop(&r->env);
}
static int rt_start_again(Rt *r, const char *root, int port) {
    if (test_env_start_at(&r->env, root, port) != 0) return -1;
    return rt_connect(r);
}

static int rt_wait_state_obj(Rt *r, const char *obj, int want, int ms) {
    long long end = rt_now_ms() + ms;
    for (;;) {
        if ((int)rt_ctl(r, OP_STATE, 0, obj) == want) return 1;
        if (rt_now_ms() > end) return 0;
        usleep(20000);
    }
}
static int rt_wait_state(Rt *r, int want, int ms) { return rt_wait_state_obj(r, "hs/t", want, ms); }
static int rt_wait_held(Rt *r, int point, int ms) {
    long long end = rt_now_ms() + ms;
    for (;;) {
        if ((int)rt_ctl(r, OP_HELD, 0, "") == point) return 1;
        if (rt_now_ms() > end) return 0;
        usleep(10000);
    }
}
static int rt_count_color(Rt *r, const char *color) {
    char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                      "[{\"field\":\"c\",\"op\":\"eq\",\"value\":\"%s\"}]}", color);
    int n = (x && !strstr(x, "error")) ? atoi(x) : -1;
    free(x);
    return n;
}
static int rt_count_all(Rt *r) {
    char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\"}");
    int n = x ? atoi(x) : -1;
    free(x);
    return n;
}
static int expect_color(int color) {   /* records with i % 6 == color */
    int n = 0;
    for (int i = 0; i < NREC; i++) if (i % 6 == color) n++;
    return n;
}

static void idx_path(Rt *r, char *out, size_t cap, const char *field, int shard, const char *ext) {
    snprintf(out, cap, "%s/hs/t/indexes/%s/%03x.%s", r->env.db_root, field, shard, ext);
}
static void marker_path(Rt *r, char *out, size_t cap, int shard) {
    if (shard < 0) snprintf(out, cap, "%s/hs/t/indexes/.bmfix-qall", r->env.db_root);
    else snprintf(out, cap, "%s/hs/t/indexes/.bmfix-q%03x", r->env.db_root, shard);
}
static int any_bmfix(Rt *r) {
    char d[PATH_MAX];
    snprintf(d, sizeof d, "%s/hs/t/indexes", r->env.db_root);
    DIR *dp = opendir(d);
    if (!dp) return 0;
    struct dirent *de;
    int n = 0;
    while ((de = readdir(dp)) != NULL)
        if (!strncmp(de->d_name, ".bmfix-", 7) && strcmp(de->d_name, ".bmfix-disabled") != 0) n++;
    closedir(dp);
    return n;
}
static uint64_t fnv_file(const char *p) {
    uint64_t h = 1469598103934665603ull;
    int fd = open(p, O_RDONLY);
    if (fd < 0) return 0;
    unsigned char buf[8192];
    ssize_t n;
    while ((n = read(fd, buf, sizeof buf)) > 0)
        for (ssize_t i = 0; i < n; i++) h = (h ^ buf[i]) * 1099511628211ull;
    close(fd);
    return h;
}
static long mtime_ns(const char *p) {
    struct stat st;
    if (stat(p, &st) != 0) return -1;
#ifdef __APPLE__
    return (long)st.st_mtime * 1000000000L + st.st_mtimespec.tv_nsec;
#else
    return (long)st.st_mtime * 1000000000L + st.st_mtim.tv_nsec;
#endif
}

/* Damage shard `shard`'s bitmap header while the daemon is stopped; restart. */
static int rt_damage_and_restart(Rt *r, int shard) {
    char root[256];
    int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    if (r->tc) tc_close(r->tc);
    r->tc = NULL;
    test_env_stop_keep(&r->env);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", shard, "bm");
    int fd = open(p, O_RDWR);
    ASSERT_TRUE(fd >= 0, "bitmap shard file exists");
    if (fd < 0) return -1;
    uint32_t bad = 0xdeadbeefu;
    ASSERT_TRUE(pwrite(fd, &bad, 4, 0) == 4, "damage the magic");
    fsync(fd);
    close(fd);
    return rt_start_again(r, root, port);
}

/* A shard that holds at least one record (an existing bitmap file). */
static int rt_pick_shard(Rt *r) {
    for (int s = 0; s < 8; s++) {
        char p[PATH_MAX];
        idx_path(r, p, sizeof p, "c", s, "bm");
        if (access(p, F_OK) == 0) return s;
    }
    return -1;
}

/* ---- cases ---- */

static int test_bmheal_heal_shard_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    ASSERT_TRUE(sh >= 0, "a bitmap shard exists");
    uint64_t h_other[8] = {0};
    long m_idx[8];
    char p[PATH_MAX];
    for (int s = 0; s < 8; s++) {
        idx_path(r, p, sizeof p, "c", s, "bm");
        h_other[s] = fnv_file(p);
        idx_path(r, p, sizeof p, "s", s, "idx");
        m_idx[s] = mtime_ns(p);
    }
    int expect[6];
    for (int c = 0; c < 6; c++) expect[c] = expect_color(c);
    ASSERT_EQ_INT(rt_count_color(r, "red"), expect[0], "bitmap count before damage");
    rt_ctl(r, OP_BACKOFF, 200, "");
    if (rt_damage_and_restart(r, sh) != 0) { free(r); return 1; }
    rt_ctl(r, OP_BACKOFF, 200, "");
    int saw_error = 0, wrong = 0;
    for (int i = 0; i < 6; i++) {
        char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                          "[{\"field\":\"c\",\"op\":\"eq\",\"value\":\"%s\"}]}", COLORS[i]);
        if (x && strstr(x, "\"error\"")) saw_error = 1;
        else if (!x || atoi(x) != expect[i]) wrong = 1;
        free(x);
    }
    ASSERT_TRUE(saw_error || rt_ctl(r, OP_STATE, 0, "hs/t") != 0, "damage detected by a read");
    ASSERT_TRUE(!wrong, "no read returned a wrong count");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "object healed");
    for (int i = 0; i < 6; i++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[i]), expect[i], "exact bitmap count after the heal");
    ASSERT_EQ_INT(rt_count_all(r), NREC, "records intact");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no .bmfix-* marker left");
    for (int s = 0; s < 8; s++) {
        idx_path(r, p, sizeof p, "s", s, "idx");
        ASSERT_TRUE(mtime_ns(p) == m_idx[s], "no btree index file touched");
        if (s == sh) continue;
        idx_path(r, p, sizeof p, "c", s, "bm");
        ASSERT_TRUE(fnv_file(p) == h_other[s], "the other bitmap shards are byte-identical");
    }
    ASSERT_TRUE(rt_ctl(r, OP_STAT2, 5, "") >= 1, "bitmap quarantine counted");
    ASSERT_TRUE(rt_ctl(r, OP_STAT2, 6, "") >= 1, "bitmap heal counted");
    {
        char *st = rt_q(r, "{\"mode\":\"stats\"}");
        ASSERT_CONTAINS(st, "\"bitmap_heals_total\":1", "stats reports the bitmap heal");
        free(st);
    }
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_evidence_before_sweep_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char mp[PATH_MAX];
    marker_path(r, mp, sizeof mp, sh);
    rt_ctl(r, OP_HOLD, 4, "");
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 4, 15000), "healer parked after the sweep");
    ASSERT_TRUE(access(mp, F_OK) == 0, "the heal marker is durable before the rebuild");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_SKIP_BM, (unsigned long long)sh, "hs/t"), 0,
                  "the skip set is thread-local to the healer (control thread sees none)");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 15000), "healed");
    ASSERT_TRUE(access(mp, F_OK) != 0, "marker removed after the rebuild");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The daemon is killed while the healer is parked after the sweep: the heal
   marker survives; the next start's bmfix_recover_all rebuilds the shard. */
static int test_bmheal_crash_after_sweep_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char mp[PATH_MAX], p[PATH_MAX], root[256];
    marker_path(r, mp, sizeof mp, sh);
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_HOLD, 4, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 4, 15000), "healer parked");
    snprintf(root, sizeof root, "%s", r->env.db_root);
    int port = r->env.port;
    tc_close(r->tc); r->tc = NULL;
    test_env_kill(&r->env);                   /* SIGKILL while parked after the sweep */
    ASSERT_TRUE(access(mp, F_OK) == 0, "the heal marker survived the crash");
    if (rt_start_again(r, root, port) != 0) { free(r); return 1; }
    ASSERT_TRUE(access(mp, F_OK) != 0, "startup repaired and removed the marker");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact bitmap count after startup repair");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_evidence_write_fails_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_BACKOFF, 300, "");
    rt_ctl(r, OP_FAIL_MARKER, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "a failed evidence write fails the attempt: DEGRADED");
    char *w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kx\","
                      "\"value\":{\"s\":\"vx\",\"n\":1,\"c\":\"red\"}}");
    ASSERT_CONTAINS(w, "object writes paused", "writes refused while DEGRADED");
    free(w);
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the retry heals once the seam is spent");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    ASSERT_EQ_INT(rt_count_all(r), NREC, "records intact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_degraded_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    /* The backoff must outlast the checks below on slow (TSan/coverage) runs,
       or the retry heals before the "write refused" check. */
    rt_ctl(r, OP_BACKOFF, 6000, "");
    rt_ctl(r, OP_FAIL_HEAL_N, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "rebuild forced to fail: DEGRADED");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 2, "BITMAP kind");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "bitmap-field count answers by scan while DEGRADED");
    ASSERT_EQ_INT(rt_count_all(r), NREC, "reads served");
    char *w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kd\","
                      "\"value\":{\"s\":\"vd\",\"n\":2,\"c\":\"red\"}}");
    ASSERT_CONTAINS(w, "object writes paused", "a record write is refused");
    free(w);
    char *g = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                      "[{\"field\":\"s\",\"op\":\"eq\",\"value\":\"v00007\"}]}");
    ASSERT_TRUE(g && atoi(g) == 1, "a btree-field query still answers");
    free(g);
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "the retry heals");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kd\","
                "\"value\":{\"s\":\"vd\",\"n\":2,\"c\":\"red\"}}");
    ASSERT_TRUE(w && !strstr(w, "\"error\""), "writes resume");
    free(w);
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_mixed_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX], fp[PATH_MAX], idxp[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    idx_path(r, idxp, sizeof idxp, "s", 0, "idx");
    snprintf(fp, sizeof fp, "%s/hs/t/indexes/.btheal-pending", r->env.db_root);
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    rt_ctl(r, OP_QUARANTINE_PATH, 0, idxp);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "healer parked before the lock");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 3, "BTREE + BITMAP merged into one entry");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "one attempt heals both");
    ASSERT_TRUE(access(fp, F_OK) != 0, ".btheal-pending gone");
    ASSERT_EQ_INT(any_bmfix(r), 0, "heal markers gone");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact counts after the full path");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_concurrent_merge_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int s1 = rt_pick_shard(r), s2 = -1;
    for (int s = 0; s < 8 && s2 < 0; s++) {
        char p[PATH_MAX];
        idx_path(r, p, sizeof p, "c", s, "bm");
        if (s != s1 && access(p, F_OK) == 0) s2 = s;
    }
    ASSERT_TRUE(s2 >= 0, "two bitmap shards exist");
    char p1[PATH_MAX], p2[PATH_MAX], m2[PATH_MAX];
    idx_path(r, p1, sizeof p1, "c", s1, "bm");
    idx_path(r, p2, sizeof p2, "c", s2, "bm");
    marker_path(r, m2, sizeof m2, s2);
    rt_ctl(r, OP_BACKOFF, 200, "");
    rt_ctl(r, OP_HOLD, 4, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p1);
    ASSERT_TRUE(rt_wait_held(r, 4, 15000), "healer parked after the sweep");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p2);                    /* damage arrives mid-attempt */
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the second attempt heals both and clears");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact counts");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_clear_fails_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX], mp[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    marker_path(r, mp, sizeof mp, sh);
    rt_ctl(r, OP_BACKOFF, 300, "");
    rt_ctl(r, OP_FAIL_BMCLEAR, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "a failed marker clear fails the attempt: DEGRADED");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_BMN, "hs/t"), 1, "the entry still lists the shard");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STAT2, 0, ""), 0, "none quarantined: DEGRADED");
    char *w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kc\","
                      "\"value\":{\"s\":\"vc\",\"n\":3,\"c\":\"red\"}}");
    ASSERT_CONTAINS(w, "object writes paused", "a record write is refused");
    free(w);
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the retry rewrites the marker, rebuilds and clears");
    ASSERT_TRUE(access(mp, F_OK) != 0, "marker gone at the end");
    ASSERT_EQ_INT(rt_count_all(r), NREC, "records intact");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_sync_failure_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char mp[PATH_MAX];
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_FAIL_BM_SYNC, EIO, "");
    char *w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"ks\","
                      "\"value\":{\"s\":\"vs\",\"n\":4,\"c\":\"red\"},\"timeout_ms\":3000}");
    ASSERT_CONTAINS(w, "error", "the write whose bitmap sync failed errors");
    free(w);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "the object quarantined; healer parked");
    /* The window's flush failed, so it cannot converge: a committed write
       that does not converge quarantines both index kinds. */
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 3, "btree and bitmap kinds");
    ASSERT_EQ_INT(any_bmfix(r), 1, "the heal marker was written before the failing call returned");
    (void)mp;
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    ASSERT_EQ_INT(any_bmfix(r), 0, "marker removed after the rebuild");
    for (int c = 0; c < 6; c++) {
        int n = rt_count_color(r, COLORS[c]);
        ASSERT_TRUE(n == expect_color(c) || (c == 0 && n == expect_color(0) + 1), "counts exact (the failed write may have committed)");
    }
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_drop_claim_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char fp[PATH_MAX];
    snprintf(fp, sizeof fp, "%s/hs/t/indexes/.btheal-pending", r->env.db_root);
    rt_ctl(r, OP_BACKOFF, 5000, "");
    rt_ctl(r, OP_FAIL_FLAG_REMOVE, 1, "");
    rt_ctl(r, OP_QUARANTINE, 0, "hs/t");
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "a failed flag removal after the unlink: DEGRADED");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_FLAG, "hs/t"), 0, "flag_durable is 0 (the file is gone)");
    ASSERT_TRUE(access(fp, F_OK) != 0, "flag file gone");
    rt_ctl(r, OP_BACKOFF, 200, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the retry rewrites the flag and heals");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_plan_gate_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_GATE_CAP, 200, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "healer parked");
    rt_ctl(r, OP_FAIL_HEAL_N, 1, "");     /* armed before the release: the attempt fails */
    rt_ctl(r, OP_BACKOFF, 5000, "");
    rt_ctl(r, OP_RELEASE, 0, "");
    /* DEGRADED (bitmap gated, btree planned) does not gate reads */
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "the attempt failed: DEGRADED");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "bitmap-field find answers by scan");
    char *g = rt_q(r, "{\"mode\":\"find\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                      "[{\"field\":\"n\",\"op\":\"between\",\"value\":[10,19]}],\"order_by\":\"n\",\"fields\":\"n\"}");
    ASSERT_TRUE(g && strstr(g, "\"n\":10") && strstr(g, "\"n\":19"), "btree-field range still answers");
    free(g);
    char *ag = rt_q(r, "{\"mode\":\"aggregate\",\"dir\":\"hs\",\"object\":\"t\",\"aggregates\":[{\"fn\":\"count\",\"alias\":\"n\"}],"
                       "\"group_by\":\"c\"}");
    ASSERT_TRUE(ag && !strstr(ag, "\"error\""), "group-by on a gated bitmap field answers");
    free(ag);
    rt_ctl(r, OP_BACKOFF, 200, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 25000), "heals");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A field declared with both a bitmap (first) and a btree index: while the
   bitmap kind is DEGRADED the planner picks the btree, and the executor must
   follow it instead of walking the blocked bitmap shard. */
static int test_bmheal_mixed_field_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char *c = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"m\",\"splits\":8,"
                      "\"max_key\":16,\"fields\":[\"c:varchar:10\"],\"indexes\":[\"c:bitmap\",\"c\"]}");
    ASSERT_CONTAINS(c, "\"status\":\"created\"", "create mixed object");
    free(c);
    for (int i = 0; i < NREC; i++)
        free(rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"m\",\"key\":\"k%05d\","
                     "\"value\":{\"c\":\"%s\"}}", i, COLORS[i % 6]));
    int sh = -1;
    char p[PATH_MAX];
    for (int s = 0; s < 8 && sh < 0; s++) {
        snprintf(p, sizeof p, "%s/hs/m/indexes/c/%03x.bm", r->env.db_root, s);
        if (access(p, F_OK) == 0) sh = s;
    }
    ASSERT_TRUE(sh >= 0, "a bitmap shard exists");
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "healer parked");
    rt_ctl(r, OP_FAIL_HEAL_N, 1, "");
    rt_ctl(r, OP_BACKOFF, 5000, "");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state_obj(r, "hs/m", 2, 15000), "the attempt failed: DEGRADED");
    for (int k = 0; k < 6; k++) {
        char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"m\",\"criteria\":"
                          "[{\"field\":\"c\",\"op\":\"eq\",\"value\":\"%s\"}]}", COLORS[k]);
        ASSERT_TRUE(x && !strstr(x, "error") && atoi(x) == expect_color(k), "mixed field answers by btree while the bitmap is DEGRADED");
        free(x);
    }
    rt_ctl(r, OP_BACKOFF, 200, "");
    ASSERT_TRUE(rt_wait_state_obj(r, "hs/m", 0, 25000), "heals");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A heal attempt removes only the markers for shards it rebuilt: a marker
   written for another shard while the attempt is parked after its sweep
   survives, so that shard's evidence outlives the attempt. */
static int test_bmheal_keeps_uncovered_marker_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int a = -1, b = -1;
    for (int s = 0; s < 8; s++) {
        char p[PATH_MAX];
        idx_path(r, p, sizeof p, "c", s, "bm");
        if (access(p, F_OK) != 0) continue;
        if (a < 0) a = s; else if (b < 0) b = s;
    }
    ASSERT_TRUE(a >= 0 && b >= 0, "two bitmap shards exist");
    char pa[PATH_MAX], pb[PATH_MAX], mb[PATH_MAX], ma[PATH_MAX];
    idx_path(r, pa, sizeof pa, "c", a, "bm");
    idx_path(r, pb, sizeof pb, "c", b, "bm");
    marker_path(r, ma, sizeof ma, a);
    marker_path(r, mb, sizeof mb, b);
    rt_ctl(r, OP_HOLD, 5, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, pa);
    ASSERT_TRUE(rt_wait_held(r, 5, 15000), "attempt parked after the rebuild");
    /* Marker only, no runtime entry for b (production also quarantines it): the
       assertion is about what the attempt may delete. */
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENSURE_BM, 0, pb), 0, "marker for the other shard written meanwhile");
    rt_ctl(r, OP_RELEASE, 0, "");
    long long end = rt_now_ms() + 25000;
    while (access(ma, F_OK) == 0 && rt_now_ms() < end) usleep(20000);
    ASSERT_TRUE(access(ma, F_OK) != 0, "the rebuilt shard's marker is removed");
    ASSERT_EQ_INT(access(mb, F_OK), 0, "the uncovered shard's marker survives the attempt");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A failed bitmap flush at clean stop records a heal marker and withholds the
   clean-shutdown stamp. */
static int shutdown_flush_fails(int fail_marker) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char stamp[PATH_MAX], root[256];
    int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    snprintf(stamp, sizeof stamp, "%s/.shard-db.clean", root);
    rt_ctl(r, OP_FAIL_FLUSH, EIO, "");
    if (fail_marker) rt_ctl(r, OP_FAIL_MARKER, 1, "");   /* the eviction-time marker write fails; the flag flush retries it */
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_TRUE(access(stamp, F_OK) != 0, "the clean-shutdown stamp is withheld");
    ASSERT_TRUE(any_bmfix(r) >= 1, "a heal marker was recorded");
    ASSERT_EQ_INT(rt_start_again(r, root, port), 0, "restart after the unclean stop");
    ASSERT_EQ_INT(any_bmfix(r), 0, "the start repaired and removed the marker");
    ASSERT_EQ_INT(rt_count_all(r), NREC, "no record lost");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_shutdown_flush_fails_run(void) { return shutdown_flush_fails(0); }
/* The marker write at the failed flush also fails: btheal_flush_flags, which
   runs after the bitmap flush, still records it. */
static int test_bmheal_shutdown_flush_marker_retry_run(void) { return shutdown_flush_fails(1); }

/* Startup verify on a bitmap-only object (one with a btree would be rebuilt
   whole): a kill leaves a commit marker; every bitmap is then damaged. The
   check before the replay writes heal markers, bmfix_recover_all rebuilds the
   shards, and the replay then succeeds. */
static int test_bmheal_startup_verify_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    const char *drop[] = { "s", "n" };
    for (int i = 0; i < 2; i++) {
        char *x = rt_q(r, "{\"mode\":\"remove-index\",\"dir\":\"hs\",\"object\":\"t\",\"field\":\"%s\"}", drop[i]);
        ASSERT_TRUE(x && !strstr(x, "\"error\""), "remove btree index");
        free(x);
    }
    char root[256];
    int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_EQ_INT(tu_run_cmd("printf 'export DURABILITY_TEST_PAUSE_PHASE=win-A\\nexport DURABILITY_TEST_PAUSE_MS=60000\\n' >> \"$(dirname '%s')/db.env\"", root), 0, "arm the pause seam");
    ASSERT_EQ_INT(test_env_start_at(&r->env, root, port), 0, "start paused");
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 2000 };
    r->tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(r->tc, "connect");
    int acked = NREC;
    char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k%05d\","
                      "\"value\":{\"s\":\"v%05d\",\"n\":%d,\"c\":\"%s\"}}",
                   NREC, NREC, NREC, COLORS[NREC % 6]);
    ASSERT_TRUE(x == NULL, "insert still paused");
    free(x);
    tc_close(r->tc); r->tc = NULL;
    test_env_kill(&r->env);
    ASSERT_EQ_INT(tu_run_cmd("grep -v 'DURABILITY_TEST_PAUSE' \"$(dirname '%s')/db.env\" > \"$(dirname '%s')/db.env.tmp\" && mv \"$(dirname '%s')/db.env.tmp\" \"$(dirname '%s')/db.env\"",
                             root, root, root, root), 0, "disarm");
    int damaged = 0;
    for (int sh = 0; sh < 8; sh++) {
        char p[PATH_MAX];
        snprintf(p, sizeof p, "%s/hs/t/indexes/c/%03x.bm", root, sh);
        int fd = open(p, O_RDWR);
        if (fd < 0) continue;
        uint32_t bad = 0xdeadbeefu;
        if (pwrite(fd, &bad, 4, 0) == 4) damaged++;
        fsync(fd);
        close(fd);
    }
    ASSERT_TRUE(damaged > 0, "bitmap shards damaged");
    if (rt_start_again(r, root, port) != 0) { ASSERT_TRUE(0, "startup succeeds with damaged bitmaps and a kept marker"); free(r); return 1; }
    ASSERT_EQ_INT(rt_count_all(r), acked + 1, "in-flight record durable after recovery");
    /* shards no pending marker touched stay damaged until first use: the
       first read quarantines, the healer rebuilds them */
    for (int c = 0; c < 6; c++) (void)rt_count_color(r, COLORS[c]);
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "object healthy");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    int sum = 0;
    for (int c = 0; c < 6; c++) {
        int n = rt_count_color(r, COLORS[c]);
        ASSERT_TRUE(n >= 0, "bitmap count answers (no error)");
        sum += n;
    }
    ASSERT_EQ_INT(sum, acked + 1, "bitmap counts add up to every record");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A cached mapping is damaged in place (what a warm file looks like after a
   stray write): the cached-open check reports it, the heal publishes over it
   and later opens see the new file. */
static int test_bmheal_heal_cached_damage_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "warm every bitmap shard");
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    int fd = open(p, O_RDWR);
    ASSERT_TRUE(fd >= 0, "open the warm file");
    uint32_t bad = 0xdeadbeefu;
    ASSERT_TRUE(fd >= 0 && pwrite(fd, &bad, 4, 0) == 4, "damage behind the warm mapping");
    if (fd >= 0) close(fd);
    rt_ctl(r, OP_BACKOFF, 200, "");
    int saw_error = 0;
    for (int i = 0; i < 6; i++) {
        char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"t\",\"criteria\":"
                          "[{\"field\":\"c\",\"op\":\"eq\",\"value\":\"%s\"}]}", COLORS[i]);
        if (x && strstr(x, "\"error\"")) saw_error = 1;
        else ASSERT_TRUE(x && atoi(x) == expect_color(i), "exact count or an error, never wrong");
        free(x);
    }
    ASSERT_TRUE(saw_error || rt_ctl(r, OP_STAT2, 5, "") >= 1,
                "the cached damage was detected (an error or a bitmap quarantine)");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact after the heal (new file served)");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no marker left");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A failed remap msync on a live resplit: the resplit keeps .bmfix-<t>, the
   damaged hook quarantines t, and the heal rebuilds it and removes the marker. */
static int test_bmheal_apply_msync_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open_kf(r, 64) != 0) { free(r); return 1; }
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_FAIL_BM_APPLY, EIO, "c/");
    rt_ctl(r, OP_GATE_CAP, 300, "");
    int failed_at = -1, acked = NREC;
    for (int i = NREC; i < NREC + 4000 && failed_at < 0; i++) {
        char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k%05d\","
                          "\"value\":{\"s\":\"v%05d\",\"n\":%d,\"c\":\"%s\"},\"timeout_ms\":2000}",
                       i, i, i, COLORS[i % 6]);
        if (x && !strstr(x, "\"error\"")) acked++; else failed_at = i;
        free(x);
    }
    ASSERT_TRUE(failed_at >= 0, "the resplit's apply failure surfaced as an error on the triggering insert");
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "object quarantined; healer parked");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 2, "BITMAP kind");
    ASSERT_TRUE(any_bmfix(r) >= 1, "the resplit's marker is kept");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "healed");
    ASSERT_EQ_INT(any_bmfix(r), 0, "markers removed after the rebuild");
    int total = rt_count_all(r), sum = 0;
    for (int c = 0; c < 6; c++) {
        int n = rt_count_color(r, COLORS[c]);
        ASSERT_TRUE(n >= 0, "bitmap count answers");
        sum += n;
    }
    ASSERT_EQ_INT(sum, total, "bitmap counts add up to every record");
    ASSERT_TRUE(total == acked || total == acked + 1, "no record lost (the failed insert may have committed)");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- plan tests added after the first review ---- */

static int sum_colors(Rt *r) {
    int sum = 0;
    for (int c = 0; c < 6; c++) {
        int n = rt_count_color(r, COLORS[c]);
        if (n < 0) return -1;
        sum += n;
    }
    return sum;
}

/* A btree path merges into a BITMAP-only entry while the healer waits for the
   object lock: the attempt takes the full path and writes its own flag. */
static int test_bmheal_kinds_merge_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX], idxp[PATH_MAX], fp[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    idx_path(r, idxp, sizeof idxp, "s", 0, "idx");
    snprintf(fp, sizeof fp, "%s/hs/t/indexes/.btheal-pending", r->env.db_root);
    rt_ctl(r, OP_HOLD, 2, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 2, 15000), "healer parked holding the object lock");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 2, "BITMAP-only so far");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, idxp);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_KINDS, "hs/t"), 3, "the btree path merged in");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "the attempt heals both kinds");
    ASSERT_TRUE(access(fp, F_OK) != 0, ".btheal-pending gone");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no heal marker left");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact bitmap counts");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Second part: the btree flag cannot be written. A merge sets no durable bit,
   the attempt fails (DEGRADED), and once the fault clears the retry heals. */
static int test_bmheal_kinds_merge_flag_fails_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX], idxp[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    idx_path(r, idxp, sizeof idxp, "s", 0, "idx");
    rt_ctl(r, OP_BACKOFF, 300, "");
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "healer parked");
    rt_ctl(r, OP_FAIL_FLAG, 1000, ".btheal-pending");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, idxp);
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_FLAG, "hs/t"), 0, "the merge set no durable bit");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 2, 15000), "the flag write failure fails the attempt");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_FLAG, "hs/t"), 0, "still no durable bit");
    rt_ctl(r, OP_FAIL_FLAG, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 25000), "heals once the fault clears");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact counts");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* The sweep and the rebuild re-open the listed damaged shard without
   re-quarantining it: dmg_seq stays put and one attempt heals. */
static int test_bmheal_no_self_loop_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_HOLD, 4, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    unsigned long long seq0 = rt_ctl(r, OP_ENTRY, E_SEQ, "hs/t");
    ASSERT_TRUE(rt_wait_held(r, 4, 15000), "the sweep finished");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_SEQ, "hs/t"), (int)seq0, "the sweep did not grow the damage set");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_FAILS, "hs/t"), 0, "no failed attempt");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STAT2, 6, ""), 1, "exactly one successful attempt");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Outside a heal attempt no bitmap edit is ever skipped. */
static int test_bmheal_live_replay_no_skip_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    rt_ctl(r, OP_HOLD, 1, "");
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_held(r, 1, 15000), "quarantined, no attempt running");
    for (int s = 0; s < 8; s++)
        ASSERT_EQ_INT((int)rt_ctl(r, OP_SKIP_BM, (unsigned long long)s, "hs/t"), 0,
                      "no kf shard's bitmap edit is skipped outside an attempt");
    rt_ctl(r, OP_RELEASE, 0, "");
    ASSERT_TRUE(rt_wait_state(r, 0, 20000), "healed");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* An object marked .bmfix-disabled heals through the full reindex path. */
static int test_bmheal_disabled_full_path_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    int sh = rt_pick_shard(r);
    char p[PATH_MAX], dp[PATH_MAX];
    idx_path(r, p, sizeof p, "c", sh, "bm");
    snprintf(dp, sizeof dp, "%s/hs/t/indexes/.bmfix-disabled", r->env.db_root);
    int fd = open(dp, O_WRONLY | O_CREAT, 0644);
    ASSERT_TRUE(fd >= 0, "write the disabled flag");
    if (fd >= 0) { fsync(fd); close(fd); }
    rt_ctl(r, OP_QUARANTINE_PATH, 0, p);
    ASSERT_TRUE(rt_wait_state(r, 0, 25000), "healed");
    ASSERT_TRUE(access(dp, F_OK) != 0, "the full path cleared .bmfix-disabled");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no heal marker left");
    for (int c = 0; c < 6; c++)
        ASSERT_EQ_INT(rt_count_color(r, COLORS[c]), expect_color(c), "exact counts");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A write whose bitmap sync fails keeps its commit marker; the heal sweep
   replays it (bitmap edit skipped, rebuilt from the records instead). */
static int test_bmheal_replay_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    rt_ctl(r, OP_FAIL_BM_SYNC, EIO, "");
    char *w = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"kr\","
                      "\"value\":{\"s\":\"vr\",\"n\":4,\"c\":\"red\"},\"timeout_ms\":3000}");
    ASSERT_CONTAINS(w, "error", "the write whose bitmap sync failed errors");
    free(w);
    ASSERT_TRUE(rt_wait_state(r, 0, 25000), "healed");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no heal marker left");
    ASSERT_EQ_INT(rt_count_all(r), NREC + 1, "the kept marker was replayed forward");
    ASSERT_EQ_INT(rt_count_color(r, "red"), expect_color(0) + 1, "the bitmap holds the replayed record");
    ASSERT_EQ_INT(sum_colors(r), NREC + 1, "bitmaps cover every record");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A bulk write spans several kf shards; one sync fails. Whatever committed
   (some shards applied normally, the damaged shard rebuilt) ends in the
   bitmaps exactly. */
static int test_bmheal_replay_other_shard_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char req[8192];
    size_t off = 0;
    tu_appendf(req, sizeof req, &off, "{\"mode\":\"bulk-insert\",\"dir\":\"hs\",\"object\":\"t\",\"records\":[");
    for (int i = NREC; i < NREC + 40; i++)
        tu_appendf(req, sizeof req, &off,
                   "%s{\"key\":\"k%05d\",\"value\":{\"s\":\"v%05d\",\"n\":%d,\"c\":\"%s\"}}",
                   i == NREC ? "" : ",", i, i, i, COLORS[i % 6]);
    tu_appendf(req, sizeof req, &off, "],\"timeout_ms\":3000}");
    rt_ctl(r, OP_FAIL_BM_SYNC, EIO, "");
    char *w = NULL;
    if (tc_request(r->tc, req, &w) != 0) { free(w); w = NULL; }
    free(w);
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "healed");
    ASSERT_EQ_INT(any_bmfix(r), 0, "no heal marker left");
    int total = rt_count_all(r);
    ASSERT_TRUE(total >= NREC && total <= NREC + 40, "record count within the batch bounds");
    ASSERT_EQ_INT(sum_colors(r), total, "every committed record is in a bitmap, none twice");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* Startup heal of a flagged object whose rebuild works but whose flag removal
   fails after the unlink: the object registers DEGRADED without claiming the
   flag is durable, and the retry heals it. */
static int test_bmheal_startup_heal_bit_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char root[256], fp[PATH_MAX];
    int port = r->env.port;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    snprintf(fp, sizeof fp, "%s/hs/t/indexes/.btheal-pending", root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    ASSERT_EQ_INT(tu_run_cmd("echo 'export BT_TEST_EXIT_AT=1' >> \"$(dirname '%s')/db.env\"", root), 0, "arm the crash seam");
    if (rt_start_again(r, root, port) != 0) { free(r); return 1; }
    int crashed = 0;
    for (int i = NREC; i < NREC + 4000 && !crashed; i++) {
        char *x = rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"t\",\"key\":\"k%05d\","
                          "\"value\":{\"s\":\"v%05d\",\"n\":%d,\"c\":\"%s\"}}", i, i, i, COLORS[i % 6]);
        if (!x || strstr(x, "\"error\"")) crashed = 1;
        free(x);
    }
    ASSERT_TRUE(crashed, "the seam killed the daemon mid-split");
    tc_close(r->tc); r->tc = NULL;
    test_env_kill(&r->env);
    ASSERT_EQ_INT(tu_run_cmd("grep -v 'BT_TEST_EXIT_AT' \"$(dirname '%s')/db.env\" > \"$(dirname '%s')/db.env.tmp\" && mv \"$(dirname '%s')/db.env.tmp\" \"$(dirname '%s')/db.env\"",
                             root, root, root, root), 0, "disarm");
    ASSERT_EQ_INT(tu_run_cmd("echo 'export BTHEAL_TEST_FAIL_FLAG_REMOVE=1' >> \"$(dirname '%s')/db.env\"", root), 0, "arm the flag-removal fault");
    ASSERT_EQ_INT(tu_run_cmd("echo 'export BTHEAL_TEST_BACKOFF_MS=5000' >> \"$(dirname '%s')/db.env\"", root), 0, "short heal backoff");
    if (rt_start_again(r, root, port) != 0) { ASSERT_TRUE(0, "startup serves despite the failed flag removal"); free(r); return 1; }
    /* the 5 s backoff keeps the entry observable: the flag file is gone and the
       entry must not claim it is durable (fails on the base: bit stayed 1) */
    ASSERT_EQ_INT((int)rt_ctl(r, OP_STATE, 0, "hs/t"), 2, "the failed flag removal registers DEGRADED");
    ASSERT_EQ_INT((int)rt_ctl(r, OP_ENTRY, E_FLAG, "hs/t"), 0, "no durable-flag claim without the file");
    ASSERT_TRUE(access(fp, F_OK) != 0, "the flag file is gone");
    ASSERT_TRUE(rt_wait_state(r, 0, 30000), "the retry heals");
    ASSERT_TRUE(access(fp, F_OK) != 0, "no heal flag left");
    ASSERT_TRUE(rt_count_all(r) >= NREC, "records served after the heal");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A kf rebuild (vacuum) meets a damaged bitmap of one field: the fault
   quarantines the kf shard's bitmaps, and the healthy sibling field's file of
   the same shard id is then blocked too. The rebuild must skip both (keeping
   the marker) instead of abandoning the compaction; the heal repairs them. */
static int test_bmheal_resplit_skip_run(void) {
    Rt *r = calloc(1, sizeof *r);
    if (rt_open(r) != 0) { free(r); return 1; }
    char *c = rt_q(r, "{\"mode\":\"create-object\",\"dir\":\"hs\",\"object\":\"u\",\"splits\":8,"
                      "\"max_key\":16,\"fields\":[\"a:varchar:10\",\"b:varchar:10\"],"
                      "\"indexes\":[\"a:bitmap\",\"b:bitmap\"]}");
    ASSERT_CONTAINS(c, "\"status\":\"created\"", "create the two-bitmap object");
    free(c);
    for (int i = 0; i < 60; i++)
        free(rt_q(r, "{\"mode\":\"insert\",\"dir\":\"hs\",\"object\":\"u\",\"key\":\"k%05d\","
                     "\"value\":{\"a\":\"%s\",\"b\":\"%s\"}}", i, COLORS[i % 6], COLORS[i % 3]));
    for (int i = 0; i < 60; i += 2)   /* tombstones, so the vacuum really rebuilds the keyfiles */
        free(rt_q(r, "{\"mode\":\"delete\",\"dir\":\"hs\",\"object\":\"u\",\"key\":\"k%05d\"}", i));
    char root[256], p[PATH_MAX];
    int port = r->env.port, sh = -1;
    snprintf(root, sizeof root, "%s", r->env.db_root);
    tc_close(r->tc); r->tc = NULL;
    test_env_stop_keep(&r->env);
    for (int s2 = 0; s2 < 8 && sh < 0; s2++) {
        snprintf(p, sizeof p, "%s/hs/u/indexes/a/%03x.bm", root, s2);
        if (access(p, F_OK) == 0) sh = s2;
    }
    ASSERT_TRUE(sh >= 0, "a bitmap shard exists");
    snprintf(p, sizeof p, "%s/hs/u/indexes/a/%03x.bm", root, sh);
    int fd = open(p, O_RDWR);
    uint32_t bad = 0xdeadbeefu;
    ASSERT_TRUE(fd >= 0 && pwrite(fd, &bad, 4, 0) == 4, "damage field a's bitmap");
    if (fd >= 0) { fsync(fd); close(fd); }
    if (rt_start_again(r, root, port) != 0) { free(r); return 1; }
    char *v = rt_q(r, "{\"mode\":\"vacuum\",\"dir\":\"hs\",\"object\":\"u\"}");
    ASSERT_TRUE(v && strstr(v, "\"status\":\"vacuumed\""), "vacuum compacts despite the damaged and the blocked sibling bitmap");
    free(v);
    char q[256];
    long long end = rt_now_ms() + 30000;
    int healthy = 0;
    while (rt_now_ms() < end && !healthy) {
        char *x = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"u\",\"criteria\":"
                          "[{\"field\":\"a\",\"op\":\"eq\",\"value\":\"green\"}]}");
        healthy = x && !strstr(x, "error") && atoi(x) == 10;
        free(x);
        if (!healthy) usleep(100000);
    }
    ASSERT_TRUE(healthy, "field a answers exactly after the heal");
    char *y = rt_q(r, "{\"mode\":\"count\",\"dir\":\"hs\",\"object\":\"u\",\"criteria\":"
                      "[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"green\"}]}");
    snprintf(q, sizeof q, "%s", y ? y : "");
    free(y);
    ASSERT_EQ_INT(atoi(q), 10, "field b answers exactly");
    rt_close(r);
    free(r);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bmheal-heal-shard", test_bmheal_heal_shard_run)
TEST_REGISTER("test-bmheal-evidence-before-sweep", test_bmheal_evidence_before_sweep_run)
TEST_REGISTER("test-bmheal-crash-after-sweep", test_bmheal_crash_after_sweep_run)
TEST_REGISTER("test-bmheal-evidence-write-fails", test_bmheal_evidence_write_fails_run)
TEST_REGISTER("test-bmheal-degraded", test_bmheal_degraded_run)
TEST_REGISTER("test-bmheal-mixed", test_bmheal_mixed_run)
TEST_REGISTER("test-bmheal-concurrent-merge", test_bmheal_concurrent_merge_run)
TEST_REGISTER("test-bmheal-clear-fails", test_bmheal_clear_fails_run)
TEST_REGISTER("test-bmheal-sync-failure", test_bmheal_sync_failure_run)
TEST_REGISTER("test-bmheal-drop-claim", test_bmheal_drop_claim_run)
TEST_REGISTER("test-bmheal-plan-gate", test_bmheal_plan_gate_run)
TEST_REGISTER("test-bmheal-mixed-field", test_bmheal_mixed_field_run)
TEST_REGISTER("test-bmheal-keeps-uncovered-marker", test_bmheal_keeps_uncovered_marker_run)
TEST_REGISTER("test-bmheal-shutdown-flush-fails", test_bmheal_shutdown_flush_fails_run)
TEST_REGISTER("test-bmheal-shutdown-flush-marker-retry", test_bmheal_shutdown_flush_marker_retry_run)
TEST_REGISTER("test-bmheal-startup-verify", test_bmheal_startup_verify_run)
TEST_REGISTER("test-bmheal-heal-cached-damage", test_bmheal_heal_cached_damage_run)
TEST_REGISTER("test-bmheal-apply-msync", test_bmheal_apply_msync_run)
TEST_REGISTER("test-bmheal-kinds-merge", test_bmheal_kinds_merge_run)
TEST_REGISTER("test-bmheal-kinds-merge-flag-fails", test_bmheal_kinds_merge_flag_fails_run)
TEST_REGISTER("test-bmheal-no-self-loop", test_bmheal_no_self_loop_run)
TEST_REGISTER("test-bmheal-live-replay-no-skip", test_bmheal_live_replay_no_skip_run)
TEST_REGISTER("test-bmheal-disabled-full-path", test_bmheal_disabled_full_path_run)
TEST_REGISTER("test-bmheal-replay", test_bmheal_replay_run)
TEST_REGISTER("test-bmheal-replay-other-shard", test_bmheal_replay_other_shard_run)
TEST_REGISTER("test-bmheal-startup-heal-bit", test_bmheal_startup_heal_bit_run)
TEST_REGISTER("test-bmheal-resplit-skip", test_bmheal_resplit_skip_run)
