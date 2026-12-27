/* src/test/cases/test_bulk_merge_budget.c
 *
 * Bulk merge-memory budget (docs/plans/2026-12-26-index-merge-budget.md).
 * Covers the btree bulk-merge estimate and interval helpers, the 16x
 * boundary request, delete-interval rebuild, shared-index multi-shard
 * estimates, probe/precompute counts, and zero/overflow edge cases.
 */
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <errno.h>

#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include "btree.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"

#define DIR "imb"
#define MIB (1024ull * 1024ull)
#define KIB (1024ull)

static ShardDb *pdb;
static size_t saved_budget;
static int saved_window;

static void b_begin(void) {
    pdb = test_get_process_db();
    saved_budget = pdb->query_buffer_max_bytes;
    saved_window = pdb->bulk_commit_window;
}
static void b_end(void) {
    if (pdb) {
        pdb->query_buffer_max_bytes = saved_budget;
        pdb->bulk_commit_window = saved_window;
    }
}
static int req(const char *json, char **out) {
    char *r = NULL;
    int rc = tu_pdb_request(pdb, json, &r);
    if (out) *out = r; else { shard_db_free_result(r); }
    return rc;
}
static int req_ok(const char *json, char **out) {
    char *r = NULL;
    int rc = req(json, &r);
    int bad = rc != 0 || !r || strstr(r, "\"error\"") != NULL;
    if (out) *out = r; else shard_db_free_result(r);
    return bad ? -1 : 0;
}
static int count_of(const char *obj) {
    char q[256], *r = NULL;
    snprintf(q, sizeof(q), "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"%s\"}", obj);
    req(q, &r);
    int n = r ? atoi(r) : -1;
    shard_db_free_result(r);
    return n;
}
static void mk_obj(const char *obj, const char *fields, const char *indexes) {
    char q[2048];
    snprintf(q, sizeof(q),
             "{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"%s\","
             "\"splits\":4,\"max_key\":16,\"fields\":%s,\"indexes\":%s}",
             obj, fields, indexes);
    char *r = NULL;
    req(q, &r);
    shard_db_free_result(r);
}
static char *build_insert(const char *obj, const char *prefix, size_t n,
                          size_t start, int if_not_exists) {
    size_t cap = n * 96 + 512;
    char *b = malloc(cap);
    if (!b) return NULL;
    size_t u = 0;
    tu_appendf(b, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"%s\"%s,\"records\":[",
               obj, if_not_exists ? ",\"if_not_exists\":true" : "");
    for (size_t i = 0; i < n; i++)
        tu_appendf(b, cap, &u, "%s{\"key\":\"%s%08zu\",\"value\":{\"a\":%zu}}",
                   i ? "," : "", prefix, start + i, start + i);
    tu_appendf(b, cap, &u, "]}");
    return b;
}
static char *build_update(const char *obj, char *const *keys, const size_t *ids,
                          size_t n) {
    size_t cap = n * 96 + 512;
    char *b = malloc(cap);
    if (!b) return NULL;
    size_t u = 0;
    tu_appendf(b, cap, &u,
               "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"records\":[",
               obj);
    for (size_t i = 0; i < n; i++)
        tu_appendf(b, cap, &u, "%s{\"key\":\"%s\",\"value\":{\"a\":%zu}}",
                   i ? "," : "", keys[i], ids[i]);
    tu_appendf(b, cap, &u, "]}");
    return b;
}
static int shard_of(const char *key) {
    uint8_t h[16];
    compute_hash_raw(key, strlen(key), h);
    return compute_record_shard(h, 4);
}
/* Collect n keys whose record shard is shard (keys start with prefix). */
static size_t collect_shard_keys(const char *prefix, int shard, size_t n,
                                 char keys[][32]) {
    size_t got = 0;
    for (unsigned long i = 0; got < n && i < 1000000; i++) {
        char k[32];
        snprintf(k, sizeof(k), "%s%08lu", prefix, i);
        if (shard_of(k) == shard) {
            snprintf(keys[got], 32, "%s", k);
            got++;
        }
    }
    return got;
}

/* ---- direct btree helper/estimate tests -------------------------------- */

static int cmp_str_entry(const void *a, const void *b) {
    const BtEntry *x = a, *y = b;
    size_t m = x->vlen < y->vlen ? x->vlen : y->vlen;
    int r = memcmp(x->value, y->value, m);
    if (r != 0) return r;
    if (x->vlen != y->vlen) return x->vlen < y->vlen ? -1 : 1;
    return memcmp(x->hash, y->hash, BT_HASH_SIZE);
}
static BtEntry *make_entries(const char *prefix, size_t start, size_t n,
                             char *buf) {
    BtEntry *e = calloc(n, sizeof(*e));
    if (!e) return NULL;
    for (size_t i = 0; i < n; i++) {
        char *p = buf + i * 32;
        snprintf(p, 32, "%s%08zu", prefix, start + i);
        e[i].value = p;
        e[i].vlen = strlen(p);
        compute_hash_raw(p, e[i].vlen, e[i].hash);
    }
    qsort(e, n, sizeof(*e), cmp_str_entry);
    return e;
}
static int test_btree_merge_estimate_run(void) {
    char dir[128], path[256];
    snprintf(dir, sizeof(dir), "/tmp/shard-db-merge-budget-%d", (int)getpid());
    mkdir(dir, 0700);
    struct { size_t E; size_t M; int missing; } cases[] = {
        {1600, 100, 0}, {1601, 100, 0}, {500, 100, 0}, {0, 100, 1}
    };
    for (size_t c = 0; c < sizeof(cases) / sizeof(cases[0]); c++) {
        snprintf(path, sizeof(path), "%s/case%zu.idx", dir, c);
        unlink(path);
        if (cases[c].E) {
            size_t E = cases[c].E;
            char *buf = malloc(E * 32);
            BtEntry *e = make_entries("k", 0, E, buf);
            ASSERT_TRUE(e != NULL, "entries alloc");
            int rc = btree_bulk_build(path, e, E);
            ASSERT_EQ_INT(rc, 0, "btree_bulk_build");
            free(e); free(buf);
            ASSERT_TRUE(btree_bulk_merge_existing_entries(path) == E,
                        "valid file probe returns header entry_count");
        }
        size_t M = cases[c].M;
        char *nbuf = malloc(M * 32);
        BtEntry *ne = make_entries("n", 0, M, nbuf);
        ASSERT_TRUE(ne != NULL, "new entries alloc");
        atomic_store(&g_shard_test_bt_merge_hwm, 0);
        int rc = btree_bulk_merge(path, ne, M);
        ASSERT_EQ_INT(rc, 0, "btree_bulk_merge");
        size_t hwm = atomic_load(&g_shard_test_bt_merge_hwm);
        size_t est = btree_bulk_merge_estimate_bytes(cases[c].E, M);
        ASSERT_TRUE(est > 0, "estimate positive");
        ASSERT_TRUE(hwm > 0 && hwm <= est, "merge hwm within estimate");
        free(ne); free(nbuf);
        unlink(path);
    }
    ASSERT_TRUE(btree_bulk_merge_uses_inplace(1601, 100), "in-place at 1601/100");
    ASSERT_TRUE(!btree_bulk_merge_uses_inplace(1600, 100), "rebuild at 1600/100");
    ASSERT_TRUE(btree_bulk_merge_uses_inplace(1001, 62), "in-place at 1001/62");
    ASSERT_TRUE(!btree_bulk_merge_uses_inplace(1000, 62), "rebuild at 1000/62");
    ASSERT_TRUE(btree_bulk_merge_existing_entries(path) == 0, "missing path probe=0");
    /* probe counters: missing path attempt counts once */
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    (void)btree_bulk_merge_existing_entries(path);
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1,
                "probe open counter increments for missing path");
    /* corrupt-magic file: probe returns st_size/21 bound */
    {
        int fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0644);
        ASSERT_TRUE(fd >= 0, "corrupt file create");
        char junk[100];
        memset(junk, 'x', sizeof(junk));
        ssize_t wr = write(fd, junk, sizeof(junk));
        close(fd);
        ASSERT_TRUE(wr == (ssize_t)sizeof(junk), "corrupt file write");
        ASSERT_TRUE(btree_bulk_merge_existing_entries(path) == (100 / 21),
                    "corrupt file probe bound");
        unlink(path);
    }
    /* overflow + zero semantics */
    ASSERT_TRUE(btree_bulk_merge_estimate_bytes(SIZE_MAX / 2, SIZE_MAX / 2) == SIZE_MAX,
                "estimate saturates");
    ASSERT_TRUE(btree_bulk_merge_peak_bytes(SIZE_MAX / 2, SIZE_MAX / 2,
                                            SIZE_MAX / 2, 1) == SIZE_MAX,
                "peak saturates");
    ASSERT_TRUE(btree_bulk_merge_estimate_bytes(1600, 0) == 0, "estimate M=0");
    ASSERT_TRUE(btree_bulk_merge_peak_bytes(1600, 0, 0, 1) == 0, "peak zero");
    ASSERT_TRUE(!btree_bulk_merge_uses_inplace(1600, 0), "uses_inplace M=0");
    ASSERT_TRUE(!btree_bulk_merge_uses_inplace(SIZE_MAX, SIZE_MAX / 8),
                "uses_inplace overflow false");
    /* interval helper */
    ASSERT_TRUE(btree_bulk_merge_peak_bytes(1601, 100, 100, 1) ==
                btree_bulk_merge_estimate_bytes(1600, 100),
                "delete interval charges rebuild at E=1600");
    ASSERT_TRUE(btree_bulk_merge_peak_bytes(1601, 100, 100, 0) ==
                btree_inplace_scratch_bytes(),
                "no-delete interval charges in-place");
    rmdir(dir);
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- shared helpers for request tests ---------------------------------- */

/* ---- request boundary test --------------------------------------------- */

static int test_bulk_merge_budget_boundary_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    mk_obj("bnd_a", "[\"a:int\"]", "[\"a:btree\"]");
    mk_obj("bnd_b", "[\"a:int\"]", "[\"a:btree\"]");
    pdb->query_buffer_max_bytes = 256 * MIB;

    char *seed_a = build_insert("bnd_a", "s", 1600, 0, 0);
    ASSERT_NOT_NULL(seed_a, "seed A");
    ASSERT_TRUE(req_ok(seed_a, &r) == 0, "seed A commits");
    shard_db_free_result(r); r = NULL; free(seed_a);
    char *seed_b = build_insert("bnd_b", "s", 1601, 0, 0);
    ASSERT_NOT_NULL(seed_b, "seed B");
    ASSERT_TRUE(req_ok(seed_b, &r) == 0, "seed B commits");
    shard_db_free_result(r); r = NULL; free(seed_b);

    char keys[100][32];
    ASSERT_EQ_INT((int)collect_shard_keys("t", 0, 100, keys), 100, "100 shard-0 keys");
    /* B request built directly */
    size_t cap = 100 * 96 + 512; char *reqb = malloc(cap); size_t u = 0;
    tu_appendf(reqb, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"bnd_b\","
               "\"if_not_exists\":true,\"records\":[");
    for (int i = 0; i < 100; i++)
        tu_appendf(reqb, cap, &u, "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                   i ? "," : "", keys[i], 100000 + i);
    tu_appendf(reqb, cap, &u, "]}");
    pdb->query_buffer_max_bytes = 256 * MIB;
    atomic_store(&g_shard_test_bulk_need, 0);
    ASSERT_TRUE(req_ok(reqb, &r) == 0, "B high-budget request commits");
    shard_db_free_result(r); r = NULL;
    size_t need_in_place = atomic_load(&g_shard_test_bulk_need);
    ASSERT_TRUE(need_in_place > 0, "in-place need recorded");

    /* Same request to A at tight budget: refused before write. */
    char *reqa = malloc(cap); u = 0;
    tu_appendf(reqa, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"bnd_a\","
               "\"if_not_exists\":true,\"records\":[");
    for (int i = 0; i < 100; i++)
        tu_appendf(reqa, cap, &u, "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                   i ? "," : "", keys[i], 100000 + i);
    tu_appendf(reqa, cap, &u, "]}");
    pdb->query_buffer_max_bytes = need_in_place + 256 * KIB;
    r = NULL;
    int rc = req(reqa, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded: needs about") != NULL,
                "tight A request refused with budget error");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded: needs about") != NULL,
                "budget error text present");
    ASSERT_TRUE(!r || strstr(r, "\"inserted\"") == NULL, "refusal not partial success");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("bnd_a"), 1600, "refused request wrote nothing");

    /* Add one seed row to A (E -> 1601), then same tight request succeeds. */
    pdb->query_buffer_max_bytes = 256 * MIB;
    char *extra = build_insert("bnd_a", "z", 1, 0, 0);
    ASSERT_TRUE(req_ok(extra, &r) == 0, "extra seed");
    shard_db_free_result(r); r = NULL; free(extra);
    pdb->query_buffer_max_bytes = need_in_place + 256 * KIB;
    r = NULL;
    ASSERT_TRUE(req_ok(reqa, &r) == 0, "tight A request accepted after E>1600");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("bnd_a"), 1701, "accepted request inserted 100");

    free(reqa); free(reqb);
    tu_pdb_drop_object(pdb, DIR, "bnd_a");
    tu_pdb_drop_object(pdb, DIR, "bnd_b");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- delete-interval rebuild test -------------------------------------- */

static int test_bulk_merge_delete_rebuild_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    mk_obj("del_d0", "[\"a:int\"]", "[\"a:btree\"]");
    mk_obj("del_d1", "[\"a:int\"]", "[\"a:btree\"]");
    pdb->query_buffer_max_bytes = 256 * MIB;
    char *s0 = build_insert("del_d0", "s", 1601, 0, 0);
    char *s1 = build_insert("del_d1", "s", 1601, 0, 0);
    ASSERT_NOT_NULL(s0, "del d0 seed"); ASSERT_NOT_NULL(s1, "del d1 seed");
    ASSERT_TRUE(req_ok(s0, &r) == 0, "d0 seed commits"); shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(req_ok(s1, &r) == 0, "d1 seed commits"); shard_db_free_result(r); r = NULL;
    free(s0); free(s1);

    char keys[100][32]; char *kp[100]; size_t ids[100];
    ASSERT_EQ_INT((int)collect_shard_keys("s", 0, 100, keys), 100, "target keys");
    for (int i = 0; i < 100; i++) { kp[i] = keys[i]; ids[i] = 500000 + (size_t)i; }
    char *upd1 = build_update("del_d1", kp, ids, 100);
    char *upd0 = build_update("del_d0", kp, ids, 100);
    ASSERT_NOT_NULL(upd1, "d1 update"); ASSERT_NOT_NULL(upd0, "d0 update");

    atomic_store(&g_shard_test_bulk_need, 0);
    ASSERT_TRUE(req_ok(upd1, &r) == 0, "D1 high-budget update commits");
    shard_db_free_result(r); r = NULL;
    size_t n_rebuild = atomic_load(&g_shard_test_bulk_need);
    ASSERT_TRUE(n_rebuild > 0, "N_rebuild recorded");
    size_t delta = btree_bulk_merge_peak_bytes(1601, 100, 100, 1) -
                   btree_bulk_merge_peak_bytes(1601, 100, 100, 0);
    ASSERT_TRUE(delta > 64 * KIB, "delta large enough");
    pdb->query_buffer_max_bytes = n_rebuild - delta + 256 * KIB;
    r = NULL;
    int rc = req(upd0, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "D0 tight update refused");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "D0 tight error text");
    ASSERT_TRUE(!r || strstr(r, "\"updated\"") == NULL, "D0 refusal not partial success");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("del_d0"), 1601, "D0 unchanged after refusal");
    pdb->query_buffer_max_bytes = 256 * MIB;
    r = NULL;
    ASSERT_TRUE(req_ok(upd0, &r) == 0, "D0 high-budget update commits");
    ASSERT_TRUE(r && strstr(r, "\"updated\":100") != NULL, "D0 updated 100");
    shard_db_free_result(r);
    free(upd0); free(upd1);
    tu_pdb_drop_object(pdb, DIR, "del_d0");
    tu_pdb_drop_object(pdb, DIR, "del_d1");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- shared-index multi-shard test ------------------------------------- */

static int test_bulk_merge_shared_index_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    const char *objs[4] = {"sh_t0", "sh_t1", "sh_d0", "sh_d1"};
    for (int i = 0; i < 4; i++) mk_obj(objs[i], "[\"a:int\"]", "[\"a:btree\"]");
    pdb->query_buffer_max_bytes = 256 * MIB;
    char *s = NULL;
    s = build_insert("sh_t0", "s", 900, 0, 0); ASSERT_TRUE(req_ok(s, &r) == 0, "t0 seed"); shard_db_free_result(r); r = NULL; free(s);
    s = build_insert("sh_t1", "s", 900, 0, 0); ASSERT_TRUE(req_ok(s, &r) == 0, "t1 seed"); shard_db_free_result(r); r = NULL; free(s);
    s = build_insert("sh_d0", "s", 1701, 0, 0); ASSERT_TRUE(req_ok(s, &r) == 0, "d0 seed"); shard_db_free_result(r); r = NULL; free(s);
    s = build_insert("sh_d1", "s", 1701, 0, 0); ASSERT_TRUE(req_ok(s, &r) == 0, "d1 seed"); shard_db_free_result(r); r = NULL; free(s);

    /* choose 100 keys per shard for insert case ("i..." prefixed) */
    char ikeys[4][100][32];
    for (int sh = 0; sh < 4; sh++)
        ASSERT_EQ_INT((int)collect_shard_keys("i", sh, 100, ikeys[sh]), 100, "insert keys");
    /* choose 100 seeded keys per shard for delete case */
    char dkeys[4][100][32];
    for (int sh = 0; sh < 4; sh++)
        ASSERT_EQ_INT((int)collect_shard_keys("s", sh, 100, dkeys[sh]), 100, "delete keys");

    size_t pool = (size_t)parallel_io_pool_size();
    size_t K = pool < 1 ? 1 : (pool < 4 ? pool : 4);
    size_t cap = 400 * 96 + 512;

    /* --- insert growth --- */
    char *jreq = malloc(cap); size_t u = 0;
    tu_appendf(jreq, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"sh_t1\","
               "\"if_not_exists\":true,\"records\":[");
    int first = 1;
    for (int sh = 0; sh < 4; sh++)
        for (int i = 0; i < 100; i++)
            tu_appendf(jreq, cap, &u, "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                       first ? "" : ",", ikeys[sh][i], 100000 + sh * 100 + i), first = 0;
    tu_appendf(jreq, cap, &u, "]}");
    shard_test_ctl_reset();
    ASSERT_TRUE(req_ok(jreq, &r) == 0, "T1 insert commits");
    shard_db_free_result(r); r = NULL;
    size_t N_ins = atomic_load(&g_shard_test_bulk_need);
    size_t used1 = atomic_load(&g_shard_test_bulk_used_at_check);
    size_t delta_ins = K * (btree_bulk_merge_peak_bytes(900, 400, 400, 0) -
                            btree_bulk_merge_peak_bytes(900, 100, 100, 0));
    ASSERT_TRUE(delta_ins > 64 * KIB, "insert delta > 64KiB");
    /* rebuild T0 request */
    char *req0 = malloc(cap); u = 0;
    tu_appendf(req0, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"sh_t0\","
               "\"if_not_exists\":true,\"records\":[");
    first = 1;
    for (int sh = 0; sh < 4; sh++)
        for (int i = 0; i < 100; i++)
            tu_appendf(req0, cap, &u, "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                       first ? "" : ",", ikeys[sh][i], 100000 + sh * 100 + i), first = 0;
    tu_appendf(req0, cap, &u, "]}");
    pdb->query_buffer_max_bytes = N_ins - delta_ins + used1 + 64 * KIB;
    r = NULL;
    int rc = req(req0, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "T0 shared-index insert refused");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "T0 insert error text");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("sh_t0"), 900, "T0 unchanged after refusal");
    pdb->query_buffer_max_bytes = 256 * MIB;
    r = NULL;
    ASSERT_TRUE(req_ok(req0, &r) == 0, "T0 high-budget insert commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("sh_t0"), 1300, "T0 accepted 400 inserts");

    /* --- delete drop --- */
    char *k400[400]; size_t ids400[400]; int idx = 0;
    for (int sh = 0; sh < 4; sh++)
        for (int i = 0; i < 100; i++) {
            k400[idx] = dkeys[sh][i]; ids400[idx] = 600000 + (size_t)idx; idx++;
        }
    char *dupd1 = build_update("sh_d1", k400, ids400, 400);
    char *dupd0 = build_update("sh_d0", k400, ids400, 400);
    shard_test_ctl_reset();
    ASSERT_TRUE(req_ok(dupd1, &r) == 0, "D1 shared update commits");
    shard_db_free_result(r); r = NULL;
    size_t N_del = atomic_load(&g_shard_test_bulk_need);
    size_t used_d = atomic_load(&g_shard_test_bulk_used_at_check);
    size_t delta_del = K * (btree_bulk_merge_peak_bytes(1701, 400, 400, 1) -
                            btree_bulk_merge_peak_bytes(1701, 100, 100, 1));
    ASSERT_TRUE(delta_del > 64 * KIB, "delete delta > 64KiB");
    pdb->query_buffer_max_bytes = N_del - delta_del + used_d + 64 * KIB;
    r = NULL;
    rc = req(dupd0, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "D0 shared-index update refused");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "D0 update error text");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("sh_d0"), 1701, "D0 unchanged after refusal");
    pdb->query_buffer_max_bytes = 256 * MIB;
    r = NULL;
    ASSERT_TRUE(req_ok(dupd0, &r) == 0, "D0 high-budget update commits");
    ASSERT_TRUE(r && strstr(r, "\"updated\":400") != NULL, "D0 updated 400");
    shard_db_free_result(r);
    free(jreq); free(req0); free(dupd0); free(dupd1);
    for (int i = 0; i < 4; i++) tu_pdb_drop_object(pdb, DIR, objs[i]);
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- probe once / peak precompute / kinds ------------------------------ */

static char *build_general_insert(const char *obj, size_t n) {
    size_t cap = n * 96 + 512; char *b = malloc(cap); size_t u = 0;
    tu_appendf(b, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"records\":[",
               obj);
    for (size_t i = 0; i < n; i++)
        tu_appendf(b, cap, &u, "%s{\"key\":\"g%08zu\",\"value\":{\"a\":%zu,\"p\":\"%s\"}}",
                   i ? "," : "", i, i, (i % 4 == 0) ? "" : "ab");
    tu_appendf(b, cap, &u, "]}");
    return b;
}
static int test_bulk_merge_probe_once_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    mk_obj("prv", "[\"a:int\",\"p:varchar:65536\"]", "[\"a:btree\"]");
    pdb->query_buffer_max_bytes = 256 * MIB;
    char *jreq = build_general_insert("prv", 100);
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    atomic_store(&g_shard_test_bt_merge_peak_calls, 0);
    ASSERT_TRUE(req_ok(jreq, &r) == 0, "probe-once request commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1, "probe opens == 1");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_peak_calls) == 1, "peak calls == 1");
    free(jreq);

    /* sampling repeat on the same indexed + large varchar object */
    jreq = malloc(100 * 128 + 512); size_t u = 0;
    tu_appendf(jreq, 100 * 128 + 512, &u,
               "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"prv\",\"records\":[");
    for (int i = 0; i < 100; i++)
        tu_appendf(jreq, 100 * 128 + 512, &u,
                   "%s{\"key\":\"g%08d\",\"value\":{\"a\":%d}}", i ? "," : "", i, 1000 + i);
    tu_appendf(jreq, 100 * 128 + 512, &u, "]}");
    atomic_store(&g_shard_test_bulk_samples, 0);
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    atomic_store(&g_shard_test_bt_merge_peak_calls, 0);
    pdb->query_buffer_max_bytes = 2 * MIB;
    ASSERT_TRUE(req_ok(jreq, &r) == 0, "sampling indexed update commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(atomic_load(&g_shard_test_bulk_samples) > 0, "sample pass ran");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1, "sampling opens == 1");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_peak_calls) == 1, "sampling peak calls == 1");
    free(jreq);
    pdb->query_buffer_max_bytes = 256 * MIB;

    /* bitmap-only: no probes */
    mk_obj("prv_bm", "[\"a:int\",\"f:bool\"]", "[\"f:bitmap\"]");
    char *bm = malloc(512); u = 0;
    tu_appendf(bm, 512, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"prv_bm\",\"records\":["
               "{\"key\":\"b1\",\"value\":{\"a\":1,\"f\":true}},"
               "{\"key\":\"b2\",\"value\":{\"a\":2,\"f\":false}}]}");
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    ASSERT_TRUE(req_ok(bm, &r) == 0, "bitmap insert commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 0, "bitmap no probes");
    free(bm);

    /* trigram-only: no probes, in-place bound contributes */
    mk_obj("prv_tg", "[\"a:int\",\"p:varchar:64\"]", "[\"p:trigram\"]");
    char *tg = build_general_insert("prv_tg", 5);
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    atomic_store(&g_shard_test_bulk_est_index, 0);
    ASSERT_TRUE(req_ok(tg, &r) == 0, "trigram insert commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 0, "trigram no probes");
    ASSERT_TRUE(atomic_load(&g_shard_test_bulk_est_index) > 0, "trigram estimate positive");
    free(tg);

    /* criteria update multi-chunk: one probe */
    mk_obj("prv_cr", "[\"a:int\",\"p:varchar:8192\"]", "[\"a:btree\"]");
    {
        size_t n = 300, pad = 2048, cap = n * (pad + 96) + 512; size_t uu = 0;
        char *seed = malloc(cap);
        tu_appendf(seed, cap, &uu,
                   "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"prv_cr\",\"records\":[");
        char *sp = malloc(pad + 1); memset(sp, 'q', pad); sp[pad] = 0;
        for (size_t i = 0; i < n; i++)
            tu_appendf(seed, cap, &uu, "%s{\"key\":\"c%08zu\",\"value\":{\"a\":%zu,\"p\":\"%s\"}}",
                       i ? "," : "", i, i, sp);
        tu_appendf(seed, cap, &uu, "]}");
        free(sp);
        ASSERT_TRUE(req_ok(seed, &r) == 0, "criteria seed commits");
        shard_db_free_result(r); r = NULL; free(seed);
        const char *upd = "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"prv_cr\","
            "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],\"value\":{\"a\":7}}";
        atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
        pdb->query_buffer_max_bytes = 2 * MIB;
        ASSERT_TRUE(req_ok(upd, &r) == 0, "criteria update commits");
        ASSERT_TRUE(r && strstr(r, "\"updated\":300") != NULL, "criteria updated all");
        shard_db_free_result(r); r = NULL;
        ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1,
                    "criteria shares one probe");
        pdb->query_buffer_max_bytes = 256 * MIB;
    }
    tu_pdb_drop_object(pdb, DIR, "prv");
    tu_pdb_drop_object(pdb, DIR, "prv_bm");
    tu_pdb_drop_object(pdb, DIR, "prv_tg");
    tu_pdb_drop_object(pdb, DIR, "prv_cr");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- multi index-shard probe count ------------------------------------- */

static int test_bulk_merge_probe_multi_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    char q[512];
    snprintf(q, sizeof(q),
             "{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"prv_mi\","
             "\"splits\":64,\"max_key\":16,"
             "\"fields\":[\"a:int\",\"p:varchar:64\"],"
             "\"indexes\":[\"a:btree\",\"p:btree\"]}");
    req(q, &r);
    shard_db_free_result(r); r = NULL;
    pdb->query_buffer_max_bytes = 256 * MIB;
    enum { REC = 2 };
    char keys[REC][32];
    for (int want = 0, found = 0; want < 2 && found < 1000000; found++) {
        char k[32]; uint8_t h[16];
        snprintf(k, sizeof(k), "m%d", found);
        compute_hash_raw(k, strlen(k), h);
        int ish = idx_shard_for_hash(h, 64);
        if (ish != want) continue;
        snprintf(keys[want], 32, "%s", k);
        want++;
    }
    char body[512];
    size_t o = 0;
    tu_appendf(body, sizeof(body), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"prv_mi\",\"records\":[");
    for (int i = 0; i < REC; i++)
        tu_appendf(body, sizeof(body), &o,
                   "%s{\"key\":\"%s\",\"value\":{\"a\":%d,\"p\":\"x%d\"}}",
                   i ? "," : "", keys[i], i, i);
    tu_appendf(body, sizeof(body), &o, "]}");
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    atomic_store(&g_shard_test_bt_merge_peak_calls, 0);
    ASSERT_TRUE(req_ok(body, &r) == 0, "multi-index-shard insert commits");
    shard_db_free_result(r); r = NULL;
    /* splits64 -> 4 idx files/field, but the 2 keys touch 2 idx shards:
     * two btree fields * 2 touched shards = 4 probes, not 8 candidates. */
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 4,
                "one probe per touched btree index file");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_peak_calls) == 4,
                "one peak call per touched btree index file");
    /* splits=4096 has the full 64 idx bits; a masked probe must still probe
     * only the selected bit (not fall back to all 64 files). */
    {
        Schema s64; memset(&s64, 0, sizeof(s64));
        s64.splits = 4096;
        char f1[MAX_FIELDS][256];
        snprintf(f1[0], sizeof(f1[0]), "a");
        enum IndexType t1[1] = { IT_BTREE };
        atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
        TypedBulkIndexProbe *p64 = typed_bulk_index_probe_create(
            test_get_process_db_root(), "nope", &s64,
            (const char (*)[256])f1, t1, 1, UINT64_C(1) << 5);
        ASSERT_TRUE(p64 != NULL, "splits4096 probe created");
        ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1,
                    "splits4096 masked probe opens one file");
        typed_bulk_index_probe_free(p64);
    }
    tu_pdb_drop_object(pdb, DIR, "prv_mi");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- criteria chunk stale-probe bound ---------------------------------- */

static char *build_null_b_insert(const char *obj, size_t n) {
    size_t cap = n * 96 + 512;
    char *b = malloc(cap);
    if (!b) return NULL;
    size_t u = 0;
    tu_appendf(b, cap, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"%s\",\"records\":[",
               obj);
    for (size_t i = 0; i < n; i++)
        tu_appendf(b, cap, &u,
                   "%s{\"key\":\"s%08zu\",\"value\":{\"a\":%zu,\"b\":null}}",
                   i ? "," : "", i, i);
    tu_appendf(b, cap, &u, "]}");
    return b;
}
static int test_bulk_merge_chunk_stale_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    mk_obj("stp1", "[\"a:int\",\"b:int\"]", "[\"b:btree\"]");
    mk_obj("stp300", "[\"a:int\",\"b:int\"]", "[\"b:btree\"]");
    pdb->query_buffer_max_bytes = 256 * MIB;
    char *s1 = build_null_b_insert("stp1", 1);
    char *s300 = build_null_b_insert("stp300", 300);
    ASSERT_NOT_NULL(s1, "single seed"); ASSERT_NOT_NULL(s300, "300 seed");
    ASSERT_TRUE(req_ok(s1, &r) == 0, "single seed commits");
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(req_ok(s300, &r) == 0, "300 seed commits");
    shard_db_free_result(r); r = NULL;
    free(s1); free(s300);

    const char *upd1 =
        "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"stp1\","
        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
        "\"value\":{\"b\":5}}";
    const char *upd300 =
        "{\"mode\":\"bulk-update\",\"dir\":\"" DIR "\",\"object\":\"stp300\","
        "\"criteria\":[{\"field\":\"a\",\"op\":\"gte\",\"value\":\"0\"}],"
        "\"value\":{\"b\":5}}";
    atomic_store(&g_shard_test_bulk_need, 0);
    ASSERT_TRUE(req_ok(upd1, &r) == 0, "single-row update commits");
    shard_db_free_result(r); r = NULL;
    size_t need1 = atomic_load(&g_shard_test_bulk_need);
    ASSERT_TRUE(need1 > 0, "single-row need recorded");

    /* The same single-row need fits this budget, so the old per-chunk estimate
     * would have accepted a 1-row chunk and then walked all 300 rows with a
     * stale E0 snapshot; the request-wide bound refuses the whole update. */
    /* 16 KiB slack for the 1-row fixed charges (used_now is not in need1). */
    pdb->query_buffer_max_bytes = need1 + 16 * KIB;
    r = NULL;
    int rc = req(upd300, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "chunked update refused by request-wide merge bound");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "chunked update budget error text");
    shard_db_free_result(r); r = NULL;
    {
        char cq[256];
        snprintf(cq, sizeof(cq),
                 "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"stp300\","
                 "\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"5\"}]}");
        pdb->query_buffer_max_bytes = 256 * MIB;
        req(cq, &r);
        ASSERT_TRUE(r && atoi(r) == 0, "refused update wrote no index entry");
        shard_db_free_result(r); r = NULL;
    }
    ASSERT_TRUE(req_ok(upd300, &r) == 0, "300-row update commits at high budget");
    ASSERT_TRUE(r && strstr(r, "\"updated\":300") != NULL, "all 300 updated");
    shard_db_free_result(r); r = NULL;
    pdb->query_buffer_max_bytes = 256 * MIB;
    {
        char cq[256];
        snprintf(cq, sizeof(cq),
                 "{\"mode\":\"count\",\"dir\":\"" DIR "\",\"object\":\"stp300\","
                 "\"criteria\":[{\"field\":\"b\",\"op\":\"eq\",\"value\":\"5\"}]}");
        req(cq, &r);
        ASSERT_TRUE(r && atoi(r) == 300, "all 300 indexed entries present");
        shard_db_free_result(r); r = NULL;
    }
    tu_pdb_drop_object(pdb, DIR, "stp1");
    tu_pdb_drop_object(pdb, DIR, "stp300");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- actual index-routing touched mask (splits=64) ---------------------- */

static int test_bulk_merge_touched_routing_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    char q[512];
    snprintf(q, sizeof(q),
             "{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"trt\","
             "\"splits\":64,\"max_key\":16,"
             "\"fields\":[\"a:int\"],\"indexes\":[\"a:btree\"]}");
    req(q, &r);
    shard_db_free_result(r); r = NULL;
    pdb->query_buffer_max_bytes = 256 * MIB;
    /* Pick keys whose actual idx shard is 2 but whose record/data-shard-based
     * approximation is not 2, so deriving the probe mask from the kf shard
     * (the B2 bug) misses the real index file. */
    char seed_keys[1600][32];
    char new_keys[100][32];
    size_t ns = 0, nn = 0;
    for (unsigned long i = 0; ns < 1600 && i < 2000000; i++) {
        char k[32]; uint8_t h[16];
        snprintf(k, sizeof(k), "s%08lu", i);
        compute_hash_raw(k, strlen(k), h);
        if (idx_shard_for_hash(h, 64) != 2) continue;
        int buggy = (compute_record_shard(h, 64) * 4) / 64;
        if (buggy == 2) continue;
        snprintf(seed_keys[ns++], 32, "%s", k);
    }
    for (unsigned long i = 0; nn < 100 && i < 2000000; i++) {
        char k[32]; uint8_t h[16];
        snprintf(k, sizeof(k), "n%08lu", i);
        compute_hash_raw(k, strlen(k), h);
        if (idx_shard_for_hash(h, 64) != 2) continue;
        int buggy = (compute_record_shard(h, 64) * 4) / 64;
        if (buggy == 2) continue;
        snprintf(new_keys[nn++], 32, "%s", k);
    }
    ASSERT_EQ_INT((int)ns, 1600, "seed keys routed to idx shard 2");
    ASSERT_EQ_INT((int)nn, 100, "new keys routed to idx shard 2");
    char *seed = malloc(1600 * 96 + 512);
    ASSERT_NOT_NULL(seed, "seed alloc");
    size_t u = 0;
    tu_appendf(seed, 1600 * 96 + 512, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"trt\",\"records\":[");
    for (int i = 0; i < 1600; i++)
        tu_appendf(seed, 1600 * 96 + 512, &u,
                   "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                   i ? "," : "", seed_keys[i], i);
    tu_appendf(seed, 1600 * 96 + 512, &u, "]}");
    ASSERT_TRUE(req_ok(seed, &r) == 0, "seed commits");
    shard_db_free_result(r); r = NULL;
    free(seed);
    char *jreq = malloc(100 * 96 + 512);
    ASSERT_NOT_NULL(jreq, "request alloc");
    u = 0;
    tu_appendf(jreq, 100 * 96 + 512, &u,
               "{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"trt\","
               "\"if_not_exists\":true,\"records\":[");
    for (int i = 0; i < 100; i++)
        tu_appendf(jreq, 100 * 96 + 512, &u,
                   "%s{\"key\":\"%s\",\"value\":{\"a\":%d}}",
                   i ? "," : "", new_keys[i], 100000 + i);
    tu_appendf(jreq, 100 * 96 + 512, &u, "]}");
    /* E=1600, M=100 is at the rebuild boundary (E <= 16M); rebuild estimate
     * is ~1.0 MiB before fixed charges (vs ~45 KiB if the e=0 file is probed),
     * so a 1 MiB budget refuses only when the actual E=1600 file was probed. */
    pdb->query_buffer_max_bytes = 1 * MIB;
    r = NULL;
    int rc = req(jreq, &r);
    ASSERT_TRUE(rc != 0 || !r || strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "request refused using real touched idx file E");
    ASSERT_TRUE(r && strstr(r, "out of memory (query memory budget exceeded") != NULL,
                "routing budget error text");
    shard_db_free_result(r); r = NULL;
    ASSERT_EQ_INT(count_of("trt"), 1600, "refused request wrote nothing");
    pdb->query_buffer_max_bytes = 256 * MIB;
    ASSERT_TRUE(req_ok(jreq, &r) == 0, "routing request commits at high budget");
    shard_db_free_result(r); r = NULL;
    free(jreq);
    tu_pdb_drop_object(pdb, DIR, "trt");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* ---- overflow + types==NULL probe -------------------------------------- */

static int test_bulk_merge_overflow_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    mk_obj("ovf", "[\"a:int\"]", "[\"a:btree\"]");
    Schema sc = load_schema(test_get_process_db_root(), "ovf");
    char fields[MAX_FIELDS][256];
    snprintf(fields[0], sizeof(fields[0]), "a");
    atomic_store(&g_shard_test_bt_merge_probe_opens, 0);
    TypedBulkIndexProbe *probe = typed_bulk_index_probe_create(
        test_get_process_db_root(), "ovf", &sc, (const char (*)[256])fields,
        NULL, 1, UINT64_MAX);
    ASSERT_TRUE(probe != NULL, "probe NULL types created");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_probe_opens) == 1,
                "NULL types probes one btree file");
    atomic_store(&g_shard_test_bt_merge_peak_calls, 0);
    size_t pk = typed_bulk_index_merge_peak_bytes(probe, &sc, NULL,
        (const char (*)[256])fields, NULL, 1, 100, 0, 4096);
    ASSERT_TRUE(pk > 0, "NULL types peak positive");
    ASSERT_TRUE(atomic_load(&g_shard_test_bt_merge_peak_calls) == 1,
                "NULL types peak one call");
    typed_bulk_index_probe_free(probe);
    tu_pdb_drop_object(pdb, DIR, "ovf");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-btree-merge-estimate", test_btree_merge_estimate_run)
TEST_REGISTER("test-bulk-merge-budget-boundary", test_bulk_merge_budget_boundary_run)
TEST_REGISTER("test-bulk-merge-delete-rebuild", test_bulk_merge_delete_rebuild_run)
TEST_REGISTER("test-bulk-merge-shared-index", test_bulk_merge_shared_index_run)
TEST_REGISTER("test-bulk-merge-probe-once", test_bulk_merge_probe_once_run)
TEST_REGISTER("test-bulk-merge-overflow", test_bulk_merge_overflow_run)
TEST_REGISTER("test-bulk-merge-probe-multi", test_bulk_merge_probe_multi_run)
TEST_REGISTER("test-bulk-merge-chunk-stale", test_bulk_merge_chunk_stale_run)
TEST_REGISTER("test-bulk-merge-touched-routing", test_bulk_merge_touched_routing_run)

/* The auto_key keys[] index is charged before the memory check, so the
 * estimate must not add it a second time. */
static int test_bulk_auto_key_estimate_run(void) {
    b_begin();
    char *r = NULL;
    req("{\"mode\":\"add-dir\",\"dir\":\"" DIR "\"}", &r);
    shard_db_free_result(r); r = NULL;
    ASSERT_TRUE(req_ok("{\"mode\":\"create-object\",\"dir\":\"" DIR "\",\"object\":\"akest\",\"splits\":8,"
                       "\"max_key\":16,\"auto_key\":\"uuid\",\"fields\":[\"a:int\"]}", &r) == 0, "create");
    shard_db_free_result(r); r = NULL;
    atomic_store(&g_shard_test_bulk_need, 0);
    ASSERT_TRUE(req_ok("{\"mode\":\"bulk-insert\",\"dir\":\"" DIR "\",\"object\":\"akest\","
                       "\"records\":[{\"value\":{\"a\":1}},{\"value\":{\"a\":2}},{\"value\":{\"a\":3}}]}", &r) == 0,
                "auto_key insert");
    shard_db_free_result(r); r = NULL;
    size_t need = atomic_load(&g_shard_test_bulk_need);
    ASSERT_TRUE(need > 0, "need recorded");
    ASSERT_TRUE(need == atomic_load(&g_shard_test_bulk_est_engine) + atomic_load(&g_shard_test_bulk_est_index),
                "estimate is engine + index only");
    tu_pdb_drop_object(pdb, DIR, "akest");
    b_end();
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-auto-key-estimate", test_bulk_auto_key_estimate_run)
