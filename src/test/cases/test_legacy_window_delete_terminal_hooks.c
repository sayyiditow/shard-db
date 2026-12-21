/* ENG-15 (D3 option c): the single-window commit bulk_commit_one_kf_window —
 * the production single-write engine (window_cap == 1) — fired its terminal
 * window routes (commit_done / release_window) only for upsert hooks; a
 * delete window with both windows hooks set never got a terminal callback,
 * so its per-window staging was neither consumed nor released. This case
 * drives slotcask_bulk_delete_in_kfshard (the test-only window>1 entry
 * point) with recording hooks: success -> commit_done exactly once;
 * sticky-K failure (retained marker, genuinely pending) -> release_window
 * exactly once. Red on base: neither delete route exists there, so both
 * assertions fail and the staged allocation leaks.
 * Template: test_window_release_routes.c (RouteCounts, route_db_open,
 * sticky K knob). */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "fixtures.h"
#include "shard_test_ctl.h"

#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static void ldh_cleanup_dir(const char *dir) {
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    system(cmd);
}

typedef struct {
    SlotcaskDb db;
    char base[PATH_MAX];
} LdhDb;

static int ldh_db_open(LdhDb *w) {
    slotcask_init(64, 64);
    char b[] = "/tmp/shard-db-legacy-del-hooks-XXXXXX";
    if (!mkdtemp(b)) return -1;
    snprintf(w->base, sizeof(w->base), "%s", b);
    char d[PATH_MAX], k[PATH_MAX];
    snprintf(d, sizeof(d), "%s/data", w->base);
    snprintf(k, sizeof(k), "%s/data/kf", w->base);
    if (mkdir(d, 0755) != 0 || mkdir(k, 0755) != 0) return -1;
    memset(&w->db, 0, sizeof(w->db));
    if (slotcask_open(&w->db, w->base, 8, 1, 64) != 0) return -1;
    w->db.bulk_commit_window = 0;
    shard_test_ctl_reset();
    return 0;
}

static void ldh_db_close(LdhDb *w) {
    slotcask_close(&w->db);
    ldh_cleanup_dir(w->base);
    slotcask_shutdown();
    shard_test_ctl_reset();
}

static int ldh_marker_scan(const char *base) {
    char kdir[PATH_MAX];
    snprintf(kdir, sizeof(kdir), "%s/data/kf", base);
    DIR *d = opendir(kdir);
    if (!d) return -1;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        size_t L = strlen(e->d_name);
        if (L > 11 && strcmp(e->d_name + L - 11, "_marker.dat") == 0) n++;
    }
    closedir(d);
    return n;
}

typedef struct {
    int    prepares, applies;
    int    commits, aborts, releases;
    void  *staged;      /* non-NULL between prepare and its route hook */
} LdhCounts;

static int ldh_del_prepare(SlotcaskBulkRec *recs, const size_t *active,
                           size_t nactive, void *ctx, void **out_window_state) {
    LdhCounts *c = ctx;
    (void)recs; (void)active; (void)nactive;
    c->staged = malloc(32);           /* only a route hook may free this */
    if (!c->staged) return -1;
    *out_window_state = c->staged;    /* carried opaquely by the coordinator */
    c->prepares++;
    return 0;
}

static int ldh_del_apply(SlotcaskBulkRec *recs, const size_t *active,
                         size_t nactive, void *ctx, void *window_state) {
    LdhCounts *c = ctx;
    (void)recs; (void)active; (void)nactive; (void)window_state;
    c->applies++;
    return 0;
}

static void ldh_commit(void *ctx, void *window_state) {
    LdhCounts *c = ctx;
    free(window_state);
    c->staged = NULL;
    c->commits++;
}
static void ldh_abort(void *ctx, void *window_state) {
    LdhCounts *c = ctx;
    free(window_state);
    c->staged = NULL;
    c->aborts++;
}
static void ldh_release(void *ctx, void *window_state) {
    LdhCounts *c = ctx;
    free(window_state);
    c->staged = NULL;
    c->releases++;
}

/* Seed one record (plain non-indexed insert), so the delete window plans a
   live record — with nothing to delete, nactive == 0 and the abort route
   runs instead of the terminal routes under test. */
static int ldh_seed(LdhDb *w, uint64_t key) {
    char v[8] = "seeded";
    return slotcask_insert_with_hooks(&w->db, 0, &key, sizeof(key),
                                      v, strlen(v), NULL, NULL);
}

/* Drive one 1-record delete window through the bulk primitive with the
   recording hooks (has_indexed_fields + the prepare/apply pair put the
   window on the journalled marker path). */
static int ldh_drive_delete(LdhDb *w, uint64_t key, LdhCounts *c, int shard) {
    SlotcaskBulkRec rec;
    memset(&rec, 0, sizeof(rec));
    rec.key = &key; rec.klen = sizeof(key);
    SlotcaskBulkDeleteOpts o;
    memset(&o, 0, sizeof(o));
    o.has_indexed_fields = 1;
    o.prepare_window = ldh_del_prepare;
    o.apply_window   = ldh_del_apply;
    o.commit_done    = ldh_commit;
    o.release_window = ldh_release;
    o.abort_window   = ldh_abort;
    o.bulk_hook_ctx  = c;
    return slotcask_bulk_delete_in_kfshard(&w->db, shard, &rec, 1, &o);
}

static int test_legacy_window_delete_terminal_hooks(void) {
    LdhDb w;
    ASSERT_EQ_INT(ldh_db_open(&w), 0, "open legacy-delete-hooks db");
    if (t_ctx->failed) return 1;

    uint64_t key = 4242;
    uint8_t h[16];
    compute_hash_raw((const char *)&key, sizeof(key), h);
    int shard = compute_record_shard(h, 8);
    ASSERT_EQ_INT(ldh_seed(&w, key), 0, "seed record present");

    /* Success: exactly one commit_done (never abort/release). */
    LdhCounts c; memset(&c, 0, sizeof(c));
    ASSERT_EQ_INT(ldh_drive_delete(&w, key, &c, shard), 0, "delete window rc");
    ASSERT_EQ_INT(c.prepares, 1, "success: one prepare");
    ASSERT_EQ_INT(c.applies, 1, "success: one apply");
    ASSERT_EQ_INT(c.commits, 1, "success: commit_done exactly once");
    ASSERT_EQ_INT(c.aborts, 0, "success: no abort");
    ASSERT_EQ_INT(c.releases, 0, "success: no release");
    ASSERT_TRUE(c.staged == NULL, "success: staged state released");
    ASSERT_EQ_INT(ldh_marker_scan(w.base), 0, "success: no marker left");

    /* Sticky-K failure: the marker is genuinely pending (the coordinator's
       own inline replay is defeated), so release_window fires exactly once
       and the marker stays. */
    memset(&c, 0, sizeof(c));
    ASSERT_EQ_INT(ldh_seed(&w, key), 0, "re-seed after the first delete");
    g_shard_test_fail_phase = SHARD_TEST_PHASE_K;
    g_shard_test_fail_occurrence = 1;
    g_shard_test_fail_sticky = 1;
    ASSERT_EQ_INT(ldh_drive_delete(&w, key, &c, shard), -1, "unresolved rc");
    ASSERT_EQ_INT(errno, EINPROGRESS, "unresolved errno is EINPROGRESS");
    g_shard_test_fail_phase = -1;
    g_shard_test_fail_occurrence = 0;
    g_shard_test_fail_sticky = 0;
    ASSERT_EQ_INT(c.releases, 1, "unresolved: release_window fired once");
    ASSERT_EQ_INT(c.commits, 0, "unresolved: no commit_done");
    ASSERT_EQ_INT(c.aborts, 0, "unresolved: no abort");
    ASSERT_TRUE(c.staged == NULL, "unresolved: staged released");
    ASSERT_EQ_INT(ldh_marker_scan(w.base), 1, "unresolved: marker retained");

    /* Clear the retained marker between cases: a clean retry converges it
       through the gate. The record is already deleted by then, so the
       retry's own window plans zero active records — per the route
       contract that routes abort_window, never commit_done. */
    memset(&c, 0, sizeof(c));
    ASSERT_EQ_INT(ldh_drive_delete(&w, key, &c, shard), 0,
                  "retry converges the retained marker");
    ASSERT_EQ_INT(c.aborts, 1, "retry: nothing to delete routes abort");
    ASSERT_EQ_INT(c.commits, 0, "retry: no commit_done (nactive == 0)");
    ASSERT_EQ_INT(ldh_marker_scan(w.base), 0, "retry: marker cleared");
    ASSERT_TRUE(c.staged == NULL, "retry: staged released");

    ldh_db_close(&w);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER_FILE_MARKERS("test-legacy-window-delete-terminal-hooks", test_legacy_window_delete_terminal_hooks)
