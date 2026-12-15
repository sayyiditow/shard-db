/* src/test/cases/test_restore_symlink_backup.c
 * Slice-7 MM-4 (docs/plans/2026-12-15-audit-slice7-fixes.md Task 5):
 * restore stages the backup with a strict copy. A backup whose entries are
 * symlinks / FIFOs (any symlink-preserving copy of a backup directory) must
 * be refused BEFORE the swap; it used to stage as an empty tree and, with
 * force, replace the live data with nothing while answering "restored".
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define N_REC 40

static char *rq(TestClient *tc, const char *json) {
    char *resp = NULL;
    tc_request(tc, json, &resp);
    return resp;
}

/* Take a backup; copy its absolute directory into out. */
static int backup_dir(TestClient *tc, char *out, size_t out_sz) {
    char *resp = rq(tc, "{\"mode\":\"backup\",\"dir\":\"default\",\"object\":\"rest\"}");
    int ok = 0;
    const char *p = resp ? strstr(resp, "\"path\":\"") : NULL;
    if (p) {
        p += 8;
        const char *q = strchr(p, '"');
        if (q && (size_t)(q - p) < out_sz) {
            memcpy(out, p, (size_t)(q - p));
            out[q - p] = '\0';
            ok = 1;
        }
    }
    free(resp);
    return ok;
}

static void restore_expect_refused(TestClient *tc, const char *bak, const char *needle,
                                   const char *desc) {
    const char *ts = strrchr(bak, '/');
    ts = ts ? ts + 1 : bak;
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"rest\","
        "\"from\":\"%s\",\"force\":true}", ts);
    char *resp = rq(tc, req);
    ASSERT_CONTAINS(resp, "\"error\"", desc);
    ASSERT_CONTAINS(resp, needle, desc);
    ASSERT_TRUE(resp && !strstr(resp, "\"restored\""), "no 'restored' status for a refused backup");
    free(resp);
}

static int live_intact(TestClient *tc) {
    char *resp = rq(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"rest\"}");
    int n = resp ? atoi(resp) : -1;
    free(resp);
    if (n != N_REC) return 0;
    for (int i = 1; i <= N_REC; i += 7) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"get\",\"dir\":\"default\",\"object\":\"rest\",\"key\":\"k%d\"}", i);
        resp = rq(tc, req);
        char want[32];
        snprintf(want, sizeof(want), "\"n%d\"", i);
        int ok = resp && strstr(resp, want);
        free(resp);
        if (!ok) return 0;
    }
    return 1;
}

static int no_stage_left(const char *db_root) {
    char dir[400];
    snprintf(dir, sizeof(dir), "%s/default/rest", db_root);
    DIR *d = opendir(dir);
    if (!d) return 0;
    int clean = 1;
    struct dirent *e;
    while ((e = readdir(d)))
        if (strstr(e->d_name, "restore-stage") || strstr(e->d_name, "restore_stage") ||
            strstr(e->d_name, ".restore")) clean = 0;
    closedir(d);
    return clean;
}

static int test_restore_symlink_backup_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp = rq(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"); free(resp);
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"rest\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"name:varchar:16\"],\"indexes\":[\"name\"]}");
    free(resp);
    for (int i = 1; i <= N_REC; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"rest\","
            "\"key\":\"k%d\",\"value\":{\"name\":\"n%d\"}}", i, i);
        resp = rq(tc, req); free(resp);
    }
    ASSERT_TRUE(live_intact(tc), "seeded object reads back");

    char live_kf[400], bak[400], p[600];
    snprintf(live_kf, sizeof(live_kf), "%s/default/rest/data/kf/000.kf", env.db_root);

    /* A: a data/kf shard replaced by a symlink (what rsync -a / tar produce
       when the source tree held links). */
    ASSERT_TRUE(backup_dir(tc, bak, sizeof(bak)), "backup A");
    snprintf(p, sizeof(p), "%s/data/kf/000.kf", bak);
    ASSERT_TRUE(unlink(p) == 0 && symlink(live_kf, p) == 0, "plant symlinked shard");
    restore_expect_refused(tc, bak, "000.kf", "restore refuses a symlinked kf shard (force)");
    ASSERT_TRUE(live_intact(tc), "live object untouched after refused restore A");
    ASSERT_TRUE(no_stage_left(env.db_root), "no restore stage left after A");

    /* B: a FIFO under indexes/ must refuse, not block. */
    ASSERT_TRUE(backup_dir(tc, bak, sizeof(bak)), "backup B");
    snprintf(p, sizeof(p), "%s/indexes/fifo1", bak);
    ASSERT_TRUE(mkfifo(p, 0644) == 0, "plant fifo");
    restore_expect_refused(tc, bak, "fifo1", "restore refuses a FIFO");
    ASSERT_TRUE(live_intact(tc), "live object untouched after refused restore B");
    ASSERT_TRUE(no_stage_left(env.db_root), "no restore stage left after B");

    /* C: the top-level data/ is a dangling symlink — a plain stat() gate used
       to skip it and the swap then dropped the live data. */
    ASSERT_TRUE(backup_dir(tc, bak, sizeof(bak)), "backup C");
    snprintf(p, sizeof(p), "%s/data", bak);
    tu_run_cmd("rm -rf %s", p);
    ASSERT_TRUE(symlink("/nonexistent-shard-db-target", p) == 0, "plant dangling data symlink");
    restore_expect_refused(tc, bak, "data", "restore refuses a dangling top-level data symlink");
    ASSERT_TRUE(live_intact(tc), "live object untouched after refused restore C");
    ASSERT_TRUE(no_stage_left(env.db_root), "no restore stage left after C");

    /* D: a pristine backup still restores. */
    ASSERT_TRUE(backup_dir(tc, bak, sizeof(bak)), "backup D");
    resp = rq(tc, "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"rest\",\"key\":\"k3\"}");
    free(resp);
    {
        const char *ts = strrchr(bak, '/') + 1;
        char req[512];
        snprintf(req, sizeof(req),
            "{\"mode\":\"restore\",\"dir\":\"default\",\"object\":\"rest\","
            "\"from\":\"%s\",\"force\":true}", ts);
        resp = rq(tc, req);
        ASSERT_CONTAINS(resp, "restored", "pristine backup restores");
        free(resp);
    }
    ASSERT_TRUE(live_intact(tc), "restored object has every record again");

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-restore-symlink-backup", test_restore_symlink_backup_run)
