/* Btree self-heal, stage 2: runtime quarantine table, path rule, gate and
   flag helpers (in-process, no daemon). The case restores the process-wide
   state it touches (server_running, the btheal root and table). */
#include "test_runner.h"
#include "test_assert.h"
#include <errno.h>

/* Darwin has no EUCLEAN; the engine maps it to EIO there. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#include "types.h"
#include "btheal.h"
#include "shard_db_internal.h"
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char g_root[PATH_MAX];

static int mkroot(void) {
    snprintf(g_root, sizeof g_root, "/tmp/shard-db-btheal-state-XXXXXX");
    if (!mkdtemp(g_root)) return -1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/d", g_root); mkdir(p, 0755);
    snprintf(p, sizeof p, "%s/d/o", g_root); mkdir(p, 0755);
    snprintf(p, sizeof p, "%s/d/o/indexes", g_root); mkdir(p, 0755);
    return 0;
}

static void rmroot(void) {
    char cmd[PATH_MAX + 32];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'", g_root);
    (void)!system(cmd);
}

static const char *ipath(const char *rel) {
    static char b[PATH_MAX];
    snprintf(b, sizeof b, "%s/%s", g_root, rel);
    return b;
}

typedef struct { const char *dir; const char *obj; uint32_t budget; int cap;
                 int rc; int err; uint32_t waited; } GateArg;

static void *gate_thread(void *a) {
    GateArg *g = a;
    const char *objs[1] = { g->obj };
    g->rc = btheal_gate_wait(g->dir, objs, 1, g->budget, g->cap, &g->waited);
    g->err = errno;
    return NULL;
}

static int test_state(void) {
    int saved_running = atomic_load(&server_running);
    ASSERT_EQ_INT(mkroot(), 0, "tmp root");
    ASSERT_EQ_INT(btheal_init(g_root), 0, "init");
    btheal_runtime_enable();
    char dir[64], obj[64];

    /* path shape rule: negatives first, none creates an entry */
    const char *bad[] = {
        "/tmp/x/000.idx", "d/o/indexes/f/000.idx.bak",
        "d/o/indexes/f/001.bm.new.1", "d/o/indexes/f/0g1.idx",
        "d/o/indexes/f/1.idx", "d/o/indexes/f/00A.idx",
        "d/o/foo/f/001.idx", "d/o/indexes/f/001.idx.new.1", "d/o/indexes//001.idx",
    };
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
        const char *pth = bad[i][0] == '/' ? bad[i] : ipath(bad[i]);
        ASSERT_EQ_INT(btheal_path_shape(pth, dir, sizeof dir, obj, sizeof obj, NULL, NULL), 0, bad[i]);
        btheal_quarantine_path(pth, "t", EIO);
    }
    ASSERT_EQ_INT(btheal_object_state("d", "o"), 0, "no entry from bad paths");
    ASSERT_EQ_INT(btheal_path_blocked(ipath("d/o/indexes/f/00a.idx")), 0, "not blocked yet");

    /* positive, hex shard id; quarantine and block */
    char good[PATH_MAX];
    snprintf(good, sizeof good, "%s", ipath("d/o/indexes/f/00a.idx"));
    ASSERT_EQ_INT(btheal_path_shape(good, dir, sizeof dir, obj, sizeof obj, NULL, NULL), 1, "00a.idx shape");
    ASSERT_TRUE(!strcmp(dir, "d") && !strcmp(obj, "o"), "dir and object parsed");
    btheal_quarantine_path(good, "unit test", EUCLEAN);
    ASSERT_EQ_INT(btheal_object_state("d", "o"), BTHEAL_QUARANTINED, "quarantined");
    ASSERT_EQ_INT(btheal_path_blocked(ipath("d/o/indexes/f/00f.tg")), 1, "00f.tg blocked");
    ASSERT_EQ_INT(btheal_path_blocked(ipath("d/p/indexes/f/00a.idx")), 0, "other object free");
    btheal_set_rebuilding("d", "o", 1);
    ASSERT_EQ_INT(btheal_path_blocked(good), 0, "not blocked while rebuilding");
    btheal_set_rebuilding("d", "o", 0);
    ASSERT_EQ_INT(btheal_path_blocked(good), 1, "blocked again");

    /* gate: times out while QUARANTINED, wakes on finish */
    const char *objs[1] = { "o" };
    uint32_t waited = 0;
    ASSERT_EQ_INT(btheal_gate_wait("d", objs, 1, 50, 0, &waited), -1, "gate times out");
    ASSERT_EQ_INT(errno, ETIMEDOUT, "ETIMEDOUT");
    ASSERT_TRUE(waited >= 40, "waited about the budget");
    BthealSnap sn;
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &sn), 1, "snapshot");
    GateArg ga = { "d", "o", 5000, 0, 0, 0, 0 };
    pthread_t th;
    pthread_create(&th, NULL, gate_thread, &ga);
    usleep(150000);
    btheal_finish("d", "o", sn.gen, 0);                 /* DEGRADED: gate opens */
    pthread_join(th, NULL);
    ASSERT_EQ_INT(ga.rc, 0, "blocked thread released by finish");
    ASSERT_TRUE(ga.waited < 3000, "released promptly");
    ASSERT_EQ_INT(btheal_object_state("d", "o"), BTHEAL_DEGRADED, "DEGRADED after failed finish");
    ASSERT_EQ_INT(btheal_gate_wait("d", objs, 1, 50, 0, &waited), 0, "DEGRADED does not gate");

    /* stale generation updates are no-ops; clear_gen needs the generation */
    btheal_finish("d", "o", sn.gen + 99, 1);
    ASSERT_EQ_INT(btheal_object_state("d", "o"), BTHEAL_DEGRADED, "stale finish ignored");
    btheal_clear_gen("d", "o", sn.gen + 99);
    ASSERT_EQ_INT(btheal_object_state("d", "o"), BTHEAL_DEGRADED, "stale clear ignored");
    btheal_finish("d", "o", sn.gen, 1);
    ASSERT_EQ_INT(btheal_object_state("d", "o"), 0, "finish ok removes the entry");

    /* waiter cap and shutdown */
    btheal_test_quarantine("d", "o");
    GateArg w1 = { "d", "o", 5000, 1, 0, 0, 0 }, w2 = { "d", "o", 5000, 1, 0, 0, 0 };
    pthread_t t1, t2;
    pthread_create(&t1, NULL, gate_thread, &w1);
    usleep(150000);
    pthread_create(&t2, NULL, gate_thread, &w2);       /* over the cap of 1 */
    pthread_join(t2, NULL);
    ASSERT_EQ_INT(w2.rc, -1, "second waiter refused");
    ASSERT_EQ_INT(w2.err, ETIMEDOUT, "refused with ETIMEDOUT");
    ASSERT_TRUE(w2.waited < 500, "refused at once");
    atomic_store(&server_running, 0);
    btheal_shutdown_wake();
    pthread_join(t1, NULL);
    ASSERT_EQ_INT(w1.rc, -1, "first waiter leaves on shutdown");
    ASSERT_EQ_INT(w1.err, ESHUTDOWN, "ESHUTDOWN");
    ASSERT_TRUE(w1.waited < 1000, "within one slice");
    atomic_store(&server_running, saved_running);
    btheal_clear("d", "o");
    ASSERT_EQ_INT(btheal_object_state("d", "o"), 0, "cleared");

    /* flags: ensure_flag writes once, then no I/O; failure -> DEGRADED */
    btheal_quarantine_path(good, "flag test", EIO);
    ASSERT_EQ_INT(btheal_ensure_flag(good), 0, "ensure_flag writes");
    char fp[PATH_MAX];
    snprintf(fp, sizeof fp, "%s/d/o/indexes/.btheal-pending", g_root);
    ASSERT_EQ_INT(access(fp, F_OK), 0, "flag file exists");
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &sn), 1, "snapshot");
    ASSERT_EQ_INT(sn.flag_durable, 1, "flag_durable set");
    btheal_test_fail_flag_write_n(1, NULL);
    ASSERT_EQ_INT(btheal_ensure_flag(good), 0, "second call does no I/O (seam not consumed)");
    ASSERT_EQ_INT(btheal_all_flags_durable(), 1, "all flags durable");
    btheal_clear("d", "o");
    unlink(fp);
    btheal_quarantine_path(good, "flag fail", EIO);
    ASSERT_EQ_INT(btheal_ensure_flag(good), -1, "armed failure returns -1");
    ASSERT_EQ_INT(btheal_object_state("d", "o"), BTHEAL_DEGRADED, "failed flag write -> DEGRADED");
    ASSERT_EQ_INT(btheal_all_flags_durable(), 0, "flag missing");
    ASSERT_EQ_INT(btheal_flush_flags(), 0, "flush writes it once the fault is spent");
    ASSERT_EQ_INT(btheal_all_flags_durable(), 1, "durable after flush");
    btheal_test_fail_flag_write_n(0, NULL);

    /* replay skip honours a runtime entry only once its flag is durable */
    char eff[PATH_MAX];
    snprintf(eff, sizeof eff, "%s/d", g_root);
    ASSERT_EQ_INT(btheal_replay_skip(eff, "o"), 1, "replay skip with durable flag");
    btheal_clear("d", "o");
    ASSERT_EQ_INT(btheal_replay_skip(eff, "o"), 0, "no skip without entry");

    btheal_rt_reset();
    btheal_reset();
    atomic_store(&server_running, saved_running);
    rmroot();
    return 0;
}

TEST_REGISTER("test-btheal-state", test_state);
