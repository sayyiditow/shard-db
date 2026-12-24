/* Bitmap self-heal, stage 3b: runtime table kinds/shards, claim, finish by
   damage sequence, claim epoch, heal markers and the bitmap hooks
   (in-process, no daemon). Plan: docs/plans/2026-12-23-bitmap-heal-stage3b.md.
   Each case restores the process-wide btheal state it touches. */
#include "test_runner.h"
#include "test_assert.h"
#include <errno.h>

#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#include "types.h"
#include "btheal.h"
#include "bitmap.h"
#include "slotcask.h"
#include "shard_db_internal.h"
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static char g_root[PATH_MAX];

static int mkroot(void) {
    snprintf(g_root, sizeof g_root, "/tmp/shard-db-bmheal-unit-XXXXXX");
    if (!mkdtemp(g_root)) return -1;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/d", g_root); mkdir(p, 0755);
    snprintf(p, sizeof p, "%s/d/o", g_root); mkdir(p, 0755);
    snprintf(p, sizeof p, "%s/d/o/indexes", g_root); mkdir(p, 0755);
    snprintf(p, sizeof p, "%s/d/o/indexes/f", g_root); mkdir(p, 0755);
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

static const char *dpath(void) {
    static char b[PATH_MAX];
    snprintf(b, sizeof b, "%s/d/o", g_root);
    return b;
}

static void touch(const char *rel) {
    int fd = open(ipath(rel), O_WRONLY | O_CREAT, 0644);
    if (fd >= 0) close(fd);
}

static int start(void) {
    if (mkroot() != 0) return -1;
    if (btheal_init(g_root) != 0) return -1;
    btheal_runtime_enable();
    return 0;
}

static void stop(void) {
    btheal_test_fail_flag_write_n(0, NULL);
    slotcask_test_fail_heal_marker_n(0, NULL);
    btheal_rt_reset();
    rmroot();
}

#define BM(n) "d/o/indexes/f/" n ".bm"
#define IDX(n) "d/o/indexes/f/" n ".idx"

static int test_bmheal_path_shape_run(void) {
    if (start() != 0) return 1;
    char dir[64], obj[64];
    int kind = 0;
    unsigned shard = 0;
    ASSERT_EQ_INT(btheal_path_shape(ipath(BM("0a3")), dir, sizeof dir, obj, sizeof obj, &kind, &shard), 1, "bm shape");
    ASSERT_EQ_INT(kind, BTHEAL_K_BITMAP, "bm kind");
    ASSERT_EQ_INT((int)shard, 0xa3, "bm shard parsed as hex");
    ASSERT_EQ_INT(btheal_path_shape(ipath(IDX("00f")), dir, sizeof dir, obj, sizeof obj, &kind, &shard), 1, "idx shape");
    ASSERT_EQ_INT(kind, BTHEAL_K_BTREE, "idx kind");
    ASSERT_EQ_INT(btheal_path_shape(ipath("d/o/indexes/f/00f.tg"), dir, sizeof dir, obj, sizeof obj, &kind, NULL), 1, "tg shape");
    ASSERT_EQ_INT(kind, BTHEAL_K_BTREE, "tg kind");
    const char *bad[] = { "d/o/indexes/f/0A3.bm", "d/o/indexes/f/03.bm", "d/o/indexes/f/0a30.bm",
                          "d/o/indexes/f/0a3.bm.new.1", "d/o/indexes/f/0a3.bm.remap", "d/o/indexes/f/0a3.bin",
                          "d/o/indexes/f/.rebuild-abc/0a3.bm" };
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++) {
        ASSERT_EQ_INT(btheal_path_shape(ipath(bad[i]), dir, sizeof dir, obj, sizeof obj, NULL, NULL), 0, bad[i]);
        btheal_quarantine_path(ipath(bad[i]), "t", EIO);
    }
    ASSERT_EQ_INT(btheal_object_state("d", "o"), 0, "bad shapes create no entry");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_entry_merge_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn;
    btheal_quarantine_path(ipath(BM("001")), "t", EUCLEAN);
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &sn), 1, "entry");
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BITMAP, "kind BITMAP");
    ASSERT_EQ_INT(sn.bm_n, 1, "one shard");
    uint64_t seq = sn.dmg_seq;
    btheal_quarantine_path(ipath(BM("002")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.bm_n, 2, "second shard listed");
    ASSERT_EQ_INT((int)(sn.dmg_seq - seq), 1, "second shard bumps dmg_seq");
    seq = sn.dmg_seq;
    btheal_quarantine_path(ipath(BM("002")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT((int)(sn.dmg_seq - seq), 0, "a repeated shard changes nothing");
    btheal_quarantine_path(ipath(IDX("003")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BTREE | BTHEAL_K_BITMAP, "btree kind merged");
    ASSERT_EQ_INT((int)(sn.dmg_seq - seq), 1, "new kind bumps");
    ASSERT_EQ_INT(sn.flag_durable, 0, "no merge touches flag_durable");
    char pth[64];
    for (int s = 3; s <= 8; s++) {
        snprintf(pth, sizeof pth, "d/o/indexes/f/%03x.bm", s);
        btheal_quarantine_path(ipath(pth), "t", EUCLEAN);
    }
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.bm_n, 8, "eight shards listed");
    ASSERT_EQ_INT(sn.bm_all, 0, "not yet all");
    seq = sn.dmg_seq;
    btheal_quarantine_path(ipath(BM("009")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.bm_all, 1, "a ninth shard sets bm_all");
    ASSERT_EQ_INT((int)(sn.dmg_seq - seq), 1, "bm_all bumps");
    seq = sn.dmg_seq;
    btheal_quarantine_path(ipath(BM("00a")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT((int)(sn.dmg_seq - seq), 0, "a new shard into bm_all changes nothing");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_claim_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn;
    BthealClaim c;
    uint8_t mask[16];
    btheal_quarantine_path(ipath(BM("003")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    touch("d/o/indexes/.bmfix-005");
    touch("d/o/indexes/.bmfix-q007");
    memset(mask, 0, sizeof mask);
    ASSERT_EQ_INT(slotcask_bmfix_marked_shards(dpath(), 16, mask), 2, "two markers on disk");
    ASSERT_EQ_INT(btheal_claim("d", "o", sn.gen, mask, 16, &c), 0, "claim ok");
    ASSERT_TRUE((c.mask[0] & 0xa8) == 0xa8 && (c.mask[0] & ~0xa8) == 0, "mask is shards 3, 5, 7");
    ASSERT_EQ_INT(c.all, 0, "not all");
    BthealSnap s2;
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.bm_n, 3, "entry lists 3, 5, 7");
    ASSERT_EQ_INT((int)(s2.dmg_seq - sn.dmg_seq), 0, "disk shards do not bump dmg_seq");
    ASSERT_EQ_INT(btheal_claim("d", "o", sn.gen + 99, mask, 16, &c), 1, "gen mismatch");
    btheal_clear("d", "o");

    /* a BTREE-only entry with a disk marker gains kind BITMAP */
    btheal_test_quarantine("d", "o");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BTREE, "test quarantine is BTREE");
    ASSERT_EQ_INT(btheal_claim("d", "o", sn.gen, mask, 16, &c), 0, "claim");
    ASSERT_EQ_INT(c.kinds, BTHEAL_K_BTREE | BTHEAL_K_BITMAP, "BITMAP added from disk");
    btheal_clear("d", "o");

    /* no markers: nothing added */
    unlink(ipath("d/o/indexes/.bmfix-005"));
    unlink(ipath("d/o/indexes/.bmfix-q007"));
    memset(mask, 0, sizeof mask);
    btheal_test_quarantine("d", "o");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(btheal_claim("d", "o", sn.gen, mask, 16, &c), 0, "claim without markers");
    ASSERT_EQ_INT(c.kinds, BTHEAL_K_BTREE, "still BTREE only");
    btheal_clear("d", "o");

    /* a .bmfix-qall or a non-hex name selects every shard */
    touch("d/o/indexes/.bmfix-qall");
    memset(mask, 0, sizeof mask);
    ASSERT_EQ_INT(slotcask_bmfix_marked_shards(dpath(), 16, mask), 1, "qall counted");
    btheal_test_quarantine("d", "o");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(btheal_claim("d", "o", sn.gen, mask, 16, &c), 0, "claim qall");
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.bm_all, 1, "qall gives bm_all");
    ASSERT_EQ_INT(c.all, 1, "claim all");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_finish_seq_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn, s2;
    btheal_quarantine_path(ipath(BM("001")), "t", EUCLEAN);
    btheal_snapshot("d", "o", &sn);
    uint64_t seq = sn.dmg_seq;
    btheal_quarantine_path(ipath(BM("002")), "t", EUCLEAN);       /* damage arrives after the claim */
    btheal_finish_seq("d", "o", sn.gen, seq, 1);
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &s2), 1, "entry stays");
    ASSERT_EQ_INT(s2.state, BTHEAL_QUARANTINED, "QUARANTINED after a mismatch");
    ASSERT_EQ_INT(s2.bm_n, 2, "full list kept");
    ASSERT_EQ_INT(s2.fail_count, 0, "fail_count unchanged");
    ASSERT_TRUE(s2.next_attempt_ms <= btheal_now_ms(), "retry due now");
    btheal_finish_seq("d", "o", s2.gen, seq, 0);                    /* failure with a merge: no doubling */
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.state, BTHEAL_QUARANTINED, "QUARANTINED, no backoff");
    ASSERT_EQ_INT(s2.fail_count, 0, "no failure counted when the damage grew");
    btheal_finish_seq("d", "o", s2.gen, s2.dmg_seq, 0);             /* plain failure */
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.state, BTHEAL_DEGRADED, "DEGRADED on a plain failure");
    ASSERT_EQ_INT(s2.fail_count, 1, "failure counted");
    btheal_finish_seq("d", "o", s2.gen, s2.dmg_seq, 1);             /* success with no merge */
    ASSERT_EQ_INT(btheal_object_state("d", "o"), 0, "cleared");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_snapshot_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn;
    btheal_test_quarantine("d", "o");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BTREE, "test quarantine: BTREE");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(IDX("001"))), 1, "btree blocked");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(BM("001"))), 0, "bitmap free");
    btheal_clear("d", "o");
    ASSERT_EQ_INT(btheal_rt_register_degraded("d", "o", EIO, 1), 0, "register degraded");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BTREE, "degraded entry: BTREE");
    ASSERT_EQ_INT(sn.flag_durable, 1, "flag_durable keeps its meaning");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_blocked_kind_run(void) {
    if (start() != 0) return 1;
    btheal_quarantine_path(ipath(BM("001")), "t", EUCLEAN);
    ASSERT_EQ_INT(btheal_path_blocked(ipath(IDX("001"))), 0, "idx free on a BITMAP entry");
    ASSERT_EQ_INT(btheal_path_blocked(ipath("d/o/indexes/f/001.tg")), 0, "tg free on a BITMAP entry");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(BM("001"))), 1, "listed bm shard blocked");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(BM("002"))), 0, "unlisted bm shard open");
    btheal_set_rebuilding("d", "o", 1);
    ASSERT_EQ_INT(btheal_path_blocked(ipath(BM("001"))), 0, "rebuilding unblocks");
    btheal_set_rebuilding("d", "o", 0);
    btheal_clear("d", "o");
    btheal_test_quarantine("d", "o");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(IDX("001"))), 1, "idx blocked on a BTREE entry");
    ASSERT_EQ_INT(btheal_path_blocked(ipath(BM("001"))), 0, "bm free on a BTREE entry");
    btheal_set_rebuilding("d", "o", 1);
    ASSERT_EQ_INT(btheal_path_blocked(ipath(IDX("001"))), 0, "rebuilding unblocks idx");
    btheal_set_rebuilding("d", "o", 0);
    char eff[PATH_MAX];
    snprintf(eff, sizeof eff, "%s/d", g_root);
    ASSERT_EQ_INT(btheal_kinds_eff(eff, "o"), BTHEAL_K_BTREE, "kinds_eff");
    ASSERT_EQ_INT(btheal_kinds_eff(eff, "other"), 0, "no entry: 0");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_claim_epoch_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn, s2;
    btheal_test_quarantine("d", "o");
    btheal_snapshot("d", "o", &sn);
    btheal_claim_remove_begin("d", "o");
    btheal_set_flag_durable("d", "o", sn.gen, sn.claim_epoch);         /* stale snapshot */
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.flag_durable, 0, "a setter snapshotted before _begin is refused");
    btheal_claim_remove_end("d", "o");
    btheal_set_flag_durable("d", "o", sn.gen, s2.claim_epoch);          /* snapshot taken between */
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.flag_durable, 0, "a setter snapshotted between _begin and _end is refused after _end");
    /* set inside the window, then _end wipes it */
    btheal_claim_remove_begin("d", "o");
    btheal_snapshot("d", "o", &s2);
    btheal_set_flag_durable("d", "o", s2.gen, s2.claim_epoch);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.flag_durable, 1, "set inside the window lands");
    btheal_claim_remove_end("d", "o");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.flag_durable, 0, "_end wipes the bit");
    btheal_set_flag_durable("d", "o", sn.gen, sn.claim_epoch);           /* after _end */
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.flag_durable, 1, "a setter snapshotted after _end succeeds");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_marker_name_run(void) {
    if (start() != 0) return 1;
    char p[PATH_MAX];
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), 0xa3), 0, "write q0a3");
    snprintf(p, sizeof p, "%s/indexes/.bmfix-q0a3", dpath());
    ASSERT_EQ_INT(access(p, F_OK), 0, ".bmfix-q0a3 exists");
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), 0xa3), 0, "idempotent");
    slotcask_test_fail_heal_marker_n(1, NULL);
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), 0xa3), -1, "an existing marker is still re-synced (seam fails it)");
    uint8_t mask[256];
    memset(mask, 0, sizeof mask);
    ASSERT_EQ_INT(slotcask_bmfix_marked_shards(dpath(), 256, mask), 1, "one marker");
    int n = 0;
    for (int i = 0; i < 256; i++) n += mask[i];
    ASSERT_TRUE(n == 1 && mask[0xa3], "selects shard 0xa3 only");
    unlink(p);
    const char *odd[] = { ".bmfix-qall", ".bmfix-q", ".bmfix-qA3", ".bmfix-q0a3x", ".bmfix-q1ff" };
    for (size_t i = 0; i < sizeof odd / sizeof *odd; i++) {
        char rel[128];
        snprintf(rel, sizeof rel, "d/o/indexes/%s", odd[i]);
        touch(rel);
        memset(mask, 0, sizeof mask);
        ASSERT_EQ_INT(slotcask_bmfix_marked_shards(dpath(), 128, mask), 1, odd[i]);
        n = 0;
        for (int k = 0; k < 128; k++) n += mask[k];
        ASSERT_EQ_INT(n, 128, odd[i]);
        unlink(ipath(rel));
    }
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), -1), 0, "write qall");
    snprintf(p, sizeof p, "%s/indexes/.bmfix-qall", dpath());
    ASSERT_EQ_INT(access(p, F_OK), 0, ".bmfix-qall exists");
    ASSERT_EQ_INT(slotcask_bmfix_clear(dpath()), 0, "clear removes heal markers");
    ASSERT_TRUE(access(p, F_OK) != 0, "gone");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_clear_covered_run(void) {
    if (start() != 0) return 1;
    char a[PATH_MAX], b[PATH_MAX], all[PATH_MAX];
    uint8_t cov[16];
    memset(cov, 0, sizeof cov);
    cov[1] = 1;
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), 1), 0, "write q001");
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), 2), 0, "write q002");
    ASSERT_EQ_INT(slotcask_bmfix_heal_marker_write(dpath(), -1), 0, "write qall");
    snprintf(a, sizeof a, "%s/indexes/.bmfix-q001", dpath());
    snprintf(b, sizeof b, "%s/indexes/.bmfix-q002", dpath());
    snprintf(all, sizeof all, "%s/indexes/.bmfix-qall", dpath());
    ASSERT_EQ_INT(slotcask_bmfix_clear_covered(dpath(), 16, cov), 0, "clear covered");
    ASSERT_TRUE(access(a, F_OK) != 0, "covered shard marker removed");
    ASSERT_EQ_INT(access(b, F_OK), 0, "uncovered shard marker kept");
    ASSERT_EQ_INT(access(all, F_OK), 0, "qall kept while not every shard is covered");
    memset(cov, 1, sizeof cov);
    ASSERT_EQ_INT(slotcask_bmfix_clear_covered(dpath(), 16, cov), 0, "clear all covered");
    ASSERT_TRUE(access(b, F_OK) != 0 && access(all, F_OK) != 0, "everything removed once all covered");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_flag_kinds_run(void) {
    if (start() != 0) return 1;
    char p[PATH_MAX];
    btheal_quarantine_path(ipath(BM("003")), "t", EUCLEAN);
    btheal_quarantine_path(ipath(BM("007")), "t", EUCLEAN);
    ASSERT_EQ_INT(btheal_ensure_flag(ipath(BM("003"))), 0, "ensure_flag ignores a BITMAP-only entry");
    snprintf(p, sizeof p, "%s/indexes/.btheal-pending", dpath());
    ASSERT_TRUE(access(p, F_OK) != 0, "no .btheal-pending for a BITMAP entry");
    ASSERT_EQ_INT(btheal_all_flags_durable(), 1, "BITMAP entries are ignored by the durability check");
    slotcask_test_fail_heal_marker_n(1, NULL);
    ASSERT_EQ_INT(btheal_flush_flags(), -1, "flush reports a failed marker write");
    ASSERT_EQ_INT(btheal_flush_flags(), 0, "flush writes the markers");
    snprintf(p, sizeof p, "%s/indexes/.bmfix-q003", dpath());
    ASSERT_EQ_INT(access(p, F_OK), 0, "q003");
    snprintf(p, sizeof p, "%s/indexes/.bmfix-q007", dpath());
    ASSERT_EQ_INT(access(p, F_OK), 0, "q007");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

static int test_bmheal_ensure_fail_run(void) {
    if (start() != 0) return 1;
    BthealSnap sn, s2;
    char p[PATH_MAX];
    snprintf(p, sizeof p, "%s/indexes/.bmfix-q003", dpath());
    btheal_quarantine_path(ipath(BM("003")), "t", EUCLEAN);
    slotcask_test_fail_heal_marker_n(1, NULL);
    ASSERT_EQ_INT(btheal_ensure_bm_marker(ipath(BM("003"))), -1, "marker write fails");
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.state, BTHEAL_QUARANTINED, "still QUARANTINED");
    ASSERT_EQ_INT(sn.fail_count, 0, "fail_count 0");
    ASSERT_TRUE(access(p, F_OK) != 0, "no marker on disk");
    ASSERT_EQ_INT(btheal_ensure_bm_marker(ipath(BM("003"))), 0, "retry writes it");
    ASSERT_EQ_INT(access(p, F_OK), 0, "marker on disk");
    unlink(p);
    /* a DEGRADED entry keeps its armed backoff */
    btheal_finish("d", "o", sn.gen, 0);
    btheal_snapshot("d", "o", &sn);
    ASSERT_EQ_INT(sn.state, BTHEAL_DEGRADED, "DEGRADED with backoff");
    slotcask_test_fail_heal_marker_n(1, NULL);
    ASSERT_EQ_INT(btheal_ensure_bm_marker(ipath(BM("003"))), -1, "marker write fails again");
    btheal_snapshot("d", "o", &s2);
    ASSERT_EQ_INT(s2.state, BTHEAL_DEGRADED, "state unchanged");
    ASSERT_EQ_INT(s2.fail_count, sn.fail_count, "fail_count unchanged");
    ASSERT_TRUE(s2.next_attempt_ms == sn.next_attempt_ms, "next_attempt_ms unchanged");
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* bm_open hooks: cold-open reject, blocked-before-cache, no hooks effect on
   other objects. */
static int test_bmheal_hooks_run(void) {
    if (start() != 0) return 1;
    char p1[PATH_MAX], p2[PATH_MAX];
    snprintf(p1, sizeof p1, "%s", ipath(BM("001")));
    snprintf(p2, sizeof p2, "%s", ipath(BM("002")));
    BitmapShard *bm = bm_open(p1, 64, 1, 0, 0, 1);
    ASSERT_NOT_NULL(bm, "create 001.bm");
    if (bm) { bm_set(bm, (const uint8_t *)"red", 3, 1); bm_sync(bm); bm_close(bm); }
    bm = bm_open(p2, 64, 1, 0, 0, 1);
    ASSERT_NOT_NULL(bm, "create 002.bm");
    if (bm) { bm_sync(bm); bm_close(bm); }
    bm_cache_invalidate(p1);
    ASSERT_EQ_INT(bm_test_damage_header_bounds(p1), 0, "damage 001.bm header");
    bm_cache_invalidate(p1);
    errno = 0;
    BitmapShard *x = bm_open(p1, 0, 0, 0, 0, 0);
    ASSERT_TRUE(x == NULL && errno == EUCLEAN, "cold open of the damaged file fails EUCLEAN");
    if (x) bm_close(x);
    BthealSnap sn;
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &sn), 1, "the damaged hook quarantined the object");
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BITMAP, "BITMAP kind");
    ASSERT_EQ_INT(sn.bm_n, 1, "one shard");
    ASSERT_EQ_INT(sn.bm_shards[0], 1, "shard 1");
    /* the healthy shard 2 still opens; the listed one is refused before any cache work */
    x = bm_open(p2, 0, 0, 0, 0, 0);
    ASSERT_NOT_NULL(x, "unlisted shard opens");
    if (x) bm_close(x);
    btheal_quarantine_path(p2, "t", EUCLEAN);
    errno = 0;
    x = bm_open(p2, 0, 0, 0, 0, 0);
    ASSERT_TRUE(x == NULL && errno == EUCLEAN, "a valid cached file of a listed shard is blocked");
    if (x) bm_close(x);
    btheal_set_rebuilding("d", "o", 1);
    x = bm_open(p2, 0, 0, 0, 0, 0);
    ASSERT_NOT_NULL(x, "rebuilding bypasses the block");
    if (x) bm_close(x);
    btheal_set_rebuilding("d", "o", 0);
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

/* A failed dirty flush at cache invalidation consumed the writeback error:
   the damage must reach disk as a heal marker at once, not only in memory. */
static int test_bmheal_evict_flush_fail_run(void) {
    if (start() != 0) return 1;
    char p1[PATH_MAX], mp[PATH_MAX];
    snprintf(p1, sizeof p1, "%s", ipath(BM("001")));
    snprintf(mp, sizeof mp, "%s", ipath("d/o/indexes/.bmfix-q001"));
    BitmapShard *bm = bm_open(p1, 64, 1, 0, 0, 1);
    ASSERT_NOT_NULL(bm, "create 001.bm");
    if (bm) { bm_set(bm, (const uint8_t *)"red", 3, 1); bm_sync(bm); bm_close(bm); }
    ASSERT_TRUE(access(mp, F_OK) != 0, "no heal marker yet");
    bm_test_fail_flush_next(EIO);
    ASSERT_EQ_INT(bm_cache_invalidate_checked(p1), -1, "the eviction flush fails");
    BthealSnap sn;
    ASSERT_EQ_INT(btheal_snapshot("d", "o", &sn), 1, "quarantined");
    ASSERT_EQ_INT(sn.kinds, BTHEAL_K_BITMAP, "BITMAP kind");
    ASSERT_TRUE(access(mp, F_OK) == 0, "the heal marker is durable on disk before the call returned");
    bm_test_fail_reset();
    stop();
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-bmheal-path-shape", test_bmheal_path_shape_run)
TEST_REGISTER("test-bmheal-entry-merge", test_bmheal_entry_merge_run)
TEST_REGISTER("test-bmheal-claim", test_bmheal_claim_run)
TEST_REGISTER("test-bmheal-finish-seq", test_bmheal_finish_seq_run)
TEST_REGISTER("test-bmheal-snapshot", test_bmheal_snapshot_run)
TEST_REGISTER("test-bmheal-blocked-kind", test_bmheal_blocked_kind_run)
TEST_REGISTER("test-bmheal-claim-epoch", test_bmheal_claim_epoch_run)
TEST_REGISTER("test-bmheal-marker-name", test_bmheal_marker_name_run)
TEST_REGISTER("test-bmheal-clear-covered", test_bmheal_clear_covered_run)
TEST_REGISTER("test-bmheal-flag-pass-kinds", test_bmheal_flag_kinds_run)
TEST_REGISTER("test-bmheal-ensure-fail-quarantined", test_bmheal_ensure_fail_run)
TEST_REGISTER("test-bmheal-hooks", test_bmheal_hooks_run)
TEST_REGISTER("test-bmheal-evict-flush-fail", test_bmheal_evict_flush_fail_run)
