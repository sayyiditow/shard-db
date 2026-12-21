#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "slotcask.h"
#include "shard_db_internal.h"
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <stdlib.h>
#include <unistd.h>

/* C2: the per-acquire identity stat() is elided while no object-exclusive
   holder is active and the entry's identity epoch is current. Cases:
   1. stable epoch, no holder: warm acquires add no stat (kf and seg);
   2. an exclusive holder active: every acquire stats;
   3. a real exclusive objlock cycle evicts a swapped file (pins the bumps in
      objlock_wrlock/objlock_wrunlock); the explicit-bump variant pins the
      epoch compare;
   4. no bump after a swap: the cached mapping is served (documented contract:
      operators never touch db files under a live daemon);
   5. race: an installer that proved the OLD inode, with a full exclusive cycle
      plus a swap completing between its open and its publish (pre-install
      hook, same thread), must be re-proven on the next acquire. */

#define ROOT "/tmp/shard-db-cie-root"
#define OBJ  "epoch_obj"

static char kf_a[300], kf_b[300], kf_c[300], kf_d[300];
static char sg_a[300], sg_b[300], sg_c[300];

static void kf_touch(const char *p, int writer) {
    SlotcaskKfHandle k;
    if (kfcache_acquire(&k, p, 8, writer) == 0) kfcache_release(&k);
}
static void sg_touch(const char *p) {
    SlotcaskSegHandle s;
    if (segcache_acquire(&s, p, 0, 0, 0) == 0) segcache_release(&s);
}

struct swap_ctx { const char *path; };
static void hook_excl_swap(void *vctx) {
    struct swap_ctx *c = vctx;
    char legacy[400];
    snprintf(legacy, sizeof legacy, "%s.legacy", c->path);
    objlock_wrlock(ROOT, OBJ);
    rename(c->path, legacy);
    objlock_wrunlock(ROOT, OBJ);
}

static int test_cache_identity_epoch_run(void) {
    char dir[256];
    snprintf(dir, sizeof dir, "/tmp/shard-db-cie-%d", getpid());
    mkdir(dir, 0755);
    slotcask_init(64, 64);

    snprintf(kf_a, sizeof kf_a, "%s/000.kf", dir);
    snprintf(kf_b, sizeof kf_b, "%s/001.kf", dir);
    snprintf(kf_c, sizeof kf_c, "%s/002.kf", dir);
    snprintf(kf_d, sizeof kf_d, "%s/003.kf", dir);
    snprintf(sg_a, sizeof sg_a, "%s/000000.dat", dir);
    snprintf(sg_b, sizeof sg_b, "%s/000001.dat", dir);
    snprintf(sg_c, sizeof sg_c, "%s/000002.dat", dir);

    /* ---- 1: stable epoch, no holder: warm acquires add no stat ---- */
    SlotcaskKfHandle k;
    SlotcaskSegHandle s;
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_a, 8, 1), 0, "kf install");
    kfcache_release(&k);
    ASSERT_EQ_INT(segcache_acquire(&s, sg_a, 1, 1, 0), 0, "seg install");
    segcache_release(&s);
    kf_touch(kf_a, 0); sg_touch(sg_a);          /* first warm hit proves + stamps */
    uint64_t c0 = slotcask_test_identity_stat_count();
    for (int i = 0; i < 50; i++) { kf_touch(kf_a, 0); sg_touch(sg_a); }
    ASSERT_EQ_INT((int)(slotcask_test_identity_stat_count() - c0), 0,
                  "epoch-skips-stat: 100 warm acquires issue no identity stat");

    /* ---- 2: an exclusive holder forces a stat on every acquire ---- */
    ASSERT_EQ_INT(objlock_wrlock(ROOT, OBJ), 0, "wrlock");
    c0 = slotcask_test_identity_stat_count();
    for (int i = 0; i < 5; i++) { kf_touch(kf_a, 0); sg_touch(sg_a); }
    ASSERT_EQ_INT((int)(slotcask_test_identity_stat_count() - c0), 10,
                  "epoch-excl-active-stats: every acquire stats under an exclusive holder");
    objlock_wrunlock(ROOT, OBJ);

    /* ---- 3a: real exclusive cycle evicts a swapped file ---- */
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_b, 8, 1), 0, "kf_b install");
    k.hdr->total = 42;
    kfcache_release(&k);
    ASSERT_EQ_INT(segcache_acquire(&s, sg_b, 1, 1, 0), 0, "sg_b install");
    s.map[0] = 0xAB;
    segcache_release(&s);
    kf_touch(kf_b, 0); sg_touch(sg_b);          /* stamp */
    {
        char l[400];
        ASSERT_EQ_INT(objlock_wrlock(ROOT, OBJ), 0, "wrlock for swap");
        snprintf(l, sizeof l, "%s.legacy", kf_b); rename(kf_b, l);
        snprintf(l, sizeof l, "%s.legacy", sg_b); rename(sg_b, l);
        objlock_wrunlock(ROOT, OBJ);
    }
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_b, 8, 1), 0, "kf_b reacquire");
    ASSERT_EQ_INT((int)k.hdr->total, 0,
                  "epoch-bump-evicts: exclusive cycle makes the swapped kf re-proven (fresh file)");
    kfcache_release(&k);
    ASSERT_EQ_INT(segcache_acquire(&s, sg_b, 1, 1, 0), 0, "sg_b reacquire");
    ASSERT_EQ_INT((int)s.map[0], 0,
                  "epoch-bump-evicts: exclusive cycle makes the swapped segment re-proven");
    segcache_release(&s);

    /* ---- 3b: explicit bump variant (pins the epoch compare) ---- */
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_c, 8, 1), 0, "kf_c install");
    k.hdr->total = 7;
    kfcache_release(&k);
    kf_touch(kf_c, 0);
    {
        char l[400];
        snprintf(l, sizeof l, "%s.legacy", kf_c); rename(kf_c, l);
    }
    slotcask_test_bump_identity_epoch();
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_c, 8, 1), 0, "kf_c reacquire");
    ASSERT_EQ_INT((int)k.hdr->total, 0, "explicit epoch bump re-proves and evicts");
    kfcache_release(&k);

    /* ---- 4: no bump, no holder: cached mapping served (the contract) ---- */
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_d, 8, 1), 0, "kf_d install");
    k.hdr->total = 9;
    kfcache_release(&k);
    kf_touch(kf_d, 0);
    {
        char l[400];
        snprintf(l, sizeof l, "%s.legacy", kf_d); rename(kf_d, l);
    }
    ASSERT_EQ_INT(kfcache_acquire(&k, kf_d, 8, 0), 0, "kf_d acquire after swap");
    ASSERT_EQ_INT((int)k.hdr->total, 9,
                  "epoch-no-bump-contract: without a lock cycle the cached entry is served");
    kfcache_release(&k);

    /* ---- 5: installer straddling a full exclusive cycle + swap ---- */
    {
        char p[300], l[400];
        snprintf(p, sizeof p, "%s/004.kf", dir);
        ASSERT_EQ_INT(kfcache_acquire(&k, p, 8, 1), 0, "seed 004.kf");
        k.hdr->total = 5;
        kfcache_release(&k);
        slotcask_shutdown();                /* drop the cache; file persists */
        slotcask_init(64, 64);
        struct swap_ctx sc = { p };
        slotcask_test_set_pre_install_hook(hook_excl_swap, &sc);
        /* installer opens the OLD inode, then the hook runs a whole exclusive
           window that swaps it away, then the installer publishes. */
        ASSERT_EQ_INT(kfcache_acquire(&k, p, 8, 0), 0, "installer acquire");
        ASSERT_EQ_INT((int)k.hdr->total, 5, "installer served the inode it opened");
        kfcache_release(&k);
        snprintf(l, sizeof l, "%s.legacy", p);
        ASSERT_EQ_INT(access(l, F_OK), 0, "hook swapped the file away");
        ASSERT_EQ_INT(kfcache_acquire(&k, p, 8, 1), 0, "reacquire after the window");
        ASSERT_EQ_INT((int)k.hdr->total, 0,
                      "epoch-stamp-before-proof: stale install is re-proven, new file served");
        kfcache_release(&k);
    }

    /* ---- 6: entry installed INSIDE an exclusive window, then the holder swaps
       the file and reopens the same path before releasing: the epoch is already
       current for that entry, so only the excl-active gate catches it (the
       lock-free-warmup-install blocker from plan review round 1). ---- */
    {
        char p[300], q[300], l[400];
        snprintf(p, sizeof p, "%s/005.kf", dir);
        snprintf(q, sizeof q, "%s/000007.dat", dir);
        ASSERT_EQ_INT(objlock_wrlock(ROOT, OBJ), 0, "window opens");
        ASSERT_EQ_INT(kfcache_acquire(&k, p, 8, 1), 0, "kf installed in window");
        k.hdr->total = 3;
        kfcache_release(&k);
        ASSERT_EQ_INT(segcache_acquire(&s, q, 1, 1, 0), 0, "seg installed in window");
        s.map[0] = 0xCD;
        segcache_release(&s);
        snprintf(l, sizeof l, "%s.legacy", p); rename(p, l);
        snprintf(l, sizeof l, "%s.legacy", q); rename(q, l);
        ASSERT_EQ_INT(kfcache_acquire(&k, p, 8, 1), 0, "holder reopens kf in window");
        ASSERT_EQ_INT((int)k.hdr->total, 0,
                      "epoch-excl-gate: holder reopening inside its window sees the new kf");
        kfcache_release(&k);
        ASSERT_EQ_INT(segcache_acquire(&s, q, 1, 1, 0), 0, "holder reopens seg in window");
        ASSERT_EQ_INT((int)s.map[0], 0,
                      "epoch-excl-gate: holder reopening inside its window sees the new segment");
        segcache_release(&s);
        objlock_wrunlock(ROOT, OBJ);
    }

    slotcask_shutdown();
    {
        char cmd[300];
        snprintf(cmd, sizeof cmd, "rm -rf %s", dir);
        if (system(cmd)) { /* best effort */ }
    }
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-cache-identity-epoch", test_cache_identity_epoch_run)
