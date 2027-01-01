/* bitmap.c — per-shard bitmap index, MVP for 2026.05.7.
 *
 * Storage layout per [[bitmap-impl-map]]. Mmap-based for read speed;
 * any size-changing operation (new dict value or stride doubling on
 * shard-grow) rewrites the whole shard file atomically via tmp+rename.
 * Set/clear/test on existing values are constant-time byte ops.
 *
 * The bool fast-path bypasses the dict scan: the file is created with
 * exactly two values (0x00, 0x01) and the value→bitmap index is the
 * value byte itself.
 *
 * Concurrency: this file is single-writer (the per-shard rwlock owned
 * by the caller serialises mutations). Readers see consistent state
 * via mmap because we publish the rewritten file via rename.
 */

#define _GNU_SOURCE
#include "types.h"
#include "bitmap.h"
#ifdef TEST_BUILD
#include <stdatomic.h>
#include <pthread.h>
#include "log.h"
#include "shard_test_ctl.h"
/* F7b: paired events on cached writer handles; thread identity allows
   concurrent per-shard windows to be checked independently.
   Compiled only into TEST_BUILD binaries; inert unless armed via the
   control channel (SET_GLOBALS phase 3). */
static void bm_lock_order_trace(const char *path, char op) {
    if (!atomic_load(&g_shard_test_bmlock_log)) return;
    LOG_WARN(LOG_SUB_BITMAP, "BMLOCK-ORDER tid=%lu op=%c %s",
             (unsigned long)pthread_self(), op, path);
}
#endif
#include <errno.h>

/* Linux exposes EUCLEAN for detected on-disk corruption; Darwin does not.
   Same alias as slotcask.c — bitmap metadata corruption reports as EIO. */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif

#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define BM_MAGIC 0x31304D42u   /* 'BM01' little-endian */
#define BM_VERSION 1

/* Header is 32 bytes; layout pinned in bitmap.h. The former `reserved`
   slot is now `max_values` — the per-file distinct-value cap set by
   create-object. Stored as uint32 to allow future expansion past
   BM_HARD_CEILING without another format bump (the on-disk slot is
   already wide enough; the .h ceiling is the policy gate). Files
   produced before this field existed read it as 0 thanks to the
   ftruncate zero-fill; bm_open treats 0 as BM_DEFAULT_MAX_VALUES for
   forward compatibility. */
struct __attribute__((packed)) BmHeader {
    uint32_t magic;
    uint16_t version;
    uint16_t flags;
    uint32_t slots;
    uint32_t n_values;
    uint32_t dict_off;
    uint32_t bitmaps_off;
    uint32_t stride;
    uint32_t max_values;
};

/* ─────────────────── global bm cache ───────────────────
   Mirrors src/db/btree.c's bt_cache. Path-keyed open-addressed slot
   table; per-entry rwlock; LRU eviction once half-full. The cache
   keeps one mmap'd handle per .bm path, alive across requests.
   Concurrent rdlock holders are fine (bitmap reads are mmap loads);
   writers serialise via the per-entry wrlock.

   Initialised by bm_cache_init() at daemon startup, mirroring
   bt_cache_init(). If uninitialised, bm_open falls back to a fresh
   mmap per call (test fixtures use this — no cache thrash). */
/* BmCacheEntry moved to shard_db_internal.h; g_bm_cache* moved to ShardDb struct */

static int bm_next_pow2(int n) { int p = 1; while (p < n) p <<= 1; return p; }

/* Publication generation (see the contract beside durability_same_open_inode).
   Advanced by one on every successful publish rename; cache entries record
   the generation at which their open inode was validated. */
static _Atomic uint64_t g_bm_publish_generation = 1;

/* Live self-heal hooks (stage 3b), registered by btheal.c. `blocked`: the
   object owning this live bitmap file is quarantined for it; the open fails
   EUCLEAN before the cache lookup. `damaged`: fault report with no file I/O
   (only a BTHEAL-OVERFLOW log line when the table is full), safe under
   g_bm_cache_lock and the entry locks. `ensure`: durable heal marker
   for the path's shard (does I/O; only called where the caller already
   fails and nothing later would record the damage: a failed bm_sync or a
   failed dirty flush at cache eviction/invalidation). */
static int  (*bm_hook_blocked)(const char *path);
static void (*bm_hook_damaged)(const char *path, const char *reason, int err);
static int  (*bm_hook_ensure)(const char *path);

void bm_set_live_hooks(int (*blocked)(const char *),
                       void (*damaged)(const char *, const char *, int),
                       int (*ensure)(const char *)) {
    bm_hook_blocked = blocked;
    bm_hook_damaged = damaged;
    bm_hook_ensure = ensure;
}

/* errno is preserved: callers (kf_bmfix_prepare) test errno == EUCLEAN after
   the failed open this reports. */
static void bm_fault(const char *path, const char *reason, int err) {
    int saved = errno;
    if (bm_hook_damaged && path) bm_hook_damaged(path, reason, err);
    errno = saved;
}

#ifdef TEST_BUILD
static _Atomic int g_bm_test_fail_sync_errno;
void bm_test_fail_sync_next(int errno_value) {
    atomic_store_explicit(&g_bm_test_fail_sync_errno, errno_value, memory_order_release);
}
/* Next dirty-flush in bm_cache_drop_slot fails with this errno. */
static _Atomic int g_bm_test_fail_flush_errno;
void bm_test_fail_flush_next(int errno_value) {
    atomic_store_explicit(&g_bm_test_fail_flush_errno, errno_value, memory_order_release);
}
/* The next existence check in bm_open fails with this errno. */
static _Atomic int g_bm_test_fail_stat_errno;
void bm_test_fail_stat_next(int errno_value) {
    atomic_store_explicit(&g_bm_test_fail_stat_errno, errno_value, memory_order_release);
}
static int bm_test_consume_sync_failure(void) {
    return atomic_exchange_explicit(&g_bm_test_fail_sync_errno, 0, memory_order_acq_rel);
}
/* Next bm_slotmap_apply whose path contains the substring (empty = any)
   takes its msync-failure branch after the in-place copy. */
static _Atomic int g_bm_test_fail_apply_errno;
static char g_bm_test_fail_apply_substr[200];
static pthread_mutex_t g_bm_test_fail_apply_mu = PTHREAD_MUTEX_INITIALIZER;
void bm_test_fail_apply_next(int errno_value, const char *path_substr) {
    pthread_mutex_lock(&g_bm_test_fail_apply_mu);
    snprintf(g_bm_test_fail_apply_substr, sizeof g_bm_test_fail_apply_substr, "%s",
             path_substr ? path_substr : "");
    atomic_store_explicit(&g_bm_test_fail_apply_errno, errno_value, memory_order_release);
    pthread_mutex_unlock(&g_bm_test_fail_apply_mu);
}
static int bm_test_consume_apply_failure(const char *path) {
    if (atomic_load_explicit(&g_bm_test_fail_apply_errno, memory_order_acquire) == 0) return 0;
    int hit = 0;
    pthread_mutex_lock(&g_bm_test_fail_apply_mu);
    if (atomic_load_explicit(&g_bm_test_fail_apply_errno, memory_order_acquire) != 0 &&
        (!g_bm_test_fail_apply_substr[0] || strstr(path, g_bm_test_fail_apply_substr)))
        hit = atomic_exchange_explicit(&g_bm_test_fail_apply_errno, 0, memory_order_acq_rel);
    pthread_mutex_unlock(&g_bm_test_fail_apply_mu);
    return hit;
}
static _Atomic int g_bm_test_fail_close_count;
static _Atomic int g_bm_test_fail_invalidate_count;
void bm_test_fail_close_next(int count) {
    atomic_store_explicit(&g_bm_test_fail_close_count, count,
                          memory_order_release);
}
void bm_test_fail_invalidate_next(int count) {
    atomic_store_explicit(&g_bm_test_fail_invalidate_count, count,
                          memory_order_release);
}
/* One-shot injected failure of the next space reservation. */
static _Atomic int g_bm_test_fail_falloc_errno;
void bm_test_fail_falloc_next(int errno_value) {
    atomic_store_explicit(&g_bm_test_fail_falloc_errno, errno_value, memory_order_release);
}
/* Every reservation fails with this errno until cleared with 0. */
static _Atomic int g_bm_test_fail_falloc_sticky;
void bm_test_fail_falloc_sticky(int errno_value) {
    atomic_store_explicit(&g_bm_test_fail_falloc_sticky, errno_value, memory_order_release);
}
static int bm_test_consume_falloc_failure(void) {
    int e = atomic_load_explicit(&g_bm_test_fail_falloc_sticky, memory_order_acquire);
    if (e) return e;
    return atomic_exchange_explicit(&g_bm_test_fail_falloc_errno, 0, memory_order_acq_rel);
}
/* One-shot injected failure of bm_publish's pre-rename steps: 1 = open the
   temp, 2 = mmap it. Consumed by the first publish that reaches the step. */
static _Atomic int g_bm_test_fail_publish_step;
void bm_test_fail_publish_next(int step) {
    atomic_store_explicit(&g_bm_test_fail_publish_step, step, memory_order_release);
}
static int bm_test_publish_fails_at(int step) {
    int cur = atomic_load_explicit(&g_bm_test_fail_publish_step, memory_order_acquire);
    return cur == step &&
           atomic_compare_exchange_strong(&g_bm_test_fail_publish_step, &cur, 0);
}
void bm_test_fail_reset(void) {
    bm_test_fail_close_next(0);
    bm_test_fail_invalidate_next(0);
    bm_test_fail_publish_next(0);
    bm_test_fail_falloc_next(0);
    bm_test_fail_falloc_sticky(0);
    bm_test_fail_sync_next(0);
    bm_test_fail_flush_next(0);
    bm_test_fail_apply_next(0, "");
}

/* Consume one positive failure, or preserve a negative persistent failure. */
static int bm_test_consume_failure(_Atomic int *counter) {
    int current = atomic_load_explicit(counter, memory_order_acquire);
    while (current != 0) {
        if (current < 0) return 1;
        if (atomic_compare_exchange_weak_explicit(
                counter, &current, current - 1,
                memory_order_acq_rel, memory_order_acquire))
            return 1;
    }
    return 0;
}

/* ─── TEST_BUILD test seams: lock-acquisition faults, observation, cap
 * override. Compiled only into TEST_BUILD binaries; inert unless a test
 * arms them. */

static __thread int bm_test_lock_fault[BM_TEST_LOCK_SITE_COUNT];
static __thread int bm_test_lock_consumed[BM_TEST_LOCK_SITE_COUNT];
/* Cross-thread acquisition-entry observation: published before the pthread
 * call so a coordinating thread can see a contended waiter reach the real
 * lock attempt. Never changes the pthread result. */
static _Atomic int bm_test_lock_entered_count[BM_TEST_LOCK_SITE_COUNT];
/* Thread-local cache-entry rwlock unlock counter (scoped measurement only). */
static __thread int bm_test_entry_unlocks_count;
/* Startup-only capacity override; 0 = configured default. */
static int bm_test_cache_cap_override;
/* Fire-once-per-site diagnostic gate (bounded even if a caller retries). */
static _Atomic int bm_test_lock_diag_done[BM_TEST_LOCK_SITE_COUNT];

static const char *bm_test_lock_site_name(int site) {
    switch (site) {
    case BM_TEST_LOCK_HIT_RD:   return "hit-rd";
    case BM_TEST_LOCK_HIT_WR:   return "hit-wr";
    case BM_TEST_LOCK_FILL_RD:  return "fill-rd";
    case BM_TEST_LOCK_FILL_WR:  return "fill-wr";
    case BM_TEST_LOCK_DROP_TRY: return "drop-try";
    case BM_TEST_LOCK_DROP_WAIT: return "drop-wait";
    default:                    return "?";
    }
}

void bm_test_fail_lock_next(int site, int error) {
    if (site < 0 || site >= BM_TEST_LOCK_SITE_COUNT || error == 0) return;
    bm_test_lock_fault[site] = error;
}

int bm_test_lock_failure_consumed(int site) {
    if (site < 0 || site >= BM_TEST_LOCK_SITE_COUNT) return -1;
    return bm_test_lock_consumed[site];
}

void bm_test_reset_lock_failure(void) {
    for (int i = 0; i < BM_TEST_LOCK_SITE_COUNT; i++) {
        bm_test_lock_fault[i] = 0;
        bm_test_lock_consumed[i] = 0;
    }
}

void bm_test_lock_fault_save(BmTestLockFaultState *state) {
    memcpy(state->faults, bm_test_lock_fault, sizeof(bm_test_lock_fault));
    memcpy(state->consumed, bm_test_lock_consumed, sizeof(bm_test_lock_consumed));
}

void bm_test_lock_fault_restore(const BmTestLockFaultState *state) {
    memcpy(bm_test_lock_fault, state->faults, sizeof(bm_test_lock_fault));
    memcpy(bm_test_lock_consumed, state->consumed, sizeof(bm_test_lock_consumed));
}

int bm_test_lock_entered(int site) {
    if (site < 0 || site >= BM_TEST_LOCK_SITE_COUNT) return -1;
    return atomic_load_explicit(&bm_test_lock_entered_count[site],
                                memory_order_acquire);
}

int bm_test_entry_unlock_count(void) {
    return bm_test_entry_unlocks_count;
}

int bm_test_set_cache_cap(int cap) {
    /* g_bm_cache dereferences g_db, which the daemon does not create until
     * after config loading; a NULL g_db means no cache can be live. */
    if (g_db && g_bm_cache) { errno = EBUSY; return -1; }
    if (cap != 0 && cap != 16) { errno = EINVAL; return -1; }
    bm_test_cache_cap_override = cap;
    return 0;
}

/* TEST_BUILD acquisition-failure diagnostic, gated on the bmlock-log
 * observability flag (armed for daemon-backed cases via the test control
 * channel) and emitted at most once per site per process. Observation only;
 * emitted before retry handling so repeated acquisition failures remain
 * observable. */
static void bm_test_lock_diag(int site, int rc, const char *path) {
    if (atomic_load(&g_shard_test_bmlock_log) == 0) return;
    int expected = 0;
    if (!atomic_compare_exchange_strong(&bm_test_lock_diag_done[site],
                                        &expected, 1))
        return;
    LOG_WARN(LOG_SUB_BITMAP, "BMLOCK-ACQUIRE-FAIL site=%s error=%d path=%s",
             bm_test_lock_site_name(site), rc, path);
}
#else  /* !TEST_BUILD */
static void bm_test_lock_diag(int site, int rc, const char *path) {
    (void)site; (void)rc; (void)path;
}
#endif

/* Scoped TEST_BUILD measurement: count entry-rwlock unlocks performed by
 * this thread through bitmap.c. No-op in production builds. */
static void bm_test_note_entry_unlock(void) {
#ifdef TEST_BUILD
    bm_test_entry_unlocks_count++;
#endif
}

/* Lock-acquisition call for a bitmap cache entry rwlock. TEST_BUILD: an
 * armed thread-local one-shot fault is consumed and returned instead of
 * calling pthread (never synthesizing success); otherwise, and always in
 * production builds, the real pthread operation runs. */
static int bm_entry_lock_call(int site,
                              int (*op)(pthread_rwlock_t *),
                              pthread_rwlock_t *lock) {
#ifdef TEST_BUILD
    if (site >= 0 && site < BM_TEST_LOCK_SITE_COUNT) {
        int err = bm_test_lock_fault[site];
        if (err != 0) {
            bm_test_lock_fault[site] = 0;
            bm_test_lock_consumed[site]++;
            return err;
        }
        atomic_fetch_add_explicit(&bm_test_lock_entered_count[site], 1,
                                  memory_order_release);
    }
#else
    (void)site;
#endif
    return op(lock);
}

int bm_cache_init(int cap) {
    if (g_bm_cache) return 0;
#ifdef TEST_BUILD
    /* Startup-only test override (bm_test_set_cache_cap): consulted on the
     * first initialization, before the ordinary floor/sizing arithmetic.
     * Not a supported configuration knob. */
    if (bm_test_cache_cap_override) cap = bm_test_cache_cap_override;
#endif
    if (cap < 16) cap = 16;
    g_bm_cache_slots = bm_next_pow2(cap * 2);
    g_bm_cache = calloc((size_t)g_bm_cache_slots, sizeof(BmCacheEntry));
    if (!g_bm_cache ||
        pathidx_init(&g_bm_cache_ix, g_bm_cache_slots, g_bm_cache_slots,
                     g_bm_cache[0].path, sizeof(BmCacheEntry)) != 0) {
        free(g_bm_cache);
        g_bm_cache = NULL;
        g_bm_cache_slots = 0;
        errno = ENOMEM;
        return -1;
    }
    g_bm_cache_count = 0;
    for (int i = 0; i < g_bm_cache_slots; i++) {
        rwlock_init_writer_preferring(&g_bm_cache[i].rwlock);
        g_bm_cache[i].fd = -1;
    }
#ifdef TEST_BUILD
    if (bm_test_cache_cap_override)
        LOG_WARN(LOG_SUB_BITMAP,
                 "BM_TEST_CACHE_CAP=%d: effective cap=%d hash slots=%d "
                 "eviction threshold=%d",
                 bm_test_cache_cap_override, cap, g_bm_cache_slots,
                 g_bm_cache_slots / 2);
#endif
    return 0;
}

void bm_cache_shutdown(void) {
    pthread_mutex_lock(&g_bm_cache_lock);
    if (g_bm_cache) {
        for (int i = 0; i < g_bm_cache_slots; i++) {
            BmCacheEntry *e = &g_bm_cache[i];
            if (!e->used) continue;
            if (e->map && e->map_size > 0) msync(e->map, e->map_size, MS_SYNC);
            if (e->map) munmap(e->map, e->map_size);
            if (e->fd >= 0) close(e->fd);
            pthread_rwlock_destroy(&e->rwlock);
        }
        pathidx_destroy(&g_bm_cache_ix);
        free(g_bm_cache);
        g_bm_cache = NULL;
        g_bm_cache_slots = 0;
        g_bm_cache_count = 0;
    }
    pthread_mutex_unlock(&g_bm_cache_lock);
}

static uint32_t bm_path_hash(const char *s) {
    uint32_t h = 5381;
    while (*s) h = h * 33u + (unsigned char)*s++;
    return h;
}

static int bm_cache_probe(const char *path, int *out_found) {
    return pathidx_probe(&g_bm_cache_ix, bm_path_hash(path), path, out_found);
}

/* Caller holds g_bm_cache_lock. The entry lock is acquired without holding
   the table mutex, then identity is rechecked after the mutex is restored. */
static int bm_cache_drop_slot(int slot, int wait) {
    BmCacheEntry *e = &g_bm_cache[slot];
    if (!e->used) return 1;
    char expected_path[PATH_MAX];
    snprintf(expected_path, sizeof(expected_path), "%s", e->path);
    pthread_mutex_unlock(&g_bm_cache_lock);
    int lock_rc = bm_entry_lock_call(wait ? BM_TEST_LOCK_DROP_WAIT
                                          : BM_TEST_LOCK_DROP_TRY,
                                     wait ? pthread_rwlock_wrlock
                                          : pthread_rwlock_trywrlock,
                                     &e->rwlock);
    if (lock_rc != 0)
        bm_test_lock_diag(wait ? BM_TEST_LOCK_DROP_WAIT : BM_TEST_LOCK_DROP_TRY,
                          lock_rc, expected_path);
    pthread_mutex_lock(&g_bm_cache_lock);
    if (lock_rc != 0) {
        /* Only a nonblocking EBUSY is ordinary contention. Every other
           pthread result — including a blocking wait's EDEADLK (the calling
           thread holds this entry's write lock) — is a returned acquisition
           error: fail with it instead of looping. */
        if (!wait && lock_rc == EBUSY) return 0;
        errno = lock_rc;
        return -1;
    }
    if (!e->used) {
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(&e->rwlock);
        return 1;
    }
    if (strcmp(e->path, expected_path) != 0) {
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(&e->rwlock);
        return 0;
    }
    int flush_failed = 0, ferr = 0;
#ifdef TEST_BUILD
    {
        int te = atomic_exchange_explicit(&g_bm_test_fail_flush_errno, 0, memory_order_acq_rel);
        if (te) { flush_failed = 1; ferr = te; }
    }
#endif
    if (!flush_failed && e->map && e->map_size > 0 &&
        durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                               e->map, e->map_size) < 0) {
        flush_failed = 1;
        ferr = errno;
    }
    if (flush_failed) {
        bm_fault(expected_path, "dirty bitmap flush failed", ferr);
        /* msync consumed the writeback error, so a later bm_sync of this
           file can report success while dirty pages were lost: record the
           damage durably now (the healer's own evidence write may be far off
           when the object is already in backoff). */
        if (bm_hook_ensure) (void)bm_hook_ensure(expected_path);
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(&e->rwlock);
        errno = ferr;
        return -1;
    }
    /* A failed munmap leaves a live mapping owned by this entry. Preserve the
       complete entry so a later invalidation can safely retry teardown. */
    if (e->map && munmap(e->map, e->map_size) != 0) {
        int saved_errno = errno;
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(&e->rwlock);
        errno = saved_errno;
        return -1;
    }
    e->map = NULL;
    e->map_size = 0;
    int saved_errno = 0;
    if (e->fd >= 0 && close(e->fd) != 0) saved_errno = errno;
    e->fd = -1;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->validated_publish_generation, 0,
                          memory_order_relaxed);
    atomic_store_explicit(&e->used, 0, memory_order_relaxed);
    /* Before any error return below: the entry is gone either way. */
    pathidx_remove(&g_bm_cache_ix, slot);
    e->path[0] = '\0';
    g_bm_cache_count--;
    bm_test_note_entry_unlock();
    pthread_rwlock_unlock(&e->rwlock);
    if (saved_errno) {
        errno = saved_errno;
        return -1;
    }
    return 1;
}

/* Flush and release every cached bitmap before the clean-shutdown stamp. A
   failed flush leaves a durable heal marker (bm_cache_drop_slot) and returns
   -1 so the caller withholds the stamp: bm_cache_shutdown's own msync runs
   after the stamp and cannot report. */
int bm_cache_flush_all(void) {
    if (!g_bm_cache) return 0;
    int bad = 0;
    pthread_mutex_lock(&g_bm_cache_lock);
    for (int i = 0; g_bm_cache && i < g_bm_cache_slots; i++) {
        if (!g_bm_cache[i].used) continue;
        if (bm_cache_drop_slot(i, 1) < 0) bad = 1;
    }
    pthread_mutex_unlock(&g_bm_cache_lock);
    return bad ? -1 : 0;
}

int bm_cache_invalidate_checked(const char *path) {
    if (!g_bm_cache) return 0;
    int rc = 0;
    pthread_mutex_lock(&g_bm_cache_lock);
    int found = 0;
    int slot = bm_cache_probe(path, &found);
    if (found && slot >= 0) {
        /* Structural discard after the path has been unlinked/recreated;
           identity is rechecked after taking the entry wrlock. */
        rc = bm_cache_drop_slot(slot, 1);
    }
    /* Propagate the helper's -1 and exact errno across mutex cleanup. */
    int saved_errno = errno;
    pthread_mutex_unlock(&g_bm_cache_lock);
    errno = saved_errno;
    if (rc < 0) return -1;
#ifdef TEST_BUILD
    if (bm_test_consume_failure(&g_bm_test_fail_invalidate_count)) {
        errno = EIO;
        return -1;
    }
#endif
    return 0;
}

void bm_cache_invalidate(const char *path) {
    (void)bm_cache_invalidate_checked(path);
}

/* Publication contract (replaces the removed global publication gate):
   publication never holds a global lock and never blocks on a live target
   cache entry. A successful rename advances g_bm_publish_generation before
   publication returns. Cache entries record the generation at which their
   open inode was validated; the first acquire after a generation change
   compares the cached fd's (st_dev, st_ino) with the current path. A
   mismatched entry is retired non-blockingly; while it stays busy the
   acquire retries admission under a bounded budget and then fails with
   EBUSY — it never maps the current path uncached. An acquire overlapping
   publication may finish on the old inode, but an acquire beginning after
   publication completes cannot. The only remaining lock order is
   g_bm_cache_lock -> per-entry rwlock (never the reverse). */

/* Non-blocking cache invalidation for `path`: detaches the entry only if
   nobody holds it. Returns 1 when detached, 0 when absent/busy, and -1 on a
   real cleanup error. Never waits on a cache-entry rwlock. */
static int bm_cache_invalidate_nowait(const char *path) {
    if (!g_bm_cache) return 0;
    pthread_mutex_lock(&g_bm_cache_lock);
    int found = 0;
    int slot = bm_cache_probe(path, &found);
    if (found && slot >= 0) {
        int rc = bm_cache_drop_slot(slot, 0);
        /* Propagate the helper's -1 and exact errno across mutex cleanup. */
        int saved_errno = errno;
        pthread_mutex_unlock(&g_bm_cache_lock);
        errno = saved_errno;
        return rc;
    }
    pthread_mutex_unlock(&g_bm_cache_lock);
    return 0;
}

/* ─────────────────── BitmapShard handle ─────────────────── */

struct BitmapShard {
    int      slot;        /* cache slot index, or -1 if uncached fallback */
    int      writer;      /* 1 = held wrlock, 0 = held rdlock; only when slot >= 0 */
    int      fd;
    void    *mmap_ptr;
    size_t   mmap_size;
    char     path[PATH_MAX];
    struct BmHeader hdr;
};

/* ─────────────────────── small helpers ─────────────────────── */

static uint32_t bm_stride_for(uint32_t slots) {
    return (slots + 7u) / 8u;
}

static size_t bm_file_size(const struct BmHeader *h) {
    /* bitmaps_off + n_values * stride */
    return (size_t)h->bitmaps_off + (size_t)h->n_values * (size_t)h->stride;
}

static int bm_hdr_validate(const struct BmHeader *h, size_t map_size, const uint8_t *map);
static uint64_t bm_dict_hash(const uint8_t *map, const struct BmHeader *h);

#ifdef TEST_BUILD
/* Forces the path taken where posix_fallocate is missing or unsupported. */
static _Atomic int g_bm_test_no_falloc;
void bm_test_force_no_falloc(int on) { atomic_store(&g_bm_test_no_falloc, on); }
#endif

static int bm_fill_blocks(int fd, size_t old, size_t total);

/* Grow `fd` to at least `total` bytes and reserve the blocks. The file body is
   later written through a shared mapping (rebuild temporaries, new dictionary
   values, grown tails); a sparse hole there would fault with SIGBUS if the
   disk filled, whereas a reservation fails here with ENOSPC. Where
   posix_fallocate is missing or unsupported, zeros are written over the new
   range only. Sets errno on failure. */
static int bm_reserve_blocks(int fd, size_t total) {
    struct stat st;
    if (fstat(fd, &st) != 0) return -1;
    size_t old = (size_t)st.st_size;
    if (old < total && ftruncate(fd, (off_t)total) != 0) return -1;
    if (bm_fill_blocks(fd, old, total) == 0) return 0;
    /* Do not leave a longer file with holes: a later open would map it and
       assume its blocks exist. */
    int e = errno;
    if (old < total && ftruncate(fd, (off_t)old) != 0)
        LOG_ERROR(LOG_SUB_BTREE, "bitmap reserve: cannot restore size (errno=%d)",
                  errno);
    errno = e;
    return -1;
}

static int bm_fill_blocks(int fd, size_t old, size_t total) {
#ifdef TEST_BUILD
    int te = bm_test_consume_falloc_failure();
    if (te != 0) { errno = te; return -1; }
#endif
#if defined(__APPLE__)
    int fr = EOPNOTSUPP;
#else
    int fr;
#ifdef TEST_BUILD
    if (atomic_load(&g_bm_test_no_falloc)) fr = EOPNOTSUPP;
    else
#endif
    fr = posix_fallocate(fd, 0, (off_t)total);
#endif
    if (fr == 0) return 0;
    if (fr != EOPNOTSUPP && fr != EINVAL) { errno = fr; return -1; }
    static const uint8_t zeros[65536];
    while (old < total) {
        size_t n = total - old < sizeof(zeros) ? total - old : sizeof(zeros);
        ssize_t w = pwrite(fd, zeros, n, (off_t)old);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        old += (size_t)w;
    }
    return 0;
}

/* Atomically replace `bm->path` with `tmp_path`'s contents and switch the
   handle (and its cache entry) to the new inode.

   Everything that can fail happens BEFORE the rename: the temp is opened,
   mapped and validated first, so a failure leaves the live file, the handle
   and the cache entry exactly as they were (the temp is removed). After the
   rename succeeds only infallible work remains (swap and release the old fd
   and mapping): a failure window there would leave the cache entry with a
   closed fd number or an unmapped map. The caller holds the entry's write
   lock, so no reader observes the swap. */
static int bm_publish(BitmapShard *bm, const char *tmp_path) {
    int saved;
    struct stat st;
    struct BmHeader nh;
    uint8_t *nmap = NULL;
    int nfd = -1;
#ifdef TEST_BUILD
    if (bm_test_publish_fails_at(1)) { errno = EMFILE; nfd = -1; }
    else
#endif
    nfd = open(tmp_path, O_RDWR);
    if (nfd < 0) { saved = errno; unlink(tmp_path); errno = saved; return -1; }
    if (fstat(nfd, &st) != 0) {
        saved = errno;
        close(nfd); unlink(tmp_path); errno = saved;
        return -1;
    }
    if (st.st_size < (off_t)sizeof(struct BmHeader)) {
        close(nfd); unlink(tmp_path); errno = EUCLEAN;
        return -1;
    }
    void *m;
#ifdef TEST_BUILD
    if (bm_test_publish_fails_at(2)) { errno = ENOMEM; m = MAP_FAILED; }
    else
#endif
    m = mmap(NULL, (size_t)st.st_size, PROT_READ | PROT_WRITE, MAP_SHARED, nfd, 0);
    if (m == MAP_FAILED) {
        saved = errno;
        close(nfd); unlink(tmp_path); errno = saved;
        return -1;
    }
    nmap = (uint8_t *)m;
    memcpy(&nh, nmap, sizeof(nh));
    if (bm_hdr_validate(&nh, (size_t)st.st_size, nmap) != 0) {
        saved = errno;
        munmap(nmap, (size_t)st.st_size); close(nfd); unlink(tmp_path); errno = saved;
        return -1;
    }
    if (rename(tmp_path, bm->path) != 0) {
        saved = errno;
        munmap(nmap, (size_t)st.st_size); close(nfd); unlink(tmp_path); errno = saved;
        return -1;
    }

    /* Point of no return: the live path is the new inode. Swap, then release. */
    if (bm->mmap_ptr && bm->mmap_size > 0) munmap(bm->mmap_ptr, bm->mmap_size);
    if (bm->fd >= 0) close(bm->fd);
    bm->fd = nfd;
    bm->mmap_ptr = nmap;
    bm->mmap_size = (size_t)st.st_size;
    bm->hdr = nh;
    if (bm->slot >= 0 && g_bm_cache) {
        BmCacheEntry *e = &g_bm_cache[bm->slot];
        e->fd = bm->fd;
        e->map = bm->mmap_ptr;
        e->map_size = bm->mmap_size;
        e->dict_hash = bm_dict_hash(nmap, &nh);
    }
    return 0;
}

/* Advance the publication generation and retire a stale target cache entry
   without ever blocking on it. Runs immediately after the rename (via
   durability_publish_replace), before the parent-directory fsync. */
static void bm_after_rename(const char *target, void *ctx) {
    (void)ctx;
    atomic_fetch_add_explicit(&g_bm_publish_generation, 1,
                              memory_order_acq_rel);
    (void)bm_cache_invalidate_nowait(target);
}

bm_publish_result bm_publish_replace(const char *target, const char *tmp_path) {
    int publish_rc;
    char parent[PATH_MAX];
    if (parent_dir_copy(target, parent, sizeof(parent)) != 0)
        return BM_PUBLISH_PRE_RENAME_FAILED;
    /* The generated temporary is never retained by a caller, so blocking
       invalidation of only the temp path is safe; the live target is
       retired non-blockingly in bm_after_rename. */
    if (bm_cache_invalidate_checked(tmp_path) != 0)
        return BM_PUBLISH_PRE_RENAME_FAILED;
    durability_test_pause(parent, "bm-publish-before-rename");
    publish_rc = durability_publish_replace(target, tmp_path,
                                            bm_after_rename, NULL);
    if (publish_rc < 0) return BM_PUBLISH_PRE_RENAME_FAILED;
    if (publish_rc > 0) return BM_PUBLISH_POST_RENAME_FSYNC_FAILED;
    return BM_PUBLISH_OK;
}

static int bm_mkdir_p(const char *path) {
    char tmp[1024];
    snprintf(tmp, sizeof(tmp), "%s", path);
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST) return -1;
    return 0;
}

void bm_build_path(char *out, size_t outlen,
                   const char *db_root, const char *object,
                   const char *field, int shard_idx) {
    snprintf(out, outlen, "%s/%s/indexes/%s/%03x.bm",
             db_root, object, field, shard_idx);
}

static int bm_dict_walk(const uint8_t *map, uint32_t dict_off, uint32_t bitmaps_off,
                        uint32_t n_values, uint32_t *used);

/* Packed bytes the dictionary really occupies, or -1 (errno EUCLEAN) when the
   walk does not account for exactly n_values entries ending where the header
   says the bitmaps start. A dictionary that fails this must never be extended:
   rebuilding from a short walk would drop the tail values and re-index the
   rest. */
static int bm_dict_used_strict(const BitmapShard *bm, uint32_t *used) {
    if (bm->hdr.flags & BM_FLAG_BOOL_FASTPATH) { *used = 6; return 0; } /* [01 00 00][01 00 01] */
    uint32_t u;
    if (bm_dict_walk((const uint8_t *)bm->mmap_ptr, bm->hdr.dict_off, bm->hdr.bitmaps_off,
                     bm->hdr.n_values, &u) != 0 ||
        (((uint64_t)bm->hdr.dict_off + u + 7u) & ~(uint64_t)7u) != (uint64_t)bm->hdr.bitmaps_off) {
        errno = EUCLEAN;
        return -1;
    }
    *used = u;
    return 0;
}

/* Locate a value in the dictionary. Returns the value index (0..n_values-1)
   or -1 if not found. Linear scan — fine for the low-cardinality enums
   bitmap is designed for; for bool fast-path the caller skips this
   entirely and uses the value byte directly.

   Pointer arithmetic over a packed mmap region, treated as bytes. */
static int bm_dict_lookup(const BitmapShard *bm, const uint8_t *value, size_t vlen) {
    if (bm->hdr.flags & BM_FLAG_BOOL_FASTPATH) {
        if (vlen != 1) return -1;
        if (value[0] == 0x00) return 0;
        if (value[0] == 0x01) return 1;
        return -1;
    }
    const uint8_t *p = (const uint8_t *)bm->mmap_ptr + bm->hdr.dict_off;
    const uint8_t *end = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off;
    for (uint32_t i = 0; i < bm->hdr.n_values; i++) {
        if (p + 2 > end) return -1;
        uint16_t len = (uint16_t)p[0] | ((uint16_t)p[1] << 8);
        if (p + 2 + len > end) return -1;
        if (len == vlen && memcmp(p + 2, value, vlen) == 0) return (int)i;
        p += 2 + len;
    }
    return -1;
}

/* Walk the packed dictionary at `map + dict_off`. Returns 0 and sets
   *used (bytes consumed) when exactly n_values entries fit inside
   [dict_off, bitmaps_off); returns -1 when an entry would overrun. */
static int bm_dict_walk(const uint8_t *map, uint32_t dict_off, uint32_t bitmaps_off,
                        uint32_t n_values, uint32_t *used) {
    const uint8_t *p = map + dict_off;
    const uint8_t *end = map + bitmaps_off;
    uint32_t off = 0, n = 0;
    for (; n < n_values; n++) {
        if (p + off + 2 > end) break;
        uint32_t len = (uint32_t)p[off] | ((uint32_t)p[off + 1] << 8);
        if (p + off + 2 + len > end) break;
        off += 2u + len;
    }
    *used = off;
    return n == n_values ? 0 : -1;
}

/* Single definition of "this header describes a usable file". Everything is
   64-bit arithmetic: bm_stride_for wraps in 32 bits, so the stride is
   recomputed here. With `map` supplied (and a non-BOOL file) the dictionary
   is walked once and must end exactly where the header says the bitmaps
   start (every writer produces bitmaps_off = align8(dict_off + used)), which
   also catches a shortened entry length that happens to finish n_values
   entries early inside the real dictionary. Sets errno = EUCLEAN on failure. */
static int bm_hdr_validate(const struct BmHeader *h, size_t map_size, const uint8_t *map) {
    if (h->magic != BM_MAGIC || h->version != BM_VERSION ||
        (h->flags & ~(uint16_t)BM_FLAG_BOOL_FASTPATH) != 0 ||
        (uint64_t)h->stride != ((uint64_t)h->slots + 7u) / 8u ||
        h->dict_off < sizeof(struct BmHeader) || h->dict_off > h->bitmaps_off ||
        (uint64_t)h->bitmaps_off + (uint64_t)h->n_values * (uint64_t)h->stride
            > (uint64_t)map_size) {
        errno = EUCLEAN;
        return -1;
    }
    if (h->flags & BM_FLAG_BOOL_FASTPATH) {
        if (h->n_values != 2) { errno = EUCLEAN; return -1; }
        return 0;                                /* fixed dictionary, no cap check */
    }
    if (h->max_values != 0 && h->n_values > h->max_values) { errno = EUCLEAN; return -1; }
    if (map) {
        uint32_t used;
        if (bm_dict_walk(map, h->dict_off, h->bitmaps_off, h->n_values, &used) != 0 ||
            (((uint64_t)h->dict_off + used + 7u) & ~(uint64_t)7u) != (uint64_t)h->bitmaps_off) {
            errno = EUCLEAN;
            return -1;
        }
    }
    return 0;
}

/* FNV-1a over the dictionary region and the header fields that locate it.
   Detects in-place damage to a cached mapping, including changes that keep
   the dictionary structurally valid (a value's bytes), which a re-walk would
   not. Bool files have a fixed dictionary and hash to 0. */
static uint64_t bm_dict_hash(const uint8_t *map, const struct BmHeader *h) {
    if (h->flags & BM_FLAG_BOOL_FASTPATH) return 0;
    uint64_t x = 1469598103934665603ull;
    const uint32_t meta[3] = { h->dict_off, h->bitmaps_off, h->n_values };
    const uint8_t *m = (const uint8_t *)meta;
    for (size_t i = 0; i < sizeof meta; i++) { x ^= m[i]; x *= 1099511628211ull; }
    for (uint32_t i = h->dict_off; i < h->bitmaps_off; i++) { x ^= map[i]; x *= 1099511628211ull; }
    return x;
}

/* ─────────────────────── creation ─────────────────────── */

static int bm_write_initial(const char *path, uint32_t slots, int bool_fastpath,
                            uint32_t max_values) {
    char tmp[1024];
    snprintf(tmp, sizeof(tmp), "%s.tmp", path);
    int fd = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;

    struct BmHeader hdr = {0};
    hdr.magic = BM_MAGIC;
    hdr.version = BM_VERSION;
    hdr.flags = bool_fastpath ? BM_FLAG_BOOL_FASTPATH : 0;
    hdr.slots = slots;
    hdr.stride = bm_stride_for(slots);
    hdr.max_values = max_values ? max_values : BM_DEFAULT_MAX_VALUES;

    /* Dict is PACKED — no pre-reserved capacity. Holding leading zero
       bytes would be read by bm_dict_lookup() as `len=0` entries and
       break the scan. When a new dict value lands, the file is
       rewritten with a larger dict; this is rare for bitmap's
       low-cardinality target (bool, small enums). */
    hdr.dict_off = sizeof(struct BmHeader);

    uint32_t dict_size = 0;
    if (bool_fastpath) {
        hdr.n_values = 2;
        dict_size = 6;   /* two 1-byte entries: [01 00 00][01 00 01] */
    }
    /* 8-byte align bitmaps_off so the per-bitmap region starts on a
       word boundary — keeps popcount loops uint64-friendly later. */
    hdr.bitmaps_off = hdr.dict_off + dict_size;
    if (hdr.bitmaps_off & 7u) hdr.bitmaps_off = (hdr.bitmaps_off + 7u) & ~7u;

    /* Compute total size and ftruncate to it. */
    size_t total = bm_file_size(&hdr);
    if (bm_reserve_blocks(fd, total) != 0) {
        int e = errno; close(fd); unlink(tmp); errno = e; return -1;
    }

    /* Write header. */
    if (pwrite(fd, &hdr, sizeof(hdr), 0) != (ssize_t)sizeof(hdr)) {
        close(fd); unlink(tmp); return -1;
    }

    /* Write dictionary for bool — packed, [len][value] per entry. */
    if (bool_fastpath) {
        uint8_t dict_bytes[6] = { 0x01, 0x00,  /* len=1 */ 0x00,
                                  0x01, 0x00,  /* len=1 */ 0x01 };
        if (pwrite(fd, dict_bytes, sizeof(dict_bytes), hdr.dict_off)
                != (ssize_t)sizeof(dict_bytes)) {
            close(fd); unlink(tmp); return -1;
        }
    }

    /* Bitmap area is already zero-filled by ftruncate(). */
    if (shard_fsync(fd) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }
    if (close(fd) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }
    if (rename(tmp, path) != 0) { unlink(tmp); return -1; }
    return 0;
}

/* Open and mmap the on-disk file. Used by both the cached and uncached
   paths. Reads the header into *out_hdr. Returns 0/fd on success; -1 with
   errno: the real syscall errno for open/fstat/mmap failures (preserved
   across close/munmap), or deterministic EUCLEAN for a header that does not
   describe the file (short file, bad magic, stride/body bounds). */
static int bm_file_open_mmap(const char *path,
                             int *out_fd, uint8_t **out_map, size_t *out_size,
                             struct BmHeader *out_hdr) {
    int fd = open(path, O_RDWR);
    if (fd < 0) return -1;
    int saved;
    struct stat st;
    if (fstat(fd, &st) != 0) {
        saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    if (st.st_size < (off_t)sizeof(struct BmHeader)) {
        close(fd);
        bm_fault(path, "short bitmap file", EUCLEAN);
        errno = EUCLEAN;
        return -1;
    }
    uint8_t *map = mmap(NULL, st.st_size, PROT_READ | PROT_WRITE,
                        MAP_SHARED, fd, 0);
    if (map == MAP_FAILED) {
        saved = errno;
        close(fd);
        errno = saved;
        return -1;
    }
    memcpy(out_hdr, map, sizeof(struct BmHeader));
    /* A header that describes more bytes than the file has (a torn in-place
       rewrite after power loss), an unknown version/flag, or a dictionary
       that does not fill its region must not be mapped: every accessor
       trusts them. */
    if (bm_hdr_validate(out_hdr, (size_t)st.st_size, map) != 0) {
        munmap(map, st.st_size); close(fd);
        bm_fault(path, "bitmap header or dictionary rejected", EUCLEAN);
        errno = EUCLEAN;
        return -1;
    }
    *out_fd = fd;
    *out_map = map;
    *out_size = (size_t)st.st_size;
    return 0;
}

/* Bounded admission retrying: an initial attempt plus this many retries,
 * 2 ms apart, shared by stale-entry retirement and cache-saturation paths.
 * Bounds admission churn only — ordinary blocking lock waits stay unbounded. */
#define BM_OPEN_ADMISSION_RETRIES 4

static void bm_admission_backoff(void) {
    struct timespec ts = { 0, 2 * 1000 * 1000L };
    nanosleep(&ts, NULL);
}

static int bm_stat(const char *path, struct stat *st) {
#ifdef TEST_BUILD
    int e = atomic_exchange_explicit(&g_bm_test_fail_stat_errno, 0,
                                     memory_order_acq_rel);
    if (e) { errno = e; return -1; }
#endif
    return stat(path, st);
}

/* Own fd and mapping, no cache slot and no lock. */
static BitmapShard *bm_open_uncached(const char *path, int writer) {
    BitmapShard *bm = calloc(1, sizeof(*bm));
    if (!bm) return NULL;
    bm->slot = -1;
    bm->writer = writer;
    snprintf(bm->path, sizeof(bm->path), "%s", path);
    if (bm_file_open_mmap(path, &bm->fd, (uint8_t **)&bm->mmap_ptr,
                          &bm->mmap_size, &bm->hdr) != 0) {
        int saved = errno;
        free(bm);
        errno = saved;
        return NULL;
    }
    if (bm->hdr.max_values == 0) {
        bm->hdr.max_values = BM_DEFAULT_MAX_VALUES;
        memcpy(bm->mmap_ptr, &bm->hdr, sizeof(struct BmHeader));
    }
    return bm;
}

static BitmapShard *bm_open_impl(const char *path, uint32_t slots, int create,
                                 int bool_fastpath, uint32_t max_values,
                                 int writer) {
    if (bm_hook_blocked && bm_hook_blocked(path)) {
        errno = EUCLEAN;
        return NULL;
    }
    if (writer && !g_bm_cache) {
        errno = ENODEV;
        return NULL;
    }

    /* Ensure parent dir + the on-disk file exists if creation was asked. */
    char dir[1024];
    snprintf(dir, sizeof(dir), "%s", path);
    char *slash = strrchr(dir, '/');
    if (slash) { *slash = '\0'; if (bm_mkdir_p(dir) != 0) return NULL; }
    {
        struct stat st;
        if (bm_stat(path, &st) != 0) {
            /* Only a missing file may be created over: any other failure
               says nothing about whether a live bitmap is there. */
            if (errno != ENOENT || !create) return NULL;
            bm_cache_invalidate(path); /* evict stale entry if file was unlinked+recreated */
            if (bm_write_initial(path, slots, bool_fastpath, max_values) != 0)
                return NULL;
        }
    }

    /* Uncached fallback: cache not initialised (test fixtures). */
    if (!g_bm_cache) return bm_open_uncached(path, writer);

    /* Cached path — mirror bt_acquire's verify-and-retry pattern. With an
       initialized cache every returned handle is cache-backed: stale
       retirements and cache-saturation retry admission under a shared
       bounded budget instead of returning uncached mappings that an
       in-place rebuild could remap. */
    int admission_retries = 0;
retry_bm_acquire:;
    int retries = 0;
    int found = 0;
    int slot = -1;
    pthread_mutex_lock(&g_bm_cache_lock);
    while (1) {
        slot = bm_cache_probe(path, &found);
        if (!found) break;

        g_bm_cache[slot].last_access =
            __atomic_add_fetch(&g_bm_cache_clock, 1, __ATOMIC_RELAXED);
        pthread_rwlock_t *lock = &g_bm_cache[slot].rwlock;
        pthread_mutex_unlock(&g_bm_cache_lock);

        int hit_rc = bm_entry_lock_call(writer ? BM_TEST_LOCK_HIT_WR
                                               : BM_TEST_LOCK_HIT_RD,
                                        writer ? pthread_rwlock_wrlock
                                               : pthread_rwlock_rdlock,
                                        lock);
        if (hit_rc != 0) {
            /* Returned acquisition error: no entry access, no unlock, no
               handle. The table mutex was already released above. */
            bm_test_lock_diag(writer ? BM_TEST_LOCK_HIT_WR
                                     : BM_TEST_LOCK_HIT_RD,
                              hit_rc, path);
            errno = hit_rc;
            return NULL;
        }

        BmCacheEntry *e = &g_bm_cache[slot];
        if (e->used && strcmp(e->path, path) == 0) {
            /* Confirmed hit. A publication may have completed since this
               entry's inode was validated; serve the entry only if its
               inode still matches the current path. */
            uint64_t current_generation = atomic_load_explicit(
                &g_bm_publish_generation, memory_order_acquire);
            uint64_t validated_generation = atomic_load_explicit(
                &e->validated_publish_generation, memory_order_acquire);
            if (validated_generation != current_generation) {
                if (!durability_same_open_inode(e->fd, path)) {
                    /* Stale target: retire it non-blockingly and restart
                       cached acquisition under the shared admission budget.
                       A retirement error fails the open with its exact
                       errno; a busy or already-gone entry consumes a retry.
                       The new inode is never mapped directly. */
                    bm_test_note_entry_unlock();
                    pthread_rwlock_unlock(lock);
                    int inv_rc = bm_cache_invalidate_nowait(path);
                    if (inv_rc < 0)
                        return NULL;
                    if (++admission_retries > BM_OPEN_ADMISSION_RETRIES) {
                        errno = EBUSY;
                        return NULL;
                    }
                    bm_admission_backoff();
                    goto retry_bm_acquire;
                }
                atomic_store_explicit(&e->validated_publish_generation,
                                      current_generation, memory_order_release);
            }
            /* Hand the rwlock + cached map to caller. bm_close() is the
               matched unlock. The verify-retry loop above already
               eliminates the evict-during-rwlock-wait window (used +
               path re-checked under rwlock), so slot stability here is
               guaranteed by the rwlock hold, mirroring bt_acquire_impl
               (see btree.c:838-851).
               coverity[missing_unlock] rwlock handoff to caller is intentional
               coverity[atomicity] slot stability guaranteed by rwlock + verify */
            /* A cached mapping can be damaged in place after it was validated
               at install: re-check the header (O(1)) before any accessor
               trusts it, and before the writer-only max_values rewrite below. */
            {
                struct BmHeader hh;
                memcpy(&hh, e->map, sizeof(hh));
                if (bm_hdr_validate(&hh, e->map_size, NULL) != 0 ||
                    bm_dict_hash(e->map, &hh) != e->dict_hash) {
                    int sv = EUCLEAN;
                    bm_test_note_entry_unlock();
                    pthread_rwlock_unlock(lock);
                    bm_fault(path, "cached bitmap header or dictionary mismatch", EUCLEAN);
                    errno = sv;
                    return NULL;
                }
            }
            BitmapShard *bm = calloc(1, sizeof(*bm));
            if (!bm) { bm_test_note_entry_unlock(); pthread_rwlock_unlock(lock); return NULL; }
            bm->slot = slot;
            bm->writer = writer;
            bm->fd = e->fd;
            bm->mmap_ptr = e->map;
            bm->mmap_size = e->map_size;
            snprintf(bm->path, sizeof(bm->path), "%s", path);
#ifdef TEST_BUILD
            if (writer) bm_lock_order_trace(bm->path, '+');
#endif
            memcpy(&bm->hdr, e->map, sizeof(struct BmHeader));
            if (bm->hdr.max_values == 0 && writer) {
                bm->hdr.max_values = BM_DEFAULT_MAX_VALUES;
                memcpy(bm->mmap_ptr, &bm->hdr, sizeof(struct BmHeader));
            }
            return bm;
        }

        /* Slot was evicted+reused while we were blocked on the rwlock. */
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(lock);
        if (++retries >= 4) {
            slot = -1; found = 0;
            pthread_mutex_lock(&g_bm_cache_lock);
            break;
        }
        pthread_mutex_lock(&g_bm_cache_lock);
    }

    /* Cache-miss path: load from disk + install into the slot. Capture the
       publication generation immediately before opening the pathname — not
       at cache-install time: a reader can open the old inode, lose the race
       to rename, and install only afterwards. Loading the generation at
       install would falsely bless that old inode as current. */
    int fd; uint8_t *map; size_t sz; struct BmHeader hdr;
    uint64_t opened_generation = atomic_load_explicit(
        &g_bm_publish_generation, memory_order_acquire);
    if (bm_file_open_mmap(path, &fd, &map, &sz, &hdr) != 0) {
        pthread_mutex_unlock(&g_bm_cache_lock);
        return NULL;
    }

    if (slot < 0 || g_bm_cache_count >= g_bm_cache_slots / 2) {
        slot = -1;
        int evicted = 0;
        int first_error = 0;
        int wait_candidate = -1;
        uint64_t floor_ts = 0;
        for (int attempt = 0; attempt < g_bm_cache_slots; attempt++) {
            int lru = -1;
            uint64_t oldest = UINT64_MAX;
            for (int i = 0; i < g_bm_cache_slots; i++) {
                if (g_bm_cache[i].used &&
                    g_bm_cache[i].last_access >= floor_ts &&
                    g_bm_cache[i].last_access < oldest) {
                    oldest = g_bm_cache[i].last_access;
                    lru = i;
                }
            }
            if (lru < 0) break;
            int drop_rc = bm_cache_drop_slot(lru, 0);
            if (drop_rc > 0) {
                evicted = 1;
                break;
            }
            if (drop_rc < 0 && first_error == 0) first_error = errno;
            if (drop_rc == 0 && wait_candidate < 0) wait_candidate = lru;
            floor_ts = oldest + 1;
        }
        if (!evicted && writer && wait_candidate >= 0) {
            int drop_rc = bm_cache_drop_slot(wait_candidate, 1);
            if (drop_rc > 0) {
                evicted = 1;
            } else if (drop_rc < 0) {
                /* A selected blocking-wait failure overrides any earlier try
                   error and is returned promptly — never retried. */
                first_error = errno;
            }
            /* drop_rc == 0 (identity changed under the lock): retain any
               earlier try error; only when no error exists does the changed
               identity retry. */
        }
        if (!evicted && first_error != 0) {
            /* Readers and writers alike: a returned acquisition error with
               no successful eviction fails the open with that exact error
               (the selected writer wait's error took precedence above). */
            int saved_error = first_error;
            pthread_mutex_unlock(&g_bm_cache_lock);
            munmap(map, sz);
            close(fd);
            errno = saved_error;
            return NULL;
        }
        if (evicted) {
            /* Eviction unlocked the table: another thread may have installed
               this path meanwhile. */
            int refound = 0;
            slot = bm_cache_probe(path, &refound);
            if (refound) {
                pthread_mutex_unlock(&g_bm_cache_lock);
                munmap(map, sz);
                close(fd);
                if (++admission_retries > BM_OPEN_ADMISSION_RETRIES) {
                    errno = EBUSY;
                    return NULL;
                }
                bm_admission_backoff();
                goto retry_bm_acquire;
            }
        }
    }

    if (slot < 0) {
        /* Saturated with no error: dispose the private mapping and retry
           admission under the shared budget; never fall back to an uncached
           handle. */
        pthread_mutex_unlock(&g_bm_cache_lock);
        munmap(map, sz);
        close(fd);
        if (++admission_retries > BM_OPEN_ADMISSION_RETRIES) {
            errno = EBUSY;
            return NULL;
        }
        bm_admission_backoff();
        goto retry_bm_acquire;
    }

    BitmapShard *bm = calloc(1, sizeof(*bm));
    if (!bm) { munmap(map, sz); close(fd); pthread_mutex_unlock(&g_bm_cache_lock); return NULL; }

    BmCacheEntry *e = &g_bm_cache[slot];
    strncpy(e->path, path, PATH_MAX - 1);
    e->path[PATH_MAX - 1] = '\0';
    e->fd = fd;
    e->map = map;
    e->map_size = sz;
    e->dict_hash = bm_dict_hash(map, &hdr);
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->validated_publish_generation,
                          opened_generation, memory_order_release);
    atomic_store_explicit(&e->used, 1, memory_order_relaxed);
    pathidx_insert(&g_bm_cache_ix, bm_path_hash(path), slot);
    e->last_access = __atomic_add_fetch(&g_bm_cache_clock, 1, __ATOMIC_RELAXED);
    g_bm_cache_count++;
    pthread_rwlock_t *lock = &e->rwlock;
    pthread_mutex_unlock(&g_bm_cache_lock);

    /* Take the per-entry rwlock AFTER releasing the table mutex — same
       M0-then-M1 ordering as the cache-hit path above, so a per-entry
       rwlock never nests inside g_bm_cache_lock. A caller can park a rwlock
       across a long-lived handle and separately need g_bm_cache_lock for an
       unrelated slot; nesting the other way risks a lock-order inversion
       against that. Verify-and-retry exactly like the hit path handles the
       resulting window where a concurrent evictor can steal this slot
       before we lock it. */
    int fill_rc = bm_entry_lock_call(writer ? BM_TEST_LOCK_FILL_WR
                                            : BM_TEST_LOCK_FILL_RD,
                                     writer ? pthread_rwlock_wrlock
                                            : pthread_rwlock_rdlock,
                                     lock);
    if (fill_rc != 0) {
        /* Returned acquisition error: free only the prospective handle. The
           fd/map installed before the acquisition belong to the cache (or to
           an intervening evictor) — never closed, unmapped or unlocked here. */
        bm_test_lock_diag(writer ? BM_TEST_LOCK_FILL_WR : BM_TEST_LOCK_FILL_RD,
                          fill_rc, path);
        free(bm);
        errno = fill_rc;
        return NULL;
    }
    if (!e->used || strcmp(e->path, path) != 0) {
        /* Stolen by a concurrent evictor; they now own disposing our
           fd/map (the installed resources stay cache-owned). Retry under
           the shared admission budget. */
        bm_test_note_entry_unlock();
        pthread_rwlock_unlock(lock);
        free(bm);
        if (++admission_retries > BM_OPEN_ADMISSION_RETRIES) {
            errno = EBUSY;
            return NULL;
        }
        bm_admission_backoff();
        goto retry_bm_acquire;
    }

    bm->slot = slot;
    bm->writer = writer;
    bm->fd = fd;
    bm->mmap_ptr = map;
    bm->mmap_size = sz;
    bm->hdr = hdr;
    snprintf(bm->path, sizeof(bm->path), "%s", path);
#ifdef TEST_BUILD
    if (writer) bm_lock_order_trace(bm->path, '+');
#endif
    if (bm->hdr.max_values == 0 && writer) {
        bm->hdr.max_values = BM_DEFAULT_MAX_VALUES;
        memcpy(bm->mmap_ptr, &bm->hdr, sizeof(struct BmHeader));
    }
    /* Hand the rwlock + freshly-opened map to caller. bm_close() is the
       matched unlock, mirroring bt_acquire_impl's cache-miss-fill return
       (see btree.c:1056-1058).
       coverity[missing_unlock] rwlock handoff to caller is intentional
       coverity[atomicity] slot stability guaranteed by rwlock + verify */
    return bm;
}

BitmapShard *bm_open(const char *path, uint32_t slots, int create,
                     int bool_fastpath, uint32_t max_values, int writer) {
    /* Public/private acquire name — direct call into the implementation.
       The removed global publication gate used to wrap this; cache
       visibility is now enforced by the publication generation + inode
       validation described above bm_open_impl. */
    return bm_open_impl(path, slots, create, bool_fastpath, max_values, writer);
}

BitmapShard *bm_open_private(const char *path, uint32_t slots,
                             int bool_fastpath, uint32_t max_values) {
    char dir[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s", path);
    char *slash = strrchr(dir, '/');
    if (slash) { *slash = '\0'; if (bm_mkdir_p(dir) != 0) return NULL; }
    if (bm_write_initial(path, slots, bool_fastpath, max_values) != 0)
        return NULL;
    BitmapShard *bm = bm_open_uncached(path, 1 /* writer */);
    if (!bm) {
        int saved = errno;
        unlink(path);
        errno = saved;
    }
    return bm;
}

uint32_t bm_max_values(const BitmapShard *bm) {
    return bm ? bm->hdr.max_values : 0;
}

#ifdef TEST_BUILD
#include <stdatomic.h>
static _Atomic int g_test_bm_sync_count;
void bm_test_sync_reset(void) { atomic_store(&g_test_bm_sync_count, 0); }
int  bm_test_sync_count(void) { return atomic_load(&g_test_bm_sync_count); }
#endif

int bm_sync(BitmapShard *bm) {
    if (!bm || !bm->writer || bm->fd < 0) { errno = EINVAL; return -1; }
#ifdef TEST_BUILD
    atomic_fetch_add(&g_test_bm_sync_count, 1);
    int inj = bm_test_consume_sync_failure();
    if (inj) {
        errno = inj;
        bm_fault(bm->path, "bitmap fdatasync failed", inj);
        if (bm_hook_ensure) (void)bm_hook_ensure(bm->path);
        errno = inj;
        return -1;
    }
#endif
    int rc = 0;
#ifndef __linux__
    /* An uncached mapping has no later cache flush to msync it. */
    if (bm->slot < 0) rc = msync(bm->mmap_ptr, bm->mmap_size, MS_SYNC);
#endif
    if (rc == 0) rc = shard_fdatasync(bm->fd);
    if (rc != 0) {
        int serr = errno;
        bm_fault(bm->path, "bitmap fdatasync failed", serr);
        if (bm_hook_ensure) (void)bm_hook_ensure(bm->path);
        errno = serr;
    }
    return rc;
}

int bm_close_checked(BitmapShard *bm) {
    if (!bm) return 0;
    int saved_errno = 0;
    if (bm->slot >= 0 && g_bm_cache) {
        /* Cached: release the rwlock — the cache keeps the mmap + fd
           alive across releases (LRU evicts later under memory pressure). */
        if (bm->writer) {
            BmCacheEntry *e = &g_bm_cache[bm->slot];
            durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        }
#ifdef TEST_BUILD
        if (bm->writer) bm_lock_order_trace(bm->path, '-');
#endif
        bm_test_note_entry_unlock();
        int rc = pthread_rwlock_unlock(&g_bm_cache[bm->slot].rwlock);
        if (rc != 0) saved_errno = rc;
    } else {
        /* Uncached fallback: tear the mapping down per call. */
        if (bm->mmap_ptr && bm->mmap_size > 0 &&
            munmap(bm->mmap_ptr, bm->mmap_size) != 0)
            saved_errno = errno;
        if (bm->fd >= 0 && close(bm->fd) != 0 && !saved_errno)
            saved_errno = errno;
    }
    free(bm);
    if (saved_errno) {
        errno = saved_errno;
        return -1;
    }
#ifdef TEST_BUILD
    if (bm_test_consume_failure(&g_bm_test_fail_close_count)) {
        errno = EIO;
        return -1;
    }
#endif
    return 0;
}

void bm_close(BitmapShard *bm) {
    (void)bm_close_checked(bm);
}

/* ─────────────────────── set / clear / test ─────────────────────── */

int bm_dict_would_exceed_cap(BitmapShard *bm, const uint8_t *value, size_t vlen) {
    if (!bm) { errno = EINVAL; return -1; }
    if (vlen > 0xffff) return -1;
    if (bm_dict_lookup(bm, value, vlen) >= 0) return 0; /* already present */
    return (bm->hdr.n_values >= bm->hdr.max_values) ? 1 : 0;
}

int bm_dict_contains(BitmapShard *bm, const uint8_t *value, size_t vlen) {
    if (!bm) return 0;
    return bm_dict_lookup(bm, value, vlen) >= 0;
}

/* Add a new value to the dictionary by rewriting the file. Returns the
   new value index, or -1 on failure (including the BM_MAX_VALUES cap).

   The dict is PACKED (no internal padding) so the lookup walker stays
   correct. Any 8-byte alignment for bitmaps_off lives AFTER the packed
   dict's last entry, outside the scan region. */
static int bm_dict_add(BitmapShard *bm, const uint8_t *value, size_t vlen) {
    const uint8_t *old = (const uint8_t *)bm->mmap_ptr;
    uint32_t old_n = bm->hdr.n_values;

    /* Enforce the per-file cardinality contract. Past `max_values`,
       bitmap isn't the right index for this dataset — btree is, or the
       operator can declare a higher cap at create-object via
       `field:bitmap(N)`. The wire layer translates this -1 into an
       actionable error pointing them at the override. */
    if (old_n >= bm->hdr.max_values) return -1;
    /* Defense-in-depth: the dict's uint16 length-prefix format can't
       represent a value longer than 65535 bytes. Today every real caller
       already stays under this via varchar's own 65535-byte on-disk
       ceiling, but don't rely on that coincidence holding for future
       field types (CID 1696430). */
    if (vlen > 0xffff) return -1;

    /* Actual packed bytes — NOT bitmaps_off - dict_off, which would
       include alignment padding. */
    uint32_t old_dict_used;
    if (bm_dict_used_strict(bm, &old_dict_used) != 0) {
        bm_fault(bm->path, "bitmap dictionary rejected", EUCLEAN);
        return -1;
    }
    uint32_t new_dict_used = old_dict_used + 2u + (uint32_t)vlen;

    /* New bitmaps_off: right after the new dict, 8-byte aligned. */
    uint32_t new_bitmaps_off = bm->hdr.dict_off + new_dict_used;
    if (new_bitmaps_off & 7u) new_bitmaps_off = (new_bitmaps_off + 7u) & ~7u;

    struct BmHeader nhdr = bm->hdr;
    nhdr.n_values = old_n + 1;
    nhdr.bitmaps_off = new_bitmaps_off;
    size_t total = bm_file_size(&nhdr);

    char tmp[1024];
    snprintf(tmp, sizeof(tmp), "%s.tmp", bm->path);
    int fd = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    if (bm_reserve_blocks(fd, total) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }

    /* Write header. */
    if (pwrite(fd, &nhdr, sizeof(nhdr), 0) != (ssize_t)sizeof(nhdr)) {
        close(fd); unlink(tmp); return -1;
    }
    /* Copy old PACKED dict (skip any alignment padding from the old file). */
    if (old_dict_used > 0) {
        if (pwrite(fd, old + bm->hdr.dict_off, old_dict_used, nhdr.dict_off)
                != (ssize_t)old_dict_used) {
            close(fd); unlink(tmp); return -1;
        }
    }
    /* Append the new entry right after the packed dict. */
    uint8_t lenbuf[2] = { (uint8_t)(vlen & 0xff), (uint8_t)((vlen >> 8) & 0xff) };
    off_t new_entry_off = (off_t)nhdr.dict_off + (off_t)old_dict_used;
    if (pwrite(fd, lenbuf, 2, new_entry_off) != 2 ||
        pwrite(fd, value, vlen, new_entry_off + 2) != (ssize_t)vlen) {
        close(fd); unlink(tmp); return -1;
    }
    /* Copy old bitmaps to new bitmaps_off (stride unchanged). */
    if (old_n > 0) {
        size_t old_bytes = (size_t)old_n * (size_t)bm->hdr.stride;
        if (pwrite(fd, old + bm->hdr.bitmaps_off, old_bytes, nhdr.bitmaps_off)
                != (ssize_t)old_bytes) {
            close(fd); unlink(tmp); return -1;
        }
    }
    /* The new value's bitmap occupies the LAST stride bytes; ftruncate
       already zero-filled it. */
    if (shard_fsync(fd) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }
    if (close(fd) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }

    if (bm_publish(bm, tmp) != 0) return -1;
    return (int)old_n; /* the new value's index */
}

/* Pointer to the start of value-i's bitmap inside the mmap. */
static uint8_t *bm_bitmap_ptr(BitmapShard *bm, int vidx) {
    return (uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
           (size_t)vidx * (size_t)bm->hdr.stride;
}

int bm_set(BitmapShard *bm, const uint8_t *value, size_t vlen, uint32_t slot) {
    if (!bm || slot >= bm->hdr.slots) return -1;

    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) {
        /* New value — grow dict (file rewrite). Bool fastpath rejects
           unknown values; the wire layer should have prevented this. */
        if (bm->hdr.flags & BM_FLAG_BOOL_FASTPATH) return -1;
        vidx = bm_dict_add(bm, value, vlen);
        if (vidx < 0) return -1;
    }

    uint8_t *bmap = bm_bitmap_ptr(bm, vidx);
    bmap[slot >> 3] |= (uint8_t)(1u << (slot & 7u));
    return 0;
}

int bm_clear(BitmapShard *bm, const uint8_t *value, size_t vlen, uint32_t slot) {
    if (!bm || slot >= bm->hdr.slots) return -1;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return 0; /* nothing to clear */
    uint8_t *bmap = bm_bitmap_ptr(bm, vidx);
    bmap[slot >> 3] &= (uint8_t)~(1u << (slot & 7u));
    return 0;
}

/* Commit-path bit stores. Same result as bm_set/bm_clear, but the changed byte
   is written with pwrite instead of a store through the shared mapping: a store
   into a page a sync just wrote back takes a write-protect fault that waits on
   the filesystem journal, which dominates a single-write commit (see
   docs/plans/2026-12-20-bitmap-pwrite-design.md). Readers hold the entry's
   read lock, the writer holds its write lock, and the page cache is coherent
   with the mapping, so a reader never sees a torn or stale byte. Only handles
   that hold a cached writer lock use pwrite; anything else (rebuilds, uncached
   fallback) keeps the mapping store, where per-bit syscalls would cost more.
   A failed pwrite returns -1 so the caller fails the window like a failed
   sync. */
static int bm_commit_store(BitmapShard *bm, int vidx, uint32_t slot, int set) {
    uint8_t *bmap = bm_bitmap_ptr(bm, vidx);
    size_t bi = slot >> 3;
    uint8_t bit = (uint8_t)(1u << (slot & 7u));
    uint8_t cur = bmap[bi];
    uint8_t nv = set ? (uint8_t)(cur | bit) : (uint8_t)(cur & (uint8_t)~bit);
    if (nv == cur) return 0;
    if (!(bm->writer && bm->slot >= 0 && bm->fd >= 0)) { bmap[bi] = nv; return 0; }
    off_t off = (off_t)bm->hdr.bitmaps_off + (off_t)vidx * (off_t)bm->hdr.stride + (off_t)bi;
    for (;;) {
        ssize_t w = pwrite(bm->fd, &nv, 1, off);
        if (w == 1) return 0;
        if (w < 0 && errno == EINTR) continue;
        if (w == 0) errno = EIO;
        return -1;
    }
}

int bm_set_commit(BitmapShard *bm, const uint8_t *value, size_t vlen, uint32_t slot) {
    if (!bm || slot >= bm->hdr.slots) return -1;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) {
        if (bm->hdr.flags & BM_FLAG_BOOL_FASTPATH) return -1;
        vidx = bm_dict_add(bm, value, vlen);
        if (vidx < 0) return -1;
    }
    return bm_commit_store(bm, vidx, slot, 1);
}

int bm_clear_commit(BitmapShard *bm, const uint8_t *value, size_t vlen, uint32_t slot) {
    if (!bm || slot >= bm->hdr.slots) return -1;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return 0;
    return bm_commit_store(bm, vidx, slot, 0);
}

int bm_test(const BitmapShard *bm, const uint8_t *value, size_t vlen, uint32_t slot) {
    if (!bm || slot >= bm->hdr.slots) return 0;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return 0;
    const uint8_t *bmap = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
                          (size_t)vidx * (size_t)bm->hdr.stride;
    return (bmap[slot >> 3] >> (slot & 7u)) & 1u;
}

/* ─────────────────────── walk + count ─────────────────────── */

uint32_t bm_walk(const BitmapShard *bm, const uint8_t *value, size_t vlen,
                 int (*cb)(uint32_t slot, void *ctx), void *ctx) {
    if (!bm || !cb) return 0;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return 0;
    const uint8_t *bmap = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
                          (size_t)vidx * (size_t)bm->hdr.stride;
    uint32_t n = 0;   /* a 2^31-slot shard at 100% overflows a signed int */
    for (uint32_t byte_idx = 0; byte_idx < bm->hdr.stride; byte_idx++) {
        uint8_t b = bmap[byte_idx];
        while (b) {
            int bit = __builtin_ctz(b);
            uint32_t slot = byte_idx * 8u + (uint32_t)bit;
            if (slot >= bm->hdr.slots) return n;
            if (cb(slot, ctx) != 0) return n + 1;
            n++;
            b &= b - 1; /* clear lowest set bit */
        }
    }
    return n;
}

uint32_t bm_count(const BitmapShard *bm, const uint8_t *value, size_t vlen) {
    if (!bm) return 0;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return 0;
    const uint8_t *bmap = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
                          (size_t)vidx * (size_t)bm->hdr.stride;
    uint32_t total = 0;
    for (uint32_t i = 0; i < bm->hdr.stride; i++) {
        uint8_t b = bmap[i];
        /* Bits at and above `slots` are padding (bm_walk ignores them too). */
        if (i + 1 == bm->hdr.stride && (bm->hdr.slots & 7u))
            b &= (uint8_t)((1u << (bm->hdr.slots & 7u)) - 1u);
        total += (uint32_t)__builtin_popcount(b);
    }
    return total;
}

uint32_t bm_and_popcount(const uint8_t *const *maps, const uint32_t *slots, int n,
                         uint32_t stride) {
    if (!maps || !slots || n <= 0 || stride == 0) return 0;
    uint32_t min_slots = slots[0];
    for (int i = 1; i < n; i++)
        if (slots[i] < min_slots) min_slots = slots[i];
    /* Byte-level AND + popcount. Byte-level rather than uint64_t for
       unaligned-safety: stride is rarely a multiple of 8, so bitmaps with a
       non-zero value index start at unaligned offsets. */
    uint32_t total = 0;
    for (uint32_t b = 0; b < stride; b++) {
        uint8_t and_byte = 0xFF;
        for (int i = 0; i < n; i++) and_byte &= maps[i][b];
        /* `stride` is the minimum stride, so the last byte holds the tail of
           the SHORTEST leaf: anything at or above min_slots is padding. */
        if (b + 1 == stride && (min_slots & 7u))
            and_byte &= (uint8_t)((1u << (min_slots & 7u)) - 1u);
        total += (uint32_t)__builtin_popcount(and_byte);
    }
    return total;
}

/* Return pointer to the bit-array for `value`, or NULL if not found.
   Sets *out_stride to the bitmap stride.  Used by word-level AND
   intersect popcount so callers outside bitmap.c don't need to reach
   into the opaque BitmapShard or call the static bm_dict_lookup. */
const uint8_t *bm_get_value_bitmap(BitmapShard *bm, const uint8_t *value,
                                    size_t vlen, uint32_t *out_stride) {
    if (!bm || !value || !out_stride) return NULL;
    int vidx = bm_dict_lookup(bm, value, vlen);
    if (vidx < 0) return NULL;
    *out_stride = bm->hdr.stride;
    return (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
           (size_t)vidx * (size_t)bm->hdr.stride;
}

/* Iterate every (value, vlen) pair in the dictionary. Walks the on-disk
   layout described at the top of this file; respects the bool fast-path
   which doesn't have an explicit dict region. Used by the planner's
   generic dict-scan dispatch — for ops without a direct popcount path
   (range / LIKE / CONTAINS / REGEX / len_*) we evaluate the criterion
   against each decoded dict value and union the matching value-bitmaps,
   so the operator still routes through the index instead of falling
   back to a full data-shard scan. */
int bm_iter_values(const BitmapShard *bm,
                   int (*cb)(const uint8_t *value, size_t vlen, void *ctx),
                   void *ctx) {
    if (!bm || !cb) return 0;
    if (bm->hdr.flags & BM_FLAG_BOOL_FASTPATH) {
        /* Hardcoded bool dict: 0x00, 0x01. */
        uint8_t v0 = 0x00, v1 = 0x01;
        if (cb(&v0, 1, ctx) != 0) return 1;
        if (cb(&v1, 1, ctx) != 0) return 2;
        return 2;
    }
    const uint8_t *p = (const uint8_t *)bm->mmap_ptr + bm->hdr.dict_off;
    const uint8_t *end = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off;
    int n = 0;
    for (uint32_t i = 0; i < bm->hdr.n_values; i++) {
        if (p + 2 > end) break;
        uint16_t len = (uint16_t)p[0] | ((uint16_t)p[1] << 8);
        if (p + 2 + len > end) break;
        n++;
        if (cb(p + 2, len, ctx) != 0) return n;
        p += 2 + len;
    }
    return n;
}

/* ─────────────────────── grow ─────────────────────── */

int bm_grow(BitmapShard *bm, uint32_t new_slots) {
    if (!bm || new_slots <= bm->hdr.slots) return 0;

    uint32_t new_stride = bm_stride_for(new_slots);
    if (new_stride == bm->hdr.stride) {
        /* Same stride byte count (slot count grew but not over a byte
           boundary). Just update the slots field in the header. */
        bm->hdr.slots = new_slots;
        memcpy(bm->mmap_ptr, &bm->hdr, sizeof(struct BmHeader));
        return 0;
    }

    /* Rewrite the file with extended bitmaps. Each bitmap is copied as-is
       into the leading bytes of its expanded slot, then padded with
       zeros (ftruncate semantics). */
    struct BmHeader nhdr = bm->hdr;
    nhdr.slots = new_slots;
    nhdr.stride = new_stride;
    size_t total = bm_file_size(&nhdr);

    char tmp[1024];
    snprintf(tmp, sizeof(tmp), "%s.tmp", bm->path);
    int fd = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    if (bm_reserve_blocks(fd, total) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }

    /* Header + dict pass through unchanged. */
    if (pwrite(fd, &nhdr, sizeof(nhdr), 0) != (ssize_t)sizeof(nhdr)) {
        close(fd); unlink(tmp); return -1;
    }
    if (bm->hdr.bitmaps_off > bm->hdr.dict_off) {
        size_t dict_bytes = bm->hdr.bitmaps_off - bm->hdr.dict_off;
        if (pwrite(fd, (const uint8_t *)bm->mmap_ptr + bm->hdr.dict_off,
                   dict_bytes, nhdr.dict_off) != (ssize_t)dict_bytes) {
            close(fd); unlink(tmp); return -1;
        }
    }
    /* Per-bitmap copy at expanded stride. */
    for (uint32_t i = 0; i < bm->hdr.n_values; i++) {
        const uint8_t *src = (const uint8_t *)bm->mmap_ptr + bm->hdr.bitmaps_off +
                             (size_t)i * (size_t)bm->hdr.stride;
        off_t dst = (off_t)nhdr.bitmaps_off + (off_t)i * (off_t)new_stride;
        if (pwrite(fd, src, bm->hdr.stride, dst) != (ssize_t)bm->hdr.stride) {
            close(fd); unlink(tmp); return -1;
        }
        /* The tail bytes are zero-filled by ftruncate. */
    }
    if (shard_fsync(fd) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }
    if (close(fd) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }

    return bm_publish(bm, tmp);
}

/* ─────────────────────── slot remap (kf rebuild) ─────────────────────── */

int bm_slotmap_prepare(BitmapShard *bm, uint32_t new_slots,
                       uint32_t (*map_fn)(uint32_t old_slot, void *ctx), void *ctx,
                       char *tmp_path, size_t tmp_len) {
    if (!bm || !map_fn || !tmp_path || tmp_len == 0 || new_slots == 0 || !bm->writer) {
        errno = EINVAL;
        return -1;
    }
    int n = snprintf(tmp_path, tmp_len, "%s.remap", bm->path);
    if (n < 0 || (size_t)n >= tmp_len) {
        tmp_path[0] = '\0';
        errno = ENAMETOOLONG;
        return -1;
    }

    const struct BmHeader *oh = &bm->hdr;
    /* Full validation (header and dictionary): a file bm_open would refuse on
       a cold open must not be remapped, and the EUCLEAN lets the keyfile
       rebuild skip and retire it rather than abort every growth. */
    if (bm_hdr_validate(oh, bm->mmap_size, bm->mmap_ptr) != 0) {
        tmp_path[0] = '\0';
        bm_fault(bm->path, "bitmap rejected by slot remap", EUCLEAN);
        errno = EUCLEAN;
        return -1;
    }

    struct BmHeader nhdr = *oh;
    nhdr.slots = new_slots;
    nhdr.stride = bm_stride_for(new_slots);
    size_t total = bm_file_size(&nhdr);

    int saved = 0;
    int fd = -1;
    uint8_t *obuf = malloc(nhdr.stride);
    if (!obuf) { saved = ENOMEM; goto fail; }
    fd = open(tmp_path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) { saved = errno; goto fail; }
    if (ftruncate(fd, (off_t)total) != 0) { saved = errno; goto fail; }
    if (pwrite(fd, &nhdr, sizeof(nhdr), 0) != (ssize_t)sizeof(nhdr)) {
        saved = errno ? errno : EIO;
        goto fail;
    }
    /* Dictionary and its alignment padding pass through unchanged. */
    size_t dict_bytes = (size_t)oh->bitmaps_off - (size_t)oh->dict_off;
    if (dict_bytes &&
        pwrite(fd, (const uint8_t *)bm->mmap_ptr + oh->dict_off, dict_bytes,
               (off_t)nhdr.dict_off) != (ssize_t)dict_bytes) {
        saved = errno ? errno : EIO;
        goto fail;
    }
    for (uint32_t v = 0; v < oh->n_values; v++) {
        const uint8_t *src = (const uint8_t *)bm->mmap_ptr + oh->bitmaps_off +
                             (size_t)v * (size_t)oh->stride;
        memset(obuf, 0, nhdr.stride);
        for (uint32_t bi = 0; bi < oh->stride; bi++) {
            uint8_t byte = src[bi];
            while (byte) {
                uint32_t slot = bi * 8u + (uint32_t)__builtin_ctz(byte);
                byte &= (uint8_t)(byte - 1u);
                if (slot >= oh->slots) break;   /* padding bits, as bm_walk */
                uint32_t ns = map_fn(slot, ctx);
                if (ns == UINT32_MAX) continue;
                if (ns >= new_slots) { saved = EUCLEAN; goto fail; }
                obuf[ns >> 3] |= (uint8_t)(1u << (ns & 7u));
            }
        }
        if (pwrite(fd, obuf, nhdr.stride,
                   (off_t)nhdr.bitmaps_off + (off_t)v * (off_t)nhdr.stride)
                != (ssize_t)nhdr.stride) {
            saved = errno ? errno : EIO;
            goto fail;
        }
    }
    if (shard_fsync(fd) != 0) { saved = errno; goto fail; }
    {
        int cfd = fd;
        fd = -1;
        if (close(cfd) != 0) { saved = errno; goto fail; }
    }
    free(obuf);
    return 0;

fail:
    if (fd >= 0) close(fd);
    unlink(tmp_path);
    free(obuf);
    tmp_path[0] = '\0';
    errno = saved ? saved : EIO;
    return -1;
}

int bm_slotmap_stage(BitmapShard *bm, const char *tmp_path, BmSlotmapStage *st) {
    if (!bm || !bm->writer || !tmp_path || !tmp_path[0] || !st) {
        errno = EINVAL;
        return -1;
    }
    st->src = NULL;
    st->len = 0;
    int tfd = open(tmp_path, O_RDONLY);
    if (tfd < 0) return -1;
    struct stat ts;
    if (fstat(tfd, &ts) != 0 || ts.st_size < (off_t)sizeof(struct BmHeader)) {
        int e = errno ? errno : EUCLEAN;
        close(tfd);
        errno = e;
        return -1;
    }
    size_t len = (size_t)ts.st_size;
    void *src = mmap(NULL, len, PROT_READ, MAP_SHARED, tfd, 0);
    int saved = errno;
    close(tfd);
    if (src == MAP_FAILED) { errno = saved; return -1; }

    /* Defence in depth: the staged image replaces the live header and dictionary
       at apply, which cannot fail, so refuse a bad image here, before anything
       is extended or remapped. */
    {
        struct BmHeader sh;
        memcpy(&sh, src, sizeof(sh));
        if (bm_hdr_validate(&sh, len, (const uint8_t *)src) != 0) {
            munmap(src, len);
            errno = EUCLEAN;
            return -1;
        }
    }

    /* Reserve the blocks even when the file does not grow (a restored copy can
       be sparse): a store into a hole at apply time could fault with SIGBUS. */
    if (bm_reserve_blocks(bm->fd, len > bm->mmap_size ? len : bm->mmap_size) != 0) {
        saved = errno;
        munmap(src, len);
        errno = saved;
        return -1;
    }

    if (len > bm->mmap_size) {
        /* The new size must be durable before any byte of the new header can
           be: a crash must never leave a header that describes more bytes
           than the file has. */
        if (shard_fdatasync(bm->fd) != 0) {
            saved = errno;
            munmap(src, len);
            errno = saved;
            return -1;
        }
        /* Map the larger window before dropping the old one so a failure
           leaves the handle and the cache entry exactly as they were. */
        void *nm = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_SHARED, bm->fd, 0);
        if (nm == MAP_FAILED) {
            saved = errno;
            munmap(src, len);
            errno = saved;
            return -1;
        }
        munmap(bm->mmap_ptr, bm->mmap_size);
        bm->mmap_ptr = nm;
        bm->mmap_size = len;
        if (bm->slot >= 0 && g_bm_cache) {
            BmCacheEntry *e = &g_bm_cache[bm->slot];
            e->map = nm;
            e->map_size = len;
        }
    }
    st->src = src;
    st->len = len;
    return 0;
}

int bm_slotmap_apply(BitmapShard *bm, const BmSlotmapStage *st) {
    if (!bm || !bm->writer || !st || !st->src || st->len > bm->mmap_size) {
        errno = EINVAL;
        return -1;
    }
    memcpy(bm->mmap_ptr, st->src, st->len);
    memcpy(&bm->hdr, bm->mmap_ptr, sizeof(struct BmHeader));
    if (bm->slot >= 0 && g_bm_cache)
        g_bm_cache[bm->slot].dict_hash = bm_dict_hash((const uint8_t *)bm->mmap_ptr, &bm->hdr);
    int aerr = 0;
#ifdef TEST_BUILD
    aerr = bm_test_consume_apply_failure(bm->path);
#endif
    if (!aerr && msync(bm->mmap_ptr, st->len, MS_SYNC) != 0) aerr = errno;
#ifndef __linux__
    if (!aerr && bm->fd >= 0 && shard_fdatasync(bm->fd) != 0) aerr = errno;
#endif
    if (aerr) {
        /* The resplit keeps its .bmfix-<shard> marker (kf_bmfix_commit < 0):
           that is the durable evidence; report so the object quarantines. */
        errno = aerr;
        bm_fault(bm->path, "remap msync failed", aerr);
        errno = aerr;
        return -1;
    }
    return 0;
}

void bm_slotmap_stage_release(BmSlotmapStage *st) {
    if (st && st->src) munmap((void *)st->src, st->len);
    if (st) { st->src = NULL; st->len = 0; }
}

void bm_slotmap_discard(const char *tmp_path) {
    if (tmp_path && tmp_path[0]) unlink(tmp_path);
}

int bm_field_lock_cmp(const char *a, const char *b) {
    for (size_t i = 0;; i++) {
        int ea = a[i] == '\0', eb = b[i] == '\0';
        unsigned char ca = ea ? (unsigned char)'/' : (unsigned char)a[i];
        unsigned char cb = eb ? (unsigned char)'/' : (unsigned char)b[i];
        if (ca != cb) return ca < cb ? -1 : 1;
        if (ea && eb) return 0;
    }
}

void bm_close_many(BitmapShard **h, int n) {
    int uniq[BM_OPEN_MANY_MAX];
    if (!h || n < 0 || n > BM_OPEN_MANY_MAX) return;
    for (int i = 0; i < n; i++) {                  /* decide before anything is freed */
        uniq[i] = h[i] != NULL;
        for (int j = 0; j < i && uniq[i]; j++)
            if (h[j] == h[i]) uniq[i] = 0;
    }
    for (int i = 0; i < n; i++)
        if (uniq[i]) bm_close(h[i]);
    for (int i = 0; i < n; i++) h[i] = NULL;
}

int bm_path_quarantined(const char *path) {
    return bm_hook_blocked && path && bm_hook_blocked(path) ? 1 : 0;
}

int bm_file_is_corrupt(const char *path) {
    /* Same predicate bm_open applies on a cold open. Returns 1 only when the
       file was positively found invalid; 0 when it is valid or when any read
       fails, so the probe never outranks an acquisition error. Reads with
       pread (header, then the header+dictionary prefix) rather than mapping
       the file: a concurrent truncation can then only shorten a read, never
       fault. */
    int fd = open(path, O_RDONLY);
    if (fd < 0) return 0;
    struct stat st;
    struct BmHeader h;
    int bad = 0;
    if (fstat(fd, &st) == 0) {
        if (st.st_size < (off_t)sizeof(struct BmHeader)) {
            bad = 1;
        } else if (pread(fd, &h, sizeof h, 0) == (ssize_t)sizeof h) {
            int saved = errno;
            if (bm_hdr_validate(&h, (size_t)st.st_size, NULL) != 0) {
                bad = 1;
            } else if (!(h.flags & BM_FLAG_BOOL_FASTPATH)) {
                /* Header is sane, so bitmaps_off <= file size: the prefix read
                   is bounded by the file. */
                uint8_t *buf = malloc(h.bitmaps_off ? h.bitmaps_off : 1);
                if (buf) {
                    ssize_t n = pread(fd, buf, h.bitmaps_off, 0);
                    if (n == (ssize_t)h.bitmaps_off)
                        bad = bm_hdr_validate(&h, (size_t)st.st_size, buf) != 0;
                    free(buf);
                }
            }
            errno = saved;
        }
    }
    close(fd);
    return bad;
}

int bm_handle_cached(const BitmapShard *bm) {
    return bm && bm->slot >= 0;
}

#ifdef TEST_BUILD
int bm_test_handle_fd(const BitmapShard *bm) { return bm ? bm->fd : -1; }

/* Test-only damage helper for corruption-retirement regressions. Takes the
 * normal writer handle for `path`, rewrites only the mapped header's
 * n_values so the described bitmap body extends past the end of the file,
 * syncs through the same msync path as every other writer, closes, and
 * returns 0 or -1 with errno. It does not unlink, skip or invalidate
 * anything itself: the damage simply makes the next cold open fail with
 * EUCLEAN, and the next warm open of the cached mapping fail the
 * header check with EUCLEAN too. TEST_BUILD only; no production
 * disk-format surface. */
int bm_test_damage_header_bounds(const char *path) {
    BitmapShard *bm = bm_open(path, 0, 0, 0, 0, 1);
    if (!bm) return -1;
    if (!bm->mmap_ptr || bm->mmap_size < sizeof(struct BmHeader)) {
        bm_close(bm);
        errno = EINVAL;
        return -1;
    }
    struct BmHeader h;
    memcpy(&h, bm->mmap_ptr, sizeof(h));
    h.n_values = h.n_values + 4096u;
    memcpy(bm->mmap_ptr, &h, sizeof(h));
    if (msync(bm->mmap_ptr, bm->mmap_size, MS_SYNC) != 0
#ifndef __linux__
        || (bm->fd >= 0 && shard_fdatasync(bm->fd) != 0)
#endif
        ) {
        int saved = errno;
        bm_close(bm);
        errno = saved;
        return -1;
    }
    bm_close(bm);
    return 0;
}
#endif

int bm_open_many_ro(const char *const *paths, int n, BitmapShard **out) {
    if (!paths || !out || n < 0 || n > BM_OPEN_MANY_MAX) { errno = EINVAL; return -1; }
    int order[BM_OPEN_MANY_MAX];
    for (int i = 0; i < n; i++) { order[i] = i; out[i] = NULL; }
    for (int i = 1; i < n; i++) {                  /* insertion sort by path */
        int k = order[i], j = i - 1;
        while (j >= 0 && strcmp(paths[order[j]], paths[k]) > 0) { order[j + 1] = order[j]; j--; }
        order[j + 1] = k;
    }
    for (int i = 0; i < n; i++) {
        if (i > 0 && strcmp(paths[order[i]], paths[order[i - 1]]) == 0) {
            out[order[i]] = out[order[i - 1]];     /* same file: share the one read lock */
            continue;
        }
        out[order[i]] = bm_open(paths[order[i]], 0, 0, 0, 0, 0);
        if (!out[order[i]]) {
            int saved = errno;
            bm_close_many(out, n);
            errno = saved;
            return -1;
        }
    }
    return 0;
}

/* ─────────────────────── observability ─────────────────────── */

uint32_t bm_n_values(const BitmapShard *bm) { return bm ? bm->hdr.n_values : 0; }
uint32_t bm_slots(const BitmapShard *bm)    { return bm ? bm->hdr.slots    : 0; }
uint32_t bm_stride(const BitmapShard *bm)   { return bm ? bm->hdr.stride   : 0; }
