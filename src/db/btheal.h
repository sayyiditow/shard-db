#ifndef BTHEAL_H
#define BTHEAL_H

#include <stdint.h>

/* Btree self-heal, stage 1 (startup only).
 *
 * Leaves are edited in place, so a crash during a write can leave an index
 * file torn or short, and KFM2 marker replay cannot restore what was lost. At
 * startup after an unclean stop, every object with pending markers and a btree
 * or trigram index gets <obj>/indexes/.btheal-pending, marker replay skips its
 * btree/trigram edits, and it is rebuilt with the strict reindex before the
 * server accepts connections. A flag found on disk is honoured the same way,
 * on a clean or an unclean start. A rebuild that fails keeps the flag and the
 * object is served degraded; a flag that cannot be made durable refuses
 * startup.
 *
 * Startup-only and single-threaded: no locking beyond the object lock the
 * heal itself takes. */

/* Register every object that already carries a durable flag (fsynced before
 * it is trusted). 0 ok, -1 refuse startup. */
int btheal_register_flagged(const char *db_root);

/* A root last opened by an older version than this gets every indexed object
 * reindexed once: older releases could leave btree pages that the current
 * search misreads. Keep until the minimum source version reaches it. */
#define BTHEAL_REINDEX_VERSION "2027.01.1"

/* Flag every indexed object of a root older than BTHEAL_REINDEX_VERSION. Call
 * on every start, before the heal. 0 ok, -1 refuse startup. */
int btheal_startup_flag_upgrade(const char *db_root);

/* Flag every object that has pending markers and a btree or trigram index:
 * an interrupted in-place edit can leave such an index short. Call before the
 * marker replay. 0 ok, -1 refuse startup. */
int btheal_startup_flag_pending(const char *db_root);

/* Rebuild every registered object, then remove its flag. Call after the
 * replay. 0 ok (or nothing registered), -1 refuse startup. */
int btheal_startup_heal(const char *db_root);

/* Log, then forget, the objects the last btheal_startup_heal rebuilt. */
void btheal_log_rebuilt(void);

/* 1 when marker replay for this object must skip btree/trigram index edits. */
int btheal_replay_skip(const char *eff_root, const char *object);

/* Counters for stats: {shards verified, shards damaged, counters fixed in
 * place, objects rebuilt, rebuild failures}; process lifetime. */
void btheal_stats(uint64_t out[5]);
/* Runtime: {objects quarantined now, objects degraded now, quarantines total,
   gate waits total, gate timeouts total, bitmap quarantines total, bitmap
   heals total}. */
void btheal_stats2(uint64_t out[7]);

/* Drop all state (tests, shutdown). */
void btheal_reset(void);

/* Test seams (db.env knobs, TEST_BUILD only; no-ops otherwise). */
void btheal_test_fail_flag_write(int en);
void btheal_test_fail_heal(int en);


/* ===== Stage 2: runtime quarantine, gate, flags (see the stage-2 plan) =====
 *
 * Entries are keyed by (dir, object) where dir is the tenant directory name.
 * g_rt table reads take a leaf rwlock; every fault-site entry point is
 * I/O-free (quarantine_path) and safe under bt_cache_lock / btree locks. */

enum { BTHEAL_NONE = 0, BTHEAL_QUARANTINED = 1, BTHEAL_DEGRADED = 2 };

/* Damage kinds of a table entry (a mask). kinds == 0 reads as all kinds. */
enum { BTHEAL_K_BTREE = 1, BTHEAL_K_BITMAP = 2 };
#define BTHEAL_MAX_SHARD_LIST 8
#define BTHEAL_MASK_BYTES 512          /* MAX_SPLITS / 8 */

typedef struct {
    int state;
    uint64_t gen;
    int flag_durable;
    uint8_t kinds;
    uint8_t bm_all;
    uint16_t bm_n;
    uint16_t bm_shards[BTHEAL_MAX_SHARD_LIST];
    uint64_t dmg_seq;
    uint64_t claim_epoch;
    uint64_t next_attempt_ms;
    int fail_count;
    int err;
    int logged;
    char reason[96];
    char path[160];
} BthealSnap;

typedef struct { char dir[256]; char obj[256]; uint64_t gen; } BthealKey;

/* One attempt's claim of the entry's damage (btheal_claim). mask is a bit
 * array over kf shards (bit s = shard s). */
typedef struct {
    uint8_t kinds;
    uint8_t all;
    uint8_t mask[BTHEAL_MASK_BYTES];
    uint64_t dmg_seq;
    uint64_t claim_epoch;
} BthealClaim;

/* Copies the db root (normalised), clears the runtime table and sizes it to
 * the schema's object count + 64. 0 ok, -1 out of memory. Hooks stay off
 * until btheal_runtime_enable(). */
int  btheal_init(const char *db_root);
void btheal_runtime_enable(void);
void btheal_rt_reset(void);             /* clears the table, hooks off */
int  btheal_reserve(void);              /* keep capacity >= objects + 64; 0 / -1 */

/* Shape of a live index path under the db root; 1 and fills dir/obj. */
int  btheal_path_shape(const char *path, char *dir, size_t dcap,
                       char *obj, size_t ocap, int *kind, unsigned *shard);
int  btheal_path_blocked(const char *path);                 /* btree acquire */
int  btheal_object_state(const char *dir, const char *object);
void btheal_quarantine_path(const char *path, const char *reason, int err);
/* A committed change could not be applied to an index of this object: put all
   of its indexes and bitmaps in limited mode. Safe under a kf lock (it may
   read index.conf on a cache miss); a no-op for an object without indexes and
   until the runtime heal is enabled. */
void btheal_quarantine_object(const char *eff_root, const char *object,
                              const char *reason, int err);
int  btheal_ensure_flag(const char *path);   /* durable flag for path's object */
int  btheal_ensure_bm_marker(const char *path);   /* synchronous heal marker (failed bm_sync) */
int  btheal_flush_flags(void);               /* -1 if any is still missing */
int  btheal_all_flags_durable(void);

/* Waits while any named object is QUARANTINED. 0 when none is; -1 with errno
 * ETIMEDOUT (budget used up, or more than max_waiters already wait on one of
 * the objects) or ESHUTDOWN. */
int  btheal_gate_wait(const char *dir, const char *const *objs, int n,
                      uint32_t budget_ms, int max_waiters,
                      uint32_t *waited_ms);

int  btheal_snapshot(const char *dir, const char *object, BthealSnap *out);
int  btheal_list_all(BthealKey **out);        /* malloc'd; caller frees; -1 OOM */
int  btheal_list(BthealKey *out, int max);   /* entries, for the healer */
void btheal_finish(const char *dir, const char *object, uint64_t gen, int ok);
void btheal_set_flag_durable(const char *dir, const char *object, uint64_t gen,
                             uint64_t epoch);
/* Claim epoch around a flag removal (reindex_one_object_locked): both store
 * flag_durable=0 and bump the epoch, whether or not the removal succeeded. */
void btheal_claim_remove_begin(const char *dir, const char *object);
void btheal_claim_remove_end(const char *dir, const char *object);
/* Merge on-disk heal/resplit marker shards (byte mask of `splits` bytes) into
 * the entry and fill *out. 0 ok, 1 gen mismatch or gone. Never bumps dmg_seq. */
int  btheal_claim(const char *dir, const char *object, uint64_t gen,
                  const uint8_t *disk_mask, int splits, BthealClaim *out);
/* Finish by damage sequence: see the stage 3b plan. */
void btheal_finish_seq(const char *dir, const char *object, uint64_t gen,
                       uint64_t seq, int ok);
/* Damage kinds of the object's entry (0 = no entry). */
int  btheal_kinds_eff(const char *eff_root, const char *object);
/* 1 only on the healer thread, inside an attempt, for a claimed kf shard. */
int  btheal_replay_skip_bitmap(const char *eff_root, const char *object,
                               int kf_shard);
/* Startup: record heal markers for bitmaps that pending KFM2 markers touch
 * and that are damaged. 0 ok, -1 refuse startup. */
int  btheal_startup_verify_bitmaps(const char *db_root);
void btheal_set_logged(const char *dir, const char *object, uint64_t gen);
void btheal_set_state(const char *dir, const char *object, uint64_t gen, int st);
void btheal_set_rebuilding(const char *dir, const char *object, int on);
void btheal_clear(const char *dir, const char *object);
void btheal_clear_gen(const char *dir, const char *object, uint64_t gen);
int  btheal_rt_register_flagged(const char *dir, const char *object);
int  btheal_rt_register_degraded(const char *dir, const char *object, int err,
                                 int flag_durable);
void btheal_shutdown_wake(void);
uint64_t btheal_now_ms(void);

/* Test seams (TEST_BUILD): counted, path-scoped flag write failure, and a
 * fixed healer backoff. */
void btheal_test_fail_flag_write_n(int n, const char *path_substr);
void btheal_test_set_backoff_ms(int ms);
void btheal_test_quarantine(const char *dir, const char *object);
void btheal_test_fail_flag_remove_n(int n);

/* Removes the durable flag (unlink + directory fsync); 0 / -1. */
int  btheal_flag_present(const char *eff_root, const char *object);
/* Same as the dir-keyed calls, keyed by the effective root (<root>/<dir>). */
int  btheal_state_eff(const char *eff_root, const char *object);
void btheal_clear_eff(const char *eff_root, const char *object);
int  btheal_register_flagged_eff(const char *eff_root, const char *object);
int  btheal_remove_flag(const char *eff_root, const char *object);
/* The background healer (started/joined with the other bg threads). */
uint32_t btheal_gate_cap_ms(void);
void btheal_test_dispatch_park(void);
int  btheal_healer_start(void);
void btheal_healer_stop(void);
/* Test control (TEST_BUILD; UINT64_MAX when unknown). */
uint64_t btheal_test_ctl(int op, uint64_t b, const char *text);

#endif
