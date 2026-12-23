#ifndef BTHEAL_H
#define BTHEAL_H

#include <stdint.h>

/* Btree self-heal, stage 1 (startup only).
 *
 * A crash in the middle of a btree edit can leave an index file structurally
 * torn, and KFM2 marker replay re-inserts entries but does not repair
 * structure. At startup after an unclean stop, every object with pending
 * markers has the index shards those markers route to verified
 * (btree_verify_file). Damage durably records <obj>/indexes/.btheal-pending,
 * marker replay then skips that object's btree/trigram index edits, and the
 * object is rebuilt with the strict reindex before the server accepts
 * connections. A flag found on disk is honoured the same way, on a clean or
 * an unclean start. A rebuild that fails refuses startup (flag stays).
 *
 * Startup-only and single-threaded: no locking beyond the object lock the
 * heal itself takes. */

/* Register every object that already carries a durable flag (fsynced before
 * it is trusted). 0 ok, -1 refuse startup. */
int btheal_register_flagged(const char *db_root);

/* Verify the index shards named by each object's pending markers; flag the
 * damaged objects. Call before the marker replay. 0 ok, -1 refuse startup. */
int btheal_startup_verify(const char *db_root);

/* Rebuild every registered object, then remove its flag. Call after the
 * replay. 0 ok (or nothing registered), -1 refuse startup. */
int btheal_startup_heal(const char *db_root);

/* 1 when marker replay for this object must skip btree/trigram index edits. */
int btheal_replay_skip(const char *eff_root, const char *object);

/* Counters for stats: {shards verified, shards damaged, counters fixed in
 * place, objects rebuilt, rebuild failures}; process lifetime. */
void btheal_stats(uint64_t out[5]);
/* Runtime: {objects quarantined now, objects degraded now, quarantines total,
   gate waits total, gate timeouts total}. */
void btheal_stats2(uint64_t out[5]);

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

typedef struct {
    int state;
    uint64_t gen;
    int flag_durable;
    uint64_t next_attempt_ms;
    int fail_count;
    int err;
    int logged;
    char reason[96];
    char path[160];
} BthealSnap;

typedef struct { char dir[256]; char obj[256]; uint64_t gen; } BthealKey;

/* Copies the db root (normalised), clears the runtime table and sizes it to
 * the schema's object count + 64. 0 ok, -1 out of memory. Hooks stay off
 * until btheal_runtime_enable(). */
int  btheal_init(const char *db_root);
void btheal_runtime_enable(void);
void btheal_rt_reset(void);             /* clears the table, hooks off */
int  btheal_reserve(void);              /* keep capacity >= objects + 64; 0 / -1 */

/* Shape of a live index path under the db root; 1 and fills dir/obj. */
int  btheal_path_shape(const char *path, char *dir, size_t dcap,
                       char *obj, size_t ocap);
int  btheal_path_blocked(const char *path);                 /* btree acquire */
int  btheal_object_state(const char *dir, const char *object);
void btheal_quarantine_path(const char *path, const char *reason, int err);
int  btheal_ensure_flag(const char *path);   /* durable flag for path's object */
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
void btheal_set_flag_durable(const char *dir, const char *object, uint64_t gen);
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
