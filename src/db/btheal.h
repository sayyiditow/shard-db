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

/* Drop all state (tests, shutdown). */
void btheal_reset(void);

/* Test seams (db.env knobs, TEST_BUILD only; no-ops otherwise). */
void btheal_test_fail_flag_write(int en);
void btheal_test_fail_heal(int en);

#endif
