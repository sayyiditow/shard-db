/* src/test/fixtures.h
 *
 * Shared lifecycle and query helpers for daemon-backed and process-local
 * test cases.
 */
#ifndef TEST_FIXTURES_H
#define TEST_FIXTURES_H
#include <stddef.h>
#include <pthread.h>
#include <sys/types.h>
#include "../db/shard_db.h"

typedef struct {
    char db_root[256];      /* /tmp/shard-db-test-<pid>-<n>/db */
    int  port;              /* picked from the OS-allocated range */
    pid_t daemon_pid;
    int  test_control_fd;   /* parent side; -1 when the selected daemon is production */
} TestEnv;

/* Allocate db_root + free port, write a minimal db.env, fork the daemon,
   wait until it accepts connections. Returns 0 on success. */
int test_env_start(TestEnv *env);

/* Same as test_env_start, but takes the QUERY_BUFFER_MB override
   explicitly instead of reading SHARD_TEST_QUERY_BUFFER_MB from the
   process environment — avoids a setenv/unsetenv race when tests run
   concurrently under parallel run-all. Pass NULL for "no override"
   (daemon default). */
int test_env_start_ex(TestEnv *env, const char *qbuf_mb_override);

/* Tell daemon-backed fixtures how many cases run concurrently. Standalone
   `run` leaves this unset, so daemon worker pools retain their auto defaults.
   Returns the previous value so a specialized case can restore it. */
int test_fixture_set_jobs(int jobs);

/* THREADS (compute pool) written into spawned daemons' db.env. Defaults to
   the pinned 2 so concurrent test daemons keep a bounded CPU fan-out; the
   bench runner sets 0 (daemon default) so bench numbers reflect a
   production-sized pool. Returns the previous value. */
int test_fixture_set_threads(int threads);

/* Remove scratch dirs a finished worker left behind (crash, signal, watchdog
   kill skip test_env_stop). Dirs are named shard-db-test-<pid>-<idx> under
   SHARD_TEST_TMPDIR (default /tmp); <pid> is the worker's pid. */
void test_fixture_sweep_worker(int pid);

/* Shell-free filesystem helpers for tests (a path is never interpreted by a shell):
   recursive remove (like rm -rf; missing path is success) and mkdir -p (mode 0755).
   Both return 0 on success, -1 on failure. */
int test_rm_rf(const char *path);
int test_mkdir_p(const char *path);

/* Opt-in absolute startup deadline. `wait_daemon_ready`'s
   readiness loop counts only its 50ms sleeps and excludes the time spent
   inside tc_connect/tc_request, so a parked or trickling readiness probe is
   not wall-clock bounded by the legacy path. When a deadline is active for
   the calling thread, wait_daemon_ready runs its readiness loop in a
   dedicated probe child and bounds the whole wait by
   min(now+timeout, deadline), killing/reaping the probe child on expiry.
   `absolute_monotonic_ms` is a CLOCK_MONOTONIC timestamp (0 disables the
   override). Returns the previous deadline; a negative input returns -1
   with errno=EINVAL and leaves the prior deadline unchanged. Thread-local:
   set it in the thread that owns the TestEnv. */
int64_t test_fixture_set_start_deadline_ms(int64_t absolute_monotonic_ms);

/* One-shot readiness wait bounded by an explicit absolute monotonic
   deadline: saves the scoped override, runs the same readiness watchdog
   (probe child when an override is active), and restores the previous
   override on all returns. Returns 0 when the daemon answers a db-dirs
   probe, -1 on failure (errno=ETIMEDOUT when the deadline — already
   expired or reached — caused the failure). Owns only its readiness probe
   child; the caller still owns the daemon/stub identified by `pid`. */
int test_fixture_wait_ready_until(int port, pid_t pid,
                                  int64_t absolute_monotonic_ms);

/* Evidence only (no behaviour change): print to stderr who listens on
   env->port, whether the daemon this env started is alive and whether it is
   one of the listeners, and the tail of <base>/daemon.log. Called by the
   fixture on every wait_daemon_ready timeout and by the rebuild cases when a
   pause point is missed (docs/plans/2026-12-01-audit-leftovers-fix.md, T14). */
void test_env_diag_port(const TestEnv *env, const char *label);

/* Stop the daemon (SIGTERM, then SIGKILL if it doesn't exit in 5s) and
   rm -rf the db_root. */
void test_env_stop(TestEnv *env);

/* Pick an ephemeral port by binding 127.0.0.1:0, getsockname()ing, and
   closing. Returns -1 on failure. */
int test_pick_port(void);

/* Spawn a daemon at a caller-supplied db_root + port, no automatic
   tmpdir / cleanup. Used by crash tests that need to spawn → kill →
   respawn against the same on-disk state. Caller is responsible for
   wiping db_root afterwards. Populates env->db_root / env->port /
   env->daemon_pid. Returns 0 on success. */
int test_env_start_at(TestEnv *env, const char *db_root, int port);

/* Deterministic TEST_BUILD daemon seam. Each operation returns 0 on a
   complete protocol exchange and -1 on EOF, malformed framing, or I/O error.
   `wait` blocks until the daemon-side hook reports the requested phase. */
int test_env_test_hook_install(TestEnv *env);
int test_env_test_hook_install_kind(TestEnv *env, int kind);
int test_env_test_hook_wait(TestEnv *env, int *out_phase);
int test_env_test_hook_release(TestEnv *env);
int test_env_test_hook_clear(TestEnv *env);
/* W1: arm the per-shard kf slot tier seams in the TEST_BUILD daemon
   (initial slots at open, test-only growth cap in pre-grow/stage).
   0/0 disarms. Requires a test-server daemon (test_control_fd >= 0). */
int test_env_ctl_set_kf_seams(TestEnv *env, size_t initial, size_t max);
/* Arm the kf allocation seams in the TEST_BUILD daemon: `inject_errno` =
   one-shot errno for the next kf_alloc_file (0 disarms), `fallocate` = 1
   makes the daemon actually reserve kf blocks (test builds default to the
   sparse ftruncate path). Requires a test-server daemon. */
int test_env_ctl_set_kf_alloc(TestEnv *env, int inject_errno, int fallocate);
/* Full-disk faults, daemon-wide until cleared with 0. */
int test_env_ctl_set_bt_reserve_fail(TestEnv *env, int on, int after);
int test_env_ctl_set_bm_falloc_sticky(TestEnv *env, int err);
int test_env_ctl_set_kf_pwrite_fail(TestEnv *env, int err);
/* Bitmap-remap fault injection: mode 1 = fail prepare/stage, 2 = unconfirmed commit msync,
   3 = fail the keyfile rename; the next `count` hits fire. mode 0 disarms. */
int test_env_ctl_set_bmfix_fault(TestEnv *env, int mode, int count);
/* TEST_BUILD diagnostic: arm (on=1) / disarm (on=0) the bitmap lock-order
   trace in the daemon (BMLOCK-ORDER lines in $LOG_DIR, see bitmap.c). */
int test_env_ctl_set_bmlock_log(TestEnv *env, int on);
/* Bitmap candidate race barrier in the TEST_BUILD daemon: stage > 0 arms a
   one-shot barrier (parks the next matching candidate build after its sizing
   pass, publishes BMKS-BARRIER-REACHED in the daemon log, and fires the
   find-flush gate hook); 0 releases the gate and disarms. Test support,
   not a configuration knob. */
int test_env_ctl_set_bmks_race(TestEnv *env, int stage);
/* Window-coordinator fault injection: fail the `occurrence`-th durable-sync
   barrier of `phase` (ShardTestPhase; -1 disarms; sticky=1 fails every hit
   >= occurrence). Sent via the daemon's test-control channel; sticky is
   armed before the phase and cleared after the disarm. */
int test_env_ctl_set_fail_phase(TestEnv *env, int phase, int occurrence,
                                int sticky);
/* Window-coordinator pause arm (audit crash/restart fuzzer): park the
   `occurrence`-th phase-boundary hit of `phase` (ShardTestPhase; -1
   disarms) inside the TEST_BUILD daemon. The parked thread blocks until
   released or the 30 s park cap; biased-kill callers SIGKILL while parked
   and never release through this channel. Requires a test-server daemon
   (test_control_fd >= 0). */
int test_env_ctl_set_pause_phase(TestEnv *env, int phase, int occurrence);
/* Btree range-iterator open-failure seam: the daemon's NEXT
   btree_range_iter_open on `<idx-dir>/<shard:03x>.idx` fails with EIO
   (one-shot; a concurrent open race decides which caller takes it).
   shard = -1 disarms a pending shot. In-process fault for open failures
   on EXISTING index files — unlike a chmod 000 it is root-safe (root
   ignores file modes) and needs no daemon restart. Requires a
   test-server daemon (test_control_fd >= 0). */
int test_env_ctl_set_bt_range_open_fail(TestEnv *env, int shard);
/* Same seam with a skip count: fire on the (skip+1)-th matching open —
   targets a later route's open of the same numbered shard when an
   earlier query phase opens it first. */
int test_env_ctl_set_bt_range_open_fail_nth(TestEnv *env, int shard,
                                            int skip);
/* Shard-walker open-failure seam (the hot eq/range walks — btree_search /
   btree_range_ex — which never go through btree_range_iter_open): EVERY
   open of `<idx-dir>/<shard:03x>.idx` fails with EIO until shard = -1
   disarms. Persistent so a test does not depend on which of a query's
   several walks of the same numbered shard runs first. Requires a
   test-server daemon (test_control_fd >= 0). */
int test_env_ctl_set_bt_walk_open_fail(TestEnv *env, int shard);
/* Fail the next N per-leaf KeySet-build allocations with ENOMEM (the
   find-side keyset builds; the bt range-open seam does not reach their
   shard walks). fail_n = 0 disarms. */
int test_env_ctl_set_keyset_leaf_fail_alloc(TestEnv *env, int fail_n);
/* Set the daemon's cap on a find prefilter KeySet (g_ordered_find_keyset_max),
   and read how many cursor finds skipped the build (the test binary's own
   copies are a different process). */
int  test_env_ctl_set_keyset_max(TestEnv *env, size_t cap);
long test_env_ctl_get_cursor_prefilter_skips(TestEnv *env);
/* Reset / read the daemon-side Pass-1 parallel-route counter (the test
   binary's own copy is a different process — always go through the
   control channel). */
int test_env_ctl_reset_pass1_parallel(TestEnv *env);
int test_env_ctl_get_pass1_parallel(TestEnv *env);
int test_env_ctl_get_inline_in_place(TestEnv *env);
unsigned long long test_env_ctl_btheal(TestEnv *env, int op, unsigned long long b,
                                       const char *text);
/* Growth back-off seam (F7d): override the daemon's bitmap-remap retry
   back-off interval (ms) so fault tests never sleep out a hard-coded 5 s.
   ms <= 0 restores the production default. Requires a test-server daemon
   (test_control_fd >= 0). */
int test_env_ctl_set_bmfix_backoff(TestEnv *env, long ms);
/* Fault injection: force the daemon's update-error JSON escape to fail
   (static-fallback emission). fail=0 disarms. Requires a test-server
   daemon (test_control_fd >= 0). */
int test_env_ctl_set_json_escape_fail(TestEnv *env, int fail);
/* Fault injection: the NEXT single delete's return_record render fails
   (one-shot; fail=0 disarms). Requires a test-server daemon. */
int test_env_ctl_set_delete_render_fail(TestEnv *env, int fail);
/* Restore fault seams (SHARD_TEST_RF_*): mask of one-shot faults plus the
   0-based swap-name index for SHARD_TEST_RF_SWAP_RENAME. mask=0 disarms.
   Requires a test-server daemon (test_control_fd >= 0). */
int test_env_ctl_set_restore_fault(TestEnv *env, int mask, int swap_index);

/* ENG-7/ENG-16 index-sync path log (daemon-side ring in slotcask.c):
   reset it, read the retained count, and read entry i's XXH64 over the
   exact path bytes (0 when i is out of range; -1 on a control-channel
   error — the daemon replies UINT64_MAX only for unknown selectors).
   Requires a test-server daemon (test_control_fd >= 0). */
int test_env_ctl_set_find_timeout_after_row(TestEnv *env, int on);
int test_env_ctl_set_defer_budget(TestEnv *env, size_t budget);
/* One-shot aggregate bitmap-group deadline seam (TEST_BUILD only): arms
   the next popcount/slot-walk deadline observation. */
int test_env_ctl_set_agg_bitmap_timeout(TestEnv *env, int on);
int test_env_ctl_reset_pathlog(TestEnv *env);
int test_env_ctl_get_pathlog_count(TestEnv *env);
int test_env_ctl_get_pathlog_hash(TestEnv *env, int i, unsigned long long *out);

/* SIGKILL the daemon immediately and reap. Does NOT clean up db_root.
   Mirrors a crash — no graceful drain, no in-flight write completion.
   For regular teardown use test_env_stop instead. */
void test_env_kill(TestEnv *env);

/* SIGTERM (graceful) the daemon, wait up to 5s, then SIGKILL if it
   didn't exit. Does NOT clean up db_root. Use this for persistent-data
   teardown where you need the daemon to flush state (counts, logs,
   sequences) but want to keep the on-disk tree. */
void test_env_stop_keep(TestEnv *env);


/* Shared test utilities — formerly duplicated as `static` in 20+ case
   files. Prefix `tu_` is "test utility". */
int   tu_appendf(char *buf, size_t cap, size_t *len, const char *fmt, ...)
    __attribute__((format(printf, 4, 5)));
int   tu_run_cmd(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
/* Best-effort hang diagnostics (thread wchan/syscall, gdb bt) for pid, or every
   process in group pid when whole_group != 0. Writes to stderr. */
void  tu_dump_hung_process(pid_t pid, int whole_group);
char *tu_capture_cmd(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
char *tu_read_file(const char *path);
int   tu_file_exists(const char *path);
int   tu_parse_count(const char *resp);
ShardDb *test_get_process_db(void);
const char *test_get_process_db_root(void);
int   tu_pdb_request(ShardDb *db, const char *json, char **out_response);
int   tu_pdb_drop_object(ShardDb *db, const char *dir, const char *object);

/* Portable stand-in for pthread_timedjoin_np (glibc-only, unavailable on
   macOS). The target thread must call tu_join_signal_mark_done(js)
   immediately before it returns; tu_timed_join then waits on that signal
   with a deadline and performs the real (by then near-instant) join. */
typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t cond;
    int done;
} TuJoinSignal;

void tu_join_signal_init(TuJoinSignal *js);
void tu_join_signal_destroy(TuJoinSignal *js);
void tu_join_signal_mark_done(TuJoinSignal *js);

/* Returns 0 if the thread signaled completion within `seconds` (the
   thread is then joined for real). Returns ETIMEDOUT if it didn't — the
   thread is presumed still running/deadlocked and is NOT joined; `js`
   must not be destroyed in that case since the thread may still touch it. */
int tu_timed_join(pthread_t tid, TuJoinSignal *js, int seconds);

#endif
