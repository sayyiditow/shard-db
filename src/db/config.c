#include "schema_wire.h"
#include "types.h"
#include "btheal.h"
#include "scalar_grammar.h"
#include "typed_row.h"
#include "slotcask.h"
#include "bitmap.h"
#include <math.h>
#include <stdarg.h>
#include <assert.h>

#ifdef TEST_BUILD
static _Atomic long g_test_seq_writes;
long seq_test_write_count(void) { return atomic_load(&g_test_seq_writes); }
#endif

/* ========== Config ========== */

_Thread_local uint32_t g_request_timeout_ms = 0;  /* per-request override; 0 = use g_timeout */
_Thread_local int t_response_abort = 0;           /* find CSV timeout after rows */
_Thread_local int t_find_timeout_after_rows = 0;  /* embedded find timeout after rows */

uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

/* Microsecond-resolution monotonic clock, for timing sub-millisecond
   durability commit/sync windows (lock-hold budget instrumentation). */
uint64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

static int parse_bulk_commit_window(const char *text, int *out) {
    char *end = NULL;
    long value;

    errno = 0;
    value = strtol(text, &end, 10);
    while (end && (*end == ' ' || *end == '\t' || *end == '\r' || *end == '\n'))
        end++;
    if (errno == ERANGE || end == text || !end || *end != '\0' ||
        value < 16 || value > 16384)
        return -1;
    *out = (int)value;
    return 0;
}

/* Pure INDEX_PAGE_SIZE parser. Keeps the historical atoi() leading-digits
   semantics byte-for-byte (e.g. "8192 # c" and "8192kb" -> 8192, quoted
   "8192" -> 0 -> 4096 fallback). *out_size is the effective page size
   (parsed value when in 1024..65536, else 4096); *warn is set when the
   value is out of range or has trailing text other than whitespace/CR/LF.
   Returns 1 when the in-range value should be applied, 0 for the fallback. */
int index_page_size_parse(const char *value, int *out_size, int *warn) {
    int ps = value ? atoi(value) : 0;
    int in_range = (ps >= 1024 && ps <= 65536);
    int trailing = 0;
    if (value) {
        const char *q = value;
        while (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r' ||
               *q == '\v' || *q == '\f')
            q++;
        if (*q == '+' || *q == '-') q++;
        while (*q >= '0' && *q <= '9') q++;
        for (; *q; q++) {
            if (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r' ||
                *q == '\v' || *q == '\f')
                continue;
            trailing = 1;
            break;
        }
    }
    if (out_size) *out_size = in_range ? ps : 4096;
    if (warn) *warn = (!in_range || trailing) ? 1 : 0;
    return in_range ? 1 : 0;
}

/* Coarse clock: ~1-4ms granularity, essentially free (vDSO, no syscall)
   on Linux via CLOCK_MONOTONIC_COARSE. macOS has no equivalent — it
   falls back to plain CLOCK_MONOTONIC which is still cheap (~50 ns).
   Either way, ms precision is fine for the hot-loop timeout checks
   that call this. */
uint64_t now_ms_coarse(void) {
    struct timespec ts;
#ifdef CLOCK_MONOTONIC_COARSE
    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
#else
    clock_gettime(CLOCK_MONOTONIC, &ts);
#endif
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

extern char g_log_dir[PATH_MAX];

/* log_slow_query — defined after LogEntry/ring declarations below. */
__thread FILE *g_out = NULL;    /* per-thread output; init to stdout in main() */
/* g_db_root, g_log_level, g_log_retain_days — moved to ShardDb struct */

/* Async logging — ring buffer + background flush thread (tinylog style)
   Two log files: info-YYYY-MM-DD.log and error-YYYY-MM-DD.log
   Levels: 0=off, 1=error, 2=warn, 3=info (writes), 4=debug (reads) */

#define LOG_RING_SIZE 8192
#define LOG_MSG_MAX   4096

typedef struct {
    int  level;      /* LOG_LVL_* */
    int  is_audit;   /* 1 = route to audit file, bypass level filter */
    int  is_slow;    /* 1 = route to slow file, bypass level filter */
    char msg[LOG_MSG_MAX];
} LogEntry;

LogEntry g_log_ring[LOG_RING_SIZE];
volatile int g_log_head = 0;
volatile int g_log_tail = 0;
pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t g_log_cond = PTHREAD_COND_INITIALIZER;
pthread_t g_log_thread;
/* _Atomic so log_shutdown's set-to-0 and the writer/log_msg reads don't
   race. Previously volatile-int — benign data race, but TSan flagged it
   on the same runs where the parallel.c help-drain race tripped. Plain
   relaxed ops everywhere except the start/stop transitions where we
   want a release/acquire pair so the writer wakes promptly. */
_Atomic int g_log_running = 0;
char g_log_dir[PATH_MAX];

/* Process-global log handler. shard-db allows only one ShardDb instance per
   process (V1), so the handler is a single process-wide slot rather than a
   per-instance field — this also lets shard_db_set_log_handler_global() be
   called before shard_db_open() returns, so startup diagnostics (which
   fire before the caller holds a ShardDb* to register a per-handle
   callback on) reach it too. type: 1=ERROR 2=WARN 3=INFO 4=DEBUG 5=AUDIT
   6=SLOW. _Atomic: background threads can start logging before the
   registration call lands. */
_Atomic(log_handler_fn) g_log_handler = (log_handler_fn)0;
void *_Atomic g_log_handler_ud = NULL;

FILE *open_log_for_level(int level) {
    time_t now = time(NULL);
    struct tm tbuf; struct tm *t = localtime_r(&now, &tbuf);
    char date[16], path[PATH_MAX];
    strftime(date, sizeof(date), "%Y-%m-%d", t);
    /* Level 1 = ERROR → error log. Everything else (WARN, INFO, DEBUG) → info log. */
    const char *prefix = (level <= 1) ? "error" : "info";
    snprintf(path, sizeof(path), "%s/%s-%s.log", g_log_dir, date, prefix);
    /* Plain opens on the log thread: closing cached files here runs under
       g_log_lock, which their holders take to log. */
    return fopen(path, "a");
}

void purge_old_logs(void) {
    if (g_log_retain_days <= 0) return;
    time_t cutoff = time(NULL) - g_log_retain_days * 86400;
    DIR *d = opendir(g_log_dir);
    if (!d) return;
    int dfd = dirfd(d);
    struct dirent *e;
    while ((e = readdir(d))) {
        size_t nlen = strlen(e->d_name);
        if (nlen < 4 || strcmp(e->d_name + nlen - 4, ".log") != 0)
            continue;
        struct stat st;
        /* fstatat + unlinkat against the open dirfd: TOCTOU-safe. */
        if (fstatat(dfd, e->d_name, &st, AT_SYMLINK_NOFOLLOW) == 0 &&
            S_ISREG(st.st_mode) && st.st_mtime < cutoff)
            unlinkat(dfd, e->d_name, 0);
    }
    closedir(d);
}

void *log_writer_thread(void *arg) {
    g_db = (ShardDb *)arg;
    int flush_counter = 0;
    while (atomic_load_explicit(&g_log_running, memory_order_acquire) ||
           g_log_head != g_log_tail) {
        pthread_mutex_lock(&g_log_lock);
        while (g_log_head == g_log_tail &&
               atomic_load_explicit(&g_log_running, memory_order_relaxed))
            pthread_cond_wait(&g_log_cond, &g_log_lock);

        /* Batch flush */
        FILE *info_f = NULL, *err_f = NULL, *audit_f = NULL, *slow_f = NULL;
        while (g_log_head != g_log_tail) {
            LogEntry *e = &g_log_ring[g_log_tail];
            FILE **target;
            if (e->is_audit) {
                /* Route to <date>-audit.log, bypassing level filter */
                if (!audit_f) {
                    time_t now2 = time(NULL);
                    struct tm tbuf2; struct tm *t2 = localtime_r(&now2, &tbuf2);
                    char date2[16], path2[PATH_MAX];
                    strftime(date2, sizeof(date2), "%Y-%m-%d", t2);
                    snprintf(path2, sizeof(path2), "%s/%s-audit.log", g_log_dir, date2);
                    audit_f = fopen(path2, "a");
                }
                target = &audit_f;
            } else if (e->is_slow) {
                /* Route to <date>-slow.log — matches the date-prefix
                   convention used by the info / error / audit logs.
                   (Pre-2026.05.9 used the inconsistent `slow-<date>.log`
                   form; ls in $LOG_DIR was ordered weirdly.) */
                if (!slow_f) {
                    time_t now2 = time(NULL);
                    struct tm tbuf2; struct tm *t2 = localtime_r(&now2, &tbuf2);
                    char date2[16], path2[PATH_MAX];
                    strftime(date2, sizeof(date2), "%Y-%m-%d", t2);
                    snprintf(path2, sizeof(path2), "%s/%s-slow.log", g_log_dir, date2);
                    slow_f = fopen(path2, "a");
                }
                target = &slow_f;
            } else {
                /* Normal level-based routing */
                target = (e->level <= 1) ? &err_f : &info_f;
                if (!*target) *target = open_log_for_level(e->level);
            }
            if (*target) fputs(e->msg, *target);
            g_log_tail = (g_log_tail + 1) % LOG_RING_SIZE;
        }
        pthread_mutex_unlock(&g_log_lock);

        if (info_f)  { fflush(info_f);  fclose(info_f);  }
        if (err_f)   { fflush(err_f);   fclose(err_f);   }
        if (audit_f) { fflush(audit_f); fclose(audit_f); }
        if (slow_f)  { fflush(slow_f);  fclose(slow_f);  }

        /* Purge old logs every ~1000 flushes */
        if (++flush_counter % 1000 == 0) purge_old_logs();
    }
    return NULL;
}

void log_init(const char *db_root) {
    /* Use LOG_DIR if configured, otherwise default to $DB_ROOT/logs */
    if (g_log_dir[0] == '\0')
        snprintf(g_log_dir, sizeof(g_log_dir), "%s/logs", db_root);
    mkdirp(g_log_dir);
    atomic_store_explicit(&g_log_running, 1, memory_order_release);
    db_thread_create(&g_log_thread, log_writer_thread, g_db);
    purge_old_logs();
}

void log_shutdown(void) {
    atomic_store_explicit(&g_log_running, 0, memory_order_release);
    pthread_cond_signal(&g_log_cond);
    pthread_join(g_log_thread, NULL);
}

/* pthread_create with 8 MB stack — Linux default size, matches what
   our daemon code paths assume. macOS default is 512 KB which is below
   the db-dirs handler's 512 KB `dirs_copy` stack array alone. Failing
   over to plain pthread_create on attr_init/setstacksize errors keeps
   us correct on exotic platforms; the only known case where 8 MB is
   insufficient is intentional deep recursion (we have none). */
int db_thread_create(pthread_t *tid, void *(*fn)(void *), void *arg) {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0)
        return pthread_create(tid, NULL, fn, arg);
    pthread_attr_setstacksize(&attr, 8 * 1024 * 1024);
    int rc = pthread_create(tid, &attr, fn, arg);
    pthread_attr_destroy(&attr);
    return rc;
}

void log_msg_sub(int level, const char *subsystem, const char *fmt, ...) {
    if (level > g_log_level) return;
    int _running = atomic_load_explicit(&g_log_running, memory_order_relaxed);
    log_handler_fn handler =
        atomic_load_explicit(&g_log_handler, memory_order_acquire);
    const char *labels[] = {"", "ERROR", "WARN", "INFO", "DEBUG"};
    if (level < 1 || level > 4) level = LOG_LVL_INFO;
    const char *sub = subsystem ? subsystem : "unknown";

    time_t now = time(NULL);
    struct tm tbuf; struct tm *t = localtime_r(&now, &tbuf);
    char ts[32];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", t);

    LogEntry entry;
    entry.level    = level;
    entry.is_audit = 0;
    entry.is_slow  = 0;
    int pos = snprintf(entry.msg, sizeof(entry.msg), "%s %s [%s] ",
                       ts, labels[level], sub);
    va_list ap;
    va_start(ap, fmt);
    pos += vsnprintf(entry.msg + pos, sizeof(entry.msg) - pos, fmt, ap);
    va_end(ap);
    if (pos < (int)sizeof(entry.msg) - 1) {
        entry.msg[pos]   = '\n';
        entry.msg[pos+1] = '\0';
    }

    /* Disk writer (daemon mode) always wins when running — matches the
       original mutually-exclusive contract documented on
       shard_db_set_log_handler(). Otherwise a registered handler is the
       sole sink (embedded mode, whether registered before or after
       shard_db_open() returns — see g_log_handler above). If neither is
       present, this is the last resort: an embedded caller that never
       opted into a handler, printed instead of silently dropped or
       written to a file the caller didn't ask for. */
    if (_running) {
        pthread_mutex_lock(&g_log_lock);
        int next = (g_log_head + 1) % LOG_RING_SIZE;
        if (next != g_log_tail) {
            g_log_ring[g_log_head] = entry;
            g_log_head = next;
        }
        pthread_cond_signal(&g_log_cond);
        pthread_mutex_unlock(&g_log_lock);
    } else if (handler) {
        void *ud = atomic_load_explicit(&g_log_handler_ud, memory_order_relaxed);
        handler(level, entry.msg, ud);
    } else {
        fputs(entry.msg, stderr);
    }
}


void log_audit_sub(const char *subsystem, const char *fmt, ...) {
    int _running = atomic_load_explicit(&g_log_running, memory_order_relaxed);
    log_handler_fn handler =
        atomic_load_explicit(&g_log_handler, memory_order_acquire);
    const char *sub = subsystem ? subsystem : "unknown";

    time_t now = time(NULL);
    struct tm tbuf; struct tm *t = localtime_r(&now, &tbuf);
    char ts[32];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", t);

    LogEntry entry;
    entry.level    = LOG_LVL_INFO;   /* for the displayed line shape */
    entry.is_audit = 1;
    entry.is_slow  = 0;
    int pos = snprintf(entry.msg, sizeof(entry.msg), "%s INFO [%s] ", ts, sub);
    va_list ap;
    va_start(ap, fmt);
    pos += vsnprintf(entry.msg + pos, sizeof(entry.msg) - pos, fmt, ap);
    va_end(ap);
    if (pos < (int)sizeof(entry.msg) - 1) {
        entry.msg[pos]   = '\n';
        entry.msg[pos+1] = '\0';
    }

    /* Routing priority — see log_msg_sub above. */
    if (_running) {
        pthread_mutex_lock(&g_log_lock);
        int next = (g_log_head + 1) % LOG_RING_SIZE;
        if (next != g_log_tail) {
            g_log_ring[g_log_head] = entry;
            g_log_head = next;
        }
        pthread_cond_signal(&g_log_cond);
        pthread_mutex_unlock(&g_log_lock);
    } else if (handler) {
        void *ud = atomic_load_explicit(&g_log_handler_ud, memory_order_relaxed);
        handler(5 /* SHARD_DB_LOG_AUDIT */, entry.msg, ud);
    } else {
        fputs(entry.msg, stderr);
    }
}

void log_slow_query(const char *mode, const char *dir,
                    const char *object, const char *query, uint32_t duration_ms) {
    __atomic_add_fetch(&g_slow_query_count, 1, __ATOMIC_RELAXED);

    /* In-memory ring for the /stats endpoint (existing behaviour). The
       query is the full request JSON, truncated to the fixed field — enough
       to capture criteria/order_by/limit for find/count/aggregate searches
       (a huge bulk-insert payload truncates harmlessly). */
    pthread_mutex_lock(&g_slow_query_lock);
    SlowQueryEntry *e = &g_slow_queries[g_slow_query_head];
    e->ts_ms = now_ms();
    e->duration_ms = duration_ms;
    snprintf(e->mode,   sizeof(e->mode),   "%s", mode   ? mode   : "");
    snprintf(e->dir,    sizeof(e->dir),    "%s", dir    ? dir    : "");
    snprintf(e->object, sizeof(e->object), "%s", object ? object : "");
    snprintf(e->query,  sizeof(e->query),  "%s", query  ? query  : "");
    g_slow_query_head = (g_slow_query_head + 1) % SLOW_QUERY_RING;
    pthread_mutex_unlock(&g_slow_query_lock);

    /* File log via shared ring buffer (replaces the previous direct
       fopen+fprintf path).  is_slow=1 routes to slow-<date>.log via
       the drain thread; bypasses LOG_LEVEL because the SLOW_QUERY_MS
       threshold is the filter. */
    int _running = atomic_load_explicit(&g_log_running, memory_order_relaxed);
    log_handler_fn handler =
        atomic_load_explicit(&g_log_handler, memory_order_acquire);
    time_t now = time(NULL);
    struct tm tbuf; struct tm *t = localtime_r(&now, &tbuf);
    char ts[32];
    strftime(ts, sizeof(ts), "%Y-%m-%d %H:%M:%S", t);

    LogEntry entry;
    entry.level    = LOG_LVL_INFO;
    entry.is_audit = 0;
    entry.is_slow  = 1;
    snprintf(entry.msg, sizeof(entry.msg),
             "%s INFO [slow] %ums mode=%s dir=%s object=%s query=%.500s\n",
             ts, duration_ms,
             mode   ? mode   : "",
             dir    ? dir    : "",
             object ? object : "",
             query  ? query  : "");

    /* Routing priority — see log_msg_sub above. */
    if (_running) {
        pthread_mutex_lock(&g_log_lock);
        int next2 = (g_log_head + 1) % LOG_RING_SIZE;
        if (next2 != g_log_tail) {
            g_log_ring[g_log_head] = entry;
            g_log_head = next2;
        }
        pthread_cond_signal(&g_log_cond);
        pthread_mutex_unlock(&g_log_lock);
    } else if (handler) {
        void *ud = atomic_load_explicit(&g_log_handler_ud, memory_order_relaxed);
        handler(6 /* SHARD_DB_LOG_SLOW */, entry.msg, ud);
    } else {
        fputs(entry.msg, stderr);
    }
}

/* Records one commit's lock-hold duration into the aggregate durability
   stats (see docs/plans/2026-07-24-durability-write-ordering.md, lock-hold
   budget section) and, if it exceeds SLOW_QUERY_MS, emits a WARN log line
   distinct from the whole-request slow-query log. t0_us must come from
   now_us(). */
void commit_lock_hold_record(uint64_t t0_us, const char *dir, const char *object) {
    uint64_t dt_us = now_us() - t0_us;
    if (!g_db) return;
    __atomic_add_fetch(&g_commit_count, 1, __ATOMIC_RELAXED);
    __atomic_add_fetch(&g_commit_lock_hold_us_total, dt_us, __ATOMIC_RELAXED);
    if (g_slow_query_ms > 0 && dt_us > (uint64_t)g_slow_query_ms * 1000) {
        LOG_WARN(LOG_SUB_DURABILITY,
                 "slow commit lock-hold: %llums dir=%s object=%s",
                 (unsigned long long)(dt_us / 1000),
                 dir ? dir : "", object ? object : "");
    }
}

int load_db_root(char *out, size_t outlen) {
    FILE *f = fopen_shed("db.env", "r");
    if (!f) { fprintf(stderr, "Error: db.env not found\n"); return -1; }
    char line[PATH_MAX + 64];
    int found_root = 0;
#ifdef TEST_BUILD
    /* Reset the startup-only bitmap-cache test override before parsing. An
     * EBUSY here means a cache is already live: ordinary reentrant config
     * loads leave the live cache (and override) unchanged. */
    (void)bm_test_set_cache_cap(0);
#endif
    while (fgets(line, sizeof(line), f)) {
        char *p = line;
        if (strncmp(p, "export ", 7) == 0) p += 7;
        if (strncmp(p, "DB_ROOT=", 8) == 0) {
            p += 8;
            if (*p == '"') p++;
            char *end = p + strlen(p) - 1;
            while (end > p && (*end == '\n' || *end == '\r' || *end == '"')) *end-- = '\0';
            snprintf(out, outlen, "%s", p);
            if (g_db) snprintf(g_db_root, sizeof(g_db_root), "%s", p);
            found_root = 1;
        } else if (strncmp(p, "TIMEOUT=", 8) == 0) {
            if (g_db) g_timeout = (uint32_t)atoi(p + 8);
        } else if (strncmp(p, "PORT=", 5) == 0) {
            if (g_db) g_port = atoi(p + 5);
#ifdef TEST_BUILD
        } else if (strncmp(p, "INDEXED_ABORT_FAIL_AFTER=", 25) == 0) {
            index_test_abort_fail_after(atoi(p + 25));
        } else if (strncmp(p, "INDEX_TEST_FAIL_NEXT_BUILD=", 27) == 0) {
            /* Test-only knob: the next checked reindex build fails with
               this errno before touching any index file (one-shot per
               process). Not a documented production setting. */
            index_test_fail_next_build(atoi(p + 27));
        } else if (strncmp(p, "REBUILD_TEST_SKIP_FIELDS_PREFLIGHT=", 35) == 0) {
            /* Test-only knob: disables the per-command fields.conf preflights
               so tests reach the rebuild_txn_begin backstop. */
            rebuild_test_skip_fields_preflight(atoi(p + 35));
        } else if (strncmp(p, "SCHEMA_TEST_FAIL_PUBLISH=", 25) == 0) {
            /* Test-only knob; not a documented production setting.
               <which>:<errno>:<skip>:<n>, which in fields|index|sync (each
               kind has its own call counter): fail the next n fields.conf /
               index.conf publishes after skipping `skip` of them, or (sync)
               make index.conf publishes report "parent sync unconfirmed". */
            char which[16];
            int ferr = 0, fskip = 0, fn = 0;
            if (sscanf(p + 25, "%15[a-z]:%d:%d:%d", which, &ferr, &fskip, &fn) == 4) {
                int w = !strcmp(which, "fields") ? 1 : !strcmp(which, "index") ? 2 :
                        !strcmp(which, "sync") ? 3 : 0;
                if (w) schema_test_set_publish_fail(w, ferr, fskip, fn);
            }
        } else if (strncmp(p, "RESHARD_TEST_COUNT_SCALE=", 25) == 0) {
            /* Test-only knob; not a documented production setting. The live
               count is multiplied by this before the reshard sizing table
               is consulted, so tests cross a band with a small seed. */
            reshard_test_set_count_scale(atoll(p + 25));
        } else if (strncmp(p, "REBUILD_TEST_FREE_BYTES=", 24) == 0) {
            /* Test-only knob; not a documented production setting. > 0
               overrides the free bytes the rebuild space preflight sees. */
            rebuild_test_set_free_bytes(atoll(p + 24));
        } else if (strncmp(p, "REBUILD_TXN_TEST_COMMIT_SYNC_FAIL=", 34) == 0) {
            /* Test-only knob; not a documented production setting. One-shot:
               the next rebuild-transaction commit reports its directory sync
               as failed with this errno. */
            rebuild_txn_test_commit_sync_fail(atoi(p + 34));
        } else if (strncmp(p, "REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA=", 39) == 0) {
            /* Test-only knob; not a documented production setting. Every
               rebuild-transaction rollback fails with this errno once the
               live data/ is back in place (0 disarms). */
            rebuild_txn_test_abort_fail_after_data(atoi(p + 39));
        } else if (strncmp(p, "BMFIX_REPAIR_TEST_FAIL_NEXT=", 28) == 0) {
            /* Test-only knob: the next bmfix startup bitmap repair fails
               with this errno before touching any index file (one-shot
               per process; consumed only by bitmap_rebuild_shards_durable,
               independent of INDEX_TEST_FAIL_NEXT_BUILD). Not a documented
               production setting. */
            index_test_bmfix_repair_fail_next(atoi(p + 28));
        } else if (strncmp(p, "BT_TEST_EXIT_AT=", 16) == 0) {
            /* Test-only knob: _exit(137) at a btree edit point,
               "<point>[:<skip>]" (see btree_test_exit_at). Not a documented
               production setting. */
            int pt = atoi(p + 16);
            const char *colon = strchr(p + 16, ':');
            btree_test_exit_at(pt, colon ? atoi(colon + 1) : 0);
        } else if (strncmp(p, "BTHEAL_TEST_FAIL_FLAG_WRITE=", 28) == 0) {
            /* Test-only knob: the btree-heal flag write fails with this
               errno (0 disarms). Not a documented production setting. */
            btheal_test_fail_flag_write(atoi(p + 28));
        } else if (strncmp(p, "BTHEAL_TEST_BACKOFF_MS=", 23) == 0) {
            /* Test-only knob: fixed initial runtime-heal backoff in ms, set
               before startup creates entries (0 = default). Not a documented
               production setting. */
            btheal_test_set_backoff_ms(atoi(p + 23));
        } else if (strncmp(p, "BTHEAL_TEST_FAIL_FLAG_REMOVE=", 29) == 0) {
            /* Test-only knob: the next N btree-heal flag removals fail after
               the unlink (0 disarms). Not a documented production setting. */
            btheal_test_fail_flag_remove_n(atoi(p + 29));
        } else if (strncmp(p, "BTHEAL_TEST_FAIL_HEAL=", 22) == 0) {
            /* Test-only knob: the startup btree rebuild fails with this
               errno (0 disarms). Not a documented production setting. */
            btheal_test_fail_heal(atoi(p + 22));
        } else if (strncmp(p, "BT_TEST_FAIL_RESERVE=", 21) == 0) {
            /* Test-only knob: index reservations fail with ENOSPC after N
               succeed. Not a documented production setting. */
            btree_test_fail_reserve(atoi(p + 21));
        } else if (strncmp(p, "INDEX_TEST_FAIL_SPILL=", 22) == 0) {
            /* Test-only knob: index build spill files fail at 1=create or
               2=write. Not a documented production setting. */
            index_test_spill_write_fail(atoi(p + 22));
        } else if (strncmp(p, "BT_TEST_PUBLISH_FAIL_STAGE=", 27) == 0) {
            /* Test-only knob: fails the next btree replacement publication
               at 1=pre-rename or 2=post-rename parent-durability reporting
               (daemon-level — arms the seam the in-process cases set via
               btree_test_publish_fail_stage). Not a documented production
               setting. */
            btree_test_publish_fail_stage(atoi(p + 27));
        } else if (strncmp(p, "SCHEMA_CONF_TEST_FSYNC_FAIL_CALL=", 33) == 0) {
            /* Test-only knob; not a documented production setting. */
            schema_conf_test_fsync_fail_call(atoi(p + 33));
        } else if (strncmp(p, "DROP_TEST_EXIT_AFTER_STEP=", 26) == 0) {
            /* Test-only knob; not a documented production setting. */
            drop_test_exit_after_step(atoi(p + 26));
        } else if (strncmp(p, "DROP_TEST_FAIL_STEP=", 20) == 0) {
            /* Test-only knob; comma list of drop-object steps to fail. */
            drop_test_fail_steps(p + 20);
        } else if (strncmp(p, "FINALIZE_TEST_FAIL_AFTER_KF=", 28) == 0) {
            /* Test-only knob; not a documented production setting. */
            slotcask_test_finalize_fail_after_kf(atoi(p + 28));
        } else if (strncmp(p, "RES_MAP_TEST_FAIL_NEXT=", 23) == 0) {
            /* Test-only knob; not a documented production setting.
               ENG-6: one-shot reservation-map calloc failure. */
            slotcask_test_res_map_fail_next(atoi(p + 23));
        } else if (strncmp(p, "APPLY_WINDOW_TEST_FAIL_NEXT=", 28) == 0) {
            /* Test-only knob; not a documented production setting.
               ENG-2: one-shot bulk apply-window failure after consuming
               its staged state. */
            bulk_ins_test_apply_window_fail_next(atoi(p + 28));
        } else if (strncmp(p, "INS_APPLY_COMMIT_TEST_FAIL_NEXT=", 32) == 0) {
            /* Test-only knob; not a documented production setting.
               ENG-2: one-shot single-record apply-commit failure after
               consuming its staged state. */
            v2_insert_test_apply_commit_fail_next(atoi(p + 32));
#endif
        } else if (strncmp(p, "LOG_DIR=", 8) == 0) {
            p += 8;
            if (*p == '"' || *p == '\'') p++;
            char *end2 = p + strlen(p) - 1;
            while (end2 > p && (*end2 == '\n' || *end2 == '\r' || *end2 == '"' || *end2 == '\'')) *end2-- = '\0';
            snprintf(g_log_dir, sizeof(g_log_dir), "%s", p);
        } else if (strncmp(p, "LOG_LEVEL=", 10) == 0) {
            if (g_db) g_log_level = atoi(p + 10);
        } else if (strncmp(p, "LOG_RETAIN_DAYS=", 16) == 0) {
            if (g_db) g_log_retain_days = atoi(p + 16);
        } else if (strncmp(p, "BULK_COMMIT_WINDOW=", 19) == 0) {
            char *v = p + 19;
            int n = 0;
            if (parse_bulk_commit_window(v, &n) == 0) {
                if (g_db) g_bulk_commit_window = n;
            } else {
                fprintf(stderr,
                        "config: BULK_COMMIT_WINDOW=\"%.*s\" must be an integer "
                        "in [16,16384]; keeping current value (%d)\n",
                        (int)strcspn(v, "\r\n"), v,
                        g_db ? g_bulk_commit_window : 1024);
            }
        } else if (strncmp(p, "INDEX_PAGE_SIZE=", 16) == 0) {
            int ps = 4096, warn = 0;
            int valid = index_page_size_parse(p + 16, &ps, &warn);
            if (warn && g_db) {
                int kept = valid ? ps : g_index_page_size;
                fprintf(stderr,
                        "config: INDEX_PAGE_SIZE=\"%.*s\" is out of range or has "
                        "trailing text; keeping %d\n",
                        (int)strcspn(p + 16, "\r\n"), p + 16, kept);
            }
            if (valid && g_db) g_index_page_size = ps;
        } else if (strncmp(p, "THREADS=", 8) == 0) {
            g_max_threads = atoi(p + 8);
        } else if (strncmp(p, "IO_THREADS=", 11) == 0) {
            if (g_db) g_io_threads = atoi(p + 11);
        } else if (strncmp(p, "POOL_CHUNK=", 11) == 0) {
            g_pool_chunk = atoi(p + 11);
        } else if (strncmp(p, "WORKERS=", 8) == 0) {
            if (g_db) g_workers = atoi(p + 8);
        } else if (strncmp(p, "GLOBAL_LIMIT=", 13) == 0) {
            if (g_db) g_global_limit = atoi(p + 13);
        } else if (strncmp(p, "MAX_CONCURRENT_QUERIES=", 23) == 0) {
            if (g_db) {
                g_max_concurrent_queries = atoi(p + 23);
                if (g_max_concurrent_queries < 0) g_max_concurrent_queries = 0;
            }
        } else if (strncmp(p, "IDLE_TIMEOUT_SEC=", 17) == 0) {
            long n = atol(p + 17);
            if (n >= 0 && n <= 86400 && g_db) g_idle_timeout_sec = (int)n;
        } else if (strncmp(p, "HANDSHAKE_TIMEOUT_SEC=", 22) == 0) {
            long n = atol(p + 22);
            if (n >= 0 && n <= 3600 && g_db) g_handshake_timeout_sec = (int)n;
        } else if (strncmp(p, "MAX_REQUEST_SIZE=", 17) == 0) {
            int sz = atoi(p + 17);
            if (sz >= 1024 && g_db) g_max_request_size = sz;
        } else if (strncmp(p, "FCACHE_MAX=", 11) == 0) {
            int n = atoi(p + 11);
            if (n == 4096 || n == 8192 || n == 12288 || n == 16384) {
                if (g_db) g_fcache_cap = n;
            } else {
                fprintf(stderr,
                    "config: FCACHE_MAX=%d is not in {4096, 8192, 12288, 16384}; "
                    "falling back to default 4096.\n", n);
                if (g_db) g_fcache_cap = 4096;
            }
            if (g_db) g_btcache_cap = g_fcache_cap / 4;
        } else if (strncmp(p, "BT_CACHE_MAX=", 13) == 0) {
            if (g_db) fprintf(stderr,
                "config: BT_CACHE_MAX is no longer configurable as of 2026.05.1 — "
                "it is derived as FCACHE_MAX/4. Setting ignored.\n");
        } else if (strncmp(p, "QUERY_BUFFER_MB=", 16) == 0) {
            long mb = atol(p + 16);
            if (mb >= 1 && mb <= 1048576 && g_db)
                g_query_buffer_max_bytes = (size_t)mb * 1024 * 1024;
        } else if (strncmp(p, "INDEX_BUILD_BUDGET_MB=", 22) == 0) {
            long mb = atol(p + 22);
            if (mb >= 64 && mb <= 1048576 && g_db)
                g_index_build_budget_bytes = (size_t)mb * 1024 * 1024;
        } else if (strncmp(p, "DISABLE_LOCALHOST_TRUST=", 24) == 0) {
            if (g_db) g_disable_localhost_trust = (atoi(p + 24) != 0);
        } else if (strncmp(p, "TOKEN_CAP=", 10) == 0) {
            int n = atoi(p + 10);
            if (n >= 64 && n <= 1048576 && g_db) g_token_cap = n;
        } else if (strncmp(p, "SLOW_QUERY_MS=", 14) == 0) {
            int n = atoi(p + 14);
            if (g_db) {
                if (n == 0) {
                    g_slow_query_ms = 0;       /* explicit disable */
                } else {
                    if (n < 100) n = 100;      /* floor: prevents log spam */
                    if (n > 600000) n = 600000;
                    g_slow_query_ms = n;
                }
            }
        } else if (strncmp(p, "RANDOM_SEQ_COST_RATIO=", 22) == 0) {
            int n = atoi(p + 22);
            if (n < 1)   n = 1;
            if (n > 100) n = 100;
            if (g_db) g_random_seq_ratio = n;
        } else if (strncmp(p, "VACUUM_RECOMMEND_TOMBSTONE_PCT=", 31) == 0) {
            int n = atoi(p + 31);
            if (n >= 1 && n <= 100 && g_db) g_vacuum_recommend_pct = n;
        } else if (strncmp(p, "VACUUM_RECOMMEND_MIN_DELETED=", 29) == 0) {
            int n = atoi(p + 29);
            if (n >= 0 && g_db) g_vacuum_recommend_min_deleted = n;
        } else if (strncmp(p, "AUTO_VACUUM=", 12) == 0) {
            if (g_db) g_auto_vacuum_enable = (atoi(p + 12) != 0);
        } else if (strncmp(p, "AUTO_VACUUM_INTERVAL_SEC=", 25) == 0) {
            int n = atoi(p + 25);
            if (n >= 60 && g_db) g_auto_vacuum_interval_sec = n; /* 1-min floor */
        } else if (strncmp(p, "AUTO_RESHARD_ENABLE=", 20) == 0) {
            if (g_db) g_auto_reshard_enable = (atoi(p + 20) != 0);
        } else if (strncmp(p, "AUTO_RESHARD_HOUR=", 18) == 0) {
            char *v = p + 18;
            char *e = v + strlen(v) - 1;
            while (e >= v && (*e == '\n' || *e == '\r' || *e == ' ')) *e-- = '\0';
            char *endp = NULL;
            long n = strtol(v, &endp, 10);
            if (endp == v || *endp != '\0' || n < 0 || n > 23) {
                fprintf(stderr,
                    "config: AUTO_RESHARD_HOUR=\"%s\" is not a valid hour (0-23); "
                    "keeping current value (%d)\n",
                    v, g_db ? g_auto_reshard_hour : 3);
            } else if (g_db) {
                g_auto_reshard_hour = (int)n;
            }
        } else if (strncmp(p, "AUTO_RESHARD_THROTTLE_MS=", 26) == 0) {
            int n = atoi(p + 26);
            if (n >= 0 && g_db) g_auto_reshard_throttle_ms = n;
        } else if (strncmp(p, "KFCACHE_TEST_HOLD_MS=", 21) == 0) {
            /* Test-only knob (widens kfcache_invalidate_prefix's hold window
               deterministically for the shutdown-race regression test). Not
               a documented production setting — do not add to
               configuration.md. */
            int n = atoi(p + 21);
            if (n >= 0 && g_db) g_kfcache_test_hold_ms = n;
        } else if (strncmp(p, "WARMUP_TEST_DELAY_MS=", 21) == 0) {
            /* Test-only knob (widens warmup_kf_task_fn's objlock-held
               window deterministically for the warmup-vs-vacuum UAF
               regression test). Not a documented production setting —
               do not add to configuration.md. */
            int n = atoi(p + 21);
            if (n >= 0 && g_db) g_warmup_test_delay_ms = n;
        } else if (strncmp(p, "WARMUP_TEST_PRELOCK_DELAY_MS=", 29) == 0) {
            /* Test-only knob (widens the gap between a WarmupKfTask being
               dispatched and warmup_kf_task_fn taking its objlock_rdlock,
               with NO lock held during the wait) deterministically for the
               no-overlap warmup-vs-vacuum regression test: proves the fix
               is safe even when a rebuild acquires+releases its wrlock
               entirely before this task ever attempts to lock anything.
               Not a documented production setting — do not add to
               configuration.md. */
            int n = atoi(p + 29);
            if (n >= 0 && g_db) g_warmup_test_prelock_delay_ms = n;
#ifdef TEST_BUILD
        } else if (strncmp(p, "KF_TEST_INITIAL_SLOTS=", 22) == 0) {
            /* TEST_BUILD-only: persists the W1 kf-tier seam across daemon
               restarts (the control channel only reaches a running daemon),
               so crash tests can reopen grown shards under the same tier. */
            extern _Atomic size_t g_shard_test_kf_initial_slots;
            long n = atol(p + 22);
            if (n > 0) atomic_store(&g_shard_test_kf_initial_slots, (size_t)n);
        } else if (strncmp(p, "BM_TEST_CACHE_CAP=", 18) == 0) {
            /* TEST_BUILD-only startup seam for the bitmap-cache lock-error
               regression cases: accepts exactly 16 (→ 32 hash slots, 16-entry
               eviction threshold). Not a documented production setting; the
               production parser neither changes BT_CACHE_MAX nor exposes any
               operational override. An explicit value after cache
               initialization is an error; malformed values are rejected. */
            char *v = p + 18;
            v[strcspn(v, "\r\n")] = '\0';
            if (strcmp(v, "16") == 0) {
                if (bm_test_set_cache_cap(16) != 0)
                    fprintf(stderr,
                            "config: BM_TEST_CACHE_CAP=16 rejected (%s); "
                            "keeping default bitmap cache capacity\n",
                            strerror(errno));
            } else {
                fprintf(stderr,
                        "config: BM_TEST_CACHE_CAP=\"%s\" unsupported (only "
                        "16 is valid); keeping default bitmap cache capacity\n",
                        v);
            }
#endif
        } else if (strncmp(p, "SCHEMA_WRLOCK_TEST_DELAY_MS=", 28) == 0) {
            /* Test-only knob (widens dispatch_json_query's schema-mode
               objlock_wrlock-held window and publishes a synchronous marker
               for the NQL-vs-JSON lock-contention and backup-fence regression tests). Not a
               documented production setting — do not add to
               configuration.md. */
            int n = atoi(p + 28);
            if (n >= 0 && g_db) g_schema_wrlock_test_delay_ms = n;
        } else if (strncmp(p, "REBUILD_TEST_PAUSE_PHASE=", 25) == 0) {
            char *v = p + 25;
            v[strcspn(v, "\r\n")] = '\0';
            if (strcmp(v, "after-stage") == 0 ||
                strcmp(v, "after-walk") == 0 ||
                strcmp(v, "after-metadata") == 0 ||
                strcmp(v, "after-indexes") == 0 ||
                strcmp(v, "after-commit") == 0) {
                if (g_db) snprintf(g_rebuild_test_pause_phase,
                                   sizeof(g_rebuild_test_pause_phase), "%s", v);
            } else {
                fprintf(stderr,
                        "config: invalid REBUILD_TEST_PAUSE_PHASE=%s; hook disabled\n",
                        v);
                if (g_db) g_rebuild_test_pause_phase[0] = '\0';
            }
        } else if (strncmp(p, "REBUILD_TEST_PAUSE_MS=", 22) == 0) {
            char *end = NULL;
            long n = strtol(p + 22, &end, 10);
            while (end && (*end == ' ' || *end == '\r' || *end == '\n')) end++;
            if (!end || end == p + 22 || *end != '\0' || n < 0 ||
                n > INT_MAX) {
                fprintf(stderr,
                        "config: invalid REBUILD_TEST_PAUSE_MS; hook disabled\n");
                if (g_db) g_rebuild_test_pause_ms = 0;
            } else if (g_db) {
                g_rebuild_test_pause_ms = (int)n;
            }
        } else if (strncmp(p, "DURABILITY_TEST_PAUSE_PHASE=", 28) == 0) {
            /* Test-only knob (fires durability_test_pause at the named
               commit-window phase — e.g. "update-after-kf-sync",
               "compact-after-recipient-sync"). Not a documented production
               setting — do not add to configuration.md. */
            char *v = p + 28;
            v[strcspn(v, "\r\n")] = '\0';
            if (g_db) snprintf(g_durability_test_pause_phase,
                               sizeof(g_durability_test_pause_phase), "%s", v);
        } else if (strncmp(p, "DURABILITY_TEST_PAUSE_MS=", 25) == 0) {
            char *end = NULL;
            long n = strtol(p + 25, &end, 10);
            while (end && (*end == ' ' || *end == '\r' || *end == '\n')) end++;
            if (!end || end == p + 25 || *end != '\0' || n < 0 ||
                n > INT_MAX) {
                fprintf(stderr,
                        "config: invalid DURABILITY_TEST_PAUSE_MS; hook disabled\n");
                if (g_db) g_durability_test_pause_ms = 0;
            } else if (g_db) {
                g_durability_test_pause_ms = (int)n;
            }
        } else if (strncmp(p, "WARMUP=", 7) == 0) {
            if (g_db) {
                char *v = p + 7;
                v[strcspn(v, "\r\n")] = '\0';
                if (strcmp(v, "async") == 0 || strcmp(v, "sync") == 0 ||
                    strcmp(v, "off") == 0) {
                    strncpy(g_warmup_mode, v, sizeof(g_warmup_mode) - 1);
                    g_warmup_mode[sizeof(g_warmup_mode) - 1] = '\0';
                    g_db->warmup_explicit = 1;
                }
            }
        } else if (strncmp(p, "TLS_ENABLE=", 11) == 0) {
            if (g_db) g_tls_enable = (atoi(p + 11) != 0);
        } else if (strncmp(p, "TLS_SKIP_VERIFY=", 16) == 0) {
            if (g_db) g_tls_skip_verify = (atoi(p + 16) != 0);
        } else if ((strncmp(p, "TLS_CERT=", 9) == 0 ||
                    strncmp(p, "TLS_KEY=", 8) == 0 ||
                    strncmp(p, "TLS_CA=", 7) == 0) && g_db) {
            char *dst = NULL;
            size_t cap = 0;
            const char *vp;
            if      (strncmp(p, "TLS_CERT=", 9) == 0) { dst = g_tls_cert; cap = sizeof(g_tls_cert); vp = p + 9; }
            else if (strncmp(p, "TLS_KEY=",  8) == 0) { dst = g_tls_key;  cap = sizeof(g_tls_key);  vp = p + 8; }
            else                                       { dst = g_tls_ca;   cap = sizeof(g_tls_ca);   vp = p + 7; }
            if (*vp == '"' || *vp == '\'') vp++;
            char tmp[PATH_MAX];
            snprintf(tmp, sizeof(tmp), "%s", vp);
            char *end3 = tmp + strlen(tmp) - 1;
            while (end3 > tmp && (*end3 == '\n' || *end3 == '\r' || *end3 == '"' || *end3 == '\'')) *end3-- = '\0';
            snprintf(dst, cap, "%s", tmp);
        }
    }
    fclose(f);
    if (!found_root) { fprintf(stderr, "Error: DB_ROOT not found in db.env\n"); return -1; }
    /* Default LOG_DIR to $DB_ROOT/logs if not set */
    if (g_log_dir[0] == '\0')
        snprintf(g_log_dir, sizeof(g_log_dir), "%s/logs", out);
    return 0;
}

/* ========== String hash set (reusable) ========== */

static uint32_t str_hash(const char *s) {
    uint32_t h = 5381;
    while (*s) h = h * 33 + (unsigned char)*s++;
    return h;
}

/* ========== dirs.conf — allowed tenant directories ========== */

/* DIRS_BUCKETS defined in types.h; g_dirs* moved to ShardDb struct */

void load_dirs(void) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/dirs.conf", g_db_root);
    FILE *f = fopen_shed(path, "r");
    if (!f) return;
    pthread_mutex_lock(&g_dirs_lock);
    memset(g_dirs_used, 0, sizeof(g_dirs_used));
    g_dirs_count = 0;
    char line[256];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\n")] = '\0';
        if (line[0] == '\0' || line[0] == '#') continue;
        uint32_t idx = str_hash(line) % DIRS_BUCKETS;
        for (int i = 0; i < DIRS_BUCKETS; i++) {
            int slot = (idx + i) % DIRS_BUCKETS;
            if (!g_dirs_used[slot]) {
                strncpy(g_dirs[slot], line, 255);
                g_dirs[slot][255] = '\0';
                g_dirs_used[slot] = 1;
                g_dirs_count++;
                break;
            }
        }
    }
    fclose(f);
    pthread_mutex_unlock(&g_dirs_lock);
}

int is_valid_dir(const char *dir) {
    if (!dir || !dir[0]) return 0;
    pthread_mutex_lock(&g_dirs_lock);
    uint32_t idx = str_hash(dir) % DIRS_BUCKETS;
    for (int i = 0; i < DIRS_BUCKETS; i++) {
        int slot = (idx + i) % DIRS_BUCKETS;
        if (!g_dirs_used[slot]) { pthread_mutex_unlock(&g_dirs_lock); return 0; }
        if (strcmp(g_dirs[slot], dir) == 0) { pthread_mutex_unlock(&g_dirs_lock); return 1; }
    }
    pthread_mutex_unlock(&g_dirs_lock);
    return 0;
}

/* Validate a tenant dir name: no path separators, no control chars, no
   leading dot or "..", reasonable length. Mirrors is_valid_dir's contract
   so add-dir can't sneak a malicious value past is_valid_dir later. */
int dir_name_ok(const char *dir) {
    if (!dir || !dir[0]) return 0;
    size_t L = strlen(dir);
    if (L > 64) return 0;
    if (dir[0] == '.' || dir[0] == '/') return 0;
    for (const char *p = dir; *p; p++) {
        unsigned char c = (unsigned char)*p;
        if (c < 32) return 0;
        if (c == '/' || c == '\\' || c == ':' || c == '*' || c == '?' ||
            c == '"' || c == '<' || c == '>' || c == '|') return 0;
    }
    if (strstr(dir, "..")) return 0;
    return 1;
}

/* Stricter rules for NEW tenants only (docs/plans/2026-12-15-audit-slice7-fixes.md
   D4/D5). dir_name_ok also validates names read back from schema lines at
   startup, so it stays a pure path-safety check; this adds what the startup
   loaders treat specially: leading/trailing whitespace (the parsers strip
   it), a leading '#' (comment), and names that collide with files the
   daemon keeps at the DB root (the root scan would opendir() a file and
   refuse to start). Returns NULL when fine, else a static reason. */
static const char *dir_name_new_reason(const char *db_root, const char *dir) {
    size_t L = strlen(dir);
    if (dir[0] == ' ' || dir[0] == '\t' || dir[L - 1] == ' ' || dir[L - 1] == '\t')
        return "leading or trailing whitespace";
    if (dir[0] == '#') return "leading '#'";
    static const char *const reserved[] = {
        "tokens.conf", "schema.conf", "schema.conf.lock", "dirs.conf",
        "dirs.conf.new", "allowed_ips.conf", "db.env", "shard-db.pid", "logs",
    };
    for (size_t i = 0; i < sizeof(reserved) / sizeof(reserved[0]); i++) {
        size_t rl = strlen(reserved[i]);
        if (strcasecmp(dir, reserved[i]) == 0) return "reserved name";
        if (strncasecmp(dir, reserved[i], rl) == 0 && strncmp(dir + rl, ".tmp.", 5) == 0)
            return "reserved name";
    }
    /* A log directory directly under the root is a root entry too. */
    char lbuf[PATH_MAX];
    snprintf(lbuf, sizeof(lbuf), "%s", g_log_dir);
    size_t ll = strlen(lbuf);
    while (ll > 1 && lbuf[ll - 1] == '/') lbuf[--ll] = '\0';
    char *slash = strrchr(lbuf, '/');
    if (slash && slash[1]) {
        *slash = '\0';
        char rbuf[PATH_MAX];
        snprintf(rbuf, sizeof(rbuf), "%s", db_root);
        size_t rl = strlen(rbuf);
        while (rl > 1 && rbuf[rl - 1] == '/') rbuf[--rl] = '\0';
        if (strcmp(lbuf, rbuf) == 0 && strcasecmp(dir, slash + 1) == 0)
            return "reserved name";
    }
    return NULL;
}

/* Roll back a tenant directory that dirs_add itself just created. Removes it
   relative to an fd on db_root with AT_REMOVEDIR, never by a path that was
   stat'ed earlier: only an (empty) directory named `dir` directly under
   db_root can be removed, so a swapped-in symlink, file or populated tree is
   left alone (rmdir/unlinkat refuse them). Best-effort. */
static void dirs_add_rollback(const char *db_root, const char *dir) {
    int rfd = open_shed(db_root, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (rfd < 0) return;
    (void)unlinkat(rfd, dir, AT_REMOVEDIR);
    close(rfd);
}

/* Add a new tenant dir. Returns 0 on success, 1 if already exists, negative
   on refusal (see the types.h contract). Persists to dirs.conf and creates
   the on-disk subdirectory. Everything that touches the filesystem runs
   before the name is registered or appended, because startup refuses the
   whole instance when a registered tenant is not an openable directory or
   holds objects with no schema.conf entry. */
int dirs_add(const char *db_root, const char *dir, char *why, size_t whysz) {
    if (why && whysz) why[0] = '\0';
    if (!dir_name_ok(dir)) return -2;
    if (is_valid_dir(dir)) return 1;   /* already registered */

    const char *reason = dir_name_new_reason(db_root, dir);
    if (reason) {
        if (why && whysz) snprintf(why, whysz, "%s", reason);
        return -2;
    }

    char dir_path[PATH_MAX];
    snprintf(dir_path, sizeof(dir_path), "%s/%s", db_root, dir);
    /* EEXIST is benign — admin re-add of an existing tenant. */
    int created = 0;
    if (mkdir(dir_path, 0755) == 0) created = 1;
    else if (errno != EEXIST) {
        if (why && whysz) snprintf(why, whysz, "cannot create tenant directory: %s", strerror(errno));
        return -3;
    }
    struct stat tst;
    if (stat(dir_path, &tst) != 0 || !S_ISDIR(tst.st_mode)) {
        if (why && whysz) snprintf(why, whysz, "%s is not a directory", dir);
        if (created) dirs_add_rollback(db_root, dir);
        return -3;
    }

    /* Objects already on disk need schema.conf entries (startup's exact rule:
       a non-dot entry with a data/ directory and no entry in schema.conf). */
    StartupSchemaEntry *ents = NULL;
    size_t nents = 0;
    if (startup_read_schema(db_root, &ents, &nents) != 0) {
        if (why && whysz) snprintf(why, whysz, "cannot read schema.conf");
        if (created) dirs_add_rollback(db_root, dir);
        return -3;
    }
    DIR *td = opendir_shed(dir_path);
    if (!td) {
        if (why && whysz) snprintf(why, whysz, "cannot open tenant directory: %s", strerror(errno));
        free(ents);
        if (created) dirs_add_rollback(db_root, dir);
        return -3;
    }
    char missing[512];
    missing[0] = '\0';
    size_t mlen = 0;
    int nmissing = 0;
    struct dirent *oe;
    for (errno = 0; (oe = readdir(td)); errno = 0) {
        if (oe->d_name[0] == '.') continue;
        char data_dir[PATH_MAX];
        snprintf(data_dir, sizeof(data_dir), "%s/%s/data", dir_path, oe->d_name);
        struct stat dst;
        if (stat(data_dir, &dst) == 0 && S_ISDIR(dst.st_mode) &&
            !startup_find_schema(ents, nents, dir, oe->d_name)) {
            nmissing++;
            int w = snprintf(missing + mlen, sizeof(missing) - mlen, "%s%s",
                             mlen ? ", " : "", oe->d_name);
            if (w > 0 && mlen + (size_t)w < sizeof(missing)) mlen += (size_t)w;
        }
    }
    int walk_errno = errno;
    closedir(td);
    free(ents);
    if (walk_errno != 0) {
        if (why && whysz) snprintf(why, whysz, "cannot read tenant directory: %s", strerror(walk_errno));
        return -3;
    }
    if (nmissing) {
        if (why && whysz)
            snprintf(why, whysz, "objects without schema.conf entries: %s", missing);
        return -4;
    }

    pthread_mutex_lock(&g_dirs_lock);
    uint32_t idx = str_hash(dir) % DIRS_BUCKETS;
    int free_slot = -1;
    for (int i = 0; i < DIRS_BUCKETS; i++) {
        int slot = (idx + i) % DIRS_BUCKETS;
        if (!g_dirs_used[slot]) { if (free_slot < 0) free_slot = slot; break; }
        if (strcmp(g_dirs[slot], dir) == 0) {
            pthread_mutex_unlock(&g_dirs_lock);
            return 1;  /* registered concurrently */
        }
    }
    if (free_slot < 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "dirs_add: no free slot for dir [%s]; DIRS_BUCKETS (%d) exhausted", dir, DIRS_BUCKETS);
        pthread_mutex_unlock(&g_dirs_lock); return -1;
    }
    strncpy(g_dirs[free_slot], dir, 255);
    g_dirs[free_slot][255] = '\0';
    g_dirs_used[free_slot] = 1;
    g_dirs_count++;

    /* Append to dirs.conf. A failed append unregisters the name: the slot
       just filled is the empty end of its probe chain, so clearing it
       restores the previous state (the lock is still held). A failed fsync
       after a complete write leaves the line on disk with the name
       unregistered in memory; a restart registers it. */
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/dirs.conf", db_root);
    int ok = 0, wrote = 0;
    off_t pre_size = -1;
    FILE *f = fopen_shed(path, "a");
    if (f) {
        struct stat pst;
        if (fstat(fileno(f), &pst) == 0) pre_size = pst.st_size;
        wrote = fprintf(f, "%s\n", dir) > 0 && fflush(f) == 0;
        ok = wrote && shard_fsync(fileno(f)) == 0;
        if (fclose(f) != 0) ok = 0;
    }
    if (!ok) {
        int e = errno;
        /* A write that failed part-way must not leave a torn line that the
           next append would merge into a garbage name. An fsync failure after
           a complete write keeps the line (a restart registers it). */
        if (!wrote && pre_size >= 0 && truncate(path, pre_size) != 0)
            LOG_ERROR(LOG_SUB_CONFIG, "dirs_add: cannot trim torn dirs.conf append: %s", strerror(errno));
        g_dirs_used[free_slot] = 0;
        g_dirs[free_slot][0] = '\0';
        g_dirs_count--;
        pthread_mutex_unlock(&g_dirs_lock);
        LOG_ERROR(LOG_SUB_CONFIG, "dirs_add: cannot append [%s] to dirs.conf: %s", dir, strerror(e));
        if (why && whysz) snprintf(why, whysz, "cannot persist dirs.conf: %s", strerror(e));
        return -1;
    }

    pthread_mutex_unlock(&g_dirs_lock);
    return 0;
}

/* Remove a tenant dir. Returns 0 on success, 1 if not found, -2 if
   check_empty=1 and the on-disk dir still has entries. The on-disk
   dir itself is NOT deleted (data preserved); operator removes it
   manually if they want full cleanup. After remove, the in-memory
   set is reloaded from dirs.conf to repack the hash chains (linear-
   probe deletion would otherwise break is_valid_dir lookups). */
int dirs_remove(const char *db_root, const char *dir, int check_empty) {
    if (!dir || !dir[0]) return -1;

    if (check_empty) {
        char dir_path[PATH_MAX];
        snprintf(dir_path, sizeof(dir_path), "%s/%s", db_root, dir);
        DIR *d = opendir_shed(dir_path);
        if (d) {
            struct dirent *de;
            int has_content = 0;
            while ((de = readdir(d)) != NULL) {
                if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) continue;
                /* Allow tokens.conf to remain — that's a fileystem artifact, not data */
                if (strcmp(de->d_name, "tokens.conf") == 0) continue;
                has_content = 1;
                break;
            }
            closedir(d);
            if (has_content) return -2;
        }
    }

    pthread_mutex_lock(&g_dirs_lock);
    int found = 0;
    uint32_t idx = str_hash(dir) % DIRS_BUCKETS;
    for (int i = 0; i < DIRS_BUCKETS; i++) {
        int slot = (idx + i) % DIRS_BUCKETS;
        if (!g_dirs_used[slot]) break;
        if (strcmp(g_dirs[slot], dir) == 0) { found = 1; break; }
    }
    if (!found) { pthread_mutex_unlock(&g_dirs_lock); return 1; }

    /* Rewrite dirs.conf without this entry (atomic via tmp + rename). */
    char path[PATH_MAX], tmp[PATH_MAX];
    snprintf(path, sizeof(path), "%s/dirs.conf", db_root);
    snprintf(tmp,  sizeof(tmp),  "%s.new", path);
    FILE *in = fopen_shed(path, "r");
    FILE *out = fopen_shed(tmp, "w");
    if (in && out) {
        char line[256];
        while (fgets(line, sizeof(line), in)) {
            char buf[256];
            snprintf(buf, sizeof(buf), "%s", line);
            buf[strcspn(buf, "\n")] = '\0';
            if (strcmp(buf, dir) == 0) continue;
            fputs(line, out);
        }
        fclose(in); fclose(out);
        if (rename(tmp, path) != 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "remove_dir: rename(%s → %s): %s", tmp, path, strerror(errno));
            unlink(tmp);
        }
    } else {
        if (in)  fclose(in);
        if (out) fclose(out);
        unlink(tmp);
    }
    pthread_mutex_unlock(&g_dirs_lock);
    /* Reload to repack the in-memory hash set; safe to call after the file
       rewrite because lock was released. */
    load_dirs();
    return 0;
}

/* Build effective root: $DB_ROOT/<dir> */
void build_effective_root(char *out, size_t outlen, const char *dir) {
    snprintf(out, outlen, "%s/%s", g_db_root, dir);
}

/* Schema cache — moved to ShardDb struct */

static Schema load_schema_impl(const char *effective_root, const char *object, int fill_cache);

Schema load_schema(const char *effective_root, const char *object) {
    return load_schema_impl(effective_root, object, 1);
}

/* Same answer for splits/max_key/streams/auto_key, but never writes the
   schema or typed-schema caches (max_value/slot_size stay unset on a cache
   miss). For lock-free diagnostics: a reader that holds no object lock must
   not store a value that a concurrent rebuild's invalidation already ran
   before. */
Schema load_schema_peek(const char *effective_root, const char *object) {
    return load_schema_impl(effective_root, object, 0);
}

static Schema load_schema_impl(const char *effective_root, const char *object, int fill_cache) {
    char cache_key[512];
    snprintf(cache_key, sizeof(cache_key), "%s:%s", effective_root, object);

    uint32_t idx = str_hash(cache_key) % SCHEMA_BUCKETS;
    pthread_mutex_lock(&g_schema_lock);
    for (int i = 0; i < SCHEMA_BUCKETS; i++) {
        int slot = (idx + i) % SCHEMA_BUCKETS;
        if (!g_schema_cache[slot].used) break;
        if (g_schema_cache[slot].used == 1 &&
            strcmp(g_schema_cache[slot].name, cache_key) == 0) {
            Schema s = g_schema_cache[slot].schema;
            pthread_mutex_unlock(&g_schema_lock);
            return s;
        }
    }
    pthread_mutex_unlock(&g_schema_lock);

    /* Extract dir name from effective_root: $DB_ROOT/<dir> → dir */
    const char *dir = effective_root + strlen(g_db_root);
    if (*dir == '/') dir++;

    /* Build search prefix: "dir:object:" */
    char prefix[512];
    int pfxlen = snprintf(prefix, sizeof(prefix), "%s:%s:", dir, object);

    Schema s = {0};  /* zeroed — filled from schema.conf */
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/schema.conf", g_db_root);
    FILE *f = fopen_shed(path, "r");
    if (!f) {
        fprintf(stderr, "Error: Object [%s] not found\n", object);
        return s;
    }
    char line[512];
    int found = 0;
    int legacy_v1 = 0;
    int layout_bad = 0;
    int layout_absent = 0;
    while (fgets(line, sizeof(line), f)) {
        if (line[0] == '#' || line[0] == '\n') continue;
        if (strncmp(line, prefix, pfxlen) == 0) {
            /* Strip trailing newline so atoi on the last field doesn't blow up. */
            line[strcspn(line, "\r\n")] = '\0';
            char *p = line + pfxlen;
            s.splits = atoi(p);
            if (s.splits <= 0) s.splits = 64;
            char *p2 = strchr(p, ':');
            int parsed_version = 0;
            if (p2) {
                s.max_key = atoi(p2 + 1);
                /* Schema line: dir:object:splits:max_key:2:streams[:auto_key=...].
                   The `2` slot is the storage-engine version, kept in the
                   on-disk format for forward compatibility. Absent or any
                   value other than 2 → legacy v1, which this binary no
                   longer supports. */
                char *p3 = strchr(p2 + 1, ':');
                if (p3) {
                    parsed_version = atoi(p3 + 1);
                    char *p4 = strchr(p3 + 1, ':');
                    if (p4) s.streams = atoi(p4 + 1);
                }
                /* Tail scan for `auto_key=...` token (added 2026.05.5).
                   Liberal: walk every `:`-separated token after splits,
                   accept the first one whose form matches; unknown tokens
                   are silently ignored so the format stays
                   forward-compatible. */
                char *scan = p2;
                while (scan) {
                    char *next = strchr(scan + 1, ':');
                    size_t tlen = next ? (size_t)(next - scan - 1) : strlen(scan + 1);
                    const char *tok = scan + 1;
                    if (tlen >= 9 && strncmp(tok, "auto_key=", 9) == 0) {
                        const char *val = tok + 9;
                        size_t vlen = tlen - 9;
                        if (vlen == 4 && strncmp(val, "uuid", 4) == 0) {
                            s.auto_key = AK_UUID;
                            s.auto_key_seq_name[0] = '\0';
                        } else if (vlen > 5 && strncmp(val, "seq(", 4) == 0 &&
                                    val[vlen - 1] == ')') {
                            size_t nlen = vlen - 5;  /* "seq(" + ")" */
                            if (nlen > 0 && nlen < sizeof(s.auto_key_seq_name)) {
                                s.auto_key = AK_SEQ;
                                memcpy(s.auto_key_seq_name, val + 4, nlen);
                                s.auto_key_seq_name[nlen] = '\0';
                            }
                        }
                        /* Unknown auto_key value → leave AK_NONE; create-object
                           validation already rejects bad values, so a malformed
                           line on disk means someone hand-edited it. */
                        break;
                    }
                    scan = next;
                }
            }
            {
                int layout_token = 0;
                if (schema_tail_layout(p, &layout_token) != 0) layout_bad = 1;
                else if (!layout_token) layout_absent = 1;
            }
            if (parsed_version != 2) legacy_v1 = 1;
            found = 1;
            break;
        }
    }
    fclose(f);

    if (found && legacy_v1) {
        /* Object exists on disk but is in the legacy zone-A/B layout. This
           binary (2026.05.5+) dropped the v1 read path entirely. Operators
           still on v1 must first upgrade to 2026.05.4 and run that
           release's `./migrate` to convert objects to v2, then redeploy. */
        fprintf(stderr,
                "Error: Object [%s] is in legacy v1 storage; this binary "
                "supports v2 only. Install 2026.05.4 first and run "
                "`./migrate` to convert v1 → v2, then upgrade.\n",
                object);
        Schema zeroed = {0};
        return zeroed;
    }

    if (found && layout_absent) {
        /* Every live object is packed (the startup gate refuses any
           token-less line). A line without the token can only be a
           create/drop window remnant; never interpret its bytes as the
           legacy layout. */
        LOG_ERROR(LOG_SUB_CONFIG,
                  "Object [%s] has no layout=packed token in schema.conf — schema refused",
                  object);
        Schema zeroed = {0};
        return zeroed;
    }

    if (found && layout_bad) {
        /* Never fall back to legacy on a malformed layout token: an
           unreadable layout means the bytes cannot be interpreted. */
        fprintf(stderr, "Error: Object [%s] has a malformed schema layout token\n",
                object);
        Schema zeroed = {0};
        return zeroed;
    }

    /* Never cache a miss: lock-free callers can land between create-object
       publishing fields.conf and adding the schema.conf line, and a cached
       all-zero Schema would make the new object unusable until restart. */
    if (!found) return s;
    if (!fill_cache) return s;

    /* Derive max_value from typed fields.conf */
    TypedSchema *ts = load_typed_schema(effective_root, object);
    if (ts && ts->total_size > 0) {
        s.max_value = ts->total_size;
    }
    /* slot_size = 24B inline per-record header + max_key + max_value,
       rounded up to 8 bytes, floor 32. */
    s.slot_size = 24 + s.max_key + s.max_value;
    s.slot_size = (s.slot_size + 7) & ~7;
    if (s.slot_size < 32) s.slot_size = 32;

    pthread_mutex_lock(&g_schema_lock);
    uint32_t sidx = str_hash(cache_key) % SCHEMA_BUCKETS;
    int stored = 0, tomb = -1;
    for (int i = 0; i < SCHEMA_BUCKETS && !stored; i++) {
        int slot = (sidx + i) % SCHEMA_BUCKETS;
        if (g_schema_cache[slot].used == 1 &&
            strcmp(g_schema_cache[slot].name, cache_key) == 0) {
            stored = 1;     /* raced: keep the entry already stored (it may be
                               fresher than our copy, read before an
                               invalidation) */
        } else if (g_schema_cache[slot].used == 2) {
            if (tomb < 0) tomb = slot;             /* reusable, keep scanning */
        } else if (!g_schema_cache[slot].used) {
            int at = tomb >= 0 ? tomb : slot;
            strncpy(g_schema_cache[at].name, cache_key, 511);
            g_schema_cache[at].schema = s;
            g_schema_cache[at].used = 1;
            stored = 1;
        }
    }
    if (!stored && tomb >= 0) {                    /* table full of live+tombs */
        strncpy(g_schema_cache[tomb].name, cache_key, 511);
        g_schema_cache[tomb].schema = s;
        g_schema_cache[tomb].used = 1;
    }
    pthread_mutex_unlock(&g_schema_lock);
    return s;
}

int schema_tail_layout(const char *tail, int *out) {
    int seen = 0;
    *out = 0;
    const char *p = tail;
    while (p && *p) {
        const char *next = strchr(p, ':');
        size_t tlen = next ? (size_t)(next - p) : strlen(p);
        if (tlen >= 6 && strncmp(p, "layout", 6) == 0 &&
            (tlen == 6 || p[6] == '=')) {
            if (seen) { *out = 0; return -2; }
            if (tlen != 13 || strncmp(p, "layout=packed", 13) != 0) {
                *out = 0;
                return -2;
            }
            seen = 1;
            *out = 1;
        }
        p = next ? next + 1 : NULL;
    }
    return 0;
}

int schema_conf_layout(const char *effective_root, const char *object, int *out) {
    *out = 0;
    size_t rootlen = strlen(g_db_root);
    if (strncmp(effective_root, g_db_root, rootlen) != 0) return 0;
    const char *dir = effective_root + rootlen;
    if (*dir == '/') dir++;
    char path[PATH_MAX], prefix[512];
    snprintf(path, sizeof(path), "%s/schema.conf", g_db_root);
    int pfxlen = snprintf(prefix, sizeof(prefix), "%s:%s:", dir, object);
    if (pfxlen < 0 || (size_t)pfxlen >= sizeof(prefix)) return -1;
    FILE *f = fopen_shed(path, "r");
    if (!f) return errno == ENOENT ? 0 : -1;
    char line[4096];
    int rc = 0;
    while (fgets(line, sizeof(line), f)) {
        if (strncmp(line, prefix, (size_t)pfxlen) != 0) continue;
        line[strcspn(line, "\r\n")] = '\0';
        rc = schema_tail_layout(line + pfxlen, out);
        break;
    }
    if (ferror(f)) rc = -1;
    if (fclose(f) != 0) rc = -1;
    if (rc != 0) *out = 0;
    return rc;
}

/* Split an effective (tenant) root <real root>/<dir> into the real DB root
   (copied into `root`) and the tenant dir (a pointer into `tenant_root`).
   Returns 0, or -1 with errno set when the path has no usable parent. */
int schema_conf_split_root(const char *tenant_root, char *root, size_t rsz,
                           const char **dir) {
    const char *slash = tenant_root ? strrchr(tenant_root, '/') : NULL;
    if (!slash || slash == tenant_root || !slash[1]) { errno = EINVAL; return -1; }
    size_t n = (size_t)(slash - tenant_root);
    if (n >= rsz) { errno = ENAMETOOLONG; return -1; }
    memcpy(root, tenant_root, n);
    root[n] = '\0';
    *dir = slash + 1;
    return 0;
}

#ifdef TEST_BUILD
static _Atomic int g_schema_conf_fsync_fail_call;
void schema_conf_test_fsync_fail_call(int n) {
    atomic_store_explicit(&g_schema_conf_fsync_fail_call, n > 0 ? n : 0,
                          memory_order_release);
}
#endif

/* Re-emit one existing line for SCO_UPDATE_SPLITS_STREAMS. Format:
   dir:object:splits:max_key[:storage_version[:streams[:auto_key=...]]].
   Every trailing field is preserved so v2 objects never silently downgrade
   to v1 on a splits change, and auto_key=/layout= survive vacuum-reshards;
   unknown :tok= extensions are re-emitted verbatim. `line` is mutable and
   has its line terminator already stripped. */
static void schema_conf_emit_updated(FILE *fout, char *line, const char *prefix,
                                     int pfxlen, int new_splits, int new_streams) {
    int cur_splits = 0, max_key = 0;
    int sv = 0, streams = 0;
    int n = sscanf(line + pfxlen, "%d:%d:%d:%d",
                   &cur_splits, &max_key, &sv, &streams);
    int out_splits  = (new_splits  > 0) ? new_splits  : cur_splits;
    int out_streams = (new_streams > 0) ? new_streams : streams;

    /* Walk past splits[:max_key[:sv[:streams]]] to find any trailing
       tokens (auto_key=... and future extensions) and re-emit them. */
    char *scan = line + pfxlen;
    int skips = n > 4 ? 4 : n;
    for (int i = 0; i < skips; i++) {
        char *next = strchr(scan, ':');
        if (!next) { scan = NULL; break; }
        scan = next + 1;
    }
    /* sscanf+strchr leaves scan PAST the colon, pointing at the next
       field's first byte (or NUL if none): `*scan` is the next token, no
       leading colon. */
    const char *tail = (scan && *scan) ? scan : NULL;

    if (n >= 4) {
        if (tail) fprintf(fout, "%s%d:%d:%d:%d:%s\n", prefix, out_splits, max_key, sv, out_streams, tail);
        else      fprintf(fout, "%s%d:%d:%d:%d\n",    prefix, out_splits, max_key, sv, out_streams);
    } else if (n >= 3) {
        if (tail) fprintf(fout, "%s%d:%d:%d:%s\n", prefix, out_splits, max_key, sv, tail);
        else      fprintf(fout, "%s%d:%d:%d\n",    prefix, out_splits, max_key, sv);
    } else {
        if (tail) fprintf(fout, "%s%d:%d:%s\n", prefix, out_splits, max_key, tail);
        else      fprintf(fout, "%s%d:%d\n",    prefix, out_splits, max_key);
    }
}

int schema_conf_edit(const char *db_root, SchemaConfOp op, const char *dir,
                     const char *object, const SchemaConfSpec *spec) {
    if (!db_root || !dir || !object || !dir[0] || !object[0] ||
        (op != SCO_REMOVE && !spec)) { errno = EINVAL; return -1; }

    char conf[PATH_MAX], lockp[PATH_MAX], tmp[PATH_MAX], prefix[512];
    int pfxlen = snprintf(prefix, sizeof(prefix), "%s:%s:", dir, object);
    if (pfxlen <= 0 || pfxlen >= (int)sizeof(prefix) ||
        snprintf(conf, sizeof(conf), "%s/schema.conf", db_root) >= (int)sizeof(conf) ||
        snprintf(lockp, sizeof(lockp), "%s/schema.conf.lock", db_root) >= (int)sizeof(lockp) ||
        snprintf(tmp, sizeof(tmp), "%s/schema.conf.tmp.%d", db_root, (int)getpid()) >= (int)sizeof(tmp)) {
        errno = ENAMETOOLONG;
        return -1;
    }

    /* Dedicated lock file, never renamed: locking schema.conf itself would
       leave a waiter holding a lock on the inode the rename just replaced. */
    int lockfd = open_shed(lockp, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (lockfd < 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: open(%s) failed: %s", lockp, strerror(errno));
        return -1;
    }
    if (flock(lockfd, LOCK_EX) != 0) {
        int e = errno;
        LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: flock(%s) failed: %s", lockp, strerror(e));
        close(lockfd);
        errno = e;
        return -1;
    }

    int rc = -1, saved = 0;
    char *line = NULL;
    size_t cap = 0;
    FILE *fin = fopen_shed(conf, "r");
    FILE *fout = NULL;
    if (!fin && errno != ENOENT) {
        saved = errno;
        LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: fopen %s failed: %s", conf, strerror(saved));
        goto out;
    }
    if (!fin && op == SCO_REMOVE) { rc = 0; goto out; }
    if (!fin && op == SCO_UPDATE_SPLITS_STREAMS) {
        saved = ENOENT;
        LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: fopen %s failed: %s", conf, strerror(saved));
        goto out;
    }

    fout = fopen_shed(tmp, "w");
    if (!fout) {
        saved = errno;
        LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: fopen %s failed: %s", tmp, strerror(saved));
        goto out;
    }

    int changed = 0, found = 0;
    ssize_t len;
    while (fin && (len = getline(&line, &cap, fin)) >= 0) {
        int match = strncmp(line, prefix, (size_t)pfxlen) == 0;
        if (match) found = 1;
        if (match && op == SCO_REMOVE) { changed = 1; continue; }
        if (match && op == SCO_UPDATE_SPLITS_STREAMS && !changed) {
            line[strcspn(line, "\r\n")] = '\0';
            schema_conf_emit_updated(fout, line, prefix, pfxlen,
                                     spec->splits, spec->streams);
            changed = 1;
            continue;
        }
        fwrite(line, 1, (size_t)len, fout);
        if (len > 0 && line[len - 1] != '\n') fputc('\n', fout);
    }
    int read_err = fin && ferror(fin);
    if (op == SCO_ADD_IF_ABSENT && !found && !read_err) {
        fprintf(fout, "%s%d:%d:2:%d%s\n", prefix, spec->splits, spec->max_key,
                spec->streams, spec->tail ? spec->tail : "");
        changed = 1;
    }
    if (op == SCO_UPDATE_SPLITS_STREAMS && !found && !read_err)
        LOG_WARN(LOG_SUB_CONFIG, "schema_conf_edit: no schema.conf line for %s/%s; nothing updated",
                 dir, object);

    /* Checked publication: flush + close must succeed, then
       shard_fsync(tmp) -> rename -> shard_fsync(parent). Any pre-rename failure leaves
       the original schema.conf in place (old-or-new). */
    int ok = fflush(fout) == 0 && ferror(fout) == 0 && !read_err;
    int werr = ok ? 0 : (read_err ? EIO : errno);
    if (fclose(fout) != 0 && ok) { ok = 0; werr = errno; }
    fout = NULL;

    if (!ok) {
        saved = werr ? werr : EIO;
        unlink(tmp);
        goto out;
    }
    if (!changed) {
        unlink(tmp);
        rc = 0;
        /* An idempotent REMOVE or ADD re-syncs the parent so a retry after an
           earlier rc 1 (visible, not durable) can confirm durability. */
        if ((op == SCO_REMOVE || op == SCO_ADD_IF_ABSENT) && fsync_dir(db_root) != 0) rc = 1;
        goto out;
    }
#ifdef TEST_BUILD
    {
        int fail_call = atomic_exchange_explicit(&g_schema_conf_fsync_fail_call, 0,
                                                 memory_order_acq_rel);
        if (fail_call > 0) {
            durability_test_fsync_reset();
            durability_test_fsync_fail_on_call(fail_call, EIO);
        }
    }
#endif
    {
        int prc = durability_publish_replace(conf, tmp, NULL, NULL);
        if (prc < 0) {
            saved = errno;
            unlink(tmp);
            LOG_ERROR(LOG_SUB_CONFIG, "schema_conf_edit: publish of %s failed: %s", conf, strerror(saved));
        } else if (prc > 0) {
            LOG_ERROR(LOG_SUB_CONFIG,
                      "schema_conf_edit: schema.conf renamed but parent-dir sync failed: %s",
                      strerror(errno));
            rc = 1;   /* new content is visible but not confirmed durable */
        } else {
            rc = 0;
        }
    }
out:
    /* fout is always NULL here: every path that opened it closed it first. */
    if (fin) fclose(fin);
    free(line);
    flock(lockfd, LOCK_UN);
    close(lockfd);
    if (rc < 0) errno = saved ? saved : EIO;
    return rc;
}

/* ========== fields.conf — columnar field order per object ========== */

/* Index fields cache — hash set, avoids re-reading index.conf on every insert.
   Stores both the bare field name (composite-aware) and its declared IndexType.
   Lines on disk are either `field` (legacy → IT_BTREE) or `field:type`.
   IdxCache struct and g_idx_* moved to ShardDb struct. */

/* Canonical index-spec parser. Both create-object's wire validator
   and cmd_add_indexes's reindex path call this — single source of
   truth for the grammar. Returns 0 on success, -1 on bad cap or
   oversized spec. See ParsedIndexSpec in types.h for the format. */
int parse_index_spec(const char *spec, ParsedIndexSpec *out) {
    if (!spec || !*spec || !out) return -1;
    size_t L = strlen(spec);
    if (L >= sizeof(out->name)) return -1;

    out->type = IT_BTREE;
    out->max_values = 0;
    out->had_explicit_type = 0;

    /* Try the LAST `:` first; if its suffix is a known type keyword,
       split. Otherwise the whole spec is the field name (composite or
       not). */
    const char *colon = strrchr(spec, ':');
    if (colon) {
        const char *suf = colon + 1;
        size_t sl = strlen(suf);
        if (sl == 5 && memcmp(suf, "btree", 5) == 0) {
            out->type = IT_BTREE; out->had_explicit_type = 1;
        } else if (sl == 6 && memcmp(suf, "bitmap", 6) == 0) {
            out->type = IT_BITMAP; out->had_explicit_type = 1;
        } else if (sl == 7 && memcmp(suf, "trigram", 7) == 0) {
            out->type = IT_TRIGRAM; out->had_explicit_type = 1;
        } else if (sl > 7 && memcmp(suf, "bitmap(", 7) == 0 && suf[sl - 1] == ')') {
            /* bitmap(N): parse N. */
            char numbuf[16] = {0};
            size_t nl = sl - 8;
            if (nl == 0 || nl >= sizeof(numbuf)) return -1;
            memcpy(numbuf, suf + 7, nl);
            long v = strtol(numbuf, NULL, 10);
            if (v <= 0) return -1;
            out->type = IT_BITMAP;
            out->max_values = (uint32_t)v;
            out->had_explicit_type = 1;
        }
        if (out->had_explicit_type) {
            size_t nlen = (size_t)(colon - spec);
            memcpy(out->name, spec, nlen);
            out->name[nlen] = '\0';
        } else {
            /* Colon present but no known type token — treat as plain
               name (preserves the field-with-colon edge case). */
            memcpy(out->name, spec, L + 1);
        }
    } else {
        memcpy(out->name, spec, L + 1);
    }
    out->is_composite = (strchr(out->name, '+') != NULL);
    return 0;
}

/* The single auto-bitmap rule. Both create-object and reindex defer
   to this so the behaviour can never drift. Today: bare-named bool
   fields auto-promote. Enum will join when that type lands — just
   add the condition here. */
int idx_should_auto_bitmap(int had_explicit_type, enum FieldType field_type) {
    if (had_explicit_type) return 0;
    if (field_type == FT_BOOL) return 1;
    if (field_type == FT_ENUM) return 1;
    return 0;
}

/* Legacy shim used by the idx cache loader. Returns only (name, type) —
   discards explicit-type tracking + cap. parse_index_spec is the canonical
   entry; this wrapper is the cheapest way to keep the loader's
   call site untouched. */
static void split_index_spec(const char *line, char *name_out, size_t name_cap,
                             enum IndexType *type_out) {
    ParsedIndexSpec ps;
    if (parse_index_spec(line, &ps) != 0) {
        strncpy(name_out, line, name_cap - 1);
        name_out[name_cap - 1] = '\0';
        *type_out = IT_BTREE;
        return;
    }
    size_t nlen = strlen(ps.name);
    if (nlen >= name_cap) nlen = name_cap - 1;
    memcpy(name_out, ps.name, nlen);
    name_out[nlen] = '\0';
    *type_out = ps.type;
}

/* Shared byte-wise line scanner for every conf reader (index.conf and
   fields.conf; D15). Reads one line with getc_unlocked (callers never share
   fp across threads), so an embedded NUL is seen instead of being lost to
   fgets + strlen (which truncated or merged lines). Stores up to `limit`
   content bytes into *bufp; with `grow` the buffer (*capp bytes, malloc'd)
   doubles as needed, otherwise *capp must be >= limit + 1. Content beyond
   `limit` sets *over and is drained to the newline / EOF. *nul is set when
   the line holds a NUL byte. buf is always NUL-terminated at *len.
   Returns 1 line consumed, 0 clean EOF before any byte, -1 read error or
   ENOMEM (errno set; EIO when the stream left 0). */
static int conf_line_scan(FILE *fp, char **bufp, size_t *capp, int grow,
                          size_t limit, size_t *len, int *over, int *nul) {
    char *buf = *bufp;
    size_t cap = *capp, n = 0;
    int got = 0;
    *over = 0;
    *nul = 0;
    errno = 0;
    for (;;) {
        int c = getc_unlocked(fp);
        if (c == EOF) {
            if (ferror(fp)) { if (!errno) errno = EIO; buf[0] = '\0'; *len = 0; return -1; }
            if (!got) { buf[0] = '\0'; *len = 0; return 0; }
            break;                                /* final line without '\n' */
        }
        got = 1;
        if (c == '\n') break;
        if (c == '\0') *nul = 1;
        if (n >= limit) { *over = 1; continue; }  /* drain */
        if (n + 1 >= cap) {
            if (!grow) { *over = 1; continue; }
            size_t ncap = cap * 2;
            if (ncap > limit + 1) ncap = limit + 1;
            char *nb = realloc(buf, ncap);
            if (!nb) { errno = ENOMEM; buf[n] = '\0'; *len = n; return -1; }
            buf = nb;
            cap = ncap;
            *bufp = buf;
            *capp = cap;
        }
        buf[n++] = (char)c;
    }
    buf[n] = '\0';
    *len = n;
    return 1;
}

/* Reads one index.conf line (see types.h). Stack-buffer reader shared by
   every index.conf consumer that feeds an index build or the runtime list
   (D15): a line over INDEX_CONF_LINE_MAX content bytes, or holding a NUL
   byte, is drained and reported as over-long (invalid), never split into
   or merged with another line. */
int index_conf_read_line(FILE *fp, char *buf, size_t cap, int *overlong) {
    *overlong = 0;
    if (!buf || cap == 0) { errno = EINVAL; return -1; }
    buf[0] = '\0';
    size_t len = 0, c = cap;
    int over = 0, nul = 0;
    char *b = buf;
    int rc = conf_line_scan(fp, &b, &c, 0, cap - 1, &len, &over, &nul);
    if (rc <= 0) { buf[0] = '\0'; return rc; }
    if (over) { *overlong = INDEX_CONF_OVERLONG; buf[0] = '\0'; }
    else if (nul) { *overlong = INDEX_CONF_EMBEDDED_NUL; buf[0] = '\0'; }
    return 1;
}

const char *index_conf_invalid_reason(int overlong) {
    return overlong == INDEX_CONF_EMBEDDED_NUL
        ? "with an embedded NUL byte"
        : "longer than 255 bytes";
}

/* Slot states of struct IdxCache.used (D17). A TOMB keeps a probe chain
   intact after an invalidation so entries stored behind it stay
   reachable for lookup and invalidation. */
enum { IDX_SLOT_EMPTY = 0, IDX_SLOT_LIVE = 1, IDX_SLOT_TOMB = 2 };

/* 0 = ok (*count set; ENOENT is ok with *count = 0), -1 = failure with
   errno (non-ENOENT fopen error, index_conf_read_line -1). Over-long lines
   are skipped and logged (D15). Never touches the cache. */
static int idx_conf_read_all(const char *db_root, const char *object,
                             char fields[][256], enum IndexType *types,
                             int *count) {
    *count = 0;
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/%s/indexes/index.conf", db_root, object);
    FILE *f = fopen_shed(path, "r");
    if (!f) {
        if (errno == ENOENT) return 0;
        int e = errno ? errno : EIO;
        LOG_ERROR(LOG_SUB_CONFIG, "cannot open %s: %s", path, strerror(e));
        errno = e;
        return -1;
    }
    char line[INDEX_CONF_LINE_MAX + 1];
    int n = 0;
    int lineno = 0;
    for (;;) {
        int overlong = 0;
        int rc = index_conf_read_line(f, line, sizeof(line), &overlong);
        if (rc == 0) break;
        if (rc < 0) {
            int e = errno ? errno : EIO;
            LOG_ERROR(LOG_SUB_CONFIG, "cannot read %s: %s", path, strerror(e));
            fclose(f);
            errno = e;
            return -1;
        }
        lineno++;
        if (overlong) {
            LOG_ERROR(LOG_SUB_CONFIG,
                      "%s line %d: index spec %s skipped",
                      path, lineno, index_conf_invalid_reason(overlong));
            continue;
        }
        if (n >= MAX_FIELDS) continue;
        if (line[0] == '\0' || line[0] == '#') continue;
        split_index_spec(line, fields[n], 256, &types[n]);
        n++;
    }
    fclose(f);
    *count = n;
    return 0;
}

static int idx_copy_out(int n, char src_f[][256], const enum IndexType *src_t,
                        char fields[][256], enum IndexType *types,
                        int max_fields) {
    int copy = n < max_fields ? n : max_fields;
    for (int j = 0; j < copy; j++) {
        if (fields) {
            memcpy(fields[j], src_f[j], 256);
            fields[j][255] = '\0';
        }
        if (types) types[j] = src_t[j];
    }
    return copy;
}

/* See types.h. Lookup and install run under g_idx_lock; the file is read
   outside it. Lookup: EMPTY ends the chain, TOMB is skipped, LIVE with an
   equal name is the hit. Install: the whole chain up to the first EMPTY
   is scanned (a LIVE copy installed meanwhile by another thread wins), then
   the first TOMB seen, else that EMPTY, receives the entry; with neither
   (table full of LIVE entries) the fresh list is returned uncached. A
   read failure is never cached. */
int load_index_specs(const char *db_root, const char *object,
                     char fields[][256], enum IndexType *types,
                     int max_fields) {
    char key[512];
    snprintf(key, sizeof(key), "%s:%s", db_root, object);
    uint32_t hash = str_hash(key);

    pthread_mutex_lock(&g_idx_lock);
    for (int i = 0; i < IDX_BUCKETS; i++) {
        int slot = (int)((hash + (uint32_t)i) % IDX_BUCKETS);
        int st = g_idx_cache[slot].used;
        if (st == IDX_SLOT_EMPTY) break;
        if (st == IDX_SLOT_TOMB) continue;
        if (strcmp(g_idx_cache[slot].name, key) == 0) {
            int copy = idx_copy_out(g_idx_cache[slot].nfields,
                                    g_idx_cache[slot].fields,
                                    g_idx_cache[slot].types,
                                    fields, types, max_fields);
            pthread_mutex_unlock(&g_idx_lock);
            return copy;
        }
    }
    pthread_mutex_unlock(&g_idx_lock);

    /* Cache miss — read from file outside the lock. */
    char (*tmp_fields)[256] = malloc((size_t)MAX_FIELDS * 256);
    enum IndexType *tmp_types = malloc((size_t)MAX_FIELDS * sizeof(*tmp_types));
    if (!tmp_fields || !tmp_types) {
        free(tmp_fields);
        free(tmp_types);
        errno = ENOMEM;
        return -1;
    }
    int count = 0;
    if (idx_conf_read_all(db_root, object, tmp_fields, tmp_types, &count) != 0) {
        int e = errno ? errno : EIO;
        free(tmp_fields);
        free(tmp_types);
        errno = e;
        return -1;
    }

    pthread_mutex_lock(&g_idx_lock);
    int first_tomb = -1;
    int empty_slot = -1;
    int copy = -1;
    for (int i = 0; i < IDX_BUCKETS; i++) {
        int slot = (int)((hash + (uint32_t)i) % IDX_BUCKETS);
        int st = g_idx_cache[slot].used;
        if (st == IDX_SLOT_EMPTY) { empty_slot = slot; break; }
        if (st == IDX_SLOT_TOMB) {
            if (first_tomb < 0) first_tomb = slot;
            continue;
        }
        if (strcmp(g_idx_cache[slot].name, key) == 0) {
            /* Another thread installed it meanwhile: use that copy. */
            copy = idx_copy_out(g_idx_cache[slot].nfields,
                                g_idx_cache[slot].fields,
                                g_idx_cache[slot].types,
                                fields, types, max_fields);
            break;
        }
    }
    if (copy < 0) {
        int slot = first_tomb >= 0 ? first_tomb : empty_slot;
        if (slot >= 0) {
            strncpy(g_idx_cache[slot].name, key, 511);
            g_idx_cache[slot].name[511] = '\0';
            g_idx_cache[slot].nfields = count;
            for (int j = 0; j < count; j++) {
                memcpy(g_idx_cache[slot].fields[j], tmp_fields[j], 256);
                g_idx_cache[slot].types[j] = tmp_types[j];
            }
            g_idx_cache[slot].used = IDX_SLOT_LIVE;
        }
        copy = idx_copy_out(count, tmp_fields, tmp_types, fields, types,
                            max_fields);
    }
    pthread_mutex_unlock(&g_idx_lock);
    free(tmp_fields);
    free(tmp_types);
    return copy;
}

int load_index_fields(const char *db_root, const char *object,
                             char fields[][256], int max_fields) {
    return load_index_specs(db_root, object, fields, NULL, max_fields);
}

int load_index_types(const char *db_root, const char *object,
                     enum IndexType *types, int max_fields) {
    return load_index_specs(db_root, object, NULL, types, max_fields);
}

#ifdef TEST_BUILD
int idx_cache_test_home_slot(const char *db_root, const char *object) {
    char key[512];
    snprintf(key, sizeof(key), "%s:%s", db_root, object);
    return (int)(str_hash(key) % IDX_BUCKETS);
}
#endif

/* Invalidate index cache for an object (after add-index) */
void invalidate_idx_cache(const char *db_root, const char *object) {
    char key[512];
    snprintf(key, sizeof(key), "%s:%s", db_root, object);
    uint32_t idx = str_hash(key) % IDX_BUCKETS;
    pthread_mutex_lock(&g_idx_lock);
    for (int i = 0; i < IDX_BUCKETS; i++) {
        int slot = (int)((idx + (uint32_t)i) % IDX_BUCKETS);
        int st = g_idx_cache[slot].used;
        if (st == IDX_SLOT_EMPTY) break;
        if (st == IDX_SLOT_TOMB) continue;
        if (strcmp(g_idx_cache[slot].name, key) == 0) {
            /* TOMB, not EMPTY: entries stored behind this slot must stay
               reachable (D17). */
            g_idx_cache[slot].used = IDX_SLOT_TOMB;
            g_idx_cache[slot].name[0] = '\0';
            break;
        }
    }
    pthread_mutex_unlock(&g_idx_lock);
}

/* ========== Typed Field System ========== */

/* Parse type string like "varchar:40", "long", "numeric:19,4" */
/* Look up a value string in an FT_ENUM field's value list. Returns the
   0-based index on hit, -1 on miss. Linear scan — fine for n ≤ 65535
   on cold-path encoding; the hot path (match_typed) pre-resolves the
   criterion value to an index at compile time. */
int enum_value_index(const TypedField *f, const char *val, size_t vlen) {
    if (!f || f->type != FT_ENUM || !f->enum_values) return -1;
    for (int i = 0; i < f->n_enum_values; i++) {
        const char *ev = f->enum_values[i];
        if (!ev) continue;
        size_t el = strlen(ev);
        if (el == vlen && memcmp(ev, val, vlen) == 0) return i;
    }
    return -1;
}

/* Free the enum value list owned by a TypedField. Safe on NULL.
   Used by:
   - cache invalidation (so we don't leak when a schema is replaced)
   - parse_field_type re-entry (defensive cleanup if a TypedField is
     parsed twice without going through cache eviction)
   - free_typed_schema (the explicit cleanup helper) */
void free_enum_values(TypedField *f) {
    if (!f || !f->enum_values) return;
    for (int i = 0; i < f->n_enum_values; i++) free(f->enum_values[i]);
    free(f->enum_values);
    f->enum_values = NULL;
    f->n_enum_values = 0;
    f->enum_width = 0;
}

/* Strip a trailing default-modifier suffix from `type_spec_inout` and set
   the matching default_kind / default_val on `tf`. Recognised suffixes:
       :auto_update      DK_AUTO_UPDATE  (insert + update)
       :auto_create      DK_AUTO_CREATE  (insert only)
       :default=<lit>    DK_LITERAL      (verbatim string)
       :default=seq(NM)  DK_SEQ          (named sequence)
       :default=uuid()   DK_UUID         (uuidv4 per row)
       :default=random(N)DK_RANDOM       (N random bytes, hex-encoded)
   On match the suffix is replaced with a NUL so the caller can pass the
   cleaned spec to parse_field_type. Returns 1 if a modifier was stripped,
   0 otherwise. Safe to call on a spec with no modifier — leaves the spec
   untouched and tf->default_kind unchanged.

   Centralises the parse rules that used to live inline inside
   load_typed_schema (config.c) — and were therefore skipped by
   cmd_add_fields / cmd_edit_fields, which called parse_field_type
   directly and rejected every :default=... spec.

   IMPORTANT: this function does NOT initialise tf->default_kind or
   tf->default_val on entry; on a no-modifier call it leaves them
   alone. Callers that want a guaranteed clean slate should zero those
   fields before invoking. */
int field_default_too_long(const char *spec){
    if(!spec)return 0;
    const char *value=strstr(spec,":default=");if(!value)return 0;value+=9;
    size_t n=strlen(value);
    if(n>=8&&!strcmp(value+n-8,":removed"))n-=8;
    if(n>=9&&(!memcmp(value+n-9,":not_null",9)||!memcmp(value+n-9,":nullable",9)))n-=9;
    return n>=sizeof(((TypedField*)0)->default_val);
}

/* Strip default/nullability modifiers in place. Returns 1 when a default
   modifier was stripped, 0 when none was present, -1 when the modifier
   STRUCTURE is invalid: a :not_null / :nullable token appears anywhere
   except as the single trailing token (duplicates included). Callers
   must treat -1 as an unparsable spec — reject at the wire, refuse the whole schema at load. */
int parse_default_modifier(char *type_spec_inout, TypedField *tf) {
    if (!type_spec_inout || !tf) return 0;
    /* Trailing nullability tokens (:not_null / :nullable) strip FIRST —
       the :default= scan below consumes to end-of-string, so a token
       after it would be swallowed into the default literal. Grammar:
       [:not_null|:nullable] is the LAST modifier (:removed is stripped
       by load_typed_schema before this runs). */
    tf->not_null = 0;
    tf->not_null_set = 0;
    size_t spec_len = strlen(type_spec_inout);
    if (spec_len >= 9 &&
        strcmp(type_spec_inout + spec_len - 9, ":not_null") == 0) {
        type_spec_inout[spec_len - 9] = '\0';
        tf->not_null = 1;
        tf->not_null_set = 1;
    } else if (spec_len >= 9 &&
               strcmp(type_spec_inout + spec_len - 9, ":nullable") == 0) {
        type_spec_inout[spec_len - 9] = '\0';
        tf->not_null_set = 1;   /* explicitly unconstrained */
    }
    /* Structural rule: at most ONE nullability token, trailing. After
       the strip above, ANY remaining occurrence is invalid. Exact-match
       types would fail in parse_field_type anyway, but varchar/numeric
       parse via atoi and tolerate trailing bytes, and an enum value list
       can absorb a token — enforce explicitly. */
    if (strstr(type_spec_inout, ":not_null") ||
        strstr(type_spec_inout, ":nullable"))
        return -1;
    char *dflt;
    if ((dflt = strstr(type_spec_inout, ":auto_update")) != NULL &&
        dflt[12] == '\0') {
        tf->default_kind = DK_AUTO_UPDATE;
        *dflt = '\0';
        return 1;
    }
    if ((dflt = strstr(type_spec_inout, ":auto_create")) != NULL &&
        dflt[12] == '\0') {
        tf->default_kind = DK_AUTO_CREATE;
        *dflt = '\0';
        return 1;
    }
    if ((dflt = strstr(type_spec_inout, ":default=")) != NULL) {
        const char *dval = dflt + 9;
        if (strncmp(dval, "seq(", 4) == 0 && strchr(dval, ')')) {
            tf->default_kind = DK_SEQ;
            const char *ns = dval + 4;
            const char *ne = strchr(ns, ')');
            size_t nl = (size_t)(ne - ns);
            if (nl >= sizeof(tf->default_val)) {
                LOG_WARN(LOG_SUB_CONFIG,
                         "field spec: default seq name exceeds %d bytes and "
                         "will be truncated",
                         (int)sizeof(tf->default_val) - 1);
                nl = sizeof(tf->default_val) - 1;
            }
            memcpy(tf->default_val, ns, nl);
            tf->default_val[nl] = '\0';
        } else if (strcmp(dval, "uuid()") == 0) {
            tf->default_kind = DK_UUID;
        } else if (strncmp(dval, "random(", 7) == 0 && strchr(dval, ')')) {
            tf->default_kind = DK_RANDOM;
            const char *ns = dval + 7;
            const char *ne = strchr(ns, ')');
            size_t nl = (size_t)(ne - ns);
            if (nl >= sizeof(tf->default_val)) {
                LOG_WARN(LOG_SUB_CONFIG,
                         "field spec: default random(N) spec exceeds %d bytes "
                         "and will be truncated",
                         (int)sizeof(tf->default_val) - 1);
                nl = sizeof(tf->default_val) - 1;
            }
            memcpy(tf->default_val, ns, nl);
            tf->default_val[nl] = '\0';
        } else {
            tf->default_kind = DK_LITERAL;
            if (strlen(dval) >= sizeof(tf->default_val)) {
                /* Reachable only for on-disk lines written by older
                 * binaries or hand edits — the wire gates reject these. */
                LOG_WARN(LOG_SUB_CONFIG,
                         "fields.conf: :default= literal exceeds %d bytes "
                         "and will be truncated",
                         (int)sizeof(tf->default_val) - 1);
            }
            strncpy(tf->default_val, dval, sizeof(tf->default_val) - 1);
            tf->default_val[sizeof(tf->default_val) - 1] = '\0';
        }
        *dflt = '\0';
        return 1;
    }
    return 0;
}

int parse_default_modifier_checked(char *spec,TypedField *f){
    if(!spec||!f)return 0;
    if(strchr(spec,'\n')||strchr(spec,'\r'))return -1;
    f->default_invalid=0;
    f->not_null=0;f->not_null_set=0;f->default_kind=DK_NONE;f->default_val[0]=0;
    size_t n=strlen(spec);
    if(n>=9&&!strcmp(spec+n-9,":not_null")){spec[n-9]=0;f->not_null=1;f->not_null_set=1;}
    else if(n>=9&&!strcmp(spec+n-9,":nullable")){spec[n-9]=0;f->not_null_set=1;}
    if(strstr(spec,":not_null")||strstr(spec,":nullable"))return -1;
    char *d=strstr(spec,":default=");
    if(d){
        const char *value=d+9;size_t length=strlen(value);
        if(strstr(value,":auto_create")||strstr(value,":auto_update")||strstr(value,":default="))return -1;
        if(length>=sizeof(f->default_val))return -1;
        if(!strncmp(value,"seq(",4)||!strncmp(value,"random(",7)){
            int random=!strncmp(value,"random(",7);size_t prefix=random?7:4;
            if(length<=prefix+1||value[length-1]!=')')return -1;
            size_t arglen=length-prefix-1;
            if(!arglen||arglen>=sizeof(f->default_val))return -1;
            const char *arg=value+prefix;
            if(random){
                unsigned long count=0;
                for(size_t i=0;i<arglen;i++){
                    if(arg[i]<'0'||arg[i]>'9'||count>(2097152u-(unsigned)(arg[i]-'0'))/10)return -1;
                    count=count*10+(unsigned)(arg[i]-'0');
                }
                if(!count||count>2097152u)return -1;
                f->default_kind=DK_RANDOM;
            }else{
                if(arglen>=128)return -1;
                for(size_t i=0;i<arglen;i++)if(arg[i]==':'||arg[i]=='+'||arg[i]=='/'||
                    arg[i]=='('||arg[i]==')'||(unsigned char)arg[i]<=32)return -1;
                f->default_kind=DK_SEQ;
            }
            memcpy(f->default_val,arg,arglen);f->default_val[arglen]=0;
        }else if(!strcmp(value,"uuid()"))f->default_kind=DK_UUID;
        else{f->default_kind=DK_LITERAL;memcpy(f->default_val,value,length+1);}
        *d=0;return 1;
    }
    char *a=strstr(spec,":auto_create"),*u=strstr(spec,":auto_update");
    if(a&&u)return -1;
    d=a?a:u;
    if(d){if(d[12])return -1;*d=0;f->default_kind=a?DK_AUTO_CREATE:DK_AUTO_UPDATE;return 1;}
    return 0;
}

void parse_field_type(const char *spec, TypedField *f) {
    /* Defensive cleanup — if the same TypedField is re-parsed in place,
       drop the old enum value list before overwriting. */
    free_enum_values(f);

    f->type = FT_NONE;
    f->size = 0;
    f->numeric_scale = 0;

    if (strncmp(spec, "varchar:", 8) == 0) {
        int n = atoi(spec + 8);
        if (n <= 0 || n > 65535) return;  /* invalid — leaves FT_NONE, create-object rejects */
        f->type = FT_VARCHAR;
        /* On-disk layout: [uint16 BE length][content bytes]. Reserve len + 2. */
        f->size = n + 2;
    } else if (strcmp(spec, "varchar") == 0) {
        /* Bare "varchar" without :N — require explicit length */
        return;
    } else if (strcmp(spec, "long") == 0) {
        f->type = FT_LONG;
        f->size = 8;
    } else if (strcmp(spec, "int") == 0) {
        f->type = FT_INT;
        f->size = 4;
    } else if (strcmp(spec, "short") == 0) {
        f->type = FT_SHORT;
        f->size = 2;
    } else if (strcmp(spec, "double") == 0) {
        f->type = FT_DOUBLE;
        f->size = 8;
    } else if (strcmp(spec, "float") == 0) {
        f->type = FT_FLOAT;
        f->size = 4;
    } else if (strcmp(spec, "bool") == 0) {
        f->type = FT_BOOL;
        f->size = 1;
    } else if (strcmp(spec, "byte") == 0) {
        f->type = FT_BYTE;
        f->size = 1;
    } else if (strcmp(spec, "date") == 0) {
        f->type = FT_DATE;
        f->size = 4;
    } else if (strcmp(spec, "datetime") == 0) {
        f->type = FT_DATETIME;
        f->size = 7;
    } else if (strcmp(spec, "datetimems") == 0) {
        f->type = FT_DATETIMEMS;
        f->size = 8;
    } else if (strcmp(spec, "time") == 0) {
        f->type = FT_TIME;
        f->size = 3;
    } else if (strcmp(spec, "timestamp") == 0) {
        /* Unix epoch milliseconds, 8-byte int64 BE. Byte layout +
           index-key + comparison identical to FT_LONG; the type only
           differs in its auto_create / auto_update generators (which
           emit clock_gettime(CLOCK_REALTIME) in ms) and in the
           name-token for fields.conf / wire schema declarations. */
        f->type = FT_TIMESTAMP;
        f->size = 8;
    } else if (strcmp(spec, "uuid") == 0) {
        f->type = FT_UUID;
        f->size = 16;
    } else if (strcmp(spec, "ipv4") == 0) {
        f->type = FT_IPV4;
        f->size = 4;
    } else if (strcmp(spec, "ipv6") == 0) {
        f->type = FT_IPV6;
        f->size = 16;
    } else if (strcmp(spec, "currency") == 0) {
        f->type = FT_NUMERIC;
        f->size = 8;
        f->numeric_scale = 4; /* currency = numeric:19,4 */
    } else if (strncmp(spec, "numeric:", 8) == 0) {
        f->type = FT_NUMERIC;
        f->size = 8;
        /* Parse P,S */
        const char *comma = strchr(spec + 8, ',');
        if (comma) f->numeric_scale = atoi(comma + 1);
        else f->numeric_scale = 2; /* default 2 decimal places */
    } else if (strncmp(spec, "enum(", 5) == 0) {
        /* enum(red,green,blue) — declared value list.
           Storage byte width is auto-picked by count:
             n_enum_values <= 256 → 1 byte (0..255)
             n_enum_values <= 65535 → 2 bytes BE
           Width >65535 is rejected at create-object.
           Values are split on `,`; commas inside values aren't supported.
           Duplicates are rejected at create-object (this function only
           parses; the validator above lives in cmd_create_object). */
        const char *open  = spec + 5;          /* after "enum(" */
        const char *close = strrchr(open, ')');
        if (!close || close <= open) return;   /* malformed → FT_NONE */

        /* First pass: count values + max length to size the heap alloc. */
        int n = 0;
        const char *p = open;
        while (p < close) {
            const char *next = memchr(p, ',', (size_t)(close - p));
            if (!next) next = close;
            size_t vl = (size_t)(next - p);
            if (vl > 0) n++;
            p = (next < close) ? next + 1 : close;
        }
        if (n == 0 || n > 65535) return;       /* empty list or over ceiling */

        char **vals = calloc((size_t)n, sizeof(char *));
        if (!vals) return;
        int written = 0;
        p = open;
        while (p < close && written < n) {
            const char *next = memchr(p, ',', (size_t)(close - p));
            if (!next) next = close;
            size_t vl = (size_t)(next - p);
            if (vl > 0) {
                vals[written] = malloc(vl + 1);
                if (!vals[written]) {
                    /* OOM mid-parse — undo and bail */
                    for (int i = 0; i < written; i++) free(vals[i]);
                    free(vals);
                    return;
                }
                memcpy(vals[written], p, vl);
                vals[written][vl] = '\0';
                written++;
            }
            p = (next < close) ? next + 1 : close;
        }
        f->type = FT_ENUM;
        f->enum_values = vals;
        f->n_enum_values = written;
        f->enum_width = (written <= 256) ? 1 : 2;
        f->size = f->enum_width;
    }
    /* Precompute 10^scale so decode-hot paths don't recompute per record */
    if (f->type == FT_NUMERIC) {
        if (f->numeric_scale >= 0 && f->numeric_scale <= 18) {
            int64_t mult = 1;
            for (int i = 0; i < f->numeric_scale; i++) mult *= 10;
            f->numeric_scale_mult = mult;
        } else {
            /* Legacy roots may declare S outside 0..18 (S was never
               validated). Those objects rendered wrapped garbage before;
               keep them loadable, but every consumer guards mult <= 0
               (raw-integer fallback) and conv_numeric_text rejects
               writes — never compute a wrapped multiplier again. */
            f->numeric_scale_mult = 0;
            LOG_WARN(LOG_SUB_CONFIG,
                     "numeric scale %d outside representable 0..18; "
                     "writes rejected, decoded as raw integer",
                     f->numeric_scale);
        }
    } else {
        f->numeric_scale_mult = 0;
    }
}

/* Cache for typed schemas — moved to ShardDb struct */

/* Read one '\n'-terminated line into a malloc'd buffer (see types.h).
   Both readers run on conf_line_scan: a growing buffer from 512 B, content
   must stay under max_len (a line reaching max_len fails with EOVERFLOW
   and is consumed whole) so fields.conf readers fail closed instead of
   mis-parsing a truncated line. conf_read_line_n returns a NUL-holding line
   byte-exact with its length (the index.conf rewriters copy it through);
   conf_read_line refuses it with EBADMSG (whole line consumed, the next
   line intact) — it used to truncate it at the NUL and merge the rest with
   the next line. */
char *conf_read_line_n(FILE *fp, size_t max_len, int *err, size_t *out_len) {
    if (err) *err = 0;
    if (out_len) *out_len = 0;
    if (max_len == 0) { if (err) *err = EINVAL; return NULL; }
    size_t cap = max_len < 512 ? max_len : 512, len = 0;
    char *buf = malloc(cap);
    if (!buf) { if (err) *err = ENOMEM; return NULL; }
    int over = 0, nul = 0;
    int rc = conf_line_scan(fp, &buf, &cap, 1, max_len - 1, &len, &over, &nul);
    if (rc <= 0) {
        int e = rc < 0 ? (errno ? errno : EIO) : 0;
        free(buf);
        if (err) *err = e;
        return NULL;
    }
    if (over) { free(buf); if (err) *err = EOVERFLOW; return NULL; }
    if (out_len) *out_len = len;
    return buf;
}

char *conf_read_line(FILE *fp, size_t max_len, int *err) {
    size_t len = 0;
    char *line = conf_read_line_n(fp, max_len, err, &len);
    if (line && memchr(line, '\0', len)) {
        free(line);
        if (err) *err = EBADMSG;
        return NULL;
    }
    return line;
}

/* Packed layouts declare varchar/numeric/currency with the bare grammar that
   the legacy parse_field_type rejects (it would return FT_NONE and the field
   would be silently dropped). Pre-set the logical type so the line survives
   until typed_schema_bind_packed assigns the real width. */
static void packed_declared_type(const char *spec, TypedField *tf) {
    if (!strncmp(spec, "varchar", 7) || !strncmp(spec, "numeric", 7) ||
        !strcmp(spec, "currency")) {
        tf->type = spec[0] == 'v' ? FT_VARCHAR : FT_NUMERIC;
        tf->size = 1;   /* placeholder; overwritten by typed_schema_bind_packed */
        return;
    }
    parse_field_type(spec, tf);
}

static void ptypes_free(char **ptypes, int n) {
    for (int i = 0; i < n; i++) free(ptypes[i]);
}

/* Uncached fields.conf parser shared by load_typed_schema and
   fields_conf_check_on_disk (see types.h). Exactly the loader's logic and
   limits: lines via conf_read_line (MAX_FIELD_DEF), blank and '#' lines
   skipped, a line without ':' skipped (legacy), reading stops once
   MAX_FIELDS fields are accepted, ":removed" tombstones, default /
   nullability modifiers, packed declared types, then
   typed_schema_bind_packed. Returns 0 and fills *out (the caller owns its
   enum value lists: typed_schema_release), else a cause code, logged with
   `label`: EBADMSG (NUL byte), EOVERFLOW (line of MAX_FIELD_DEF bytes or
   more; wins over a NUL in the same line), the read errno, ENOMEM,
   EILSEQ (a field line that does not parse: invalid nullability/default
   structure, unknown type or zero size), EPROTO (the packed bind fails,
   including a file with no field line). */
static int typed_schema_parse_stream(FILE *f, const char *label, TypedSchema *out) {
    TypedSchema ts;
    memset(&ts, 0, sizeof(ts));
    memset(out, 0, sizeof(*out));
    int offset = 0;
    int rc = 0;
    char *ptypes[MAX_FIELDS] = {0};   /* packed: one type token per accepted field */

    for (;;) {
        int rderr = 0;
        char *line = conf_read_line(f, MAX_FIELD_DEF, &rderr);
        if (!line) {
            if (rderr) {
                /* Fail closed: a line we cannot read whole would parse as a
                   truncated spec and silently drop/shift fields. */
                if (rderr == EBADMSG)
                    LOG_ERROR(LOG_SUB_CONFIG,
                              "%s: fields.conf contains a NUL byte — refusing "
                              "to load a schema we cannot parse faithfully", label);
                else if (rderr == EOVERFLOW)
                    LOG_ERROR(LOG_SUB_CONFIG,
                              "%s: fields.conf line exceeds %d bytes — refusing "
                              "to load a schema we cannot parse faithfully",
                              label, MAX_FIELD_DEF - 1);
                else
                    LOG_ERROR(LOG_SUB_CONFIG,
                              "%s: cannot read fields.conf: %s — schema load refused",
                              label, strerror(rderr));
                rc = rderr;
                goto fail;
            }
            break;   /* EOF */
        }
        if (ts.nfields >= MAX_FIELDS) { free(line); break; }
        if (line[0] == '\0' || line[0] == '#') { free(line); continue; }

        TypedField *tf = &ts.fields[ts.nfields];
        /* Parse "name:type[:param][:removed]" */
        char *colon = strchr(line, ':');
        if (!colon) { free(line); continue; } /* no type = skip (legacy format) */

        size_t name_len = (size_t)(colon - line);
        if (name_len >= 256) name_len = 255;
        memcpy(tf->name, line, name_len);
        tf->name[name_len] = '\0';
        tf->name_len = (int)name_len;

        /* Tombstone marker: line ends with ":removed". Strip it before
           type parsing so the type spec parses cleanly. The field's
           offset/size are still reserved to preserve on-disk layout. */
        tf->removed = 0;
        tf->default_kind = DK_NONE;
        tf->default_val[0] = '\0';
        /* Type portion — parsed in place (it can be up to MAX_FIELD_DEF
           bytes for enum value lists; never copy it into a smaller buffer). */
        char *type_spec = colon + 1;
        size_t ts_len = strlen(type_spec);
        if (ts_len >= 8 && strcmp(type_spec + ts_len - 8, ":removed") == 0) {
            type_spec[ts_len - 8] = '\0';
            tf->removed = 1;
        }

        /* Default modifiers — strip from type_spec before parse_field_type.
           Format: :auto_create, :auto_update, :default=<val>
           These are always the last colon-segment (before :removed). */
        char *default_check = strdup(type_spec);
        if (!default_check) { free(line); rc = ENOMEM; goto fail; }
        TypedField checked_default = {0};
        tf->default_invalid = parse_default_modifier_checked(default_check, &checked_default) < 0;
        free(default_check);
        if (parse_default_modifier(type_spec, tf) < 0) {
            /* Never drop a field: later offsets/bitmap positions would
               shift. Refuse the entire schema, without caching it. */
            LOG_ERROR(LOG_SUB_CONFIG,
                      "invalid nullability structure in %s — schema refused", label);
            free_enum_values(tf);
            free(line);
            rc = EILSEQ;
            goto fail;
        }

        packed_declared_type(type_spec, tf);
        char *ptype_copy = strdup(type_spec);
        free(line);
        if (!ptype_copy || tf->type == FT_NONE || tf->size <= 0) {
            /* A field line we cannot parse is a load failure, never a
               silently dropped field (it would shift every later position). */
            if (ptype_copy)
                LOG_ERROR(LOG_SUB_CONFIG,
                          "%s: field [%s] has an unknown or invalid type — schema refused",
                          label, tf->name);
            rc = ptype_copy ? EILSEQ : ENOMEM;
            free(ptype_copy);
            free_enum_values(tf);
            goto fail;
        }

        tf->offset = offset;
        offset += tf->size;
        ptypes[ts.nfields] = ptype_copy;
        ts.nfields++;
        ts.typed = 1;
    }
    ts.total_size = offset;
    /* Null bitmap prefix: encoders write [u8 bm_nbytes][bits] at the head
       of the value region, field bytes after (2026.10.2 null plan).
       total_size includes the prefix so buffer sizing, max_value, and
       slot_size derivation grow with it; TypedField.offset values stay
       field-region-relative. */
    ts.nullmap_prefix = 1 + typed_nullmap_bytes(ts.nfields);
    ts.total_size += ts.nullmap_prefix;
    {
        char berr[160] = {0};
        if (typed_schema_bind_packed(&ts, (const char *const *)ptypes,
                                     (size_t)ts.nfields, berr, sizeof(berr)) != 0) {
            LOG_ERROR(LOG_SUB_CONFIG,
                      "%s: packed layout does not match fields.conf (%s) — load refused",
                      label, berr[0] ? berr : "bind failed");
            rc = EPROTO;
            goto fail;
        }
    }
    ptypes_free(ptypes, ts.nfields);
    *out = ts;
    return 0;
fail:
    for (int i = 0; i < ts.nfields; i++)
        free_enum_values(&ts.fields[i]);
    ptypes_free(ptypes, ts.nfields);
    return rc;
}

/* ---- typed-schema cache table (see TypedCacheEntry in shard_db_internal.h).
   Every helper below runs with g_typed_lock held. ---- */
static struct TypedCacheEntry *typed_cache_find(const char *key) {
    if (!g_typed_cap) return NULL;
    uint32_t h = str_hash(key);
    for (int i = 0; i < g_typed_cap; i++) {
        struct TypedCacheEntry *e = g_typed_cache[(h + (uint32_t)i) & (uint32_t)(g_typed_cap - 1)];
        if (!e) return NULL;
        if (e->used == 1 && strcmp(e->name, key) == 0) return e;
    }
    return NULL;
}

static int typed_cache_live(void) { return g_typed_live; }

/* Rebuild the table without tombstones, doubling it when live entries fill
   more than a quarter of it; tombstoned entries go to the free list. */
static int typed_cache_rehash(int live) {
    int newcap = g_typed_cap ? g_typed_cap : TYPED_BUCKETS;
    while ((live + 1) * 4 > newcap) newcap *= 2;
    struct TypedCacheEntry **nt = calloc((size_t)newcap, sizeof(*nt));
    if (!nt) return -1;
    for (int i = 0; i < g_typed_cap; i++) {
        struct TypedCacheEntry *e = g_typed_cache[i];
        if (!e) continue;
        if (e->used != 1) { e->next_free = g_typed_free; g_typed_free = e; continue; }
        uint32_t h = str_hash(e->name);
        for (int j = 0; j < newcap; j++) {
            int slot = (int)((h + (uint32_t)j) & (uint32_t)(newcap - 1));
            if (!nt[slot]) { nt[slot] = e; break; }
        }
    }
    free(g_typed_cache);
    g_typed_cache = nt;
    g_typed_cap = newcap;
    g_typed_n = live;
    g_typed_live = live;
    return 0;
}

/* Insert `ts` under `key` (caller checked the key is absent). Returns the
   entry, or NULL (errno ENOSPC at the live-entry cap, ENOMEM). */
static struct TypedCacheEntry *typed_cache_insert(const char *key, const TypedSchema *ts) {
    if (!g_typed_cap || (g_typed_n + 1) * 2 > g_typed_cap) {
        int live = typed_cache_live();
        if (live >= TYPED_MAX_ENTRIES) { errno = ENOSPC; return NULL; }
        if (typed_cache_rehash(live) != 0) { errno = ENOMEM; return NULL; }
    }
    /* The cap is enforced on every insert, not only when a rehash is due:
       typed_n counts live entries plus tombstones, so it bounds the live
       count from above; only when it reaches the cap is an exact count taken. */
    if (g_typed_n >= TYPED_MAX_ENTRIES && typed_cache_live() >= TYPED_MAX_ENTRIES) {
        errno = ENOSPC;
        return NULL;
    }
    uint32_t h = str_hash(key);
    for (int i = 0; i < g_typed_cap; i++) {
        int slot = (int)((h + (uint32_t)i) & (uint32_t)(g_typed_cap - 1));
        struct TypedCacheEntry *e = g_typed_cache[slot];
        if (e && e->used == 1) continue;
        if (!e) {                              /* chain end: new entry */
            if (g_typed_free) { e = g_typed_free; g_typed_free = e->next_free; }
            else e = malloc(sizeof(*e));
            if (!e) { errno = ENOMEM; return NULL; }
            g_typed_cache[slot] = e;
            g_typed_n++;
        }                                      /* else: tombstone, recycled */
        snprintf(e->name, sizeof(e->name), "%s", key);
        e->schema = *ts;
        e->used = 1;
        e->next_free = NULL;
        g_typed_live++;
        return e;
    }
    errno = ENOSPC;
    return NULL;
}

/* Tombstone one entry: free its heap state; the memory is kept so a pointer
   a caller still holds never dangles into freed memory. */
static void typed_cache_drop(struct TypedCacheEntry *e) {
    for (int fi = 0; fi < e->schema.nfields; fi++)
        free_enum_values(&e->schema.fields[fi]);
    if (e->used == 1) g_typed_live--;
    e->used = 2;
    e->name[0] = '\0';
}

TypedSchema *load_typed_schema(const char *db_root, const char *object) {
    char cache_key[512];
    snprintf(cache_key, sizeof(cache_key), "%s:%s", db_root, object);

    pthread_mutex_lock(&g_typed_lock);
    struct TypedCacheEntry *hit = typed_cache_find(cache_key);
    if (hit) {
        TypedSchema *ts = &hit->schema;
        pthread_mutex_unlock(&g_typed_lock);
        return ts->typed ? ts : NULL;
    }
    pthread_mutex_unlock(&g_typed_lock);

    /* Cache miss — establish the authoritative layout BEFORE parsing any
       field. A layout that cannot be established is a load failure: never
       cached, never a legacy fallback. Every live object is packed; a
       missing line, an unreadable schema.conf, a root outside DB_ROOT and a
       line without the token all refuse here. None of them may be cached:
       cmd_create_object writes fields.conf before the schema.conf line and
       cmd_drop_object strips the line before removing the tree, so a
       cached negative would outlive the window (and leave a new object
       untyped for the process lifetime). */
    int layout_packed = 0;
    if (schema_conf_layout(db_root, object, &layout_packed) != 0) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "%s/%s: schema layout unreadable or malformed — load refused",
                  db_root, object);
        errno = ENODATA;   /* deterministic: generic "cannot be read or parsed" reply */
        return NULL;
    }
    if (!layout_packed) {
        LOG_ERROR(LOG_SUB_CONFIG,
                  "%s/%s: schema.conf has no layout=packed token — typed schema load refused",
                  db_root, object);
        errno = ENODATA;
        return NULL;
    }
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/%s/fields.conf", db_root, object);
    FILE *f = fopen_shed(path, "r");
    if (!f) {
        /* packed object without fields.conf: refuse, do not negative-cache */
        int e = errno ? errno : EIO;
        if (e != ENOENT)
            LOG_ERROR(LOG_SUB_CONFIG, "%s: cannot open fields.conf: %s", path, strerror(e));
        errno = e;
        return NULL;
    }
    TypedSchema ts;
    int prc = typed_schema_parse_stream(f, path, &ts);
    fclose(f);
    if (prc != 0) {
        errno = prc;   /* names the cause for typed_schema_load_failed_reply */
        return NULL;   /* not cached; next load retries the file */
    }
    /* The cached schema is immutable after this load: verify once and mark
       it so per-row typed_row_open can skip the O(nfields) schema walk.
       Hand-built/local schemas (and tests that mutate a schema in place to
       exercise validation) stay on the validating path. */
    if (!typed_schema_ready(&ts)) {
        LOG_ERROR(LOG_SUB_CONFIG, "%s: packed schema failed validation",
                  cache_key);
        typed_schema_release(&ts);
        errno = EPROTO;
        return NULL;
    }
    ts.packed_valid = 1;

    /* Store in cache. The returned pointer is to a heap entry that is never
       freed before shutdown, so it stays valid after the unlock. */
    pthread_mutex_lock(&g_typed_lock);
    struct TypedCacheEntry *e = typed_cache_find(cache_key);
    int raced = e != NULL;      /* another thread stored this object first:
                                   keep its entry (callers may hold the
                                   pointer) and drop our redundant copy */
    int ins_errno = 0;
    if (!e) {
        e = typed_cache_insert(cache_key, &ts);
        if (!e) ins_errno = errno;
    }
    TypedSchema *result = (e && e->schema.typed) ? &e->schema : NULL;
    pthread_mutex_unlock(&g_typed_lock);
    if (raced) {
        typed_schema_release(&ts);
    } else if (!e) {
        LOG_ERROR(LOG_SUB_CONFIG, "%s/%s: typed schema cache cannot store the schema (%s) — load refused",
                  db_root, object, strerror(ins_errno));
        typed_schema_release(&ts);
        errno = ins_errno;
    }
    return result;
}

/* Named reply for a fields.conf that does not load, by cause code: the
   errno load_typed_schema leaves on NULL, or a fields_conf_check_* result
   (see types.h). */
_Static_assert(MAX_FIELD_DEF == 65536, "reply text below names MAX_FIELD_DEF - 1");
void typed_schema_load_failed_reply(const char *object, int load_errno) {
    if (load_errno == EBADMSG)
        OUT_ERR_ESC("{\"error\":\"fields.conf contains a NUL byte; object [%s] is refused until the file is repaired\"}\n",
                    object);
    else if (load_errno == EOVERFLOW)
        OUT_ERR_ESC("{\"error\":\"fields.conf line exceeds 65535 bytes; object [%s] is refused until the file is repaired\"}\n",
                    object);
    else if (load_errno == EILSEQ)
        OUT_ERR_ESC("{\"error\":\"fields.conf has a field line that does not parse (unknown type or invalid modifier); object [%s] is refused until the file is repaired\"}\n",
                    object);
    else if (load_errno == EPROTO)
        OUT_ERR_ESC("{\"error\":\"fields.conf does not bind to a valid packed layout; object [%s] is refused until the file is repaired\"}\n",
                    object);
    else if (load_errno == ENOENT)
        OUT_ERR_ESC("{\"error\":\"fields.conf missing for [%s]\"}\n", object);
    else
        OUT_ERR_ESC("{\"error\":\"fields.conf of object [%s] cannot be read or parsed (see the error log); refusing\"}\n",
                    object);
}

/* UNCACHED full check of a fields.conf file (see types.h): the same parse
   and packed bind load_typed_schema runs, on the file as it is on disk now.
   Never touches the caches. */
int fields_conf_check_path(const char *path) {
    FILE *f = fopen_shed(path, "r");
    if (!f) {
        int e = errno ? errno : EIO;
        LOG_ERROR(LOG_SUB_CONFIG, "%s: cannot open fields.conf: %s", path, strerror(e));
        return e;
    }
    TypedSchema ts;
    int rc = typed_schema_parse_stream(f, path, &ts);
    fclose(f);
    if (rc == 0) typed_schema_release(&ts);
    return rc;
}

int fields_conf_check_on_disk(const char *db_root, const char *object) {
    char path[PATH_MAX];
    int pn = snprintf(path, sizeof(path), "%s/%s/fields.conf", db_root, object);
    if (pn < 0 || (size_t)pn >= sizeof(path)) return ENAMETOOLONG;
    return fields_conf_check_path(path);
}

#ifdef TEST_BUILD
static _Atomic int g_rebuild_test_skip_fields_preflight;
void rebuild_test_skip_fields_preflight(int on) {
    atomic_store(&g_rebuild_test_skip_fields_preflight, on ? 1 : 0);
}
#endif

int fields_conf_preflight_reply(const char *db_root, const char *object) {
#ifdef TEST_BUILD
    if (atomic_load(&g_rebuild_test_skip_fields_preflight)) return 0;
#endif
    int rc = fields_conf_check_on_disk(db_root, object);
    if (rc == 0) return 0;
    typed_schema_load_failed_reply(object, rc);
    return 1;
}

void typed_schema_release(TypedSchema *ts) {
    if (!ts) return;
    for (int i = 0; i < ts->nfields; i++) free_enum_values(&ts->fields[i]);
    memset(ts, 0, sizeof(*ts));
}


/* Builds an UNCACHED packed TypedSchema from fields.conf lines (declaration
   order; blank and '#' lines are skipped). This mirrors load_typed_schema's
   packed parse exactly — same modifiers, same `:removed` handling, same
   typed_schema_bind_packed call — so create-object writes precisely what
   the loader will later read. 0 ok; -1 with err filled. On success the caller owns the
   enum value lists: release with typed_schema_release(). */
int typed_schema_build_packed(const char *const *lines, size_t nlines,
                              TypedSchema *out, char *err, size_t errsz) {
    if (!out) return -1;
    memset(out, 0, sizeof(*out));
    TypedSchema ts;
    memset(&ts, 0, sizeof(ts));
    char *ptypes[MAX_FIELDS] = {0};
    int offset = 0;
#define BP_FAIL(...) do { if (err && errsz) snprintf(err, errsz, __VA_ARGS__); goto fail; } while (0)
    for (size_t li = 0; li < nlines; li++) {
        const char *src = lines[li];
        if (!src || !src[0] || src[0] == '#') continue;
        if (ts.nfields >= MAX_FIELDS) BP_FAIL("too many fields (max %d)", MAX_FIELDS);
        char *line = strdup(src);
        if (!line) BP_FAIL("out of memory");
        TypedField *tf = &ts.fields[ts.nfields];
        char *colon = strchr(line, ':');
        if (!colon || colon == line || (size_t)(colon - line) >= sizeof(tf->name)) {
            free(line);
            BP_FAIL("invalid field line");
        }
        size_t name_len = (size_t)(colon - line);
        memcpy(tf->name, line, name_len);
        tf->name[name_len] = '\0';
        tf->name_len = (int)name_len;
        tf->removed = 0;
        tf->default_kind = DK_NONE;
        tf->default_val[0] = '\0';
        char *type_spec = colon + 1;
        size_t ts_len = strlen(type_spec);
        if (ts_len >= 8 && strcmp(type_spec + ts_len - 8, ":removed") == 0) {
            type_spec[ts_len - 8] = '\0';
            tf->removed = 1;
        }
        char *default_check = strdup(type_spec);
        if (!default_check) { free(line); BP_FAIL("out of memory"); }
        TypedField checked_default = {0};
        tf->default_invalid = parse_default_modifier_checked(default_check, &checked_default) < 0;
        free(default_check);
        if (parse_default_modifier(type_spec, tf) < 0) {
            free_enum_values(tf);
            free(line);
            BP_FAIL("invalid nullability structure in field '%s'", tf->name);
        }
        packed_declared_type(type_spec, tf);
        if (tf->type == FT_NONE || tf->size <= 0) {
            free_enum_values(tf);
            free(line);
            BP_FAIL("unparseable type for field '%s'", tf->name);
        }
        ptypes[ts.nfields] = strdup(type_spec);
        free(line);
        if (!ptypes[ts.nfields]) { free_enum_values(tf); BP_FAIL("out of memory"); }
        tf->offset = offset;
        offset += tf->size;
        ts.nfields++;
        ts.typed = 1;
    }
    if (ts.nfields < 1) BP_FAIL("no fields");
    ts.total_size = offset;
    ts.nullmap_prefix = 1 + typed_nullmap_bytes(ts.nfields);
    ts.total_size += ts.nullmap_prefix;
    if (typed_schema_bind_packed(&ts, (const char *const *)ptypes,
                                 (size_t)ts.nfields, err, errsz) != 0)
        goto fail;
    ptypes_free(ptypes, ts.nfields);
    *out = ts;
    return 0;
fail:
    for (int i = 0; i < ts.nfields; i++) free_enum_values(&ts.fields[i]);
    ptypes_free(ptypes, ts.nfields);
    return -1;
#undef BP_FAIL
}

/* Find field index by name. Tombstoned fields are invisible to lookups. */
int typed_field_index(const TypedSchema *ts, const char *name) {
    if (!ts) return -1;
    for (int i = 0; i < ts->nfields; i++) {
        if (ts->fields[i].removed) continue;
        if (strcmp(ts->fields[i].name, name) == 0) return i;
    }
    return -1;
}

/* ---- Encode: JSON/CSV → binary ---- */

/* Copy up to (bufsz-1) chars of val/vlen into stack-local buf, null-terminate.
   Used for numeric parses where we need a C-string for strtoll/atof but don't
   want to null-terminate the source (mmap'd page cache, shared read). Fields
   wider than the buffer are truncated — numeric values are always < 32 chars. */
static inline void cbuf_from_span(char *buf, size_t bufsz,
                                  const char *val, size_t vlen) {
    size_t cl = vlen < bufsz - 1 ? vlen : bufsz - 1;
    memcpy(buf, val, cl);
    buf[cl] = '\0';
}

/* Length-based encoder: identical semantics to encode_field but takes an
   explicit vlen instead of requiring a null-terminated string. Used by the
   CSV path to parse directly against an mmap'd, unmodifiable buffer. */
/* Full-input parsers preserve syntax/range errors before stored bytes
   are changed. The void encoders retain legacy conversion semantics. */

static int is_ascii_space(char c) {
    return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

static void fmt_conv_err(char *err, size_t errsz, const TypedField *f,
                         const char *fmt, ...) {
    if (err && errsz > 0) {
        va_list ap;
        va_start(ap, fmt);
        int n = snprintf(err, errsz,
                         "value for field '%s' is not a valid %s: ",
                         f->name, typed_type_name(f->type));
        if (n > 0 && (size_t)n < errsz)
            vsnprintf(err + n, errsz - (size_t)n, fmt, ap);
        va_end(ap);
    }
}

/* Parse the whole span as optional-sign decimal digits (no fraction, no
   exponent, no other bytes). Leading zeros are valid at any length and
   do not count toward the magnitude budget — "0000000000000000000001"
   is 1. Only significant digits are bounded (≤19), with the sign-aware
   maximum. 0 = ok, -1 = syntax, -2 = int64 range. */
static int parse_full_i64(const char *val, size_t vlen, int64_t *out) {
    if (vlen == 0) return -1;
    size_t i = 0;
    int neg = 0;
    if (val[0] == '+' || val[0] == '-') { neg = (val[0] == '-'); i = 1; }
    if (i >= vlen) return -1;
    for (size_t k = i; k < vlen; k++)
        if (val[k] < '0' || val[k] > '9') return -1;
    while (i + 1 < vlen && val[i] == '0') i++;   /* leading zeros */
    size_t ndig = vlen - i;                      /* significant digits */
    const uint64_t maxmag = neg ? 9223372036854775808ull
                                : 9223372036854775807ull;
    if (ndig > 19) return -2;
    uint64_t mag = 0;
    for (; i < vlen; i++) {
        uint64_t d = (uint64_t)(val[i] - '0');
        if (mag > (maxmag - d) / 10) return -2;
        mag = mag * 10 + d;
    }
    /* mag <= 2^63; the negative path wraps 2^63 to its two's-complement
       int64 bit pattern (unsigned arithmetic is defined; the cast is
       implementation-defined and two's complement on all targets). */
    *out = neg ? (int64_t)(0u - mag) : (int64_t)mag;
    return 0;
}

static int conv_i16(const TypedField *f, const char *val, size_t vlen,
                    uint8_t *out, char *err, size_t errsz) {
    int64_t v;
    int rc = parse_full_i64(val, vlen, &v);
    if (rc == -1) {
        fmt_conv_err(err, errsz, f, "expected a whole decimal number");
        return -1;
    }
    if (rc == -2 || v < -32768 || v > 32767) {
        fmt_conv_err(err, errsz, f, "out of short range (-32768..32767)");
        return -1;
    }
    int16_t s = (int16_t)v;
    out[0] = (uint8_t)(((uint16_t)s >> 8) & 0xFF);
    out[1] = (uint8_t)s;
    return 0;
}

static int conv_i32(const TypedField *f, const char *val, size_t vlen,
                    uint8_t *out, char *err, size_t errsz) {
    int64_t v;
    int rc = parse_full_i64(val, vlen, &v);
    if (rc == -1) {
        fmt_conv_err(err, errsz, f, "expected a whole decimal number");
        return -1;
    }
    if (rc == -2 || v < -2147483648LL || v > 2147483647LL) {
        fmt_conv_err(err, errsz, f,
                     "out of int range (-2147483648..2147483647)");
        return -1;
    }
    int32_t s = (int32_t)v;
    out[0] = (uint8_t)(((uint32_t)s >> 24) & 0xFF);
    out[1] = (uint8_t)(((uint32_t)s >> 16) & 0xFF);
    out[2] = (uint8_t)(((uint32_t)s >> 8) & 0xFF);
    out[3] = (uint8_t)s;
    return 0;
}

static int conv_i64(const TypedField *f, const char *val, size_t vlen,
                    uint8_t *out, char *err, size_t errsz) {
    int64_t v;
    int rc = parse_full_i64(val, vlen, &v);
    if (rc == -1) {
        fmt_conv_err(err, errsz, f, "expected a whole decimal number");
        return -1;
    }
    if (rc == -2) {
        fmt_conv_err(err, errsz, f,
                     "out of signed 64-bit range (-9223372036854775808.."
                     "9223372036854775807)");
        return -1;
    }
    uint64_t u = (uint64_t)v;
    for (int b = 7; b >= 0; b--) { out[b] = (uint8_t)(u & 0xFF); u >>= 8; }
    return 0;
}

static int conv_u8(const TypedField *f, const char *val, size_t vlen,
                   uint8_t *out, char *err, size_t errsz) {
    int64_t v;
    int rc = parse_full_i64(val, vlen, &v);
    if (rc == -1) {
        fmt_conv_err(err, errsz, f, "expected a whole decimal number");
        return -1;
    }
    if (rc == -2 || v < 0 || v > 255) {
        fmt_conv_err(err, errsz, f, "out of byte range (0..255)");
        return -1;
    }
    out[0] = (uint8_t)v;
    return 0;
}

/* Finite binary floating parse via strtof/strtod (direct binary32 for
   float — no double round-trip). Rejects: junk suffixes, hex float
   syntax, non-finite spellings (inf/nan and overflow), and nonzero
   values that underflow to zero. Representable subnormals are accepted
   (ERANGE with a nonzero result). */
static int conv_f64(const TypedField *f, const char *val, size_t vlen,
                    uint8_t *out, char *err, size_t errsz) {
    char cbuf[64];
    if (vlen == 0 || vlen >= sizeof(cbuf)) {
        fmt_conv_err(err, errsz, f, "empty or over-long numeric text");
        return -1;
    }
    if (memchr(val, 'x', vlen) || memchr(val, 'X', vlen)) {
        fmt_conv_err(err, errsz, f, "hex float syntax is not accepted");
        return -1;
    }
    memcpy(cbuf, val, vlen);
    cbuf[vlen] = '\0';
    errno = 0;
    char *end = NULL;
    double v = strtod(cbuf, &end);
    if (end != cbuf + vlen) {
        fmt_conv_err(err, errsz, f, "trailing characters after number");
        return -1;
    }
    if (!isfinite(v)) {
        fmt_conv_err(err, errsz, f,
                     "only finite values are accepted (no inf/nan)");
        return -1;
    }
    if (errno == ERANGE && v == 0.0) {
        fmt_conv_err(err, errsz, f,
                     "nonzero value underflows to zero in double");
        return -1;
    }
    memcpy(out, &v, 8);
    return 0;
}

static int conv_f32(const TypedField *f, const char *val, size_t vlen,
                    uint8_t *out, char *err, size_t errsz) {
    char cbuf[64];
    if (vlen == 0 || vlen >= sizeof(cbuf)) {
        fmt_conv_err(err, errsz, f, "empty or over-long numeric text");
        return -1;
    }
    if (memchr(val, 'x', vlen) || memchr(val, 'X', vlen)) {
        fmt_conv_err(err, errsz, f, "hex float syntax is not accepted");
        return -1;
    }
    memcpy(cbuf, val, vlen);
    cbuf[vlen] = '\0';
    errno = 0;
    char *end = NULL;
    float v = strtof(cbuf, &end);
    if (end != cbuf + vlen) {
        fmt_conv_err(err, errsz, f, "trailing characters after number");
        return -1;
    }
    if (!isfinite((double)v)) {
        fmt_conv_err(err, errsz, f,
                     "only finite values are accepted (no inf/nan)");
        return -1;
    }
    if (errno == ERANGE && v == 0.0f) {
        fmt_conv_err(err, errsz, f,
                     "nonzero value underflows to zero in float");
        return -1;
    }
    memcpy(out, &v, 4);
    return 0;
}

/* Exact decimal text -> scaled int64 (value × 10^scale), ties away from
   zero, no double anywhere. Identical rounding for writes and criteria
   ensures a saved value matches its own literal.
   0 = ok, -1 = invalid syntax/unsupported field
   scale, -2 = out of range for the field's int64 scaled storage.
   Scale 0 is valid (mult 1). The magnitude bound is sign-aware:
   negatives may reach 2^63 (INT64_MIN). */
int conv_numeric_text(const TypedField *f, const char *val, size_t vlen,
                      int64_t *out, char *err, size_t errsz) {
    if (f->numeric_scale < 0 || f->numeric_scale > 18 ||
        f->numeric_scale_mult <= 0) {
        fmt_conv_err(err, errsz, f,
                     "field has an unsupported legacy scale; the object "
                     "needs a scale edit before writes");
        return -1;
    }
    /* Write/query/index literal parity: strip one outer ASCII
       whitespace run exactly as the write boundary does, so criterion
       text like " 0.145" matches a value written as "0.145". */
    while (vlen > 0 && is_ascii_space(val[0])) { val++; vlen--; }
    while (vlen > 0 && is_ascii_space(val[vlen - 1])) vlen--;
    size_t i = 0;
    int neg = 0;
    if (vlen && (val[0] == '+' || val[0] == '-')) { neg = (val[0]=='-'); i = 1; }
    size_t int_start = i;
    while (i < vlen && val[i] >= '0' && val[i] <= '9') i++;
    size_t int_len = i - int_start;
    size_t frac_len = 0;
    if (i < vlen && val[i] == '.') {
        i++;
        size_t fs = i;
        while (i < vlen && val[i] >= '0' && val[i] <= '9') i++;
        frac_len = i - fs;
    }
    long expv = 0;
    if (i < vlen && (val[i] == 'e' || val[i] == 'E')) {
        i++;
        int eneg = 0;
        if (i < vlen && (val[i] == '+' || val[i] == '-')) {
            eneg = (val[i] == '-'); i++;
        }
        size_t es = i;
        while (i < vlen && val[i] >= '0' && val[i] <= '9') i++;
        size_t el = i - es;
        if (el == 0 || el > 6) {
            fmt_conv_err(err, errsz, f, "exponent out of supported range");
            return -1;
        }
        for (size_t k = 0; k < el; k++) expv = expv * 10 + (val[es+k]-'0');
        if (eneg) expv = -expv;
        if (expv > 400000 || expv < -400000) {
            fmt_conv_err(err, errsz, f, "exponent out of supported range");
            return -1;
        }
    }
    if (i != vlen || (int_len + frac_len) == 0) {
        fmt_conv_err(err, errsz, f, "expected a decimal number");
        return -1;
    }
    if (memchr(val, 0, vlen)) {
        fmt_conv_err(err, errsz, f, "embedded NUL byte");
        return -1;
    }
    const uint64_t maxmag = neg ? 9223372036854775808ull      /* INT64_MIN */
                                : 9223372036854775807ull;
    const char *digits_int = val + int_start;
    const char *digits_frac = val + int_start + int_len + 1; /* past '.' */
    size_t total = int_len + frac_len;
    /* All-zero digits: the value is 0 whatever the exponent says (0e19
       is a valid zero), and leading zeros do not count toward the
       magnitude budget (0000000000000000000001 is 1). */
    size_t lz = 0;
    while (lz < total && (lz < int_len ? digits_int[lz]
                                       : digits_frac[lz - int_len]) == '0')
        lz++;
    if (lz == total) { *out = 0; return 0; }
    size_t sig = total - lz;
    /* stored = ±D × 10^te, te = scale - frac_len + exp; round the
       dropped tail half-away-from-zero. The round-up test is safe only
       when at least the dropped run's leading position exists in D:
       for total < k_drop the whole value is below half of the last kept
       place and rounds to zero (6e-100 at scale 2 → 0, not 0.01). */
    long te = (long)f->numeric_scale - (long)frac_len + expv;
    if (te >= 0) {
        if (sig > 19 || te > 18) {
            fmt_conv_err(err, errsz, f,
                         "out of range for numeric scale %d (stored as a "
                         "64-bit scaled integer)", f->numeric_scale);
            return -2;
        }
        uint64_t mag = 0;
        for (size_t k = 0; k < total; k++) {
            char c = (k < int_len) ? digits_int[k] : digits_frac[k - int_len];
            uint64_t d = (uint64_t)(c - '0');
            if (mag > (maxmag - d) / 10) {
                fmt_conv_err(err, errsz, f,
                             "out of range for numeric scale %d (stored as "
                             "a 64-bit scaled integer)", f->numeric_scale);
                return -2;
            }
            mag = mag * 10 + d;
        }
        for (long k = 0; k < te; k++) {
            if (mag > maxmag / 10) {
                fmt_conv_err(err, errsz, f,
                             "out of range for numeric scale %d",
                             f->numeric_scale);
                return -2;
            }
            mag *= 10;
        }
        *out = neg ? (int64_t)(0u - mag) : (int64_t)mag;
        return 0;
    }
    long k_drop = -te;   /* digit positions dropped by rounding */
    size_t q_len = (total > (size_t)k_drop) ? total - (size_t)k_drop : 0;
    uint64_t mag = 0;
    for (size_t k = 0; k < q_len; k++) {
        char c = (k < int_len) ? digits_int[k] : digits_frac[k - int_len];
        uint64_t d = (uint64_t)(c - '0');
        if (mag > (maxmag - d) / 10) {
            fmt_conv_err(err, errsz, f,
                         "out of range for numeric scale %d",
                         f->numeric_scale);
            return -2;
        }
        mag = mag * 10 + d;
    }
    int round_up = 0;
    if (total >= (size_t)k_drop) {
        size_t di = total - (size_t)k_drop;   /* first dropped digit */
        char c = (di < int_len) ? digits_int[di] : digits_frac[di - int_len];
        round_up = (c >= '5');   /* r >= 5*10^(k-1) ⟺ 2r ≥ 10^k */
    }
    if (round_up) {
        if (mag >= maxmag) {
            fmt_conv_err(err, errsz, f,
                         "out of range for numeric scale %d",
                         f->numeric_scale);
            return -2;
        }
        mag++;
    }
    *out = neg ? (int64_t)(0u - mag) : (int64_t)mag;
    return 0;
}

static int conv_numeric(const TypedField *f, const char *val, size_t vlen,
                        uint8_t *out, char *err, size_t errsz) {
    int64_t v;
    if (conv_numeric_text(f, val, vlen, &v, err, errsz) != 0) return -1;
    uint64_t u = (uint64_t)v;
    for (int b = 7; b >= 0; b--) { out[b] = (uint8_t)(u & 0xFF); u >>= 8; }
    return 0;
}

/* Strict encoder for the grammar-backed scalar types — the single place
   their bytes are packed. 0 = ok, -1 = not in the type's grammar. Callers
   decide what an invalid span means (error vs. zero-fill). */
static int encode_grammar_scalar(const TypedField *f, const char *val,
                                 size_t vlen, uint8_t *out) {
    switch (f->type) {
    case FT_BOOL: {
        uint8_t b;
        if (sg_bool(val, vlen, &b)) return -1;
        out[0] = b;
        return 0;
    }
    case FT_DATE: {
        int32_t d;
        if (sg_date(val, vlen, &d)) return -1;
        out[0] = (uint8_t)(d >> 24); out[1] = (uint8_t)(d >> 16);
        out[2] = (uint8_t)(d >> 8);  out[3] = (uint8_t)d;
        return 0;
    }
    case FT_DATETIME: {
        int32_t d; uint32_t t;
        if (sg_datetime(val, vlen, &d, &t)) return -1;
        out[0] = (uint8_t)(d >> 24); out[1] = (uint8_t)(d >> 16);
        out[2] = (uint8_t)(d >> 8);  out[3] = (uint8_t)d;
        out[4] = (uint8_t)(t >> 16); out[5] = (uint8_t)(t >> 8); out[6] = (uint8_t)t;
        return 0;
    }
    case FT_DATETIMEMS: {
        int32_t d; uint32_t ms;
        if (sg_datetimems(val, vlen, &d, &ms)) return -1;
        out[0] = (uint8_t)(d >> 24);  out[1] = (uint8_t)(d >> 16);
        out[2] = (uint8_t)(d >> 8);   out[3] = (uint8_t)d;
        out[4] = (uint8_t)(ms >> 24); out[5] = (uint8_t)(ms >> 16);
        out[6] = (uint8_t)(ms >> 8);  out[7] = (uint8_t)ms;
        return 0;
    }
    case FT_TIME: {
        uint32_t s;
        if (sg_time(val, vlen, &s)) return -1;
        out[0] = (uint8_t)(s >> 16); out[1] = (uint8_t)(s >> 8); out[2] = (uint8_t)s;
        return 0;
    }
    case FT_UUID: return sg_uuid(val, vlen, out);
    case FT_IPV4: return sg_ipv4(val, vlen, out);
    case FT_IPV6: return sg_ipv6(val, vlen, out);
    default: return -1;
    }
}

static const char *grammar_scalar_hint(enum FieldType t) {
    switch (t) {
    case FT_BOOL: return "expected true/false (t, f, yes, no, on, off, 1, 0)";
    case FT_DATE: return "expected YYYYMMDD or YYYY-MM-DD (a real calendar date)";
    case FT_DATETIME: return "expected YYYYMMDDHHMMSS, 'YYYY-MM-DD HH:MM:SS' or 'YYYY-MM-DDTHH:MM:SS'";
    case FT_DATETIMEMS: return "expected YYYYMMDDHHMMSSfff or 'YYYY-MM-DD HH:MM:SS.fff' (exactly 3 fraction digits)";
    case FT_TIME: return "expected HH:MM:SS (00:00:00..23:59:59)";
    case FT_UUID: return "expected 32 hex digits or the 36-character dashed form";
    case FT_IPV4: return "not a valid IPv4 address";
    case FT_IPV6: return "not a valid IPv6 address";
    default: return "invalid value";
    }
}

int encode_field_checked(const TypedField *f, const char *val, size_t vlen,
                         uint8_t *out, char *err, size_t errsz) {
    if (err && errsz > 0) err[0] = '\0';
    if (!val) vlen = 0;
    /* Strip one outer ASCII whitespace run for the
       scalar numeric types ONLY — varchar, enum and every other type is
       byte-exact (trimming would rewrite stored content and could select
       a different enum member). Embedded whitespace inside scalars is
       rejected by the parsers. */
    switch (f->type) {
    case FT_SHORT: case FT_INT: case FT_LONG: case FT_TIMESTAMP:
    case FT_BYTE: case FT_NUMERIC: case FT_DOUBLE: case FT_FLOAT:
        while (vlen > 0 && is_ascii_space(val[0])) { val++; vlen--; }
        while (vlen > 0 && is_ascii_space(val[vlen - 1])) vlen--;
        break;
    default:
        break;
    }
    if (vlen == 0) {
        switch (f->type) {
        case FT_BOOL: case FT_DATE: case FT_DATETIME: case FT_DATETIMEMS:
        case FT_TIME: case FT_UUID: case FT_IPV4: case FT_IPV6:
            /* R4: an empty span is not a value of these types; NULL is
               expressed by the caller (JSON null / omitted / delimited
               empty cell), never by a zero-length string reaching here. */
            fmt_conv_err(err, errsz, f, "empty value");
            return -1;
        case FT_ENUM:
            /* Empty is invalid unless it is an explicit declared member. */
            if (enum_value_index(f, val, 0) < 0) {
                fmt_conv_err(err, errsz, f, "unknown enum member");
                return -1;
            }
            break;
        default:
            break;
        }
        /* Historic zero-filled representation for the remaining types. */
        memset(out, 0, f->size);
        return 0;
    }
    switch (f->type) {
    case FT_SHORT:
        return conv_i16(f, val, vlen, out, err, errsz);
    case FT_INT:
        return conv_i32(f, val, vlen, out, err, errsz);
    case FT_LONG:
    case FT_TIMESTAMP:
        return conv_i64(f, val, vlen, out, err, errsz);
    case FT_BYTE:
        return conv_u8(f, val, vlen, out, err, errsz);
    case FT_NUMERIC:
        return conv_numeric(f, val, vlen, out, err, errsz);
    case FT_DOUBLE:
        return conv_f64(f, val, vlen, out, err, errsz);
    case FT_FLOAT:
        return conv_f32(f, val, vlen, out, err, errsz);
    case FT_VARCHAR:
        /* Reject overlength input before the legacy encoder can truncate it. */
        if ((int)vlen > f->size - 2) {
            fmt_conv_err(err, errsz, f,
                         "%zu bytes exceeds max %d", vlen, f->size - 2);
            return -1;
        }
        break;
    case FT_BOOL: case FT_DATE: case FT_DATETIME: case FT_DATETIMEMS:
    case FT_TIME: case FT_UUID: case FT_IPV4: case FT_IPV6:
        if (encode_grammar_scalar(f, val, vlen, out)) {
            fmt_conv_err(err, errsz, f, grammar_scalar_hint(f->type));
            return -1;
        }
        return 0;
    case FT_ENUM:
        if (enum_value_index(f, val, vlen) < 0) {
            fmt_conv_err(err, errsz, f, "unknown enum member");
            return -1;
        }
        break; /* encode_field_len writes the index */
    default:
        break;
    }
    encode_field_len(f, val, vlen, out);
    return 0;
}

/* 1 iff f is a uuid field and v is a valid uuid literal (including the
   brace-wrapped form). Used to exempt such values from the "starts with
   '{' ⇒ computed-update object" gate. */
int value_is_braced_uuid(const TypedField *f, const char *v, size_t n) {
    uint8_t tmp[16];
    return f->type == FT_UUID && n && v[0] == '{' && sg_uuid(v, n, tmp) == 0;
}

/* Truth value of an already-validated bool literal (grammar: sg_bool);
   0 for anything the grammar rejects. */
uint8_t scalar_bool_value(const char *s) {
    uint8_t b = 0;
    if (s && sg_bool(s, strlen(s), &b)) b = 0;
    return b;
}

void encode_field_len(const TypedField *f, const char *val, size_t vlen,
                      uint8_t *out) {
    if (!val || vlen == 0) {
        memset(out, 0, f->size);
        return;
    }
    switch (f->type) {
    case FT_VARCHAR: {
        /* Layout: [uint16 BE length][content]. Content max = f->size - 2. */
        int content_max = f->size - 2;
        if ((int)vlen > content_max) vlen = content_max;
        out[0] = (uint8_t)((vlen >> 8) & 0xFF);
        out[1] = (uint8_t)(vlen & 0xFF);
        memcpy(out + 2, val, vlen);
        break;
    }
    case FT_LONG:
    case FT_TIMESTAMP: {
        /* Both store an int64 BE. Same encoding; FT_TIMESTAMP just
           carries the additional semantic that the value is Unix
           epoch milliseconds (drives auto_create / auto_update). */
        char cbuf[32]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        int64_t v = strtoll(cbuf, NULL, 10);
        out[0] = (v >> 56) & 0xFF; out[1] = (v >> 48) & 0xFF;
        out[2] = (v >> 40) & 0xFF; out[3] = (v >> 32) & 0xFF;
        out[4] = (v >> 24) & 0xFF; out[5] = (v >> 16) & 0xFF;
        out[6] = (v >> 8) & 0xFF;  out[7] = v & 0xFF;
        break;
    }
    case FT_INT: {
        char cbuf[16]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        int32_t v = (int32_t)atoi(cbuf);
        out[0] = (v >> 24) & 0xFF; out[1] = (v >> 16) & 0xFF;
        out[2] = (v >> 8) & 0xFF;  out[3] = v & 0xFF;
        break;
    }
    case FT_SHORT: {
        char cbuf[16]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        int16_t v = (int16_t)atoi(cbuf);
        out[0] = (v >> 8) & 0xFF; out[1] = v & 0xFF;
        break;
    }
    case FT_DOUBLE: {
        char cbuf[48]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        double v = atof(cbuf);
        memcpy(out, &v, 8);
        break;
    }
    case FT_FLOAT: {
        char cbuf[48]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        float v = (float)atof(cbuf);
        memcpy(out, &v, 4);
        break;
    }
    case FT_BYTE: {
        char cbuf[8]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        out[0] = (uint8_t)atoi(cbuf);
        break;
    }
    case FT_BOOL: case FT_DATE: case FT_DATETIME: case FT_DATETIMEMS:
    case FT_TIME: case FT_UUID: case FT_IPV4: case FT_IPV6:
        /* Lenient wrapper over the strict grammar: server-generated and
           internal callers only; invalid input zero-fills. Client input
           goes through encode_field_checked. */
        if (encode_grammar_scalar(f, val, vlen, out)) memset(out, 0, f->size);
        break;
    case FT_NUMERIC: {
        char cbuf[48]; cbuf_from_span(cbuf, sizeof(cbuf), val, vlen);
        double dv = atof(cbuf);
        int64_t v = (int64_t)(dv * f->numeric_scale_mult + (dv >= 0 ? 0.5 : -0.5));
        out[0] = (v >> 56) & 0xFF; out[1] = (v >> 48) & 0xFF;
        out[2] = (v >> 40) & 0xFF; out[3] = (v >> 32) & 0xFF;
        out[4] = (v >> 24) & 0xFF; out[5] = (v >> 16) & 0xFF;
        out[6] = (v >> 8) & 0xFF;  out[7] = v & 0xFF;
        break;
    }
    case FT_ENUM: {
        /* Look up val in the value list; write the byte index (1 or 2
           bytes BE based on f->enum_width). On miss, zero the field —
           the JSON parse layer above is responsible for rejecting
           unknown values before we get here. enum_width is always
           f->size for FT_ENUM. */
        int idx = enum_value_index(f, (const char *)val, vlen);
        if (idx < 0) {
            memset(out, 0, f->size);
            break;
        }
        if (f->enum_width == 2) {
            out[0] = (uint8_t)((idx >> 8) & 0xFF);
            out[1] = (uint8_t)(idx & 0xFF);
        } else {
            out[0] = (uint8_t)(idx & 0xFF);
        }
        break;
    }
    default:
        memset(out, 0, f->size);
        break;
    }
}

/* Backward-compatible wrapper. Every existing caller passes a null-terminated
   C-string; for those, strlen is free (short strings are L1-hot). The CSV
   path is the only caller that benefits from the length-based variant, and
   it calls encode_field_len directly. */
void encode_field(const TypedField *f, const char *val, uint8_t *out) {
    encode_field_len(f, val, val ? strlen(val) : 0, out);
}

/* Index-key encoder — see types.h for contract. Writes memcmp-sortable bytes
   per type:
     varchar  — raw content bytes, no 2-byte length prefix (vlen out)
     bool     — 1 byte (0/1)
     byte     — 1 byte unsigned
     short    — 2 bytes BE int16 with top-bit flipped
     int      — 4 bytes BE int32 with top-bit flipped
     long     — 8 bytes BE int64 with top-bit flipped
     numeric  — 8 bytes BE int64 × 10^S with top-bit flipped
     date     — 4 bytes BE int32 with top-bit flipped (dates are always
                positive but flip kept for consistency with other signed types)
     datetime — 4 bytes BE flipped-int32 date + 3 bytes BE seconds-of-day
     double   — 8 bytes BE with IEEE-754 total-order transform */
void encode_field_text_for_index(const TypedField *f, const char *val, size_t vlen,
                            uint8_t *out, size_t *out_len) {
    if (!val || vlen == 0) {
        /* Empty / null input. For fixed-width fields we zero f->size bytes
           and the caller sees a sort-minimum key. For varchar we emit zero
           bytes (length=0 sorts before any non-empty). */
        if (f->type == FT_VARCHAR) { *out_len = 0; return; }
        memset(out, 0, f->size);
        *out_len = f->size;
        return;
    }
    switch (f->type) {
    case FT_VARCHAR: {
        /* Raw content, up to vlen bytes. No length prefix — val_cmp does the
           length tiebreak. Cap at f->size - 2 to match on-disk content cap. */
        size_t cap = (size_t)(f->size - 2);
        if (vlen > cap) vlen = cap;
        memcpy(out, val, vlen);
        *out_len = vlen;
        break;
    }
    case FT_LONG:
    case FT_TIMESTAMP: {
        /* Same index-key shape — top-bit-flipped BE int64 gives a memcmp
           total order over the signed range. */
        assert(val[vlen] == '\0');
        int64_t v = strtoll(val, NULL, 10);
        uint64_t u = (uint64_t)v ^ (1ULL << 63);
        out[0] = (u >> 56) & 0xFF; out[1] = (u >> 48) & 0xFF;
        out[2] = (u >> 40) & 0xFF; out[3] = (u >> 32) & 0xFF;
        out[4] = (u >> 24) & 0xFF; out[5] = (u >> 16) & 0xFF;
        out[6] = (u >> 8) & 0xFF;  out[7] = u & 0xFF;
        *out_len = 8;
        break;
    }
    case FT_INT: {
        assert(val[vlen] == '\0');
        int32_t v = (int32_t)strtoll(val, NULL, 10);
        uint32_t u = (uint32_t)v ^ 0x80000000u;
        out[0] = (u >> 24) & 0xFF; out[1] = (u >> 16) & 0xFF;
        out[2] = (u >> 8) & 0xFF;  out[3] = u & 0xFF;
        *out_len = 4;
        break;
    }
    case FT_SHORT: {
        assert(val[vlen] == '\0');
        int16_t v = (int16_t)strtoll(val, NULL, 10);
        uint16_t u = (uint16_t)v ^ 0x8000u;
        out[0] = (u >> 8) & 0xFF; out[1] = u & 0xFF;
        *out_len = 2;
        break;
    }
    case FT_DOUBLE: {
        assert(val[vlen] == '\0');
        double v = strtod(val, NULL);
        uint64_t bits;
        memcpy(&bits, &v, 8);
        if (bits == (1ULL << 63)) bits = 0;  /* canonicalise -0.0 to +0.0 */
        /* IEEE-754 total order: if sign bit set (negative), flip all bits;
           else flip just the sign bit. Maps all doubles to a monotonic
           unsigned key under memcmp. */
        if (bits & (1ULL << 63)) bits = ~bits;
        else bits ^= (1ULL << 63);
        out[0] = (bits >> 56) & 0xFF; out[1] = (bits >> 48) & 0xFF;
        out[2] = (bits >> 40) & 0xFF; out[3] = (bits >> 32) & 0xFF;
        out[4] = (bits >> 24) & 0xFF; out[5] = (bits >> 16) & 0xFF;
        out[6] = (bits >> 8) & 0xFF;  out[7] = bits & 0xFF;
        *out_len = 8;
        break;
    }
    case FT_FLOAT: {
        assert(val[vlen] == '\0');
        float v = strtof(val, NULL);
        uint32_t bits;
        memcpy(&bits, &v, 4);
        if (bits == 0x80000000u) bits = 0;  /* canonicalise -0.0 to +0.0 */
        /* IEEE-754 total order: if sign bit set (negative), flip all bits;
           else flip just the sign bit. Maps all floats to a monotonic
           unsigned key under memcmp. */
        if (bits & 0x80000000u) bits = ~bits;
        else bits ^= 0x80000000u;
        out[0] = (bits >> 24) & 0xFF; out[1] = (bits >> 16) & 0xFF;
        out[2] = (bits >> 8) & 0xFF;  out[3] = bits & 0xFF;
        *out_len = 4;
        break;
    }
    case FT_BOOL: {
        out[0] = (vlen > 0 && (val[0] == 't' || val[0] == 'T' || val[0] == '1')) ? 1 : 0;
        *out_len = 1;
        break;
    }
    case FT_BYTE: {
        assert(val[vlen] == '\0');
        out[0] = (uint8_t)strtoll(val, NULL, 10);
        *out_len = 1;
        break;
    }
    case FT_DATE: {
        char clean[16]; int ci = 0;
        for (size_t i = 0; i < vlen && ci < 8; i++)
            if (val[i] >= '0' && val[i] <= '9') clean[ci++] = val[i];
        clean[ci] = '\0';
        int32_t v = (int32_t)atoi(clean);
        uint32_t u = (uint32_t)v ^ 0x80000000u;
        out[0] = (u >> 24) & 0xFF; out[1] = (u >> 16) & 0xFF;
        out[2] = (u >> 8) & 0xFF;  out[3] = u & 0xFF;
        *out_len = 4;
        break;
    }
    case FT_DATETIME: {
        char clean[16]; int ci = 0;
        for (size_t i = 0; i < vlen && ci < 14; i++)
            if (val[i] >= '0' && val[i] <= '9') clean[ci++] = val[i];
        while (ci < 14) clean[ci++] = '0';
        clean[14] = '\0';
        char datebuf[9]; memcpy(datebuf, clean, 8); datebuf[8] = '\0';
        int32_t d = (int32_t)atoi(datebuf);
        uint32_t du = (uint32_t)d ^ 0x80000000u;
        out[0] = (du >> 24) & 0xFF; out[1] = (du >> 16) & 0xFF;
        out[2] = (du >> 8) & 0xFF;  out[3] = du & 0xFF;
        int hh = (clean[8]-'0')*10 + (clean[9]-'0');
        int mm = (clean[10]-'0')*10 + (clean[11]-'0');
        int ss = (clean[12]-'0')*10 + (clean[13]-'0');
        uint32_t t = (uint32_t)hh * 3600u + (uint32_t)mm * 60u + (uint32_t)ss;
        out[4] = (uint8_t)(t >> 16);
        out[5] = (uint8_t)(t >> 8);
        out[6] = (uint8_t)t;
        *out_len = 7;
        break;
    }
    case FT_DATETIMEMS: {
        char clean[24]; int ci = 0;
        for (size_t i = 0; i < vlen && ci < 17; i++)
            if (val[i] >= '0' && val[i] <= '9') clean[ci++] = val[i];
        while (ci < 17) clean[ci++] = '0';
        clean[17] = '\0';
        char datebuf[9]; memcpy(datebuf, clean, 8); datebuf[8] = '\0';
        int32_t d = (int32_t)atoi(datebuf);
        uint32_t du = (uint32_t)d ^ 0x80000000u;
        out[0] = (du >> 24) & 0xFF; out[1] = (du >> 16) & 0xFF;
        out[2] = (du >> 8) & 0xFF;  out[3] = du & 0xFF;
        int hh = (clean[8]-'0')*10 + (clean[9]-'0');
        int mm = (clean[10]-'0')*10 + (clean[11]-'0');
        int ss = (clean[12]-'0')*10 + (clean[13]-'0');
        int fff = (clean[14]-'0')*100 + (clean[15]-'0')*10 + (clean[16]-'0');
        uint32_t ms = (uint32_t)((hh * 3600 + mm * 60 + ss) * 1000 + fff);
        out[4] = (ms >> 24) & 0xFF; out[5] = (ms >> 16) & 0xFF;
        out[6] = (ms >> 8) & 0xFF;  out[7] = ms & 0xFF;
        *out_len = 8;
        break;
    }
    case FT_TIME: {
        /* Parse "HH:MM:SS" into 3 bytes, top-bit flip for sorted index */
        int hh = 0, mm = 0, ss = 0;
        if (vlen >= 8) {
            hh = (val[0]-'0')*10 + (val[1]-'0');
            mm = (val[3]-'0')*10 + (val[4]-'0');
            ss = (val[6]-'0')*10 + (val[7]-'0');
        }
        uint32_t secs = hh * 3600 + mm * 60 + ss;
        uint32_t u = secs ^ 0x800000u;  /* top-bit flip to sort correctly */
        out[0] = (u >> 16) & 0xFF;
        out[1] = (u >> 8) & 0xFF;
        out[2] = u & 0xFF;
        *out_len = 3;
        break;
    }
    case FT_UUID: {
        /* Same as encode_field_len - parse 32 hex digits to 16 bytes BE */
        uint8_t buf[16] = {0};
        int pos = 0;
        for (size_t i = 0; i < vlen && pos < 32; i++) {
            char c = val[i];
            if (c == '-') continue;
            int nibble = -1;
            if (c >= '0' && c <= '9') nibble = c - '0';
            else if (c >= 'a' && c <= 'f') nibble = c - 'a' + 10;
            else if (c >= 'A' && c <= 'F') nibble = c - 'A' + 10;
            if (nibble < 0) { pos = 0; break; }
            if (pos % 2 == 0) buf[pos / 2] = nibble << 4;
            else buf[pos / 2] |= nibble;
            pos++;
        }
        if (pos != 32) memset(buf, 0, 16);
        memcpy(out, buf, 16);
        *out_len = 16;
        break;
    }
    case FT_IPV4: {
        char ipbuf[16];
        size_t n = vlen < sizeof(ipbuf) - 1 ? vlen : sizeof(ipbuf) - 1;
        memcpy(ipbuf, val, n);
        ipbuf[n] = '\0';
        if (n == 0 || inet_pton(AF_INET, ipbuf, out) != 1)
            memset(out, 0, 4);
        *out_len = 4;
        break;
    }
    case FT_IPV6: {
        char ipbuf[46];
        size_t n = vlen < sizeof(ipbuf) - 1 ? vlen : sizeof(ipbuf) - 1;
        memcpy(ipbuf, val, n);
        ipbuf[n] = '\0';
        if (n == 0 || inet_pton(AF_INET6, ipbuf, out) != 1)
            memset(out, 0, 16);
        *out_len = 16;
        break;
    }
    case FT_NUMERIC: {
        /* Exact: the same conversion as the write path, so a saved
           value is always found by its own literal. Invalid or
           out-of-range literals evaluate to 0 — identical to the
           scan-side criterion compiler, so indexed and scan routes
           agree for junk input too (the historic atof behavior). */
        int64_t v;
        if (conv_numeric_text(f, val, vlen, &v, NULL, 0) != 0) v = 0;
        uint64_t u = (uint64_t)v ^ (1ULL << 63);
        out[0] = (u >> 56) & 0xFF; out[1] = (u >> 48) & 0xFF;
        out[2] = (u >> 40) & 0xFF; out[3] = (u >> 32) & 0xFF;
        out[4] = (u >> 24) & 0xFF; out[5] = (u >> 16) & 0xFF;
        out[6] = (u >> 8) & 0xFF;  out[7] = u & 0xFF;
        *out_len = 8;
        break;
    }
    case FT_ENUM: {
        /* Index-key for enum = byte-index encoding identical to the
           stored record bytes. On miss (criterion uses a value not in
           the list), emit a sentinel that doesn't match any valid
           record: out_len = 0 ensures the bitmap dict lookup misses
           cleanly, and any btree range/eq search using this key
           finds nothing — which is the right answer for a query
           filtering on a value that doesn't exist. */
        int idx = enum_value_index(f, (const char *)val, vlen);
        if (idx < 0) {
            *out_len = 0;
            break;
        }
        if (f->enum_width == 2) {
            out[0] = (uint8_t)((idx >> 8) & 0xFF);
            out[1] = (uint8_t)(idx & 0xFF);
            *out_len = 2;
        } else {
            out[0] = (uint8_t)(idx & 0xFF);
            *out_len = 1;
        }
        break;
    }
    default:
        memset(out, 0, f->size);
        *out_len = f->size;
        break;
    }
}

/* Direct typed-binary → index-key. Reads the field's stored bytes at
   f->offset and emits the same memcmp-sortable encoding as
   encode_field_text_for_index would for equivalent text input. Skips the
   typed→ASCII render step on integer/date/numeric fields. */
void typed_field_to_index_key(const TypedSchema *ts, const uint8_t *data,
                              size_t data_len, int field_idx,
                              uint8_t *out, size_t *out_len) {
    const TypedField *f = &ts->fields[field_idx];
    static const uint8_t zero_field[65537];
    const uint8_t *src = ((size_t)f->offset + (size_t)f->size > data_len)
        ? zero_field
        : data + f->offset;
    switch (f->type) {
    case FT_VARCHAR: {
        /* Stored as [uint16 BE length][content]. Index key = raw content. */
        int content_max = f->size - 2;
        int len = ((int)src[0] << 8) | (int)src[1];
        if (len > content_max) len = content_max;
        if (len < 0) len = 0;
        memcpy(out, src + 2, (size_t)len);
        *out_len = (size_t)len;
        break;
    }
    case FT_LONG:
    case FT_NUMERIC:
    case FT_TIMESTAMP: {
        /* Stored BE signed — flip top bit for memcmp total-order. */
        memcpy(out, src, 8);
        out[0] ^= 0x80;
        *out_len = 8;
        break;
    }
    case FT_INT:
    case FT_DATE: {
        memcpy(out, src, 4);
        out[0] ^= 0x80;
        *out_len = 4;
        break;
    }
    case FT_SHORT: {
        memcpy(out, src, 2);
        out[0] ^= 0x80;
        *out_len = 2;
        break;
    }
    case FT_DATETIME: {
        /* int32 BE date (flip) + 3-byte BE seconds (unsigned). */
        memcpy(out, src, 7);
        out[0] ^= 0x80;
        *out_len = 7;
        break;
    }
    case FT_DATETIMEMS: {
        /* int32 BE date (flip) + uint32 BE ms-of-day (already unsigned-sortable). */
        memcpy(out, src, 8);
        out[0] ^= 0x80;
        *out_len = 8;
        break;
    }
    case FT_TIME: {
        /* 3 bytes, flip top bit for sorted index */
        memcpy(out, src, 3);
        out[0] ^= 0x80;
        *out_len = 3;
        break;
    }
    case FT_UUID: {
        /* Raw 16 bytes - memcmp natural, no flip needed */
        memcpy(out, src, 16);
        *out_len = 16;
        break;
    }
    case FT_IPV4: {
        memcpy(out, src, 4);
        *out_len = 4;
        break;
    }
    case FT_IPV6: {
        memcpy(out, src, 16);
        *out_len = 16;
        break;
    }
    case FT_DOUBLE: {
        /* Stored as host-byte-order memcpy of the double (see encode_field_len).
           For index: reinterpret as uint64, apply IEEE-754 total-order flip,
           emit big-endian. */
        double v;
        memcpy(&v, src, 8);
        uint64_t bits;
        memcpy(&bits, &v, 8);
        if (bits == (1ULL << 63)) bits = 0;  /* canonicalise -0.0 to +0.0 */
        if (bits & (1ULL << 63)) bits = ~bits;
        else bits ^= (1ULL << 63);
        out[0] = (bits >> 56) & 0xFF; out[1] = (bits >> 48) & 0xFF;
        out[2] = (bits >> 40) & 0xFF; out[3] = (bits >> 32) & 0xFF;
        out[4] = (bits >> 24) & 0xFF; out[5] = (bits >> 16) & 0xFF;
        out[6] = (bits >> 8) & 0xFF;  out[7] = bits & 0xFF;
        *out_len = 8;
        break;
    }
    case FT_FLOAT: {
        /* Stored as host-byte-order memcpy of the float (see encode_field_len).
           For index: reinterpret as uint32, apply IEEE-754 total-order flip,
           emit big-endian. */
        float v;
        memcpy(&v, src, 4);
        uint32_t bits;
        memcpy(&bits, &v, 4);
        if (bits == 0x80000000u) bits = 0;  /* canonicalise -0.0 to +0.0 */
        if (bits & 0x80000000u) bits = ~bits;
        else bits ^= 0x80000000u;
        out[0] = (bits >> 24) & 0xFF; out[1] = (bits >> 16) & 0xFF;
        out[2] = (bits >> 8) & 0xFF;  out[3] = bits & 0xFF;
        *out_len = 4;
        break;
    }
    case FT_BOOL:
    case FT_BYTE:
        out[0] = src[0];
        *out_len = 1;
        break;
    case FT_ENUM:
        /* Stored bytes ARE the index-key encoding (1 or 2 bytes BE).
           Memcpy through; bitmap dict lookups use byte-equality on
           these. */
        if (f->enum_width == 2) {
            out[0] = src[0]; out[1] = src[1];
            *out_len = 2;
        } else {
            out[0] = src[0];
            *out_len = 1;
        }
        break;
    default:
        *out_len = 0;
        break;
    }
}

/* 1 iff the provided span parses cleanly for the sentinel-typed fields
   (uuid/ipv4/ipv6). A malformed span encodes to the all-zero sentinel;
   under nullmap rendering a bit-clear zero would surface as a visible
   0.0.0.0 / :: / nil-uuid, so the JSON encoders store NULL instead —
   the historical "unset sentinel" convention. A well-formed 0.0.0.0 /
   :: / nil uuid parses and stays a real (bit-clear) zero value. */
int encode_json_field_checked(const TypedField *f, const char *val,
                                      size_t vlen, int was_quoted,
                                      uint8_t *out, char *err, size_t errsz) {
    if (!was_quoted || !typed_json_string_type(f->type))
        return encode_field_checked(f, val, vlen, out, err, errsz);
    char *decoded = NULL;
    size_t decoded_len = 0;
    errno = 0;
    if (json_unescape_cstring(val, vlen, &decoded, &decoded_len) != 0) {
        int decode_errno = errno;
        if (err && errsz)
            snprintf(err, errsz, decode_errno == ENOMEM
                     ? "out of memory decoding JSON value for field '%s'"
                     : "invalid JSON escape in value for field '%s'",
                     f->name);
        errno = decode_errno;
        return -1;
    }
    int rc = encode_field_checked(f, decoded, decoded_len, out, err, errsz);
    free(decoded);
    return rc;
}

/* R4: types for which a zero-length string is an invalid value (it must
   reach encode_field_checked, which rejects it) rather than the historic
   "no value" no-op. */
static int empty_span_invalid(enum FieldType t) {
    switch (t) {
    case FT_BOOL: case FT_DATE: case FT_DATETIME: case FT_DATETIMEMS:
    case FT_TIME: case FT_UUID: case FT_IPV4: case FT_IPV6: case FT_ENUM:
        return 1;
    default:
        return 0;
    }
}

int typed_encode(const TypedSchema *ts, const char *json, uint8_t *out,
                 int out_size, char *err_buf, size_t err_buf_size) {
    if (!ts || !ts->typed || out_size < ts->total_size) return -1;
    memset(out, 0, ts->total_size);
    if (err_buf && err_buf_size > 0) err_buf[0] = '\0';
    /* Null bitmap head — no defaults pass here, so bits are only set by
       explicit JSON null spans below. */
    out[0] = (uint8_t)typed_nullmap_bytes(ts->nfields);

    /* Walk the JSON object exactly once. For each top-level field we
       encounter, match against the schema inline and call encode_field_len
       on the (ptr, len) span directly — no intermediate storage, no
       per-field malloc, no fixed-size bucket of unknown fields to cap.
       Unknown fields are skipped via json_skip_value; they contribute
       zero memory footprint. */
    const char *p = json_skip(json);
    if (*p != '{') return ts->total_size;
    p++;
    while (*p) {
        p = json_skip(p);
        if (*p == '}') break;
        if (*p == ',') { p++; continue; }
        if (*p != '"') break;

        p++;
        const char *fname = p;
        while (*p && !(*p == '"' && *(p - 1) != '\\')) p++;
        size_t flen = p - fname;
        if (*p == '"') p++;
        p = json_skip(p);
        if (*p != ':') break;
        p = json_skip(p + 1);

        const char *vstart = p;
        p = json_skip_value(p);
        size_t vlen = p - vstart;

        /* Match against the schema. Linear scan is fine — typical schema
           has <30 fields and the memcmp is short. name_len is cached on
           the TypedField (set in load_typed_schema). */
        for (int i = 0; i < ts->nfields; i++) {
            if (ts->fields[i].removed) continue;
            if ((int)flen != ts->fields[i].name_len) continue;
            if (memcmp(fname, ts->fields[i].name, flen) != 0) continue;
            /* Strip surrounding quotes for string values; numeric/bool/
               array/object literals pass through as-is. */
            const char *ev = vstart; size_t el = vlen;
            int was_quoted = (el >= 2 && ev[0] == '"' && ev[el - 1] == '"');
            if (was_quoted) { ev++; el -= 2; }
            if (!was_quoted && json_span_is_null(vstart, vlen)) {
                if (ts->fields[i].not_null) return -2;
                /* JSON null — set the bit; bytes stay zero from the memset. */
                typed_set_null(out + 1, ts->nullmap_prefix - 1, i);
                break;
            }
            if (el > 0 || empty_span_invalid(ts->fields[i].type)) {
                /* Decode eligible JSON string fields exactly once before
                   full-span conversion; non-JSON defaults use the literal path. */
                if (encode_json_field_checked(&ts->fields[i], ev, el, was_quoted,
                                              out + ts->nullmap_prefix + ts->fields[i].offset,
                                              err_buf, err_buf_size) != 0)
                    return -2;
            }
            break;
        }
    }
    return ts->total_size;
}

/* ---- Default value generators (no side-effects, no OUT()) ---- */

/* Current datetime as "yyyyMMddHHmmss" into buf (>= 15 bytes) */
static void gen_datetime_now(char *buf, size_t bufsz) {
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);
    snprintf(buf, bufsz, "%04d%02d%02d%02d%02d%02d",
             tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
             tm.tm_hour, tm.tm_min, tm.tm_sec);
}

/* Current Unix epoch milliseconds as a decimal string into buf
   (>= 21 bytes for the 19-digit max + sign + NUL). Used by
   FT_TIMESTAMP's auto_create / auto_update generators. Wall clock
   via clock_gettime(CLOCK_REALTIME) — sub-millisecond precision is
   fine, leap seconds are POSIX-collapsed (same convention every
   ms-since-epoch source on the planet uses). */
static void gen_timestamp_now(char *buf, size_t bufsz) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    long long ms = (long long)ts.tv_sec * 1000LL + ts.tv_nsec / 1000000LL;
    snprintf(buf, bufsz, "%lld", ms);
}

/* Current date as "yyyyMMdd" into buf (>= 9 bytes) */
static void gen_date_now(char *buf, size_t bufsz) {
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);
    snprintf(buf, bufsz, "%04d%02d%02d",
             tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday);
}

/* Current date+time-of-day with millisecond precision as
   "yyyyMMddHHmmssfff" into buf (>= 18 bytes). Used by FT_DATETIMEMS's
   auto_create / auto_update generators. */
static void gen_datetimems_now(char *buf, size_t bufsz) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    time_t now = ts.tv_sec;
    struct tm tm;
    localtime_r(&now, &tm);
    int msec = (int)(ts.tv_nsec / 1000000L);
    snprintf(buf, bufsz, "%04d%02d%02d%02d%02d%02d%03d",
             tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
             tm.tm_hour, tm.tm_min, tm.tm_sec, msec);
}

/* === UUID helpers ===
 *
 * gen_uuid4_raw fills 16 bytes via fill_random (getentropy with /dev/urandom
 * fallback) and stamps v4 + variant bits. Single-shot; gen_uuid4 (the string
 * formatter) calls it then formats. gen_uuid4_batch amortises the fill_random
 * call over `n` UUIDs for
 * bulk-insert. parse_uuid_string is strict (returns -1 on malformed).
 * format_uuid_string is the inverse; both are also declared in types.h
 * for use from server.c / storage.c. */

int gen_uuid4_raw(uint8_t out[16]) {
    if (fill_random(out, 16) != 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "gen_uuid4_raw: fill_random(16) failed: %s", strerror(errno));
        memset(out, 0, 16);   /* defense in depth — callers must check rc */
        return -1;
    }
    out[6] = (out[6] & 0x0F) | 0x40;  /* version 4 */
    out[8] = (out[8] & 0x3F) | 0x80;  /* variant 1 */
    return 0;
}

int gen_uuid4_batch(uint8_t *out, size_t n) {
    if (n == 0) return 0;
    if (n > SIZE_MAX / 16) return -1;
    if (fill_random(out, n * 16) != 0) {
        LOG_ERROR(LOG_SUB_CONFIG, "gen_uuid4_batch: fill_random(%zu) failed: %s", n * 16, strerror(errno));
        return -1;
    }
    for (size_t i = 0; i < n; i++) {
        out[i * 16 + 6] = (out[i * 16 + 6] & 0x0F) | 0x40;
        out[i * 16 + 8] = (out[i * 16 + 8] & 0x3F) | 0x80;
    }
    return 0;
}

void format_uuid_string(const uint8_t in[16], char out[37]) {
    /* RFC 4122 canonical lowercase form: 8-4-4-4-12. */
    snprintf(out, 37,
        "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
        in[0],in[1],in[2],in[3], in[4],in[5], in[6],in[7],
        in[8],in[9], in[10],in[11],in[12],in[13],in[14],in[15]);
}

static int hex_nibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
    return -1;
}

int parse_uuid_string(const char *in, uint8_t out[16]) {
    /* Strict: 36 chars, dash positions 8/13/18/23, hex elsewhere. */
    if (!in) return -1;
    if (strlen(in) != 36) return -1;
    static const int dash_pos[4] = {8, 13, 18, 23};
    for (int i = 0; i < 4; i++) {
        if (in[dash_pos[i]] != '-') return -1;
    }
    int oi = 0;
    for (int i = 0; i < 36; ) {
        if (i == 8 || i == 13 || i == 18 || i == 23) { i++; continue; }
        int hi = hex_nibble(in[i]);
        int lo = hex_nibble(in[i + 1]);
        if (hi < 0 || lo < 0) return -1;
        out[oi++] = (uint8_t)((hi << 4) | lo);
        i += 2;
    }
    return 0;
}

/* Legacy wrapper kept for the default-value path (generate_default) */
static void gen_uuid4(char *buf, size_t bufsz) {
    if (bufsz < 37) { buf[0] = '\0'; return; }
    uint8_t raw[16];
    if (gen_uuid4_raw(raw) != 0) { buf[0] = '\0'; return; }
    format_uuid_string(raw, buf);
}

/* === Seq-key helpers ===
 *
 * parse_seq_key: strict decimal. Accepts optional leading '-', then one
 * or more digits, then NUL. Rejects leading zeros (except literal "0"
 * and "-0"), hex prefixes, scientific notation, whitespace.
 * format_seq_key writes the canonical decimal form. */

int parse_seq_key(const char *in, int64_t *out) {
    if (!in || !in[0]) return -1;
    const char *p = in;
    int neg = 0;
    if (*p == '-') { neg = 1; p++; if (!*p) return -1; }
    /* Reject leading zeros (e.g. "01", "007"); "0" / "-0" is the
       only zero-prefixed form allowed. */
    if (p[0] == '0' && p[1] != '\0') return -1;
    int64_t v = 0;
    for (; *p; p++) {
        if (*p < '0' || *p > '9') return -1;
        int d = *p - '0';
        /* Overflow guard: v * 10 + d must stay in int64 range. */
        if (v > (INT64_MAX - d) / 10) return -1;
        v = v * 10 + d;
    }
    if (neg) v = -v;
    *out = v;
    return 0;
}

void format_seq_key(int64_t v, char out[24]) {
    snprintf(out, 24, "%lld", (long long)v);
}

int format_wire_key(const Schema *sc, const char *key, size_t klen,
                    char *out, size_t outcap) {
    if (sc && sc->auto_key == AK_UUID) {
        if (klen != 16 || outcap < 37) {
            LOG_WARN(LOG_SUB_CONFIG, "format_wire_key: AK_UUID key length mismatch (klen=%zu, outcap=%zu)", klen, outcap);
            return -1;
        }
        format_uuid_string((const uint8_t *)key, out);
        return 36;
    }
    if (sc && sc->auto_key == AK_SEQ) {
        if (klen != 8 || outcap < 24) {
            LOG_WARN(LOG_SUB_CONFIG, "format_wire_key: AK_SEQ key length mismatch (klen=%zu, outcap=%zu)", klen, outcap);
            return -1;
        }
        uint64_t u = 0;
        for (int i = 0; i < 8; i++)
            u = (u << 8) | (uint8_t)key[i];
        int64_t v = (int64_t)u;   /* two's-complement wrap, well-defined on
                                     our targets; shifting the signed value
                                     was UB once the top bit was set */
        format_seq_key(v, out);
        return (int)strlen(out);
    }
    /* AK_NONE: verbatim copy (key is a regular string). */
    if (klen + 1 > outcap) {
        LOG_WARN(LOG_SUB_CONFIG, "format_wire_key: output buffer too small for key (klen=%zu, outcap=%zu)", klen, outcap);
        return -1;
    }
    memcpy(out, key, klen);
    out[klen] = '\0';
    return (int)klen;
}

/* Random N bytes, hex-encoded (2*N chars + NUL) */
static void gen_random_hex(int nbytes,char *buf,size_t bufsz){
    if(!buf||!bufsz)return;
    buf[0]=0;
    if(nbytes<=0||(size_t)nbytes>(bufsz-1)/2)return;
    static const char hex[]="0123456789abcdef";uint8_t raw[256];size_t done=0;
    while(done<(size_t)nbytes){
        size_t take=(size_t)nbytes-done;if(take>sizeof(raw))take=sizeof(raw);
        if(fill_random(raw,take)){buf[0]=0;return;}
        for(size_t i=0;i<take;i++){buf[2*(done+i)]=hex[raw[i]>>4];buf[2*(done+i)+1]=hex[raw[i]&15];}
        done+=take;
    }
    buf[2*(size_t)nbytes]=0;
}

/* Durable sequence-state write: temp file in the same directory, full
   write, fdatasync, rename, parent-dir fsync. The flock caller holds the
   per-sequence lock across read-modify-write, so rename's replace
   semantics are safe. Returns 0, or -1 with the state file unchanged. */
static int seq_state_write(const char *seq_dir, const char *seq_path,
                           long long val) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s.tmp.%d", seq_path, (int)getpid());
    int fd = open_shed(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    char line[32];
    int n = snprintf(line, sizeof(line), "%lld\n", val);
    const char *p = line;
    size_t left = (size_t)n;
    while (left > 0) {
        ssize_t w = write(fd, p, left);
        if (w < 0) {
            if (errno == EINTR) continue;
            { int e = errno; close(fd); unlink(tmp); errno = e; } return -1;
        }
        p += w; left -= (size_t)w;
    }
    if (shard_fdatasync(fd) != 0) {
        int e = errno; close(fd); unlink(tmp); errno = e; return -1;
    }
    /* close() releases the fd even when it reports failure — closing again
       here could hit a number another thread has already opened (the
       fd = -1 idiom in marker_publish_atomic exists for the same reason),
       and a stray EBADF would clobber the real error errno. */
    if (close(fd) != 0) {
        int e = errno; unlink(tmp); errno = e; return -1;
    }
    if (rename(tmp, seq_path) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }
    if (fsync_parent_dir(seq_path) != 0) return -1;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_test_seq_writes, 1);
#endif
    return 0;
}

/* ---- Sequence blocks ----
   The counter file holds the reserved upper bound; values are handed out from
   memory, SEQ_BLOCK at a time. The file is never below an issued value, so a
   crash only skips the unused rest of a block; clean shutdown and backup write
   the unused values back (seq_release). A block is valid only while the
   counter file is the one this process last wrote (stat identity), so set,
   truncate, drop and restore need no invalidation calls of their own.
   Lock order: table mutex (released before the entry mutex), entry mutex,
   per-sequence flock. An entry is freed only at zero pins. */
#define SEQ_BLOCK     100
#define SEQ_TABLE_CAP 1024
#define SEQ_BUCKETS   256

#ifdef __APPLE__
#define SEQ_MTIM(st) ((st).st_mtimespec)
#define SEQ_CTIM(st) ((st).st_ctimespec)
#else
#define SEQ_MTIM(st) ((st).st_mtim)
#define SEQ_CTIM(st) ((st).st_ctim)
#endif

typedef struct {
    dev_t dev; ino_t ino; off_t size;
    struct timespec mtim, ctim;
} SeqIdent;

typedef struct SeqEntry {
    struct SeqEntry *chain;
    char *path;
    pthread_mutex_t mu;
    int pins;                 /* table mutex */
    int valid;                /* mu: next/hi/id describe the file */
    long long next, hi;       /* mu: hand out [next, hi] */
    SeqIdent id;              /* mu: the file that holds hi */
} SeqEntry;

static pthread_mutex_t g_seq_table_mu = PTHREAD_MUTEX_INITIALIZER;
static SeqEntry *g_seq_table[SEQ_BUCKETS];
static int g_seq_entries;
static unsigned g_seq_evict_cursor;

static unsigned seq_bucket(const char *path) {
    unsigned h = 2166136261u;
    for (; *path; path++) h = (h ^ (unsigned char)*path) * 16777619u;
    return h % SEQ_BUCKETS;
}

static void seq_entry_free(SeqEntry *e) {
    pthread_mutex_destroy(&e->mu);
    free(e->path);
    free(e);
}

/* At the cap, look for dropped sequences in one bucket only (bounded work). */
static void seq_evict_locked(void) {
    SeqEntry **pp = &g_seq_table[g_seq_evict_cursor++ % SEQ_BUCKETS];
    while (*pp) {
        SeqEntry *e = *pp;
        struct stat st;
        if (e->pins == 0 && stat(e->path, &st) != 0 && errno == ENOENT) {
            *pp = e->chain;
            seq_entry_free(e);
            g_seq_entries--;
        } else {
            pp = &e->chain;
        }
    }
}

/* Returns the pinned entry, or NULL (not present with create == 0, table
   full, or out of memory): the caller then works on the file alone. */
static SeqEntry *seq_entry_pin(const char *path, int create) {
    unsigned b = seq_bucket(path);
    pthread_mutex_lock(&g_seq_table_mu);
    SeqEntry *e = g_seq_table[b];
    while (e && strcmp(e->path, path) != 0) e = e->chain;
    if (!e && create) {
        if (g_seq_entries >= SEQ_TABLE_CAP) seq_evict_locked();
        if (g_seq_entries < SEQ_TABLE_CAP && (e = calloc(1, sizeof(*e)))) {
            e->path = strdup(path);
            if (!e->path) {
                free(e);
                e = NULL;
            } else {
                pthread_mutex_init(&e->mu, NULL);
                e->chain = g_seq_table[b];
                g_seq_table[b] = e;
                g_seq_entries++;
            }
        }
    }
    if (e) e->pins++;
    pthread_mutex_unlock(&g_seq_table_mu);
    return e;
}

static void seq_entry_unpin(SeqEntry *e) {
    pthread_mutex_lock(&g_seq_table_mu);
    e->pins--;
    pthread_mutex_unlock(&g_seq_table_mu);
}

static int seq_ident_get(const char *path, SeqIdent *id) {
    struct stat st;
    if (stat(path, &st) != 0) return -1;
    *id = (SeqIdent){ st.st_dev, st.st_ino, st.st_size, SEQ_MTIM(st), SEQ_CTIM(st) };
    return 0;
}

/* True while the counter file is still the one that holds e->hi. */
static int seq_ident_same(const SeqEntry *e) {
    SeqIdent id;
    if (seq_ident_get(e->path, &id) != 0) return 0;
    return id.dev == e->id.dev && id.ino == e->id.ino && id.size == e->id.size &&
           id.mtim.tv_sec == e->id.mtim.tv_sec && id.mtim.tv_nsec == e->id.mtim.tv_nsec &&
           id.ctim.tv_sec == e->id.ctim.tv_sec && id.ctim.tv_nsec == e->id.ctim.tv_nsec;
}

/* Write one entry's unused values back. A failure only leaves a gap. */
static void seq_entry_give_back(SeqEntry *e) {
    pthread_mutex_lock(&e->mu);
    /* Check the file before touching the lock file: after a drop or truncate
       nothing may be recreated. */
    if (e->valid && e->next - 1 != e->hi && seq_ident_same(e)) {
        char lock_path[PATH_MAX], seq_dir[PATH_MAX];
        snprintf(lock_path, sizeof(lock_path), "%s.lock", e->path);
        snprintf(seq_dir, sizeof(seq_dir), "%s", e->path);
        char *slash = strrchr(seq_dir, '/');
        if (slash) *slash = '\0';
        int lockfd = open_shed(lock_path, O_RDWR);
        if (lockfd >= 0) {
            flock(lockfd, LOCK_EX);
            if (seq_ident_same(e) &&
                seq_state_write(seq_dir, e->path, e->next - 1) != 0)
                LOG_WARN(LOG_SUB_CONFIG, "sequence [%s]: unused values not written back: %s",
                         e->path, strerror(errno));
            flock(lockfd, LOCK_UN);
            close(lockfd);
        }
    }
    e->valid = 0;
    pthread_mutex_unlock(&e->mu);
}

/* Give unused values back. path_prefix NULL means every sequence (shutdown),
   which also frees the entries. */
void seq_release(const char *path_prefix) {
    size_t plen = path_prefix ? strlen(path_prefix) : 0;
    for (int b = 0; b < SEQ_BUCKETS; b++) {
        /* Walk the bucket by position: entries are only ever added at the
           head and freed at zero pins, so the pinned one stays linked. */
        pthread_mutex_lock(&g_seq_table_mu);
        SeqEntry *e = g_seq_table[b];
        if (e) e->pins++;
        pthread_mutex_unlock(&g_seq_table_mu);
        while (e) {
            if (!path_prefix || strncmp(e->path, path_prefix, plen) == 0)
                seq_entry_give_back(e);
            pthread_mutex_lock(&g_seq_table_mu);
            SeqEntry *n = e->chain;
            if (n) n->pins++;
            e->pins--;
            pthread_mutex_unlock(&g_seq_table_mu);
            e = n;
        }
        if (path_prefix) continue;
        pthread_mutex_lock(&g_seq_table_mu);
        for (SeqEntry **pp = &g_seq_table[b]; *pp;) {
            SeqEntry *x = *pp;
            if (x->pins == 0) {
                *pp = x->chain;
                seq_entry_free(x);
                g_seq_entries--;
            } else {
                pp = &x->chain;
            }
        }
        pthread_mutex_unlock(&g_seq_table_mu);
    }
}

/* Durable set of one sequence to `value` (reset is set 0). Like PostgreSQL's
   setval it may move the counter backwards; on an auto_key=seq object that
   reissues keys (an insert of an existing key is an upsert).
   Durable reset of one sequence to 0. Takes the same per-sequence flock the
   allocation paths hold, so reset can no longer race a concurrent
   seq_next_val / seq_next_val_batch. Returns 0 or -1. */
int seq_state_set(const char *db_root, const char *object,
                  const char *seq_name, long long value) {
    if (!seq_name_path_safe(seq_name)) { errno = EINVAL; return -1; }
    char seq_dir[PATH_MAX], seq_path[PATH_MAX], lock_path[PATH_MAX];
    snprintf(seq_dir, sizeof(seq_dir), "%s/%s/metadata/sequences", db_root, object);
    mkdirp(seq_dir);
    snprintf(seq_path, sizeof(seq_path), "%s/%s", seq_dir, seq_name);
    snprintf(lock_path, sizeof(lock_path), "%s/%s.lock", seq_dir, seq_name);
    SeqEntry *ent = seq_entry_pin(seq_path, 0);
    if (ent) pthread_mutex_lock(&ent->mu);
    int rc = -1, e;
    int lockfd = open_shed(lock_path, O_RDWR | O_CREAT, 0644);
    if (lockfd >= 0) {
        flock(lockfd, LOCK_EX);
        rc = seq_state_write(seq_dir, seq_path, value);
        e = errno;
        if (ent) ent->valid = 0;
        flock(lockfd, LOCK_UN);
        close(lockfd);
    } else {
        e = errno;
    }
    if (ent) {
        pthread_mutex_unlock(&ent->mu);
        seq_entry_unpin(ent);
    }
    errno = e;
    return rc;
}

int seq_state_reset(const char *db_root, const char *object,
                    const char *seq_name) {
    return seq_state_set(db_root, object, seq_name, 0);
}

/* Strict counter-state read (docs/plans/2026-12-15-audit-slice7-fixes.md D10).
   A missing file is 0. Otherwise the file must be 1-19 decimal digits
   optionally followed by exactly one '\n'; an empty file, garbage, a sign,
   trailing bytes or overflow are corrupt: returns -1 with errno = EOVERFLOW.
   Other open/read errors return -1 with their own errno. */
static int seq_state_read(const char *seq_path, long long *out) {
    FILE *f = fopen_shed(seq_path, "r");
    if (!f) {
        if (errno == ENOENT) { *out = 0; return 0; }
        return -1;
    }
    char buf[40];
    errno = 0;
    size_t n = fread(buf, 1, sizeof(buf), f);
    int rerr = ferror(f);
    int rd_errno = errno ? errno : EIO;
    fclose(f);
    if (rerr) { errno = rd_errno; return -1; }
    if (n > 0 && buf[n - 1] == '\n') n--;
    if (n == 0 || n > 19) { errno = EOVERFLOW; return -1; }
    long long v = 0;
    for (size_t i = 0; i < n; i++) {
        if (buf[i] < '0' || buf[i] > '9') { errno = EOVERFLOW; return -1; }
        int d = buf[i] - '0';
        if (v > (LLONG_MAX - d) / 10) { errno = EOVERFLOW; return -1; }
        v = v * 10 + d;
    }
    *out = v;
    return 0;
}

/* Read-only current value for the `sequence current` action: the last value
   handed out while this process holds a block, else the file. It can wait
   behind a durable write. Creates nothing. Returns 0, or -1
   with errno (EINVAL bad name, EOVERFLOW corrupt state, or the open errno). */
int seq_current(const char *db_root, const char *object,
                const char *seq_name, long long *out) {
    if (!seq_name_path_safe(seq_name)) { errno = EINVAL; return -1; }
    char seq_path[PATH_MAX];
    snprintf(seq_path, sizeof(seq_path), "%s/%s/metadata/sequences/%s",
             db_root, object, seq_name);
    SeqEntry *e = seq_entry_pin(seq_path, 0);
    if (!e) return seq_state_read(seq_path, out);
    int rc = 0, saved = 0;
    pthread_mutex_lock(&e->mu);
    if (e->valid && seq_ident_same(e)) {
        *out = e->next - 1;
    } else {
        rc = seq_state_read(seq_path, out);
        saved = errno;
    }
    pthread_mutex_unlock(&e->mu);
    seq_entry_unpin(e);
    if (rc != 0) errno = saved;
    return rc;
}

/* Allocate `n` consecutive values. Served from this process's block when it
   fits; otherwise the counter is durably moved to a new reserved bound first.
   Returns the last allocated value, with *start_out = that - n + 1; or -1 with
   errno: EINVAL (bad name, n < 1), EOVERFLOW (state corrupt/negative/
   exhausted), or the errno of the failing open/write. Shared by seq_next_val,
   seq_next_val_batch and `sequence next`. */
long long seq_apply(const char *db_root, const char *object,
                    const char *seq_name, int n, long long *start_out) {
    if (n <= 0 || !seq_name_path_safe(seq_name)) { errno = EINVAL; return -1; }
    char seq_dir[PATH_MAX], seq_path[PATH_MAX], lock_path[PATH_MAX];
    snprintf(seq_dir, sizeof(seq_dir), "%s/%s/metadata/sequences", db_root, object);
    mkdirp(seq_dir);
    snprintf(seq_path, sizeof(seq_path), "%s/%s", seq_dir, seq_name);
    snprintf(lock_path, sizeof(lock_path), "%s/%s.lock", seq_dir, seq_name);

    SeqEntry *e = seq_entry_pin(seq_path, 1);
    if (e) pthread_mutex_lock(&e->mu);

    long long rc = -1, start = 0;
    int saved = 0;
    int lockfd = open_shed(lock_path, O_RDWR | O_CREAT, 0644);
    if (lockfd < 0) {
        saved = errno;
        LOG_ERROR(LOG_SUB_CONFIG, "seq_apply: open(%s): %s", lock_path, strerror(saved));
        goto out;
    }
    flock(lockfd, LOCK_EX);

    if (e && e->valid && !seq_ident_same(e)) e->valid = 0;
    if (e && e->valid && (long long)n <= e->hi - e->next + 1) {
        start = e->next;
        e->next += n;
        rc = start + n - 1;
    } else {
        /* A valid block that is too small continues from its next value, so
           running processes never skip. */
        long long val = 0;
        if (e && e->valid) {
            val = e->next - 1;
        } else if (seq_state_read(seq_path, &val) != 0) {
            saved = errno;
            LOG_ERROR(LOG_SUB_CONFIG, "seq_apply: sequence [%s] state unreadable or corrupt: %s",
                      seq_name, strerror(saved));
            goto unlock;
        }
        if (val < 0 || (long long)n > LLONG_MAX - val - 1) {
            saved = EOVERFLOW;
            LOG_ERROR(LOG_SUB_CONFIG, "seq_apply: sequence [%s] exhausted (val=%lld, n=%d)",
                      seq_name, val, n);
            goto unlock;
        }
        long long end = val + n;
        long long extra = e ? SEQ_BLOCK - 1 : 0;
        if (extra > LLONG_MAX - 1 - end) extra = LLONG_MAX - 1 - end;
        if (seq_state_write(seq_dir, seq_path, end + extra) != 0) {
            saved = errno;
            LOG_ERROR(LOG_SUB_CONFIG, "seq_apply: durable write failed for [%s]: %s",
                      seq_name, strerror(saved));
            if (e) e->valid = 0;
            goto unlock;
        }
        if (e) {
            e->next = end + 1;
            e->hi = end + extra;
            e->valid = seq_ident_get(seq_path, &e->id) == 0;
        }
        start = val + 1;
        rc = end;
    }
    if (start_out) *start_out = start;
unlock:
    flock(lockfd, LOCK_UN);
    close(lockfd);
out:
    if (e) {
        pthread_mutex_unlock(&e->mu);
        seq_entry_unpin(e);
    }
    if (rc < 0) errno = saved;
    return rc;
}

/* Sequence next — returns next value without printing. Used by
   DK_SEQ field defaults and by the auto_key=seq(<name>) insert path.
   Promoted from static to public in 2026.05.5 so storage.c can call it
   from cmd_insert. Returns -1 on a bad name, corrupt state or write failure. */
long long seq_next_val(const char *db_root, const char *object, const char *seq_name) {
    long long start = 0;
    return seq_apply(db_root, object, seq_name, 1, &start);
}

/* Fetch `n` next sequence values atomically — returns the starting
   value (range is [start, start+n-1]) or -1 on error. n <= 0 returns
   -1. Pairs with bulk-insert's batched auto_key=seq(...) path so we
   take one flock per request rather than per record. */
long long seq_next_val_batch(const char *db_root, const char *object,
                              const char *seq_name, int n) {
    long long start = 0;
    if (seq_apply(db_root, object, seq_name, n, &start) < 0) return -1;
    return start;
}

/* Generate a default value string for a field. Returns static/malloc'd string
   in gen_buf (caller-provided, >= 256 bytes). Returns NULL if no default. */
const char *generate_default(const TypedField *tf, char *gen_buf, size_t bufsz,
                                    const char *db_root, const char *object) {
    if(!tf||tf->default_invalid){errno=EINVAL;return NULL;}
    switch (tf->default_kind) {
    case DK_NONE:
        return NULL;
    case DK_LITERAL:
        return tf->default_val;
    case DK_AUTO_CREATE:
    case DK_AUTO_UPDATE:
        if (tf->type == FT_TIMESTAMP)
            gen_timestamp_now(gen_buf, bufsz);
        else if (tf->type == FT_DATETIMEMS)
            gen_datetimems_now(gen_buf, bufsz);
        else if (tf->type == FT_DATETIME)
            gen_datetime_now(gen_buf, bufsz);
        else if (tf->type == FT_DATE)
            gen_date_now(gen_buf, bufsz);
        else
            gen_datetime_now(gen_buf, bufsz); /* fallback for varchar etc. */
        return gen_buf;
    case DK_SEQ:
        if (!db_root || !object) return NULL;
        { long long v = seq_next_val(db_root, object, tf->default_val);
          if (v < 0) return NULL;
          snprintf(gen_buf, bufsz, "%lld", v);
          return gen_buf; }
    case DK_UUID:
        gen_uuid4(gen_buf, bufsz);
        return gen_buf[0] ? gen_buf : NULL;
    case DK_RANDOM:
        { int n = atoi(tf->default_val);
          gen_random_hex(n, gen_buf, bufsz);
          return gen_buf[0] ? gen_buf : NULL; }
    }
    return NULL;
}

char *generate_default_owned(const TypedField *f,const char *root,const char *object,size_t budget){
    if(!f||!budget||f->default_invalid){errno=EINVAL;return NULL;}
    size_t need=256;
    if(f->default_kind==DK_LITERAL)need=strlen(f->default_val)+1;
    else if(f->default_kind==DK_RANDOM){
        const char *p=f->default_val;size_t count=0;
        if(!*p){errno=EINVAL;return NULL;}
        for(;*p;p++){
            if(*p<'0'||*p>'9'||count>(2097152u-(unsigned)(*p-'0'))/10){errno=EINVAL;return NULL;}
            count=count*10+(unsigned)(*p-'0');
        }
        if(!count||count>2097152u){errno=EINVAL;return NULL;}need=2*count+1;
    }
    if(need>budget){errno=ENOBUFS;return NULL;}
    char *out=malloc(need);if(!out){errno=ENOMEM;return NULL;}
    const char *value=generate_default(f,out,need,root,object);
    if(!value){free(out);errno=EIO;return NULL;}
    if(value!=out)memcpy(out,value,strlen(value)+1);
    return out;
}

/* Canonical :not_null rejection text — one source so single-request
   errors, bulk skip-log lines, and the error-code docs stay identical.
   err_buf may be NULL/0 (the no-channel encoder passes none). */
void fmt_not_null_err(const TypedField *f, char *err_buf, size_t err_buf_size) {
    if (!err_buf || err_buf_size == 0) return;
    snprintf(err_buf, err_buf_size, "field '%s' is not nullable", f->name);
}

/* Encode with field defaults applied. db_root+object needed for seq() defaults;
   pass NULL if sequence defaults are not expected.

   Strict enum validation: any FT_ENUM field whose client-supplied value
   is not in the declared list returns -2 and populates err_buf (if
   provided) with an actionable message. Callers should emit a
   {"error":"..."} response and abort the insert. NULL err_buf still
   returns -2 on bad enum input — the caller just won't see details. */
int typed_encode_defaults(const TypedSchema *ts, const char *json, uint8_t *out,
                          int out_size, const char *db_root, const char *object,
                          char *err_buf, size_t err_buf_size) {
    if (!ts || !ts->typed || out_size < ts->total_size) return -1;
    memset(out, 0, ts->total_size);
    /* Null bitmap head: [u8 bm_nbytes][bits...] — every field starts
       non-NULL (bytes zeroed); the walk and the defaults pass set bits. */
    out[0] = (uint8_t)typed_nullmap_bytes(ts->nfields);
    if (err_buf && err_buf_size > 0) err_buf[0] = '\0';

    /* Same inline-match walk as typed_encode, but with a bitmap of which
       schema indices got a client value so we can apply defaults to the
       unseen ones in a second pass. No intermediate storage, no per-field
       mallocs, unknown-field-safe. */
    char seen[MAX_FIELDS] = {0};

    const char *p = json_skip(json);
    if (*p == '{') {
        p++;
        while (*p) {
            p = json_skip(p);
            if (*p == '}') break;
            if (*p == ',') { p++; continue; }
            if (*p != '"') break;

            p++;
            const char *fname = p;
            while (*p && !(*p == '"' && *(p - 1) != '\\')) p++;
            size_t flen = p - fname;
            if (*p == '"') p++;
            p = json_skip(p);
            if (*p != ':') break;
            p = json_skip(p + 1);

            const char *vstart = p;
            p = json_skip_value(p);
            size_t vlen = p - vstart;

            for (int i = 0; i < ts->nfields; i++) {
                if (ts->fields[i].removed) continue;
                if ((int)flen != ts->fields[i].name_len) continue;
                if (memcmp(fname, ts->fields[i].name, flen) != 0) continue;
                if (vlen && vstart[0] == '{') {
                    if (err_buf && err_buf_size)
                        snprintf(err_buf, err_buf_size,
                                 "computed updates are only valid on update");
                    return -2;
                }
                const char *ev = vstart; size_t el = vlen;
                int was_quoted = (el >= 2 && ev[0] == '"' && ev[el - 1] == '"');
                if (was_quoted) { ev++; el -= 2; }
                seen[i] = 1;   /* provided — including explicit "" — suppresses defaults */
                if (!was_quoted && json_span_is_null(vstart, vlen)) {
                    if (ts->fields[i].not_null) {
                        char message[320];
                        fmt_not_null_err(&ts->fields[i], message, sizeof(message));
                        LOG_WARN(LOG_SUB_CONFIG, "%s/%s: %s (explicit null)",
                                 db_root ? db_root : "?", object ? object : "?", message);
                        fmt_not_null_err(&ts->fields[i], err_buf, err_buf_size);
                        return -2;
                    }
                    /* JSON null — store NULL: bit set, field bytes stay
                       zero (the memset above already zeroed them). Wins
                       over :default= (seen[i] suppresses the defaults
                       pass). Skips enum membership validation — null is
                       not a value miss. */
                    typed_set_null(out + 1, ts->nullmap_prefix - 1, i);
                    break;
                }
                if (el > 0 || empty_span_invalid(ts->fields[i].type)) {
                    /* R4: no sentinel downgrade and no separate enum
                       pre-check — encode_field_checked enforces the strict
                       grammar (malformed input is an error, never NULL,
                       and unknown enum members are rejected uniformly). */
                    if (encode_json_field_checked(&ts->fields[i], ev, el, was_quoted,
                                                  out + ts->nullmap_prefix + ts->fields[i].offset,
                                                  err_buf, err_buf_size) != 0)
                        return -2;
                    seen[i] = 1;
                }
                break;
            }
        }
    }

    /* Fields the client didn't provide → apply configured default if any.
       No default ⇒ NULL (the point of the bitmap). */
    for (int i = 0; i < ts->nfields; i++) {
        if (ts->fields[i].removed || seen[i]) continue;
        if (ts->fields[i].default_kind == DK_NONE) {
            if (ts->fields[i].not_null) {
                char message[320];
                fmt_not_null_err(&ts->fields[i], message, sizeof(message));
                LOG_WARN(LOG_SUB_CONFIG, "%s/%s: %s (omitted, no default)",
                         db_root ? db_root : "?", object ? object : "?", message);
                fmt_not_null_err(&ts->fields[i], err_buf, err_buf_size);
                return -2;
            }
            /* Omitted, no default → NULL for nullmap records. */
            typed_set_null(out + 1, ts->nullmap_prefix - 1, i);
            continue;
        }
        char *dv=generate_default_owned(&ts->fields[i],db_root,object,g_query_buffer_max_bytes);
        if (!dv) {
            /* The loop already skipped DK_NONE, so NULL here always means the
               generator failed (seq lock/filesystem error, random source
               unavailable). Silently storing zeros was the old behavior —
               refuse the write instead, using the same -2 + err_buf contract
               as enum validation. */
            if (err_buf && err_buf_size > 0)
                snprintf(err_buf, err_buf_size,
                         "default generator failed for field [%s]",
                         ts->fields[i].name);
            return -2;
        }
        int rc=encode_field_checked(&ts->fields[i],dv,strlen(dv),
            out+ts->nullmap_prefix+ts->fields[i].offset,err_buf,err_buf_size);
        free(dv);if(rc)return -2;
    }
    return ts->total_size;
}

/* ---- Decode: binary → JSON ---- */

/* render_zeros: set for nullmap records (the bitmap is authoritative —
   a bit-clear zero is a real value and must render). Legacy records pass
   0 and keep the skip-on-zero absence heuristics. */
int decode_field_to_buf(const TypedField *f, const uint8_t *data,
                               char *buf, int buflen, int render_zeros) {
    switch (f->type) {
    case FT_VARCHAR: {
        /* Layout: [uint16 BE length][content]. Content bytes are
           opaque (UTF-8 text in practice but the engine doesn't
           enforce it) so we MUST escape per RFC 8259 — raw quotes /
           backslashes / control chars in HN comment bodies broke
           the response JSON before this. Caller's buflen needs
           room for up to 6 * len + 2 (quotes); decode_field_to_buf
           callers must size accordingly for FT_VARCHAR — see
           varchar_decode_capacity(). */
        int len = ((int)data[0] << 8) | (int)data[1];
        int content_max = f->size - 2;
        if (content_max < 0) content_max = 0;
        if (len > content_max) len = content_max;  /* defensive */
        if (len == 0) {
            if (!render_zeros) return 0;
            buf[0] = '"'; buf[1] = '"'; buf[2] = '\0';
            return 2;
        }
        if (buflen < 4) {
            LOG_ERROR(LOG_SUB_CONFIG, "decode_field_to_buf: buffer too small for field [%s] (buflen=%d, need>=4)", f->name, buflen);
            return -1;  /* "" + NUL */
        }
        buf[0] = '"';
        int esc = json_escape_into(buf + 1, (size_t)buflen - 3,
                                   (const char *)(data + 2), (size_t)len);
        if (esc < 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "decode_field_to_buf: json_escape_into overflow for field [%s] (len=%d, buflen=%d)", f->name, len, buflen);
            return -1;
        }
        buf[1 + esc] = '"';
        buf[2 + esc] = '\0';   /* caller renders with %s */
        return 2 + esc;
    }
    case FT_LONG: {
        uint64_t u = ((uint64_t)data[0] << 56) | ((uint64_t)data[1] << 48) |
                     ((uint64_t)data[2] << 40) | ((uint64_t)data[3] << 32) |
                     ((uint64_t)data[4] << 24) | ((uint64_t)data[5] << 16) |
                     ((uint64_t)data[6] << 8) | data[7];
        int64_t v = (int64_t)u;   /* unsigned accumulate: shifting a signed
                                     value into its sign bit was UB for
                                     negative fields (strict gate) */
        if (v == 0) { /* skip zero — legacy only */
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "0");
        }
        return snprintf(buf, buflen, "%lld", (long long)v);
    }
    case FT_TIMESTAMP: {
        /* 0 is a valid timestamp (1970-01-01T00:00:00Z), so don't skip
           it — but uninitialised-storage zero looks the same as a real
           epoch-zero record, and there's no out-of-band sentinel to
           tell them apart. We match FT_LONG's skip-on-zero behaviour
           since uninit-zero is overwhelmingly the common case (a
           record using `auto_create` will always be > 0; an explicit
           0 epoch-ms is exotic enough that the existing emit-as-empty
           is acceptable). Callers needing strict "0 is valid" can
           inspect raw bytes via typed_get_field_str. */
        uint64_t u = ((uint64_t)data[0] << 56) | ((uint64_t)data[1] << 48) |
                     ((uint64_t)data[2] << 40) | ((uint64_t)data[3] << 32) |
                     ((uint64_t)data[4] << 24) | ((uint64_t)data[5] << 16) |
                     ((uint64_t)data[6] << 8) | data[7];
        int64_t v = (int64_t)u;   /* see FT_LONG: unsigned accumulate */
        if (v == 0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "0");
        }
        return snprintf(buf, buflen, "%lld", (long long)v);
    }
    case FT_INT: {
        uint32_t u = ((uint32_t)data[0] << 24) | ((uint32_t)data[1] << 16) |
                     ((uint32_t)data[2] << 8) | data[3];
        int32_t v = (int32_t)u;   /* see FT_LONG: unsigned accumulate */
        return snprintf(buf, buflen, "%d", v);
    }
    case FT_SHORT: {
        int16_t v = ((int16_t)data[0] << 8) | data[1];
        return snprintf(buf, buflen, "%d", v);
    }
    case FT_DOUBLE: {
        double v;
        memcpy(&v, data, 8);
        if (v == 0.0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "0");
        }
        /* 17 significant digits: every double round-trips exactly. */
        return snprintf(buf, buflen, "%.17g", v);
    }
    case FT_FLOAT: {
        float v;
        memcpy(&v, data, 4);
        if (v == 0.0f) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "0");
        }
        /* 9 significant digits: every float round-trips exactly, parsed
           directly as binary32. */
        return snprintf(buf, buflen, "%.9g", (double)v);
    }
    case FT_BOOL: {
        return snprintf(buf, buflen, "%s", data[0] ? "true" : "false");
    }
    case FT_BYTE: {
        return snprintf(buf, buflen, "%u", data[0]);
    }
    case FT_NUMERIC: {
        uint64_t u = ((uint64_t)data[0] << 56) | ((uint64_t)data[1] << 48) |
                     ((uint64_t)data[2] << 40) | ((uint64_t)data[3] << 32) |
                     ((uint64_t)data[4] << 24) | ((uint64_t)data[5] << 16) |
                     ((uint64_t)data[6] << 8) | data[7];
        int64_t v = (int64_t)u;   /* see FT_LONG: unsigned accumulate (UB gate) */
        if (v == 0) return snprintf(buf, buflen, "0");
        int64_t scale = f->numeric_scale_mult;
        if (scale <= 0)   /* unsupported legacy scale: raw integer fallback */
            return snprintf(buf, buflen, "%lld", (long long)v);
        /* Magnitude in unsigned arithmetic — negating INT64_MIN is UB
           and rendered "--9223372036854775808" at scale 0. */
        uint64_t m = (uint64_t)v;
        int neg = v < 0;
        if (neg) m = 0u - m;
        uint64_t whole = m / (uint64_t)scale;
        uint64_t frac = m % (uint64_t)scale;
        if (frac == 0)
            return snprintf(buf, buflen, "%s%llu", neg ? "-" : "",
                            (unsigned long long)whole);
        return snprintf(buf, buflen, "%s%llu.%0*llu", neg ? "-" : "",
                        (unsigned long long)whole, f->numeric_scale,
                        (unsigned long long)frac);
    }
    case FT_DATE: {
        uint32_t u = ((uint32_t)data[0] << 24) | ((uint32_t)data[1] << 16) |
                     ((uint32_t)data[2] << 8) | data[3];
        int32_t v = (int32_t)u;   /* see FT_LONG: unsigned accumulate (UB gate) */
        if (v == 0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"00000000\"");
        }
        return snprintf(buf, buflen, "\"%08d\"", v); /* "yyyyMMdd" */
    }
    case FT_DATETIME: {
        uint32_t ud = ((uint32_t)data[0] << 24) | ((uint32_t)data[1] << 16) |
                      ((uint32_t)data[2] << 8) | data[3];
        int32_t d = (int32_t)ud;   /* see FT_LONG: unsigned accumulate (UB gate) */
        uint32_t t = ((uint32_t)data[4] << 16) |
                     ((uint32_t)data[5] << 8) | data[6];
        if (d == 0 && t == 0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"00000000000000\"");
        }
        int hh = t / 3600;
        int mm = (t % 3600) / 60;
        int ss = t % 60;
        return snprintf(buf, buflen, "\"%08d%02d%02d%02d\"", d, hh, mm, ss); /* "yyyyMMddHHmmss" */
    }
    case FT_DATETIMEMS: {
        uint32_t ud = ((uint32_t)data[0] << 24) | ((uint32_t)data[1] << 16) |
                      ((uint32_t)data[2] << 8) | data[3];
        int32_t d = (int32_t)ud;   /* see FT_LONG: unsigned accumulate (UB gate) */
        uint32_t ms = ((uint32_t)data[4] << 24) | ((uint32_t)data[5] << 16) |
                      ((uint32_t)data[6] << 8) | data[7];
        if (d == 0 && ms == 0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"00000000000000000\"");
        }
        int hh = ms / 3600000;
        int mm = (ms % 3600000) / 60000;
        int ss = (ms % 60000) / 1000;
        int fff = ms % 1000;
        return snprintf(buf, buflen, "\"%08d%02d%02d%02d%03d\"", d, hh, mm, ss, fff);
    }
    case FT_TIME: {
        uint32_t secs = ((uint32_t)data[0] << 16) | ((uint32_t)data[1] << 8) | data[2];
        if (secs == 0 && data[0]==0 && data[1]==0 && data[2]==0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"00:00:00\"");
        }
        int hh = secs / 3600;
        int mm = (secs % 3600) / 60;
        int ss = secs % 60;
        return snprintf(buf, buflen, "\"%02d:%02d:%02d\"", hh, mm, ss); /* "HH:MM:SS" */
    }
    case FT_UUID: {
        /* Emit JSON-quoted canonical form ("xxxxxxxx-...-xxxxxxxxxxxx").
           All-zero bytes = unset; skip empty. */
        const uint8_t *b = data;
        if (uuid_is_zero(b)) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen,
                            "\"00000000-0000-0000-0000-000000000000\"");
        }
        if (buflen < 39) return 0; /* 36 hex + 2 quotes + NUL */
        char inner[37];
        uuid_format_canonical(inner, sizeof(inner), b);
        return snprintf(buf, buflen, "\"%s\"", inner);
    }
    case FT_IPV4: {
        if (data[0] == 0 && data[1] == 0 && data[2] == 0 && data[3] == 0) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"0.0.0.0\"");
        }
        char ipstr[INET_ADDRSTRLEN];
        if (!inet_ntop(AF_INET, data, ipstr, sizeof(ipstr)))
            return 0;
        return snprintf(buf, buflen, "\"%s\"", ipstr);
    }
    case FT_IPV6: {
        int allzero = 1;
        for (int bi = 0; bi < 16; bi++) if (data[bi] != 0) { allzero = 0; break; }
        if (allzero) {
            if (!render_zeros) return 0;
            return snprintf(buf, buflen, "\"::\"");
        }
        char ipstr[INET6_ADDRSTRLEN];
        if (!inet_ntop(AF_INET6, data, ipstr, sizeof(ipstr)))
            return 0;
        return snprintf(buf, buflen, "\"%s\"", ipstr);
    }
    case FT_ENUM: {
        /* Stored bytes are the byte index (1 or 2 BE). Always emit
           (byte 0 is a legit enum index, not "unset"). Output is a
           JSON-quoted string from enum_values[idx]. Out-of-range
           index (data corruption) → empty string. */
        if (!f->enum_values || f->n_enum_values <= 0) return 0;
        int idx = (f->enum_width == 2)
                    ? (int)(((uint16_t)data[0] << 8) | (uint16_t)data[1])
                    : (int)data[0];
        if (idx < 0 || idx >= f->n_enum_values) return snprintf(buf, buflen, "\"\"");
        const char *s = f->enum_values[idx];
        if (!s) return snprintf(buf, buflen, "\"\"");
        /* Escape per RFC 8259 — enum value strings are user-supplied
           at create-object, may carry quotes/backslashes/control chars.
           Same buffer-sizing contract as FT_VARCHAR. */
        if (buflen < 4) {
            LOG_ERROR(LOG_SUB_CONFIG, "decode_field_to_buf: buffer too small for enum field [%s] (buflen=%d, need>=4)", f->name, buflen);
            return -1;
        }
        buf[0] = '"';
        int esc = json_escape_into(buf + 1, (size_t)buflen - 3, s, strlen(s));
        if (esc < 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "decode_field_to_buf: json_escape_into overflow for enum field [%s] value [%s]", f->name, s);
            return -1;
        }
        buf[1 + esc] = '"';
        buf[2 + esc] = '\0';
        return 2 + esc;
    }
    default:
        return 0;
    }
}

char *typed_decode_bounded_size(const TypedSchema *ts,const uint8_t *data,int data_len,
    uint8_t hdr2,size_t budget,size_t *allocated) {
    if(allocated)*allocated=0;
    if (!ts || !ts->typed || ts->nfields < 1 || ts->nfields > MAX_FIELDS) {
        errno = EINVAL;
        return NULL;
    }
    if (data_len < 0) { errno = EILSEQ; return NULL; }
    {
        if(!data){errno=EINVAL;return NULL;}
        size_t allowance=typed_packed_render_allowance(ts,data,(size_t)data_len,hdr2,NULL,budget);
        char *text=allowance?typed_packed_decode(ts,data,(size_t)data_len,hdr2,allowance):NULL;
        if(text&&allocated)*allocated=strlen(text)+1;
        return text;
    }
}

char *typed_decode_bounded(const TypedSchema *ts,const uint8_t *data,int len,uint8_t flags,size_t budget){
    return typed_decode_bounded_size(ts,data,len,flags,budget,NULL);
}
char *typed_decode(const TypedSchema *ts,const uint8_t *data,int data_len,uint8_t hdr2){
    return typed_decode_bounded(ts,data,data_len,hdr2,g_query_buffer_max_bytes);
}

int typed_decode_stream(const TypedSchema *ts, const uint8_t *data,
                        int data_len, FILE *out, uint8_t hdr2) {
    if (!out) { errno = EINVAL; return -1; }
    if (ferror(out)) { errno = EIO; return -1; }
    /* Complete validation/rendering precedes output. In particular ENOMEM
       never falls back to a smaller field buffer or drops an enum value. */
    char *json = typed_decode(ts, data, data_len, hdr2);
    if (!json) return -1;
    size_t length = strlen(json);
    errno = 0;
    size_t written = fwrite(json, 1, length, out);
    int saved = errno;
    free(json);
    if (written != length || ferror(out)) {
        errno = saved ? saved : EIO;
        return -1;
    }
    return 0;
}

/* Validated view of a typed record's value region — see types.h. Every
   consumer of a possibly-untrusted (value, vlen, hdr2) triple goes
   through here before bitmap access or field-region pointer math: a
   corrupt bm_nbytes must fail closed instead of underflowing a region
   subtraction or walking off the allocation. */
int typed_record_view(const uint8_t *value, size_t vlen, uint8_t hdr2,
                      const uint8_t **out_base, const uint8_t **out_bm,
                      int *out_bm_bytes, size_t *out_region) {
    if (!value || !out_base || !out_bm || !out_bm_bytes || !out_region)
        return -1;
    *out_bm = NULL; *out_bm_bytes = 0;
    if (hdr2 & ~SREC_FLAG_NULLMAP) return -1;
    if (!(hdr2 & SREC_FLAG_NULLMAP)) {
        *out_base = value; *out_region = vlen; return 0;
    }
    if (vlen < 1) return -1;
    int bm_bytes = value[0];
    if (bm_bytes < 1 || bm_bytes > 32) return -1;      /* plan §4.2 bounds */
    if ((size_t)bm_bytes + 1 > vlen) return -1;        /* no underflow */
    *out_base  = value + 1 + bm_bytes;
    *out_bm    = value + 1;
    *out_bm_bytes = bm_bytes;
    *out_region = vlen - 1 - (size_t)bm_bytes;
    return 0;
}

/* Return the minimum byte length needed to represent the record.
   Legacy schemas (nullmap_prefix == 0): unchanged behavior — 0 when
   every field is zero. Nullmap schemas: work in field-region
   coordinates (buf + prefix ..), add the prefix once at the return;
   result is always in [prefix, full_len] — a nullmap record is never
   trimmed below its bitmap (a NULL trailing field's zero bytes trim
   away; its bit must survive) and never reports more than it was
   given. */
size_t typed_encode_trim_len(const TypedSchema *ts, const uint8_t *buf,
                              size_t full_len) {
    if (!ts || !ts->typed || !buf || full_len == 0) return 0;
    size_t prefix = (size_t)ts->nullmap_prefix;   /* 0 for legacy */
    if (full_len < prefix) return full_len;       /* defensive */
    size_t min_ret = prefix;
    const uint8_t *fields = buf + prefix;
    size_t region = full_len - prefix;            /* single subtraction */
    for (int i = ts->nfields - 1; i >= 0; i--) {
        const TypedField *f = &ts->fields[i];
        if (f->removed) continue;
        size_t end = (size_t)f->offset + (size_t)f->size;
        if (end > region) continue;   /* field outside stored region — skip */
        const uint8_t *fp = fields + f->offset;
        for (size_t b = 0; b < (size_t)f->size; b++) {
            if (fp[b]) return min_ret + end;  /* prefix added once, here */
        }
    }
    return min_ret;   /* legacy: 0 (unchanged); nullmap: whole bitmap */
}

/* SlotcaskTrimFn-compatible wrapper around typed_encode_trim_len.
   ctx must be a const TypedSchema *. Exported so main.c and storage.c
   can share a single definition. */
size_t schema_trim_fn(const void *val, size_t vlen, void *ctx) {
    return typed_encode_trim_len((const TypedSchema *)ctx,
                                  (const uint8_t *)val, vlen);
}

/* Extract a single field as string (for B+ tree keys, query matching) */
/* data_len is the number of valid bytes in data (may be < ts->total_size for
   trim-encoded records). Fields extending past data_len return NULL. */
char *typed_get_field_str(const TypedSchema *ts, const uint8_t *data,
                           int data_len, int field_idx, uint8_t hdr2) {
    if (!ts || field_idx < 0 || field_idx >= ts->nfields) return NULL;
    const TypedField *f = &ts->fields[field_idx];
    if (f->removed) return NULL;

    const uint8_t *fbase = NULL; const uint8_t *bm = NULL;
    int bm_bytes = 0; size_t field_region_len = 0;
    if (data_len < 0 ||
        typed_record_view(data, (size_t)data_len, hdr2, &fbase, &bm,
                          &bm_bytes, &field_region_len) != 0) {
        errno = EILSEQ;   /* corrupt flagged record — caller must fail */
        return NULL;
    }
    int render_zeros = (hdr2 & SREC_FLAG_NULLMAP) ? 1 : 0;
    /* NULL bit ⇒ absent string (the CAS/match_criterion convention — same
       as a trim-absent field). Callers distinguishing corruption from
       absence check errno (EILSEQ = corrupt record, ENOMEM = allocation
       failure; both mean the caller must fail, not treat it as NULL). */
    if (typed_field_null(bm, bm_bytes, field_idx)) return NULL;

    /* For trim-encoded records: any field that ends past stored bytes → treat as zero/empty.
       Uses the same condition as the original typed_decode break, which is
       f->offset + f->size > data_len rather than f->offset >= data_len — this is
       correct for both field-boundary trim and any hypothetical byte-level trim. */
    static const uint8_t zero_field[65537];
    const uint8_t *src = ((size_t)f->offset + (size_t)f->size > field_region_len)
        ? zero_field
        : fbase + f->offset;

    char buf[512];
    int len;

    switch (f->type) {
    case FT_VARCHAR: {
        const uint8_t *p = src;
        int slen = ((int)p[0] << 8) | (int)p[1];
        int content_max = f->size - 2;
        if (slen > content_max) slen = content_max;
        if (slen == 0) return render_zeros ? strdup("") : NULL;
        char *out = malloc(slen + 1);
        if (!out) { errno = ENOMEM; return NULL; }
        memcpy(out, p + 2, slen);
        out[slen] = '\0';
        return out;
    }
    case FT_BOOL:
        return strdup(src[0] ? "true" : "false");
    case FT_DATE: {
        const uint8_t *d = src;
        int32_t v = ((int32_t)d[0] << 24) | ((int32_t)d[1] << 16) |
                    ((int32_t)d[2] << 8) | d[3];
        if (v == 0) return render_zeros ? strdup("00000000") : NULL;
        char *out = malloc(9);
        if (!out) { errno = ENOMEM; return NULL; }
        snprintf(out, 9, "%08d", v);
        return out;
    }
    case FT_DATETIME: {
        const uint8_t *d = src;
        int32_t dv = ((int32_t)d[0] << 24) | ((int32_t)d[1] << 16) |
                     ((int32_t)d[2] << 8) | d[3];
        uint32_t t = ((uint32_t)d[4] << 16) |
                     ((uint32_t)d[5] << 8) | d[6];
        if (dv == 0 && t == 0)
            return render_zeros ? strdup("00000000000000") : NULL;
        int hh = t / 3600, mm = (t % 3600) / 60, ss = t % 60;
        char *out = malloc(15);
        if (!out) { errno = ENOMEM; return NULL; }
        snprintf(out, 15, "%08d%02d%02d%02d", dv, hh, mm, ss);
        return out;
    }
    case FT_DATETIMEMS: {
        const uint8_t *d = src;
        int32_t dv = ((int32_t)d[0] << 24) | ((int32_t)d[1] << 16) |
                     ((int32_t)d[2] << 8) | d[3];
        uint32_t ms = ((uint32_t)d[4] << 24) | ((uint32_t)d[5] << 16) |
                      ((uint32_t)d[6] << 8) | d[7];
        if (dv == 0 && ms == 0)
            return render_zeros ? strdup("00000000000000000") : NULL;
        int hh = ms / 3600000, mm = (ms % 3600000) / 60000,
            ss = (ms % 60000) / 1000, fff = ms % 1000;
        char *out = malloc(18);
        if (!out) {
            LOG_ERROR(LOG_SUB_CONFIG, "typed_get_field_str: malloc(18) failed for field [%s]", f->name);
            errno = ENOMEM;
            return NULL;
        }
        snprintf(out, 18, "%08d%02d%02d%02d%03d", dv, hh, mm, ss, fff);
        return out;
    }
    case FT_TIME: {
        const uint8_t *d = src;
        uint32_t secs = ((uint32_t)d[0] << 16) | ((uint32_t)d[1] << 8) | d[2];
        if (secs == 0 && d[0]==0 && d[1]==0 && d[2]==0)
            return render_zeros ? strdup("00:00:00") : NULL;
        int hh = secs / 3600, mm = (secs % 3600) / 60, ss = secs % 60;
        char *out = malloc(9);
        if (!out) { errno = ENOMEM; return NULL; }
        snprintf(out, 9, "%02d:%02d:%02d", hh, mm, ss);
        return out;
    }
    case FT_UUID: {
        const uint8_t *b = src;
        if (uuid_is_zero(b))
            return render_zeros
                ? strdup("00000000-0000-0000-0000-000000000000") : NULL;
        char *out = malloc(37);
        if (!out) { errno = ENOMEM; return NULL; }
        uuid_format_canonical(out, 37, b);
        return out;
    }
    case FT_IPV4: {
        const uint8_t *ip = src;
        if (ip[0] == 0 && ip[1] == 0 && ip[2] == 0 && ip[3] == 0)
            return render_zeros ? strdup("0.0.0.0") : NULL;
        char *out = malloc(INET_ADDRSTRLEN);
        if (!out) {
            LOG_ERROR(LOG_SUB_CONFIG, "typed_get_field_str: malloc(INET_ADDRSTRLEN) failed for field [%s]", f->name);
            errno = ENOMEM;
            return NULL;
        }
        if (!inet_ntop(AF_INET, ip, out, INET_ADDRSTRLEN)) {
            LOG_ERROR(LOG_SUB_CONFIG, "typed_get_field_str: inet_ntop(AF_INET) failed for field [%s]: %s", f->name, strerror(errno));
            free(out);
            return NULL;
        }
        return out;
    }
    case FT_IPV6: {
        const uint8_t *ip = src;
        int allzero = 1;
        for (int bi = 0; bi < 16; bi++) if (ip[bi] != 0) { allzero = 0; break; }
        if (allzero) return render_zeros ? strdup("::") : NULL;
        char *out = malloc(INET6_ADDRSTRLEN);
        if (!out) {
            LOG_ERROR(LOG_SUB_CONFIG, "typed_get_field_str: malloc(INET6_ADDRSTRLEN) failed for field [%s]", f->name);
            errno = ENOMEM;
            return NULL;
        }
        if (!inet_ntop(AF_INET6, ip, out, INET6_ADDRSTRLEN)) {
            LOG_ERROR(LOG_SUB_CONFIG, "typed_get_field_str: inet_ntop(AF_INET6) failed for field [%s]: %s", f->name, strerror(errno));
            free(out);
            return NULL;
        }
        return out;
    }
    case FT_ENUM: {
        /* typed_get_field_str is a raw display-string API.  Do not use the
           JSON-fragment returned by decode_field_to_buf here: projection
           emitters escape this result and add the one required JSON layer
           themselves. */
        if (!f->enum_values || f->n_enum_values <= 0) return NULL;
        int idx = (f->enum_width == 2)
                    ? (int)(((uint16_t)src[0] << 8) |
                            (uint16_t)src[1])
                    : (int)src[0];
        if (idx < 0 || idx >= f->n_enum_values)
            return strdup("");
        return strdup(f->enum_values[idx] ? f->enum_values[idx] : "");
    }
    case FT_LONG:
    case FT_TIMESTAMP:
    case FT_INT:
    case FT_SHORT:
    case FT_DOUBLE:
    case FT_FLOAT:
    case FT_BYTE:
    case FT_NUMERIC:
        /* decode_field_to_buf already renders these as bare numeric text.
           Make that text the raw value returned by this API, rather than
           allowing projection callers to receive a JSON fragment or quote
           the number as a string. */
        len = decode_field_to_buf(f, src, buf, sizeof(buf), render_zeros);
        if (len <= 0) return NULL;
        return strdup(buf);
    default:
        len = decode_field_to_buf(f, src, buf, sizeof(buf), render_zeros);
        if (len <= 0) return NULL;
        return strdup(buf);
    }
}

/* ========== Cache invalidation ========== */

/* Drop schema/fields/typed cache entries for one object. Call after any
   schema change (rename-field, remove-field, add-field, vacuum-rebuild).
   g_idx_cache has its own invalidator (invalidate_idx_cache).
   Caller must hold the per-object write lock (objlock_wrlock). */
void invalidate_schema_caches(const char *db_root, const char *object) {
    char key[512];
    snprintf(key, sizeof(key), "%s:%s", db_root, object);

    /* schema cache */
    pthread_mutex_lock(&g_schema_lock);
    for (int i = 0; i < SCHEMA_BUCKETS; i++) {
        if (g_schema_cache[i].used == 1 && strcmp(g_schema_cache[i].name, key) == 0) {
            g_schema_cache[i].used = 2;      /* tombstone: keeps probe chains intact */
            g_schema_cache[i].name[0] = '\0';
        }
    }
    pthread_mutex_unlock(&g_schema_lock);

    /* fields cache */
    pthread_mutex_lock(&g_fields_lock);
    for (int i = 0; i < FIELDS_BUCKETS; i++) {
        if (g_fields_cache[i].used == 1 && strcmp(g_fields_cache[i].name, key) == 0) {
            g_fields_cache[i].used = 2;      /* tombstone: keeps probe chains intact */
            g_fields_cache[i].name[0] = '\0';
        }
    }
    pthread_mutex_unlock(&g_fields_lock);

    /* typed cache */
    pthread_mutex_lock(&g_typed_lock);
    struct TypedCacheEntry *te = typed_cache_find(key);
    if (te) typed_cache_drop(te);
    pthread_mutex_unlock(&g_typed_lock);
}

/* ========== rename-field ==========
   Metadata-only op. Renames a field in fields.conf, renames any index
   files whose name contains the old field as a token (including composite
   "a+b+c.idx"), updates index.conf. Slot layout is unchanged — the field's
   offset/size/type are preserved.

   Caller must hold objlock_wrlock on the object. */

static int token_matches(const char *tok, size_t toklen, const char *target) {
    size_t tlen = strlen(target);
    return toklen == tlen && memcmp(tok, target, tlen) == 0;
}


/* Validate a field name: non-empty, no colon/plus/slash/newline, reasonable length. */
int field_name_valid(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n > 127) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];
        int alnum = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                    (c >= '0' && c <= '9');
        if (!(alnum || c == '_' || (i > 0 && (c == '-' || c == '.')))) return 0;
    }
    if (strncasecmp(name, "index.conf", 10) == 0 &&
        (name[10] == '\0' || name[10] == '.'))
        return 0;   /* index.conf / index.conf.new live in indexes/ */
    return 1;
}

void field_name_invalid_reply(const char *name) {
    OUT_ERR_ESC("{\"error\":\"invalid field name [%s]: ASCII letters, digits, '_', '-', '.'; "
                "must start with a letter, digit or '_'; at most 127 bytes\"}\n", name);
}

int field_name_case_collides(const TypedSchema *ts, const char *name) {
    if (!ts || !name) return 0;
    for (int i = 0; i < ts->nfields; i++) {
        if (ts->fields[i].removed) continue;
        if (strcasecmp(ts->fields[i].name, name) == 0) return 1;
    }
    return 0;
}

/* Loose lookup-only check for EXISTING names (remove-field, rename `old`):
   keeps objects whose names predate field_name_valid manageable. */
static int valid_field_name(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n >= 128) return 0;
    for (size_t i = 0; i < n; i++) {
        char c = name[i];
        if (c == ':' || c == '+' || c == '/' || c == '\n' || c == '\r' || c == ' ')
            return 0;
    }
    return 1;
}

/* __attribute__((cleanup)) helper for MAX_FIELD_DEF spec-row arrays.
   GCC passes the cleanup the ADDRESS of the variable, so the parameter is
   a pointer to the row pointer and the heap block is *lines — free(that),
   never the variable itself. */
static void free_spec_lines(char (**lines)[MAX_FIELD_DEF]) { free(*lines); }

/* Durable fields.conf publish: checked write of <path>.new, then
   durability_publish_replace (fsync tmp, rename, fsync parent).
   -1 (errno set, fields.conf untouched), 0 published, 1 published but the
   parent-directory sync is unconfirmed (the new content is visible). */
static int fields_conf_publish(const char *path, const char *text, size_t len) {
#ifdef TEST_BUILD
    int hook = schema_test_publish_hook(1);
    if (hook > 0) { errno = hook; return -1; }
#endif
    char tmp[PATH_MAX];
    if (snprintf(tmp, sizeof(tmp), "%s.new", path) >= (int)sizeof(tmp)) {
        errno = ENAMETOOLONG;
        return -1;
    }
    FILE *f = fopen_shed(tmp, "w");
    if (!f) return -1;
    int ok = fwrite(text, 1, len, f) == len && fflush(f) == 0 && ferror(f) == 0;
    int e = ok ? 0 : (errno ? errno : EIO);
    if (fclose(f) != 0 && ok) { ok = 0; e = errno ? errno : EIO; }
    if (!ok) { unlink(tmp); errno = e; return -1; }
    int prc = durability_publish_replace(path, tmp, NULL, NULL);
    if (prc < 0) { int e2 = errno ? errno : EIO; unlink(tmp); errno = e2; return -1; }
    return prc > 0 ? 1 : 0;
}

/* Put the original index.conf back (remove-field / rename-field rollback
   when the fields.conf publish fails; no index file was touched yet).
   0 ok, -1 failed. */
static int index_conf_restore(const char *conf_path, const IndexResolve *ir) {
    if (!ir->orig_exists) { unlink(conf_path); return 0; }
    return index_conf_publish_text(conf_path, ir->orig_text ? ir->orig_text : "", ir->orig_len) < 0 ? -1 : 0;
}

/* ========== add-field ==========
   Appends one or more new fields to the end of fields.conf and triggers
   a full shard rebuild to enlarge slot_size. Existing records get zero
   bytes in the new fields (decoders render that as absent).

   Caller must hold objlock_wrlock on the object. */

int cmd_add_fields(const char *db_root, const char *object,
                   char (*lines)[MAX_FIELD_DEF], int nlines) {
    if (nlines <= 0) {
        OUT("{\"error\":\"No fields specified\"}\n");
        return 1;
    }

    /* Pre-validate each spec: name must be legal, type must parse, no colon-removed
       marker (you can't add an already-removed field). Also reject adding a name
       that already exists (active or tombstoned). */
    errno = 0;
    TypedSchema *ts = load_typed_schema(db_root, object);
    if (!ts) {
        typed_schema_load_failed_reply(object, errno);
        return 1;
    }

    for (int a = 0; a < nlines; a++) {
        char *colon = strchr(lines[a], ':');
        if (!colon || colon == lines[a]) {
            OUT_ERR_ESC("{\"error\":\"Invalid field line: %s\"}\n", lines[a]);
            return 1;
        }
        size_t nlen = colon - lines[a];
        if (nlen >= 128) { OUT("{\"error\":\"Field name too long\"}\n"); return 1; }
        char name[128];
        memcpy(name, lines[a], nlen); name[nlen] = '\0';
        if (!field_name_valid(name)) {
            field_name_invalid_reply(name);
            return 1;
        }
        if (fields_line_is_removed(lines[a])) {
            OUT("{\"error\":\"Cannot add field with ':removed' marker\"}\n");
            return 1;
        }
        if (field_default_too_long(lines[a])) {
            OUT("{\"error\":\"field [%s]: :default= literal too long (max 255 bytes)\"}\n",
                name);
            return 1;
        }
        /* Duplicate-name check against existing fields (including tombstoned) */
        for (int i = 0; i < ts->nfields; i++) {
            if (strcmp(ts->fields[i].name, name) == 0) {
                OUT_ERR_ESC("{\"error\":\"Field [%s] already exists\"}\n", name);
                return 1;
            }
        }
        /* Case-insensitive collision with an active field: `Name` and `name`
           share one index directory on macOS/APFS. */
        if (field_name_case_collides(ts, name)) {
            OUT_ERR_ESC("{\"error\":\"Field [%s] already exists (names are compared ignoring case)\"}\n", name);
            return 1;
        }
        /* Duplicate-name check against other entries in this same call
           (ignoring ASCII case, same directory-sharing reason) */
        for (int b = 0; b < a; b++) {
            char *c2 = strchr(lines[b], ':');
            size_t bl = c2 ? (size_t)(c2 - lines[b]) : strlen(lines[b]);
            if (bl == nlen && strncasecmp(lines[b], name, nlen) == 0) {
                OUT("{\"error\":\"Duplicate field [%s] in request\"}\n", name);
                return 1;
            }
        }
        {
            TypedField ptf;
            PkrField ppf;
            memset(&ptf, 0, sizeof(ptf));
            if (!parse_field_line_packed(lines[a], &ptf, &ppf)) {
                free_enum_values(&ptf);
                OUT_ERR_ESC("{\"error\":\"Invalid field line: %s\"}\n", lines[a]);
                return 1;
            }
            if (ptf.default_kind == DK_RANDOM) {
                int n_bytes = atoi(ptf.default_val);
                if (n_bytes < 1 || n_bytes > 256) {
                    free_enum_values(&ptf);
                    OUT_ERR_ESC("{\"error\":\"random(N) requires 1 <= N <= 256 in: %s\"}\n", lines[a]);
                    return 1;
                }
                if (ptf.type == FT_VARCHAR && (uint32_t)(n_bytes * 2) > ppf.payload_max) {
                    free_enum_values(&ptf);
                    OUT("{\"error\":\"random(%d) produces %d hex chars but field [%s] holds only %u\"}\n",
                        n_bytes, n_bytes * 2, name, ppf.payload_max);
                    return 1;
                }
            }
            if (ptf.default_kind == DK_SEQ && !valid_seq_name(ptf.default_val)) {
                free_enum_values(&ptf);
                OUT_ERR_ESC("{\"error\":\"invalid sequence name in default=seq(...): %s\"}\n", lines[a]);
                return 1;
            }
            free_enum_values(&ptf);
            continue;   /* storability of every default is probed in rebuild_object */
        }
    }

    /* Purge-on-revive: a stale index.conf line or index directory still
       naming one of these new names must not come back to life. Runs after
       every validation and before the first mutation; a failure aborts. */
    for (int a = 0; a < nlines; a++) {
        char *colon = strchr(lines[a], ':');
        char pname[128];
        size_t pl = (size_t)(colon - lines[a]);
        memcpy(pname, lines[a], pl); pname[pl] = '\0';
        if (index_purge_name(db_root, object, pname) < 0) {
            OUT_ERR_ESC("{\"error\":\"cannot clear stale index entries for the new field: %s\"}\n",
                        strerror(errno));
            return 1;
        }
    }

    /* rebuild_object appends lines to fields.conf and rewrites shards atomically. */
    int rc = rebuild_object(db_root, object, 0, 0, lines, nlines, 0);
    if (rc == 0)
        LOG_AUDIT(LOG_SUB_CONFIG, "ADD-FIELD %s/%s: %d field(s) added", db_root, object, nlines);
    return rc;
}

/* Append a + b + "\n" to buf (never past cap; callers size buf exactly). */
static void ftext_put(char *buf, size_t cap, size_t *len, const char *a, const char *b) {
    size_t la = strlen(a), lb = strlen(b);
    if (*len + la + lb + 1 >= cap) return;
    memcpy(buf + *len, a, la); *len += la;
    memcpy(buf + *len, b, lb); *len += lb;
    buf[(*len)++] = '\n';
    buf[*len] = '\0';
}

int fields_line_is_removed(const char *line) {
    size_t n = strlen(line);
    return n >= 8 && strcmp(line + n - 8, ":removed") == 0;
}

/* ========== remove-field ==========
   Tombstones one or more fields by appending ":removed" to their
   fields.conf lines. Slot layout is preserved (bytes stay reserved
   until vacuum compacts them). Indexes referencing any tombstoned
   field are dropped.

   Caller must hold objlock_wrlock on the object. */


int cmd_remove_fields(const char *db_root, const char *object,
                      char names[][256], int nnames) {
    if (nnames <= 0) {
        OUT("{\"error\":\"No fields specified\"}\n");
        return 1;
    }
    for (int i = 0; i < nnames; i++) {
        if (!valid_field_name(names[i])) {
            OUT_ERR_ESC("{\"error\":\"Invalid field name: %s\"}\n", names[i]);
            return 1;
        }
    }

    char fpath[PATH_MAX];
    snprintf(fpath, sizeof(fpath), "%s/%s/fields.conf", db_root, object);
    FILE *f = fopen_shed(fpath, "r");
    if (!f) {
        OUT("{\"error\":\"fields.conf not found for object [%s]\"}\n", object);
        return 1;
    }

    char (*lines)[MAX_FIELD_DEF] __attribute__((cleanup(free_spec_lines))) =
        calloc(MAX_FIELDS, MAX_FIELD_DEF);
    if (!lines) {
        fclose(f);
        OUT("{\"error\":\"out of memory\"}\n");
        return 1;
    }
    int nlines = 0;
    int rderr = 0;
    while (nlines < MAX_FIELDS) {
        int e = 0;
        char *rd_line = conf_read_line(f, MAX_FIELD_DEF, &e);
        if (!rd_line) { rderr = e; break; }
        memcpy(lines[nlines], rd_line, strlen(rd_line) + 1);
        free(rd_line);
        nlines++;
    }
    fclose(f);
    if (rderr == EBADMSG) {
        OUT_ERR_ESC("{\"error\":\"fields.conf contains a NUL byte; object [%s] is refused until the file is repaired\"}\n",
                    object);
        return 1;
    }
    if (rderr) {
        OUT("{\"error\":\"fields.conf line exceeds %d bytes — refusing to rewrite\"}\n",
            MAX_FIELD_DEF - 1);
        return 1;
    }

    /* Validate each requested field exists and isn't already tombstoned */
    int found[MAX_FIELDS] = {0};
    for (int r = 0; r < nnames; r++) {
        for (int i = 0; i < nlines; i++) {
            const char *ln = lines[i];
            if (ln[0] == '\0' || ln[0] == '#') continue;
            const char *colon = strchr(ln, ':');
            size_t nlen = colon ? (size_t)(colon - ln) : strlen(ln);
            if (token_matches(ln, nlen, names[r])) {
                if (fields_line_is_removed(ln)) {
                    OUT_ERR_ESC("{\"error\":\"Field [%s] is already removed\"}\n", names[r]);
                    return 1;
                }
                found[r] = 1;
                break;
            }
        }
        if (!found[r]) {
            OUT_ERR_ESC("{\"error\":\"Field [%s] not found\"}\n", names[r]);
            return 1;
        }
    }

    /* Build the tombstoned fields.conf in memory. */
    size_t cap = 16;
    for (int i = 0; i < nlines; i++) cap += strlen(lines[i]) + 10;   /* ":removed\n" */
    char *ftext = malloc(cap);
    if (!ftext) { OUT("{\"error\":\"out of memory\"}\n"); return 1; }
    size_t flen = 0;
    for (int i = 0; i < nlines; i++) {
        const char *ln = lines[i];
        int tombstone_this = 0;
        if (ln[0] != '\0' && ln[0] != '#') {
            const char *colon = strchr(ln, ':');
            size_t nlen = colon ? (size_t)(colon - ln) : strlen(ln);
            for (int r = 0; r < nnames; r++) {
                if (token_matches(ln, nlen, names[r])) { tombstone_this = 1; break; }
            }
        }
        ftext_put(ftext, cap, &flen, ln,
                  tombstone_this && !fields_line_is_removed(ln) ? ":removed" : "");
    }

    /* Forward-only order (every crash prefix is inert): (a) index specs off,
       (b) fields.conf tombstoned, (c) index files unlinked (each matched line
       by its own type). */
    Schema sch = load_schema(db_root, object);
    char conf_path[PATH_MAX];
    snprintf(conf_path, sizeof(conf_path), "%s/%s/indexes/index.conf", db_root, object);
    IndexResolve ir;
    if (index_conf_resolve_fields(db_root, object, (const char (*)[256])names, nnames, NULL, &ir) != 0) {
        OUT("{\"error\":\"cannot read index.conf: %s\"}\n", strerror(errno));
        free(ftext);
        return 1;
    }
    int warn_sync = 0, rc = 1;
    int idx_off = 0;
    if (ir.n_lines > 0) {
        int prc = index_conf_publish_text(conf_path, ir.drop_text, ir.drop_len);
        if (prc < 0) {
            OUT_ERR_ESC("{\"error\":\"cannot update index.conf: %s\"}\n", strerror(errno));
            goto rm_out;   /* nothing changed */
        }
        if (prc > 0) warn_sync = 1;
        idx_off = 1;
    }
    int frc = fields_conf_publish(fpath, ftext, flen);
    if (frc < 0) {
        int saved = errno;
        if (idx_off && index_conf_restore(conf_path, &ir) != 0) {
            LOG_ERROR(LOG_SUB_CONFIG, "REMOVE-FIELD %s/%s: index.conf could not be restored", db_root, object);
            invalidate_schema_caches(db_root, object);
            invalidate_idx_cache(db_root, object);
            OUT_ERR_ESC("{\"error\":\"cannot write fields.conf: %s; index specs could not be restored: run add-index\"}\n",
                        strerror(saved));
            goto rm_out;
        }
        invalidate_schema_caches(db_root, object);
        invalidate_idx_cache(db_root, object);
        OUT_ERR_ESC("{\"error\":\"cannot write fields.conf: %s\"}\n", strerror(saved));
        goto rm_out;
    }
    if (frc > 0) warn_sync = 1;
    invalidate_schema_caches(db_root, object);
    invalidate_idx_cache(db_root, object);
    for (int i = 0; i < ir.n_lines; i++)
        unlink_index_by_line(db_root, object, ir.lines[i], sch.splits);
    invalidate_idx_cache(db_root, object);

    LOG_AUDIT(LOG_SUB_CONFIG, "REMOVE-FIELD %s/%s: %d fields tombstoned, %d indexes dropped",
            db_root, object, nnames, ir.n_lines);
    OUT("{\"status\":\"removed\",\"fields\":%d,\"indexes_dropped\":%d%s}\n", nnames, ir.n_lines,
        warn_sync ? ",\"warning\":\"directory sync unconfirmed\"" : "");
    rc = 0;
rm_out:
    index_resolve_free(&ir);
    free(ftext);
    return rc;
}

int cmd_rename_field(const char *db_root, const char *object,
                     const char *old_name, const char *new_name) {
    if (!valid_field_name(old_name)) {
        OUT("{\"error\":\"Invalid field name (no :, +, /, spaces)\"}\n");
        return 1;
    }
    if (!field_name_valid(new_name)) {
        field_name_invalid_reply(new_name);
        return 1;
    }
    if (strcmp(old_name, new_name) == 0) {
        OUT("{\"error\":\"Old and new names are identical\"}\n");
        return 1;
    }

    char fpath[PATH_MAX];
    snprintf(fpath, sizeof(fpath), "%s/%s/fields.conf", db_root, object);
    FILE *f = fopen_shed(fpath, "r");
    if (!f) {
        OUT("{\"error\":\"fields.conf not found for object [%s]\"}\n", object);
        return 1;
    }

    /* Read all lines; track whether old_name is found and whether new_name
       already exists (as an active, non-tombstoned field). */
    char (*lines)[MAX_FIELD_DEF] __attribute__((cleanup(free_spec_lines))) =
        calloc(MAX_FIELDS, MAX_FIELD_DEF);
    if (!lines) {
        fclose(f);
        OUT("{\"error\":\"out of memory\"}\n");
        return 1;
    }
    int nlines = 0;
    int found_old = 0;
    int new_conflict = 0;
    int rderr = 0;
    while (nlines < MAX_FIELDS) {
        int e = 0;
        char *rd_line = conf_read_line(f, MAX_FIELD_DEF, &e);
        if (!rd_line) { rderr = e; break; }
        memcpy(lines[nlines], rd_line, strlen(rd_line) + 1);
        free(rd_line);
        const char *ln = lines[nlines];
        if (ln[0] && ln[0] != '#') {
            const char *colon = strchr(ln, ':');
            size_t nlen = colon ? (size_t)(colon - ln) : strlen(ln);
            if (token_matches(ln, nlen, old_name)) found_old = 1;
            /* Ignoring ASCII case, and including the field being renamed: a
               case-only rename shares one index directory on macOS/APFS.
               A tombstoned entry ending with :removed is not a conflict. */
            if (nlen == strlen(new_name) && strncasecmp(ln, new_name, nlen) == 0) {
                if (!fields_line_is_removed(ln)) new_conflict = 1;
            }
        }
        nlines++;
    }
    fclose(f);
    if (rderr == EBADMSG) {
        OUT_ERR_ESC("{\"error\":\"fields.conf contains a NUL byte; object [%s] is refused until the file is repaired\"}\n",
                    object);
        return 1;
    }
    if (rderr) {
        OUT("{\"error\":\"fields.conf line exceeds %d bytes — refusing to rewrite\"}\n",
            MAX_FIELD_DEF - 1);
        return 1;
    }

    if (!found_old) {
        OUT_ERR_ESC("{\"error\":\"Field [%s] not found in fields.conf\"}\n", old_name);
        return 1;
    }
    if (new_conflict) {
        OUT_ERR_ESC("{\"error\":\"Field [%s] already exists\"}\n", new_name);
        return 1;
    }

    /* Write fields.conf.new with the old token replaced */
    /* A rename whose composite spec would not fit an index.conf line is
       refused BEFORE any mutation (it used to drop a part and could collide
       with a live composite). */
    {
        char pre_old[1][256], pre_new[1][256];
        snprintf(pre_old[0], sizeof(pre_old[0]), "%s", old_name);
        snprintf(pre_new[0], sizeof(pre_new[0]), "%s", new_name);
        IndexResolve pre;
        if (index_conf_resolve_fields(db_root, object, (const char (*)[256])pre_old, 1,
                                      (const char (*)[256])pre_new, &pre) != 0) {
            char emsg[512];
            if (errno == ENAMETOOLONG)
                snprintf(emsg, sizeof(emsg), "rename would make an index spec longer than %d bytes; refusing "
                         "(remove or shorten the index first)", INDEX_CONF_LINE_MAX);
            else
                snprintf(emsg, sizeof(emsg), "cannot read index.conf: %s", strerror(errno));
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", emsg);
            return 1;
        }
        index_resolve_free(&pre);
    }

    /* Purge-on-revive: stale index entries still naming the NEW name must not
       come back to life. After all validation, before the first mutation. */
    int warn_sync = 0;
    {
        int prc = index_purge_name(db_root, object, new_name);
        if (prc < 0) {
            char pmsg[512];
            snprintf(pmsg, sizeof(pmsg), "cannot clear stale index entries for [%s]: %s",
                     new_name, strerror(errno));
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", pmsg);
            return 1;
        }
        if (prc > 0) warn_sync = 1;
    }

    /* Build the renamed fields.conf in memory. */
    size_t cap = 16;
    for (int i = 0; i < nlines; i++) cap += strlen(lines[i]) + strlen(new_name) + 2;
    char *ftext = malloc(cap);
    if (!ftext) { OUT("{\"error\":\"out of memory\"}\n"); return 1; }
    size_t flen = 0;
    for (int i = 0; i < nlines; i++) {
        const char *ln = lines[i];
        int hit = 0;
        const char *colon = strchr(ln, ':');
        if (ln[0] != '\0' && ln[0] != '#') {
            size_t nlen = colon ? (size_t)(colon - ln) : strlen(ln);
            hit = token_matches(ln, nlen, old_name);
        }
        if (hit) ftext_put(ftext, cap, &flen, new_name, colon ? colon : "");
        else ftext_put(ftext, cap, &flen, ln, "");
    }

    /* Forward-only order (every crash prefix is inert, no rename-back):
       (a) index specs of the old name off, (b) fields.conf renamed,
       (c) index directories moved, (d) the new-name specs published. */
    Schema sch = load_schema(db_root, object);
    char conf_path[PATH_MAX];
    snprintf(conf_path, sizeof(conf_path), "%s/%s/indexes/index.conf", db_root, object);
    char onames[1][256], nnames_[1][256];
    snprintf(onames[0], sizeof(onames[0]), "%s", old_name);
    snprintf(nnames_[0], sizeof(nnames_[0]), "%s", new_name);
    IndexResolve ir;
    int rc = 1;
    if (index_conf_resolve_fields(db_root, object, (const char (*)[256])onames, 1,
                                  (const char (*)[256])nnames_, &ir) != 0) {
        OUT("{\"error\":\"cannot read index.conf: %s\"}\n", strerror(errno));
        free(ftext);
        return 1;
    }
    int idx_off = 0;
    if (ir.n_lines > 0) {
        int prc = index_conf_publish_text(conf_path, ir.drop_text, ir.drop_len);
        if (prc < 0) {
            OUT_ERR_ESC("{\"error\":\"cannot update index.conf: %s\"}\n", strerror(errno));
            goto rn_out;   /* nothing changed */
        }
        if (prc > 0) warn_sync = 1;
        idx_off = 1;
    }
    int frc = fields_conf_publish(fpath, ftext, flen);
    if (frc < 0) {
        int saved = errno;
        int restored = !idx_off || index_conf_restore(conf_path, &ir) == 0;
        invalidate_schema_caches(db_root, object);
        invalidate_idx_cache(db_root, object);
        if (!restored) {
            LOG_ERROR(LOG_SUB_CONFIG, "RENAME-FIELD %s/%s: index.conf could not be restored", db_root, object);
            OUT_ERR_ESC("{\"error\":\"cannot write fields.conf: %s; index specs could not be restored: run add-index\"}\n",
                        strerror(saved));
        } else {
            OUT_ERR_ESC("{\"error\":\"cannot write fields.conf: %s\"}\n", strerror(saved));
        }
        goto rn_out;
    }
    if (frc > 0) warn_sync = 1;
    invalidate_schema_caches(db_root, object);
    invalidate_idx_cache(db_root, object);

    /* (c) move the index directories; a failure stops here with NO rename
       back and no specs published (the field is renamed but unindexed). */
    for (int d = 0; d < ir.n_pairs; d++) {
        if (index_dir_move(db_root, object, ir.dir_pairs[d][0], ir.dir_pairs[d][1], sch.splits) != 0) {
            int saved = errno;
            char lost[1024] = "";
            for (int i = 0; i < ir.n_lines; i++) {
                size_t cur = strlen(lost);
                snprintf(lost + cur, sizeof(lost) - cur, "%s%s", i ? ", " : "", ir.new_lines[i]);
            }
            invalidate_idx_cache(db_root, object);
            OUT_ERR_ESC("{\"error\":\"%s\"}\n",
                        (snprintf(onames[0], sizeof(onames[0]), "renamed field; index [%s] could not be moved (%s); run add-index for: %s",
                                  ir.dir_pairs[d][0], strerror(saved), lost), onames[0]));
            goto rn_out;
        }
    }
    /* (d) publish the new-name specs only after every move succeeded. */
    if (ir.n_lines > 0) {
        int prc = index_conf_publish_text(conf_path, ir.rename_text, ir.rename_len);
        if (prc < 0) {
            int saved = errno;
            char lost[1024] = "";
            for (int i = 0; i < ir.n_lines; i++) {
                size_t cur = strlen(lost);
                snprintf(lost + cur, sizeof(lost) - cur, "%s%s", i ? ", " : "", ir.new_lines[i]);
            }
            invalidate_idx_cache(db_root, object);
            snprintf(onames[0], sizeof(onames[0]), "renamed; index specs not restored (%s): run add-index for: %s",
                     strerror(saved), lost);
            OUT_ERR_ESC("{\"error\":\"%s\"}\n", onames[0]);
            goto rn_out;
        }
        if (prc > 0) warn_sync = 1;
    }
    invalidate_idx_cache(db_root, object);

    LOG_AUDIT(LOG_SUB_CONFIG, "RENAME-FIELD %s/%s: %s -> %s", db_root, object, old_name, new_name);
    {
        char *eo = json_escape_const(old_name);
        OUT("{\"status\":\"renamed\",\"old\":\"%s\",\"new\":\"%s\"%s}\n", eo ? eo : "", new_name,
            warn_sync ? ",\"warning\":\"directory sync unconfirmed\"" : "");
        free(eo);
    }
    rc = 0;
rn_out:
    index_resolve_free(&ir);
    free(ftext);
    return rc;
}


/* ========== Query concurrency cap ========================================
 * Atomic free-slot counter. Each query takes a slot at dispatch entry;
 * releases on dispatch exit (success or error). When the cap is reached,
 * slot_try_acquire returns -1 immediately and the dispatcher emits
 * {"error":"server at capacity"} so clients can retry.
 *
 * ENG-8: this was an unnamed POSIX semaphore (sem_trywait/sem_post), but
 * unnamed semaphores are not portable — sem_init returns ENOSYS on macOS,
 * which silently disabled the cap there. A CAS loop over an _Atomic int
 * has identical non-blocking semantics everywhere.
 *
 * Bounded concurrency makes peak RAM predictable:
 *   worst_case_query_buffers = MAX_CONCURRENT_QUERIES × QUERY_BUFFER_MB
 *
 * Slot count resolved at cmd_server startup (slot_init): operator value
 * if set in db.env, else auto = max(4, min(nproc, 32)). Auto-scaling
 * keeps the cap right for both tiny dev boxes and big servers without
 * tuning required out-of-box. */

/* g_query_slots, g_slots_inited — moved to ShardDb struct */

void slot_init(void) {
    if (g_slots_inited) return;
    int n = g_max_concurrent_queries;
    if (n <= 0) {
        n = parallel_threads();
        if (n < 4)  n = 4;
        if (n > 32) n = 32;
    }
    g_max_concurrent_queries = n;
    atomic_store(&g_query_slots, n);
    g_slots_inited = 1;
}

/* Returns 0 if a slot was acquired, -1 if at capacity. Non-blocking. */
int slot_try_acquire(void) {
    if (!g_slots_inited) return 0;            /* cap disabled — pass-through */
    int v = atomic_load(&g_query_slots);
    for (;;) {
        if (v <= 0) return -1;
        if (atomic_compare_exchange_weak(&g_query_slots, &v, v - 1)) return 0;
        /* failed CAS refreshed v; loop re-checks the <= 0 refusal first,
           so exhaustion is only ever decided by the loaded count */
    }
}

void slot_release(void) {
    if (!g_slots_inited) return;
    atomic_fetch_add(&g_query_slots, 1);
}

/* Used with __attribute__((cleanup)) to release the slot on any
   function exit path. Pointer arg is treated as a 0/1 held flag. */
void slot_cleanup(int *held) {
    if (held && *held) slot_release();
}

/* Free every entry in the process-global schema/fields/typed/index caches,
   including the typed cache's heap-allocated enum_values state. Must run
   before the owning ShardDb is freed — server.c and embedded.c's shutdown
   sequences call this alongside bt_cache_shutdown/bm_cache_shutdown/
   slotcask_shutdown; skipping it left the typed cache's last-loaded-per-slot
   entries unfreed at process exit (LSan-visible leak, since nothing else
   ever reaches those allocations again). */
void schema_caches_shutdown(void) {
    if (!g_db) return;
    /* schema cache */
    pthread_mutex_lock(&g_schema_lock);
    for (int i = 0; i < SCHEMA_BUCKETS; i++) {
        if (g_schema_cache[i].used) {
            g_schema_cache[i].used = 0;
            g_schema_cache[i].name[0] = '\0';
        }
    }
    pthread_mutex_unlock(&g_schema_lock);

    /* fields cache */
    pthread_mutex_lock(&g_fields_lock);
    for (int i = 0; i < FIELDS_BUCKETS; i++) {
        if (g_fields_cache[i].used) {
            g_fields_cache[i].used = 0;
            g_fields_cache[i].name[0] = '\0';
        }
    }
    pthread_mutex_unlock(&g_fields_lock);

    /* typed cache — free enum_values heap state, every entry and the table */
    pthread_mutex_lock(&g_typed_lock);
    for (int i = 0; i < g_typed_cap; i++) {
        struct TypedCacheEntry *e = g_typed_cache[i];
        if (!e) continue;
        if (e->used == 1) typed_cache_drop(e);
        free(e);
    }
    while (g_typed_free) {
        struct TypedCacheEntry *e = g_typed_free;
        g_typed_free = e->next_free;
        free(e);
    }
    free(g_typed_cache);
    g_typed_cache = NULL;
    g_typed_cap = 0;
    g_typed_n = 0;
    g_typed_live = 0;
    pthread_mutex_unlock(&g_typed_lock);

    /* index cache */
    pthread_mutex_lock(&g_idx_lock);
    for (int i = 0; i < IDX_BUCKETS; i++) {
        if (g_idx_cache[i].used) {
            g_idx_cache[i].used = 0;
            g_idx_cache[i].name[0] = '\0';
        }
    }
    pthread_mutex_unlock(&g_idx_lock);
}

/* The bitmap cache is sized like the keyfile cache (one bitmap per keyfile
   shard and field); the btree cache keeps FCACHE_MAX / 4. A repeated call
   changes nothing. -1 with errno, nothing of this call left built. */
int shard_caches_init(void) {
    if (bt_cache_init(g_db->btcache_cap) != 0 ||
        bm_cache_init(g_db->fcache_cap) != 0 ||
        slotcask_init(g_db->fcache_cap, g_db->fcache_cap) != 0) {
        int err = errno;
        bm_cache_shutdown();
        bt_cache_shutdown();
        errno = err;
        return -1;
    }
    return 0;
}

#ifdef TEST_BUILD
/* Reset all process-global caches between test cases in run-all mode.
   Each test case fork-execs its own daemon, but the parent process
   holds stale cache entries that can pollute subsequent in-process
   test hooks (plan introspection, cardinality estimates, etc.).

   Also unconditionally reinitializes bt_cache/bm_cache/slotcask: several
   tests deliberately call *_shutdown() to exercise the "writer requires
   an initialized cache" ENODEV contract (or to force a clean cache for
   their own setup) and never restore it afterward. Under --jobs 1 (one
   shared process for the whole suite) that leaves the cache disabled for
   every later test, corrupting otherwise-unrelated cases. bt_cache_init/
   bm_cache_init/slotcask_init are all no-ops when already initialized,
   so this is a safe unconditional call regardless of what the prior test
   left behind. */
void test_reset_caches(void) {
    schema_caches_shutdown();
    if (g_db) {
        if (shard_caches_init() != 0) {
            fprintf(stderr, "test_reset_caches: cannot allocate caches\n");
            abort();
        }
    }
}
#endif
