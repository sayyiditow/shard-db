#include "types.h"
#include "slotcask.h"
#include "query_internal.h"

/* ========== Per-object rwlock ==========
   Coordinates normal access (shared) vs. rebuild (exclusive).
   - Writers AND readers (insert/delete/update/bulk/get/find/exists/count/...):
     rdlock. Every mode that can reach slotcask_registry_get() needs this,
     not just writes: the registry hands out a raw SlotcaskDb* with no
     reference counting, and slotcask_registry_invalidate() (called by
     rebuild/vacuum below, under wrlock) frees that struct outright. Without
     rdlock here, a concurrent reader's registry_get() can race the free and
     dereference a dangling pointer — this is a genuine use-after-free, not
     just a data race on inert bytes.
   - Rebuild (vacuum/add-field/compact/...): wrlock — blocks all readers and
     writers for the duration, so it's safe to invalidate + free the
     registry entry once it holds the lock.

   This is orthogonal to slotcask's own read-side retry loop, which
   validates hash+key after a slot read and retries on a concurrent move
   (MAP_SHARED gives a live view of slot *contents* within a still-open
   SlotcaskDb). That mechanism handles in-object data races and needs no
   lock. It does nothing for, and was never meant to cover, the
   SlotcaskDb struct itself being freed out from under a reader — that's
   what this lock is for.

   Entries live for process lifetime — no eviction needed. Objects are
   created rarely and the pthread_rwlock_t memory is tiny. Safe to reuse
   the same entry if an object is truncated and recreated with the same
   name.
*/

/* ObjLockEntry + OBJLOCK_INITIAL_CAP live in shard_db_internal.h;
   g_objlock_dir/-cap/-count and g_objlock_table_lock live in the
   ShardDb struct */

/* db_root is "<DB_ROOT>/<dir>" (up to PATH_MAX) and object names go to 255 bytes. */
#define OBJLOCK_KEY_MAX (PATH_MAX + 258)

static uint32_t obj_str_hash(const char *s) {
    return (uint32_t)XXH3_64bits(s, strlen(s));
}

static int g_objlock_test_fail_alloc;

void objlock_test_set_fail_alloc(int fail_n) {
    g_objlock_test_fail_alloc = fail_n;
}

static int objlock_should_fail_alloc(void) {
    if (g_objlock_test_fail_alloc > 0 && --g_objlock_test_fail_alloc == 0) return 1;
    return 0;
}

/* Directory growth: doubles at 50% load, mirroring the kf-shard
   "50% load -> double slots_per_shard" pattern (see AGENTS.md). Entries
   are never moved or freed by a grow -- only the array of pointers is
   reallocated and rehashed; existing ObjLockEntry addresses (and any
   rwlock currently held by a caller) stay valid. Caller holds
   g_objlock_table_lock. Returns 0 on success, -1 on allocation failure
   (directory left unchanged). */
static int objlock_dir_grow_locked(void) {
    if (g_objlock_dir_cap > UINT32_MAX / 2) { errno = EOVERFLOW; return -1; }
    uint32_t new_cap = g_objlock_dir_cap ? g_objlock_dir_cap * 2 : OBJLOCK_INITIAL_CAP;
    if (objlock_should_fail_alloc()) return -1;
    ObjLockEntry **new_dir = calloc(new_cap, sizeof(*new_dir));
    if (!new_dir) return -1;
    for (uint32_t i = 0; i < g_objlock_dir_cap; i++) {
        ObjLockEntry *e = g_objlock_dir[i];
        if (!e) continue;
        uint32_t idx = obj_str_hash(e->name) % new_cap;
        while (new_dir[idx]) idx = (idx + 1) % new_cap;
        new_dir[idx] = e;
    }
    free(g_objlock_dir);
    g_objlock_dir = new_dir;
    g_objlock_dir_cap = new_cap;
    return 0;
}

/* Find-or-create the entry for `key`. Caller holds g_objlock_table_lock.
   Grows the directory first if load would exceed 50%. Returns NULL on
   allocation failure (grow or entry alloc) -- directory left in a valid,
   usable (if unchanged) state. */
static ObjLockEntry *objlock_resolve_locked(const char *key) {
    if (!g_objlock_dir) return NULL; /* objlock_init() never called or failed */
    if ((uint64_t)(g_objlock_dir_count + 1) * 2 > g_objlock_dir_cap) {
        if (objlock_dir_grow_locked() != 0) return NULL;
    }
    uint32_t idx = obj_str_hash(key) % g_objlock_dir_cap;
    uint32_t start = idx;
    do {
        ObjLockEntry *e = g_objlock_dir[idx];
        if (!e) break;
        if (strcmp(e->name, key) == 0) return e;
        idx = (idx + 1) % g_objlock_dir_cap;
    } while (idx != start);
    /* `break` above fired (dir[idx] is empty -- insert there; this
       includes idx==start when the first probe is empty) or the loop
       wrapped with every slot occupied. Only the wrap is a broken
       invariant (the 50% pre-grow guarantees a free slot): fail closed. */
    if (idx == start && g_objlock_dir[idx]) return NULL;

    if (objlock_should_fail_alloc()) return NULL;
    ObjLockEntry *e = calloc(1, sizeof(*e));
    if (!e) return NULL;
    e->name = strdup(key);
    if (!e->name) { free(e); return NULL; }
    /* Default-attribute (reader-preferring) rwlock: objlock's API
       permits recursive read locks, which
       PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP does not support
       safely (see docs/plans/2026-07-29-cache-rwlock-writer-preference.md),
       so this stays default-attr even where the four file caches switch
       to writer-preferring. (Carried over from the pre-rewrite
       get_lock() -- do not drop.) */
    pthread_rwlock_init(&e->rwlock, NULL);
    g_objlock_dir[idx] = e;
    g_objlock_dir_count++;
    return e;
}

/* Lookup only -- never allocates, never grows. Used by the unlock path,
   which must resolve an entry that was already successfully locked
   earlier (and so is guaranteed present, since entries are immortal). */
static ObjLockEntry *objlock_lookup_locked(const char *key) {
    if (!g_objlock_dir || g_objlock_dir_cap == 0) return NULL;
    uint32_t idx = obj_str_hash(key) % g_objlock_dir_cap;
    uint32_t start = idx;
    do {
        ObjLockEntry *e = g_objlock_dir[idx];
        if (!e) return NULL;
        if (strcmp(e->name, key) == 0) return e;
        idx = (idx + 1) % g_objlock_dir_cap;
    } while (idx != start);
    return NULL;
}

void objlock_init(void) {
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) return;
    if (g_objlock_dir) return; /* idempotent -- tests call objlock_init()
                                  directly against the runner's shared
                                  process-local instance */
    g_objlock_dir = calloc(OBJLOCK_INITIAL_CAP, sizeof(*g_objlock_dir));
    if (!g_objlock_dir) {
        /* Init-time OOM is an instance-creation failure, NOT the runtime
           fail-closed contract: the instance cannot serve without its
           lock directory, so refuse to start rather than run unlocked
           (peer init paths like kfcache_init don't even check). Runtime
           resolve failures DO report to their callers as -1. */
        fprintf(stderr, "shard-db: objlock_init: out of memory allocating initial directory\n");
        abort();
    }
    g_objlock_dir_cap = OBJLOCK_INITIAL_CAP;
    g_objlock_dir_count = 0;
}

/* Entries are immortal for the life of the process/instance -- freed only
   here, at teardown. No eviction, no refcounting, no stale-name races.

   Quiescence contract (the same requirement bt_cache_shutdown /
   slotcask_shutdown already carry: they free state an in-flight
   operation may be using too): no thread may still hold an objlock
   when this runs. The daemon stop path satisfies this by joining the
   request-worker pool (server.c), draining in-flight writes, and
   stopping background threads before any teardown; embedded callers
   must ensure every shard_db_query() has returned before calling
   shard_db_close(). */
void objlock_shutdown(void) {
    if (!g_db) return;
    /* The table directory is instance state shared with acquire/release.
       Take the table lock before inspecting it so shutdown cannot race a
       concurrent lookup or directory growth. The teardown contract requires
       this function to run before db_mutexes_destroy() and only after all
       callers have quiesced. */
    pthread_mutex_lock(&g_objlock_table_lock);
    if (g_objlock_dir) {
        for (uint32_t i = 0; i < g_objlock_dir_cap; i++) {
            if (g_objlock_dir[i]) {
                pthread_rwlock_destroy(&g_objlock_dir[i]->rwlock);
                free(g_objlock_dir[i]->name);
                free(g_objlock_dir[i]);
            }
        }
        free(g_objlock_dir);
        g_objlock_dir = NULL;
        g_objlock_dir_cap = 0;
        g_objlock_dir_count = 0;
    }
    pthread_mutex_unlock(&g_objlock_table_lock);
}

/* Shared acquire-side body: bind g_db, build the key, resolve (creating
   the entry on first use) under the table mutex. Returns NULL on
   allocation failure, already logged. */
static ObjLockEntry *objlock_entry_acquire(const char *db_root, const char *object) {
    if (!g_db && g_shard_db_instance) g_db = g_shard_db_instance;
    if (!g_db) {
        errno = ENODEV;
        return NULL;
    }
    char key[OBJLOCK_KEY_MAX];
    /* A truncated key would let two distinct objects share one lock. The buffer
       fits the longest legal root plus object name, so this is only a backstop:
       fail closed and let the caller report the lock as unavailable. */
    int kn = snprintf(key, sizeof(key), "%s:%s", db_root, object);
    if (kn < 0 || (size_t)kn >= sizeof(key)) {
        errno = ENAMETOOLONG;
        LOG_ERROR(LOG_SUB_SERVER, "objlock: key too long (%d bytes), refusing to lock", kn);
        return NULL;
    }
    pthread_mutex_lock(&g_objlock_table_lock);
    ObjLockEntry *e = objlock_resolve_locked(key);
    pthread_mutex_unlock(&g_objlock_table_lock);
    if (!e)
        LOG_ERROR(LOG_SUB_SERVER, "objlock: allocation failure resolving '%s'", key);
    return e;
}

/* Shared release-side body: lookup-only (never allocates, never grows).
   A NULL resolve is a caller bug (mismatched lock/unlock), logged. */
static void objlock_entry_release(const char *db_root, const char *object) {
    if (!g_db) return;
    char key[OBJLOCK_KEY_MAX];
    int kn = snprintf(key, sizeof(key), "%s:%s", db_root, object);
    if (kn < 0 || (size_t)kn >= sizeof(key)) return;   /* acquire refused it: no lock is held */
    pthread_mutex_lock(&g_objlock_table_lock);
    ObjLockEntry *e = objlock_lookup_locked(key);
    pthread_mutex_unlock(&g_objlock_table_lock);
    if (!e) {
        LOG_ERROR(LOG_SUB_SERVER, "objlock unlock: no entry for '%s' (mismatched lock/unlock?)", key);
        return;
    }
    pthread_rwlock_unlock(&e->rwlock);
}

int objlock_rdlock(const char *db_root, const char *object) {
    ObjLockEntry *e = objlock_entry_acquire(db_root, object);
    if (!e) return -1;
    pthread_rwlock_rdlock(&e->rwlock);
    return 0;
}

static int objlock_name_cmp(const void *a, const void *b) {
    return strcmp(*(const char *const *)a, *(const char *const *)b);
}

#define OBJLOCK_MANY_MAX 32

/* Sort and de-duplicate the caller's names into a fixed on-stack pointer
   array (no allocation: unlock must not be able to fail). Returns the
   unique count, or -1 when n exceeds OBJLOCK_MANY_MAX. */
static int objlock_sorted_names(const char *const *objects, int n,
                                const char **arr) {
    if (n <= 0 || !objects) return 0;
    if (n > OBJLOCK_MANY_MAX) return -1;
    int m = 0;
    for (int i = 0; i < n; i++)
        if (objects[i]) arr[m++] = objects[i];
    if (m > 1) qsort(arr, (size_t)m, sizeof(*arr), objlock_name_cmp);
    int u = 0;
    for (int i = 0; i < m; i++)
        if (u == 0 || strcmp(arr[i], arr[u - 1]) != 0) arr[u++] = arr[i];
    return u;
}

int objlock_rdlock_many(const char *db_root, const char *const *objects, int n) {
    const char *names[OBJLOCK_MANY_MAX];
    int m = objlock_sorted_names(objects, n, names);
    if (m < 0) return -1;
    for (int i = 0; i < m; i++) {
        if (objlock_rdlock(db_root, names[i]) != 0) {
            for (int k = i - 1; k >= 0; k--) objlock_rdunlock(db_root, names[k]);
            return -1;
        }
    }
    return 0;
}

void objlock_rdunlock_many(const char *db_root, const char *const *objects, int n) {
    const char *names[OBJLOCK_MANY_MAX];
    int m = objlock_sorted_names(objects, n, names);
    for (int i = m - 1; i >= 0; i--) objlock_rdunlock(db_root, names[i]);
}

/* Non-blocking read lock: 0 = acquired (pair with objlock_rdunlock),
   1 = not acquired without blocking, typically because a writer is active
   (held; also queued on macOS, which prefers writers) — nothing acquired,
   nothing to unlock; -1 = allocation failure. For IO-pool tasks, which must never park
   behind a writer: that writer (e.g. rebuild_object -> slotcask_open ->
   parallel_for_io) can be waiting on this very pool. */
int objlock_try_rdlock(const char *db_root, const char *object) {
    ObjLockEntry *e = objlock_entry_acquire(db_root, object);
    if (!e) return -1;
    /* Entries are immortal (no per-acquire reference), so a failed try has
       nothing to release. */
    return pthread_rwlock_tryrdlock(&e->rwlock) == 0 ? 0 : 1;
}

void objlock_rdunlock(const char *db_root, const char *object) {
    objlock_entry_release(db_root, object);
}

int objlock_wrlock(const char *db_root, const char *object) {
    ObjLockEntry *e = objlock_entry_acquire(db_root, object);
    if (!e) return -1;
    pthread_rwlock_wrlock(&e->rwlock);
    /* C2: bump, then announce the exclusive holder. Anything stamped before
       this point is re-proven after the holder releases (its release bumps
       again); while the counter is non-zero every cache acquire stats. */
    slotcask_bump_identity_epoch();
    atomic_fetch_add_explicit(&g_objlock_excl_active, 1, memory_order_seq_cst);
    return 0;
}

void objlock_wrunlock(const char *db_root, const char *object) {
    /* C2: bump, then drop the counter, both BEFORE the rwlock is released so a
       reader admitted by the release cannot see the old epoch with counter 0. */
    slotcask_bump_identity_epoch();
    int left = atomic_fetch_sub_explicit(&g_objlock_excl_active, 1,
                                         memory_order_seq_cst) - 1;
    if (left < 0) {   /* unpaired unlock: the gate would be weakened later */
        LOG_ERROR(LOG_SUB_SERVER, "objlock: exclusive-holder counter went negative");
        /* Sticky: park far below zero so the gate stays closed (always stat)
           instead of letting later windows count it back to 0. */
        atomic_store_explicit(&g_objlock_excl_active, INT_MIN / 2, memory_order_seq_cst);
#ifdef TEST_BUILD
        abort();
#endif
    }
    objlock_entry_release(db_root, object);
}

int db_root_lock_acquire(const char *db_root, int *out_fd) {
    if (!db_root || !out_fd) return -1;
    *out_fd = -1;
    char lockpath[PATH_MAX];
    int n = snprintf(lockpath, sizeof(lockpath), "%s/.shard-db.lock", db_root);
    if (n < 0 || n >= (int)sizeof(lockpath)) {
        fprintf(stderr, "shard-db: DB root lock path is too long\n");
        return -1;
    }
    int fd = open_shed(lockpath, O_CREAT | O_RDWR, 0644);
    if (fd < 0) {
        fprintf(stderr, "shard-db: cannot open DB root lock %s: %s\n",
                lockpath, strerror(errno));
        return -1;
    }
    if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
        fprintf(stderr,
                "shard-db: DB root %s is already open by another process "
                "(lock held on %s). Stop it first with './shard-db stop'.\n",
                db_root, lockpath);
        close(fd);
        return -1;
    }
    *out_fd = fd;
    return 0;
}

void db_root_lock_release(int *fd) {
    if (!fd || *fd < 0) return;
    (void)flock(*fd, LOCK_UN);
    close(*fd);
    *fd = -1;
}

/* ========== Rebuild transaction ========== */

struct RebuildTxn {
    char db_root[PATH_MAX];
    char object[256];
    char obj_dir[PATH_MAX];
    char preparing[PATH_MAX];
    char active[PATH_MAX];
    char done[PATH_MAX];
    char data_dir[PATH_MAX];
    char legacy_data[PATH_MAX];
    char fields_path[PATH_MAX];
    char fields_rollback[PATH_MAX];
    int old_splits;
    int old_streams;
    int indexes_may_change;
};

static int path_join2(char *out, size_t cap, const char *a, const char *b) {
    int n = snprintf(out, cap, "%s/%s", a, b);
    return n >= 0 && (size_t)n < cap ? 0 : -1;
}

static RebuildTxn *rebuild_txn_alloc(const char *db_root,
                                     const char *object) {
    if (!db_root || !object || !object[0] || strlen(object) >= 256) return NULL;
    RebuildTxn *txn = calloc(1, sizeof(*txn));
    if (!txn) return NULL;
    if (snprintf(txn->db_root, sizeof(txn->db_root), "%s", db_root) >=
            (int)sizeof(txn->db_root) ||
        snprintf(txn->object, sizeof(txn->object), "%s", object) >=
            (int)sizeof(txn->object) ||
        path_join2(txn->obj_dir, sizeof(txn->obj_dir), db_root, object) != 0 ||
        path_join2(txn->preparing, sizeof(txn->preparing), txn->obj_dir,
                   ".rebuild_txn.preparing") != 0 ||
        path_join2(txn->active, sizeof(txn->active), txn->obj_dir,
                   ".rebuild_txn.active") != 0 ||
        path_join2(txn->done, sizeof(txn->done), txn->obj_dir,
                   ".rebuild_txn.done") != 0 ||
        path_join2(txn->data_dir, sizeof(txn->data_dir), txn->obj_dir,
                   "data") != 0 ||
        path_join2(txn->legacy_data, sizeof(txn->legacy_data), txn->active,
                   "data") != 0 ||
        path_join2(txn->fields_path, sizeof(txn->fields_path), txn->obj_dir,
                   "fields.conf") != 0 ||
        path_join2(txn->fields_rollback, sizeof(txn->fields_rollback),
                   txn->active, "fields.conf.rollback") != 0) {
        free(txn);
        return NULL;
    }
    return txn;
}

static int verify_absent(const char *path) {
    struct stat st;
    if (lstat(path, &st) != 0 && errno == ENOENT) return 0;
    if (errno != ENOENT)
        LOG_ERROR(LOG_SUB_SLOTCASK, "rebuild txn: %s was not removed", path);
    return -1;
}

static int remove_non_authoritative_dir(const char *path) {
    struct stat st;
    if (lstat(path, &st) != 0) return errno == ENOENT ? 0 : -1;
    if (!S_ISDIR(st.st_mode)) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: refusing non-directory transaction path %s",
                  path);
        return -1;
    }
    rmrf(path);
    return verify_absent(path);
}

static int copy_regular_file_atomic(const char *src, const char *dst,
                                    const char *tmp) {
    int in = open_shed(src, O_RDONLY | O_NOFOLLOW);
    if (in < 0) return -1;
    struct stat st;
    if (fstat(in, &st) != 0 || !S_ISREG(st.st_mode)) { close(in); return -1; }
    int out = open_shed(tmp, O_WRONLY | O_CREAT | O_TRUNC, st.st_mode & 0777);
    if (out < 0) { close(in); return -1; }
    char buf[16384];
    int rc = 0;
    for (;;) {
        ssize_t nr = read(in, buf, sizeof(buf));
        if (nr == 0) break;
        if (nr < 0) { if (errno == EINTR) continue; rc = -1; break; }
        ssize_t off = 0;
        while (off < nr) {
            ssize_t nw = write(out, buf + off, (size_t)(nr - off));
            if (nw < 0) {
                if (errno == EINTR) continue;
                rc = -1;
                break;
            }
            if (nw == 0) { rc = -1; break; }
            off += nw;
        }
        if (rc != 0) break;
    }
    if (close(in) != 0) rc = -1;
    /* Power-loss durability: the bytes must reach disk before the rename can
       publish them, and the rename itself must be durable before the caller
       relies on the copy (rollback evidence, restored fields.conf). */
    if (rc == 0 && shard_fsync(out) != 0) rc = -1;
    if (close(out) != 0) rc = -1;
    if (rc == 0 && rename(tmp, dst) != 0) rc = -1;
    if (rc == 0 && fsync_parent_dir(dst) != 0) rc = -1;
    if (rc != 0) unlink(tmp);
    return rc;
}

static int write_meta(RebuildTxn *txn, const char *dir) {
    char meta[PATH_MAX], tmp[PATH_MAX];
    if (path_join2(meta, sizeof(meta), dir, "meta") != 0 ||
        path_join2(tmp, sizeof(tmp), dir, "meta.tmp") != 0)
        return -1;
    FILE *f = fopen_shed(tmp, "w");
    if (!f) return -1;
    /* old_layout is a wire constant: every object this binary rebuilds is
       packed, and a 2026.11.2 reader must still see a packed transaction
       (it strips `:layout=packed` on a meta without the line). */
    int rc = fprintf(f,
                     "version=1\nold_splits=%d\nold_streams=%d\n"
                     "indexes_may_change=%d\nold_layout=1\n",
                     txn->old_splits, txn->old_streams,
                     txn->indexes_may_change ? 1 : 0) < 0 ? -1 : 0;
    if (rc == 0 && (fflush(f) != 0 || shard_fsync(fileno(f)) != 0)) rc = -1;
    if (fclose(f) != 0) rc = -1;
    if (rc == 0 && rename(tmp, meta) != 0) rc = -1;
    if (rc == 0 && fsync_parent_dir(meta) != 0) rc = -1;
    if (rc != 0) unlink(tmp);
    return rc;
}

static int valid_old_splits(int n) {
    return n > 0 && n <= 4096 && (n & (n - 1)) == 0;
}

/* Shared raw meta parser. Grammar: version=1, a power-of-two old_splits,
   old_streams > 0, indexes_may_change 0/1, optional old_layout 0/1, no
   duplicate or unknown key, at most 1024 bytes, O_NOFOLLOW. Returns 0 and
   fills every out-param on success, -1 otherwise. Callers: parse_meta
   (requires old_layout=1) and rebuild_txn_active_layout (the startup layout
   gate's raw reader, which keeps treating absent/0 as a pre-2026.11.1
   artifact). */
static int parse_meta_fields(const char *meta_path, int *out_splits,
                             int *out_streams, int *out_indexes,
                             int *out_layout, int *out_seen_layout) {
    if (!meta_path || !out_splits || !out_streams || !out_indexes ||
        !out_layout || !out_seen_layout) return -1;
    int fd = open_shed(meta_path, O_RDONLY | O_NOFOLLOW);
    if (fd < 0) return -1;
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0 ||
        st.st_size > 1024) {
        close(fd);
        return -1;
    }
    FILE *f = fdopen(fd, "r");
    if (!f) {
        close(fd);
        return -1;
    }
    int seen_version = 0, seen_splits = 0, seen_streams = 0, seen_indexes = 0;
    int seen_layout = 0, layout = 0;   /* optional here: rebuild_txn_active_layout needs absent/0 evidence */
    int version = 0, splits = 0, streams = 0, indexes = -1;
    int bad = 0;
    char line[256];
    while (fgets(line, sizeof(line), f)) {
        if (!strchr(line, '\n')) { bad = 1; break; }
        line[strcspn(line, "\r\n")] = '\0';
        char extra;
        if (sscanf(line, "version=%d%c", &version, &extra) == 1) {
            if (seen_version++) bad = 1;
        } else if (sscanf(line, "old_splits=%d%c", &splits, &extra) == 1) {
            if (seen_splits++) bad = 1;
        } else if (sscanf(line, "old_streams=%d%c", &streams, &extra) == 1) {
            if (seen_streams++) bad = 1;
        } else if (sscanf(line, "indexes_may_change=%d%c", &indexes,
                          &extra) == 1) {
            if (seen_indexes++) bad = 1;
        } else if (sscanf(line, "old_layout=%d%c", &layout, &extra) == 1) {
            if (seen_layout++) bad = 1;
        } else {
            bad = 1;
        }
        if (bad) break;
    }
    if (ferror(f)) bad = 1;
    fclose(f);
    if (bad || seen_version != 1 || seen_splits != 1 || seen_streams != 1 ||
        seen_indexes != 1 || version != 1 || !valid_old_splits(splits) ||
        streams <= 0 || (indexes != 0 && indexes != 1) ||
        (layout != 0 && layout != 1)) return -1;
    *out_splits = splits;
    *out_streams = streams;
    *out_indexes = indexes;
    *out_layout = layout;
    *out_seen_layout = seen_layout;
    return 0;
}

static int parse_meta(RebuildTxn *txn) {
    char path[PATH_MAX];
    if (path_join2(path, sizeof(path), txn->active, "meta") != 0) return -1;
    int splits = 0, streams = 0, indexes = -1, layout = 0, seen_layout = 0;
    if (parse_meta_fields(path, &splits, &streams, &indexes, &layout,
                          &seen_layout) != 0) return -1;
    /* After the layout gate every recoverable transaction was written by a
       packed binary, which always emits old_layout=1. Absent or 0 is the
       signature of the removed layout converter: fail closed (the caller
       preserves the directory untouched). */
    if (!seen_layout || layout != 1) return -1;
    txn->old_splits = splits;
    txn->old_streams = streams;
    txn->indexes_may_change = indexes;
    return 0;
}

/* Startup layout gate's raw reader. -1 = no active transaction;
   0 = active with old_layout missing/0 (a layout-conversion artifact);
   1 = active with old_layout=1 (a valid 2026.11.2 vacuum state);
   -2 = the active path or its meta is unusable. No logging and no g_db:
   this runs before shard_db_open_internal. */
int rebuild_txn_active_layout(const char *eff_root, const char *object) {
    char obj_dir[PATH_MAX], active[PATH_MAX], meta[PATH_MAX];
    if (!eff_root || !object ||
        path_join2(obj_dir, sizeof(obj_dir), eff_root, object) != 0 ||
        path_join2(active, sizeof(active), obj_dir, ".rebuild_txn.active") != 0 ||
        path_join2(meta, sizeof(meta), active, "meta") != 0) return -2;
    struct stat st;
    if (lstat(active, &st) != 0) return errno == ENOENT ? -1 : -2;
    if (!S_ISDIR(st.st_mode)) return -2;
    int splits = 0, streams = 0, indexes = -1, layout = 0, seen_layout = 0;
    if (parse_meta_fields(meta, &splits, &streams, &indexes, &layout,
                          &seen_layout) != 0) return -2;
    return (seen_layout && layout == 1) ? 1 : 0;
}

#ifdef TEST_BUILD
/* TEST_BUILD seams (db.env REBUILD_TXN_TEST_COMMIT_SYNC_FAIL /
   REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA; test-only, not production
   settings). commit: ONE-SHOT, the next successful commit rename reports
   its parent-directory sync as failed with this errno. abort: every abort
   while armed fails with this errno once the live data/ is in place (right
   after the staged data/ was renamed back, or at once when it already was);
   0 disarms. */
static _Atomic int g_rebuild_txn_test_commit_sync_fail;
static _Atomic int g_rebuild_txn_test_abort_fail_after_data;

void rebuild_txn_test_commit_sync_fail(int err) {
    atomic_store(&g_rebuild_txn_test_commit_sync_fail, err > 0 ? err : 0);
}

void rebuild_txn_test_abort_fail_after_data(int err) {
    atomic_store(&g_rebuild_txn_test_abort_fail_after_data, err > 0 ? err : 0);
}
#endif

/* A runtime rollback that did not complete leaves an on-disk state only
   startup recovery can resolve (the restored data/ may sit over a rebuild's
   republished indexes or under its new schema.conf geometry); serving it
   would answer silently wrong. Same shape as restore_fail_stop
   (query_maint.c): logging is asynchronous and the daemon's stderr may be
   /dev/null, so write synchronously to the error log file and stderr before
   aborting. Runtime callers only, never startup recovery. */
static void rebuild_txn_fail_stop(const RebuildTxn *txn, const char *op,
                                  const char *why, int rb_err)
    __attribute__((noreturn));
static void rebuild_txn_fail_stop(const RebuildTxn *txn, const char *op,
                                  const char *why, int rb_err) {
    char msg[PATH_MAX * 2 + 1024];
    snprintf(msg, sizeof(msg),
             "REBUILD-TXN %s/%s: %s failed (%s) and the rollback could not be "
             "completed (%s); aborting, startup recovery finishes the rollback",
             txn ? txn->db_root : "?", txn ? txn->object : "?",
             op ? op : "rebuild", why ? why : "unknown error",
             strerror(rb_err ? rb_err : EIO));
    LOG_ERROR(LOG_SUB_SLOTCASK, "%s", msg);
    if (g_log_dir[0]) {
        FILE *lf = open_log_for_level(1);
        if (lf) { fprintf(lf, "%s\n", msg); fclose(lf); }
    }
    fprintf(stderr, "%s\n", msg);
    fflush(stderr);
    abort();
}

/* Fail-stop is reserved for a rollback that did not complete (abort -1).
   A rollback that completed (live tree restored, `.rebuild_txn.active`
   durably renamed to `.done`) and only failed to remove the `.done`
   leftover (abort 1) keeps serving: the object is consistent, the leftover
   holds no data the object depends on, and the next rebuild_txn_begin or
   startup recovery (recover_transaction_layout's has_done branch) removes
   it. Logged as a REBUILD-TXN WARN; returns 1 so a caller can tell. */
int rebuild_txn_abort_or_fail_stop(RebuildTxn *txn, const char *op,
                                   const char *why) {
    errno = 0;
    int rc = rebuild_txn_abort(txn);
    if (rc == 0) return 0;
    if (rc > 0) {
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "REBUILD-TXN %s/%s: %s failed (%s); the rollback completed "
                 "(original data restored) but removing %s failed; the "
                 "next rebuild of this object or the next start removes it. "
                 "While it cannot be removed, every later rebuild/truncate "
                 "of this object fails and the next start refuses to start; "
                 "remove it by hand if the failure persists",
                 txn->db_root, txn->object, op ? op : "rebuild",
                 why ? why : "unknown error", txn->done);
        return 1;
    }
    rebuild_txn_fail_stop(txn, op, why, errno);
}

RebuildTxn *rebuild_txn_begin(const char *db_root, const char *object,
                              int old_splits, int old_streams,
                              int indexes_may_change) {
    if (!valid_old_splits(old_splits) || old_streams <= 0) return NULL;
    RebuildTxn *txn = rebuild_txn_alloc(db_root, object);
    if (!txn) return NULL;
    txn->old_splits = old_splits;
    txn->old_streams = old_streams;
    txn->indexes_may_change = indexes_may_change ? 1 : 0;

    struct stat st;
    /* A missing or non-directory data/ (incl. a symlink) would fail the data
       move below AND its rollback (neither a staged nor a live data/), and
       leave an unrecoverable .rebuild_txn.active: refuse before anything is
       created. */
    int data_rc = lstat(txn->data_dir, &st);
    if (data_rc != 0 || !S_ISDIR(st.st_mode)) {
        int e = data_rc != 0 ? errno : ENOTDIR;
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: cannot begin for %s/%s: data/ missing or not a directory",
                  db_root, object);
        rebuild_txn_free(txn);
        errno = e ? e : ENOTDIR;
        return NULL;
    }
    /* A rebuild would copy from, or roll back to, files whose unsaved pages
       may already have been replaced by the older ones on disk. */
    if (slotcask_sync_failed_under(txn->data_dir)) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: refused for %s/%s: an earlier disk sync failed; "
                  "reboot, then restart", db_root, object);
        rebuild_txn_free(txn);
        errno = EIO;
        return NULL;
    }
    /* A leftover .done is the evidence of an earlier commit or completed
       rollback (the rename from .active). Make that rename durable before
       deleting it, so a power loss can never resurrect .active over a
       tree that later writes have changed. */
    if (lstat(txn->done, &st) == 0 && fsync_parent_dir(txn->done) != 0) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: cannot sync leftover %s before removing it: %s",
                  txn->done, strerror(errno));
        int e = errno;
        rebuild_txn_free(txn);
        errno = e;
        return NULL;
    }
    if (lstat(txn->active, &st) == 0) {
        rebuild_txn_free(txn);
        errno = EEXIST;    /* a published transaction is in the way */
        return NULL;
    }
    if (errno != ENOENT ||
        remove_non_authoritative_dir(txn->preparing) != 0 ||
        remove_non_authoritative_dir(txn->done) != 0 ||
        mkdir(txn->preparing, 0755) != 0) {
        int e = errno;
        rebuild_txn_free(txn);
        errno = e;
        return NULL;
    }
    char rollback[PATH_MAX], rollback_tmp[PATH_MAX];
    if (path_join2(rollback, sizeof(rollback), txn->preparing,
                   "fields.conf.rollback") != 0 ||
        path_join2(rollback_tmp, sizeof(rollback_tmp), txn->preparing,
                   "fields.conf.rollback.tmp") != 0 ||
        copy_regular_file_atomic(txn->fields_path, rollback, rollback_tmp) != 0) {
        int e = errno;
        (void)remove_non_authoritative_dir(txn->preparing);
        rebuild_txn_free(txn);
        errno = e;
        return NULL;
    }
    /* Backstop for every caller: the rollback restores THIS copy, and a
       rollback whose fields.conf does not load cannot reindex — the daemon
       would fail-stop and every start would restore the same file. Run the
       full uncached parse (the one load_typed_schema runs) on the copy, so
       there is no window between a check of the live file and the copy, and
       a schema cached before the file was changed cannot hide it. Nothing
       is published yet: drop the staging and refuse. Callers check the live
       file earlier for a named reply (fields_conf_preflight_reply). */
    int copy_rc = fields_conf_check_path(rollback);
    if (copy_rc != 0) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: cannot begin for %s/%s: fields.conf does not load (%s)",
                  db_root, object,
                  copy_rc == EBADMSG ? "NUL byte" :
                  copy_rc == EILSEQ ? "a field line does not parse" :
                  copy_rc == EPROTO ? "packed layout bind failed" : strerror(copy_rc));
        (void)remove_non_authoritative_dir(txn->preparing);
        rebuild_txn_free(txn);
        errno = copy_rc;
        return NULL;
    }
    if (write_meta(txn, txn->preparing) != 0 ||
        rename(txn->preparing, txn->active) != 0) {
        int e = errno;
        (void)remove_non_authoritative_dir(txn->preparing);
        rebuild_txn_free(txn);
        errno = e;
        return NULL;
    }
    /* `active` must be durable before the data tree is moved, or a power loss
       could persist the data move without the evidence needed to undo it. If
       the sync fails nothing has moved yet: un-publish and fail the begin. */
    if (fsync_parent_dir(txn->active) != 0) {
        int e = errno;
        if (rename(txn->active, txn->preparing) == 0)
            (void)remove_non_authoritative_dir(txn->preparing);
        else
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "rebuild txn: cannot un-publish %s after failed sync: %s",
                      txn->active, strerror(errno));
        rebuild_txn_free(txn);
        errno = e;
        return NULL;
    }
    slotcask_registry_invalidate(db_root, object);
    /* Sync both directories touched by the move (object dir loses `data`,
       the transaction dir gains it) so the staged state is one durable unit. */
    if (rename(txn->data_dir, txn->legacy_data) != 0 ||
        fsync_parent_dir(txn->legacy_data) != 0 ||
        fsync_parent_dir(txn->data_dir) != 0) {
        int stage_err = errno ? errno : EIO;
        LOG_ERROR(LOG_SUB_SLOTCASK, "rebuild txn: cannot stage data for %s/%s: %s",
                  db_root, object, strerror(stage_err));
        /* D18: a failed rollback here may leave data/ staged inside
           .rebuild_txn.active while the object is served; the next registry
           open would materialise an empty tree whose writes the next start
           discards. Returns only when the rollback completed. */
        (void)rebuild_txn_abort_or_fail_stop(txn, "rebuild txn begin",
                                             "cannot stage data");
        rebuild_txn_free(txn);
        errno = stage_err;
        return NULL;
    }
    return txn;
}

const char *rebuild_txn_legacy_root(const RebuildTxn *txn) {
    return txn ? txn->active : NULL;
}

int rebuild_txn_set_indexes_may_change(RebuildTxn *txn) {
    if (!txn) return -1;
    if (txn->indexes_may_change) return 0;
    /* Durable BEFORE the caller starts touching index files, so abort and
       crash recovery know to rebuild them against the restored keyfile. */
    txn->indexes_may_change = 1;
    if (write_meta(txn, txn->active) != 0) {
        txn->indexes_may_change = 0;
        return -1;
    }
    return 0;
}

int rebuild_txn_commit_ex(RebuildTxn *txn, int *durable) {
    if (durable) *durable = 0;
    if (!txn) return -1;
    /* A sync of the new tree failed: roll back and keep the old one. */
    if (slotcask_sync_failed_under(txn->data_dir)) {
        errno = EIO;
        return -1;
    }
    if (rename(txn->active, txn->done) != 0) {
        LOG_ERROR(LOG_SUB_SLOTCASK, "rebuild txn: commit rename failed: %s",
                  strerror(errno));
        return -1;
    }
    /* The rename is the commit point and has happened; returning failure now
       would send callers to rebuild_txn_abort, which cannot run once `active`
       is gone. So a failed directory sync is logged and reported through
       *durable, not propagated (errno is left set for the caller). */
    int sync_rc = fsync_parent_dir(txn->done);
#ifdef TEST_BUILD
    {
        int inj = atomic_exchange(&g_rebuild_txn_test_commit_sync_fail, 0);
        if (sync_rc == 0 && inj > 0) { sync_rc = -1; errno = inj; }
    }
#endif
    if (sync_rc != 0) {
        int e = errno;
        LOG_ERROR(LOG_SUB_SLOTCASK, "rebuild txn: commit rename not proven durable (parent sync failed): %s",
                  strerror(e));
        errno = e;
        return 0;
    }
    if (durable) *durable = 1;
    return 0;
}

int rebuild_txn_commit(RebuildTxn *txn) {
    int durable = 0;
    return rebuild_txn_commit_ex(txn, &durable);
}

int rebuild_txn_abort(RebuildTxn *txn) {
    if (!txn) return -1;
    struct stat active_st, backup_st, live_st, fields_st;
    if (lstat(txn->active, &active_st) != 0 || !S_ISDIR(active_st.st_mode) ||
        lstat(txn->fields_rollback, &fields_st) != 0 ||
        !S_ISREG(fields_st.st_mode)) return -1;

    int has_backup = lstat(txn->legacy_data, &backup_st) == 0;
    if (!has_backup && errno != ENOENT) return -1;
    int has_live = lstat(txn->data_dir, &live_st) == 0;
    if (!has_live && errno != ENOENT) return -1;
    if ((has_backup && !S_ISDIR(backup_st.st_mode)) ||
        (has_live && !S_ISDIR(live_st.st_mode))) return -1;

    slotcask_registry_invalidate(txn->db_root, txn->object);
    if (has_backup) {
        if (has_live) {
            rmrf(txn->data_dir);
            if (verify_absent(txn->data_dir) != 0) return -1;
        }
        if (rename(txn->legacy_data, txn->data_dir) != 0 ||
            fsync_parent_dir(txn->data_dir) != 0) return -1;
    } else if (!has_live) {
        return -1;
    }
#ifdef TEST_BUILD
    {
        /* Fires with the live data/ in place: right after the staged data/
           was renamed back, or (a re-run) when it already was. */
        int inj = atomic_load(&g_rebuild_txn_test_abort_fail_after_data);
        if (inj > 0) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "rebuild txn: test seam failing abort for %s/%s (errno=%d)",
                      txn->db_root, txn->object, inj);
            errno = inj;
            return -1;
        }
    }
#endif

    char fields_tmp[PATH_MAX];
    if (snprintf(fields_tmp, sizeof(fields_tmp), "%s.rollback.tmp.%d",
                 txn->fields_path, (int)getpid()) >= (int)sizeof(fields_tmp) ||
        copy_regular_file_atomic(txn->fields_rollback, txn->fields_path,
                                 fields_tmp) != 0) return -1;
    if (update_schema_conf_splits_streams(txn->db_root, txn->object,
                                          txn->old_splits,
                                          txn->old_streams) != 0) return -1;
    invalidate_schema_caches(txn->db_root, txn->object);
    invalidate_idx_cache(txn->db_root, txn->object);
    slotcask_registry_invalidate(txn->db_root, txn->object);
    if (txn->indexes_may_change) {
        /* Lenient on purpose (D20): an fsync error here must not fail a
           rollback that otherwise worked. Unconfirmed durability is
           reported so the operator can reindex once storage is healthy. */
        int ignored = 0, unconfirmed = 0;
        if (reindex_object_checked_ex(txn->db_root, txn->object, 0,
                                      &ignored, NULL, &unconfirmed,
                                      NULL) != 0) return -1;
        if (unconfirmed)
            LOG_WARN(LOG_SUB_SLOTCASK,
                     "rollback reindex durability unconfirmed for %s/%s; "
                     "run reindex on it once storage is healthy",
                     txn->db_root, txn->object);
    }
    slotcask_registry_invalidate(txn->db_root, txn->object);
    if (rename(txn->active, txn->done) != 0 ||
        fsync_parent_dir(txn->done) != 0) return -1;
    /* The rollback is complete and durable here: the live data/,
       fields.conf, schema.conf geometry and (when flagged) indexes are
       restored, and `.rebuild_txn.done` is the non-authoritative leftover
       that startup recovery and the next rebuild_txn_begin both remove.
       A failure to remove it is reported as 1, distinct from -1 (rollback
       incomplete), so runtime callers need not fail-stop for it. */
    rebuild_txn_cleanup_committed(txn);
    return verify_absent(txn->done) == 0 ? 0 : 1;
}

void rebuild_txn_cleanup_committed(RebuildTxn *txn) {
    if (!txn) return;
    struct stat st;
    if (lstat(txn->done, &st) != 0) return;
    if (!S_ISDIR(st.st_mode)) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "rebuild txn: refusing non-directory done path %s", txn->done);
        return;
    }
    rmrf(txn->done);
    if (verify_absent(txn->done) != 0)
        LOG_ERROR(LOG_SUB_SLOTCASK, "rebuild txn: committed cleanup failed for %s",
                  txn->done);
}

void rebuild_txn_free(RebuildTxn *txn) {
    free(txn);
}

/* ========== Rebuild crash recovery ==========
   On server startup, walk all tenant dirs and remove any leftover
   rebuild artifacts. A partial *.new indicates the rebuild crashed
   before the atomic swap — it must be rerun. */

static int recovery_path_state(const char *path, struct stat *st) {
    if (lstat(path, st) == 0) return 1;
    if (errno == ENOENT) return 0;
    LOG_ERROR(LOG_SUB_SLOTCASK, "RECOVERY: lstat(%s) failed: %s",
              path, strerror(errno));
    return -1;
}

static int recover_unambiguous_legacy_layout(const char *obj_dir) {
    char data_dir[PATH_MAX], legacy_dir[PATH_MAX], legacy_root[PATH_MAX],
         legacy_data[PATH_MAX];
    if (snprintf(data_dir, sizeof(data_dir), "%s/data", obj_dir) >=
            (int)sizeof(data_dir) ||
        snprintf(legacy_dir, sizeof(legacy_dir), "%s/data.legacy", obj_dir) >=
            (int)sizeof(legacy_dir) ||
        snprintf(legacy_root, sizeof(legacy_root),
                 "%s/.rebuild_legacy_root", obj_dir) >=
            (int)sizeof(legacy_root) ||
        snprintf(legacy_data, sizeof(legacy_data), "%s/data", legacy_root) >=
            (int)sizeof(legacy_data)) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "RECOVERY: object path too long under %s", obj_dir);
        return -1;
    }

    struct stat data_st, legacy_st, legacy_root_st, legacy_data_st;
    int has_data = recovery_path_state(data_dir, &data_st);
    int has_legacy = recovery_path_state(legacy_dir, &legacy_st);
    int has_legacy_root = recovery_path_state(legacy_root, &legacy_root_st);
    int has_legacy_data = recovery_path_state(legacy_data, &legacy_data_st);
    if (has_data < 0 || has_legacy < 0 || has_legacy_root < 0 ||
        has_legacy_data < 0) return -1;

    if ((has_data && (has_legacy || has_legacy_data)) ||
        (has_legacy && has_legacy_data)) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "RECOVERY: ambiguous rebuild layout under %s; preserving all copies",
                  obj_dir);
        return -1;
    }
    if ((has_data && !S_ISDIR(data_st.st_mode)) ||
        (has_legacy && !S_ISDIR(legacy_st.st_mode)) ||
        (has_legacy_root && !S_ISDIR(legacy_root_st.st_mode)) ||
        (has_legacy_data && !S_ISDIR(legacy_data_st.st_mode))) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "RECOVERY: rebuild artifact under %s is not a directory",
                  obj_dir);
        return -1;
    }

    if (has_legacy && !has_data) {
        if (rename(legacy_dir, data_dir) != 0) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: failed to restore %s from %s: %s",
                      data_dir, legacy_dir, strerror(errno));
            return -1;
        }
        if (has_legacy_root && rmdir(legacy_root) != 0 && errno != ENOENT) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: unexpected contents in legacy root %s",
                      legacy_root);
            return -1;
        }
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "RECOVERY restored %s from data.legacy", data_dir);
        return 0;
    }

    if (!has_legacy && !has_data && has_legacy_data) {
        if (!has_legacy_root) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: refusing malformed legacy rebuild root %s",
                      legacy_root);
            return -1;
        }
        if (rename(legacy_data, data_dir) != 0) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: failed to restore %s from %s: %s",
                      data_dir, legacy_data, strerror(errno));
            return -1;
        }
        rmrf(legacy_root);
        struct stat verify_st;
        if (lstat(legacy_root, &verify_st) == 0 || errno != ENOENT) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: failed to remove consumed legacy root %s",
                      legacy_root);
            return -1;
        }
        LOG_WARN(LOG_SUB_SLOTCASK,
                 "RECOVERY restored %s from .rebuild_legacy_root", data_dir);
        return 0;
    }

    if (has_legacy_root && !has_legacy_data) {
        if (!has_data) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: empty legacy root but no live data under %s",
                      obj_dir);
            return -1;
        }
        if (rmdir(legacy_root) != 0) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: legacy root %s is not an empty shell: %s",
                      legacy_root, strerror(errno));
            return -1;
        }
    }
    return 0;
}

static int recover_transaction_layout(const char *obj_dir) {
    const char *slash = strrchr(obj_dir, '/');
    if (!slash || slash == obj_dir || !slash[1]) return -1;
    char eff_root[PATH_MAX];
    size_t root_len = (size_t)(slash - obj_dir);
    if (root_len >= sizeof(eff_root)) return -1;
    memcpy(eff_root, obj_dir, root_len);
    eff_root[root_len] = '\0';
    RebuildTxn *txn = rebuild_txn_alloc(eff_root, slash + 1);
    if (!txn) return -1;

    struct stat prep_st, active_st, done_st;
    int has_prep = recovery_path_state(txn->preparing, &prep_st);
    int has_active = recovery_path_state(txn->active, &active_st);
    int has_done = recovery_path_state(txn->done, &done_st);
    if (has_prep < 0 || has_active < 0 || has_done < 0) {
        rebuild_txn_free(txn);
        return -1;
    }
    int states = has_prep + has_active + has_done;
    if (states > 1) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "RECOVERY: multiple rebuild transaction states under %s; preserving all",
                  obj_dir);
        rebuild_txn_free(txn);
        return -1;
    }
    if ((has_prep && !S_ISDIR(prep_st.st_mode)) ||
        (has_active && !S_ISDIR(active_st.st_mode)) ||
        (has_done && !S_ISDIR(done_st.st_mode))) {
        LOG_ERROR(LOG_SUB_SLOTCASK,
                  "RECOVERY: transaction state under %s is not a directory",
                  obj_dir);
        rebuild_txn_free(txn);
        return -1;
    }

    int rc = 0;
    if (has_prep) {
        rc = remove_non_authoritative_dir(txn->preparing);
    } else if (has_done) {
        rebuild_txn_cleanup_committed(txn);
        rc = verify_absent(txn->done);
    } else if (has_active) {
        if (parse_meta(txn) != 0) {
            LOG_ERROR(LOG_SUB_SLOTCASK,
                      "RECOVERY: invalid active rebuild metadata under %s; preserving it",
                      obj_dir);
            rc = -1;
        } else {
            rc = rebuild_txn_abort(txn);
            if (rc > 0) {
                /* Rollback completed; only the .done leftover remains. Same
                   outcome as the has_done branch failing its cleanup. */
                LOG_ERROR(LOG_SUB_SLOTCASK,
                          "RECOVERY: rollback completed under %s but %s could not be removed",
                          obj_dir, txn->done);
                rc = -1;
            } else if (rc != 0) {
                LOG_ERROR(LOG_SUB_SLOTCASK,
                          "RECOVERY: rollback failed under %s; preserving active state "
                          "(if fields.conf of this object does not load, repair the "
                          "copy %s/fields.conf.rollback — recovery restores that copy "
                          "over fields.conf — then start again)",
                          obj_dir, txn->active);
            }
        }
    }
    rebuild_txn_free(txn);
    return rc;
}

static int recover_one_object(const char *obj_dir) {
    if (recover_transaction_layout(obj_dir) != 0) return -1;
    if (recover_unambiguous_legacy_layout(obj_dir) != 0) return -1;

    char path[PATH_MAX];
    const char *artifacts[] = {
        "data.new",
        "data.old",
        "indexes.new",
        "indexes.old",
        "fields.conf.new",
        "fields.conf.old",
        "schema.conf.new",
        "schema.conf.old",
        NULL
    };
    for (int i = 0; artifacts[i]; i++) {
        snprintf(path, sizeof(path), "%s/%s", obj_dir, artifacts[i]);
        struct stat st;
        if (stat(path, &st) == 0) {
            rmrf(path);
            LOG_WARN(LOG_SUB_SLOTCASK, "RECOVERY cleaned up %s", path);
        }
    }
    return 0;
}

int rebuild_recovery(const char *db_root) {
    /* Walk every tenant dir, then every object inside. */
    pthread_mutex_lock(&g_dirs_lock);
    char dirs_copy[DIRS_BUCKETS][256];
    int dirs_used_copy[DIRS_BUCKETS];
    int total = g_dirs_count;
    memcpy(dirs_copy, g_dirs, sizeof(dirs_copy));
    memcpy(dirs_used_copy, g_dirs_used, sizeof(dirs_used_copy));
    pthread_mutex_unlock(&g_dirs_lock);

    (void)total;
    int errors = 0;
    for (int b = 0; b < DIRS_BUCKETS; b++) {
        if (!dirs_used_copy[b]) continue;

        char eff_root[PATH_MAX];
        build_effective_root(eff_root, sizeof(eff_root), dirs_copy[b]);

        DIR *d = opendir_shed(eff_root);
        if (!d) continue;
        struct dirent *e;
        while ((e = readdir(d))) {
            if (e->d_name[0] == '.') continue;
            char obj_dir[PATH_MAX];
            snprintf(obj_dir, sizeof(obj_dir), "%s/%s", eff_root, e->d_name);
            struct stat st;
            if (stat(obj_dir, &st) != 0 || !S_ISDIR(st.st_mode)) continue;
            if (recover_one_object(obj_dir) != 0) errors++;
        }
        closedir(d);
    }
    return errors == 0 ? 0 : -1;
}
