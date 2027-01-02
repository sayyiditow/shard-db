#include "schema_wire.h"
#include "types.h"
#include "btheal.h"
#include "nql.h"
#include <limits.h>
#ifndef EMBED_NO_TLS
#include "tls.h"
#else
/* OpenSSL-free forward declarations for embedded/npm builds (tls_stub.c
 * provides the no-op definitions; the TLS code paths are never entered
 * because g_tls_enable defaults to 0). */
struct ssl_ctx_st; typedef struct ssl_ctx_st SSL_CTX;
struct ssl_st;     typedef struct ssl_st     SSL;
extern SSL_CTX *g_tls_server_ctx;
extern SSL_CTX *g_tls_client_ctx;
int   tls_server_init(const char *cert_path, const char *key_path);
int   tls_client_init(const char *ca_path, int skip_verify);
void  tls_shutdown(void);
SSL  *tls_accept(int fd);
SSL  *tls_connect(int fd, const char *server_name);
FILE *tls_fopen(SSL *ssl);
void  tls_close(SSL *ssl, int fd);
#endif
#include "connio.h"
#include "slotcask.h"
#include "bitmap.h"
#include "query_internal.h"

/* Forward decls for monitoring counters (defined lower in this file). */
extern _Atomic int active_threads;
extern _Atomic int in_flight_writes;

/* Set to 1 by cmd_server when the startup marker recovery sweep runs
   (unclean shutdown detected); see shard_db_internal.h. */
int g_marker_recovery_ran = 0;

/* Commands that mutate data (insert/delete/update/bulk/put-file/sequence).
   Take per-object rdlock during dispatch so rebuild (wrlock) blocks them briefly. */
static int mode_is_write(const char *m) {
    if (!m) return 0;
    return strcasecmp(m, "insert") == 0 || strcasecmp(m, "update") == 0 ||
           strcasecmp(m, "delete") == 0 || strcasecmp(m, "bulk-insert") == 0 ||
           strcasecmp(m, "bulk-insert-delimited") == 0 || strcasecmp(m, "bulk-delete") == 0 ||
           strcasecmp(m, "bulk-update") == 0 || strcasecmp(m, "bulk-update-delimited") == 0 ||
           strcasecmp(m, "put-file") == 0 ||
           strcasecmp(m, "delete-file") == 0 ||
           strcasecmp(m, "sequence") == 0;
}
/* Schema/rebuild commands — take exclusive wrlock. add-index/remove-index
   belong here, not in mode_is_write: both unlink() and rebuild index files
   in place (bt_stream_build_open in btree.c does
   btree_cache_invalidate(path); unlink(path); then rebuilds via raw,
   non-locked page writes). The btree cache keys entries by path string
   with no inode check, so a concurrent per-record insert's on-the-fly
   index update (btree_idx_insert, same shared rdlock class as insert)
   can land on the same path mid-rebuild and either get silently
   discarded or corrupt the pages bt_stream_build_add is writing.
   Exclusive wrlock here serialises against that, same as
   vacuum/truncate/reindex already do for the identical unlink+rebuild
   pattern. backup takes the exclusive object lock so the copy cannot
   observe a write, resplit, repair marker or sequence update in flight. */
static int mode_is_schema(const char *m) {
    if (!m) return 0;
    return strcasecmp(m, "rename-field") == 0 || strcasecmp(m, "remove-field") == 0 ||
           strcasecmp(m, "add-field") == 0 || strcasecmp(m, "edit-field") == 0 ||
           strcasecmp(m, "vacuum") == 0 ||
           strcasecmp(m, "truncate") == 0 ||
           strcasecmp(m, "add-index") == 0 || strcasecmp(m, "remove-index") == 0 ||
           strcasecmp(m, "backup") == 0 ||
            0;
}

/* ========== Auth: IP allowlist + token set ========== */

static uint32_t str_hash(const char *s) {
    uint32_t h = 5381;
    while (*s) h = h * 33 + (unsigned char)*s++;
    return h;
}

/* --- IP allowlist: hash set, loaded from $DB_ROOT/allowed_ips.conf --- */
/* IP_SET_BUCKETS, g_ip_set*, g_ip_lock moved to ShardDb struct */

/* Open-addressed tables below use used[]: 0 = never used (ends a probe),
   1 = live, 2 = tombstone (removed; probes continue past it). A removed slot
   must never end a probe chain or every colliding entry inserted after it
   becomes unreachable (AUD-AUTH-2). Lookups are lock-free, so a slot is
   marked 2 (readers skip it) before its bytes are cleared, and a reused slot
   is filled before it is published as 1. */
static int ip_set_add(const char *ip) {
    uint32_t idx = str_hash(ip) % IP_SET_BUCKETS;
    int first_free = -1;
    for (int i = 0; i < IP_SET_BUCKETS; i++) {
        int slot = (idx + i) % IP_SET_BUCKETS;
        int u = __atomic_load_n(&g_ip_set_used[slot], __ATOMIC_ACQUIRE);
        if (u == 0) { if (first_free < 0) first_free = slot; break; }
        if (u == 2) { if (first_free < 0) first_free = slot; continue; }
        if (strcmp(g_ip_set[slot], ip) == 0) return 0;
    }
    if (first_free < 0) return -1;
    strncpy(g_ip_set[first_free], ip, 45);
    g_ip_set[first_free][45] = '\0';
    __atomic_store_n(&g_ip_set_used[first_free], 1, __ATOMIC_RELEASE);
    g_ip_set_count++;
    return 0;
}

static int ip_set_remove(const char *ip) {
    uint32_t idx = str_hash(ip) % IP_SET_BUCKETS;
    for (int i = 0; i < IP_SET_BUCKETS; i++) {
        int slot = (idx + i) % IP_SET_BUCKETS;
        int u = __atomic_load_n(&g_ip_set_used[slot], __ATOMIC_ACQUIRE);
        if (u == 0) return 0;
        if (u == 1 && strcmp(g_ip_set[slot], ip) == 0) {
            __atomic_store_n(&g_ip_set_used[slot], 2, __ATOMIC_RELEASE);
            g_ip_set[slot][0] = '\0';
            g_ip_set_count--;
            return 1;
        }
    }
    return 0;
}

void load_allowed_ips_conf(const char *db_root) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/allowed_ips.conf", db_root);
    FILE *f = fopen_shed(path, "r");
    if (!f) return;
    char line[256];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\n\r")] = '\0';
        char *p = line; while (*p == ' ') p++;
        if (*p && *p != '#' && ip_set_add(p) != 0)
            fprintf(stderr, "load_allowed_ips_conf: IP table full; skipping %s\n", p);
    }
    fclose(f);
}

/* Replace `path` atomically with `len` bytes: write a 0600 temp file in the
   same directory, fsync it, rename over the target, fsync the directory.
   These files hold secrets and trust decisions; a crash must leave either the
   old or the new content, never a truncated file (AUD-AUTH-3). Returns 0 or
   -1 with errno set. */
static int write_conf_atomic(const char *path, const char *buf, size_t len) {
    char tmp[PATH_MAX], dir[PATH_MAX];
    if (snprintf(tmp, sizeof(tmp), "%s.tmp.%d", path, (int)getpid()) >= (int)sizeof(tmp)) {
        errno = ENAMETOOLONG; return -1;
    }
    snprintf(dir, sizeof(dir), "%s", path);
    char *slash = strrchr(dir, '/');
    if (slash) *slash = '\0'; else snprintf(dir, sizeof(dir), ".");
    int fd = open_shed(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    size_t off = 0;
    while (off < len) {
        ssize_t w = write(fd, buf + off, len - off);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) { int e = errno ? errno : EIO; close(fd); unlink(tmp); errno = e; return -1; }
        off += (size_t)w;
    }
    if (shard_fsync(fd) != 0) { int e = errno; close(fd); unlink(tmp); errno = e; return -1; }
    if (close(fd) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }
    if (rename(tmp, path) != 0) { int e = errno; unlink(tmp); errno = e; return -1; }
    return fsync_dir(dir);
}

static int save_allowed_ips_conf(const char *db_root) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/allowed_ips.conf", db_root);
    char *buf = NULL; size_t blen = 0;
    FILE *f = open_memstream(&buf, &blen);
    if (!f) return -1;
    for (int i = 0; i < IP_SET_BUCKETS; i++) {
        if (g_ip_set_used[i] == 1) fprintf(f, "%s\n", g_ip_set[i]);
    }
    if (fclose(f) != 0) { free(buf); return -1; }
    int rc = write_conf_atomic(path, buf ? buf : "", buf ? blen : 0);
    free(buf);
    return rc;
}

int is_ip_trusted(const char *ip) {
    /* Loopback is implicitly trusted by default (shard-db typically sits behind
       a localhost-connecting proxy that does TLS + auth upstream). Strict
       deployments set DISABLE_LOCALHOST_TRUST=1 in db.env to require an
       explicit token even for same-host callers — useful for testing the auth
       path and for production setups that don't front the DB with a proxy. */
    if (!g_disable_localhost_trust &&
        (strcmp(ip, "127.0.0.1") == 0 || strcmp(ip, "::1") == 0)) return 1;
    if (g_ip_set_count == 0) return 0;
    uint32_t idx = str_hash(ip) % IP_SET_BUCKETS;
    for (int i = 0; i < IP_SET_BUCKETS; i++) {
        int slot = (idx + i) % IP_SET_BUCKETS;
        int u = __atomic_load_n(&g_ip_set_used[slot], __ATOMIC_ACQUIRE);
        if (u == 0) return 0;
        if (u == 1 && strcmp(g_ip_set[slot], ip) == 0) return 1;
    }
    return 0;
}

/* --- Token store: hash set, three scope tiers + r/rw/rwx permissions.
   Files:
     $DB_ROOT/tokens.conf                 — global admin tokens
     $DB_ROOT/<dir>/tokens.conf           — tenant-scoped tokens for <dir>
     $DB_ROOT/<dir>/<obj>/tokens.conf     — object-scoped tokens for <dir>/<obj>
   Line format: `token[:perm]` where perm ∈ {r, rw, rwx}. Empty suffix or no
   colon = rwx (admin) — preserves backward compat with pre-perm tokens.conf
   files from before 2026.05.
   The hash is keyed on the token string. Each slot carries its (dir, obj,
   perm) — on lookup we match the request's (dir, obj) against the slot's
   scope after the string compare. Five parallel heap arrays sized at startup
   from g_token_cap. --- */
/* g_token_set*, g_token_count, g_token_lock moved to ShardDb struct */

static void token_store_init(void) {
    if (g_token_set) return;
    g_token_set       = calloc(g_token_cap, sizeof(*g_token_set));
    g_token_scope     = calloc(g_token_cap, sizeof(*g_token_scope));
    g_token_scope_obj = calloc(g_token_cap, sizeof(*g_token_scope_obj));
    g_token_perm      = calloc(g_token_cap, sizeof(*g_token_perm));
    g_token_set_used  = calloc(g_token_cap, sizeof(*g_token_set_used));
    if (!g_token_set || !g_token_scope || !g_token_scope_obj ||
        !g_token_perm || !g_token_set_used) {
        fprintf(stderr, "token_store_init: out of memory (TOKEN_CAP=%d)\n", g_token_cap);
        exit(1);
    }
}

/* TOKEN_ADD_LOAD: a token already present has its scope and perm replaced
   together (last-loaded wins: a token duplicated across hand-edited scope
   files can never mix the first scope with a later perm); also used for fresh
   inserts. Only startup loading and fresh inserts use it, so no reader sees the
   scope strings change. TOKEN_ADD_PERM_ONLY: an existing token keeps its scope
   strings and only the perm byte changes, through one atomic store, so lock-free
   readers see the old or the new perm and never a torn scope; used by the
   same-scope add-token overwrite after the new perm has been persisted. */
typedef enum { TOKEN_ADD_LOAD = 0, TOKEN_ADD_PERM_ONLY = 1 } TokenAddMode;

/* Returns 0 on success (added or an existing token's scope/perm replaced),
   -1 when the table has no free slot (the caller reports it). */
static int token_set_add_full(const char *token,
                              const char *dir_scope,
                              const char *obj_scope,
                              uint8_t perm,
                              TokenAddMode mode) {
    uint32_t idx = str_hash(token) % g_token_cap;
    const char *ds = dir_scope ? dir_scope : "";
    const char *os = obj_scope ? obj_scope : "";
    int first_free = -1;
    for (int i = 0; i < g_token_cap; i++) {
        int slot = (idx + i) % g_token_cap;
        int u = __atomic_load_n(&g_token_set_used[slot], __ATOMIC_ACQUIRE);
        if (u == 0) { if (first_free < 0) first_free = slot; break; }
        if (u == 2) { if (first_free < 0) first_free = slot; continue; }
        if (strcmp(g_token_set[slot], token) == 0) {
            /* Token already present (see TokenAddMode). */
            if (mode == TOKEN_ADD_LOAD) {
                strncpy(g_token_scope[slot], ds, 255);        g_token_scope[slot][255] = '\0';
                strncpy(g_token_scope_obj[slot], os, 255);    g_token_scope_obj[slot][255] = '\0';
            }
            __atomic_store_n(&g_token_perm[slot], perm, __ATOMIC_RELEASE);
            return 0;
        }
    }
    if (first_free < 0) return -1;
    int slot = first_free;
    strncpy(g_token_set[slot], token, 255);       g_token_set[slot][255] = '\0';
    strncpy(g_token_scope[slot], ds, 255);        g_token_scope[slot][255] = '\0';
    strncpy(g_token_scope_obj[slot], os, 255);    g_token_scope_obj[slot][255] = '\0';
    __atomic_store_n(&g_token_perm[slot], perm, __ATOMIC_RELEASE);
    __atomic_store_n(&g_token_set_used[slot], 1, __ATOMIC_RELEASE);
    g_token_count++;
    return 0;
}

static int token_set_remove(const char *token) {
    uint32_t idx = str_hash(token) % g_token_cap;
    for (int i = 0; i < g_token_cap; i++) {
        int slot = (idx + i) % g_token_cap;
        int u = __atomic_load_n(&g_token_set_used[slot], __ATOMIC_ACQUIRE);
        if (u == 0) return 0;
        if (u == 1 && strcmp(g_token_set[slot], token) == 0) {
            /* Tombstone first (lock-free readers skip it), then clear. */
            __atomic_store_n(&g_token_set_used[slot], 2, __ATOMIC_RELEASE);
            g_token_set[slot][0] = '\0';
            g_token_scope[slot][0] = '\0';
            g_token_scope_obj[slot][0] = '\0';
            __atomic_store_n(&g_token_perm[slot], 0, __ATOMIC_RELEASE);
            g_token_count--;
            return 1;
        }
    }
    return 0;
}

/* Parse a line of the form "<token>[:r|rw|rwx]" into (token_out, perm_out).
   No suffix (or :rwx) => PERM_RWX. Unknown suffix => returns 0 (reject). */
static int parse_token_line(const char *line, char *token_out, size_t tok_sz,
                            uint8_t *perm_out) {
    const char *colon = strchr(line, ':');
    if (!colon) {
        size_t len = strlen(line);
        if (len >= tok_sz) return 0;
        memcpy(token_out, line, len); token_out[len] = '\0';
        *perm_out = PERM_RWX;
        return 1;
    }
    size_t tok_len = colon - line;
    if (tok_len == 0 || tok_len >= tok_sz) return 0;
    memcpy(token_out, line, tok_len); token_out[tok_len] = '\0';
    const char *p = colon + 1;
    if (p[0] == '\0' || strcmp(p, "rwx") == 0) { *perm_out = PERM_RWX; return 1; }
    if (strcmp(p, "r") == 0)  { *perm_out = PERM_R;  return 1; }
    if (strcmp(p, "rw") == 0) { *perm_out = PERM_RW; return 1; }
    return 0;  /* bad perm suffix */
}

/* An add-token value must survive a tokens.conf round trip
   (docs/plans/2026-12-15-audit-slice7-fixes.md D3): parse_token_line splits
   at ':' and the loader skips '#' lines and strips leading whitespace; the
   loader's token buffer holds 255 bytes. Applies to add-token only; the
   loader itself is unchanged so existing files keep loading. */
static int valid_token_value(const char *t) {
    size_t n = strlen(t);
    if (n == 0 || n > 255) return 0;
    if (t[0] == '#' || t[0] == ' ' || t[0] == '\t') return 0;
    if (t[n - 1] == ' ' || t[n - 1] == '\t') return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)t[i];
        if (c == ':' || c < 0x20 || c == 0x7F) return 0;
    }
    return 1;
}

static int token_compare(const char *a, const char *b) {
    size_t la = strlen(a), lb = strlen(b);
    volatile int diff = la ^ lb;
    size_t n = la < lb ? la : lb;
    for (size_t i = 0; i < n; i++) diff |= a[i] ^ b[i];
    return diff == 0;
}

/* Look up a token. Returns slot index on match, -1 on miss. */
static int token_find_slot(const char *token) {
    if (!token || !token[0] || !g_token_set) return -1;
    uint32_t idx = str_hash(token) % g_token_cap;
    for (int i = 0; i < g_token_cap; i++) {
        int slot = (idx + i) % g_token_cap;
        uint32_t used = __atomic_load_n(&g_token_set_used[slot], __ATOMIC_ACQUIRE);
        if (!used) return -1;
        if (used == 1 && token_compare(g_token_set[slot], token)) return slot;
    }
    return -1;
}

/* Legacy wrapper: "is this a global admin token?" Used by the auth-management
   early gate (add-token / remove-token / list-tokens / add-ip / etc.) which
   is strictly server-admin regardless of the token being managed. */
int is_token_valid(const char *token) {
    int slot = token_find_slot(token);
    if (slot < 0) return 0;
    return g_token_scope[slot][0] == '\0' &&
           g_token_scope_obj[slot][0] == '\0' &&
           __atomic_load_n(&g_token_perm[slot], __ATOMIC_ACQUIRE) == PERM_RWX;
}

/* Admin level a mode requires.
     ADMIN_NONE   — data operation; permission check is read-vs-write only.
     ADMIN_OBJECT — narrow admin on one object (add-field, vacuum, add-index).
     ADMIN_TENANT — admin that targets a whole dir (create-object).
     ADMIN_SERVER — admin that touches server state (stats, auth management). */
typedef enum {
    ADMIN_NONE   = 0,
    ADMIN_OBJECT = 1,
    ADMIN_TENANT = 2,
    ADMIN_SERVER = 3
} AdminLevel;

static AdminLevel mode_admin_level(const char *mode) {
    if (!mode) return ADMIN_NONE;
    static const char *srv[] = {
        "stats", "stats-prom", "db-dirs", "vacuum-check", "shard-stats",
        "add-token", "remove-token", "list-tokens",
        "add-ip", "remove-ip", "list-ips",
        "add-dir", "remove-dir",
        "reindex",
        NULL
    };
    for (int i = 0; srv[i]; i++)
        if (strcmp(mode, srv[i]) == 0) return ADMIN_SERVER;
    if (strcmp(mode, "create-object") == 0) return ADMIN_TENANT;
    static const char *obj[] = {
        "truncate", "vacuum", "backup", "restore",
        "add-field", "edit-field", "remove-field", "rename-field",
        "add-index", "remove-index",
        "drop-object",
        NULL
    };
    for (int i = 0; obj[i]; i++)
        if (strcmp(mode, obj[i]) == 0) return ADMIN_OBJECT;
    return ADMIN_NONE;
}

/* Data-write modes (not admin). Reads are everything else that isn't admin. */
static int mode_is_data_write(const char *mode) {
    if (!mode) return 0;
    static const char *w[] = {
        "insert", "update", "delete",
        "bulk-insert", "bulk-insert-delimited", "bulk-delete", "bulk-update", "bulk-update-delimited",
        "put-file", "delete-file", "sequence",
        NULL
    };
    for (int i = 0; w[i]; i++)
        if (strcmp(mode, w[i]) == 0) return 1;
    return 0;
}

/* Full authorization check.
   Returns 1 if this token is allowed to run `mode` against (req_dir, req_obj).
   Returns 0 otherwise — caller emits {"error":"auth failed"}.
   Admin-management modes (add-token etc.) bypass this and go through the
   early gate using is_token_valid(). */
int is_authorized(const char *token, const char *req_dir, const char *req_obj,
                  const char *mode) {
    int slot = token_find_slot(token);
    if (slot < 0) return 0;

    const char *tok_dir = g_token_scope[slot];
    const char *tok_obj = g_token_scope_obj[slot];
    uint8_t perm = __atomic_load_n(&g_token_perm[slot], __ATOMIC_ACQUIRE);

    int scope_is_global = (tok_dir[0] == '\0');
    int scope_is_tenant = (!scope_is_global && tok_obj[0] == '\0');
    int scope_is_object = (!scope_is_global && tok_obj[0] != '\0');

    /* Scope match against the request's (dir, object). */
    if (scope_is_tenant) {
        if (!req_dir || strcmp(req_dir, tok_dir) != 0) return 0;
    } else if (scope_is_object) {
        if (!req_dir || !req_obj) return 0;
        if (strcmp(req_dir, tok_dir) != 0) return 0;
        if (strcmp(req_obj, tok_obj) != 0) return 0;
    }
    /* Global scope: matches any (dir, object). */

    /* Permission check against the mode. */
    AdminLevel req = mode_admin_level(mode);
    switch (req) {
    case ADMIN_NONE:
        if (mode_is_data_write(mode)) return perm >= PERM_RW;
        return perm >= PERM_R;
    case ADMIN_OBJECT:
        /* Any rwx token whose scope covers this object can run it. */
        return perm == PERM_RWX;
    case ADMIN_TENANT:
        /* rwx at tenant or global scope; object-scoped rwx is too narrow. */
        return perm == PERM_RWX && !scope_is_object;
    case ADMIN_SERVER:
        /* rwx at global scope only. */
        return perm == PERM_RWX && scope_is_global;
    }
    return 0;
}

/* Read one tokens.conf file into the token store with the given scope. */
static void load_one_tokens_file(const char *path, const char *dir_scope,
                                 const char *obj_scope) {
    FILE *f = fopen_shed(path, "r");
    if (!f) return;
    char line[512];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\n\r")] = '\0';
        char *p = line; while (*p == ' ' || *p == '\t') p++;
        if (!*p || *p == '#') continue;
        char tokbuf[256]; uint8_t perm;
        if (parse_token_line(p, tokbuf, sizeof(tokbuf), &perm)) {
            if (token_set_add_full(tokbuf, dir_scope, obj_scope, perm, TOKEN_ADD_LOAD) != 0)
                fprintf(stderr, "load_tokens_conf: token store full (TOKEN_CAP); skipping a token in %s\n", path);
        } else {
            fprintf(stderr, "load_tokens_conf: skipping malformed line '%s' in %s\n", p, path);
        }
    }
    fclose(f);
}

void load_tokens_conf(const char *db_root) {
    token_store_init();

    /* Global tokens. */
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/tokens.conf", db_root);
    load_one_tokens_file(path, NULL, NULL);

    /* Per-tenant tokens. */
    char dirs_path[PATH_MAX];
    snprintf(dirs_path, sizeof(dirs_path), "%s/dirs.conf", db_root);
    FILE *df = fopen_shed(dirs_path, "r");
    if (df) {
        char dirline[256];
        while (fgets(dirline, sizeof(dirline), df)) {
            dirline[strcspn(dirline, "\n\r")] = '\0';
            char *dp = dirline; while (*dp == ' ') dp++;
            if (!*dp || *dp == '#') continue;
            char tpath[PATH_MAX];
            snprintf(tpath, sizeof(tpath), "%s/%s/tokens.conf", db_root, dp);
            load_one_tokens_file(tpath, dp, NULL);
        }
        fclose(df);
    }

    /* Per-object tokens: schema.conf lists `dir:object:splits:...`. */
    char schema_path[PATH_MAX];
    snprintf(schema_path, sizeof(schema_path), "%s/schema.conf", db_root);
    FILE *sf = fopen_shed(schema_path, "r");
    if (sf) {
        char sline[512];
        while (fgets(sline, sizeof(sline), sf)) {
            sline[strcspn(sline, "\n\r")] = '\0';
            char *p = sline; while (*p == ' ') p++;
            if (!*p || *p == '#') continue;
            char *c1 = strchr(p, ':'); if (!c1) continue;
            char *c2 = strchr(c1 + 1, ':'); if (!c2) continue;
            size_t dlen = c1 - p;
            size_t olen = c2 - c1 - 1;
            char sdir[256], sobj[256];
            if (dlen == 0 || dlen >= sizeof(sdir)) continue;
            if (olen == 0 || olen >= sizeof(sobj)) continue;
            memcpy(sdir, p, dlen); sdir[dlen] = '\0';
            memcpy(sobj, c1 + 1, olen); sobj[olen] = '\0';
            char tpath[PATH_MAX];
            snprintf(tpath, sizeof(tpath), "%s/%s/%s/tokens.conf", db_root, sdir, sobj);
            load_one_tokens_file(tpath, sdir, sobj);
        }
        fclose(sf);
    }
}

/* Emit one token line to `f`: plain token for rwx (backward-compat), or
   `token:r` / `token:rw` for narrower perms. */
static void save_token_line(FILE *f, int slot, uint8_t perm) {
    if (perm == PERM_RWX) {
        fprintf(f, "%s\n", g_token_set[slot]);
    } else {
        const char *p = (perm == PERM_R) ? "r" : "rw";
        fprintf(f, "%s:%s\n", g_token_set[slot], p);
    }
}

/* A hypothetical perm for one slot, applied while serialising, so a same-scope
   overwrite is persisted before it is published in memory. */
typedef struct { int slot; uint8_t perm; } TokenOverride;

/* Rewrite the tokens.conf file for a specific scope (global, tenant, or
   object). Writes only tokens whose (dir, obj) matches the requested scope.
   `ov` (may be NULL) substitutes one slot's perm in the written file. */
static int save_tokens_conf_full(const char *db_root,
                                  const char *dir_scope,
                                  const char *obj_scope,
                                  const TokenOverride *ov) {
    char path[PATH_MAX];
    if (!dir_scope || !dir_scope[0])
        snprintf(path, sizeof(path), "%s/tokens.conf", db_root);
    else if (!obj_scope || !obj_scope[0])
        snprintf(path, sizeof(path), "%s/%s/tokens.conf", db_root, dir_scope);
    else
        snprintf(path, sizeof(path), "%s/%s/%s/tokens.conf",
                 db_root, dir_scope, obj_scope);
    char *buf = NULL; size_t blen = 0;
    FILE *f = open_memstream(&buf, &blen);
    if (!f) return -1;
    const char *wd = dir_scope ? dir_scope : "";
    const char *wo = obj_scope ? obj_scope : "";
    for (int i = 0; i < g_token_cap; i++) {
        if (g_token_set_used[i] != 1) continue;
        if (strcmp(g_token_scope[i], wd) != 0) continue;
        if (strcmp(g_token_scope_obj[i], wo) != 0) continue;
        uint8_t perm = (ov && ov->slot == i)
            ? ov->perm : __atomic_load_n(&g_token_perm[i], __ATOMIC_ACQUIRE);
        save_token_line(f, i, perm);
    }
    if (fclose(f) != 0) { free(buf); return -1; }
    int rc = write_conf_atomic(path, buf ? buf : "", buf ? blen : 0);
    free(buf);
    return rc;
}

/* After a successful restore with restore_tokens:true: add the backup's object tokens (if the backup
   carries a tokens.conf) to the running token store and rewrite the object's
   live tokens.conf from the store, like add-token. A token string that is
   already present (in any scope) is left exactly as it is, nothing is ever
   removed, and the scope is always (dir, object), so a restored file can
   never grant access beyond the restored object or change an existing token. */
static void restore_merge_object_tokens(const char *raw_db_root, const char *dir,
                                        const char *object, const char *from) {
    if (!dir || !object || !from || !from[0]) return;
    if (!is_valid_dir(dir) || !is_valid_object(object)) return;
    if (strchr(from, '/') || strstr(from, "..")) return;
    char path[PATH_MAX];
    int n = snprintf(path, sizeof(path), "%s/%s/%s/backup/%s/tokens.conf",
                     raw_db_root, dir, object, from);
    if (n < 0 || (size_t)n >= sizeof(path)) return;
    int fd = open_shed(path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK);  /* no symlinks, never block on a FIFO */
    if (fd < 0) return;
    struct stat tst;
    if (fstat(fd, &tst) != 0 || !S_ISREG(tst.st_mode)) { close(fd); return; }
    FILE *f = fdopen(fd, "r");
    if (!f) { close(fd); return; }
    token_store_init();
    int added = 0, skipped_present = 0, skipped_full = 0;
    pthread_mutex_lock(&g_token_lock);
    char line[512];
    while (fgets(line, sizeof(line), f)) {
        line[strcspn(line, "\n\r")] = '\0';
        char *p = line; while (*p == ' ' || *p == '\t') p++;
        if (!*p || *p == '#') continue;
        char tokbuf[256]; uint8_t perm;
        if (!parse_token_line(p, tokbuf, sizeof(tokbuf), &perm)) continue;
        if (token_find_slot(tokbuf) >= 0) { skipped_present++; continue; }
        if (g_token_count >= g_token_cap) { skipped_full++; continue; }
        if (token_set_add_full(tokbuf, dir, object, perm, TOKEN_ADD_LOAD) != 0) { skipped_full++; continue; }
        added++;
    }
    fclose(f);
    if (added > 0 &&
        save_tokens_conf_full(raw_db_root, dir, object, NULL) != 0)   /* no rewrite when nothing was added */
        LOG_ERROR(LOG_SUB_AUTH, "restore-tokens: could not persist %s/%s tokens.conf: %s",
                  dir, object, strerror(errno));
    pthread_mutex_unlock(&g_token_lock);
    LOG_AUDIT(LOG_SUB_AUTH, "AUTH restore-tokens scope=%s/%s from=%s added=%d present=%d full=%d",
              dir, object, from, added, skipped_present, skipped_full);
}

/* ========== Auto-key dispatch helpers ==========
 *
 * Normalise the wire-form key into the on-disk binary form per the
 * object's auto_key mode. AK_NONE → verbatim copy. AK_UUID → 36-char
 * dashed parsed to 16 bytes. AK_SEQ → decimal parsed to 8-byte int64
 * BE. On parse error emits {"error":...} to OUT and returns -1.
 * Caller frees *out_buf.
 *
 * The auto-gen helper is the omit-key path for insert: it generates a
 * fresh binary key (UUIDv4 via fill_random for AK_UUID; next value
 * from the named sequence for AK_SEQ). Returns -1 on error (e.g. seq
 * filesystem failure).
 */

static int auto_key_normalize(const Schema *sc, const char *key,
                              char **out_buf, size_t *out_len) {
    if (sc->auto_key == AK_UUID && (!key || !key[0])) {
        OUT("{\"error\":\"Missing key for auto_key=uuid object\"}\n");
        return -1;
    }
    if (sc->auto_key == AK_SEQ && (!key || !key[0])) {
        OUT("{\"error\":\"Missing key for auto_key=seq object\"}\n");
        return -1;
    }
    if (sc->auto_key == AK_NONE && !key) {
        OUT("{\"error\":\"Missing key\"}\n");
        return -1;
    }
    errno = 0;
    if (auto_key_normalize_pure(sc, key, out_buf, out_len) != 0) {
        if (errno == ENOMEM) {
            LOG_ERROR(LOG_SUB_SERVER, "auto_key_normalize: allocation failed for auto_key kind %d",
                      (int)sc->auto_key);
            OUT("{\"error\":\"oom\"}\n");
            return -1;
        }
        if (sc->auto_key == AK_UUID)
            OUT("{\"error\":\"Invalid key for auto_key=uuid: must be 36-char dashed UUID\"}\n");
        else if (sc->auto_key == AK_SEQ)
            OUT("{\"error\":\"Invalid key for auto_key=seq(...): must be strict decimal int64\"}\n");
        else
            OUT("{\"error\":\"Missing key\"}\n");
        return -1;
    }
    return 0;
}

static int auto_key_generate(const Schema *sc, const char *db_root,
                              const char *object,
                              char **out_buf, size_t *out_len) {
    if (sc->auto_key == AK_UUID) {
        char *buf = malloc(16);
        if (!buf) {
            LOG_ERROR(LOG_SUB_SERVER, "auto_key_generate: malloc(16) failed for object [%s]", object);
            OUT("{\"error\":\"oom\"}\n"); return -1;
        }
        if (gen_uuid4_raw((uint8_t *)buf) != 0) {
            free(buf);
            LOG_ERROR(LOG_SUB_SERVER, "auto_key_generate: gen_uuid4_raw failed (random source unavailable) for object [%s]", object);
            OUT("{\"error\":\"random source unavailable (uuid key generation failed)\"}\n");
            return -1;
        }
        *out_buf = buf; *out_len = 16;
        return 0;
    }
    if (sc->auto_key == AK_SEQ) {
        long long v = seq_next_val(db_root, object, sc->auto_key_seq_name);
        if (v < 0) {
            LOG_ERROR(LOG_SUB_SERVER, "auto_key_generate: seq_next_val failed for object [%s] seq=[%s]", object, sc->auto_key_seq_name);
            OUT("{\"error\":\"sequence_next failed for [%s]\"}\n", sc->auto_key_seq_name);
            return -1;
        }
        char *buf = malloc(8);
        if (!buf) {
            LOG_ERROR(LOG_SUB_SERVER, "auto_key_generate: malloc(8) failed for object [%s]", object);
            OUT("{\"error\":\"oom\"}\n"); return -1;
        }
        int64_t vb = v;
        for (int i = 7; i >= 0; i--) { buf[i] = (char)(vb & 0xFF); vb >>= 8; }
        *out_buf = buf; *out_len = 8;
        return 0;
    }
    LOG_ERROR(LOG_SUB_SERVER, "auto_key_generate: called on AK_NONE object [%s] (internal invariant violation)", object);
    OUT("{\"error\":\"auto_key_generate called on AK_NONE object\"}\n");
    return -1;
}

/* ========== NQL DISPATCH ========== */

static int join_remote_exists(const char *db_root, const char *name);
/* ---- btree self-heal gate (before any object lock) ----------------------
   A request on a QUARANTINED object waits here, holding no lock, until the
   heal finishes. The wait is capped by min(request timeout, 30 s) across
   every re-gate of one request; the request's own statement timeout is
   shortened by the time already waited. */
static int g_worker_cfds_n;
typedef struct { int init; uint32_t t0, budget, waited; } BthealGate;
#define BTHEAL_DEGRADED_MSG \
    "object writes paused: index rebuild failed and is retrying; retry later"

/* 0 proceed; 1 timed out (or over the waiter cap); 2 shutting down. */
static int btheal_gate_enter(BthealGate *g, const char *dir,
                             const char *const *objs, int n) {
    if (!g->init) {
        g->t0 = resolve_timeout_ms();
        uint32_t cap_ms = btheal_gate_cap_ms();
        g->budget = g->t0 ? (g->t0 < cap_ms ? g->t0 : cap_ms) : cap_ms;
        g->init = 1;
    }
    uint32_t remaining = g->budget > g->waited ? g->budget - g->waited : 0;
    int pool = g_worker_cfds_n > 0 ? g_worker_cfds_n : g_workers;
    int cap = pool / 2;
    if (cap < 1) cap = 1;
    uint32_t w = 0;
    int rc = btheal_gate_wait(dir, objs, n, remaining, cap, &w);
    g->waited += w;
    if (g->waited > 0 && g->t0 > 0)
        g_request_timeout_ms = g->t0 > g->waited ? g->t0 - g->waited : 1;
    if (rc == 0) return 0;
    return errno == ESHUTDOWN ? 2 : 1;
}

/* Modes the post-lock re-check applies to (the bitmap-escape gate's set). */
static int btheal_write_mode(const char *mode) {
    return (mode_is_schema(mode) || mode_is_write(mode)) &&
           strcasecmp(mode, "put-file") != 0 && strcasecmp(mode, "delete-file") != 0 &&
           strcasecmp(mode, "sequence") != 0 && strcasecmp(mode, "backup") != 0;
}

static void dispatch_nql_query(const char *raw_db_root, const char *line,
                                const char *client_ip) {
    NqlCommand cmd;
    if (nql_parse_command(line, &cmd) < 0) {
        OUT("{\"error\":\"%s\"}\n", cmd.err);
        nql_free_command(&cmd);
        return;
    }

    /* Auth — same precedence as JSON path */
    if (!is_ip_trusted(client_ip)) {
        if (!cmd.auth[0] || !is_authorized(cmd.auth, cmd.dir, cmd.obj, "find")) {
            LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s nql_mode=%d", client_ip, cmd.mode);
            OUT("{\"error\":\"auth failed\"}\n");
            nql_free_command(&cmd);
            return;
        }
        for (int ji = 0; ji < cmd.njoins; ji++) {
            if (!is_authorized(cmd.auth, cmd.dir, cmd.joins[ji].object, "find")) {
                LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s nql_mode=%d remote=%s",
                          client_ip, cmd.mode, cmd.joins[ji].object);
                OUT("{\"error\":\"auth failed\"}\n");
                nql_free_command(&cmd);
                return;
            }
        }
    }

    if (cmd.njoins > 0 && (cmd.mode != NQL_FIND || cmd.explain)) {
        OUT("{\"error\":\"join is only supported with find\"}\n");
        nql_free_command(&cmd);
        return;
    }
    if (!is_valid_dir(cmd.dir)) {
        OUT("{\"error\":\"Unknown dir: %s\"}\n", cmd.dir);
        nql_free_command(&cmd);
        return;
    }
    if (!is_valid_object(cmd.obj)) {
        OUT("{\"error\":\"invalid object name\"}\n");
        nql_free_command(&cmd);
        return;
    }

    /* Build db_root = g_db->db_root / dir */
    char db_root[PATH_MAX];
    snprintf(db_root, sizeof db_root, "%s/%s", raw_db_root, cmd.dir);

    /* objlock_rdlock: every NqlMode (NQL_FIND/NQL_COUNT/NQL_AGGREGATE) reads
       through cmd_count_tree/cmd_find_tree/cmd_aggregate_tree, which reach
       slotcask_registry_get() the same way the JSON find/count/aggregate
       modes do. slotcask_registry_get() hands out a raw SlotcaskDb* with no
       refcounting; a concurrent rebuild/vacuum holding objlock_wrlock can
       free that struct via slotcask_registry_invalidate() at any point. This
       used to be unlocked ("matches dispatch_json_query's mode_is_write/
       mode_is_schema gating" — true at the time, but that gating had the
       same gap, since fixed: see dispatch_json_query's took_rdlock). Taking
       no lock here was a use-after-free, not a documented performance
       trade-off; NQL reads now pay the same (small, shared-lock) cost JSON
       reads do. If NQL ever grows a write mode, that mode's case still needs
       nothing extra here — this now covers all of them uniformly. */
    /* Objlock entries are immortal: never lock a driver that does not exist,
       or a client querying made-up names grows the table without bound.
       Same message as the JSON and text paths. */
    if (!join_remote_exists(db_root, cmd.obj)) {
        OUT("{\"error\":\"Object [%s] not found. Use create-object first.\"}\n", cmd.obj);
        nql_free_command(&cmd);
        return;
    }
    int use_many = (cmd.njoins > 0);
    char lock_names[17][256];
    const char *lock_objs[17];
    int nlock = 0;
    if (use_many) {
        snprintf(lock_names[0], sizeof(lock_names[0]), "%s", cmd.obj);
        lock_objs[nlock++] = lock_names[0];
        for (int ji = 0; ji < cmd.njoins && nlock < 17; ji++) {
            if (!join_remote_exists(db_root, cmd.joins[ji].object)) {
                char jerr[512];
                join_errf(jerr, sizeof(jerr), "join remote object [%s] not found",
                          cmd.joins[ji].object);
                OUT("{\"error\":\"%s\"}\n", jerr);
                nql_free_command(&cmd);
                return;
            }
            snprintf(lock_names[nlock], sizeof(lock_names[nlock]), "%s",
                     cmd.joins[ji].object);
            lock_objs[nlock] = lock_names[nlock];
            nlock++;
        }
    }
    {
        /* Btree self-heal gate: wait (no lock held) while an object is quarantined. */
        BthealGate heal_gate = {0};
        const char *gate_objs[17];
        int gate_n = 0;
        if (use_many) for (int gi = 0; gi < nlock; gi++) gate_objs[gate_n++] = lock_objs[gi];
        else gate_objs[gate_n++] = cmd.obj;
        int grc = btheal_gate_enter(&heal_gate, cmd.dir, gate_objs, gate_n);
        if (grc != 0) {
            if (grc == 2) OUT("{\"error\":\"server shutting down\"}\n");
            else OUT("{\"error\":\"query_timeout\"}\n");
            nql_free_command(&cmd);
            return;
        }
    }
    int lock_rc = use_many ? objlock_rdlock_many(db_root, lock_objs, nlock)
                           : objlock_rdlock(db_root, cmd.obj);
    if (lock_rc != 0) {
        OUT("{\"error\":\"object lock unavailable\"}\n");
        nql_free_command(&cmd);
        return;
    }
    switch (cmd.mode) {
    case NQL_COUNT:
        if (cmd.explain)
            cmd_explain_tree(db_root, cmd.obj, cmd.filter,
                             cmd.order_by[0] ? cmd.order_by : NULL, 0);
        else
            cmd_count_tree(db_root, cmd.obj, cmd.filter);
        break;
    case NQL_FIND:
        if (cmd.explain) {
            cmd_explain_tree(db_root, cmd.obj, cmd.filter,
                             cmd.order_by[0] ? cmd.order_by : NULL, 1);
        } else {
            cmd_find_tree(db_root, cmd.obj, cmd.filter,
                          cmd.offset, cmd.limit,
                          cmd.fields[0]    ? cmd.fields    : NULL,
                          cmd.format[0]    ? cmd.format    : NULL,
                          NULL,            /* delimiter */
                          cmd.order_by[0]  ? cmd.order_by  : NULL,
                          cmd.order_dir[0] ? cmd.order_dir : NULL,
                          0,
                          cmd.cursor[0]    ? cmd.cursor    : NULL,
                          cmd.joins, cmd.njoins);
            /* cmd_find_do() owns + frees joins internally; prevent double-free */
            cmd.joins = NULL;
            cmd.njoins = 0;
        }
        break;
    case NQL_AGGREGATE:
        if (cmd.explain) {
            cmd_explain_tree(db_root, cmd.obj, cmd.filter,
                             cmd.order_by[0] ? cmd.order_by : NULL, 0);
            break;
        }
        cmd_aggregate_tree(db_root, cmd.obj,
                           cmd.filter,
                           cmd.aggs, cmd.naggs,
                           cmd.group_by[0] ? cmd.group_by : NULL,
                           cmd.having,
                           cmd.order_by[0]  ? cmd.order_by  : NULL,
                           cmd.order_dir[0] && strcmp(cmd.order_dir,"desc")==0,
                           cmd.limit,
                           cmd.format[0] ? cmd.format : NULL,
                           NULL,  /* delimiter */
                           0);
        break;
    }
    if (use_many) objlock_rdunlock_many(db_root, lock_objs, nlock);
    else objlock_rdunlock(db_root, cmd.obj);

    nql_free_command(&cmd);
}

/* ========== JSON QUERY DISPATCH ========== */

/* excludedKeys request value -> comma-separated, still JSON-escaped pieces that
   parse_excluded_keys splits then decodes. Plain string form: the text between
   the quotes. Array form: each element's raw (escaped) text with literal commas
   re-escaped as \u002c so an element can never split. A non-string element
   yields a bad escape (an undecodable piece -> `invalid key` downstream). */
static char *excluded_keys_csv(const JsonObj *req, int *oom, int *bad_type) {
    const char *v; size_t vl;
    *oom = 0;
    *bad_type = 0;
    if (!json_obj_get(req, "excludedKeys", &v, &vl) || vl == 0) return NULL;
    if (v[0] == '"') {
        if (vl < 2 || v[vl - 1] != '"') { *bad_type = 1; return NULL; }
        char *plain = json_obj_string_or_array(req, "excludedKeys");
        if (!plain) *oom = 1;
        return plain;
    }
    if (v[0] != '[') { *bad_type = 1; return NULL; }
    char *out = malloc(vl * 6 + 2);
    if (!out) { *oom = 1; return NULL; }
    size_t op = 0;
    const char *p = v + 1, *end = v + vl;
    int first = 1;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' || *p == ',')) p++;
        if (p >= end || *p == ']') break;
        if (*p != '"') {
            free(out); *bad_type = 1; return NULL;
        }
        if (!first) out[op++] = ',';
        first = 0;
        p++;
        while (p < end && *p != '"') {
            if (*p == '\\' && p + 1 < end) { out[op++] = *p++; out[op++] = *p++; continue; }
            if (*p == ',') { memcpy(out + op, "\\u002c", 6); op += 6; p++; continue; }
            out[op++] = *p++;
        }
        if (p < end) p++;   /* closing quote */
    }
    out[op] = 0;
    return out;
}

/* Non-negative JSON integer or decimal string parameter. 0 = absent/valid
   (with *present set), -1 = syntax/type invalid, -2 = out of int range. */
static int json_param_nonneg_int(const JsonObj *req, const char *key,
                                 int *out, int *present) {
    const char *v; size_t vl;
    *present = 0;
    if (!json_obj_get(req, key, &v, &vl)) return 0;
    *present = 1;
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') { v++; vl -= 2; }
    else if (vl >= 1 && v[0] == '"') return -1;
    if (vl == 0) return -1;
    uint64_t val = 0;
    int overflow = 0;
    for (size_t i = 0; i < vl; i++) {
        unsigned char c = (unsigned char)v[i];
        if (c < '0' || c > '9') return -1;
        if (val > (UINT64_MAX - 9) / 10) overflow = 1;
        else val = val * 10 + (uint64_t)(c - '0');
    }
    if (overflow || val > (uint64_t)INT_MAX) return -2;
    *out = (int)val;
    return 0;
}

static int json_param_order_valid(const JsonObj *req) {
    const char *v; size_t vl;
    if (!json_obj_get(req, "order", &v, &vl)) return 1;
    if (vl < 2 || v[0] != '"' || v[vl - 1] != '"') return 0;
    size_t n = vl - 2;
    if (n == 3 && strncasecmp(v + 1, "asc", 3) == 0) return 1;
    if (n == 4 && strncasecmp(v + 1, "desc", 4) == 0) return 1;
    return 0;
}

static int json_param_format_valid(const JsonObj *req) {
    const char *v; size_t vl;
    if (!json_obj_get(req, "format", &v, &vl)) return 1;
    if (vl < 2 || v[0] != '"' || v[vl - 1] != '"') return 0;
    size_t n = vl - 2;
    return (n == 4 && memcmp(v + 1, "rows", 4) == 0) ||
           (n == 3 && memcmp(v + 1, "csv", 3) == 0) ||
           (n == 4 && memcmp(v + 1, "dict", 4) == 0);
}

/* Aggregate format accepts only rows or csv (no dict). */
static int json_param_agg_format_valid(const JsonObj *req) {
    const char *v; size_t vl;
    if (!json_obj_get(req, "format", &v, &vl)) return 1;
    if (vl < 2 || v[0] != '"' || v[vl - 1] != '"') return 0;
    size_t n = vl - 2;
    return (n == 4 && memcmp(v + 1, "rows", 4) == 0) ||
           (n == 3 && memcmp(v + 1, "csv", 3) == 0);
}

/* Strict JSON boolean or the strings "true"/"false"; absent is valid and
   false. Anything else (null, numbers, "yes", arrays) is an error. */
static int json_param_bool_strict(const JsonObj *req, const char *key,
                                  int *out) {
    *out = 0;
    const char *v; size_t vl;
    if (!json_obj_get(req, key, &v, &vl)) return 0;
    if (vl == 4 && memcmp(v, "true", 4) == 0) { *out = 1; return 0; }
    if (vl == 5 && memcmp(v, "false", 5) == 0) { *out = 0; return 0; }
    if (vl == 6 && memcmp(v, "\"true\"", 6) == 0) { *out = 1; return 0; }
    if (vl == 7 && memcmp(v, "\"false\"", 7) == 0) { *out = 0; return 0; }
    return -1;
}

/* Decoded single-byte CSV delimiter for find/fetch. NULL output = absent.
   A JSON-decoded "\\t" (two characters backslash+t) maps to TAB. Returns
   0 ok, -1 invalid syntax/value, -2 out of memory. */
static int json_param_delimiter(const JsonObj *req, char **out) {
    *out = NULL;
    const char *v; size_t vl;
    if (!json_obj_get(req, "delimiter", &v, &vl)) return 0;
    if (vl < 2 || v[0] != '"' || v[vl - 1] != '"') return -1;
    char *dec = NULL; size_t dl = 0;
    errno = 0;
    if (json_unescape_string(v + 1, vl - 2, &dec, &dl) != 0)
        return errno == ENOMEM ? -2 : -1;
    if (dl == 2 && dec[0] == '\\' && dec[1] == 't') {
        free(dec);
        dec = malloc(2);
        if (!dec) return -2;
        dec[0] = '\t'; dec[1] = '\0'; dl = 1;
    }
    if (dl != 1 || dec[0] == '\0' || dec[0] == '"' ||
        dec[0] == '\r' || dec[0] == '\n') {
        free(dec);
        return -1;
    }
    *out = dec;
    return 0;
}

/* Strict `fields` parameter for read modes: absent -> NULL; a JSON string or
   an array of JSON strings flattened to CSV (raw text, escapes are not
   decoded); anything else is `bad`; an allocation failure is `oom`. An empty string or empty
   array yields "" (meaning all fields). */
static char *json_param_fields_csv(const JsonObj *req, int *bad, int *oom) {
    *bad = 0; *oom = 0;
    const char *v; size_t vl;
    if (!json_obj_get(req, "fields", &v, &vl)) return NULL;
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') {
        char *out = malloc(vl - 1);
        if (!out) { *oom = 1; return NULL; }
        memcpy(out, v + 1, vl - 2);
        out[vl - 2] = '\0';
        return out;
    }
    if (vl == 0 || v[0] != '[') { *bad = 1; return NULL; }
    char *out = malloc(vl + 1);
    if (!out) { *oom = 1; return NULL; }
    const char *p = v + 1, *end = v + vl;
    size_t op = 0;
    int first = 1;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' ||
                           *p == '\r' || *p == ',')) p++;
        if (p >= end || *p == ']') break;
        if (*p != '"') { free(out); *bad = 1; return NULL; }
        const char *start = ++p;
        while (p < end && *p != '"') {
            if (*p == '\\' && p + 1 < end) p += 2;
            else p++;
        }
        if (p >= end) { free(out); *bad = 1; return NULL; }
        size_t len = (size_t)(p - start);
        if (!first) out[op++] = ',';
        memcpy(out + op, start, len);
        op += len;
        first = 0;
        p++;
    }
    out[op] = '\0';
    return out;
}

/* Validate order_by's JSON shape (string or array of strings) and that its
   flattened CSV has no empty or duplicate field parts. Sets *err_msg to the
   same detailed messages cmd_find's order_by_split uses (the new validation
   must not mask them). */
static int json_param_order_by(const JsonObj *req, char **out,
                               const char **err_msg) {
    *out = NULL;
    if (err_msg) *err_msg = NULL;
    const char *v; size_t vl;
    if (!json_obj_get(req, "order_by", &v, &vl)) return 0;
    if (err_msg) *err_msg = "order_by must not contain duplicate or empty fields";
    if (vl == 0) return -1;
    if (v[0] == '"') {
        if (vl < 2 || v[vl - 1] != '"') return -1;
    } else if (v[0] == '[') {
        const char *p = v + 1, *end = v + vl;
        while (p < end) {
            while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' ||
                               *p == '\r' || *p == ',')) p++;
            if (p >= end || *p == ']') break;
            if (*p != '"') return -1;
            p++;
            while (p < end && *p != '"') {
                if (*p == '\\' && p + 1 < end) p++;
                p++;
            }
            if (p >= end) return -1;
            p++;
        }
    } else {
        return -1;
    }
    char *flat = json_obj_string_or_array(req, "order_by");
    if (!flat) return -2;
    const char *p = flat;
    char names[4][256];
    int n = 0;
    while (*p) {
        if (n >= 4) {
            if (err_msg) *err_msg = "order_by supports at most 4 fields";
            free(flat); return -1;
        }
        while (*p == ' ' || *p == '\t') p++;
        const char *start = p;
        while (*p && *p != ',') p++;
        const char *end = p;
        while (end > start && (end[-1] == ' ' || end[-1] == '\t')) end--;
        if (end == start) {
            if (err_msg) *err_msg = "order_by contains an empty field name";
            free(flat); return -1;
        }
        size_t len = (size_t)(end - start);
        if (len >= sizeof(names[0])) {
            if (err_msg) *err_msg = "order_by field name too long";
            free(flat); return -1;
        }
        memcpy(names[n], start, len);
        names[n][len] = '\0';
        char *colon = strrchr(names[n], ':');
        if (colon) {
            if (strcmp(colon + 1, "asc") != 0 && strcmp(colon + 1, "desc") != 0) {
                if (err_msg)
                    *err_msg = "order_by has invalid per-field order direction; use asc or desc";
                free(flat); return -1;
            }
            *colon = '\0';
        }
        if (!names[n][0]) {
            if (err_msg) *err_msg = "order_by contains an empty field name";
            free(flat); return -1;
        }
        for (int k = 0; k < n; k++)
            if (strcmp(names[k], names[n]) == 0) {
                if (err_msg) *err_msg = "order_by must not contain duplicate or empty fields";
                free(flat); return -1;
            }
        n++;
        if (*p == ',') {
            p++;
            if (!*p) {
                if (err_msg) *err_msg = "order_by contains an empty field name";
                free(flat); return -1;
            }
        }
    }
    if (n == 0) {
        if (err_msg) *err_msg = "order_by contains an empty field name";
        free(flat); return -1;
    }
    *out = flat;
    if (err_msg) *err_msg = NULL;
    return 0;
}

/* Request key accessor (slice 2): the JSON-decoded key bytes. dispatch_json_query
   validated the key (bad escape, lone surrogate, NUL, control byte -> `invalid key`)
   before any handler runs, so NULL here means absent (or allocation failure). */
static char *req_key_dup(const JsonObj *req) {
    char *key = NULL; size_t klen = 0;
    return json_obj_key_unescaped(req, "key", &key, &klen, 1) == 1 ? key : NULL;
}

/* Dispatch a JSON query object: {"mode":"get","object":"users","key":"k1",...} */
/* __attribute__((cleanup)) helper for MAX_FIELD_DEF spec-row arrays.
   GCC passes the cleanup the ADDRESS of the variable, so the parameter is
   a pointer to the row pointer and the heap block is *lines — free(that),
   never the variable itself. */


/* Server-local file/path parameters (bulk-* "file", put-file "path") open a
   path on the daemon's filesystem as the daemon user. Only a trusted address
   or a global admin token may use them; every other token must send the
   data inline. */
static int server_paths_allowed(const char *client_ip, JsonObj *req) {
    if (is_ip_trusted(client_ip)) return 1;
    char *auth = json_obj_strdup(req, "auth");
    int ok = auth && is_token_valid(auth);
    free(auth);
    return ok;
}

/* ===== bulk request validation (bulk-delete / bulk-update / bulk-update-delimited) =====
   Only the selector universe below is policed; other top-level members (token,
   timeout_ms, ...) are not this check's business. A present member counts even
   when its value is null. */
enum { BK_DELETE = 0, BK_UPDATE = 1, BK_UPD_DELIM = 2 };
static int bulk_req_has(const JsonObj *req, const char *name) {
    for (int i = 0; i < req->n; i++)
        if (req->f[i].nlen == strlen(name) && !memcmp(req->f[i].name, name, req->f[i].nlen)) return 1;
    return 0;
}
/* Parse a JSON integer or digit-only string in [0, INT_MAX]. Returns 0 and
   fills *out, or -1 when the value is anything else (negative, fractional,
   non-numeric, > INT_MAX, quoted with non-digits). */
static int parse_nonneg_int(const char *v, size_t vl, int *out) {
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') { v++; vl -= 2; }
    int ok = vl > 0 && vl <= 10;
    long long n = 0;
    for (size_t i = 0; ok && i < vl; i++) {
        if (v[i] < '0' || v[i] > '9') ok = 0; else n = n * 10 + (v[i] - '0');
    }
    if (!ok || n > INT_MAX) return -1;
    *out = (int)n;
    return 0;
}

/* Returns 0 and fills criteria, limit and dry, or prints the request error and returns 1. */
static int bulk_req_check(const JsonObj *req, int kind, int *criteria, int *limit, int *dry) {
    static const char *const universe[] = { "criteria", "keys", "file", "records", "data", "value", "if", "if_by_key", "limit" };
    const char *sel[3]; int nsel = 0;
    if (kind == BK_DELETE)      { sel[0] = "criteria"; sel[1] = "keys";    sel[2] = "file"; nsel = 3; }
    else if (kind == BK_UPDATE) { sel[0] = "criteria"; sel[1] = "records"; sel[2] = "file"; nsel = 3; }
    else                        { sel[0] = "data";     sel[1] = "file";                     nsel = 2; }
    int present = 0;
    for (int i = 0; i < nsel; i++) present += bulk_req_has(req, sel[i]);
    if (present > 1) { OUT("{\"error\":\"conflicting selectors\"}\n"); return 1; }
    *criteria = kind != BK_UPD_DELIM && bulk_req_has(req, "criteria");
    for (size_t u = 0; u < sizeof(universe) / sizeof(universe[0]); u++) {
        const char *n = universe[u];
        if (!bulk_req_has(req, n)) continue;
        int ok = 0;
        for (int i = 0; i < nsel; i++) if (!strcmp(sel[i], n)) ok = 1;
        if (!strcmp(n, "if")) ok = kind == BK_UPDATE || (kind == BK_DELETE && *criteria);
        else if (!strcmp(n, "if_by_key")) ok = kind == BK_UPDATE && !*criteria;
        else if (!strcmp(n, "limit")) ok = *criteria;
        else if (!strcmp(n, "value")) ok = kind == BK_UPDATE && *criteria;
        if (!ok) { OUT("{\"error\":\"unexpected member '%s'\"}\n", n); return 1; }
    }
    /* limit: absent = unlimited; JSON integer or digit-only string in [0, INT_MAX] */
    *limit = 0;
    const char *lv; size_t ll;
    if (json_obj_get(req, "limit", &lv, &ll)) {
        if (parse_nonneg_int(lv, ll, limit) != 0) {
            OUT("{\"error\":\"invalid limit\"}\n");
            return 1;
        }
    }
    *dry = json_obj_is_true(req, "dry_run");
    return 0;
}
/* `dry_run` is a write-suppressing switch: anything other than absent, true, false,
   "true" or "false" is refused, so a mistyped value can never turn a dry run into a
   real write. 1 = reply printed. */
static int dry_run_invalid(const JsonObj *req, const char *mode) {
    static const char *const takes[] = { "insert", "update", "delete", "bulk-insert",
        "bulk-insert-delimited", "bulk-delete", "bulk-update", "bulk-update-delimited" };
    int hit = 0;
    for (size_t i = 0; i < sizeof(takes) / sizeof(*takes); i++)
        if (strcmp(mode, takes[i]) == 0) hit = 1;
    const char *v; size_t vl;
    if (!hit || !json_obj_get(req, "dry_run", &v, &vl)) return 0;
    if ((vl == 4 && !memcmp(v, "true", 4)) || (vl == 5 && !memcmp(v, "false", 5)) ||
        (vl == 6 && !memcmp(v, "\"true\"", 6)) || (vl == 7 && !memcmp(v, "\"false\"", 7))) return 0;
    OUT("{\"error\":\"invalid dry_run\"}\n");
    return 1;
}
/* `delimiter`: JSON-decoded, exactly one byte; absent or "" = ','. */
static int bulk_delim_parse(const JsonObj *req, char *out) {
    *out = ',';
    char *delim = json_obj_strdup(req, "delimiter");
    int bad = 0;
    { const char *dv; size_t dl;
      if (json_obj_get(req, "delimiter", &dv, &dl) && !(dl >= 2 && dv[0] == '"')) bad = 1; }
    if (delim && delim[0]) {
        char *dd = NULL; size_t ddl = 0;
        if (json_unescape_string(delim, strlen(delim), &dd, &ddl) != 0 || ddl != 1 ||
            dd[0] == '\0' || dd[0] == '\n' || dd[0] == '\r') bad = 1;
        else *out = dd[0];
        free(dd);
    }
    free(delim);
    if (bad) { OUT("{\"error\":\"delimiter must be a single character\"}\n"); return 1; }
    return 0;
}
/* Set around a request whose text belongs to this thread and is not read again
   as sent: inline `data` is then decoded over itself. */
static __thread int t_request_writable;
#ifdef TEST_BUILD
static long g_test_inline_data_in_place;
long inline_data_in_place_for_test(void) {
    return __atomic_load_n(&g_test_inline_data_in_place, __ATOMIC_RELAXED);
}
#endif
/* Inline `data` must be a JSON string. 0 = ok (*data NULL when the member is absent),
   1 = reply printed. *owned is what the caller frees: NULL when *data lies in the
   request buffer. */
static int bulk_data_parse(const JsonObj *req, const char **data, size_t *len,
                           char **owned) {
    *data = NULL; *len = 0; *owned = NULL;
    const char *dv; size_t dl;
    if (!json_obj_get(req, "data", &dv, &dl)) return 0;
    if (dl < 2 || dv[0] != '"') { OUT("{\"error\":\"invalid data\"}\n"); return 1; }
    if (t_request_writable) {
        const char *v; size_t vl;
        if (json_obj_unquoted(req, "data", &v, &vl) &&
            json_unescape_into(v, vl, (char *)v, len, 0) == 0) {
            *data = v;
#ifdef TEST_BUILD
            __atomic_add_fetch(&g_test_inline_data_in_place, 1, __ATOMIC_RELAXED);
#endif
        }
    } else {
        *data = *owned = json_obj_strdup_unescaped(req, "data", len);
    }
    if (!*data) { *len = 0; OUT("{\"error\":\"invalid data\"}\n"); return 1; }
    return 0;
}

/* vacuum `splits`: absent or JSON null -> *out = 0 (no reshard). Otherwise a
   bare JSON integer or a quoted string of digits only, value in
   [1, INT_MAX]. 0 = ok, 1 = reply printed (malformed). Range/power-of-two
   validity is checked later by rebuild_object (SPLITS_RANGE_MSG). */
static int vacuum_parse_splits(const JsonObj *req, int *out) {
    *out = 0;
    const char *v; size_t vl;
    if (!json_obj_get(req, "splits", &v, &vl)) return 0;
    while (vl > 0 && (v[0] == ' ' || v[0] == '\t' || v[0] == '\r' || v[0] == '\n')) { v++; vl--; }
    while (vl > 0 && (v[vl - 1] == ' ' || v[vl - 1] == '\t' ||
                      v[vl - 1] == '\r' || v[vl - 1] == '\n')) vl--;
    if (vl == 4 && memcmp(v, "null", 4) == 0) return 0;
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') { v++; vl -= 2; }
    long long n = 0;
    int ok = vl > 0 && vl <= 10;
    for (size_t i = 0; ok && i < vl; i++) {
        if (v[i] < '0' || v[i] > '9') { ok = 0; break; }
        n = n * 10 + (v[i] - '0');
    }
    if (!ok || n < 1 || n > INT_MAX) {
        OUT("{\"error\":\"splits must be a positive integer\"}\n");
        return 1;
    }
    *out = (int)n;
    return 0;
}

/* vacuum `compact`: absent or JSON null -> 0; true / false / "true" /
   "false" accepted; anything else -> reply printed, returns 1. */
static int vacuum_parse_compact(const JsonObj *req, int *out) {
    *out = 0;
    const char *v; size_t vl;
    if (!json_obj_get(req, "compact", &v, &vl)) return 0;
    while (vl > 0 && (v[0] == ' ' || v[0] == '\t' || v[0] == '\r' || v[0] == '\n')) { v++; vl--; }
    while (vl > 0 && (v[vl - 1] == ' ' || v[vl - 1] == '\t' ||
                      v[vl - 1] == '\r' || v[vl - 1] == '\n')) vl--;
    if (vl == 4 && memcmp(v, "null", 4) == 0) return 0;
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') { v++; vl -= 2; }
    if (vl == 4 && memcmp(v, "true", 4) == 0) { *out = 1; return 0; }
    if (vl == 5 && memcmp(v, "false", 5) == 0) { *out = 0; return 0; }
    OUT("{\"error\":\"compact must be true or false\"}\n");
    return 1;
}

/* Only lock join remotes that exist: objlock entries are immortal, so
   locking attacker-chosen names would grow the table without bound. A
   missing remote is reported as not found before any lock is taken. */
static int join_remote_exists(const char *db_root, const char *name) {
    char path[PATH_MAX];
    struct stat st;
    snprintf(path, sizeof(path), "%s/%s/fields.conf", db_root, name);
    return stat(path, &st) == 0;
}

static void dispatch_release_objlocks(const char *db_root, const char *object,
                                      int took_wrlock, int took_rdlock,
                                      int use_many, const char *const *objs,
                                      int n) {
    if (use_many) objlock_rdunlock_many(db_root, objs, n);
    else if (took_wrlock) objlock_wrunlock(db_root, object);
    else if (took_rdlock) objlock_rdunlock(db_root, object);
}

/* The request body of dispatch_json_query. The caller holds a concurrency slot
   and has parsed `json`'s top-level fields into `parsed` (spans into `json`,
   which lives for the full dispatch), so a request is parsed once. */
static void dispatch_parsed(const char *raw_db_root, const char *json,
                            const JsonObj *parsed, const char *client_ip) {
    JsonObj req = *parsed;

    char *mode = json_obj_strdup(&req, "mode");
    const char *join_span = NULL; size_t join_span_len = 0;
    int join_present = json_obj_get(&req, "join", &join_span, &join_span_len) ? 1 : 0;
    char join_collect_names[16][256];
    int join_collect_count = 0;
    int join_find_many = 0;
    int join_use_many = 0;
    const char *join_lock_objs[17];
    int join_lock_n = 0;

    /* Per-request statement timeout. Set unconditionally at the start of every
       dispatch so the next request on this worker thread never inherits a
       stale value. "timeout_ms":0 or absent → fall back to global g_timeout
       at QueryDeadline creation time (resolve_timeout_ms). */
    g_request_timeout_ms = (uint32_t)json_obj_int(&req, "timeout_ms", 0);

    /* Auth + tenant management modes — require trusted IP or valid token */
    if (mode && (strcmp(mode, "add-token") == 0 || strcmp(mode, "remove-token") == 0 ||
                 strcmp(mode, "add-ip") == 0 || strcmp(mode, "remove-ip") == 0 ||
                 strcmp(mode, "list-tokens") == 0 || strcmp(mode, "list-ips") == 0 ||
                 strcmp(mode, "add-dir") == 0 || strcmp(mode, "remove-dir") == 0)) {
        int authorized = is_ip_trusted(client_ip);
        if (!authorized) {
            char *auth = json_obj_strdup(&req, "auth");
            authorized = auth && is_token_valid(auth);
            free(auth);
        }
        if (!authorized) {
            LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s mode=%s (admin gate)", client_ip, mode ? mode : "");
            OUT("{\"error\":\"unauthorized\"}\n");
            free(mode); return;
        }

        if (strcmp(mode, "add-token") == 0) {
            char *token = json_obj_strdup(&req, "token");
            char *dir_scope = json_obj_strdup(&req, "dir");     /* optional */
            char *obj_scope = json_obj_strdup(&req, "object");  /* optional, needs dir */
            char *perm_str  = json_obj_strdup(&req, "perm");    /* r | rw | rwx (default rw) */

            /* The value must survive a tokens.conf round trip. */
            if (token && !valid_token_value(token)) {
                OUT("{\"error\":\"invalid token value (no ':', no leading '#', no leading/trailing whitespace or control characters, 1-255 bytes)\"}\n");
                free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                return;
            }

            /* Validate dir if present */
            if (dir_scope && dir_scope[0] && !is_valid_dir(dir_scope)) {
                OUT("{\"error\":\"Unknown dir: %s\"}\n", dir_scope);
                free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                return;
            }
            /* Validate object name if present */
            if (obj_scope && obj_scope[0] && !is_valid_object(obj_scope)) {
                OUT("{\"error\":\"invalid object name\"}\n");
                free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                return;
            }
            /* Object scope requires dir scope */
            if (obj_scope && obj_scope[0] && !(dir_scope && dir_scope[0])) {
                OUT("{\"error\":\"object scope requires dir\"}\n");
                free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                return;
            }
            /* Validate object exists under dir (schema.conf check is fs stat for
               <dir>/<object>/fields.conf — reuses existing invariant). */
            if (obj_scope && obj_scope[0]) {
                char ocheck[PATH_MAX];
                snprintf(ocheck, sizeof(ocheck), "%s/%s/%s/fields.conf",
                         raw_db_root, dir_scope, obj_scope);
                struct stat ost;
                if (stat(ocheck, &ost) != 0) {
                    OUT("{\"error\":\"object not found: %s/%s\"}\n", dir_scope, obj_scope);
                    free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                    return;
                }
            }
            /* Parse perm: default is rw (least privilege for new tokens;
               admins explicitly opt into rwx). Empty or missing => rw. */
            uint8_t perm = PERM_RW;
            if (perm_str && perm_str[0]) {
                if (strcmp(perm_str, "r") == 0)        perm = PERM_R;
                else if (strcmp(perm_str, "rw") == 0)  perm = PERM_RW;
                else if (strcmp(perm_str, "rwx") == 0) perm = PERM_RWX;
                else {
                    OUT("{\"error\":\"invalid perm: must be r, rw, or rwx\"}\n");
                    free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                    return;
                }
            }
            if (token && token[0]) {
                const char *ds = (dir_scope && dir_scope[0]) ? dir_scope : NULL;
                const char *os = (obj_scope && obj_scope[0]) ? obj_scope : NULL;
                pthread_mutex_lock(&g_token_lock);
                int slot0 = token_find_slot(token);
                int existed = slot0 >= 0;
                int cross_scope = existed &&
                    (strcmp(g_token_scope[slot0], ds ? ds : "") != 0 ||
                     strcmp(g_token_scope_obj[slot0], os ? os : "") != 0);
                if (cross_scope) {
                    /* Moving a token between scopes needs two file rewrites that
                       cannot be atomic: refuse (remove-token, then add-token). */
                    pthread_mutex_unlock(&g_token_lock);
                    OUT("{\"error\":\"token exists in another scope; remove it first\"}\n");
                    free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                    return;
                }
                int add_rc = 0, save_rc = 0, save_errno = 0;
                if (existed) {
                    /* Same scope: persist the new perm first, publish it only
                       after the save succeeded (a failed save changes nothing). */
                    TokenOverride ov = { slot0, perm };
                    save_rc = save_tokens_conf_full(raw_db_root, ds, os, &ov);
                    save_errno = errno;
                    if (save_rc == 0)
                        add_rc = token_set_add_full(token, ds, os, perm, TOKEN_ADD_PERM_ONLY);
                } else {
                    add_rc = token_set_add_full(token, ds, os, perm, TOKEN_ADD_LOAD);
                    save_rc = add_rc == 0 ? save_tokens_conf_full(raw_db_root, ds, os, NULL) : 0;
                    save_errno = errno;
                    if (add_rc == 0 && save_rc != 0) token_set_remove(token);  /* memory must match disk */
                }
                pthread_mutex_unlock(&g_token_lock);
                if (add_rc != 0) {
                    OUT("{\"error\":\"token store full (raise TOKEN_CAP)\"}\n");
                    free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                    return;
                }
                if (save_rc != 0) {
                    OUT("{\"error\":\"token not persisted: %s\"}\n", strerror(save_errno ? save_errno : EIO));
                    free(token); free(dir_scope); free(obj_scope); free(perm_str); free(mode);
                    return;
                }
                const char *pstr = (perm == PERM_R) ? "r" : (perm == PERM_RW) ? "rw" : "rwx";
                LOG_AUDIT(LOG_SUB_AUTH, "AUTH add-token scope=%s/%s perm=%s from %s",
                        ds ? ds : "global", os ? os : "", pstr, client_ip);
                OUT("{\"status\":\"token_added\",\"scope\":\"%s%s%s\",\"perm\":\"%s\"}\n",
                    ds ? ds : "global",
                    os ? "/" : "",
                    os ? os : "",
                    pstr);
            } else {
                OUT("{\"error\":\"Missing token\"}\n");
            }
            free(token); free(dir_scope); free(obj_scope); free(perm_str);
        } else if (strcmp(mode, "remove-token") == 0) {
            char *token = json_obj_strdup(&req, "token");
            char *fp    = json_obj_strdup(&req, "fingerprint");
            if (!token || !token[0]) { free(token); token = NULL; }
            if (!fp    || !fp[0])    { free(fp);    fp    = NULL; }

            if (!token && !fp) {
                OUT("{\"error\":\"Missing token or fingerprint\"}\n");
                free(token); free(fp);
            } else {
                pthread_mutex_lock(&g_token_lock);
                /* Resolve to a concrete token. fingerprint mode: walk the
                   table looking for entries whose "abcd...wxyz" form matches.
                   Multiple matches → ambiguous. */
                char rm_token[256] = "", rm_dir[256] = "", rm_obj[256] = "";
                int matches = 0;

                if (token) {
                    uint32_t idx = str_hash(token) % g_token_cap;
                    for (int i = 0; i < g_token_cap; i++) {
                        int slot = (idx + i) % g_token_cap;
                        if (!g_token_set_used[slot]) break;
                        if (g_token_set_used[slot] == 1 && strcmp(g_token_set[slot], token) == 0) {
                            strncpy(rm_token, g_token_set[slot],       sizeof(rm_token) - 1);
                            strncpy(rm_dir,   g_token_scope[slot],     sizeof(rm_dir)   - 1);
                            strncpy(rm_obj,   g_token_scope_obj[slot], sizeof(rm_obj)   - 1);
                            matches = 1;
                            break;
                        }
                    }
                } else {
                    for (int i = 0; i < g_token_cap; i++) {
                        if (g_token_set_used[i] != 1) continue;
                        int tlen = (int)strlen(g_token_set[i]);
                        char this_fp[32];
                        if (tlen > 16)
                            snprintf(this_fp, sizeof(this_fp),
                                     "%.4s...%s", g_token_set[i], g_token_set[i] + tlen - 4);
                        else
                            snprintf(this_fp, sizeof(this_fp), "****");
                        if (strcmp(this_fp, fp) != 0) continue;
                        if (matches) { matches++; break; }  /* ambiguous */
                        strncpy(rm_token, g_token_set[i],       sizeof(rm_token) - 1);
                        strncpy(rm_dir,   g_token_scope[i],     sizeof(rm_dir)   - 1);
                        strncpy(rm_obj,   g_token_scope_obj[i], sizeof(rm_obj)   - 1);
                        matches = 1;
                    }
                }

                int removed = 0, rm_save_failed = 0, rm_errno = 0;
                if (matches == 1) {
                    int slot_rm = token_find_slot(rm_token);
                    uint8_t rm_perm = slot_rm >= 0
                        ? __atomic_load_n(&g_token_perm[slot_rm], __ATOMIC_ACQUIRE) : PERM_RW;
                    removed = token_set_remove(rm_token);
                    if (removed &&
                        save_tokens_conf_full(raw_db_root,
                                              rm_dir[0] ? rm_dir : NULL,
                                              rm_obj[0] ? rm_obj : NULL, NULL) != 0) {
                        rm_errno = errno;
                        rm_save_failed = 1;
                        /* memory must match disk: put the token back */
                        (void)token_set_add_full(rm_token, rm_dir[0] ? rm_dir : NULL,
                                                 rm_obj[0] ? rm_obj : NULL, rm_perm,
                                                 TOKEN_ADD_LOAD);
                        removed = 0;
                    }
                }
                pthread_mutex_unlock(&g_token_lock);
                if (rm_save_failed) {
                    OUT("{\"error\":\"token not removed (could not persist): %s\"}\n", strerror(rm_errno ? rm_errno : EIO));
                    free(token); free(fp);
                    free(mode);
                    return;
                }

                if (matches > 1)
                    OUT("{\"error\":\"ambiguous fingerprint — multiple tokens match\"}\n");
                else if (matches == 0)
                    OUT("{\"status\":\"token_not_found\"}\n");
                else {
                    if (removed)
                        LOG_AUDIT(LOG_SUB_AUTH, "AUTH remove-token scope=%s/%s from %s",
                                rm_dir[0] ? rm_dir : "global", rm_obj, client_ip);
                    OUT("{\"status\":\"%s\"}\n", removed ? "token_removed" : "token_not_found");
                }

                free(token); free(fp);
            }
        } else if (strcmp(mode, "add-ip") == 0) {
            char *ip = json_obj_strdup(&req, "ip");
            if (ip && ip[0]) {
                pthread_mutex_lock(&g_ip_lock);
                int add_rc = ip_set_add(ip);
                int sv_rc = add_rc == 0 ? save_allowed_ips_conf(raw_db_root) : 0;
                int sv_errno = errno;
                if (add_rc == 0 && sv_rc != 0) (void)ip_set_remove(ip);   /* memory must match disk */
                pthread_mutex_unlock(&g_ip_lock);
                if (add_rc != 0)
                    OUT("{\"error\":\"IP table full\"}\n");
                else if (sv_rc != 0)
                    OUT("{\"error\":\"ip not persisted: %s\"}\n", strerror(sv_errno ? sv_errno : EIO));
                else {
                    LOG_AUDIT(LOG_SUB_AUTH, "AUTH add-ip %s from %s", ip, client_ip);
                    OUT("{\"status\":\"ip_added\"}\n");
                }
            } else {
                OUT("{\"error\":\"Missing ip\"}\n");
            }
            free(ip);
        } else if (strcmp(mode, "remove-ip") == 0) {
            char *ip = json_obj_strdup(&req, "ip");
            if (ip && ip[0]) {
                pthread_mutex_lock(&g_ip_lock);
                int removed = ip_set_remove(ip);
                int ip_save_failed = 0, ip_errno = 0;
                if (removed && save_allowed_ips_conf(raw_db_root) != 0) {
                    ip_errno = errno;
                    ip_save_failed = 1;
                    (void)ip_set_add(ip);          /* memory must match disk */
                    removed = 0;
                }
                pthread_mutex_unlock(&g_ip_lock);
                if (ip_save_failed) {
                    OUT("{\"error\":\"ip not removed (could not persist): %s\"}\n", strerror(ip_errno ? ip_errno : EIO));
                    free(ip); free(mode);
                    return;
                }
                if (removed)
                    LOG_AUDIT(LOG_SUB_AUTH, "AUTH remove-ip %s from %s", ip, client_ip);
                OUT("{\"status\":\"%s\"}\n", removed ? "ip_removed" : "ip_not_found");
            } else {
                OUT("{\"error\":\"Missing ip\"}\n");
            }
            free(ip);
        } else if (strcmp(mode, "list-tokens") == 0) {
            /* Emit {"token":"fp","scope":"global"|"<dir>"|"<dir>/<obj>","perm":"r|rw|rwx"} */
            OUT("[");
            int printed = 0;
            for (int i = 0; i < g_token_cap; i++) {
                if (g_token_set_used[i] != 1) continue;
                uint8_t lt_perm = __atomic_load_n(&g_token_perm[i], __ATOMIC_ACQUIRE);
                int tlen = strlen(g_token_set[i]);
                char fp[32];
                if (tlen > 16)
                    snprintf(fp, sizeof(fp), "%.4s...%s",
                             g_token_set[i], g_token_set[i] + tlen - 4);
                else
                    snprintf(fp, sizeof(fp), "****");
                char scope_buf[520];
                if (g_token_scope[i][0] == '\0')
                    snprintf(scope_buf, sizeof(scope_buf), "global");
                else if (g_token_scope_obj[i][0] == '\0')
                    snprintf(scope_buf, sizeof(scope_buf), "%s", g_token_scope[i]);
                else
                    snprintf(scope_buf, sizeof(scope_buf), "%s/%s",
                             g_token_scope[i], g_token_scope_obj[i]);
                const char *pstr = (lt_perm == PERM_R) ? "r"
                                 : (lt_perm == PERM_RW) ? "rw" : "rwx";
                OUT("%s{\"token\":\"%s\",\"scope\":\"%s\",\"perm\":\"%s\"}",
                    printed ? "," : "", fp, scope_buf, pstr);
                printed++;
            }
            OUT("]\n");
        } else if (strcmp(mode, "list-ips") == 0) {
            OUT("[");
            int printed = 0;
            for (int i = 0; i < IP_SET_BUCKETS; i++) {
                if (g_ip_set_used[i] != 1) continue;
                OUT("%s\"%s\"", printed ? "," : "", g_ip_set[i]);
                printed++;
            }
            OUT("]\n");
        } else if (strcmp(mode, "add-dir") == 0) {
            char *dir = json_obj_strdup(&req, "dir");
            if (!dir || !dir[0]) {
                OUT("{\"error\":\"Missing dir\"}\n");
            } else {
                char why[600];
                int rc = dirs_add(raw_db_root, dir, why, sizeof(why));
                if (rc == 0)
                    OUT("{\"status\":\"dir_added\",\"dir\":\"%s\"}\n", dir);
                else if (rc == 1)
                    OUT("{\"status\":\"dir_exists\",\"dir\":\"%s\"}\n", dir);
                else if (rc == -2 && why[0])
                    OUT_ERR_ESC("{\"error\":\"invalid dir name: %s\"}\n", why);
                else if (rc == -2)
                    OUT("{\"error\":\"invalid dir name (no /,\\\\,..,control chars; max 64 bytes)\"}\n");
                else if (rc == -4)
                    OUT_ERR_ESC("{\"error\":\"add-dir refused: %s\"}\n", why);
                else if (rc == -3)
                    OUT_ERR_ESC("{\"error\":\"add-dir refused: %s\"}\n", why);
                else if (why[0])
                    OUT_ERR_ESC("{\"error\":\"add-dir failed: %s\"}\n", why);
                else
                    OUT("{\"error\":\"add-dir failed\"}\n");
            }
            free(dir);
        } else if (strcmp(mode, "remove-dir") == 0) {
            char *dir = json_obj_strdup(&req, "dir");
            char *ce_s = json_obj_strdup(&req, "check_empty");
            int check_empty = !(ce_s && (strcmp(ce_s, "false") == 0 || strcmp(ce_s, "0") == 0));
            if (!dir || !dir[0]) {
                OUT("{\"error\":\"Missing dir\"}\n");
            } else {
                int rc = dirs_remove(raw_db_root, dir, check_empty);
                if (rc == 0)
                    OUT("{\"status\":\"dir_removed\",\"dir\":\"%s\"}\n", dir);
                else if (rc == 1)
                    OUT("{\"status\":\"dir_not_found\",\"dir\":\"%s\"}\n", dir);
                else if (rc == -2)
                    OUT("{\"error\":\"dir is not empty — drop objects first or pass check_empty:false\",\"dir\":\"%s\"}\n", dir);
                else
                    OUT("{\"error\":\"remove-dir failed\"}\n");
            }
            free(dir); free(ce_s);
        }
        free(mode);
        return;
    }

    /* Auth check — order of precedence:
         1. Trusted IP → allow anything (bypass token check).
         2. Global/admin token → allow anything.
         3. Tenant token whose scope matches the request's `dir` → allow data
            commands for that dir only; admin commands rejected.
         4. Otherwise reject. */
    if (!is_ip_trusted(client_ip)) {
        char *auth = json_obj_strdup(&req, "auth");
        char *req_dir = json_obj_strdup(&req, "dir");
        char *req_obj = json_obj_strdup(&req, "object");
        int ok = auth && is_authorized(auth, req_dir, req_obj, mode);
        if (!ok) {
            free(auth); free(req_dir); free(req_obj);
            LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s mode=%s", client_ip, mode ? mode : "");
            free(mode);
            OUT("{\"error\":\"auth failed\"}\n");
            return;
        }
        if (join_present && mode && strcmp(mode, "find") == 0 &&
            json_obj_is_true(&req, "explain")) {
            free(auth); free(req_dir); free(req_obj); free(mode);
            OUT("{\"error\":\"join is only supported with find\"}\n");
            return;
        }
        if (mode && strcmp(mode, "find") == 0 && join_present) {
            char *jraw = json_obj_strdup_raw(&req, "join");
            /* NULL = allocation failure; an empty span would otherwise parse as zero
               joins and silently run a plain find. */
            if (!jraw || !jraw[0]) {
                OUT("{\"error\":\"%s\"}\n", jraw ? "invalid join" : "out of memory");
                free(jraw); free(auth); free(req_dir); free(req_obj); free(mode);
                return;
            }
            char jerr[512];
            if (join_collect_objects(jraw, join_collect_names, 16,
                                     &join_collect_count, jerr, sizeof(jerr)) < 0) {
                OUT("{\"error\":\"%s\"}\n", jerr);
                free(jraw); free(auth); free(req_dir); free(req_obj); free(mode);
                return;
            }
            free(jraw);
            for (int ji = 0; ji < join_collect_count; ji++) {
                if (!is_authorized(auth, req_dir, join_collect_names[ji], "find")) {
                    LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s mode=%s remote=%s",
                              client_ip, mode, join_collect_names[ji]);
                    free(auth); free(req_dir); free(req_obj); free(mode);
                    OUT("{\"error\":\"auth failed\"}\n");
                    return;
                }
            }
            join_find_many = 1;
        }
        free(auth); free(req_dir); free(req_obj);
    } else if (join_present && mode && strcmp(mode, "find") == 0 &&
               json_obj_is_true(&req, "explain")) {
        free(mode);
        OUT("{\"error\":\"join is only supported with find\"}\n");
        return;
    } else if (mode && strcmp(mode, "find") == 0 && join_present) {
        char *jraw = json_obj_strdup_raw(&req, "join");
        if (!jraw || !jraw[0]) {
            OUT("{\"error\":\"%s\"}\n", jraw ? "invalid join" : "out of memory");
            free(jraw);
            free(mode);
            return;
        }
        char jerr[512];
        if (join_collect_objects(jraw, join_collect_names, 16,
                                 &join_collect_count, jerr, sizeof(jerr)) < 0) {
            OUT("{\"error\":\"%s\"}\n", jerr);
            free(jraw); free(mode);
            return;
        }
        free(jraw);
        join_find_many = 1;
    }

    if (join_present &&
        (!mode || (strcmp(mode, "find") != 0 && strcmp(mode, "fetch") != 0))) {
        free(mode);
        OUT("{\"error\":\"join is only supported with find\"}\n");
        return;
    }

    /* Slice 2: single-key modes decode `key` as JSON. An undecodable key is a
       request error up front (never "key omitted": on an auto-key object that
       would generate a fresh key). Runs after auth so unauthorized callers still
       see the auth error, before any lock or guard. */
    if (mode && (strcmp(mode, "get") == 0 || strcmp(mode, "insert") == 0 ||
                 strcmp(mode, "update") == 0 || strcmp(mode, "delete") == 0 ||
                 strcmp(mode, "exists") == 0)) {
        const char *kv; size_t kvl;
        if (json_obj_get(&req, "key", &kv, &kvl) &&
            !(kvl >= 2 && kv[0] == '"' && kv[kvl - 1] == '"')) {
            OUT("{\"error\":\"key must be a string\"}\n");
            free(mode);
            return;
        }
        int krc = json_obj_key_unescaped(&req, "key", NULL, NULL, 1);
        if (krc < 0) {
            OUT(krc == -2 ? "{\"error\":\"out of memory\"}\n"
                          : "{\"error\":\"invalid key\"}\n");
            free(mode);
            return;
        }
    }

    /* db-dirs doesn't need dir or object. Take a quick snapshot under
       g_dirs_lock so concurrent add-dir/remove-dir mutators can't tear
       the read; iterate the copy outside the critical section. Same
       pattern as objlock.c::dirs_copy at line 130. */
    if (mode && strcmp(mode, "db-dirs") == 0) {
        char dirs_copy[DIRS_BUCKETS][256];
        int  used_copy[DIRS_BUCKETS];
        pthread_mutex_lock(&g_dirs_lock);
        memcpy(dirs_copy, g_dirs, sizeof(dirs_copy));
        memcpy(used_copy, g_dirs_used, sizeof(used_copy));
        pthread_mutex_unlock(&g_dirs_lock);

        OUT("[");
        int printed = 0;
        for (int i = 0; i < DIRS_BUCKETS; i++) {
            if (!used_copy[i]) continue;
            OUT("%s\"%s\"", printed ? "," : "", dirs_copy[i]);
            printed++;
        }
        OUT("]\n");
        free(mode);
        return;
    }

    /* stats — monitoring snapshot, no dir/object needed */
    if (mode && strcmp(mode, "stats") == 0) {
        char *fmt = json_obj_strdup(&req, "format");
        int as_table = (fmt && strcmp(fmt, "table") == 0);
        free(fmt);

        int bc_used = 0, bc_total = 0; size_t bc_bytes = 0;
        bt_cache_stats(&bc_used, &bc_total, &bc_bytes);
        uint64_t b_hits   = __atomic_load_n(&g_bt_cache_hits,  __ATOMIC_RELAXED);
        uint64_t b_miss   = __atomic_load_n(&g_bt_cache_misses,__ATOMIC_RELAXED);
        uint64_t slow_n   = __atomic_load_n(&g_slow_query_count,__ATOMIC_RELAXED);
        uint64_t uptime   = now_ms() - g_server_start_ms;
        /* Durability commit-window instrumentation (lock-hold budget). */
        uint64_t commit_n         = __atomic_load_n(&g_commit_count, __ATOMIC_RELAXED);
        uint64_t commit_hold_us   = __atomic_load_n(&g_commit_lock_hold_us_total, __ATOMIC_RELAXED);
        uint64_t commit_sync_us   = __atomic_load_n(&g_commit_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_windows   = __atomic_load_n(&g_commit_windows_total, __ATOMIC_RELAXED);
        uint64_t commit_mpub_us   = __atomic_load_n(&g_commit_marker_publish_us_total, __ATOMIC_RELAXED);
        uint64_t commit_mpub_n    = __atomic_load_n(&g_commit_marker_publish_count, __ATOMIC_RELAXED);
        uint64_t commit_segsync_us = __atomic_load_n(&g_commit_segment_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_seg_p_us   = __atomic_load_n(&g_commit_segment_p_us_total, __ATOMIC_RELAXED);
        uint64_t commit_seg_post_us = __atomic_load_n(&g_commit_segment_post_us_total, __ATOMIC_RELAXED);
        uint64_t bulk_parse_us    = __atomic_load_n(&g_bulk_parse_us_total, __ATOMIC_RELAXED);
        uint64_t bulk_stage_us    = __atomic_load_n(&g_bulk_stage_us_total, __ATOMIC_RELAXED);
        uint64_t commit_idxsync_us = __atomic_load_n(&g_commit_index_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_idxsync_n  = __atomic_load_n(&g_commit_index_sync_ops_total, __ATOMIC_RELAXED);
        uint64_t commit_mclear_us = __atomic_load_n(&g_commit_marker_clear_us_total, __ATOMIC_RELAXED);
        uint64_t commit_hold_avg  = commit_n ? commit_hold_us / commit_n : 0;
        uint64_t commit_sync_avg  = commit_n ? commit_sync_us / commit_n : 0;
        /* Subtract 1 for this stats request itself (occupies one worker thread). */
        int at = active_threads > 0 ? active_threads - 1 : 0;

        if (as_table) {
            double b_hit_pct = (b_hits + b_miss) ? 100.0 * b_hits / (b_hits + b_miss) : 0.0;
            OUT("uptime          %.1fs\n", uptime / 1000.0);
            OUT("marker_recovery_ran %d\n", g_marker_recovery_ran);
            OUT("active_threads  %d\n", at);
            OUT("in_flight_wr    %d\n", in_flight_writes);
            OUT("bt_cache        used=%d/%d bytes=%zu hit=%.1f%% (%lu/%lu)\n",
                bc_used, bc_total, bc_bytes, b_hit_pct, b_hits, b_miss);
            OUT("slow_query      count=%lu threshold=%dms\n", slow_n, g_slow_query_ms);
            pthread_mutex_lock(&g_slow_query_lock);
            int printed = 0;
            for (int i = 0; i < SLOW_QUERY_RING && printed < 5; i++) {
                int idx = (g_slow_query_head - 1 - i + SLOW_QUERY_RING) % SLOW_QUERY_RING;
                SlowQueryEntry *e = &g_slow_queries[idx];
                if (e->duration_ms == 0 && e->ts_ms == 0) break;
                OUT("  %-20s %ums  %s/%s  %s\n", e->mode, e->duration_ms, e->dir, e->object, e->query);
                printed++;
            }
            pthread_mutex_unlock(&g_slow_query_lock);
            OUT("commit          count=%lu lock_hold_avg_us=%lu sync_avg_us=%lu lock_hold_total_us=%lu sync_total_us=%lu\n",
                commit_n, commit_hold_avg, commit_sync_avg, commit_hold_us, commit_sync_us);
            OUT("commit phases   windows=%lu marker_publish_us=%lu(marker_n=%lu) segment_sync_us=%lu "
                "(pre_marker_p_us=%lu post_marker_us=%lu) "
                "index_sync_us=%lu(index_ops=%lu) marker_clear_us=%lu\n"
                "bulk cpu        parse_us=%lu stage_us=%lu\n",
                commit_windows, commit_mpub_us, commit_mpub_n, commit_segsync_us,
                commit_seg_p_us, commit_seg_post_us,
                commit_idxsync_us, commit_idxsync_n, commit_mclear_us,
                bulk_parse_us, bulk_stage_us);
        } else {
            uint64_t bh[5], bh2[7];
            btheal_stats(bh);
            btheal_stats2(bh2);
            OUT("{\"uptime_ms\":%lu,\"marker_recovery_ran\":%d,\"active_threads\":%d,\"in_flight_writes\":%d,"
                "\"bt_cache\":{\"used\":%d,\"total\":%d,\"bytes\":%zu,\"hits\":%lu,\"misses\":%lu},"
                "\"commit\":{\"count\":%lu,\"lock_hold_us_total\":%lu,\"lock_hold_us_avg\":%lu,"
                "\"sync_us_total\":%lu,\"sync_us_avg\":%lu,"
                "\"windows_total\":%lu,\"marker_publish_us_total\":%lu,\"marker_publish_count\":%lu,"
                "\"segment_sync_us_total\":%lu,\"segment_p_us_total\":%lu,\"segment_post_us_total\":%lu,"
                "\"bulk_parse_us_total\":%lu,\"bulk_stage_us_total\":%lu,"
                "\"index_sync_us_total\":%lu,\"index_sync_ops_total\":%lu,"
                "\"marker_clear_us_total\":%lu},"
                "\"index_heal\":{\"verify_files_total\":%lu,\"verify_damaged_total\":%lu,"
                "\"counters_fixed_total\":%lu,\"heals_total\":%lu,\"heal_failures_total\":%lu,"
                "\"active\":%lu,\"degraded\":%lu,\"quarantines_total\":%lu,"
                "\"gate_waits_total\":%lu,\"gate_timeouts_total\":%lu,"
                "\"bitmap_quarantines_total\":%lu,\"bitmap_heals_total\":%lu},"
                "\"slow_query\":{\"threshold_ms\":%d,\"count\":%lu,\"recent\":[",
                uptime, g_marker_recovery_ran, at, in_flight_writes,
                bc_used, bc_total, bc_bytes, b_hits, b_miss,
                commit_n, commit_hold_us, commit_hold_avg, commit_sync_us, commit_sync_avg,
                commit_windows, commit_mpub_us, commit_mpub_n,
                commit_segsync_us, commit_seg_p_us, commit_seg_post_us,
                bulk_parse_us, bulk_stage_us,
                commit_idxsync_us, commit_idxsync_n,
                commit_mclear_us,
                (unsigned long)bh[0], (unsigned long)bh[1], (unsigned long)bh[2],
                (unsigned long)bh[3], (unsigned long)bh[4],
                (unsigned long)bh2[0], (unsigned long)bh2[1], (unsigned long)bh2[2],
                (unsigned long)bh2[3], (unsigned long)bh2[4],
                (unsigned long)bh2[5], (unsigned long)bh2[6],
                g_slow_query_ms, slow_n);
            pthread_mutex_lock(&g_slow_query_lock);
            int printed = 0;
            for (int i = 0; i < SLOW_QUERY_RING; i++) {
                int idx = (g_slow_query_head - 1 - i + SLOW_QUERY_RING) % SLOW_QUERY_RING;
                SlowQueryEntry *e = &g_slow_queries[idx];
                if (e->duration_ms == 0 && e->ts_ms == 0) break;
                /* query is itself JSON — escape it as a string value. Sized
                   for worst-case 6x expansion of the 512-byte field + quotes. */
                char qesc[512 * 6 + 4];
                qesc[0] = '"';
                int qel = json_escape_into(qesc + 1, sizeof(qesc) - 3,
                                           e->query, strlen(e->query));
                if (qel < 0) qel = 0;
                qesc[1 + qel] = '"';
                qesc[2 + qel] = '\0';
                OUT("%s{\"ts_ms\":%lu,\"duration_ms\":%u,\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"query\":%s}",
                    printed ? "," : "", e->ts_ms, e->duration_ms, e->mode, e->dir, e->object, qesc);
                printed++;
            }
            pthread_mutex_unlock(&g_slow_query_lock);
            OUT("]}}\n");
        }
        free(mode);
        return;
    }

    /* stats-prom — Prometheus text-format exposition of the same counters as `stats`.
       Same atomics, different formatter. Counter names follow Prom conventions:
       _total suffix on monotonic counters, units in name (_seconds, _bytes), snake_case. */
    if (mode && strcmp(mode, "stats-prom") == 0) {
        int bc_used = 0, bc_total = 0; size_t bc_bytes = 0;
        bt_cache_stats(&bc_used, &bc_total, &bc_bytes);
        uint64_t b_hits   = __atomic_load_n(&g_bt_cache_hits,  __ATOMIC_RELAXED);
        uint64_t b_miss   = __atomic_load_n(&g_bt_cache_misses,__ATOMIC_RELAXED);
        uint64_t slow_n   = __atomic_load_n(&g_slow_query_count,__ATOMIC_RELAXED);
        uint64_t uptime   = now_ms() - g_server_start_ms;
        int at = active_threads > 0 ? active_threads - 1 : 0;

        OUT("# HELP shard_db_uptime_seconds Time since server start.\n");
        OUT("# TYPE shard_db_uptime_seconds gauge\n");
        OUT("shard_db_uptime_seconds %.3f\n", uptime / 1000.0);

        OUT("# HELP shard_db_active_threads Worker threads currently servicing requests.\n");
        OUT("# TYPE shard_db_active_threads gauge\n");
        OUT("shard_db_active_threads %d\n", at);

        OUT("# HELP shard_db_in_flight_writes Write/schema requests currently executing.\n");
        OUT("# TYPE shard_db_in_flight_writes gauge\n");
        OUT("shard_db_in_flight_writes %d\n", in_flight_writes);

        OUT("# HELP shard_db_bt_cache_used Currently occupied B+ tree cache slots.\n");
        OUT("# TYPE shard_db_bt_cache_used gauge\n");
        OUT("shard_db_bt_cache_used %d\n", bc_used);
        OUT("# HELP shard_db_bt_cache_capacity Total B+ tree cache slot capacity.\n");
        OUT("# TYPE shard_db_bt_cache_capacity gauge\n");
        OUT("shard_db_bt_cache_capacity %d\n", bc_total);
        OUT("# HELP shard_db_bt_cache_bytes Bytes of memory mapped by the B+ tree cache.\n");
        OUT("# TYPE shard_db_bt_cache_bytes gauge\n");
        OUT("shard_db_bt_cache_bytes %zu\n", bc_bytes);
        OUT("# HELP shard_db_bt_cache_hits_total Cumulative B+ tree cache hits.\n");
        OUT("# TYPE shard_db_bt_cache_hits_total counter\n");
        OUT("shard_db_bt_cache_hits_total %lu\n", b_hits);
        OUT("# HELP shard_db_bt_cache_misses_total Cumulative B+ tree cache misses.\n");
        OUT("# TYPE shard_db_bt_cache_misses_total counter\n");
        OUT("shard_db_bt_cache_misses_total %lu\n", b_miss);

        OUT("# HELP shard_db_slow_query_threshold_milliseconds Slow-query log threshold (0 = disabled).\n");
        OUT("# TYPE shard_db_slow_query_threshold_milliseconds gauge\n");
        OUT("shard_db_slow_query_threshold_milliseconds %d\n", g_slow_query_ms);
        OUT("# HELP shard_db_slow_query_total Cumulative requests slower than the threshold.\n");
        OUT("# TYPE shard_db_slow_query_total counter\n");
        OUT("shard_db_slow_query_total %lu\n", slow_n);

        uint64_t commit_n       = __atomic_load_n(&g_commit_count, __ATOMIC_RELAXED);
        uint64_t commit_hold_us = __atomic_load_n(&g_commit_lock_hold_us_total, __ATOMIC_RELAXED);
        uint64_t commit_sync_us = __atomic_load_n(&g_commit_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_windows = __atomic_load_n(&g_commit_windows_total, __ATOMIC_RELAXED);
        uint64_t commit_mpub_us = __atomic_load_n(&g_commit_marker_publish_us_total, __ATOMIC_RELAXED);
        uint64_t commit_mpub_n  = __atomic_load_n(&g_commit_marker_publish_count, __ATOMIC_RELAXED);
        uint64_t commit_segsync_us = __atomic_load_n(&g_commit_segment_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_seg_p_us   = __atomic_load_n(&g_commit_segment_p_us_total, __ATOMIC_RELAXED);
        uint64_t commit_seg_post_us = __atomic_load_n(&g_commit_segment_post_us_total, __ATOMIC_RELAXED);
        uint64_t bulk_parse_us    = __atomic_load_n(&g_bulk_parse_us_total, __ATOMIC_RELAXED);
        uint64_t bulk_stage_us    = __atomic_load_n(&g_bulk_stage_us_total, __ATOMIC_RELAXED);
        uint64_t commit_idxsync_us = __atomic_load_n(&g_commit_index_sync_us_total, __ATOMIC_RELAXED);
        uint64_t commit_idxsync_n  = __atomic_load_n(&g_commit_index_sync_ops_total, __ATOMIC_RELAXED);
        uint64_t commit_mclear_us = __atomic_load_n(&g_commit_marker_clear_us_total, __ATOMIC_RELAXED);
        OUT("# HELP shard_db_commit_total Cumulative durability commit windows (single-record + bulk).\n");
        OUT("# TYPE shard_db_commit_total counter\n");
        OUT("shard_db_commit_total %lu\n", commit_n);
        OUT("# HELP shard_db_commit_lock_hold_microseconds_total Cumulative time spent inside commit calls (lock-hold proxy).\n");
        OUT("# TYPE shard_db_commit_lock_hold_microseconds_total counter\n");
        OUT("shard_db_commit_lock_hold_microseconds_total %lu\n", commit_hold_us);
        OUT("# HELP shard_db_commit_sync_microseconds_total Cumulative time inside marker fsync / kf-slot-sync primitives (subset of lock hold).\n");
        OUT("# TYPE shard_db_commit_sync_microseconds_total counter\n");
        OUT("shard_db_commit_sync_microseconds_total %lu\n", commit_sync_us);
        OUT("# HELP shard_db_commit_windows_total Cumulative bulk kf commit windows executed.\n");
        OUT("# TYPE shard_db_commit_windows_total counter\n");
        OUT("shard_db_commit_windows_total %lu\n", commit_windows);
        OUT("# HELP shard_db_commit_marker_publish_microseconds_total Cumulative KFM2 marker publication (write+fsync+rename+dir fsync).\n");
        OUT("# TYPE shard_db_commit_marker_publish_microseconds_total counter\n");
        OUT("shard_db_commit_marker_publish_microseconds_total %lu\n", commit_mpub_us);
        OUT("# HELP shard_db_commit_marker_publish_total Markers published (windows with >=1 active record).\n");
        OUT("# TYPE shard_db_commit_marker_publish_total counter\n");
        OUT("shard_db_commit_marker_publish_total %lu\n", commit_mpub_n);
        OUT("# HELP shard_db_commit_segment_sync_microseconds_total Cumulative segment msync+fdatasync barrier (phases P/A).\n");
        OUT("# TYPE shard_db_commit_segment_sync_microseconds_total counter\n");
        OUT("shard_db_commit_segment_sync_microseconds_total %lu\n", commit_segsync_us);
        OUT("# HELP shard_db_commit_segment_p_microseconds_total Pre-marker payload sync (P wave + D5 fallback).\n");
        OUT("# TYPE shard_db_commit_segment_p_microseconds_total counter\n");
        OUT("shard_db_commit_segment_p_microseconds_total %lu\n", commit_seg_p_us);
        OUT("# HELP shard_db_commit_segment_post_microseconds_total Post-marker segment sync (A/T waves + legacy A).\n");
        OUT("# TYPE shard_db_commit_segment_post_microseconds_total counter\n");
        OUT("shard_db_commit_segment_post_microseconds_total %lu\n", commit_seg_post_us);
        OUT("# HELP shard_db_bulk_parse_microseconds_total Bulk request phase-1 CPU (parse + bucket + pre-grow).\n");
        OUT("# TYPE shard_db_bulk_parse_microseconds_total counter\n");
        OUT("shard_db_bulk_parse_microseconds_total %lu\n", bulk_parse_us);
        OUT("# HELP shard_db_bulk_stage_microseconds_total Deferred-request REQ_STAGE wave wall time.\n");
        OUT("# TYPE shard_db_bulk_stage_microseconds_total counter\n");
        OUT("shard_db_bulk_stage_microseconds_total %lu\n", bulk_stage_us);
        OUT("# HELP shard_db_commit_index_sync_microseconds_total Cumulative per-window secondary-index flushes (phase I).\n");
        OUT("# TYPE shard_db_commit_index_sync_microseconds_total counter\n");
        OUT("shard_db_commit_index_sync_microseconds_total %lu\n", commit_idxsync_us);
        OUT("# HELP shard_db_commit_index_sync_ops_total Unique (field, idx shard) index files flushed.\n");
        OUT("# TYPE shard_db_commit_index_sync_ops_total counter\n");
        OUT("shard_db_commit_index_sync_ops_total %lu\n", commit_idxsync_n);
        OUT("# HELP shard_db_commit_marker_clear_microseconds_total Cumulative marker unlink + directory fsync (phase C).\n");
        OUT("# TYPE shard_db_commit_marker_clear_microseconds_total counter\n");
        OUT("shard_db_commit_marker_clear_microseconds_total %lu\n", commit_mclear_us);
        {
            uint64_t bh[5];
            static const char *const nm[5] = {
                "shard_db_index_verify_files_total", "shard_db_index_verify_damaged_total",
                "shard_db_index_counters_fixed_total", "shard_db_index_heals_total",
                "shard_db_index_heal_failures_total" };
            btheal_stats(bh);
            for (int i = 0; i < 5; i++) {
                OUT("# TYPE %s counter\n", nm[i]);
                OUT("%s %lu\n", nm[i], (unsigned long)bh[i]);
            }
            uint64_t b2[7];
            btheal_stats2(b2);
            OUT("# TYPE shard_db_index_heal_active gauge\nshard_db_index_heal_active %lu\n", (unsigned long)b2[0]);
            OUT("# TYPE shard_db_index_heal_degraded gauge\nshard_db_index_heal_degraded %lu\n", (unsigned long)b2[1]);
            OUT("# TYPE shard_db_index_heal_quarantines_total counter\nshard_db_index_heal_quarantines_total %lu\n", (unsigned long)b2[2]);
            OUT("# TYPE shard_db_index_heal_gate_waits_total counter\nshard_db_index_heal_gate_waits_total %lu\n", (unsigned long)b2[3]);
            OUT("# TYPE shard_db_index_heal_gate_timeouts_total counter\nshard_db_index_heal_gate_timeouts_total %lu\n", (unsigned long)b2[4]);
            OUT("# TYPE shard_db_index_heal_bitmap_quarantines_total counter\nshard_db_index_heal_bitmap_quarantines_total %lu\n", (unsigned long)b2[5]);
            OUT("# TYPE shard_db_index_heal_bitmap_heals_total counter\nshard_db_index_heal_bitmap_heals_total %lu\n", (unsigned long)b2[6]);
        }

        free(mode);
        return;
    }

    /* vacuum-check scans all objects — no dir/object needed. Snapshot
       g_dirs/g_dirs_used under g_dirs_lock once, then iterate the copy
       outside the critical section (admin command, rare; same pattern as
       the db-dirs handler above and objlock.c::dirs_copy at line 130). */
    if (mode && strcmp(mode, "vacuum-check") == 0) {
        char dirs_copy[DIRS_BUCKETS][256];
        int  used_copy[DIRS_BUCKETS];
        pthread_mutex_lock(&g_dirs_lock);
        memcpy(dirs_copy, g_dirs, sizeof(dirs_copy));
        memcpy(used_copy, g_dirs_used, sizeof(used_copy));
        pthread_mutex_unlock(&g_dirs_lock);

        OUT("[");
        int printed = 0;
        for (int di = 0; di < DIRS_BUCKETS; di++) {
            if (!used_copy[di]) continue;
            char dir_path[PATH_MAX];
            snprintf(dir_path, sizeof(dir_path), "%s/%s", g_db_root, dirs_copy[di]);
            DIR *dd = opendir_shed(dir_path);
            if (!dd) continue;
            struct dirent *de;
            while ((de = readdir(dd))) {
                if (de->d_name[0] == '.') continue;
                char obj_check[PATH_MAX];
                snprintf(obj_check, sizeof(obj_check), "%s/%s/fields.conf", dir_path, de->d_name);
                struct stat ost;
                if (stat(obj_check, &ost) != 0) continue;
                /* Build effective root for this dir */
                char eff[PATH_MAX];
                snprintf(eff, sizeof(eff), "%s/%s", g_db_root, dirs_copy[di]);
                /* Read counts (64-bit: printed values, VC-1/C-1) */
                long long count = get_live_count_ll(eff, de->d_name);
                long long deleted = get_deleted_count_ll(eff, de->d_name);
                /* Recommend vacuum when both thresholds clear:
                     deleted >= VACUUM_RECOMMEND_MIN_DELETED  (absolute floor)
                     deleted * 100 >= total * VACUUM_RECOMMEND_TOMBSTONE_PCT
                   Defaults (1000, 10%) match the pre-2026.05.2 hardcoded
                   values. Tunable via db.env. */
                int recommend = vacuum_recommended(count, deleted,
                                                   g_vacuum_recommend_min_deleted,
                                                   g_vacuum_recommend_pct);
                if (deleted > 0) {
                    OUT("%s{\"dir\":\"%s\",\"object\":\"%s\",\"count\":%lld,\"orphaned\":%lld,\"vacuum\":%s}",
                        printed ? "," : "", dirs_copy[di], de->d_name, count, deleted,
                        recommend ? "true" : "false");
                    printed++;
                }
            }
            closedir(dd);
        }
        OUT("]\n");
        free(mode);
        return;
    }

    /* reindex — walk schema.conf, optionally filtered by dir/object, and
       rebuild every index. Server-admin scope regardless of filter because
       the no-filter form crosses tenants. */
    if (mode && strcmp(mode, "reindex") == 0) {
        char *dir_f = json_obj_strdup(&req, "dir");
        char *obj_f = json_obj_strdup(&req, "object");
        const char *df = (dir_f && dir_f[0]) ? dir_f : NULL;
        const char *of = (obj_f && obj_f[0]) ? obj_f : NULL;
        if (of && !is_valid_object(of)) {
            OUT("{\"error\":\"invalid object name\"}\n");
            free(dir_f); free(obj_f); free(mode);
            return;
        }
        int composites_only = json_obj_is_true(&req, "composites_only");
        cmd_reindex(g_db_root, df, of, composites_only);
        free(dir_f); free(obj_f); free(mode);
        return;
    }

    char *dir = json_obj_strdup(&req, "dir");
    char *object = json_obj_strdup(&req, "object");

    /* shard-stats: object (and dir) are optional. When omitted, walk every
       dir/object. format="table" switches from JSON to a human ASCII table. */
    if (mode && strcmp(mode, "shard-stats") == 0 && !object) {
        char *fmt = json_obj_strdup(&req, "format");
        int as_table = (fmt && strcmp(fmt, "table") == 0);
        free(fmt);
        if (as_table) OUT("%-24s %-24s\n", "DIR", "OBJECT");
        else OUT("[");
        int printed = 0;
        /* Snapshot the dir table under g_dirs_lock (add-dir/remove-dir mutate it). */
        char (*dirs_copy)[256] = malloc(sizeof(char[DIRS_BUCKETS][256]));
        int  *used_copy = malloc(sizeof(int[DIRS_BUCKETS]));
        if (!dirs_copy || !used_copy) {
            free(dirs_copy); free(used_copy);
            OUT("{\"error\":\"out of memory\"}\n");
            free(mode); free(dir); free(object);
            return;
        }
        pthread_mutex_lock(&g_dirs_lock);
        memcpy(dirs_copy, g_dirs, sizeof(char[DIRS_BUCKETS][256]));
        memcpy(used_copy, g_dirs_used, sizeof(int[DIRS_BUCKETS]));
        pthread_mutex_unlock(&g_dirs_lock);
        for (int di = 0; di < DIRS_BUCKETS; di++) {
            if (!used_copy[di]) continue;
            if (dir && strcmp(dir, dirs_copy[di]) != 0) continue;
            char dir_path[PATH_MAX];
            snprintf(dir_path, sizeof(dir_path), "%s/%s", g_db_root, dirs_copy[di]);
            DIR *dd = opendir_shed(dir_path);
            if (!dd) continue;
            struct dirent *de;
            while ((de = readdir(dd))) {
                if (de->d_name[0] == '.') continue;
                char obj_check[PATH_MAX];
                snprintf(obj_check, sizeof(obj_check), "%s/%s/fields.conf", dir_path, de->d_name);
                struct stat ost;
                if (stat(obj_check, &ost) != 0) continue;
                if (as_table) {
                    OUT("\n%-24s %-24s\n", dirs_copy[di], de->d_name);
                    cmd_shard_stats(dir_path, de->d_name, 1);
                } else {
                    if (printed) OUT(",");
                    OUT("{\"dir\":\"%s\",\"object\":\"%s\",\"stats\":", dirs_copy[di], de->d_name);
                    cmd_shard_stats(dir_path, de->d_name, 0);
                    OUT("}");
                }
                printed++;
            }
            closedir(dd);
        }
        free(dirs_copy); free(used_copy);
        if (!as_table) OUT("]\n");
        free(mode); free(dir); free(object);
        return;
    }

    /* list-objects only needs `dir` — dispatch before the mode/dir/object
       required-field check below. Auth was checked earlier; cmd_list_objects
       emits its own dir-required error if dir is empty. */
    if (mode && strcmp(mode, "list-objects") == 0) {
        cmd_list_objects(g_db_root, dir ? dir : "");
        free(mode); free(dir); free(object);
        return;
    }

    if (!mode || !dir || !object) {
        OUT("{\"error\":\"Missing mode, dir, or object\"}\n");
        free(mode); free(dir); free(object);
        return;
    }

    /* Object names are interpolated into filesystem paths below; reject any
       traversal ("/", "..") before create-object/drop-object/restore and every
       data path build their $DB_ROOT/<dir>/<object> paths. Without this a
       tenant token could pass object:"../other/obj" and escape its tenant. */
    if (!is_valid_object(object)) {
        OUT("{\"error\":\"invalid object name (no /,\\\\, leading dot, control chars; max 255 bytes)\"}\n");
        free(mode); free(dir); free(object);
        return;
    }

    /* create-object bypasses dir validation (dir may not exist yet) */
    if (strcmp(mode, "create-object") == 0) {
        const char *stream_value=NULL,*manifest_layout=NULL;size_t stream_len=0,manifest_len=0;
        int marked_manifest=json_obj_get(&req,"declaration_layout",&manifest_layout,&manifest_len);
        if(marked_manifest&&json_obj_get(&req,"streams",&stream_value,&stream_len)){
            char expected[32];int n=snprintf(expected,sizeof(expected),"%d",slotcask_streams_for_nproc());
            if(n<1||stream_len!=(size_t)n||memcmp(stream_value,expected,stream_len)){
                OUT("{\"error\":\"imported stream count differs from this host; explicit geometry import awaits migration integration\"}\n");
                free(mode);free(dir);free(object);return;
            }
        }
        /* declaration_layout names the GRAMMAR of the request's fields strings
           (D10). "packed" and absent create a packed object; "legacy" is
           refused in every build because the layout no longer exists. */
        const char *layout_value=NULL;size_t layout_len=0;
        if(json_obj_get(&req,"declaration_layout",&layout_value,&layout_len)){
            if(layout_len==8&&!memcmp(layout_value,"\"packed\"",8)){
                /* accepted */
            }else if(layout_len==8&&!memcmp(layout_value,"\"legacy\"",8)){
                OUT("{\"error\":\"legacy layout objects can no longer be created\"}\n");
                free(mode);free(dir);free(object);return;
            }else{
                OUT("{\"error\":\"unknown declaration_layout; expected \\\"packed\\\"\"}\n");
                free(mode);free(dir);free(object);return;
            }
        }
        char *fields_j = json_obj_strdup_raw(&req, "fields");
        char *indexes_j = json_obj_strdup_raw(&req, "indexes");
        char *splits_s = json_obj_strdup(&req, "splits");
        char *max_key_s = json_obj_strdup(&req, "max_key");
        char *ine_s = json_obj_strdup(&req, "if_not_exists");
        char *sv_s = json_obj_strdup(&req, "storage_version");
        int if_not_exists = json_obj_is_true(&req, "if_not_exists") ||
                            (ine_s && strcmp(ine_s, "1") == 0);

        if (sv_s) {
            OUT("{\"error\":\"storage_version is not configurable; objects are always v2 (slotcask)\"}\n");
            free(fields_j); free(indexes_j);
            free(splits_s); free(max_key_s); free(ine_s); free(sv_s);
            free(mode); free(dir); free(object);
            return;
        }
        char *auto_key_s = json_obj_strdup(&req, "auto_key");
        /* Serialise with drop-object of the same name (lock order: objlock
           then schema.conf.lock). Keyed like drop via build_effective_root;
           the tenant dir may not exist yet, the lock is a pure key. */
        char create_eff_root[PATH_MAX];
        build_effective_root(create_eff_root, sizeof(create_eff_root), dir);
        if (objlock_wrlock(create_eff_root, object) != 0) {
            OUT("{\"error\":\"objlock_wrlock failed for create-object\"}\n");
        } else {
            cmd_create_object(g_db_root, dir, object,
                              fields_j, indexes_j,
                              splits_s ? atoi(splits_s) : 0,
                              max_key_s ? atoi(max_key_s) : 0,
                              if_not_exists,
                              auto_key_s);
            objlock_wrunlock(create_eff_root, object);
        }
        free(fields_j); free(indexes_j);
        free(splits_s); free(max_key_s); free(ine_s); free(sv_s);
        free(auto_key_s);
        free(mode); free(dir); free(object);
        return;
    }

    /* drop-object also bypasses the fields.conf pre-check below — the
       command itself handles the "not found" case (idempotent with
       if_exists:true, errors otherwise). */
    if (strcmp(mode, "drop-object") == 0) {
        char *ie_s = json_obj_strdup(&req, "if_exists");
        int if_exists = json_obj_is_true(&req, "if_exists") ||
                        (ie_s && strcmp(ie_s, "1") == 0);
        /* drop-object frees the registry entry (slotcask_registry_
           invalidate) — it needs the object wrlock like every other
           invalidate caller (objlock.c contract; truncate/vacuum get
           theirs from mode_is_schema, but drop-object returns before
           that generic take). The effective root is NOT built until the
           generic block below, so build our own — same construction and
           therefore the same (eff_root, object) lock key readers use. */
        char drop_eff_root[PATH_MAX];
        build_effective_root(drop_eff_root, sizeof(drop_eff_root), dir);
        if (objlock_wrlock(drop_eff_root, object) != 0) {
            OUT("{\"error\":\"objlock_wrlock failed for drop-object\"}\n");
            free(ie_s);
            free(mode); free(dir); free(object);
            return;
        }
        if (g_db && g_schema_wrlock_test_delay_ms > 0) {
            char marker_path[PATH_MAX];
            snprintf(marker_path, sizeof(marker_path),
                     "%s/.schema-wrlock-test-delay-%s.active",
                     drop_eff_root, object);
            FILE *mf = fopen_shed(marker_path, "w");
            if (mf) {
                fprintf(mf, "mode=drop-object\nobject=%s\n", object);
                fclose(mf);
            }
            struct timespec delay_ts = { g_schema_wrlock_test_delay_ms / 1000,
                                         (long)(g_schema_wrlock_test_delay_ms % 1000) * 1000000L };
            nanosleep(&delay_ts, NULL);
            unlink(marker_path);
        }
        cmd_drop_object(g_db_root, dir, object, if_exists);
        objlock_wrunlock(drop_eff_root, object);
        free(ie_s);
        free(mode); free(dir); free(object);
        return;
    }

    /* restore also bypasses the fields.conf pre-check — it's the recovery
       path for exactly that file going missing. cmd_restore reads the
       backup's bundled fields.conf + object.json and reinstates them
       under the object's wrlock. */
    if (strcmp(mode, "restore") == 0) {
        if (!is_valid_dir(dir)) {
            OUT_ERR_ESC("{\"error\":\"Unknown dir: %s\"}\n", dir);
            free(mode); free(dir); free(object);
            return;
        }
        char db_root_eff[PATH_MAX];
        build_effective_root(db_root_eff, sizeof(db_root_eff), dir);
        char *fromv = json_obj_strdup(&req, "from");
        int force = json_obj_is_true(&req, "force");
        /* The backup's object tokens are merged only on request (RS-2):
           a token revoked after the backup must not come back silently. */
        int restore_tokens = json_obj_is_true(&req, "restore_tokens");
        if (cmd_restore(db_root_eff, object, fromv, force) == 0 && restore_tokens)
            restore_merge_object_tokens(raw_db_root, dir, object, fromv);
        free(fromv);
        free(mode); free(dir); free(object);
        return;
    }

    if (!is_valid_dir(dir)) {
        OUT_ERR_ESC("{\"error\":\"Unknown dir: %s\"}\n", dir);
        free(mode); free(dir); free(object);
        return;
    }

    /* Build effective root: $DB_ROOT/<dir> */
    char db_root[PATH_MAX];
    build_effective_root(db_root, sizeof(db_root), dir);

    /* Validate object exists (must be created via create-object first) */
    char obj_check[PATH_MAX];
    snprintf(obj_check, sizeof(obj_check), "%s/%s/fields.conf", db_root, object);
    struct stat obj_st;
    if (stat(obj_check, &obj_st) != 0) {
        OUT("{\"error\":\"Object [%s] not found. Use create-object first.\"}\n", object);
        free(mode); free(dir); free(object);
        return;
    }

    /* shard-stats <dir> <object>: lock-free like the all-objects form. It reads
       the schema cache and pread()s kf headers only (no registry access), so it
       must not queue behind a rebuild's objlock_wrlock: diagnostics are most
       needed exactly then, and a polled request would pin a worker thread. */
    if (strcmp(mode, "shard-stats") == 0) {
        char *fmt = json_obj_strdup(&req, "format");
        cmd_shard_stats(db_root, object, fmt && strcmp(fmt, "table") == 0);
        free(fmt);
        free(mode); free(dir); free(object);
        return;
    }

    /* describe-object — reads live schema/index/count state via get_live_count,
       which opens the object's SlotcaskDb through the registry. That struct can
       be freed concurrently by a rebuild/vacuum holding objlock_wrlock, so this
       needs the same rdlock as every other read; it bypasses the generic block
       below (it returns before create/drop-object style commands would want a
       lock at all), so it takes its own. */
    if (strcmp(mode, "describe-object") == 0) {
        if (objlock_rdlock(db_root, object) != 0) {
            OUT("{\"error\":\"objlock_rdlock failed for describe-object\"}\n");
            free(mode); free(dir); free(object);
            return;
        }
        cmd_describe_object(g_db_root, dir, object);
        objlock_rdunlock(db_root, object);
        free(mode); free(dir); free(object);
        return;
    }

    /* Per-object locking: wrlock for schema/rebuild, rdlock for everything else
       (writes and reads alike). slotcask_registry_get() hands out a raw
       SlotcaskDb* with no refcounting; slotcask_registry_invalidate() (called
       by rebuild/vacuum under objlock_wrlock) frees that struct outright. Any
       code path that can reach the registry — not just writes — needs rdlock
       to keep that free from racing a concurrent dereference. Default to
       locked (fail-safe) rather than enumerating "modes that read": a mode
       added here later without a lock is a use-after-free, not a data race. */
    /* Object-scope write guards (if_match / if_no_match): resolve ONCE,
       before the lock classification, so the guard that runs is exactly
       the guard that classified the request. Explicit JSON null =
       absent; both present = rejected before any lock. */
    const char *gm = NULL, *gn = NULL;
    size_t gm_len = 0, gn_len = 0;
    int has_gm = json_obj_get(&req, "if_match", &gm, &gm_len) &&
                 !json_span_is_null(gm, gm_len);
    int has_gn = json_obj_get(&req, "if_no_match", &gn, &gn_len) &&
                 !json_span_is_null(gn, gn_len);
    if (has_gm && has_gn) {
        OUT("{\"error\":\"invalid guard criteria\"}\n");
        free(mode); free(dir); free(object); return;
    }
    char *guard_json = NULL;
    int guard_require_match = has_gm;
    if (has_gm || has_gn) {
        const char *span = has_gm ? gm : gn;
        size_t len = has_gm ? gm_len : gn_len;
        guard_json = malloc(len + 1);
        if (!guard_json) {
            OUT("{\"error\":\"guard check failed\"}\n");
            free(mode); free(dir); free(object); return;
        }
        memcpy(guard_json, span, len); guard_json[len] = '\0';
    }
    int guard_write = strcmp(mode, "insert") == 0 ||
                      strcmp(mode, "update") == 0 ||
                      strcmp(mode, "delete") == 0;
    if (guard_json && strncmp(mode, "bulk-", 5) == 0) {
        free(guard_json);
        OUT("{\"error\":\"guards are not supported on bulk operations\"}\n");
        free(mode); free(dir); free(object);
        return;
    }
    if (!guard_write) { free(guard_json); guard_json = NULL; }
    SlotcaskWriteReservation guard_res = {0};
    SlotcaskDb *guard_sdb SDB_REG_REF = NULL;
    int took_wrlock = mode_is_schema(mode);
    int took_rdlock = !took_wrlock;
    BthealGate heal_gate = {0};
btheal_regate:
    if (join_find_many) {
        join_use_many = 1;
        join_lock_n = 0;
        join_lock_objs[join_lock_n++] = object;
        for (int ji = 0; ji < join_collect_count && join_lock_n < 17; ji++) {
            if (!join_remote_exists(db_root, join_collect_names[ji])) {
                /* Never run a join over a remote we did not lock: report
                   it missing here instead of racing a concurrent create. */
                char jerr[512];
                join_errf(jerr, sizeof(jerr), "join remote object [%s] not found",
                          join_collect_names[ji]);
                OUT("{\"error\":\"%s\"}\n", jerr);
                free(guard_json);
                free(mode); free(dir); free(object);
                return;
            }
            join_lock_objs[join_lock_n++] = join_collect_names[ji];
        }
    }
    {
        const char *gate_objs[17];
        int gate_n = 0;
        if (join_use_many) for (int gi = 0; gi < join_lock_n; gi++) gate_objs[gate_n++] = join_lock_objs[gi];
        else gate_objs[gate_n++] = object;
        int grc = btheal_gate_enter(&heal_gate, dir, gate_objs, gate_n);
        if (grc != 0) {
            if (grc == 2) OUT("{\"error\":\"server shutting down\"}\n");
            else OUT("{\"error\":\"query_timeout\"}\n");
            free(guard_json);
            free(mode); free(dir); free(object);
            return;
        }
        btheal_test_dispatch_park();
    }
    if (took_wrlock) {
        if (objlock_wrlock(db_root, object) != 0) {
            OUT("{\"error\":\"objlock_wrlock failed for %s\"}\n", mode);
            free(guard_json);
            free(mode); free(dir); free(object);
            return;
        }
    } else if (took_rdlock) {
        int lrc = join_use_many
                ? objlock_rdlock_many(db_root, join_lock_objs, join_lock_n)
                : objlock_rdlock(db_root, object);
        if (lrc != 0) {
            join_use_many = 0;
            OUT("{\"error\":\"objlock_rdlock failed for %s\"}\n", mode);
            free(guard_json);
            free(mode); free(dir); free(object);
            return;
        }
    }
    /* Bitmap-escape gate: while the object's repair flag is set, refuse
       every record mutation and every schema/maintenance mode up front —
       before any segment, marker or kf change — so a failed write can
       never leave a pending window that would replay into the damaged
       bitmap at the next start. put-file/delete-file/sequence never touch
       record indexes and stay allowed, as do reads, reindex, drop-object,
       restore and backup (backup is a read-only copy an operator wants
       before reindex). */
    if ((mode_is_schema(mode) || mode_is_write(mode)) &&
        strcasecmp(mode, "put-file") != 0 && strcasecmp(mode, "delete-file") != 0 &&
        strcasecmp(mode, "sequence") != 0 &&
        strcasecmp(mode, "backup") != 0 &&
        slotcask_bmfix_object_disabled(db_root, object)) {
        OUT("{\"error\":\"object writes disabled: bitmap repair failed at startup; run reindex\"}\n");
        dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                  join_use_many, join_lock_objs, join_lock_n);
        free(guard_json);
        free(mode); free(dir); free(object);
        return;
    }
    /* Btree self-heal re-check under the lock: the object can be quarantined
       between the gate and the lock. A QUARANTINED write re-gates; a DEGRADED
       one is refused before any segment, marker or index change. */
    if (btheal_write_mode(mode)) {
        int hs = btheal_object_state(dir, object);
        if (hs == BTHEAL_QUARANTINED) {
            dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                      join_use_many, join_lock_objs, join_lock_n);
            goto btheal_regate;
        }
        if (hs == BTHEAL_DEGRADED) {
            OUT("{\"error\":\"" BTHEAL_DEGRADED_MSG "\"}\n");
            dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                      join_use_many, join_lock_objs, join_lock_n);
            free(guard_json);
            free(mode); free(dir); free(object);
            return;
        }
    }
    if (took_wrlock && g_db && g_schema_wrlock_test_delay_ms > 0) {
        /* Synchronous marker: unlike LOG_INFO (written by the async log
           thread), its presence proves the test delay has started and has
           not yet ended. The test also checks it remains present after the
           concurrent NQL response, eliminating a late-observation false pass. */
        char marker_path[PATH_MAX];
        snprintf(marker_path, sizeof marker_path,
                 "%s/.schema-wrlock-test-delay-%s.active", db_root, object);
        FILE *marker = fopen_shed(marker_path, "w");
        if (marker) {
            fprintf(marker, "mode=%s object=%s\n", mode, object);
            fclose(marker);
        }
        struct timespec delay_ts = { g_schema_wrlock_test_delay_ms / 1000,
                                      (long)(g_schema_wrlock_test_delay_ms % 1000) * 1000000L };
        nanosleep(&delay_ts, NULL);
        unlink(marker_path);
    }

    /* Shared object lock is held. Keep the registry pin and reservation
       through the existing single-write branch and common tail. */
    if (guard_json) {
        int is_write_mode = strcmp(mode, "insert") == 0 ||
                            strcmp(mode, "update") == 0 ||
                            strcmp(mode, "delete") == 0;
        if (is_write_mode && dry_run_invalid(&req, mode)) {
            /* reply printed; refuse before reserving or evaluating the guard */
            free(guard_json);
            guard_json = NULL;
            slotcask_write_reservation_end(&guard_res);
            dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                      join_use_many, join_lock_objs, join_lock_n);
            free(mode); free(dir); free(object);
            return;
        } else if (is_write_mode) {
            const char *key_span; size_t key_len;
            int key_present = json_obj_get(&req, "key", &key_span, &key_len);
            char *gkey = key_present ? req_key_dup(&req) : NULL;
            int gpass = 0;
            size_t gmatched = 0;
            /* A supplied key whose decode/allocation failed cannot become
               a fresh-key guard or accidentally match the target itself. */
            Schema guard_sc = load_schema(db_root, object);
            SlotcaskSchemaInfo guard_info = {
                .splits = guard_sc.splits, .slot_size = guard_sc.slot_size,
                .streams = guard_sc.streams,
            };
            int grc = -1;
            char *gbin = NULL; size_t gbin_len = 0;
            const char *stored_key = gkey;
            size_t stored_klen = gkey ? strlen(gkey) : 0;
            int key_valid = !key_present || gkey;
            int ak_err = 0;   /* auto_key_normalize already wrote the reply */
            if (key_valid && gkey && guard_sc.auto_key != AK_NONE) {
                if (auto_key_normalize(&guard_sc, gkey, &gbin, &gbin_len)) {
                    key_valid = 0; grc = -2; ak_err = 1;
                } else { stored_key = gbin; stored_klen = gbin_len; }
            }
            if (key_valid) {
                guard_sdb = slotcask_registry_get(db_root, object, &guard_info);
                if (guard_sdb &&
                    slotcask_write_reservation_begin(guard_sdb, &guard_res) == 0 &&
                    marker_recovery_sweep_object(db_root, guard_sdb->data_dir,
                                                 object, NULL) == 0)
                    grc = cas_guard_request(db_root, object, guard_json,
                                           stored_key, stored_klen,
                                           guard_require_match,
                                           &gpass, &gmatched);
            }
            free(gbin); free(gkey);
            int reject = 1;
            if (ak_err) {
                /* already replied by auto_key_normalize: exactly one reply line */
            } else if (grc == -2)
                OUT("{\"error\":\"invalid guard criteria\"}\n");
            else if (grc == -3)
                OUT("{\"error\":\"query_timeout\"}\n");
            else if (grc == -1)
                OUT("{\"error\":\"guard check failed\"}\n");
            else if (!gpass)
                OUT("{\"error\":\"condition_not_met\",\"guard\":\"%s\","
                    "\"matched\":%zu}\n",
                    guard_require_match ? "if_match" : "if_no_match",
                    gmatched);
            else
                reject = 0;
            free(guard_json);
            guard_json = NULL;
            if (reject) {
                slotcask_write_reservation_end(&guard_res);
                dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                          join_use_many, join_lock_objs, join_lock_n);
                free(mode); free(dir); free(object);
                return;
            }
        } else {
            /* Guards are ignored on non-write modes (documented). */
            free(guard_json);
            guard_json = NULL;
        }
    }

    if (dry_run_invalid(&req, mode)) {
        /* reply printed */
    } else if (strcmp(mode, "get") == 0) {
        char *key = req_key_dup(&req);
        char *keys = json_obj_strdup_raw(&req, "keys");
        char *fields = NULL;
        char *fmt = json_obj_strdup(&req, "format");
        char *delim = NULL;
        const char *param_err = NULL;
        int fields_bad = 0, fields_oom = 0;
        if (!json_param_format_valid(&req))
            param_err = "format must be rows, csv, or dict";
        if (!param_err && keys) {
            int delim_rc = json_param_delimiter(&req, &delim);
            if (delim_rc == -2) param_err = "out of memory";
            else if (delim_rc < 0) param_err = "delimiter must be a single character";
            else if (json_obj_get(&req, "fields", NULL, NULL))
                param_err = "fields is not supported with keys";
        } else if (!param_err) {
            fields = json_param_fields_csv(&req, &fields_bad, &fields_oom);
            if (fields_oom) param_err = "out of memory";
            else if (fields_bad)
                param_err = "fields must be a string or array of field names";
        }
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else if (keys) {
            cmd_get_multi(db_root, object, keys, fmt, delim);
        } else if (key) {
            Schema sc_chk = load_schema(db_root, object);
            char *bin = NULL; size_t blen = 0;
            const char *use_key = key;
            size_t use_klen = strlen(key);
            if (sc_chk.auto_key != AK_NONE) {
                if (auto_key_normalize(&sc_chk, key, &bin, &blen) == 0) {
                    use_key = bin; use_klen = blen;
                } else {
                    use_key = NULL;
                }
            }
            if (use_key) {
                if (fields && fields[0]) {
                    cmd_get_fields(db_root, object, use_key, use_klen, fields);
                } else {
                    cmd_get(db_root, object, use_key, use_klen);
                }
            }
            free(bin);
        } else {
            OUT("{\"error\":\"Missing key or keys\"}\n");
        }
        free(key); free(keys); free(fields); free(fmt); free(delim);
    } else if (strcmp(mode, "insert") == 0) {
        char *key = req_key_dup(&req);
        char *value = json_obj_strdup_raw(&req, "value");
        char *if_cond = json_obj_strdup_raw(&req, "if");
        int if_not_exists = json_obj_is_true(&req, "if_not_exists");
        int return_record = json_obj_is_true(&req, "return_record");
        int dry = json_obj_is_true(&req, "dry_run");
        if (!value) {
            OUT("{\"error\":\"Missing value\"}\n");
        } else {
            Schema sc_chk = load_schema(db_root, object);
            if (sc_chk.auto_key != AK_NONE) {
                /* Auto-key object — generate on omit, normalise on provide. */
                if (!key) {
                    if (if_cond) {
                        OUT("{\"error\":\"if predicate not compatible with auto-generated key\"}\n");
                    } else if (dry) {
                        /* A dry run must not consume a sequence value: no key is generated. */
                        cmd_insert_ex(db_root, object, NULL, 0, value, NULL, 1, 0, 2);
                    } else {
                        char *bin = NULL; size_t blen = 0;
                        if (auto_key_generate(&sc_chk, db_root, object, &bin, &blen) == 0) {
                            /* if_not_exists=1 ensures strict insert; AK_UUID
                               collisions are effectively impossible, AK_SEQ
                               collisions surface as condition_not_met when
                               the operator has manually inserted at/above
                               the seq watermark. */
                            cmd_insert(db_root, object, bin, blen, value, NULL, 1, return_record);
                            free(bin);
                        }
                    }
                } else {
                    char *bin = NULL; size_t blen = 0;
                    if (auto_key_normalize(&sc_chk, key, &bin, &blen) == 0) {
                        cmd_insert_ex(db_root, object, bin, blen, value, if_cond, if_not_exists, return_record, dry);
                        free(bin);
                    }
                }
            } else {
                if (key)
                    cmd_insert_ex(db_root, object, key, strlen(key), value, if_cond, if_not_exists, return_record, dry);
                else
                    OUT("{\"error\":\"Missing key or value\"}\n");
            }
        }
        free(key); free(value); free(if_cond);
    } else if (strcmp(mode, "update") == 0) {
        char *key = req_key_dup(&req);
        char *value = json_obj_strdup_raw(&req, "value");
        char *if_cond = json_obj_strdup_raw(&req, "if");
        int dry = json_obj_is_true(&req, "dry_run");
        int return_record = json_obj_is_true(&req, "return_record");
        if (!value) {
            OUT("{\"error\":\"Missing value\"}\n");
        } else if (!key) {
            OUT("{\"error\":\"Missing key for update (auto_key never fires on update)\"}\n");
        } else {
            Schema sc_chk = load_schema(db_root, object);
            if (sc_chk.auto_key != AK_NONE) {
                char *bin = NULL; size_t blen = 0;
                if (auto_key_normalize(&sc_chk, key, &bin, &blen) == 0) {
                    cmd_update(db_root, object, bin, blen, value, if_cond, dry, return_record);
                    free(bin);
                }
            } else {
                cmd_update(db_root, object, key, strlen(key), value, if_cond, dry, return_record);
            }
        }
        free(key); free(value); free(if_cond);
    } else if (strcmp(mode, "delete") == 0) {
        char *key = req_key_dup(&req);
        char *if_cond = json_obj_strdup_raw(&req, "if");
        int dry = json_obj_is_true(&req, "dry_run");
        int return_record = json_obj_is_true(&req, "return_record");
        if (!key) {
            OUT("{\"error\":\"Missing key\"}\n");
        } else {
            Schema sc_chk = load_schema(db_root, object);
            if (sc_chk.auto_key != AK_NONE) {
                char *bin = NULL; size_t blen = 0;
                if (auto_key_normalize(&sc_chk, key, &bin, &blen) == 0) {
                    cmd_delete(db_root, object, bin, blen, if_cond, dry, return_record);
                    free(bin);
                }
            } else {
                cmd_delete(db_root, object, key, strlen(key), if_cond, dry, return_record);
            }
        }
        free(key); free(if_cond);
    } else if (strcmp(mode, "exists") == 0) {
        char *key = req_key_dup(&req);
        char *keys_json = json_obj_strdup_raw(&req, "keys");
        char *fmt = json_obj_strdup(&req, "format");
        char *delim = NULL;
        const char *param_err = NULL;
        if (!json_param_format_valid(&req))
            param_err = "format must be rows, csv, or dict";
        if (!param_err && keys_json) {
            int delim_rc = json_param_delimiter(&req, &delim);
            if (delim_rc == -2) param_err = "out of memory";
            else if (delim_rc < 0) param_err = "delimiter must be a single character";
        }
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else if (keys_json) {
            cmd_exists_multi(db_root, object, keys_json, fmt, delim);
        } else if (key) {
            Schema sc_chk = load_schema(db_root, object);
            if (sc_chk.auto_key != AK_NONE) {
                char *bin = NULL; size_t blen = 0;
                if (auto_key_normalize(&sc_chk, key, &bin, &blen) == 0) {
                    cmd_exists(db_root, object, bin, blen);
                    free(bin);
                }
            } else {
                cmd_exists(db_root, object, key, strlen(key));
            }
        } else {
            OUT("{\"error\":\"Missing key or keys\"}\n");
        }
        free(key); free(keys_json); free(fmt); free(delim);
    } else if (strcmp(mode, "not-exists") == 0) {
        char *keys_json = json_obj_strdup_raw(&req, "keys");
        char *delim = NULL;
        const char *param_err = NULL;
        if (!json_param_format_valid(&req))
            param_err = "format must be rows, csv, or dict";
        if (!param_err) {
            int delim_rc = json_param_delimiter(&req, &delim);
            if (delim_rc == -2) param_err = "out of memory";
            else if (delim_rc < 0) param_err = "delimiter must be a single character";
        }
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else if (keys_json) {
            cmd_not_exists(db_root, object, keys_json);
        } else {
            OUT("{\"error\":\"Missing keys\"}\n");
        }
        free(keys_json); free(delim);
    } else if (strcmp(mode, "size") == 0) {
        cmd_size(db_root, object);
    } else if (strcmp(mode, "orphaned") == 0) {
        cmd_orphaned(db_root, object);
    } else if (strcmp(mode, "estimate-index") == 0) {
        char *spec = json_obj_strdup(&req, "spec");
        cmd_estimate_index(db_root, object, spec ? spec : "");
        free(spec);
    } else if (strcmp(mode, "count") == 0) {
        char *criteria = json_obj_strdup_raw(&req, "criteria");
        if (json_obj_is_true(&req, "explain")) {
            cmd_explain(db_root, object, criteria, NULL, 0);
        } else {
            int excl_oom = 0, excl_bad = 0;
            char *excl_csv = excluded_keys_csv(&req, &excl_oom, &excl_bad);
            ExcludedKeys excl = {0};
            if (excl_oom) {
                OUT("{\"error\":\"out of memory\"}\n");
            } else if (excl_bad) {
                OUT("{\"error\":\"excludedKeys must be a string or array of strings\"}\n");
            } else {
                excl = parse_excluded_keys(excl_csv);
                if (excl.invalid) {
                    OUT(excl.invalid == 2 ? "{\"error\":\"out of memory\"}\n"
                                          : "{\"error\":\"invalid key\"}\n");
                } else {
                    cmd_count_ex(db_root, object, criteria, &excl);
                }
            }
            free_excluded(&excl);
            free(excl_csv);
        }
        free(criteria);
    } else if (strcmp(mode, "find") == 0) {
        char *criteria = json_obj_strdup_raw(&req, "criteria");
        char *fields = json_obj_string_or_array(&req, "fields");
        int excl_oom = 0, excl_bad = 0;
        char *excl = excluded_keys_csv(&req, &excl_oom, &excl_bad);
        char *fmt = json_obj_strdup(&req, "format");
        char *delim = NULL;
        int delim_rc = json_param_delimiter(&req, &delim);
        char *join = json_obj_strdup_raw(&req, "join");
        char *ob = NULL;
        const char *ob_err = NULL;
        int ob_rc = json_param_order_by(&req, &ob, &ob_err);
        char *od = json_obj_strdup(&req, "order");
        char *cur = json_obj_strdup_raw(&req, "cursor");
        int off = 0, lim = 0, pres = 0;
        int off_rc = json_param_nonneg_int(&req, "offset", &off, &pres);
        int lim_rc = json_param_nonneg_int(&req, "limit", &lim, &pres);
        int ord_ok = json_param_order_valid(&req);
        int fmt_ok = json_param_format_valid(&req);
        const char *param_err = NULL;
        if (excl_oom) param_err = "out of memory";
        else if (off_rc == -1) param_err = "offset must be a non-negative integer";
        else if (off_rc == -2) param_err = "offset out of range";
        else if (lim_rc == -1) param_err = "limit must be a non-negative integer";
        else if (lim_rc == -2) param_err = "limit out of range";
        else if (!ord_ok) param_err = "order must be asc or desc";
        else if (!fmt_ok) param_err = "format must be rows, csv, or dict";
        else if (delim_rc == -2 || ob_rc == -2) param_err = "out of memory";
        else if (delim_rc < 0) param_err = "delimiter must be a single character";
        else if (excl_bad) param_err = "excludedKeys must be a string or array of strings";
        else if (ob_rc < 0)
            param_err = ob_err ? ob_err
                               : "order_by must not contain duplicate or empty fields";
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
            dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                                      join_use_many, join_lock_objs, join_lock_n);
            free(criteria); free(fields); free(excl); free(fmt); free(delim);
            free(join); free(ob); free(od); free(cur);
            free(mode); free(dir); free(object);
            return;
        }
        int want_total = json_obj_is_true(&req, "total");
        if (json_obj_is_true(&req, "explain")) {
            cmd_explain(db_root, object, criteria ? criteria : "[]", ob, 1);
        } else if (criteria || join) {
            cmd_find(db_root, object, criteria ? criteria : "[]",
                     off, lim, fields, excl, fmt, delim, join, ob, od, cur,
                     want_total);
        } else {
            OUT("{\"error\":\"Missing criteria\"}\n");
        }
        free(criteria); free(fields); free(excl); free(fmt); free(delim);
        free(join); free(ob); free(od); free(cur);
    } else if (strcmp(mode, "keys") == 0) {
        char *fmt = json_obj_strdup(&req, "format");
        char *delim = NULL;
        int delim_rc = json_param_delimiter(&req, &delim);
        int off = 0, lim = 0, off_pres = 0, lim_pres = 0;
        int off_rc = json_param_nonneg_int(&req, "offset", &off, &off_pres);
        int lim_rc = json_param_nonneg_int(&req, "limit", &lim, &lim_pres);
        int fmt_ok = json_param_format_valid(&req);
        const char *param_err = NULL;
        if (off_rc == -1) param_err = "offset must be a non-negative integer";
        else if (off_rc == -2) param_err = "offset out of range";
        else if (lim_rc == -1) param_err = "limit must be a non-negative integer";
        else if (lim_rc == -2) param_err = "limit out of range";
        else if (!fmt_ok) param_err = "format must be rows, csv, or dict";
        else if (delim_rc == -2) param_err = "out of memory";
        else if (delim_rc < 0) param_err = "delimiter must be a single character";
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else {
            cmd_keys(db_root, object, off, lim, fmt, delim);
        }
        free(fmt); free(delim);
    } else if (strcmp(mode, "fetch") == 0) {
        char *fields = NULL;
        char *cur = NULL;
        char *fmt = json_obj_strdup(&req, "format");
        char *delim = NULL;
        int delim_rc = json_param_delimiter(&req, &delim);
        int want_total = json_obj_is_true(&req, "total");
        int off = 0, lim = 0, off_pres = 0, lim_pres = 0;
        int off_rc = json_param_nonneg_int(&req, "offset", &off, &off_pres);
        int lim_rc = json_param_nonneg_int(&req, "limit", &lim, &lim_pres);
        int fmt_ok = json_param_format_valid(&req);
        int fmt_csv = fmt && strcmp(fmt, "csv") == 0;
        const char *cv = ""; size_t cvl = 0;
        int cursor_present = json_obj_get(&req, "cursor", &cv, &cvl);
        int cursor_null = cursor_present && json_span_is_null(cv, cvl);
        const char *param_err = NULL;
        int fields_bad = 0, fields_oom = 0;
        if (off_rc == -1) param_err = "offset must be a non-negative integer";
        else if (off_rc == -2) param_err = "offset out of range";
        else if (lim_rc == -1) param_err = "limit must be a non-negative integer";
        else if (lim_rc == -2) param_err = "limit out of range";
        else if (!fmt_ok) param_err = "format must be rows, csv, or dict";
        else if (delim_rc == -2) param_err = "out of memory";
        else if (delim_rc < 0) param_err = "delimiter must be a single character";
        else if (json_obj_get(&req, "criteria", NULL, NULL))
            param_err = "fetch does not support criteria; use find";
        else if (json_obj_get(&req, "join", NULL, NULL))
            param_err = "fetch does not support join; use find";
        else if (cursor_present && !cursor_null && fmt_csv)
            param_err = "cursor cannot be combined with format csv";
        else if (cursor_present && !cursor_null &&
                 !(cvl >= 2 && cv[0] == '"' && cv[cvl - 1] == '"'))
            param_err = "invalid cursor";
        else if (cursor_present && !(fmt_csv && cursor_null) && off > 0)
            param_err = "offset cannot be combined with cursor";
        if (!param_err) {
            fields = json_param_fields_csv(&req, &fields_bad, &fields_oom);
            if (fields_oom) param_err = "out of memory";
            else if (fields_bad)
                param_err = "fields must be a string or array of field names";
        }
        if (!param_err && cursor_present && !cursor_null) {
            char *dec = NULL; size_t dl = 0;
            errno = 0;
            if (json_unescape_string(cv + 1, cvl - 2, &dec, &dl) != 0) {
                param_err = errno == ENOMEM ? "out of memory" : "invalid cursor";
            } else if (strlen(dec) != dl) {
                free(dec);
                param_err = "invalid cursor";
            } else {
                cur = dec;
            }
        }
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else {
            cmd_fetch(db_root, object, off, lim, fields, cur, fmt, delim, want_total);
        }
        free(fields); free(cur); free(fmt); free(delim);
    } else if (strcmp(mode, "add-index") == 0) {
        char *field = json_obj_strdup(&req, "field");
        char *fields_arr = json_obj_strdup_raw(&req, "fields");
        int f = json_obj_is_true(&req, "force");
        if (fields_arr) {
            char chk_err[320];
            if (index_specs_check_batch(db_root, object, fields_arr, chk_err, sizeof(chk_err)) != 0)
                OUT_ERR_ESC("{\"error\":\"%s\"}\n", chk_err);
            else
                cmd_add_indexes(db_root, object, fields_arr, f);
        } else if (field)
            cmd_add_index(db_root, object, field, f);
        else
            OUT("{\"error\":\"Missing field or fields\"}\n");
        free(field); free(fields_arr);
    } else if (strcmp(mode, "remove-index") == 0) {
        char *field = json_obj_strdup(&req, "field");
        char *fields_arr = json_obj_strdup_raw(&req, "fields");
        if (fields_arr)
            cmd_remove_indexes(db_root, object, fields_arr);
        else if (field)
            cmd_remove_index(db_root, object, field);
        else
            OUT("{\"error\":\"Missing field or fields\"}\n");
        free(field); free(fields_arr);
    } else if (strcmp(mode, "bulk-insert") == 0) {
        char *file = json_obj_strdup(&req, "file");
        const char *records = NULL; size_t records_len = 0;
        int has_records = json_obj_get(&req, "records", &records, &records_len);
        int ifne = json_obj_is_true(&req, "if_not_exists");
        int dry = json_obj_is_true(&req, "dry_run");
        /* cmd_bulk_insert is auto-key aware end-to-end as of 2026.05.5
           — normalises provided wire keys + generates omit keys in
           batch before running the standard parallel pipeline. The
           server.c dispatcher is now a thin router. */
        if (has_records) {
            cmd_bulk_insert_span_ex(db_root, object, records, records_len, ifne, dry);
        } else if (file && !server_paths_allowed(client_ip, &req)) {
            OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
        } else if (file) {
            cmd_bulk_insert_ex(db_root, object, file, ifne, dry);
        } else {
            OUT("{\"error\":\"bulk-insert requires records or file\"}\n");
        }
        free(file);
    } else if (strcmp(mode, "bulk-insert-delimited") == 0) {
        char *file  = json_obj_strdup(&req, "file");
        /* `data` is a JSON string: decoded (\n, \t, \", \uXXXX) so the parser sees
           real newlines; a non-string or undecodable `data` is `invalid data`
           (never a silent fall-through to `file`). */
        size_t data_len = 0;
        const char *data = NULL;
        char *data_owned = NULL;
        int ifne = json_obj_is_true(&req, "if_not_exists");
        int dry = json_obj_is_true(&req, "dry_run");
        char d = ',';
        if (bulk_data_parse(&req, &data, &data_len, &data_owned) || bulk_delim_parse(&req, &d)) {
            free(data_owned);
        } else if (data) {
            cmd_bulk_insert_delimited_string_ex(db_root, object, data, data_len, d, ifne, dry);
            free(data_owned);
        } else if (file && !server_paths_allowed(client_ip, &req)) {
            OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
        } else if (file) {
            cmd_bulk_insert_delimited_ex(db_root, object, file, d, ifne, dry);
        } else {
            OUT("{\"error\":\"Missing file or data\"}\n");
        }
        free(file);
    } else if (strcmp(mode, "bulk-delete") == 0) {
        int crit = 0, lim = 0, dry = 0;
        if (bulk_req_check(&req, BK_DELETE, &crit, &lim, &dry)) {
            /* reply printed */
        } else if (crit) {
            char *crit_json = json_obj_strdup_raw(&req, "criteria");
            char *if_json = json_obj_strdup_raw(&req, "if");
            cmd_bulk_delete_criteria(db_root, object, crit_json, if_json, lim, dry);
            free(crit_json); free(if_json);
        } else {
            /* Key-list bulk delete. Inline `keys` go straight through the
               in-memory path (a JSON array of strings). */
            char *file = json_obj_strdup(&req, "file");
            char *keys = json_obj_strdup_raw(&req, "keys");
            if (keys) {
                cmd_bulk_delete_string_ex(db_root, object, keys, dry);
                /* keys ownership transferred — bulk_delete_run frees it. */
            } else if (file && !server_paths_allowed(client_ip, &req)) {
                OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
            } else if (file) {
                cmd_bulk_delete_ex(db_root, object, file, dry);
            } else {
                OUT("{\"error\":\"bulk-delete requires keys or file\"}\n");
            }
            free(file);
        }
    } else if (strcmp(mode, "bulk-update") == 0) {
        /* Shapes (exactly one selector): criteria + value (mass update), records
           (inline per-key patches), file (per-key patches from a file). A top-level
           `if` applies to every record. */
        int crit = 0, lim = 0, dry = 0;
        if (bulk_req_check(&req, BK_UPDATE, &crit, &lim, &dry)) {
            /* reply printed */
        } else if (crit) {
            char *crit_json = json_obj_strdup_raw(&req, "criteria");
            char *value = json_obj_strdup_raw(&req, "value");
            char *if_json = json_obj_strdup_raw(&req, "if");
            if (value)
                cmd_bulk_update(db_root, object, crit_json, value, if_json, lim, dry);
            else
                OUT("{\"error\":\"Missing value\"}\n");
            free(crit_json); free(value); free(if_json);
        } else {
            const char *records = NULL; size_t records_len = 0;
            int has_records = json_obj_get(&req, "records", &records, &records_len);
            char *file = json_obj_strdup(&req, "file");
            char *if_json = json_obj_strdup_raw(&req, "if");
            char *if_by_key = json_obj_strdup_raw(&req, "if_by_key");
            if (has_records)
                cmd_bulk_update_json_span_ex(db_root, object, records, records_len,
                                             if_json, if_by_key, dry);
            else if (file && !server_paths_allowed(client_ip, &req))
                OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
            else if (file)
                cmd_bulk_update_json_ex(db_root, object, file, if_json, if_by_key, dry);
            else
                OUT("{\"error\":\"bulk-update requires criteria+value, records, or file\"}\n");
            free(file); free(if_json); free(if_by_key);
        }
    } else if (strcmp(mode, "bulk-update-delimited") == 0) {
        int crit = 0, lim = 0, dry = 0;
        char *file = json_obj_strdup(&req, "file");
        size_t data_len = 0;
        const char *data = NULL;
        char *data_owned = NULL;
        char d = ',';
        if (bulk_req_check(&req, BK_UPD_DELIM, &crit, &lim, &dry) ||
            bulk_data_parse(&req, &data, &data_len, &data_owned) || bulk_delim_parse(&req, &d)) {
            /* reply printed */
        } else if (data) {
            cmd_bulk_update_delimited_string_ex(db_root, object, data, data_len, d, dry);
        } else if (file && !server_paths_allowed(client_ip, &req)) {
            OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
        } else if (file) {
            cmd_bulk_update_delimited_ex(db_root, object, file, d, dry);
        } else {
            OUT("{\"error\":\"Missing file or data\"}\n");
        }
        free(data_owned); free(file);
    } else if (strcmp(mode, "vacuum") == 0) {
        /* Optional flags: "compact":true and "splits":N route to rebuild_object;
           no flags means fast in-place tombstone reclaim. */
        int compact = 0, new_splits = 0;
        if (vacuum_parse_splits(&req, &new_splits) == 0 &&
            vacuum_parse_compact(&req, &compact) == 0)
            cmd_vacuum(db_root, object, compact, new_splits);
    } else if (strcmp(mode, "rename-field") == 0) {
        const char *ov = NULL, *nv = NULL; size_t ol = 0, nl = 0;
        int has_old = json_obj_get(&req, "old", &ov, &ol);
        int has_new = json_obj_get(&req, "new", &nv, &nl);
        size_t oldlen = 0, newlen = 0;
        char *oldn = json_obj_strdup_unescaped(&req, "old", &oldlen);
        char *newn = json_obj_strdup_unescaped(&req, "new", &newlen);
        /* An embedded NUL (\u0000) would truncate the name at the C-string boundary
           and rename a different field than the one named. */
        if ((has_old && !oldn) || (has_new && !newn) ||
            (oldn && strlen(oldn) != oldlen) || (newn && strlen(newn) != newlen))
            OUT("{\"error\":\"invalid field name\"}\n");
        else if (oldn && newn) cmd_rename_field(db_root, object, oldn, newn);
        else OUT("{\"error\":\"Missing 'old' or 'new' field name\"}\n");
        free(oldn); free(newn);
    } else if (!strcmp(mode,"add-field") || !strcmp(mode,"edit-field")) {
        char *fields_arr=json_obj_strdup_raw(&req,"fields");
        char (*lines)[MAX_FIELD_DEF]=NULL;int nlines=0;
        if(!fields_arr||typed_field_lines_parse(fields_arr,&lines,&nlines))
            OUT("{\"error\":\"Invalid field line, Duplicate field or field definition longer than limit\"}\n");
        else if(!strcmp(mode,"add-field"))cmd_add_fields(db_root,object,lines,nlines);
        else{
            int allow_rename=json_obj_is_true(&req,"allow_rename");
            char *dry_s=json_obj_strdup(&req,"dry_run");
            int dry=json_obj_is_true(&req,"dry_run")||(dry_s&&!strcmp(dry_s,"1"));
            free(dry_s);cmd_edit_fields(db_root,object,lines,nlines,allow_rename,dry);
        }
        free(lines);free(fields_arr);
    } else if (strcmp(mode, "remove-field") == 0) {
        /* fields is a JSON array of field names, e.g. ["email","age"] */
        char *fields_arr = json_obj_strdup_raw(&req, "fields");
        if (!fields_arr) { OUT("{\"error\":\"Missing 'fields' array\"}\n"); }
        else {
            char names[MAX_FIELDS][256];
            int nnames = 0;
            const char *p = fields_arr;
            while (*p && nnames < MAX_FIELDS) {
                while (*p == '[' || *p == ',' || *p == ' ' || *p == '\t') p++;
                if (*p == ']' || *p == '\0') break;
                if (*p == '"') {
                    p++;
                    const char *start = p;
                    /* honour \" inside a name; decode JSON escapes */
                    const char *end = json_raw_string_end(start);
                    char *txt = NULL;
                    size_t tl = 0;
                    if (*end == '"' && json_unescape_cstring(start, (size_t)(end - start), &txt, &tl) == 0) {
                        if (tl > 0 && tl < 256) {
                            memcpy(names[nnames], txt, tl);
                            names[nnames][tl] = '\0';
                            nnames++;
                        }
                        free(txt);
                    }
                    p = *end == '"' ? end + 1 : end;
                } else p++;
            }
            if (nnames == 0) OUT("{\"error\":\"No fields in 'fields' array\"}\n");
            else cmd_remove_fields(db_root, object, names, nnames);
            free(fields_arr);
        }
    } else if (strcmp(mode, "truncate") == 0) {
        cmd_truncate(db_root, object);
    } else if (strcmp(mode, "backup") == 0) {
        cmd_backup(db_root, object);
    } else if (strcmp(mode, "put-file") == 0) {
        /* `data` (inline base64) and `path` (server-local) are exclusive.
           Presence is keyed on the JSON member, so `"data":null` plus a
           path is an error rather than falling through to the path form. */
        const char *dval = NULL; size_t dlen = 0;
        const char *pval = NULL; size_t plen = 0;
        int has_data = json_obj_get(&req, "data", &dval, &dlen);
        char *filename = json_obj_strdup(&req, "filename");
        int if_not_exists = json_obj_is_true(&req, "if_not_exists");
        if (has_data) {
            if (!filename) {
                OUT("{\"error\":\"filename is required when uploading via data\"}\n");
            } else if (json_obj_get(&req, "path", &pval, &plen)) {
                OUT("{\"error\":\"data and path are mutually exclusive\"}\n");
            } else if (dlen < 2 || dval[0] != '"' || dval[dlen - 1] != '"') {
                /* null, numbers, booleans, arrays, objects: never decoded. */
                OUT("{\"error\":\"data must be a base64 string\"}\n");
            } else {
                /* Decode JSON escapes before the strict base64 pass so `\/`
                   and friends reach the decoder as their real bytes. A NUL
                   escape is rejected (decoded length, not strlen, is passed
                   on so nothing after it is silently dropped). */
                char *dec = NULL; size_t declen = 0;
                if (json_unescape_cstring(dval + 1, dlen - 2, &dec, &declen) != 0)
                    OUT("{\"error\":\"invalid base64\"}\n");
                else
                    cmd_put_file_b64(db_root, object, filename, dec, declen, if_not_exists);
                free(dec);
            }
        } else {
            char *path = json_obj_strdup(&req, "path");
            if (path && !server_paths_allowed(client_ip, &req)) OUT("{\"error\":\"server-local file paths require a trusted address or a global admin token; send the data inline\"}\n");
            else if (path && if_not_exists) OUT("{\"error\":\"if_not_exists is not supported with path\"}\n");
            else if (path) cmd_put_file(db_root, object, path);
            else OUT("{\"error\":\"put-file requires \\\"data\\\" (base64) or \\\"path\\\" (server-local)\"}\n");
            free(path);
        }
        free(filename);
    } else if (strcmp(mode, "get-file") == 0) {
        char *filename = json_obj_strdup(&req, "filename");
        if (filename) cmd_get_file_b64(db_root, object, filename);
        else OUT("{\"error\":\"filename is required\"}\n");
        free(filename);
    } else if (strcmp(mode, "get-file-path") == 0) {
        char *filename = json_obj_strdup(&req, "filename");
        if (filename) cmd_get_file_path(db_root, object, filename);
        else OUT("{\"error\":\"filename is required\"}\n");
        free(filename);
    } else if (strcmp(mode, "delete-file") == 0) {
        char *filename = json_obj_strdup(&req, "filename");
        if (filename) cmd_delete_file(db_root, object, filename);
        else OUT("{\"error\":\"filename is required\"}\n");
        free(filename);
    } else if (strcmp(mode, "list-files") == 0) {
        size_t pat_len = 0, pre_len = 0;
        char *pattern = json_obj_strdup_unescaped(&req, "pattern", &pat_len);
        char *prefix  = json_obj_strdup_unescaped(&req, "prefix", &pre_len);
        /* A present, non-null member that cannot be decoded (bad escape,
           out of memory) or decodes to an embedded NUL must not degrade to
           "no filter": answer an error instead. */
        int pat_bad = 0;
        {
            const char *xv; size_t xl;
            if (json_obj_get(&req, "pattern", &xv, &xl) && !(xl == 4 && !memcmp(xv, "null", 4)) &&
                (!pattern || strlen(pattern) != pat_len)) pat_bad = 1;
            if (json_obj_get(&req, "prefix", &xv, &xl) && !(xl == 4 && !memcmp(xv, "null", 4)) &&
                (!prefix || strlen(prefix) != pre_len)) pat_bad = 1;
        }
        char *match   = json_obj_strdup(&req, "match");
        /* offset/limit: absent (or limit:0) keeps the historical meaning; a
           present value must be a JSON integer or digit-only string in
           [0, INT_MAX], otherwise a wrapped atoi would return a wrong page. */
        const char *ov; size_t ol;
        const char *lv; size_t ll;
        int off = 0, lim = 0;
        int bad = 0;
        if (json_obj_get(&req, "offset", &ov, &ol) &&
            parse_nonneg_int(ov, ol, &off) != 0) bad = 1;
        if (!bad && json_obj_get(&req, "limit", &lv, &ll) &&
            parse_nonneg_int(lv, ll, &lim) != 0) bad = 2;
        /* Backward compat: bare "prefix" without explicit "match" keeps
           pre-2026.05 prefix semantics. New API is "pattern" + "match". */
        const char *pat_use = pattern ? pattern : prefix;
        const char *match_use = match ? match : "prefix";
        if (pat_bad) {
            OUT("{\"error\":\"invalid pattern\"}\n");
        } else if (bad == 1) {
            OUT("{\"error\":\"invalid offset\"}\n");
        } else if (bad == 2) {
            OUT("{\"error\":\"invalid limit\"}\n");
        } else if (*match_use && strcmp(match_use, "prefix") != 0 &&
            strcmp(match_use, "suffix") != 0 &&
            strcmp(match_use, "contains") != 0 &&
            strcmp(match_use, "glob") != 0) {
            OUT("{\"error\":\"invalid match mode (use prefix|suffix|contains|glob)\"}\n");
        } else {
            cmd_list_files(db_root, object, pat_use, match_use, off, lim);
        }
        free(pattern); free(prefix); free(match);
    } else if (strcmp(mode, "aggregate") == 0) {
        char *crit = json_obj_strdup_raw(&req, "criteria");
        char *ob   = json_obj_strdup(&req, "order_by");
        char *delim = NULL;
        int lim = 0, lim_pres = 0;
        int want_total = 0, want_explain = 0;
        int lim_rc = json_param_nonneg_int(&req, "limit", &lim, &lim_pres);
        int ord_ok = json_param_order_valid(&req);
        int fmt_ok = json_param_agg_format_valid(&req);
        int delim_rc = json_param_delimiter(&req, &delim);
        int total_rc = json_param_bool_strict(&req, "total", &want_total);
        int explain_rc = json_param_bool_strict(&req, "explain", &want_explain);
        const char *group_err = NULL;
        {
            const char *gv = NULL; size_t gl = 0;
            if (json_obj_get(&req, "group_by", &gv, &gl)) {
                char *gdup = malloc(gl + 1);
                if (!gdup) {
                    group_err = "out of memory";
                } else {
                    memcpy(gdup, gv, gl);
                    gdup[gl] = '\0';
                    if (agg_validate_group_by_json(gdup, &group_err) < 0 &&
                        !group_err)
                        group_err = "group_by must be an array of unique field names";
                    free(gdup);
                }
            }
        }
        const char *param_err = NULL;
        if (lim_rc == -1) param_err = "limit must be a non-negative integer";
        else if (lim_rc == -2) param_err = "limit out of range";
        else if (!ord_ok) param_err = "order must be asc or desc";
        else if (!fmt_ok) param_err = "format must be rows or csv";
        else if (delim_rc == -2) param_err = "out of memory";
        else if (delim_rc < 0) param_err = "delimiter must be a single character";
        else if (total_rc < 0) param_err = "total must be true or false";
        else if (explain_rc < 0) param_err = "explain must be true or false";
        else if (group_err) param_err = group_err;
        if (param_err) {
            OUT("{\"error\":\"%s\"}\n", param_err);
        } else if (want_explain) {
            cmd_explain(db_root, object, crit, ob, 0);
        } else {
            char *grp  = json_obj_strdup_raw(&req, "group_by");
            char *aggs = json_obj_strdup_raw(&req, "aggregates");
            char *hav  = json_obj_strdup_raw(&req, "having");
            char *od   = json_obj_strdup(&req, "order");
            char *fmt  = json_obj_strdup(&req, "format");
            int desc = (od && strcasecmp(od, "desc") == 0);
            cmd_aggregate(db_root, object, crit, grp, aggs, hav, ob, desc, lim,
                          fmt, delim, want_total);
            free(grp); free(aggs); free(hav);
            free(od); free(fmt);
        }
        free(delim);
        free(crit); free(ob);
    } else if (strcmp(mode, "sequence") == 0) {
        char *name = json_obj_strdup(&req, "name");
        char *action = json_obj_strdup(&req, "action");
        char *batch_s = json_obj_strdup(&req, "batch");
        char *value_s = json_obj_strdup(&req, "value");
        if (name && action)
            cmd_sequence(db_root, object, name, action, batch_s, value_s);
        else
            OUT("{\"error\":\"Missing name or action\"}\n");
        free(name); free(action); free(batch_s); free(value_s);
    } else {
        OUT("{\"error\":\"Unknown mode: %s\"}\n", mode);
    }

    slotcask_write_reservation_end(&guard_res);
    dispatch_release_objlocks(db_root, object, took_wrlock, took_rdlock,
                              join_use_many, join_lock_objs, join_lock_n);

    free(mode); free(dir); free(object);
}

/* ========== SERVER MODE (poll + thread pool) ========== */

/* Accept loop uses poll() instead of epoll for portability with macOS.
   Single listening fd + 500ms shutdown-check timeout — no benefit from
   epoll's selectivity here, and poll() is in the POSIX baseline so the
   same code runs on Linux and macOS without #ifdefs. */

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <poll.h>

/* _Atomic for both: shutdown sets server_running=0 from the signal-handler
   thread while worker threads loop on it; the stats handlers also read
   active_threads from the request thread while workers increment/decrement
   it. TSan flagged both as plain-volatile data races; relaxed everywhere
   except the stop transition where we want a release/acquire pair. */
_Atomic int server_running = 1;
_Atomic int active_threads = 0;
_Atomic int in_flight_writes = 0;    /* write/schema modes; shutdown waits for these */

ShardDb *g_shard_db_instance = NULL; /* set by cmd_server before threads spawn */

pthread_mutex_t thread_count_lock = PTHREAD_MUTEX_INITIALIZER;

/* Per-worker active client fd (indexed by worker id; -1 = idle). On SIGTERM
   the signal handler shutdown(SHUT_RDWR)s any non-idle fd so workers' fgets
   returns EOF — without this, an idle TCP/TLS client (e.g. a shard-cli holding
   the menu open) wedges pthread_join for the full 30-second stop deadline.
   shutdown() is async-signal-safe; closed/reused fds yield EBADF and are
   harmless. */
static int *g_worker_cfds = NULL;
static int  g_worker_cfds_n = 0;

/* Work queue for thread pool */
typedef struct {
    int *queue;
    int capacity;
    int head;
    int tail;
    int count;
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
} WorkQueue;

void wq_init(WorkQueue *wq, int capacity) {
    wq->queue = malloc(capacity * sizeof(int));
    wq->capacity = capacity;
    wq->head = wq->tail = wq->count = 0;
    pthread_mutex_init(&wq->lock, NULL);
    pthread_cond_init(&wq->not_empty, NULL);
    pthread_cond_init(&wq->not_full, NULL);
}

void wq_push(WorkQueue *wq, int fd) {
    pthread_mutex_lock(&wq->lock);
    while (wq->count >= wq->capacity && server_running)
        pthread_cond_wait(&wq->not_full, &wq->lock);
    if (!server_running) { pthread_mutex_unlock(&wq->lock); close(fd); return; }
    wq->queue[wq->tail] = fd;
    wq->tail = (wq->tail + 1) % wq->capacity;
    wq->count++;
    pthread_cond_signal(&wq->not_empty);
    pthread_mutex_unlock(&wq->lock);
}

int wq_pop(WorkQueue *wq) {
    pthread_mutex_lock(&wq->lock);
    while (wq->count == 0 && server_running)
        pthread_cond_wait(&wq->not_empty, &wq->lock);
    if (wq->count == 0) { pthread_mutex_unlock(&wq->lock); return -1; }
    int fd = wq->queue[wq->head];
    wq->head = (wq->head + 1) % wq->capacity;
    wq->count--;
    pthread_cond_signal(&wq->not_full);
    pthread_mutex_unlock(&wq->lock);
    return fd;
}

void wq_destroy(WorkQueue *wq) {
    /* Drain remaining connections */
    while (wq->count > 0) {
        int fd = wq->queue[wq->head];
        wq->head = (wq->head + 1) % wq->capacity;
        wq->count--;
        close(fd);
    }
    free(wq->queue);
    pthread_mutex_destroy(&wq->lock);
    /* The condition variables are deliberately not destroyed: handle_shutdown
       may still broadcast on them from a signal handler after g_wq_ready is
       cleared (check-then-use), and g_work_queue is static storage. */
}

WorkQueue g_work_queue;
/* Set once g_work_queue and g_worker_cfds are initialised, cleared before they
   are torn down: a SIGTERM during startup/teardown must not touch them. */
static atomic_int g_wq_ready;

void handle_shutdown(int sig) {
    (void)sig;
    server_running = 0;
    /* A process-directed SIGTERM may run on an idle worker, whose thread-
       local g_db has never been bound. The daemon instance is process-wide,
       so use it directly rather than the g_scan_stop TLS convenience macro. */
    if (g_shard_db_instance)
        atomic_store_explicit(&g_shard_db_instance->scan_stop, 1,
                              memory_order_relaxed);
    if (!atomic_load_explicit(&g_wq_ready, memory_order_acquire)) return;
    /* Wake all waiting workers */
    pthread_cond_broadcast(&g_work_queue.not_empty);
    pthread_cond_broadcast(&g_work_queue.not_full);
    /* Force-close any idle client connections so workers' fgets returns EOF.
       Otherwise pthread_join hangs until the client disconnects — for
       persistent TUI clients that's effectively forever. */
    for (int i = 0; i < g_worker_cfds_n; i++) {
        int fd = __atomic_load_n(&g_worker_cfds[i], __ATOMIC_ACQUIRE);
        if (fd >= 0) shutdown(fd, SHUT_RDWR);
    }
}

/* Concurrency cap: take a slot up-front; release on any return path via the
   cleanup attribute. Bounds peak query-buffer RAM at max_concurrent ×
   QUERY_BUFFER_MB regardless of how many TCP threads accept connections at
   once. Try-acquire is non-blocking — clients get an immediate retry-please
   response rather than holding the TCP thread under load. */
static int dispatch_slot(void) {
    if (slot_try_acquire() == 0) return 0;
    OUT("{\"error\":\"server at capacity\",\"max_concurrent_queries\":%d}\n",
        g_max_concurrent_queries);
    return -1;
}
static void dispatch_preparsed(const char *db_root, const char *json,
                               const JsonObj *req, const char *client_ip) {
    int slot_held __attribute__((cleanup(slot_cleanup))) = 0;
    if (dispatch_slot() != 0) return;
    slot_held = 1;
    dispatch_parsed(db_root, json, req, client_ip);
}
void dispatch_json_query(const char *raw_db_root, const char *json, const char *client_ip) {
    /* Slot first, then parse: an in-process caller does not parse without one. */
    int slot_held __attribute__((cleanup(slot_cleanup))) = 0;
    if (dispatch_slot() != 0) return;
    slot_held = 1;
    JsonObj req;
    json_parse_object(json, strlen(json), &req);
    dispatch_parsed(raw_db_root, json, &req, client_ip);
}

/* Fast process — stdout already redirected to client by worker thread */
#define FIELD_SEP "\x1F"
#define MAX_ARGS 8
void server_process_fast(const char *db_root, const char *line, const char *client_ip) {
    /* Concurrency slot for the non-JSON grammars (NQL find/count/aggregate
       and the legacy text protocol); dispatch_json_query takes its own, so
       JSON requests do not double-acquire. Released on every return path
       (AUD-CAP-1). Declared before any goto so the cleanup is always valid. */
    int slot_held __attribute__((cleanup(slot_cleanup))) = 0;
    const char *trimmed = line;
    while (*trimmed == ' ') trimmed++;
    uint64_t t0 = (g_slow_query_ms > 0) ? now_ms() : 0;
    int is_json = (*trimmed == '{');
    /* The slow log prints the request as sent; `data` may be decoded in place. */
    char sent[sizeof(((SlowQueryEntry *)0)->query)] = {0};
    if (t0 && is_json) memcpy(sent, trimmed, strnlen(trimmed, sizeof(sent) - 1));

    /* Reset any stale per-request timeout from a previous request on this
       worker thread. dispatch_json_query will overwrite it for JSON requests
       that carry "timeout_ms"; the legacy \x1F-delimited path doesn't carry
       it at all, so we just zero it here. */
    g_request_timeout_ms = 0;

    /* Detect mode early so we can track writes for graceful-shutdown drain.
       Writes must complete before the server exits; reads are safe to drop. */
    char *mode_for_write = NULL;
    JsonObj parsed;   /* set when is_json */
    if (is_json) {
        json_parse_object(trimmed, strlen(trimmed), &parsed);
        mode_for_write = json_obj_strdup(&parsed, "mode");
    } else {
        /* legacy: first field is the command */
        const char *p = trimmed;
        size_t n = 0;
        while (p[n] && p[n] != '\x1F' && p[n] != '\n' && n < 31) n++;
        mode_for_write = strndup(p, n);
    }
    int is_write = mode_for_write && (mode_is_write(mode_for_write) || mode_is_schema(mode_for_write));
    if (is_write) {
        pthread_mutex_lock(&thread_count_lock);
        in_flight_writes++;
        pthread_mutex_unlock(&thread_count_lock);
    }

    if (!is_json) {
        if (slot_try_acquire() == 0) {
            slot_held = 1;
        } else {
            OUT("{\"error\":\"server at capacity\",\"max_concurrent_queries\":%d}\n",
                g_max_concurrent_queries);
            goto timing;
        }
    }

    /* NQL path: first char is f/c/a (find/count/aggregate), not '{' or '\x1F' */
    if (!is_json && (trimmed[0]=='f' || trimmed[0]=='c' || trimmed[0]=='a') &&
        !strchr(trimmed, '\x1F')) {
        dispatch_nql_query(db_root, trimmed, client_ip);
        goto timing;
    }

    if (is_json) {
        dispatch_preparsed(db_root, trimmed, &parsed, client_ip);
        /* Caller (worker loop) does the single fflush after writing the
           \0\n separator — leaving the response body in g_out's stdio
           buffer here lets the body, terminator, and separator coalesce
           into one write() syscall. */
        goto timing;
    }

    /* Legacy \x1F protocol. It carries no token field, so it can only be
       authenticated by the peer address: trusted IPs (loopback unless
       DISABLE_LOCALHOST_TRUST, plus allowed_ips.conf) only. Every other
       peer must use the JSON grammar with a token. */
    if (!is_ip_trusted(client_ip)) {
        LOG_AUDIT(LOG_SUB_AUTH, "AUTH failed: ip=%s legacy text protocol from an untrusted address", client_ip);
        OUT("{\"error\":\"auth failed\"}\n");
        goto timing;
    }
    char *args[MAX_ARGS];
    char linecopy[MAX_LINE * 2];
    strncpy(linecopy, line, sizeof(linecopy) - 1);
    linecopy[sizeof(linecopy) - 1] = '\0';

    int nargs = 0;
    char *_tok_save = NULL; char *tok = strtok_r(linecopy, FIELD_SEP, &_tok_save);
    while (tok && nargs < MAX_ARGS) {
        args[nargs++] = tok;
        tok = strtok_r(NULL, FIELD_SEP, &_tok_save);
    }
    /* Pad with empty strings */
    for (int i = nargs; i < MAX_ARGS; i++) args[i] = "";

    const char *cmd = args[0];
    const char *dir_arg = args[1];
    const char *object = args[2];
    const char *arg1 = args[3];
    const char *arg2 = args[4];
    const char *arg3 = args[5];
    const char *arg4 = args[6];

    /* Validate dir. Must `goto timing;` (not bare return) so is_write's
       in_flight_writes++ at the top is paired with the matching decrement;
       otherwise errored writes leak the counter and `stop` waits 30s for
       phantom drains. */
    if (!is_valid_dir(dir_arg)) {
        OUT("{\"error\":\"Unknown dir: %s\"}\n", dir_arg);
        goto timing;
    }
    char eff_root[PATH_MAX];
    build_effective_root(eff_root, sizeof(eff_root), dir_arg);

    /* Validate object exists — every fast-path command operates on a created object.
       Without this, missing objects reach cmd_insert/cmd_get/... and null-deref on
       the schema, killing the worker thread. */
    if (!object || !object[0]) {
        OUT("{\"error\":\"object is required\"}\n");
        goto timing;
    }
    if (!is_valid_object(object)) {
        OUT("{\"error\":\"invalid object name (no /,\\\\, leading dot, control chars; max 255 bytes)\"}\n");
        goto timing;
    }
    char obj_check[PATH_MAX];
    snprintf(obj_check, sizeof(obj_check), "%s/%s/fields.conf", eff_root, object);
    struct stat obj_st;
    if (stat(obj_check, &obj_st) != 0) {
        OUT("{\"error\":\"Object [%s] not found. Use create-object first.\"}\n", object);
        fflush(g_out);
        goto timing;
    }

    /* All args are \x1F separated:
       get\x1Fdir\x1Fobj\x1Fkey
       insert\x1Fdir\x1Fobj\x1Fkey\x1Fvalue
       delete\x1Fdir\x1Fobj\x1Fkey
       exists\x1Fdir\x1Fobj\x1Fkey
       size\tobj
       find\tobj\tcriteria\toffset\tlimit\tfields
       keys\tobj\toffset\tlimit
       fetch\tobj\toffset\tlimit\tfields
       add-index\tobj\tfield\t-f
       remove-index\tobj\tfield
       bulk-insert\tobj\tfile
       bulk-delete\tobj\tfile
       vacuum\tobj / truncate\tobj / backup\tobj
       put-file\tobj\tpath / get-file-path\tobj\tfilename
    */
    /* Per-object locking for this dispatch — same policy as JSON mode.
       Exception: "restore" self-locks — cmd_restore takes the object's
       wrlock internally (the JSON restore branch likewise dispatches
       before the generic take and takes no outer lock). restore is not
       in mode_is_schema, so classifying it as !fast_wr would rdlock here
       and then read-to-write-upgrade inside cmd_restore — a self-deadlock
       on the same rwlock. */
    int fast_restore = strcasecmp(cmd, "restore") == 0;
    int fast_wr = mode_is_schema(cmd);
    int fast_rd = !fast_wr && !fast_restore;
    BthealGate fast_gate = {0};
btheal_fast_regate:
    if (!fast_restore) {
        const char *gate_obj = object;
        int grc = btheal_gate_enter(&fast_gate, dir_arg, &gate_obj, 1);
        if (grc != 0) {
            OUT(grc == 2 ? "Error: server shutting down\n" : "Error: query_timeout\n");
            goto timing;
        }
    }
    if (fast_wr) {
        if (objlock_wrlock(eff_root, object) != 0) {
            OUT("Error: lock unavailable\n");
            goto timing;
        }
    } else if (fast_rd) {
        if (objlock_rdlock(eff_root, object) != 0) {
            OUT("Error: lock unavailable\n");
            goto timing;
        }
    }

    /* Bitmap-escape gate (text path): the same up-front refusal as the JSON
       dispatch. The closed set of text-path record mutations is insert,
       delete, bulk-insert, bulk-delete (there is no text update); sequence,
       put-file, get-file-path, restore and backup stay allowed. */
    if (!fast_restore && strcasecmp(cmd, "backup") != 0 &&
        (fast_wr || strcasecmp(cmd, "insert") == 0 ||
         strcasecmp(cmd, "delete") == 0 ||
         strcasecmp(cmd, "bulk-insert") == 0 ||
         strcasecmp(cmd, "bulk-delete") == 0) &&
        slotcask_bmfix_object_disabled(eff_root, object)) {
        OUT("Error: object writes disabled: bitmap repair failed at startup; run reindex\n");
        if (fast_wr) objlock_wrunlock(eff_root, object);
        else if (fast_rd) objlock_rdunlock(eff_root, object);
        goto timing;
    }

    /* Btree self-heal re-check under the lock (text path). */
    if (!fast_restore && btheal_write_mode(cmd)) {
        int hs = btheal_object_state(dir_arg, object);
        if (hs != BTHEAL_NONE) {
            if (fast_wr) objlock_wrunlock(eff_root, object);
            else if (fast_rd) objlock_rdunlock(eff_root, object);
            if (hs == BTHEAL_QUARANTINED) goto btheal_fast_regate;
            OUT("Error: " BTHEAL_DEGRADED_MSG "\n");
            goto timing;
        }
    }

    if (strcasecmp(cmd, "get") == 0) {
        cmd_get(eff_root, object, arg1, strlen(arg1));
    } else if (strcasecmp(cmd, "insert") == 0) {
        cmd_insert(eff_root, object, arg1, strlen(arg1), arg2, NULL, 0, 0);
    } else if (strcasecmp(cmd, "delete") == 0) {
        cmd_delete(eff_root, object, arg1, strlen(arg1), NULL, 0, 0);
    } else if (strcasecmp(cmd, "size") == 0) {
        cmd_size(eff_root, object);
    } else if (strcasecmp(cmd, "orphaned") == 0) {
        cmd_orphaned(eff_root, object);
    } else if (strcasecmp(cmd, "exists") == 0) {
        cmd_exists(eff_root, object, arg1, strlen(arg1));
    } else if (strcasecmp(cmd, "keys") == 0) {
        cmd_keys(eff_root, object, arg1[0] ? atoi(arg1) : 0, arg2[0] ? atoi(arg2) : 0, NULL, NULL);
    } else if (strcasecmp(cmd, "fetch") == 0) {
        /* fetch\tobj\toff\tlim\tfields */
        cmd_fetch(eff_root, object, arg1[0] ? atoi(arg1) : 0,
                  arg2[0] ? atoi(arg2) : 0, arg3[0] ? arg3 : NULL, NULL, NULL, NULL, 0);
    } else if (strcasecmp(cmd, "find") == 0) {
        /* find\tobj\tcriteria\toff\tlim\tfields (excludedKeys/join/order_by via JSON mode only) */
        cmd_find(eff_root, object, arg1,
                 arg2[0] ? atoi(arg2) : 0, arg3[0] ? atoi(arg3) : 0,
                 arg4[0] ? arg4 : NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 0);
    } else if (strcasecmp(cmd, "backup") == 0) {
        cmd_backup(eff_root, object);
    } else if (strcasecmp(cmd, "restore") == 0) {
        /* The text path has no authentication and deliberately does not merge restored tokens (JSON restore does). */
        /* restore\tobj\tfrom[\t--force] */
        int force = (arg2[0] && strcmp(arg2, "--force") == 0);
        cmd_restore(eff_root, object, arg1[0] ? arg1 : NULL, force);
    } else if (strcasecmp(cmd, "add-index") == 0) {
        int force = (arg2[0] && strcmp(arg2, "-f") == 0);
        cmd_add_index(eff_root, object, arg1, force);
    } else if (strcasecmp(cmd, "remove-index") == 0) {
        cmd_remove_index(eff_root, object, arg1);
    } else if (strcasecmp(cmd, "bulk-insert") == 0) {
        cmd_bulk_insert(eff_root, object, arg1[0] ? arg1 : NULL, 0);
    } else if (strcasecmp(cmd, "bulk-delete") == 0) {
        cmd_bulk_delete(eff_root, object, arg1[0] ? arg1 : NULL);
    } else if (strcasecmp(cmd, "vacuum") == 0) {
        /* Legacy fast path always does fast in-place vacuum; JSON mode carries the flags. */
        cmd_vacuum(eff_root, object, 0, 0);
    } else if (strcasecmp(cmd, "truncate") == 0) {
        cmd_truncate(eff_root, object);
    } else if (strcasecmp(cmd, "put-file") == 0) {
        cmd_put_file(eff_root, object, arg1);
    } else if (strcasecmp(cmd, "get-file-path") == 0) {
        cmd_get_file_path(eff_root, object, arg1);
    } else if (strcasecmp(cmd, "sequence") == 0) {
        /* sequence\tobj\tname\taction[\tbatch] */
        cmd_sequence(eff_root, object, arg1, arg2, arg3[0] ? arg3 : NULL, arg3[0] ? arg3 : NULL);
    } else {
        OUT("Error: Unknown command: %s\n", cmd);
    }

    if (fast_wr) objlock_wrunlock(eff_root, object);
    else if (fast_rd) objlock_rdunlock(eff_root, object);

    fflush(stdout); fflush(stderr);

timing:
    if (is_write) {
        pthread_mutex_lock(&thread_count_lock);
        in_flight_writes--;
        pthread_mutex_unlock(&thread_count_lock);
    }
    free(mode_for_write);

    if (g_slow_query_ms > 0) {
        uint64_t dt = now_ms() - t0;
        if (dt > (uint64_t)g_slow_query_ms) {
            char *mode = NULL, *dir_s = NULL, *obj_s = NULL;
            if (is_json) {
                mode  = json_obj_strdup(&parsed, "mode");
                dir_s = json_obj_strdup(&parsed, "dir");
                obj_s = json_obj_strdup(&parsed, "object");
            }
            log_slow_query(mode ? mode : (is_json ? "" : "legacy"),
                           dir_s ? dir_s : "",
                           obj_s ? obj_s : "",
                           is_json ? sent : trimmed,
                           (uint32_t)dt);
            free(mode); free(dir_s); free(obj_s);
        }
    }
}

/* Worker thread — pulls connections from work queue */
typedef struct {
    char db_root[PATH_MAX];
    int id;
} WorkerArg;

/* Socket-level read/write timeouts: a worker serves one connection for its
   whole life, so without them idle or half-open peers pin every worker
   (AUD-CONN-1). sec == 0 leaves the socket blocking. */
static void set_conn_timeouts(int fd, int sec) {
    struct timeval tv = { .tv_sec = sec > 0 ? sec : 0, .tv_usec = 0 };   /* 0 = no timeout */
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

/* A request this long leaves its pages resident. The connection's buffer is
   replaced after the next shorter request, so back-to-back long requests do not
   fault it in again each time. */
#define CONN_BUF_RELEASE_LEN (1 << 20)

/* mmap, not malloc: glibc may keep a freed malloc block resident. Huge pages
   are off for the head so a small request costs 4 KiB, not 2 MiB. */
static char *conn_buf_map(size_t cap) {
    char *p = mmap(NULL, cap, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (p == MAP_FAILED) return NULL;
#ifdef MADV_NOHUGEPAGE
    size_t head = cap < ((size_t)2 << 20) ? cap : ((size_t)2 << 20);
    (void)madvise(p, head, MADV_NOHUGEPAGE);
#endif
    return p;
}

void *worker_thread(void *arg) {
    WorkerArg *wa = (WorkerArg *)arg;

    while (server_running) {
        int cfd = wq_pop(&g_work_queue);
        if (cfd < 0) break;

        /* Register so handle_shutdown can shutdown(SHUT_RDWR) this fd on
           SIGTERM, unblocking our fgets if the client is idle. */
        __atomic_store_n(&g_worker_cfds[wa->id], cfd, __ATOMIC_RELEASE);

        pthread_mutex_lock(&thread_count_lock);
        active_threads++;
        pthread_mutex_unlock(&thread_count_lock);

        /* Bind thread-local g_db to the server-wide instance so all
           g_* macros work during request dispatch. */
        g_db = g_shard_db_instance;

        /* Get client IP for auth decisions */
        struct sockaddr_in peer_addr;
        socklen_t peer_len = sizeof(peer_addr);
        char client_ip[INET_ADDRSTRLEN] = "0.0.0.0";   /* never a trusted address */
        if (getpeername(cfd, (struct sockaddr *)&peer_addr, &peer_len) != 0 ||
            !inet_ntop(AF_INET, &peer_addr.sin_addr, client_ip, sizeof(client_ip))) {
            /* No peer address means no way to apply IP trust: drop the connection. */
            __atomic_store_n(&g_worker_cfds[wa->id], -1, __ATOMIC_RELEASE);
            close(cfd);
            pthread_mutex_lock(&thread_count_lock);
            active_threads--;
            pthread_mutex_unlock(&thread_count_lock);
            continue;
        }
        /* TLS handshake gets its own (short) timeout; the idle timeout takes
           over once the session is up (or immediately for plain sockets). */
        set_conn_timeouts(cfd, g_tls_enable ? g_handshake_timeout_sec : g_idle_timeout_sec);

        /* Per-connection streams — TLS wraps SSL via tls_fopen (one FILE*
           in r+ mode; reads and writes share the same SSL session); plain
           mode uses dup + two fdopen handles, as before. */
        int out_fd = -1;
        FILE *cf = NULL, *out = NULL;
        if (g_tls_enable) {
            SSL *ssl = tls_accept(cfd);
            if (ssl) set_conn_timeouts(cfd, g_idle_timeout_sec);
            if (!ssl) {
                /* Handshake failed — drop the connection silently (logged in tls.c). */
                __atomic_store_n(&g_worker_cfds[wa->id], -1, __ATOMIC_RELEASE);
                close(cfd);
                pthread_mutex_lock(&thread_count_lock);
                active_threads--;
                pthread_mutex_unlock(&thread_count_lock);
                continue;
            }
            cf = tls_fopen(ssl);
            if (!cf) {
                __atomic_store_n(&g_worker_cfds[wa->id], -1, __ATOMIC_RELEASE);
                tls_close(ssl, cfd);
                pthread_mutex_lock(&thread_count_lock);
                active_threads--;
                pthread_mutex_unlock(&thread_count_lock);
                continue;
            }
            out = cf;  /* same handle for both directions */
        } else {
            out_fd = dup(cfd);  /* separate fd for writing */
            out = (out_fd >= 0) ? fdopen(out_fd, "w") : NULL;
            cf = fdopen(cfd, "r");
        }
        if (cf && out) {
            g_out = out;  /* thread-local: all OUT()/fprintf(g_out,...) goes to this client */
            int buf_size = g_max_request_size > 0 ? g_max_request_size : MAX_LINE;
            char *line = conn_buf_map((size_t)buf_size);
            int big = 0, dirty = 0;
            if (!line)
                LOG_WARN(LOG_SUB_SERVER, "request buffer map failed; closing connection");
            for (;;) {
                if (dirty && !big) {
                    /* Nothing points into the buffer between requests. */
                    munmap(line, (size_t)buf_size);
                    line = conn_buf_map((size_t)buf_size);
                    dirty = 0;
                    if (line)
                        LOG_DEBUG(LOG_SUB_SERVER, "request buffer released");
                    else
                        LOG_WARN(LOG_SUB_SERVER, "request buffer remap failed; closing connection");
                }
                if (!line || !fgets(line, buf_size, cf)) break;
                /* A read timeout (idle or slow peer) or socket error leaves the
                   FILE in the error state with at most a partial line: drop the
                   connection without executing the fragment. */
                if (ferror(cf)) break;
                /* Check for oversized request: fgets filled buffer without finding newline */
                int len = strlen(line);
                big = len >= CONN_BUF_RELEASE_LEN;
                dirty |= big;
                if (len > 0 && line[len - 1] != '\n' && len >= buf_size - 1) {
                    /* Drain the rest of this oversized line */
                    int c;
                    while ((c = fgetc(cf)) != EOF && c != '\n');
                    OUT("{\"error\":\"Request too large (max %d bytes)\"}\n", buf_size - 1);
                    /* Emit command separator (\0\n) so the client read loop unblocks. */
                    fputc('\0', g_out);
                    fputc('\n', g_out);
                    fflush(g_out);
                    continue;
                }
                if (len > 0 && line[len - 1] == '\n') line[len - 1] = '\0';
                if (line[0] == '\0') continue;
                if (strcasecmp(line, "QUIT") == 0) break;

                if (!server_running) {
                    OUT("{\"error\":\"Server shutting down\"}\n");
                    fputc('\0', g_out);
                    fputc('\n', g_out);
                    fflush(g_out);
                    break;
                }

                t_response_abort = 0;
                t_find_timeout_after_rows = 0;
                t_request_writable = 1;   /* `line` is overwritten by the next fgets */
                server_process_fast(wa->db_root, line, client_ip);
                t_request_writable = 0;
                if (t_response_abort) {
                    /* CSV find timed out after at least one row: no frame
                       separator, close the connection so the client sees
                       an incomplete frame instead of a valid CSV body. */
                    t_response_abort = 0;
                    t_find_timeout_after_rows = 0;
                    fflush(g_out);
                    break;
                }
                /* Single fflush per response: the response body, the \0
                   terminator, and the \n separator all share the FILE*
                   buffer and reach the kernel in one write() syscall.
                   server_process_fast no longer fflushes internally. */
                fputc('\0', g_out);
                fputc('\n', g_out);
                fflush(g_out);
            }
            if (line) munmap(line, (size_t)buf_size);
            g_out = stdout;  /* restore for safety */
            /* Clear the registered fd BEFORE fclose so handle_shutdown can't
               race a kernel-reused fd number. */
            __atomic_store_n(&g_worker_cfds[wa->id], -1, __ATOMIC_RELEASE);
            fclose(cf);                  /* closes cfd; in TLS mode, runs SSL_shutdown + SSL_free */
            if (out != cf) fclose(out);  /* plain mode: close the duped write fd too */
        } else {
            /* Only reachable when plain-mode fdopen failed; TLS path already
               continue'd on tls_fopen failure above. */
            __atomic_store_n(&g_worker_cfds[wa->id], -1, __ATOMIC_RELEASE);
            if (out) fclose(out); else if (out_fd >= 0) close(out_fd);
            if (cf) fclose(cf); else close(cfd);
        }

        pthread_mutex_lock(&thread_count_lock);
        active_threads--;
        pthread_mutex_unlock(&thread_count_lock);
    }

    free(wa);
    return NULL;
}

void write_pid_file(const char *db_root, int port) {
    (void)db_root;
    char pidpath[PATH_MAX];
    snprintf(pidpath, sizeof(pidpath), "%s/shard-db.pid", g_log_dir);
    FILE *f = fopen_shed(pidpath, "w");
    if (f) { fprintf(f, "%d\n%d\n", getpid(), port); fclose(f); }
}

void remove_pid_file(const char *db_root) {
    (void)db_root;
    char pidpath[PATH_MAX];
    snprintf(pidpath, sizeof(pidpath), "%s/shard-db.pid", g_log_dir);
    unlink(pidpath);
}

/* Background auto-vacuum thread.
 *
 * Wakes every g_auto_vacuum_interval_sec, walks every (dir, object), and
 * runs plain `vacuum` on objects that meet the same thresholds the
 * `vacuum-check` recommendation uses (g_vacuum_recommend_pct,
 * g_vacuum_recommend_min_deleted). Single source of truth for "needs
 * vacuum?" — auto-vacuum and manual vacuum-check agree by construction.
 *
 * NEVER auto-runs --compact or --splits: both need the exclusive objlock
 * for an extended rebuild window. Plain vacuum is in-place flag-flip,
 * cheap enough to fire on a polling cadence without surprising operators.
 *
 * Sleep is sliced into 1-second chunks so SIGTERM (server_running=0) is
 * noticed within a second between ticks. Joined (not detached) on
 * shutdown — see cmd_server's shutdown sequence: a vacuum already in
 * flight when SIGTERM arrives is allowed to finish before cache teardown
 * proceeds, closing a use-after-free race against kfcache_shutdown().
 */
typedef struct {
    char db_root[PATH_MAX];
} AutoVacuumArg;

/* Startup warmup — drives the daemon's userspace caches into "warm
   enough that the first user query is O(1)" state. See config.c
   (g_warmup_mode) for the mode knob (async/sync/off).

   Two distinct populations:

   1. Slotcask: load_schema + slotcask_registry_get + per-shard
      kfcache_acquire(reader) on every (dir, object).  This is the
      load-bearing part:
        - registry_get triggers slotcask_open which eagerly opens +
          mmaps every stream's file_000 (so the first insert path
          doesn't race the create path through segcache).
        - kfcache_acquire mmaps + caches the kf shard; touching
          hdr->total faults the first page in, so subsequent
          slotcask_sum_kf_totals calls (bare count + size) hit a
          cached mmap + already-resident page.  Pre-fix, this
          function did open + pread + close per shard (256 cold
          syscalls per bare count = ~10s on 256-split objects).

   2. Indexes (.idx / .bm / .tg): byte-read first 4 KB to populate the
      OS page cache.  No userspace cache populate here — bt_cache and
      bm_cache populate lazily on first use, and that lazy mmap is
      cheap once the OS page cache is warm.  Stream seg files (.dat
      under data/streams/) are deliberately NOT touched: they can be
      GBs on populated objects and warming them all evicts hotter
      index pages.

   Phasing: phase 1 walks the dir tree serially on this thread (cheap
   mmap-only operations: schema load + registry get + readdir) and
   collects every kf shard and every index file into two flat task
   arrays.  Phase 2 fans the kf shard tasks out through the global
   parallel pool.  Phase 3 does the same for index files.  Per-shard
   /per-file granularity gives thousands-wide fan-out on installs
   with few but large objects (e.g. one 256-split table → 256 cold
   page-faults that the disk's NCQ can pipeline). */
typedef struct {
    char db_root[PATH_MAX];
    int callback_grace_ms;
} WarmupArg;

/* Phase-1 setup for one (dir, object) — schema load + slotcask
   registry populate.  Returns the per-object SlotcaskDb* on success
   (caller fans out per-shard kfcache work over sdb->num_shards) or
   NULL if the object is missing/invalid.  The returned pointer is
   owned by the slotcask registry and lives until shutdown — callers
   that stash work for later (phase 2/3) must not carry this pointer
   (or the SlotcaskSchemaInfo used to obtain it) across that gap: both
   can go stale if a wrlock-held rebuild runs entirely within the gap,
   and reusing stale info on a registry miss would reopen the object
   with the wrong shape. Phase 2/3 must reload the schema fresh under
   its own lock and re-resolve via the registry instead (see
   WarmupKfTask / warmup_kf_task_fn). */
static SlotcaskDb *warmup_object_open(const char *db_root,
                                      const char *dir, const char *obj) {
    char eff[PATH_MAX];
    int n = snprintf(eff, sizeof(eff), "%s/%s", db_root, dir);
    if (n <= 0 || (size_t)n >= sizeof(eff)) return NULL;

    /* fields.conf gate — only proceed for real objects */
    char obj_check[PATH_MAX];
    int m = snprintf(obj_check, sizeof(obj_check), "%s/%s/fields.conf", eff, obj);
    if (m <= 0 || (size_t)m >= sizeof(obj_check)) return NULL;
    struct stat ost;
    if (stat(obj_check, &ost) != 0) return NULL;

    /* schema cache populate (load_schema is internally cached) */
    Schema sch = load_schema(eff, obj);
    if (sch.splits <= 0) {
        LOG_WARN(LOG_SUB_WARMUP, "warmup_object_open: load_schema returned invalid splits=%d for %s/%s; skipping warmup", sch.splits, dir, obj);
        return NULL;
    }

    /* registry + eager seg_000 mmap per stream */
    SlotcaskSchemaInfo info = {
        .splits = sch.splits,
        .slot_size = sch.slot_size,
        .streams = sch.streams,
    };
    SlotcaskDb *sdb = slotcask_registry_get(eff, obj, &info);
    if (!sdb) {
        LOG_WARN(LOG_SUB_WARMUP, "warmup_object_open: slotcask_registry_get failed for %s/%s; skipping warmup", eff, obj);
        return NULL;
    }
    return sdb;
}

static int warmup_touch_file(const char *path) {
    int fd = open_shed(path, O_RDONLY);
    if (fd < 0) {
        LOG_WARN(LOG_SUB_WARMUP, "warmup_touch_file: open(%s) failed: errno=%d (%s)", path, errno, strerror(errno));
        return -1;
    }
    /* Hint to the kernel: pre-fault this file's pages. Linux-only —
       macOS has F_RDADVISE/fcntl as an equivalent but the synchronous
       first-page read below is what actually guarantees residency
       anyway, so the macOS path skips the hint. The kernel still does
       its own read-ahead heuristics on a sequential file open. */
#ifdef __linux__
    posix_fadvise(fd, 0, 4096, POSIX_FADV_WILLNEED);
#endif
    /* Force the first page in synchronously so subsequent lookups don't
       page-fault. One page (~4 KB) is enough for every header-driven
       lookup (kf 24-byte header, btree root, bitmap dict, trigram root). */
    char buf[4096];
    ssize_t r = read(fd, buf, sizeof(buf));
    (void)r;
    close(fd);
    return 0;
}

/* Per-shard kfcache prime task — mmaps the kf shard via kfcache and
   forces its first page resident.  One task per kf shard so the pool
   gets thousands-wide fan-out instead of per-object granularity.
   eff/obj are copied (not pointed-to): tasks outlive the per-object
   collection loop that creates them (kf_tasks is a realloc()-growable
   array), and warmup_kf_task_fn dereferences them from a pool thread
   holding no lock of its own.

   Nothing about the object's shape (schema/registry pointer) is carried
   across that gap: phase 1 walks the *entire* db_root tree before phase
   2 dispatches a single task, so an object collected early can sit
   queued for the whole rest of that walk — easily long enough for a
   concurrent vacuum/rebuild to invalidate+free that object's SlotcaskDb,
   and even change its splits/streams/slot_size, in between. A captured
   pointer can't detect that, and reusing phase-1-captured schema info on
   a registry miss would silently reopen the object with the WRONG shape
   (rebuild_object_v2 invalidates the registry but never repopulates it —
   see query_find.c, the wrlock-held invalidate calls around commit — so
   the first registry_get to run after a rebuild is always the one whose
   info determines the reopened shape). So warmup_kf_task_fn reloads the
   schema itself, fresh, under its own objlock_try_rdlock (skips the shard if a
   writer is active; see warmup_kf_task_fn): that lock is
   mutually exclusive with the rebuild's wrlock (held across both the
   schema.conf rewrite and the registry invalidate), so the reload always
   sees either the pre-rebuild or fully-post-rebuild schema, never a
   stale/torn one. See docs/plans/2026-07-15-auto-reshard-shutdown-race.md
   ("the warmup thread is now in scope") and
   docs/plans/2026-07-20-warmup-kftask-stale-sdb-uaf.md for the UAF this closes. */
typedef struct {
    int shard_idx;
    _Atomic int *kf_count;
    char eff[PATH_MAX];
    char obj[256];
} WarmupKfTask;

static void *warmup_kf_task_fn(void *arg) {
    WarmupKfTask *t = (WarmupKfTask *)arg;
    if (!server_running) return NULL;

    /* Test-only: widen the queued-but-not-yet-locking window with NO lock
       held, so a regression test can let a rebuild/vacuum fully acquire
       and release its wrlock before this task ever attempts objlock_rdlock
       -- the no-overlap case test_warmup_vacuum_race.c doesn't cover
       (that test's delay is held *inside* the rdlock, which itself blocks
       the vacuum rather than letting it run to completion first). */
    if (g_db && g_warmup_test_prelock_delay_ms > 0) {
        LOG_INFO(LOG_SUB_WARMUP, "WARMUP-PRELOCK-TEST-DELAY: shard_idx=%d starting", t->shard_idx);
        struct timespec prelock_ts = { g_warmup_test_prelock_delay_ms / 1000,
                                        (long)(g_warmup_test_prelock_delay_ms % 1000) * 1000000L };
        nanosleep(&prelock_ts, NULL);
    }

    /* Hold the object's rdlock across the schema reload, the registry
       re-resolve, and the field copy — this is what a concurrent
       vacuum's wrlock (taken before the schema.conf rewrite and before
       slotcask_registry_invalidate frees the old SlotcaskDb) blocks
       against. Reloading and re-resolving here (instead of trusting
       anything captured back in phase 1) means a vacuum that fully
       completed before this task even started still yields a live,
       correctly-shaped, freshly-opened sdb rather than a dangling or
       wrongly-shaped one. */
    char kf_path[PATH_MAX];
    int slots_per_shard;
    /* Never block here: this runs on an IO-pool worker, and a writer holding
       the object's wrlock (rebuild_object -> slotcask_open -> parallel_for_io,
       e.g. add-field right after startup) may be waiting on this same pool.
       With every IO worker parked on the rdlock the queued writer tasks never
       run — a deadlock (seen on macOS CI's small pool). Warmup is best-effort:
       skip the shard when a writer holds or is queued for the lock. */
    int lrc = objlock_try_rdlock(t->eff, t->obj);
    if (lrc != 0) {
        if (lrc < 0)
            LOG_ERROR(LOG_SUB_SERVER, "warmup: objlock_try_rdlock failed for '%s'", t->obj);
        else
            LOG_DEBUG(LOG_SUB_WARMUP, "warmup: skipped shard %d of '%s' (writer active); mapped lazily on first use",
                      t->shard_idx, t->obj);
        return NULL; /* best-effort warmup: skip this shard (not counted in "kf files") */
    }
    if (g_db && g_warmup_test_delay_ms > 0) {
        LOG_INFO(LOG_SUB_WARMUP, "WARMUP-TEST-DELAY: shard_idx=%d starting", t->shard_idx);
        struct timespec delay_ts = { g_warmup_test_delay_ms / 1000,
                                      (long)(g_warmup_test_delay_ms % 1000) * 1000000L };
        nanosleep(&delay_ts, NULL);
    }
    Schema sch = load_schema(t->eff, t->obj);
    if (sch.splits <= 0) {
        objlock_rdunlock(t->eff, t->obj);
        return NULL;
    }
    SlotcaskSchemaInfo info = {
        .splits = sch.splits, .slot_size = sch.slot_size, .streams = sch.streams,
    };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(t->eff, t->obj, &info);
    if (!sdb) {
        objlock_rdunlock(t->eff, t->obj);
        return NULL;
    }
    slotcask_kf_path(kf_path, sizeof(kf_path), sdb->data_dir, t->shard_idx);
    slots_per_shard = sdb->slots_per_shard;
    objlock_rdunlock(t->eff, t->obj);

    SlotcaskKfHandle kh;
    if (kfcache_acquire(&kh, kf_path, slots_per_shard, 0) != 0) {
        LOG_WARN(LOG_SUB_WARMUP, "warmup_kf_task_fn: kfcache_acquire failed for kf_path=%s shard_idx=%d", kf_path, t->shard_idx);
        return NULL;
    }
    /* Touch the header to force the first page in. The volatile
       read prevents the compiler from optimizing away the load. */
    if (kh.hdr) {
        volatile uint64_t v = kh.hdr->total;
        (void)v;
    }
    kfcache_release(&kh);
    atomic_fetch_add(t->kf_count, 1);
    return NULL;
}

/* Per-file index touch task — open + first-page read to prime the OS
   page cache.  bt_cache / bm_cache stay lazy; the page-cache hit
   makes their first-use mmap cheap. */
typedef struct {
    char path[PATH_MAX];
    _Atomic int *idx_count;
} WarmupIdxTask;

static void *warmup_idx_task_fn(void *arg) {
    WarmupIdxTask *t = (WarmupIdxTask *)arg;
    if (!server_running) return NULL;
    if (warmup_touch_file(t->path) == 0) {
        atomic_fetch_add(t->idx_count, 1);
    }
    return NULL;
}

/* Recursively walks `dir`, appending one WarmupIdxTask to *tasks for
   every regular file whose name ends with one of the suffixes in
   ext_list[] (NULL-terminated).  Grows the array geometrically.  No
   I/O on the files themselves — that happens during phase 2 via the
   pool.  Bounded recursion: skips entries whose name starts with `.`. */
static void warmup_collect_idx(const char *dir, const char **ext_list,
                               WarmupIdxTask **tasks, size_t *n, size_t *cap,
                               _Atomic int *idx_count) {
    DIR *d = opendir_shed(dir);
    if (!d) return;
    struct dirent *e;
    while ((e = readdir(d)) && server_running) {
        if (e->d_name[0] == '.') continue;
        char path[PATH_MAX];
        int len = snprintf(path, sizeof(path), "%s/%s", dir, e->d_name);
        if (len <= 0 || (size_t)len >= sizeof(path)) continue;
        struct stat st;
        if (stat(path, &st) != 0) continue;
        if (S_ISDIR(st.st_mode)) {
            warmup_collect_idx(path, ext_list, tasks, n, cap, idx_count);
            continue;
        }
        if (!S_ISREG(st.st_mode)) continue;
        size_t nlen = strlen(e->d_name);
        for (int i = 0; ext_list[i]; i++) {
            size_t elen = strlen(ext_list[i]);
            if (nlen > elen &&
                strcmp(e->d_name + nlen - elen, ext_list[i]) == 0) {
                if (*n == *cap) {
                    size_t new_cap = *cap ? *cap * 2 : 64;
                    WarmupIdxTask *nt = realloc(*tasks, new_cap * sizeof(WarmupIdxTask));
                    if (!nt) { closedir(d); return; }
                    *tasks = nt;
                    *cap = new_cap;
                }
                WarmupIdxTask *it = &(*tasks)[(*n)++];
                memcpy(it->path, path, (size_t)len + 1);
                it->idx_count = idx_count;
                break;
            }
        }
    }
    closedir(d);
}

static void *warmup_thread(void *arg) {
    WarmupArg *a = (WarmupArg *)arg;

    /* Bind thread-local g_db so all g_* macros work. */
    g_db = g_shard_db_instance;

    /* Embedded callers can only install their public log callback after
       shard_db_open returns. Give that immediate call a small deterministic
       window before async warmup emits opt-in progress markers. */
    if (a->callback_grace_ms > 0) {
        struct timespec grace = {
            .tv_sec = a->callback_grace_ms / 1000,
            .tv_nsec = (long)(a->callback_grace_ms % 1000) * 1000000L
        };
        nanosleep(&grace, NULL);
    }

    /* g_out only matters if the warmup ever emitted via OUT(); it doesn't.
       But pool worker threads (which this one is NOT) carry __thread g_out
       state, so we set it defensively in case any helper we call adopts
       OUT() later. Kept in a local so we can fclose on exit. */
    FILE *null_out = fopen_shed("/dev/null", "w");
    g_out = null_out ? null_out : stderr;

    uint64_t t0 = now_ms();
    _Atomic int kf_count = 0, idx_count = 0;
    int objects = 0;

    /* Index extensions warmed via byte-read into OS page cache —
       bt_cache + bm_cache populate lazily on first use, but the OS
       page cache priming makes that lazy mmap cheap.  Stream seg
       files (.dat under data/streams/) are deliberately NOT touched —
       see the warmup comment block above for the rationale. */
    static const char *idx_ext[] = { ".idx", ".bm", ".tg", NULL };

    /* Snapshot dirs (same pattern as auto_vacuum_thread). */
    char dirs_copy[DIRS_BUCKETS][256];
    int  used_copy[DIRS_BUCKETS];
    pthread_mutex_lock(&g_dirs_lock);
    memcpy(dirs_copy, g_dirs, sizeof(dirs_copy));
    memcpy(used_copy, g_dirs_used, sizeof(used_copy));
    pthread_mutex_unlock(&g_dirs_lock);

    /* Phase 1 (serial on this thread): for every (dir, object),
       populate schema + slotcask registry (cheap — mmap-only), then
       flatten the kf shards and indexes/ tree into two task arrays.
       Doing this serially is fine: registry_get is cached + mmap-
       only, and readdir is naturally serial per stream.  The pool
       only fires up in phase 2/3 once we have many small tasks. */
    WarmupKfTask  *kf_tasks  = NULL;
    WarmupIdxTask *idx_tasks = NULL;
    size_t n_kf = 0, kf_cap = 0;
    size_t n_idx = 0, idx_cap = 0;

    for (int di = 0; di < DIRS_BUCKETS && server_running; di++) {
        if (!used_copy[di]) continue;
        char dir_path[PATH_MAX];
        int n = snprintf(dir_path, sizeof(dir_path), "%s/%s",
                         a->db_root, dirs_copy[di]);
        if (n <= 0 || (size_t)n >= sizeof(dir_path)) continue;
        DIR *dd = opendir_shed(dir_path);
        if (!dd) continue;
        struct dirent *de;
        while ((de = readdir(dd)) && server_running) {
            if (de->d_name[0] == '.') continue;

            /* The objlock must wrap slotcask_registry_get itself, not just
               the num_shards read after it: a concurrent vacuum's wrlock
               (held across its whole rebuild, including the invalidate that
               frees the old SlotcaskDb) can free sdb in the gap between
               warmup_object_open() returning it and a lock taken afterward.
               Taking the lock first forces us to wait out any in-flight
               vacuum, then re-resolve sdb fresh from the registry — which
               is guaranteed live for as long as we hold the rdlock. */
            if (objlock_rdlock(dir_path, de->d_name) != 0) {
                LOG_ERROR(LOG_SUB_SERVER, "warmup: objlock_rdlock failed for '%s'", de->d_name);
                continue;
            }
            SlotcaskDb *sdb = warmup_object_open(a->db_root,
                                                 dirs_copy[di], de->d_name);
            if (!sdb) { objlock_rdunlock(dir_path, de->d_name); continue; }
            objects++;
            int num_shards = sdb->num_shards;
            slotcask_registry_put(sdb);
            objlock_rdunlock(dir_path, de->d_name);

            /* Per-shard kf tasks for this object */
            for (int s = 0; s < num_shards; s++) {
                if (n_kf == kf_cap) {
                    size_t new_cap = kf_cap ? kf_cap * 2 : 64;
                    WarmupKfTask *nt = realloc(kf_tasks, new_cap * sizeof(WarmupKfTask));
                    if (!nt) { closedir(dd); goto done_collect; }
                    kf_tasks = nt;
                    kf_cap = new_cap;
                }
                WarmupKfTask *kt = &kf_tasks[n_kf++];
                kt->shard_idx = s;
                kt->kf_count = &kf_count;
                snprintf(kt->eff, sizeof(kt->eff), "%s", dir_path);
                snprintf(kt->obj, sizeof(kt->obj), "%s", de->d_name);
            }

            /* Recursively collect index file paths for this object */
            char idx_dir[PATH_MAX];
            snprintf(idx_dir, sizeof(idx_dir), "%s/%s/indexes",
                     dir_path, de->d_name);
            warmup_collect_idx(idx_dir, idx_ext, &idx_tasks, &n_idx, &idx_cap,
                               &idx_count);
        }
        closedir(dd);
    }

done_collect:
    /* Phase 2: fan out kf shard priming.  Each task is mmap + 1 page
       fault — granular enough that the pool can saturate the disk's
       queue depth even on a single tenant with one object. */
    if (n_kf > 0 && server_running) {
        parallel_for_io(warmup_kf_task_fn, kf_tasks, (int)n_kf, sizeof(WarmupKfTask));
    }
    free(kf_tasks);

    /* Phase 3: fan out index page-cache priming.  Same shape as
       phase 2; runs after kf so the most latency-sensitive caches
       (count/size queries) are ready first. */
    if (n_idx > 0 && server_running) {
        parallel_for_io(warmup_idx_task_fn, idx_tasks, (int)n_idx, sizeof(WarmupIdxTask));
    }
    free(idx_tasks);

    LOG_INFO(LOG_SUB_WARMUP, "WARMUP done: %d objects, %d kf files + %d index files in %lums",
            objects, atomic_load(&kf_count), atomic_load(&idx_count),
            (unsigned long)(now_ms() - t0));
    free(a);
    if (null_out) fclose(null_out);
    return NULL;
}

/* Shared dir/object enumeration walk used by every periodic background
   maintenance thread that needs to visit all (dir, object) pairs
   (auto_vacuum_thread, auto_reshard_thread): snapshot g_dirs under
   g_dirs_lock, then for every object whose fields.conf exists invoke
   fn(dir_name, eff, obj_name, ctx). Keeps the snapshot-under-lock +
   readdir + fields.conf-exists-probe mechanics in exactly one place
   instead of duplicated per thread. Returns the number of objects
   visited (scanned), for the caller's own tick-summary log line. */
typedef void (*SweepObjectFn)(const char *dir_name, const char *eff,
                                const char *obj_name, void *ctx);

static int sweep_all_objects(const char *db_root, SweepObjectFn fn, void *ctx) {
    char dirs_copy[DIRS_BUCKETS][256];
    int used_copy[DIRS_BUCKETS];
    pthread_mutex_lock(&g_dirs_lock);
    memcpy(dirs_copy, g_dirs, sizeof(dirs_copy));
    memcpy(used_copy, g_dirs_used, sizeof(used_copy));
    pthread_mutex_unlock(&g_dirs_lock);

    int scanned = 0;
    for (int di = 0; di < DIRS_BUCKETS && server_running; di++) {
        if (!used_copy[di]) continue;
        char dir_path[PATH_MAX];
        snprintf(dir_path, sizeof(dir_path), "%s/%s", db_root, dirs_copy[di]);
        DIR *dd = opendir_shed(dir_path);
        if (!dd) continue;
        struct dirent *de;
        while ((de = readdir(dd)) && server_running) {
            if (de->d_name[0] == '.') continue;
            char obj_check[PATH_MAX];
            snprintf(obj_check, sizeof(obj_check),
                     "%s/%s/fields.conf", dir_path, de->d_name);
            struct stat ost;
            if (stat(obj_check, &ost) != 0) continue;
            scanned++;

            char eff[PATH_MAX];
            snprintf(eff, sizeof(eff), "%s/%s", db_root, dirs_copy[di]);
            fn(dirs_copy[di], eff, de->d_name, ctx);
        }
        closedir(dd);
    }
    return scanned;
}

typedef struct { int vacuumed; } AutoVacuumSweepCtx;

static void auto_vacuum_sweep_one(const char *dir_name, const char *eff,
                                    const char *obj_name, void *ctx_) {
    AutoVacuumSweepCtx *ctx = (AutoVacuumSweepCtx *)ctx_;
    /* A bitmap-escape object must never be vacuumed: the rebuild would
       write the damaged bitmaps. First check before any work (silent). */
    if (slotcask_bmfix_object_disabled(eff, obj_name)) return;
    if (btheal_object_state(dir_name, obj_name) != BTHEAL_NONE) return;   /* index heal pending */
    /* 64-bit counts: saturated int counts would wrongly recommend (or
       miss) vacuum on objects past INT_MAX records (VC-1). */
    long long count = get_live_count_ll(eff, obj_name);
    long long deleted = get_deleted_count_ll(eff, obj_name);
    if (!vacuum_recommended(count, deleted, g_vacuum_recommend_min_deleted,
                            g_vacuum_recommend_pct)) return;
    /* recommend implies deleted > 0 and live + deleted > 0; 128-bit so the
       product cannot overflow at any count. */
    __int128 total = (__int128)count + deleted;
    int pct_observed = total > 0 ? (int)(((__int128)deleted * 100) / total) : 0;
    LOG_INFO(LOG_SUB_VACUUM,
        "AUTO-VACUUM start %s/%s (live=%lld deleted=%lld pct=%d)",
        dir_name, obj_name, count, deleted, pct_observed);
    uint64_t obj_t0 = now_ms();
    if (objlock_wrlock(eff, obj_name) != 0) {
        LOG_ERROR(LOG_SUB_VACUUM, "AUTO-VACUUM %s/%s: objlock_wrlock failed; skipping", dir_name, obj_name);
        return;
    }
    /* Re-check under the lock: the flag can appear while this sweep
       waited (e.g. restore of a backup carrying it). */
    if (slotcask_bmfix_object_disabled(eff, obj_name) ||
        btheal_object_state(dir_name, obj_name) != BTHEAL_NONE) {
        objlock_wrunlock(eff, obj_name);
        LOG_WARN(LOG_SUB_VACUUM,
                 "auto-vacuum: skipping %s/%s (bitmap repair or index heal pending)",
                 dir_name, obj_name);
        return;
    }
    int vacuum_rc = cmd_vacuum(eff, obj_name, 0, 0);
    objlock_wrunlock(eff, obj_name);
    LOG_INFO(LOG_SUB_VACUUM, "AUTO-VACUUM done %s/%s rc=%d in %lums",
            dir_name, obj_name, vacuum_rc,
            (unsigned long)(now_ms() - obj_t0));
    if (vacuum_rc == 0) ctx->vacuumed++;
}

static void *auto_vacuum_thread(void *arg) {
    AutoVacuumArg *a = (AutoVacuumArg *)arg;

    /* Bind thread-local g_db so all g_* macros work. */
    g_db = g_shard_db_instance;

    /* Block SIGTERM/SIGINT on this thread so its nanosleep/sleep calls
       aren't interrupted by the process-wide shutdown signal. The main
       thread's signal handler will still set server_running=0, which this
       thread picks up via its loop check — no need to wake early. */
    sigset_t block_mask;
    sigemptyset(&block_mask);
    sigaddset(&block_mask, SIGTERM);
    sigaddset(&block_mask, SIGINT);
    pthread_sigmask(SIG_BLOCK, &block_mask, NULL);

    /* Discard cmd_vacuum's JSON output — there's no client connection.
       /dev/null open failure shouldn't kill the thread; fall back to
       stderr (which the daemon redirects to /dev/null after fork). */
    g_out = fopen_shed("/dev/null", "w");
    if (!g_out) g_out = stderr;

    LOG_INFO(LOG_SUB_VACUUM, "AUTO-VACUUM thread started: interval=%ds pct=%d min_deleted=%d",
            g_auto_vacuum_interval_sec, g_vacuum_recommend_pct,
            g_vacuum_recommend_min_deleted);

    while (server_running) {
        for (int i = 0; i < g_auto_vacuum_interval_sec && server_running; i++)
            sleep(1);
        if (!server_running) break;

        uint64_t tick_t0 = now_ms();
        AutoVacuumSweepCtx ctx = {0};
        int scanned = sweep_all_objects(a->db_root, auto_vacuum_sweep_one, &ctx);
        LOG_INFO(LOG_SUB_VACUUM, "AUTO-VACUUM tick: scanned=%d vacuumed=%d in %lums",
                scanned, ctx.vacuumed, (unsigned long)(now_ms() - tick_t0));
    }

    if (g_out && g_out != stderr) fclose(g_out);
    free(a);
    return NULL;
}

/* Background auto-reshard thread.
 *
 * Wall-clock-gated (server-local time): once per calendar day, during
 * hour g_auto_reshard_hour, uses sweep_all_objects to walk every
 * (dir, object) and calls auto_reshard_sweep_one per candidate, which
 * compares its live record count against reshard_target_for_count()'s
 * recommended `splits`. If the object has outgrown its current
 * `splits`, runs `vacuum --splits=target` (a full reshard) on it.
 *
 * Unlike auto_vacuum_thread, this DOES run the heavy --splits path —
 * that's the entire point of this feature. vacuum --splits holds the
 * object's exclusive objlock for the full rehash (objlock_wrlock, see
 * auto_reshard_sweep_one), so reads/writes to that object block until
 * it completes; each reshard is logged loudly (LOG_WARN) immediately
 * before it starts, precisely because this is a deliberate, opt-in
 * exception to auto_vacuum_thread's own "never auto-run --splits" rule
 * (see the comment above that function).
 *
 * The in-memory last_run_date guard means a restart during the trigger
 * hour can re-run the same night's sweep — acceptable, since re-checking
 * an object already at its target `splits` is a cheap get_live_count +
 * table lookup, not a rebuild.
 *
 * A fixed 5s startup delay runs before the first wall-clock check (see
 * below). Unlike auto_vacuum_thread's plain interval loop, this thread
 * has a once-per-calendar-day guard (last_run_date) — if its very first
 * tick lands during the matching hour before daemon startup has fully
 * settled (e.g. objects the sweep should act on don't exist yet), it
 * scans, finds nothing eligible, sets last_run_date, and won't check
 * again until the next day. The 5s delay gives startup (and, in tests,
 * the harness setting up fixtures against a just-started daemon) room
 * to finish before the first tick can ever fire. Negligible in
 * production (5s once, before an opt-in nightly maintenance thread).
 *
 * Sleep is sliced into 1-second chunks so SIGTERM (server_running=0) is
 * noticed within a second between ticks. Joined (not detached) on
 * shutdown — see cmd_server's shutdown sequence: a reshard already in
 * flight when SIGTERM arrives runs to completion (it already holds the
 * object's exclusive lock for the whole rebuild) before cache teardown
 * proceeds, closing a use-after-free race against kfcache_shutdown().
 */
typedef struct {
    char db_root[PATH_MAX];
} AutoReshardArg;

typedef struct { int reshaped; } AutoReshardSweepCtx;

/* AR-1: objects whose auto-reshard failed, remembered for the rest of the
   process so a failing rebuild is not retried every night (D10: in-memory
   only; a restart or a manual `vacuum --splits=N` is the operator's
   explicit retry). Touched only by the single auto-reshard thread (and by
   TEST_BUILD entry points while that thread is not running), so no
   locking. A full list drops the oldest entry. */
#define AR_FAILED_MAX 64
typedef struct { char dir[256]; char obj[256]; } ArFailedEntry;
static ArFailedEntry g_ar_failed[AR_FAILED_MAX];
static int g_ar_failed_n;      /* live entries */
static int g_ar_failed_head;   /* index of the oldest entry */

#ifdef TEST_BUILD
#define AR_FAILED_STATIC
static long long g_auto_reshard_test_skips;
#else
#define AR_FAILED_STATIC static
#endif

AR_FAILED_STATIC int ar_failed_contains(const char *dir, const char *obj) {
    for (int i = 0; i < g_ar_failed_n; i++) {
        const ArFailedEntry *e = &g_ar_failed[(g_ar_failed_head + i) % AR_FAILED_MAX];
        if (strcmp(e->dir, dir) == 0 && strcmp(e->obj, obj) == 0) return 1;
    }
    return 0;
}

AR_FAILED_STATIC void ar_failed_note(const char *dir, const char *obj) {
    if (ar_failed_contains(dir, obj)) return;
    int slot;
    if (g_ar_failed_n < AR_FAILED_MAX) {
        slot = (g_ar_failed_head + g_ar_failed_n) % AR_FAILED_MAX;
        g_ar_failed_n++;
    } else {
        slot = g_ar_failed_head;                     /* drop the oldest */
        g_ar_failed_head = (g_ar_failed_head + 1) % AR_FAILED_MAX;
    }
    snprintf(g_ar_failed[slot].dir, sizeof(g_ar_failed[slot].dir), "%s", dir);
    snprintf(g_ar_failed[slot].obj, sizeof(g_ar_failed[slot].obj), "%s", obj);
}

static void auto_reshard_sweep_one(const char *dir_name, const char *eff,
                                    const char *obj_name, void *ctx_) {
    AutoReshardSweepCtx *ctx = (AutoReshardSweepCtx *)ctx_;
    /* A bitmap-escape object must never be resharded: the rebuild would
       write the damaged bitmaps. First check before any work (silent). */
    if (slotcask_bmfix_object_disabled(eff, obj_name)) return;
    if (btheal_object_state(dir_name, obj_name) != BTHEAL_NONE) return;   /* index heal pending */
    Schema sch = load_schema(eff, obj_name);
    if (sch.splits <= 0) return;  /* mid-create or dropped between the stat() probe and here */
    long long live = get_live_count_ll_for_schema(eff, obj_name, &sch);
    int target = reshard_target_for_count(live);
    if (target <= sch.splits) return;
    if (ar_failed_contains(dir_name, obj_name)) {
#ifdef TEST_BUILD
        g_auto_reshard_test_skips++;
#endif
        LOG_WARN(LOG_SUB_VACUUM,
                 "AUTO-RESHARD %s/%s: previous AUTO-RESHARD attempt failed; "
                 "skipping until restart; run vacuum --splits=%d manually",
                 dir_name, obj_name, target);
        return;
    }

    LOG_WARN(LOG_SUB_VACUUM,
        "AUTO-RESHARD %s/%s: starting %d -> %d splits (live=%lld) "
        "— object locked for the duration",
        dir_name, obj_name, sch.splits, target, live);
    uint64_t obj_t0 = now_ms();
    if (objlock_wrlock(eff, obj_name) != 0) {
        LOG_ERROR(LOG_SUB_VACUUM, "AUTO-RESHARD %s/%s: objlock_wrlock failed; skipping", dir_name, obj_name);
        return;
    }
    /* Re-check under the lock: the flag can appear while this sweep
       waited (e.g. restore of a backup carrying it). */
    if (slotcask_bmfix_object_disabled(eff, obj_name) ||
        btheal_object_state(dir_name, obj_name) != BTHEAL_NONE) {
        objlock_wrunlock(eff, obj_name);
        LOG_WARN(LOG_SUB_VACUUM,
                 "auto-reshard: skipping %s/%s (bitmap repair or index heal pending)",
                 dir_name, obj_name);
        return;
    }
    int rc = cmd_vacuum(eff, obj_name, 0, target);
    objlock_wrunlock(eff, obj_name);
    if (rc == 0) {
        LOG_INFO(LOG_SUB_VACUUM,
            "AUTO-RESHARD %s/%s: %d -> %d splits done (live=%lld) in %lums",
            dir_name, obj_name, sch.splits, target, live,
            (unsigned long)(now_ms() - obj_t0));
        ctx->reshaped++;
        /* Pace consecutive reshards within the same sweep tick so a spike
           that pushes many objects past their threshold on the same
           night doesn't run their full rebuilds back-to-back with zero
           recovery gap (see this task's doc comment for why this doesn't
           contradict the design doc's "no time-box" decision). Sliced
           into 1s chunks so shutdown (server_running=0) isn't delayed by
           a long throttle value. */
        for (int slept_ms = 0; slept_ms < g_auto_reshard_throttle_ms && server_running; slept_ms += 1000) {
            struct timespec ts = { 1, 0 };
            nanosleep(&ts, NULL);
        }
    } else {
        LOG_ERROR(LOG_SUB_VACUUM,
            "AUTO-RESHARD %s/%s: vacuum --splits=%d failed; not retried until restart",
            dir_name, obj_name, target);
        ar_failed_note(dir_name, obj_name);
    }
}

#ifdef TEST_BUILD
void auto_reshard_test_failed_reset(void) {
    g_ar_failed_n = 0;
    g_ar_failed_head = 0;
}
int auto_reshard_test_failed_count(void) { return g_ar_failed_n; }
long long auto_reshard_test_skips(void) { return g_auto_reshard_test_skips; }
void auto_reshard_test_sweep_object(const char *dir_name, const char *eff,
                                    const char *obj_name) {
    AutoReshardSweepCtx ctx = {0};
    auto_reshard_sweep_one(dir_name, eff, obj_name, &ctx);
}
#endif

static void *auto_reshard_thread(void *arg) {
    AutoReshardArg *a = (AutoReshardArg *)arg;

    /* Bind thread-local g_db so all g_* macros work. */
    g_db = g_shard_db_instance;

    /* Block SIGTERM/SIGINT on this thread so its nanosleep/sleep calls
       aren't interrupted by the process-wide shutdown signal. The main
       thread's signal handler will still set server_running=0, which this
       thread picks up via its loop check — no need to wake early. */
    sigset_t block_mask;
    sigemptyset(&block_mask);
    sigaddset(&block_mask, SIGTERM);
    sigaddset(&block_mask, SIGINT);
    pthread_sigmask(SIG_BLOCK, &block_mask, NULL);

    /* Startup grace period — see the function doc comment above for why
       this must run before the first wall-clock check, not just before
       the loop's steady-state ticks. Under TSan, callers that seed a
       large record set immediately after startup (see test_auto_reshard.c)
       can take longer than this window to finish their own setup purely
       from shadow-memory/happens-before instrumentation overhead on the
       write path — widen the window under TSan so this thread's first
       eligibility check still reliably lands after such setup completes;
       the wait is scaled, not the eligibility logic itself. */
#if defined(__SANITIZE_THREAD__)
#define AUTO_RESHARD_STARTUP_GRACE_S (5 * 6)
#else
#define AUTO_RESHARD_STARTUP_GRACE_S 5
#endif
    for (int i = 0; i < AUTO_RESHARD_STARTUP_GRACE_S && server_running; i++) sleep(1);

    /* Discard cmd_vacuum's JSON output — there's no client connection.
       /dev/null open failure shouldn't kill the thread; fall back to
       stderr (which the daemon redirects to /dev/null after fork). */
    g_out = fopen_shed("/dev/null", "w");
    if (!g_out) g_out = stderr;

    LOG_INFO(LOG_SUB_VACUUM, "AUTO-RESHARD thread started: hour=%d",
            g_auto_reshard_hour);

    char last_run_date[16] = "";

    while (server_running) {
        for (int i = 0; i < 1 && server_running; i++)
            sleep(1);
        if (!server_running) break;

        time_t now = time(NULL);
        struct tm tmv;
        localtime_r(&now, &tmv);
        if (tmv.tm_hour != g_auto_reshard_hour) continue;

        char today[16];
        snprintf(today, sizeof(today), "%04d-%02d-%02d",
                 tmv.tm_year + 1900, tmv.tm_mon + 1, tmv.tm_mday);
        if (strcmp(today, last_run_date) == 0) continue;
        strncpy(last_run_date, today, sizeof(last_run_date) - 1);
        last_run_date[sizeof(last_run_date) - 1] = '\0';

        uint64_t tick_t0 = now_ms();
        AutoReshardSweepCtx ctx = {0};
        int scanned = sweep_all_objects(a->db_root, auto_reshard_sweep_one, &ctx);
        LOG_INFO(LOG_SUB_VACUUM, "AUTO-RESHARD tick: scanned=%d reshaped=%d in %lums",
                scanned, ctx.reshaped, (unsigned long)(now_ms() - tick_t0));
    }

    if (g_out && g_out != stderr) fclose(g_out);
    free(a);
    return NULL;
}

static void bg_thread_warning(BgRuntimeMode mode, const char *name,
                              const char *detail) {
    LOG_WARN(LOG_SUB_SERVER, "background thread %s not started: %s",
             name, detail);
    if (mode == BG_RUNTIME_EMBEDDED)
        fprintf(stderr, "shard_db_open: background thread %s not started: %s\n",
                name, detail);
}

int bg_threads_start(ShardDb *db, BgRuntimeMode mode) {
    if (!db) {
        errno = EINVAL;
        return -1;
    }

    atomic_store_explicit(&server_running, 1, memory_order_release);
    db->bg_auto_vac_spawned = 0;
    db->bg_auto_reshard_spawned = 0;
    db->bg_warmup_spawned = 0;
    memset(&db->bg_auto_vac_tid, 0, sizeof(db->bg_auto_vac_tid));
    memset(&db->bg_auto_reshard_tid, 0, sizeof(db->bg_auto_reshard_tid));
    memset(&db->bg_warmup_tid, 0, sizeof(db->bg_warmup_tid));

    if (db->auto_vacuum_enable) {
        AutoVacuumArg *av = malloc(sizeof(*av));
        if (!av) {
            bg_thread_warning(mode, "auto-vacuum", "out of memory");
        } else {
            snprintf(av->db_root, sizeof(av->db_root), "%s", db->db_root);
            int rc = db_thread_create(&db->bg_auto_vac_tid,
                                      auto_vacuum_thread, av);
            if (rc == 0) {
                db->bg_auto_vac_spawned = 1;
            } else {
                free(av);
                bg_thread_warning(mode, "auto-vacuum", strerror(rc));
            }
        }
    }

    if (db->auto_reshard_enable) {
        AutoReshardArg *ar = malloc(sizeof(*ar));
        if (!ar) {
            bg_thread_warning(mode, "auto-reshard", "out of memory");
        } else {
            snprintf(ar->db_root, sizeof(ar->db_root), "%s", db->db_root);
            int rc = db_thread_create(&db->bg_auto_reshard_tid,
                                      auto_reshard_thread, ar);
            if (rc == 0) {
                db->bg_auto_reshard_spawned = 1;
            } else {
                free(ar);
                bg_thread_warning(mode, "auto-reshard", strerror(rc));
            }
        }
    }

    if (btheal_healer_start() != 0 && mode == BG_RUNTIME_EMBEDDED)
        fprintf(stderr, "shard_db_open: background thread btree-healer not started\n");

    const char *warmup_mode = db->warmup_mode;
    if (mode == BG_RUNTIME_EMBEDDED && !db->warmup_explicit)
        warmup_mode = "off";
    if (strcmp(warmup_mode, "off") != 0) {
        WarmupArg *wa = malloc(sizeof(*wa));
        if (!wa) {
            bg_thread_warning(mode, "warmup", "out of memory");
        } else {
            snprintf(wa->db_root, sizeof(wa->db_root), "%s", db->db_root);
            wa->callback_grace_ms =
                mode == BG_RUNTIME_EMBEDDED && strcmp(warmup_mode, "async") == 0
                    ? 50 : 0;
            if (strcmp(warmup_mode, "sync") == 0) {
                warmup_thread(wa); /* frees wa */
                g_db = db;
            } else {
                int rc = db_thread_create(&db->bg_warmup_tid,
                                          warmup_thread, wa);
                if (rc == 0) {
                    db->bg_warmup_spawned = 1;
                } else {
                    free(wa);
                    bg_thread_warning(mode, "warmup", strerror(rc));
                }
            }
        }
    }
    return 0;
}

void bg_threads_stop(ShardDb *db) {
    if (!db) return;
    g_db = db;
    atomic_store_explicit(&server_running, 0, memory_order_release);

    btheal_healer_stop();
    if (db->bg_auto_vac_spawned)
        pthread_join(db->bg_auto_vac_tid, NULL);
    if (db->bg_auto_reshard_spawned)
        pthread_join(db->bg_auto_reshard_tid, NULL);
    if (db->bg_warmup_spawned)
        pthread_join(db->bg_warmup_tid, NULL);

    db->bg_auto_vac_spawned = 0;
    db->bg_auto_reshard_spawned = 0;
    db->bg_warmup_spawned = 0;
    memset(&db->bg_auto_vac_tid, 0, sizeof(db->bg_auto_vac_tid));
    memset(&db->bg_auto_reshard_tid, 0, sizeof(db->bg_auto_reshard_tid));
    memset(&db->bg_warmup_tid, 0, sizeof(db->bg_warmup_tid));
}

/* Startup metadata validator.
 *
 * Three pure presence checks across dirs.conf, schema.conf, and the
 * filesystem. Cheap (~1 syscall per object). Refuses to start the
 * daemon if any fail — a silent fallback from missing metadata would
 * mis-route reads and corrupt writes, so failing fast is the safer
 * default than serving with broken state.
 *
 * What it checks (errors logged to stderr + error log):
 *
 *   Rule 1: every <dir>/<obj>/ on disk that contains data/ must have
 *           a matching `dir:object:` line in schema.conf. Catches
 *           "operator deleted the line out of schema.conf".
 *
 *   Rule 2: every <dir>/<obj>/ on disk that contains data/ must have
 *           a fields.conf file. Catches "operator deleted fields.conf".
 *
 *   Rule 3: every dir referenced in schema.conf must be allow-listed
 *           in dirs.conf. Catches "operator dropped the tenant from
 *           dirs.conf without dropping its objects".
 *
 * What it does NOT check (handled elsewhere or left for tooling):
 *   - Shard-header internal consistency (slots_per_shard, magic)
 *   - fields.conf content correctness (parses fine but garbage)
 *   - data/ vs schema.conf splits agreement
 *
 * Returns 0 on clean, count-of-errors otherwise.
 */
/* Orderly teardown for a failed start after bg threads/pools are up. */
static int server_startup_abort(const char *db_root, int sfd) {
    remove_pid_file(db_root);
    close(sfd);
    bg_threads_stop(g_shard_db_instance);
    parallel_io_pool_shutdown();
    parallel_pool_shutdown();
    counts_flush_all();
    bt_cache_shutdown();
    bm_cache_shutdown();
    slotcask_shutdown();
    schema_caches_shutdown();
    tls_shutdown();
    log_shutdown();
    shard_db_destroy_after_storage(g_shard_db_instance);
    return 1;
}

int cmd_server(const char *db_root, int daemonize) {
    /* Recovery mutates object directories, so DB-root ownership must be
       established before any instance initialization or recovery work. */
    mkdirp(db_root);
    int lock_fd = -1;
    if (db_root_lock_acquire(db_root, &lock_fd) != 0) return 1;

    char disk_version[64] = {0};
    int version_decision = shard_db_version_check(db_root, disk_version,
                                                  sizeof(disk_version));
    if (version_decision < 0) {
        if (version_decision == SHARD_DB_VERSION_DOWNGRADE) {
            fprintf(stderr,
                    "shard-db: refusing to start: database version %s is newer "
                    "than this binary (%s); install shard-db %s or newer.\n",
                    disk_version, SHARD_DB_VERSION, disk_version);
        } else if (version_decision == SHARD_DB_VERSION_TOO_OLD) {
            fprintf(stderr,
                    "shard-db: refusing to start: database was last opened "
                    "by shard-db %s; install shard-db %s, start it once to "
                    "completion against this DB_ROOT, then install this "
                    "version.\n",
                    disk_version, SHARD_DB_REQUIRED_SOURCE_VERSION);
        } else {
            fprintf(stderr,
                    "shard-db: non-empty DB_ROOT lacks valid %s/%s "
                    "compatibility evidence\n",
                    SHARD_DB_REQUIRED_SOURCE_VERSION, SHARD_DB_VERSION);
        }
        db_root_lock_release(&lock_fd);
        return 1;
    }
    int stamp_required = version_decision == SHARD_DB_VERSION_STAMP;

    {
        char gate_err[1024];
        if (shard_db_layout_gate(db_root, gate_err, sizeof(gate_err)) != 0) {
            fprintf(stderr, "shard-db: refusing to start: %s\n",
                    gate_err[0] ? gate_err : "layout gate failed");
            db_root_lock_release(&lock_fd);
            return 1;
        }
    }

    /* Allocate and initialise the ShardDb instance. Must happen before
       any code that uses g_* macros (which are now field accesses via
       the thread-local g_db pointer). */
    /* Atomic store: the test control thread (started earlier in main) reads it. */
    __atomic_store_n(&g_shard_db_instance, shard_db_open_internal(db_root), __ATOMIC_RELEASE);
    if (!g_shard_db_instance) {
        fprintf(stderr, "shard-db: shard_db_open_internal failed for DB_ROOT=%s\n",
                db_root);
        db_root_lock_release(&lock_fd);
        return 1;
    }
    g_db = g_shard_db_instance;

    int port = g_port;

    /* Raise the file-descriptor soft limit to the hard limit. Each populated
       kfcache, segcache, bt_cache, and bm_cache entry holds 1 fd; a kf
       resplit temporarily opens an additional fd while rebuilding/remapping
       that shard. With FCACHE_MAX=4096, the configured cache capacities alone
       hold about 13k fds — well above the 1024 default on many distros.
       Shell-default limits can therefore cause EMFILE under cache pressure or
       during resplit. Soft → hard needs no privilege. If the hard limit itself
       is below a practical floor, warn with actionable guidance. */
    {
        struct rlimit rl;
        if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
            if (rl.rlim_cur < rl.rlim_max) {
                struct rlimit rl_new = { rl.rlim_max, rl.rlim_max };
                if (setrlimit(RLIMIT_NOFILE, &rl_new) == 0)
                    rl = rl_new;
            }
            /* Practical floor: the four caches at their normal sizes (keyfile,
               segment and bitmap FCACHE_MAX, btree a quarter) plus 64 slack for
               sockets, logs, stdin/out/err. 13376 at the default 4096. */
            rlim_t fc = (rlim_t)(g_fcache_cap > 0 ? g_fcache_cap : 4096);
            rlim_t needed = fc * 3 + fc / 4 + 64;
            if (rl.rlim_cur < needed) {
                const char *user = getenv("USER");
                if (!user) user = "your-user";
                fprintf(stderr,
                    "WARN: RLIMIT_NOFILE soft=%llu hard=%llu is below the "
                    "practical floor %llu for FCACHE_MAX=%d. Bulk inserts at "
                    "high split counts may hit EMFILE. Raise the hard limit:\n"
                    "  /etc/security/limits.conf:\n"
                    "    %s soft nofile %llu\n"
                    "    %s hard nofile %llu\n"
                    "  …then log out + back in. Or add 'LimitNOFILE=%llu' to "
                    "the systemd unit file.\n",
                    (unsigned long long)rl.rlim_cur,
                    (unsigned long long)rl.rlim_max,
                    (unsigned long long)needed,
                    g_fcache_cap > 0 ? g_fcache_cap : 4096,
                    user, (unsigned long long)needed,
                    user, (unsigned long long)needed,
                    (unsigned long long)needed);
            }
        }
    }

    /* Finish any interrupted drop-object before recovery reads objects. */
    if (drop_recover_all(db_root) != 0) {
        fprintf(stderr,
                "shard-db: refusing to start: drop-object journal replay failed; "
                "manual investigation required\n");
        db_root_lock_release(&lock_fd);
        return 1;
    }

    int markers_replayed = 0;
    if (shard_db_recover_before_stamp(db_root, &markers_replayed) != 0) {
        fprintf(stderr,
                "shard-db: refusing to start: crash recovery failed; "
                "manual investigation required\n");
        db_root_lock_release(&lock_fd);
        return 1;
    }
    g_marker_recovery_ran = markers_replayed > 0 ? 1 : 0;

    if (shard_db_validate_before_stamp(db_root) != 0) {
        fprintf(stderr,
                "shard-db: refusing to start: metadata validation failed\n");
        db_root_lock_release(&lock_fd);
        return 1;
    }
    if (stamp_required &&
        shard_db_version_stamp(db_root) != SHARD_DB_VERSION_STAMP_OK) {
        db_root_lock_release(&lock_fd);
        return 1;
    }

    if (daemonize) {
        pid_t pid = fork();
        if (pid < 0) { perror("fork"); db_root_lock_release(&lock_fd); return 1; }
        if (pid > 0) {
            usleep(200000);
            OUT("shard-db started (pid %d, port %d)\n", pid, port);
            /* Parent exits; child's fd keeps the OFD (and the flock) alive. */
            return 0;
        }
        setsid();
        freopen("/dev/null", "r", stdin);
        freopen("/dev/null", "w", stdout);
        freopen("/dev/null", "w", stderr);
    }

    /* Record the running PID inside the lock file for operator visibility
       (lsof / cat .shard-db.lock). Not load-bearing — the lock is what
       enforces exclusion. */
    char pidbuf[32];
    int pidlen = snprintf(pidbuf, sizeof(pidbuf), "%d\n", (int)getpid());
    if (ftruncate(lock_fd, 0) == 0) {
        ssize_t _ignored = pwrite(lock_fd, pidbuf, pidlen, 0);
        (void)_ignored;
    }

    /* Start the log writer now, before TLS init. This is the earliest safe
       point post-fork: fork() only carries the calling thread into the
       child, so the writer thread must not exist before fork() runs
       (already happened above, in the `if (daemonize)` block). TLS
       misconfig is the most common day-1 startup failure; previously
       log_init() ran after TLS init and after socket bind/listen, so a
       daemonized start with a bad cert/key left zero trace anywhere —
       stderr was already /dev/null and the log writer hadn't started. */
    log_init(db_root);
    btheal_log_rebuilt();

    /* TLS init — if enabled, refuse to start without readable cert/key.
       Done before bind/listen so a misconfig fails fast and visibly. */
    if (g_tls_enable) {
        if (g_tls_cert[0] == '\0' || g_tls_key[0] == '\0') {
            LOG_ERROR(LOG_SUB_TLS, "cmd_server: TLS_ENABLE=1 but TLS_CERT and/or TLS_KEY not set in db.env");
            fprintf(stderr, "Error: TLS_ENABLE=1 but TLS_CERT and/or TLS_KEY not set in db.env\n");
            log_shutdown();
            return 1;
        }
        if (access(g_tls_cert, R_OK) != 0) {
            LOG_ERROR(LOG_SUB_TLS, "cmd_server: TLS_CERT not readable: %s (%s)", g_tls_cert, strerror(errno));
            fprintf(stderr, "Error: TLS_CERT not readable: %s (%s)\n", g_tls_cert, strerror(errno));
            log_shutdown();
            return 1;
        }
        if (access(g_tls_key, R_OK) != 0) {
            LOG_ERROR(LOG_SUB_TLS, "cmd_server: TLS_KEY not readable: %s (%s)", g_tls_key, strerror(errno));
            fprintf(stderr, "Error: TLS_KEY not readable: %s (%s)\n", g_tls_key, strerror(errno));
            log_shutdown();
            return 1;
        }
        if (tls_server_init(g_tls_cert, g_tls_key) != 0) {
            LOG_ERROR(LOG_SUB_TLS, "cmd_server: TLS context init failed (see preceding tls_* log line)");
            fprintf(stderr, "Error: TLS context init failed (see preceding tls: ... message)\n");
            log_shutdown();
            return 1;
        }
    }

    /* TCP socket */
    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sfd < 0) { perror("socket"); return 1; }
    int opt = 1;
    /* SO_REUSEADDR is a best-effort hint — if it fails (extremely rare),
       the worst case is "Address already in use" on a quick restart while
       a previous bind is in TIME_WAIT. Not a correctness issue. */
    (void)setsockopt(sfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sin_family = AF_INET;
    saddr.sin_addr.s_addr = INADDR_ANY;
    saddr.sin_port = htons(port);

    if (bind(sfd, (struct sockaddr *)&saddr, sizeof(saddr)) < 0) {
        perror("bind"); close(sfd); return 1;
    }
    if (listen(sfd, 128) < 0) { perror("listen"); close(sfd); return 1; }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_shutdown;
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    write_pid_file(db_root, port);
    g_server_start_ms = now_ms();
    bt_page_size = g_index_page_size;
    /* Initialise the query-concurrency slot allocator BEFORE the
       QUERY_BUFFER_MB auto-tune below — the auto-tune divides the
       process-wide query memory budget by the resolved slot count so
       per-query and per-process caps multiply to a predictable peak. */
    slot_init();

    /* QUERY_BUFFER_MB auto-tune. config.c initialises to 256 MB; if the
       value is still at that default after db.env load, the user didn't
       override it and we auto-tune. With MAX_CONCURRENT_QUERIES in
       play, the worst-case RAM for query buffers is
         max_concurrent × QUERY_BUFFER_MB.
       We pick a process-wide budget of min(25% of RAM, 4 GB) and divide
       by the resolved slot count — operators get headroom for heavy
       agg/group_by/intersect paths on generous VPS shapes WITHOUT the
       multiplicative blow-up under concurrent load that the pre-2026.05.8
       single-query tuning had. Floor at the static 256 MB default so
       tight VPS shapes don't shrink any further. */
    if (g_query_buffer_max_bytes == 256ULL * 1024 * 1024) {
        long pages = sysconf(_SC_PHYS_PAGES);
        long page_sz = sysconf(_SC_PAGE_SIZE);
        if (pages > 0 && page_sz > 0) {
            size_t total_ram = (size_t)pages * (size_t)page_sz;
            size_t budget = total_ram / 4;
            size_t cap = 4ULL * 1024 * 1024 * 1024;  /* 4 GB ceiling */
            if (budget > cap) budget = cap;
            int slots = g_max_concurrent_queries > 0
                            ? g_max_concurrent_queries : 1;
            size_t per_slot = budget / (size_t)slots;
            if (per_slot > g_query_buffer_max_bytes)
                g_query_buffer_max_bytes = per_slot;
        }
        LOG_INFO(LOG_SUB_SERVER, "QUERY_BUFFER_MB auto-tuned to %zu MB (× %d slots = %zu MB peak)",
                g_query_buffer_max_bytes / (1024 * 1024),
                g_max_concurrent_queries,
                (g_query_buffer_max_bytes * (size_t)g_max_concurrent_queries) / (1024 * 1024));
    }
    int caches_rc = shard_caches_init();
    if (caches_rc != 0) {
        fprintf(stderr, "shard-db: cannot allocate file caches: %s\n",
                strerror(errno));
        LOG_ERROR(LOG_SUB_SERVER, "cannot allocate file caches: %s",
                  strerror(errno));
        bt_cache_shutdown();
        bm_cache_shutdown();
        slotcask_shutdown();
        close(sfd);
        remove_pid_file(db_root);
        db_root_lock_release(&lock_fd);
        return 1;
    }
    /* CPU pool size: explicit THREADS wins; otherwise nproc - 2 (leaves
       2 cores for the OS / interactive shell so long full-scan queries
       don't peg every CPU and freeze the operator's session).
       Pre-2026.06 this defaulted to 4× nproc to mask page-fault stalls
       on bulk-insert hot paths; that I/O oversubscription now lives in
       parallel_for_io (per-call dedicated pthreads) which the bulk-
       insert / bulk-update / bulk-delete dispatchers route to. CPU-bound
       paths (reads, scans, aggregates) keep using parallel_for and the
       bounded CPU pool, so a long scan no longer takes every core. */
    long nproc = sysconf(_SC_NPROCESSORS_ONLN);
    if (nproc <= 0) nproc = 4;
    int pool_sz = g_max_threads > 0
                  ? g_max_threads
                  : (int)(nproc > 2 ? nproc - 2 : nproc);
    if (pool_sz < 2) pool_sz = 2;
    if (pool_sz > (int)nproc) pool_sz = (int)nproc; /* CPU tasks never benefit from > nproc threads */
    parallel_pool_init(pool_sz);
    /* I/O pool — sized independently so long page-fault waits don't
       starve CPU-bound queries. Defaults to 4 × nproc. */
    int io_pool_sz = g_io_threads > 0 ? g_io_threads : (int)(nproc * 4);
    if (io_pool_sz < (int)nproc) io_pool_sz = (int)nproc; /* floor: at least one thread per core */
    if (io_pool_sz < 4) io_pool_sz = 4;                   /* absolute floor on single/dual-core */
    if (io_pool_sz > (int)nproc * 8) io_pool_sz = (int)nproc * 8; /* cap: beyond 8× scheduler thrash dominates */
    parallel_io_pool_init(io_pool_sz);

    /* Transfer DB-root lock ownership to the instance now that every
       pre-background startup check has succeeded. */
    g_shard_db_instance->db_root_lock_fd = lock_fd;
    lock_fd = -1;
    if (bg_threads_start(g_shard_db_instance, BG_RUNTIME_DAEMON) != 0) {
        LOG_ERROR(LOG_SUB_DURABILITY,
                  "SERVER START aborted: required durability thread unavailable");
        return server_startup_abort(db_root, sfd);
    }

    int nthreads = g_workers > 0 ? g_workers : (int)sysconf(_SC_NPROCESSORS_ONLN);
    if (nthreads < 4) nthreads = 4;       /* minimum pool size */
    if (nthreads > 1024) nthreads = 1024; /* sanity cap — no real CPU count exceeds this; protects nthreads*64 from int overflow on a typo'd WORKERS in db.env */

    /* Init work queue and thread pool */
    wq_init(&g_work_queue, nthreads * 64);
    /* Per-worker active-cfd table for SIGTERM-time shutdown(SHUT_RDWR).
       Allocate before threads spawn so worker_thread can safely write to it
       and handle_shutdown can safely read. */
    g_worker_cfds = malloc(nthreads * sizeof(int));
    pthread_t *pool = malloc(nthreads * sizeof(pthread_t));
    if (!g_worker_cfds || !pool) {
        fprintf(stderr, "shard-db: out of memory allocating worker pool\n");
        LOG_ERROR(LOG_SUB_SERVER, "SERVER START aborted: worker pool allocation failed");
        free(g_worker_cfds);
        g_worker_cfds = NULL;
        free(pool);
        wq_destroy(&g_work_queue);
        return server_startup_abort(db_root, sfd);
    }
    for (int i = 0; i < nthreads; i++) g_worker_cfds[i] = -1;
    g_worker_cfds_n = nthreads;
    atomic_store_explicit(&g_wq_ready, 1, memory_order_release);
    for (int i = 0; i < nthreads; i++) {
        WorkerArg *wa = malloc(sizeof(WorkerArg));
        if (!wa) {
            LOG_ERROR(LOG_SUB_SERVER,
                      "worker %d: WorkerArg allocation failed; running with %d workers",
                      i, i);
            nthreads = i;   /* join only the workers actually started */
            break;
        }
        strncpy(wa->db_root, db_root, PATH_MAX - 1);
        wa->id = i;
        db_thread_create(&pool[i], worker_thread, wa);
    }
    if (nthreads == 0) {
        LOG_ERROR(LOG_SUB_SERVER, "SERVER START aborted: no workers could start");
        free(pool);
        atomic_store_explicit(&g_wq_ready, 0, memory_order_release);
        wq_destroy(&g_work_queue);
        return server_startup_abort(db_root, sfd);
    }

    fprintf(stdout, "shard-db listening on port %d (pid=%d, workers=%d, timeout=%us, tls=%s)\n",
            port, getpid(), nthreads, g_timeout, g_tls_enable ? "on" : "off");
    fflush(stdout);
    LOG_INFO(LOG_SUB_SERVER, "SERVER START port=%d pid=%d workers=%d tls=%d",
            port, getpid(), nthreads, g_tls_enable);

    /* poll-based accept loop. Single fd (the listen socket), so poll()
       is as cheap as epoll here — no edge-triggered / EPOLLET advantage
       to lose. The 500ms timeout doubles as the shutdown-check cadence.
       One accept() per poll() return matches the previous epoll path
       (which set n=16 max but a single listen socket only emits one
       readiness event per drain). The listen socket stays blocking, so
       a spurious POLLIN with no pending connection would block accept()
       — protect with EWOULDBLOCK / EAGAIN handling. */
    struct pollfd pfd = { .fd = sfd, .events = POLLIN };
    while (atomic_load_explicit(&server_running, memory_order_acquire)) {
        pfd.revents = 0;
        int n = poll(&pfd, 1, 500);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (n == 0 || !(pfd.revents & POLLIN)) continue;

        struct sockaddr_in caddr;
        socklen_t clen = sizeof(caddr);
        int cfd = accept(sfd, (struct sockaddr *)&caddr, &clen);
        if (cfd < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
                continue;
            int err = errno;
            if (err == EMFILE || err == ENFILE) {
                /* Close idle cached files, leaving room for the request's own
                   opens too. With none idle, wait: the socket stays readable
                   and this loop would otherwise spin. */
                int closed = 0;
                while (closed < 64 && cache_shed_any()) closed++;
                if (closed) continue;
                usleep(100000);
            }
            LOG_ERROR(LOG_SUB_SERVER, "accept() failed: errno=%d (%s)",
                      err, strerror(err));
            continue;
        }

        /* TCP_NODELAY — reduce latency for small responses. Best-effort:
           failure means slightly higher latency under Nagle's, not a
           correctness issue, so we don't propagate the error. */
        int flag = 1;
        (void)setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

        wq_push(&g_work_queue, cfd);
    }

    /* Graceful shutdown */
    close(sfd);
    LOG_INFO(LOG_SUB_SERVER, "SHUTDOWN: waiting for %d in-flight writes, %d active connections",
            in_flight_writes, active_threads);

    /* Wake workers and wait for them */
    pthread_cond_broadcast(&g_work_queue.not_empty);
    for (int i = 0; i < nthreads; i++)
        pthread_join(pool[i], NULL);
    free(pool);
    atomic_store_explicit(&g_wq_ready, 0, memory_order_release);
    wq_destroy(&g_work_queue);

    /* Wait for any remaining in-flight writes (up to 30s) */
    for (int i = 0; i < 300 && in_flight_writes > 0; i++) usleep(100000);

    /* Stop and join durability, auto-vacuum, auto-reshard, and warmup before
       tearing down either parallel pool or any cache. Maintenance threads
       may be inside pool work or hold object/cache locks, so joining later
       would race cache rwlock destruction and mapped-entry teardown. */
    bg_threads_stop(g_shard_db_instance);
    seq_release(NULL);         /* requests and maintenance are joined */

    parallel_io_pool_shutdown();
    parallel_pool_shutdown();
    counts_flush_all();        /* persist in-memory atomic counts → disk */
    if (shard_db_mark_clean_if_safe(db_root) != 0)
        LOG_ERROR(LOG_SUB_DURABILITY,
                  "shutdown: failed to record clean shutdown for %s", db_root);
    remove_pid_file(db_root);
    bt_cache_shutdown();
    bm_cache_shutdown();
    slotcask_shutdown();
    schema_caches_shutdown();
    tls_shutdown();
    LOG_INFO(LOG_SUB_SERVER, "SERVER STOP pid=%d", getpid());
    log_shutdown();
    shard_db_destroy_after_storage(g_shard_db_instance);
    fprintf(stdout, "shard-db stopped (pid=%d)\n", getpid());
    fflush(stdout);
    return 0;
}

int cmd_stop(const char *db_root) {
    (void)db_root;
    char pidpath[PATH_MAX];
    snprintf(pidpath, sizeof(pidpath), "%s/shard-db.pid", g_log_dir);
    FILE *f = fopen_shed(pidpath, "r");
    if (!f) { fprintf(stderr, "Error: No running server (no pid file)\n"); return 1; }
    int pid = 0, port = 0;
    if (fscanf(f, "%d\n%d", &pid, &port) != 2) {
        fclose(f);
        fprintf(stderr, "Error: Corrupt pid file %s — remove it manually\n", pidpath);
        return 1;
    }
    fclose(f);

    if (kill(pid, 0) != 0) {
        fprintf(stderr, "Server (pid %d) not running. Cleaning up.\n", pid);
        unlink(pidpath);
        return 0;
    }

    OUT("Stopping shard-db (pid %d, port %d)...\n", pid, port);
    kill(pid, SIGTERM);

    /* Wait up to 30s for graceful shutdown (in-flight writes must complete) */
    for (int i = 0; i < 300; i++) {
        usleep(100000);
        if (kill(pid, 0) != 0) { OUT("Server stopped.\n"); return 0; }
    }

    /* NEVER force kill — writes in progress would be lost.
       Tell the user to retry SIGTERM or investigate the workload. */
    fprintf(stderr,
        "Server (pid %d) still busy after 30s — writes in progress.\n"
        "Data safety: NOT force-killing. Options:\n"
        "  1. Wait longer and retry: ./shard-db stop\n"
        "  2. Check active work: ./shard-db status\n"
        "  3. If truly stuck, manual SIGKILL with: kill -9 %d (DATA LOSS RISK)\n",
        pid, pid);
    return 1;
}

int cmd_status(const char *db_root) {
    (void)db_root;
    char pidpath[PATH_MAX];
    snprintf(pidpath, sizeof(pidpath), "%s/shard-db.pid", g_log_dir);
    FILE *f = fopen_shed(pidpath, "r");
    if (!f) { OUT("stopped\n"); return 1; }
    int pid = 0, port = 0;
    if (fscanf(f, "%d\n%d", &pid, &port) != 2) {
        fclose(f);
        OUT("stopped (corrupt pid file)\n");
        return 1;
    }
    fclose(f);
    if (kill(pid, 0) == 0) {
        OUT("running (pid %d, port %d)\n", pid, port);
        return 0;
    }
    OUT("stopped (stale pid file)\n");
    unlink(pidpath);
    return 1;
}

/* ========== Client connection helpers (plain or TLS) ==========

   client_connect() returns a ClientConn holding fd plus an optional SSL*.
   TLS state is init'd lazily on first call. client_send/client_recv branch
   on c->ssl so call sites stay backend-agnostic. */

typedef struct {
    int  fd;
    SSL *ssl;
} ClientConn;

static int ensure_tls_client_ctx(void) {
    static int tried = 0;
    if (g_tls_client_ctx) return 0;
    if (tried) return -1;
    tried = 1;
    int skip_verify = g_db ? g_tls_skip_verify : 0;
    const char *ca   = g_db ? g_tls_ca        : "";
    if (skip_verify)
        fprintf(stderr, "WARN: TLS_SKIP_VERIFY=1 — server certificate is NOT verified (development only)\n");
    return tls_client_init(ca, skip_verify);
}

static int client_connect(int port, ClientConn *c) {
    c->fd = -1; c->ssl = NULL;
    int sfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sfd < 0) {
        LOG_ERROR(LOG_SUB_SERVER, "client_connect: socket() failed: errno=%d (%s)", errno, strerror(errno));
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    addr.sin_port = htons(port);
    if (connect(sfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sfd); return -1;
    }
    c->fd = sfd;
    if (g_db && g_tls_enable) {
        if (ensure_tls_client_ctx() != 0) {
            LOG_ERROR(LOG_SUB_SERVER, "client_connect: ensure_tls_client_ctx failed for port=%d", port);
            close(sfd); c->fd = -1; return -1;
        }
        const char *server_name = getenv("TLS_SERVER_NAME");
        if (!server_name || !*server_name) server_name = "localhost";
        SSL *ssl = tls_connect(sfd, server_name);
        if (!ssl) {
            LOG_WARN(LOG_SUB_SERVER, "client_connect: tls_connect failed for port=%d server_name=%s", port, server_name);
            close(sfd); c->fd = -1; return -1;
        }
        c->ssl = ssl;
    }
    return 0;
}

static int client_send_all(ClientConn *c, const void *buf, size_t len) {
    return connio_send_all(c->fd, c->ssl, buf, len);
}

static ssize_t client_recv(ClientConn *c, void *buf, size_t len) {
    return connio_recv(c->fd, c->ssl, buf, len);
}

static void client_close(ClientConn *c) {
    if (c->ssl) tls_close(c->ssl, c->fd);
    else if (c->fd >= 0) close(c->fd);
    c->fd = -1; c->ssl = NULL;
}

/* TCP client — connect to port */
int cmd_query(int port, int argc, char **argv) {
    ClientConn cc;
    if (client_connect(port, &cc) != 0) {
        fprintf(stderr, "Error: Cannot connect to port %d\n", port);
        return 1;
    }

    /* Protocol: all args separated by Unit Separator (0x1F) */
    char buf[MAX_LINE * 2];
    size_t pos = 0;
    for (int i = 0; i < argc; i++) {
        if (i > 0 && pos + 2 < sizeof(buf)) buf[pos++] = '\x1F';
        SB_APPEND(buf, pos, sizeof(buf), "%s", argv[i]);
    }
    if (pos + 1 >= sizeof(buf)) {
        fprintf(stderr, "Error: arg vector exceeds %zu bytes\n", sizeof(buf));
        client_close(&cc);
        return 1;
    }
    buf[pos++] = '\n';
    if (client_send_all(&cc, buf, pos) != 0) { client_close(&cc); return 1; }

    char rbuf[8192];
    ssize_t n;
    while ((n = client_recv(&cc, rbuf, sizeof(rbuf))) > 0) {
        for (ssize_t j = 0; j < n; j++) {
            if (rbuf[j] == '\0') {
                write(STDOUT_FILENO, rbuf, j);
                client_close(&cc);
                return 0;
            }
        }
        write(STDOUT_FILENO, rbuf, n);
    }
    client_close(&cc);
    return 0;
}

/* Send raw JSON query to server */
int cmd_query_json(int port, const char *json) {
    ClientConn cc;
    if (client_connect(port, &cc) != 0) {
        fprintf(stderr, "{\"error\":\"Cannot connect to port %d\"}\n", port);
        return 1;
    }
    if (client_send_all(&cc, json, strlen(json)) != 0 ||
        client_send_all(&cc, "\n", 1) != 0) {
        client_close(&cc); return 1;
    }
    char rbuf[8192];
    ssize_t n;
    while ((n = client_recv(&cc, rbuf, sizeof(rbuf))) > 0) {
        for (ssize_t j = 0; j < n; j++) {
            if (rbuf[j] == '\0') { write(STDOUT_FILENO, rbuf, j); client_close(&cc); return 0; }
        }
        write(STDOUT_FILENO, rbuf, n);
    }
    client_close(&cc);
    return 0;
}

/* ========== File upload/download client helpers ========== */

/* Blocking write of all bytes. -1 on error. */
static int write_all(int fd, const void *buf, size_t len) {
    const uint8_t *p = (const uint8_t *)buf;
    size_t w = 0;
    while (w < len) {
        ssize_t n = write(fd, p + w, len - w);
        if (n < 0) {
            if (errno == EINTR) continue;
            LOG_ERROR(LOG_SUB_SERVER, "write_all: write(fd=%d) failed: errno=%d (%s)", fd, errno, strerror(errno));
            return -1;
        }
        if (n == 0) {
            LOG_ERROR(LOG_SUB_SERVER, "write_all: write(fd=%d) returned 0 with %zu bytes remaining", fd, len - w);
            return -1;
        }
        w += (size_t)n;
    }
    return 0;
}

/* Connect to local server, send JSON line, return accumulated response (up to first \0).
   Caller frees *out. Returns 0 on success, -1 on error. */
static int query_collect(int port, const char *json, size_t json_len, char **out, size_t *out_len) {
    if(!out||!out_len)return -1;
    *out=NULL;*out_len=0;
    ClientConn cc;
    if (client_connect(port, &cc) != 0) return -1;

    if (client_send_all(&cc, json, json_len) != 0 ||
        client_send_all(&cc, "\n", 1) != 0) {
        LOG_WARN(LOG_SUB_SERVER, "query_collect: client_send_all failed for port=%d json_len=%zu", port, json_len);
        client_close(&cc); return -1;
    }

    size_t cap = 8192, len = 0;
    char *buf = malloc(cap+1);
    if (!buf) {
        LOG_ERROR(LOG_SUB_SERVER, "query_collect: malloc(%zu) failed", cap);
        client_close(&cc); return -1;
    }

    char rbuf[8192];
    ssize_t n;
    while ((n = client_recv(&cc, rbuf, sizeof(rbuf))) > 0) {
        for (ssize_t j = 0; j < n; j++) {
            if (rbuf[j] == '\0') {
                if (len + j > cap) {
                    while (cap < len + j) cap *= 2;
                    char *nb = realloc(buf, cap+1);
                    if (!nb) {
                        LOG_ERROR(LOG_SUB_SERVER, "query_collect: realloc(%zu) failed while framing response (len=%zu)", cap, len);
                        free(buf); client_close(&cc); return -1;
                    }
                    buf = nb;
                }
                memcpy(buf + len, rbuf, j);
                len += j;
                client_close(&cc);
                buf[len]=0;
                *out = buf; *out_len = len;
                return 0;
            }
        }
        if (len + (size_t)n > cap) {
            while (cap < len + (size_t)n) cap *= 2;
            char *nb = realloc(buf, cap+1);
            if (!nb) {
                LOG_ERROR(LOG_SUB_SERVER, "query_collect: realloc(%zu) failed while accumulating response (len=%zu)", cap, len);
                free(buf); client_close(&cc); return -1;
            }
            buf = nb;
        }
        memcpy(buf + len, rbuf, n);
        len += (size_t)n;
    }
    client_close(&cc);
    /* EOF with no \0 sentinel — still return what we got. */
    buf[len]=0;
    *out = buf; *out_len = len;
    return 0;
}

/* ========== Schema export / import (CLI argv form) ==========
   Mirrors the TUI's Schema Transfer menu (src/cli/main.c::schema_transfer_export /
   schema_transfer_import) so the two are wire-compatible — manifests written by
   one can be imported by the other. Uses only the existing JSON modes
   db-dirs / list-objects / describe-object / create-object. */

/* Internal: walk a top-level JSON string array, invoking cb(elem, len, ctx)
   for each element. Returns 0 on success. */
static int walk_string_array(const char *json,
    void (*callback)(const char*,size_t,void*),void *ctx){
    const char *p=json_skip(json);if(*p++!='[')return -1;p=json_skip(p);
    if(*p==']')return *json_skip(p+1)?-1:0;
    while(*p){
        if(*p!='"')return -1;
        const char *start=p+1,*end=json_raw_string_end(start);
        if(*end!='"')return -1;
        char *decoded=NULL;size_t length=0;
        if(json_unescape_cstring(start,(size_t)(end-start),&decoded,&length))return -1;
        callback(decoded,length,ctx);free(decoded);p=json_skip(end+1);
        if(*p==']')return *json_skip(p+1)?-1:0;
        if(*p++!=',')return -1;
        p=json_skip(p);
    }
    return -1;
}

/* Internal: walk a top-level JSON object array, invoking cb(elem_start,
   elem_len, ctx) for each {...} element. Element span includes the outer
   braces. Returns 0 on success. */
static int walk_object_array(const char *s,
                             void (*cb)(const char *, size_t, void *),
                             void *ctx) {
    const char *p = json_skip(s);
    if (*p != '[') return -1;
    p++;
    while (*p) {
        p = json_skip(p);
        if (*p == ']') return 0;
        if (*p == ',') { p++; continue; }
        if (*p != '{') return -1;
        const char *start = p;
        const char *eov = json_skip_value(p);
        cb(start, (size_t)(eov - start), ctx);
        p = eov;
    }
    return -1;
}

/* Compose a fields.conf-style spec ("name:type[:size|P,S]") from one
   describe-object field entry — same shape create-object expects. */
static char *field_obj_to_spec(const char *obj,size_t len){
    JsonObj field;const char *raw=NULL;size_t n=0;
    if(json_parse_object(obj,len,&field)<=0||!json_obj_get(&field,"spec",&raw,&n)||
       n<2||raw[0]!='"'||raw[n-1]!='"'){errno=EINVAL;return NULL;}
    char *spec=NULL;size_t length=0;
    if(json_unescape_cstring(raw+1,n-2,&spec,&length))return NULL;
    if(!length||length>=MAX_FIELD_DEF){free(spec);errno=E2BIG;return NULL;}
    return spec;
}

typedef struct {
    FILE *out;
    int   first_object;   /* tracks whether to emit a leading comma */
    int   total;          /* objects written */
    int   failed;
} ExportCtx;

/* Per-field cb: append a JSON-quoted spec into the in-flight fields array. */
typedef struct {
    FILE *out;
    int   first;
    int   failed;
} EmitFieldsCtx;

static void emit_one_field(const char *obj,size_t len,void *ptr){
    EmitFieldsCtx *c=ptr;if(c->failed)return;
    char *spec=field_obj_to_spec(obj,len);
    if(!spec){c->failed=1;return;}
    if((!c->first&&fputc(',',c->out)==EOF)||schema_wire_quote(c->out,spec,strlen(spec)))c->failed=1;
    free(spec);c->first=0;
}

static void emit_one_index(const char *text,size_t len,void *ptr){
    EmitFieldsCtx *c=ptr;if(c->failed)return;
    if((!c->first&&fputc(',',c->out)==EOF)||schema_wire_quote(c->out,text,len))c->failed=1;
    c->first=0;
}

typedef struct {
    int  port;
    char dir[256];
    ExportCtx *exp;
} DescribeCtx;

/* Per-object cb invoked by walk_string_array on the list-objects response.
   Drives one describe-object query and emits a manifest entry. */
static void describe_one_object(const char *str, size_t len, void *vctx) {
    DescribeCtx *dc = (DescribeCtx *)vctx;
    if(dc->exp->failed)return;
    if(len>=256){dc->exp->failed=1;return;}
    char object[256];
    memcpy(object, str, len); object[len] = '\0';

    char req[1024];
    int rl = snprintf(req, sizeof(req),
        "{\"mode\":\"describe-object\",\"dir\":\"%s\",\"object\":\"%s\"}",
        dc->dir, object);
    if(rl<=0||rl>=(int)sizeof(req)){dc->exp->failed=1;return;}

    char *resp = NULL; size_t resp_len = 0;
    if (query_collect(dc->port, req, (size_t)rl, &resp, &resp_len) != 0 || !resp) {
        fprintf(stderr, "warn: describe-object %s/%s failed; skipping\n",
                dc->dir, object);
        free(resp);
        dc->exp->failed=1;return;
    }

    JsonObj o;
    if (json_parse_object(resp, resp_len, &o) <= 0) {
        fprintf(stderr, "warn: describe-object %s/%s returned malformed JSON\n",
                dc->dir, object);
        free(resp);
        dc->exp->failed=1;return;
    }
    /* Bail if the response is an error envelope. */
    const char *errv; size_t errl;
    if (json_obj_get(&o, "error", &errv, &errl)) {
        fprintf(stderr, "warn: describe-object %s/%s: %.*s\n",
                dc->dir, object, (int)errl, errv);
        free(resp);
        dc->exp->failed=1;return;
    }

    int splits  = json_obj_int(&o, "splits",  0);
    int max_key = json_obj_int(&o, "max_key", 0);

    if (!dc->exp->first_object) fprintf(dc->exp->out, ",\n");
    fprintf(dc->exp->out,
        "    {\"dir\":\"%s\",\"object\":\"%s\",\"splits\":%d,\"max_key\":%d,\"fields\":[",
        dc->dir, object, splits, max_key);

    const char *fv; size_t fl;
    if (json_obj_get(&o, "fields", &fv, &fl)) {
        char *fields_buf = malloc(fl + 1);
        if(!fields_buf){dc->exp->failed=1;free(resp);return;}
        memcpy(fields_buf, fv, fl); fields_buf[fl] = '\0';
        EmitFieldsCtx ec = { dc->exp->out, 1, 0 };
        if(walk_object_array(fields_buf,emit_one_field,&ec)||ec.failed)dc->exp->failed=1;
        free(fields_buf);
    }
    else dc->exp->failed=1;
    fprintf(dc->exp->out, "],\"indexes\":[");

    const char *iv; size_t il;
    if (json_obj_get(&o, "indexes", &iv, &il)) {
        char *idx_buf = malloc(il + 1);
        if(!idx_buf){dc->exp->failed=1;free(resp);return;}
        memcpy(idx_buf, iv, il); idx_buf[il] = '\0';
        EmitFieldsCtx ec = { dc->exp->out, 1, 0 };
        if(walk_string_array(idx_buf,emit_one_index,&ec)||ec.failed)dc->exp->failed=1;
        free(idx_buf);
    }
    else dc->exp->failed=1;
    fprintf(dc->exp->out,"]");
    const char *metadata[]={"streams","auto_key","declaration_layout"};
    for(size_t k=0;k<sizeof(metadata)/sizeof(metadata[0]);k++){
        const char *value=NULL;size_t n=0;
        if(json_obj_get(&o,metadata[k],&value,&n)){
            if(fprintf(dc->exp->out,",\"%s\":",metadata[k])<0||fwrite(value,1,n,dc->exp->out)!=n)dc->exp->failed=1;
        }
    }
    if(fputc('}',dc->exp->out)==EOF)dc->exp->failed=1;

    dc->exp->first_object = 0;
    dc->exp->total++;
    free(resp);
}

typedef struct {
    int  port;
    ExportCtx *exp;
} TenantCtx;

/* Per-tenant cb invoked by walk_string_array on the db-dirs response.
   Lists objects under that tenant and describes each. */
static void describe_one_tenant(const char *str, size_t len, void *vctx) {
    TenantCtx *tc = (TenantCtx *)vctx;
    if(tc->exp->failed)return;
    if(len>=256){tc->exp->failed=1;return;}
    DescribeCtx dc;
    dc.port = tc->port;
    dc.exp  = tc->exp;
    memcpy(dc.dir, str, len); dc.dir[len] = '\0';

    char req[512];
    int rl = snprintf(req, sizeof(req),
        "{\"mode\":\"list-objects\",\"dir\":\"%s\"}", dc.dir);
    if(rl<=0||rl>=(int)sizeof(req)){tc->exp->failed=1;return;}

    char *resp = NULL; size_t resp_len = 0;
    if (query_collect(tc->port, req, (size_t)rl, &resp, &resp_len) != 0 || !resp) {
        fprintf(stderr, "warn: list-objects %s failed; skipping tenant\n", dc.dir);
        free(resp);
        tc->exp->failed=1;return;
    }
    JsonObj o;
    if (json_parse_object(resp, resp_len, &o) <= 0) {
        fprintf(stderr, "warn: list-objects %s returned malformed JSON\n", dc.dir);
        free(resp);
        tc->exp->failed=1;return;
    }
    const char *ov; size_t ol;
    const char *error_value=NULL;size_t error_length=0;
    if(json_obj_get(&o,"error",&error_value,&error_length)){
        tc->exp->failed=1;free(resp);return;
    }
    if (json_obj_get(&o, "objects", &ov, &ol)) {
        char *objs_buf = malloc(ol + 1);
        if(!objs_buf){tc->exp->failed=1;free(resp);return;}
        memcpy(objs_buf, ov, ol); objs_buf[ol] = '\0';
        if(walk_string_array(objs_buf,describe_one_object,&dc))tc->exp->failed=1;
        free(objs_buf);
    }else tc->exp->failed=1;
    free(resp);
}

/* Manifest is JSON; contains schema and index definitions only — no data,
   no tokens. out_path may be NULL or "-" to write to stdout. */
int cmd_export_schema(int port,const char *path){
    char *dirs=NULL;size_t length=0;int error=0;
    if(query_collect(port,"{\"mode\":\"db-dirs\"}",19,&dirs,&length)||!dirs){free(dirs);return 1;}
    FILE *stage=tmpfile();if(!stage){free(dirs);return 1;}
    fputs("{\n  \"dirs\": [",stage);
    EmitFieldsCtx names={stage,1,0};
    if(walk_string_array(dirs,emit_one_index,&names)||names.failed)error=1;
    fputs("],\n  \"objects\": [\n",stage);
    ExportCtx export={stage,1,0,0};TenantCtx tenants={port,&export};
    if(!error&&walk_string_array(dirs,describe_one_tenant,&tenants))error=1;
    free(dirs);fputs("\n  ]\n}\n",stage);
    if(export.failed||ferror(stage)||fflush(stage)||fseeko(stage,0,SEEK_SET))error=1;
    FILE *out=stdout;char temporary[PATH_MAX]={0};int named=path&&*path&&strcmp(path,"-");
    if(!error&&named){
        int n=snprintf(temporary,sizeof(temporary),"%s.tmp.XXXXXX",path);
        if(n<0||(size_t)n>=sizeof(temporary))error=1;
        else{
            int fd=mkstemp_shed(temporary);
            if(fd<0)error=1;
            else{out=fdopen(fd,"w");if(!out){close(fd);error=1;}}
        }
    }
    if(!error){
        char block[8192];size_t n;
        while((n=fread(block,1,sizeof(block),stage)))if(fwrite(block,1,n,out)!=n){error=1;break;}
        if(ferror(stage)||ferror(out)||fflush(out))error=1;
        if(named&&shard_fsync(fileno(out)))error=1;
    }
    if(named&&out&&out!=stdout&&fclose(out))error=1;
    if(fclose(stage))error=1;
    if(named&&temporary[0]){if(!error){if(rename(temporary,path))error=1;}if(error)unlink(temporary);}
    if(error){fprintf(stderr,"Error: schema export failed; no complete manifest published\n");return 1;}
    fprintf(stderr,"exported %d object%s\n",export.total,export.total==1?"":"s");return 0;
}

typedef struct {
    int  port;
    int  if_not_exists;
    int  created;
    int  skipped;
    int  failed;
} ImportCtx;

/* Per-object cb on the manifest's objects[] array. Wraps the entry into a
   create-object request and dispatches it. */
static void import_one_object(const char *elem, size_t len, void *vctx) {
    ImportCtx *ic = (ImportCtx *)vctx;
    if (len < 2) { ic->failed++; return; }

    /* Manifest entry shape is {"dir":...,"object":...,"splits":...,
       "max_key":...,"fields":[...],"indexes":[...]} — exactly what
       create-object expects, so we just prepend mode + optional
       if_not_exists between the opening brace and the first key. */
    size_t cap = len + 256;
    char *req = malloc(cap);
    if (!req) { ic->failed++; return; }
    int rl;
    if (ic->if_not_exists) {
        rl = snprintf(req, cap,
            "{\"mode\":\"create-object\",\"if_not_exists\":true,%.*s",
            (int)(len - 1), elem + 1);
    } else {
        rl = snprintf(req, cap,
            "{\"mode\":\"create-object\",%.*s",
            (int)(len - 1), elem + 1);
    }
    if (rl <= 0 || rl >= (int)cap) { free(req); ic->failed++; return; }

    char *resp = NULL; size_t resp_len = 0;
    if (query_collect(ic->port, req, (size_t)rl, &resp, &resp_len) != 0 || !resp) {
        ic->failed++; free(req); free(resp);
        return;
    }
    if (strstr(resp, "\"status\":\"created\""))      ic->created++;
    else if (strstr(resp, "\"status\":\"exists\""))  ic->skipped++;
    else if (strstr(resp, "\"error\""))              ic->failed++;
    else                                             ic->created++;
    free(req);
    free(resp);
}

int cmd_import_schema(int port, const char *in_path, int if_not_exists) {
    if (!in_path || !in_path[0]) {
        fprintf(stderr, "Error: input path required\n");
        return 1;
    }
    FILE *f = fopen_shed(in_path, "r");
    if (!f) {
        fprintf(stderr, "Error: cannot open %s: %s\n", in_path, strerror(errno));
        return 1;
    }
    fseek(f, 0, SEEK_END);
    long sz = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (sz <= 0 || sz > 100L * 1024 * 1024) {
        fprintf(stderr, "Error: manifest is empty or larger than 100 MB\n");
        fclose(f);
        return 1;
    }
    char *buf = malloc((size_t)sz + 1);
    if (!buf) { fclose(f); return 1; }
    if (fread(buf, 1, (size_t)sz, f) != (size_t)sz) {
        fprintf(stderr, "Error: short read on %s\n", in_path);
        free(buf); fclose(f); return 1;
    }
    buf[sz] = '\0';
    fclose(f);

    /* Find the top-level "objects" array and walk it. */
    const char *p = strstr(buf, "\"objects\"");
    if (!p) {
        fprintf(stderr, "Error: manifest missing 'objects' array\n");
        free(buf);
        return 1;
    }
    p = strchr(p, '[');
    if (!p) {
        fprintf(stderr, "Error: malformed manifest\n");
        free(buf);
        return 1;
    }

    ImportCtx ic = { port, if_not_exists, 0, 0, 0 };
    walk_object_array(p, import_one_object, &ic);
    free(buf);

    fprintf(stderr,
        "import complete: created=%d skipped=%d failed=%d\n",
        ic.created, ic.skipped, ic.failed);
    return ic.failed > 0 ? 1 : 0;
}

/* CLI: read local file, base64-encode, send put-file JSON, print server response. */
int cmd_put_file_tcp(int port, const char *dir, const char *object,
                     const char *local_path, int if_not_exists) {
    /* Open first, then fstat the fd — CodeQL flagged the prior
       stat()-then-open() as a TOCTOU race. The fd we use to read is the
       fd we measured; nobody can swap the file underneath us. */
    int fd = open_shed(local_path, O_RDONLY);
    if (fd < 0) {
        fprintf(stderr, "{\"error\":\"source file not found: %s\"}\n", local_path);
        return 1;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)) {
        close(fd);
        fprintf(stderr, "{\"error\":\"%s is not a regular file\"}\n", local_path);
        return 1;
    }
    size_t raw_len = (size_t)st.st_size;

    uint8_t *raw = malloc(raw_len ? raw_len : 1);
    if (!raw) { close(fd); fprintf(stderr, "{\"error\":\"out of memory\"}\n"); return 1; }
    size_t r = 0;
    while (r < raw_len) {
        ssize_t n = read(fd, raw + r, raw_len - r);
        if (n <= 0) break;
        r += (size_t)n;
    }
    close(fd);
    if (r != raw_len) { free(raw); fprintf(stderr, "{\"error\":\"read failed\"}\n"); return 1; }

    size_t enc_sz = b64_encoded_size(raw_len);
    char *enc = malloc(enc_sz + 1);
    if (!enc) { free(raw); fprintf(stderr, "{\"error\":\"out of memory\"}\n"); return 1; }
    b64_encode(raw, raw_len, enc);
    free(raw);

    const char *filename = strrchr(local_path, '/');
    filename = filename ? filename + 1 : local_path;

    /* Build JSON: {"mode":"put-file","dir":"D","object":"O","filename":"F","data":"B64"[,"if_not_exists":true]}
       Names are JSON-escaped so a local path containing a quote or
       backslash can never produce a malformed request. */
    char *edir = json_escape_const(dir);
    char *eobj = json_escape_const(object);
    char *efile = json_escape_const(filename);
    if (!edir || !eobj || !efile) {
        free(edir); free(eobj); free(efile); free(enc);
        fprintf(stderr, "{\"error\":\"out of memory\"}\n");
        return 1;
    }
    size_t json_cap = enc_sz + 256 + strlen(edir) + strlen(eobj) + strlen(efile);
    char *json = malloc(json_cap);
    if (!json) {
        free(edir); free(eobj); free(efile); free(enc);
        fprintf(stderr, "{\"error\":\"out of memory\"}\n");
        return 1;
    }
    int jl = snprintf(json, json_cap,
        "{\"mode\":\"put-file\",\"dir\":\"%s\",\"object\":\"%s\",\"filename\":\"%s\",%s\"data\":\"%s\"}",
        edir, eobj, efile, if_not_exists ? "\"if_not_exists\":true," : "", enc);
    free(edir); free(eobj); free(efile);
    free(enc);
    if (jl < 0 || (size_t)jl >= json_cap) {
        free(json); fprintf(stderr, "{\"error\":\"json build failed\"}\n"); return 1;
    }

    char *resp = NULL; size_t resp_len = 0;
    int rc = query_collect(port, json, (size_t)jl, &resp, &resp_len);
    free(json);
    if (rc != 0) {
        fprintf(stderr, "{\"error\":\"cannot connect to port %d\"}\n", port);
        return 1;
    }
    write(STDOUT_FILENO, resp, resp_len);
    write(STDOUT_FILENO, "\n", 1);
    free(resp);
    return 0;
}

/* CLI: send get-file JSON, parse response, decode base64, write to out_path (NULL=stdout). */
int cmd_get_file_tcp(int port, const char *dir, const char *object,
                     const char *filename, const char *out_path) {
    char *edir = json_escape_const(dir);
    char *eobj = json_escape_const(object);
    char *efile = json_escape_const(filename);
    if (!edir || !eobj || !efile) {
        free(edir); free(eobj); free(efile);
        fprintf(stderr, "{\"error\":\"out of memory\"}\n"); return 1;
    }
    size_t req_cap = strlen(edir) + strlen(eobj) + strlen(efile) + 96;
    char *json = malloc(req_cap);
    if (!json) {
        free(edir); free(eobj); free(efile);
        fprintf(stderr, "{\"error\":\"out of memory\"}\n"); return 1;
    }
    int jl = snprintf(json, req_cap,
        "{\"mode\":\"get-file\",\"dir\":\"%s\",\"object\":\"%s\",\"filename\":\"%s\"}",
        edir, eobj, efile);
    free(edir); free(eobj); free(efile);
    if (jl < 0 || (size_t)jl >= req_cap) {
        free(json); fprintf(stderr, "{\"error\":\"request too long\"}\n"); return 1;
    }

    char *resp = NULL; size_t resp_len = 0;
    if (query_collect(port, json, (size_t)jl, &resp, &resp_len) != 0) {
        free(json);
        fprintf(stderr, "{\"error\":\"cannot connect to port %d\"}\n", port);
        return 1;
    }
    free(json);

    /* NUL-terminate for JSON parsing. */
    char *resp_z = malloc(resp_len + 1);
    if (!resp_z) { free(resp); fprintf(stderr, "{\"error\":\"out of memory\"}\n"); return 1; }
    memcpy(resp_z, resp, resp_len);
    resp_z[resp_len] = '\0';
    free(resp);

    /* Extract "data" (base64 payload) + "status" from the server response. */
    JsonObj resp_obj;
    json_parse_object(resp_z, resp_len, &resp_obj);
    char *data = json_obj_strdup(&resp_obj, "data");
    if (!data) {
        /* Server returned error or unexpected shape — surface it verbatim. */
        fprintf(stderr, "%s\n", resp_z);
        free(resp_z);
        return 1;
    }
    char *status = json_obj_strdup(&resp_obj, "status");

    size_t b64_len = strlen(data);
    size_t cap = b64_decoded_maxsize(b64_len);
    uint8_t *raw = malloc(cap ? cap : 1);
    size_t raw_len = 0;
    if (!raw || b64_decode(data, b64_len, raw, &raw_len) != 0) {
        free(raw); free(data); free(status); free(resp_z);
        fprintf(stderr, "{\"error\":\"invalid base64 in response\"}\n");
        return 1;
    }

    int ofd = STDOUT_FILENO;
    int close_out = 0;
    int using_tmp = 0;
    char tmp_out[PATH_MAX];
    mode_t keep_mode = 0;
    int have_mode = 0;
    if (out_path) {
        /* Replace an absent or single-link regular file atomically (tmp +
           rename) so a failed write leaves the old destination intact.
           Symlinks, FIFOs and devices (e.g. /dev/null) are written through
           directly as before, and so is a hard-linked file (rename would
           break the other links and ownership). */
        struct stat ost;
        int exists = lstat(out_path, &ost) == 0;
        /* Rename-over only for a single-link regular file the caller owns
           and can write: anything else (read-only, someone else's file)
           keeps the old write-through behaviour. */
        int direct = exists && !(S_ISREG(ost.st_mode) && ost.st_nlink <= 1 &&
                                 ost.st_uid == geteuid() && access(out_path, W_OK) == 0);
        if (!direct) {
            int opened = 0;
            for (int attempt = 0; attempt < 8 && !opened; attempt++) {
                uint64_t nonce = now_us() ^ ((uint64_t)getpid() << 32) ^ (uint64_t)attempt;
                int k = snprintf(tmp_out, sizeof(tmp_out), "%s.tmp.%d.%llu",
                                 out_path, (int)getpid(), (unsigned long long)nonce);
                if (k < 0 || (size_t)k >= sizeof(tmp_out)) break;  /* ENAMETOOLONG */
                ofd = open_shed(tmp_out, O_WRONLY | O_CREAT | O_EXCL, 0644);
                if (ofd >= 0) {
                    opened = 1;
                    using_tmp = 1;
                    if (exists) { keep_mode = ost.st_mode & 07777; have_mode = 1; }
                    if (exists) (void)fchown(ofd, (uid_t)-1, ost.st_gid);   /* keep the group; failure is harmless */
                } else if (errno != EEXIST) {
                    break;
                }
            }
            if (!opened) direct = 1;  /* write through as today */
        }
        if (direct) {
            ofd = open_shed(out_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (ofd < 0) {
                free(raw); free(data); free(status); free(resp_z);
                fprintf(stderr, "{\"error\":\"cannot open output %s\"}\n", out_path);
                return 1;
            }
        } else if (have_mode && fchmod(ofd, keep_mode) != 0) {
            close(ofd); unlink(tmp_out);
            free(raw); free(data); free(status); free(resp_z);
            fprintf(stderr, "{\"error\":\"cannot set output mode %s\"}\n", out_path);
            return 1;
        }
        close_out = 1;
    }
    int werr = write_all(ofd, raw, raw_len);
    if (using_tmp && werr == 0 && shard_fsync(ofd) != 0) werr = -1;
    if (close_out && close(ofd) != 0) werr = -1;
    if (using_tmp) {
        if (werr == 0 && rename(tmp_out, out_path) != 0) {
            if (errno == EPERM || errno == EACCES) {
                /* Defensive: the destination is caller-owned and writable, so a
                   refused rename is unexpected; write through as before. */
                int wfd = open_shed(out_path, O_WRONLY | O_TRUNC);
                if (wfd >= 0) {
                    werr = write_all(wfd, raw, raw_len);
                    if (close(wfd) != 0) werr = -1;
                } else {
                    werr = -1;
                }
            } else {
                werr = -1;
            }
        } else if (werr == 0) {
            (void)fsync_parent_dir(out_path);
        }
        unlink(tmp_out);   /* no-op after a successful rename */
    }
    free(raw); free(data); free(status); free(resp_z);
    if (werr != 0) { fprintf(stderr, "{\"error\":\"write failed\"}\n"); return 1; }
    if (out_path) fprintf(stderr, "{\"status\":\"ok\",\"filename\":\"%s\",\"bytes\":%zu,\"out\":\"%s\"}\n",
                          filename, raw_len, out_path);
    return 0;
}
