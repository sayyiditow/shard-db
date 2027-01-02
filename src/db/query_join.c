#include "types.h"
#include "slotcask.h"
#include "simd.h"
#include "bitmap.h"
#include "trigram.h"
#include "io_direct.h"
#include "query_internal.h"
#include "typed_index.h"
#include "typed_row.h"
#include <math.h>
#include <dirent.h>
#include <stdarg.h>
/* ========== Joins (find-side) ==========
 * Parse, resolve, lookup and emit join results. Joined queries always return
 * tabular {"columns":[...],"rows":[[...]]} with fully-namespaced column names.
 */

/* typed_field_to_buf_raw and decode_idx_to_buf are declared in query_internal.h */

/* ── Join error helpers (fragments are already JSON-escaped) ───── */

#ifdef TEST_BUILD
static int g_join_test_fail_alloc;
void join_test_set_fail_alloc(int fail_n) { g_join_test_fail_alloc = fail_n; }
static int join_test_should_fail_alloc(void) {
    if (g_join_test_fail_alloc > 0 && --g_join_test_fail_alloc == 0) return 1;
    return 0;
}
#else
static int join_test_should_fail_alloc(void) { return 0; }
#endif

static const char *join_err_fallback(const char *fmt) {
    if (!fmt) return "invalid join specification";
    if (strstr(fmt, "too many joins")) return "too many joins (max 16)";
    if (strstr(fmt, "too many fields")) return "too many fields";
    if (strstr(fmt, "entry too long")) return "join entry too long";
    if (strstr(fmt, "non-empty array")) return "join must be a non-empty array";
    if (strstr(fmt, "entries must be objects")) return "join entries must be objects";
    if (strstr(fmt, "unterminated")) return "unterminated join array";
    if (strstr(fmt, "trailing garbage")) return "trailing garbage after join array";
    if (strstr(fmt, "invalid join array")) return "invalid join array";
    if (strstr(fmt, "'as'") || strstr(fmt, "as]")) return "invalid join 'as'";
    if (strstr(fmt, "object")) return "invalid join object";
    if (strstr(fmt, "local")) return "invalid join local field";
    if (strstr(fmt, "remote")) return "invalid join remote field";
    if (strstr(fmt, "type")) return "invalid join type";
    if (strstr(fmt, "fields")) return "invalid join fields";
    if (strstr(fmt, "field")) return "invalid join field";
    return "invalid join specification";
}

void join_errf(char *buf, size_t cap, const char *fmt, const char *name) {
    if (!buf || cap == 0) return;
    buf[0] = '\0';
    char raw[1024];
    int n;
    if (name) n = snprintf(raw, sizeof(raw), fmt, name);
    else n = snprintf(raw, sizeof(raw), "%s", fmt);
    if (n < 0 || (size_t)n >= sizeof(raw)) {
        const char *fb = join_err_fallback(fmt);
        snprintf(buf, cap, "%s", fb);
        return;
    }
    int en = json_escape_into(buf, cap - 1, raw, (size_t)n); /* reserve NUL */
    if (en < 0) {
        const char *fb = join_err_fallback(fmt);
        snprintf(buf, cap, "%s", fb);
    } else {
        buf[en] = '\0';
    }
}

static void join_emit_error(const char *fmt, const char *name) {
    char buf[2048];
    join_errf(buf, sizeof(buf), fmt, name);
    find_write_error("{\"error\":\"%s\"}\n", buf);
}

static void join_emit_error2(const char *fmt, const char *a, const char *b) {
    char raw[1024];
    int n = snprintf(raw, sizeof(raw), fmt, a ? a : "", b ? b : "");
    char buf[6144];
    if (n < 0 || (size_t)n >= sizeof(raw)) {
        const char *fb = join_err_fallback(fmt);
        snprintf(buf, sizeof(buf), "%s", fb);
    } else {
        int en = json_escape_into(buf, sizeof(buf) - 1, raw, (size_t)n);
        if (en < 0) {
            const char *fb = join_err_fallback(fmt);
            snprintf(buf, sizeof(buf), "%s", fb);
        } else {
            buf[en] = '\0';
        }
    }
    find_write_error("{\"error\":\"%s\"}\n", buf);
}

/* Decode a raw JSON string span into out. 0 ok, -1 not a well-formed string,
   -2 output too long, -3 out of memory. Uses the project JSON decoder
   (rejects embedded NUL and malformed escapes). */
static int join_json_string(const char *v, size_t vl, char *out, size_t outcap,
                            size_t *outlen) {
    if (!v || vl < 2 || v[0] != '"' || v[vl - 1] != '"') return -1;
    char *dec = NULL; size_t dl = 0;
    errno = 0;   /* the -3 (out of memory) mapping below reads errno: start from a known value */
    if (json_unescape_cstring(v + 1, vl - 2, &dec, &dl) != 0) {
        free(dec);
        return errno == ENOMEM ? -3 : -1;
    }
    if (dl >= outcap) { free(dec); return -2; }
    memcpy(out, dec, dl);
    out[dl] = '\0';
    if (outlen) *outlen = dl;
    free(dec);
    return 0;
}

static int join_key_is(const char *name, size_t nlen, const char *want) {
    size_t wl = strlen(want);
    return nlen == wl && memcmp(name, want, wl) == 0;
}

static int join_field_has_control(const char *s, size_t n) {
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c < 0x20 || c == 0x7F) return 1;
    }
    return 0;
}

static int join_explicit_as_valid(const char *s) {
    size_t n = strlen(s);
    if (n < 1 || n > 64) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
              (c >= '0' && c <= '9') || c == '_' || c == '-'))
            return 0;
    }
    return 1;
}

int join_specs_validate(const JoinSpec *specs, int n, char *err, size_t errcap) {
    if (err && errcap) err[0] = '\0';
    if (!specs && n > 0) {
        join_errf(err, errcap, "invalid join specification", NULL);
        return -1;
    }
    if (n > 16) {
        join_errf(err, errcap, "too many joins (max 16)", NULL);
        return -1;
    }
    for (int i = 0; i < n; i++) {
        const JoinSpec *j = &specs[i];
        if (!j->object[0] || !j->local_field[0] || !j->remote_field[0]) {
            join_errf(err, errcap, "join entry requires object, local, and remote", NULL);
            return -1;
        }
        if (!is_valid_object(j->object)) {
            join_errf(err, errcap, "invalid join object [%s]", j->object);
            return -1;
        }
        if (j->as_explicit) {
            if (!join_explicit_as_valid(j->as_name)) {
                join_errf(err, errcap, "invalid join 'as' [%s]", j->as_name);
                return -1;
            }
        } else if (!j->as_name[0]) {
            join_errf(err, errcap, "invalid join 'as'", NULL);
            return -1;
        }
        int total = j->proj_count + (j->include_remote_key ? 1 : 0);
        if (j->proj_count < 0 || j->proj_count > MAX_FIELDS || total > MAX_FIELDS) {
            join_errf(err, errcap, "too many fields", NULL);
            return -1;
        }
        for (int k = 0; k < j->proj_count; k++) {
            const char *f = j->proj_fields[k];
            size_t fl = strlen(f);
            if (fl == 0 || fl > 255 || join_field_has_control(f, fl)) {
                join_errf(err, errcap, "invalid join field", NULL);
                return -1;
            }
            if (j->include_remote_key && strcmp(f, "key") == 0) {
                join_errf(err, errcap, "duplicate join field [%s]", "key");
                return -1;
            }
            for (int m = 0; m < k; m++) {
                if (strcmp(j->proj_fields[m], f) == 0) {
                    join_errf(err, errcap, "duplicate join field [%s]", f);
                    return -1;
                }
            }
        }
    }
    return 0;
}

static int parse_one_join_obj(const char *obj_buf, JoinSpec *j,
                              char *err, size_t errcap) {
    memset(j, 0, sizeof(*j));
    j->type = JOIN_INNER;

    JsonObj jobj;
    /* json_parse_object tolerates missing/double commas; the entry gets the strict validator. */
    if (typed_json_validate(obj_buf) != 0 ||
        json_parse_object(obj_buf, strlen(obj_buf), &jobj) < 0) {
        join_errf(err, errcap, "invalid join entry", NULL);
        return -1;
    }
    for (int a = 1; a < jobj.n; a++)
        for (int b = 0; b < a; b++)
            if (jobj.f[a].nlen == jobj.f[b].nlen &&
                memcmp(jobj.f[a].name, jobj.f[b].name, jobj.f[a].nlen) == 0) {
                join_errf(err, errcap, "duplicate key in join entry", NULL);
                return -1;
            }

    for (int fi = 0; fi < jobj.n; fi++) {
        const char *name = jobj.f[fi].name;
        size_t nlen = jobj.f[fi].nlen;
        const char *v = jobj.f[fi].val;
        size_t vl = jobj.f[fi].vlen;
        if (join_key_is(name, nlen, "object")) {
            int rc = join_json_string(v, vl, j->object, sizeof(j->object), NULL);
            if (rc == -1) { join_errf(err, errcap, "invalid join object", NULL); return -1; }
            if (rc == -2) { join_errf(err, errcap, "join token too long", NULL); return -1; }
            if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
        } else if (join_key_is(name, nlen, "local")) {
            int rc = join_json_string(v, vl, j->local_field, sizeof(j->local_field), NULL);
            if (rc == -1) { join_errf(err, errcap, "invalid join local field", NULL); return -1; }
            if (rc == -2) { join_errf(err, errcap, "join token too long", NULL); return -1; }
            if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
        } else if (join_key_is(name, nlen, "remote")) {
            int rc = join_json_string(v, vl, j->remote_field, sizeof(j->remote_field), NULL);
            if (rc == -1) { join_errf(err, errcap, "invalid join remote field", NULL); return -1; }
            if (rc == -2) { join_errf(err, errcap, "join token too long", NULL); return -1; }
            if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
        } else if (join_key_is(name, nlen, "as")) {
            size_t dl = 0;
            int rc = join_json_string(v, vl, j->as_name, sizeof(j->as_name), &dl);
            if (rc == -2) { join_errf(err, errcap, "join token too long", NULL); return -1; }
            if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
            if (rc == -1 || dl == 0) { join_errf(err, errcap, "invalid join 'as'", NULL); return -1; }
            j->as_explicit = 1;
        } else if (join_key_is(name, nlen, "type")) {
            char tbuf[16];
            size_t tl = 0;
            int rc = join_json_string(v, vl, tbuf, sizeof(tbuf), &tl);
            if (rc == -1) { join_errf(err, errcap, "invalid join type", NULL); return -1; }
            if (rc == -2) { join_errf(err, errcap, "invalid join type", NULL); return -1; }
            if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
            if (strcmp(tbuf, "inner") == 0) j->type = JOIN_INNER;
            else if (strcmp(tbuf, "left") == 0) j->type = JOIN_LEFT;
            else { join_errf(err, errcap, "invalid join type", NULL); return -1; }
        } else if (join_key_is(name, nlen, "fields")) {
            if (vl < 2 || v[0] != '[' || v[vl - 1] != ']') {
                join_errf(err, errcap, "join fields must be an array", NULL);
                return -1;
            }
            const char *p = v + 1;
            const char *end = v + vl - 1;
            int entries = 0;
            for (;;) {
                while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
                if (p >= end) {
                    if (entries == 0) join_errf(err, errcap, "join fields must be a non-empty array", NULL);
                    else join_errf(err, errcap, "invalid join fields array", NULL);
                    return -1;
                }
                if (*p != '"') {
                    join_errf(err, errcap, "join field must be a string", NULL);
                    return -1;
                }
                const char *q = p + 1;
                while (q < end) {
                    if (*q == '\\' && q + 1 < end) { q += 2; continue; }
                    if (*q == '"') break;
                    q++;
                }
                if (q >= end || *q != '"') {
                    join_errf(err, errcap, "invalid join fields array", NULL);
                    return -1;
                }
                char fbuf[256];
                size_t fl = 0;
                int rc = join_json_string(p, (size_t)(q - p + 1), fbuf, sizeof(fbuf), &fl);
                if (rc == -2) { join_errf(err, errcap, "join field too long", NULL); return -1; }
                if (rc == -3) { join_errf(err, errcap, "out of memory", NULL); return -1; }
                if (rc == -1) { join_errf(err, errcap, "join field must be a string", NULL); return -1; }
                if (fl == 0) { join_errf(err, errcap, "join field must be a non-empty string", NULL); return -1; }
                if (fl > 255 || join_field_has_control(fbuf, fl)) {
                    join_errf(err, errcap, "invalid join field", NULL);
                    return -1;
                }
                if (strcmp(fbuf, "key") == 0) {
                    if (j->include_remote_key) {
                        join_errf(err, errcap, "duplicate join field [%s]", "key");
                        return -1;
                    }
                    j->include_remote_key = 1;
                } else {
                    for (int k = 0; k < j->proj_count; k++) {
                        if (strcmp(j->proj_fields[k], fbuf) == 0) {
                            join_errf(err, errcap, "duplicate join field [%s]", fbuf);
                            return -1;
                        }
                    }
                    if (j->proj_count + (j->include_remote_key ? 1 : 0) >= MAX_FIELDS) {
                        join_errf(err, errcap, "too many fields", NULL);
                        return -1;
                    }
                    memcpy(j->proj_fields[j->proj_count], fbuf, fl + 1);
                    j->proj_count++;
                }
                entries++;
                p = q + 1;
                while (p < end && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++;
                if (p >= end) break;
                if (*p == ',') {
                    p++;
                    continue;
                }
                join_errf(err, errcap, "invalid join fields array", NULL);
                return -1;
            }
            if (entries == 0) {
                join_errf(err, errcap, "join fields must be a non-empty array", NULL);
                return -1;
            }
        } else {
            join_errf(err, errcap, "unknown key in join entry", NULL);
            return -1;
        }
    }

    if (!j->object[0] || !j->local_field[0] || !j->remote_field[0]) {
        join_errf(err, errcap, "join entry requires object, local, and remote", NULL);
        return -1;
    }
    if (!j->as_explicit) {
        snprintf(j->as_name, sizeof(j->as_name), "%s", j->object);
    }
    return 0;
}

int parse_joins_json(const char *json, JoinSpec **out, int *count,
                     char *err, size_t errcap) {
    if (out) *out = NULL;
    if (count) *count = 0;
    if (err && errcap) err[0] = '\0';
    if (!out || !count) return -1;
    if (!json || !json[0]) return 0;

    const char *p = json_skip(json);
    if (*p != '[') {
        join_errf(err, errcap, "join must be a non-empty array", NULL);
        return -1;
    }
    p++;
    p = json_skip(p);
    if (*p == ']') {
        join_errf(err, errcap, "join must be a non-empty array", NULL);
        return -1;
    }

    char entry_buf[MAX_LINE];
    int n = 0;
    JoinSpec tmp;   /* ~70 KB: fine on the 8 MB worker stacks */
    /* Pass 1: validate grammar and count entries (no JoinSpec array alloc). */
    for (;;) {
        p = json_skip(p);
        if (*p != '{') {
            if (!*p) join_errf(err, errcap, "unterminated join array", NULL);
            else join_errf(err, errcap, "join entries must be objects", NULL);
            return -1;
        }
        if (n >= 16) {
            join_errf(err, errcap, "too many joins (max 16)", NULL);
            return -1;
        }
        const char *end = json_skip_value(p);
        if (end <= p || end[-1] != '}') {
            join_errf(err, errcap, "invalid join entry", NULL);
            return -1;
        }
        size_t elen = (size_t)(end - p);
        if (elen >= sizeof(entry_buf)) {
            join_errf(err, errcap, "join entry too long", NULL);
            return -1;
        }
        memcpy(entry_buf, p, elen);
        entry_buf[elen] = '\0';
        if (parse_one_join_obj(entry_buf, &tmp, err, errcap) < 0) return -1;
        if (join_specs_validate(&tmp, 1, err, errcap) < 0) return -1;
        n++;
        p = json_skip(end);
        if (*p == ',') {
            p++;
            p = json_skip(p);
            if (*p == ']' || !*p) {
                join_errf(err, errcap, "invalid join array", NULL);
                return -1;
            }
            continue;
        }
        if (*p == ']') { p++; break; }
        if (!*p) {
            join_errf(err, errcap, "unterminated join array", NULL);
            return -1;
        }
        join_errf(err, errcap, "invalid join array", NULL);
        return -1;
    }
    p = json_skip(p);
    if (*p) {
        join_errf(err, errcap, "trailing garbage after join array", NULL);
        return -1;
    }
    if (n < 1) {
        join_errf(err, errcap, "join must be a non-empty array", NULL);
        return -1;
    }

    JoinSpec *arr = join_test_should_fail_alloc() ? NULL
                    : calloc((size_t)n, sizeof(*arr));
    if (!arr) {
        join_errf(err, errcap, "out of memory", NULL);
        return -1;
    }

    /* Pass 2: fill exactly `n` specs. */
    p = json_skip(json);
    p++;
    for (int i = 0; i < n; i++) {
        p = json_skip(p);
        if (*p != '{') {
            free(arr);
            join_errf(err, errcap, "invalid join entry", NULL);
            return -1;
        }
        const char *end = json_skip_value(p);
        size_t elen = (size_t)(end - p);
        if (elen >= sizeof(entry_buf)) {
            free(arr);
            join_errf(err, errcap, "join entry too long", NULL);
            return -1;
        }
        memcpy(entry_buf, p, elen);
        entry_buf[elen] = '\0';
        if (parse_one_join_obj(entry_buf, &arr[i], err, errcap) < 0) {
            free(arr);
            return -1;
        }
        p = json_skip(end);
        if (i + 1 < n) {
            if (*p != ',') {
                free(arr);
                join_errf(err, errcap, "invalid join array", NULL);
                return -1;
            }
            p++;
        }
    }
    if (join_specs_validate(arr, n, err, errcap) < 0) {
        free(arr);
        return -1;
    }
    *out = arr;
    *count = n;
    return 0;
}

void free_joins(JoinSpec *arr, int n) {
    (void)n;
    free(arr);
}

int join_collect_objects(const char *join_json, char names[][256], int cap,
                         int *n, char *err, size_t errcap) {
    if (n) *n = 0;
    if (err && errcap) err[0] = '\0';
    if (!join_json || !join_json[0]) return 0;
    JoinSpec *arr = NULL; int cnt = 0;
    if (parse_joins_json(join_json, &arr, &cnt, err, errcap) < 0) return -1;
    int un = 0;
    for (int i = 0; i < cnt; i++) {
        int seen = 0;
        for (int k = 0; k < un; k++) {
            if (strcmp(names[k], arr[i].object) == 0) { seen = 1; break; }
        }
        if (seen) continue;
        if (un >= cap) {
            join_errf(err, errcap, "too many joins (max 16)", NULL);
            free_joins(arr, cnt);
            return -1;
        }
        snprintf(names[un], 256, "%s", arr[i].object);
        un++;
    }
    if (n) *n = un;
    free_joins(arr, cnt);
    return 0;
}

static int join_count_parts(const char *s, int *valid) {
    *valid = 1;
    if (!s || !s[0]) { *valid = 0; return 0; }
    int n = 0;
    const char *p = s;
    for (;;) {
        const char *plus = strchr(p, '+');
        size_t len = plus ? (size_t)(plus - p) : strlen(p);
        if (len == 0) { *valid = 0; return 0; }
        n++;
        if (!plus) break;
        p = plus + 1;
        if (!*p) { *valid = 0; return 0; }
    }
    return n;
}

/* Validate join specs against driver schema + load remote schemas + pre-resolve
   field pointers. Writes {"error":...} to OUT on failure. */
int resolve_joins(JoinSpec *joins, int n, const char *db_root,
                         const char *driver_object, FieldSchema *driver_fs) {
    for (int i = 0; i < n; i++) {
        if (strcmp(joins[i].as_name, driver_object) == 0) {
            join_emit_error("join 'as' [%s] collides with driver object name",
                joins[i].as_name);
            return -1;
        }
        for (int k = 0; k < i; k++) {
            if (strcmp(joins[i].as_name, joins[k].as_name) == 0) {
                join_emit_error("duplicate join 'as' [%s]", joins[i].as_name);
                return -1;
            }
        }
    }

    for (int i = 0; i < n; i++) {
        JoinSpec *j = &joins[i];

        j->remote_sch = load_schema(db_root, j->object);
        if (j->remote_sch.splits <= 0) {
            join_emit_error("join remote object [%s] not found", j->object);
            return -1;
        }
        init_field_schema(&j->remote_fs, db_root, j->object);

        /* Open the remote's registry entry here, on the request thread,
           before any scan starts. Left lazy, the first lookup happens inside
           an IO-pool scan callback: every pool thread can then park in the
           registry's single-flight wait while the opener (a request thread)
           needs those same pool threads to finish slotcask_open — a pool
           starvation deadlock after a vacuum invalidated the entry. The
           caller's object read locks keep the entry from being invalidated
           again until the query ends. */
        {
            SlotcaskSchemaInfo winfo = {
                .splits = j->remote_sch.splits, .slot_size = j->remote_sch.slot_size,
                .streams = j->remote_sch.streams,
            };
            SlotcaskDb *wdb SDB_REG_REF = slotcask_registry_get(db_root, j->object, &winfo);
            if (!wdb) {
                join_emit_error("join remote object [%s] could not be opened", j->object);
                return -1;
            }
        }

        const TypedSchema *dts = driver_fs ? driver_fs->ts : NULL;
        j->local_is_composite = (strchr(j->local_field, '+') != NULL);
        j->local_tf = NULL;
        int lparts = 1;
        if (j->local_is_composite) {
            int lvalid = 0;
            lparts = join_count_parts(j->local_field, &lvalid);
            if (!lvalid) {
                join_emit_error("join local field [%s] not found", j->local_field);
                return -1;
            }
            const char *p = j->local_field;
            for (;;) {
                const char *plus = strchr(p, '+');
                size_t len = plus ? (size_t)(plus - p) : strlen(p);
                char part[256];
                if (len >= sizeof(part)) {
                    join_emit_error("join token too long", NULL);
                    return -1;
                }
                memcpy(part, p, len);
                part[len] = '\0';
                if (!dts || typed_field_index(dts, part) < 0) {
                    join_emit_error("join local field [%s] not found", part);
                    return -1;
                }
                if (!plus) break;
                p = plus + 1;
            }
        } else {
            int idx = dts ? typed_field_index(dts, j->local_field) : -1;
            if (idx < 0) {
                join_emit_error("join local field [%s] not found", j->local_field);
                return -1;
            }
            j->local_tf = &dts->fields[idx];
        }

        if (strcmp(j->remote_field, "key") == 0) {
            j->remote_is_key = 1;
            if (j->local_is_composite) {
                join_emit_error("composite local field cannot join remote 'key'", NULL);
                return -1;
            }
        } else {
            j->remote_is_key = 0;
            int rvalid = 0;
            int rparts = join_count_parts(j->remote_field, &rvalid);
            if (!rvalid) {
                join_emit_error("join remote field [%s] invalid", j->remote_field);
                return -1;
            }
            if (lparts != rparts) {
                join_emit_error("join composite field arity mismatch", NULL);
                return -1;
            }
            if (!field_has_index_type(db_root, j->object, j->remote_field, IT_BTREE)) {
                join_emit_error2("join remote field [%s.%s] must be 'key' or have a btree index",
                    j->object, j->remote_field);
                return -1;
            }
        }

        if (j->proj_count == 0 && !j->include_remote_key) {
            /* No explicit fields → all non-tombstoned remote fields */
            if (j->remote_fs.ts) {
                for (int k = 0; k < j->remote_fs.ts->nfields && j->proj_count < MAX_FIELDS; k++) {
                    if (j->remote_fs.ts->fields[k].removed) continue;
                    strncpy(j->proj_fields[j->proj_count],
                            j->remote_fs.ts->fields[k].name, 255);
                    j->proj_fields[j->proj_count][255] = '\0';
                    j->proj_tfs[j->proj_count] = &j->remote_fs.ts->fields[k];
                    j->proj_count++;
                }
            }
        } else {
            /* Belt-and-suspenders re-term — proj_fields[] is null-terminated
               at population. */
            for (int k = 0; k < j->proj_count; k++) j->proj_fields[k][255] = '\0';
            for (int k = 0; k < j->proj_count; k++) {
                if (strchr(j->proj_fields[k], '+')) {
                    join_emit_error("composite projection field [%s] not supported",
                        j->proj_fields[k]);
                    return -1;
                }
                if (j->remote_fs.ts) {
                    int idx = typed_field_index(j->remote_fs.ts, j->proj_fields[k]);
                    if (idx >= 0) {
                        j->proj_tfs[k] = &j->remote_fs.ts->fields[idx];
                    } else {
                        join_emit_error2("join field [%s.%s] not found",
                            j->object, j->proj_fields[k]);
                        return -1;
                    }
                }
            }
        }
    }
    return 0;
}

/* Extract the local field value from a driver record into buf.
   Handles composite (a+b → concat values). Returns written length (0 = empty).
   A NULL local field also returns 0: NULL joins nothing, and probing the
   zero-encoded bytes would falsely match a remote zero-valued key. */


/* Forward decl — definition lives near btree_dispatch below. */




/* Btree search callback — keeps the smallest hash16 seen across index
   shards. Entries inside a shard are ordered by (value, hash16), so a
   shard's first hit is its smallest; the callback still returns -1 so
   each shard stops after that hit, and the mutex picks the global
   minimum across shards (deterministic match). */
typedef struct { pthread_mutex_t mu; uint8_t hash[16]; int found; } JoinBtHit;
static int join_bt_first_cb(const char *val, size_t vlen, const uint8_t *hash16, void *ctx) {
    (void)val; (void)vlen;
    JoinBtHit *h = (JoinBtHit *)ctx;
    pthread_mutex_lock(&h->mu);
    if (!h->found || memcmp(hash16, h->hash, 16) < 0) {
        memcpy(h->hash, hash16, 16);
        h->found = 1;
    }
    pthread_mutex_unlock(&h->mu);
    return -1;  /* stop this shard after its first hit */
}

/* Look up the remote record for one join. Returns 1 if found, 0 otherwise.
   On success, *out_rr is populated; caller must release_record_ref(out_rr).
   Storage-version-agnostic: read_record_ref dispatches v1/v2 internally. */
/* Resolve one join from complete logical values, not a fixed-size display
   buffer or bytes encoded for the driver's potentially different layout. */
int resolve_join_record(const JoinSpec *j,const char *root,
    const TypedSchema *driver_ts,const uint8_t *raw,size_t len,uint8_t flags,
    size_t budget,RecordRef *out){
    if(!j||!driver_ts||!out){errno=EINVAL;return -1;}
    memset(out,0,sizeof(*out));
    if(j->remote_is_key){
        char *text=NULL;size_t n=0;
        int rc=typed_query_named_text(driver_ts,raw,len,flags,j->local_field,budget,&text,&n);
        if(rc<=0)return rc;
        const uint8_t *key=(const uint8_t*)text;size_t keylen=n;uint8_t binary[16];
        if(j->remote_sch.auto_key==AK_UUID){
            if(n!=36||parse_uuid_string(text,binary)){free(text);return 0;}
            key=binary;keylen=16;
        }else if(j->remote_sch.auto_key==AK_SEQ){
            int64_t number=0;
            if(memchr(text,0,n)||parse_seq_key(text,&number)){free(text);return 0;}
            for(size_t i=0;i<8;i++)binary[i]=(uint8_t)((uint64_t)number>>(56-8*i));
            key=binary;keylen=8;
        }
        if(keylen>(size_t)j->remote_sch.max_key){free(text);return 0;}
        uint8_t hash[16];compute_hash_raw((const char*)key,keylen,hash);
        int rs=read_record_ref_status(root,j->object,&j->remote_sch,hash,out);
        if(rs<0){int error=errno;free(text);errno=error;return -1;}
        int found=rs==0;
        if(found&&(out->klen!=keylen||memcmp(out->key,key,keylen))){release_record_ref(out);found=0;}
        free(text);return found;
    }
    if(!j->remote_fs.ts){errno=EINVAL;return -1;}
    TypedRowView view;
    if(typed_row_open(driver_ts,raw,len,flags,&view))return -1;
    char local[256],remote[256];
    memcpy(local,j->local_field,sizeof(local));local[255]=0;
    memcpy(remote,j->remote_field,sizeof(remote));remote[255]=0;
    char *ls=NULL,*rs=NULL,*l=strtok_r(local,"+",&ls),*r=strtok_r(remote,"+",&rs);
    uint8_t key[544];size_t used=0;
    while(l&&r){
        int li=typed_field_index(driver_ts,l),ri=typed_field_index(j->remote_fs.ts,r);
        if(li<0||ri<0)return 0;
        TypedRowSpan span;if(typed_row_span(&view,(size_t)li,&span))return -1;
        if(span.is_null)return 0;
        char *text=NULL;size_t n=0;
        int rc=typed_query_named_text(driver_ts,raw,len,flags,l,budget,&text,&n);
        if(rc<=0)return rc;
        size_t width=0;
        rc=typed_index_text_key_into(j->remote_fs.ts,(size_t)ri,text,n,NULL,0,&width);
        if(rc<=0){int error=errno;free(text);if(!rc||error==EDOM)return 0;errno=error;return -1;}
        char *next_l=strtok_r(NULL,"+",&ls),*next_r=strtok_r(NULL,"+",&rs);
        int escape=next_r&&j->remote_fs.ts->fields[ri].type==FT_VARCHAR;
        size_t extra=escape?2:0;
        if(escape)for(size_t i=0;i<n;i++)extra+=text[i]==0;
        /* No admitted remote key can match a larger complete probe. */
        if(used>=sizeof(key)||width>sizeof(key)-used-1||
           extra>sizeof(key)-used-1-width){free(text);return 0;}
        /* The escape branch below writes 1 + n + extra bytes (separator,
           text, one 255 per NUL, two terminators); bound it by n itself. */
        if(escape&&(n>sizeof(key)-used-1||extra>sizeof(key)-used-1-n)){free(text);return 0;}
        key[used++]=0;
        if(escape){
            for(size_t i=0;i<n;i++){
                /* Each iteration writes at most 2 bytes; the pre-check above
                   already guarantees room, this keeps the bound local. */
                if(used+2>sizeof(key)){free(text);return 0;}
                key[used++]=(uint8_t)text[i];if(!text[i])key[used++]=255;
            }
            if(used+2>sizeof(key)){free(text);return 0;}
            key[used++]=0;key[used++]=0;
        }else{
            size_t written=0;
            rc=typed_index_text_key_into(j->remote_fs.ts,(size_t)ri,text,n,
                                          key+used,sizeof(key)-used,&written);
            if(rc!=1||written!=width){int error=errno;free(text);errno=error?error:EILSEQ;return -1;}
            used+=written;
        }
        free(text);l=next_l;r=next_r;
    }
    if(l||r||!used)return 0;
    JoinBtHit hit;
    memset(&hit, 0, sizeof(hit));
    if (pthread_mutex_init(&hit.mu, NULL) != 0) { errno = EAGAIN; return -1; }
    int search_rc = btree_idx_search(root,j->object,j->remote_field,j->remote_sch.splits,
                        (const char*)key+1,used-1,join_bt_first_cb,&hit);
    pthread_mutex_destroy(&hit.mu);
    if(search_rc!=0){
        errno=EIO;   /* fail closed: a remote index shard could not be
                        opened, and "no match" would silently drop the row
                        (inner) or emit a false null (left) */
        return -1;
    }
    if(!hit.found)return 0;
    int lookup=read_record_ref_status(root,j->object,&j->remote_sch,hit.hash,out);
    return lookup<0?-1:lookup==0;
}



/* Retained bounded-buffer compatibility entry for the regression rig. */
int buf_driver_values(const uint8_t *raw,size_t len,FieldSchema *fs,const char **names,int count,uint8_t flags,char *out,size_t cap){
    return typed_query_columns_into(raw,len,flags,fs,names,count,out,cap);
}

/* Emit one joined JSON column name (already JSON-escaped). */
static void join_emit_json_col(const char *prefix, const char *suffix, int *first) {
    char raw[600];
    int n = snprintf(raw, sizeof(raw), "%s.%s", prefix, suffix);
    if (n < 0) raw[0] = '\0';
    else if ((size_t)n >= sizeof(raw)) raw[sizeof(raw) - 1] = '\0';
    char esc[4096];
    int en = json_escape_into(esc, sizeof(esc) - 1, raw, strlen(raw));
    if (en < 0) en = json_escape_into(esc, sizeof(esc) - 1, "invalid", 7);
    if (en < 0) esc[0] = '\0'; else esc[en] = '\0';
    OUT("%s\"%s\"", (*first) ? "" : ",", esc);
    *first = 0;
}

/* Emit one joined CSV header cell (RFC-4180 quoting through csv_emit_cell). */
static void join_emit_csv_col(const char *prefix, const char *suffix,
                              char delim, int *first) {
    if (!*first) OUT("%c", delim);
    char raw[600];
    int n = snprintf(raw, sizeof(raw), "%s.%s", prefix, suffix);
    if (n < 0) raw[0] = '\0';
    else if ((size_t)n >= sizeof(raw)) raw[sizeof(raw) - 1] = '\0';
    csv_emit_cell(raw, delim);
    *first = 0;
}

/* Emit the CSV header line for a joined query (driver + joins, prefixed columns). */
void emit_joined_csv_header(const char *driver_object,
                                   FieldSchema *driver_fs,
                                   const JoinSpec *joins, int njoins,
                                   const char **driver_proj, int driver_proj_count,
                                   char delim) {
    int first = 1;
    join_emit_csv_col(driver_object, "key", delim, &first);
    if (driver_proj_count > 0) {
        for (int i = 0; i < driver_proj_count; i++)
            join_emit_csv_col(driver_object, driver_proj[i], delim, &first);
    } else if (driver_fs && driver_fs->ts) {
        for (int i = 0; i < driver_fs->ts->nfields; i++) {
            if (driver_fs->ts->fields[i].removed) continue;
            join_emit_csv_col(driver_object, driver_fs->ts->fields[i].name, delim, &first);
        }
    }
    for (int i = 0; i < njoins; i++) {
        const JoinSpec *j = &joins[i];
        if (j->include_remote_key) join_emit_csv_col(j->as_name, "key", delim, &first);
        for (int k = 0; k < j->proj_count; k++)
            join_emit_csv_col(j->as_name, j->proj_fields[k], delim, &first);
    }
    OUT("\n");
}

/* Emit the columns header for a joined query (main thread only). */
void emit_joined_columns(const char *driver_object,
                                FieldSchema *driver_fs,
                                const JoinSpec *joins, int njoins,
                                const char **driver_proj, int driver_proj_count) {
    int first = 1;
    OUT("{\"columns\":[");
    join_emit_json_col(driver_object, "key", &first);
    if (driver_proj_count > 0) {
        for (int i = 0; i < driver_proj_count; i++)
            join_emit_json_col(driver_object, driver_proj[i], &first);
    } else if (driver_fs && driver_fs->ts) {
        for (int i = 0; i < driver_fs->ts->nfields; i++) {
            if (driver_fs->ts->fields[i].removed) continue;
            join_emit_json_col(driver_object, driver_fs->ts->fields[i].name, &first);
        }
    }
    for (int i = 0; i < njoins; i++) {
        const JoinSpec *j = &joins[i];
        if (j->include_remote_key) join_emit_json_col(j->as_name, "key", &first);
        for (int k = 0; k < j->proj_count; k++)
            join_emit_json_col(j->as_name, j->proj_fields[k], &first);
    }
    OUT("],\"rows\":[");
}

int adv_search_cb(const SlotHeader *hdr,const uint8_t *block,void *ctx){
    AdvSearchCtx *sc=ctx;
    if(sc->limit>0&&sc->printed>=sc->limit)return 1;
    if(query_deadline_tick(sc->deadline,&sc->dl_counter))return 1;
    char key[1100];
    const Schema *schema=sc->fs&&sc->fs->auto_key!=AK_NONE?&sc->fs->auto_key_schema_snapshot:NULL;
    if(format_wire_key(schema,(const char*)block,hdr->key_len,key,sizeof(key))<0){
        pthread_mutex_lock(&sc->lock);sc->predicate_error=EILSEQ;pthread_mutex_unlock(&sc->lock);return 1;
    }
    if(is_excluded(&sc->excluded,key))return 0;
    const uint8_t *raw=block+hdr->key_len;uint8_t flags=(uint8_t)(hdr->flag>>8);
    int matched=0;
    int rc=sc->fast_cc?match_typed_checked(raw,hdr->value_len,sc->fast_cc,sc->fs,flags,&matched):
        criteria_match_tree_checked(raw,hdr->value_len,sc->tree,sc->fs,flags,&matched);
    if(rc){int error=errno?errno:EILSEQ;pthread_mutex_lock(&sc->lock);
        sc->predicate_error=error;pthread_mutex_unlock(&sc->lock);return 1;}
    if(!matched)return 0;
    RecordRef *refs=NULL;int dropped=0,error=0;
    if(sc->njoins){
        size_t bytes=(size_t)sc->njoins*sizeof(*refs);
        if(bytes>g_query_buffer_max_bytes){error=ENOBUFS;goto done;}
        refs=calloc((size_t)sc->njoins,sizeof(*refs));
        if(!refs){error=ENOMEM;goto done;}
        for(int i=0;i<sc->njoins;i++){
            int found=resolve_join_record(&sc->joins[i],sc->db_root,sc->fs->ts,
                                          raw,hdr->value_len,flags,
                                          g_query_buffer_max_bytes-bytes,&refs[i]);
            if(found<0){error=errno?errno:EILSEQ;goto done;}
            if(!found&&sc->joins[i].type==JOIN_INNER){dropped=1;break;}
        }
    }
    if(!dropped){
        /* Keep the existing emit critical section and limit recheck. */
        pthread_mutex_lock(&sc->lock);
        if(sc->limit<=0||sc->printed<sc->limit){
            sc->count++;
            if(sc->count>sc->offset){
                size_t charge=(size_t)sc->njoins*sizeof(*refs);
                find_envelope_open_once(sc->env);
                if(typed_query_emit_row(g_out?g_out:stdout,key,strlen(key),raw,hdr->value_len,
                    flags,sc->fs,sc->proj_fields,sc->proj_count,sc->rows_fmt,sc->dict_fmt,
                    sc->csv_delim,sc->printed>0,sc->joins,sc->njoins,refs,
                    g_query_buffer_max_bytes-charge))error=errno?errno:EILSEQ;
                else { sc->printed++; find_test_note_row(sc->deadline, sc->printed); }
            }
        }
        if(error)sc->predicate_error=error;
        pthread_mutex_unlock(&sc->lock);
    }
done:
    if(refs){for(int i=0;i<sc->njoins;i++)release_record_ref(&refs[i]);free(refs);}
    if(error){pthread_mutex_lock(&sc->lock);sc->predicate_error=error;
        pthread_mutex_unlock(&sc->lock);return 1;}
    return sc->limit>0&&sc->printed>=sc->limit;
}
