#include "types.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/random.h>
#include <unistd.h>

#define XXH_INLINE_ALL
#include "xxhash.h"

/* Fill buf with n cryptographically-secure random bytes. Primary source is
   getentropy(2) — no fd, so it cannot fail from fd exhaustion and works in
   chroot/sandbox; chunked at 256 bytes (the getentropy per-call cap).
   Fallback is a /dev/urandom read loop for libcs without getentropy.
   Returns 0 on success, -1 if no random source is available. Callers MUST
   check the return: on -1 the buffer contents are unspecified and must not
   be used. */
int fill_random(void *buf, size_t n) {
    uint8_t *p = (uint8_t *)buf;
    size_t off = 0;
    while (off < n) {
        size_t chunk = (n - off > 256) ? 256 : (n - off);
        if (getentropy(p + off, chunk) != 0) break;
        off += chunk;
    }
    if (off == n) return 0;

    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        fprintf(stderr, "fill_random: getentropy exhausted and open(/dev/urandom) failed: %s\n", strerror(errno));
        return -1;
    }
    off = 0;
    while (off < n) {
        ssize_t r = read(fd, p + off, n - off);
        if (r < 0 && errno == EINTR) continue;
        if (r <= 0) {
            fprintf(stderr, "fill_random: read(/dev/urandom) failed or hit EOF: %s\n", r < 0 ? strerror(errno) : "EOF");
            close(fd); return -1;
        }
        off += (size_t)r;
    }
    close(fd);
    return 0;
}

/* ========== Hashing ==========
 * Single source of truth for the engine's primary-key hash. Used by:
 *   - storage.c (cmd_insert/get/delete shard routing via compute_record_shard)
 *   - query.c (btree index entries, RecordRef hash lookups)
 *   - slotcask.c (keyfile entry hash, slotcask_lookup_by_hash)
 * The canonical (big-endian) form makes the hash byte layout host-endian-
 * independent, so identical bytes appear in btree index entries and
 * slotcask keyfile entries on every architecture. Drift here corrupts
 * cross-component lookups silently — all callers MUST go through this
 * function, not roll their own. */
void compute_hash_raw(const char *key, size_t key_len, uint8_t hash_out[16]) {
    XXH128_hash_t h = XXH3_128bits(key, key_len);
    XXH128_canonical_t c;
    XXH128_canonicalFromHash(&c, h);
    memcpy(hash_out, c.digest, 16);
}

/* ========== Utilities ========== */

void mkdirp(const char *path) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s", path);
    /* mkdir() may fail with EEXIST on intermediate components or the leaf —
       that's the expected case for any path where ancestors already exist.
       Other failures (EACCES, ENOSPC, ENOTDIR) are treated as best-effort:
       callers will hit them again on the open()/write() that follows and
       report a precise error there. Errors emitted to stderr (not log_msg)
       to keep util.c self-contained for the fuzz harness, which links
       util.c standalone without the daemon's logging facility. */
    for (char *p = tmp + 1; *p; p++) {
        if (*p == '/') {
            *p = '\0';
            if (mkdir(tmp, 0755) != 0 && errno != EEXIST)
                fprintf(stderr, "mkdirp: %s: %s\n", tmp, strerror(errno));
            *p = '/';
        }
    }
    if (mkdir(tmp, 0755) != 0 && errno != EEXIST)
        fprintf(stderr, "mkdirp: %s: %s\n", tmp, strerror(errno));
}

/* Thread-safe alternative to dirname_of: copies path's parent directory into
   caller-owned `out`. Returns -1 (errno set) if path has no '/' or doesn't
   fit in out_size. */
int parent_dir_copy(const char *path, char *out, size_t out_size) {
    size_t len = strlen(path);
    if (len >= out_size) { errno = ENAMETOOLONG; return -1; }
    memcpy(out, path, len + 1);
    char *last = strrchr(out, '/');
    if (!last) { errno = EINVAL; return -1; }
    *last = '\0';
    return 0;
}

char *dirname_of(const char *path) {
    static char buf[PATH_MAX];
    snprintf(buf, sizeof(buf), "%s", path);
    char *last = strrchr(buf, '/');
    if (last) *last = '\0';
    return buf;
}

char *read_file(const char *path, size_t *out_len) {
    FILE *f = fopen(path, "rb");
    if (!f) return NULL;
    if (fseek(f, 0, SEEK_END) != 0) {
        fprintf(stderr, "read_file: fseek(SEEK_END) failed on '%s': %s\n", path, strerror(errno));
        fclose(f); return NULL;
    }
    long len = ftell(f);
    if (len < 0) {
        fprintf(stderr, "read_file: ftell failed on '%s': %s\n", path, strerror(errno));
        fclose(f); return NULL;
    }
    if (fseek(f, 0, SEEK_SET) != 0) {
        fprintf(stderr, "read_file: fseek(SEEK_SET) failed on '%s': %s\n", path, strerror(errno));
        fclose(f); return NULL;
    }
    char *buf = malloc((size_t)len + 1);
    if (!buf) {
        fprintf(stderr, "read_file: malloc(%zu) failed for '%s'\n", (size_t)len + 1, path);
        fclose(f); return NULL;
    }
    size_t got = fread(buf, 1, (size_t)len, f);
    buf[got] = '\0';
    fclose(f);
    if (out_len) *out_len = got;
    return buf;
}

/* ========== Minimal JSON helpers ========== */

const char *json_skip(const char *p) {
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    return p;
}

const char *json_raw_string_end(const char *p) {
    while (*p && *p != '"') {
        if (*p == '\\' && p[1]) p += 2;
        else p++;
    }
    return p;
}

const char *json_skip_value(const char *p) {
    p = json_skip(p);
    if (*p == '"') {
        p++;
        p = json_raw_string_end(p);
        if (*p == '"') p++;
        return p;
    }
    /* The inner string-skip (the `"` branch inside) walks until the closing
       quote OR end-of-buffer. If it ran out at end-of-buffer without finding
       a close, we MUST NOT then `p++` past the NUL terminator — that's a
       heap-buffer-overflow on the next loop check. The `if (!*p) break;`
       guard covers that. Found by libFuzzer; see fuzz/fuzz_json.c. */
    if (*p == '{') {
        int depth = 1; p++;
        while (*p && depth > 0) {
            if (*p == '{') depth++;
            else if (*p == '}') depth--;
            else if (*p == '"') { p++; p = json_raw_string_end(p); }
            if (!*p) break;
            p++;
        }
        return p;
    }
    if (*p == '[') {
        int depth = 1; p++;
        while (*p && depth > 0) {
            if (*p == '[') depth++;
            else if (*p == ']') depth--;
            else if (*p == '"') { p++; p = json_raw_string_end(p); }
            if (!*p) break;
            p++;
        }
        return p;
    }
    while (*p && *p != ',' && *p != '}' && *p != ']' && *p != ' ' && *p != '\n') p++;
    return p;
}

/* Extract multiple fields in a single pass. keys[i] -> out_values[i] (caller frees).
   Returns number of fields found. */
static int json_get_fields_impl(const char *json, const char **keys, int nkeys,
                                char **out_values, uint8_t *quoted) {
    for (int i = 0; i < nkeys; i++) out_values[i] = NULL;

    const char *p = json_skip(json);
    if (*p != '{') return 0;
    p++;
    int found = 0;

    while (*p && found < nkeys) {
        p = json_skip(p);
        if (*p == '}') break;
        if (*p == ',') { p++; continue; }

        if (*p != '"') break;
        p++;
        const char *fname = p;
        while (*p && !(*p == '"' && *(p-1) != '\\')) p++;
        size_t flen = p - fname;
        if (*p == '"') p++;

        p = json_skip(p);
        if (*p != ':') break;
        p = json_skip(p + 1);

        /* Check against all requested keys */
        for (int i = 0; i < nkeys; i++) {
            if (out_values[i]) continue; /* already found */
            size_t klen = strlen(keys[i]);
            if (flen == klen && memcmp(fname, keys[i], klen) == 0) {
                const char *vstart = p;
                const char *vend = json_skip_value(p);
                size_t vlen = vend - vstart;
                char *out = malloc(vlen + 1);
                if (!out) {
                    for (int j = 0; j < nkeys; j++) {
                        free(out_values[j]); out_values[j] = NULL;
                    }
                    return -1;
                }
                memcpy(out, vstart, vlen);
                out[vlen] = '\0';
                if (out[0] == '"' && vlen > 1 && out[vlen-1] == '"') {
                    if (quoted) quoted[i] = 1;
                    memmove(out, out + 1, vlen - 2);
                    out[vlen - 2] = '\0';
                }
                out_values[i] = out;
                found++;
                break;
            }
        }

        p = json_skip_value(p);
    }
    return found;
}

int json_get_fields(const char *json, const char **keys, int nkeys,
                    char **out_values) {
    return json_get_fields_impl(json, keys, nkeys, out_values, NULL);
}

static int json_get_typed_fields(const char *json, const char **keys, int nkeys,
                                 const enum FieldType *field_types, char **out,
                                 uint8_t *out_null) {
    uint8_t quoted[MAX_FIELDS * 4] = {0};
    if (nkeys < 0 || nkeys > MAX_FIELDS * 4) { errno = EINVAL; return -1; }
    if (out_null) memset(out_null, 0, (size_t)nkeys);
    if (json_get_fields_impl(json, keys, nkeys, out, quoted) < 0) return -1;
    int rc = 0;
    for (int i = 0; i < nkeys; i++) {
        if (out_null) out_null[i] = 0;
        if (!out[i]) continue;
        if (out_null && !quoted[i] &&
            json_span_is_null(out[i], strlen(out[i]))) {
            free(out[i]); out[i] = NULL; out_null[i] = 1;
            continue;
        }
        if (!quoted[i] || !typed_json_string_type(field_types[i])) continue;
        char *unesc = NULL;
        size_t ulen = 0;
        if (json_unescape_cstring(out[i], strlen(out[i]), &unesc, &ulen) != 0) {
            free(out[i]); out[i] = NULL; rc = -1;
            continue;
        }
        free(out[i]); out[i] = unesc;
    }
    return rc;
}

int json_get_fields_unescaped(const char *json, const char **keys, int nkeys,
                              const enum FieldType *field_types, char **out) {
    return json_get_typed_fields(json, keys, nkeys, field_types, out, NULL);
}

/* 1 iff the raw JSON value span is the unquoted literal null. Must be
   called BEFORE quote stripping — quoted "null" is a string value. */
int json_span_is_null(const char *v, size_t len) {
    return v && len == 4 && v[0] == 'n' && v[1] == 'u' && v[2] == 'l' &&
           v[3] == 'l';
}

/* json_get_fields + per-field null detection + quoted eligible string decoding.
   out_null[i] = 1 ⇔ field i's raw span was unquoted null (out[i] is
   then NULL and no unescape is attempted for it). Same -1 contract as
   json_get_fields_unescaped for malformed escapes. */
int json_get_fields_null_aware(const char *json, const char **keys, int nkeys,
                               const enum FieldType *field_types, char **out,
                               uint8_t *out_null) {
    return json_get_typed_fields(json, keys, nkeys, field_types, out, out_null);
}

/* ========== Base64 (RFC 4648) ========== */

static const char B64_ENC[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/* 0..63 for valid base64 alphabet chars; 64 for '='; 0xFF for invalid; 0xFE for whitespace */
static uint8_t b64_dec_table[256];
static int b64_dec_table_init = 0;

static void b64_init_table(void) {
    if (b64_dec_table_init) return;
    for (int i = 0; i < 256; i++) b64_dec_table[i] = 0xFF;
    for (int i = 0; i < 64; i++) b64_dec_table[(uint8_t)B64_ENC[i]] = (uint8_t)i;
    b64_dec_table[(uint8_t)'='] = 64;
    b64_dec_table[(uint8_t)' ']  = 0xFE;
    b64_dec_table[(uint8_t)'\t'] = 0xFE;
    b64_dec_table[(uint8_t)'\r'] = 0xFE;
    b64_dec_table[(uint8_t)'\n'] = 0xFE;
    b64_dec_table_init = 1;
}

size_t b64_encoded_size(size_t raw_len) {
    return ((raw_len + 2) / 3) * 4;
}

/* out must be at least b64_encoded_size(raw_len) + 1 bytes (for NUL). */
void b64_encode(const uint8_t *raw, size_t raw_len, char *out) {
    size_t o = 0;
    size_t i = 0;
    while (i + 3 <= raw_len) {
        uint32_t v = ((uint32_t)raw[i] << 16) | ((uint32_t)raw[i+1] << 8) | (uint32_t)raw[i+2];
        out[o++] = B64_ENC[(v >> 18) & 0x3F];
        out[o++] = B64_ENC[(v >> 12) & 0x3F];
        out[o++] = B64_ENC[(v >>  6) & 0x3F];
        out[o++] = B64_ENC[v         & 0x3F];
        i += 3;
    }
    size_t rem = raw_len - i;
    if (rem == 1) {
        uint32_t v = (uint32_t)raw[i] << 16;
        out[o++] = B64_ENC[(v >> 18) & 0x3F];
        out[o++] = B64_ENC[(v >> 12) & 0x3F];
        out[o++] = '=';
        out[o++] = '=';
    } else if (rem == 2) {
        uint32_t v = ((uint32_t)raw[i] << 16) | ((uint32_t)raw[i+1] << 8);
        out[o++] = B64_ENC[(v >> 18) & 0x3F];
        out[o++] = B64_ENC[(v >> 12) & 0x3F];
        out[o++] = B64_ENC[(v >>  6) & 0x3F];
        out[o++] = '=';
    }
    out[o] = '\0';
}

/* Upper bound for decode output (ignoring whitespace). Real length returned via out_len. */
size_t b64_decoded_maxsize(size_t b64_len) {
    return (b64_len / 4) * 3 + 3;
}

/* Decode b64 input (ignoring whitespace). Returns 0 on success, -1 on invalid char or bad padding.
   out must be at least b64_decoded_maxsize(b64_len) bytes. *out_len set to actual decoded size. */
int b64_decode(const char *b64, size_t b64_len, uint8_t *out, size_t *out_len) {
    b64_init_table();
    uint32_t v = 0;
    int bits = 0;
    int pad = 0;
    size_t o = 0;
    for (size_t i = 0; i < b64_len; i++) {
        uint8_t c = (uint8_t)b64[i];
        uint8_t d = b64_dec_table[c];
        if (d == 0xFE) continue;          /* whitespace */
        if (d == 0xFF) return -1;         /* invalid char */
        if (d == 64) { pad++; continue; } /* '=' — track padding, do not emit */
        if (pad) return -1;               /* non-pad after pad */
        v = (v << 6) | d;
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out[o++] = (uint8_t)((v >> bits) & 0xFF);
        }
    }
    if (pad > 2) return -1;
    /* Padding sanity: total sextets (alphabet + pad) must be % 4 == 0.
       We can check by: o computed is correct, but we ensure no spurious bits remain. */
    if (bits >= 6) return -1;
    *out_len = o;
    return 0;
}

/* Strict RFC 4648 decoder for wire-supplied file uploads: no whitespace,
   length a multiple of 4, '=' only as the final one or two bytes. Non-zero
   leftover bits are not canonicality-checked. Empty input decodes to 0
   bytes. Returns 0 on success, -1 on any violation. out must hold at least
   b64_decoded_maxsize(len) bytes. */
int b64_decode_strict(const char *b64, size_t len, uint8_t *out, size_t *out_len) {
    b64_init_table();
    if (!out || !out_len) return -1;
    if (len % 4 != 0) return -1;
    size_t pad = 0;
    if (len >= 1 && b64[len - 1] == '=') pad++;
    if (len >= 2 && b64[len - 2] == '=') pad++;
    size_t data_len = len - pad;
    uint32_t v = 0;
    int bits = 0;
    size_t o = 0;
    for (size_t i = 0; i < len; i++) {
        uint8_t d = b64_dec_table[(uint8_t)b64[i]];
        if (d == 64) {                    /* '=' */
            if (i < data_len) return -1;  /* padding only in the final 0-2 */
            continue;
        }
        if (d == 0xFF || d == 0xFE) return -1;  /* non-alphabet, whitespace */
        v = (v << 6) | d;
        bits += 6;
        if (bits >= 8) {
            bits -= 8;
            out[o++] = (uint8_t)((v >> bits) & 0xFF);
        }
    }
    *out_len = o;
    return 0;
}

/* ========== Filename validation ========== */

/* True iff `name` is the reserved upload-temp shape generated by
   open_upload_tmp: literal ".upload-tmp.", 1+ digits, '.', 1+ digits, end.
   Any other name starting ".upload-tmp." (e.g. ".upload-tmp.report") is an
   ordinary user file. */
int is_upload_tmp_name(const char *name) {
    static const char prefix[] = ".upload-tmp.";
    if (!name || strncmp(name, prefix, sizeof(prefix) - 1) != 0) return 0;
    const char *p = name + sizeof(prefix) - 1;
    if (*p < '0' || *p > '9') return 0;
    while (*p >= '0' && *p <= '9') p++;
    if (*p != '.') return 0;
    p++;
    if (*p < '0' || *p > '9') return 0;
    while (*p >= '0' && *p <= '9') p++;
    return *p == '\0';
}

/* Reject empty, oversized, absolute, traversal, or control-char names. */
int valid_filename(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n > 255) return 0;
    if (name[0] == '.' && (n == 1 || (n == 2 && name[1] == '.'))) return 0;
    if (is_upload_tmp_name(name)) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];
        if (c == '/' || c == '\\' || c == '"' || c < 0x20 || c == 0x7F) return 0;
    }
    /* No component may be "..". Since we disallow '/', the whole name is one component;
       we already rejected "..". Done. */
    return 1;
}

/* Sequence-name checks (docs/plans/2026-12-15-audit-slice7-fixes.md D1/D2).
   A sequence name becomes a file name under <obj>/metadata/sequences/, next
   to its own "<name>.lock" and "<name>.tmp.<pid>" helper files.

   seq_name_path_safe: the minimal path-safety check used by the seq_*
   helpers, which also run on names read from existing disk state
   (schema.conf auto_key, fields.conf defaults). Deliberately nothing beyond
   "cannot leave the sequences directory", so every name an older build
   accepted at load time keeps working. */
int seq_name_path_safe(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n > 250) return 0;
    if (name[0] == '.' && (n == 1 || (n == 2 && name[1] == '.'))) return 0;
    for (size_t i = 0; i < n; i++)
        if (name[i] == '/') return 0;
    return 1;
}

/* valid_seq_name: the full creation-time check (sequence mode, create-object
   auto_key, create/add-field defaults). Adds the names that collide with the
   helper files or are otherwise hazardous. */
int valid_seq_name(const char *name) {
    if (!seq_name_path_safe(name)) return 0;
    size_t n = strlen(name);
    if (n > 128) return 0;
    if (name[0] == '.') return 0;
    if (n >= 5 && strcmp(name + n - 5, ".lock") == 0) return 0;
    if (strstr(name, ".tmp.")) return 0;
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];
        if (c == '\\' || c == ':' || c == '+' || c == '"' || c < 0x20 || c == 0x7F)
            return 0;
    }
    return 1;
}

/* create-object field specs: refuse a ":default=seq(<name>)" whose name fails
   valid_seq_name. Returns 1 when the spec has no seq default or the name is
   fine. Creation sites only; the load-time parsers stay lenient. */
int field_spec_seq_default_ok(const char *spec) {
    const char *d = spec ? strstr(spec, ":default=seq(") : NULL;
    if (!d) return 1;
    const char *ns = d + 13;
    const char *ne = strchr(ns, ')');
    if (!ne) return 1;   /* malformed: the field parser reports it */
    size_t nl = (size_t)(ne - ns);
    char nm[256];
    if (nl >= sizeof(nm)) return 0;
    memcpy(nm, ns, nl); nm[nl] = '\0';
    return valid_seq_name(nm);
}

/* Validate an object name arriving from a request. Object names are a single
   path component under $DB_ROOT/<dir>/; they are interpolated directly into
   filesystem paths, so they must never contain a separator or traversal.
   Rejects: empty, > 255 bytes, "/" or "\", ':' (the schema.conf field
   separator — a colon corrupts the schema line and the root fails to
   start), control chars, leading '.', and the literal "." / "..". Mirrors valid_filename's contract but is named
   for the call sites so the intent is unambiguous. */
int is_valid_object(const char *name) {
    if (!name || !name[0]) return 0;
    size_t n = strlen(name);
    if (n > 255) return 0;
    if (name[0] == '.') return 0;  /* rejects ".", "..", and dotfiles */
    for (size_t i = 0; i < n; i++) {
        unsigned char c = (unsigned char)name[i];
        if (c == '/' || c == '\\' || c == ':' || c < 0x20 || c == 0x7F)
            return 0;
    }
    return 1;
}

/* ========== Single-pass JSON object parser ==========
   Walks `s` exactly once and records every top-level {"name": value, ...}
   field as a (name, value) span in `out`. Values include surrounding quotes
   for strings and brackets for nested arrays / objects — callers that want
   an unquoted string use json_obj_unquoted(). Input must be NUL-terminated
   (the per-value walkers json_skip / json_skip_value rely on it as a
   secondary bound alongside the span length). */
int json_parse_object(const char *s, size_t slen, JsonObj *out) {
    if (!out) return -1;
    out->n = 0;
    if (!s) return -1;
    const char *p = json_skip(s);
    if (*p != '{') return -1;
    p++;
    const char *end = s + slen;
    while (p < end && *p) {
        p = json_skip(p);
        if (*p == '}') return out->n;
        if (*p == ',') { p++; continue; }
        if (*p != '"') return -1;
        p++;
        const char *name_start = p;
        while (p < end && *p && !(*p == '"' && *(p - 1) != '\\')) p++;
        if (*p != '"') return -1;
        size_t nlen = p - name_start;
        p++;  /* closing " */
        p = json_skip(p);
        if (*p != ':') return -1;
        p = json_skip(p + 1);
        const char *val_start = p;
        p = json_skip_value(p);
        size_t vlen = p - val_start;
        if (out->n >= JSON_OBJ_MAX_FIELDS) {
            /* Too many fields for our fixed-size bucket. Abort; caller can
               still fall back to the legacy per-field walker if this ever
               fires in practice. */
            fprintf(stderr, "json_parse_object: field count exceeds JSON_OBJ_MAX_FIELDS=%d, aborting parse\n", JSON_OBJ_MAX_FIELDS);
            return -1;
        }
        out->f[out->n].name = name_start;
        out->f[out->n].nlen = nlen;
        out->f[out->n].val  = val_start;
        out->f[out->n].vlen = vlen;
        out->n++;
    }
    return out->n;
}

int json_obj_get(const JsonObj *o, const char *key, const char **val, size_t *vlen) {
    if (!o || !key) return 0;
    size_t klen = strlen(key);
    for (int i = 0; i < o->n; i++) {
        if (o->f[i].nlen == klen && memcmp(o->f[i].name, key, klen) == 0) {
            if (val)  *val  = o->f[i].val;
            if (vlen) *vlen = o->f[i].vlen;
            return 1;
        }
    }
    return 0;
}

int json_obj_unquoted(const JsonObj *o, const char *key, const char **val, size_t *vlen) {
    const char *v; size_t vl;
    if (!json_obj_get(o, key, &v, &vl)) return 0;
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') {
        v++;
        vl -= 2;
    }
    if (val)  *val  = v;
    if (vlen) *vlen = vl;
    return 1;
}

static int hex_nibble_u8(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
    return -1;
}

int json_unescape_string(const char *in, size_t in_len,
                         char **out_buf, size_t *out_len) {
    if (!out_buf || !out_len) return -1;
    /* Worst case: every escape decodes to fewer bytes than its source,
       so in_len + 1 is a safe upper bound for the output buffer. */
    char *out = malloc(in_len + 1);
    if (!out) {
        fprintf(stderr, "json_unescape_string: malloc(%zu) failed\n", in_len + 1);
        return -1;
    }
    size_t op = 0;
    for (size_t i = 0; i < in_len; i++) {
        char c = in[i];
        if (c != '\\') {
            out[op++] = c;
            continue;
        }
        if (i + 1 >= in_len) { free(out); return -1; }
        char e = in[++i];
        switch (e) {
            case '"':  out[op++] = '"';  break;
            case '\\': out[op++] = '\\'; break;
            case '/':  out[op++] = '/';  break;
            case 'b':  out[op++] = '\b'; break;
            case 'f':  out[op++] = '\f'; break;
            case 'n':  out[op++] = '\n'; break;
            case 'r':  out[op++] = '\r'; break;
            case 't':  out[op++] = '\t'; break;
            case 'u': {
                if (i + 4 >= in_len) { free(out); return -1; }
                int h1 = hex_nibble_u8(in[i + 1]);
                int h2 = hex_nibble_u8(in[i + 2]);
                int h3 = hex_nibble_u8(in[i + 3]);
                int h4 = hex_nibble_u8(in[i + 4]);
                if (h1 < 0 || h2 < 0 || h3 < 0 || h4 < 0) { free(out); return -1; }
                unsigned cp = (h1 << 12) | (h2 << 8) | (h3 << 4) | h4;
                i += 4;
                /* UTF-8 encode the codepoint. Surrogate pairs intentionally
                   pass through as separate 3-byte sequences — JSON callers
                   that need full astral plane support should already be
                   sending UTF-8 directly. */
                if (cp < 0x80) {
                    out[op++] = (char)cp;
                } else if (cp < 0x800) {
                    out[op++] = (char)(0xC0 | (cp >> 6));
                    out[op++] = (char)(0x80 | (cp & 0x3F));
                } else {
                    out[op++] = (char)(0xE0 | (cp >> 12));
                    out[op++] = (char)(0x80 | ((cp >> 6) & 0x3F));
                    out[op++] = (char)(0x80 | (cp & 0x3F));
                }
                break;
            }
            default:
                /* Unknown escape — refuse rather than silently pass through. */
                free(out);
                return -1;
        }
    }
    out[op] = '\0';
    *out_buf = out;
    *out_len = op;
    return 0;
}

int json_unescape_cstring(const char *in, size_t in_len,
                          char **out_buf, size_t *out_len) {
    if (json_unescape_string(in, in_len, out_buf, out_len) != 0) return -1;
    if (strlen(*out_buf) != *out_len) {
        free(*out_buf);
        *out_buf = NULL;
        *out_len = 0;
        return -1;
    }
    return 0;
}

char *json_obj_strdup_unescaped(const JsonObj *o, const char *key, size_t *out_len) {
    const char *v; size_t vl;
    if (!json_obj_unquoted(o, key, &v, &vl)) return NULL;
    char *buf = NULL; size_t bl = 0;
    if (json_unescape_string(v, vl, &buf, &bl) != 0) return NULL;
    if (out_len) *out_len = bl;
    return buf;
}

/* Key decoder (slice 2). Decodes JSON escapes into exact key bytes. A valid
   surrogate-pair escape becomes one 4-byte UTF-8 sequence (so the escaped and
   raw spellings of one character are one key); a lone surrogate is invalid.
   validate: 0 = none, 1 = reject NUL and bytes < 0x20, 2 = reject NUL only.
   Returns 0 ok, -1 invalid input, -2 out of memory (errno ENOMEM). *out is NULL
   on failure. */
int json_unescape_key(const char *in, size_t in_len, char **out, size_t *out_len,
                      int validate) {
    if (!out || !out_len) return -1;
    *out = NULL; *out_len = 0;
    char *buf = malloc(in_len + 1);
    if (!buf) { errno = ENOMEM; return -2; }
    size_t op = 0;
    for (size_t i = 0; i < in_len; i++) {
        unsigned char c = (unsigned char)in[i];
        unsigned cp;
        if (c != '\\') {
            if ((validate == 1 && c < 0x20) || (validate && c == 0)) goto bad;
            buf[op++] = (char)c;
            continue;
        }
        if (i + 1 >= in_len) goto bad;
        char e = in[++i];
        switch (e) {
            case '"':  cp = '"';  break;
            case '\\': cp = '\\'; break;
            case '/':  cp = '/';  break;
            case 'b':  cp = '\b'; break;
            case 'f':  cp = '\f'; break;
            case 'n':  cp = '\n'; break;
            case 'r':  cp = '\r'; break;
            case 't':  cp = '\t'; break;
            case 'u': {
                if (i + 4 >= in_len) goto bad;
                int h[4];
                for (int k = 0; k < 4; k++) {
                    h[k] = hex_nibble_u8(in[i + 1 + k]);
                    if (h[k] < 0) goto bad;
                }
                cp = ((unsigned)h[0] << 12) | ((unsigned)h[1] << 8) |
                     ((unsigned)h[2] << 4) | (unsigned)h[3];
                i += 4;
                if (cp >= 0xD800 && cp <= 0xDBFF) {
                    /* High surrogate: a low-surrogate escape must follow. */
                    if (i + 6 >= in_len || in[i + 1] != '\\' || in[i + 2] != 'u') goto bad;
                    int l[4];
                    for (int k = 0; k < 4; k++) {
                        l[k] = hex_nibble_u8(in[i + 3 + k]);
                        if (l[k] < 0) goto bad;
                    }
                    unsigned lo = ((unsigned)l[0] << 12) | ((unsigned)l[1] << 8) |
                                  ((unsigned)l[2] << 4) | (unsigned)l[3];
                    if (lo < 0xDC00 || lo > 0xDFFF) goto bad;
                    cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                    i += 6;
                } else if (cp >= 0xDC00 && cp <= 0xDFFF) {
                    goto bad;
                }
                break;
            }
            default: goto bad;
        }
        if ((validate == 1 && cp < 0x20) || (validate && cp == 0)) goto bad;
        if (cp < 0x80) {
            buf[op++] = (char)cp;
        } else if (cp < 0x800) {
            buf[op++] = (char)(0xC0 | (cp >> 6));
            buf[op++] = (char)(0x80 | (cp & 0x3F));
        } else if (cp < 0x10000) {
            buf[op++] = (char)(0xE0 | (cp >> 12));
            buf[op++] = (char)(0x80 | ((cp >> 6) & 0x3F));
            buf[op++] = (char)(0x80 | (cp & 0x3F));
        } else {
            buf[op++] = (char)(0xF0 | (cp >> 18));
            buf[op++] = (char)(0x80 | ((cp >> 12) & 0x3F));
            buf[op++] = (char)(0x80 | ((cp >> 6) & 0x3F));
            buf[op++] = (char)(0x80 | (cp & 0x3F));
        }
    }
    buf[op] = '\0';
    *out = buf; *out_len = op;
    return 0;
bad:
    free(buf);
    return -1;
}

/* Request-key accessor: 1 present and valid, 0 absent, -1 invalid, -2 OOM. */
int json_obj_key_unescaped(const JsonObj *o, const char *name, char **out,
                           size_t *out_len, int validate) {
    if (out) *out = NULL;
    if (out_len) *out_len = 0;
    const char *v; size_t vl;
    if (!json_obj_unquoted(o, name, &v, &vl)) return 0;
    char *buf = NULL; size_t bl = 0;
    int rc = json_unescape_key(v, vl, &buf, &bl, validate);
    if (rc) return rc;
    if (out) *out = buf; else free(buf);
    if (out_len) *out_len = bl;
    return 1;
}

int json_obj_int(const JsonObj *o, const char *key, int fallback) {
    const char *v; size_t vl;
    if (!json_obj_unquoted(o, key, &v, &vl) || vl == 0) return fallback;
    char buf[32];
    size_t cl = vl < sizeof(buf) - 1 ? vl : sizeof(buf) - 1;
    memcpy(buf, v, cl); buf[cl] = '\0';
    return atoi(buf);
}

int json_obj_copy(const JsonObj *o, const char *key, char *buf, size_t bufsz) {
    const char *v; size_t vl;
    if (!json_obj_unquoted(o, key, &v, &vl) || vl == 0 || bufsz == 0) {
        if (bufsz) buf[0] = '\0';
        return 0;
    }
    size_t cl = vl < bufsz - 1 ? vl : bufsz - 1;
    memcpy(buf, v, cl); buf[cl] = '\0';
    return (int)cl;
}

/* Returns 1 if the named field is the JSON boolean true OR the string "true";
   0 for false, "false", absent, or any other value.  Uses json_obj_get (raw
   span) so it works for both quoted string values and unquoted JSON booleans.
   No allocation — safe to call from any hot path. */
int json_obj_is_true(const JsonObj *o, const char *key)
{
    const char *v; size_t vl;
    if (!json_obj_get(o, key, &v, &vl)) return 0;
    /* JSON boolean: true (4 bytes, no quotes) */
    if (vl == 4 && memcmp(v, "true", 4) == 0) return 1;
    /* JSON string: "true" (6 bytes including surrounding quotes) */
    if (vl == 6 && memcmp(v, "\"true\"", 6) == 0) return 1;
    return 0;
}

char *json_obj_strdup(const JsonObj *o, const char *key) {
    const char *v; size_t vl;
    if (!json_obj_unquoted(o, key, &v, &vl)) return NULL;
    char *s = malloc(vl + 1);
    if (!s) {
        fprintf(stderr, "json_obj_strdup: malloc(%zu) failed for key '%s'\n", vl + 1, key);
        return NULL;
    }
    memcpy(s, v, vl); s[vl] = '\0';
    return s;
}

char *json_obj_strdup_raw(const JsonObj *o, const char *key) {
    const char *v; size_t vl;
    if (!json_obj_get(o, key, &v, &vl)) return NULL;
    char *s = malloc(vl + 1);
    if (!s) {
        fprintf(stderr, "json_obj_strdup_raw: malloc(%zu) failed for key '%s'\n", vl + 1, key);
        return NULL;
    }
    memcpy(s, v, vl); s[vl] = '\0';
    return s;
}

/* Flatten a string-or-array field into a malloc'd comma-separated string.
   Matches json_get_string_or_array's legacy semantics but operates on the
   pre-parsed span, avoiding the full json_get_field walk. */
char *json_obj_string_or_array(const JsonObj *o, const char *key) {
    const char *v; size_t vl;
    if (!json_obj_get(o, key, &v, &vl) || vl == 0) return NULL;

    /* Plain string: strip surrounding quotes if present. */
    if (vl >= 2 && v[0] == '"' && v[vl - 1] == '"') {
        char *out = malloc(vl - 1);
        if (!out) {
            fprintf(stderr, "json_obj_string_or_array: malloc(%zu) failed for key '%s'\n", vl - 1, key);
            return NULL;
        }
        memcpy(out, v + 1, vl - 2);
        out[vl - 2] = '\0';
        return out;
    }
    if (v[0] != '[') {
        char *out = malloc(vl + 1);
        if (!out) {
            fprintf(stderr, "json_obj_string_or_array: malloc(%zu) failed for key '%s'\n", vl + 1, key);
            return NULL;
        }
        memcpy(out, v, vl); out[vl] = '\0';
        return out;
    }

    /* JSON array of strings → comma-separated. */
    char buf[MAX_LINE];
    int pos = 0;
    const char *p = v + 1;                    /* skip [ */
    const char *end = v + vl;
    int first = 1;
    while (p < end) {
        while (p < end && (*p == ' ' || *p == ',')) p++;
        if (p >= end || *p == ']') break;
        if (*p == '"') {
            p++;
            const char *start = p;
            while (p < end && *p != '"') p++;
            size_t len = p - start;
            if (!first && pos < MAX_LINE - 1) buf[pos++] = ',';
            if (pos + (int)len < MAX_LINE - 1) {
                memcpy(buf + pos, start, len);
                pos += len;
            }
            first = 0;
            if (p < end && *p == '"') p++;
        } else p++;
    }
    buf[pos] = '\0';
    return strdup(buf);
}

/* Write src[0..slen) to dst[0..dst_cap) as JSON-escaped string contents
   (without the surrounding quotes — caller adds them). Escapes ", \, and
   all C0 control characters (U+0000..U+001F) per RFC 8259. Bytes >= 0x20
   (including UTF-8 multi-byte sequences) pass through unchanged.

   Returns the number of bytes written, or -1 if dst_cap is too small for
   the expanded output. Worst-case expansion is 6x (every byte becomes
   \u00XX); caller sizing dst as 6*slen+1 guarantees success. */
int json_escape_into(char *dst, size_t dst_cap,
                     const char *src, size_t slen) {
    static const char hex[] = "0123456789abcdef";
    size_t out = 0;
    for (size_t i = 0; i < slen; i++) {
        unsigned char c = (unsigned char)src[i];
        const char *e = NULL;
        switch (c) {
        case '"':  e = "\\\""; break;
        case '\\': e = "\\\\"; break;
        case '\b': e = "\\b";  break;
        case '\f': e = "\\f";  break;
        case '\n': e = "\\n";  break;
        case '\r': e = "\\r";  break;
        case '\t': e = "\\t";  break;
        default: break;
        }
        if (e) {
            if (out + 2 > dst_cap) return -1;
            dst[out++] = e[0];
            dst[out++] = e[1];
        } else if (c < 0x20) {
            if (out + 6 > dst_cap) return -1;
            dst[out++] = '\\';
            dst[out++] = 'u';
            dst[out++] = '0';
            dst[out++] = '0';
            dst[out++] = hex[c >> 4];
            dst[out++] = hex[c & 0xF];
        } else {
            if (out + 1 > dst_cap) return -1;
            dst[out++] = (char)c;
        }
    }
    return (int)out;
}

/* ========== FT_UUID helpers ==========
 * Shared by config.c (decode_field_to_buf, typed_get_field_str) and
 * query.c (typed_field_to_buf_raw, decode_idx_to_buf). The all-zero
 * sentinel is the on-disk "unset" marker for a UUID column. */

int uuid_is_zero(const uint8_t b[16]) {
    return (b[0]|b[1]|b[2]|b[3]|b[4]|b[5]|b[6]|b[7]
          | b[8]|b[9]|b[10]|b[11]|b[12]|b[13]|b[14]|b[15]) == 0;
}

int uuid_format_canonical(char *buf, size_t buflen, const uint8_t b[16]) {
    return snprintf(buf, buflen,
        "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
        b[0], b[1], b[2],  b[3],  b[4],  b[5],  b[6],  b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
}

/* ========== CalVer version helpers ========== */

/* Parse exactly yyyy.mm.N and compare numerically. A malformed string is
   never equal to a valid version and sorts older than a valid version.
   The canonical on-disk form is the repo's zero-padded CalVer — year
   %04d, month %02d, counter %d (e.g. "2026.08.1", matching
   SHARD_DB_VERSION and the docs/release-notes/ directory naming) — so
   the canonical round-trip below pads the month. Unpadded months
   ("2026.8.1") are malformed: .version is only ever written by the
   binary itself, which always emits the canonical form. */
static int parse_calver(const char *s, int out[3]) {
    char extra;
    if (!s || sscanf(s, "%d.%d.%d%c", &out[0], &out[1], &out[2], &extra) != 3)
        return 0;
    if (out[0] < 1000 || out[0] > 9999 ||
        out[1] < 1 || out[1] > 12 || out[2] < 0)
        return 0;
    char canonical[32];
    snprintf(canonical, sizeof(canonical), "%04d.%02d.%d",
             out[0], out[1], out[2]);
    if (strcmp(canonical, s) != 0) return 0;
    return 1;
}

int shard_db_version_compare(const char *a, const char *b) {
    int av[3], bv[3];
    int a_ok = parse_calver(a, av);
    int b_ok = parse_calver(b, bv);
    if (!a_ok && !b_ok) return 0;
    if (!a_ok) return -1;
    if (!b_ok) return 1;
    for (int i = 0; i < 3; i++) {
        if (av[i] != bv[i]) return av[i] < bv[i] ? -1 : 1;
    }
    return 0;
}

int shard_db_version_is_valid(const char *version) {
    int parsed[3];
    return parse_calver(version, parsed);
}

int shard_db_version_decide(const char *disk_version, int version_present,
                            int db_empty, const char *current_version,
                            const char *required_source_version) {
    if (!current_version || !required_source_version ||
        !shard_db_version_is_valid(current_version) ||
        !shard_db_version_is_valid(required_source_version))
        return SHARD_DB_VERSION_INVALID;
    if (db_empty)
        return version_present ? SHARD_DB_VERSION_INVALID
                               : SHARD_DB_VERSION_STAMP;
    if (!version_present || !disk_version ||
        !shard_db_version_is_valid(disk_version))
        return SHARD_DB_VERSION_INVALID;

    int current_cmp = shard_db_version_compare(disk_version, current_version);
    if (current_cmp > 0) return SHARD_DB_VERSION_DOWNGRADE;
    if (current_cmp == 0) return SHARD_DB_VERSION_NOOP;
    /* [required, current) is by construction the floor release's on-disk
       format — it opens as-is and is re-stamped to the current version
       (SHARD_DB_VERSION_STAMP). Since 2026.10.1 there is no startup
       migration: roots below the required version refuse with an upgrade
       hint instead. */
    if (shard_db_version_compare(disk_version, required_source_version) >= 0)
        return SHARD_DB_VERSION_STAMP;
    return SHARD_DB_VERSION_TOO_OLD;
}
