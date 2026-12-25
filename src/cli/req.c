/* shard-cli request builders. No ncurses, no daemon headers: also compiled into
   the test binary so tests drive the real builder against a real daemon. */
#include "req.h"

#include <errno.h>
#include <ctype.h>

/* The CLI links no daemon source: JSON-escape a typed key for a request. */
void cli_json_key(const char *in, char *out, size_t cap) {
    static const char hex[] = "0123456789abcdef";
    size_t o = 0;
    if (cap == 0) return;
    for (; *in && o + 6 < cap; in++) {
        unsigned char c = (unsigned char)*in;
        if (c == '"' || c == '\\') { out[o++] = '\\'; out[o++] = (char)c; }
        else if (c < 0x20) {
            out[o++] = '\\'; out[o++] = 'u'; out[o++] = '0'; out[o++] = '0';
            out[o++] = hex[c >> 4]; out[o++] = hex[c & 15];
        } else out[o++] = (char)c;
    }
    out[o] = 0;
}

char *cli_json_escape_alloc(const char *in) {
    size_t n = strlen(in);
    if (n > (SIZE_MAX - 1) / 6) return NULL;
    char *out = malloc(n * 6 + 1);
    if (!out) return NULL;
    cli_json_key(in, out, n * 6 + 1);
    return out;
}

char *cli_build_record_request(const char *mode, const char *dir, const char *object,
                               const char *key, int nfields, const char *const *names,
                               const char *const *values) {
    char *ed = cli_json_escape_alloc(dir), *eo = cli_json_escape_alloc(object),
         *ek = cli_json_escape_alloc(key);
    char *obj = cli_build_value_object(nfields, names, values);
    char *req = NULL;
    if (ed && eo && ek && obj)
        req = cli_asprintf("{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\","
                           "\"key\":\"%s\",\"value\":%s}", mode, ed, eo, ek, obj);
    free(ed); free(eo); free(ek); free(obj);
    return req;
}

char *cli_build_insert_request(const char *dir, const char *object, const char *key,
                               int nfields, const char *const *names,
                               const char *const *values) {
    return cli_build_record_request("insert", dir, object, key, nfields, names, values);
}

char *cli_build_update_request(const char *dir, const char *object, const char *key,
                               int nfields, const char *const *names,
                               const char *const *values) {
    return cli_build_record_request("update", dir, object, key, nfields, names, values);
}

/* ============================================================
   Growable string builder (internal)
   ============================================================ */

typedef struct { char *p; size_t len, cap; int oom; } Sb;

static void sb_reserve(Sb *b, size_t more) {
    if (b->oom) return;
    if (more > SIZE_MAX - b->len - 1) { b->oom = 1; return; }
    if (b->len + more + 1 <= b->cap) return;
    size_t cap = b->cap ? b->cap : 256;
    while (cap < b->len + more + 1) {
        if (cap > SIZE_MAX / 2) { b->oom = 1; return; }
        cap *= 2;
    }
    char *t = realloc(b->p, cap);
    if (!t) { b->oom = 1; return; }
    b->p = t; b->cap = cap;
}

static void sb_putn(Sb *b, const char *s, size_t n) {
    sb_reserve(b, n);
    if (b->oom) return;
    memcpy(b->p + b->len, s, n);
    b->len += n;
    b->p[b->len] = '\0';
}

static void sb_puts(Sb *b, const char *s) { sb_putn(b, s, strlen(s)); }

/* Append `s` JSON-escaped (no surrounding quotes). */
static void sb_putesc(Sb *b, const char *s) {
    static const char hex[] = "0123456789abcdef";
    size_t n = strlen(s);
    if (n > (SIZE_MAX - 1) / 6) { b->oom = 1; return; }
    sb_reserve(b, n * 6);
    if (b->oom) return;
    char *o = b->p + b->len;
    for (; *s; s++) {
        unsigned char c = (unsigned char)*s;
        if (c == '"' || c == '\\') { *o++ = '\\'; *o++ = (char)c; }
        else if (c < 0x20) {
            *o++ = '\\'; *o++ = 'u'; *o++ = '0'; *o++ = '0';
            *o++ = hex[c >> 4]; *o++ = hex[c & 15];
        } else *o++ = (char)c;
    }
    *o = '\0';
    b->len = (size_t)(o - b->p);
}

static void sb_putq(Sb *b, const char *s) {   /* "escaped" */
    sb_putn(b, "\"", 1); sb_putesc(b, s); sb_putn(b, "\"", 1);
}

static char *sb_take(Sb *b) {
    if (b->oom) { free(b->p); return NULL; }
    if (!b->p) return strdup("");
    return b->p;
}

char *cli_asprintf(const char *fmt, ...) {
    va_list ap, ap2;
    va_start(ap, fmt);
    va_copy(ap2, ap);
    int n = vsnprintf(NULL, 0, fmt, ap);
    va_end(ap);
    char *out = NULL;
    if (n >= 0 && (out = malloc((size_t)n + 1)) != NULL)
        vsnprintf(out, (size_t)n + 1, fmt, ap2);
    va_end(ap2);
    return out;
}

/* ============================================================
   Value objects, criteria, keys, auth
   ============================================================ */

char *cli_build_value_object(int n, const char *const *names, const char *const *values) {
    Sb b = {0};
    sb_putn(&b, "{", 1);
    int emitted = 0;
    for (int i = 0; i < n; i++) {
        if (!values[i] || !values[i][0]) continue;   /* empty: defaults / unchanged */
        if (emitted++) sb_putn(&b, ",", 1);
        sb_putq(&b, names[i]);
        sb_putn(&b, ":", 1);
        if (strcmp(values[i], CLI_NULL_TOKEN) == 0) sb_puts(&b, "null");
        else if (strcmp(values[i], CLI_EMPTY_TOKEN) == 0) sb_puts(&b, "\"\"");
        else sb_putq(&b, values[i]);
    }
    sb_putn(&b, "}", 1);
    return sb_take(&b);
}

char *cli_pack_criteria(int n, const char *const *fields, const char *const *ops,
                        const char *const *values) {
    Sb b = {0};
    sb_putn(&b, "[", 1);
    for (int i = 0; i < n; i++) {
        const char *op = ops[i], *val = values[i] ? values[i] : "";
        if (i) sb_putn(&b, ",", 1);
        sb_puts(&b, "{\"field\":"); sb_putq(&b, fields[i]);
        sb_puts(&b, ",\"op\":");    sb_putq(&b, op);
        if (strcmp(op, "exists") == 0 || strcmp(op, "not_exists") == 0) {
            /* no value */
        } else if (strcmp(op, "between") == 0 || strcmp(op, "len_between") == 0) {
            const char *comma = strchr(val, ',');
            size_t lo = comma ? (size_t)(comma - val) : strlen(val);
            while (lo > 0 && val[lo - 1] == ' ') lo--;
            char *lov = strndup(val, lo);
            if (!lov) { b.oom = 1; }
            else {
                sb_puts(&b, ",\"value\":"); sb_putq(&b, lov);
                const char *hi = comma ? comma + 1 : "";
                while (*hi == ' ') hi++;
                sb_puts(&b, ",\"value2\":"); sb_putq(&b, hi);
                free(lov);
            }
        } else if (strcmp(op, "in") == 0 || strcmp(op, "not_in") == 0) {
            sb_puts(&b, ",\"value\":[");
            const char *p = val;
            int first = 1;
            while (*p) {
                while (*p == ' ' || *p == ',') p++;
                if (!*p) break;
                const char *s = p;
                while (*p && *p != ',') p++;
                size_t il = (size_t)(p - s);
                while (il > 0 && s[il - 1] == ' ') il--;
                char *item = strndup(s, il);
                if (!item) { b.oom = 1; break; }
                if (!first) sb_putn(&b, ",", 1);
                sb_putq(&b, item);
                free(item);
                first = 0;
            }
            sb_putn(&b, "]", 1);
        } else {
            sb_puts(&b, ",\"value\":"); sb_putq(&b, val);
        }
        sb_putn(&b, "}", 1);
    }
    sb_putn(&b, "]", 1);
    return sb_take(&b);
}

char *cli_build_keys_array(int n, const char *const *keys) {
    Sb b = {0};
    sb_putn(&b, "[", 1);
    for (int i = 0; i < n; i++) {
        if (i) sb_putn(&b, ",", 1);
        sb_putq(&b, keys[i]);
    }
    sb_putn(&b, "]", 1);
    return sb_take(&b);
}

char *cli_json_add_member(const char *req, const char *member) {
    size_t n = strlen(req);
    while (n > 0 && isspace((unsigned char)req[n - 1])) n--;
    if (n < 2 || req[n - 1] != '}') return NULL;
    size_t body = n - 1;                       /* up to, not including, the brace */
    size_t i = 0;
    while (i < body && isspace((unsigned char)req[i])) i++;
    if (i >= body || req[i] != '{') return NULL;
    size_t j = i + 1;
    while (j < body && isspace((unsigned char)req[j])) j++;
    int empty = (j >= body);                   /* "{}" */
    return cli_asprintf("%.*s%s%s}", (int)body, req, empty ? "" : ",", member);
}

char *cli_inject_auth(const char *req, const char *token) {
    if (!token || !*token) return strdup(req);
    char *et = cli_json_escape_alloc(token);
    if (!et) return NULL;
    char *member = cli_asprintf("\"auth\":\"%s\"", et);
    free(et);
    if (!member) return NULL;
    char *out = cli_json_add_member(req, member);
    free(member);
    return out;
}

/* ============================================================
   Tiny JSON reader helpers
   ============================================================ */

const char *cli_json_skip_ws(const char *p) {
    while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r') p++;
    return p;
}

/* Advance *p past one JSON value (string/number/literal/object/array) and
   return its start. Brackets inside strings do not count. */
const char *cli_json_skip_value(const char **p) {
    *p = cli_json_skip_ws(*p);
    const char *start = *p;
    if (**p == '"') {
        (*p)++;
        while (**p && **p != '"') {
            if (**p == '\\' && *(*p + 1)) (*p)++;
            (*p)++;
        }
        if (**p == '"') (*p)++;
    } else if (**p == '{' || **p == '[') {
        char open = **p, close = (open == '{' ? '}' : ']');
        int depth = 0;
        do {
            if (**p == '"') {
                (*p)++;
                while (**p && **p != '"') {
                    if (**p == '\\' && *(*p + 1)) (*p)++;
                    (*p)++;
                }
                if (**p == '"') (*p)++;
                continue;
            }
            if (**p == open) depth++;
            else if (**p == close) depth--;
            if (**p) (*p)++;
        } while (depth > 0 && **p);
    } else {
        while (**p && **p != ',' && **p != '}' && **p != ']' &&
               **p != ' ' && **p != '\n' && **p != '\t' && **p != '\r')
            (*p)++;
    }
    return start;
}

const char *cli_json_str_end(const char *p, const char *end) {
    while (p < end && *p != '"') {
        if (*p == '\\' && p + 1 < end) p++;
        p++;
    }
    return p;
}

/* Top-level "key" of a JSON object: pointer to its value, length of the slice. */
const char *cli_json_find_key(const char *json, const char *key, size_t *value_len) {
    size_t klen = strlen(key);
    const char *p = cli_json_skip_ws(json);
    if (*p != '{') return NULL;
    p++;
    while (*p) {
        p = cli_json_skip_ws(p);
        if (*p == '}') return NULL;
        if (*p != '"') return NULL;
        p++;
        const char *kstart = p;
        p = cli_json_str_end(p, p + strlen(p));
        size_t this_klen = (size_t)(p - kstart);
        if (*p == '"') p++;
        p = cli_json_skip_ws(p);
        if (*p != ':') return NULL;
        p++;
        p = cli_json_skip_ws(p);
        const char *vstart = p;
        cli_json_skip_value(&p);
        if (this_klen == klen && memcmp(kstart, key, klen) == 0) {
            *value_len = (size_t)(p - vstart);
            return vstart;
        }
        p = cli_json_skip_ws(p);
        if (*p == ',') p++;
    }
    return NULL;
}

static int hex4(const char *p, size_t avail, unsigned *out) {
    if (avail < 4) return 0;
    unsigned v = 0;
    for (int i = 0; i < 4; i++) {
        char c = p[i];
        v <<= 4;
        if (c >= '0' && c <= '9') v |= (unsigned)(c - '0');
        else if (c >= 'a' && c <= 'f') v |= (unsigned)(c - 'a' + 10);
        else if (c >= 'A' && c <= 'F') v |= (unsigned)(c - 'A' + 10);
        else return 0;
    }
    *out = v;
    return 1;
}

static size_t utf8_put(char *o, unsigned cp) {
    if (cp < 0x80) { o[0] = (char)cp; return 1; }
    if (cp < 0x800) { o[0] = (char)(0xC0 | (cp >> 6)); o[1] = (char)(0x80 | (cp & 0x3F)); return 2; }
    if (cp < 0x10000) {
        o[0] = (char)(0xE0 | (cp >> 12)); o[1] = (char)(0x80 | ((cp >> 6) & 0x3F));
        o[2] = (char)(0x80 | (cp & 0x3F)); return 3;
    }
    o[0] = (char)(0xF0 | (cp >> 18)); o[1] = (char)(0x80 | ((cp >> 12) & 0x3F));
    o[2] = (char)(0x80 | ((cp >> 6) & 0x3F)); o[3] = (char)(0x80 | (cp & 0x3F));
    return 4;
}

void cli_json_unescape(const char *vstart, size_t vlen, char *out, size_t out_sz) {
    if (!out || out_sz == 0) return;
    out[0] = '\0';
    if (!vstart) return;
    if (vlen < 2 || vstart[0] != '"') {
        size_t n = vlen < out_sz - 1 ? vlen : out_sz - 1;
        memcpy(out, vstart, n);
        out[n] = '\0';
        return;
    }
    const char *p = vstart + 1;
    const char *end = (vstart[vlen - 1] == '"') ? vstart + vlen - 1 : vstart + vlen;
    size_t o = 0;
    while (p < end && o + 1 < out_sz) {
        if (*p != '\\' || p + 1 >= end) { out[o++] = *p++; continue; }
        char e = p[1];
        p += 2;
        switch (e) {
            case 'n': out[o++] = '\n'; break;
            case 't': out[o++] = '\t'; break;
            case 'r': out[o++] = '\r'; break;
            case 'b': out[o++] = '\b'; break;
            case 'f': out[o++] = '\f'; break;
            case 'u': {
                unsigned cp;
                if (o + 4 >= out_sz) { p = end; break; }      /* no room for a full sequence */
                if (!hex4(p, (size_t)(end - p), &cp)) { out[o++] = 'u'; break; }
                p += 4;
                if (cp >= 0xD800 && cp < 0xDC00) {      /* high surrogate: need a low one */
                    unsigned lo;
                    if (end - p >= 6 && p[0] == '\\' && p[1] == 'u' && hex4(p + 2, 4, &lo) &&
                        lo >= 0xDC00 && lo < 0xE000) {
                        cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                        p += 6;
                    } else cp = 0xFFFD;
                } else if (cp >= 0xDC00 && cp < 0xE000) cp = 0xFFFD;
                if (cp == 0) break;                      /* a C string cannot hold NUL */
                o += utf8_put(out + o, cp);
                break;
            }
            default: out[o++] = e; break;               /* \" \\ \/ and unknown */
        }
    }
    out[o] = '\0';
}

char *cli_json_unescape_alloc(const char *vstart, size_t vlen) {
    char *out = malloc(vlen + 1);                       /* decoded is never longer */
    if (!out) return NULL;
    cli_json_unescape(vstart, vlen, out, vlen + 1);
    return out;
}
