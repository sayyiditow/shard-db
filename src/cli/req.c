/* shard-cli request builders. No ncurses, no daemon headers: also compiled into
   the test binary so tests drive the real builder against a real daemon. */
#include "req.h"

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
    size_t cap = 0, off = 0;
    char *req = NULL;
    if (!ed || !eo || !ek) goto out;
    cap = 128 + strlen(mode) + strlen(ed) + strlen(eo) + strlen(ek);
    req = malloc(cap);
    if (!req) goto out;
    SB_APPEND(req, off, cap,
        "{\"mode\":\"%s\",\"dir\":\"%s\",\"object\":\"%s\",\"key\":\"%s\",\"value\":{",
        mode, ed, eo, ek);
    int emitted = 0;
    for (int i = 0; i < nfields; i++) {
        if (!values[i] || !values[i][0]) continue;  /* skip empty: defaults apply */
        char *en = cli_json_escape_alloc(names[i]), *ev = cli_json_escape_alloc(values[i]);
        if (!en || !ev) { free(en); free(ev); free(req); req = NULL; goto out; }
        size_t need = 16 + strlen(en) + strlen(ev);
        if (off + need >= cap) {
            while (cap < off + need + 1) cap *= 2;
            char *t = xrealloc_or_free(req, cap);
            if (!t) { free(en); free(ev); req = NULL; goto out; }
            req = t;
        }
        SB_APPEND(req, off, cap, "%s\"%s\":\"%s\"", emitted ? "," : "", en, ev);
        free(en); free(ev);
        emitted++;
    }
    if (off + 4 >= cap) {
        char *t = xrealloc_or_free(req, cap + 8);
        if (!t) { req = NULL; goto out; }
        req = t; cap += 8;
    }
    SB_APPEND(req, off, cap, "}}");
out:
    free(ed); free(eo); free(ek);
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
