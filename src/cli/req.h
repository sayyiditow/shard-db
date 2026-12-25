#ifndef SHARD_CLI_REQ_H
#define SHARD_CLI_REQ_H
/* shard-cli request helpers with no ncurses and no daemon (types.h) dependency,
   so the test binary can compile src/cli/req.c and exercise the real builder. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stddef.h>
#include <stdint.h>
#include <stdarg.h>

/* xrealloc_or_free — safe wrapper around realloc that avoids the
   memleak-on-OOM pattern. Same as the daemon-side helper in types.h
   (CLI is intentionally decoupled from types.h). */
static inline void *xrealloc_or_free(void *p, size_t new_sz) {
    void *t = realloc(p, new_sz);
    if (!t) free(p);
    return t;
}

/* SB_APPEND(buf, off, cap, fmt, ...) — safe StringBuilder-style append.
   Replaces the unsafe `off += snprintf(buf + off, cap - off, ...)` idiom
   that CodeQL flags as "potentially overflowing snprintf": snprintf
   returns the *would-have-written* count, so on truncation `off`
   advances past `cap` and subsequent writes hit out-of-bounds memory.
   This macro:
     - Computes remaining safely (no underflow if off ever exceeded cap).
     - Only advances `off` when the write fully fit.
     - On truncation or write error, leaves `off` at the last valid
       written position so the buffer stays NUL-terminated and no further
       writes overflow.
   Pre-grow checks at growable-buffer call sites are still the primary
   line of defence; this macro is the safety net CodeQL recognises.       */
#define SB_APPEND(buf, off, cap, ...) do {                                \
    size_t _rem = (cap) > (off) ? (cap) - (off) : 0;                      \
    if (_rem == 0) break;                                                 \
    int _n = snprintf((buf) + (off), _rem, __VA_ARGS__);                  \
    if (_n < 0) { (off) = (cap) - 1; break; }                             \
    (off) += ((size_t)_n < _rem) ? (size_t)_n : (_rem - 1);               \
} while (0)

/* JSON-escape `in` into the fixed buffer `out` (truncates at `cap`). */
void cli_json_key(const char *in, char *out, size_t cap);

/* JSON-escape `in` into a fresh malloc'd string (never truncates); NULL on OOM. */
char *cli_json_escape_alloc(const char *in);

/* Build the single-record insert request:
     {"mode":"insert","dir":..,"object":..,"key":..,"value":{"<name>":"<value>",..}}
   Every string is JSON-escaped. Entries whose value is empty are skipped (field
   defaults apply). Caller frees; NULL on out-of-memory. */
char *cli_build_insert_request(const char *dir, const char *object, const char *key,
                               int nfields, const char *const *names,
                               const char *const *values);

/* Same shape for the update form: mode "update"; empty values are skipped so the
   server keeps the existing field value. `mode` must be a trusted literal. */
char *cli_build_update_request(const char *dir, const char *object, const char *key,
                               int nfields, const char *const *names,
                               const char *const *values);

/* Shared body of the two builders above. */
char *cli_build_record_request(const char *mode, const char *dir, const char *object,
                               const char *key, int nfields, const char *const *names,
                               const char *const *values);

/* ---- Growable-string helpers (never truncate) ---- */

/* printf into a fresh malloc'd string; NULL on out-of-memory or format error. */
char *cli_asprintf(const char *fmt, ...) __attribute__((format(printf, 1, 2)));

/* Sentinels a form value can use: "<null>" stores NULL, "<empty>" an empty
   string. A genuinely empty form value stays "leave alone / use default". */
#define CLI_NULL_TOKEN  "<null>"
#define CLI_EMPTY_TOKEN "<empty>"

/* {"name":"value",...} from parallel arrays. Empty values are skipped, CLI_NULL_TOKEN
   becomes null, CLI_EMPTY_TOKEN becomes "". Every string is escaped. Caller frees. */
char *cli_build_value_object(int n, const char *const *names, const char *const *values);

/* Criteria array from parallel arrays: [{"field":..,"op":..,"value":..},...] with the
   between / exists / in forms the criteria builder offers. Escapes everything. */
char *cli_pack_criteria(int n, const char *const *fields, const char *const *ops,
                        const char *const *values);

/* ["k1","k2",...] with every key escaped. */
char *cli_build_keys_array(int n, const char *const *keys);

/* Add a raw `"name":value` member to a JSON object request (before the closing
   brace, trailing whitespace ignored). NULL if `req` is not an object or on OOM. */
char *cli_json_add_member(const char *req, const char *member);

/* Return `req` with "auth":"<token>" added (token escaped). With no token it is a
   plain copy. NULL on OOM or when a token is set but the request cannot take it
   (the caller must not send the request unauthenticated). */
char *cli_inject_auth(const char *req, const char *token);

/* ---- Tiny JSON reader helpers (no allocation unless named _alloc) ---- */

const char *cli_json_skip_ws(const char *text);
const char *cli_json_skip_value(const char **text);
const char *cli_json_find_key(const char *json, const char *key, size_t *length);
/* `p` is just past an opening quote: returns the closing quote (honouring
   backslash escapes) or `end` when the string is unterminated. */
const char *cli_json_str_end(const char *p, const char *end);
/* Decode the JSON string slice [vstart, vstart+vlen) (quotes included) into out,
   UTF-8, always NUL-terminated. A slice that is not a string is copied verbatim.
   NULL vstart yields "". */
void cli_json_unescape(const char *vstart, size_t vlen, char *out, size_t out_sz);
char *cli_json_unescape_alloc(const char *vstart, size_t vlen);

#endif
