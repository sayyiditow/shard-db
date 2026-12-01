#ifndef SHARD_CLI_REQ_H
#define SHARD_CLI_REQ_H
/* shard-cli request helpers with no ncurses and no daemon (types.h) dependency,
   so the test binary can compile src/cli/req.c and exercise the real builder. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stddef.h>
#include <stdint.h>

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

#endif
