/* src/test/cases/test_index_conf_read_line.c
 *
 * Audit slice 4, T8 (D15): index_conf_read_line is the one shared reader
 * for every index.conf consumer that feeds an index build or the runtime
 * index list. A line longer than INDEX_CONF_LINE_MAX (255) content bytes
 * is drained and reported as over-long (never split into a second "line"),
 * exactly 255 bytes is a normal line with or without a trailing newline,
 * and a read error is reported as -1 with errno set (never as EOF and
 * never after a partial over-long result).
 *
 * Pure unit case, no daemon. Each input is served through tmpfile() or a
 * cookie FILE whose read callback fails with EIO after N bytes.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_assert.h"
#include "test_runner.h"
#include "types.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>

static FILE *icl_file_from(const char *data, size_t len) {
    FILE *fp = tmpfile();
    if (!fp) return NULL;
    if (len && fwrite(data, 1, len, fp) != len) { fclose(fp); return NULL; }
    rewind(fp);
    return fp;
}

static char *icl_repeat(char c, size_t n) {
    char *s = malloc(n + 1);
    if (!s) return NULL;
    memset(s, c, n);
    s[n] = '\0';
    return s;
}

/* Expect one (rc, overlong, content) step. content NULL = do not check. */
static void icl_expect(FILE *fp, int want_rc, int want_over,
                       const char *want_buf, const char *desc) {
    char buf[INDEX_CONF_LINE_MAX + 1];
    int over = -7;
    int rc = index_conf_read_line(fp, buf, sizeof(buf), &over);
    char d[256];
    snprintf(d, sizeof(d), "%s: rc", desc);
    ASSERT_EQ_INT(rc, want_rc, d);
    if (want_rc == 1) {
        snprintf(d, sizeof(d), "%s: overlong", desc);
        ASSERT_EQ_INT(over, want_over, d);
        if (want_buf) {
            snprintf(d, sizeof(d), "%s: content", desc);
            ASSERT_TRUE(strcmp(buf, want_buf) == 0, d);
        }
    }
}

/* ---- failing-read FILE: serves `ok_bytes` of 'a' then fails with EIO. */
typedef struct { size_t ok_bytes; size_t served; } IclFail;

static ssize_t icl_fail_read_impl(IclFail *f, char *buf, size_t size) {
    if (f->served >= f->ok_bytes) { errno = EIO; return -1; }
    size_t n = f->ok_bytes - f->served;
    if (n > size) n = size;
    memset(buf, 'a', n);
    f->served += n;
    return (ssize_t)n;
}

#ifdef __APPLE__
static int icl_fail_read_apple(void *c, char *buf, int size) {
    return (int)icl_fail_read_impl((IclFail *)c, buf, (size_t)size);
}
static int icl_fail_close_apple(void *c) { (void)c; return 0; }
static FILE *icl_fail_fopen(IclFail *f) {
    return funopen(f, icl_fail_read_apple, NULL, NULL, icl_fail_close_apple);
}
#else
static ssize_t icl_fail_read_linux(void *c, char *buf, size_t size) {
    return icl_fail_read_impl((IclFail *)c, buf, size);
}
static int icl_fail_close_linux(void *c) { (void)c; return 0; }
static FILE *icl_fail_fopen(IclFail *f) {
    cookie_io_functions_t fns = { .read = icl_fail_read_linux,
                                  .write = NULL, .seek = NULL,
                                  .close = icl_fail_close_linux };
    return fopencookie(f, "r", fns);
}
#endif

static int test_index_conf_read_line_run(void) {
    char *s255 = icl_repeat('a', 255);
    char *s254 = icl_repeat('b', 254);
    char *s256 = icl_repeat('c', 256);
    char *s1000 = icl_repeat('d', 1000);
    char *s600 = icl_repeat('e', 600);
    ASSERT_TRUE(s255 && s254 && s256 && s1000 && s600, "allocate inputs");
    if (!s255 || !s254 || !s256 || !s1000 || !s600) goto out;

    char in[2048];
    FILE *fp;

    /* 255 content bytes + '\n' + "x\n" */
    snprintf(in, sizeof(in), "%s\nx\n", s255);
    fp = icl_file_from(in, strlen(in));
    ASSERT_NOT_NULL(fp, "tmpfile 255+nl");
    if (fp) {
        icl_expect(fp, 1, 0, s255, "255+nl line 1");
        icl_expect(fp, 1, 0, "x", "255+nl line 2");
        icl_expect(fp, 0, 0, NULL, "255+nl eof");
        fclose(fp);
    }

    /* 255 content bytes, no newline, EOF */
    fp = icl_file_from(s255, 255);
    ASSERT_NOT_NULL(fp, "tmpfile 255 eof");
    if (fp) {
        icl_expect(fp, 1, 0, s255, "255 at eof line");
        icl_expect(fp, 0, 0, NULL, "255 at eof eof");
        fclose(fp);
    }

    /* 256 bytes + '\n' + "ok\n" */
    snprintf(in, sizeof(in), "%s\nok\n", s256);
    fp = icl_file_from(in, strlen(in));
    ASSERT_NOT_NULL(fp, "tmpfile 256");
    if (fp) {
        icl_expect(fp, 1, 1, "", "256 overlong");
        icl_expect(fp, 1, 0, "ok", "256 next line");
        icl_expect(fp, 0, 0, NULL, "256 eof");
        fclose(fp);
    }

    /* 1000 bytes (several chunks) + '\n' + "ok" (no final newline) */
    snprintf(in, sizeof(in), "%s\nok", s1000);
    fp = icl_file_from(in, strlen(in));
    ASSERT_NOT_NULL(fp, "tmpfile 1000");
    if (fp) {
        icl_expect(fp, 1, 1, "", "1000 overlong");
        icl_expect(fp, 1, 0, "ok", "1000 next line");
        icl_expect(fp, 0, 0, NULL, "1000 eof");
        fclose(fp);
    }

    /* 600 bytes, no newline, EOF */
    fp = icl_file_from(s600, 600);
    ASSERT_NOT_NULL(fp, "tmpfile 600");
    if (fp) {
        icl_expect(fp, 1, 1, "", "600 at eof overlong");
        icl_expect(fp, 0, 0, NULL, "600 at eof eof");
        fclose(fp);
    }

    /* empty file */
    fp = icl_file_from("", 0);
    ASSERT_NOT_NULL(fp, "tmpfile empty");
    if (fp) { icl_expect(fp, 0, 0, NULL, "empty eof"); fclose(fp); }

    /* lone newline */
    fp = icl_file_from("\n", 1);
    ASSERT_NOT_NULL(fp, "tmpfile lone nl");
    if (fp) {
        icl_expect(fp, 1, 0, "", "lone nl line");
        icl_expect(fp, 0, 0, NULL, "lone nl eof");
        fclose(fp);
    }

    /* 254 + '\n' */
    snprintf(in, sizeof(in), "%s\n", s254);
    fp = icl_file_from(in, strlen(in));
    ASSERT_NOT_NULL(fp, "tmpfile 254");
    if (fp) {
        icl_expect(fp, 1, 0, s254, "254 line");
        icl_expect(fp, 0, 0, NULL, "254 eof");
        fclose(fp);
    }

    /* embedded NUL: the line is invalid (reported as over-long and
       skipped whole), never split at the NUL into a second "line". */
    {
        static const char nul_in[] = "abc\0def\nok\n";
        fp = icl_file_from(nul_in, sizeof(nul_in) - 1);
        ASSERT_NOT_NULL(fp, "tmpfile embedded nul");
        if (fp) {
            icl_expect(fp, 1, INDEX_CONF_EMBEDDED_NUL, "", "embedded nul line skipped whole");
            icl_expect(fp, 1, 0, "ok", "embedded nul next line");
            icl_expect(fp, 0, 0, NULL, "embedded nul eof");
            fclose(fp);
        }
        /* NUL in a final line without newline */
        static const char nul_eof[] = "x\0y";
        fp = icl_file_from(nul_eof, sizeof(nul_eof) - 1);
        ASSERT_NOT_NULL(fp, "tmpfile embedded nul at eof");
        if (fp) {
            icl_expect(fp, 1, INDEX_CONF_EMBEDDED_NUL, "", "embedded nul final line skipped");
            icl_expect(fp, 0, 0, NULL, "embedded nul final eof");
            fclose(fp);
        }
    }

    /* log reasons and the cap == 0 guard */
    ASSERT_TRUE(strcmp(index_conf_invalid_reason(INDEX_CONF_EMBEDDED_NUL),
                       "with an embedded NUL byte") == 0,
                "NUL line log reason names the embedded NUL");
    ASSERT_TRUE(strcmp(index_conf_invalid_reason(INDEX_CONF_OVERLONG),
                       "longer than 255 bytes") == 0,
                "over-long log reason unchanged");
    fp = icl_file_from("x\n", 2);
    if (fp) {
        char one[1] = { 'q' };
        int over = -7;
        errno = 0;
        int rc = index_conf_read_line(fp, one, 0, &over);
        ASSERT_TRUE(rc == -1 && errno == EINVAL && one[0] == 'q',
                    "cap 0: -1 EINVAL, buffer untouched");
        fclose(fp);
    }

    /* read error before any byte */
    {
        IclFail f = { 0, 0 };
        fp = icl_fail_fopen(&f);
        ASSERT_NOT_NULL(fp, "failing FILE (0 bytes)");
        if (fp) {
            char buf[INDEX_CONF_LINE_MAX + 1];
            int over = -7;
            errno = 0;
            int rc = index_conf_read_line(fp, buf, sizeof(buf), &over);
            int e = errno;
            ASSERT_EQ_INT(rc, -1, "read error before any byte: rc -1");
            ASSERT_EQ_INT(e, EIO, "read error before any byte: errno EIO");
            fclose(fp);
        }
    }

    /* read error INSIDE an over-long line (after 300 bytes) */
    {
        IclFail f = { 300, 0 };
        fp = icl_fail_fopen(&f);
        ASSERT_NOT_NULL(fp, "failing FILE (300 bytes)");
        if (fp) {
            char buf[INDEX_CONF_LINE_MAX + 1];
            int over = -7;
            errno = 0;
            int rc = index_conf_read_line(fp, buf, sizeof(buf), &over);
            int e = errno;
            ASSERT_EQ_INT(rc, -1, "read error inside over-long line: rc -1 (no (1,1) first)");
            ASSERT_EQ_INT(e, EIO, "read error inside over-long line: errno EIO");
            fclose(fp);
        }
    }

out:
    free(s255); free(s254); free(s256); free(s1000); free(s600);
    return 0;
}

/* conf_read_line (fields.conf readers) and conf_read_line_n (index.conf
   rewriters) share the byte-wise core: a NUL line is never merged with the
   next line. conf_read_line reports it as invalid (NULL, *err = EBADMSG,
   the whole line consumed); conf_read_line_n returns it byte-exact. The
   max_len contract is unchanged: content of max_len bytes or more is
   EOVERFLOW, with or without a newline. */
static void crl_expect(FILE *fp, size_t max_len, const char *want, int want_err,
                       const char *desc) {
    int err = -7;
    char *line = conf_read_line(fp, max_len, &err);
    char d[256];
    if (want) {
        snprintf(d, sizeof(d), "%s: line", desc);
        ASSERT_TRUE(line && strcmp(line, want) == 0, d);
        if (line && strcmp(line, want) != 0) TAP_DIAG("# got '%s'\n", line);
    } else {
        snprintf(d, sizeof(d), "%s: NULL", desc);
        ASSERT_TRUE(line == NULL, d);
        if (line) TAP_DIAG("# got '%s'\n", line);
    }
    snprintf(d, sizeof(d), "%s: err", desc);
    ASSERT_EQ_INT(err, want_err, d);
    free(line);
}

static int test_conf_read_line_nul_run(void) {
    FILE *fp;
    static const char nul_in[] = "a:int\nb:int\0x\nc:int\n";
    fp = icl_file_from(nul_in, sizeof(nul_in) - 1);
    ASSERT_NOT_NULL(fp, "tmpfile fields nul");
    if (fp) {
        crl_expect(fp, MAX_FIELD_DEF, "a:int", 0, "line before the NUL line");
        crl_expect(fp, MAX_FIELD_DEF, NULL, EBADMSG, "NUL line is invalid");
        crl_expect(fp, MAX_FIELD_DEF, "c:int", 0, "line after the NUL line is intact");
        crl_expect(fp, MAX_FIELD_DEF, NULL, 0, "clean EOF");
        fclose(fp);
    }
    static const char nul_eof[] = "a:int\nz\0";
    fp = icl_file_from(nul_eof, sizeof(nul_eof) - 1);
    ASSERT_NOT_NULL(fp, "tmpfile fields nul at eof");
    if (fp) {
        crl_expect(fp, MAX_FIELD_DEF, "a:int", 0, "eof case: first line");
        crl_expect(fp, MAX_FIELD_DEF, NULL, EBADMSG, "eof case: NUL final line invalid");
        crl_expect(fp, MAX_FIELD_DEF, NULL, 0, "eof case: clean EOF");
        fclose(fp);
    }
    /* max_len contract (unchanged): content < max_len is a line. */
    fp = icl_file_from("abc\nabcd\nabcd\nok", 16);
    ASSERT_NOT_NULL(fp, "tmpfile max_len");
    if (fp) {
        crl_expect(fp, 4, "abc", 0, "3 bytes under max_len 4");
        crl_expect(fp, 4, NULL, EOVERFLOW, "4 bytes + newline at max_len 4");
        crl_expect(fp, 4, NULL, EOVERFLOW, "4 bytes + newline again");
        crl_expect(fp, 4, "ok", 0, "short final line");
        crl_expect(fp, 4, NULL, 0, "max_len eof");
        fclose(fp);
    }
    fp = icl_file_from("abcd", 4);
    if (fp) { crl_expect(fp, 4, NULL, EOVERFLOW, "4 bytes at EOF at max_len 4"); fclose(fp); }
    /* Growth past the 512-byte initial buffer (several doublings). */
    {
        char *s3000 = icl_repeat('g', 3000);
        ASSERT_NOT_NULL(s3000, "alloc 3000-byte line");
        if (s3000) {
            char *in = malloc(3000 + 5);
            if (in) {
                memcpy(in, s3000, 3000);
                memcpy(in + 3000, "\nok\n", 4);
                fp = icl_file_from(in, 3004);
                if (fp) {
                    crl_expect(fp, MAX_FIELD_DEF, s3000, 0, "3000-byte line grows the buffer");
                    crl_expect(fp, MAX_FIELD_DEF, "ok", 0, "line after the grown line");
                    crl_expect(fp, MAX_FIELD_DEF, NULL, 0, "grown eof");
                    fclose(fp);
                }
                fp = icl_file_from(in, 3004);
                if (fp) {
                    crl_expect(fp, 3000, NULL, EOVERFLOW, "3000-byte line at max_len 3000");
                    crl_expect(fp, 3000, "ok", 0, "line after the over-long grown line");
                    fclose(fp);
                }
                free(in);
            }
            free(s3000);
        }
    }
    /* conf_read_line_n read error mid-line (after 700 bytes, past the first
       growth): NULL with *err = EIO, never a partial line. */
    {
        IclFail f = { 700, 0 };
        fp = icl_fail_fopen(&f);
        ASSERT_NOT_NULL(fp, "failing FILE (700 bytes)");
        if (fp) {
            int err = -7; size_t len = 99;
            char *l = conf_read_line_n(fp, MAX_FIELD_DEF, &err, &len);
            ASSERT_TRUE(l == NULL, "conf_read_line_n read error: NULL");
            ASSERT_EQ_INT(err, EIO, "conf_read_line_n read error: err EIO");
            free(l);
            fclose(fp);
        }
        IclFail g = { 0, 0 };
        fp = icl_fail_fopen(&g);
        if (fp) {
            int err = -7;
            char *l = conf_read_line(fp, MAX_FIELD_DEF, &err);
            ASSERT_TRUE(l == NULL && err == EIO, "conf_read_line read error before any byte: EIO");
            free(l);
            fclose(fp);
        }
    }
    /* conf_read_line_n keeps the NUL line byte-exact. */
    fp = icl_file_from(nul_in, sizeof(nul_in) - 1);
    if (fp) {
        int err = -7; size_t len = 0;
        char *l = conf_read_line_n(fp, MAX_FIELD_DEF, &err, &len);
        free(l);
        l = conf_read_line_n(fp, MAX_FIELD_DEF, &err, &len);
        ASSERT_TRUE(l && len == 7 && memcmp(l, "b:int\0x", 7) == 0 && err == 0,
                    "conf_read_line_n returns the NUL line byte-exact");
        free(l);
        l = conf_read_line_n(fp, MAX_FIELD_DEF, &err, &len);
        ASSERT_TRUE(l && len == 5 && strcmp(l, "c:int") == 0,
                    "conf_read_line_n: next line intact");
        free(l);
        fclose(fp);
    }
    return 0;
}

TEST_REGISTER("test-conf-read-line-nul", test_conf_read_line_nul_run)

TEST_REGISTER("test-index-conf-read-line", test_index_conf_read_line_run)
