/* src/test/cases/test_find_timeout_after_rows.c
 * D7 / D7b: find timeout after the first row. Envelope formats stay
 * unterminated JSON and the TCP frame separator lets the connection serve
 * the next request; CSV closes the connection without the separator.
 * Uses the TEST_BUILD timeout-after-row seam (control channel phase 17).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <arpa/inet.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    char  *data;
    size_t len;
    int    got_sep;
    int    closed;
} RawReply;

typedef struct { int fd; } RawConn;

static int raw_connect(RawConn *rc, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in addr = { .sin_family = AF_INET,
                                .sin_port = htons((uint16_t)port) };
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd); return -1;
    }
    struct timeval tv = { .tv_sec = 15, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    rc->fd = fd;
    return 0;
}

static void raw_reply_free(RawReply *r) { free(r->data); memset(r, 0, sizeof(*r)); }

static int raw_exchange(RawConn *rc, const char *req, RawReply *out) {
    memset(out, 0, sizeof(*out));
    char *line = malloc(strlen(req) + 2);
    if (!line) return -1;
    sprintf(line, "%s\n", req);
    size_t sl = strlen(line), sent = 0;
    while (sent < sl) {
        ssize_t w = send(rc->fd, line + sent, sl - sent, 0);
        if (w <= 0) { free(line); return -1; }
        sent += (size_t)w;
    }
    free(line);
    size_t cap = 1024;
    char *buf = malloc(cap);
    if (!buf) return -1;
    size_t len = 0;
    for (;;) {
        if (len + 512 > cap) {
            cap *= 2;
            char *nb = realloc(buf, cap);
            if (!nb) { free(buf); return -1; }
            buf = nb;
        }
        ssize_t r = recv(rc->fd, buf + len, cap - len - 1, 0);
        if (r > 0) {
            len += (size_t)r;
            buf[len] = '\0';
            if (len >= 2 && buf[len - 2] == '\0' && buf[len - 1] == '\n') {
                len -= 2;
                buf[len] = '\0';
                out->data = buf; out->len = len; out->got_sep = 1;
                return 0;
            }
            continue;
        }
        if (r == 0) {
            buf[len] = '\0';
            out->data = buf; out->len = len; out->closed = 1;
            return 0;
        }
        if (errno == EINTR) continue;
        free(buf);
        return -1;
    }
}

static void raw_close(RawConn *rc) {
    if (rc->fd >= 0) close(rc->fd);
    rc->fd = -1;
}

static int json_balanced(const char *s, size_t len) {
    int depth = 0, in_str = 0, esc = 0;
    for (size_t i = 0; i < len; i++) {
        char c = s[i];
        if (in_str) {
            if (esc) esc = 0;
            else if (c == '\\') esc = 1;
            else if (c == '"') in_str = 0;
            continue;
        }
        if (c == '"') { in_str = 1; continue; }
        if (c == '{' || c == '[') depth++;
        else if (c == '}' || c == ']') depth--;
    }
    return depth == 0;
}

static int check_next_request(RawConn *rc, TestClient *unused) {
    (void)unused;
    RawReply r;
    if (raw_exchange(rc,
        "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"to\"}", &r) != 0) {
        ASSERT_TRUE(0, "next request exchange");
        return -1;
    }
    ASSERT_EQ_INT(r.got_sep, 1, "next request answered with a frame");
    ASSERT_CONTAINS(r.data, "10", "next request count answered 10");
    raw_reply_free(&r);
    return 0;
}

static void after_rows_env_shape(TestEnv *env, const char *req,
                                 const char *prefix, const char *desc) {
    RawConn rc;
    if (raw_connect(&rc, env->port) != 0) {
        char d[200]; snprintf(d, sizeof(d), "%s: connect", desc);
        ASSERT_TRUE(0, d); return;
    }
    ASSERT_EQ_INT(test_env_ctl_set_find_timeout_after_row(env, 1), 0,
                  "arm after-row timeout");
    RawReply r;
    if (raw_exchange(&rc, req, &r) != 0) {
        char d[200]; snprintf(d, sizeof(d), "%s: exchange", desc);
        ASSERT_TRUE(0, d);
        test_env_ctl_set_find_timeout_after_row(env, 0);
        raw_close(&rc); return;
    }
    test_env_ctl_set_find_timeout_after_row(env, 0);
    char d[300];
    snprintf(d, sizeof(d), "%s: frame separator present (got_sep=%d closed=%d len=%zu)",
             desc, r.got_sep, r.closed, r.len);
    ASSERT_EQ_INT(r.got_sep, 1, d);
    snprintf(d, sizeof(d), "%s: starts with %s (got %.48s)", desc, prefix,
             r.data ? r.data : "(null)");
    ASSERT_TRUE(r.data && strncmp(r.data, prefix, strlen(prefix)) == 0, d);
    snprintf(d, sizeof(d), "%s: body is not a closed success (depth=%d)", desc,
             r.data ? json_balanced(r.data, r.len) : -1);
    ASSERT_TRUE(r.data && !json_balanced(r.data, r.len), d);
    check_next_request(&rc, NULL);
    raw_reply_free(&r);
    raw_close(&rc);
}

static int test_find_timeout_after_rows_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) {
        TAP_DIAG("# test-find-timeout-after-rows: daemon spawn failed\n");
        return 1;
    }
    /* The trigram load below takes just over a minute under coverage. */
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 300000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { ASSERT_NOT_NULL(tc, "connect"); test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"a\"}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"to\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\",\"s:varchar:16\"],"
        "\"indexes\":[\"n\"]}", &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"jr\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:8\"]}",
        &resp); free(resp); resp = NULL;
    tc_request(tc,
        "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"jr\","
        "\"key\":\"x\",\"value\":{\"v\":\"y\"}}", &resp); free(resp); resp = NULL;
    for (int i = 1; i <= 10; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"to\","
            "\"key\":\"k%d\",\"value\":{\"n\":%d,\"s\":\"x\"}}", i, i);
        tc_request(tc, req, &resp); free(resp); resp = NULL;
    }

    /* Envelope formats: unclosed after one row, frame separator still works. */
    after_rows_env_shape(&env,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
        "\"criteria\":[],\"limit\":5}",
        "[", "array after-rows timeout");
    after_rows_env_shape(&env,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
        "\"criteria\":[],\"limit\":5,\"format\":\"rows\"}",
        "{\"columns\":", "rows after-rows timeout");
    after_rows_env_shape(&env,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
        "\"criteria\":[],\"limit\":5,\"format\":\"dict\"}",
        "{", "dict after-rows timeout");
    after_rows_env_shape(&env,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
        "\"criteria\":[],\"limit\":5,"
        "\"join\":[{\"object\":\"jr\",\"local\":\"s\",\"remote\":\"key\",\"as\":\"jr\"}]}",
        "{\"columns\":", "join after-rows timeout");
    after_rows_env_shape(&env,
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
        "\"criteria\":[],\"order_by\":\"n\",\"cursor\":null,\"limit\":5}",
        "{\"rows\":[", "cursor after-rows timeout");

    /* CSV: connection closes without the frame separator after one row. */
    {
        RawConn rc;
        ASSERT_EQ_INT(raw_connect(&rc, env.port), 0, "csv raw connect");
        ASSERT_EQ_INT(test_env_ctl_set_find_timeout_after_row(&env, 1), 0,
                      "arm csv after-row timeout");
        RawReply r;
        int xrc = raw_exchange(&rc,
            "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"to\","
            "\"criteria\":[],\"limit\":5,\"format\":\"csv\"}", &r);
        test_env_ctl_set_find_timeout_after_row(&env, 0);
        ASSERT_EQ_INT(xrc, 0, "csv exchange completes at EOF");
        ASSERT_EQ_INT(r.got_sep, 0, "csv after-rows timeout has no separator");
        ASSERT_EQ_INT(r.closed, 1, "csv after-rows timeout closes the connection");
        ASSERT_CONTAINS(r.data, "key,n,s", "csv header was sent with first row");
        ASSERT_CONTAINS(r.data, "k", "csv first row present");
        raw_reply_free(&r);
        raw_close(&rc);
    }

    /* Embedded API: after-rows timeout returns -1/ETIMEDOUT, discards the
       partial buffer, and leaves the handle usable. */
    {
        char base[256], db_root[300], env_path[320], harness[PATH_MAX];
        snprintf(base, sizeof(base), "/tmp/shard-db-eth-%d", (int)getpid());
        snprintf(db_root, sizeof(db_root), "%s/db", base);
        test_rm_rf(base);
        test_mkdir_p(db_root);
        snprintf(env_path, sizeof(env_path), "%s/db.env", base);
        FILE *ef = fopen(env_path, "w");
        if (ef) {
            fprintf(ef, "DB_ROOT=%s\nLOG_LEVEL=4\nTHREADS=2\nIO_THREADS=4\n"
                        "FCACHE_MAX=4096\n", db_root);
            fclose(ef);
        }
        if (realpath("./build/bin/embedded_timeout_harness", harness)) {
            pid_t pid = fork();
            int status = 0;
            if (pid == 0) {
                execl(harness, harness, base, db_root, (char *)NULL);
                _exit(127);
            }
            if (pid > 0) {
                int waited = 0;
                for (; waited < 600; waited++) {
                    pid_t got = waitpid(pid, &status, WNOHANG);
                    if (got == pid) break;
                    struct timespec ts = { 0, 50 * 1000000L };
                    nanosleep(&ts, NULL);
                }
                if (waited >= 600) {
                    kill(pid, SIGKILL);
                    waitpid(pid, NULL, 0);
                    ASSERT_TRUE(0, "embedded timeout harness finished");
                } else {
                    ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0,
                                "embedded after-rows timeout returns -1/ETIMEDOUT "
                                "and discards buffer");
                }
            }
        } else {
            ASSERT_TRUE(0, "embedded_timeout_harness binary present");
        }
        test_rm_rf(base);
    }

    /* Trigram-driven count deadline answers query_timeout. */
    {
        tc_request(tc,
            "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"to_tg\","
            "\"splits\":8,\"max_key\":16,\"fields\":[\"s:varchar:64\"],"
            "\"indexes\":[\"s:trigram\"]}", &resp);
        ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "create trigram object");
        free(resp); resp = NULL;
        const int N = 20000;
        char *body = malloc((size_t)N * 96 + 64);
        size_t boff = 0;
        if (body) {
            body[boff++] = '{';
            for (int i = 0; i < N; i++) {
                if (tu_appendf(body, (size_t)N * 96 + 64, &boff,
                    "%s\"t%05d\":{\"s\":\"alpha common text %d beta gamma delta epsilon\"}",
                    i ? "," : "", i, i % 97) != 0) break;
            }
            body[boff++] = '}';
            body[boff] = '\0';
            char *req = malloc(boff + 256);
            if (req) {
                snprintf(req, boff + 256,
                    "{\"mode\":\"bulk-insert\",\"dir\":\"a\",\"object\":\"to_tg\",\"records\":%s}",
                    body);
                tc_request(tc, req, &resp);
                ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "load trigram rows");
                free(resp); resp = NULL;
                free(req);
            }
            free(body);
        }
        tc_request(tc,
            "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"to_tg\",\"timeout_ms\":1,"
            "\"criteria\":[{\"field\":\"s\",\"op\":\"contains\",\"value\":\"alpha common text beta\"}]}",
            &resp);
        ASSERT_CONTAINS(resp, "\"error\":\"query_timeout\"",
                        "trigram count deadline answers query_timeout");
        free(resp); resp = NULL;
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-find-timeout-after-rows", test_find_timeout_after_rows_run)
