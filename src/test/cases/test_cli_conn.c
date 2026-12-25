/* src/test/cases/test_cli_conn.c
 * shard-cli's connection layer (src/cli/conn.c) against an in-process fake
 * daemon: reconnect after the peer closed an idle connection (the real daemon
 * does this after IDLE_TIMEOUT_SEC), no double send, a reply split across the
 * "\0" and "\n" of its frame, an incomplete reply reported as failure, and a
 * dead peer giving an error return.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "cli.h"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sys/socket.h>
#include <unistd.h>
#include <string.h>

typedef enum { FAKE_CLOSE_AFTER_REPLY, FAKE_SPLIT_FRAME, FAKE_TRUNCATED } FakeMode;

typedef struct {
    int lfd, port;
    FakeMode mode;
    int nconn;                 /* connections accepted */
    int nreq;                  /* request lines read */
    _Atomic int nclosed;       /* connections the fake has hung up */
    int maxreq_per_conn;       /* most requests any one connection carried */
    _Atomic int stop;
    pthread_t th;
} Fake;

static void *fake_loop(void *arg) {
    Fake *f = arg;
    while (!atomic_load(&f->stop)) {
        struct sockaddr_in a; socklen_t al = sizeof(a);
        int fd = accept(f->lfd, (struct sockaddr *)&a, &al);
        if (fd < 0) break;
        f->nconn++;
        int on_this = 0;
        char line[512]; size_t n = 0;
        for (;;) {
            char ch;
            ssize_t r = read(fd, &ch, 1);
            if (r <= 0) break;
            if (ch != '\n') { if (n < sizeof(line) - 1) line[n++] = ch; continue; }
            n = 0;
            f->nreq++; on_this++;
            if (on_this > f->maxreq_per_conn) f->maxreq_per_conn = on_this;
            if (f->mode == FAKE_TRUNCATED) { (void)!write(fd, "[1,2", 4); break; }
            if (f->mode == FAKE_SPLIT_FRAME) {
                (void)!write(fd, "[]\0", 3);
                usleep(30000);
                (void)!write(fd, "\n", 1);
                continue;                     /* keep the connection open */
            }
            (void)!write(fd, "[]\0\n", 4);
            break;                            /* FAKE_CLOSE_AFTER_REPLY: hang up */
        }
        close(fd);
        atomic_fetch_add(&f->nclosed, 1);
    }
    return NULL;
}

static int fake_start(Fake *f, FakeMode mode) {
    memset(f, 0, sizeof(*f));
    f->mode = mode;
    f->lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    struct sockaddr_in a; memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK); a.sin_port = 0;
    if (f->lfd < 0) return -1;
    setsockopt(f->lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (bind(f->lfd, (struct sockaddr *)&a, sizeof(a)) != 0 || listen(f->lfd, 4) != 0) {
        close(f->lfd);
        return -1;
    }
    socklen_t al = sizeof(a);
    getsockname(f->lfd, (struct sockaddr *)&a, &al);
    f->port = ntohs(a.sin_port);
    if (pthread_create(&f->th, NULL, fake_loop, f) != 0) { close(f->lfd); return -1; }
    return 0;
}

static void fake_stop(Fake *f) {
    /* Wake accept() portably: set stop, then connect once so it returns. */
    atomic_store(&f->stop, 1);
    int w = socket(AF_INET, SOCK_STREAM, 0);
    if (w >= 0) {
        struct sockaddr_in a; memset(&a, 0, sizeof(a));
        a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK); a.sin_port = htons((uint16_t)f->port);
        (void)connect(w, (struct sockaddr *)&a, sizeof(a));
        close(w);
    }
    pthread_join(f->th, NULL);
    close(f->lfd);
}

static void wait_closed(Fake *f, int n) {
    for (int i = 0; i < 2000 && atomic_load(&f->nclosed) < n; i++) usleep(1000);
}

static int one_query(CliConn *c) {
    char *r = NULL; size_t n = 0;
    int rc = cli_query(c, "{\"mode\":\"db-dirs\"}", &r, &n);
    if (rc == 0) { free(r); return n == 2 ? 0 : -2; }
    return -1;
}

static int test_cli_conn_reconnect(void) {
    g_cli_token[0] = '\0'; g_cli_tls_enable = 0;
    Fake f;
    if (fake_start(&f, FAKE_CLOSE_AFTER_REPLY) != 0) { ASSERT_TRUE(0, "fake daemon up"); return 1; }
    CliConn *c = cli_connect("127.0.0.1", f.port);
    ASSERT_NOT_NULL(c, "connect");
    if (!c) { fake_stop(&f); return 1; }
    ASSERT_TRUE(one_query(c) == 0, "first query answered");
    wait_closed(&f, 1);                          /* the fake has hung up: its FIN is queued */
    ASSERT_TRUE(one_query(c) == 0, "second query reconnects and is answered");
    wait_closed(&f, 2);
    ASSERT_TRUE(one_query(c) == 0, "third query reconnects too");
    wait_closed(&f, 3);
    ASSERT_TRUE(f.nconn == 3, "one connection per query");
    ASSERT_TRUE(f.nreq == 3 && f.maxreq_per_conn == 1, "every request sent exactly once");

    /* The daemon goes away: an error return. */
    fake_stop(&f);
    ASSERT_TRUE(one_query(c) == -1, "dead peer is an error");
    ASSERT_TRUE(one_query(c) == -1, "and stays one");
    cli_close(c);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-conn-reconnect", test_cli_conn_reconnect)

static int test_cli_conn_frame(void) {
    g_cli_token[0] = '\0'; g_cli_tls_enable = 0;
    Fake f;
    if (fake_start(&f, FAKE_SPLIT_FRAME) != 0) { ASSERT_TRUE(0, "fake daemon up"); return 1; }
    CliConn *c = cli_connect("127.0.0.1", f.port);
    ASSERT_NOT_NULL(c, "connect");
    if (!c) { fake_stop(&f); return 1; }
    for (int i = 0; i < 3; i++)
        ASSERT_TRUE(one_query(c) == 0, "query answered");
    ASSERT_TRUE(f.nconn == 1, "a newline arriving after the \\0 does not make the connection look stale");
    cli_close(c);
    fake_stop(&f);

    if (fake_start(&f, FAKE_TRUNCATED) != 0) { ASSERT_TRUE(0, "second fake up"); return 1; }
    c = cli_connect("127.0.0.1", f.port);
    ASSERT_NOT_NULL(c, "connect");
    if (c) {
        ASSERT_TRUE(one_query(c) == -1, "a reply cut off before the terminator is a failure, not a result");
        cli_close(c);
    }
    fake_stop(&f);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-cli-conn-frame", test_cli_conn_frame)
