/* TCP+TLS connection helper for shard-cli. Mirrors server.c::ClientConn but
   self-contained so shard-cli doesn't link against the daemon's full source. */

#define _GNU_SOURCE
#include "cli.h"
#include "../db/connio.h"

#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <netdb.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

char g_cli_host[128]   = "127.0.0.1";
int  g_cli_port        = 9199;
int  g_cli_dbenv_port  = 9199;   /* PORT from ./db.env: what a spawned ./shard-db talks to */
int  g_cli_tls_enable  = 0;
char g_cli_token[256]  = "";

/* A reply that needs longer than this to start or continue is treated as a dead
   server (a running query is answered only when finished, so keep it generous). */
#define CLI_RECV_TIMEOUT_SEC 600
#define CLI_SEND_TIMEOUT_SEC 60
/* Upper bound on one response; the daemon's own buffers are far smaller. */
#define CLI_MAX_RESPONSE (512UL * 1024 * 1024)

static SSL_CTX *g_ssl_ctx = NULL;

struct CliConn {
    int  fd;
    SSL *ssl;
    char host[128];
    int  port;
};

/* A valid TCP port, or 0. */
static int parse_port(const char *s) {
    char *end = NULL;
    long n = strtol(s, &end, 10);
    return (end != s && *end == '\0' && n > 0 && n < 65536) ? (int)n : 0;
}

/* Parse ./db.env directly so users don't have to `source db.env` before
   running shard-cli. Matches the daemon's behaviour — db.env is the
   canonical source of truth. Env vars set in the shell override the file
   values via the getenv block below (explicit beats implicit). Silently
   skips if db.env isn't in CWD (env-vars-only mode still works). */
static void parse_db_env_file(void) {
    FILE *f = fopen("db.env", "r");
    if (!f) return;
    char line[1024];
    int skipping = 0;                 /* inside the tail of an over-long line */
    while (fgets(line, sizeof(line), f)) {
        size_t ll = strlen(line);
        int whole = ll > 0 && line[ll - 1] == '\n';
        if (skipping) { skipping = !whole; continue; }
        if (!whole && !feof(f)) { skipping = 1; continue; }   /* too long: ignore it */
        char *p = line;
        while (*p == ' ' || *p == '\t') p++;
        if (strncmp(p, "export ", 7) == 0) p += 7;
        char *nl = p + strcspn(p, "\r\n");
        *nl = '\0';
        if (*p == '#' || *p == '\0') continue;
        char *eq = strchr(p, '=');
        if (!eq) continue;
        *eq = '\0';
        char *key = p;
        char *val = eq + 1;
        size_t vlen = strlen(val);
        if (vlen >= 2 &&
            ((val[0] == '"'  && val[vlen-1] == '"') ||
             (val[0] == '\'' && val[vlen-1] == '\''))) {
            val[vlen-1] = '\0';
            val++;
        }
        if (strcmp(key, "HOST") == 0) {
            snprintf(g_cli_host, sizeof(g_cli_host), "%s", val);
        } else if (strcmp(key, "PORT") == 0) {
            int n = parse_port(val);
            if (n > 0) { g_cli_port = n; g_cli_dbenv_port = n; }
        } else if (strcmp(key, "TLS_ENABLE") == 0) {
            g_cli_tls_enable = atoi(val);
        } else if (strcmp(key, "TOKEN") == 0) {
            snprintf(g_cli_token, sizeof(g_cli_token), "%s", val);
        }
        /* TLS_CA / TLS_SKIP_VERIFY / TLS_SERVER_NAME stay env-only —
           they're read directly via getenv() in ensure_ssl_ctx() /
           cli_connect(). Reaching into setenv() from here would
           leak file-derived state into subprocesses (e.g. ./shard-db
           status spawned from the Server menu). */
    }
    fclose(f);
}

void cli_load_env(void) {
    /* db.env first (matches daemon — db.env is the canonical source). */
    parse_db_env_file();

    /* Shell-set env vars override file values. Explicit beats implicit. */
    const char *host = getenv("HOST");
    if (host && *host) snprintf(g_cli_host, sizeof(g_cli_host), "%s", host);
    const char *port = getenv("PORT");
    if (port && *port) {
        int n = parse_port(port);
        if (n > 0) g_cli_port = n;
    }
    const char *tls  = getenv("TLS_ENABLE");
    if (tls && *tls)  g_cli_tls_enable = atoi(tls);
    const char *tok  = getenv("TOKEN");
    if (tok && *tok) snprintf(g_cli_token, sizeof(g_cli_token), "%s", tok);
}

static int ensure_ssl_ctx(void) {
    if (g_ssl_ctx) return 0;
    SSL_load_error_strings();
    OpenSSL_add_ssl_algorithms();
    g_ssl_ctx = SSL_CTX_new(TLS_client_method());
    if (!g_ssl_ctx) return -1;
    SSL_CTX_set_min_proto_version(g_ssl_ctx, TLS1_3_VERSION);
    const char *ca = getenv("TLS_CA");
    int skip_verify = 0;
    const char *sv = getenv("TLS_SKIP_VERIFY");
    if (sv && atoi(sv)) skip_verify = 1;
    if (skip_verify) {
        SSL_CTX_set_verify(g_ssl_ctx, SSL_VERIFY_NONE, NULL);
    } else {
        SSL_CTX_set_verify(g_ssl_ctx, SSL_VERIFY_PEER, NULL);
        if (ca && *ca) {
            if (SSL_CTX_load_verify_locations(g_ssl_ctx, ca, NULL) != 1) {
                SSL_CTX_free(g_ssl_ctx); g_ssl_ctx = NULL;
                return -1;
            }
        } else {
            SSL_CTX_set_default_verify_paths(g_ssl_ctx);
        }
    }
    return 0;
}

/* Conservative loopback check: host strings that are unambiguously the
   local machine. Used to gate plaintext-token sends. We deliberately
   only allowlist literal forms (no DNS lookup): a remote that resolves
   to 127.0.0.1 via /etc/hosts is still treated as remote so the token
   can't leak via misconfigured DNS. */
static int is_loopback_host(const char *host) {
    if (!host || !*host) return 0;
    return strcmp(host, "127.0.0.1") == 0 ||
           strcmp(host, "::1")       == 0 ||
           strcmp(host, "localhost") == 0;
}

/* Open the socket (and TLS session) for c->host:c->port into c->fd / c->ssl. */
static int conn_open(CliConn *c) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", c->port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(c->host, portstr, &hints, &res) != 0 || !res) return -1;

    int fd = -1;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd < 0) return -1;

    struct timeval rt = { .tv_sec = CLI_RECV_TIMEOUT_SEC, .tv_usec = 0 };
    struct timeval st = { .tv_sec = CLI_SEND_TIMEOUT_SEC, .tv_usec = 0 };
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &rt, sizeof(rt));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &st, sizeof(st));

    SSL *ssl = NULL;
    if (g_cli_tls_enable) {
        if (ensure_ssl_ctx() != 0) { close(fd); return -1; }
        ssl = SSL_new(g_ssl_ctx);
        if (!ssl) { close(fd); return -1; }
        SSL_set_fd(ssl, fd);
        const char *sni = getenv("TLS_SERVER_NAME");
        if (!sni || !*sni) sni = c->host;
        SSL_set_tlsext_host_name(ssl, sni);
        if (SSL_set1_host(ssl, sni) != 1 || SSL_connect(ssl) != 1) {
            SSL_free(ssl); close(fd); return -1;
        }
    }
    c->fd = fd;
    c->ssl = ssl;
    return 0;
}

/* graceful: send a TLS close_notify first (only on a healthy, deliberate close;
   after an error or timeout OpenSSL says not to, and it could block on a dead peer). */
static void conn_drop(CliConn *c, int graceful) {
    if (c->ssl) { if (graceful) SSL_shutdown(c->ssl); SSL_free(c->ssl); c->ssl = NULL; }
    if (c->fd >= 0) { close(c->fd); c->fd = -1; }
}

CliConn *cli_connect(const char *host, int port) {
    /* A write to a connection the daemon already closed must be an error return,
       not a process-killing SIGPIPE. */
    signal(SIGPIPE, SIG_IGN);

    /* Refuse to send a bearer token over plaintext to a non-loopback peer.
       The token would otherwise traverse the network in clear text — any
       on-path observer (a forwarding proxy, an intermediate router with
       traffic capture, an attacker on the same Wi-Fi) would see it.
       Either flip TLS_ENABLE=1 + provide TLS_CA, or accept the loopback
       restriction. CodeQL flags the env-var-token → write() dataflow as
       "system data exposure" — this guard makes that dataflow safe by
       construction for the only environment where plaintext is sane. */
    if (g_cli_token[0] != '\0' &&
        !g_cli_tls_enable &&
        !is_loopback_host(host)) {
        fprintf(stderr,
                "shard-cli: refusing to send TOKEN to %s without TLS — "
                "set TLS_ENABLE=1 (and TLS_CA) or connect to localhost\n",
                host);
        return NULL;
    }

    CliConn *c = calloc(1, sizeof(*c));
    if (!c) return NULL;
    c->fd = -1;
    snprintf(c->host, sizeof(c->host), "%s", host);
    c->port = port;
    if (conn_open(c) != 0) { free(c); return NULL; }
    return c;
}

void cli_close(CliConn *c) {
    if (!c) return;
    conn_drop(c, 1);
    free(c);
}

/* Has the peer closed (or broken) the connection while we were idle? The daemon
   closes connections after IDLE_TIMEOUT_SEC, so a long-lived TUI session meets
   this routinely. A connection that is idle must have nothing to read, so any
   readable data or EOF means it is no longer usable. */
static int conn_is_stale(CliConn *c) {
    if (c->fd < 0) return 1;
    int fl = fcntl(c->fd, F_GETFL, 0);
    if (fl < 0) return 1;
    if (fcntl(c->fd, F_SETFL, fl | O_NONBLOCK) != 0) return 1;
    int stale = 0;
    char b;
    /* The reply frame is "\0\n"; the "\n" can arrive after we stopped reading at the
       "\0". A lone newline is not staleness: consume it. */
    for (int guard = 0; guard < 4; guard++) {
        if (c->ssl) {
            int r = SSL_peek(c->ssl, &b, 1);
            if (r > 0) {
                if (b == '\n' && SSL_read(c->ssl, &b, 1) == 1) continue;
                stale = 1;
            } else {
                int e = SSL_get_error(c->ssl, r);
                stale = !(e == SSL_ERROR_WANT_READ || e == SSL_ERROR_WANT_WRITE);
            }
            ERR_clear_error();
        } else {
            ssize_t r = recv(c->fd, &b, 1, MSG_PEEK);
            if (r > 0) {
                if (b == '\n' && recv(c->fd, &b, 1, 0) == 1) continue;
                stale = 1;
            } else {
                stale = (r == 0) || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR);
            }
        }
        break;
    }
    (void)fcntl(c->fd, F_SETFL, fl);
    return stale;
}

static int conn_send_all(CliConn *c, const void *buf, size_t len) {
    return connio_send_all(c->fd, c->ssl, buf, len);
}

static ssize_t conn_recv(CliConn *c, void *buf, size_t len) {
    return connio_recv(c->fd, c->ssl, buf, len);
}

int cli_query(CliConn *c, const char *request_json,
              char **out_resp, size_t *out_len) {
    if (!c || !request_json || !*request_json) return -1;   /* "" = a builder gave up */

    /* Reconnect before sending (never after: once a request is on the wire a
       retry could apply a write twice). */
    if (conn_is_stale(c)) {
        conn_drop(c, 0);
        if (conn_open(c) != 0) return -1;
    }

    char *req = cli_inject_auth(request_json, g_cli_token);
    if (!req) return -1;

    if (conn_send_all(c, req, strlen(req)) != 0 ||
        conn_send_all(c, "\n", 1) != 0) {
        free(req);
        conn_drop(c, 0);
        return -1;
    }
    free(req);

    /* Accumulate the response up to the first \0 (the frame terminator). */
    size_t cap = 8192, len = 0;
    char *buf = malloc(cap);
    if (!buf) { conn_drop(c, 0); return -1; }       /* the reply is in flight: do not reuse */

    char rbuf[8192];
    for (;;) {
        ssize_t n = conn_recv(c, rbuf, sizeof(rbuf));
        if (n <= 0) {
            /* EOF or error before the terminator: the reply is incomplete (the
               daemon also ends a failed streaming reply this way). */
            free(buf);
            conn_drop(c, 0);
            return -1;
        }
        /* The previous reply's "\n" (the second half of its "\0\n" frame) can still
           be in flight: it is not part of this reply. */
        char *chunk = rbuf;
        size_t cn = (size_t)n;
        while (len == 0 && cn > 0 && *chunk == '\n') { chunk++; cn--; }
        if (cn == 0) continue;
        const char *z = memchr(chunk, '\0', cn);
        size_t take = z ? (size_t)(z - chunk) : cn;
        if (len + take > CLI_MAX_RESPONSE) { free(buf); conn_drop(c, 0); return -1; }
        if (len + take + 1 > cap) {
            while (cap < len + take + 1) cap *= 2;
            char *nb = realloc(buf, cap);
            if (!nb) { free(buf); conn_drop(c, 0); return -1; }
            buf = nb;
        }
        memcpy(buf + len, chunk, take);
        len += take;
        if (z) {
            buf[len] = '\0';
            *out_resp = buf; *out_len = len;
            return 0;
        }
    }
}
