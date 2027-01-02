/* src/test/fixtures.c */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "fixtures.h"
#include <arpa/inet.h>
#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <ftw.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
#include <stdatomic.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "test_client.h"

/* test_pick_port() below has an unavoidable close-to-daemon-bind window.
   Parallel tests now run in separate processes, so reservations must be
   visible across workers. Keep an advisory per-port lock through the same
   five-second bind window used by the old reservation table. Locks are
   purged on subsequent allocations rather than held to process exit, which
   keeps the sequential coverage run from accumulating one file descriptor
   for every daemon-backed case. */
#define PORT_RESERVE_TTL_MS 5000
#define PORT_RESERVE_MAX    64

/* wait_daemon_ready budget for daemon spawns and restarts (both callers
   keep this deliberately equal). Each raise tracks an observed expiry on
   loaded CI runners, where a first start over a pre-migration root runs
   the whole-object layout migration (full reindex) before serving: 30s
   expired on 2026-11-13 (x86_64), 90s expired again on 2026-11-14 at the
   same runner class. On the dev workstation a normal start is ready in
   <2s, so the budget only binds on genuinely slow hosts. Sanitizer
   builds get 240s: the TSan migration startup exceeded 90s on a loaded
   runner while measuring 8-9s locally. Guard form mirrors
   test_auto_reshard.c. */
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define FIXTURE_READY_WAIT_MS 240000
#else
#define FIXTURE_READY_WAIT_MS 180000
#endif

typedef struct { int fd; struct timespec claimed; } PortReservation;
static PortReservation g_port_reservations[PORT_RESERVE_MAX];
static int g_port_reservation_count = 0;
static pthread_mutex_t g_port_reservation_lock = PTHREAD_MUTEX_INITIALIZER;

static long port_reservation_age_ms(const struct timespec *claimed,
                                    const struct timespec *now) {
    return (now->tv_sec - claimed->tv_sec) * 1000L +
           (now->tv_nsec - claimed->tv_nsec) / 1000000L;
}

static int try_reserve_port(int port) {
    pthread_mutex_lock(&g_port_reservation_lock);
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    int i = 0;
    while (i < g_port_reservation_count) {
        if (port_reservation_age_ms(&g_port_reservations[i].claimed, &now) >
            PORT_RESERVE_TTL_MS) {
            close(g_port_reservations[i].fd);
            g_port_reservations[i] =
                g_port_reservations[--g_port_reservation_count];
            continue;
        }
        i++;
    }
    if (g_port_reservation_count == PORT_RESERVE_MAX) {
        pthread_mutex_unlock(&g_port_reservation_lock);
        return 0;
    }

    char path[128];
    snprintf(path, sizeof(path), "/tmp/shard-db-test-port-%d.lock", port);
    int fd = open(path, O_RDWR | O_CREAT, 0600);
    if (fd < 0) {
        pthread_mutex_unlock(&g_port_reservation_lock);
        return 0;
    }
    if (flock(fd, LOCK_EX | LOCK_NB) != 0) {
        close(fd);
        pthread_mutex_unlock(&g_port_reservation_lock);
        return 0;
    }
    /* Exec'd daemons must not hold a stale reservation past their parent
       test's short bind window. */
    fcntl(fd, F_SETFD, FD_CLOEXEC);
    g_port_reservations[g_port_reservation_count++] =
        (PortReservation){ .fd = fd, .claimed = now };
    pthread_mutex_unlock(&g_port_reservation_lock);
    return 1;
}

/* Below the ranges the OS hands to outgoing connections (Linux from 32768,
   macOS from 49152). A port from port 0 comes out of that range, and another
   case's client connection can take it before the daemon binds. */
#define TEST_PORT_BASE 20000
#define TEST_PORT_SPAN 12000

int test_pick_port(void) {
    static atomic_uint next;
    for (int attempt = 0; attempt < 200; attempt++) {
        unsigned n = atomic_fetch_add(&next, 1);
        int port = TEST_PORT_BASE +
                   (int)(((unsigned)getpid() * 97u + n) % TEST_PORT_SPAN);
        int s = socket(AF_INET, SOCK_STREAM, 0);
        if (s < 0) return -1;
        struct sockaddr_in addr = { .sin_family = AF_INET,
                                    .sin_port = htons((uint16_t)port),
                                    .sin_addr.s_addr = htonl(INADDR_ANY) };
        int in_use = bind(s, (struct sockaddr *)&addr, sizeof(addr)) < 0;
        close(s);
        if (!in_use && try_reserve_port(port)) return port;
    }
    return -1;
}

static int sleep_ms(int ms) {
    struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };
    return nanosleep(&ts, NULL);
}

/* ── Opt-in absolute startup deadline ──────────────────────
   The legacy readiness loop below counts only its 50ms sleeps; the time
   inside tc_connect/tc_request is unbounded, so a parked or trickling
   readiness target would hang the daemon owner. With a deadline active,
   wait_daemon_ready runs the loop body in a probe child and bounds the
   whole wait by min(now+timeout, deadline). Thread-local: only the thread
   that owns the TestEnv opts in; 0 disables. */
static __thread int64_t g_start_deadline_ms;

static int64_t fixture_now_monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int64_t test_fixture_set_start_deadline_ms(int64_t absolute_monotonic_ms) {
    if (absolute_monotonic_ms < 0) { errno = EINVAL; return -1; }
    int64_t prev = g_start_deadline_ms;
    g_start_deadline_ms = absolute_monotonic_ms;
    return prev;
}

static int fixture_deadline_expired(void) {
    return g_start_deadline_ms != 0 &&
           fixture_now_monotonic_ms() >= g_start_deadline_ms;
}

/* The fixture-generated db.env is machine-written and tiny: replace its
   `export PORT=` line for the bind-race respawn in test_env_start_ex. */
static int fixture_rewrite_port(const char *env_path, int new_port) {
    FILE *f = fopen(env_path, "r");
    if (!f) return -1;
    char body[8192];
    size_t got = fread(body, 1, sizeof(body) - 1, f);
    fclose(f);
    if (got >= sizeof(body) - 1) return -1;
    body[got] = '\0';
    f = fopen(env_path, "w");
    if (!f) return -1;
    char *line = body;
    while (line && *line) {
        char *nl = strchr(line, '\n');
        if (nl) *nl = '\0';
        if (strncmp(line, "export PORT=", 12) == 0)
            fprintf(f, "export PORT=%d\n", new_port);
        else
            fprintf(f, "%s\n", line);
        line = nl ? nl + 1 : NULL;
    }
    fclose(f);
    return 0;
}

/* Diagnostic state: when wait_daemon_ready times out, the test fixture
   prints why. Filled by the last failed step. */
static __thread int g_wait_last_step = 0;   /* 1=connect 2=request */
static __thread int g_wait_last_errno = 0;
static int g_test_jobs = 0;

int test_fixture_set_jobs(int jobs) {
    int previous = g_test_jobs;
    g_test_jobs = jobs;
    return previous;
}

/* THREADS (compute pool) written into every spawned daemon's db.env. */
static int g_test_threads = 2;

int test_fixture_set_threads(int threads) {
    int previous = g_test_threads;
    g_test_threads = threads;
    return previous;
}

static int fixture_pool_size(void) {
    if (g_test_jobs <= 0) return 0;
    return g_test_jobs <= 4 ? 4 : 2;
}

static pid_t fixture_waitpid(pid_t pid, int *status, int options) {
    pid_t rc;
    do { rc = waitpid(pid, status, options); } while (rc < 0 && errno == EINTR);
    return rc;
}

static int fixture_kill_reap(pid_t *owned) {
    if (*owned <= 0) return 0;
    pid_t pid = *owned;
    pid_t rc = fixture_waitpid(pid, NULL, WNOHANG);
    if (rc == pid) { *owned = -1; return 0; }
    if (rc < 0) {
        if (errno == ECHILD) *owned = -1;
        return -1;
    }
    kill(pid, SIGKILL);
    rc = fixture_waitpid(pid, NULL, 0);
    if (rc == pid) { *owned = -1; return 0; }
    /* ECHILD means ownership is already gone; never signal that PID again. */
    if (rc < 0 && errno == ECHILD) *owned = -1;
    return -1;
}

/* Fixed-size diagnostic result carried from the readiness probe child back
   to the daemon-owning parent (last_step: 1=connect 2=request 3=exited 4=bounded). */
typedef struct { int last_step; int last_errno; } WaitReadyDiag;

/* The original readiness body. `diag` (optional) mirrors g_wait_last_* so
   the deadline-bounded path can relay them from its probe child. Never
   forks; callers own any recursion policy. */
static int wait_daemon_ready_impl(int port, int timeout_ms, pid_t pid,
                                  WaitReadyDiag *diag) {
    int waited = 0;
    int last_step = 0, last_errno = 0;
    while (waited < timeout_ms) {
        /* A daemon that already exited (e.g. startup refusal) can never
           become ready: stop waiting without reaping it, so callers still
           see the exit status via their own waitpid. */
        siginfo_t si;
        memset(&si, 0, sizeof(si));
        if (pid > 0 && waitid(P_PID, (id_t)pid, &si, WEXITED | WNOHANG | WNOWAIT) == 0 &&
            si.si_pid == pid) {
            last_step = 3; last_errno = 0;
            break;
        }
        TestClientCfg cfg = { .port = port, .connect_timeout_ms = 200 };
        TestClient *tc = tc_connect(&cfg);
        if (!tc) {
            last_step = 1; last_errno = errno;
        } else {
            char *resp = NULL;
            if (tc_request(tc, "{\"mode\":\"db-dirs\"}", &resp) == 0) {
                free(resp); tc_close(tc); return 0;
            }
            last_step = 2; last_errno = errno;
            tc_close(tc);
        }
        sleep_ms(50);
        waited += 50;
    }
    g_wait_last_step = last_step;
    g_wait_last_errno = last_errno;
    if (diag) { diag->last_step = last_step; diag->last_errno = last_errno; }
    return -1;
}

/* Deadline-bounded readiness wait: the loop body (including its blocking
   tc_connect/tc_request calls) runs in a dedicated probe child; this
   parent-side monitor bounds the whole wait by
   min(now+timeout_ms, g_start_deadline_ms) using nonblocking reads,
   poll and fixture_waitpid(WNOHANG), and kills/reaps the exact probe PID on
   expiry. The probe child never re-enters this wrapper. */
static int wait_daemon_ready_bounded(int port, int timeout_ms, pid_t pid) {
    int pfd[2];
    if (pipe(pfd) != 0) {
        g_wait_last_step = 4; g_wait_last_errno = errno;
        return -1;
    }
    pid_t probe = fork();
    if (probe < 0) {
        close(pfd[0]); close(pfd[1]);
        g_wait_last_step = 4; g_wait_last_errno = errno;
        return -1;
    }
    if (probe == 0) {
        close(pfd[0]);
        WaitReadyDiag d = { .last_step = 0, .last_errno = 0 };
        int rc = wait_daemon_ready_impl(port, timeout_ms, pid, &d);
        ssize_t w = write(pfd[1], &d, sizeof(d));
        (void)w;
        close(pfd[1]);
        _exit(rc == 0 ? 0 : 1);
    }
    close(pfd[1]);
    int64_t deadline = fixture_now_monotonic_ms() + timeout_ms;
    if (g_start_deadline_ms != 0 && g_start_deadline_ms < deadline)
        deadline = g_start_deadline_ms;

    WaitReadyDiag d = { .last_step = 0, .last_errno = 0 };
    int have_diag = 0, status = 0, outcome = 0;   /* 0=timeout 1=reaped -1=monitor error */
    int monitor_errno = 0;
    if (fcntl(pfd[0], F_SETFL, O_NONBLOCK) != 0) {
        outcome = -1; monitor_errno = errno;
    }
    for (; outcome != -1;) {
        struct pollfd p = { .fd = pfd[0], .events = POLLIN, .revents = 0 };
        int pr = poll(&p, 1, 50);
        if (pr < 0 && errno != EINTR) { outcome = -1; monitor_errno = errno; break; }
        if (pr > 0) {
            ssize_t n = read(pfd[0], (char *)&d, sizeof(d));
            if ((size_t)n == sizeof(d)) have_diag = 1;
        }
        pid_t r = fixture_waitpid(probe, &status, WNOHANG);
        if (r == probe) { outcome = 1; break; }
        if (r < 0) { outcome = -1; monitor_errno = errno; break; }
        if (fixture_now_monotonic_ms() >= deadline) { outcome = 0; break; }
    }
    if (outcome != 1 && monitor_errno != ECHILD) {
        kill(probe, SIGKILL);
        if (fixture_waitpid(probe, &status, 0) != probe) {
            outcome = -1; monitor_errno = errno;
        }
    }
    close(pfd[0]);
    if (outcome == -1) {
        g_wait_last_step = 4;
        g_wait_last_errno = monitor_errno ? monitor_errno : EIO;
        return -1;
    }
    if (outcome == 0) {
        g_wait_last_step = 4;
        g_wait_last_errno = ETIMEDOUT;
        errno = ETIMEDOUT;
        return -1;
    }
    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) return 0;
    /* Probe child reported failure: prefer its diagnostic; a missing one
       gets the defined timeout result. */
    g_wait_last_step = have_diag ? d.last_step : 4;
    g_wait_last_errno = have_diag ? d.last_errno : ETIMEDOUT;
    return -1;
}

static int wait_daemon_ready(int port, int timeout_ms, pid_t pid) {
    if (g_start_deadline_ms != 0)
        return wait_daemon_ready_bounded(port, timeout_ms, pid);
    return wait_daemon_ready_impl(port, timeout_ms, pid, NULL);
}

int test_fixture_wait_ready_until(int port, pid_t pid,
                                  int64_t absolute_monotonic_ms) {
    if (absolute_monotonic_ms <= 0) { errno = EINVAL; return -1; }
    /* An already expired deadline never launches a probe. */
    if (absolute_monotonic_ms <= fixture_now_monotonic_ms()) {
        errno = ETIMEDOUT;
        return -1;
    }
    int64_t prev = test_fixture_set_start_deadline_ms(absolute_monotonic_ms);
    int rc = wait_daemon_ready_bounded(port, 30000, pid);
    if (rc != 0 && g_wait_last_step == 4 && g_wait_last_errno == ETIMEDOUT)
        errno = ETIMEDOUT;
    test_fixture_set_start_deadline_ms(prev);
    return rc;
}

/* Dump the captured daemon log file to stderr, then unlink. Called on
   daemon spawn failure so CI logs show the actual error. */
static void dump_daemon_log(const char *log_path) {
    FILE *f = fopen(log_path, "r");
    if (!f) return;
    fprintf(stderr, "\n--- daemon log (%s) ---\n", log_path);
    char buf[4096];
    size_t n;
    while ((n = fread(buf, 1, sizeof(buf), f)) > 0)
        fwrite(buf, 1, n, stderr);
    fprintf(stderr, "--- end daemon log ---\n");
    fclose(f);
}

/* ── T14 evidence: who owns the port? ─────────────────────
   Linux: /proc/net/tcp{,6} LISTEN rows for the port, then /proc/<pid>/fd
   socket inodes. macOS: lsof. Never changes behaviour; only prints. */
#ifdef __linux__
static int diag_listen_inodes(int port, unsigned long *inodes, int max) {
    static const char *const files[2] = { "/proc/net/tcp", "/proc/net/tcp6" };
    int n = 0;
    for (int fi = 0; fi < 2; fi++) {
        FILE *f = fopen(files[fi], "r");
        if (!f) continue;
        char line[512];
        if (!fgets(line, sizeof(line), f)) { fclose(f); continue; }
        while (fgets(line, sizeof(line), f)) {
            char local[128] = {0}, rem[128] = {0};
            unsigned sl = 0, st = 0;
            unsigned long inode = 0;
            unsigned long lport = 0;
            /* sl: local rem st tx:rx tr:when retrnsmt uid timeout inode */
            if (sscanf(line, " %u: %127s %127s %x %*s %*s %*s %*s %*s %lu",
                       &sl, local, rem, &st, &inode) < 5) continue;
            char *colon = strrchr(local, ':');
            if (!colon) continue;
            lport = strtoul(colon + 1, NULL, 16);
            if (st == 0x0A && (int)lport == port && n < max) inodes[n++] = inode;
        }
        fclose(f);
    }
    return n;
}

static void diag_inode_owners(unsigned long inode, pid_t daemon_pid, int *daemon_listens) {
    char want[64];
    snprintf(want, sizeof(want), "socket:[%lu]", inode);
    DIR *proc = opendir("/proc");
    if (!proc) return;
    struct dirent *de;
    int found = 0;
    while ((de = readdir(proc))) {
        char *end;
        long pid = strtol(de->d_name, &end, 10);
        if (*end || pid <= 0) continue;
        char fdd[64];
        snprintf(fdd, sizeof(fdd), "/proc/%ld/fd", pid);
        DIR *fds = opendir(fdd);
        if (!fds) continue;
        struct dirent *fe;
        while ((fe = readdir(fds))) {
            if (fe->d_name[0] == '.') continue;
            char lp[128], tgt[128];
            snprintf(lp, sizeof(lp), "%s/%s", fdd, fe->d_name);
            ssize_t r = readlink(lp, tgt, sizeof(tgt) - 1);
            if (r <= 0) continue;
            tgt[r] = '\0';
            if (strcmp(tgt, want) != 0) continue;
            char cm[128] = "?", cpath[64];
            snprintf(cpath, sizeof(cpath), "/proc/%ld/comm", pid);
            FILE *cf = fopen(cpath, "r");
            if (cf) { if (fgets(cm, sizeof(cm), cf)) cm[strcspn(cm, "\n")] = 0; fclose(cf); }
            fprintf(stderr, "  listener inode=%lu pid=%ld comm=%s%s\n", inode, pid, cm,
                    (pid_t)pid == daemon_pid ? " (OUR DAEMON)" : "");
            if ((pid_t)pid == daemon_pid) *daemon_listens = 1;
            found = 1;
            break;
        }
        closedir(fds);
        if (found) break;
    }
    closedir(proc);
    if (!found)
        fprintf(stderr, "  listener inode=%lu owner not visible (other uid or exited)\n", inode);
}
#endif

/* Opt-in (SHARD_TEST_PORT_AUDIT=1, Linux): after readiness succeeds, report
   when the listener on the port is NOT the daemon this env started (the
   readiness probe was answered by someone else). Print only. */
static void fixture_audit_listener(const TestEnv *env, const char *label) {
#ifdef __linux__
    const char *a = getenv("SHARD_TEST_PORT_AUDIT");
    if (!a || a[0] != '1' || !env || env->daemon_pid <= 0) return;
    unsigned long inodes[16];
    int n = diag_listen_inodes(env->port, inodes, 16);
    int ours = 0;
    for (int i = 0; i < n && !ours; i++) {
        char want[64];
        snprintf(want, sizeof(want), "socket:[%lu]", inodes[i]);
        char fdd[64];
        snprintf(fdd, sizeof(fdd), "/proc/%d/fd", (int)env->daemon_pid);
        DIR *fds = opendir(fdd);
        if (!fds) continue;
        struct dirent *fe;
        while ((fe = readdir(fds))) {
            char lp[128], tgt[128];
            if (fe->d_name[0] == '.') continue;
            snprintf(lp, sizeof(lp), "%s/%s", fdd, fe->d_name);
            ssize_t r = readlink(lp, tgt, sizeof(tgt) - 1);
            if (r <= 0) continue;
            tgt[r] = '\0';
            if (strcmp(tgt, want) == 0) { ours = 1; break; }
        }
        closedir(fds);
    }
    if (!ours) {
        fprintf(stderr, "PORT-AUDIT WRONG-LISTENER (%s): ready on port %d but pid %d does not listen\n",
                label, env->port, (int)env->daemon_pid);
        test_env_diag_port(env, label);
    }
#else
    (void)env; (void)label;
#endif
}

void test_env_diag_port(const TestEnv *env, const char *label) {
    if (!env) return;
    fprintf(stderr, "--- port diag (%s): port=%d daemon_pid=%d ---\n",
            label ? label : "?", env->port, (int)env->daemon_pid);
    int daemon_listens = 0;
#ifdef __linux__
    unsigned long inodes[16];
    int n = diag_listen_inodes(env->port, inodes, 16);
    if (n == 0) fprintf(stderr, "  nobody is listening on port %d\n", env->port);
    for (int i = 0; i < n; i++) diag_inode_owners(inodes[i], env->daemon_pid, &daemon_listens);
    if (env->daemon_pid > 0) {
        char sp[64], st[256];
        snprintf(sp, sizeof(sp), "/proc/%d/stat", (int)env->daemon_pid);
        FILE *sf = fopen(sp, "r");
        if (sf) {
            if (fgets(st, sizeof(st), sf)) {
                char *rp = strrchr(st, ')');
                fprintf(stderr, "  our daemon pid=%d alive, state=%c\n",
                        (int)env->daemon_pid, rp && rp[2] ? rp[2] : '?');
            }
            fclose(sf);
        } else {
            fprintf(stderr, "  our daemon pid=%d is gone\n", (int)env->daemon_pid);
        }
    } else {
        fprintf(stderr, "  no daemon pid recorded\n");
    }
#else
    {
        char cmd[128];
        snprintf(cmd, sizeof(cmd), "lsof -nP -iTCP:%d -sTCP:LISTEN 2>&1", env->port);
        FILE *p = popen(cmd, "r");
        if (p) {
            char line[256];
            while (fgets(line, sizeof(line), p)) fprintf(stderr, "  %s", line);
            pclose(p);
        }
    }
    fprintf(stderr, "  our daemon pid=%d %s\n", (int)env->daemon_pid,
            env->daemon_pid > 0 && kill(env->daemon_pid, 0) == 0 ? "alive" : "gone");
    /* No /proc here: capture the daemon's thread stacks (sample on Darwin) so
       a pause/hang that only reproduces off-Linux is diagnosable from CI. */
    if (env->daemon_pid > 0 && kill(env->daemon_pid, 0) == 0)
        tu_dump_hung_process(env->daemon_pid, 0);
#endif
    fprintf(stderr, "  our daemon is a listener on the port: %s\n", daemon_listens ? "yes" : "no/unknown");
    /* Tail of <base>/daemon.log (base = parent of db_root). */
    char base[300];
    snprintf(base, sizeof(base), "%s", env->db_root);
    char *sl = strrchr(base, '/');
    if (sl) {
        *sl = '\0';
        char lp[340];
        snprintf(lp, sizeof(lp), "%s/daemon.log", base);
        FILE *lf = fopen(lp, "r");
        if (lf) {
            char buf[3073];
            fseek(lf, 0, SEEK_END);
            long sz = ftell(lf);
            long off = sz > 3072 ? sz - 3072 : 0;
            fseek(lf, off, SEEK_SET);
            size_t got = fread(buf, 1, 3072, lf);
            buf[got] = '\0';
            fclose(lf);
            fprintf(stderr, "  daemon.log tail (%s):\n%s\n", lp, buf);
        } else {
            fprintf(stderr, "  no %s\n", lp);
        }
    }
    fprintf(stderr, "--- end port diag ---\n");
}

static int rm_rf_entry(const char *path, const struct stat *st, int flag, struct FTW *ftw) {
    (void)st; (void)ftw;
    if (flag == FTW_DP || flag == FTW_D) return rmdir(path) != 0 && errno != ENOENT ? -1 : 0;
    return unlink(path) != 0 && errno != ENOENT ? -1 : 0;
}
int test_rm_rf(const char *path) {
    if (!path || !path[0]) return -1;
    struct stat st;
    if (lstat(path, &st) != 0) return errno == ENOENT ? 0 : -1;
    return nftw(path, rm_rf_entry, 32, FTW_DEPTH | FTW_PHYS) == 0 ? 0 : -1;
}
int test_mkdir_p(const char *path) {
    if (!path || !path[0] || strlen(path) >= PATH_MAX) return -1;
    char buf[PATH_MAX];
    snprintf(buf, sizeof(buf), "%s", path);
    for (char *p = buf + 1; *p; p++) {
        if (*p != '/') continue;
        *p = 0;
        if (mkdir(buf, 0755) != 0 && errno != EEXIST) return -1;
        *p = '/';
    }
    return (mkdir(buf, 0755) == 0 || errno == EEXIST) ? 0 : -1;
}

void test_fixture_sweep_worker(int pid) {
    if (pid <= 0) return;
    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    if (!tmpdir || !tmpdir[0]) tmpdir = "/tmp";
    char prefix[64];
    int pn = snprintf(prefix, sizeof(prefix), "shard-db-test-%d-", pid);
    if (pn <= 0 || (size_t)pn >= sizeof(prefix)) return;
    DIR *d = opendir(tmpdir);
    if (!d) return;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (strncmp(e->d_name, prefix, (size_t)pn) != 0) continue;
        char full[PATH_MAX];
        if (snprintf(full, sizeof(full), "%s/%s", tmpdir, e->d_name) >= (int)sizeof(full)) continue;
        test_rm_rf(full);
    }
    closedir(d);
}

int test_env_start_ex(TestEnv *env, const char *qbuf_mb_override) {
    if (!env) return -1;
    /* First state init so `TestEnv env = {0}` callers never cause cleanup
       to close descriptor 0 on an early return. */
    env->test_control_fd = -1;

    /* Unique DB_ROOT under <dir>/shard-db-test-<pid>-<idx>/db. Default
       <dir> is /tmp (fast, RAM-backed on Linux), but tmpfs is typically
       sized at ~50% of RAM — not enough for high-scale benches (25M+
       records). Override via SHARD_TEST_TMPDIR to point at a disk-backed
       path (e.g. /var/tmp, $HOME) when running large benches. */
    static int counter = 0;
    int idx = __atomic_fetch_add(&counter, 1, __ATOMIC_RELAXED);

    const char *tmpdir = getenv("SHARD_TEST_TMPDIR");
    if (!tmpdir || !tmpdir[0]) tmpdir = "/tmp";

    char base[512];
    snprintf(base, sizeof(base), "%s/shard-db-test-%d-%d",
             tmpdir, (int)getpid(), idx);

    /* Wipe + recreate the directory tree. */
    test_rm_rf(base);
    mkdir(base, 0755);

    /* Resolve to absolute. The fixture chdirs the daemon into `base`
       before exec, so a relative DB_ROOT in db.env would resolve to
       `base/<DB_ROOT>` from the daemon's POV — but the bench / test
       still references `env.db_root` from its own CWD (the caller's
       cwd, not `base`), producing a `base/db/.../base/db/...` double
       nesting visible in `du` (cosmetic) and breaking any post-bench
       path checks. realpath() collapses the path under the caller's
       cwd; everything written into db.env + env.db_root is then
       absolute and consistent across both processes. */
    char base_abs[PATH_MAX];
    if (realpath(base, base_abs)) {
        snprintf(base, sizeof(base), "%s", base_abs);
    }
    snprintf(env->db_root, sizeof(env->db_root), "%s/db", base);
    mkdir(env->db_root, 0755);

    /* db.env tells the daemon which port + paths to use. */
    char env_path[300];
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    FILE *f = fopen(env_path, "w");
    if (!f) return -1;
    env->port = test_pick_port();
    if (env->port < 0) { fclose(f); return -1; }
    int pool_size = fixture_pool_size();
    fprintf(f,
        "export DB_ROOT=\"%s\"\n"
        "export PORT=%d\n"
        "export TIMEOUT=0\n"
        "export LOG_DIR=\"%s/logs\"\n"
        "export LOG_LEVEL=2\n"
        "export THREADS=%d\n"
        /* THREADS is the pinned 2 (g_test_threads) so concurrent test
           daemons under run-all --jobs don't each fan out to an
           nproc-sized compute pool; the bench runner lifts it through
           test_fixture_set_threads.
           MAX_CONCURRENT_QUERIES auto-derives from THREADS (slot_init()
           in config.c floors it at max(4, min(parallel_threads(),32)),
           so shrinking THREADS to 2 above also silently floors the
           query-admission slot counter at 4 — well below the concurrency
           several tests exercise (e.g. test-registry-single-flight's 16
           concurrent connections, test-parallel-index-integrity's 5).
           Pin it explicitly so the CPU-pool shrink doesn't reject
           legitimate concurrent test traffic with "server at capacity". */
        "export MAX_CONCURRENT_QUERIES=32\n"
        /* A standalone test keeps both pools in auto mode (0). During
           run-all, give lightly parallel runs four threads per daemon and
           reduce wider runs to two so their total thread count stays bounded. */
        "export WORKERS=%d\n"
        "export IO_THREADS=%d\n"
        "export FCACHE_MAX=4096\n"
        "export TLS_ENABLE=0\n",
        env->db_root, env->port, base, g_test_threads, pool_size, pool_size);
    /* Optional per-test override: a test that needs to exercise the
       per-query memory cap (e.g. forcing a bitmap KeySet past budget)
       passes qbuf_mb_override via test_env_start_ex. NULL → daemon
       default. Kept out of TestEnv so the many uninitialised
       `TestEnv env;` callers are unaffected. */
    if (qbuf_mb_override && *qbuf_mb_override)
        fprintf(f, "export QUERY_BUFFER_MB=%s\n", qbuf_mb_override);
    /* Pass through BULK_COMMIT_WINDOW from the invoking shell so bench/test
       runs can exercise the knob without hand-editing this generated file.
       config.c validates range on parse; an out-of-range value here just
       logs and keeps the daemon default, same as a hand-edited db.env. */
    {
        const char *bcw = getenv("BULK_COMMIT_WINDOW");
        if (bcw && *bcw)
            fprintf(f, "export BULK_COMMIT_WINDOW=%s\n", bcw);
    }
    fclose(f);
    char logs_dir[400];
    snprintf(logs_dir, sizeof(logs_dir), "%s/logs", base);
    mkdir(logs_dir, 0755);

    /* Find shard-db: prefer ./build/bin/, fall back to ./shard-db. The path
       is recorded with realpath() so child can chdir(base) safely. The
       TEST_BUILD daemon (shard-db-test-server) is preferred when present so
       TCP cases reach the deterministic test-control seam; the production
       path stays as a fallback for builds that lack the test target. */
    const char *binary_rel = "./build/bin/shard-db";
    if (access(binary_rel, X_OK) != 0) binary_rel = "./shard-db";
    if (access("./build/bin/shard-db-test-server", X_OK) == 0)
        binary_rel = "./build/bin/shard-db-test-server";
    char binary_abs[PATH_MAX];
    if (!realpath(binary_rel, binary_abs)) {
        return -1;
    }

    /* Capture daemon stdout+stderr to a log file so spawn failures can be
       diagnosed in CI (where each test's "daemon spawn" fails as a bare
       assertion otherwise). Path lives under base/, so test_env_stop's
       rm -rf cleans it up. */
    char dlog[400];
    snprintf(dlog, sizeof(dlog), "%s/daemon.log", base);

    /* Bind-race respawn: the picker's close-to-bind window can hand out a
       port a just-killed daemon still holds (slower-reaping macOS runners
       hit this about once per CI run, failing whichever case spawned a
       daemon in the window). When the first spawn dies before ready with
       "Address already in use" in its log, respawn once on a freshly
       picked port. */
    int is_test_server = (strstr(binary_abs, "/shard-db-test-server") != NULL);
    int spawn_attempt = 0;
respawn:;
    /* The absolute startup deadline is never reset — including across the
       bind-conflict respawn below. */
    if (fixture_deadline_expired()) {
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        g_wait_last_step = 4;
        g_wait_last_errno = ETIMEDOUT;
        fprintf(stderr, "test_env_start_ex: startup work deadline expired before spawn\n");
        return -1;
    }
    /* Inherited anonymous Unix socketpair control channel for the TEST_BUILD
       daemon: the child keeps its endpoint across exec and invokes the test
       server as `server --test-control-fd <fd>`; the parent side lives in
       env->test_control_fd and is closed by test_env_stop / stop_keep /
       kill and on every start-failure path. The production-binary fallback
       passes no test-control argument and leaves test_control_fd == -1. */
    int child_ctl_fd = -1;
    if (is_test_server) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) return -1;
        env->test_control_fd = sv[0];
        child_ctl_fd = sv[1];
    }

    pid_t pid = fork();
    if (pid < 0) {
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        if (child_ctl_fd >= 0) close(child_ctl_fd);
        return -1;
    }
    if (pid == 0) {
        /* Child: cd to base/ so daemon picks up the db.env we wrote there,
           then exec daemon in foreground mode. Redirect stdout+stderr to
           daemon.log so wait_daemon_ready failures can dump the actual
           error reason. */
        chdir(base);
        int lfd = open(dlog, O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (lfd >= 0) {
            dup2(lfd, 1);
            dup2(lfd, 2);
            close(lfd);
        }
        if (env->test_control_fd > 0) close(env->test_control_fd);
        if (child_ctl_fd >= 0) {
            char fdarg[16];
            snprintf(fdarg, sizeof(fdarg), "%d", child_ctl_fd);
            execl(binary_abs, binary_abs, "server", "--test-control-fd",
                  fdarg, (char *)NULL);
        } else {
            execl(binary_abs, binary_abs, "server", (char *)NULL);
        }
        _exit(127);
    }
    if (child_ctl_fd >= 0) close(child_ctl_fd);
    env->daemon_pid = pid;

    /* Sanitizer builds make daemon startup much slower (TSan especially,
       ~5-15x); a full-parallel run-all burst of concurrent daemon spawns
       widens this further. Match test_env_start_at's restart-path wait,
       which already accounts for this. 90s: the 2026-11 packed-layout
       branch's startup migration (first start over a pre-migration root)
       provably exceeds 30s on loaded 4-vCPU CI runners (layout-migration
       finance acceptance leg); the budget only binds when a host is that
       slow, so a genuinely hung daemon still costs at most one wait. */
    if (wait_daemon_ready(env->port, FIXTURE_READY_WAIT_MS, env->daemon_pid) != 0) {
        fprintf(stderr,
            "wait_daemon_ready: timeout on port %d (last_step=%d errno=%d %s)\n",
            env->port, g_wait_last_step, g_wait_last_errno,
            strerror(g_wait_last_errno));
        test_env_diag_port(env, "wait_daemon_ready timeout (start)");
        /* Check whether daemon process is still alive — if it crashed,
           fixture_waitpid(WNOHANG) returns >0; if alive, returns 0. */
        int wstatus = 0;
        pid_t r = fixture_waitpid(pid, &wstatus, WNOHANG);
        int bind_conflict = 0;
        if (r == pid) {
            env->daemon_pid = -1;
            fprintf(stderr, "daemon pid=%d exited before ready: status=0x%x\n",
                    (int)pid, wstatus);
            /* Decide the respawn from the daemon's own log, not the
               generic timeout: only a genuine bind conflict retries. */
            FILE *lf = fopen(dlog, "r");
            if (lf) {
                char lbuf[2048];
                size_t lgot = fread(lbuf, 1, sizeof(lbuf) - 1, lf);
                lbuf[lgot] = '\0';
                fclose(lf);
                bind_conflict = strstr(lbuf, "Address already in use") != NULL;
            }
        } else {
            if (r < 0 && errno == ECHILD) env->daemon_pid = -1;
            fprintf(stderr, "daemon pid=%d still running but not responsive\n",
                    (int)pid);
        }
        dump_daemon_log(dlog);
        (void)fixture_kill_reap(&env->daemon_pid);
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        if (bind_conflict && spawn_attempt == 0) {
            int old_port = env->port;
            int new_port = test_pick_port();
            if (new_port > 0 &&
                fixture_rewrite_port(env_path, new_port) == 0) {
                env->port = new_port;
                spawn_attempt++;
                fprintf(stderr,
                        "port %d lost the bind race; respawning daemon on %d\n",
                        old_port, new_port);
                goto respawn;
            }
        }
        return -1;
    }
    if (fixture_deadline_expired()) {
        (void)fixture_kill_reap(&env->daemon_pid);
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        g_wait_last_step = 4;
        g_wait_last_errno = ETIMEDOUT;
        fprintf(stderr, "test_env_start_ex: startup work deadline expired after readiness\n");
        return -1;
    }
    return 0;
}

int test_env_start(TestEnv *env) {
    return test_env_start_ex(env, getenv("SHARD_TEST_QUERY_BUFFER_MB"));
}

int test_env_start_at(TestEnv *env, const char *db_root, int port) {
    if (!env || !db_root || port <= 0) return -1;
    /* First state init — see test_env_start_ex. */
    env->test_control_fd = -1;

    /* Derive base = parent(db_root). Caller must have created it + db_root. */
    const char *slash = strrchr(db_root, '/');
    if (!slash || slash == db_root) return -1;
    size_t base_len = (size_t)(slash - db_root);
    char base[256];
    if (base_len >= sizeof(base)) return -1;
    memcpy(base, db_root, base_len);
    base[base_len] = '\0';

    if (env->db_root != db_root)
        snprintf(env->db_root, sizeof(env->db_root), "%s", db_root);
    env->port = port;

    /* Write db.env at <base>/ ONLY if no existing one is there. Persistent
       bench mode is often pointed at the user's working repo (base=".",
       env_path="./db.env"), where a pre-existing operator-managed db.env
       must be preserved — otherwise the bench silently nukes its full
       contents on every run. If db.env exists, honour its PORT so the
       bench client connects where the daemon will actually listen.

       Atomic via open(O_CREAT|O_EXCL) — no TOCTOU window between the
       check and the create. CodeQL flagged the earlier access()-then-
       fopen() pattern (CWE-367); this is the prescribed fix. */
    char env_path[300];
    snprintf(env_path, sizeof(env_path), "%s/db.env", base);
    int wfd = open(env_path, O_WRONLY | O_CREAT | O_EXCL, 0644);
    if (wfd >= 0) {
        FILE *f = fdopen(wfd, "w");
        if (!f) { close(wfd); return -1; }
        fprintf(f,
            "export DB_ROOT=\"%s\"\n"
            "export PORT=%d\n"
            "export TIMEOUT=0\n"
            "export LOG_DIR=\"%s/logs\"\n"
            "export LOG_LEVEL=2\n"
            "export THREADS=%d\n"
            /* See test_env_start_ex's comment: MAX_CONCURRENT_QUERIES
               auto-derives from THREADS, so pin it explicitly here too. */
            "export MAX_CONCURRENT_QUERIES=32\n"
            "export FCACHE_MAX=4096\n"
            "export TLS_ENABLE=0\n",
            env->db_root, env->port, base, g_test_threads);
        fclose(f);
    } else if (errno == EEXIST) {
        /* Existing file — parse PORT= so env->port matches what the
           spawned daemon will bind to. Anything else we'd want to
           override (DB_ROOT, LOG_DIR) is already user-owned in this
           path. open(O_RDONLY) directly so there's no second stat. */
        int rfd = open(env_path, O_RDONLY);
        if (rfd >= 0) {
            FILE *fr = fdopen(rfd, "r");
            if (fr) {
                char line[512];
                while (fgets(line, sizeof(line), fr)) {
                    const char *p = line;
                    while (*p == ' ' || *p == '\t') p++;
                    if (strncmp(p, "export ", 7) == 0) p += 7;
                    if (strncmp(p, "PORT=", 5) == 0) {
                        int parsed = atoi(p + 5);
                        if (parsed > 0) env->port = parsed;
                        break;
                    }
                }
                fclose(fr);
            } else {
                close(rfd);
            }
        }
    } else {
        /* open() failed for some other reason (EACCES, ENOSPC, etc.). */
        return -1;
    }
    char logs_dir[400];
    snprintf(logs_dir, sizeof(logs_dir), "%s/logs", base);
    mkdir(logs_dir, 0755);

    const char *binary_rel = "./build/bin/shard-db";
    if (access(binary_rel, X_OK) != 0) binary_rel = "./shard-db";
    if (access("./build/bin/shard-db-test-server", X_OK) == 0)
        binary_rel = "./build/bin/shard-db-test-server";
    char binary_abs[PATH_MAX];
    if (!realpath(binary_rel, binary_abs)) return -1;

    /* Inherited anonymous socketpair control channel — same rules as
       test_env_start_ex. */
    int is_test_server = (strstr(binary_abs, "/shard-db-test-server") != NULL);
    int child_ctl_fd = -1;
    if (is_test_server) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) return -1;
        env->test_control_fd = sv[0];
        child_ctl_fd = sv[1];
    }

    /* Absolute-deadline discipline: checked before the spawn (an expired
       deadline never starts a daemon) and again after readiness. */
    if (fixture_deadline_expired()) {
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        if (child_ctl_fd >= 0) close(child_ctl_fd);
        g_wait_last_step = 4;
        g_wait_last_errno = ETIMEDOUT;
        fprintf(stderr, "test_env_start_at: startup work deadline expired before spawn\n");
        return -1;
    }
    pid_t pid = fork();
    if (pid < 0) {
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        if (child_ctl_fd >= 0) close(child_ctl_fd);
        return -1;
    }
    if (pid == 0) {
        chdir(base);
        if (env->test_control_fd > 0) close(env->test_control_fd);
        if (child_ctl_fd >= 0) {
            char fdarg[16];
            snprintf(fdarg, sizeof(fdarg), "%d", child_ctl_fd);
            execl(binary_abs, binary_abs, "server", "--test-control-fd",
                  fdarg, (char *)NULL);
        } else {
            execl(binary_abs, binary_abs, "server", (char *)NULL);
        }
        _exit(127);
    }
    if (child_ctl_fd >= 0) close(child_ctl_fd);
    env->daemon_pid = pid;

    /* Restarting an existing database runs shared crash-recovery evidence
       checks (marker/sidecar replay, clean-lifecycle verification) before
       serving.  Sanitizer builds make that recovery path much slower, and
       a version-bump first start runs the whole-object layout migration;
       both provably exceed 30s on loaded CI runners. The wait does not
       weaken the production startup path. */
    if (wait_daemon_ready(env->port, FIXTURE_READY_WAIT_MS, env->daemon_pid) != 0) {
        fprintf(stderr, "wait_daemon_ready: timeout on port %d (last_step=%d errno=%d %s)\n",
                env->port, g_wait_last_step, g_wait_last_errno, strerror(g_wait_last_errno));
        /* last_step 3 = the daemon exited by itself (an intentional refusal in
           several cases): not the evidence this diagnostic is for. */
        if (g_wait_last_step != 3) test_env_diag_port(env, "wait_daemon_ready timeout (restart)");
        (void)fixture_kill_reap(&env->daemon_pid);
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        return -1;
    }
    fixture_audit_listener(env, "start_at");
    if (fixture_deadline_expired()) {
        (void)fixture_kill_reap(&env->daemon_pid);
        if (env->test_control_fd > 0) {
            close(env->test_control_fd);
            env->test_control_fd = -1;
        }
        g_wait_last_step = 4;
        g_wait_last_errno = ETIMEDOUT;
        fprintf(stderr, "test_env_start_at: startup work deadline expired after readiness\n");
        return -1;
    }
    return 0;
}

void test_env_kill(TestEnv *env) {
    if (!env || env->daemon_pid <= 0) return;
    if (fixture_kill_reap(&env->daemon_pid) != 0 && env->daemon_pid > 0) return;
    if (env->test_control_fd > 0) {
        close(env->test_control_fd);
        env->test_control_fd = -1;
    }
    /* No db_root cleanup — caller controls persistent state. */
}

/* 100 ms polls to wait after SIGTERM. A sanitizer daemon runs its leak check
   on the way out. */
#ifdef BUILD_ASAN
#define STOP_WAIT_POLLS 600
#else
#define STOP_WAIT_POLLS 50
#endif

/* Graceful SIGTERM stop, NO cleanup of db_root. Used by bench when
   persistent mode wants the daemon to flush counts/logs/etc to disk
   before exit, but the data tree must survive the bench process. */
void test_env_stop_keep(TestEnv *env) {
    if (!env || env->daemon_pid <= 0) return;
    pid_t initial = fixture_waitpid(env->daemon_pid, NULL, WNOHANG);
    int reaped = initial == env->daemon_pid || (initial < 0 && errno == ECHILD);
    if (!reaped) kill(env->daemon_pid, SIGTERM);
    for (int i = 0; !reaped && i < STOP_WAIT_POLLS; i++) {
        pid_t reaped_pid = fixture_waitpid(env->daemon_pid, NULL, WNOHANG);
        if (reaped_pid == env->daemon_pid || (reaped_pid < 0 && errno == ECHILD)) {
            reaped = 1;
            break;
        }
        sleep_ms(100);
    }
    if (!reaped) {
        fprintf(stderr, "# daemon pid=%d ignored SIGTERM, killing it (not leak-checked)\n",
                (int)env->daemon_pid);
        if (fixture_kill_reap(&env->daemon_pid) != 0 && env->daemon_pid > 0) return;
    }
    env->daemon_pid = -1;
    if (env->test_control_fd > 0) {
        close(env->test_control_fd);
        env->test_control_fd = -1;
    }
    /* No db_root cleanup. */
}

void test_env_stop(TestEnv *env) {
    if (!env || env->daemon_pid <= 0) return;
    pid_t initial = fixture_waitpid(env->daemon_pid, NULL, WNOHANG);
    int reaped = initial == env->daemon_pid || (initial < 0 && errno == ECHILD);
    if (!reaped) kill(env->daemon_pid, SIGTERM);
    for (int i = 0; !reaped && i < STOP_WAIT_POLLS; i++) {
        pid_t reaped_pid = fixture_waitpid(env->daemon_pid, NULL, WNOHANG);
        if (reaped_pid == env->daemon_pid || (reaped_pid < 0 && errno == ECHILD)) {
            reaped = 1;
            break;
        }
        sleep_ms(100);
    }
    if (!reaped) {
        fprintf(stderr, "# daemon pid=%d ignored SIGTERM, killing it (not leak-checked)\n",
                (int)env->daemon_pid);
        if (fixture_kill_reap(&env->daemon_pid) != 0 && env->daemon_pid > 0) return;
    }
    env->daemon_pid = -1;
    if (env->test_control_fd > 0) {
        close(env->test_control_fd);
        env->test_control_fd = -1;
    }

    /* Best-effort cleanup of the tmp tree. db_root is "<base>/db";
       strrchr finds the last '/' so we can rm -rf the parent. */
    char base[256];
    const char *slash = strrchr(env->db_root, '/');
    if (slash && slash != env->db_root) {
        size_t base_len = (size_t)(slash - env->db_root);
        if (base_len < sizeof(base)) {
            memcpy(base, env->db_root, base_len);
            base[base_len] = '\0';
            test_rm_rf(base);
        }
    }
}


/* ---- Shared test utilities (formerly duplicated across case files) ---- */

int tu_appendf(char *buf, size_t cap, size_t *len, const char *fmt, ...) {
    if (!buf || !len || !fmt || *len >= cap) return -1;

    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(buf + *len, cap - *len, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= cap - *len) return -1;

    *len += (size_t)n;
    return 0;
}

int tu_run_cmd(const char *fmt, ...) {
    char cmd[2048];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof(cmd), fmt, ap);
    va_end(ap);
    return system(cmd);
}

void tu_dump_hung_process(pid_t pid, int whole_group) {
    /* Hang diagnostics: per-thread name/wchan/syscall (Linux /proc) and, when
       gdb is installed, full backtraces of every thread. Best effort; all
       output goes to stderr and failures are ignored. */
    char cmd[2048];
    snprintf(cmd, sizeof(cmd),
             "exec 1>&2; "
             "pids=$(%s %ld 2>/dev/null); "
             "for p in $pids; do "
             "echo \"# HANG-DUMP pid $p: $(cat /proc/$p/cmdline 2>/dev/null | tr '\\0' ' ')\"; "
             "for t in /proc/$p/task/*; do "
             "[ -d \"$t\" ] && echo \"#   tid ${t##*/} $(cat $t/comm 2>/dev/null)"
             " wchan=$(cat $t/wchan 2>/dev/null) syscall=$(cat $t/syscall 2>/dev/null)\"; "
             "done; "
             "if [ -d /proc ] && command -v gdb >/dev/null 2>&1 && "
             "case \"$(cat /proc/$p/comm 2>/dev/null)\" in shard-db*) true;; *) false;; esac; then "
             "S=; sudo -n true 2>/dev/null && S='sudo -n'; "
             "timeout 60 $S gdb -p $p -batch -ex 'thread apply all bt' 2>&1 | tail -n 400; fi; "
             /* macOS has no /proc or gdb: sample(1) (3 s) gives every thread's
                stack, which is what a Darwin-only hang needs. */
             "if [ \"$(uname -s)\" = Darwin ]; then "
             "case \"$(ps -o comm= -p $p 2>/dev/null)\" in *shard-db*) "
             "echo \"# HANG-DUMP(darwin) pid $p: $(ps -o command= -p $p 2>/dev/null)\"; "
             "sample $p 3 2>&1 | head -n 600;; esac; fi; "
             "done",
             whole_group ? "pgrep -g" : "echo", (long)pid);
    (void)system(cmd);
}

char *tu_capture_cmd(const char *fmt, ...) {
    char cmd[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(cmd, sizeof(cmd), fmt, ap);
    va_end(ap);
    FILE *fp = popen(cmd, "r");
    if (!fp) return NULL;
    size_t cap = 4096, len = 0;
    char *buf = malloc(cap);
    if (!buf) { pclose(fp); return NULL; }
    int c;
    while ((c = fgetc(fp)) != EOF) {
        if (len + 1 >= cap) {
            cap *= 2;
            char *nb = realloc(buf, cap);
            if (!nb) { free(buf); pclose(fp); return NULL; }
            buf = nb;
        }
        buf[len++] = (char)c;
    }
    buf[len] = '\0';
    pclose(fp);
    return buf;
}

char *tu_read_file(const char *path) {
    FILE *fp = fopen(path, "rb");
    if (!fp) return NULL;
    if (fseek(fp, 0, SEEK_END) != 0) { fclose(fp); return NULL; }
    long sz = ftell(fp);
    if (sz < 0) { fclose(fp); return NULL; }
    if (fseek(fp, 0, SEEK_SET) != 0) { fclose(fp); return NULL; }
    char *buf = malloc((size_t)sz + 1);
    if (!buf) { fclose(fp); return NULL; }
    size_t n = fread(buf, 1, (size_t)sz, fp);
    fclose(fp);
    buf[n] = '\0';
    return buf;
}

int tu_file_exists(const char *path) {
    /* Existence-only — matches the legacy `stat() == 0` semantics so
       callers passing directory paths (`indexes/<field>/`) work. */
    struct stat st;
    return (stat(path, &st) == 0) ? 1 : 0;
}

int tu_parse_count(const char *resp) {
    if (!resp) return -1;
    while (*resp == ' ' || *resp == '\n' || *resp == '\t') resp++;
    if (*resp == '{') {
        const char *p = strstr(resp, "\"count\":");
        return p ? atoi(p + 8) : -1;
    }
    return atoi(resp);
}

int tu_pdb_request(ShardDb *db, const char *json, char **out_response) {
    size_t out_len = 0;
    return shard_db_query(db, json, out_response, &out_len);
}

/* A process-local database outlives individual sequential runner invocations,
   so object state needs explicit teardown. Dispatch failures are reported in
   the JSON body even when shard_db_query() itself returns success. */
int tu_pdb_drop_object(ShardDb *db, const char *dir, const char *object) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"drop-object\",\"dir\":\"%s\",\"object\":\"%s\","
        "\"if_exists\":true}", dir, object);
    char *resp = NULL;
    size_t out_len = 0;
    int rc = shard_db_query(db, req, &resp, &out_len);
    int failed = (rc != 0) || !resp || strstr(resp, "\"error\"") != NULL;
    shard_db_free_result(resp);
    return failed ? 1 : 0;
}

/* ---- Deterministic TEST_BUILD daemon seam ---- */

/* Private runner-side transport adapter for the TEST_BUILD daemon's
   test-control channel. Messages are fixed-size and private to this
   fixture + src/db/test_control.c (duplicated constants, no shared header).
   Helpers never retry, poll, sleep, use a fixed pathname, or mutate
   process-wide environment state. */
typedef struct {
    uint32_t kind;   /* INSTALL..REACHED; SET_GLOBALS=6 */
    int32_t  phase;  /* REACHED: 0=stale snapshot, 1=under kf wrlock; else 0 */
    uint64_t a;      /* SET_GLOBALS: initial slots (0 = default) */
    uint64_t b;      /* SET_GLOBALS: test-only max slots (0 = uncapped) */
    char     text[96]; /* GET_GLOBALS selector 16: object/path argument */
} TestHookMessage;

enum {
    TEST_HOOK_INSTALL = 1,
    TEST_HOOK_RELEASE = 2,
    TEST_HOOK_CLEAR   = 3,
    TEST_HOOK_ACK     = 4,
    TEST_HOOK_REACHED = 5,
    TEST_HOOK_SET_GLOBALS = 6,
};

static int test_hook_write_full(int fd, const void *buf, size_t n) {
    const uint8_t *p = (const uint8_t *)buf;
    while (n > 0) {
        ssize_t w = write(fd, p, n);
        if (w > 0) {
            p += w;
            n -= (size_t)w;
            continue;
        }
        if (w < 0 && errno == EINTR) continue;
        return -1;
    }
    return 0;
}

static int test_hook_read_full(int fd, void *buf, size_t n) {
    uint8_t *p = (uint8_t *)buf;
    while (n > 0) {
        ssize_t r = read(fd, p, n);
        if (r > 0) {
            p += r;
            n -= (size_t)r;
            continue;
        }
        if (r < 0 && errno == EINTR) continue;
        return -1; /* EOF or I/O error */
    }
    return 0;
}

int test_env_test_hook_install(TestEnv *env) {
    /* kind 0 = legacy slotcask after-old hook. The kind constants live in
       test_control.c; the runner duplicates them by convention (same as
       the TestHookMessage layout). */
    return test_env_test_hook_install_kind(env, 0);
}

int test_env_test_hook_install_kind(TestEnv *env, int kind) {
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = TEST_HOOK_INSTALL, .phase = kind };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != TEST_HOOK_ACK) return -1;
    return 0;
}

int test_env_ctl_set_kf_seams(TestEnv *env, size_t initial, size_t max) {
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = TEST_HOOK_SET_GLOBALS,
                            .phase = 0, .a = (uint64_t)initial,
                            .b = (uint64_t)max };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != TEST_HOOK_ACK) return -1;
    return 0;
}

static int ctl_set_globals(TestEnv *env, int phase, uint64_t a, uint64_t b) {
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = TEST_HOOK_SET_GLOBALS,
                            .phase = phase, .a = a, .b = b };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    return rep.kind == TEST_HOOK_ACK ? 0 : -1;
}

int test_env_ctl_set_kf_alloc(TestEnv *env, int inject_errno, int fallocate) {
    /* phase 21 = TEST_HOOK_SET_GLOBALS_KF_ALLOC (test_control.c). */
    return ctl_set_globals(env, 21, (uint64_t)(uint32_t)inject_errno,
                           (uint64_t)fallocate);
}

int test_env_ctl_set_bt_reserve_fail(TestEnv *env, int on, int after) {
    /* phase 22 = TEST_HOOK_SET_GLOBALS_BT_RESERVE_FAIL (test_control.c). */
    return ctl_set_globals(env, 22, (uint64_t)(on ? 1 : 0), (uint64_t)after);
}

int test_env_ctl_set_bm_falloc_sticky(TestEnv *env, int err) {
    /* phase 23 = TEST_HOOK_SET_GLOBALS_BM_FALLOC_STICKY (test_control.c). */
    return ctl_set_globals(env, 23, (uint64_t)err, 0);
}

int test_env_ctl_set_kf_pwrite_fail(TestEnv *env, int err) {
    /* phase 24 = TEST_HOOK_SET_GLOBALS_KF_PWRITE_FAIL (test_control.c). */
    return ctl_set_globals(env, 24, (uint64_t)err, 0);
}

int test_env_ctl_set_bmfix_fault(TestEnv *env, int mode, int count) {
    /* phase 2 = TEST_HOOK_SET_GLOBALS_BMFIX_FAULT (test_control.c). */
    return ctl_set_globals(env, 2, (uint64_t)mode, (uint64_t)count);
}

int test_env_ctl_set_bmlock_log(TestEnv *env, int on) {
    /* phase 3 = TEST_HOOK_SET_GLOBALS_BMLOCK_LOG (test_control.c). */
    return ctl_set_globals(env, 3, (uint64_t)(on ? 1 : 0), 0);
}

int test_env_ctl_set_bmks_race(TestEnv *env, int stage) {
    /* stage > 0 arms the one-shot barrier; 0 releases the gate + disarms.
     * phase 4 = TEST_HOOK_SET_GLOBALS_BMKS_RACE (test_control.c). */
    return ctl_set_globals(env, 4, (uint64_t)stage, 0);
}

int test_env_ctl_set_fail_phase(TestEnv *env, int phase, int occurrence,
                                int sticky) {
    /* phase 5 = TEST_HOOK_SET_GLOBALS_FAIL_PHASE, phase 6 =
     * TEST_HOOK_SET_GLOBALS_FAIL_STICKY (test_control.c). phase -1
     * disarms; the sticky bit is sent first when arming (so the armed
     * phase already sees the right stickiness) and cleared after
     * disarming. The daemon-side handler rounds phase through
     * (int64_t), so -1 arrives as -1. */
    if (phase >= 0 && sticky &&
        ctl_set_globals(env, 6, 1, 0) != 0) return -1;
    if (ctl_set_globals(env, 5, (uint64_t)(int64_t)phase,
                        (uint64_t)occurrence) != 0) return -1;
    if (phase < 0 && ctl_set_globals(env, 6, 0, 0) != 0) return -1;
    return 0;
}

int test_env_ctl_set_pause_phase(TestEnv *env, int phase, int occurrence) {
    /* phase 8 = TEST_HOOK_SET_GLOBALS_PAUSE_PHASE (test_control.c). a
       round-trips -1 (disarm) through (int64_t); b = 1-based occurrence. */
    return ctl_set_globals(env, 8, (uint64_t)(int64_t)phase,
                           (uint64_t)occurrence);
}

int test_env_ctl_set_bt_range_open_fail(TestEnv *env, int shard) {
    return test_env_ctl_set_bt_range_open_fail_nth(env, shard, 0);
}

int test_env_ctl_set_bt_range_open_fail_nth(TestEnv *env, int shard,
                                            int skip) {
    /* phase 9 = TEST_HOOK_SET_GLOBALS_BT_RANGE_OPEN_FAIL (test_control.c).
       a = index shard number; the daemon's (skip+1)-th next
       btree_range_iter_open on that shard's .idx fails with EIO
       (one-shot). a = -1 disarms a pending shot. */
    return ctl_set_globals(env, 9, (uint64_t)(int64_t)shard,
                           (uint64_t)skip);
}

int test_env_ctl_set_bt_walk_open_fail(TestEnv *env, int shard) {
    /* phase 13 = TEST_HOOK_SET_GLOBALS_BT_WALK_OPEN_FAIL (test_control.c).
       a = index shard number; every btree_search / btree_range_ex open
       of that shard's .idx fails with EIO until a = -1 disarms. */
    return ctl_set_globals(env, 13, (uint64_t)(int64_t)shard, 0);
}

int test_env_ctl_reset_pass1_parallel(TestEnv *env) {
    /* phase 12 = TEST_HOOK_SET_GLOBALS_PASS1_RESET (test_control.c). */
    return ctl_set_globals(env, 12, 1, 0);
}

/* Btree self-heal control (btheal_test_ctl ops; see btheal.c). Returns the
   op's value, or UINT64_MAX when the channel is unavailable. */
unsigned long long test_env_ctl_btheal(TestEnv *env, int op, unsigned long long b,
                                       const char *text) {
    if (!env || env->test_control_fd < 0) return UINT64_MAX;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 16, .a = (uint64_t)op, .b = b };
    if (text) snprintf(msg.text, sizeof msg.text, "%s", text);
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return UINT64_MAX;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return UINT64_MAX;
    return rep.kind == 4 ? rep.a : UINT64_MAX;
}

int test_env_ctl_get_pass1_parallel(TestEnv *env) {
    /* kind 7 = TEST_HOOK_GET_GLOBALS, phase 11: the daemon's ACK carries
       the Pass-1 parallel-route counter in .a. */
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 11, .a = 0, .b = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    return rep.kind == 4 /* TEST_HOOK_ACK */ ? (int)rep.a : -1;
}

int test_env_ctl_get_inline_in_place(TestEnv *env) {
    /* GET_GLOBALS selector 18: inline `data` decoded in the request buffer. */
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 18, .a = 0, .b = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    return rep.kind == 4 /* TEST_HOOK_ACK */ ? (int)rep.a : -1;
}

int test_env_ctl_set_keyset_leaf_fail_alloc(TestEnv *env, int fail_n) {
    /* phase 10 = TEST_HOOK_SET_GLOBALS_KEYSET_LEAF_FAIL_ALLOC
       (test_control.c). a = countdown of per-leaf KeySet-build
       allocations to fail with ENOMEM; 0 disarms. */
    return ctl_set_globals(env, 10, (uint64_t)(int64_t)fail_n, 0);
}

int test_env_ctl_set_bmfix_backoff(TestEnv *env, long ms) {
    /* phase 7 = TEST_HOOK_SET_GLOBALS_BMFIX_BACKOFF (test_control.c). */
    return ctl_set_globals(env, 7, (uint64_t)(int64_t)ms, 0);
}

int test_env_ctl_set_json_escape_fail(TestEnv *env, int fail) {
    /* phase 1 = TEST_HOOK_SET_GLOBALS_ESCAPE_FAIL (test_control.c). */
    return ctl_set_globals(env, 1, (uint64_t)(fail ? 1 : 0), 0);
}

int test_env_ctl_set_delete_render_fail(TestEnv *env, int fail) {
    /* phase 15 = TEST_HOOK_SET_GLOBALS_DELETE_RENDER_FAIL (test_control.c). */
    return ctl_set_globals(env, 15, (uint64_t)(fail ? 1 : 0), 0);
}

int test_env_ctl_set_restore_fault(TestEnv *env, int mask, int swap_index) {
    /* phase 14 = TEST_HOOK_SET_GLOBALS_RESTORE_FAULT (test_control.c).
       a = mask (SHARD_TEST_RF_*), b = 0-based swap-name index. */
    return ctl_set_globals(env, 14, (uint64_t)mask, (uint64_t)swap_index);
}

int test_env_ctl_set_find_timeout_after_row(TestEnv *env, int on) {
    /* phase 17 = TEST_HOOK_SET_GLOBALS_FIND_TIMEOUT_AFTER_ROW. */
    return ctl_set_globals(env, 17, (uint64_t)(on ? 1 : 0), 0);
}

int test_env_ctl_set_defer_budget(TestEnv *env, size_t budget) {
    /* phase 18 = TEST_HOOK_SET_GLOBALS_DEFER_BUDGET. */
    return ctl_set_globals(env, 18, (uint64_t)budget, 0);
}

int test_env_ctl_set_agg_bitmap_timeout(TestEnv *env, int on) {
    /* phase 19 = TEST_HOOK_SET_GLOBALS_AGG_BITMAP_TIMEOUT. */
    return ctl_set_globals(env, 19, (uint64_t)(on ? 1 : 0), 0);
}

int test_env_ctl_set_keyset_max(TestEnv *env, size_t cap) {
    /* phase 20 = TEST_HOOK_SET_GLOBALS_KEYSET_MAX (test_control.c). */
    return ctl_set_globals(env, 20, (uint64_t)cap, 0);
}

long test_env_ctl_get_cursor_prefilter_skips(TestEnv *env) {
    /* kind 7 = TEST_HOOK_GET_GLOBALS, phase 17: the daemon's ACK carries
       the cursor-prefilter skip counter in .a. */
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 17, .a = 0, .b = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    return rep.kind == 4 /* TEST_HOOK_ACK */ ? (long)rep.a : -1;
}

int test_env_ctl_reset_pathlog(TestEnv *env) {
    /* phase 16 = TEST_HOOK_SET_GLOBALS_IDX_SYNC_LOG_RESET
       (test_control.c). */
    return ctl_set_globals(env, 16, 1, 0);
}

int test_env_ctl_get_pathlog_count(TestEnv *env) {
    /* kind 7 = TEST_HOOK_GET_GLOBALS, phase 12: the daemon's ACK carries
       the retained path-log entry count in .a. */
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 12, .a = 0, .b = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    return rep.kind == 4 /* TEST_HOOK_ACK */ ? (int)rep.a : -1;
}

int test_env_ctl_get_pathlog_hash(TestEnv *env, int i,
                                  unsigned long long *out) {
    /* kind 7 = TEST_HOOK_GET_GLOBALS, phase 13: .a = 0-based entry index
       (0 = oldest retained); the ACK carries XXH64 of the exact path
       bytes, 0 when out of range. */
    if (!env || env->test_control_fd < 0 || !out) return -1;
    TestHookMessage msg = { .kind = 7 /* TEST_HOOK_GET_GLOBALS */,
                            .phase = 13,
                            .a = (uint64_t)(int64_t)i, .b = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != 4 /* TEST_HOOK_ACK */) return -1;
    if (rep.a == UINT64_MAX) return -1;   /* unknown selector */
    *out = (unsigned long long)rep.a;
    return 0;
}

int test_env_test_hook_wait(TestEnv *env, int *out_phase) {
    if (!env || env->test_control_fd < 0 || !out_phase) return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != TEST_HOOK_REACHED) return -1;
    /* phase: 0 = stale snapshot, 1 = under kf wrlock (after-old hook),
       2 = count worker parked in the pass-1 gap (probe reader held),
       3 = find worker parked at the batch-fetch gate,
       4 = guarded write parked after its guard check,
       5 = restore parked after the renames (before the commit fsyncs),
       6 = restore parked after the commit (before the stage delete). */
    if (rep.phase < 0 || rep.phase > 6) return -1;
    *out_phase = rep.phase;
    return 0;
}

int test_env_test_hook_release(TestEnv *env) {
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = TEST_HOOK_RELEASE, .phase = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != TEST_HOOK_ACK) return -1;
    return 0;
}

int test_env_test_hook_clear(TestEnv *env) {
    if (!env || env->test_control_fd < 0) return -1;
    TestHookMessage msg = { .kind = TEST_HOOK_CLEAR, .phase = 0 };
    if (test_hook_write_full(env->test_control_fd, &msg, sizeof(msg)) != 0)
        return -1;
    TestHookMessage rep = {0};
    if (test_hook_read_full(env->test_control_fd, &rep, sizeof(rep)) != 0)
        return -1;
    if (rep.kind != TEST_HOOK_ACK) return -1;
    return 0;
}

void tu_join_signal_init(TuJoinSignal *js) {
    pthread_mutex_init(&js->lock, NULL);
    pthread_cond_init(&js->cond, NULL);
    js->done = 0;
}

void tu_join_signal_destroy(TuJoinSignal *js) {
    pthread_mutex_destroy(&js->lock);
    pthread_cond_destroy(&js->cond);
}

void tu_join_signal_mark_done(TuJoinSignal *js) {
    pthread_mutex_lock(&js->lock);
    js->done = 1;
    pthread_cond_broadcast(&js->cond);
    pthread_mutex_unlock(&js->lock);
}

int tu_timed_join(pthread_t tid, TuJoinSignal *js, int seconds) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += seconds;

    pthread_mutex_lock(&js->lock);
    int rc = 0;
    while (!js->done) {
        rc = pthread_cond_timedwait(&js->cond, &js->lock, &deadline);
        if (rc != 0) break;
    }
    pthread_mutex_unlock(&js->lock);
    if (rc != 0) return rc;
    return pthread_join(tid, NULL);
}
