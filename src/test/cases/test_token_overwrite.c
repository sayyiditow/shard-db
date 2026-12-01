/* src/test/cases/test_token_overwrite.c
 * add-token over an existing token (D10): a cross-scope overwrite is refused,
 * a same-scope overwrite changes only the perm, is persisted before it is
 * published (a failed save leaves the old perm effective, now and after a
 * restart), concurrent auth readers never see a torn state, and the loader
 * keeps "last loaded scope + perm together" for a token that appears in two
 * hand-edited scope files.
 *
 * Needs DISABLE_LOCALHOST_TRUST so loopback does not bypass auth, so the daemon
 * is spawned by hand (same pattern as test_restore_tokens.c).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdatomic.h>
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define GTOK "sdb_to_admin_fixed"

typedef struct {
    char base[256];
    char db_root[256];
    int  port;
    TestEnv env;
} Dm;

static int dm_spawn(Dm *d) {
    char shard_db_abs[PATH_MAX];
    const char *sdb_rel = "./build/bin/shard-db";
    if (access(sdb_rel, X_OK) != 0) sdb_rel = "./shard-db";
    if (!realpath(sdb_rel, shard_db_abs)) return -1;
    pid_t pid = fork();
    if (pid < 0) return -1;
    if (pid == 0) {
        if (chdir(d->base) != 0) _exit(126);
        execl(shard_db_abs, shard_db_abs, "server", (char *)NULL);
        _exit(127);
    }
    memset(&d->env, 0, sizeof(d->env));
    d->env.port = d->port;
    d->env.daemon_pid = pid;
    d->env.test_control_fd = -1;
    snprintf(d->env.db_root, sizeof(d->env.db_root), "%s", d->db_root);
    for (int i = 0; i < 1200; i++) {
        TestClientCfg pc = { .port = d->port, .connect_timeout_ms = 200 };
        TestClient *probe = tc_connect(&pc);
        if (probe) {
            char *r = NULL;
            int ok = tc_request(probe, "{\"mode\":\"db-dirs\",\"auth\":\"" GTOK "\"}", &r) == 0 &&
                     r && !strstr(r, "\"error\"");
            free(r); tc_close(probe);
            if (ok) return 0;
        }
        struct timespec ts = { 0, 50 * 1000000L }; nanosleep(&ts, NULL);
    }
    kill(pid, SIGKILL); waitpid(pid, NULL, 0);
    return -1;
}

/* dirs: newline-separated tenant list for dirs.conf. */
static int dm_init(Dm *d, const char *tag, const char *dirs) {
    memset(d, 0, sizeof(*d));
    snprintf(d->base, sizeof(d->base), "/tmp/shard-db-to-%s-%d", tag, (int)getpid());
    snprintf(d->db_root, sizeof(d->db_root), "%s/db", d->base);
    test_rm_rf(d->base);
    if (test_mkdir_p(d->db_root) != 0) return -1;
    d->port = test_pick_port();
    if (d->port < 0) return -1;
    char p[400];
    snprintf(p, sizeof(p), "%s/dirs.conf", d->db_root);
    FILE *f = fopen(p, "w"); if (!f) return -1;
    fputs(dirs, f); fclose(f);
    snprintf(p, sizeof(p), "%s/allowed_ips.conf", d->db_root);
    f = fopen(p, "w"); if (f) fclose(f);
    snprintf(p, sizeof(p), "%s/tokens.conf", d->db_root);
    f = fopen(p, "w"); if (!f) return -1;
    fprintf(f, "%s\n", GTOK); fclose(f);
    char dd[400];
    const char *s = dirs;
    while (*s) {
        const char *nl = strchr(s, '\n');
        size_t n = nl ? (size_t)(nl - s) : strlen(s);
        if (n) {
            snprintf(dd, sizeof(dd), "%s/%.*s", d->db_root, (int)n, s);
            test_mkdir_p(dd);
        }
        s += n + (nl ? 1 : 0);
        if (!nl) break;
    }
    snprintf(p, sizeof(p), "%s/db.env", d->base);
    f = fopen(p, "w"); if (!f) return -1;
    fprintf(f,
        "export DB_ROOT=\"%s\"\nexport PORT=%d\nexport TIMEOUT=0\n"
        "export LOG_DIR=\"%s/logs\"\nexport LOG_LEVEL=2\nexport THREADS=4\n"
        "export FCACHE_MAX=4096\nexport TLS_ENABLE=0\nexport DISABLE_LOCALHOST_TRUST=1\n",
        d->db_root, d->port, d->base);
    fclose(f);
    snprintf(p, sizeof(p), "%s/logs", d->base);
    mkdir(p, 0755);
    return 0;
}

static void dm_fini(Dm *d) {
    test_env_stop_keep(&d->env);
    test_rm_rf(d->base);
}

/* One request on a fresh connection; caller frees. */
static char *rq(Dm *d, const char *req) {
    TestClientCfg cfg = { .port = d->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *resp = NULL;
    if (tc_request(tc, req, &resp) != 0) { free(resp); resp = NULL; }
    tc_close(tc);
    return resp;
}

static int file_has(const char *path, const char *needle) {
    FILE *f = fopen(path, "r");
    if (!f) return 0;
    char buf[4096];
    size_t n = fread(buf, 1, sizeof(buf) - 1, f);
    fclose(f);
    buf[n] = '\0';
    return strstr(buf, needle) != NULL;
}

static void setup_orders(Dm *d, const char *dir) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"create-object\",\"dir\":\"%s\",\"object\":\"orders\",\"splits\":8,"
        "\"max_key\":16,\"fields\":[\"s:varchar:16\"],\"auth\":\"" GTOK "\"}", dir);
    free(rq(d, req));
}

static int can_insert(Dm *d, const char *dir, const char *tok, const char *key) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"insert\",\"dir\":\"%s\",\"object\":\"orders\",\"key\":\"%s\","
        "\"value\":{\"s\":\"x\"},\"auth\":\"%s\"}", dir, key, tok);
    char *r = rq(d, req);
    int ok = r && strstr(r, "\"status\":\"inserted\"") != NULL;
    free(r);
    return ok;
}

static int add_token(Dm *d, char **out, const char *tok, const char *dir, const char *perm) {
    char req[512];
    if (dir)
        snprintf(req, sizeof(req),
            "{\"mode\":\"add-token\",\"token\":\"%s\",\"dir\":\"%s\",\"perm\":\"%s\",\"auth\":\"" GTOK "\"}",
            tok, dir, perm);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"add-token\",\"token\":\"%s\",\"perm\":\"%s\",\"auth\":\"" GTOK "\"}",
            tok, perm);
    *out = rq(d, req);
    return *out != NULL;
}

/* ---- cross-scope refused, same-scope perm change works ---- */
static int test_token_overwrite_cross_scope(void) {
    Dm d;
    if (dm_init(&d, "xs", "to_a\nto_b\n") != 0) { ASSERT_TRUE(0, "init"); return 1; }
    if (dm_spawn(&d) != 0) { ASSERT_TRUE(0, "spawn"); test_rm_rf(d.base); return 1; }
    setup_orders(&d, "to_a");
    setup_orders(&d, "to_b");
    char *r = NULL;

    add_token(&d, &r, "xs-token-1", "to_a", "rw");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "first add in to_a"); free(r);
    ASSERT_TRUE(can_insert(&d, "to_a", "xs-token-1", "k1"), "token valid in to_a (rw)");

    add_token(&d, &r, "xs-token-1", "to_b", "rwx");
    ASSERT_CONTAINS(r, "token exists in another scope; remove it first", "tenant->tenant overwrite refused"); free(r);
    add_token(&d, &r, "xs-token-1", NULL, "rwx");
    ASSERT_CONTAINS(r, "token exists in another scope; remove it first", "tenant->global overwrite refused"); free(r);

    ASSERT_TRUE(can_insert(&d, "to_a", "xs-token-1", "k2"), "old scope still effective");
    ASSERT_TRUE(!can_insert(&d, "to_b", "xs-token-1", "k3"), "token did not move to to_b");
    char p[400];
    snprintf(p, sizeof(p), "%s/to_b/tokens.conf", d.db_root);
    ASSERT_TRUE(!file_has(p, "xs-token-1"), "to_b tokens.conf untouched");
    snprintf(p, sizeof(p), "%s/tokens.conf", d.db_root);
    ASSERT_TRUE(!file_has(p, "xs-token-1"), "global tokens.conf untouched");

    /* Global token overwritten from a tenant scope is refused too. */
    add_token(&d, &r, "xs-global-1", NULL, "rw");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "global add"); free(r);
    add_token(&d, &r, "xs-global-1", "to_a", "rw");
    ASSERT_CONTAINS(r, "token exists in another scope; remove it first", "global->tenant refused"); free(r);

    /* Same-scope perm change is allowed and effective. */
    add_token(&d, &r, "xs-token-1", "to_a", "r");
    ASSERT_CONTAINS(r, "\"perm\":\"r\"", "same-scope overwrite accepted"); free(r);
    ASSERT_TRUE(!can_insert(&d, "to_a", "xs-token-1", "k4"), "perm r now rejects insert");
    snprintf(p, sizeof(p), "%s/to_a/tokens.conf", d.db_root);
    ASSERT_TRUE(file_has(p, "xs-token-1:r"), "perm persisted");
    add_token(&d, &r, "xs-token-1", "to_a", "rw");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "back to rw"); free(r);
    ASSERT_TRUE(can_insert(&d, "to_a", "xs-token-1", "k5"), "perm rw accepts insert again");

    /* Remove then re-add in another scope is the supported move. */
    r = rq(&d, "{\"mode\":\"remove-token\",\"token\":\"xs-token-1\",\"auth\":\"" GTOK "\"}");
    ASSERT_CONTAINS(r, "token_removed", "remove"); free(r);
    add_token(&d, &r, "xs-token-1", "to_b", "rw");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "re-add in to_b"); free(r);
    ASSERT_TRUE(can_insert(&d, "to_b", "xs-token-1", "k6"), "token now valid in to_b");

    dm_fini(&d);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-token-overwrite-cross-scope", test_token_overwrite_cross_scope)

/* ---- persisted first: a failed save leaves the old perm effective ---- */
static int test_token_overwrite_save_failure(void) {
    if (geteuid() == 0) return 0;   /* root ignores directory modes; cannot force the failure */
    Dm d;
    if (dm_init(&d, "sf", "to_a\n") != 0) { ASSERT_TRUE(0, "init"); return 1; }
    if (dm_spawn(&d) != 0) { ASSERT_TRUE(0, "spawn"); test_rm_rf(d.base); return 1; }
    setup_orders(&d, "to_a");
    char *r = NULL;
    add_token(&d, &r, "sf-token-1", "to_a", "r");
    ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "add r"); free(r);
    ASSERT_TRUE(!can_insert(&d, "to_a", "sf-token-1", "k1"), "r rejects insert");

    char dir[400];
    snprintf(dir, sizeof(dir), "%s/to_a", d.db_root);
    chmod(dir, 0555);                      /* tokens.conf.tmp cannot be created */
    add_token(&d, &r, "sf-token-1", "to_a", "rwx");
    ASSERT_CONTAINS(r, "token not persisted", "overwrite reports the failed save"); free(r);
    ASSERT_TRUE(!can_insert(&d, "to_a", "sf-token-1", "k2"), "old perm still effective after the failed save");
    chmod(dir, 0755);

    test_env_stop_keep(&d.env);
    ASSERT_TRUE(dm_spawn(&d) == 0, "restart");
    ASSERT_TRUE(!can_insert(&d, "to_a", "sf-token-1", "k3"), "old perm effective after restart");
    char p[400];
    snprintf(p, sizeof(p), "%s/to_a/tokens.conf", d.db_root);
    ASSERT_TRUE(file_has(p, "sf-token-1:r"), "file still holds the old perm");
    dm_fini(&d);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-token-overwrite-save-failure", test_token_overwrite_save_failure)

/* ---- concurrent auth readers during same-scope overwrites ---- */
typedef struct { Dm *d; atomic_int stop; int ok; int bad; int n; } Rd;

static void *reader_main(void *arg) {
    Rd *rd = arg;
    TestClientCfg cfg = { .port = rd->d->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) { rd->bad++; return NULL; }
    char req[512];
    int i = 0;
    while (!atomic_load_explicit(&rd->stop, memory_order_acquire)) {
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"to_a\",\"object\":\"orders\",\"key\":\"c%d_%d\","
            "\"value\":{\"s\":\"x\"},\"auth\":\"cc-token-1\"}", rd->n, i++);
        char *r = NULL;
        if (tc_request(tc, req, &r) != 0 || !r) { rd->bad++; free(r); break; }
        if (strstr(r, "\"status\":\"inserted\"") || strstr(r, "\"error\":\"auth failed\"")) rd->ok++;
        else rd->bad++;
        free(r);
    }
    tc_close(tc);
    return NULL;
}

static int test_token_overwrite_concurrent_auth(void) {
    Dm d;
    if (dm_init(&d, "cc", "to_a\n") != 0) { ASSERT_TRUE(0, "init"); return 1; }
    if (dm_spawn(&d) != 0) { ASSERT_TRUE(0, "spawn"); test_rm_rf(d.base); return 1; }
    setup_orders(&d, "to_a");
    char *r = NULL;
    add_token(&d, &r, "cc-token-1", "to_a", "r"); free(r);

    enum { NR = 3 };
    Rd rd[NR]; pthread_t th[NR];
    for (int i = 0; i < NR; i++) { memset(&rd[i], 0, sizeof(rd[i])); rd[i].d = &d; rd[i].n = i; pthread_create(&th[i], NULL, reader_main, &rd[i]); }
    for (int i = 0; i < 60; i++) {
        add_token(&d, &r, "cc-token-1", "to_a", (i & 1) ? "r" : "rwx");
        ASSERT_CONTAINS(r, "\"status\":\"token_added\"", "overwrite under load"); free(r);
    }
    for (int i = 0; i < NR; i++) atomic_store_explicit(&rd[i].stop, 1, memory_order_release);
    int ok = 0, bad = 0;
    for (int i = 0; i < NR; i++) { pthread_join(th[i], NULL); ok += rd[i].ok; bad += rd[i].bad; }
    ASSERT_TRUE(ok > 0, "readers made requests");
    ASSERT_EQ_INT(bad, 0, "every reader reply was a valid auth outcome");

    dm_fini(&d);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-token-overwrite-concurrent-auth", test_token_overwrite_concurrent_auth)

/* ---- loader: a token in two scope files keeps the LAST file's scope and perm together ---- */
static int test_token_loader_duplicate_scopes(void) {
    Dm d;
    if (dm_init(&d, "ld", "to_a\nto_b\n") != 0) { ASSERT_TRUE(0, "init"); return 1; }
    /* A root with tenant files is not "filesystem empty": start once to leave
       clean-open evidence, then seed the hand-edited files and restart. */
    if (dm_spawn(&d) != 0) { ASSERT_TRUE(0, "spawn"); test_rm_rf(d.base); return 1; }
    test_env_stop_keep(&d.env);
    char p[400];
    snprintf(p, sizeof(p), "%s/to_a/tokens.conf", d.db_root);
    FILE *f = fopen(p, "w"); if (f) { fputs("ld-dup:rwx\n", f); fclose(f); }
    snprintf(p, sizeof(p), "%s/to_b/tokens.conf", d.db_root);
    f = fopen(p, "w"); if (f) { fputs("ld-dup:r\n", f); fclose(f); }
    if (dm_spawn(&d) != 0) { ASSERT_TRUE(0, "respawn"); test_rm_rf(d.base); return 1; }
    setup_orders(&d, "to_a");
    setup_orders(&d, "to_b");

    /* dirs.conf order loads to_a then to_b: the token is to_b + r, never to_a + r
       or to_b + rwx. */
    ASSERT_TRUE(!can_insert(&d, "to_b", "ld-dup", "k1"), "to_b scope with its own perm r: write rejected");
    ASSERT_TRUE(!can_insert(&d, "to_a", "ld-dup", "k2"), "not valid in the earlier scope");
    char req[400];
    snprintf(req, sizeof(req),
        "{\"mode\":\"count\",\"dir\":\"to_b\",\"object\":\"orders\",\"auth\":\"ld-dup\"}");
    char *r = rq(&d, req);
    ASSERT_TRUE(r && !strstr(r, "auth failed"), "valid for reads in the later scope");
    free(r);
    snprintf(req, sizeof(req),
        "{\"mode\":\"count\",\"dir\":\"to_a\",\"object\":\"orders\",\"auth\":\"ld-dup\"}");
    r = rq(&d, req);
    ASSERT_CONTAINS(r, "auth failed", "not valid for reads in the earlier scope");
    free(r);

    dm_fini(&d);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-token-loader-duplicate-scopes", test_token_loader_duplicate_scopes)
