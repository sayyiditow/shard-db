/* src/test/cases/test_files_audit.c
 *
 * Audit slice 6 (files) regression case. Covers the behaviours pinned by
 * docs/plans/2026-12-09-audit-slice6-files-fixes.md:
 *   T1 strict base64 + `data` must be a JSON string (FL-2)
 *   T2 atomic if_not_exists + path-variant wire errors (FL-1, FL-4, FL-5)
 *   T3 reserved upload temp shape, long names, list-files visibility
 *      (FL-6, FL-7, FL-9)
 *   T4 startup sweep of upload temps
 *   T5 get-file cap (FL-3)
 *   T6 list-files strict offset/limit (FL-8)
 *   T7 CLI request escaping and get-file <out> atomic write (FL-11)
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

/* ---- helpers ---- */

static char *fa_req(TestEnv *env, const char *fmt, ...)
    __attribute__((format(printf, 2, 3)));
static char *fa_req(TestEnv *env, const char *fmt, ...) {
    char q[4096];
    va_list ap; va_start(ap, fmt);
    vsnprintf(q, sizeof(q), fmt, ap);
    va_end(ap);
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); r = NULL; }
    tc_close(tc);
    return r;
}

static int fa_has(const char *r, const char *n) { return r && strstr(r, n) != NULL; }

/* Send an already-built request of any length (no 4 KiB formatting buffer). */
static char *fa_req_raw(TestEnv *env, const char *q) {
    TestClientCfg cfg = { .port = env->port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    char *r = NULL;
    if (tc_request(tc, q, &r) != 0) { free(r); r = NULL; }
    tc_close(tc);
    return r;
}

/* The fixture root is <base>/db; the CLI fixtures read <base>/db.env. */
static void fa_base_of(const char *db_root, char *out, size_t out_sz) {
    const char *slash = strrchr(db_root, '/');
    if (!slash || slash == db_root) { out[0] = '\0'; return; }
    size_t n = (size_t)(slash - db_root);
    if (n + 1 > out_sz) { out[0] = '\0'; return; }
    memcpy(out, db_root, n);
    out[n] = '\0';
}

static void fa_files_dir(TestEnv *env, const char *obj, char *out, size_t n) {
    snprintf(out, n, "%s/d/%s/files", env->db_root, obj);
}

static int fa_mkobj(TestEnv *env, const char *obj) {
    char *r = fa_req(env, "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"%s\","
                          "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:8\"]}", obj);
    int ok = fa_has(r, "\"status\":\"created\"");
    free(r);
    return ok ? 0 : -1;
}

static int fa_write_at(const char *dir, const char *name, const void *buf, size_t n) {
    char path[PATH_MAX];
    if (snprintf(path, sizeof(path), "%s/%s", dir, name) >= (int)sizeof(path)) return -1;
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    size_t off = 0;
    while (off < n) {
        ssize_t w = write(fd, (const char *)buf + off, n - off);
        if (w <= 0) { close(fd); return -1; }
        off += (size_t)w;
    }
    return close(fd) == 0 ? 0 : -1;
}

/* Create a file of `size` bytes (sparse where possible) directly under files/. */
static int fa_plant(TestEnv *env, const char *obj, const char *name, long long size) {
    char dir[PATH_MAX], path[PATH_MAX];
    fa_files_dir(env, obj, dir, sizeof(dir));
    if (snprintf(path, sizeof(path), "%s/%s", dir, name) >= (int)sizeof(path)) return -1;
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -1;
    int rc = 0;
    if (size > 0 && ftruncate(fd, (off_t)size) != 0) rc = -1;
    if (close(fd) != 0) rc = -1;
    return rc;
}

static char *fa_b64(const void *buf, size_t n) {
    size_t el = b64_encoded_size(n);
    char *out = malloc(el + 1);
    if (!out) return NULL;
    b64_encode((const uint8_t *)buf, n, out);
    return out;
}

static int fa_json_int(const char *resp, const char *field) {
    if (!resp) return -1;
    JsonObj o;
    if (json_parse_object(resp, strlen(resp), &o) < 0) return -1;
    return json_obj_int(&o, field, -1);
}

static int fa_list_total(const char *resp) { return fa_json_int(resp, "total"); }

static int fa_put_b64(TestEnv *env, const char *obj, const char *name, const char *b64) {
    size_t cap = strlen(b64) + strlen(obj) + strlen(name) + 256;
    char *q = malloc(cap);
    if (!q) return -1;
    snprintf(q, cap,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"%s\","
        "\"filename\":\"%s\",\"data\":\"%s\"}", obj, name, b64);
    char *r = fa_req_raw(env, q);
    int ok = fa_has(r, "\"status\":\"stored\"");
    free(r); free(q);
    return ok ? 0 : -1;
}

/* ---- Task 1: strict base64 and data type (FL-2) ---- */

static void fa_t1_data_type(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t1"), 0, "T1 object created");

    const char *vals[] = { "null", "123", "true", "[]", "{}" };
    for (size_t i = 0; i < sizeof(vals) / sizeof(vals[0]); i++) {
        char *r = fa_req(env,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\","
            "\"filename\":\"bad\",\"data\":%s}", vals[i]);
        ASSERT_TRUE(fa_has(r, "\"error\":\"data must be a base64 string\""),
                    "non-string data answers the type error");
        free(r);
    }
    char *r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t1\"}");
    ASSERT_EQ_INT(fa_list_total(r), 0, "type errors created no file");
    free(r);

    const char *bad[] = { "aGk", "aGk==", "a G k =", "aGk=\\n" };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        r = fa_req(env,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\","
            "\"filename\":\"bad\",\"data\":\"%s\"}", bad[i]);
        ASSERT_TRUE(fa_has(r, "\"error\":\"invalid base64\""),
                    "non-canonical base64 answers invalid base64");
        free(r);
    }
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t1\"}");
    ASSERT_EQ_INT(fa_list_total(r), 0, "invalid base64 created no file");
    free(r);

    r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\","
        "\"filename\":\"two\",\"data\":\"aGk=\"}");
    ASSERT_TRUE(fa_has(r, "\"status\":\"stored\"") && fa_has(r, "\"bytes\":2"),
                "aGk= stores 2 bytes");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"two\"}");
    ASSERT_EQ_INT(fa_json_int(r, "bytes"), 2, "aGk= reads back 2 bytes");
    free(r);
    free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"two\"}"));

    r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\","
        "\"filename\":\"empty\",\"data\":\"\"}");
    ASSERT_TRUE(fa_has(r, "\"status\":\"stored\"") && fa_has(r, "\"bytes\":0"),
                "empty data stores an empty file");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"empty\"}");
    ASSERT_EQ_INT(fa_json_int(r, "bytes"), 0, "empty file reads back 0 bytes");
    ASSERT_TRUE(fa_has(r, "\"data\":\"\""), "empty file answers an empty data string");
    free(r);
    free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"empty\"}"));

    /* A payload whose base64 contains '/' and is sent JSON-escaped as \/ —
       proves unescaping runs before the strict decode. */
    r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\","
        "\"filename\":\"slash\",\"data\":\"\\/\\/\\/\\/\"}");
    ASSERT_TRUE(fa_has(r, "\"status\":\"stored\""), "escaped-slash base64 is accepted");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"slash\"}");
    ASSERT_TRUE(fa_has(r, "\"data\":\"////\"") && fa_has(r, "\"bytes\":3"),
                "escaped-slash payload decodes to three 0xFF bytes");
    free(r);
    free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"slash\"}"));

    /* 3 MB pseudo-random payload round-trips byte-exact. */
    {
        enum { N = 3 * 1024 * 1024 };
        uint8_t *raw = malloc(N);
        ASSERT_NOT_NULL(raw, "3 MB payload buffer");
        if (raw) {
            uint32_t s = 0x12345678u;
            for (int i = 0; i < N; i++) { s = s * 1664525u + 1013904223u; raw[i] = (uint8_t)(s >> 24); }
            char *b64 = fa_b64(raw, N);
            ASSERT_NOT_NULL(b64, "3 MB payload encodes");
            if (b64) {
                ASSERT_EQ_INT(fa_put_b64(env, "t1", "big", b64), 0, "3 MB payload stored");
                char *g = fa_req(env,
                    "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"big\"}");
                ASSERT_EQ_INT(fa_json_int(g, "bytes"), N, "3 MB payload reads back its byte count");
                JsonObj o; const char *v = NULL; size_t vl = 0;
                if (g && json_parse_object(g, strlen(g), &o) >= 0 &&
                    json_obj_get(&o, "data", &v, &vl) && vl >= 2) {
                    uint8_t *dec = malloc(b64_decoded_maxsize(vl - 2));
                    size_t dl = 0;
                    ASSERT_NOT_NULL(dec, "3 MB decode buffer");
                    if (dec) {
                        int drc = b64_decode(v + 1, vl - 2, dec, &dl);
                        ASSERT_EQ_INT(drc, 0, "3 MB payload decodes");
                        ASSERT_EQ_INT((long long)dl, N, "3 MB payload decoded length");
                        ASSERT_TRUE(dl == N && memcmp(dec, raw, N) == 0,
                                    "3 MB payload round-trips byte-exact");
                        free(dec);
                    }
                } else {
                    ASSERT_TRUE(0, "3 MB get-file response parses");
                }
                free(g);
                free(fa_req(env,
                    "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"big\"}"));
                free(b64);
            }
            free(raw);
        }
    }
}

/* ---- Task 2: atomic if_not_exists and the path-variant contract ---- */

/* Portable mutex+cond barrier (pthread_barrier_t is not on macOS). */
typedef struct {
    pthread_mutex_t m;
    pthread_cond_t c;
    int count, total, gen;
} FaBarrier;

static void fa_barrier_init(FaBarrier *b, int total) {
    pthread_mutex_init(&b->m, NULL);
    pthread_cond_init(&b->c, NULL);
    b->count = 0; b->total = total; b->gen = 0;
}
static void fa_barrier_destroy(FaBarrier *b) {
    pthread_mutex_destroy(&b->m);
    pthread_cond_destroy(&b->c);
}
static void fa_barrier_wait(FaBarrier *b) {
    pthread_mutex_lock(&b->m);
    int gen = b->gen;
    if (++b->count == b->total) {
        b->count = 0;
        b->gen++;
        pthread_cond_broadcast(&b->c);
    } else {
        while (gen == b->gen) pthread_cond_wait(&b->c, &b->m);
    }
    pthread_mutex_unlock(&b->m);
}

typedef struct {
    TestEnv *env;
    const char *obj;
    char name[64];
    int idx;
    FaBarrier *bar;
    char *resp;
} FaRaceArg;

#define FA_RACE_THREADS 8
#define FA_RACE_BYTES (1024 * 1024)

static void *fa_race_thread(void *p) {
    FaRaceArg *a = p;
    uint8_t *raw = malloc(FA_RACE_BYTES);
    if (!raw) return NULL;
    memset(raw, 0xA0 + a->idx, FA_RACE_BYTES);
    char *b64 = fa_b64(raw, FA_RACE_BYTES);
    free(raw);
    if (!b64) return NULL;
    size_t cap = strlen(b64) + strlen(a->obj) + strlen(a->name) + 256;
    char *q = malloc(cap);
    if (!q) { free(b64); return NULL; }
    snprintf(q, cap,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"%s\","
        "\"filename\":\"%s\",\"if_not_exists\":true,\"data\":\"%s\"}",
        a->obj, a->name, b64);
    free(b64);
    fa_barrier_wait(a->bar);
    for (int attempt = 0; attempt < 200; attempt++) {
        char *r = fa_req_raw(a->env, q);
        if (r && strstr(r, "server at capacity")) { free(r); usleep(20000); continue; }
        a->resp = r;
        break;
    }
    free(q);
    return NULL;
}

static int fa_count_entries(const char *dir) {
    DIR *d = opendir(dir);
    if (!d) return 0;
    int n = 0;
    struct dirent *e;
    while ((e = readdir(d))) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        n++;
    }
    closedir(d);
    return n;
}

static void fa_t2_race(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t2r"), 0, "T2 race object created");
    char fdir[PATH_MAX], path[PATH_MAX];
    fa_files_dir(env, "t2r", fdir, sizeof(fdir));

    for (int round = 0; round < 5; round++) {
        FaBarrier bar;
        fa_barrier_init(&bar, FA_RACE_THREADS);
        FaRaceArg args[FA_RACE_THREADS];
        pthread_t tids[FA_RACE_THREADS];
        memset(args, 0, sizeof(args));
        char name[64];
        snprintf(name, sizeof(name), "race%d", round);
        for (int i = 0; i < FA_RACE_THREADS; i++) {
            args[i].env = env;
            args[i].obj = "t2r";
            snprintf(args[i].name, sizeof(args[i].name), "%s", name);
            args[i].idx = i;
            args[i].bar = &bar;
            pthread_create(&tids[i], NULL, fa_race_thread, &args[i]);
        }
        for (int i = 0; i < FA_RACE_THREADS; i++) pthread_join(tids[i], NULL);
        fa_barrier_destroy(&bar);

        int stored = 0, exists = 0, winner = -1;
        for (int i = 0; i < FA_RACE_THREADS; i++) {
            if (fa_has(args[i].resp, "\"status\":\"stored\"")) { stored++; winner = i; }
            else if (fa_has(args[i].resp, "\"error\":\"file exists\"")) exists++;
        }
        ASSERT_EQ_INT(stored, 1, "race: exactly one if_not_exists upload reports stored");
        ASSERT_EQ_INT(exists, FA_RACE_THREADS - 1, "race: every loser reports file exists");

        if (stored == 1) {
            size_t n = 0;
            snprintf(path, sizeof(path), "%s/%s", fdir, name);
            FILE *f = fopen(path, "rb");
            ASSERT_NOT_NULL(f, "race: stored file exists");
            if (f) {
                uint8_t *buf = malloc(FA_RACE_BYTES);
                n = buf ? fread(buf, 1, FA_RACE_BYTES, f) : 0;
                fclose(f);
                ASSERT_EQ_INT((long long)n, FA_RACE_BYTES, "race: stored file has the full payload");
                int match = buf && n == FA_RACE_BYTES;
                for (size_t k = 0; match && k < FA_RACE_BYTES; k++)
                    if (buf[k] != (uint8_t)(0xA0 + winner)) match = 0;
                ASSERT_TRUE(match, "race: stored content is the winner's payload");
                free(buf);
            }
        }
        ASSERT_EQ_INT(fa_count_entries(fdir), 1, "race: no temp files left in files/");
        for (int i = 0; i < FA_RACE_THREADS; i++) free(args[i].resp);
        free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t2r\","
                         "\"filename\":\"%s\"}", name));
    }
}

/* One FIFO-source request on its own thread; a blocking open must not wedge
   the suite, so the main thread bounds the wait and then unblocks it. */
typedef struct {
    TestEnv *env;
    char *req;
    char *resp;
    int done;
    pthread_mutex_t m;
    pthread_cond_t c;
} FaFifoReq;

static void *fa_fifo_thread(void *p) {
    FaFifoReq *fr = p;
    char *r = fa_req_raw(fr->env, fr->req);
    pthread_mutex_lock(&fr->m);
    fr->resp = r;
    fr->done = 1;
    pthread_cond_broadcast(&fr->c);
    pthread_mutex_unlock(&fr->m);
    return NULL;
}

static void fa_t2_path_variant(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t2p"), 0, "T2 path object created");

    char missing[PATH_MAX];
    snprintf(missing, sizeof(missing), "/tmp/fa-missing-%d", (int)getpid());
    unlink(missing);
    char *r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\",\"path\":\"%s\"}", missing);
    ASSERT_TRUE(fa_has(r, "\"error\""), "path variant: missing source answers a JSON error");
    free(r);

    r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\",\"path\":\"%s\"}",
        env->db_root);
    ASSERT_TRUE(fa_has(r, "\"error\":\"not a regular file"),
                "path variant: directory source answers not a regular file");
    free(r);

    r = fa_req(env,
        "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\",\"path\":\"/dev/zero\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"not a regular file"),
                "path variant: /dev/zero answers not a regular file");
    free(r);

    /* FIFO with no writer: must answer promptly, not block a worker. */
    {
        char fifo[PATH_MAX];
        snprintf(fifo, sizeof(fifo), "/tmp/fa-fifo-%d", (int)getpid());
        unlink(fifo);
        ASSERT_EQ_INT(mkfifo(fifo, 0600), 0, "FIFO created");
        FaFifoReq fr;
        memset(&fr, 0, sizeof(fr));
        fr.env = env;
        pthread_mutex_init(&fr.m, NULL);
        pthread_cond_init(&fr.c, NULL);
        size_t rl = strlen(fifo) + 160;
        fr.req = malloc(rl);
        snprintf(fr.req, rl,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\",\"path\":\"%s\"}", fifo);
        pthread_t tid;
        pthread_create(&tid, NULL, fa_fifo_thread, &fr);
        struct timespec deadline;
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += 5;
        pthread_mutex_lock(&fr.m);
        while (!fr.done) {
            if (pthread_cond_timedwait(&fr.c, &fr.m, &deadline) == ETIMEDOUT) break;
        }
        int blocked = !fr.done;
        pthread_mutex_unlock(&fr.m);
        if (blocked) {
            /* Unblock the base implementation's blocking open(2). */
            int wfd = open(fifo, O_WRONLY | O_NONBLOCK);
            if (wfd >= 0) close(wfd);
            pthread_join(tid, NULL);
        } else {
            pthread_join(tid, NULL);
        }
        ASSERT_TRUE(!blocked, "path variant: a FIFO source does not block the worker");
        ASSERT_TRUE(fa_has(fr.resp, "\"error\""), "path variant: FIFO source answers a JSON error");
        free(fr.resp); free(fr.req);
        pthread_mutex_destroy(&fr.m);
        pthread_cond_destroy(&fr.c);
        unlink(fifo);
    }

    /* A source whose basename carries a quote/backslash: the request stays
       valid JSON (the escape is inside the string) and the server refuses
       the basename. */
    {
        char dir[PATH_MAX], src[PATH_MAX];
        snprintf(dir, sizeof(dir), "/tmp/fa-quote-%d", (int)getpid());
        mkdir(dir, 0700);
        snprintf(src, sizeof(src), "%s/bad\\\"q", dir);
        ASSERT_EQ_INT(fa_write_at(dir, "bad\\\"q", "xx", 2), 0, "quote-named source created");
        r = fa_req(env,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\",\"path\":\"%s\"}", src);
        ASSERT_TRUE(fa_has(r, "\"error\":\"invalid filename\""),
                    "path variant: quote in the basename answers invalid filename");
        free(r);
        unlink(src);
        rmdir(dir);
    }

    /* path + if_not_exists is refused and never touches the destination. */
    {
        char dir[PATH_MAX], src[PATH_MAX];
        snprintf(dir, sizeof(dir), "/tmp/fa-guard-%d", (int)getpid());
        mkdir(dir, 0700);
        snprintf(src, sizeof(src), "%s/guard", dir);
        ASSERT_EQ_INT(fa_write_at(dir, "guard", "BBBB", 4), 0, "guard source created");
        r = fa_req(env,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\","
            "\"filename\":\"guard\",\"data\":\"AAAA\"}");
        ASSERT_TRUE(fa_has(r, "\"status\":\"stored\""), "guard destination seeded");
        free(r);
        r = fa_req(env,
            "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t2p\","
            "\"path\":\"%s\",\"if_not_exists\":true}", src);
        ASSERT_TRUE(fa_has(r, "\"error\":\"if_not_exists is not supported with path\""),
                    "path + if_not_exists answers the refusal");
        free(r);
        r = fa_req(env,
            "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t2p\",\"filename\":\"guard\"}");
        ASSERT_TRUE(fa_has(r, "\"data\":\"AAAA\""),
                    "path + if_not_exists left the destination untouched");
        free(r);
        unlink(src);
        rmdir(dir);
    }
}

/* ---- Task 3: reserved temp shape, long names, list-files visibility ---- */

extern int test_list_files_include(int dirfd, const char *name, int d_type);

static void fa_t3_names(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t3"), 0, "T3 object created");

    char name255[256], name240[256];
    memset(name255, 'a', 255); name255[255] = '\0';
    memset(name240, 'b', 240); name240[240] = '\0';
    ASSERT_EQ_INT(fa_put_b64(env, "t3", name255, "aGVsbG8="), 0, "255-byte name stores");
    ASSERT_EQ_INT(fa_put_b64(env, "t3", name240, "d29ybGQ="), 0, "240-byte name stores");
    char *r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t3\",\"filename\":\"%s\"}", name255);
    ASSERT_TRUE(fa_has(r, "\"data\":\"aGVsbG8=\""), "255-byte name fetches");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t3\",\"filename\":\"%s\"}", name240);
    ASSERT_TRUE(fa_has(r, "\"data\":\"d29ybGQ=\""), "240-byte name fetches");
    free(r);
    free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t3\",\"filename\":\"%s\"}", name255));
    free(fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t3\",\"filename\":\"%s\"}", name240));

    /* The reserved shape is unaddressable on every file mode. */
    r = fa_req(env, "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.1.2\",\"data\":\"AAAA\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"invalid filename\""), "reserved temp shape is invalid on put");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.1.2\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"invalid filename\""), "reserved temp shape is invalid on get");
    free(r);
    r = fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.1.2\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"invalid filename\""), "reserved temp shape is invalid on delete");
    free(r);

    /* Any other .upload-tmp.* name is an ordinary user file. */
    ASSERT_EQ_INT(fa_put_b64(env, "t3", ".upload-tmp.report", "cmVwb3J0"), 0,
                  ".upload-tmp.report stores as a user file");
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t3\"}");
    ASSERT_TRUE(fa_has(r, ".upload-tmp.report"), ".upload-tmp.report is listed");
    free(r);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.report\"}");
    ASSERT_TRUE(fa_has(r, "\"data\":\"cmVwb3J0\""), ".upload-tmp.report fetches");
    free(r);

    /* A planted reserved-shape temp is never listed. */
    char fdir[PATH_MAX];
    fa_files_dir(env, "t3", fdir, sizeof(fdir));
    ASSERT_EQ_INT(fa_write_at(fdir, ".upload-tmp.1.2", "x", 1), 0, "reserved temp planted");
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t3\"}");
    ASSERT_TRUE(!fa_has(r, ".upload-tmp.1.2"), "planted reserved temp is not listed");
    ASSERT_EQ_INT(fa_list_total(r), 1, "planted reserved temp is not counted");
    free(r);

    /* Dot-led user files are listed (D5). */
    ASSERT_EQ_INT(fa_put_b64(env, "t3", ".hidden", "aGlkZGVu"), 0, ".hidden stores");
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t3\"}");
    ASSERT_TRUE(fa_has(r, ".hidden"), ".hidden is listed by default");
    free(r);

    /* Unit check of the skip logic: '.', '..', a subdirectory under
       DT_UNKNOWN, a symlink, and the reserved shape are all skipped; a
       regular file under DT_UNKNOWN is listed. */
    {
        char d[PATH_MAX], sub[PATH_MAX], linkpath[PATH_MAX], reg[PATH_MAX];
        snprintf(d, sizeof(d), "/tmp/fa-lfd-%d", (int)getpid());
        mkdir(d, 0700);
        ASSERT_EQ_INT(fa_write_at(d, "reg", "x", 1), 0, "lfd regular file");
        snprintf(sub, sizeof(sub), "%s/sub", d);
        mkdir(sub, 0700);
        snprintf(linkpath, sizeof(linkpath), "%s/link", d);
        symlink("reg", linkpath);
        int dfd = open(d, O_RDONLY | O_DIRECTORY);
        ASSERT_TRUE(dfd >= 0, "lfd dirfd open");
        if (dfd >= 0) {
            ASSERT_EQ_INT(test_list_files_include(dfd, ".", DT_UNKNOWN), 0, "lfd skips .");
            ASSERT_EQ_INT(test_list_files_include(dfd, "..", DT_UNKNOWN), 0, "lfd skips ..");
            ASSERT_EQ_INT(test_list_files_include(dfd, "sub", DT_UNKNOWN), 0,
                          "lfd skips a subdirectory under DT_UNKNOWN");
            ASSERT_EQ_INT(test_list_files_include(dfd, "reg", DT_UNKNOWN), 1,
                          "lfd lists a regular file under DT_UNKNOWN");
            ASSERT_EQ_INT(test_list_files_include(dfd, "link", DT_UNKNOWN), 0,
                          "lfd skips a symlink under DT_UNKNOWN");
            ASSERT_EQ_INT(test_list_files_include(dfd, "reg", DT_REG), 1,
                          "lfd lists a regular file under DT_REG");
            ASSERT_EQ_INT(test_list_files_include(dfd, "sub", DT_DIR), 0,
                          "lfd skips a directory under DT_DIR");
            ASSERT_EQ_INT(test_list_files_include(dfd, ".upload-tmp.1.2", DT_REG), 0,
                          "lfd skips the reserved temp shape");
            close(dfd);
        }
        unlink(linkpath);
        rmdir(sub);
        snprintf(reg, sizeof(reg), "%s/reg", d);
        unlink(reg);
        rmdir(d);
    }

    /* A user file with the reserved prefix survives a restart. */
    int port = env->port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env->db_root);
    test_env_stop_keep(env);
    ASSERT_EQ_INT(test_env_start_at(env, root, port), 0, "T3 restart");
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.report\"}");
    ASSERT_TRUE(fa_has(r, "\"data\":\"cmVwb3J0\""),
                ".upload-tmp.report survives a restart");
    free(r);
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t3\"}");
    ASSERT_TRUE(fa_has(r, ".upload-tmp.report") && fa_has(r, ".hidden"),
                "user files (including .hidden) survive a restart and are listed");
    free(r);
    r = fa_req(env, "{\"mode\":\"delete-file\",\"dir\":\"d\",\"object\":\"t3\","
                    "\"filename\":\".upload-tmp.report\"}");
    ASSERT_TRUE(fa_has(r, "\"status\":\"deleted\""), ".upload-tmp.report deletes normally");
    free(r);
}

/* ---- Task 4: startup sweep of upload temps ---- */

static void fa_t4_sweep(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t4"), 0, "T4 object created");
    char fdir[PATH_MAX];
    fa_files_dir(env, "t4", fdir, sizeof(fdir));
    ASSERT_EQ_INT(fa_write_at(fdir, ".upload-tmp.9.9", "torn", 4), 0,
                  "T4 upload temp planted");
    ASSERT_EQ_INT(fa_write_at(fdir, "keep.tmp.9.9", "keep", 4), 0,
                  "T4 legacy-shaped user file planted");

    int port = env->port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env->db_root);
    test_env_stop_keep(env);
    ASSERT_EQ_INT(test_env_start_at(env, root, port), 0, "T4 restart");

    char p[PATH_MAX];
    snprintf(p, sizeof(p), "%s/.upload-tmp.9.9", fdir);
    ASSERT_TRUE(access(p, F_OK) != 0, "startup sweep removed the upload temp");
    snprintf(p, sizeof(p), "%s/keep.tmp.9.9", fdir);
    ASSERT_TRUE(access(p, F_OK) == 0, "startup sweep kept the legacy-shaped user file");
    char *r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t4\"}");
    ASSERT_TRUE(fa_has(r, "keep.tmp.9.9") && !fa_has(r, ".upload-tmp.9.9"),
                "sweep leaves the user file listed and the temp hidden");
    free(r);
}

/* ---- Task 5: get-file cap (FL-3) ---- */

static int fa_append_db_env(const char *db_root, const char *line) {
    char base[256], path[300];
    fa_base_of(db_root, base, sizeof(base));
    snprintf(path, sizeof(path), "%s/db.env", base);
    FILE *f = fopen(path, "a");
    if (!f) return -1;
    fprintf(f, "%s\n", line);
    return fclose(f) == 0 ? 0 : -1;
}

static void fa_t5_cap(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t5"), 0, "T5 object created");
    char fdir[PATH_MAX];
    fa_files_dir(env, "t5", fdir, sizeof(fdir));

    int port = env->port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env->db_root);
    test_env_stop_keep(env);
    ASSERT_EQ_INT(fa_append_db_env(root, "export MAX_REQUEST_SIZE=1048576"), 0,
                  "T5 db.env lowered to a 1 MiB request cap");
    ASSERT_EQ_INT(test_env_start_at(env, root, port), 0, "T5 restart with the lowered cap");

    ASSERT_EQ_INT(fa_plant(env, "t5", "big4", 4 * 1024 * 1024), 0, "T5 4 MiB sparse file planted");
    char *r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t5\",\"filename\":\"big4\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"file too large for get-file (") &&
                fa_has(r, "use get-file-path"),
                "T5 over-cap get-file answers the cap error");
    free(r);

    ASSERT_EQ_INT(fa_put_b64(env, "t5", "small", "aGk="), 0,
                  "T5 daemon still serves a small put-file after the refusal");
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t5\",\"filename\":\"small\"}");
    ASSERT_TRUE(fa_has(r, "\"data\":\"aGk=\""), "T5 daemon still serves a small get-file");
    free(r);

    /* Boundary: base64(786432) == 1048576 (allowed), base64(786433) ==
       1048580 (refused). Files are planted directly: a put-file of this
       size would exceed the 1 MiB request line. */
    ASSERT_EQ_INT(fa_plant(env, "t5", "edge_ok", 786432), 0, "T5 boundary-ok file planted");
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t5\",\"filename\":\"edge_ok\"}");
    ASSERT_EQ_INT(fa_json_int(r, "bytes"), 786432, "T5 exactly-at-cap file is served");
    free(r);
    ASSERT_EQ_INT(fa_plant(env, "t5", "edge_bad", 786433), 0, "T5 boundary-bad file planted");
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t5\",\"filename\":\"edge_bad\"}");
    ASSERT_TRUE(fa_has(r, "file too large for get-file (786433 file bytes, max 1048576 base64 bytes)"),
                "T5 one-byte-over file is refused with the exact numbers");
    free(r);

    /* A directory inside files/ is not a regular file. */
    char adir[PATH_MAX];
    snprintf(adir, sizeof(adir), "%s/adir", fdir);
    mkdir(adir, 0700);
    r = fa_req(env, "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"t5\",\"filename\":\"adir\"}");
    ASSERT_TRUE(fa_has(r, "\"error\":\"not a regular file\""),
                "T5 directory named in files/ answers not a regular file");
    free(r);
    rmdir(adir);
}

/* D3 holds on the embedded transport too: shard_db_query has no request-size
   limit, so the cap lives in cmd_get_file_b64 itself. */
static void fa_t5_embedded(void) {
    ShardDb *db = test_get_process_db();
    ASSERT_NOT_NULL(db, "T5 embedded process db");
    if (!db) return;
    const char *root = test_get_process_db_root();
    ASSERT_NOT_NULL(root, "T5 embedded root");
    if (!root) return;

    char *r = NULL;
    tu_pdb_request(db, "{\"mode\":\"add-dir\",\"dir\":\"d\"}", &r);
    shard_db_free_result(r);
    r = NULL;
    tu_pdb_request(db,
        "{\"mode\":\"create-object\",\"dir\":\"d\",\"object\":\"files_audit_embed\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"v:varchar:8\"]}", &r);
    ASSERT_TRUE(r && strstr(r, "\"status\":\"created\""), "T5 embedded object created");
    shard_db_free_result(r);

    char fdir[PATH_MAX], path[PATH_MAX];
    snprintf(fdir, sizeof(fdir), "%s/d/files_audit_embed/files", root);
    mkdir(fdir, 0755);
    snprintf(path, sizeof(path), "%s/huge", fdir);
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    ASSERT_TRUE(fd >= 0, "T5 embedded huge file planted");
    if (fd >= 0) {
        ASSERT_EQ_INT(ftruncate(fd, (off_t)64 * 1024 * 1024), 0, "T5 embedded file is 64 MiB");
        close(fd);
    }
    r = NULL;
    tu_pdb_request(db,
        "{\"mode\":\"get-file\",\"dir\":\"d\",\"object\":\"files_audit_embed\","
        "\"filename\":\"huge\"}", &r);
    ASSERT_TRUE(r && strstr(r, "file too large for get-file ("),
                "T5 embedded over-cap get-file answers the cap error");
    shard_db_free_result(r);
    ASSERT_EQ_INT(tu_pdb_drop_object(db, "d", "files_audit_embed"), 0,
                  "T5 embedded object dropped");
    r = NULL;
    tu_pdb_request(db, "{\"mode\":\"remove-dir\",\"dir\":\"d\"}", &r);   /* leave the shared db as found */
    shard_db_free_result(r);
}

/* ---- Task 6: list-files strict offset/limit (FL-8) ---- */

static void fa_t6_params(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t6"), 0, "T6 object created");
    for (int i = 0; i < 5; i++) {
        char name[16];
        snprintf(name, sizeof(name), "f%d", i);
        ASSERT_EQ_INT(fa_put_b64(env, "t6", name, "AAAA"), 0, "T6 file stored");
    }

    const char *bad[] = { "-1", "\"abc\"", "1.5", "99999999999", "3000000000", "null" };
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        char *r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t6\","
                              "\"offset\":%s}", bad[i]);
        ASSERT_TRUE(fa_has(r, "\"error\":\"invalid offset\""),
                    "invalid offset answers invalid offset");
        free(r);
        r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t6\","
                        "\"limit\":%s}", bad[i]);
        ASSERT_TRUE(fa_has(r, "\"error\":\"invalid limit\""),
                    "invalid limit answers invalid limit");
        free(r);
    }

    char *r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t6\","
                          "\"offset\":\"2\",\"limit\":\"2\"}");
    ASSERT_TRUE(fa_has(r, "\"files\":[\"f2\",\"f3\"]"), "digit-only strings are accepted");
    free(r);
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t6\","
                    "\"offset\":2,\"limit\":2}");
    ASSERT_TRUE(fa_has(r, "\"files\":[\"f2\",\"f3\"]"), "JSON integers are accepted");
    free(r);
    r = fa_req(env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t6\","
                    "\"offset\":99,\"limit\":10}");
    ASSERT_TRUE(fa_has(r, "\"files\":[]") && fa_json_int(r, "total") == 5,
                "offset beyond total returns an empty page with the true total");
    free(r);
}

/* ---- Task 7: CLI request escaping and get-file <out> (FL-11) ---- */

static void fa_t7_cli(TestEnv *env) {
    ASSERT_EQ_INT(fa_mkobj(env, "t7"), 0, "T7 object created");

    char sdb[PATH_MAX];
    sdb[0] = '\0';
    const char *rel = "./build/bin/shard-db";
    if (access(rel, X_OK) != 0) rel = "./shard-db";
    ASSERT_TRUE(realpath(rel, sdb) != NULL, "T7 CLI binary resolved");
    if (!sdb[0]) return;
    char base[256];
    fa_base_of(env->db_root, base, sizeof(base));

    /* A local basename ending in a backslash: on base the unescaped request
       is malformed JSON (the backslash escapes the closing quote); after the
       fix it is valid JSON and the daemon refuses the name. */
    char dir[PATH_MAX], src[PATH_MAX];
    snprintf(dir, sizeof(dir), "/tmp/fa-cli-%d", (int)getpid());
    mkdir(dir, 0700);
    snprintf(src, sizeof(src), "%s/badq\\", dir);
    ASSERT_EQ_INT(fa_write_at(dir, "badq\\", "cli", 3), 0, "T7 backslash-named local file");
    char *out = tu_capture_cmd("cd %s && %s put-file d t7 '%s' 2>&1", base, sdb, src);
    ASSERT_TRUE(out && strstr(out, "\"error\":\"invalid filename\"") != NULL,
                "T7 CLI put-file escapes the name (invalid filename, not a parse error)");
    ASSERT_TRUE(out && strstr(out, "invalid json") == NULL &&
                strstr(out, "Missing mode") == NULL &&
                strstr(out, "Unknown mode") == NULL,
                "T7 CLI put-file request stays valid JSON");
    free(out);

    out = tu_capture_cmd("cd %s && %s list-files d t7 'badq\\' 2>&1", base, sdb);
    ASSERT_TRUE(out && strstr(out, "\"files\":[") != NULL,
                "T7 CLI list-files escapes the pattern (valid list, not a parse error)");
    ASSERT_TRUE(out && strstr(out, "\"error\"") == NULL,
                "T7 CLI list-files request stays valid JSON");
    free(out);

    /* get-file <out> onto an existing regular file: exact bytes, atomic
       replacement, no temp left behind. */
    ASSERT_EQ_INT(fa_put_b64(env, "t7", "cli_out", "aGVsbG8tY2xp"), 0,
                  "T7 CLI get-file source stored");
    char dest[PATH_MAX];
    snprintf(dest, sizeof(dest), "%s/existing.out", dir);
    ASSERT_EQ_INT(fa_write_at(dir, "existing.out", "OLD-CONTENT", 11), 0,
                  "T7 existing destination seeded");
    out = tu_capture_cmd("cd %s && %s get-file d t7 cli_out '%s' 2>&1", base, sdb, dest);
    ASSERT_TRUE(out && strstr(out, "\"status\":\"ok\"") != NULL, "T7 CLI get-file succeeds");
    free(out);
    {
        FILE *f = fopen(dest, "rb");
        ASSERT_NOT_NULL(f, "T7 destination exists after get-file");
        if (f) {
            char buf[64] = {0};
            size_t n = fread(buf, 1, sizeof(buf) - 1, f);
            fclose(f);
            ASSERT_EQ_INT((long long)n, 9, "T7 destination holds the exact byte count");
            ASSERT_TRUE(n == 9 && memcmp(buf, "hello-cli", 9) == 0,
                        "T7 destination holds the exact bytes");
        }
    }
    {
        DIR *d = opendir(dir);
        int tmp_left = 0;
        if (d) {
            struct dirent *e;
            while ((e = readdir(d))) {
                if (!strncmp(e->d_name, "existing.out.tmp.", 17)) tmp_left = 1;
            }
            closedir(d);
        }
        ASSERT_TRUE(!tmp_left, "T7 no <out>.tmp.* left behind");
    }
    /* The replacement is a rename: a single-link regular destination gets a
       NEW inode, mode preserved. (In-place truncation, the old behaviour,
       keeps the inode: this is what makes the check red on base.) */
    {
        char d2[PATH_MAX];
        snprintf(d2, sizeof(d2), "%s/mode.out", dir);
        ASSERT_EQ_INT(fa_write_at(dir, "mode.out", "OLD", 3), 0, "T7 mode destination seeded");
        ASSERT_EQ_INT(chmod(d2, 0600), 0, "T7 mode destination chmod 0600");
        struct stat before, after;
        ASSERT_EQ_INT(stat(d2, &before), 0, "T7 stat before");
        out = tu_capture_cmd("cd %s && %s get-file d t7 cli_out '%s' 2>&1", base, sdb, d2);
        free(out);
        ASSERT_EQ_INT(stat(d2, &after), 0, "T7 stat after");
        ASSERT_TRUE(after.st_ino != before.st_ino, "T7 single-link destination replaced via rename (new inode)");
        ASSERT_EQ_INT((long long)(after.st_mode & 07777), 0600, "T7 replaced destination keeps mode 0600");
        unlink(d2);
    }
    /* A hard-linked destination is written through: both links see the bytes. */
    {
        char d3[PATH_MAX], d3b[PATH_MAX];
        snprintf(d3, sizeof(d3), "%s/hl.out", dir);
        snprintf(d3b, sizeof(d3b), "%s/hl.other", dir);
        ASSERT_EQ_INT(fa_write_at(dir, "hl.out", "OLD", 3), 0, "T7 hard-link destination seeded");
        ASSERT_EQ_INT(link(d3, d3b), 0, "T7 second hard link created");
        out = tu_capture_cmd("cd %s && %s get-file d t7 cli_out '%s' 2>&1", base, sdb, d3);
        free(out);
        char buf[32] = {0};
        FILE *f = fopen(d3b, "rb");
        size_t n = f ? fread(buf, 1, sizeof(buf) - 1, f) : 0;
        if (f) fclose(f);
        ASSERT_TRUE(n == 9 && memcmp(buf, "hello-cli", 9) == 0, "T7 other hard link sees the new bytes");
        unlink(d3); unlink(d3b);
    }
    /* A symlink destination is written through to its target and stays a symlink. */
    {
        char tgt[PATH_MAX], lnk[PATH_MAX];
        snprintf(tgt, sizeof(tgt), "%s/sl.target", dir);
        snprintf(lnk, sizeof(lnk), "%s/sl.link", dir);
        ASSERT_EQ_INT(fa_write_at(dir, "sl.target", "OLD", 3), 0, "T7 symlink target seeded");
        ASSERT_EQ_INT(symlink(tgt, lnk), 0, "T7 symlink created");
        out = tu_capture_cmd("cd %s && %s get-file d t7 cli_out '%s' 2>&1", base, sdb, lnk);
        free(out);
        struct stat lst;
        ASSERT_TRUE(lstat(lnk, &lst) == 0 && S_ISLNK(lst.st_mode), "T7 symlink destination is still a symlink");
        char buf[32] = {0};
        FILE *f = fopen(tgt, "rb");
        size_t n = f ? fread(buf, 1, sizeof(buf) - 1, f) : 0;
        if (f) fclose(f);
        ASSERT_TRUE(n == 9 && memcmp(buf, "hello-cli", 9) == 0, "T7 symlink target holds the new bytes");
        unlink(lnk); unlink(tgt);
    }
    unlink(dest);
    unlink(src);
    rmdir(dir);
}

static int test_files_audit_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    free(fa_req(&env, "{\"mode\":\"add-dir\",\"dir\":\"d\"}"));

    fa_t1_data_type(&env);
    {
        char *r = fa_req(&env, "{\"mode\":\"put-file\",\"dir\":\"d\",\"object\":\"t1\",\"filename\":\"both\",\"data\":\"aGk=\",\"path\":\"/etc/hostname\"}");
        ASSERT_TRUE(r && strstr(r, "data and path are mutually exclusive"), "T1 data plus path is refused");
        free(r);
    }
    {
        /* undecodable escape / embedded NUL in pattern or prefix: an error, not "no filter" */
        char *r = fa_req(&env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t1\",\"pattern\":\"a\\q\"}");
        ASSERT_TRUE(r && strstr(r, "\"error\":\"invalid pattern\""), "T1 bad escape in pattern is refused");
        free(r);
        r = fa_req(&env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t1\",\"prefix\":\"a\\u0000b\"}");
        ASSERT_TRUE(r && strstr(r, "\"error\":\"invalid pattern\""), "T1 NUL in prefix is refused");
        free(r);
        r = fa_req(&env, "{\"mode\":\"list-files\",\"dir\":\"d\",\"object\":\"t1\",\"pattern\":null}");
        ASSERT_TRUE(r && strstr(r, "\"files\":["), "T1 null pattern still lists");
        free(r);
    }
    fa_t2_race(&env);
    fa_t2_path_variant(&env);
    fa_t3_names(&env);
    fa_t4_sweep(&env);
    fa_t5_embedded();
    fa_t6_params(&env);
    fa_t7_cli(&env);
    fa_t5_cap(&env);   /* last: it restarts the daemon with a lowered MAX_REQUEST_SIZE */

    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-files-audit", test_files_audit_run)
