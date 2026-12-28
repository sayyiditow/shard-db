/* Sequence durability (Task 5 of docs/plans/2026-09-04-bulk-commit-
   throughput-and-durability.md): allocations persist via temp+fdatasync+
   rename+dir-fsync and FAIL CLOSED (-1) when the state write fails — on
   base the fopen("w") failure was swallowed and the value returned anyway
   (behavioral red: "state write failure returns -1"). seq_state_reset does
   not exist on base (link-red) and gives reset the same flock the
   allocation paths hold. */
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "fixtures.h"
#include "test_client.h"

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static void expect(int cond, const char *what) {
    ASSERT_TRUE(cond, what);
}

static int test_sequence_durability_run(void) {
    char base[] = "/tmp/shard-db-seq-dur-XXXXXX";
    if (!mkdtemp(base)) return 1;

    /* 1. Normal allocation persists and increments. */
    long long v1 = seq_next_val(base, "obj", "s1");
    expect(v1 == 1, "first allocation returns 1");
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/obj/metadata/sequences/s1", base);
    FILE *f = fopen(path, "r");
    expect(f != NULL, "state file exists");
    if (f) {
        long long stored = -1;
        expect(fscanf(f, "%lld", &stored) == 1 && stored == 100,
               "state file holds the reserved block");
        fclose(f);
    }

    /* 2. Write failure must fail closed (RED on base: returns the value). */
    long long v2 = seq_next_val(base, "obj", "s2dir");
    expect(v2 == 1, "fresh sequence starts at 1");
    char dpath[PATH_MAX];
    snprintf(dpath, sizeof(dpath), "%s/obj/metadata/sequences/s2dir", base);
    remove(dpath);                       /* drop the state file */
    if (mkdir(dpath, 0755) != 0) return 1;   /* state path is now a dir */
    errno = 0;
    long long v3 = seq_next_val(base, "obj", "s2dir");
    expect(v3 == -1, "state write failure returns -1 (RED on base)");

    /* 3. Durable reset helper (link-red on base: symbol does not exist). */
    expect(seq_state_reset(base, "obj", "s1") == 0, "reset succeeds");
    f = fopen(path, "r");
    expect(f != NULL, "state file exists after reset");
    if (f) {
        long long stored = -1;
        expect(fscanf(f, "%lld", &stored) == 1 && stored == 0,
               "reset wrote 0 durably");
        fclose(f);
    }
    expect(seq_next_val(base, "obj", "s1") == 1, "post-reset allocation is 1");
    /* Reset against a wedged state path must error, not silently succeed. */
    expect(seq_state_reset(base, "obj", "s2dir") == -1,
           "reset on unwritable state fails (RED via seq_state_reset)");

    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", base);
    system(cmd);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-sequence-durability", test_sequence_durability_run)

/* Publish `body` over `path` by rename, as truncate and restore do. */
static int replace_file(const char *path, const char *body) {
    char tmp[PATH_MAX];
    snprintf(tmp, sizeof(tmp), "%s.XXXXXX", path);
    int fd = mkstemp(tmp);
    if (fd < 0) return -1;
    size_t n = strlen(body);
    int ok = write(fd, body, n) == (ssize_t)n;
    ok = close(fd) == 0 && ok;
    return ok ? rename(tmp, path) : -1;
}

static void drop_counter(const char *path, const char *lock) {
    unlink(path);
    unlink(lock);
}

static long long stored_value(const char *base, const char *name) {
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/obj/metadata/sequences/%s", base, name);
    FILE *f = fopen(path, "r");
    long long v = -1;
    if (f) {
        if (fscanf(f, "%lld", &v) != 1) v = -1;
        fclose(f);
    }
    return v;
}

typedef struct { const char *base; long long got[1000]; } Taker;
static void *take_many(void *arg) {
    Taker *t = arg;
    for (int i = 0; i < 1000; i++) t->got[i] = seq_next_val(t->base, "obj", "mt");
    return NULL;
}
static int ll_cmp(const void *a, const void *b) {
    long long x = *(const long long *)a, y = *(const long long *)b;
    return x < y ? -1 : x > y;
}

static int test_sequence_blocks_run(void) {
    char base[] = "/tmp/shard-db-seq-blk-XXXXXX";
    if (!mkdtemp(base)) return 1;
    long long start = 0, cur = 0;

    long w0 = seq_test_write_count();
    int consecutive = 1;
    for (int i = 1; i <= 100; i++)
        consecutive &= seq_next_val(base, "obj", "a") == i;
    expect(consecutive, "100 values are consecutive");
    ASSERT_EQ_INT((int)(seq_test_write_count() - w0), 1, "100 values cost one durable write");

    expect(seq_next_val(base, "obj", "a") == 101, "next block continues");
    expect(seq_apply(base, "obj", "a", 500, &start) == 601 && start == 102,
           "batch larger than the block stays contiguous");
    expect(seq_next_val(base, "obj", "a") == 602, "and so does the value after it");
    expect(seq_current(base, "obj", "a", &cur) == 0 && cur == 602, "current is last issued");

    /* a block that cannot be written issues nothing (root ignores modes) */
    if (geteuid() != 0) {
        for (int i = 1; i <= 100; i++) (void)seq_next_val(base, "obj", "w");
        char sdir[PATH_MAX];
        snprintf(sdir, sizeof(sdir), "%s/obj/metadata/sequences", base);
        expect(chmod(sdir, 0500) == 0, "make the sequence directory read-only");
        errno = 0;
        expect(seq_next_val(base, "obj", "w") == -1 && errno != 0, "failed write issues nothing");
        expect(chmod(sdir, 0700) == 0, "writable again");
        expect(seq_next_val(base, "obj", "w") == 101, "and nothing was consumed");
    }

    seq_release(NULL);
    expect(stored_value(base, "a") == 602, "release writes the last issued value");
    expect(seq_next_val(base, "obj", "a") == 603, "no gap after release");

    expect(seq_state_set(base, "obj", "a", 5000) == 0, "set");
    expect(seq_next_val(base, "obj", "a") == 5001, "set takes effect at once");
    expect(seq_state_set(base, "obj", "a", 10) == 0, "set backwards");
    expect(seq_next_val(base, "obj", "a") == 11, "backwards set takes effect at once");

    /* truncate, drop and restore replace or remove the file behind the block */
    char path[PATH_MAX], lock[PATH_MAX];
    snprintf(path, sizeof(path), "%s/obj/metadata/sequences/a", base);
    snprintf(lock, sizeof(lock), "%s.lock", path);
    expect(replace_file(path, "7000\n") == 0, "replace the counter file");
    expect(seq_next_val(base, "obj", "a") == 7001, "replaced file drops the block");

    drop_counter(path, lock);
    seq_release(NULL);
    expect(access(path, F_OK) != 0 && access(lock, F_OK) != 0,
           "release recreates nothing after a drop");
    expect(seq_next_val(base, "obj", "a") == 1, "recreated sequence starts at 1");

    static Taker takers[8];
    pthread_t th[8];
    static long long all[8000];
    for (int i = 0; i < 8; i++) {
        takers[i].base = base;
        pthread_create(&th[i], NULL, take_many, &takers[i]);
    }
    for (int i = 0; i < 50; i++) {
        seq_current(base, "obj", "mt", &cur);
        seq_release(NULL);
    }
    for (int i = 0; i < 8; i++) {
        pthread_join(th[i], NULL);
        memcpy(all + i * 1000, takers[i].got, sizeof(takers[i].got));
    }
    qsort(all, 8000, sizeof(all[0]), ll_cmp);
    int unique = all[0] > 0;
    for (int i = 1; i < 8000; i++) unique &= all[i] != all[i - 1];
    expect(unique, "8 threads get no duplicates while blocks are released");

    expect(seq_state_set(base, "obj", "m", LLONG_MAX - 4) == 0, "near the maximum");
    expect(seq_next_val(base, "obj", "m") == LLONG_MAX - 3, "max - 3");
    expect(seq_next_val(base, "obj", "m") == LLONG_MAX - 2, "max - 2");
    expect(seq_next_val(base, "obj", "m") == LLONG_MAX - 1, "max - 1");
    errno = 0;
    expect(seq_next_val(base, "obj", "m") == -1 && errno == EOVERFLOW, "exhausted");

    seq_release(NULL);
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", base);
    system(cmd);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-sequence-blocks", test_sequence_blocks_run)

#define SEQ_REQ(tc, out, j) do { free(out); out = NULL; tc_request(tc, j, &out); } while (0)
#define SEQ_NEXT "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"s\",\"name\":\"n\",\"action\":\"next\"}"

#define SEQ_DROP "{\"mode\":\"drop-object\",\"dir\":\"default\",\"object\":\"s\"}"
#define SEQ_CREATE "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"s\",\"splits\":8," \
                   "\"max_key\":8,\"fields\":[\"a:int\"]}"

typedef struct { int port; _Atomic int stop; } SeqRace;
static void *seq_race_worker(void *arg) {
    SeqRace *race = arg;
    TestClientCfg cfg = { .port = race->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    static const char *reqs[] = {
        SEQ_NEXT,
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"s\",\"name\":\"n\",\"action\":\"current\"}",
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"s\",\"name\":\"n\",\"action\":\"set\",\"value\":500}",
    };
    for (int i = 0; !atomic_load(&race->stop); i++) {
        char *r = NULL;
        tc_request(tc, reqs[i % 3], &r);
        free(r);
    }
    tc_close(tc);
    return NULL;
}

/* Across processes: a clean stop leaves no gap, a kill skips at most 99. */
static int test_sequence_restart_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof(root), "%s", env.db_root);
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *r = NULL;
    SEQ_REQ(tc, r, "{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    SEQ_REQ(tc, r, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"s\",\"splits\":8,"
                   "\"max_key\":8,\"fields\":[\"a:int\"]}");
    for (int i = 0; i < 3; i++) SEQ_REQ(tc, r, SEQ_NEXT);
    ASSERT_CONTAINS(r, "\"value\":3", "three issued");
    tc_close(tc);

    test_env_stop_keep(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "clean restart");
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect");
    if (!tc) { test_env_stop(&env); free(r); return 1; }
    SEQ_REQ(tc, r, SEQ_NEXT);
    ASSERT_CONTAINS(r, "\"value\":4", "clean restart leaves no gap");
    tc_close(tc);

    test_env_kill(&env);
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart after kill");
    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "reconnect after kill");
    if (!tc) { test_env_stop(&env); free(r); return 1; }
    SEQ_REQ(tc, r, SEQ_NEXT);
    ASSERT_CONTAINS(r, "\"value\":104", "a kill skips the rest of the block");

    SEQ_REQ(tc, r, SEQ_DROP);
    SEQ_REQ(tc, r, SEQ_CREATE);
    SEQ_REQ(tc, r, SEQ_NEXT);
    ASSERT_CONTAINS(r, "\"value\":1", "drop and recreate starts again at 1");

    /* next/current/set against truncate and drop, for the sanitizers */
    SeqRace race = { .port = port };
    pthread_t th[3];
    for (int i = 0; i < 3; i++) pthread_create(&th[i], NULL, seq_race_worker, &race);
    for (int i = 0; i < 15; i++) {
        SEQ_REQ(tc, r, "{\"mode\":\"truncate\",\"dir\":\"default\",\"object\":\"s\"}");
        SEQ_REQ(tc, r, SEQ_DROP);
        SEQ_REQ(tc, r, SEQ_CREATE);
    }
    atomic_store(&race.stop, 1);
    for (int i = 0; i < 3; i++) pthread_join(th[i], NULL);
    SEQ_REQ(tc, r, SEQ_NEXT);
    ASSERT_CONTAINS(r, "\"value\":", "sequences work after the race");
    free(r);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-sequence-restart", test_sequence_restart_run)
