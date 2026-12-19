/* src/test/cases/test_sequence_state_validation.c
 * Slice-7 MM-5/MM-6 (docs/plans/2026-12-15-audit-slice7-fixes.md Task 2):
 * `sequence` batch is parsed strictly, counter state is validated (a corrupt
 * file refuses instead of restarting at 0), `next` uses the durable write
 * path, and `current` is a lock-free atomic read that creates nothing.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static char *rq(TestClient *tc, const char *json) {
    char *resp = NULL;
    tc_request(tc, json, &resp);
    return resp;
}

static char *seq_set(TestClient *tc, const char *name, const char *value_json) {
    char req[512];
    snprintf(req, sizeof(req),
        "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
        "\"name\":\"%s\",\"action\":\"set\",\"value\":%s}", name, value_json);
    return rq(tc, req);
}

static char *seq_call(TestClient *tc, const char *name, const char *action,
                      const char *batch_json) {
    char req[512];
    if (batch_json)
        snprintf(req, sizeof(req),
            "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
            "\"name\":\"%s\",\"action\":\"%s\",\"batch\":%s}", name, action, batch_json);
    else
        snprintf(req, sizeof(req),
            "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
            "\"name\":\"%s\",\"action\":\"%s\"}", name, action);
    return rq(tc, req);
}

static void write_state(const char *root, const char *name, const char *content) {
    char dir[400], path[500];
    snprintf(dir, sizeof(dir), "%s/default/sq/metadata/sequences", root);
    test_mkdir_p(dir);
    snprintf(path, sizeof(path), "%s/%s", dir, name);
    FILE *f = fopen(path, "w");
    if (f) { fputs(content, f); fclose(f); }
}

static char *read_state(const char *root, const char *name) {
    char path[500];
    snprintf(path, sizeof(path), "%s/default/sq/metadata/sequences/%s", root, name);
    return tu_read_file(path);
}

typedef struct {
    int port;
    int iters;
    atomic_int *stop;
    int poll;
    long long min_seen_regress;   /* poller: count of non-monotonic reads */
    long long reads;
} SeqThread;

static void *seq_thread(void *arg) {
    SeqThread *t = arg;
    TestClientCfg cfg = { .port = t->port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    if (!tc) return NULL;
    long long last = 0;
    if (t->poll) {
        while (!atomic_load(t->stop)) {
            char *r = seq_call(tc, "conc", "current", NULL);
            const char *p = r ? strstr(r, "\"value\":") : NULL;
            if (p) {
                long long v = atoll(p + 8);
                if (v < last) t->min_seen_regress++;
                last = v;
                t->reads++;
            }
            free(r);
        }
    } else {
        for (int i = 0; i < t->iters; i++) {
            char *r = seq_call(tc, "conc", "next", NULL);
            free(r);
        }
    }
    tc_close(tc);
    return NULL;
}

static int test_sequence_state_validation_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 30000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }

    char *resp;
    resp = rq(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}"); free(resp);
    resp = rq(tc,
        "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"sq\","
        "\"splits\":8,\"max_key\":8,\"fields\":[\"name:varchar:16\"],"
        "\"auto_key\":\"seq(ak)\"}");
    free(resp);

    /* current on a never-created sequence: 0, and nothing is created. */
    {
        char path[500];
        snprintf(path, sizeof(path), "%s/default/sq/metadata/sequences/never", env.db_root);
        resp = seq_call(tc, "never", "current", NULL);
        ASSERT_CONTAINS(resp, "\"value\":0", "current of a missing sequence is 0");
        free(resp);
        ASSERT_TRUE(!tu_file_exists(path), "current created no state file");
        snprintf(path, sizeof(path), "%s/default/sq/metadata/sequences/never.lock", env.db_root);
        ASSERT_TRUE(!tu_file_exists(path), "current created no lock file");
    }

    /* Strict batch. */
    resp = seq_call(tc, "b1", "next", NULL);
    ASSERT_CONTAINS(resp, "\"value\":1", "first next is 1");
    free(resp);
    static const char *bad_batch[] = { "\"abc\"", "-5", "0", "99999999999", "null", "\"\"", "1.5" };
    for (size_t i = 0; i < sizeof(bad_batch) / sizeof(bad_batch[0]); i++) {
        char desc[100];
        resp = seq_call(tc, "b1", "next-batch", bad_batch[i]);
        snprintf(desc, sizeof(desc), "batch %s refused", bad_batch[i]);
        ASSERT_CONTAINS(resp, "invalid batch size", desc);
        free(resp);
    }
    resp = seq_call(tc, "b1", "current", NULL);
    ASSERT_CONTAINS(resp, "\"value\":1", "refused batches left the counter unchanged");
    free(resp);
    resp = seq_call(tc, "b1", "next-batch", "5");
    ASSERT_CONTAINS(resp, "\"start\":2", "batch start");
    ASSERT_CONTAINS(resp, "\"end\":6", "batch end");
    ASSERT_CONTAINS(resp, "\"count\":5", "batch count");
    free(resp);
    resp = seq_call(tc, "b1", "next-batch", "1");
    ASSERT_CONTAINS(resp, "\"value\":7", "batch of 1 keeps the single-value shape");
    free(resp);

    /* Corrupt / exhausted state refuses; the file is left untouched. */
    static const struct { const char *content; const char *desc; int current_ok; } corrupt[] = {
        { "-5\n", "negative state", 0 },
        { "", "empty state", 0 },
        { "12abc\n", "trailing garbage", 0 },
        { "9223372036854775807\n", "LLONG_MAX state", 1 },  /* readable, but exhausted for next */
        { "99999999999999999999\n", "overflowing state", 0 },
        { "7\n\n", "extra trailing newline", 0 },
    };
    for (size_t i = 0; i < sizeof(corrupt) / sizeof(corrupt[0]); i++) {
        char desc[160];
        write_state(env.db_root, "cs", corrupt[i].content);
        resp = seq_call(tc, "cs", "next", NULL);
        snprintf(desc, sizeof(desc), "next refuses %s", corrupt[i].desc);
        ASSERT_CONTAINS(resp, "sequence state corrupt or exhausted", desc);
        free(resp);
        resp = seq_call(tc, "cs", "next-batch", "3");
        snprintf(desc, sizeof(desc), "next-batch refuses %s", corrupt[i].desc);
        ASSERT_CONTAINS(resp, "sequence state corrupt or exhausted", desc);
        free(resp);
        resp = seq_call(tc, "cs", "current", NULL);
        snprintf(desc, sizeof(desc), "current refuses %s", corrupt[i].desc);
        if (!corrupt[i].current_ok) ASSERT_CONTAINS(resp, "\"error\"", desc);
        free(resp);
        char *after = read_state(env.db_root, "cs");
        snprintf(desc, sizeof(desc), "state file untouched for %s", corrupt[i].desc);
        ASSERT_TRUE(after && strcmp(after, corrupt[i].content) == 0, desc);
        free(after);
    }
    /* reset recovers a corrupt file. */
    write_state(env.db_root, "cs", "");
    resp = seq_call(tc, "cs", "reset", NULL);
    ASSERT_CONTAINS(resp, "\"value\":0", "reset recovers a corrupt counter");
    free(resp);
    resp = seq_call(tc, "cs", "next", NULL);
    ASSERT_CONTAINS(resp, "\"value\":1", "next works after reset");
    free(resp);

    /* A single newline after the digits is the normal on-disk form. */
    write_state(env.db_root, "ok", "7\n");
    resp = seq_call(tc, "ok", "next", NULL);
    ASSERT_CONTAINS(resp, "\"value\":8", "state '7\\n' is accepted");
    free(resp);

    /* Auto-key insert on a corrupt counter refuses and leaves the file. */
    write_state(env.db_root, "ak", "");
    resp = rq(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"sq\","
        "\"value\":{\"name\":\"x\"}}");
    ASSERT_CONTAINS(resp, "\"error\"", "auto-key insert refuses on corrupt counter");
    free(resp);
    {
        char *after = read_state(env.db_root, "ak");
        ASSERT_TRUE(after && after[0] == '\0', "auto-key refusal left the empty state file");
        free(after);
    }
    resp = seq_call(tc, "ak", "reset", NULL);
    free(resp);
    resp = rq(tc,
        "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"sq\","
        "\"value\":{\"name\":\"x\"}}");
    ASSERT_TRUE(resp && !strstr(resp, "\"error\""), "auto-key insert works after reset");
    free(resp);

    /* set: recovers a corrupt counter to a chosen value; next continues from it. */
    write_state(env.db_root, "st", "");
    resp = seq_call(tc, "st", "next", NULL);
    ASSERT_CONTAINS(resp, "corrupt", "corrupt counter refuses before set");
    free(resp);
    resp = seq_set(tc, "st", "500");
    ASSERT_CONTAINS(resp, "\"value\":500", "set answers the new value");
    free(resp);
    resp = seq_call(tc, "st", "current", NULL);
    ASSERT_CONTAINS(resp, "\"value\":500", "current reads the set value");
    free(resp);
    resp = seq_call(tc, "st", "next", NULL);
    ASSERT_CONTAINS(resp, "\"value\":501", "next continues from the set value");
    free(resp);
    resp = seq_set(tc, "st", "10");   /* like PostgreSQL setval: backwards is allowed */
    ASSERT_CONTAINS(resp, "\"value\":10", "set may move the counter backwards");
    free(resp);
    resp = seq_set(tc, "st", "0");
    ASSERT_CONTAINS(resp, "\"value\":0", "set 0 equals reset");
    free(resp);
    static const char *bad_set[] = { "-1", "\"abc\"", "null", "\"\"", "1.5",
                                     "9223372036854775807", "99999999999999999999" };
    resp = seq_set(tc, "st", "7"); free(resp);
    for (size_t i = 0; i < sizeof(bad_set) / sizeof(bad_set[0]); i++) {
        char desc[100];
        resp = seq_set(tc, "st", bad_set[i]);
        snprintf(desc, sizeof(desc), "set value %s refused", bad_set[i]);
        ASSERT_CONTAINS(resp, "invalid value", desc);
        free(resp);
    }
    resp = seq_call(tc, "st", "current", NULL);
    ASSERT_CONTAINS(resp, "\"value\":7", "refused set values left the counter unchanged");
    free(resp);
    resp = rq(tc, "{\"mode\":\"sequence\",\"dir\":\"default\",\"object\":\"sq\","
                  "\"name\":\"st\",\"action\":\"set\"}");
    ASSERT_CONTAINS(resp, "invalid value", "set without value refused");
    free(resp);
    resp = seq_set(tc, "../x", "5");
    ASSERT_CONTAINS(resp, "invalid sequence name", "set validates the name too");
    free(resp);

    /* Concurrency: 8 writers x 150 next, 2 pollers; counter must be exact and
       no poller may see the value go backwards (a torn read answered 0). */
    {
        enum { W = 8, P = 2, ITERS = 150 };
        pthread_t th[W + P];
        SeqThread st[W + P];
        atomic_int stop;
        atomic_init(&stop, 0);
        for (int i = 0; i < W + P; i++) {
            st[i] = (SeqThread){ .port = env.port, .iters = ITERS, .stop = &stop,
                                 .poll = i >= W };
            pthread_create(&th[i], NULL, seq_thread, &st[i]);
        }
        for (int i = 0; i < W; i++) pthread_join(th[i], NULL);
        atomic_store(&stop, 1);
        long long regress = 0, reads = 0;
        for (int i = W; i < W + P; i++) {
            pthread_join(th[i], NULL);
            regress += st[i].min_seen_regress;
            reads += st[i].reads;
        }
        ASSERT_TRUE(reads > 0, "pollers observed values");
        ASSERT_EQ_INT((int)regress, 0, "current never went backwards");
        resp = seq_call(tc, "conc", "current", NULL);
        char want[64];
        snprintf(want, sizeof(want), "\"value\":%d", W * ITERS);
        ASSERT_CONTAINS(resp, want, "final counter equals the number of next calls");
        free(resp);
    }

    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-sequence-state-validation", test_sequence_state_validation_run)
