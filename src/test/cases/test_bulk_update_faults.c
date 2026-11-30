/* Slice 3: a fault inside a later engine chunk of a criteria update yields ONE
 * reply (never two), every matched record is accounted for, and a pending
 * durability outcome is reported as such. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "shard_test_ctl.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define DO(req) do { free(resp); resp = NULL; tc_request(tc, req, &resp); } while (0)

static int occurrences(const char *s, const char *needle) {
    int n = 0;
    for (const char *p = s; p && (p = strstr(p, needle)); p += strlen(needle)) n++;
    return n;
}

static long field(const char *s, const char *name) {
    const char *p = s ? strstr(s, name) : NULL;
    return p ? atol(p + strlen(name)) : -1;
}

static int test_bulk_update_faults_run(void) {
    TestEnv env = {0};
    if (test_env_start_ex(&env, "1") != 0) return 1;      /* QUERY_BUFFER_MB=1 => several chunks */
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    DO("{\"mode\":\"add-dir\",\"dir\":\"default\"}");
    DO("{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"f\",\"splits\":8,\"max_key\":8,"
       "\"fields\":[\"pad:varchar:2000\",\"tag:varchar:8\",\"n:int\"],\"indexes\":[\"tag\"]}");
    static char big[1700];
    memset(big, 'x', sizeof(big) - 1);
    big[sizeof(big) - 1] = 0;
    enum { TOTAL = 800, BATCH = 10 };
    for (int base = 0; base < TOTAL; base += BATCH) {
        static char req[BATCH * 1800 + 256];
        size_t o = 0; tu_appendf(req, sizeof(req), &o, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"f\",\"records\":{");
        for (int i = 0; i < BATCH; i++)
            tu_appendf(req, sizeof(req), &o, "%s\"k%04d\":{\"pad\":\"%s\",\"tag\":\"a\",\"n\":0}",
                          i ? "," : "", base + i, big);
        tu_appendf(req, sizeof(req), &o, "}}");
        DO(req);
        ASSERT_CONTAINS(resp, "\"inserted\":10", "seed batch");
    }

    /* A marker publication fault part-way through the chunk loop. */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_M, 3, 0), 0, "arm fault");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}],"
       "\"value\":{\"tag\":\"z\",\"n\":{\"$incr\":1}}}");
    ASSERT_NOT_NULL(resp, "fault reply present");
    ASSERT_TRUE(resp && occurrences(resp, "\"matched\"") <= 1, "one reply object, not two");
    ASSERT_TRUE(resp && occurrences(resp, "\n") <= 1, "single line reply");
    long m = field(resp, "\"matched\":"), u = field(resp, "\"updated\":");
    long ec = field(resp, "\"error_count\":"), na = field(resp, "\"not_attempted\":");
    ASSERT_TRUE(m == TOTAL && u > 0 && ec > 0 && na > 0, "partial outcome reports updated, errors and not attempted");
    ASSERT_TRUE(u + ec + na == m, "every matched record is accounted for exactly once");
    ASSERT_CONTAINS(resp, "bulk update failed; outcome may be partial", "partial outcome is flagged");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);

    /* Accounting: whatever the reply claims was updated must equal what the
       data shows, and an $incr must never have been applied twice. */
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"z\"}]}");
    long z = resp ? atol(resp) : -1;
    ASSERT_TRUE(z == u, "reply's updated count equals the records actually changed");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"n\",\"op\":\"gt\",\"value\":1}]}");
    ASSERT_TRUE(resp && atol(resp) == 0, "no record incremented twice");
    DO("{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}]}");
    long a = resp ? atol(resp) : -1;
    ASSERT_TRUE(z + a == TOTAL, "every record is either updated or untouched");

    /* Persistent fault: pending outcome is reported, and a retry finishes the rest. */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_M, 1, 1), 0, "arm sticky fault");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}],"
       "\"value\":{\"tag\":\"y\"}}");
    ASSERT_NOT_NULL(resp, "sticky reply present");
    ASSERT_TRUE(resp && field(resp, "\"updated\":") == 0 && strstr(resp, "outcome may be partial"), "persistent fault reported, nothing claimed updated");
    ASSERT_TRUE(resp && field(resp, "\"error_count\":") + field(resp, "\"not_attempted\":") == field(resp, "\"matched\":"), "sticky run accounts for every record");
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    /* A retry after the fault clears finishes exactly the unfinished records. */
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"a\"}],"
       "\"value\":{\"tag\":\"y\"}}");
    ASSERT_TRUE(resp && field(resp, "\"updated\":") == field(resp, "\"matched\":") && field(resp, "\"matched\":") == TOTAL - u, "retry resends only unfinished records");

    /* A persistent post-marker fault (K barrier) makes one chunk's outcome unconfirmed:
       the reply is pending, accounts the finished chunks, sizes the unconfirmed chunk,
       and lists the never-sent keys separately. */
    ASSERT_EQ_INT(test_env_ctl_set_fail_phase(&env, SHARD_TEST_PHASE_K, 4, 1), 0, "arm sticky K fault");
    DO("{\"mode\":\"bulk-update\",\"dir\":\"default\",\"object\":\"f\",\"criteria\":[{\"field\":\"tag\",\"op\":\"eq\",\"value\":\"y\"}],"
       "\"value\":{\"n\":{\"$incr\":1}}}");
    ASSERT_NOT_NULL(resp, "pending reply present");
    ASSERT_CONTAINS(resp, "durability outcome pending; do not retry blindly", "pending outcome reported");
    ASSERT_TRUE(resp && occurrences(resp, "\n") <= 1, "one reply");
    ASSERT_TRUE(resp && field(resp, "\"pending_rows\":") > 0, "unconfirmed chunk is sized");
    {
        long done = field(strstr(resp, "\"completed\"") ? strstr(resp, "\"completed\"") : "", "\"updated\":");
        long pr = field(resp, "\"pending_rows\":"), nz = field(resp, "\"not_attempted\":");
        ASSERT_TRUE(nz > 0, "keys after the pending chunk are reported as not attempted");
        ASSERT_TRUE(done < 0 ? 0 : done + pr + nz == TOTAL - u, "completed + pending + not attempted covers every match");
    }
    test_env_ctl_set_fail_phase(&env, -1, 0, 0);
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-bulk-update-faults", test_bulk_update_faults_run)
