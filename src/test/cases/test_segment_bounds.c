/* A keyfile slot whose segment address is damaged (offset past the end of its
 * segment file) must not crash the daemon, and no scan may present the
 * resulting partial row set as a complete, successful answer. Before the fix a
 * full-scan `find` read `map + offset` unchecked and the daemon died with
 * SIGSEGV; scan failures inside a shard worker were also discarded, so
 * count/aggregate/bulk-delete criteria scans returned or acted on partial sets. */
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
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Point the first live slot of every kf shard at an offset far beyond its
   segment file. Returns the number of shards patched. */
static int sb_damage_first_live_slot(const char *root) {
    char dir[PATH_MAX];
    snprintf(dir, sizeof dir, "%s/default/o/data/kf", root);
    int patched = 0;
    for (int s = 0; s < 8; s++) {
        char path[PATH_MAX];
        snprintf(path, sizeof path, "%s/%03d.kf", dir, s);
        int fd = open(path, O_RDWR);
        if (fd < 0) continue;
        off_t sz = lseek(fd, 0, SEEK_END);
        uint8_t ent[24];
        for (off_t pos = 24; pos + 24 <= sz; pos += 24) {
            if (pread(fd, ent, sizeof ent, pos) != (ssize_t)sizeof ent) break;
            if (ent[16] != 1) continue;           /* flag: live */
            uint32_t bad = 0xFFFFFF00u;
            memcpy(ent + 20, &bad, 4);            /* offset */
            if (pwrite(fd, ent, sizeof ent, pos) == (ssize_t)sizeof ent) patched++;
            break;
        }
        fsync(fd);
        close(fd);
    }
    return patched;
}

static int sb_is_error(const char *resp) {
    return resp && strstr(resp, "\"error\"") != NULL;
}

static int test_segment_bounds_run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    int port = env.port;
    char root[256];
    snprintf(root, sizeof root, "%s", env.db_root);
    TestClientCfg cfg = { .port = port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"o\",\"splits\":8,"
                   "\"max_key\":16,\"fields\":[\"v:varchar:10\",\"n:int\"]}", &resp);
    free(resp); resp = NULL;
    char body[4096];
    int off = snprintf(body, sizeof body,
        "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"o\",\"records\":{");
    for (int i = 0; i < 40; i++)
        off += snprintf(body + off, sizeof body - (size_t)off,
                        "%s\"k%02d\":{\"v\":\"x%d\",\"n\":%d}", i ? "," : "", i, i % 3, i);
    snprintf(body + off, sizeof body - (size_t)off, "}}");
    tc_request(tc, body, &resp);
    ASSERT_CONTAINS(resp, "\"inserted\":40", "loaded 40 records");
    free(resp); resp = NULL;
    tc_close(tc);
    test_env_stop_keep(&env);

    int patched = sb_damage_first_live_slot(root);
    ASSERT_TRUE(patched >= 4, "damaged a live slot in several kf shards");
    ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart on damaged kf");
    if (env.daemon_pid <= 0) { test_rm_rf(root); return 1; }

    tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect after damage");
    if (!tc) { test_env_stop(&env); return 1; }

    /* Scans with criteria must fail, not return/act on a partial set. */
    tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"o\","
                   "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}]}", &resp);
    ASSERT_TRUE(sb_is_error(resp), "criteria count over a damaged shard errors");
    free(resp); resp = NULL;

    tc_request(tc, "{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"o\","
                   "\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"as\":\"s\"}]}", &resp);
    ASSERT_TRUE(sb_is_error(resp), "sum over a damaged shard errors");
    free(resp); resp = NULL;

    tc_request(tc, "{\"mode\":\"bulk-delete\",\"dir\":\"default\",\"object\":\"o\","
                   "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],\"dry_run\":true}", &resp);
    ASSERT_TRUE(sb_is_error(resp), "bulk-delete criteria scan errors before acting");
    free(resp); resp = NULL;

    /* A full-scan find either errors or is cut short (rows already streamed:
       unterminated array) -- never a complete 40-row answer, never a crash. */
    tc_request(tc, "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\","
                   "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],\"limit\":100}", &resp);
    int rows = 0;
    for (const char *p = resp; p && (p = strstr(p, "\"key\":")); p++) rows++;
    ASSERT_TRUE(sb_is_error(resp) || rows < 40, "find does not answer a damaged object completely");
    free(resp); resp = NULL;

    tc_request(tc, "{\"mode\":\"fetch\",\"dir\":\"default\",\"object\":\"o\",\"limit\":100}", &resp);
    ASSERT_TRUE(sb_is_error(resp), "fetch errors");
    free(resp); resp = NULL;

    /* The daemon survived every request above. */
    tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"o\"}", &resp);
    ASSERT_TRUE(resp && !sb_is_error(resp), "daemon still answers");
    free(resp);
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-segment-bounds", test_segment_bounds_run)
