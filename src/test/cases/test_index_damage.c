/* A damaged index file (random byte corruption in btree pages) must fail the
 * indexed request, never crash the daemon. Page decoders trusted slot
 * offsets, entry lengths, prefix lengths, entry counts and next-leaf/child
 * page ids straight from the file: a flipped byte overflowed a stack/heap
 * buffer (leaf_iter_next memcpy) or read past the mapping. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include <dirent.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static uint32_t idx_rng(uint32_t *st) {
    *st = *st * 1664525u + 1013904223u;
    return *st >> 8;
}

static void idx_corrupt_dir(const char *dir, uint32_t *rng, int flips) {
    DIR *d = opendir(dir);
    if (!d) return;
    struct dirent *de;
    while ((de = readdir(d))) {
        if (de->d_name[0] == '.') continue;
        char path[PATH_MAX];
        snprintf(path, sizeof path, "%s/%s", dir, de->d_name);
        size_t n = strlen(de->d_name);
        if (n > 4 && strcmp(de->d_name + n - 4, ".idx") == 0) {
            int fd = open(path, O_RDWR);
            if (fd < 0) continue;
            off_t sz = lseek(fd, 0, SEEK_END);
            for (int i = 0; sz > 0 && i < flips; i++) {
                off_t at = (off_t)(((uint64_t)idx_rng(rng) << 8 | idx_rng(rng)) % (uint64_t)sz);
                uint8_t b = (uint8_t)idx_rng(rng);
                if (pwrite(fd, &b, 1, at) != 1) break;
            }
            fsync(fd);
            close(fd);
        } else {
            struct stat st;
            if (stat(path, &st) == 0 && S_ISDIR(st.st_mode)) idx_corrupt_dir(path, rng, flips);
        }
    }
    closedir(d);
}

static int test_index_damage_run(void) {
    for (uint32_t seed = 1; seed <= 4; seed++) {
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
                       "\"max_key\":16,\"fields\":[\"name:varchar:20\",\"n:int\"],"
                       "\"indexes\":[\"name\",\"n\"]}", &resp);
        free(resp); resp = NULL;
        for (int chunk = 0; chunk < 3; chunk++) {
            static char body[65536];
            int off = snprintf(body, sizeof body,
                "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"o\",\"records\":{");
            for (int i = 0; i < 500; i++) {
                int id = chunk * 500 + i;
                off += snprintf(body + off, sizeof body - (size_t)off,
                                "%s\"k%05d\":{\"name\":\"nm%d\",\"n\":%d}",
                                i ? "," : "", id, id * 7 % 997, id);
            }
            snprintf(body + off, sizeof body - (size_t)off, "}}");
            tc_request(tc, body, &resp);
            ASSERT_CONTAINS(resp, "\"inserted\":500", "loaded chunk");
            free(resp); resp = NULL;
        }
        tc_close(tc);
        test_env_stop_keep(&env);

        char idxdir[PATH_MAX];
        snprintf(idxdir, sizeof idxdir, "%s/default/o/indexes", root);
        uint32_t rng = seed * 2654435761u;
        idx_corrupt_dir(idxdir, &rng, 400);

        ASSERT_EQ_INT(test_env_start_at(&env, root, port), 0, "restart on damaged indexes");
        if (env.daemon_pid <= 0) { test_rm_rf(root); return 1; }
        tc = tc_connect(&cfg);
        ASSERT_NOT_NULL(tc, "connect after damage");
        if (!tc) { test_env_stop(&env); return 1; }
        static const char *qs[] = {
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":[{\"field\":\"name\",\"op\":\"eq\",\"value\":\"nm5\"}],\"limit\":50}",
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":[{\"field\":\"n\",\"op\":\"between\",\"value\":[10,900]}],\"limit\":50}",
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":[{\"field\":\"name\",\"op\":\"starts\",\"value\":\"nm1\"}],\"limit\":50}",
            "{\"mode\":\"find\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":0}],\"order_by\":\"n\",\"cursor\":null,\"limit\":20}",
            "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"o\",\"criteria\":[{\"field\":\"n\",\"op\":\"lt\",\"value\":700}]}",
            "{\"mode\":\"aggregate\",\"dir\":\"default\",\"object\":\"o\",\"aggregates\":[{\"fn\":\"sum\",\"field\":\"n\",\"as\":\"s\"}],\"criteria\":[{\"field\":\"name\",\"op\":\"starts\",\"value\":\"nm\"}]}",
        };
        for (size_t i = 0; i < sizeof qs / sizeof *qs; i++) {
            tc_request(tc, qs[i], &resp);
            ASSERT_TRUE(resp != NULL, "indexed query on a damaged index answers (daemon alive)");
            free(resp); resp = NULL;
        }
        tc_request(tc, "{\"mode\":\"count\",\"dir\":\"default\",\"object\":\"o\"}", &resp);
        ASSERT_TRUE(resp && strstr(resp, "1500"), "daemon still serves the object");
        free(resp);
        tc_close(tc);
        test_env_stop(&env);
    }
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-index-damage", test_index_damage_run)
