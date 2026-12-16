/* Embedded API after-rows find timeout harness: shard_db_query returns -1
   with errno=ETIMEDOUT and discards the partial buffer, then the handle
   remains usable. Built with a TEST_BUILD query.o so the timeout seam is
   armed in-process (no control channel needed). */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "shard_db.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern void find_test_arm_timeout_after_row(int on);

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    const char *env_dir = argv[1];
    const char *db_root = argv[2];
    if (chdir(env_dir) != 0) return 3;
    ShardDb *db = shard_db_open(db_root);
    if (!db) { fprintf(stderr, "embedded_timeout_harness: open failed\n"); return 4; }
    char *out = (char *)0x1;
    size_t out_len = 12345;
    const char *setup1 = "{\"mode\":\"add-dir\",\"dir\":\"a\"}";
    if (shard_db_query(db, setup1, &out, &out_len) != 0) { shard_db_close(db); return 5; }
    shard_db_free_result(out); out = NULL;
    out = (char *)0x1; out_len = 12345;
    const char *setup2 =
        "{\"mode\":\"create-object\",\"dir\":\"a\",\"object\":\"t\","
        "\"splits\":8,\"max_key\":16,\"fields\":[\"n:int\"],\"indexes\":[\"n\"]}";
    if (shard_db_query(db, setup2, &out, &out_len) != 0) { shard_db_close(db); return 6; }
    shard_db_free_result(out); out = NULL;
    for (int i = 1; i <= 5; i++) {
        char req[256];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"a\",\"object\":\"t\","
            "\"key\":\"k%d\",\"value\":{\"n\":%d}}", i, i);
        out = (char *)0x1; out_len = 12345;
        if (shard_db_query(db, req, &out, &out_len) != 0) { shard_db_close(db); return 7; }
        shard_db_free_result(out); out = NULL;
    }

    find_test_arm_timeout_after_row(1);
    out = (char *)0x1;
    out_len = 12345;
    errno = 0;
    const char *find_req =
        "{\"mode\":\"find\",\"dir\":\"a\",\"object\":\"t\","
        "\"criteria\":[{\"field\":\"n\",\"op\":\"gte\",\"value\":\"1\"}],\"limit\":5}";
    int rc = shard_db_query(db, find_req, &out, &out_len);
    int saved_errno = errno;
    find_test_arm_timeout_after_row(0);
    if (rc != -1 || saved_errno != ETIMEDOUT || out != NULL || out_len != 0) {
        fprintf(stderr,
                "embedded_timeout_harness: rc=%d errno=%d out=%p out_len=%zu\n",
                rc, saved_errno, (void *)out, out_len);
        if (out && out != (char *)0x1) shard_db_free_result(out);
        shard_db_close(db);
        return 8;
    }

    /* Handle still works after the discarded partial result. */
    out = NULL; out_len = 0;
    const char *count_req = "{\"mode\":\"count\",\"dir\":\"a\",\"object\":\"t\"}";
    rc = shard_db_query(db, count_req, &out, &out_len);
    if (rc != 0 || !out || strncmp(out, "5", 1) != 0) {
        fprintf(stderr, "embedded_timeout_harness: follow-up rc=%d out=%s\n",
                rc, out ? out : "(null)");
        shard_db_free_result(out);
        shard_db_close(db);
        return 9;
    }
    shard_db_free_result(out);
    shard_db_close(db);
    return 0;
}
