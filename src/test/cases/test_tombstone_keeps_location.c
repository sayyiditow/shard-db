/* A reservation that is abandoned on top of the key's OWN prior tombstone must
 * not wipe that tombstone's segment location (stream/file/offset). The
 * location still names the dead record and the startup free-pool rebuild
 * re-validates flag and hash there before pooling, so keeping it is safe;
 * zeroing it throws the pointer away for no reason.
 *
 * Construction: a bitmap(4) index whose dictionary on K's keyfile shard is
 * saturated by four seed values; insert K (an existing value) after enough
 * filler that K's record is not the first in its stream; delete K (the kf
 * tombstone keeps K's location); bulk-insert K again with a NEW value, which
 * the saturated dictionary rejects after K's slot was reserved on K's own
 * tombstone. The abandoned reservation is tombstoned again; K's kf entry must
 * still carry the location it had after the delete. The keyfile is read
 * directly (24 B header, then 24 B entries: hash16, flag, stream_id, file_id,
 * offset) because no wire surface exposes a tombstone's location. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "test_client.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include <dirent.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define KEY "TOMBSTONE_KEY_AAAA"

extern void compute_hash_raw(const char *key, size_t key_len, uint8_t hash_out[16]);

static int shard_of(const char *k) {
    uint8_t h[16];
    compute_hash_raw(k, strlen(k), h);
    return compute_record_shard(h, 8);
}

/* Find KEY's entry in its keyfile shard. Returns 0 and fills *out, or -1. */
static int read_entry(const char *db_root, SlotcaskKfEntry *out) {
    uint8_t h[16];
    compute_hash_raw(KEY, strlen(KEY), h);
    char path[PATH_MAX];
    snprintf(path, sizeof(path), "%s/default/tk/data/kf/%03x.kf", db_root, shard_of(KEY));
    FILE *f = fopen(path, "rb");
    if (!f) return -1;
    fseek(f, 0, SEEK_END);
    long size = ftell(f);
    int rc = -1;
    for (long off = 24; off + (long)sizeof(SlotcaskKfEntry) <= size && rc != 0;
         off += (long)sizeof(SlotcaskKfEntry)) {
        SlotcaskKfEntry e;
        fseek(f, off, SEEK_SET);
        if (fread(&e, sizeof(e), 1, f) != 1) break;
        if (e.flag != 0 && memcmp(e.hash, h, 16) == 0) { *out = e; rc = 0; }
    }
    fclose(f);
    return rc;
}

static int run(void) {
    TestEnv env = {0};
    if (test_env_start(&env) != 0) return 1;
    TestClientCfg cfg = { .port = env.port, .io_timeout_ms = 60000 };
    TestClient *tc = tc_connect(&cfg);
    ASSERT_NOT_NULL(tc, "connect");
    if (!tc) { test_env_stop(&env); return 1; }
    char *resp = NULL;
    tc_request(tc, "{\"mode\":\"add-dir\",\"dir\":\"default\"}", &resp); free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"create-object\",\"dir\":\"default\",\"object\":\"tk\",\"splits\":8,\"max_key\":32,"
                   "\"fields\":[\"v:varchar:16\"],\"indexes\":[\"v:bitmap(4)\"]}", &resp);
    free(resp); resp = NULL;

    /* Seeds: four distinct values on K's keyfile shard saturate its dictionary. */
    for (int i = 0; i < 4; i++) {
        char sk[32], req[300];
        for (int n = 0, found = 0; !found && n < 100000; n++) {
            snprintf(sk, sizeof(sk), "SEED_%d_%d", i, n);
            found = shard_of(sk) == shard_of(KEY);
        }
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"tk\",\"key\":\"%s\",\"value\":{\"v\":\"a%d\"}}", sk, i);
        free(resp); resp = NULL;
        tc_request(tc, req, &resp);
        ASSERT_CONTAINS(resp, "inserted", "seed value");
    }
    /* Filler so K's record is not the first one in its stream (offset 0). */
    for (int i = 0; i < 96; i++) {
        char req[300];
        snprintf(req, sizeof(req),
            "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"tk\",\"key\":\"FILL_%04d\",\"value\":{\"v\":\"a0\"}}", i);
        free(resp); resp = NULL;
        tc_request(tc, req, &resp);
    }
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"insert\",\"dir\":\"default\",\"object\":\"tk\",\"key\":\"" KEY "\",\"value\":{\"v\":\"a0\"}}", &resp);
    ASSERT_CONTAINS(resp, "inserted", "insert K");
    free(resp); resp = NULL;
    tc_request(tc, "{\"mode\":\"delete\",\"dir\":\"default\",\"object\":\"tk\",\"key\":\"" KEY "\"}", &resp);
    ASSERT_CONTAINS(resp, "deleted", "delete K");
    free(resp); resp = NULL;

    SlotcaskKfEntry before;
    ASSERT_EQ_INT(read_entry(env.db_root, &before), 0, "find K's kf entry after the delete");
    ASSERT_EQ_INT(before.flag, 2, "K's entry is a tombstone");
    ASSERT_TRUE(before.offset != 0, "K's tombstone carries a real segment offset (precondition)");

    /* Rejected after reservation: a fifth distinct value overflows bitmap(4). */
    tc_request(tc, "{\"mode\":\"bulk-insert\",\"dir\":\"default\",\"object\":\"tk\",\"records\":"
                   "[{\"key\":\"" KEY "\",\"value\":{\"v\":\"zz\"}}]}", &resp);
    ASSERT_NOT_NULL(resp, "bulk reply");
    ASSERT_CONTAINS(resp, "\"inserted\":0", "the new-value record was rejected");
    free(resp); resp = NULL;

    SlotcaskKfEntry after;
    ASSERT_EQ_INT(read_entry(env.db_root, &after), 0, "find K's kf entry after the abandoned reservation");
    ASSERT_EQ_INT(after.flag, 2, "K's entry is still a tombstone");
    ASSERT_TRUE(after.stream_id == before.stream_id && after.file_id == before.file_id &&
                after.offset == before.offset,
                "the abandoned reservation kept the tombstone's segment location");
    tc_close(tc);
    test_env_stop(&env);
    return t_ctx->failed > 0 ? 1 : 0;
}
TEST_REGISTER("test-tombstone-keeps-location", run)
