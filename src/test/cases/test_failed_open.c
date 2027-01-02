/* A keyfile or segment that cannot be opened is an error, never missing data. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "test_runner.h"
#include "test_assert.h"
#include "fixtures.h"
#include "types.h"
#include "slotcask.h"
#include "slottab.h"
#include "shard_test_ctl.h"
#include "query_internal.h"
#include "shard_db_internal.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct { uint8_t hash[16]; int n; } Seen;

static int note(const uint8_t hash[16], const void *key, size_t klen,
                const void *value, size_t vlen, uint8_t hdr2, void *ctx) {
    (void)key; (void)klen; (void)value; (void)vlen; (void)hdr2;
    Seen *s = ctx;
    memcpy(s->hash, hash, 16);
    s->n++;
    return 0;
}

static int note_slot(uint32_t slot, const uint8_t hash[16], const void *key,
                     size_t klen, const void *value, size_t vlen,
                     uint8_t hdr2, void *ctx) {
    (void)slot;
    return note(hash, key, klen, value, vlen, hdr2, ctx);
}

static int note_bit(const char *value, size_t vlen, const uint8_t *hash16,
                    void *ctx) {
    (void)value; (void)vlen; (void)hash16;
    ((Seen *)ctx)->n++;
    return 0;
}

/* Requests leave this thread unbound, which makes shedding a no-op. */
static void close_cached_files(void) {
    g_db = test_get_process_db();
    while (cache_shed_any()) {}
}

/* Close every idle cached file, then fail the next open of that kind. */
static void fail_next_open(int which) {
    close_cached_files();
    atomic_store(&g_shard_test_fail_open_skip, 0);
    atomic_store(&g_shard_test_fail_open, which);
}

static void *request(ShardDb *db, const char *json) {
    char *r = NULL;
    tu_pdb_request(db, json, &r);
    free(r);
    return NULL;
}

static void check_walks_and_lookup(const char *root) {
    char dir[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/failed-open", root);
    SlotcaskDb db;
    ASSERT_EQ_INT(slotcask_open(&db, dir, 4, 2, 256), 0, "open");
    ASSERT_EQ_INT(slotcask_insert_with_hooks(&db, -1, "k", 1, "v", 1, NULL, NULL),
                  0, "insert");
    Seen seen = {{0}, 0};
    ASSERT_EQ_INT(slotcask_walk_live(&db, note, &seen), 0, "walk");
    ASSERT_EQ_INT(seen.n, 1, "walk sees the record");
    int shard = -1;
    Seen s = {{0}, 0};
    for (int i = 0; i < 4 && shard < 0; i++) {
        int stop = 0;
        slotcask_walk_one_shard(&db, i, note, &s, &stop);
        if (s.n) shard = i;
    }
    ASSERT_TRUE(shard >= 0, "shard found");

    Seen got = {{0}, 0};
    fail_next_open(SHARD_FAIL_SEG);
    errno = 0;
    ASSERT_EQ_INT(slotcask_lookup_by_hash(&db, seen.hash, note, &got), -1,
                  "lookup: a failed segment open is an error");
    ASSERT_EQ_INT(errno, EMFILE, "lookup keeps the cause");

    fail_next_open(SHARD_FAIL_SEG);
    ASSERT_EQ_INT(slotcask_walk_live(&db, note, &got), -1,
                  "walk_live: a failed segment open is an error");

    int stop = 0;
    fail_next_open(SHARD_FAIL_SEG);
    ASSERT_EQ_INT(slotcask_walk_one_shard(&db, shard, note, &got, &stop), -1,
                  "shard walk: a failed segment open is an error");

    char kfp[PATH_MAX];
    slotcask_kf_path(kfp, sizeof(kfp), db.data_dir, shard);
    SlotcaskKfHandle kh;
    ASSERT_EQ_INT(kfcache_acquire(&kh, kfp, db.slots_per_shard, 0), 0, "keyfile");
    fail_next_open(SHARD_FAIL_SEG);
    errno = 0;
    ASSERT_EQ_INT(slotcask_walk_one_shard_slots_locked(&db, shard, &kh,
                  note_slot, &got), -1, "slot walk: a failed segment open is an error");
    ASSERT_EQ_INT(errno, EMFILE, "slot walk keeps the cause");
    kfcache_release(&kh);
    ASSERT_EQ_INT(got.n, 0, "no record delivered by a failed call");
    slotcask_close(&db);
}

static void check_bitmap_emit(ShardDb *db, const char *root) {
    char eff[PATH_MAX];
    snprintf(eff, sizeof(eff), "%s/fopen", root);
    request(db, "{\"mode\":\"add-dir\",\"dir\":\"fopen\"}");
    request(db, "{\"mode\":\"create-object\",\"dir\":\"fopen\",\"object\":\"b\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"s:varchar:8\"],"
        "\"indexes\":[\"s:bitmap\"]}");
    request(db, "{\"mode\":\"insert\",\"dir\":\"fopen\",\"object\":\"b\","
        "\"key\":\"k\",\"value\":{\"s\":\"a\"}}");
    Schema sch = load_schema(eff, "b");
    SlotcaskSchemaInfo info = { .splits = sch.splits, .slot_size = sch.slot_size,
                                .streams = sch.streams };
    SlotcaskDb *sdb SDB_REG_REF = slotcask_registry_get(eff, "b", &info);
    ASSERT_NOT_NULL(sdb, "object");
    const char *err = NULL;
    CriteriaNode *tree = parse_criteria_tree(
        "[{\"field\":\"s\",\"op\":\"contains\",\"value\":\"a\"}]", &err);
    ASSERT_NOT_NULL(tree, "criteria");
    SearchCriterion *leaf = tree->kind == CNODE_LEAF ? &tree->leaf
                                                     : &tree->children[0]->leaf;
    TypedSchema *ts = load_typed_schema(eff, "b");
    Seen got = {{0}, 0};
    for (int s = 0; s < 4; s++) {
        fail_next_open(SHARD_FAIL_KF);
        ASSERT_EQ_INT(bitmap_emit_for_shard(eff, "b", "s", s,
                      (const uint8_t *)"a", 1, note_bit, &got, sdb), -1,
                      "bitmap eq: a failed keyfile open is an error");
        fail_next_open(SHARD_FAIL_KF);
        ASSERT_EQ_INT(bitmap_emit_generic_for_shard(eff, "b", "s", s, leaf,
                      resolve_idx_field(ts, "s"), note_bit, &got, sdb, ts,
                      1 << 20), -1,
                      "bitmap scan: a failed keyfile open is an error");
    }
    ASSERT_EQ_INT(got.n, 0, "nothing emitted");
    free_criteria_tree(tree);
    request(db, "{\"mode\":\"drop-object\",\"dir\":\"fopen\",\"object\":\"b\"}");
}

/* Open brackets outside strings: a reply cut off after its first rows. */
static int unterminated(const char *r) {
    int depth = 0, quoted = 0;
    for (; *r; r++) {
        if (quoted) {
            if (*r == '\\' && r[1]) r++;
            else if (*r == '"') quoted = 0;
        } else if (*r == '"') quoted = 1;
        else if (*r == '[' || *r == '{') depth++;
        else if (*r == ']' || *r == '}') depth--;
    }
    return depth > 0;
}

static int by_byte(const void *a, const void *b) {
    return *(const unsigned char *)a - *(const unsigned char *)b;
}

/* Rows may come back in any order; a lost or changed one still shows. */
static int same_reply(const char *a, const char *b) {
    size_t n = strlen(a);
    if (n != strlen(b)) return 0;
    char *x = strdup(a), *y = strdup(b);
    qsort(x, n, 1, by_byte);
    qsort(y, n, 1, by_byte);
    int same = memcmp(x, y, n) == 0;
    free(x);
    free(y);
    return same;
}

#define Q(x) "{\"dir\":\"fopen\",\"object\":\"p\"," x "}"
#define EQ(f, v) "{\"field\":\"" f "\",\"op\":\"eq\",\"value\":\"" v "\"}"
#define WHERE(x) ",\"criteria\":[" x "]"
#define OR_ST "{\"or\":[" EQ("s", "s1") "," EQ("t", "t2") "]}"
#define AGG(fn) "\"mode\":\"aggregate\",\"aggregates\":[{\"fn\":\"" fn \
    "\",\"field\":\"n\",\"alias\":\"x\"}]"
#define SUM_M "\"mode\":\"aggregate\",\"aggregates\":[{\"fn\":\"sum\"," \
    "\"field\":\"m\",\"alias\":\"x\"}]"
#define FIND "\"mode\":\"find\",\"fields\":[\"n\"],\"limit\":500"
#define JOIN(type) ",\"join\":[{\"object\":\"r\",\"local\":\"rk\"," \
    "\"remote\":\"key\",\"as\":\"r\",\"type\":\"" type "\",\"fields\":[\"v\"]}]"

/* With any one open failing, a reply is complete and right, an error, or
   visibly cut off. Never a shorter answer. */
static void check_replies(ShardDb *db) {
    request(db, "{\"mode\":\"add-dir\",\"dir\":\"fopen\"}");
    request(db, "{\"mode\":\"create-object\",\"dir\":\"fopen\",\"object\":\"r\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"v:int\"]}");
    request(db, "{\"mode\":\"create-object\",\"dir\":\"fopen\",\"object\":\"p\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"s:varchar:8\",\"t:varchar:8\","
        "\"n:int\",\"b:varchar:8\",\"rk:varchar:8\",\"m:int\"],"
        "\"indexes\":[\"s\",\"t\",\"n\",\"b:bitmap\"]}");
    request(db, "{\"mode\":\"insert\",\"dir\":\"fopen\",\"object\":\"r\","
        "\"key\":\"r1\",\"value\":{\"v\":7}}");
    for (int i = 0; i < 400; i++) {
        char j[256];
        snprintf(j, sizeof(j), "{\"mode\":\"insert\",\"dir\":\"fopen\","
            "\"object\":\"p\",\"key\":\"k%d\",\"value\":{\"s\":\"s%d\","
            "\"t\":\"t%d\",\"n\":%d,\"b\":\"b%d\",\"rk\":\"r1\",\"m\":%d}}",
            i, i % 100, i % 50, i, i % 2, i);
        request(db, j);
    }
    static const char *const queries[] = {
        Q("\"mode\":\"count\"" WHERE(OR_ST)),
        Q("\"mode\":\"count\"" WHERE(EQ("s", "s1") "," EQ("rk", "r1"))),
        Q("\"mode\":\"count\"" WHERE(EQ("s", "s1") "," EQ("b", "b1"))),
        Q(FIND WHERE(EQ("s", "s1"))),
        Q(FIND WHERE(EQ("b", "b1"))),
        Q(FIND WHERE(OR_ST) ",\"total\":true"),
        Q(FIND WHERE(EQ("t", "t1")) ",\"order_by\":\"n\""),
        Q("\"mode\":\"find\",\"fields\":[\"n\"],\"limit\":4,\"order_by\":\"n\""
          WHERE("{\"field\":\"n\",\"op\":\"gte\",\"value\":\"0\"}")),
        Q("\"mode\":\"find\",\"fields\":[\"n\"],\"limit\":4,\"order_by\":\"n\","
          "\"cursor\":null" WHERE("")),
        Q(FIND WHERE(EQ("s", "s1")) JOIN("left")),
        Q(FIND WHERE(EQ("s", "s1")) JOIN("inner")),
        Q("\"mode\":\"bulk-delete\",\"dry_run\":true" WHERE(EQ("s", "s1"))),
        Q("\"mode\":\"bulk-delete\",\"dry_run\":true" WHERE(EQ("b", "b1"))),
        Q(SUM_M WHERE(EQ("s", "s1"))),
        Q(SUM_M WHERE(OR_ST)),
        Q(AGG("sum") WHERE(EQ("b", "b1") "," EQ("s", "s1"))),
        Q(AGG("sum") ",\"group_by\":[\"b\"]" WHERE(EQ("s", "s1"))),
        Q(AGG("min") WHERE(EQ("rk", "r1"))),
        Q(AGG("max") WHERE(EQ("s", "s1") "," EQ("t", "t1"))),
    };
    for (size_t i = 0; i < sizeof(queries) / sizeof(*queries); i++) {
        char *base = NULL;
        close_cached_files();
        tu_pdb_request(db, queries[i], &base);
        ASSERT_TRUE(base && *base && !strstr(base, "\"error\""), queries[i]);
        int silent = 0, fired = 0;
        for (int which = SHARD_FAIL_KF; which <= SHARD_FAIL_SEG; which++) {
            for (int skip = 0; skip < 24; skip++) {
                fail_next_open(which);
                atomic_store(&g_shard_test_fail_open_skip, skip);
                char *r = NULL;
                tu_pdb_request(db, queries[i], &r);
                if (atomic_exchange(&g_shard_test_fail_open, 0)) {
                    free(r);
                    break;                  /* fewer opens than that */
                }
                fired++;
                if (base && r && *r && !strstr(r, "\"error\"") &&
                    !unterminated(r) && !same_reply(base, r)) {
                    if (!silent)
                        printf("# %s open %d: %.100s\n",
                               which == SHARD_FAIL_KF ? "keyfile" : "segment",
                               skip, r);
                    silent++;
                }
                free(r);
            }
        }
        ASSERT_TRUE(fired > 0, "an open failed during the query");
        ASSERT_EQ_INT(silent, 0, queries[i]);
        free(base);
    }
    request(db, "{\"mode\":\"drop-object\",\"dir\":\"fopen\",\"object\":\"p\"}");
    request(db, "{\"mode\":\"drop-object\",\"dir\":\"fopen\",\"object\":\"r\"}");
}

/* A write that cannot read the stored record fails; it never says the record
   is not there. */
static void check_updates(ShardDb *db) {
    request(db, "{\"mode\":\"add-dir\",\"dir\":\"fopen\"}");
    request(db, "{\"mode\":\"create-object\",\"dir\":\"fopen\",\"object\":\"u\","
        "\"splits\":4,\"max_key\":16,\"fields\":[\"n:int\"]}");
    request(db, "{\"mode\":\"insert\",\"dir\":\"fopen\",\"object\":\"u\","
        "\"key\":\"k\",\"value\":{\"n\":1}}");
    static const char *const writes[] = {
        "{\"mode\":\"update\",\"dir\":\"fopen\",\"object\":\"u\","
            "\"key\":\"k\",\"value\":{\"n\":2}}",
        "{\"mode\":\"bulk-update\",\"dir\":\"fopen\",\"object\":\"u\","
            "\"records\":[{\"key\":\"k\",\"value\":{\"n\":3}}]}",
    };
    for (int i = 0; i < 2; i++) {
        char *r = NULL;
        fail_next_open(SHARD_FAIL_SEG);
        tu_pdb_request(db, writes[i], &r);
        ASSERT_EQ_INT(atomic_exchange(&g_shard_test_fail_open, 0), 0,
                      "the open failed during the write");
        ASSERT_TRUE(r && (strstr(r, "failed") || strstr(r, "\"error_count\":1")) &&
                    !strstr(r, "Not found"), r ? r : "no reply");
        free(r);
    }
    char *r = NULL;
    tu_pdb_request(db, "{\"mode\":\"get\",\"dir\":\"fopen\",\"object\":\"u\","
                       "\"key\":\"k\"}", &r);
    ASSERT_CONTAINS(r, "\"n\":1", "neither write was applied");
    free(r);
    request(db, "{\"mode\":\"drop-object\",\"dir\":\"fopen\",\"object\":\"u\"}");
}

/* Rebuilding a bitmap: a segment that fails to open for now fails the
   rebuild; one that is gone or cut short is skipped, as it can never return.
   A read of its records is an error, never "Not found". */
static void check_damaged_segment(ShardDb *db, const char *root) {
    char eff[PATH_MAX];
    snprintf(eff, sizeof(eff), "%s/fopen", root);
    request(db, "{\"mode\":\"add-dir\",\"dir\":\"fopen\"}");
    enum { EMFILE_ONCE, NO_PERMISSION, CUT_SHORT, DELETED, CASES };
    for (int m = 0; m < CASES; m++) {
        if (m == NO_PERMISSION && geteuid() == 0) continue;
        char obj[16], j[400], path[PATH_MAX];
        snprintf(obj, sizeof(obj), "z%d", m);
        snprintf(j, sizeof(j), "{\"mode\":\"create-object\",\"dir\":\"fopen\","
            "\"object\":\"%s\",\"splits\":4,\"max_key\":16,"
            "\"fields\":[\"s:varchar:8\"],\"indexes\":[\"s:bitmap\"]}", obj);
        request(db, j);
        snprintf(j, sizeof(j), "{\"mode\":\"insert\",\"dir\":\"fopen\","
            "\"object\":\"%s\",\"key\":\"k\",\"value\":{\"s\":\"a\"}}", obj);
        request(db, j);
        /* Every stream has a first segment; damage them all, so the one
           holding the record is among them. */
        char paths[64][PATH_MAX];
        int n = 0;
        close_cached_files();
        for (int st = 0; st < 64; st++) {
            snprintf(path, sizeof(path), "%s/%s/data/streams/%03d/000000.dat",
                     eff, obj, st);
            if (access(path, F_OK) != 0) continue;
            snprintf(paths[n++], PATH_MAX, "%s", path);
            if (m == NO_PERMISSION) ASSERT_EQ_INT(chmod(path, 0), 0, "chmod");
            if (m == CUT_SHORT) ASSERT_EQ_INT(truncate(path, 4096), 0, "truncate");
            if (m == DELETED) ASSERT_EQ_INT(unlink(path), 0, "unlink");
        }
        ASSERT_TRUE(n > 0, "segments found");
        if (m == EMFILE_ONCE) fail_next_open(SHARD_FAIL_SEG);
        int err = 0;
        int rc = bitmap_rebuild_shards_durable(eff, obj, NULL, &err);
        if (m == EMFILE_ONCE || m == NO_PERMISSION) {
            ASSERT_EQ_INT(rc, -1, "a passing failure fails the rebuild");
            ASSERT_EQ_INT(err, m == EMFILE_ONCE ? EMFILE : EACCES, "its cause");
        } else {
            ASSERT_EQ_INT(rc, 0, "a lost segment does not block the rebuild");
            snprintf(j, sizeof(j), "{\"mode\":\"get\",\"dir\":\"fopen\","
                "\"object\":\"%s\",\"key\":\"k\"}", obj);
            char *r = NULL;
            tu_pdb_request(db, j, &r);
            ASSERT_CONTAINS(r, "storage read failed", "get of a lost record");
            free(r);
            static const char *const multi[] = { "get", "exists" };
            for (int i = 0; i < 2; i++) {
                snprintf(j, sizeof(j), "{\"mode\":\"%s\",\"dir\":\"fopen\","
                    "\"object\":\"%s\",\"keys\":[\"k\",\"zz\"]}",
                    multi[i], obj);
                r = NULL;
                tu_pdb_request(db, j, &r);
                ASSERT_CONTAINS(r, "storage read failed", j);
                free(r);
            }
        }
        if (m == NO_PERMISSION)
            for (int i = 0; i < n; i++) chmod(paths[i], 0644);
        close_cached_files();
        snprintf(j, sizeof(j), "{\"mode\":\"drop-object\",\"dir\":\"fopen\","
            "\"object\":\"%s\"}", obj);
        request(db, j);
    }
}

static int test_failed_open_run(void) {
    ShardDb *db = test_get_process_db();
    const char *root = test_get_process_db_root();
    ASSERT_TRUE(db && root, "process db");
    if (!db || !root) return 1;
    check_walks_and_lookup(root);
    check_bitmap_emit(db, root);
    check_replies(db);
    check_updates(db);
    check_damaged_segment(db, root);
    return t_ctx->failed;
}
TEST_REGISTER("test-failed-open", test_failed_open_run)
