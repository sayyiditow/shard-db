/* The shared schema.conf editor (schema_conf_edit): the only writer of
 * $DB_ROOT/schema.conf. In-process case; no daemon.
 *
 *   1. ADD_IF_ABSENT / REMOVE / UPDATE_SPLITS_STREAMS semantics, including
 *      trailing-token preservation and idempotent REMOVE/ADD
 *   2. a forced publish failure leaves the old file byte-for-byte; a forced
 *      parent-sync failure reports 1 with the change visible
 *   3. two threads alternating ADD/REMOVE on different objects never lose or
 *      duplicate a line (the lock is a dedicated file, not schema.conf) */
#define _GNU_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "types.h"
#include "shard_db_internal.h"
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static char g_root[PATH_MAX];

static char *read_conf(void) {
    char p[PATH_MAX + 32];
    snprintf(p, sizeof(p), "%s/schema.conf", g_root);
    FILE *f = fopen(p, "r");
    if (!f) return NULL;
    char *buf = calloc(1, 1 << 20);
    size_t n = buf ? fread(buf, 1, (1 << 20) - 1, f) : 0;
    if (buf) buf[n] = '\0';
    fclose(f);
    return buf;
}

static void write_conf(const char *txt) {
    char p[PATH_MAX + 32];
    snprintf(p, sizeof(p), "%s/schema.conf", g_root);
    FILE *f = fopen(p, "w");
    if (f) { fputs(txt, f); fclose(f); }
}

static int count_lines(const char *txt, const char *needle) {
    int n = 0;
    for (const char *p = txt; p && (p = strstr(p, needle)); p += strlen(needle)) n++;
    return n;
}

typedef struct { const char *dir; int iters; int errors; } EdArg;

static void *editor_thread(void *vp) {
    EdArg *a = vp;
    SchemaConfSpec sp = { .splits = 8, .max_key = 32, .streams = 4,
                          .tail = ":layout=packed" };
    for (int i = 0; i < a->iters; i++) {
        char obj[32];
        snprintf(obj, sizeof(obj), "o%d", i);
        if (schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, a->dir, obj, &sp) != 0) a->errors++;
        if (i % 2 == 0 &&
            schema_conf_edit(g_root, SCO_REMOVE, a->dir, obj, NULL) != 0) a->errors++;
    }
    return NULL;
}

static int test_schema_conf_editor_run(void) {
    snprintf(g_root, sizeof(g_root), "/tmp/shard-db-sce-XXXXXX");
    if (!mkdtemp(g_root)) { ASSERT_TRUE(0, "mkdtemp"); return 1; }

    /* 1. basic ops on an absent file */
    SchemaConfSpec sp = { .splits = 8, .max_key = 64, .streams = 4,
                          .tail = ":auto_key=uuid:layout=packed" };
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_REMOVE, "d", "x", NULL), 0,
                  "REMOVE on an absent schema.conf is success");
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "a", &sp), 0, "ADD into absent file");
    char *c = read_conf();
    ASSERT_EQ_STR(c, "d:a:8:64:2:4:auto_key=uuid:layout=packed\n", "ADD writes the exact line");
    free(c);
    SchemaConfSpec sp2 = { .splits = 16, .max_key = 99, .streams = 2, .tail = ":layout=packed" };
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "a", &sp2), 0, "second ADD is a no-op");
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "ab", &sp2), 0, "ADD of a prefix-sharing name");
    c = read_conf();
    ASSERT_EQ_STR(c, "d:a:8:64:2:4:auto_key=uuid:layout=packed\nd:ab:16:99:2:2:layout=packed\n",
                  "idempotent ADD keeps the original line; names sharing a prefix are distinct");
    free(c);

    /* UPDATE preserves trailing tokens and untouched numbers */
    SchemaConfSpec up = { .splits = 32, .streams = 0 };
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_UPDATE_SPLITS_STREAMS, "d", "a", &up), 0, "UPDATE splits");
    c = read_conf();
    ASSERT_EQ_STR(c, "d:a:32:64:2:4:auto_key=uuid:layout=packed\nd:ab:16:99:2:2:layout=packed\n",
                  "UPDATE changes splits only and keeps auto_key/layout tokens");
    free(c);
    SchemaConfSpec up2 = { .splits = 0, .streams = 8 };
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_UPDATE_SPLITS_STREAMS, "d", "a", &up2), 0, "UPDATE streams");
    c = read_conf();
    ASSERT_CONTAINS(c, "d:a:32:64:2:8:auto_key=uuid:layout=packed\n", "UPDATE streams only");
    free(c);
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_UPDATE_SPLITS_STREAMS, "d", "nope", &up), 0,
                  "UPDATE on an absent line returns 0");

    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_REMOVE, "d", "a", NULL), 0, "REMOVE");
    c = read_conf();
    ASSERT_EQ_STR(c, "d:ab:16:99:2:2:layout=packed\n", "REMOVE strips only the exact name");
    free(c);
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_REMOVE, "d", "a", NULL), 0, "REMOVE of an absent line is success");

    /* a long line must survive a rewrite intact (getline, not a 512-byte fgets) */
    {
        char big[2400];
        int o = snprintf(big, sizeof(big), "d:big:8:64:2:4:layout=packed:");
        while (o < 2000) big[o++] = 'x';
        big[o++] = '\n'; big[o] = '\0';
        char *before = read_conf();
        char *both = malloc(strlen(before) + strlen(big) + 1);
        strcpy(both, before); strcat(both, big);
        write_conf(both);
        free(before); free(both);
        ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "z", &sp2), 0, "ADD after a long line");
        c = read_conf();
        ASSERT_CONTAINS(c, big, "a 2000-byte line is preserved verbatim");
        free(c);
    }

    /* 2. forced publish failure: old file untouched */
    write_conf("d:ab:16:99:2:2:layout=packed\n");
    char *old = read_conf();
    schema_conf_test_fsync_fail_call(1);   /* tmp fsync: before the rename */
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "n", &sp2), -1,
                  "tmp-sync failure returns -1");
    c = read_conf();
    ASSERT_EQ_STR(c, old, "old schema.conf untouched after a pre-rename failure");
    free(c);
    schema_conf_test_fsync_fail_call(2);   /* parent-dir sync: after the rename */
    ASSERT_EQ_INT(schema_conf_edit(g_root, SCO_ADD_IF_ABSENT, "d", "n", &sp2), 1,
                  "parent-sync failure returns 1");
    c = read_conf();
    ASSERT_CONTAINS(c, "d:n:16:99:2:2:layout=packed\n", "change is visible on rc 1");
    free(c);
    free(old);
    schema_conf_test_fsync_fail_call(0);
    {
        char tmpp[PATH_MAX + 64];
        snprintf(tmpp, sizeof(tmpp), "%s/schema.conf.tmp.%d", g_root, (int)getpid());
        ASSERT_TRUE(access(tmpp, F_OK) != 0, "no schema.conf.tmp.* left behind");
    }

    /* 3. two editors on different objects */
    write_conf("");
    pthread_t th[2];
    EdArg args[2] = { { "ta", 150, 0 }, { "tb", 150, 0 } };
    for (int i = 0; i < 2; i++) pthread_create(&th[i], NULL, editor_thread, &args[i]);
    for (int i = 0; i < 2; i++) pthread_join(th[i], NULL);
    ASSERT_EQ_INT(args[0].errors + args[1].errors, 0, "no editor call failed");
    c = read_conf();
    int ta = count_lines(c, "ta:o"), tb = count_lines(c, "tb:o");
    ASSERT_EQ_INT(ta, 75, "every odd ta object survived, none lost or duplicated");
    ASSERT_EQ_INT(tb, 75, "every odd tb object survived, none lost or duplicated");
    ASSERT_TRUE(strstr(c, "ta:o1:8:32:2:4:layout=packed\n") != NULL, "line shape intact");
    ASSERT_TRUE(strstr(c, "ta:o0:") == NULL, "even objects were removed");
    free(c);

    char cmd[PATH_MAX + 16];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", g_root);
    (void)!system(cmd);
    return t_ctx->failed > 0 ? 1 : 0;
}

TEST_REGISTER("test-schema-conf-editor", test_schema_conf_editor_run)
