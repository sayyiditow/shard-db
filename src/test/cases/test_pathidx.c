/* PathIdx: random install/remove against a naive model, with colliding
   hashes, a full table, detach-then-free, and use after destroy. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "test_runner.h"
#include "pathidx.h"

typedef struct { char pad[24]; char path[32]; } Ent;

/* Few distinct hashes: long chains that share buckets. */
static uint32_t weak_hash(const char *p) { return (uint32_t)atoi(p + 1) % 7u; }

static int run_ops(int max, int buckets, int ops) {
    Ent *e = calloc((size_t)max, sizeof(*e));
    PathIdx ix;
    if (!e || pathidx_init(&ix, buckets, max, max, e[0].path, sizeof(*e)) != 0) {
        free(e);
        return -1;
    }
    int installed = 0, bad = 0;
    unsigned seed = 12345;
    for (int op = 0; op < ops && !bad; op++) {
        char path[32];
        snprintf(path, sizeof(path), "p%d", (int)(rand_r(&seed) % (max * 2)));
        int want = -1;
        for (int i = 0; i < max; i++)
            if (e[i].path[0] && strcmp(e[i].path, path) == 0) want = i;
        int found = -1;
        int slot = pathidx_probe(&ix, weak_hash(path), path, &found);
        if (want >= 0) {
            if (!found || slot != want) bad = 1;
            else if (rand_r(&seed) & 1) {
                pathidx_detach(&ix, slot);
                int f2 = -1;
                (void)pathidx_probe(&ix, weak_hash(path), path, &f2);
                if (f2) bad = 1;
                e[slot].path[0] = '\0';
                pathidx_free_slot(&ix, slot);
                installed--;
            }
            continue;
        }
        if (found) { bad = 1; break; }
        if (installed == max) {
            if (slot != -1) bad = 1;
            /* Make room so the run keeps changing. */
            int victim = (int)(rand_r(&seed) % max);
            pathidx_remove(&ix, victim);
            e[victim].path[0] = '\0';
            installed--;
            continue;
        }
        if (slot < 0 || slot >= max || e[slot].path[0]) { bad = 1; break; }
        snprintf(e[slot].path, sizeof(e[slot].path), "%s", path);
        int home = (int)(weak_hash(path) % (unsigned)max);
        char taken[32];
        memcpy(taken, e[home].path, sizeof(taken));
        if (home != slot && !taken[0]) bad = 1;   /* a free home is offered */
        pathidx_insert(&ix, weak_hash(path), slot);
        installed++;
    }
    pathidx_destroy(&ix);
    int found = -1;
    if (pathidx_probe(&ix, 1, "p1", &found) != -1 || found != 0) bad = 1;
    free(e);
    return bad ? -1 : 0;
}

static int test_pathidx(void) {
    int __failed = 0;
    ASSERT_EQ_INT(run_ops(64, 64, 100000), 0, "64 slots, colliding hashes");
    ASSERT_EQ_INT(run_ops(256, 64, 100000), 0, "256 slots, 64 buckets");
    return __failed;
}
TEST_REGISTER("test-pathidx", test_pathidx)
