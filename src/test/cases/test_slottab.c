/* The slot table shared by the file caches. */
#include <errno.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>

#include "test_runner.h"
#include "test_assert.h"
#include "slottab.h"

typedef struct { char path[32]; int used, held, fail; uint64_t at; } Fake;

static SlotTab t;
static Fake *e;
static int count;
static uint64_t tick;

static void fake_init(void *entry) { memset(entry, 0, sizeof(Fake)); }
static void fake_destroy(void *entry) { (void)entry; }
static int fake_in_use(int i) { return e[i].used; }
static uint64_t fake_at(int i) { return e[i].at; }
static int g_during_evict;   /* admit another path inside the next evict */
static int g_nested_ok;
static int add(int n, int held);

static int fake_evict(int i) {
    if (g_during_evict) {   /* the table mutex is dropped around a save */
        g_during_evict = 0;
        g_nested_ok = add(999, 1) >= 0 && e[i].used;
    }
    if (e[i].fail) return -1;
    if (e[i].held) return 0;
    e[i].used = 0;
    pathidx_remove(&t.ix, i);
    e[i].path[0] = '\0';
    count--;
    return 1;
}
static const SlotTabOps ops = { fake_in_use, fake_at, fake_evict, NULL, NULL };

static uint32_t hash_of(int n) { return (uint32_t)n * 2654435761u; }

static int add(int n, int held) {
    char p[32];
    snprintf(p, sizeof(p), "f%d", n);
    int found;
    int s = slottab_admit(&t, hash_of(n), p, &count, &ops, &found);
    if (s < 0 || found) return s;
    snprintf(e[s].path, sizeof(e[s].path), "%s", p);
    e[s].used = 1;
    e[s].held = held;
    e[s].fail = 0;
    e[s].at = ++tick;
    slottab_insert(&t, hash_of(n), s);
    count++;
    return s;
}

static int find(int n) {
    char p[32];
    snprintf(p, sizeof(p), "f%d", n);
    int found;
    int s = pathidx_probe(&t.ix, hash_of(n), p, &found);
    return found ? s : -1;
}

static int start(int nslots) {
    if (slottab_init(&t, nslots, sizeof(Fake), offsetof(Fake, path), fake_init) != 0)
        return -1;
    e = t.base;
    count = 0;
    return 0;
}

static int test_slottab(void) {
    int __failed = 0;
    ASSERT_EQ_INT(start(32), 0, "init");
    int slots[300];
    for (int i = 0; i < 300; i++) slots[i] = add(i, 1);
    int moved = 0;
    for (int i = 0; i < 300; i++) moved += slots[i] < 0 || find(i) != slots[i];
    ASSERT_EQ_INT(moved, 0, "held entries beyond the normal size keep their slots");
    ASSERT_EQ_INT(count, 300, "all held entries counted");

    for (int i = 0; i < 300; i++) e[slots[i]].held = 0;
    for (int i = 300; i < 600; i++) add(i, 0);
    ASSERT_TRUE(count <= 16, "idle entries are closed down to the normal size");

    slottab_destroy(&t, fake_destroy);
    ASSERT_EQ_INT(start(32), 0, "init again");
    for (int i = 0; i < 20; i++) add(i, 1);
    add(100, 0);
    add(101, 0);
    ASSERT_TRUE(find(100) < 0 && find(101) >= 0,
                "an idle entry behind 20 busy ones is closed");
    e[find(101)].fail = 1;
    ASSERT_TRUE(add(102, 0) >= 0, "a failed save does not fail the admit");
    ASSERT_TRUE(find(101) >= 0, "the entry that failed to save stays");
    slottab_destroy(&t, fake_destroy);

    ASSERT_EQ_INT(start(32), 0, "init for a paused eviction");
    for (int i = 0; i < 16; i++) add(i, 0);
    g_during_evict = 1;
    ASSERT_TRUE(add(200, 0) >= 0 && g_nested_ok && find(999) >= 0 && find(200) >= 0,
                "another path is admitted while an eviction is paused");
    slottab_destroy(&t, fake_destroy);

    slottab_test_limit_map((size_t)64 * sizeof(Fake));
    ASSERT_EQ_INT(start(32), 0, "a failed reservation is halved");
    ASSERT_EQ_INT(t.ix.max, 64, "down to what can be mapped");
    for (int i = 0; i < 64; i++) add(i, 1);
    errno = 0;
    ASSERT_TRUE(add(64, 1) == -1 && errno == ENFILE, "every reserved slot in use");
    slottab_destroy(&t, fake_destroy);
    slottab_test_limit_map(1);
    errno = 0;
    ASSERT_TRUE(start(32) == -1 && errno == ENOMEM, "nothing mappable");
    slottab_test_limit_map(0);
    return __failed;
}
TEST_REGISTER("test-slottab", test_slottab)
