#include "pathidx.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#include "log.h"
#include "types.h"

/* next[] values besides a slot number. */
#define PI_END      (-1)
#define PI_DETACHED (-2)
#define PI_UNUSED   (-3)   /* free or never used */

/* A misuse means the index and the entry array disagree: continuing would
   hand one slot to two files. */
static void pathidx_die(const char *what, int slot) {
    LOG_ERROR(LOG_SUB_SLOTCASK, "pathidx: %s (slot %d)", what, slot);
    abort();
}

int pathidx_init(PathIdx *ix, int buckets, int max, int home,
                 const char *path0, size_t stride) {
    memset(ix, 0, sizeof(*ix));
    if (buckets < 1 || max < 1 || home < 1 || home > max) { errno = EINVAL; return -1; }
    uint32_t n = 1;
    while (n < (uint32_t)buckets) n <<= 1;
    ix->head = malloc((size_t)n * sizeof(*ix->head));
    ix->next = malloc((size_t)max * sizeof(*ix->next));
    ix->slot_hash = calloc((size_t)max, sizeof(*ix->slot_hash));
    ix->free_next = malloc((size_t)max * sizeof(*ix->free_next));
    ix->free_prev = malloc((size_t)max * sizeof(*ix->free_prev));
    if (!ix->head || !ix->next || !ix->slot_hash || !ix->free_next ||
        !ix->free_prev) {
        pathidx_destroy(ix);
        errno = ENOMEM;
        return -1;
    }
    for (uint32_t i = 0; i < n; i++) ix->head[i] = PI_END;
    for (int i = 0; i < max; i++) {
        ix->next[i] = PI_UNUSED;
        ix->free_next[i] = i + 1 < max ? i + 1 : -1;
        ix->free_prev[i] = i - 1;
    }
    ix->free_head = 0;
    ix->max = max;
    ix->home = home;
    ix->mask = n - 1;
    ix->path0 = path0;
    ix->stride = stride;
    return 0;
}

void pathidx_destroy(PathIdx *ix) {
    free(ix->head);
    free(ix->next);
    free(ix->slot_hash);
    free(ix->free_next);
    free(ix->free_prev);
    memset(ix, 0, sizeof(*ix));
}

int pathidx_probe(const PathIdx *ix, uint32_t hash, const char *path,
                  int *found) {
    *found = 0;
    if (!ix->head) return -1;
    for (int32_t s = ix->head[hash & ix->mask]; s != PI_END; s = ix->next[s]) {
        if (ix->slot_hash[s] == hash &&
            strcmp(ix->path0 + (size_t)s * ix->stride, path) == 0) {
            *found = 1;
            return s;
        }
    }
    int home = (int)(hash % (uint32_t)ix->home);
    return ix->next[home] == PI_UNUSED ? home : ix->free_head;
}

void pathidx_insert(PathIdx *ix, uint32_t hash, int slot) {
    if (slot < 0 || slot >= ix->max) pathidx_die("insert out of range", slot);
    if (ix->next[slot] != PI_UNUSED) pathidx_die("insert into a taken slot", slot);
    int32_t p = ix->free_prev[slot], n = ix->free_next[slot];
    if (p >= 0) ix->free_next[p] = n;
    else ix->free_head = n;
    if (n >= 0) ix->free_prev[n] = p;
    ix->slot_hash[slot] = hash;
    ix->next[slot] = ix->head[hash & ix->mask];
    ix->head[hash & ix->mask] = slot;
}

void pathidx_detach(PathIdx *ix, int slot) {
    if (slot < 0 || slot >= ix->max) pathidx_die("detach out of range", slot);
    int32_t *link = &ix->head[ix->slot_hash[slot] & ix->mask];
    while (*link != PI_END && *link != slot) link = &ix->next[*link];
    if (*link != slot) pathidx_die("detach of a slot not in its chain", slot);
    *link = ix->next[slot];
    ix->next[slot] = PI_DETACHED;
}

void pathidx_free_slot(PathIdx *ix, int slot) {
    if (slot < 0 || slot >= ix->max || ix->next[slot] != PI_DETACHED)
        pathidx_die("free of a slot that is not detached", slot);
    ix->next[slot] = PI_UNUSED;
    ix->free_prev[slot] = -1;
    ix->free_next[slot] = ix->free_head;
    if (ix->free_head >= 0) ix->free_prev[ix->free_head] = slot;
    ix->free_head = slot;
}

void pathidx_remove(PathIdx *ix, int slot) {
    pathidx_detach(ix, slot);
    pathidx_free_slot(ix, slot);
}
