/* Chained-bucket index from a path to a slot number of a file cache's entry
 * array. Entries never move: only the index changes, so a held slot stays
 * valid. Every call runs under the owning cache's table mutex. */
#ifndef PATHIDX_H
#define PATHIDX_H

#include <stddef.h>
#include <stdint.h>

typedef struct {
    int32_t  *head;      /* [mask+1] first slot in the bucket, -1 none */
    int32_t  *next;      /* [max] bucket chain, -2 detached, -3 free */
    uint32_t *slot_hash; /* [max] hash of the path installed in a slot */
    int32_t  *free_next; /* [max] free list, doubly linked */
    int32_t  *free_prev;
    int32_t   free_head; /* -1 none */
    int       max;       /* slots available */
    int       home;      /* home slots: hash % home */
    uint32_t  mask;      /* bucket count - 1 */
    const char *path0;   /* &entries[0].path */
    size_t      stride;  /* sizeof(entries[0]) */
} PathIdx;

/* 0, or -1 with errno and *ix zeroed. */
int pathidx_init(PathIdx *ix, int buckets, int max, int home,
                 const char *path0, size_t stride);
void pathidx_destroy(PathIdx *ix);   /* frees and zeroes *ix */

/* Found: the slot, *found = 1. Else *found = 0 and a free slot for the path
   (not yet taken), or -1 when there is none or *ix is zeroed. The path's home
   slot (hash % home) is offered when free, so a file that is dropped and
   reopened normally keeps its slot, and with it its entry lock. */
int pathidx_probe(const PathIdx *ix, uint32_t hash, const char *path,
                  int *found);
/* `slot` is a free one, normally the one pathidx_probe returned with found == 0, under the same
   mutex hold, and its entry already holds the path. */
void pathidx_insert(PathIdx *ix, uint32_t hash, int slot);
void pathidx_detach(PathIdx *ix, int slot);    /* out of its chain, not free */
void pathidx_free_slot(PathIdx *ix, int slot); /* detached slot -> free list */
void pathidx_remove(PathIdx *ix, int slot);    /* detach + free_slot */

#endif
