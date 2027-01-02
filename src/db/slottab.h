/* Slot table shared by the four file caches: a reserved entry array that never
 * moves, its path index, and admission. A cache holds its normal number of
 * slots; when more files are in use at once, further reserved slots are used. */
#ifndef SLOTTAB_H
#define SLOTTAB_H

#include <dirent.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/types.h>

#include "pathidx.h"

#define SLOTTAB_MAX 65536

typedef struct {
    void    *base;       /* entry array */
    size_t   stride, mapped;
    int      normal;     /* normal slot count */
    int      threshold;  /* evict when this many hold files */
    int      used_hi;    /* loop bound: max(normal, highest slot used + 1) */
    uint8_t *inited;     /* [ix.max] entry lock initialised */
    void   (*init_entry)(void *entry);
    PathIdx  ix;         /* ix.max = slots reserved */
} SlotTab;

typedef struct {
    int      (*in_use)(int slot);        /* entry holds a file */
    uint64_t (*last_access)(int slot);
    /* Table mutex held on entry and return, dropped inside. Never blocks on an
       entry lock. 1 = evicted, 0 = busy, changed or not evictable, -1 = save
       failed (entry kept). */
    int      (*try_evict)(int slot);
    /* Write-lock an entry without blocking: 0 when taken. */
    int      (*try_lock)(int slot);
    /* Drop the table mutex, yield, take it again. */
    void     (*yield_table)(void);
} SlotTabOps;

/* 0, or -1 with errno ENOMEM and nothing allocated. */
int  slottab_init(SlotTab *t, int nslots, size_t stride, size_t path_off,
                  void (*init_entry)(void *));
/* `destroy_entry` is called for every entry whose lock was initialised. */
void slottab_destroy(SlotTab *t, void (*destroy_entry)(void *));
/* Table mutex held on entry and return. The slot of `path` (*found = 1), or a
   free slot (*found = 0) for slottab_insert, or -1 with errno ENFILE. A free
   slot comes with its entry write-locked, so a late waiter for the file it
   held before cannot read it while it is filled: unlock it once every field
   is written, before the table mutex. */
int  slottab_admit(SlotTab *t, uint32_t hash, const char *path,
                   const int *count, const SlotTabOps *ops, int *found);
/* Take the slot slottab_admit offered; the entry must already hold the path. */
void slottab_insert(SlotTab *t, uint32_t hash, int slot);
/* Evict up to `want` idle entries while *count >= floor. Returns how many. */
int  slottab_evict(SlotTab *t, const int *count, int floor, int want,
                   const SlotTabOps *ops);
/* Prepare a slot's entry before its first use. */
void slottab_prepare(SlotTab *t, int slot);

/* 1 when `path` no longer names the file open on `fd` (renamed over or gone),
   0 when it does, -1 (errno) when that cannot be told. */
int  cache_file_replaced(int fd, const char *path);

/* Test builds check the order in which one thread locks cached files and abort
   on a sequence that can deadlock: a file it already holds, a keyfile while
   holding any file, a second segment, a bitmap before one it holds, or a lower
   index shard of a field it holds. Also: handing work to the CPU or IO pool
   while holding a file or a writer gate (the work may wait for it), and a
   lock-holder pool thread taking a keyfile or a writer gate (its caller may
   hold one). lockrule_check goes before a blocking acquire only. Tests that hold many files on purpose switch it off. */
enum { LR_KF, LR_SEG, LR_BM, LR_BT };
#ifdef TEST_BUILD
void lockrule_check(int cache, const char *path);
void lockrule_add(int cache, const char *path);
void lockrule_remove(int cache, const char *path);
void lockrule_gate_wait(void);       /* before blocking on a writer gate */
void lockrule_gate_held(int delta);
void lockrule_queue(void);           /* before queuing to the CPU or IO pool */
void lockrule_queue_locked(void);    /* before queuing to the lock-holder pool */
void lockrule_lock_pool_thread(void);
void lockrule_test_enable(int on);   /* process-wide */
void slottab_test_limit_map(size_t bytes);   /* 0 = no limit */
#else
#define lockrule_check(cache, path)  ((void)0)
#define lockrule_add(cache, path)    ((void)0)
#define lockrule_remove(cache, path) ((void)0)
#define lockrule_gate_wait()         ((void)0)
#define lockrule_gate_held(delta)    ((void)0)
#define lockrule_queue()             ((void)0)
#define lockrule_queue_locked()      ((void)0)
#define lockrule_lock_pool_thread()  ((void)0)
#endif

/* Each cache registers how to close one of its idle files. cache_shed_any
   closes one from any cache: 1 done, 0 nothing could be closed. Call it with
   no cache table mutex held. */
void slottab_register_shed(int (*shed_one)(void));
int  cache_shed_any(void);

/* open, mmap and opendir that close idle cached files and retry when the
   process runs out of descriptors or maps. */
int   open_shed(const char *path, int flags, ...);
void *mmap_shed(void *addr, size_t len, int prot, int flags, int fd, off_t off);
DIR  *opendir_shed(const char *path);
FILE *fopen_shed(const char *path, const char *mode);
int   mkstemp_shed(char *tmpl);

#endif
