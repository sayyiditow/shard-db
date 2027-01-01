/*
 * B+ Tree Index Implementation
 * Page-based, mmap'd, variable-length entries.
 * Like MapDB TreeSet: entry = value_bytes + 16-byte raw key hash.
 */

#define _GNU_SOURCE
#include "types.h"
#include "btree.h"
int bt_page_size = 4096;

/* Monitoring counters — now accessed via ShardDb struct macros */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <pthread.h>
#include <errno.h>
#include <limits.h>
#include <time.h>
/* Linux exposes EUCLEAN for detected on-disk corruption; Darwin does not
   (same fallback as bitmap.c). */
#ifndef EUCLEAN
#define EUCLEAN EIO
#endif
#ifdef TEST_BUILD
#include <assert.h>
#include <stdatomic.h>
#include "shard_test_ctl.h"
static _Thread_local int bt_merge_tls_active;
static _Thread_local size_t bt_merge_tls_live;
static _Thread_local size_t bt_merge_tls_scratch_bytes;
static _Thread_local int bt_merge_tls_scratch_counted;
static void bt_merge_mem_add(size_t n) {
    if (!bt_merge_tls_active || n == 0) return;
    bt_merge_tls_live += n;
    size_t cur = atomic_load(&g_shard_test_bt_merge_hwm);
    while (bt_merge_tls_live > cur &&
           !atomic_compare_exchange_weak(&g_shard_test_bt_merge_hwm,
                                         &cur, bt_merge_tls_live)) {}
}
static void bt_merge_mem_sub(size_t n) {
    if (bt_merge_tls_active && n) bt_merge_tls_live -= n;
}
#define BT_MM_ADD(n) bt_merge_mem_add(n)
#define BT_MM_SUB(n) bt_merge_mem_sub(n)
#else
#define BT_MM_ADD(n) ((void)(n))
#define BT_MM_SUB(n) ((void)(n))
#endif

/* Defined in util.c — forward-declared here to avoid pulling all of types.h
   (types.h carries heavy server/storage deps that btree.c doesn't need). */
extern void  mkdirp(const char *path);

/* ========== Page helpers ========== */

/* Misalignment-safe uint16 read/write. Entry pointers within a btree
   page land at arbitrary offsets — entries pack from the page end
   inward and have variable widths (1 prefix byte + suffix + 16 hash),
   so the leading uint16_t length field is not guaranteed to be 2-byte
   aligned. UBSan flagged the `*(uint16_t *)entry` casts as undefined
   behaviour even though x86_64 silently handles unaligned access; on
   strict-alignment architectures (some ARM configs, RISC-V) the prior
   code would SIGBUS. memcpy is the portable spelling and modern
   compilers collapse it to a single mov on x86. */
static inline uint16_t bt_load_u16(const uint8_t *p) {
    uint16_t v;
    memcpy(&v, p, sizeof(v));
    return v;
}
static inline void bt_store_u16(uint8_t *p, uint16_t v) {
    memcpy(p, &v, sizeof(v));
}

/* Slot directory starts right after page header. Offset 20 (sizeof
   BtPageHeader) is 2-byte aligned, so the slots array IS aligned and
   doesn't need the helpers above. */
static inline uint16_t *page_slots(uint8_t *page) {
    return (uint16_t *)(page + sizeof(BtPageHeader));
}

/* Damage events seen by this thread's page decoders. The leaf decoder
   (leaf_iter_*) and the page-id lookup (bt_page) check what they read from
   the file; the binary-search and internal-page paths deliberately do not
   (hot paths, repair is `reindex`). A decoder that meets a value it cannot
   trust bumps this counter and gets a harmless stand-in (an empty page) or
   reports end-of-page;
   the public btree entry points compare the counter before and after their
   work and answer -1 with errno=EUCLEAN, so a damaged index file fails the
   request instead of overflowing a buffer, reading past the mapping, or
   quietly returning a truncated result (repair: reindex). */
static __thread unsigned bt_tl_damage;
static inline void bt_note_damage(void) { bt_tl_damage++; }

/* Runtime self-heal hooks (btheal.c registers them from a constructor).
   `blocked`: the object owning this live index file is quarantined; the
   acquire fails EUCLEAN. `damaged`: I/O-free fault report, safe under any
   btree/cache lock. `ensure_flag`: makes the durable heal flag (does I/O;
   only called where no btree lock is held, except the rare eviction-flush
   failure below). While bt_tl_suppress is set (verifier, healer rebuild)
   no hook is called. */
static int  (*bt_hook_blocked)(const char *path);
static void (*bt_hook_damaged)(const char *path, const char *reason, int err);
static int  (*bt_hook_ensure_flag)(const char *path);
static __thread int bt_tl_suppress;

void btree_set_live_hooks(int (*blocked)(const char *),
                          void (*damaged)(const char *, const char *, int),
                          int (*ensure_flag)(const char *)) {
    bt_hook_blocked = blocked;
    bt_hook_damaged = damaged;
    bt_hook_ensure_flag = ensure_flag;
}
void btree_set_fault_suppress(int on) { bt_tl_suppress = on ? 1 : 0; }
static inline void bt_fault(const char *path, const char *reason, int err) {
    int saved = errno;
    if (bt_hook_damaged && !bt_tl_suppress && path) bt_hook_damaged(path, reason, err);
    errno = saved;
}
#ifdef TEST_BUILD
/* btree_test_fail_evict_flush(n, substr): the next n eviction flushes of
   matching live index paths fail as if msync had reported an error. */
static _Atomic int bt_test_evict_fail_n;
static char bt_test_evict_fail_substr[200];
static pthread_mutex_t bt_test_evict_fail_mu = PTHREAD_MUTEX_INITIALIZER;
void btree_test_fail_evict_flush(int n, const char *path_substr) {
    pthread_mutex_lock(&bt_test_evict_fail_mu);
    snprintf(bt_test_evict_fail_substr, sizeof bt_test_evict_fail_substr, "%s",
             path_substr ? path_substr : "");
    atomic_store(&bt_test_evict_fail_n, n > 0 ? n : 0);
    pthread_mutex_unlock(&bt_test_evict_fail_mu);
}
static int bt_test_evict_fail_take(const char *path) {
    if (atomic_load(&bt_test_evict_fail_n) <= 0) return 0;
    int hit = 0;
    pthread_mutex_lock(&bt_test_evict_fail_mu);
    if (atomic_load(&bt_test_evict_fail_n) > 0 &&
        (!bt_test_evict_fail_substr[0] || strstr(path, bt_test_evict_fail_substr))) {
        atomic_fetch_sub(&bt_test_evict_fail_n, 1);
        errno = EIO;
        hit = 1;
    }
    pthread_mutex_unlock(&bt_test_evict_fail_mu);
    return hit;
}
#else
#define bt_test_evict_fail_take(p) 0
#endif
static inline void bt_fault_flag(const char *path) {
    int saved = errno;
    if (bt_hook_ensure_flag && !bt_tl_suppress && path) (void)bt_hook_ensure_flag(path);
    errno = saved;
}

/* Get entry pointer within a page. The slot index, the slot's offset and the
   entry's length all come from the file; a value that escapes the page notes
   damage and yields an inert entry (valid length, child id far past the mapping) instead
   of a pointer outside the mapping, so no decoder reads out of bounds and the
   public wrappers report EUCLEAN. */
__attribute__((cold, noinline)) static uint8_t *page_entry_bad(void) {
    static _Thread_local uint8_t inert[64];               /* data_len = 40, child = out of range */
    bt_store_u16(inert, 40);
    { uint32_t far = 0x7FFFFFFFu; memcpy(inert + 2 + 40 - 4, &far, 4); }   /* child far past the mapping: bt_page yields an empty leaf */
    bt_note_damage();
    return inert;
}
static inline uint8_t *page_entry(uint8_t *page, int slot_idx) {
    size_t pg = (size_t)bt_page_size;
    size_t min_dlen = ((BtPageHeader *)page)->page_type == 1 ? 1 + BT_HASH_SIZE : BT_HASH_SIZE + 4;
    if (slot_idx < 0 || (size_t)slot_idx >= (pg - sizeof(BtPageHeader)) / sizeof(uint16_t))
        return page_entry_bad();
    size_t off = page_slots(page)[slot_idx];
    if (off < sizeof(BtPageHeader) || off + 2 > pg) return page_entry_bad();
    uint8_t *e = page + off;
    size_t dlen = bt_load_u16(e) & 0x7FFF;
    if (dlen < min_dlen || off + 2 + dlen > pg) return page_entry_bad();
    return e;
}

/* Entry layout:
 *   Internal: [uint16 data_len][value_bytes][child_id:4]   data_len = vlen + 4
 *   Leaf:     [uint16 data_len][uint8 prefix_len][suffix][hash:16]
 *             data_len = 1 + suffix_len + 16; full_value = prev[0:prefix_len] + suffix
 *             Every BT_LEAF_RESTART_K-th slot is an anchor (prefix_len=0). */
/* Entry data_len. High bit is the leaf-tombstone flag; mask it out for size. */
static inline uint16_t entry_data_len(uint8_t *entry) {
    return bt_load_u16(entry) & 0x7FFF;
}

/* Leaf-only: tombstone flag (high bit of the uint16_t data_len field). */
static inline int leaf_entry_is_tomb(uint8_t *entry) {
    return (bt_load_u16(entry) & 0x8000) != 0;
}
static inline void leaf_entry_set_tomb(uint8_t *entry) {
    bt_store_u16(entry, bt_load_u16(entry) | 0x8000);
}

/* Internal-page entry helpers (flat format).
   Layout (2026.05.5+, BT_MAGIC = 'BTRH'):
     [uint16 data_len] [value_bytes] [hash:16] [child_id:4]
   data_len = vlen + 16 + 4. The 16-byte hash carries the right-half-
   first-key's record hash so descent can route by (value, hash) tuples
   and land directly on the target leaf without walking duplicate-value
   clusters. */
static inline const char *int_entry_value(uint8_t *entry) {
    return (const char *)(entry + 2);
}
static inline size_t int_entry_vlen(uint8_t *entry) {
    return (size_t)entry_data_len(entry) - BT_HASH_SIZE - 4;
}
static inline const uint8_t *int_entry_hash(uint8_t *entry) {
    /* hash sits between value bytes and child_id. */
    return entry + 2 + (size_t)entry_data_len(entry) - BT_HASH_SIZE - 4;
}
static inline uint32_t entry_child(uint8_t *entry) {
    uint16_t dlen = entry_data_len(entry);
    uint32_t cid;
    memcpy(&cid, entry + 2 + dlen - 4, 4);
    return cid;
}

/* Leaf-page entry helpers (compressed format) — only give raw bytes; full
   value requires sequential decode (LeafIter) or random access (leaf_read_slot). */
static inline uint8_t leaf_entry_prefix_len(uint8_t *entry) { return entry[2]; }
static inline size_t leaf_entry_suffix_len(uint8_t *entry) {
    return (size_t)entry_data_len(entry) - 1 - BT_HASH_SIZE;
}
static inline const uint8_t *leaf_entry_suffix(uint8_t *entry) { return entry + 3; }
static inline const uint8_t *leaf_entry_hash(uint8_t *entry) {
    return entry + 2 + (size_t)entry_data_len(entry) - BT_HASH_SIZE;
}

/* Encoded size of a leaf entry with given suffix_len (including 2-byte len field). */
static inline size_t leaf_entry_bytes(size_t suffix_len) {
    return 2 + 1 + suffix_len + BT_HASH_SIZE;
}

/* Maximum leaf entries for the configured page size: page bytes minus the
   page header, each minimum-size entry costs 19 bytes of encoding plus its
   2-byte slot (21 total). Dynamic scratch arrays are sized from this. */
static size_t leaf_max_entries(void) {
    if (bt_page_size <= (int)sizeof(BtPageHeader)) return 0;
    return ((size_t)bt_page_size - sizeof(BtPageHeader)) /
           (leaf_entry_bytes(0) + sizeof(uint16_t));
}

/* Space available on a page for new entries */
static size_t page_free_space(uint8_t *page) {
    BtPageHeader *ph = (BtPageHeader *)page;
    size_t slots_end = sizeof(BtPageHeader) + (ph->count + 1) * sizeof(uint16_t);
    /* data_end past the page is damage: report no room so the writer never
       reserves space outside the page (the split path rebuilds the page). */
    if (ph->data_end <= slots_end || ph->data_end > (size_t)bt_page_size) return 0;
    return ph->data_end - slots_end;
}

/* memcmp-with-length-tiebreak value comparison */
static inline int val_cmp(const void *v1, size_t l1, const void *v2, size_t l2) {
    size_t c = l1 < l2 ? l1 : l2;
    int r = memcmp(v1, v2, c);
    if (r != 0) return r;
    if (l1 < l2) return -1;
    if (l1 > l2) return 1;
    return 0;
}

/* Upper-bound compare for range walks. Callers pass the 4-byte string
   "\xff\xff\xff\xff" (BTRI keys carry a 0x00 tier byte, so the index layer
   hands us 00 ff ff ff ff) as "no upper limit" (the convention
   iter_init_desc_leaves already honours). Compared as plain bytes it is NOT above every key: a key
   that starts with those four bytes and is longer (long/timestamp max =
   ff*8, an all-ff uuid, an ipv6 starting ffff:ffff) sorts after it and was
   silently cut off every open-ended range (gt/gte/neq on an indexed long
   holding LONG_MAX missed that row). Treat the sentinel as +infinity. */
static inline int val_cmp_max(const void *v, size_t l, const char *max_val, size_t max_len) {
    if (max_len == 4 || max_len == 5) {
        /* bare sentinel ff ff ff ff, or the tier-prefixed 00 ff ff ff ff */
        const char *w = max_val + (max_len - 4);
        uint32_t x;
        memcpy(&x, w, 4);
        if (x == 0xFFFFFFFFu && (max_len == 4 || max_val[0] == 0x00)) return -1;
    }
    return val_cmp(v, l, max_val, max_len);
}

/* Lexicographic comparison of (value, hash) tuples. Tied values fall
   through to a 16-byte memcmp on the hashes; since record hashes are
   xxh128 digests of unique primary keys, the hash tiebreak makes
   every entry's sort position unique within a btree. This is the
   comparator that defines the on-disk sort order on 'BTRH' btrees
   for inserts and for any descent that knows the target's hash. */
static inline int val_hash_cmp(const void *v1, size_t l1, const uint8_t *h1,
                                const void *v2, size_t l2, const uint8_t *h2) {
    int r = val_cmp(v1, l1, v2, l2);
    if (r != 0) return r;
    return memcmp(h1, h2, BT_HASH_SIZE);
}

/* Longest common prefix length (capped at 255 to fit in uint8_t prefix_len). */
static size_t common_prefix_len(const char *a, size_t la, const char *b, size_t lb) {
    size_t m = la < lb ? la : lb;
    if (m > 255) m = 255;
    size_t i = 0;
    while (i < m && a[i] == b[i]) i++;
    return i;
}

/* ========== Leaf iterator (sequential decode) ========== */

typedef struct {
    uint8_t *page;
    int slot_idx;       /* current slot (-1 before first next()) */
    int count;
    char key_buf[BT_MAX_VAL_LEN];
    size_t key_len;
    const uint8_t *hash; /* valid after next() returns 1 */
} LeafIter;

static void leaf_iter_init(LeafIter *it, uint8_t *page) {
    it->page = page;
    it->slot_idx = -1;
    uint32_t c = ((BtPageHeader *)page)->count;
    if (c > leaf_max_entries()) { c = 0; bt_note_damage(); }
    it->count = (int)c;
    it->key_len = 0;
    it->hash = NULL;
}

/* Advance to the next physical slot, tombstoned or not. Returns 0 at the end
   or on damage. */
static int leaf_iter_next_slot(LeafIter *it) {
    int next = it->slot_idx + 1;
    if (next >= it->count) return 0;
    /* Trust nothing in the page: the slot offset, the entry length and the
       prefix/suffix split all come from the file. */
    size_t off = page_slots(it->page)[next];
    if (off < sizeof(BtPageHeader) || off + 3 + BT_HASH_SIZE > (size_t)bt_page_size) {
        bt_note_damage();
        it->slot_idx = it->count;
        return 0;
    }
    uint8_t *e = it->page + off;
    size_t dlen = entry_data_len(e);
    if (dlen < 1 + BT_HASH_SIZE || off + 2 + dlen > (size_t)bt_page_size) {
        bt_note_damage();
        it->slot_idx = it->count;
        return 0;
    }
    uint8_t prefix_len = leaf_entry_prefix_len(e);
    size_t suffix_len = leaf_entry_suffix_len(e);
    if ((next & (BT_LEAF_RESTART_K - 1)) == 0) {
        if (suffix_len > BT_MAX_VAL_LEN) {
            bt_note_damage();
            it->slot_idx = it->count;
            return 0;
        }
        it->key_len = suffix_len;
        memcpy(it->key_buf, leaf_entry_suffix(e), it->key_len);
    } else {
        size_t klen = (size_t)prefix_len + suffix_len;
        if ((size_t)prefix_len > it->key_len || klen > BT_MAX_VAL_LEN) {
            bt_note_damage();
            it->slot_idx = it->count;
            return 0;
        }
        memcpy(it->key_buf + prefix_len, leaf_entry_suffix(e), suffix_len);
        it->key_len = klen;
    }
    it->hash = leaf_entry_hash(e);
    it->slot_idx = next;
    return 1;
}

/* Advance to next non-tombstoned slot. Tombstones are still decoded into key_buf
   (so the prefix chain stays valid for following entries) but not returned. */
static int leaf_iter_next(LeafIter *it) {
    while (leaf_iter_next_slot(it)) {
        if (!leaf_entry_is_tomb(it->page + page_slots(it->page)[it->slot_idx]))
            return 1;
    }
    return 0;
}

/* Seek to (or past) a physical slot; decodes from nearest anchor forward.
   Returns 1 if positioned on a live (non-tombstoned) slot at-or-past target_slot,
   0 if no live slot exists at-or-past target. */
static int leaf_iter_seek(LeafIter *it, int target_slot) {
    if (target_slot < 0 || target_slot >= it->count) return 0;
    int anchor = target_slot & ~(BT_LEAF_RESTART_K - 1);
    it->slot_idx = anchor - 1;
    do {
        if (!leaf_iter_next(it)) return 0;
    } while (it->slot_idx < target_slot);
    return 1;
}

/* ========== Binary search ========== */

/* The bsearch family trusts nothing in the page either: the entry count, the
   slot offset and the entry length come from the file. A bad page notes
   damage (the public wrappers turn that into EUCLEAN and a quarantine) and
   the search answers "position 0" instead of reading outside the mapping. */
static inline int bt_count_ok(const uint8_t *page, int leaf) {
    uint32_t c = ((const BtPageHeader *)page)->count;
    size_t cap = leaf ? leaf_max_entries()
                      : ((size_t)bt_page_size > sizeof(BtPageHeader)
                             ? ((size_t)bt_page_size - sizeof(BtPageHeader)) /
                                   (2 + 2 + BT_HASH_SIZE + 4)
                             : 0);
    if (c > cap) { bt_note_damage(); return 0; }
    return 1;
}

static int page_bsearch_leaf(uint8_t *page, const char *target, size_t tlen) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (!bt_count_ok(page, 1)) return 0;
    int n = ph->count;
    if (n == 0) return 0;
    int K = BT_LEAF_RESTART_K;
    int n_anchors = (n + K - 1) / K;

    /* Stage 1: bsearch over anchors. Anchors have prefix_len=0 so suffix is full value. */
    int lo = 0, hi = n_anchors;
    while (lo < hi) {
        int mid = (lo + hi) / 2;
        uint8_t *e = page_entry(page, mid * K);
        const uint8_t *av = leaf_entry_suffix(e);
        size_t al = leaf_entry_suffix_len(e);
        if (val_cmp(av, al, target, tlen) < 0) lo = mid + 1;
        else hi = mid;
    }

    /* lo = first anchor index >= target (or n_anchors if all anchors < target). */
    if (lo == 0) return 0; /* target <= first anchor → insertion at 0 */

    int start = (lo - 1) * K;
    int end = lo * K;
    if (end > n) end = n;

    /* Stage 2: linear decode within group [start, end), find the first physical
       slot >= target. Tombstones count: skipping one with a larger key would
       place an insert after it and break slot order. */
    LeafIter it;
    leaf_iter_init(&it, page);
    it.slot_idx = start - 1;
    while (leaf_iter_next_slot(&it) && it.slot_idx < end) {
        if (val_cmp(it.key_buf, it.key_len, target, tlen) >= 0) return it.slot_idx;
    }
    return end;
}

/* Value-hash variant of the leaf bsearch — used by inserts and deletes
   when both value AND hash are known. Returns the first physical slot
   whose stored (value, hash) is >= the target tuple. Within a value
   cluster, hashes are now sorted (the BT_MAGIC = 'BTRH' invariant), so
   the target (value, hash) lands at a uniquely identified slot: equal
   when the entry exists, strictly-greater when it doesn't.

   The anchor bsearch (stage 1) compares against the anchor's full
   (value, hash) tuple — the anchor's hash sits at `leaf_entry_hash(e)`
   immediately after the suffix bytes. */
static int page_bsearch_leaf_vh(uint8_t *page, const char *target, size_t tlen,
                                 const uint8_t *target_hash) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (!bt_count_ok(page, 1)) return 0;
    int n = ph->count;
    if (n == 0) return 0;
    int K = BT_LEAF_RESTART_K;
    int n_anchors = (n + K - 1) / K;

    int lo = 0, hi = n_anchors;
    while (lo < hi) {
        int mid = (lo + hi) / 2;
        uint8_t *e = page_entry(page, mid * K);
        const uint8_t *av = leaf_entry_suffix(e);
        size_t al = leaf_entry_suffix_len(e);
        const uint8_t *ah = leaf_entry_hash(e);
        if (val_hash_cmp(av, al, ah, target, tlen, target_hash) < 0) lo = mid + 1;
        else hi = mid;
    }

    if (lo == 0) return 0;

    int start = (lo - 1) * K;
    int end = lo * K;
    if (end > n) end = n;

    LeafIter it;
    leaf_iter_init(&it, page);
    it.slot_idx = start - 1;
    while (leaf_iter_next_slot(&it) && it.slot_idx < end) {
        if (val_hash_cmp(it.key_buf, it.key_len, it.hash,
                          target, tlen, target_hash) >= 0)
            return it.slot_idx;
    }
    return end;
}

/* Internal-page bsearch by value only: first slot whose key is `>= target`.
   Used by btree_search / range scans where the target hash is unknown
   and we want to land on the leftmost leaf that might hold the value
   cluster. Downstream code walks the leaf chain forward via next_leaf
   to enumerate all duplicates.

   When the caller knows both value AND hash (btree_delete, bt_insert_rec
   for positioning), use page_bsearch_internal_vh instead — it routes
   directly to the unique target leaf in O(log fanout) without walking. */
static int page_bsearch_internal(uint8_t *page, const char *target, size_t tlen) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (!bt_count_ok(page, 0)) return 0;
    int lo = 0, hi = ph->count;
    while (lo < hi) {
        int mid = (lo + hi) / 2;
        uint8_t *e = page_entry(page, mid);
        if (val_cmp(int_entry_value(e), int_entry_vlen(e), target, tlen) < 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Internal-page bsearch by (value, hash): first slot whose (value, hash)
   is STRICTLY greater than target — an `upper_bound`. The routing
   convention `entry[pos - 1].child` then lands on the child responsible
   for the half-open range [key[pos-1], key[pos]), and crucially routes
   target == separator to the separator's RIGHT child (because the
   separator IS the first key of that child's range, by construction in
   bt_split_leaf which promotes the right-half's first (value, hash)).
   Used by paths that know the target's hash and need uniqueness:
   bt_insert_rec descent, btree_delete. */
static int page_bsearch_internal_vh(uint8_t *page, const char *target, size_t tlen,
                                     const uint8_t *target_hash) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (!bt_count_ok(page, 0)) return 0;
    int lo = 0, hi = ph->count;
    while (lo < hi) {
        int mid = (lo + hi) / 2;
        uint8_t *e = page_entry(page, mid);
        if (val_hash_cmp(int_entry_value(e), int_entry_vlen(e),
                          int_entry_hash(e),
                          target, tlen, target_hash) <= 0)
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

/* Binary search within a page. Returns index of first entry >= target.
   Value-only variant — for callers that don't know the hash. */
static int page_bsearch(uint8_t *page, const char *target, size_t target_len) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (ph->page_type == 1) return page_bsearch_leaf(page, target, target_len);
    return page_bsearch_internal(page, target, target_len);
}

/* ========== File management ==========
   Unified btree cache: one MAP_SHARED mapping per file, per-entry
   pthread_rwlock_t (readers share, writers exclusive). One open path for
   both modes — no MAP_PRIVATE snapshot, no separate writer flock, no
   refcount-based invalidation dance. */

typedef struct {
    int      slot;       /* cache slot index, or -1 if uncached fallback */
    int      writer;     /* 1 if held wrlock, 0 if rdlock (only when slot >= 0) */
    int      fd;         /* mirror of cache entry fd; used for grow remap */
    uint8_t *map;
    size_t   map_size;
    size_t   reserved;   /* bytes below this have disk blocks; 0 = unknown */
    int      flag_heal;  /* write the durable heal flag once the lock is dropped */
} BtFile;

/* BtCacheEntry moved to shard_db_internal.h; bt_cache* moved to ShardDb struct */

static int bt_next_pow2(int n) { int p = 1; while (p < n) p <<= 1; return p; }

/* Publication generation (see btree_publish_contract comments). Advanced by
   one on every successful publish rename; cache entries record the
   generation at which their open inode was validated. */
static _Atomic uint64_t g_bt_publish_generation = 1;
static _Thread_local bt_publish_result g_bt_last_bulk_merge_publish =
    BT_PUBLISH_NOT_ATTEMPTED;

#ifdef TEST_BUILD
/* Crash seam (db.env BT_TEST_EXIT_AT=<point>[:<skip>]): _exit(137) the
   process at the named point of an in-place btree edit, after <skip> earlier
   arrivals, leaving the mmap stores made so far in the page cache exactly as
   a SIGKILL would (it is one). Points: 1 after a leaf split (parent not yet updated),
   2 after an internal split, 3 before the header entry counter update,
   4 half way through rewriting a leaf during compaction. */
static _Atomic int g_bt_test_exit_at;
static _Atomic int g_bt_test_exit_skip;
void btree_test_exit_at(int point, int skip) {
    atomic_store(&g_bt_test_exit_skip, skip > 0 ? skip : 0);
    atomic_store(&g_bt_test_exit_at, point);
}
static void bt_test_exit_point(int point) {
    if (atomic_load(&g_bt_test_exit_at) != point) return;
    if (atomic_fetch_sub(&g_bt_test_exit_skip, 1) > 0) return;
    /* SIGKILL, not _exit: TSan runs its thread-leak finalizer at _exit. */
    kill(getpid(), SIGKILL);
    _exit(137);
}
static _Thread_local int g_bt_compacting;
#define BT_EXIT_POINT(n) bt_test_exit_point(n)
#else
#define BT_EXIT_POINT(n) ((void)0)
#endif

#ifdef TEST_BUILD
static _Atomic int g_bt_test_publish_fail_stage;

void btree_test_publish_fail_stage(int stage) {
    atomic_store_explicit(&g_bt_test_publish_fail_stage, stage,
                          memory_order_release);
}

static int bt_test_take_publish_failure(int stage) {
    int expected = stage;
    return atomic_compare_exchange_strong_explicit(
        &g_bt_test_publish_fail_stage, &expected, 0,
        memory_order_acq_rel, memory_order_acquire);
}

static _Atomic int g_bt_test_range_open_fail_shard = -1;
static _Atomic int g_bt_test_range_open_fail_skip;

void btree_test_fail_next_range_open_shard(int shard) {
    btree_test_fail_nth_range_open_shard(shard, 0);
}

/* Fail the (skip+1)-th next open of the shard's .idx — the skip lets a
   test reach a LATER route's open of the same numbered shard when an
   earlier query phase opens it first (e.g. Pass-1 walks the group field
   before Pass-2 walks the aggregated field). Skip is stored BEFORE the
   shard so an armed shard is never visible with a stale skip; the take
   consumes a skip via CAS so concurrent openers cannot double-decrement. */
void btree_test_fail_nth_range_open_shard(int shard, int skip) {
    atomic_store_explicit(&g_bt_test_range_open_fail_skip, skip,
                          memory_order_relaxed);
    atomic_store_explicit(&g_bt_test_range_open_fail_shard, shard,
                          memory_order_release);
}

static int bt_test_take_range_open_failure(const char *path) {
    int wanted = atomic_load_explicit(&g_bt_test_range_open_fail_shard,
                                      memory_order_acquire);
    if (wanted < 0) return 0;
    char suffix[16];
    snprintf(suffix, sizeof(suffix), "/%03x.idx", wanted);
    size_t path_len = strlen(path), suffix_len = strlen(suffix);
    if (path_len < suffix_len ||
        memcmp(path + path_len - suffix_len, suffix, suffix_len) != 0)
        return 0;
    for (;;) {
        int skip = atomic_load_explicit(&g_bt_test_range_open_fail_skip,
                                        memory_order_acquire);
        if (skip <= 0) break;
        int expect = skip;
        if (atomic_compare_exchange_strong_explicit(
                &g_bt_test_range_open_fail_skip, &expect, skip - 1,
                memory_order_acq_rel, memory_order_acquire))
            return 0; /* this opener consumed one skip */
        /* lost the race — another opener decremented first; re-decide */
    }
    return atomic_compare_exchange_strong_explicit(
        &g_bt_test_range_open_fail_shard, &wanted, -1,
        memory_order_acq_rel, memory_order_acquire);
}

/* Shard-walker twin of the range-iterator seam above. Armed shard >= 0:
   every btree_search / btree_range_ex open of that shard's .idx fails
   with EIO; -1 disarms. Persistent rather than one-shot: a single query
   can walk the same numbered shard of several fields (selectivity
   estimates, then the driving leaf), and a test must not depend on which
   of those walks runs first. Covers the hot eq/range shard walks that
   never go through btree_range_iter_open. */
static _Atomic int g_bt_test_walk_fail_shard = -1;

void btree_test_fail_walk_open_shard(int shard) {
    atomic_store_explicit(&g_bt_test_walk_fail_shard, shard,
                          memory_order_release);
}

static int bt_test_take_walk_open_failure(const char *path) {
    int wanted = atomic_load_explicit(&g_bt_test_walk_fail_shard,
                                      memory_order_acquire);
    if (wanted < 0) return 0;
    /* Covers the btree shards (.idx) and the trigram posting shards (.tg):
       both are walked through btree_search / btree_range_ex / btree_range. */
    size_t path_len = strlen(path);
    for (int k = 0; k < 2; k++) {
        char suffix[16];
        snprintf(suffix, sizeof(suffix), k ? "/%03x.tg" : "/%03x.idx", wanted);
        size_t suffix_len = strlen(suffix);
        if (path_len >= suffix_len &&
            memcmp(path + path_len - suffix_len, suffix, suffix_len) == 0)
            return 1;
    }
    return 0;
}

/* Exported twin for the O_DIRECT leaf scan (io_direct.c), which opens the
   shard without going through bt_acquire. */
int btree_test_walk_open_fails(const char *path) {
    return bt_test_take_walk_open_failure(path);
}

static _Atomic int g_bt_shard_creates;
int btree_test_shard_create_count(void) {
    return atomic_load_explicit(&g_bt_shard_creates, memory_order_acquire);
}
#endif

bt_publish_result btree_bulk_merge_publish_result(void) {
    return g_bt_last_bulk_merge_publish;
}

void bt_cache_init(int cap) {
    if (bt_cache) return;
    if (cap < 16) cap = 16;
    bt_cache_slots = bt_next_pow2(cap * 2);
    bt_cache = calloc(bt_cache_slots, sizeof(BtCacheEntry));
    bt_cache_count = 0;
    for (int i = 0; i < bt_cache_slots; i++) {
        rwlock_init_writer_preferring(&bt_cache[i].rwlock);
        bt_cache[i].fd = -1;
    }
}

void bt_cache_shutdown(void) {
    pthread_mutex_lock(&bt_cache_lock);
    if (bt_cache) {
        for (int i = 0; i < bt_cache_slots; i++) {
            BtCacheEntry *e = &bt_cache[i];
            if (!e->used) continue;
            if (e->map && e->map_size > 0)
                msync(e->map, e->map_size, MS_SYNC);
            if (e->map) munmap(e->map, e->map_size);
            if (e->fd >= 0) close(e->fd);
            pthread_rwlock_destroy(&e->rwlock);
        }
        free(bt_cache);
        bt_cache = NULL;
        bt_cache_slots = 0;
        bt_cache_count = 0;
    }
    pthread_mutex_unlock(&bt_cache_lock);
}

/* djb2 — no xxhash dep in btree.c */
static uint32_t bt_path_hash(const char *s) {
    uint32_t h = 5381;
    while (*s) h = h * 33 + (unsigned char)*s++;
    return h;
}

enum {
    BT_CACHE_EMPTY = 0,
    BT_CACHE_LIVE = 1,
    BT_CACHE_TOMBSTONE = 2,
};

/* Linear probe. Returns slot index of match (out_found=1) or first empty slot
   or tombstone for insertion (out_found=0). A removed entry must leave a
   tombstone: clearing a linear-probed slot to empty stops a later lookup
   before it can find a colliding live entry, creating a second cache mapping
   for that path. That becomes unsafe when a bulk rebuild unlinks the file. */
static int bt_cache_probe(const char *path, int *out_found) {
    uint32_t h = bt_path_hash(path);
    int mask = bt_cache_slots - 1;
    int idx = h & mask;
    int first_tombstone = -1;
    for (int i = 0; i < bt_cache_slots; i++) {
        int s = (idx + i) & mask;
        if (bt_cache[s].used == BT_CACHE_EMPTY) {
            *out_found = 0;
            return first_tombstone >= 0 ? first_tombstone : s;
        }
        if (bt_cache[s].used == BT_CACHE_TOMBSTONE) {
            if (first_tombstone < 0) first_tombstone = s;
            continue;
        }
        if (strcmp(bt_cache[s].path, path) == 0) {
            *out_found = 1;
            return s;
        }
    }
    *out_found = 0;
    if (first_tombstone >= 0) return first_tombstone;
    LOG_WARN(LOG_SUB_BTREE, "bt_cache_probe %s: table full after probing all %d slots, falling back to uncached mapping", path, bt_cache_slots);
    return -1;
}

/* bt_cache_evict_slot return codes. */
enum {
    BT_EVICT_BUSY    = 0,  /* slot held by rwlock holder; try a different one */
    BT_EVICT_DETACHED = 1, /* slot detached; out_fd/out_map/out_sz filled */
    BT_EVICT_ABSENT  = 2,  /* no live entry to detach (already evicted/reused) */
};

/* Detach a slot's resources under bt_cache_lock without doing any syscalls.
   The caller disposes the returned fd/map AFTER releasing bt_cache_lock via
   bt_dispose_mapping(). Non-blocking: tries the slot's own rwlock with
   pthread_rwlock_trywrlock before touching anything. A held rwlock means a
   long-lived holder is mid-use (e.g. a BtRangeIter, which holds rdlock for
   its entire lifetime per btree.h) — clearing the slot out from under that
   holder and then munmap/close-ing its mapping (in bt_dispose_mapping) is a
   use-after-unmap. Returns 0 on success (slot detached, out params filled),
   -1 if the slot is currently held (out params left at -1/NULL/0, slot
   untouched) — callers must treat -1 as "try a different slot". */
static int bt_cache_evict_slot(int slot, CacheDropReason reason, int wait,
                               int *out_fd, uint8_t **out_map,
                               size_t *out_sz) {
    BtCacheEntry *e = &bt_cache[slot];
    *out_fd = -1; *out_map = NULL; *out_sz = 0;
    if (e->used != BT_CACHE_LIVE) return BT_EVICT_ABSENT;
    char expected_path[PATH_MAX];
    snprintf(expected_path, sizeof(expected_path), "%s", e->path);
    pthread_mutex_unlock(&bt_cache_lock);
    int lock_rc = wait ? pthread_rwlock_wrlock(&e->rwlock)
                       : pthread_rwlock_trywrlock(&e->rwlock);
    pthread_mutex_lock(&bt_cache_lock);
    if (lock_rc != 0) return BT_EVICT_BUSY;
    if (e->used != BT_CACHE_LIVE) {
        pthread_rwlock_unlock(&e->rwlock);
        return BT_EVICT_ABSENT;
    }
    if (strcmp(e->path, expected_path) != 0) {
        pthread_rwlock_unlock(&e->rwlock);
        return BT_EVICT_BUSY;
    }
    if (reason == CACHE_DROP_EVICT && e->map && e->map_size > 0 &&
        (bt_test_evict_fail_take(expected_path) ||
         durability_flush_dirty(&e->dirty, &e->dirty_since_ms,
                                e->map, e->map_size) < 0)) {
        /* msync consumed the writeback error: a later fdatasync of this file
           could report success while dirty pages were lost. Quarantine (every
           later acquire, sync included, now fails) and make the heal flag
           durable; rare path, so the flag I/O under bt_cache_lock is accepted. */
        int ferr = errno ? errno : EIO;
        bt_fault(expected_path, "dirty page flush failed", ferr);
        bt_fault_flag(expected_path);
        pthread_rwlock_unlock(&e->rwlock);
        errno = ferr;
        return -1;
    }
    *out_fd = e->fd;
    *out_map = e->map;
    *out_sz = e->map_size;
    e->map = NULL;
    e->fd = -1;
    e->map_size = 0;
    e->reserved = 0;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->validated_publish_generation, 0,
                          memory_order_relaxed);
    atomic_store_explicit(&e->used, BT_CACHE_TOMBSTONE, memory_order_relaxed);
    e->path[0] = '\0';
    bt_cache_count--;
    pthread_rwlock_unlock(&e->rwlock);
    return BT_EVICT_DETACHED;
}

/* Flush + unmap + close a detached mapping. Never call with bt_cache_lock
   held — keeping syscalls out of that lock is the point. */
static void bt_dispose_mapping(int fd, uint8_t *map, size_t map_size) {
    if (map) munmap(map, map_size);
    if (fd >= 0) close(fd);
}

#ifdef TEST_BUILD
/* Runs the cache's eviction path (including its dirty flush) on the live entry
   for `path`, exactly as an LRU eviction in bt_acquire_impl would. 0 evicted,
   -1 the flush failed (errno), 1 not cached / busy. */
int btree_test_evict_path(const char *path) {
    int rc = 1;
    int vic_fd = -1; uint8_t *vic_map = NULL; size_t vic_sz = 0;
    pthread_mutex_lock(&bt_cache_lock);
    for (int i = 0; i < bt_cache_slots; i++) {
        if (bt_cache[i].used != BT_CACHE_LIVE || strcmp(bt_cache[i].path, path) != 0) continue;
        int d = bt_cache_evict_slot(i, CACHE_DROP_EVICT, 0, &vic_fd, &vic_map, &vic_sz);
        rc = d == BT_EVICT_DETACHED ? 0 : (d < 0 ? -1 : 1);
        break;
    }
    pthread_mutex_unlock(&bt_cache_lock);
    bt_dispose_mapping(vic_fd, vic_map, vic_sz);
    return rc;
}

#endif

/* Synchronous wrapper for callers whose teardown is not hot (invalidate).
   NOTE: still does syscalls under bt_cache_lock at those call sites; they
   are admin-path only (remove-index). */
static void bt_cache_drop_slot(int slot, CacheDropReason reason) {
    int fd; uint8_t *map; size_t sz;
    int rc = bt_cache_evict_slot(slot, reason, 1, &fd, &map, &sz);
    if (rc == BT_EVICT_DETACHED) {
        bt_dispose_mapping(fd, map, sz);
    } else if (rc < 0) {
        LOG_ERROR(LOG_SUB_BTREE,
                  "bt_cache_drop_slot: required sync failed for slot %d: %s",
                  slot, strerror(errno));
    }
}

/* Initialise a fresh btree file at `map` of `bt_page_size * 2` bytes. */
static void bt_init_file(uint8_t *map) {
    BtFileHeader *fh = (BtFileHeader *)map;
    fh->magic = BT_MAGIC;
    fh->root_page = 1;
    fh->page_count = 2;
    fh->height = 1;
    fh->entry_count = 0;
    fh->key_type = 0;
    fh->key_signed = 0;
    fh->last_leaf_page = 1;     /* the lone leaf is rightmost */
    fh->insert_count = 0;
    fh->delete_count = 0;
    fh->tombstone_count = 0;
    uint8_t *leaf = map + bt_page_size;
    memset(leaf, 0, bt_page_size);
    BtPageHeader *lh = (BtPageHeader *)leaf;
    lh->page_type = 1;
    lh->count = 0;
    lh->next_leaf = 0;
    lh->prev_leaf = 0;
    lh->data_end = bt_page_size;
}

/* Create the shard at `path` atomically if it does not exist, so that an
   existing shard file is always fully initialised: write a unique temp
   (`<path>.new.<pid>.<n>`: ftruncate-equivalent full-size write, header
   stamped, fsync), publish it with link()+unlink() (portable; never replaces
   an existing file), fsync the parent directory. A lost race (EEXIST) adopts
   the winner's file. Returns 0 when the shard exists afterwards (created
   here or elsewhere), -1 with errno set otherwise. An existing file of ANY
   size returns at once (a size-0 or magic-0 file is damage and is rejected
   by bt_open_file with EINVAL, never repaired here). Must NOT be called with
   bt_cache_lock held: it does fsync work. */
static _Atomic uint32_t g_bt_create_seq;

/* rename(2) that fails with EEXIST instead of replacing `to`. ENOTSUP when the
   platform/filesystem has no such primitive (the caller then fails closed). */
static int bt_rename_noreplace(const char *from, const char *to) {
#if defined(__linux__) && defined(RENAME_NOREPLACE)
    if (renameat2(AT_FDCWD, from, AT_FDCWD, to, RENAME_NOREPLACE) == 0) return 0;
    if (errno == EINVAL) errno = ENOTSUP;     /* filesystem lacks the flag */
    return -1;
#elif defined(__APPLE__) && defined(RENAME_EXCL)
    return renamex_np(from, to, RENAME_EXCL);
#else
    (void)from; (void)to;
    errno = ENOTSUP;
    return -1;
#endif
}

/* ========== Disk space reservation ==========
   Index files are written through mmap. A store into a range with no disk
   block behind it raises SIGBUS when the disk is full, so blocks are reserved
   before a tree is modified and a shortage is an ordinary ENOSPC. */

#define BT_RESERVE_STEP ((size_t)64 * 1024)

#ifdef TEST_BUILD
static _Atomic int bt_test_reserve_after = -1;   /* -1 = off */
void btree_test_fail_reserve(int after) {
    atomic_store(&bt_test_reserve_after, after < 0 ? -1 : after);
}
static int bt_test_reserve_fails(void) {
    int n = atomic_load(&bt_test_reserve_after);
    while (n > 0 &&
           !atomic_compare_exchange_weak(&bt_test_reserve_after, &n, n - 1)) {}
    if (n != 0) return 0;
    errno = ENOSPC;
    return 1;
}
#else
#define bt_test_reserve_fails() 0
#endif

/* 0 = reserved, 1 = this filesystem/platform cannot, -1 = failed (errno). */
static int bt_falloc(int fd, off_t from, off_t to) {
#ifdef __linux__
    while (fallocate(fd, 0, from, to - from) != 0) {
        if (errno == EINTR) continue;
        if (errno == EOPNOTSUPP || errno == ENOSYS || errno == EINVAL) return 1;
        return -1;
    }
    return 0;
#else
    (void)fd; (void)from; (void)to;
    return 1;
#endif
}

/* Give [from, to) disk blocks. Where fallocate is unavailable the range is
   overwritten with zeros, so it must hold no data. */
static int bt_reserve_fd(int fd, off_t from, off_t to) {
    if (to <= from) return 0;
    if (bt_test_reserve_fails()) return -1;
    int rc = bt_falloc(fd, from, to);
    if (rc <= 0) return rc;
    static const uint8_t zeros[65536];
    while (from < to) {
        size_t n = (size_t)(to - from) < sizeof(zeros) ? (size_t)(to - from)
                                                       : sizeof(zeros);
        ssize_t w = pwrite(fd, zeros, n, from);
        if (w < 0) { if (errno == EINTR) continue; return -1; }
        from += w;
    }
    return 0;
}

/* Extend file and mapping to hold `needed` bytes. On failure the old mapping
   stays usable. */
static int bt_grow(BtFile *bt, size_t needed) {
    size_t old_size = bt->map_size;
    /* Grow in chunks: double or add 1MB, whichever is larger */
    size_t new_size = old_size * 2;
    if (new_size < old_size + 1024 * 1024) new_size = old_size + 1024 * 1024;
    if (new_size < needed) new_size = needed;

    /* Extend and fsync the file BEFORE remapping, so the mapping never
       reaches past the end of the file. */
    if (ftruncate(bt->fd, (off_t)new_size) < 0) return -1;
    if (shard_fsync(bt->fd) < 0) {
        int e = errno;
        if (bt->slot >= 0) {
            bt_fault(bt_cache[bt->slot].path, "fsync failed while growing", e);
            bt->flag_heal = 1;
        }
        errno = e;
        return -1;
    }
#ifdef __linux__
    void *new_map = mremap(bt->map, old_size, new_size, MREMAP_MAYMOVE);
    if (new_map == MAP_FAILED) return -1;
#else
    void *new_map = mmap(NULL, new_size, PROT_READ | PROT_WRITE, MAP_SHARED,
                         bt->fd, 0);
    if (new_map == MAP_FAILED) return -1;
    munmap(bt->map, old_size);
#endif
    bt->map = new_map;
    bt->map_size = new_size;
    if (bt->slot >= 0) {
        BtCacheEntry *e = &bt_cache[bt->slot];
        e->map = bt->map;
        e->map_size = bt->map_size;
    }
    return 0;
}

/* Make sure the next `n` page allocations have disk blocks. Writer only, and
   before the tree is modified. */
static int bt_reserve_pages(BtFile *bt, uint32_t n) {
    size_t ps = (size_t)bt_page_size;
    BtFileHeader *fh = (BtFileHeader *)bt->map;
    size_t pages = fh->page_count;
    if (pages < 2 || pages > bt->map_size / ps) {
        bt_note_damage();
        errno = EUCLEAN;
        return -1;
    }
    size_t target = (pages + n) * ps;
    if (target <= bt->reserved) return 0;
    if (target > bt->map_size && bt_grow(bt, target) != 0) return -1;

    /* Existing pages can have holes: a large header page is only partly
       written, and a backup copy keeps data extents only. They hold data, so
       only fallocate may touch them, never zero-fill. */
    if (bt->reserved == 0 && bt_falloc(bt->fd, 0, (off_t)(pages * ps)) < 0)
        return -1;

    size_t to = (target + BT_RESERVE_STEP - 1) / BT_RESERVE_STEP * BT_RESERVE_STEP;
    if (to > bt->map_size) to = bt->map_size;
    if (bt_reserve_fd(bt->fd, (off_t)(pages * ps), (off_t)to) != 0) return -1;
    bt->reserved = to;
    if (bt->slot >= 0) bt_cache[bt->slot].reserved = to;
    return 0;
}

static int bt_create_shard_file(const char *path) {
    struct stat st;
    if (stat(path, &st) == 0) return 0;
    if (errno != ENOENT) return -1;

    char parent[PATH_MAX];
    if (parent_dir_copy(path, parent, sizeof(parent)) != 0) return -1;
    mkdirp(parent);

    size_t init_size = (size_t)bt_page_size * 2;
    uint8_t *img = calloc(1, init_size);
    if (!img) { errno = ENOMEM; return -1; }
    bt_init_file(img);

    char tmp[PATH_MAX];
    int fd = -1;
    for (int attempt = 0; attempt < 8 && fd < 0; attempt++) {
        uint32_t n = atomic_fetch_add_explicit(&g_bt_create_seq, 1,
                                               memory_order_relaxed);
        int len = snprintf(tmp, sizeof(tmp), "%s.new.%d.%u", path,
                           (int)getpid(), (unsigned)n);
        if (len < 0 || (size_t)len >= sizeof(tmp)) {
            free(img); errno = ENAMETOOLONG; return -1;
        }
        fd = open(tmp, O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
        if (fd < 0 && errno != EEXIST) {
            int e = errno;
            LOG_ERROR(LOG_SUB_BTREE, "bt_create_shard_file %s: open temp failed: %s", path, strerror(e));
            free(img); errno = e; return -1;
        }
    }
    if (fd < 0) { free(img); errno = EEXIST; return -1; }

    int e = 0;
    size_t done = 0;
    while (done < init_size) {
        ssize_t w = pwrite(fd, img + done, init_size - done, (off_t)done);
        if (w < 0) { if (errno == EINTR) continue; e = errno; break; }
        done += (size_t)w;
    }
    free(img);
    if (!e && shard_fsync(fd) != 0) e = errno;
    if (close(fd) != 0 && !e) e = errno;
    if (e) {
        LOG_ERROR(LOG_SUB_BTREE, "bt_create_shard_file %s: write/fsync temp failed: %s", path, strerror(e));
        unlink(tmp);
        errno = e;
        return -1;
    }
#ifdef TEST_BUILD
    atomic_fetch_add_explicit(&g_bt_shard_creates, 1, memory_order_acq_rel);
#endif

    int published = 0;
    if (link(tmp, path) == 0) {
        published = 1;
        unlink(tmp);
    } else if (errno == EEXIST) {
        unlink(tmp);                       /* another creator won: adopt */
    } else if (errno == EPERM || errno == ENOTSUP || errno == EOPNOTSUPP ||
               errno == EXDEV) {
        /* No hard links here: publish with a rename that refuses to replace an
           existing file, so a lost race adopts the winner's shard instead of
           clobbering a shard another writer already cached and wrote to.
           Without such a rename the create fails closed. */
        int rr = bt_rename_noreplace(tmp, path);
        if (rr == 0) {
            published = 1;
        } else if (errno == EEXIST) {
            unlink(tmp);
        } else {
            e = errno;
            unlink(tmp);
            LOG_ERROR(LOG_SUB_BTREE, "bt_create_shard_file %s: rename publish failed: %s", path, strerror(e));
            errno = e;
            return -1;
        }
    } else {
        e = errno;
        unlink(tmp);
        LOG_ERROR(LOG_SUB_BTREE, "bt_create_shard_file %s: link publish failed: %s", path, strerror(e));
        errno = e;
        return -1;
    }
    if (published && fsync_parent_dir(path) != 0)
        LOG_WARN(LOG_SUB_BTREE, "bt_create_shard_file %s: parent directory fsync failed: %s", path, strerror(errno));
    return 0;
}

/* Open an EXISTING shard file and mmap MAP_SHARED. Returns 0 on success and
   fills *out_fd, *out_map, *out_size; -1 on failure (errno set). Never
   creates and never initialises: a size-0 or magic-0 shard is damage and is
   EINVAL for readers and writers alike. The one exception is `init_temp`,
   used only for the private mkstemp temps of the bulk/stream builders
   (bt_rebuild_temp_path), which arrive as a 0-size file and are sized and
   stamped here. Absent files are ENOENT (a reader treats that as an empty
   lazily-created shard). */
static int bt_open_file_ex(const char *path, int writer, int init_temp,
                           int *out_fd, uint8_t **out_map, size_t *out_size) {
    int fd = open(path, O_RDWR);
    if (fd < 0) {
        /* Logging runs localtime_r/strftime and may clobber errno; the
           reader's ENOENT=absent rule needs it exact. */
        int open_errno = errno;
        if (!writer && open_errno == ENOENT)
            LOG_DEBUG(LOG_SUB_BTREE, "bt_open_file %s: open failed (writer=0): %s", path, strerror(open_errno));
        else
            LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: open failed (writer=%d): %s", path, writer, strerror(open_errno));
        errno = open_errno;
        return -1;
    }

    struct stat st;
    if (fstat(fd, &st) < 0) {
        int e = errno;
        LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: fstat failed: %s", path, strerror(e));
        close(fd); errno = e; return -1;
    }

    int fresh = 0;
    size_t sz;
    if (st.st_size == 0) {
        if (!init_temp) {
            /* Shards are created atomically (bt_create_shard_file), so a
               zero-size shard is damage, not a creator mid-flight. */
            LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: zero-size shard (damaged) — run `./shard-db reindex`", path);
            close(fd);
            errno = EINVAL;
            return -1;
        }
        size_t init_size = (size_t)bt_page_size * 2;
        if (ftruncate(fd, init_size) < 0) {
            int e = errno;
            LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: ftruncate to %zu failed: %s", path, init_size, strerror(e));
            close(fd); errno = e; return -1;
        }
        if (bt_reserve_fd(fd, 0, (off_t)init_size) != 0) {
            int e = errno;
            close(fd); errno = e; return -1;
        }
        sz = init_size;
        fresh = 1;
    } else {
        sz = (size_t)st.st_size;
    }

    uint8_t *map = mmap(NULL, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (map == MAP_FAILED) {
        int e = errno;
        LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: mmap(%zu) failed: %s", path, sz, strerror(e));
        close(fd); errno = e; return -1;
    }
    madvise(map, sz, MADV_RANDOM);

    if (fresh) bt_init_file(map);
    else {
        /* Reject any non-current btree format. V1 was string-keyed; V2
           lacked prev_leaf + last_leaf_page; V3 ('BTRG') had value-only
           leaf sort and value-only internal-page separators. The current
           format ('BTRH', 2026.05.5+) adds (value, hash) leaf sort and
           hash-bearing internal-page separators — same on-disk leaf byte
           layout but the comparator + descent semantics differ. Operators
           upgrade by running `./shard-db reindex`, which rebuilds every
           object's btrees in the current format. A magic-0 header is
           damage too (creation is atomic, so no writer can be mid-stamp). */
        BtFileHeader *fh = (BtFileHeader *)map;
        if (fh->magic != BT_MAGIC) {
            const char *which = (fh->magic == BT_MAGIC_V1) ? "V1 (string-keyed)"
                              : (fh->magic == BT_MAGIC_V2) ? "V2 (no prev_leaf)"
                              : (fh->magic == BT_MAGIC_V3) ? "V3 (BTRG, value-only sort)"
                              : (fh->magic == 0) ? "zeroed (damaged)"
                              : "unknown";
            fprintf(stderr,
                "btree: rejecting %s format at %s — run `./shard-db reindex`\n",
                which, path);
            LOG_ERROR(LOG_SUB_BTREE, "bt_open_file %s: rejecting %s format — run `./shard-db reindex`", path, which);
            munmap(map, sz);
            close(fd);
            errno = EINVAL;   /* no failing syscall set it — classify exactly */
            return -1;
        }
    }

    *out_fd = fd;
    *out_map = map;
    *out_size = sz;
    return 0;
}

static int bt_open_file(const char *path, int writer,
                        int *out_fd, uint8_t **out_map, size_t *out_size) {
    return bt_open_file_ex(path, writer, 0, out_fd, out_map, out_size);
}

#ifdef TEST_BUILD
static pthread_mutex_t g_bt_test_writer_pending_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_bt_test_writer_pending_count;

static void bt_test_writer_pending_begin(void) {
    pthread_mutex_lock(&g_bt_test_writer_pending_lock);
    g_bt_test_writer_pending_count++;
    pthread_mutex_unlock(&g_bt_test_writer_pending_lock);
}

static void bt_test_writer_pending_end(void) {
    pthread_mutex_lock(&g_bt_test_writer_pending_lock);
    g_bt_test_writer_pending_count--;
    pthread_mutex_unlock(&g_bt_test_writer_pending_lock);
}

int btree_test_writer_pending_count(void) {
    pthread_mutex_lock(&g_bt_test_writer_pending_lock);
    int n = g_bt_test_writer_pending_count;
    pthread_mutex_unlock(&g_bt_test_writer_pending_lock);
    return n;
}

static pthread_mutex_t g_bt_test_reader_pending_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_bt_test_reader_pending_count;

static void bt_test_reader_pending_begin(void) {
    pthread_mutex_lock(&g_bt_test_reader_pending_lock);
    g_bt_test_reader_pending_count++;
    pthread_mutex_unlock(&g_bt_test_reader_pending_lock);
}

static void bt_test_reader_pending_end(void) {
    pthread_mutex_lock(&g_bt_test_reader_pending_lock);
    g_bt_test_reader_pending_count--;
    pthread_mutex_unlock(&g_bt_test_reader_pending_lock);
}

int btree_test_reader_pending_count(void) {
    pthread_mutex_lock(&g_bt_test_reader_pending_lock);
    int n = g_bt_test_reader_pending_count;
    pthread_mutex_unlock(&g_bt_test_reader_pending_lock);
    return n;
}
#endif

/* Publication contract (replaces the removed global publication gate):
   publication never holds a global lock and never blocks on a live target
   cache entry. A successful rename advances g_bt_publish_generation before
   publication returns. Cache entries record the generation at which their
   open inode was validated; the first acquire after a generation change
   compares the cached fd's (st_dev, st_ino) with the current path. A
   mismatched entry is retired non-blockingly when possible; otherwise that
   acquire opens the current path uncached. An acquire overlapping
   publication may finish on the old inode, but an acquire beginning after
   publication completes cannot. The only remaining lock order is
   bt_cache_lock -> per-entry rwlock (never the reverse). */

/* Non-blocking cache invalidation for `path`: detaches the entry only if
   nobody holds it. Returns 1 when detached, 0 when absent/busy, and -1 on a
   real cleanup error. Never waits on a cache-entry rwlock. */
static int btree_cache_invalidate_nowait(const char *path) {
    int rc = 0;
    pthread_mutex_lock(&bt_cache_lock);
    if (bt_cache) {
        int found = 0;
        int slot = bt_cache_probe(path, &found);
        if (found && slot >= 0) {
            int fd = -1;
            uint8_t *map = NULL;
            size_t map_size = 0;
            rc = bt_cache_evict_slot(slot, CACHE_DROP_DISCARD, 0,
                                     &fd, &map, &map_size);
            pthread_mutex_unlock(&bt_cache_lock);
            if (rc == BT_EVICT_DETACHED) bt_dispose_mapping(fd, map, map_size);
            /* Map internal codes to the documented 1/0/-1 contract. */
            return rc == BT_EVICT_DETACHED ? 1 : 0;
        }
    }
    pthread_mutex_unlock(&bt_cache_lock);
    return rc;
}

/* Acquire a btree handle. writer=0 takes rdlock, writer=1 takes wrlock; a
   writer on an ABSENT shard first creates it atomically
   (bt_create_shard_file, outside the table lock). `init_temp` (private
   mkstemp temps of the bulk/stream builders only, via bt_acquire_init_temp)
   instead sizes and stamps the 0-size temp file in bt_open_file_ex. On cache pressure we
   evict the least-recently-used slot; if the cache isn't initialised or
   eviction can't free a slot, we fall back to an uncached mapping (slot=-1,
   no rwlock) — MAP_SHARED keeps duplicate mappings byte-coherent, but concurrent uncached writers do not get the cache's rwlock serialization; that accepted cache-pressure hazard is unchanged here. */
static int bt_acquire_impl(BtFile *bt, const char *path, int writer,
                           int init_temp) {
    bt->slot = -1;
    bt->writer = writer;
    bt->fd = -1;
    bt->map = NULL;
    bt->map_size = 0;
    bt->reserved = 0;
    bt->flag_heal = 0;
    int recached_retries = 0;   /* survives the goto: bounds the re-probe loop */

    if (!init_temp && bt_hook_blocked && !bt_tl_suppress && bt_hook_blocked(path)) {
        errno = EUCLEAN;
        return -1;
    }

retry_bt_acquire:
    if (!bt_cache) {
        if (writer) {
            errno = ENODEV;
            return -1;
        }
        /* Read-only cache-disabled fallback: direct mmap, no locking. */
        return bt_open_file_ex(path, writer, 0, &bt->fd, &bt->map,
                               &bt->map_size);
    }

    /* Verify-and-retry on cache hit: between dropping bt_cache_lock and
       acquiring the per-entry rwlock, another thread can call
       bt_cache_drop_slot (under bt_cache_lock) to evict our slot and
       reuse it for a different path. We'd then lock the rwlock for the
       right slot but read the wrong file's fd/map. Re-check `used` and
       `path` under the rwlock; if mismatched, release and re-probe.
       Bounded retry so a pathologically thrashing cache can't loop forever —
       past the cap we fall through to the cache-miss path which serves the
       request via a fresh mapping (correctness preserved; the duplicate
       MAP_SHARED is coherent and the orphan eventually LRU-evicts). */
    int retries = 0;
    int found = 0;
    int slot = -1;
    pthread_mutex_lock(&bt_cache_lock);
    while (1) {
        slot = bt_cache_probe(path, &found);
        if (!found) break;

        bt_cache[slot].last_access = __atomic_add_fetch(&bt_cache_clock, 1, __ATOMIC_RELAXED);
        pthread_rwlock_t *lock = &bt_cache[slot].rwlock;
        pthread_mutex_unlock(&bt_cache_lock);
#ifdef TEST_BUILD
        if (writer) {
            bt_test_writer_pending_begin();
            pthread_rwlock_wrlock(lock);
            bt_test_writer_pending_end();
        } else {
            bt_test_reader_pending_begin();
            pthread_rwlock_rdlock(lock);
            bt_test_reader_pending_end();
        }
#else
        if (writer) pthread_rwlock_wrlock(lock);
        else        pthread_rwlock_rdlock(lock);
#endif
        BtCacheEntry *e = &bt_cache[slot];
        if (e->used == BT_CACHE_LIVE && strcmp(e->path, path) == 0) {
            /* Confirmed cache hit. Two things going on:
               1. The per-entry rwlock stays held across this return by
                  design — bt_release() is the matched unlock (see btree.c:559).
                  bt_cache_lock was already released above, so the only
                  outstanding lock is the rwlock, the caller's to drop.
                  coverity[missing_unlock] rwlock handoff to caller is intentional
               2. Coverity ATOMICITY worries that `slot` was chosen lock-free
                  and another thread could re-target it. The verify-retry
                  loop above already eliminates the evict-during-rwlock-wait
                  window (e->used + e->path re-checked under rwlock); during
                  the rwlock hold, bt_cache_drop_slot assumes no rwlock
                  holder (its contract; LRU picks oldest last_access and we
                  just bumped to current clock at line 466, so we won't be
                  selected as victim).
                  coverity[atomicity] slot stability guaranteed by rwlock + verify */
            uint64_t current_generation = atomic_load_explicit(
                &g_bt_publish_generation, memory_order_acquire);
            uint64_t validated_generation = atomic_load_explicit(
                &e->validated_publish_generation, memory_order_acquire);
            if (validated_generation != current_generation) {
                /* A publication completed since this entry was validated. If
                   the cached inode is still the current path's inode, the
                   entry is valid for the new generation; otherwise it is
                   stale — retire it non-blockingly, or serve this acquire
                   from a fresh open of the current path. */
                if (!durability_same_open_inode(e->fd, path)) {
                    pthread_rwlock_unlock(lock);
                    if (btree_cache_invalidate_nowait(path) > 0)
                        goto retry_bt_acquire;
                    bt->slot = -1;
                    /* No creation here: a writer on a path that vanished
                       gets ENOENT (the miss path creates absent shards). */
                    return bt_open_file_ex(path, writer, init_temp, &bt->fd,
                                           &bt->map, &bt->map_size);
                }
                atomic_store_explicit(&e->validated_publish_generation,
                                      current_generation, memory_order_release);
            }
            __atomic_add_fetch(&g_bt_cache_hits, 1, __ATOMIC_RELAXED);
            bt->slot = slot;
            bt->fd = e->fd;
            bt->map = e->map;
            bt->map_size = e->map_size;
            bt->reserved = e->reserved;
            return 0;
        }

        /* Slot was evicted+reused while we were blocked on the rwlock. */
        pthread_rwlock_unlock(lock);
        if (++retries >= 4) {
            /* Fall through to cache-miss path with the table lock re-acquired. */
            slot = -1;
            found = 0;
            pthread_mutex_lock(&bt_cache_lock);
            break;
        }
        pthread_mutex_lock(&bt_cache_lock);
    }

    __atomic_add_fetch(&g_bt_cache_misses, 1, __ATOMIC_RELAXED);

    int fd;
    uint8_t *map;
    size_t sz;
    /* Capture the publication generation immediately before opening the
       pathname — not at cache-install time. A reader can open the old
       inode, lose the race to rename, and install only afterwards;
       loading the generation at install would falsely bless that old
       inode as current. */
    uint64_t opened_generation = 0;
    if (!writer) {
        /* Readers: open+mmap OUTSIDE the table lock so parallel cold-cache
           index fan-out doesn't serialize on syscalls. Readers never
           create the file. Writers open+mmap under the lock (install
           serialisation) but any creation happens before, outside it. */
        pthread_mutex_unlock(&bt_cache_lock);
        opened_generation = atomic_load_explicit(&g_bt_publish_generation,
                                                 memory_order_acquire);
        if (bt_open_file(path, 0, &fd, &map, &sz) < 0) return -1;
        pthread_mutex_lock(&bt_cache_lock);
        int refound = 0;
        slot = bt_cache_probe(path, &refound);
        if (refound) {
            /* Lost the install race: another thread cached this path while
               we were opening. Serve our fresh mapping uncached — duplicate
               MAP_SHARED of the same file is coherent (same accepted
               tradeoff as the cache-full fallback below); bt_release will
               munmap+close it. */
            pthread_mutex_unlock(&bt_cache_lock);
            bt->slot = -1;
            bt->fd = fd;
            bt->map = map;
            bt->map_size = sz;
            return 0;
        }
    } else {
        if (!init_temp) {
            /* Cache-miss path only (a hit never reaches here): make sure
               the shard exists and is fully initialised. The helper stats
               first, so an existing shard costs one stat and no temp or
               fsync work. It runs with the table lock RELEASED, so the
               pre-unlock slot/found are stale: re-probe, and if another
               thread cached the path meanwhile, unlock (the label
               re-locks) and take the hit path. */
            pthread_mutex_unlock(&bt_cache_lock);
            if (bt_create_shard_file(path) != 0) return -1;
            pthread_mutex_lock(&bt_cache_lock);
            int refound_w = 0;
            slot = bt_cache_probe(path, &refound_w);
            if (refound_w) {
                pthread_mutex_unlock(&bt_cache_lock);
                if (++recached_retries > 64) { errno = EAGAIN; return -1; }
                goto retry_bt_acquire;
            }
        }
        opened_generation = atomic_load_explicit(&g_bt_publish_generation,
                                                 memory_order_acquire);
        if (bt_open_file_ex(path, 1, init_temp, &fd, &map, &sz) < 0) {
            pthread_mutex_unlock(&bt_cache_lock);
            return -1;
        }
    }

    int vic_fd = -1; uint8_t *vic_map = NULL; size_t vic_sz = 0;

    /* Evict LRU when over half-full or the probe couldn't find an empty
       slot. Failed dirty syncs retain their entry and drive selection of a
       different candidate. */
    if (slot < 0 || bt_cache_count >= bt_cache_slots / 2) {
        slot = -1;
        int first_error = 0;
        int wait_candidate = -1;
        uint64_t floor_ts = 0;
        for (int attempt = 0; attempt < bt_cache_slots; attempt++) {
            int lru = -1;
            uint64_t oldest = UINT64_MAX;
            for (int i = 0; i < bt_cache_slots; i++) {
                if (bt_cache[i].used == BT_CACHE_LIVE && bt_cache[i].last_access >= floor_ts &&
                    bt_cache[i].last_access < oldest) {
                    oldest = bt_cache[i].last_access;
                    lru = i;
                }
            }
            if (lru < 0) break; /* no more candidates at all */
            int drop_rc = bt_cache_evict_slot(lru, CACHE_DROP_EVICT, 0,
                                              &vic_fd, &vic_map, &vic_sz);
            if (drop_rc == BT_EVICT_DETACHED) {
                slot = lru;
                break;
            }
            if (drop_rc < 0 && first_error == 0) first_error = errno;
            if (drop_rc == BT_EVICT_BUSY && wait_candidate < 0) wait_candidate = lru;
            /* BT_EVICT_ABSENT: already evicted; scan bumped floor_ts above. */
            floor_ts = oldest + 1;
        }
        if (slot < 0 && writer && wait_candidate >= 0) {
            int drop_rc = bt_cache_evict_slot(wait_candidate,
                                              CACHE_DROP_EVICT, 1,
                                              &vic_fd, &vic_map, &vic_sz);
            if (drop_rc == BT_EVICT_DETACHED) slot = wait_candidate;
            else if (drop_rc < 0 && first_error == 0) first_error = errno;
            else if (drop_rc == BT_EVICT_BUSY) first_error = 0;
        }
        if (slot < 0 && writer && first_error != 0) {
            pthread_mutex_unlock(&bt_cache_lock);
            bt_dispose_mapping(vic_fd, vic_map, vic_sz);
            bt_dispose_mapping(fd, map, sz);
            errno = first_error;
            return -1;
        }
    }

    if (slot < 0) {
        pthread_mutex_unlock(&bt_cache_lock);
        bt_dispose_mapping(vic_fd, vic_map, vic_sz);
        if (writer) {
            bt_dispose_mapping(fd, map, sz);
            goto retry_bt_acquire;
        }
        /* Cache truly full — read-only callers may serve uncached. */
        bt->slot = -1;
        bt->fd = fd;
        bt->map = map;
        bt->map_size = sz;
        return 0;
    }

    BtCacheEntry *e = &bt_cache[slot];
    strncpy(e->path, path, PATH_MAX - 1);
    e->path[PATH_MAX - 1] = '\0';
    e->fd = fd;
    e->map = map;
    e->map_size = sz;
    e->reserved = 0;
    atomic_store_explicit(&e->dirty, 0, memory_order_relaxed);
    atomic_store_explicit(&e->dirty_since_ms, 0, memory_order_relaxed);
    atomic_store_explicit(&e->validated_publish_generation,
                          opened_generation, memory_order_release);
    /* RELEASE publish: the verifier's acquire-load of `used` (bt_acquire_
       impl's hit path, under the entry rdlock) must happen-after these
       field writes, or the path/fd/map reads race the install (TSan
       flagged exactly that — kfcache's install already publishes with
       release). */
    atomic_store_explicit(&e->used, BT_CACHE_LIVE, memory_order_release);
    e->last_access = __atomic_add_fetch(&bt_cache_clock, 1, __ATOMIC_RELAXED);
    bt_cache_count++;
    pthread_rwlock_t *lock = &e->rwlock;
    pthread_mutex_unlock(&bt_cache_lock);
    bt_dispose_mapping(vic_fd, vic_map, vic_sz);

    /* Take the per-entry rwlock AFTER releasing the table mutex — same
       M0-then-M1 ordering as the cache-hit path above, so a per-entry
       rwlock never nests inside bt_cache_lock. A caller can park a rwlock
       across a long-lived handle (e.g. BtRangeIter) and separately need
       bt_cache_lock for an unrelated slot; nesting the other way risks a
       lock-order inversion against that. Verify-and-retry exactly like the
       hit path handles the resulting window where a concurrent evictor can
       steal this slot before we lock it. */
#ifdef TEST_BUILD
    if (writer) {
        bt_test_writer_pending_begin();
        pthread_rwlock_wrlock(lock);
        bt_test_writer_pending_end();
    } else {
        bt_test_reader_pending_begin();
        pthread_rwlock_rdlock(lock);
        bt_test_reader_pending_end();
    }
#else
    if (writer) pthread_rwlock_wrlock(lock);
    else        pthread_rwlock_rdlock(lock);
#endif
    if (e->used != BT_CACHE_LIVE || strcmp(e->path, path) != 0 ||
        e->fd != fd || e->map != map || e->map_size != sz) {
        /* Stolen by a concurrent evictor, including an eviction followed by
           a reopen of the same pathname. Path equality alone is not an
           ownership check: the evictor owns disposing the original fd/map,
           while this handoff must retry with the slot's current identity. */
        pthread_rwlock_unlock(lock);
        goto retry_bt_acquire;
    }

    bt->slot = slot;
    bt->fd = fd;
    bt->map = map;
    bt->map_size = sz;
    /* Same lock-handoff contract as the cache-hit return at btree.c:481 —
       rwlock stays held; bt_release() is the matched unlock.
       coverity[missing_unlock] rwlock handoff to caller is intentional */
    return 0;
}

/* Public/private acquire name — direct call into the implementation. The
   removed global publication gate used to wrap this; cache visibility is
   now enforced by the publication generation + inode validation described
   above bt_acquire_impl. */
static int bt_acquire(BtFile *bt, const char *path, int writer) {
    return bt_acquire_impl(bt, path, writer, 0);
}

/* Writer acquire of a private mkstemp temp (bt_rebuild_temp_path): sizes and
   stamps the 0-size file. Only btree_bulk_build_locked and
   bt_stream_build_open call this; ordinary shard paths never do. */
static int bt_acquire_init_temp(BtFile *bt, const char *tmp_path) {
    return bt_acquire_impl(bt, tmp_path, 1, 1);
}

static void bt_release(BtFile *bt) {
    char flag_path[PATH_MAX];
    flag_path[0] = '\0';
    if (bt->flag_heal && bt->slot >= 0)
        snprintf(flag_path, sizeof(flag_path), "%s", bt_cache[bt->slot].path);
    if (bt->slot >= 0) {
        if (bt->writer) {
            BtCacheEntry *e = &bt_cache[bt->slot];
            /* Propagate any grow-time remap back into the cache entry so the
               next reader picks up the new mapping. Safe: we hold wrlock. */
            e->map = bt->map;
            e->map_size = bt->map_size;
            e->reserved = bt->reserved;
            durability_mark_dirty(&e->dirty, &e->dirty_since_ms);
        }
        pthread_rwlock_unlock(&bt_cache[bt->slot].rwlock);
    } else {
        /* Uncached fallback — manage manually. */
        if (bt->map && bt->map != MAP_FAILED) munmap(bt->map, bt->map_size);
        if (bt->fd >= 0) close(bt->fd);
    }
    bt->map = NULL;
    bt->fd = -1;
    bt->slot = -1;
    bt->flag_heal = 0;
    if (flag_path[0]) bt_fault_flag(flag_path);
}

/* Reader acquire for a lazily-created shard file. Index shards come into
   being only when the first writer routes an entry to them, so a shard
   nothing ever routed to has NO file: open() fails with ENOENT and the
   shard is legitimately empty — never a failure of an existing shard.
   Returns 1 = acquired (pair with bt_release), 0 = absent (nothing to
   release), -1 = real failure (errno set). Exact only because
   bt_open_file sets errno itself at its two non-syscall rejection sites:
   a stale ENOENT from an earlier call cannot pass an uninitialized or
   foreign-format file off as absent. */
static int bt_acquire_shard_reader(BtFile *bt, const char *path) {
    if (bt_acquire(bt, path, 0) == 0) return 1;
    return errno == ENOENT ? 0 : -1;
}

#ifdef TEST_BUILD
void *btree_test_hold_rdlock(void *arg) {
    BtTestHoldRdlockArgs *a = arg;
    g_db = a->db;
    BtFile bt;
    atomic_store(a->attempted, 1);
    if (bt_acquire(&bt, a->path, 0) != 0) return NULL;
    atomic_store(a->acquired, 1);
    while (!atomic_load(a->release)) usleep(1000);
    bt_release(&bt);
    return NULL;
}
#endif

int bt_cache_stats(int *used_slots, int *total_slots, size_t *total_bytes) {
    int used = 0;
    size_t bytes = 0;
    pthread_mutex_lock(&bt_cache_lock);
    if (bt_cache) {
        for (int i = 0; i < bt_cache_slots; i++) {
            if (bt_cache[i].used && bt_cache[i].map) {
                used++;
                bytes += bt_cache[i].map_size;
            }
        }
    }
    if (used_slots)  *used_slots  = used;
    if (total_slots) *total_slots = bt_cache_slots;
    if (total_bytes) *total_bytes = bytes;
    pthread_mutex_unlock(&bt_cache_lock);
    return 0;
}

/* Drop any cache entry for `path`. Used by remove-index before unlink so the
   next acquirer reopens. With the unified MAP_SHARED + rwlock model this is
   no longer needed for write/read coherence (writers and readers share one
   live mapping); invalidate is only required for filesystem operations like
   unlink that need the cached fd/mmap released. Same hazard tradeoff as
   bt_cache_drop_slot: admin paths (remove-index) are already serialized via
   the per-object rwlock so concurrent traffic to this index doesn't happen
   in practice. */
void btree_cache_invalidate(const char *path) {
    pthread_mutex_lock(&bt_cache_lock);
    if (bt_cache) {
        int found = 0;
        int slot = bt_cache_probe(path, &found);
        if (found) bt_cache_drop_slot(slot, CACHE_DROP_DISCARD);
    }
    pthread_mutex_unlock(&bt_cache_lock);
}

/* Get page pointer */
static inline uint8_t *bt_page(BtFile *bt, uint32_t page_id) {
    if (__builtin_expect(((size_t)page_id + 1) * (size_t)bt_page_size > bt->map_size, 0)) {
        /* A child/next-leaf pointer from the file names a page that is not in
           the mapping. Hand back an empty leaf so the walk ends; the entry
           point reports EUCLEAN. */
        static __thread uint8_t *safe;
        static __thread size_t safe_sz;
        if (!safe || safe_sz != (size_t)bt_page_size) {
            free(safe);
            safe = calloc(1, (size_t)bt_page_size);
            safe_sz = safe ? (size_t)bt_page_size : 0;
            if (!safe) abort();
        }
        memset(safe, 0, (size_t)bt_page_size);
        ((BtPageHeader *)safe)->page_type = 1;
        ((BtPageHeader *)safe)->data_end = (uint32_t)bt_page_size;
        bt_note_damage();
        return safe;
    }
    return bt->map + (size_t)page_id * bt_page_size;
}

/* Hop bound for descents and leaf-chain scans: a cyclic child/next_leaf
   pointer inside the mapping must end the walk, not spin under the rdlock
   (which would also block the healer's objlock_wrlock). Height plus chain
   length cannot exceed page_count + a small slack. Trips as damage. */
#define BT_HOP_LIMIT(bt) (((BtFileHeader *)(bt)->map)->page_count + 64u)
#define BT_HOP_TRIPPED(bt, hops) \
    (__builtin_expect(++(hops) > BT_HOP_LIMIT(bt), 0) ? (bt_note_damage(), 1) : 0)

/* Allocate a new page. Returns page_id. Grows file in chunks to avoid per-page remap.
   When the file grows we munmap+remap; the caller holds wrlock on the cache slot
   so no concurrent reader is dereferencing the old map, and we update the cache
   entry's map/map_size in place so the next acquirer (waiting on the rwlock)
   picks up the new mapping. */
/* Hands out a page bt_reserve_pages has already given disk blocks; never
   grows the file. 0 = failed (errno set). */
static uint32_t bt_alloc_page(BtFile *bt) {
    BtFileHeader *fh = (BtFileHeader *)bt->map;
    uint32_t new_id = fh->page_count;
    size_t needed = (size_t)(new_id + 1) * bt_page_size;

    if (needed > bt->reserved) {
#ifdef TEST_BUILD
        assert(!"bt_alloc_page without a reservation");
#endif
        if (bt_reserve_pages(bt, 1) != 0) return 0;
        fh = (BtFileHeader *)bt->map;
    }

    fh->page_count = new_id + 1;

    uint8_t *pg = bt_page(bt, new_id);
    memset(pg, 0, bt_page_size);
    return new_id;
}

/* ========== Page insert / remove ========== */

/* LeafRec: materialized leaf entry used during page rebuild. */
typedef struct {
    const char *value;
    size_t vlen;
    const uint8_t *hash;
} LeafRec;

/* Rewrite a leaf page in place from a materialized record array.
   Preserves page_type=leaf, next_leaf, and prev_leaf; resets count/
   data_end/slots. Returns 0 on success, -1 if the records don't fit. */
static int leaf_rebuild(uint8_t *page, LeafRec *recs, int count) {
    BtPageHeader *ph = (BtPageHeader *)page;
    uint32_t next_leaf = ph->next_leaf;
    uint32_t prev_leaf = ph->prev_leaf;
    int K = BT_LEAF_RESTART_K;

    /* Pre-compute encoded size to validate fit. */
    size_t data_bytes = 0;
    for (int i = 0; i < count; i++) {
        size_t suffix_len;
        if ((i & (K - 1)) == 0) {
            suffix_len = recs[i].vlen;
        } else {
            size_t p = common_prefix_len(recs[i - 1].value, recs[i - 1].vlen,
                                         recs[i].value, recs[i].vlen);
            suffix_len = recs[i].vlen - p;
        }
        data_bytes += leaf_entry_bytes(suffix_len);
    }
    size_t slots_end = sizeof(BtPageHeader) + (size_t)count * sizeof(uint16_t);
    if (slots_end + data_bytes > (size_t)bt_page_size) {
        LOG_ERROR(LOG_SUB_BTREE, "leaf_rebuild: %d records need %zu bytes, page holds %d (slots_end=%zu) — overflow", count, data_bytes, bt_page_size, slots_end);
        return -1;
    }

    ph->page_type = 1;
    ph->count = 0;
    ph->next_leaf = next_leaf;
    ph->prev_leaf = prev_leaf;
    ph->data_end = bt_page_size;

    uint16_t *slots = page_slots(page);
    for (int i = 0; i < count; i++) {
#ifdef TEST_BUILD
        if (g_bt_compacting && i > 0 && i == count / 2) BT_EXIT_POINT(4);
#endif
        uint8_t prefix_len = 0;
        const char *suffix = recs[i].value;
        size_t suffix_len = recs[i].vlen;
        if ((i & (K - 1)) != 0) {
            size_t p = common_prefix_len(recs[i - 1].value, recs[i - 1].vlen,
                                         recs[i].value, recs[i].vlen);
            prefix_len = (uint8_t)p;
            suffix = recs[i].value + p;
            suffix_len = recs[i].vlen - p;
        }
        size_t entry_bytes = leaf_entry_bytes(suffix_len);
        ph->data_end -= entry_bytes;
        uint8_t *e = page + ph->data_end;
        uint16_t dlen = (uint16_t)(1 + suffix_len + BT_HASH_SIZE);
        bt_store_u16(e, dlen);
        e[2] = prefix_len;
        memcpy(e + 3, suffix, suffix_len);
        memcpy(e + 3 + suffix_len, recs[i].hash, BT_HASH_SIZE);
        slots[i] = ph->data_end;
        ph->count++;
    }
    return 0;
}

/* Fast append-only leaf write: uses running last-key state. O(1), no decode.
   Returns 0 success, -1 if no space. */
static int leaf_append(uint8_t *page, const char *value, size_t vlen,
                       const uint8_t *hash, char *last_key, size_t *last_key_len) {
    BtPageHeader *ph = (BtPageHeader *)page;
    int i = ph->count;

    uint8_t prefix_len = 0;
    const char *suffix = value;
    size_t suffix_len = vlen;
    if ((i & (BT_LEAF_RESTART_K - 1)) != 0) {
        size_t p = common_prefix_len(last_key, *last_key_len, value, vlen);
        prefix_len = (uint8_t)p;
        suffix = value + p;
        suffix_len = vlen - p;
    }
    size_t entry_bytes = leaf_entry_bytes(suffix_len);
    size_t needed = entry_bytes + sizeof(uint16_t);
    if (page_free_space(page) < needed) return -1;

    ph->data_end -= entry_bytes;
    uint8_t *e = page + ph->data_end;
    uint16_t dlen = (uint16_t)(1 + suffix_len + BT_HASH_SIZE);
    bt_store_u16(e, dlen);
    e[2] = prefix_len;
    memcpy(e + 3, suffix, suffix_len);
    memcpy(e + 3 + suffix_len, hash, BT_HASH_SIZE);
    page_slots(page)[i] = ph->data_end;
    ph->count++;

    memcpy(last_key, value, vlen);
    *last_key_len = vlen;
    return 0;
}

/* Decode the value bytes stored at physical slot `slot_idx` into out_buf.
   Walks the prefix chain forward from the nearest anchor (≤ K = 16 entries).
   Returns 0 on success, -1 if slot_idx is out of range. Works on tombstoned
   entries too — the bytes are still encoded; we just ignore the tomb flag. */
static int leaf_decode_value_at(uint8_t *page, int slot_idx,
                                char *out_buf, size_t *out_len) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (slot_idx < 0 || slot_idx >= (int)ph->count) {
        LOG_ERROR(LOG_SUB_BTREE, "leaf_decode_value_at: slot_idx=%d out of range [0,%u)", slot_idx, ph->count);
        return -1;
    }
    int anchor = slot_idx & ~(BT_LEAF_RESTART_K - 1);
    char buf[BT_MAX_VAL_LEN]; size_t blen = 0;
    for (int s = anchor; s <= slot_idx; s++) {
        uint8_t *e = page_entry(page, s);
        uint8_t prefix_len = leaf_entry_prefix_len(e);
        size_t  suffix_len = leaf_entry_suffix_len(e);
        if ((s & (BT_LEAF_RESTART_K - 1)) == 0) {
            blen = suffix_len;
            if (blen > BT_MAX_VAL_LEN) blen = BT_MAX_VAL_LEN;
            memcpy(buf, leaf_entry_suffix(e), blen);
        } else {
            size_t klen = (size_t)prefix_len + suffix_len;
            if (prefix_len > blen || klen > BT_MAX_VAL_LEN) {
                /* Damaged chain: the suffix would overflow buf (or the prefix
                   reaches past the previous key). Clamp and report. */
                bt_note_damage();
                if (prefix_len > blen) prefix_len = (uint8_t)blen;
                /* prefix_len <= 255 < BT_MAX_VAL_LEN, so this cannot underflow. */
                if ((size_t)prefix_len + suffix_len > BT_MAX_VAL_LEN)
                    suffix_len = BT_MAX_VAL_LEN - prefix_len;
                klen = (size_t)prefix_len + suffix_len;
            }
            memcpy(buf + prefix_len, leaf_entry_suffix(e), suffix_len);
            blen = klen;
        }
    }
    memcpy(out_buf, buf, blen);
    *out_len = blen;
    return 0;
}

/* Rewrite a leaf page tightly using the existing slot directory. Walks live
   entries via leaf_iter (drops tombstones), then re-encodes via leaf_rebuild.
   Used by the in-place insert path when free_space + dead_bytes is just
   enough to fit the new entry but free_space alone isn't.

   Byte-identical to what leaf_rebuild produces from the same record set
   on a fresh insert sequence. dead_bytes is reset to 0. */
/* Scratch allocation failed: distinct from -1 ("no room, split") so the
   insert path reports ENOMEM instead of splitting a page that has space. */
#define PAGE_ERR_NOMEM (-2)

static int page_leaf_compact(uint8_t *page) {
    BtPageHeader *ph = (BtPageHeader *)page;
    size_t cap = leaf_max_entries();
    if (cap == 0) { errno = ENOMEM; return PAGE_ERR_NOMEM; }
    LeafRec *recs = malloc(cap * sizeof(*recs));
    char    *buf  = malloc(cap * BT_MAX_VAL_LEN);
    uint8_t *hashbuf = malloc(cap * BT_HASH_SIZE);
    if (!recs || !buf || !hashbuf) {
        free(recs); free(buf); free(hashbuf);
        errno = ENOMEM;
        return PAGE_ERR_NOMEM;
    }
    size_t mm_bytes = cap * (sizeof(*recs) + BT_MAX_VAL_LEN + BT_HASH_SIZE);
    BT_MM_ADD(mm_bytes);

    LeafIter it; leaf_iter_init(&it, page);
    char *p = buf; uint8_t *h = hashbuf;
    int dst = 0;
    int overflow = 0;
    while (leaf_iter_next(&it)) {
        if ((size_t)dst >= cap) { overflow = 1; break; }
        memcpy(p, it.key_buf, it.key_len);
        memcpy(h, it.hash, BT_HASH_SIZE);
        recs[dst].value = p; recs[dst].vlen = it.key_len; recs[dst].hash = h;
        p += it.key_len; h += BT_HASH_SIZE; dst++;
    }
#ifdef TEST_BUILD
    g_bt_compacting = 1;
#endif
    int rc = overflow ? -1 : leaf_rebuild(page, recs, dst);
#ifdef TEST_BUILD
    g_bt_compacting = 0;
#endif
    if (rc == 0) ph->dead_bytes = 0;
    BT_MM_SUB(mm_bytes);
    free(recs); free(buf); free(hashbuf);
    return rc;
}

/* Space a leaf compaction would reclaim on top of page_free_space: every
   tombstoned slot's encoded entry bytes plus its slot-directory entry.
   Computed on demand; never added to ph->dead_bytes (dead_bytes tracks
   already-orphaned encoding bytes separately and is reset by compaction). */
static size_t page_leaf_tombstone_reclaimable(uint8_t *page) {
    BtPageHeader *ph = (BtPageHeader *)page;
    size_t bytes = 0;
    for (uint32_t i = 0; i < ph->count; i++) {
        uint8_t *e = page_entry(page, (int)i);
        if (leaf_entry_is_tomb(e))
            bytes += 2 + (size_t)entry_data_len(e) + sizeof(uint16_t);
    }
    return bytes;
}

/* Per-affected-slot patch: a slot in the NEW layout (after the shift) whose
   bytes need to be re-encoded. The new_slot indices are NOT contiguous —
   most slots between patches keep their old bytes and just shift in the
   slot directory. */
typedef struct {
    int      new_slot;            /* slot index in post-insertion layout */
    int      is_anchor;           /* 1 if (new_slot % K) == 0 */
    int      is_tomb;             /* preserves tombstone flag from source */
    char     val_buf[BT_MAX_VAL_LEN];
    size_t   val_len;
    char     pred_buf[BT_MAX_VAL_LEN];
    size_t   pred_len;            /* meaningful when !is_anchor */
    const uint8_t *hash;          /* points into the existing page or caller-supplied */
    int      src_old_slot;        /* -1 = inserted X; else old slot whose bytes become dead */
    /* Filled by the encoder. */
    uint8_t  prefix_len;
    size_t   suffix_len;
    size_t   entry_bytes;         /* 2 + 1 + suffix_len + 16 */
    uint16_t new_offset;          /* byte offset of new encoding within the page */
} LeafPatch;

/* Per-thread scratch for page_insert_at_leaf's patch and slot arrays: reused
   across calls instead of a ~33 KB (4 KiB pages) malloc/free per insert.
   Grown on demand to the page-size-derived need and kept for the thread's
   lifetime. Not shared across calls that overlap on one thread: the only
   nesting (the post-compaction retry) happens after the arrays are done with,
   and it re-borrows the same buffer from scratch. */
static __thread struct {
    LeafPatch *patches; size_t patch_cap;
    uint16_t  *slots;   size_t slot_cap;
} t_leaf_ins_scratch;

/* Thread-exit cleanup: the thread-local struct dies with the thread, so a
   pthread key destructor frees the arrays (otherwise they leak per worker). */
static pthread_key_t t_leaf_ins_key;
static pthread_once_t t_leaf_ins_once = PTHREAD_ONCE_INIT;
static void leaf_insert_scratch_free(void *unused) {
    (void)unused;
    free(t_leaf_ins_scratch.patches);
    free(t_leaf_ins_scratch.slots);
    memset(&t_leaf_ins_scratch, 0, sizeof(t_leaf_ins_scratch));
}
static void leaf_insert_scratch_key_init(void) {
    pthread_key_create(&t_leaf_ins_key, leaf_insert_scratch_free);
}

static int leaf_insert_scratch(size_t patch_cap, size_t slot_cap,
                               LeafPatch **patches, uint16_t **slots) {
    if (!t_leaf_ins_scratch.patches && !t_leaf_ins_scratch.slots) {
        pthread_once(&t_leaf_ins_once, leaf_insert_scratch_key_init);
        /* Any non-NULL value arms the destructor for this thread. */
        pthread_setspecific(t_leaf_ins_key, &t_leaf_ins_scratch);
    }
    if (t_leaf_ins_scratch.patch_cap < patch_cap) {
        LeafPatch *np = realloc(t_leaf_ins_scratch.patches, patch_cap * sizeof(*np));
        if (!np) return -1;
        t_leaf_ins_scratch.patches = np;
        t_leaf_ins_scratch.patch_cap = patch_cap;
    }
    if (t_leaf_ins_scratch.slot_cap < slot_cap) {
        uint16_t *ns = realloc(t_leaf_ins_scratch.slots, slot_cap * sizeof(*ns));
        if (!ns) return -1;
        t_leaf_ins_scratch.slots = ns;
        t_leaf_ins_scratch.slot_cap = slot_cap;
    }
#ifdef TEST_BUILD
    if (bt_merge_tls_active && !bt_merge_tls_scratch_counted) {
        size_t sb = patch_cap * sizeof(LeafPatch) + slot_cap * sizeof(uint16_t);
        bt_merge_tls_scratch_bytes = sb;
        bt_merge_tls_scratch_counted = 1;
        BT_MM_ADD(sb);
    }
#endif
    *patches = t_leaf_ins_scratch.patches;
    *slots = t_leaf_ins_scratch.slots;
    return 0;
}

/* Insert leaf entry at position pos (the physical slot index returned by
   page_bsearch_leaf). In-place: only ~10 entries are re-encoded per insert
   on average vs the previous ~256 (full rebuild). The old encoded bytes of
   the displaced entries become "dead bytes" inside the data region, tracked
   in ph->dead_bytes and reclaimed by page_leaf_compact() when space pressure
   demands it. Byte layout is identical to what the previous full-rebuild
   path produced; no format change. */
static int page_insert_at_leaf(uint8_t *page, int pos, const char *value, size_t vlen,
                               const uint8_t *hash) {
    BtPageHeader *ph = (BtPageHeader *)page;
    const int K = BT_LEAF_RESTART_K;
    const int N = (int)ph->count;

    if (pos < 0 || pos > N) {
        LOG_ERROR(LOG_SUB_BTREE, "page_insert_at_leaf: pos=%d out of range [0,%d]", pos, N);
        return -1;
    }
    if (vlen > BT_MAX_VAL_LEN) return -1;

    /* Append fast path. Before appending, reclaim tombstones (and dead
       bytes) when free space alone is insufficient: a full all-tombstoned
       leaf must compact in place rather than fall through to a split. */
    if (pos == N) {
        char last_key[BT_MAX_VAL_LEN]; size_t last_key_len = 0;
        if (N > 0 && (N & (K - 1)) != 0) {
            if (leaf_decode_value_at(page, N - 1, last_key, &last_key_len) != 0)
                return -1;
        }
        size_t suffix_len = vlen;
        if (N > 0 && (N & (K - 1)) != 0) {
            size_t p = common_prefix_len(last_key, last_key_len, value, vlen);
            suffix_len = vlen - p;
        }
        size_t append_need = leaf_entry_bytes(suffix_len) + sizeof(uint16_t);
        size_t append_free = page_free_space(page);
        if (append_free < append_need) {
            size_t reclaimable = append_free + (size_t)ph->dead_bytes +
                                 page_leaf_tombstone_reclaimable(page);
            if (reclaimable >= append_need) {
                int crc = page_leaf_compact(page);
                if (crc != 0) return crc;
                int new_pos = page_bsearch_leaf_vh(page, value, vlen, hash);
                return page_insert_at_leaf(page, new_pos, value, vlen, hash);
            }
        }
        return leaf_append(page, value, vlen, hash, last_key, &last_key_len);
    }

    /* In-place algorithm. Patch capacity is derived from the configured page
       size: 2 patches for pos / pos+1 + at most 2 per anchor crossing
       (<= ceil(max_entries/K) crossings). Scratch is a per-thread
       reusable buffer (about 430 KB of LeafPatch at 65536-byte pages). */
    size_t max_entries = leaf_max_entries();
    if (max_entries == 0) { errno = ENOMEM; return PAGE_ERR_NOMEM; }
    size_t patch_cap = 2 + 2 * ((max_entries + (size_t)K - 1) / (size_t)K) + 2;
    LeafPatch *patches; uint16_t *new_slots;
    if (leaf_insert_scratch(patch_cap, max_entries + 1, &patches, &new_slots) != 0) {
        errno = ENOMEM;
        return PAGE_ERR_NOMEM;
    }
    int n = 0;

    /* Patch at slot pos: the new entry. */
    {
        LeafPatch *p = &patches[n++];
        p->new_slot = pos;
        memcpy(p->val_buf, value, vlen);
        p->val_len = vlen;
        p->hash = hash;
        p->is_tomb = 0;
        p->src_old_slot = -1;
        if ((pos & (K - 1)) == 0) {
            p->is_anchor = 1;
        } else {
            p->is_anchor = 0;
            if (leaf_decode_value_at(page, pos - 1, p->pred_buf, &p->pred_len) != 0) {
                return -1;
            }
        }
    }

    /* Patch at slot pos+1: was old slot pos; predecessor changed to X. Must
       be present here (we ruled out pos == N). */
    {
        LeafPatch *p = &patches[n++];
        p->new_slot = pos + 1;
        if (leaf_decode_value_at(page, pos, p->val_buf, &p->val_len) != 0) {
            return -1;
        }
        uint8_t *src_e = page_entry(page, pos);
        p->hash = leaf_entry_hash(src_e);
        p->is_tomb = leaf_entry_is_tomb(src_e);
        p->src_old_slot = pos;
        if (((pos + 1) & (K - 1)) == 0) {
            p->is_anchor = 1;
        } else {
            p->is_anchor = 0;
            memcpy(p->pred_buf, value, vlen);
            p->pred_len = vlen;
        }
    }

    /* Anchor crossings: each new anchor at slot m*K (m*K > pos+1, m*K <= N
       in the new layout where valid slot indices go 0..N) needs the old
       slot (m*K - 1)'s value lifted into anchor form, plus its successor
       slot m*K + 1 needs a fresh prefix relative to the new anchor. */
    int first_anchor;
    if (((pos + 1) & (K - 1)) == 0) {
        /* Patch 1 already wrote an anchor at slot pos+1 — start after it. */
        first_anchor = (pos + 1) + K;
    } else {
        /* Smallest m*K strictly greater than pos+1. */
        first_anchor = ((pos + 1) / K + 1) * K;
    }
    for (int s = first_anchor; s <= N; s += K) {
        if ((size_t)n + 2 > patch_cap) {
            LOG_ERROR(LOG_SUB_BTREE, "page_insert_at_leaf: patch array overflow (n=%d, cap=%d) inserting at pos=%d", n, (int)patch_cap, pos);
            return -1; /* should not trip: cap derived from page capacity */
        }
        /* Anchor patch at slot s: value comes from old slot (s - 1). */
        LeafPatch *a = &patches[n++];
        a->new_slot = s;
        if (leaf_decode_value_at(page, s - 1, a->val_buf, &a->val_len) != 0) {
            return -1;
        }
        uint8_t *src_a = page_entry(page, s - 1);
        a->hash = leaf_entry_hash(src_a);
        a->is_tomb = leaf_entry_is_tomb(src_a);
        a->src_old_slot = s - 1;
        a->is_anchor = 1;

        /* Successor patch at slot s+1: value comes from old slot s; prefix
           is computed against the new anchor's value (cached in `a`). */
        if (s + 1 <= N) {
            LeafPatch *q = &patches[n++];
            q->new_slot = s + 1;
            if (leaf_decode_value_at(page, s, q->val_buf, &q->val_len) != 0) {
                return -1;
            }
            uint8_t *src_q = page_entry(page, s);
            q->hash = leaf_entry_hash(src_q);
            q->is_tomb = leaf_entry_is_tomb(src_q);
            q->src_old_slot = s;
            q->is_anchor = 0;
            memcpy(q->pred_buf, a->val_buf, a->val_len);
            q->pred_len = a->val_len;
        }
    }

    /* Encode each patch: compute prefix_len, suffix_len, and entry_bytes. */
    size_t total_new_bytes = 0;
    for (int i = 0; i < n; i++) {
        LeafPatch *p = &patches[i];
        if (p->is_anchor) {
            p->prefix_len = 0;
            p->suffix_len = p->val_len;
        } else {
            size_t cpl = common_prefix_len(p->pred_buf, p->pred_len,
                                            p->val_buf, p->val_len);
            p->prefix_len = (uint8_t)cpl;
            p->suffix_len = p->val_len - cpl;
        }
        p->entry_bytes = leaf_entry_bytes(p->suffix_len);
        total_new_bytes += p->entry_bytes;
    }

    /* Sum the displaced old encoding sizes (for dead_bytes accounting). */
    size_t total_dead_added = 0;
    for (int i = 0; i < n; i++) {
        if (patches[i].src_old_slot < 0) continue;
        uint8_t *old_e = page_entry(page, patches[i].src_old_slot);
        total_dead_added += 2 + (size_t)entry_data_len(old_e);
    }

    /* Space check. Need data room for the new entries + one extra slot
       directory entry. */
    size_t need = total_new_bytes + sizeof(uint16_t);
    size_t free_space = page_free_space(page);
    if (free_space < need) {
        size_t reclaimable = free_space + (size_t)ph->dead_bytes +
                             page_leaf_tombstone_reclaimable(page);
        if (reclaimable < need) {
            return -1; /* caller drives split */
        }
        int crc = page_leaf_compact(page);
        if (crc != 0) {
            return crc;
        }
        /* Compaction drops tombstones, so the slot count may have shrunk
           and `pos` from the pre-compaction bsearch no longer points at
           the right insertion slot. Re-bsearch with the same target
           value. Patches reference old slot offsets via leaf_entry_hash
           pointers, which compaction has moved — recursing rebuilds the
           patch list from scratch against the compacted page. It cannot
           recurse further because the page is now tight (free space
           alone covers `need`). */
        int new_pos = page_bsearch_leaf_vh(page, value, vlen, hash);
        return page_insert_at_leaf(page, new_pos, value, vlen, hash);
    }

    /* Reserve space by lowering data_end once for the whole batch. Each
       patch then gets a unique sub-range to write into, top of reservation
       toward bottom. */
    uint32_t reserve_start = ph->data_end - (uint32_t)total_new_bytes;
    ph->data_end = reserve_start;
    uint32_t cur_off = reserve_start;
    for (int i = 0; i < n; i++) {
        LeafPatch *p = &patches[i];
        uint8_t *e = page + cur_off;
        uint16_t dlen = (uint16_t)(1 + p->suffix_len + BT_HASH_SIZE);
        bt_store_u16(e, (uint16_t)(p->is_tomb ? (dlen | 0x8000) : dlen));
        e[2] = p->prefix_len;
        const char *suffix = (p->is_anchor
                                ? p->val_buf
                                : p->val_buf + p->prefix_len);
        memcpy(e + 3, suffix, p->suffix_len);
        memcpy(e + 3 + p->suffix_len, p->hash, BT_HASH_SIZE);
        p->new_offset = (uint16_t)cur_off;
        cur_off += (uint32_t)p->entry_bytes;
    }

    /* Slot directory rewrite. Conceptually: shift slots[pos..N-1] up by one,
       then point each patched slot at its new offset. Stage to a scratch
       array to keep the logic linear; max length N+1 <= max_entries+1. */
    uint16_t *slots = page_slots(page);
    for (int i = 0; i < pos; i++) new_slots[i] = slots[i];
    new_slots[pos] = 0;  /* placeholder; patch for slot pos overwrites */
    for (int i = pos + 1; i <= N; i++) new_slots[i] = slots[i - 1];
    for (int i = 0; i < n; i++)
        new_slots[patches[i].new_slot] = patches[i].new_offset;
    for (int i = 0; i <= N; i++) slots[i] = new_slots[i];
    ph->count = (uint32_t)(N + 1);

    /* Dead-byte accounting: the old encoded bytes for every patched
       source slot are now unreachable from the slot directory. */
    ph->dead_bytes += (uint32_t)total_dead_added;
    return 0;
}

/* Insert entry into an INTERNAL page at position pos. Returns 0 on success,
   -1 if no space. Layout per the BT_MAGIC = 'BTRH' format:
       [uint16 data_len][value_bytes][hash:16][child_id:4]
   data_len = vlen + 16 + 4. The hash carries the right-half's first-key
   hash from the originating leaf split; routing uses (value, hash) tuple
   comparison so descent lands directly on the target leaf for known
   (value, hash) lookups. */
static int page_insert_at_internal(uint8_t *page, int pos, const char *value,
                                   size_t vlen, const uint8_t *hash,
                                   uint32_t child_id) {
    BtPageHeader *ph = (BtPageHeader *)page;
    uint16_t data_len = (uint16_t)(vlen + BT_HASH_SIZE + 4);
    size_t entry_bytes = 2 + data_len;
    size_t needed = entry_bytes + sizeof(uint16_t);
    if (page_free_space(page) < needed) return -1;

    ph->data_end -= entry_bytes;
    uint8_t *entry = page + ph->data_end;
    bt_store_u16(entry, data_len);
    memcpy(entry + 2, value, vlen);
    memcpy(entry + 2 + vlen, hash, BT_HASH_SIZE);
    memcpy(entry + 2 + vlen + BT_HASH_SIZE, &child_id, 4);

    uint16_t *slots = page_slots(page);
    if (pos < (int)ph->count)
        memmove(&slots[pos + 1], &slots[pos], (ph->count - pos) * sizeof(uint16_t));
    slots[pos] = ph->data_end;
    ph->count++;
    return 0;
}

/* Remove entry at physical slot pos from a leaf page — O(1) tombstone.
   The slot stays in place so following entries' prefix-decode chain remains
   valid; LeafIter skips tombstones. Space is reclaimed on the next full rebuild
   (split, insert-that-triggers-rebuild, or bulk_merge). */
static void page_remove_at_leaf(uint8_t *page, int pos) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (pos < 0 || pos >= (int)ph->count) return;
    uint8_t *e = page_entry(page, pos);
    leaf_entry_set_tomb(e);
}

/* Remove entry at position pos. */
static void page_remove_at(uint8_t *page, int pos) {
    BtPageHeader *ph = (BtPageHeader *)page;
    if (ph->page_type == 1) { page_remove_at_leaf(page, pos); return; }
    /* Internal — lazy slot removal */
    uint16_t *slots = page_slots(page);
    if (pos < (int)ph->count - 1)
        memmove(&slots[pos], &slots[pos + 1], (ph->count - 1 - pos) * sizeof(uint16_t));
    ph->count--;
}

/* ========== Split ========== */

/* Split a leaf page. Returns new page_id. Promotes the first key+hash of
   the new (right) half via out params; the caller uses that tuple as the
   separator on the parent internal page. */
__attribute__((noinline))
static uint32_t bt_split_leaf(BtFile *bt, uint32_t page_id,
                              char *promote_val, size_t *promote_vlen,
                              uint8_t promote_hash[BT_HASH_SIZE]) {
    uint8_t *old_pg = bt_page(bt, page_id);
    BtPageHeader *old_h = (BtPageHeader *)old_pg;

    /* Decode all non-tombstoned entries into heap scratch BEFORE allocating
       or relinking anything, so an all-tombstoned leaf (live == 0) is
       refused defensively without leaving an empty page in the chain.
       Cap derives from the configured page size (minimum entry 21 bytes);
       the decoded key buffer is capacity * BT_MAX_VAL_LEN (up to ~1.7 MB at
       65536-byte pages), hence heap-allocated per call. */
    size_t cap = leaf_max_entries();
    if (cap == 0) { errno = ENOMEM; return 0; }
    LeafRec *recs = malloc(cap * sizeof(*recs));
    char    *buf  = malloc(cap * BT_MAX_VAL_LEN);
    uint8_t *hashbuf = malloc(cap * BT_HASH_SIZE);
    if (!recs || !buf || !hashbuf) {
        free(recs); free(buf); free(hashbuf);
        errno = ENOMEM;
        return 0;
    }
    size_t mm_bytes = cap * (sizeof(*recs) + BT_MAX_VAL_LEN + BT_HASH_SIZE);
    BT_MM_ADD(mm_bytes);

    LeafIter it;
    leaf_iter_init(&it, old_pg);
    char *p = buf;
    uint8_t *h = hashbuf;
    int live = 0;
    int overflow = 0;
    while (leaf_iter_next(&it)) {
        if ((size_t)live >= cap) { overflow = 1; break; }
        memcpy(p, it.key_buf, it.key_len);
        memcpy(h, it.hash, BT_HASH_SIZE);
        recs[live].value = p; recs[live].vlen = it.key_len; recs[live].hash = h;
        p += it.key_len; h += BT_HASH_SIZE; live++;
    }
    if (overflow) {
        BT_MM_SUB(mm_bytes);
        free(recs); free(buf); free(hashbuf);
        errno = EIO;
        return 0;
    }
    if (live == 0) {
        /* Defensive: page_insert_at_leaf compacts all-tombstoned leaves
           before ever reaching the split path. Never allocate/relink a page
           for an empty live set. */
        BT_MM_SUB(mm_bytes);
        free(recs); free(buf); free(hashbuf);
        errno = EIO;
        return 0;
    }

    /* Split by bytes, not entry count: values range from a few bytes to
       BT_MAX_VAL_LEN, so a count-based middle can leave one half nearly full
       and unable to take the entry whose insert triggered this split (it
       used to be dropped silently). Uniform-size leaves still split at
       live / 2. */
    int split_at = live / 2;
    if (live >= 2) {
        size_t total = 0, acc = 0;
        for (int i = 0; i < live; i++) total += recs[i].vlen + BT_HASH_SIZE + 2;
        split_at = live - 1;
        for (int i = 0; i < live; i++) {
            size_t sz = recs[i].vlen + BT_HASH_SIZE + 2;
            if (acc + sz > total / 2) { split_at = i; break; }
            acc += sz;
        }
        if (split_at < 1) split_at = 1;
        if (split_at > live - 1) split_at = live - 1;
    }

    /* Promote first (value, hash) of new page (recs[split_at]). */
    *promote_vlen = recs[split_at].vlen;
    if (*promote_vlen > BT_MAX_VAL_LEN) *promote_vlen = BT_MAX_VAL_LEN;
    memcpy(promote_val, recs[split_at].value, *promote_vlen);
    memcpy(promote_hash, recs[split_at].hash, BT_HASH_SIZE);

    uint32_t new_id = bt_alloc_page(bt);
    if (new_id == 0) {
        BT_MM_SUB(mm_bytes);
        free(recs); free(buf); free(hashbuf);
        return 0;
    }
    /* bt_alloc_page may have remapped; refresh both page pointers. */
    old_pg = bt_page(bt, page_id);
    uint8_t *new_pg = bt_page(bt, new_id);
    old_h = (BtPageHeader *)old_pg;

    /* Init new page as leaf; inherits old's next_leaf and gets old as
       prev_leaf. The leaf chain becomes: old → new → (old's old next).
       prev_leaf maintenance: new->prev = page_id (old).
                              (old's old next)->prev = new_id (if exists).
       last_leaf_page maintenance: if old WAS the rightmost leaf,
                                   new becomes the rightmost. */
    BtPageHeader *new_h = (BtPageHeader *)new_pg;
    new_h->page_type = 1;
    new_h->count = 0;
    new_h->next_leaf = old_h->next_leaf;
    new_h->prev_leaf = page_id;
    new_h->data_end = bt_page_size;

    /* If old had a successor, fix that successor's prev_leaf to point at new. */
    if (old_h->next_leaf != 0) {
        BtPageHeader *succ_h = (BtPageHeader *)bt_page(bt, old_h->next_leaf);
        succ_h->prev_leaf = new_id;
    } else {
        /* Old was the last leaf; new takes over that role. */
        BtFileHeader *fh = (BtFileHeader *)bt->map;
        fh->last_leaf_page = new_id;
    }

    /* Rebuild new first (inherits old's next_leaf already). */
    leaf_rebuild(new_pg, &recs[split_at], live - split_at);
    /* Set old's next_leaf to new before rebuild so rebuild preserves it. */
    old_h->next_leaf = new_id;
    leaf_rebuild(old_pg, recs, split_at);
    BT_MM_SUB(mm_bytes);
    free(recs); free(buf); free(hashbuf);

    return new_id;
}

/* Split an internal page. Similar to leaf split, but the split point is
   chosen by BYTES, not entry count: separators vary in length (up to ~568 B
   against ~29 B), so a count-based middle can leave one half nearly full and
   unable to take the separator being inserted after the split. Each half ends
   up with at most about half the page's used bytes. noinline keeps the 64 KiB
   scratch buffer out of the recursive caller's frame. */
__attribute__((noinline))
static uint32_t bt_split_internal(BtFile *bt, uint32_t page_id,
                                  char *promote_val, size_t *promote_vlen,
                                  uint8_t promote_hash[BT_HASH_SIZE]) {
    uint32_t new_id = bt_alloc_page(bt);
    if (new_id == 0) return 0;
    uint8_t *old_pg = bt_page(bt, page_id);
    uint8_t *new_pg = bt_page(bt, new_id);

    BtPageHeader *old_h = (BtPageHeader *)old_pg;
    int mid = old_h->count / 2;
    if (old_h->count >= 3) {
        size_t total = 0, acc = 0;
        for (int i = 0; i < (int)old_h->count; i++)
            total += int_entry_vlen(page_entry(old_pg, i)) + BT_HASH_SIZE + 4 + 4;
        mid = (int)old_h->count - 2;
        for (int i = 0; i < (int)old_h->count - 1; i++) {
            size_t sz = int_entry_vlen(page_entry(old_pg, i)) + BT_HASH_SIZE + 4 + 4;
            if (acc + sz > total / 2) { mid = i; break; }
            acc += sz;
        }
        if (mid < 1) mid = 1;
        if (mid > (int)old_h->count - 2) mid = (int)old_h->count - 2;
    }

    BtPageHeader *new_h = (BtPageHeader *)new_pg;
    new_h->page_type = 0;
    new_h->count = 0;
    new_h->next_leaf = 0;
    new_h->data_end = bt_page_size;

    /* The middle entry gets promoted. Its right child becomes leftmost of
       new page. Carry both value and hash up — the parent internal page
       stores them as a single (value, hash) separator. */
    uint8_t *mid_entry = page_entry(old_pg, mid);
    *promote_vlen = int_entry_vlen(mid_entry);
    if (*promote_vlen > BT_MAX_VAL_LEN) *promote_vlen = BT_MAX_VAL_LEN;
    memcpy(promote_val, int_entry_value(mid_entry), *promote_vlen);
    memcpy(promote_hash, int_entry_hash(mid_entry), BT_HASH_SIZE);
    new_h->next_leaf = entry_child(mid_entry); /* leftmost child of new page */

    for (int i = mid + 1; i < (int)old_h->count; i++) {
        uint8_t *e = page_entry(old_pg, i);
        size_t vlen = int_entry_vlen(e);
        uint32_t child = entry_child(e);
        page_insert_at_internal(new_pg, new_h->count, int_entry_value(e), vlen,
                                int_entry_hash(e), child);
    }

    /* Compact the old half: dropping the slots alone would leave the moved
       entries' bytes allocated, so the page would still report itself full
       and the next separator insert into it would fail. Re-insert the kept
       entries into a reset page so the freed space is really free. */
    old_pg = bt_page(bt, page_id);
    old_h = (BtPageHeader *)old_pg;
    /* Stack scratch (page size is clamped to <= 65536 at config load): the
       split must not have a failure path, because the caller has already
       split the child below and must link this page's new sibling. */
    uint8_t tmp[65536];
    memcpy(tmp, old_pg, bt_page_size);
    old_h->count = 0;
    old_h->data_end = bt_page_size;
    for (int i = 0; i < mid; i++) {
        uint8_t *e = page_entry(tmp, i);
        page_insert_at_internal(old_pg, i, int_entry_value(e), int_entry_vlen(e),
                                int_entry_hash(e), entry_child(e));
    }

    return new_id;
}

/* ========== Insert ========== */

/* Recursive insert. Returns -1 if no split, otherwise sets the
   (promote_val, promote_hash, *new_child) triple for the caller to insert
   on the parent internal page. */
static int bt_insert_rec(BtFile *bt, uint32_t page_id,
                         const char *value, size_t vlen, const uint8_t *hash,
                         char *promote_val, size_t *promote_vlen,
                         uint8_t promote_hash[BT_HASH_SIZE],
                         uint32_t *new_child, int *failed) {
    /* A cyclic child pointer must not recurse until the stack is gone. A
       real tree is a handful of levels deep. */
    static __thread int ins_depth;
    if (ins_depth >= 64) { bt_note_damage(); *failed = 1; return BT_INSERT_NO_SPLIT; }
    uint8_t *page = bt_page(bt, page_id);
    BtPageHeader *ph = (BtPageHeader *)page;

    if (ph->page_type == 1) {
        /* Leaf page. Position by (value, hash) so duplicate-value clusters
           stay hash-sorted on disk — this lets btree_delete bsearch
           directly to the target tuple. */
        int pos = page_bsearch_leaf_vh(page, value, vlen, hash);

        /* Duplicate check: at the (value, hash)-positioned slot, if the
           entry already has identical value AND hash, it's a true
           duplicate (same record reindexing) and we skip. */
        if (pos < (int)ph->count) {
            LeafIter dit; leaf_iter_init(&dit, page);
            if (leaf_iter_seek(&dit, pos) &&
                val_cmp(dit.key_buf, dit.key_len, value, vlen) == 0 &&
                memcmp(dit.hash, hash, BT_HASH_SIZE) == 0) {
                return BT_INSERT_DUPLICATE; /* duplicate, skip */
            }
        }

        /* Try to insert */
        int irc = page_insert_at_leaf(page, pos, value, vlen, hash);
        if (irc == 0) {
            return BT_INSERT_NO_SPLIT; /* success, no split */
        }
        if (irc == PAGE_ERR_NOMEM) {
            /* Scratch allocation failed: the page may well have room, so
               do not split; report the failed insert with ENOMEM. */
            *failed = 1;
            errno = ENOMEM;
            return BT_INSERT_NO_SPLIT;
        }

        /* Page full — split */
        *new_child = bt_split_leaf(bt, page_id, promote_val, promote_vlen,
                                    promote_hash);
        BT_EXIT_POINT(1);
        if (*new_child == 0) {
            /* Defensive refusal (all-tombstoned live == 0): report as a
               failed insert without linking a page or propagating a split. */
            *failed = 1;
            return BT_INSERT_NO_SPLIT;
        }

        /* Determine which page to insert into. Compare the inserting
           (value, hash) tuple against the promoted (value, hash)
           separator: >= goes RIGHT, < goes LEFT. */
        page = bt_page(bt, page_id);
        uint8_t *new_pg = bt_page(bt, *new_child);
        if (val_hash_cmp(value, vlen, hash,
                          promote_val, *promote_vlen, promote_hash) >= 0) {
            pos = page_bsearch_leaf_vh(new_pg, value, vlen, hash);
            int prc = page_insert_at_leaf(new_pg, pos, value, vlen, hash);
            if (prc != 0) {
                *failed = 1; errno = prc == PAGE_ERR_NOMEM ? ENOMEM : EIO;
            }
        } else {
            pos = page_bsearch_leaf_vh(page, value, vlen, hash);
            int prc = page_insert_at_leaf(page, pos, value, vlen, hash);
            if (prc != 0) {
                *failed = 1; errno = prc == PAGE_ERR_NOMEM ? ENOMEM : EIO;
            }
        }

        /* A failed post-split insert is reported through *failed and the
           split is still returned, so this level's new page is linked into
           its parent. Halves are byte-balanced, which makes a failure rare
           but not impossible: leaf inserts need gross space (the new entry
           plus re-encoded neighbours are written before the old copies die),
           so a long value can still fail to fit a half at 4096 and below;
           retrying usually succeeds because that half splits again. An
           internal half is guaranteed room for a separator from about 1160
           byte pages up; below that, a failed separator insert returns EIO
           and leaves the child's new page without a parent pointer (inserts
           in its key range then misroute until reindex). */
        return BT_INSERT_SPLIT; /* split happened */
    } else {
        /* Internal page — find child via (value, hash) descent so a
           split that promoted v == sep doesn't misroute on the next
           insert of the same value. */
        int pos = page_bsearch_internal_vh(page, value, vlen, hash);
        uint32_t child_id;

        if (pos == 0) {
            child_id = ph->next_leaf; /* leftmost child */
        } else {
            child_id = entry_child(page_entry(page, pos - 1));
        }

        char sub_promote[BT_MAX_VAL_LEN];
        size_t sub_promote_len;
        uint8_t sub_promote_hash[BT_HASH_SIZE];
        uint32_t sub_new_child;

        ins_depth++;
        int result = bt_insert_rec(bt, child_id, value, vlen, hash,
                                   sub_promote, &sub_promote_len,
                                   sub_promote_hash, &sub_new_child, failed);
        ins_depth--;
        if (result != BT_INSERT_SPLIT) return result; /* no split or duplicate below */

        /* Child split — insert promoted (value, hash, child) into this page */
        page = bt_page(bt, page_id); /* re-fetch after potential remap */
        ph = (BtPageHeader *)page;
        int ipos = page_bsearch_internal_vh(page, sub_promote, sub_promote_len,
                                             sub_promote_hash);

        if (page_insert_at_internal(page, ipos, sub_promote, sub_promote_len,
                                     sub_promote_hash, sub_new_child) == 0) {
            return BT_INSERT_NO_SPLIT; /* inserted into this page, no further split */
        }

        /* This internal page is full — split it too */
        *new_child = bt_split_internal(bt, page_id, promote_val, promote_vlen,
                                        promote_hash);
        BT_EXIT_POINT(2);
        if (*new_child == 0) { *failed = 1; return BT_INSERT_NO_SPLIT; }

        page = bt_page(bt, page_id);
        uint8_t *new_pg = bt_page(bt, *new_child);
        if (val_hash_cmp(sub_promote, sub_promote_len, sub_promote_hash,
                          promote_val, *promote_vlen, promote_hash) >= 0) {
            ipos = page_bsearch_internal_vh(new_pg, sub_promote, sub_promote_len,
                                             sub_promote_hash);
            if (page_insert_at_internal(new_pg, ipos, sub_promote, sub_promote_len,
                                        sub_promote_hash, sub_new_child) != 0) {
                *failed = 1; errno = EIO;
            }
        } else {
            ipos = page_bsearch_internal_vh(page, sub_promote, sub_promote_len,
                                             sub_promote_hash);
            if (page_insert_at_internal(page, ipos, sub_promote, sub_promote_len,
                                        sub_promote_hash, sub_new_child) != 0) {
                *failed = 1; errno = EIO;
            }
        }

        return 0; /* split propagated */
    }
}

/* ========== Public API ========== */

#define BT_MUTATION_LOCK_INITIAL_BUCKETS 64u

static int bt_mutation_locks_grow_locked(size_t new_count) {
    BtMutationLockEntry **buckets = calloc(new_count, sizeof(*buckets));
    if (!buckets) return -1;
    for (size_t i = 0; i < g_bt_mutation_lock_bucket_count; i++) {
        BtMutationLockEntry *entry = g_bt_mutation_lock_buckets[i];
        while (entry) {
            BtMutationLockEntry *next = entry->next;
            size_t slot = bt_path_hash(entry->path) % new_count;
            entry->next = buckets[slot];
            buckets[slot] = entry;
            entry = next;
        }
    }
    free(g_bt_mutation_lock_buckets);
    g_bt_mutation_lock_buckets = buckets;
    g_bt_mutation_lock_bucket_count = new_count;
    return 0;
}

static int bt_mutation_lock_for(const char *path, pthread_mutex_t **out) {
    *out = NULL;
    pthread_mutex_lock(&g_bt_mutation_lock_table_lock);
    if (g_bt_mutation_lock_bucket_count == 0 &&
        bt_mutation_locks_grow_locked(BT_MUTATION_LOCK_INITIAL_BUCKETS) != 0)
        goto oom;
    if (g_bt_mutation_lock_bucket_count == 0)
        goto oom;
    size_t slot = bt_path_hash(path) % g_bt_mutation_lock_bucket_count;
    for (BtMutationLockEntry *entry = g_bt_mutation_lock_buckets[slot];
         entry; entry = entry->next) {
        if (strcmp(entry->path, path) == 0) {
            *out = &entry->mutex;
            pthread_mutex_unlock(&g_bt_mutation_lock_table_lock);
            return 0;
        }
    }
    if (g_bt_mutation_lock_count >=
        g_bt_mutation_lock_bucket_count * 3u / 4u &&
        bt_mutation_locks_grow_locked(g_bt_mutation_lock_bucket_count * 2u) != 0)
        goto oom;
    if (g_bt_mutation_lock_bucket_count == 0)
        goto oom;
    slot = bt_path_hash(path) % g_bt_mutation_lock_bucket_count;
    BtMutationLockEntry *entry = calloc(1, sizeof(*entry));
    if (!entry) goto oom;
    entry->path = strdup(path);
    if (!entry->path) { free(entry); goto oom; }
    if (pthread_mutex_init(&entry->mutex, NULL) != 0) {
        free(entry->path); free(entry); errno = EAGAIN; goto oom;
    }
    entry->next = g_bt_mutation_lock_buckets[slot];
    g_bt_mutation_lock_buckets[slot] = entry;
    g_bt_mutation_lock_count++;
    *out = &entry->mutex;
    pthread_mutex_unlock(&g_bt_mutation_lock_table_lock);
    return 0;
oom:
    pthread_mutex_unlock(&g_bt_mutation_lock_table_lock);
    errno = ENOMEM;
    return -1;
}

void btree_mutation_locks_shutdown(void) {
    pthread_mutex_lock(&g_bt_mutation_lock_table_lock);
    BtMutationLockEntry **buckets = g_bt_mutation_lock_buckets;
    size_t bucket_count = g_bt_mutation_lock_bucket_count;
    g_bt_mutation_lock_buckets = NULL;
    g_bt_mutation_lock_bucket_count = 0;
    g_bt_mutation_lock_count = 0;
    pthread_mutex_unlock(&g_bt_mutation_lock_table_lock);
    for (size_t i = 0; i < bucket_count; i++) {
        BtMutationLockEntry *entry = buckets[i];
        while (entry) {
            BtMutationLockEntry *next = entry->next;
            pthread_mutex_destroy(&entry->mutex);
            free(entry->path);
            free(entry);
            entry = next;
        }
    }
    free(buckets);
}

static inline void bt_mutation_lock(pthread_mutex_t *lock) {
    pthread_mutex_lock(lock);
}

static inline void bt_mutation_unlock(pthread_mutex_t *lock) {
    pthread_mutex_unlock(lock);
}

static int btree_insert_locked(const char *path, const char *value, size_t vlen,
                               const uint8_t hash[BT_HASH_SIZE]) {
    BtFile bt;
    if (bt_acquire(&bt, path, 1) != 0) return -1;

    BtFileHeader *fh = (BtFileHeader *)bt.map;
    char    promote_val[BT_MAX_VAL_LEN];
    size_t  promote_vlen;
    uint8_t promote_hash[BT_HASH_SIZE];
    uint32_t new_child;
    int failed = 0;

    /* One page per level for splits, plus a new root. */
    if (bt_reserve_pages(&bt, (fh->height < 64 ? fh->height : 64) + 1) != 0) {
        int saved_err = errno;
        bt_release(&bt);
        errno = saved_err;
        return -1;
    }
    fh = (BtFileHeader *)bt.map;

    errno = 0;
    int result = bt_insert_rec(&bt, fh->root_page, value, vlen, hash,
                               promote_val, &promote_vlen, promote_hash,
                               &new_child, &failed);

    uint32_t new_root = 0;
    if (result == BT_INSERT_SPLIT && (new_root = bt_alloc_page(&bt)) == 0)
        failed = 1;
    if (new_root != 0) {
        /* Root was split — create new root */
        fh = (BtFileHeader *)bt.map; /* re-fetch after alloc */
        uint8_t *root_pg = bt_page(&bt, new_root);

        BtPageHeader *rh = (BtPageHeader *)root_pg;
        rh->page_type = 0; /* internal */
        rh->count = 0;
        rh->next_leaf = 0;
        rh->data_end = bt_page_size;

        /* old_root is leftmost child (in next_leaf), promote (value, hash) → new_child */
        uint32_t old_root = fh->root_page;
        rh->next_leaf = old_root; /* leftmost child pointer */
        page_insert_at_internal(root_pg, 0, promote_val, promote_vlen,
                                promote_hash, new_child);

        fh->root_page = new_root;
        fh->height++;
    }

    if (failed) {
        int saved_err = errno ? errno : EIO;
        bt_release(&bt);
        errno = saved_err;
        return -1;
    }

    if (result != BT_INSERT_DUPLICATE) {
        BT_EXIT_POINT(3);
        fh = (BtFileHeader *)bt.map;
        fh->entry_count++;
        fh->insert_count++;
    }
    bt_release(&bt);
    return 0;
}

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_insert_impl(const char *path, const char *value, size_t vlen, const uint8_t hash[BT_HASH_SIZE]);
int btree_insert(const char *path, const char *value, size_t vlen, const uint8_t hash[BT_HASH_SIZE]) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_insert_impl(path, value, vlen, hash);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_insert_impl(const char *path, const char *value, size_t vlen,
                 const uint8_t hash[BT_HASH_SIZE]) {
    if (vlen > BT_MAX_VAL_LEN) {
        errno = EINVAL;
        return -1;
    }
    pthread_mutex_t *lock = NULL;
    if (bt_mutation_lock_for(path, &lock) != 0) return -1;
    bt_mutation_lock(lock);
    int rc = btree_insert_locked(path, value, vlen, hash);
    int saved_errno = errno;
    bt_mutation_unlock(lock);
    errno = saved_errno;
    return rc;
}

/* Batch insert — opens file once, inserts all entries, closes once.
   Much faster and safer than calling btree_insert N times. */
static int btree_insert_batch_locked(const char *path, BtEntry *entries, size_t count) {
    if (count == 0) return 0;

    /* Defensive whole-batch validation before any mutation: an entry that
       cannot fit the configured index key bound refuses the entire batch
       (no half-applied batch, no silent skip). */
    for (size_t i = 0; i < count; i++) {
        if (entries[i].vlen > BT_MAX_VAL_LEN) {
            errno = EMSGSIZE;
            return -1;
        }
    }

    BtFile bt;
    if (bt_acquire(&bt, path, 1) != 0) return -1;

    for (size_t i = 0; i < count; i++) {
        BtFileHeader *fh = (BtFileHeader *)bt.map;
        char    promote_val[BT_MAX_VAL_LEN];
        size_t  promote_vlen;
        uint8_t promote_hash[BT_HASH_SIZE];
        uint32_t new_child;
        int failed = 0;

        if (bt_reserve_pages(&bt, (fh->height < 64 ? fh->height : 64) + 1) != 0) {
            int saved_err = errno;
            bt_release(&bt);
            errno = saved_err;
            return -1;
        }
        fh = (BtFileHeader *)bt.map;

        errno = 0;
        int result = bt_insert_rec(&bt, fh->root_page, entries[i].value, entries[i].vlen,
                                   entries[i].hash, promote_val, &promote_vlen,
                                   promote_hash, &new_child, &failed);
        uint32_t new_root = 0;
        if (result == BT_INSERT_SPLIT && (new_root = bt_alloc_page(&bt)) == 0)
            failed = 1;
        if (new_root != 0) {
            fh = (BtFileHeader *)bt.map;
            uint8_t *root_pg = bt_page(&bt, new_root);
            BtPageHeader *rh = (BtPageHeader *)root_pg;
            rh->page_type = 0;
            rh->count = 0;
            rh->next_leaf = fh->root_page;
            rh->data_end = bt_page_size;
            page_insert_at_internal(root_pg, 0, promote_val, promote_vlen,
                                    promote_hash, new_child);
            fh->root_page = new_root;
            fh->height++;
        }
        if (failed) {
            int saved_err = errno ? errno : EIO;
            bt_release(&bt);
            errno = saved_err;
            return -1;
        }
        if (result != BT_INSERT_DUPLICATE) {
            BT_EXIT_POINT(3);
            fh = (BtFileHeader *)bt.map;
            fh->entry_count++;
            fh->insert_count++;
        }
    }

    bt_release(&bt);
    return 0;
}

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_insert_batch_impl(const char *path, BtEntry *entries, size_t count);
int btree_insert_batch(const char *path, BtEntry *entries, size_t count) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_insert_batch_impl(path, entries, count);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_insert_batch_impl(const char *path, BtEntry *entries, size_t count) {
    pthread_mutex_t *lock = NULL;
    if (bt_mutation_lock_for(path, &lock) != 0) return -1;
    bt_mutation_lock(lock);
    int rc = btree_insert_batch_locked(path, entries, count);
    int saved_errno = errno;
    bt_mutation_unlock(lock);
    errno = saved_errno;
    return rc;
}

static int btree_delete_locked(const char *path, const char *value, size_t vlen,
                               const uint8_t hash[BT_HASH_SIZE]) {
    BtFile bt;
    if (bt_acquire(&bt, path, 1) != 0) return -1; /* write mode — needs to modify pages */

    BtFileHeader *fh = (BtFileHeader *)bt.map;

    /* Descend by (value, hash) tuples. With the BT_MAGIC='BTRH' invariant
       that internal-page separators carry both value and hash, this
       descent lands directly on the unique leaf containing the target
       (value, hash) entry. No leaf-chain walk needed. */
    uint32_t page_id = fh->root_page;
    uint32_t hops = 0;
    while (1) {
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        if (BT_HOP_TRIPPED(&bt, hops)) { bt_release(&bt); return -1; }
        int pos = page_bsearch_internal_vh(page, value, vlen, hash);
        if (pos == 0) page_id = ph->next_leaf;
        else page_id = entry_child(page_entry(page, pos - 1));
    }

    uint8_t *page = bt_page(&bt, page_id);
    BtPageHeader *lh = (BtPageHeader *)page;
    int pos = page_bsearch_leaf_vh(page, value, vlen, hash);

    LeafIter it;
    leaf_iter_init(&it, page);
    int ok_seek = leaf_iter_seek(&it, pos);
    int v_ok = ok_seek && val_cmp(it.key_buf, it.key_len, value, vlen) == 0;
    int h_ok = v_ok && memcmp(it.hash, hash, BT_HASH_SIZE) == 0;
    (void)lh;
    if (h_ok) {
        page_remove_at(page, it.slot_idx);
        fh->entry_count--;
        fh->delete_count++;
        fh->tombstone_count++;
    }

    bt_release(&bt);
    return 0;
}

#ifdef TEST_BUILD
static pthread_mutex_t g_btree_test_delete_gate_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_btree_test_delete_gate_bypass;

void btree_test_set_delete_gate_bypass(int enabled) {
    pthread_mutex_lock(&g_btree_test_delete_gate_lock);
    g_btree_test_delete_gate_bypass = enabled != 0;
    pthread_mutex_unlock(&g_btree_test_delete_gate_lock);
}

static int btree_test_delete_gate_is_bypassed(void) {
    pthread_mutex_lock(&g_btree_test_delete_gate_lock);
    int bypass = g_btree_test_delete_gate_bypass;
    pthread_mutex_unlock(&g_btree_test_delete_gate_lock);
    return bypass;
}

#include <stdatomic.h>
#ifdef TEST_BUILD
/* btree_test_fail_sync(n, path_substr, err): the next n btree fdatasync
   results on matching paths are turned into failures. */
static _Atomic int bt_test_sync_fail_n;
static int bt_test_sync_fail_errno = EIO;
static char bt_test_sync_fail_substr[200];
static pthread_mutex_t bt_test_sync_fail_mu = PTHREAD_MUTEX_INITIALIZER;
void btree_test_fail_sync(int n, const char *path_substr, int err) {
    pthread_mutex_lock(&bt_test_sync_fail_mu);
    snprintf(bt_test_sync_fail_substr, sizeof bt_test_sync_fail_substr, "%s",
             path_substr ? path_substr : "");
    bt_test_sync_fail_errno = err ? err : EIO;
    atomic_store(&bt_test_sync_fail_n, n > 0 ? n : 0);
    pthread_mutex_unlock(&bt_test_sync_fail_mu);
}
static int bt_test_sync_fail_take(const char *path) {
    if (atomic_load(&bt_test_sync_fail_n) <= 0) return 0;
    int hit = 0;
    pthread_mutex_lock(&bt_test_sync_fail_mu);
    if (atomic_load(&bt_test_sync_fail_n) > 0 &&
        (!bt_test_sync_fail_substr[0] || strstr(path, bt_test_sync_fail_substr))) {
        atomic_fetch_sub(&bt_test_sync_fail_n, 1);
        hit = 1;
    }
    pthread_mutex_unlock(&bt_test_sync_fail_mu);
    return hit;
}
#endif
static _Atomic int g_test_btree_sync_count;
void btree_test_sync_reset(void) { atomic_store(&g_test_btree_sync_count, 0); }
int  btree_test_sync_count(void) { return atomic_load(&g_test_btree_sync_count); }
#endif

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_delete_impl(const char *path, const char *value, size_t vlen, const uint8_t hash[BT_HASH_SIZE]);
int btree_delete(const char *path, const char *value, size_t vlen, const uint8_t hash[BT_HASH_SIZE]) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_delete_impl(path, value, vlen, hash);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_delete_impl(const char *path, const char *value, size_t vlen,
                 const uint8_t hash[BT_HASH_SIZE]) {
    if (vlen > BT_MAX_VAL_LEN) {
        errno = EINVAL;
        return -1;
    }
#ifdef TEST_BUILD
    if (btree_test_delete_gate_is_bypassed())
        return btree_delete_locked(path, value, vlen, hash);
#endif
    pthread_mutex_t *lock = NULL;
    if (bt_mutation_lock_for(path, &lock) != 0) return -1;
    bt_mutation_lock(lock);
    int rc = btree_delete_locked(path, value, vlen, hash);
    int saved_errno = errno;
    bt_mutation_unlock(lock);
    errno = saved_errno;
    return rc;
}

/* B3a raw leg: the sync itself keeps the exact pre-epoch discipline —
   the file's writer rwlock is held across fdatasync, so concurrent
   btree mutations (which need the same wrlock) can never interleave
   with the flush, and bt_release still propagates grow-time remaps.
   The epoch picks one flusher per registration window; concurrent
   same-path syncers wait on the epoch instead of queueing on the
   wrlock to perform redundant fdatasyncs. */
static int btree_sync_path_raw(const char *path, void *ctx) {
    (void)ctx;
    BtFile bt;
    if (bt_acquire(&bt, path, 1) != 0) return -1;
    int rc = shard_fdatasync(bt.fd);
#ifdef TEST_BUILD
    if (rc == 0 && bt_test_sync_fail_take(path)) { errno = bt_test_sync_fail_errno; rc = -1; }
#endif
    int serr = errno;
    bt_release(&bt);
    if (rc != 0) {
        bt_fault(path, "fdatasync failed", serr);   /* the flusher only; peers see the entry */
        errno = serr;
    }
    return rc;
}

int btree_sync_path(const char *path) {
#ifdef TEST_BUILD
    int synced = 0;
    int rc = durability_epoch_sync_cb(path, DUREPOCH_DOMAIN_BTREE,
                                      btree_sync_path_raw, NULL, &synced);
    if (synced) atomic_fetch_add(&g_test_btree_sync_count, 1);
#else
    int rc = durability_epoch_sync_cb(path, DUREPOCH_DOMAIN_BTREE,
                                      btree_sync_path_raw, NULL, NULL);
#endif
    /* A failed sync must have its durable heal flag before the window can
       react (nothing else is reliable evidence after a failed fdatasync). */
    if (rc != 0) bt_fault_flag(path);
    return rc;
}

/* Validate a page before the existing unchecked decode/search helpers
   touch it. This is guard-only; ordinary B-tree readers are unchanged. */
static uint8_t *guard_checked_page(BtFile *bt, uint32_t id) {
    if (bt_page_size <= 0 || !id ||
        (size_t)id >= bt->map_size / (size_t)bt_page_size) return NULL;
    BtFileHeader *fh = (BtFileHeader *)bt->map;
    if (id >= fh->page_count) return NULL;
    uint8_t *page = bt_page(bt, id);
    BtPageHeader *ph = (BtPageHeader *)page;
    if (ph->page_type > 1 ||
        ph->count > ((size_t)bt_page_size - sizeof(*ph)) / sizeof(uint16_t))
        return NULL;
    size_t slots_end = sizeof(*ph) + (size_t)ph->count * sizeof(uint16_t);
    if (ph->data_end < slots_end || ph->data_end > (size_t)bt_page_size)
        return NULL;
    char prev[BT_MAX_VAL_LEN]; size_t prev_len = 0;
    for (uint32_t i = 0; i < ph->count; i++) {
        size_t off = bt_load_u16(page + sizeof(*ph) + i * sizeof(uint16_t));
        if (off < ph->data_end || off > (size_t)bt_page_size - 2) return NULL;
        uint8_t *e = page + off;
        size_t n = entry_data_len(e);
        if (n > (size_t)bt_page_size - off - 2) return NULL;
        if (ph->page_type == 1) {
            if (n < 1 + BT_HASH_SIZE) return NULL;
            size_t prefix = leaf_entry_prefix_len(e);
            size_t suffix = leaf_entry_suffix_len(e);
            if ((i % BT_LEAF_RESTART_K == 0 && prefix != 0) ||
                prefix > prev_len || prefix + suffix > BT_MAX_VAL_LEN)
                return NULL;
            char key[BT_MAX_VAL_LEN];
            memcpy(key, prev, prefix);
            memcpy(key + prefix, leaf_entry_suffix(e), suffix);
            size_t len = prefix + suffix;
            if (i && val_cmp(prev, prev_len, key, len) > 0) return NULL;
            memcpy(prev, key, len); prev_len = len;
        } else {
            if (n < BT_HASH_SIZE + 4 ||
                n - BT_HASH_SIZE - 4 > BT_MAX_VAL_LEN) return NULL;
            size_t len = int_entry_vlen(e);
            if (i && val_cmp(prev, prev_len, int_entry_value(e), len) > 0)
                return NULL;
            memcpy(prev, int_entry_value(e), len); prev_len = len;
            uint32_t child = entry_child(e);
            if (!child || child >= fh->page_count ||
                (size_t)child >= bt->map_size / (size_t)bt_page_size)
                return NULL;
        }
    }
    if (ph->next_leaf >= fh->page_count ||
        (ph->next_leaf &&
         (size_t)ph->next_leaf >= bt->map_size / (size_t)bt_page_size))
        return NULL;
    return page;
}

/* ========== Structural verifier (self-heal stage 1) ========== */

typedef struct { const char *v; size_t vl; const uint8_t *h; } VfyKey;

typedef struct {
    BtFile *bt;
    BtFileHeader *fh;
    uint8_t *visited;          /* bitmap over page ids */
    uint32_t *leaves;          /* leaf page ids in DFS order */
    uint32_t n_leaves;
    uint32_t pages_reached;
    uint64_t live, tomb;
    char prev_v[BT_MAX_VAL_LEN]; size_t prev_vl; uint8_t prev_h[BT_HASH_SIZE]; int have_prev;
    BtVerifyReport *rep;
} VfyCtx;

static int vfy_fail(VfyCtx *c, const char *fmt, uint32_t a, uint32_t b) {
    if (c->rep && !c->rep->reason[0]) snprintf(c->rep->reason, sizeof c->rep->reason, fmt, a, b);
    return -1;
}

static int vfy_key_in(const VfyKey *lo, const VfyKey *hi, const char *v, size_t vl, const uint8_t *h) {
    if (lo && val_hash_cmp(v, vl, h, lo->v, lo->vl, lo->h) < 0) return 0;
    if (hi && val_hash_cmp(v, vl, h, hi->v, hi->vl, hi->h) >= 0) return 0;
    return 1;
}

/* Returns 0 clean, -1 damaged (reason recorded). */
static int vfy_node(VfyCtx *c, uint32_t id, uint32_t depth, const VfyKey *lo, const VfyKey *hi) {
    BtFileHeader *fh = c->fh;
    if (depth > fh->height || depth > 32) return vfy_fail(c, "page %u deeper than height (depth %u)", id, depth);
    if (!id || id >= fh->page_count) return vfy_fail(c, "page id %u out of range (page_count %u)", id, fh->page_count);
    if (c->visited[id >> 3] & (1u << (id & 7))) return vfy_fail(c, "page %u reached twice (via depth %u)", id, depth);
    c->visited[id >> 3] |= (uint8_t)(1u << (id & 7));
    uint8_t *page = guard_checked_page(c->bt, id);
    if (!page) return vfy_fail(c, "page %u fails the page check (depth %u)", id, depth);
    BtPageHeader *ph = (BtPageHeader *)page;
    c->pages_reached++;

    if (ph->page_type == 1) {
        if (depth != fh->height) return vfy_fail(c, "leaf %u at depth %u (height differs)", id, depth);
        if (c->n_leaves >= fh->page_count) return vfy_fail(c, "leaf %u: more leaves than pages (%u)", id, c->n_leaves);
        c->leaves[c->n_leaves++] = id;
        unsigned d0 = bt_tl_damage;
        LeafIter it; leaf_iter_init(&it, page);
        uint32_t live = 0;
        while (leaf_iter_next(&it)) {
            live++;
            if (!vfy_key_in(lo, hi, it.key_buf, it.key_len, it.hash))
                return vfy_fail(c, "leaf %u entry %u outside its parent bounds", id, (uint32_t)it.slot_idx);
            if (c->have_prev &&
                val_hash_cmp(c->prev_v, c->prev_vl, c->prev_h, it.key_buf, it.key_len, it.hash) >= 0)
                return vfy_fail(c, "leaf %u entry %u out of order", id, (uint32_t)it.slot_idx);
            memcpy(c->prev_v, it.key_buf, it.key_len); c->prev_vl = it.key_len;
            memcpy(c->prev_h, it.hash, BT_HASH_SIZE); c->have_prev = 1;
        }
        if (bt_tl_damage != d0) return vfy_fail(c, "leaf %u: undecodable entries (%u)", id, 0);
        c->live += live;
        c->tomb += ph->count - live;
        return 0;
    }

    /* Internal page. */
    if (depth >= fh->height) return vfy_fail(c, "internal page %u at the leaf level (depth %u)", id, depth);
    VfyKey cur_lo = lo ? *lo : (VfyKey){NULL, 0, NULL};
    int have_lo = lo != NULL;
    uint32_t n = ph->count;
    VfyKey prev_sep = {NULL, 0, NULL};
    int have_prev_sep = 0;
    uint32_t child = ph->next_leaf;   /* leftmost */
    for (uint32_t i = 0; i <= n; i++) {
        VfyKey sep = {NULL, 0, NULL};
        const VfyKey *child_hi = hi;
        if (i < n) {
            uint8_t *e = page_entry(page, (int)i);
            sep.v = int_entry_value(e); sep.vl = int_entry_vlen(e); sep.h = int_entry_hash(e);
            if (have_prev_sep && val_hash_cmp(prev_sep.v, prev_sep.vl, prev_sep.h, sep.v, sep.vl, sep.h) >= 0)
                return vfy_fail(c, "internal %u separator %u out of order", id, i);
            if (!vfy_key_in(lo, hi, sep.v, sep.vl, sep.h))
                return vfy_fail(c, "internal %u separator %u outside its parent bounds", id, i);
            child_hi = &sep;
        }
        if (vfy_node(c, child, depth + 1, have_lo ? &cur_lo : NULL, child_hi) != 0) return -1;
        if (i < n) {
            prev_sep = sep; have_prev_sep = 1;
            cur_lo = sep; have_lo = 1;
            child = entry_child(page_entry(page, (int)i));
        }
    }
    return 0;
}

int btree_verify_file(const char *path, int fix_counters,
                      bt_verify_result *out, BtVerifyReport *rep) {
    if (rep) memset(rep, 0, sizeof *rep);
    if (out) *out = BT_VERIFY_DAMAGED;
    BtFile bt;
    if (bt_acquire(&bt, path, fix_counters ? 1 : 0) != 0) return -1;
    BtFileHeader *fh = (BtFileHeader *)bt.map;
    VfyCtx c; memset(&c, 0, sizeof c);
    c.bt = &bt; c.fh = fh; c.rep = rep;
    int rc = 0;
    bt_verify_result res = BT_VERIFY_DAMAGED;

    if (bt_page_size <= 0 || bt.map_size < (size_t)bt_page_size * 2 || fh->page_count < 2 ||
        (size_t)fh->page_count * (size_t)bt_page_size > bt.map_size ||
        !fh->root_page || fh->root_page >= fh->page_count ||
        !fh->last_leaf_page || fh->last_leaf_page >= fh->page_count ||
        fh->height < 1 || fh->height > 32) {
        vfy_fail(&c, "file header out of range (page_count %u, height %u)", fh->page_count, fh->height);
        goto done;
    }
    c.visited = calloc(((size_t)fh->page_count >> 3) + 1, 1);
    c.leaves = calloc(fh->page_count, sizeof(uint32_t));
    if (!c.visited || !c.leaves) { rc = -1; errno = ENOMEM; goto done; }

    unsigned d0 = bt_tl_damage;
    if (vfy_node(&c, fh->root_page, 1, NULL, NULL) != 0) goto done;
    if (bt_tl_damage != d0) { vfy_fail(&c, "undecodable page met (%u)", 0, 0); goto done; }

    /* Unreferenced pages: harmless if empty or internal (a torn-but-inert split can leave
       them), but the O_DIRECT leaf scan reads every leaf-typed page physically, so an
       unreferenced leaf that holds live entries would surface in contains/like/regex/
       exists results: that is damage. */
    for (uint32_t id = 1; id < fh->page_count; id++) {
        if (c.visited[id >> 3] & (1u << (id & 7))) continue;
        BtPageHeader *oph = (BtPageHeader *)bt_page(&bt, id);
        if (oph->page_type != 1 || oph->count == 0) continue;
        uint8_t *opg = guard_checked_page(&bt, id);
        unsigned od0 = bt_tl_damage;
        int live_orphan = 1;
        if (opg) {
            LeafIter oit; leaf_iter_init(&oit, opg);
            live_orphan = leaf_iter_next(&oit) || bt_tl_damage != od0;
        }
        if (live_orphan) {
            vfy_fail(&c, "page %u is an unreferenced leaf holding entries (%u)", id, oph->count);
            goto done;
        }
    }

    /* Leaf chain == DFS leaf order. */
    for (uint32_t i = 0; i < c.n_leaves; i++) {
        uint8_t *pg = guard_checked_page(&bt, c.leaves[i]);
        BtPageHeader *ph = (BtPageHeader *)pg;
        uint32_t want_prev = i ? c.leaves[i - 1] : 0;
        uint32_t want_next = i + 1 < c.n_leaves ? c.leaves[i + 1] : 0;
        if (!pg || ph->prev_leaf != want_prev || ph->next_leaf != want_next) {
            vfy_fail(&c, "leaf %u: chain pointers do not match the tree order (%u)", c.leaves[i], i);
            goto done;
        }
    }
    if (!c.n_leaves || c.leaves[c.n_leaves - 1] != fh->last_leaf_page) {
        vfy_fail(&c, "last_leaf_page %u is not the rightmost leaf (%u)", fh->last_leaf_page,
                 c.n_leaves ? c.leaves[c.n_leaves - 1] : 0);
        goto done;
    }

    res = BT_VERIFY_OK;
    if (fh->entry_count != c.live) {
        res = BT_VERIFY_COUNTERS;
        if (rep) snprintf(rep->reason, sizeof rep->reason, "entry_count %llu, walked %llu",
                          (unsigned long long)fh->entry_count, (unsigned long long)c.live);
        if (fix_counters) {
            fh->entry_count = c.live;
            if (shard_fdatasync(bt.fd) != 0) { rc = -1; goto done; }
            res = BT_VERIFY_OK;
            if (rep) rep->counters_fixed = 1;
        }
    }
done:
    if (rep) {
        rep->live_entries = c.live; rep->tomb_entries = c.tomb;
        rep->pages_reached = c.pages_reached;
        rep->orphan_pages = fh->page_count > 1 && c.pages_reached < fh->page_count - 1
                                ? fh->page_count - 1 - c.pages_reached : 0;
    }
    free(c.visited); free(c.leaves);
    bt_release(&bt);
    if (out) *out = res;
    return rc;
}

/* 0 = fully enumerated equality range; -1 = unproven (including caller
   collection cap). Never interprets an acquisition failure as absence. */
/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_guard_eq_impl(const char *path, const char *value, size_t vlen, bt_result_cb cb, void *ctx);
int btree_guard_eq(const char *path, const char *value, size_t vlen, bt_result_cb cb, void *ctx) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_guard_eq_impl(path, value, vlen, cb, ctx);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_guard_eq_impl(const char *path, const char *value, size_t vlen,
                   bt_result_cb cb, void *ctx) {
    BtFile bt;
    if (bt_acquire(&bt, path, 0) != 0) return -1;
    int rc = -1;
    if (bt_page_size < (int)sizeof(BtPageHeader) ||
        bt.map_size < sizeof(BtFileHeader)) goto done;
    BtFileHeader *fh = (BtFileHeader *)bt.map;
    if (fh->magic != BT_MAGIC || !fh->root_page ||
        fh->page_count > bt.map_size / (size_t)bt_page_size) goto done;
    uint32_t id = fh->root_page;
    size_t hops = 0;
    uint8_t *page;
    for (;;) {
        if (++hops > fh->page_count) goto done;
        page = guard_checked_page(&bt, id);
        if (!page) goto done;
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        int pos = page_bsearch(page, value, vlen);
        id = pos ? entry_child(page_entry(page, pos - 1)) : ph->next_leaf;
    }
    while (id) {
        page = guard_checked_page(&bt, id);
        if (!page || ((BtPageHeader *)page)->page_type != 1) goto done;
        LeafIter it; leaf_iter_init(&it, page);
        if (leaf_iter_seek(&it, page_bsearch(page, value, vlen))) {
            do {
                int cmp = val_cmp(it.key_buf, it.key_len, value, vlen);
                if (cmp > 0) { rc = 0; goto done; }
                if (cmp == 0 && cb(it.key_buf, it.key_len, it.hash, ctx) < 0)
                    goto done;
            } while (leaf_iter_next(&it));
        }
        id = ((BtPageHeader *)page)->next_leaf;
        if (id && ++hops > fh->page_count) goto done;
    }
    rc = 0;
done:
    bt_release(&bt);
    return rc;
}

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_search_impl(const char *path, const char *value, size_t vlen, bt_result_cb cb, void *ctx);
int btree_search(const char *path, const char *value, size_t vlen, bt_result_cb cb, void *ctx) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_search_impl(path, value, vlen, cb, ctx);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_search_impl(const char *path, const char *value, size_t vlen,
                  bt_result_cb cb, void *ctx) {
    BtFile bt;
#ifdef TEST_BUILD
    if (bt_test_take_walk_open_failure(path)) { errno = EIO; return -1; }
#endif
    /* Fail closed: a lost acquire must reach the caller as an error, not
       as a silently-empty shard (the caller's callback never ran). An
       absent shard file is the one non-failure — it IS empty. */
    int acq = bt_acquire_shard_reader(&bt, path);
    if (acq < 0) return -1;
    if (acq == 0) return 0;
    BtFileHeader *fh = (BtFileHeader *)bt.map;

    /* Traverse to leaf */
    uint32_t page_id = fh->root_page;
    uint32_t hops = 0;
    while (1) {
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        if (BT_HOP_TRIPPED(&bt, hops)) { page_id = 0; break; }
        int pos = page_bsearch(page, value, vlen);
        if (pos == 0) page_id = ph->next_leaf;
        else page_id = entry_child(page_entry(page, pos - 1));
    }

    /* Scan leaf chain for all matching entries */
    while (page_id != 0) {
        if (BT_HOP_TRIPPED(&bt, hops)) break;
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        int pos = page_bsearch(page, value, vlen);

        LeafIter it;
        leaf_iter_init(&it, page);
        if (leaf_iter_seek(&it, pos)) {
            do {
                if (val_cmp(it.key_buf, it.key_len, value, vlen) != 0) goto done;
                if (cb(it.key_buf, it.key_len, it.hash, ctx) < 0) goto done;
            } while (leaf_iter_next(&it));
        }
        page_id = ph->next_leaf;
    }
done:
    bt_release(&bt);
    return 0;
}

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_range_ex_impl(const char *path, const char *min_val, size_t min_len, int min_exclusive, const char *max_val, size_t max_len, int max_exclusive, bt_result_cb cb, void *ctx);
int btree_range_ex(const char *path, const char *min_val, size_t min_len, int min_exclusive, const char *max_val, size_t max_len, int max_exclusive, bt_result_cb cb, void *ctx) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_range_ex_impl(path, min_val, min_len, min_exclusive, max_val, max_len, max_exclusive, cb, ctx);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_range_ex_impl(const char *path,
                    const char *min_val, size_t min_len, int min_exclusive,
                    const char *max_val, size_t max_len, int max_exclusive,
                    bt_result_cb cb, void *ctx) {
    BtFile bt;
#ifdef TEST_BUILD
    if (bt_test_take_walk_open_failure(path)) { errno = EIO; return -1; }
#endif
    int acq = bt_acquire_shard_reader(&bt, path);
    if (acq < 0) return -1;   /* fail closed */
    if (acq == 0) return 0;   /* absent shard: empty walk */
    BtFileHeader *fh = (BtFileHeader *)bt.map;

    /* Traverse to leaf for min_val */
    uint32_t page_id = fh->root_page;
    uint32_t hops = 0;
    while (1) {
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        if (BT_HOP_TRIPPED(&bt, hops)) { page_id = 0; break; }
        int pos = page_bsearch(page, min_val, min_len);
        if (pos == 0) page_id = ph->next_leaf;
        else page_id = entry_child(page_entry(page, pos - 1));
    }

    /* Scan leaf chain from min to max */
    while (page_id != 0) {
        if (BT_HOP_TRIPPED(&bt, hops)) break;
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        int start = page_bsearch(page, min_val, min_len);

        LeafIter it;
        leaf_iter_init(&it, page);
        if (leaf_iter_seek(&it, start)) {
            do {
                int cmp_max = val_cmp_max(it.key_buf, it.key_len, max_val, max_len);
                if (cmp_max > 0) goto range_done;
                if (max_exclusive && cmp_max == 0) goto range_done;
                if (min_exclusive && val_cmp(it.key_buf, it.key_len, min_val, min_len) == 0)
                    continue;
                if (cb(it.key_buf, it.key_len, it.hash, ctx) < 0) goto range_done;
            } while (leaf_iter_next(&it));
        }
        page_id = ph->next_leaf;
    }
range_done:
    bt_release(&bt);
    return 0;
}

int btree_range(const char *path,
                 const char *min_val, size_t min_len,
                 const char *max_val, size_t max_len,
                 bt_result_cb cb, void *ctx) {
    return btree_range_ex(path, min_val, min_len, 0, max_val, max_len, 0,
                          cb, ctx);
}

/* Descending range scan. See header for rationale. */
typedef struct {
    uint8_t key[BT_MAX_VAL_LEN];
    size_t  key_len;
    uint8_t hash[BT_HASH_SIZE];
} DescEntrySnap;

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_range_desc_ex_impl(const char *path, const char *min_val, size_t min_len, int min_exclusive, const char *max_val, size_t max_len, int max_exclusive, bt_result_cb cb, void *ctx);
int btree_range_desc_ex(const char *path, const char *min_val, size_t min_len, int min_exclusive, const char *max_val, size_t max_len, int max_exclusive, bt_result_cb cb, void *ctx) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_range_desc_ex_impl(path, min_val, min_len, min_exclusive, max_val, max_len, max_exclusive, cb, ctx);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_range_desc_ex_impl(const char *path,
                         const char *min_val, size_t min_len, int min_exclusive,
                         const char *max_val, size_t max_len, int max_exclusive,
                         bt_result_cb cb, void *ctx) {
    BtFile bt;
#ifdef TEST_BUILD
    if (bt_test_take_walk_open_failure(path)) { errno = EIO; return -1; }
#endif
    int acq = bt_acquire_shard_reader(&bt, path);
    if (acq < 0) return -1;   /* fail closed */
    if (acq == 0) return 0;   /* absent shard: empty walk */
    BtFileHeader *fh = (BtFileHeader *)bt.map;

    /* Step 1: descend to leftmost leaf, then walk next_leaf chain to collect
       every leaf page ID in forward order. We don't have prev_leaf in the
       header, so reverse iteration has to replay this list backward. */
    uint32_t *leaves = NULL;
    size_t leaf_count = 0, leaf_cap = 0;

    uint32_t page_id = fh->root_page;
    uint32_t hops = 0;
    while (1) {
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        if (BT_HOP_TRIPPED(&bt, hops)) { page_id = 0; break; }
        /* Internal node: next_leaf stores the leftmost child. */
        page_id = ph->next_leaf;
    }
    while (page_id != 0) {
        if (BT_HOP_TRIPPED(&bt, hops)) break;
        if (leaf_count >= leaf_cap) {
            leaf_cap = leaf_cap ? leaf_cap * 2 : 1024;
            uint32_t *nl = realloc(leaves, leaf_cap * sizeof(uint32_t));
            if (!nl) { free(leaves); bt_release(&bt); return -1; }
            leaves = nl;
        }
        leaves[leaf_count++] = page_id;
        BtPageHeader *ph = (BtPageHeader *)bt_page(&bt, page_id);
        page_id = ph->next_leaf;
    }

    /* Step 2: iterate leaves right-to-left. Within each leaf, decode entries
       forward (prefix compression forces forward reconstruction) into a
       local snapshot array, then replay entries in reverse applying the
       [min, max] range filter. Stop early if the callback returns < 0.

       Leaves are key-ordered ascending. Before paying the decode cost on a
       leaf, peek its slot-0 anchor key:
         - If first_key > max_val → every entry in leaf is > max_val, skip.
         - If first_key < min_val → every entry here still ≥ first_key but
           prior (leftward) leaves can only have smaller keys. We stop the
           whole walk after processing this leaf. */
    int stop = 0;
    for (int li = (int)leaf_count - 1; li >= 0 && !stop; li--) {
        uint8_t *page = bt_page(&bt, leaves[li]);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->count == 0) continue;

        /* Cheap first-key peek: slot 0 is always an anchor, so one leaf_iter
           step materialises its full key without touching the rest of the
           leaf. */
        LeafIter peek;
        leaf_iter_init(&peek, page);
        if (!leaf_iter_next(&peek)) continue;
        int peek_vs_max = val_cmp_max(peek.key_buf, peek.key_len, max_val, max_len);
        if (peek_vs_max > 0) continue;
        if (max_exclusive && peek_vs_max == 0 && ph->count == 1) continue;

        /* CID 1693867 - header value from trusted index file, triage */
        DescEntrySnap *snaps = malloc((size_t)ph->count * sizeof(DescEntrySnap));
        if (!snaps) break;
        size_t n = 0;

        LeafIter it;
        leaf_iter_init(&it, page);
        while (leaf_iter_next(&it) && n < ph->count) {
            size_t kl = it.key_len;
            if (kl > BT_MAX_VAL_LEN) kl = BT_MAX_VAL_LEN;
            memcpy(snaps[n].key, it.key_buf, kl);
            snaps[n].key_len = kl;
            memcpy(snaps[n].hash, it.hash, BT_HASH_SIZE);
            n++;
        }

        for (int i = (int)n - 1; i >= 0 && !stop; i--) {
            int cmp_max = val_cmp_max(snaps[i].key, snaps[i].key_len, max_val, max_len);
            if (cmp_max > 0) continue;                 /* beyond max, skip */
            if (max_exclusive && cmp_max == 0) continue;

            int cmp_min = val_cmp(snaps[i].key, snaps[i].key_len, min_val, min_len);
            if (cmp_min < 0) { stop = 1; break; }      /* below min, done */
            if (min_exclusive && cmp_min == 0) continue;

            if (cb((const char *)snaps[i].key, snaps[i].key_len,
                   snaps[i].hash, ctx) < 0) {
                stop = 1;
                break;
            }
        }
        free(snaps);
    }

    free(leaves);
    bt_release(&bt);
    return 0;
}

/* ========== Streaming range iterator ==========
   Pulls one entry at a time so a caller can drive a k-way merge across
   multiple btrees (cursor pagination over per-shard indexes) without
   collecting every entry into a per-shard buffer. Holds the btree's rdlock
   for its lifetime. */

struct BtRangeIter {
    BtFile bt;
    char   path[PATH_MAX];   /* for the self-heal damage hook */
    int    valid;            /* 0 once finished — bt has been released */
    int    desc;
    /* Bounds */
    char   min_val[BT_MAX_VAL_LEN];
    size_t min_len;
    int    min_exclusive;
    char   max_val[BT_MAX_VAL_LEN];
    size_t max_len;
    int    max_exclusive;
    /* Last-yielded snapshot — pointers returned to caller stay valid until
       the next iter_next call. */
    char    yield_value[BT_MAX_VAL_LEN];
    size_t  yield_vlen;
    uint8_t yield_hash[BT_HASH_SIZE];
    /* ASC state — straight forward leaf-chain walk. */
    uint32_t fwd_page_id;    /* current leaf page (0 = exhausted) */
    uint32_t fwd_hops;       /* descent + chain hops so far (cycle bound) */
    LeafIter fwd_leaf;       /* prefix-decode state for the current page */
    int      fwd_pending;    /* leaf_iter is positioned AT a valid entry — yield
                                without advancing (set by initial seek and by
                                advancing into a fresh leaf). */
    /* DESC state — pre-collected leaf list, walked right-to-left, and a
       per-leaf decoded snapshot consumed back-to-front. */
    uint32_t      *desc_leaves;
    size_t         desc_leaf_count;
    int            desc_li;       /* index into desc_leaves[] */
    DescEntrySnap *desc_snaps;
    int            desc_snap_n;
    int            desc_snap_i;   /* index walking right-to-left */
};

/* Walk to the leaf containing min_val and position fwd_leaf at the first
   slot >= min_val. The leaf-iter prefix-decode state must be primed by
   walking from the nearest anchor — leaf_iter_seek does that for us. Sets
   fwd_page_id = 0 if no such leaf exists. */
static void iter_seek_fwd(BtRangeIter *it) {
    BtFileHeader *fh = (BtFileHeader *)it->bt.map;
    uint32_t page_id = fh->root_page;
    uint32_t hops = 0;
    while (1) {
        uint8_t *page = bt_page(&it->bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        if (BT_HOP_TRIPPED(&it->bt, hops)) { page_id = 0; break; }
        int pos = page_bsearch(page, it->min_val, it->min_len);
        if (pos == 0) page_id = ph->next_leaf;
        else page_id = entry_child(page_entry(page, pos - 1));
    }
    it->fwd_hops = hops;
    /* Walk forward across leaves until we find one with an in-range slot. */
    while (page_id != 0) {
        if (BT_HOP_TRIPPED(&it->bt, it->fwd_hops)) { page_id = 0; break; }
        uint8_t *page = bt_page(&it->bt, page_id);
        int start = page_bsearch(page, it->min_val, it->min_len);
        leaf_iter_init(&it->fwd_leaf, page);
        if (leaf_iter_seek(&it->fwd_leaf, start)) {
            it->fwd_page_id = page_id;
            it->fwd_pending = 1;  /* yield this entry without advancing */
            return;
        }
        /* Empty leaf or all entries past max — try next. */
        BtPageHeader *ph = (BtPageHeader *)page;
        page_id = ph->next_leaf;
    }
    it->fwd_page_id = 0;
}

/* Walk forward leaf chain until a slot is in-range, copy into yield_*, and
   return 1. Returns 0 when exhausted. */
static int iter_next_fwd(BtRangeIter *it) {
    while (it->fwd_page_id != 0) {
        if (it->fwd_pending) {
            /* Initial-seek state or fresh-leaf state — fwd_leaf is already
               positioned on a valid entry; yield without advancing. */
            it->fwd_pending = 0;
        } else if (!leaf_iter_next(&it->fwd_leaf)) {
            /* Page exhausted — advance to next leaf and retry. */
            BtPageHeader *ph = (BtPageHeader *)bt_page(&it->bt, it->fwd_page_id);
            uint32_t next = ph->next_leaf;
            if (next == 0 || BT_HOP_TRIPPED(&it->bt, it->fwd_hops)) {
                it->fwd_page_id = 0;
                return 0;
            }
            it->fwd_page_id = next;
            leaf_iter_init(&it->fwd_leaf, bt_page(&it->bt, next));
            /* Slot 0 of every leaf is an anchor (full-key suffix), so the
               first leaf_iter_next decodes correctly without seek. */
            continue;
        }

        /* max_len == 0 is the iter's unbounded-above convention (BTRI
           ordered walks pass NULL,0 so the NULL tier [0x01]... is walked
           at the ASC tail — §2.5). Explicit bounds always carry the
           [0x00] tier prefix, so len 0 can only mean "no upper bound". */
        if (it->max_len > 0) {
            int cmp_max = val_cmp_max(it->fwd_leaf.key_buf, it->fwd_leaf.key_len,
                                      it->max_val, it->max_len);
            if (cmp_max > 0) { it->fwd_page_id = 0; return 0; }
            if (it->max_exclusive && cmp_max == 0) { it->fwd_page_id = 0; return 0; }
        }
        if (it->min_exclusive &&
            val_cmp(it->fwd_leaf.key_buf, it->fwd_leaf.key_len,
                    it->min_val, it->min_len) == 0) continue;

        it->yield_vlen = it->fwd_leaf.key_len;
        if (it->yield_vlen > BT_MAX_VAL_LEN) it->yield_vlen = BT_MAX_VAL_LEN;
        memcpy(it->yield_value, it->fwd_leaf.key_buf, it->yield_vlen);
        memcpy(it->yield_hash, it->fwd_leaf.hash, BT_HASH_SIZE);
        return 1;
    }
    return 0;
}

static int iter_load_desc_snap(BtRangeIter *it);

/* Initialise DESC walk by seeking to the leaf containing entries ≤
   max_val.  Mirrors iter_seek_fwd's tree descent, but targets the
   upper bound: at each internal node, find the rightmost child whose
   subtree could contain keys ≤ max_val.  The leftward chain walk
   then continues from there via iter_load_desc_snap (prev_leaf).

   Without this seek, the previous version started at last_leaf_page
   (the file's rightmost leaf) and walked leftward leaf-by-leaf
   checking each leaf's first-key against max_val.  For a 38M-row
   composite with bounds like ["Cogito", "Cogito\xff×4"] that meant
   walking from "Zoltan…" all the way back to "Cogito…" through
   every leaf in between — hundreds of thousands of cold page faults
   regardless of selectivity.  Tree descent reaches the target leaf
   in O(log N) page reads instead.

   Open-bound case (max_len == 4 && max_val == "\xff\xff\xff\xff",
   the convention used for "no upper limit"): falls back to
   last_leaf_page since the descent would land there anyway. */
static int iter_init_desc_leaves(BtRangeIter *it) {
    BtFileHeader *fh = (BtFileHeader *)it->bt.map;
    uint32_t page_id;

    /* Convention: max_val = "\xff\xff\xff\xff" (4 bytes) means
       "unbounded above" — caller wants a full-range desc walk. Skip
       the descent and go straight to the rightmost leaf. */
    /* BTRI: callers prefix bounds with the 0x00 tier byte — the sentinel
       becomes [0x00][ff ff ff ff] (5 bytes). Accept the legacy bare form
       defensively. max_len == 0 is the iter's unbounded-above convention
       (BTRI ordered walks pass NULL,0 so the NULL tier [0x01]... leads the
       DESC walk — §2.5). */
    int unbounded = (it->max_len == 0) ||
                    (it->max_len == 5 &&
                     it->max_val[0] == 0x00 &&
                     it->max_val[1] == (char)0xff && it->max_val[2] == (char)0xff &&
                     it->max_val[3] == (char)0xff && it->max_val[4] == (char)0xff) ||
                    (it->max_len == 4 &&
                     it->max_val[0] == (char)0xff && it->max_val[1] == (char)0xff &&
                     it->max_val[2] == (char)0xff && it->max_val[3] == (char)0xff);
    if (unbounded) {
        page_id = fh->last_leaf_page;
    } else {
        /* Descend root → leaf finding the subtree that could contain
           entries ≤ max_val.  page_bsearch returns the first entry ≥
           target; we want the subtree of the largest key ≤ max_val,
           which is the child just BEFORE that first ≥-target entry
           (unless an exact match exists, in which case it's that
           entry's own child). */
        page_id = fh->root_page;
        uint32_t desc_page_count = fh->page_count;
        uint32_t desc_hops = 0;
        while (page_id != 0) {
            /* page_id comes from an on-disk child/next_leaf pointer that
               may be corrupted; bound it against the file's actual
               page_count and cap total hops at page_count so a corrupted
               cycle can't spin forever (CID 1696448). */
            if (page_id >= desc_page_count || ++desc_hops > desc_page_count) {
                page_id = 0;
                break;
            }
            uint8_t *page = bt_page(&it->bt, page_id);
            BtPageHeader *ph = (BtPageHeader *)page;
            if (ph->page_type == 1) break;
            int pos = page_bsearch(page, it->max_val, it->max_len);
            if (pos < (int)ph->count) {
                /* If entry[pos] == max_val, descend its own child (which
                   contains keys with that separator and above-within-range). */
                uint8_t *e = page_entry(page, pos);
                if (val_cmp(int_entry_value(e), int_entry_vlen(e),
                            it->max_val, it->max_len) == 0) {
                    page_id = entry_child(e);
                    continue;
                }
            }
            /* No exact match: descend the child immediately before pos. */
            if (pos == 0) page_id = ph->next_leaf;
            else          page_id = entry_child(page_entry(page, pos - 1));
        }
    }

    /* desc_leaves repurposed as a single-slot cursor holding the
       page id of the leaf to load next. desc_leaf_count == 1 means
       the cursor is armed; desc_li == 0 keeps the existing
       "armed" sentinel logic in iter_next_desc satisfied. */
    it->desc_leaves = malloc(sizeof(uint32_t));
    if (!it->desc_leaves) {
        LOG_ERROR(LOG_SUB_BTREE, "iter_init_desc_leaves: malloc(%zu) failed for desc cursor", sizeof(uint32_t));
        return -1;
    }
    it->desc_leaves[0] = page_id;
    it->desc_leaf_count = (page_id != 0) ? 1 : 0;
    it->desc_li = (int)it->desc_leaf_count - 1;
    it->desc_snap_i = -1;
    if (it->desc_li >= 0) iter_load_desc_snap(it);
    return 0;
}

/* Load one leaf snapshot and advance the cursor leftward via ph->prev_leaf.
   Skips empty leaves and leaves entirely past max bound by repeating the
   step-left. Returns 1 on a successful load (snap is ready), 0 when the
   chain is drained. */
static int iter_load_desc_snap(BtRangeIter *it) {
    while (it->desc_leaves[0] != 0) {
        uint32_t cur_id = it->desc_leaves[0];
        uint8_t *page = bt_page(&it->bt, cur_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        uint32_t prev_id = ph->prev_leaf;

        /* Always advance the cursor BEFORE deciding to skip/load — the
           cursor must point at "next leaf to consider" on return. */
        it->desc_leaves[0] = prev_id;

        if (ph->count == 0) continue;

        /* Cheap left-bound check: anchor at slot 0 carries the leaf's first
           full key. If first_key > max_val every entry here is past max — skip.
           max_len == 0 = unbounded above: never skip. */
        LeafIter peek;
        leaf_iter_init(&peek, page);
        if (!leaf_iter_next(&peek)) continue;
        if (it->max_len > 0) {
            int peek_vs_max = val_cmp_max(peek.key_buf, peek.key_len, it->max_val, it->max_len);
            if (peek_vs_max > 0) continue;
            if (it->max_exclusive && peek_vs_max == 0 && ph->count == 1) continue;
        }

        free(it->desc_snaps);
        it->desc_snaps = malloc((size_t)ph->count * sizeof(DescEntrySnap));
        if (!it->desc_snaps) return 0;
        it->desc_snap_n = 0;

        LeafIter lit;
        leaf_iter_init(&lit, page);
        while (leaf_iter_next(&lit) && it->desc_snap_n < (int)ph->count) {
            size_t kl = lit.key_len;
            if (kl > BT_MAX_VAL_LEN) kl = BT_MAX_VAL_LEN;
            memcpy(it->desc_snaps[it->desc_snap_n].key, lit.key_buf, kl);
            it->desc_snaps[it->desc_snap_n].key_len = kl;
            memcpy(it->desc_snaps[it->desc_snap_n].hash, lit.hash, BT_HASH_SIZE);
            it->desc_snap_n++;
        }
        it->desc_snap_i = it->desc_snap_n - 1;
        return 1;
    }
    return 0;
}

/* Backward walk: pop snaps right-to-left, advance to previous leaf when a
   leaf is drained, applying [min, max] bounds. Returns 1 on yield, 0 when
   exhausted. */
static int iter_next_desc(BtRangeIter *it) {
    if (!it->desc_leaves) {
        /* coverity[forward_null] iter_init_desc_leaves handles a NULL
           it->desc_leaves explicitly — see the malloc-on-first /
           realloc-on-grow conditional at btree.c:1483. */
        if (iter_init_desc_leaves(it) < 0) return 0;
    }

    while (1) {
        if (it->desc_snap_i < 0) {
            /* Current snap drained — try to load the next leaf leftward.
               iter_load_desc_snap follows ph->prev_leaf via the
               single-slot cursor desc_leaves[0]; returns 0 when chain
               exhausts. */
            if (!iter_load_desc_snap(it)) return 0;
            continue;
        }
        DescEntrySnap *s = &it->desc_snaps[it->desc_snap_i--];

        if (it->max_len > 0) {
            int cmp_max = val_cmp_max(s->key, s->key_len, it->max_val, it->max_len);
            if (cmp_max > 0) continue;
            if (it->max_exclusive && cmp_max == 0) continue;
        }

        int cmp_min = val_cmp(s->key, s->key_len, it->min_val, it->min_len);
        if (cmp_min < 0) return 0;  /* below min — every leftward entry is smaller */
        if (it->min_exclusive && cmp_min == 0) continue;

        it->yield_vlen = s->key_len;
        memcpy(it->yield_value, s->key, it->yield_vlen);
        memcpy(it->yield_hash, s->hash, BT_HASH_SIZE);
        return 1;
    }
}

BtRangeIter *btree_range_iter_open(const char *path,
                                   const char *min_val, size_t min_len, int min_exclusive,
                                   const char *max_val, size_t max_len, int max_exclusive,
                                   int desc) {
#ifdef TEST_BUILD
    if (bt_test_take_range_open_failure(path)) {
        errno = EIO;
        return NULL;
    }
#endif
    BtRangeIter *it = calloc(1, sizeof(*it));
    if (!it) {
        LOG_ERROR(LOG_SUB_BTREE, "btree_range_iter_open %s: calloc(BtRangeIter) failed", path);
        return NULL;
    }
    snprintf(it->path, sizeof it->path, "%s", path);
    int acq = bt_acquire_shard_reader(&it->bt, path);
    if (acq < 0) { free(it); return NULL; }
    if (acq == 0) {
        /* Absent shard: hand back an exhausted iterator (valid == 0 —
           next() yields nothing, close() has nothing to release) so every
           consumer reads "no entries here" without a stat-first guard.
           NULL stays reserved for a failure of an existing shard. */
        errno = 0;
        return it;
    }
    it->valid = 1;
    it->desc = desc;
    if (min_len > BT_MAX_VAL_LEN) min_len = BT_MAX_VAL_LEN;
    if (max_len > BT_MAX_VAL_LEN) max_len = BT_MAX_VAL_LEN;
    if (min_len > 0)           /* open bound: callers may pass NULL,0 */
        memcpy(it->min_val, min_val, min_len);
    it->min_len = min_len;
    if (max_len > 0)
        memcpy(it->max_val, max_val, max_len);
    it->max_len = max_len;
    it->min_exclusive = min_exclusive;
    it->max_exclusive = max_exclusive;

    if (!desc) {
        /* The seek decodes pages too: damage met there used to leave an empty
           or short iterator that read as "no matching entries". Fail the open
           like any other damaged-shard read. */
        unsigned damage0 = bt_tl_damage;
        iter_seek_fwd(it);
        if (bt_tl_damage != damage0) {
            bt_fault(path, "decoder damage at seek", EUCLEAN);
            bt_release(&it->bt);
            free(it);
            errno = EUCLEAN;
            return NULL;
        }
    }
    /* DESC defers the leaf-list collection to the first next() call so that
       trees the caller never reads from skip the up-front cost. */
    return it;
}

/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_range_iter_next_impl(BtRangeIter *it, const char **value, size_t *vlen, const uint8_t **hash16);
int btree_range_iter_next(BtRangeIter *it, const char **value, size_t *vlen, const uint8_t **hash16) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_range_iter_next_impl(it, value, vlen, hash16);
    if (bt_tl_damage != damage0) { bt_fault(it->path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_range_iter_next_impl(BtRangeIter *it,
                          const char **value, size_t *vlen,
                          const uint8_t **hash16) {
    if (!it || !it->valid) return 0;
    int got = it->desc ? iter_next_desc(it) : iter_next_fwd(it);
    if (got) {
        *value  = it->yield_value;
        *vlen   = it->yield_vlen;
        *hash16 = it->yield_hash;
    }
    return got;
}

void btree_range_iter_close(BtRangeIter *it) {
    if (!it) return;
    if (it->valid) bt_release(&it->bt);
    free(it->desc_leaves);
    free(it->desc_snaps);
    free(it);
}

/* Tight full-leaf walker for the agg single-spec SUM/AVG fast path.
   Bypasses BtRangeIter: no hash memcpy (16B/entry saved), no per-entry
   range bound check, no yield-buffer copy. For 25M-entry walks on
   numeric indexes this cuts per-entry CPU from ~145ns (iter path) to
   ~50ns (~3× faster on the cold-disk-bound `sum X` queries). */
/* Fails with EUCLEAN when a page decoder met damage during the call. */
static int btree_walk_all_values_impl(const char *path, bt_value_only_cb cb, void *ctx);
int btree_walk_all_values(const char *path, bt_value_only_cb cb, void *ctx) {
    unsigned damage0 = bt_tl_damage;
    int rc = btree_walk_all_values_impl(path, cb, ctx);
    if (bt_tl_damage != damage0) { bt_fault(path, "decoder damage", EUCLEAN); errno = EUCLEAN; return -1; }
    return rc;
}
static int btree_walk_all_values_impl(const char *path, bt_value_only_cb cb, void *ctx) {
    BtFile bt;
    /* Absent shard file = empty shard; any other acquire failure is an
       error the caller must see, not an empty walk. */
    int acq = bt_acquire_shard_reader(&bt, path);
    if (acq == 0) return 0;
    if (acq < 0) return -1;

    /* Cold-walk readahead hint. The mmap is set to MADV_RANDOM at acquire
       time — correct for the dominant point-lookup workload, but it
       suppresses readahead on page faults. A sum/avg walk over a 100-300
       MB btree under RANDOM page-faults 4 KB at a time and stalls on
       disk regardless of how cheap the per-entry CPU work is. MADV_
       SEQUENTIAL switches the kernel to aggressive readahead (128 KB+
       per disk I/O) for the duration of the walk, then we restore RANDOM
       before release so concurrent point lookups (which share the cached
       mmap via bt_cache) get back the no-wasted-readahead behaviour they
       expect. POSIX_FADV_WILLNEED was tried first and didn't move cold
       sums — it races the walk's fault stream and MADV_RANDOM defeats
       the queued readahead. */
    int set_seq = (bt.map && bt.map_size > 0 &&
                   madvise(bt.map, bt.map_size, MADV_SEQUENTIAL) == 0);

    BtFileHeader *fh = (BtFileHeader *)bt.map;
    if (fh->entry_count == 0) {
        if (set_seq) madvise(bt.map, bt.map_size, MADV_RANDOM);
        bt_release(&bt); return 0;
    }

    /* Walk leftmost-child path from root down to the first leaf. For
       internal pages, ph->next_leaf doubles as the leftmost-child
       pointer (matches what iter_seek_fwd uses when bsearch returns 0). */
    uint32_t page_id = fh->root_page;
    uint32_t walk_page_count = fh->page_count;
    uint32_t walk_hops = 0;
    while (1) {
        /* Same corrupted-pointer / cycle guard as iter_init_desc_leaves
           (CID 1696448 / CID 1696465): page_id descends via on-disk
           next_leaf pointers with no inherent bound. */
        if (page_id >= walk_page_count || ++walk_hops > walk_page_count) {
            bt_note_damage();
            if (set_seq) madvise(bt.map, bt.map_size, MADV_RANDOM);
            bt_release(&bt); return 0;
        }
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) break;
        page_id = ph->next_leaf;
        if (page_id == 0) {
            if (set_seq) madvise(bt.map, bt.map_size, MADV_RANDOM);
            bt_release(&bt); return 0;
        }
    }

    char key_buf[BT_MAX_VAL_LEN];
    size_t key_len = 0;
    int rc = 0;

    uint32_t chain_hops = 0;
    while (page_id != 0) {
        /* Same corrupted-pointer / cycle guard as above: page_id advances
           via ph->next_leaf with no inherent bound (CID 1696448). */
        if (page_id >= walk_page_count || ++chain_hops > walk_page_count) {
            bt_note_damage();
            break;
        }
        uint8_t *page = bt_page(&bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (!bt_count_ok(page, 1)) break;   /* notes damage */
        int cnt = ph->count;
        for (int slot = 0; slot < cnt; slot++) {
            uint8_t *e = page_entry(page, slot);
            uint8_t plen = leaf_entry_prefix_len(e);
            size_t slen = leaf_entry_suffix_len(e);
            if ((slot & (BT_LEAF_RESTART_K - 1)) == 0) {
                /* Anchor — full key in suffix bytes. */
                key_len = slen;
                if (plen != 0) bt_note_damage();
                if (key_len > BT_MAX_VAL_LEN) key_len = BT_MAX_VAL_LEN;
                memcpy(key_buf, leaf_entry_suffix(e), key_len);
            } else {
                if ((size_t)plen > key_len) bt_note_damage();
                /* Prefix-compressed: keep first plen bytes of previous
                   key, append this slot's suffix. */
                /* plen ≤ 255 (uint8_t) and BT_MAX_VAL_LEN is 544, so
                   key_buf + plen is always in-range; only clamp the
                   total length. */
                size_t klen = (size_t)plen + slen;
                if (klen > BT_MAX_VAL_LEN) klen = BT_MAX_VAL_LEN;
                size_t take = (klen > (size_t)plen) ? (klen - (size_t)plen) : 0;
                memcpy(key_buf + plen, leaf_entry_suffix(e), take);
                key_len = klen;
            }
            if (leaf_entry_is_tomb(e)) continue;
            rc = cb(key_buf, key_len, ctx);
            if (rc != 0) goto done;
        }
        page_id = ph->next_leaf;
    }
done:
    if (set_seq) madvise(bt.map, bt.map_size, MADV_RANDOM);
    bt_release(&bt);
    return rc;
}

/* Advance the publication generation and retire a stale target cache entry
   without ever blocking on it. Runs immediately after the rename (via
   durability_publish_replace), before the parent-directory fsync. */
static void bt_after_rename(const char *target, void *ctx) {
    (void)ctx;
    atomic_fetch_add_explicit(&g_bt_publish_generation, 1,
                              memory_order_acq_rel);
    (void)btree_cache_invalidate_nowait(target);
}

static bt_publish_result bt_publish_replace(const char *target,
                                            const char *tmp_path) {
    char parent[PATH_MAX];
    if (parent_dir_copy(target, parent, sizeof(parent)) != 0)
        return BT_PUBLISH_PRE_RENAME_FAILED;
    /* The generated temporary is never retained by a caller, so blocking
       invalidation of only the temp path is safe; the live target is
       retired non-blockingly in bt_after_rename. */
    btree_cache_invalidate(tmp_path);
#ifdef TEST_BUILD
    if (bt_test_take_publish_failure(1)) {
        errno = EIO;
        return BT_PUBLISH_PRE_RENAME_FAILED;
    }
#endif
    durability_test_pause(parent, "bt-publish-before-rename");
    int rc = durability_publish_replace(target, tmp_path,
                                        bt_after_rename, NULL);
    if (rc < 0) return BT_PUBLISH_PRE_RENAME_FAILED;
    if (rc > 0) return BT_PUBLISH_POST_RENAME_FSYNC_FAILED;
#ifdef TEST_BUILD
    if (bt_test_take_publish_failure(2)) {
        errno = EIO;
        return BT_PUBLISH_POST_RENAME_FSYNC_FAILED;
    }
#endif
    return BT_PUBLISH_OK;
}

static int bt_rebuild_temp_path(const char *target, char out[PATH_MAX]) {
    char parent[PATH_MAX];
    if (parent_dir_copy(target, parent, sizeof(parent)) != 0) return -1;
    int n = snprintf(out, PATH_MAX, "%s/.rebuild-XXXXXX", parent);
    if (n < 0 || n >= PATH_MAX) { errno = ENAMETOOLONG; return -1; }
    int fd = mkstemp(out);
    if (fd < 0) return -1;
    if (close(fd) != 0) { int e = errno; unlink(out); errno = e; return -1; }
    return 0;
}

/* Minimum (value, hash) stored under `page_id`: descend leftmost children to
   the first leaf and read its first live entry. Contract: only called on
   freshly built bottom-up trees (the bulk builders), where every linked
   subtree's leftmost leaf is non-empty. It reads only that first leaf and
   deliberately does NOT walk next_leaf to search for a live entry: a
   subtree's right boundary is its sibling's range, so walking next_leaf
   would cross into the sibling subtree. Returns the value length, or
   (size_t)-1 if the subtree holds no entry; key_buf must hold
   BT_MAX_VAL_LEN bytes. */
static size_t bt_subtree_min_key(BtFile *bt, uint32_t page_id, char *key_buf,
                                 uint8_t key_hash[BT_HASH_SIZE]) {
    for (;;) {
        uint8_t *page = bt_page(bt, page_id);
        BtPageHeader *ph = (BtPageHeader *)page;
        if (ph->page_type == 1) {
            LeafIter it;
            leaf_iter_init(&it, page);
            int found = leaf_iter_next(&it);
#ifdef TEST_BUILD
            assert(found && "bt_subtree_min_key: built subtree's first leaf must be non-empty");
#endif
            if (!found) return (size_t)-1;
            size_t n = it.key_len > BT_MAX_VAL_LEN ? BT_MAX_VAL_LEN : it.key_len;
            memcpy(key_buf, it.key_buf, n);
            memcpy(key_hash, it.hash, BT_HASH_SIZE);
            return n;
        }
        page_id = ph->next_leaf;
    }
}

/* Drop a failed build's temp: out of the cache first, or the cached
   descriptor keeps its blocks allocated after the unlink. */
static void bt_discard_temp(const char *tmp_path) {
    int saved = errno;
    btree_cache_invalidate(tmp_path);
    unlink(tmp_path);
    errno = saved;
}

static int btree_bulk_build_locked(const char *path, BtEntry *entries, size_t count) {
    /* Same whole-batch admission as btree_insert_batch_locked, checked
       before opening/creating the temp output or touching the target. */
    for (size_t i = 0; i < count; i++) {
        if (entries[i].vlen > BT_MAX_VAL_LEN) {
            errno = EMSGSIZE;
            return -1;
        }
    }
    char parent[PATH_MAX];
    if (parent_dir_copy(path, parent, sizeof(parent)) != 0) return -1;
    mkdirp(parent);
    char tmp_path[PATH_MAX];
    if (bt_rebuild_temp_path(path, tmp_path) != 0) return -1;

    BtFile bt;
    if (bt_acquire_init_temp(&bt, tmp_path) != 0) {
        bt_discard_temp(tmp_path);
        return -1;
    }

    if (count == 0) {
        BtFileHeader *fh = (BtFileHeader *)bt.map;
        fh->root_page = 1;
        fh->entry_count = 0;
        fh->last_leaf_page = 1;
        fh->height = 1;
        bt_release(&bt);
        bt_publish_result pr = bt_publish_replace(path, tmp_path);
        g_bt_last_bulk_merge_publish = pr;
        if (pr == BT_PUBLISH_PRE_RENAME_FAILED) bt_discard_temp(tmp_path);
        return pr == BT_PUBLISH_OK ? 0 : -1;
    }

    /* Fill leaf pages left to right */
    uint32_t *leaf_ids = NULL;
    size_t leaf_count = 0, leaf_cap = 256;
    leaf_ids = malloc(leaf_cap * sizeof(uint32_t));
    if (!leaf_ids) {
        bt_release(&bt);
        bt_discard_temp(tmp_path);
        errno = ENOMEM;
        return -1;
    }
    BT_MM_ADD(leaf_cap * sizeof(uint32_t));

    /* First leaf is page 1 (already allocated) */
    uint32_t cur_leaf = 1;
    leaf_ids[leaf_count++] = cur_leaf;

    /* Running last-key buffer for prefix compression within current leaf. */
    char last_key[BT_MAX_VAL_LEN];
    size_t last_key_len = 0;
    size_t stored = 0;

    for (size_t i = 0; i < count; i++) {
        uint8_t *page = bt_page(&bt, cur_leaf);
        int result = leaf_append(page, entries[i].value, entries[i].vlen,
                                 entries[i].hash, last_key, &last_key_len);
        if (result == -1) {
            /* Page full — allocate new leaf */
            uint32_t new_leaf = bt_reserve_pages(&bt, 1) == 0
                                    ? bt_alloc_page(&bt) : 0;
            if (new_leaf == 0) goto reserve_failed;
            /* Re-fetch after potential remap */
            page = bt_page(&bt, cur_leaf);
            BtPageHeader *ph = (BtPageHeader *)page;
            ph->next_leaf = new_leaf;

            uint8_t *new_pg = bt_page(&bt, new_leaf);
            BtPageHeader *nh = (BtPageHeader *)new_pg;
            nh->page_type = 1;
            nh->count = 0;
            nh->next_leaf = 0;
            nh->prev_leaf = cur_leaf;   /* link backward */
            nh->data_end = bt_page_size;

            cur_leaf = new_leaf;
            if (leaf_count >= leaf_cap) {
                size_t old_cap = leaf_cap;
                leaf_cap *= 2;
                uint32_t *t = realloc(leaf_ids, leaf_cap * sizeof(uint32_t));
                if (!t) {
                    BT_MM_SUB(old_cap * sizeof(uint32_t));
                    free(leaf_ids); leaf_ids = NULL; goto leaf_oom;
                }
                BT_MM_SUB(old_cap * sizeof(uint32_t));
                BT_MM_ADD(leaf_cap * sizeof(uint32_t));
                leaf_ids = t;
            }
            leaf_ids[leaf_count++] = cur_leaf;

            /* Reset prefix buffer for new leaf — first slot is always an anchor. */
            last_key_len = 0;
            /* Validated vlen <= BT_MAX_VAL_LEN fits any configured page
               (minimum 1024 bytes); a failure here is a hard refusal. */
            int ins = leaf_append(bt_page(&bt, cur_leaf),
                                  entries[i].value, entries[i].vlen,
                                  entries[i].hash, last_key, &last_key_len);
            if (ins != 0) {
                BT_MM_SUB(leaf_cap * sizeof(uint32_t));
                free(leaf_ids);
                bt_release(&bt);
                bt_discard_temp(tmp_path);
                errno = EMSGSIZE;
                return -1;
            }
            stored++;
        } else {
            stored++;
        }
    }

    /* Build internal nodes bottom-up */
    uint32_t *child_ids = leaf_ids;
    size_t child_count = leaf_count;
    size_t child_cap = leaf_cap;

    BtFileHeader *fh;
    uint32_t *parent_ids = NULL;
    while (child_count > 1) {
        size_t parent_cap = (child_count + 1) / 2 + 1;
        parent_ids = malloc(parent_cap * sizeof(uint32_t));
        if (parent_ids) BT_MM_ADD(parent_cap * sizeof(uint32_t));
        size_t parent_count = 0;

        uint32_t cur_parent = bt_reserve_pages(&bt, 1) == 0
                                  ? bt_alloc_page(&bt) : 0;
        if (cur_parent == 0) goto parent_failed;
        uint8_t *ppg = bt_page(&bt, cur_parent);
        BtPageHeader *pph = (BtPageHeader *)ppg;
        pph->page_type = 0;
        pph->count = 0;
        pph->next_leaf = child_ids[0]; /* leftmost child pointer */
        pph->data_end = bt_page_size;
        parent_ids[parent_count++] = cur_parent;

        for (size_t i = 1; i < child_count; i++) {
            /* Get first key from child — need to re-fetch after any alloc */
            uint8_t *child_pg = bt_page(&bt, child_ids[i]);
            BtPageHeader *ch = (BtPageHeader *)child_pg;
            int child_is_leaf = (ch->page_type == 1);
            /* An empty leaf has no first entry to read. An internal child may
               legitimately have count 0 (a parent started for the last child
               of a level holds only its leftmost pointer); it is still a
               real subtree and must be linked. */
            if (child_is_leaf && ch->count == 0) continue;
            uint8_t *first_e = child_is_leaf ? page_entry(child_pg, 0) : NULL;
            size_t kvlen;
            char key_buf[BT_MAX_VAL_LEN];
            uint8_t key_hash[BT_HASH_SIZE];
            if (child_is_leaf) {
                /* Slot 0 is an anchor — prefix_len=0, suffix is full value;
                   hash sits at the tail. */
                kvlen = leaf_entry_suffix_len(first_e);
                if (kvlen > BT_MAX_VAL_LEN) kvlen = BT_MAX_VAL_LEN;
                memcpy(key_buf, leaf_entry_suffix(first_e), kvlen);
                memcpy(key_hash, leaf_entry_hash(first_e), BT_HASH_SIZE);
            } else {
                /* An internal child's slot 0 is the separator for its SECOND
                   subtree, not the minimum key of the child. The parent
                   separator must be the minimum (value, hash) of everything
                   under the child, found by following leftmost children down
                   to a leaf; using slot 0 mis-routes the child's leftmost
                   subtree into the previous sibling (trees of height >= 3). */
                kvlen = bt_subtree_min_key(&bt, child_ids[i], key_buf, key_hash);
                if (kvlen == (size_t)-1) continue; /* subtree holds no entry */
            }

            ppg = bt_page(&bt, cur_parent);
            pph = (BtPageHeader *)ppg;

            if (page_insert_at_internal(ppg, pph->count,
                                        key_buf, kvlen,
                                        key_hash, child_ids[i]) == -1) {
                /* Parent full — new parent */
                cur_parent = bt_reserve_pages(&bt, 1) == 0
                                 ? bt_alloc_page(&bt) : 0;
                if (cur_parent == 0) goto parent_failed;
                ppg = bt_page(&bt, cur_parent);
                pph = (BtPageHeader *)ppg;
                pph->page_type = 0;
                pph->count = 0;
                pph->next_leaf = child_ids[i]; /* leftmost child of new parent */
                pph->data_end = bt_page_size;
                parent_ids[parent_count++] = cur_parent;
            }
        }

        if (child_ids != leaf_ids) {
            BT_MM_SUB(child_cap * sizeof(uint32_t));
            free(child_ids);
        }
        child_ids = parent_ids;
        child_cap = parent_cap;
        child_count = parent_count;
    }

    /* Set root */
    fh = (BtFileHeader *)bt.map;
    fh->root_page = child_ids[0];
    fh->entry_count = stored;
    /* leaf_ids[leaf_count - 1] is the rightmost leaf in the chain we
       just built (loop appends leaves in order); record it for O(1)
       DESC iteration start. */
    if (leaf_count > 0) fh->last_leaf_page = leaf_ids[leaf_count - 1];

    /* Count height */
    uint32_t pg = fh->root_page;
    fh->height = 0;
    while (1) {
        fh->height++;
        BtPageHeader *ph = (BtPageHeader *)bt_page(&bt, pg);
        if (ph->page_type == 1) break;
        pg = ph->next_leaf; /* leftmost child */
    }

    if (child_ids != leaf_ids) {
        BT_MM_SUB(child_cap * sizeof(uint32_t));
        free(child_ids);
    }
    BT_MM_SUB(leaf_cap * sizeof(uint32_t));
    free(leaf_ids);
    bt_release(&bt);

    bt_publish_result pr = bt_publish_replace(path, tmp_path);
    g_bt_last_bulk_merge_publish = pr;
    if (pr == BT_PUBLISH_PRE_RENAME_FAILED) {
        bt_discard_temp(tmp_path);
        return -1;
    }
    if (pr == BT_PUBLISH_POST_RENAME_FSYNC_FAILED) {
        LOG_WARN(LOG_SUB_BTREE,
                 "btree_bulk_build_locked %s: published via %s but "
                 "post-rename parent-directory fsync failed: %s",
                 path, tmp_path, strerror(errno));
        return -1;
    }
    return 0;

parent_failed:
    if (parent_ids) BT_MM_SUB(((child_count + 1) / 2 + 1) * sizeof(uint32_t));
    free(parent_ids);
    if (child_ids != leaf_ids) {
        BT_MM_SUB(child_cap * sizeof(uint32_t));
        free(child_ids);
    }
reserve_failed:
    {
        int saved_err = errno;
        BT_MM_SUB(leaf_cap * sizeof(uint32_t));
        free(leaf_ids);
        bt_release(&bt);
        bt_discard_temp(tmp_path);
        errno = saved_err;
        return -1;
    }

leaf_oom:
    /* Out of memory while growing leaf_ids — release the file lock and
       bail out. The on-disk temp file is partial but was never published;
       the live target is untouched. */
    bt_release(&bt);
    bt_discard_temp(tmp_path);
    errno = ENOMEM;
    return -1;
}

#ifdef TEST_BUILD
int btree_test_reserve_pages(const char *path, uint32_t n, size_t *out_target) {
    BtFile bt;
    if (bt_acquire(&bt, path, 1) != 0) return -1;
    size_t target = ((size_t)((BtFileHeader *)bt.map)->page_count + n) *
                    (size_t)bt_page_size;
    int rc = bt_reserve_pages(&bt, n);
    int saved = errno;
    bt_release(&bt);
    errno = saved;
    if (out_target) *out_target = target;
    return rc;
}
#endif

int btree_bulk_build(const char *path, BtEntry *entries, size_t count) {
    pthread_mutex_t *lock = NULL;
    if (bt_mutation_lock_for(path, &lock) != 0) return -1;
    bt_mutation_lock(lock);
    int rc = btree_bulk_build_locked(path, entries, count);
    int saved_errno = errno;
    bt_mutation_unlock(lock);
    errno = saved_errno;
    return rc;
}

/* ========== Streaming bulk build =========================================
 * Same on-disk format as btree_bulk_build but written incrementally so the
 * caller can drive arbitrary-size inputs without holding a single sorted
 * BtEntry[] array in memory. Used by the index-rebuild merge phase to fold
 * a k-way merge of spill files directly into the output btree.
 *
 * Internal state is just the in-progress leaf page + the running leaf-id
 * list — both bounded (leaf is ≤bt_page_size; leaf-id list is one uint32
 * per leaf, doubled on grow). Internal-node construction at finish() mirrors
 * btree_bulk_build's bottom-up loop exactly. */

struct BtStreamBuilder {
    BtFile    bt;            /* owned; released on finish */
    uint32_t  cur_leaf;
    uint32_t *leaf_ids;
    size_t    leaf_count;
    size_t    leaf_cap;
    char      last_key[BT_MAX_VAL_LEN];
    size_t    last_key_len;
    size_t    total_entries;
    int       fatal;         /* set on alloc failure — finish becomes a no-op release */
    int       fatal_errno;   /* errno of a failed reservation, or 0 */
    pthread_mutex_t *mutation_lock;  /* held from open until finish */
    int              bt_held;        /* bt_acquire succeeded; dispose must release */
    char      target_path[PATH_MAX];
    char      tmp_path[PATH_MAX];
    int       tmp_created;   /* bt_rebuild_temp_path succeeded; dispose may unlink it */
};

static bt_publish_result bt_stream_build_dispose(BtStreamBuilder *b, bt_publish_result rc) {
    if (!b) return rc;
    int saved_errno = errno;
    if (b->bt_held) {
        bt_release(&b->bt);
        b->bt_held = 0;
    }
    if (rc == BT_PUBLISH_PRE_RENAME_FAILED && b->tmp_created)
        bt_discard_temp(b->tmp_path);
    if (b->mutation_lock) {
        bt_mutation_unlock(b->mutation_lock);
        b->mutation_lock = NULL;
    }
    free(b->leaf_ids);
    free(b);
    errno = saved_errno;
    return rc;
}

BtStreamBuilder *bt_stream_build_open(const char *path) {
    BtStreamBuilder *b = calloc(1, sizeof(*b));
    if (!b) {
        LOG_ERROR(LOG_SUB_BTREE, "bt_stream_build_open %s: calloc(BtStreamBuilder) failed", path);
        return NULL;
    }
    if (bt_mutation_lock_for(path, &b->mutation_lock) != 0) {
        free(b);
        return NULL;
    }
    bt_mutation_lock(b->mutation_lock);
    snprintf(b->target_path, sizeof(b->target_path), "%s", path);
    char parent[PATH_MAX];
    if (parent_dir_copy(path, parent, sizeof(parent)) != 0) {
        bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        return NULL;
    }
    mkdirp(parent);
    if (bt_rebuild_temp_path(path, b->tmp_path) != 0) {
        bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        return NULL;
    }
    b->tmp_created = 1;
    if (bt_acquire_init_temp(&b->bt, b->tmp_path) != 0) {
        bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        return NULL;
    }
    b->bt_held = 1;
    b->leaf_cap = 256;
    b->leaf_ids = malloc(b->leaf_cap * sizeof(uint32_t));
    if (!b->leaf_ids) {
        LOG_ERROR(LOG_SUB_BTREE, "bt_stream_build_open %s: malloc(leaf_ids, cap=%zu) failed", path, b->leaf_cap);
        bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        return NULL;
    }
    b->cur_leaf = 1;
    b->leaf_ids[b->leaf_count++] = b->cur_leaf;
    return b;
}

int bt_stream_build_add(BtStreamBuilder *b,
                        const char *value, size_t vlen,
                        const uint8_t hash[BT_HASH_SIZE]) {
    if (!b || b->fatal) return -1;
    if (vlen > BT_MAX_VAL_LEN) {
        b->fatal = 1;
        errno = EMSGSIZE;
        return -1;
    }

    uint8_t *page = bt_page(&b->bt, b->cur_leaf);
    int rc = leaf_append(page, value, vlen, hash,
                         b->last_key, &b->last_key_len);
    if (rc == -1) {
        /* Leaf full — allocate a new one, link it in, retry. */
        uint32_t new_leaf = bt_reserve_pages(&b->bt, 1) == 0
                                ? bt_alloc_page(&b->bt) : 0;
        if (new_leaf == 0) {
            b->fatal = 1;
            b->fatal_errno = errno;
            return -1;
        }
        /* bt_alloc_page may have remapped — re-fetch the old leaf for
           the next_leaf write. */
        page = bt_page(&b->bt, b->cur_leaf);
        BtPageHeader *ph = (BtPageHeader *)page;
        ph->next_leaf = new_leaf;

        uint8_t *new_pg = bt_page(&b->bt, new_leaf);
        BtPageHeader *nh = (BtPageHeader *)new_pg;
        nh->page_type = 1;
        nh->count = 0;
        nh->next_leaf = 0;
        nh->prev_leaf = b->cur_leaf;
        nh->data_end = bt_page_size;

        b->cur_leaf = new_leaf;
        if (b->leaf_count >= b->leaf_cap) {
            size_t new_cap = b->leaf_cap * 2;
            uint32_t *t = realloc(b->leaf_ids, new_cap * sizeof(uint32_t));
            if (!t) {
                LOG_ERROR(LOG_SUB_BTREE, "bt_stream_build_add: realloc(leaf_ids, cap=%zu) failed — builder marked fatal", new_cap);
                b->fatal = 1; return -1;
            }
            b->leaf_ids = t;
            b->leaf_cap = new_cap;
        }
        b->leaf_ids[b->leaf_count++] = b->cur_leaf;

        /* Reset prefix compression — first slot of a new leaf is an anchor. */
        b->last_key_len = 0;

        /* Validated vlen <= BT_MAX_VAL_LEN fits any configured page
           (minimum 1024 bytes); a failure here is fatal (never a silent
           skip or a published partial tree). */
        if (leaf_append(bt_page(&b->bt, b->cur_leaf),
                        value, vlen, hash,
                        b->last_key, &b->last_key_len) != 0) {
            b->fatal = 1;
            errno = EMSGSIZE;
            return -1;
        }
    }
    b->total_entries++;
    return 0;
}

/* Mark a builder fatal so finish disposes its temporary output rather than
   publishing a partial tree. */
void bt_stream_build_abort(BtStreamBuilder *b) {
    if (b) b->fatal = 1;
}

bt_publish_result bt_stream_build_finish(BtStreamBuilder *b) {
    if (!b) return BT_PUBLISH_PRE_RENAME_FAILED;
    if (b->fatal) {
        if (b->fatal_errno) errno = b->fatal_errno;
        return bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
    }

    /* No entries → leave the file as an empty (header-only) btree.
       Header has page_type=1, count=0 on page 1 from bt_acquire. */
    if (b->total_entries == 0) {
        BtFileHeader *fh0 = (BtFileHeader *)b->bt.map;
        fh0->root_page = 1;
        fh0->entry_count = 0;
        fh0->last_leaf_page = 1;
        fh0->height = 1;
        bt_release(&b->bt);
        b->bt_held = 0;
        bt_publish_result pr0 = bt_publish_replace(b->target_path, b->tmp_path);
        return bt_stream_build_dispose(b, pr0);
    }

    /* === Build internal nodes bottom-up — identical to bulk_build. === */
    uint32_t *child_ids = b->leaf_ids;
    size_t    child_count = b->leaf_count;

    while (child_count > 1) {
        size_t parent_cap = (child_count + 1) / 2 + 1;
        uint32_t *parent_ids = malloc(parent_cap * sizeof(uint32_t));
        if (!parent_ids) {
            LOG_ERROR(LOG_SUB_BTREE, "bt_stream_build_finish: malloc(parent_ids, cap=%zu) failed", parent_cap);
            if (child_ids != b->leaf_ids) free(child_ids);
            return bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        }
        size_t parent_count = 0;

        uint32_t cur_parent = bt_reserve_pages(&b->bt, 1) == 0
                                  ? bt_alloc_page(&b->bt) : 0;
        if (cur_parent == 0) {
            if (child_ids != b->leaf_ids) free(child_ids);
            free(parent_ids);
            return bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
        }
        uint8_t *ppg = bt_page(&b->bt, cur_parent);
        BtPageHeader *pph = (BtPageHeader *)ppg;
        pph->page_type = 0;
        pph->count = 0;
        pph->next_leaf = child_ids[0];
        pph->data_end = bt_page_size;
        parent_ids[parent_count++] = cur_parent;

        for (size_t i = 1; i < child_count; i++) {
            uint8_t *child_pg = bt_page(&b->bt, child_ids[i]);
            BtPageHeader *ch = (BtPageHeader *)child_pg;
            int child_is_leaf = (ch->page_type == 1);
            if (child_is_leaf && ch->count == 0) continue; /* see btree_bulk_build_locked */
            uint8_t *first_e = child_is_leaf ? page_entry(child_pg, 0) : NULL;
            size_t kvlen;
            char    key_buf[BT_MAX_VAL_LEN];
            uint8_t key_hash[BT_HASH_SIZE];
            if (child_is_leaf) {
                kvlen = leaf_entry_suffix_len(first_e);
                if (kvlen > BT_MAX_VAL_LEN) kvlen = BT_MAX_VAL_LEN;
                memcpy(key_buf, leaf_entry_suffix(first_e), kvlen);
                memcpy(key_hash, leaf_entry_hash(first_e), BT_HASH_SIZE);
            } else {
                /* An internal child's slot 0 is the separator for its SECOND
                   subtree, not the minimum key of the child. The parent
                   separator must be the minimum (value, hash) of everything
                   under the child, found by following leftmost children down
                   to a leaf; using slot 0 mis-routes the child's leftmost
                   subtree into the previous sibling (trees of height >= 3). */
                kvlen = bt_subtree_min_key(&b->bt, child_ids[i], key_buf, key_hash);
                if (kvlen == (size_t)-1) continue; /* subtree holds no entry */
            }

            ppg = bt_page(&b->bt, cur_parent);
            pph = (BtPageHeader *)ppg;
            if (page_insert_at_internal(ppg, pph->count,
                                        key_buf, kvlen,
                                        key_hash, child_ids[i]) == -1) {
                cur_parent = bt_reserve_pages(&b->bt, 1) == 0
                                 ? bt_alloc_page(&b->bt) : 0;
                if (cur_parent == 0) {
                    if (child_ids != b->leaf_ids) free(child_ids);
                    free(parent_ids);
                    return bt_stream_build_dispose(b, BT_PUBLISH_PRE_RENAME_FAILED);
                }
                ppg = bt_page(&b->bt, cur_parent);
                pph = (BtPageHeader *)ppg;
                pph->page_type = 0;
                pph->count = 0;
                pph->next_leaf = child_ids[i];
                pph->data_end = bt_page_size;
                parent_ids[parent_count++] = cur_parent;
            }
        }

        if (child_ids != b->leaf_ids) free(child_ids);
        child_ids = parent_ids;
        child_count = parent_count;
    }

    /* Write header. */
    BtFileHeader *fh = (BtFileHeader *)b->bt.map;
    fh->root_page = child_ids[0];
    fh->entry_count = b->total_entries;
    if (b->leaf_count > 0) fh->last_leaf_page = b->leaf_ids[b->leaf_count - 1];

    uint32_t pg = fh->root_page;
    fh->height = 0;
    while (1) {
        fh->height++;
        BtPageHeader *ph = (BtPageHeader *)bt_page(&b->bt, pg);
        if (ph->page_type == 1) break;
        pg = ph->next_leaf; /* leftmost child */
    }

    if (child_ids != b->leaf_ids) free(child_ids);

    bt_release(&b->bt);
    b->bt_held = 0;
    bt_publish_result pr = bt_publish_replace(b->target_path, b->tmp_path);
    return bt_stream_build_dispose(b, pr);
}

/* ========== Merge-rebuild: extract existing + merge + bulk_build ========== */

/* NULL with out_failed == 0 means a valid empty or absent (ENOENT) target.
 * out_failed == 1 prevents replacement after open, format, traversal,
 * allocation, or entry-count failure. */
static BtEntry *bt_extract_all(const char *path, size_t *out_count,
                               int *out_failed) {
    *out_count = 0;
    *out_failed = 0;

    BtFile bt;
    if (bt_acquire(&bt, path, 0) != 0) {
        int saved_errno = errno;
        if (saved_errno != ENOENT) {
            *out_failed = 1;
            if (saved_errno == 0) errno = EIO;
        }
        return NULL;
    }

    BtEntry *entries = NULL;
    size_t count = 0;
    size_t cap = 0;
    int saved_errno = 0;
    int mm_entries = 0;
    size_t mapped_pages = bt.map_size / (size_t)bt_page_size;

#define BT_EXTRACT_FAIL(err) do { \
        saved_errno = (err); \
        if (saved_errno == 0) saved_errno = EIO; \
        goto extract_failed; \
    } while (0)

    if (bt.map_size < (size_t)bt_page_size * 2 ||
        bt.map_size % (size_t)bt_page_size != 0 ||
        mapped_pages < 2)
        BT_EXTRACT_FAIL(EINVAL);

    BtFileHeader *fh = (BtFileHeader *)bt.map;
    if (fh->magic != BT_MAGIC || fh->page_count < 2 ||
        (uint64_t)fh->page_count > mapped_pages ||
        fh->root_page == 0 || fh->root_page >= fh->page_count)
        BT_EXTRACT_FAIL(EINVAL);

    if (fh->entry_count > SIZE_MAX - 64)
        BT_EXTRACT_FAIL(EOVERFLOW);
    cap = (size_t)fh->entry_count + 64;
    if (cap > SIZE_MAX / sizeof(*entries))
        BT_EXTRACT_FAIL(EOVERFLOW);

    entries = malloc(cap * sizeof(*entries));
    if (!entries) {
        LOG_ERROR(LOG_SUB_BTREE,
                  "bt_extract_all %s: malloc(entries, cap=%zu) failed",
                  path, cap);
        BT_EXTRACT_FAIL(ENOMEM);
    }
    BT_MM_ADD(cap * sizeof(*entries));
    mm_entries = 1;

    /* Walk down to the leftmost leaf through the internal-page child chain.
       The hop bound is mandatory: a corrupt child pointer must not spin the
       merge worker forever. */
    uint32_t page_id = fh->root_page;
    int found_leaf = 0;
    for (uint32_t hops = 0; hops < fh->page_count; hops++) {
        if (page_id == 0 || page_id >= fh->page_count ||
            (size_t)page_id >= mapped_pages)
            BT_EXTRACT_FAIL(EINVAL);

        uint8_t *pg = bt.map + (size_t)page_id * bt_page_size;
        BtPageHeader *ph = (BtPageHeader *)pg;
        size_t slots_end = sizeof(*ph) +
                           (size_t)ph->count * sizeof(uint16_t);
        if ((ph->page_type != 0 && ph->page_type != 1) ||
            ph->count > (size_t)(bt_page_size - sizeof(*ph)) / sizeof(uint16_t) ||
            slots_end > (size_t)bt_page_size || ph->data_end < slots_end ||
            ph->data_end > (size_t)bt_page_size)
            BT_EXTRACT_FAIL(EINVAL);

        if (ph->page_type == 1) {
            found_leaf = 1;
            break;
        }
        if (ph->count == 0 || ph->next_leaf == 0 ||
            ph->next_leaf >= fh->page_count)
            BT_EXTRACT_FAIL(EINVAL);

        for (uint32_t i = 0; i < ph->count; i++) {
            uint16_t offset = page_slots(pg)[i];
            if (offset < slots_end || offset < ph->data_end ||
                (size_t)offset + sizeof(uint16_t) > (size_t)bt_page_size)
                BT_EXTRACT_FAIL(EINVAL);
            uint8_t *entry = pg + offset;
            size_t data_len = entry_data_len(entry);
            if (data_len < BT_HASH_SIZE + 4 ||
                data_len > (size_t)bt_page_size - (size_t)offset - sizeof(uint16_t))
                BT_EXTRACT_FAIL(EINVAL);
            uint32_t child = entry_child(entry);
            if (child == 0 || child >= fh->page_count)
                BT_EXTRACT_FAIL(EINVAL);
        }
        page_id = ph->next_leaf;
    }
    if (!found_leaf)
        BT_EXTRACT_FAIL(EINVAL);

    /* Scan the leaf chain, validating every slot before LeafIter decodes it.
       LeafIter assumes trusted offsets and lengths, so those checks must
       happen before it is called. */
    size_t leaf_hops = 0;
    while (page_id != 0) {
        if (page_id >= fh->page_count || (size_t)page_id >= mapped_pages ||
            leaf_hops++ >= fh->page_count)
            BT_EXTRACT_FAIL(EINVAL);

        uint8_t *pg = bt.map + (size_t)page_id * bt_page_size;
        BtPageHeader *ph = (BtPageHeader *)pg;
        size_t slots_end = sizeof(*ph) +
                           (size_t)ph->count * sizeof(uint16_t);
        if (ph->page_type != 1 ||
            ph->count > (size_t)(bt_page_size - sizeof(*ph)) / sizeof(uint16_t) ||
            slots_end > (size_t)bt_page_size || ph->data_end < slots_end ||
            ph->data_end > (size_t)bt_page_size)
            BT_EXTRACT_FAIL(EINVAL);

        size_t previous_key_len = 0;
        for (uint32_t i = 0; i < ph->count; i++) {
            uint16_t offset = page_slots(pg)[i];
            if (offset < slots_end || offset < ph->data_end ||
                (size_t)offset + sizeof(uint16_t) > (size_t)bt_page_size)
                BT_EXTRACT_FAIL(EINVAL);
            uint8_t *entry = pg + offset;
            size_t data_len = entry_data_len(entry);
            if (data_len < 1 + BT_HASH_SIZE ||
                data_len > (size_t)bt_page_size - (size_t)offset - sizeof(uint16_t))
                BT_EXTRACT_FAIL(EINVAL);
            size_t prefix_len = leaf_entry_prefix_len(entry);
            size_t suffix_len = data_len - 1 - BT_HASH_SIZE;
            if (((i & (BT_LEAF_RESTART_K - 1)) == 0 && prefix_len != 0) ||
                ((i & (BT_LEAF_RESTART_K - 1)) != 0 &&
                    prefix_len > previous_key_len) ||
                prefix_len + suffix_len > BT_MAX_VAL_LEN)
                BT_EXTRACT_FAIL(EINVAL);
            previous_key_len = prefix_len + suffix_len;
        }

        LeafIter it;
        leaf_iter_init(&it, pg);
        while (leaf_iter_next(&it)) {
            if (count >= cap)
                BT_EXTRACT_FAIL(EOVERFLOW);
            char *vcopy = malloc(it.key_len + 1);
            if (!vcopy)
                BT_EXTRACT_FAIL(ENOMEM);
            BT_MM_ADD(it.key_len + 1);
            memcpy(vcopy, it.key_buf, it.key_len);
            vcopy[it.key_len] = '\0';
            entries[count].value = vcopy;
            entries[count].vlen = it.key_len;
            memcpy(entries[count].hash, it.hash, BT_HASH_SIZE);
            count++;
        }

        uint32_t next = ph->next_leaf;
        if (next == page_id)
            BT_EXTRACT_FAIL(EINVAL);
        page_id = next;
    }

    if (count != (size_t)fh->entry_count)
        BT_EXTRACT_FAIL(EINVAL);

    bt_release(&bt);
    *out_count = count;
    if (count == 0) {
        BT_MM_SUB(cap * sizeof(*entries));
        free(entries);
        return NULL;
    }
#undef BT_EXTRACT_FAIL
    return entries;

extract_failed:
    for (size_t i = 0; i < count; i++) {
        BT_MM_SUB(entries[i].vlen + 1);
        free((char *)entries[i].value);
    }
    if (entries && mm_entries) BT_MM_SUB(cap * sizeof(*entries));
    free(entries);
    bt_release(&bt);
    *out_failed = 1;
    if (saved_errno == EINVAL) bt_fault(path, "extract walk mismatch", EINVAL);
    errno = saved_errno;
#undef BT_EXTRACT_FAIL
    return NULL;
}

static pthread_mutex_t g_btree_test_hook_lock = PTHREAD_MUTEX_INITIALIZER;
static btree_test_after_extract_fn g_btree_test_after_extract_hook;
static void *g_btree_test_after_extract_ctx;

void btree_test_set_after_extract_hook(btree_test_after_extract_fn fn,
                                       void *ctx) {
    pthread_mutex_lock(&g_btree_test_hook_lock);
    g_btree_test_after_extract_hook = fn;
    g_btree_test_after_extract_ctx = ctx;
    pthread_mutex_unlock(&g_btree_test_hook_lock);
}

static void btree_test_after_extract(void) {
    pthread_mutex_lock(&g_btree_test_hook_lock);
    btree_test_after_extract_fn fn = g_btree_test_after_extract_hook;
    void *ctx = g_btree_test_after_extract_ctx;
    pthread_mutex_unlock(&g_btree_test_hook_lock);
    if (fn) fn(ctx);
}

static int bt_cmp_entry(const void *a, const void *b) {
    const BtEntry *ea = a, *eb = b;
    int r = val_cmp(ea->value, ea->vlen, eb->value, eb->vlen);
    if (r != 0) return r;
    return memcmp(ea->hash, eb->hash, BT_HASH_SIZE);
}

/* Sort new_entries, merge with existing B+ tree contents, rebuild.
   Use instead of btree_insert_batch for bulk operations — much faster because
   existing tree is extracted via sequential leaf scan and combined via merge-sort,
   then rebuilt with btree_bulk_build (sequential write).

   Concurrency: parallel bulk-inserts to an indexed object call this on the
   same .idx file. The read-merge-write sequence is inherently non-atomic, so
   serialize via a per-path mutation gate acquired through bt_mutation_lock_for.
   Different .idx files still parallelize. */

static size_t bt_est_add(size_t a, size_t b) {
    return a > SIZE_MAX - b ? SIZE_MAX : a + b;
}
static size_t bt_est_mul(size_t a, size_t b) {
    if (a && b > SIZE_MAX / a) return SIZE_MAX;
    return a * b;
}
size_t btree_bulk_merge_ratio(void) {
    const char *env = getenv("SHARDKV_BULK_RATIO");
    if (!env) return 16;
    int ratio = atoi(env);
    return ratio > 0 ? (size_t)ratio : 0;
}
static int bt_merge_uses_inplace_ratio(size_t existing_count, size_t new_count,
                                       size_t ratio) {
    if (ratio == 0 || new_count == 0 || existing_count <= 1000) return 0;
    if (new_count > SIZE_MAX / ratio) return 0;
    return existing_count > new_count * ratio;
}
int btree_bulk_merge_uses_inplace(size_t existing_count, size_t new_count) {
    return bt_merge_uses_inplace_ratio(existing_count, new_count,
                                       btree_bulk_merge_ratio());
}
size_t btree_bulk_merge_existing_entries(const char *path) {
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bt_merge_probe_opens, 1);
#endif
    if (!path) return 0;
    int fd = open(path, O_RDONLY);
    if (fd >= 0) {
        size_t prefix = offsetof(BtFileHeader, entry_count) +
                        sizeof(((BtFileHeader *)0)->entry_count);
        unsigned char hdr[64];
        size_t got = 0;
        if (prefix <= sizeof(hdr)) {
            while (got < prefix) {
                ssize_t r = read(fd, hdr + got, prefix - got);
                if (r < 0 && errno == EINTR) continue;
                if (r <= 0) break;
                got += (size_t)r;
            }
        }
        if (got == prefix) {
            uint32_t magic;
            uint64_t entry_count;
            memcpy(&magic, hdr, sizeof(magic));
            memcpy(&entry_count, hdr + offsetof(BtFileHeader, entry_count),
                   sizeof(entry_count));
            if (magic == BT_MAGIC) {
                close(fd);
                return (size_t)entry_count;
            }
        }
        /* Header absent/short/corrupt: fall back to the file-size bound.
           Only this path needs fstat — the normal valid-header path pays
           open+read+close, not an extra stat syscall. */
        struct stat st;
        int have_st = fstat(fd, &st) == 0;
        close(fd);
        if (have_st) {
            if (!S_ISREG(st.st_mode) || st.st_size <= 0) return 0;
            return (size_t)st.st_size / 21;
        }
    }
    struct stat st;
    if (stat(path, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0)
        return 0;
    /* A valid btree leaf entry is at least 21 bytes (1-byte key length +
       BT_HASH_SIZE + header), so st_size / 21 is a safe upper bound for a
       header that is missing, short, or not a BT_MAGIC tree. */
    return (size_t)st.st_size / 21;
}
size_t btree_inplace_scratch_bytes(void) {
    size_t max = leaf_max_entries();
    if (max == 0) return 0;
    size_t patch_cap = 2 + 2 * ((max + BT_LEAF_RESTART_K - 1) / BT_LEAF_RESTART_K) + 2;
    size_t v = bt_est_mul(patch_cap, sizeof(LeafPatch));
    v = bt_est_add(v, bt_est_mul(max + 1, sizeof(uint16_t)));
    v = bt_est_add(v, bt_est_mul(max,
        sizeof(LeafRec) + BT_MAX_VAL_LEN + BT_HASH_SIZE));
    return v;
}
static size_t bt_merge_estimate_ratio(size_t existing_count, size_t new_count,
                                      size_t ratio) {
    if (new_count == 0) return 0;
    if (bt_merge_uses_inplace_ratio(existing_count, new_count, ratio))
        return btree_inplace_scratch_bytes();
    size_t E = existing_count, M = new_count;
    size_t v = bt_est_mul(bt_est_add(E, 64), sizeof(BtEntry));
    v = bt_est_add(v, bt_est_mul(bt_est_add(E, 64), BT_MAX_VAL_LEN + 1));
    v = bt_est_add(v, bt_est_mul(M, sizeof(BtEntry)));
    if (E)
        v = bt_est_add(v, bt_est_mul(bt_est_add(E, M), sizeof(BtEntry)));
    v = bt_est_add(v, bt_est_mul(bt_est_add(E, M), 4 * sizeof(uint32_t)));
    v = bt_est_add(v, 4096);
    return v;
}
size_t btree_bulk_merge_estimate_bytes(size_t existing_count, size_t new_count) {
    return bt_merge_estimate_ratio(existing_count, new_count,
                                   btree_bulk_merge_ratio());
}
size_t btree_bulk_merge_peak_bytes_ratio(size_t existing_count,
                                         size_t request_new_total,
                                         size_t span_req, int deletes_possible,
                                         size_t ratio) {
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bt_merge_peak_calls, 1);
#endif
    if (request_new_total == 0 || span_req == 0) return 0;
    size_t D = deletes_possible ? request_new_total : 0;
    size_t E_lo = existing_count > D ? existing_count - D : 0;
    size_t E_hi = bt_est_add(existing_count, request_new_total);
    size_t ceiling;
    if (ratio == 0) {
        ceiling = SIZE_MAX;
    } else {
        size_t lim = bt_est_mul(ratio, span_req);
        ceiling = lim > 1000 ? lim : 1000;
    }
    size_t in = btree_inplace_scratch_bytes();
    if (E_lo > ceiling) return in;
    size_t E_reb = E_hi < ceiling ? E_hi : ceiling;
    size_t r = bt_merge_estimate_ratio(E_reb, span_req, ratio);
    return r > in ? r : in;
}
size_t btree_bulk_merge_peak_bytes(size_t existing_count,
                                   size_t request_new_total,
                                   size_t span_req, int deletes_possible) {
    return btree_bulk_merge_peak_bytes_ratio(existing_count, request_new_total,
                                             span_req, deletes_possible,
                                             btree_bulk_merge_ratio());
}

int btree_bulk_merge(const char *path, BtEntry *new_entries, size_t new_count) {
    g_bt_last_bulk_merge_publish = BT_PUBLISH_NOT_ATTEMPTED;
    if (new_count == 0) return 0;

    pthread_mutex_t *lock = NULL;
    if (bt_mutation_lock_for(path, &lock) != 0) return -1;
    bt_mutation_lock(lock);
#ifdef TEST_BUILD
    bt_merge_tls_active = 1;
    bt_merge_tls_live = 0;
    bt_merge_tls_scratch_bytes = 0;
    bt_merge_tls_scratch_counted = 0;
    atomic_store(&g_shard_test_bt_merge_hwm, 0);
#endif

    int rc = 0;
    BtEntry *existing = NULL;
    BtEntry *combined = NULL;
    size_t exist_count = 0;
    size_t combined_bytes = 0;

    /* Adaptive strategy: if the existing tree is much larger than the batch,
       point-insert into it is cheaper (O(M log N)) than extract+merge+rebuild
       (O(N + M)). Crossover is roughly M*log(N) < N+M, i.e. N/log(N) > M.
       Empirical threshold: existing >= 10 * new AND existing > 1000 entries.
       Cheap check via the file header — no full extract. */
    size_t existing_count = 0;
    int hfd = open(path, O_RDONLY);
    if (hfd >= 0) {
        BtFileHeader hdr;
        if (read(hfd, &hdr, sizeof(hdr)) == (ssize_t)sizeof(hdr) &&
            hdr.magic == BT_MAGIC) {
            existing_count = (size_t)hdr.entry_count;
        }
        close(hfd);
    }

    /* Adaptive strategy threshold. The pre-2026.05.1 measurement set this
       at 100:1 and noted point-insert was 10x slower than rebuild at 90:1
       because every btree_insert call did its own
       cache-invalidate + open + lock cycle. Per-call overhead is now ~1µs
       (single bt_acquire wrlock; the cache keeps the file mapped) so the
       crossover moved much closer to the algorithmic prediction:
       insert wins when K * log(N) < N + K  →  K < N / log(N).
       For N=62K (per-shard tree size in the invoice bench),
       log(N)≈16, so insert wins for K < ~3.9K per shard. Lowered default
       ratio to 16; tunable via SHARDKV_BULK_RATIO. */
    if (btree_bulk_merge_uses_inplace(existing_count, new_count)) {
        /* Small batch into a large tree — splice via btree_insert_batch_locked.
           The outer mutation gate serialises every logical writer of this path;
           btree_insert_batch_locked then takes the existing BtFile writer lock. */
        rc = btree_insert_batch_locked(path, new_entries, new_count);
        goto done;
    }

    /* Large batch (or empty tree) — use the rebuild path. */
    qsort(new_entries, new_count, sizeof(BtEntry), bt_cmp_entry);

    int extract_failed = 0;
    existing = bt_extract_all(path, &exist_count, &extract_failed);
    if (extract_failed) {
        rc = -1;
        goto done;
    }

    btree_test_after_extract();

    if (exist_count == 0) {
        rc = btree_bulk_build_locked(path, new_entries, new_count);
        goto done;
    }

    /* Merge two sorted arrays */
    {
        size_t total = exist_count + new_count;
        combined = malloc(total * sizeof(BtEntry));
        if (!combined) {
            errno = ENOMEM;
            rc = -1;
            goto done;
        }
        combined_bytes = total * sizeof(BtEntry);
        BT_MM_ADD(combined_bytes);

        size_t ei = 0, ni = 0, ci = 0;
        while (ei < exist_count && ni < new_count) {
            int cmp = val_hash_cmp(existing[ei].value, existing[ei].vlen, existing[ei].hash,
                                    new_entries[ni].value, new_entries[ni].vlen, new_entries[ni].hash);
            if (cmp == 0) {
                /* Exact (value,hash) match between the on-disk snapshot
                   and the incoming batch. BtEntry carries no payload
                   beyond (value,hash), so the two copies are
                   interchangeable — keep one and advance both cursors.
                   Advancing only `ei` here previously left new_entries[ni]
                   unconsumed, so the trailing drain loop re-appended it,
                   writing a physical duplicate leaf entry. */
                combined[ci++] = new_entries[ni++];
                ei++;
            } else if (cmp < 0) {
                combined[ci++] = existing[ei++];
            } else {
                combined[ci++] = new_entries[ni++];
            }
        }
        while (ei < exist_count) combined[ci++] = existing[ei++];
        while (ni < new_count)   combined[ci++] = new_entries[ni++];

        rc = btree_bulk_build_locked(path, combined, ci);
    }

done:
    {
        int saved_errno = errno;
        if (combined) { BT_MM_SUB(combined_bytes); free(combined); }
        if (existing) {
            for (size_t xi = 0; xi < exist_count; xi++) {
                BT_MM_SUB(existing[xi].vlen + 1);
                free((char *)existing[xi].value);
            }
            BT_MM_SUB((exist_count + 64) * sizeof(BtEntry));
            free(existing);
        }
#ifdef TEST_BUILD
        if (bt_merge_tls_scratch_bytes)
            BT_MM_SUB(bt_merge_tls_scratch_bytes);
        bt_merge_tls_active = 0;
        bt_merge_tls_scratch_bytes = 0;
        bt_merge_tls_scratch_counted = 0;
#endif
        bt_mutation_unlock(lock);
        errno = saved_errno;
    }
    return rc;
}

/* --- Globally-ordered range-set walker ---
   K-way merge across an explicit set of btree file ranges.  This is the
   single authoritative implementation of ordered cursor merge, release/reopen,
   resume suppression, and failed-reopen retirement.  Two thin adapters call
   this: btree_idx_walk_ordered (ordinary index walks) and the composite
   OP_IN branch of find_via_composite_prefix. */

typedef struct {
    BtRangeIter *iter;
    char    value[BT_MAX_VAL_LEN];
    size_t  vlen;
    uint8_t hash[BT_HASH_SIZE];
    int     has_entry;
    int     failed;       /* the iterator hit a damaged leaf: the walk must fail, not end */
    int     tie_id;       /* caller-supplied tie-breaker (shard id or IN index) */
} OrderedRangeCursor;

typedef struct {
    char    val[BT_MAX_VAL_LEN];
    size_t  len;
    uint8_t hash[BT_HASH_SIZE];
    int     have;
    int     done;
} OrderedRangeResume;

struct BtOrderedWalkHandle {
    BtRangeIter ***slots;
    int           n;
    int           released;
};

void btree_ordered_walk_release_for_blocking(BtOrderedWalkHandle *h) {
    if (!h || h->released) return;
    for (int s = 0; s < h->n; s++) {
        if (*h->slots[s]) {
            btree_range_iter_close(*h->slots[s]);
            *h->slots[s] = NULL;
        }
    }
    h->released = 1;
}

static int or_cmp_asc(const OrderedRangeCursor *a, const OrderedRangeCursor *b) {
    size_t m = a->vlen < b->vlen ? a->vlen : b->vlen;
    int r = memcmp(a->value, b->value, m);
    if (r != 0) return r;
    if (a->vlen != b->vlen) return a->vlen < b->vlen ? -1 : 1;
    r = memcmp(a->hash, b->hash, BT_HASH_SIZE);
    if (r != 0) return r;
    if (a->tie_id == b->tie_id) return 0;
    return a->tie_id < b->tie_id ? -1 : 1;
}

static void or_pull(OrderedRangeCursor *c) {
    if (!c->iter) { c->has_entry = 0; return; }
    const char *v;
    size_t vl;
    const uint8_t *h;
    int nrc = btree_range_iter_next(c->iter, &v, &vl, &h);
    if (nrc < 0) { c->failed = 1; c->has_entry = 0; return; }   /* damage: the walk fails (EUCLEAN) */
    if (nrc == 1) {
        c->vlen = vl > BT_MAX_VAL_LEN ? BT_MAX_VAL_LEN : vl;
        memcpy(c->value, v, c->vlen);
        memcpy(c->hash, h, BT_HASH_SIZE);
        c->has_entry = 1;
    } else {
        c->has_entry = 0;
    }
}

static inline int or_merge_cmp(int a, int b, const OrderedRangeCursor *cursors, int desc) {
    int r = or_cmp_asc(&cursors[a], &cursors[b]);
    return desc ? -r : r;
}

static inline void or_merge_swap(int *heap, int i, int j) {
    int t = heap[i]; heap[i] = heap[j]; heap[j] = t;
}

static void or_merge_sift_down(int *heap, int n, int i,
                               const OrderedRangeCursor *cursors, int desc) {
    for (;;) {
        int l = 2 * i + 1, r = 2 * i + 2, best = i;
        if (l < n && or_merge_cmp(heap[l], heap[best], cursors, desc) < 0) best = l;
        if (r < n && or_merge_cmp(heap[r], heap[best], cursors, desc) < 0) best = r;
        if (best == i) return;
        or_merge_swap(heap, i, best);
        i = best;
    }
}

int btree_walk_ordered_ranges(const BtOrderedRangeSpec *ranges,
                               size_t range_count,
                               int desc,
                               bt_ordered_result_cb cb,
                               void *ctx) {
    if (!ranges || !cb || range_count == 0 || range_count > INT_MAX) return 0;

    int n = (int)range_count;
    OrderedRangeCursor *cursors = calloc((size_t)n, sizeof(OrderedRangeCursor));
    int *heap = calloc((size_t)n, sizeof(int));
    BtRangeIter ***slots = malloc((size_t)n * sizeof(BtRangeIter **));
    OrderedRangeResume *resume = calloc((size_t)n, sizeof(OrderedRangeResume));
    if (!cursors || !heap || !slots || !resume) {
        free(cursors); free(heap); free(slots); free(resume);
        errno = ENOMEM;
        return -1;
    }
    int walk_rc = 0;
    for (int s = 0; s < n; s++) slots[s] = &cursors[s].iter;
    BtOrderedWalkHandle h = { .slots = slots, .n = n, .released = 0 };

    for (;;) {
        int nh = 0;
        h.released = 0;
        for (int s = 0; s < n; s++) {
            cursors[s].iter = NULL;
            cursors[s].has_entry = 0;
            if (resume[s].done) continue;

            const BtOrderedRangeSpec *r = &ranges[s];
            const char *open_lo = r->min_val;
            size_t open_lo_len = r->min_len;
            int open_lo_excl = r->min_exclusive;
            const char *open_hi = r->max_val;
            size_t open_hi_len = r->max_len;
            int open_hi_excl = r->max_exclusive;
            if (resume[s].have) {
                if (desc) { open_hi = resume[s].val; open_hi_len = resume[s].len; open_hi_excl = 0; }
                else      { open_lo = resume[s].val; open_lo_len = resume[s].len; open_lo_excl = 0; }
            }
            cursors[s].tie_id = r->tie_id;
            errno = 0;
            cursors[s].iter = btree_range_iter_open(r->path,
                                                    open_lo, open_lo_len, open_lo_excl,
                                                    open_hi, open_hi_len, open_hi_excl,
                                                    desc);
            if (!cursors[s].iter) {
                /* NULL is a failed open (an absent shard yields an
                   exhausted iterator). Fail closed on the first pass and
                   on a reopen after a release alike: retiring the cursor
                   would return a short walk with no error, which is silent
                   data loss for cursor pagination. errno is kept; the
                   shared cleanup below closes every open iterator. */
                walk_rc = -1;
                if (!errno) errno = EIO;
                resume[s].done = 1;
                break;
            }
            or_pull(&cursors[s]);
            if (cursors[s].failed) { walk_rc = -1; errno = EUCLEAN; break; }
            if (cursors[s].has_entry) heap[nh++] = s;
        }
        if (walk_rc != 0) break;
        for (int i = nh / 2 - 1; i >= 0; i--)
            or_merge_sift_down(heap, nh, i, cursors, desc);

        while (nh > 0) {
            int sid = heap[0];
            OrderedRangeCursor *bc = &cursors[sid];
            if (resume[sid].have && bc->vlen == resume[sid].len &&
                memcmp(bc->value, resume[sid].val, resume[sid].len) == 0) {
                int hc = memcmp(bc->hash, resume[sid].hash, BT_HASH_SIZE);
                int already_delivered = desc ? (hc >= 0) : (hc <= 0);
                if (already_delivered) {
                    or_pull(bc);
                    if (bc->failed) { walk_rc = -1; errno = EUCLEAN; break; }
                    if (bc->has_entry) or_merge_sift_down(heap, nh, 0, cursors, desc);
                    else {
                        resume[sid].done = 1;
                        heap[0] = heap[--nh];
                        if (nh > 0)
                            or_merge_sift_down(heap, nh, 0, cursors, desc);
                    }
                    continue;
                }
            }

            int rc = cb(bc->value, bc->vlen, bc->hash, &h, ctx);
            if (rc < 0) {
                for (int s = 0; s < n; s++)
                    if (cursors[s].iter) btree_range_iter_close(cursors[s].iter);
                free(cursors); free(heap); free(slots);
                free(resume);
                return 0;       /* callback stop is not a failure */
            }

            resume[sid].len = bc->vlen > sizeof(resume[sid].val)
                                ? sizeof(resume[sid].val) : bc->vlen;
            memcpy(resume[sid].val, bc->value, resume[sid].len);
            memcpy(resume[sid].hash, bc->hash, BT_HASH_SIZE);
            resume[sid].have = 1;

            if (h.released) break;

            int had_iter = (bc->iter != NULL);
            or_pull(bc);
            if (bc->failed) { walk_rc = -1; errno = EUCLEAN; break; }
            if (bc->has_entry) {
                or_merge_sift_down(heap, nh, 0, cursors, desc);
            } else {
                if (had_iter) resume[sid].done = 1;
                heap[0] = heap[--nh];
                if (nh > 0) or_merge_sift_down(heap, nh, 0, cursors, desc);
            }
        }
        if (walk_rc != 0 || !h.released) break;
    }

    int saved_errno = errno;
    for (int s = 0; s < n; s++)
        if (cursors[s].iter) btree_range_iter_close(cursors[s].iter);
    free(cursors);
    free(heap);
    free(slots);
    free(resume);
    if (walk_rc != 0) errno = saved_errno;
    return walk_rc;
}
