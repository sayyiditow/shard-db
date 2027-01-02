#ifndef TYPES_H
#define TYPES_H

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include "packed_record.h"
#include <stdarg.h>
#include <stdatomic.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <signal.h>
#include <dirent.h>
#include <errno.h>
#include <limits.h>
#include <time.h>
#include <pthread.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <regex.h>
#include "btree.h"
#define XXH_INLINE_ALL
#include "xxhash.h"
#include "btree.h"
#include "version.h"

#define SLOT_SIZE   8192
/* As of 2026.05.1 the valid splits set is restricted to powers of 2 from
   8 to 4096. The restriction supports the per-shard index layout — each
   indexed field shards into `index_splits_for(splits)` btree files.
   Keeping splits a power of 2 keeps the shard math regular.

   2026.05.2 update: index_splits_for is no longer linear — it caps the
   idx fan-out at high split counts. 2026-12-26 update: the curve is an
   even ladder (each idx file covers 4, then 8, 16, 32, 64 data shards
   as splits grows); objects built at a changed splits need a full
   reindex. See is_valid_splits and index_splits_for below. */
#define MIN_SPLITS       4
#define DEFAULT_SPLITS   4           /* used by create-object when splits is omitted/0.
                                        Tuned for the most common sub-1M-row case (test/
                                        demo/prototype/small-app). At 4 shards the shard-stats
                                        hint and the nightly sweep widen once live records
                                        pass 1M; pass splits explicitly for larger workloads. */
#define MAX_SPLITS       4096

/* Error text for an invalid split count; keep in sync with is_valid_splits
   (MIN_SPLITS..MAX_SPLITS, powers of two). */
#define SPLITS_RANGE_MSG "must be a power of 2 in {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}"

/* True iff n ∈ {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096}. */
static inline int is_valid_splits(int n) {
    if (n < MIN_SPLITS || n > MAX_SPLITS) return 0;
    return (n & (n - 1)) == 0;   /* power of two */
}

/* Index shard count for a given data splits.
 *
 * Pre-2026.05.2 this was a flat splits/4. That ratio over-shards indexes
 * at high split counts: at MAX_SPLITS=4096 you'd end up with 1024 idx
 * files per indexed field, blowing past the default BT_CACHE_MAX=1024
 * before counting OTHER objects' indexes. Since most operators (every
 * non-eq operator: range, like, contains, starts/ends, len_*, regex,
 * cursor pagination, …) fan out across all idx shards in parallel,
 * the cost shows up on the read path of nearly every indexed query.
 *
 * The 2026.05.2 "double-double-plateau" curve was re-cut (2026-12-26) to
 * an even ladder: each idx file covers a uniform 4/8/16/… data shards
 * and the fan-out drops faster at high splits (splits=16 covers 8 data
 * shards per file, splits=1024 and up covers 64). Fewer idx files also
 * means fewer BT_CACHE_MAX slots per non-eq read fan-out. Objects built
 * at a changed splits keep the old file layout until a full reindex
 * rewrites them at the new count (reindex_cleanup_obsolete removes the
 * now-unreferenced higher-numbered shard files).
 *
 *   splits   idx   ratio    data shards / idx file
 *      4      1     1/4              4
 *      8      2     1/4              4
 *     16      2     1/8              8
 *     32      4     1/8              8
 *     64      4     1/16            16
 *    128      8     1/16            16
 *    256      8     1/32            32
 *    512     16     1/32            32
 *   1024     16     1/64            64
 *   2048     32     1/64            64
 *   4096     64     1/64            64
 *
 * The default branch is a sanity floor for invalid splits (shouldn't
 * happen with is_valid_splits gates upstream, but defensive). */
static inline int index_splits_for(int splits) {
    switch (splits) {
        case    4: return   1;
        case    8: return   2;
        case   16: return   2;
        case   32: return   4;
        case   64: return   4;
        case  128: return   8;
        case  256: return   8;
        case  512: return  16;
        case 1024: return  16;
        case 2048: return  32;
        case 4096: return  64;
        default:   return splits / 4;
    }
}

/* Index shard id for a record given its xxh128 hash. Mirrors what the
   data path would compute (data_shard = hash16[0..1] % splits) and then
   maps that to its index shard via the contiguous-locality mapping
   (data shards [0..k] → idx 0, [k+1..2k] → idx 1, …). Used by every
   site that routes an indexed value to the right per-shard btree file. */
static inline int idx_shard_for_hash(const uint8_t hash16[16], int splits) {
    int data_shard = ((uint16_t)hash16[0] << 8 | (uint16_t)hash16[1]) % splits;
    int idx_n = index_splits_for(splits);
    return (data_shard * idx_n) / splits;
}
#define MAX_KEY_CEILING  1024        /* hard upper bound on per-object max_key
                                        (uint16 allows 65535, but keys near that
                                        size bloat slot_size; 1024 is plenty —
                                        UUIDs are 36B, composite keys rarely
                                        exceed 256B) */
#define MAX_FIELDS  256


/* Typed field system */
enum FieldType {
    FT_NONE = 0,
    FT_VARCHAR,     /* varchar:N — fixed N bytes, null-padded */
    FT_LONG,        /* long — 8 bytes int64 big-endian */
    FT_INT,         /* int — 4 bytes int32 big-endian */
    FT_SHORT,       /* short — 2 bytes int16 big-endian */
    FT_DOUBLE,      /* double — 8 bytes IEEE 754 */
    FT_FLOAT,       /* float — 4 bytes IEEE 754 */
    FT_BOOL,        /* bool — 1 byte (0/1) */
    FT_BYTE,        /* byte — 1 byte uint8 */
    FT_NUMERIC,     /* numeric:P,S — 8 bytes int64 × 10^S */
    FT_DATE,        /* date — 4 bytes int32 yyyyMMdd big-endian */
    FT_DATETIME,    /* datetime — 7 bytes: BE yyyyMMdd + BE seconds-of-day */
    FT_DATETIMEMS,  /* datetimems — 8 bytes: int32 BE yyyyMMdd date + uint32 BE
                       ms-of-day (0..86399999). Wire format is the 17-digit
                       string "yyyyMMddHHmmssfff". */
    FT_TIME,        /* time — 3 bytes uint24 big-endian (seconds since midnight) */
    FT_TIMESTAMP,   /* timestamp — 8 bytes int64 big-endian (Unix epoch milliseconds);
                       semantic int64 with auto_create / auto_update generators that
                       emit clock_gettime(CLOCK_REALTIME) in ms. Distinct from FT_LONG
                       (no time-source defaults) and FT_DATETIME (calendar-packed,
                       can't represent pre-1970 or post-9999 dates). */
    FT_UUID,        /* uuid — 16 bytes binary */
    FT_ENUM,        /* enum(v1,v2,...) — declared value list, encoded as
                       1-byte index (≤256 values) or 2-byte BE index
                       (257-65535 values). The byte width is fixed at
                       declaration time; auto-widens 1→2 via edit-field
                       when an append pushes count past 256. Auto-defaults
                       to a bitmap index (like FT_BOOL). */
    FT_IPV4,        /* ipv4 — 4 bytes binary, network byte order (same
                       ordering as inet_pton output). No sign-bit flip
                       needed for index-key ordering — mirrors FT_UUID. */
    FT_IPV6,        /* ipv6 — 16 bytes binary, network byte order (same
                       ordering as inet_pton(AF_INET6, ...) output). No
                       sign-bit flip needed — mirrors FT_UUID/FT_IPV4. */
    FT_COUNT        /* sentinel — one past last valid type; do not use as a type */
};

/* Index types — declared per-field at create-object, persisted in
   <obj>/indexes/index.conf as `field` (btree default) or `field:type`.
   See [[index-types-roadmap]] for the design. */
enum IndexType {
    IT_BTREE   = 0,   /* default — sorted B+ tree, all 38 search operators */
    IT_BITMAP  = 1,   /* one dense bitmap per distinct value; eq/AND only.
                         Auto-default for bool fields at create-object. */
    IT_TRIGRAM = 2,   /* 3-gram inverted; varchar substring/regex search.
                         Always user-declared. Reserved for 2026.05.7 phase 2. */
};

enum DefaultKind {
    DK_NONE = 0,
    DK_LITERAL,       /* default=<value> — constant, INSERT only */
    DK_AUTO_CREATE,   /* auto_create — server datetime, INSERT only */
    DK_AUTO_UPDATE,   /* auto_update — server datetime, INSERT + UPDATE */
    DK_SEQ,           /* default=seq(name) — next sequence value, INSERT only */
    DK_UUID,          /* default=uuid() — UUID v4, INSERT only */
    DK_RANDOM         /* default=random(N) — N random bytes hex-encoded, INSERT only */
};

typedef struct {
    char name[256];
    int name_len;       /* cached strlen(name) — set once at load_typed_schema,
                           skips a strlen per compare in the bulk-insert hot loops */
    enum FieldType type;
    int size;           /* storage bytes for this field */
    int offset;         /* byte offset within value region */
    int numeric_scale;  /* S for numeric:P,S (decimal places) */
    int64_t numeric_scale_mult; /* precomputed 10^numeric_scale (0 if not FT_NUMERIC) */
    int removed;        /* 1 if tombstoned (fields.conf line ends with :removed);
                           its bytes stay reserved until vacuum compacts them out */
    enum DefaultKind default_kind;
    char default_val[256]; /* literal value, seq name, or random byte count */

    /* not_null=1 rejects every write that would store NULL for this
       field. not_null_set marks that the parsed spec stated nullability
       EXPLICITLY (:not_null or :nullable) — edit-field uses it to tell
       "edit omits nullability → carry the old state" apart from
       ":nullable → remove". Zeroed by the memset at every construction
       site, so both default to unconstrained. */
    uint8_t not_null;
    uint8_t not_null_set;
    uint8_t default_invalid; /* legacy declaration readable; unsafe default generation refused */

    /* FT_ENUM only — populated by load_typed_schema, freed by
       free_typed_schema. Empty/zeroed for every other type.
       `enum_values` is a heap-allocated array of strdup'd value strings;
       a record's encoded byte index `i` decodes to `enum_values[i]`. */
    char **enum_values;
    int    n_enum_values;
    int    enum_width;  /* 1 if n_enum_values <= 256, else 2 (BE) */
} TypedField;

typedef struct TypedSchema {
    TypedField fields[MAX_FIELDS];
    int nfields;
    int total_size;     /* nullmap prefix + sum of all field sizes = value size */
    int typed;
    int nullmap_prefix; /* 1 + ceil(nfields/8) value-region head bytes; encoders
                           write [u8 bm_nbytes][bits] there, field bytes after.
                           0 only before load completes — every loaded schema
                           and every hand-built TypedSchema must set it. */
    /* By-value private codec metadata. Zero means legacy. Existing loaders
       never bind packed layouts in Phase 3B. Schemas are immutable in use. */
    PkrSchema packed;
    /* 1 only on loader-cached, immutable schemas after load_typed_schema
       verified packed_schema_ok; lets typed_row_open skip the O(nfields)
       schema walk per row. Local/hand-built schemas (and tests mutating one
       in place) keep 0 and take the validating fallback. */
    int packed_valid;
} TypedSchema;

/* ===== Null bitmap record support (2026.10.2) ===== */

/* Segment record generation flags. The generic transport recognizes
   nullmap (bit 0) and packed-with-nullmap (bits 0|1). Other bits and
   packed-without-nullmap are invalid. Recognizing transport flags does
   not activate packed object loading: legacy typed_record_view and the
   schema version gate remain unchanged until their approved slices. */
#define SREC_FLAG_NULLMAP 0x01
#define SREC_FLAG_PACKED  0x02
#define SREC_KNOWN_FLAGS  (SREC_FLAG_NULLMAP | SREC_FLAG_PACKED)

/* Physical transport accepts legacy, nullmap, or packed+nullmap only. */
static inline int srec_flags_valid(uint8_t flags) {
    return flags == 0 || flags == SREC_FLAG_NULLMAP ||
           flags == SREC_KNOWN_FLAGS;
}

static inline int typed_nullmap_bytes(int nfields) {
    return (nfields + 7) / 8;
}

/* Field-region base for a typed record value. Nullmap records carry
   [u8 bm_nbytes][bm bytes] ahead of the field bytes; legacy records start
   directly at the field region. TypedField.offset is field-region-
   relative for both generations. Only for already-validated records —
   untrusted input goes through typed_record_view. */
static inline const uint8_t *typed_field_base(const uint8_t *value,
                                              uint8_t hdr2) {
    if (!(hdr2 & SREC_FLAG_NULLMAP)) return value;
    return value + 1 + value[0];
}

static inline const uint8_t *typed_bitmap_of(const uint8_t *value,
                                             uint8_t hdr2) {
    return (hdr2 & SREC_FLAG_NULLMAP) ? value + 1 : NULL;
}

static inline int typed_field_null(const uint8_t *bm, int bm_bytes, int i) {
    if (!bm || i < 0 || (i >> 3) >= bm_bytes) return 0;
    return (bm[i >> 3] >> (i & 7)) & 1;
}

static inline void typed_set_null(uint8_t *bm, int bm_bytes, int i) {
    if (i < 0 || (i >> 3) >= bm_bytes) return;
    bm[i >> 3] |= (uint8_t)(1u << (i & 7));
}

static inline void typed_clear_null(uint8_t *bm, int bm_bytes, int i) {
    if (i < 0 || (i >> 3) >= bm_bytes) return;
    bm[i >> 3] &= (uint8_t)~(1u << (i & 7));
}

/* Validated view of a typed record's value region. EVERY consumer uses
   this before any bitmap access or field-region pointer arithmetic —
   raw `value[0]` reads on flagged records are not permitted (a corrupt
   bm_nbytes — 0, >32, or 1+bm_nbytes > vlen — must never reach pointer
   math; the update-path old_region subtraction underflows otherwise).
   Returns 0 and fills the outs on success; -1 on a structurally
   invalid record (unknown hdr2 bits, bad bm_nbytes, short vlen). Packed
   records always carry the nullmap flag. Implemented in config.c. */
int typed_record_view(const uint8_t *value, size_t vlen, uint8_t hdr2,
                      const uint8_t **out_base, const uint8_t **out_bm,
                      int *out_bm_bytes, size_t *out_region);
#define MAX_LINE    65536

/* Max bytes of one field-definition spec (fields.conf line grammar:
   "name:type[:param][:default=...][:removed]"). This single cap must be
   enforced identically by the wire gates (create-object / add-field /
   edit-field) and by every fields.conf reader and rewriter: a spec
   accepted on the wire is written verbatim to fields.conf and re-read
   verbatim on every schema load, so a reader with a smaller line buffer
   than the wire gate corrupts the schema on reload. 64 KiB fits ~13k
   four-char enum values (the 65,535-value enum ceiling is storage-side;
   the line cap binds first for longer values). Worst-case per-request
   schema scratch is MAX_FIELDS * MAX_FIELD_DEF = 16 MiB transient heap. */
#define MAX_FIELD_DEF 65536

/* Zone A entry: 24 bytes. Payload (key+value) lives in Zone B at a fixed offset. */
typedef struct __attribute__((packed)) {
    uint8_t  hash[16];
    uint16_t flag;        /* 0=empty, 1=active, 2=deleted */
    uint16_t key_len;
    uint32_t value_len;
} SlotHeader;

typedef struct {
    int splits;
    int max_key;
    int max_value;
    int slot_size;        /* = 24B inline header + max_key + max_value, 8-aligned, floor 32 */
    /* Slotcask streams count, hardcoded by nproc at create time and
       persisted in schema.conf so subsequent opens use the same count —
       stream_id is on-disk in keyfile entries, so changing it would
       orphan data. */
    int streams;
    /* Auto-key mode — server generates the key on insert when the client
       omits it. AK_NONE (default) → today's behaviour (caller must supply
       every key). AK_UUID → 16-byte UUIDv4 binary, rendered as 36-char
       dashed string on read. AK_SEQ → 8-byte int64 BE from a named
       sequence (`auto_key_seq_name`), rendered as decimal string on
       read. Set at create-object and never mutates afterward (no
       retroactive enable; no schema mutation for it). Persisted in
       schema.conf as a trailing `auto_key=uuid` or
       `auto_key=seq(<name>)` token. */
    enum AutoKeyKind { AK_NONE = 0, AK_UUID, AK_SEQ } auto_key;
    char auto_key_seq_name[128];   /* meaningful only when auto_key == AK_SEQ */
} Schema;


enum SearchOp {
    OP_EQUAL, OP_NOT_EQUAL,
    OP_LESS, OP_GREATER, OP_LESS_EQ, OP_GREATER_EQ,
    OP_LIKE, OP_NOT_LIKE,
    OP_CONTAINS, OP_NOT_CONTAINS,
    OP_STARTS_WITH, OP_ENDS_WITH,
    OP_IN, OP_NOT_IN,
    OP_BETWEEN,
    OP_EXISTS, OP_NOT_EXISTS,
    /* Length ops on varchar — compare the uint16 length-prefix value, not
       the bytes. Indexed varchar uses btree-walk-without-fetch (vlen is
       carried in every leaf entry); non-indexed full scans. Always 0 on
       non-varchar fields. */
    OP_LEN_EQ, OP_LEN_NEQ,
    OP_LEN_LESS, OP_LEN_GREATER, OP_LEN_LESS_EQ, OP_LEN_GREATER_EQ,
    OP_LEN_BETWEEN,
    /* Case-insensitive variants of like/contains/starts_with/ends_with.
       Substring/prefix/suffix/exact-pattern matching with ASCII tolower.
       Always full-scan in the indexed path (btree is byte-sorted, no CI
       range shortcut without a folded secondary index). */
    OP_ILIKE, OP_INOT_LIKE,
    OP_ICONTAINS, OP_INOT_CONTAINS,
    OP_ISTARTS_WITH, OP_IENDS_WITH,
    /* Field-vs-field comparison: the criterion's value is the NAME of a
       sibling field on the same record. Both sides must be the same
       typed field type (varchar↔varchar, int↔int, …). Always full-scan;
       no clean indexed shortcut because the RHS is per-record. */
    OP_EQ_FIELD, OP_NEQ_FIELD,
    OP_LT_FIELD, OP_GT_FIELD, OP_LTE_FIELD, OP_GTE_FIELD,
    /* POSIX extended regex on varchar fields. regcomp at compile-criteria
       time, regexec per record. Always full-scan — no btree shortcut. */
    OP_REGEX, OP_NOT_REGEX,
    OP_UNKNOWN   /* sentinel: unrecognised operator string — parse_op() returns this */
};

typedef struct {
    char field[256];
    enum SearchOp op;
    char value[1024];
    char value2[1024];
    char *owned_value, *owned_value2;
    size_t owned_value_len, owned_value2_len;
    char **in_values;
    int in_count;
    int in_cap;
    /* Exclusivity flags for OP_BETWEEN — populated by the planner's
       coalesce pass when combining gt/lt bounds. Default 0 = inclusive
       on both ends (the historic OP_BETWEEN behaviour). When either is
       1, BETWEEN dispatches to btree_idx_range_ex with the corresponding
       exclusive-bound flag. Existing user-supplied OP_BETWEEN never sets
       these — the field is opt-in for the planner's same-field coalescer. */
    int min_exclusive;
    int max_exclusive;
    int64_t len_target;    /* pre-parsed for OP_LEN_* ops, 0 otherwise */
    int64_t len_target2;   /* second bound for OP_LEN_BETWEEN */
    int star_alias;        /* JSON like/not_like: '*' is an alias for '%' */
} SearchCriterion;

const char *search_criterion_value(const SearchCriterion *c);
const char *search_criterion_value2(const SearchCriterion *c);
size_t search_criterion_value_len(const SearchCriterion *c);
size_t search_criterion_value2_len(const SearchCriterion *c);
int search_criterion_set(SearchCriterion *c, int second, const char *s, size_t n);
void search_criterion_clear(SearchCriterion *c);
int search_criterion_clone(SearchCriterion *dst, const SearchCriterion *src);
/* Like-kind for OP_LIKE / OP_ILIKE — determined at compile-criteria time
   from the pattern shape. Fast paths only when every wildcard sits at an
   end and there is no `_` or `\` escape:
   no wildcard -> LK_EXACT, trailing % -> LK_PREFIX, leading % -> LK_SUFFIX,
   leading+trailing % -> LK_CONTAINS; everything else -> LK_GLOB. */
typedef enum LikeKind { LK_EXACT, LK_PREFIX, LK_SUFFIX, LK_CONTAINS, LK_GLOB } LikeKind;

/* Compiled criterion — created by compile_criteria() and consumed by
   match_typed() in the scan hot path.  Fully visible so io_direct.c's
   batch matchers can pre-digest field type + op without opaque accessors. */
typedef struct CompiledCriterion {
    const TypedSchema *schema;
    size_t workspace_budget; /* immutable remainder after collection prepare */
    dec_t numeric1, numeric2;
    dec_t *in_numeric;
    const TypedField *tf;       /* resolved; NULL iff composite or unknown */
    const TypedField *rhs_tf;   /* RHS for field-vs-field ops; NULL otherwise */
    enum SearchOp op;
    enum FieldType ftype;       /* cached when tf != NULL */
    int composite;              /* 1 if field name contains '+' */
    const SearchCriterion *raw; /* kept for fallback path + OP_IN varchar */

    /* Pre-parsed scalar rvalues (interpretation depends on ftype) */
    int64_t  i1, i2;
    double   d1, d2;
    uint8_t  uuid_bytes[16];
    uint8_t  uuid_bytes2[16];
    uint8_t  ipv4_val[4];
    uint8_t  ipv4_val2[4];
    uint8_t  ipv6_val[16];
    uint8_t  ipv6_val2[16];
    uint8_t  time_val[3];
    uint8_t  time_val2[3];
    uint32_t t1, t2;
    int32_t  dm1, dm2;  /* FT_DATETIMEMS ms-of-day bounds (0..86399999) */
    uint8_t  b1, b2;   /* b2: BETWEEN upper bound (byte/bool) */

    /* Varchar + LIKE rvalues */
    char    *s1;
    size_t   s1_len;
    char    *s2;
    size_t   s2_len;
    char    *needle_lc;
    size_t   needle_len;
    enum LikeKind like_kind;

    /* IN / NOT_IN lists */
    int64_t  *in_i64;
    double   *in_f64;
    uint8_t (*in_uuid)[16];
    uint8_t (*in_time)[3];
    uint8_t (*in_ipv4)[4];
    uint8_t (*in_ipv6)[16];
    size_t   *in_lens;   /* varchar only: strlen(in_values[i]), precomputed once
                             at compile time instead of per-record in the match
                             loop (in_values[] themselves stay raw strings) */
    int       in_count;

    /* OP_REGEX / OP_NOT_REGEX */
    regex_t  *re;
    int       re_compiled;
    int       re_empty;     /* empty pattern: regex matches all, not_regex none */

    /* Literal-substring pre-filter for regex ops */
    char    **re_anchors;
    size_t   *re_anchor_lens;
    int       re_anchor_count;
} CompiledCriterion;

/* Tree form of criteria — supports AND/OR composition.
   Built by parse_criteria_tree(); flat arrays parse as a single AND root.
   A LEAF carries a plain SearchCriterion; AND/OR branches own their children. */
typedef enum { CNODE_LEAF, CNODE_AND, CNODE_OR } CriteriaNodeKind;

typedef struct CriteriaNode {
    CriteriaNodeKind kind;
    SearchCriterion leaf;            /* valid iff kind == CNODE_LEAF */
    CompiledCriterion *compiled;     /* populated by compile_criteria_tree() */
    struct CriteriaNode **children;  /* valid iff kind == CNODE_AND || CNODE_OR */
    int n_children;
    int children_cap; /* retained allocation may exceed n_children after coalescing */
} CriteriaNode;

#define MAX_CRITERIA_DEPTH 16

/* Concurrent hash set of 16-byte xxh128 record-key hashes.
   Used by the OR index-union fast path: multiple threads insert candidate keys
   from their respective B+ tree lookups; duplicates are deduplicated via
   lock-free CAS inserts. Capacity is fixed at construction — callers must
   pre-size large enough to avoid hitting full (probes return failure). */
/* Request-owned candidate memory budget for prepared bitmap find sources.
   `limit` is fixed at creation; `used`/`peak` are the live and highest
   simultaneous actual charges (exact allocation bytes). */
typedef struct {
    size_t         limit;
    _Atomic size_t used;
    _Atomic size_t peak;
} KeySetBudget;

#define KEYSET_STRIPES 8

typedef struct {
    uint8_t  (*keys)[16];    /* cap buckets of 16-byte xxh128 */
    uint32_t *state;          /* 0=empty, 1=filling, 2=filled */
    size_t   cap;             /* power of two */
    size_t   mask;            /* cap - 1 */
    /* Filled count, striped so parallel inserters do not bounce one cache line:
       each stripe sits on its own 64-byte line (the alignment is on the element,
       so this struct needs a 64-byte-aligned allocation: see keyset_new), each
       thread bumps its own stripe, keyset_size sums them (approximate until all
       threads join). The array also sits off the line that holds the read-mostly
       keys/state/mask fields. */
    struct { _Atomic size_t v; } __attribute__((aligned(64))) n[KEYSET_STRIPES];
    KeySetBudget *budget;     /* charged budget, NULL when unbudgeted */
    size_t   budget_charge;   /* exact bytes released by keyset_free */
} KeySet;

KeySet *keyset_new(size_t capacity_hint);
/* Exact bytes keyset_new(hint) allocates (object + keys + state at the shared
   capacity rule). 0, or -1 with errno EOVERFLOW. */
int     keyset_allocation_bytes(size_t capacity_hint, size_t *out);
/* keyset_new charged against `budget` (exact bytes, reserved before
   allocation, rolled back on failure). NULL/ENOBUFS when it does not fit.
   NULL budget = keyset_new. */
KeySet *keyset_new_budgeted(size_t capacity_hint, KeySetBudget *budget);
/* Charge / release non-KeySet candidate memory against the same budget.
   reserve: 0, or -1/ENOBUFS without charging. NULL budget = no-op. */
int     keyset_budget_reserve(KeySetBudget *budget, size_t bytes);
void    keyset_budget_release(KeySetBudget *budget, size_t bytes);
#ifdef TEST_BUILD
/* Thread-local one-shot: the next budgeted allocation on this thread fails
   (ENOMEM) after its reservation, exercising the rollback. */
void    keyset_test_fail_budgeted_alloc_next(int on);
/* Pass-1 parallel-route observability (query_aggregate.c): the reset +
   read pair lets the open-fail case pin which route served it. */
void    igb_pass1_parallel_reset_for_test(void);
int     igb_pass1_parallel_taken_for_test(void);
#endif
void    keyset_free(KeySet *ks);
/* Returns 1 if newly inserted, 0 if duplicate, -1 if set is full. */
int     keyset_insert(KeySet *ks, const uint8_t hash[16]);
int     keyset_contains(const KeySet *ks, const uint8_t hash[16]);
size_t  keyset_size(const KeySet *ks);
/* Iterate every filled bucket calling cb(hash, ctx). Stops early if cb returns non-zero. */
void    keyset_iter(const KeySet *ks,
                    int (*cb)(const uint8_t hash[16], void *ctx),
                    void *ctx);

typedef struct {
    char **keys;
    int count;
    int invalid;   /* 1 = a piece failed to decode (bad escape, lone surrogate, NUL); 2 = out of memory */
} ExcludedKeys;

/* ========== Global config ========== */
extern int g_max_threads;
extern int g_pool_chunk;
/* Query concurrency slot allocator — see config.c. */
void slot_init(void);
int  slot_try_acquire(void);
void slot_release(void);
void slot_cleanup(int *held);

/* Per-request statement timeout override. Thread-local: the server's dispatch
   sets it from the JSON request's "timeout_ms" field before calling cmd_*,
   then clears it after. When 0, cmd_* falls back to g_timeout * 1000.
   resolve_timeout_ms() is the single read point used everywhere a
   QueryDeadline is constructed. */
extern _Thread_local uint32_t g_request_timeout_ms;
/* Set by a find that timed out after emitting at least one CSV row; the TCP
   worker loop skips the frame separator and closes the connection. */
extern _Thread_local int t_response_abort;
extern _Thread_local int t_find_timeout_after_rows;
/* resolve_timeout_ms defined after shard_db_internal.h include below */

/* Token permission levels.
   r   = read-only ops (get/exists/find/count/aggregate/fetch/keys/get-file).
   rw  = all reads + data-write ops (insert/update/delete/bulk/put-file).
   rwx = all writes + admin ops. Admin commands have their own scope (server,
         tenant, or object); token scope must be as broad or broader. */
#define PERM_R   1
#define PERM_RW  2
#define PERM_RWX 3

/* Canonical error message for per-query memory-cap exceeded. Single string so
   callers don't drift apart; emit via OUT() at any of the 7 collection sites. */
#define QUERY_BUFFER_ERR "{\"error\":\"query memory buffer exceeded; narrow criteria, add limit/offset, or stream via fetch+cursor\"}\n"
extern char g_log_dir[PATH_MAX];
/* Open today's log file for `level` (0 = error, 1 = warn, 2 = info, 3 = audit,
   4 = slow); NULL when no log directory is configured or the open fails. */
FILE *open_log_for_level(int level);

/* Process-global log handler slot — see config.c for the full rationale. */
typedef void (*log_handler_fn)(int type, const char *msg, void *ud);
extern _Atomic(log_handler_fn) g_log_handler;
extern void *_Atomic g_log_handler_ud;

/* Per-thread output stream — worker threads set this to their client socket FILE*.
   Defaults to stdout for CLI mode. All command output uses OUT() instead of printf(). */
extern __thread FILE *g_out;
#define OUT(...) fprintf(g_out ? g_out : stdout, __VA_ARGS__)

/* xrealloc_or_free — safe wrapper around realloc that avoids the
   memleak-on-OOM pattern cppcheck flags. Standard `x = realloc(x, sz)`
   leaks the original `x` if realloc returns NULL. This helper does
   the same in the success case (returns the new pointer) and frees
   the original on failure (returns NULL). Caller must always check
   the return and handle NULL.
   Usage:
     void *t = xrealloc_or_free(x, new_sz);
     if (!t) { error("oom"); break; }
     x = t;                                                          */
static inline void *xrealloc_or_free(void *p, size_t new_sz) {
    void *t = realloc(p, new_sz);
    if (!t) free(p);
    return t;
}

/* SB_APPEND(buf, off, cap, fmt, ...) — safe StringBuilder-style append.
   Replaces the unsafe `off += snprintf(buf + off, cap - off, ...)` idiom
   that CodeQL flags as "potentially overflowing snprintf": snprintf
   returns the *would-have-written* count, so on truncation `off`
   advances past `cap` and subsequent writes hit out-of-bounds memory.
   This macro:
     - Computes remaining safely (no underflow if off ever exceeded cap).
     - Only advances `off` when the write fully fit.
     - On truncation or write error, leaves `off` at the last valid
       written position (cap - 1 max) so the buffer stays NUL-terminated
       and no further writes overflow.
   Pre-grow checks at growable-buffer call sites are still the primary
   line of defence; this macro is the safety net CodeQL recognises.       */
#define SB_APPEND(buf, off, cap, ...) do {                                \
    size_t _rem = (cap) > (off) ? (cap) - (off) : 0;                      \
    if (_rem == 0) break;                                                 \
    int _n = snprintf((buf) + (off), _rem, __VA_ARGS__);                  \
    if (_n < 0) { (off) = (cap) - 1; break; }                             \
    (off) += ((size_t)_n < _rem) ? (size_t)_n : (_rem - 1);               \
} while (0)

/* Native TLS — when g_tls_enable=1, server requires TLS on PORT and CLI
   wraps every connection with TLS too. Plain connections are rejected.
   Cert/key paths validated at startup; daemon refuses to start if missing.
   All TLS config moved to ShardDb struct. */

#define SLOW_QUERY_RING 64
typedef struct {
    uint64_t ts_ms;           /* monotonic ms */
    uint32_t duration_ms;
    char mode[24];
    char dir[24];
    char object[48];
    char query[512];          /* truncated request JSON — identifies WHICH query was slow */
} SlowQueryEntry;
uint64_t now_ms(void);
uint64_t now_ms_coarse(void);
uint64_t now_us(void);
void commit_lock_hold_record(uint64_t t0_us, const char *dir, const char *object);
static inline void durability_mark_dirty(_Atomic int *dirty,
                                         _Atomic uint64_t *dirty_since_ms) {
    /* Fast path: a failing strong CAS is still a full RMW and takes the
       line exclusive, so per-record marks under bulk staging ping-pong
       the segcache entry's dirty line across worker cores (7% of bench
       cycles). A relaxed load seeing 1 skips the RMW — shared-state
       reads don't bounce the line, and the earliest-timestamp contract
       only ever needs the first successful transition. */
    if (atomic_load_explicit(dirty, memory_order_relaxed) == 1) return;
    int expected = 0;
    if (atomic_compare_exchange_strong_explicit(dirty, &expected, 1,
                                                memory_order_acq_rel,
                                                memory_order_acquire)) {
        uint64_t first_dirty_ms = now_ms();
        if (first_dirty_ms == 0) first_dirty_ms = 1;
        atomic_store_explicit(dirty_since_ms, first_dirty_ms,
                              memory_order_release);
    }
}

/* Per-query statement-timeout deadline. Shared across worker threads of a
   single query (pass as pointer). Check inside hot loops via the tick macro
   below. `timeout_ms == 0` disables the check. */
typedef struct {
    uint64_t t0_ms;
    uint32_t timeout_ms;
    _Atomic int timed_out;
} QueryDeadline;

static inline int query_deadline_passed(const QueryDeadline *d) {
    return d->timeout_ms && now_ms_coarse() - d->t0_ms > (uint64_t)d->timeout_ms;
}

/* Inline check used in scan loops. The counter may be a per-worker local
   OR a shared CountCtx field (multiple parallel workers all hit it via
   their shared cb ctx). Use atomic-fetch-add so the shared case is safe;
   the per-worker-local case pays one atomic-fetch-add per call but
   that's ~5ns on x86, well under the 1024-call amortisation period.
   The clock read only fires every 1024 calls → essentially free on
   the fast path. */
static inline int query_deadline_tick(QueryDeadline *d, int *counter) {
    if (!d || d->timeout_ms == 0) return 0;
    if (atomic_load_explicit(&d->timed_out, memory_order_relaxed)) return 1;
    int prev = __atomic_fetch_add(counter, 1, __ATOMIC_RELAXED);
    if (((prev + 1) & 0x3FF) != 0) return 0;
    uint64_t now = now_ms_coarse();
    if (now - d->t0_ms > (uint64_t)d->timeout_ms) {
        atomic_store_explicit(&d->timed_out, 1, memory_order_relaxed);
        return 1;
    }
    return 0;
}
int parallel_threads(void);
void parallel_pool_init(int nthreads);
void parallel_pool_shutdown(void);
int  parallel_pool_size(void);
int  parallel_in_pool_worker(void);   /* calling thread is a worker of either pool */
/* One IO-pool job; finish() runs it on the caller if no worker has claimed it.
   start() runs fn inline and returns NULL when it cannot queue. */
struct IoJob;
struct IoJob *parallel_io_start(void *(*fn)(void *), void *arg);
void parallel_io_finish(struct IoJob *j);
void parallel_for(void *(*fn)(void *), void *args, int n, size_t stride);
/* For callers that hold a keyfile lock or writer gate. Its tasks take only
   segment, btree and bitmap locks, and never wait on a pool. */
void parallel_for_locked(void *(*fn)(void *), void *args, int n, size_t stride);
int  parallel_in_lock_pool(void);
/* Scoped inline dispatch (conditional-writes F2): while the depth is > 0
   on this thread, parallel_for and parallel_for_io run all sub-tasks
   inline on the calling thread — used while a slotcask writer reservation
   is held so no pool work is enqueued from under the reserved gates.
   enter/leave must pair on the same thread; no nesting limit. */
void parallel_inline_enter(void);
void parallel_inline_leave(void);

/* I/O thread pool — persistent workers, separate queue.
   Parallelises I/O-bound work (mmap page faults, segment file reads)
   that benefits from oversubscription. Sized independently from the
   CPU pool so long page-fault waits don't starve CPU-bound queries.
   Uses the same PoolGroup / PoolTask types as the CPU pool. */
void parallel_io_pool_init(int nthreads);
void parallel_io_pool_shutdown(void);
int  parallel_io_pool_size(void);
void parallel_for_io(void *(*fn)(void *), void *args, int n, size_t stride);
void log_slow_query(const char *mode, const char *dir, const char *object,
                    const char *query, uint32_t duration_ms);
int bt_cache_stats(int *used_slots, int *total_slots, size_t *total_bytes);

typedef enum {
    CACHE_DROP_EVICT,
    CACHE_DROP_DISCARD
} CacheDropReason;

struct ShardDb;
typedef enum {
    BG_RUNTIME_DAEMON,
    BG_RUNTIME_EMBEDDED
} BgRuntimeMode;

/* fsync/fdatasync that reach stable storage on every platform (macOS uses
   F_FULLFSYNC). All durability steps use these, never the libc calls. */
int shard_fsync(int fd);
int shard_fdatasync(int fd);
int durability_msync(void *addr, size_t len);
int durability_msync_range(void *base, size_t offset, size_t len);
/* Durably sync [offset, offset+len) of a shared segment mapping backed by fd:
   fdatasync alone on Linux, msync + fdatasync elsewhere. */
int durability_sync_mapped_range(void *base, size_t offset, size_t len, int fd);
int durability_flush_dirty(_Atomic int *dirty,
                           _Atomic uint64_t *dirty_since_ms,
                           void *addr, size_t len);
int durability_same_open_inode(int fd, const char *path);
int durability_fsync(int fd);
/* Runs immediately after the rename (before the parent-directory sync) so
   cache layers can advance their publication generation while a target
   cache entry may still be in use. Must not block on any acquire path. */
typedef void (*durability_after_rename_fn)(const char *target, void *ctx);

/* Returns 0 after a durable replacement, 1 if rename succeeded but the
   parent-directory sync failed, and -1 before rename. */
int durability_publish_replace(const char *target, const char *tmp_path,
                               durability_after_rename_fn after_rename,
                               void *after_rename_ctx);

/* ── Path-keyed durability epochs (B3a) ────────────────────────────────
   Coalesce concurrent fdatasync/fsync calls on one path: barrierers
   register after their writes; one flusher per registration window
   performs the raw sync (owning whatever mutation discipline it needs,
   e.g. the btree writer rwlock); overlapping callers wait for that
   round's result. Returns 0 only when a successful full-file sync
   covered this registration; group-fails otherwise (errno: A failed
   round's errno — diagnostic, see docs/concepts/concurrency.md).
   Coalescing only happens within one DurEpochDomain. Table-full /
   path-too-long falls back to an uncoalesced raw call. */
typedef enum {
    DUREPOCH_DOMAIN_NONE  = 0,  /* invalid — EINVAL                     */
    DUREPOCH_DOMAIN_BTREE = 1,  /* btree/trigram idx: raw holds the file
                                   writer rwlock across fdatasync       */
    DUREPOCH_DOMAIN_FILE  = 2,  /* plain-fd fdatasync (bitmap commit leg;
                                   ENOENT → success, nothing written)   */
    DUREPOCH_DOMAIN_DIR   = 3   /* directory fsync (marker dir M/C)      */
} DurEpochDomain;

int durability_epoch_sync_cb(const char *path, unsigned domain,
                             int (*raw)(const char *path, void *ctx),
                             void *ctx, int *out_synced);
int durability_epoch_fdatasync_path_ex(const char *path, int *out_synced);
int durability_epoch_fsync_dir(const char *path);
#ifdef TEST_BUILD
void durability_test_epoch_set_delay_ms(int ms);
void durability_test_epoch_set_register_hold(int n);
void durability_test_epoch_fail_next(int count, int err);
int  durability_test_epoch_file_sync_count(void);
int  durability_test_epoch_dir_sync_count(void);
void durability_test_epoch_reset(void);
#endif

void durability_test_pause(const char *data_dir, const char *phase);
int bg_threads_start(struct ShardDb *db, BgRuntimeMode mode);
void bg_threads_stop(struct ShardDb *db);

#ifdef TEST_BUILD
void durability_test_msync_reset(void);
void durability_test_msync_fail_next(int count, int err);
void durability_test_msync_fail_on_call(int call_number, int err);
void durability_test_msync_counts(int *succeeded, int *failed);
/* Fail syncs of cached keyfile / segment entries, chosen by kind and path
   suffix (NULL: any), without making the system call. */
typedef enum { DUR_SYNC_KF, DUR_SYNC_SEG } DurSyncKind;
void durability_test_sync_fail(DurSyncKind kind, const char *path_suffix,
                               int count, int err);
int  durability_test_sync_take(DurSyncKind kind, const char *path); /* errno or 0 */
int  durability_test_sync_failed_count(void);
void durability_test_sync_reset(void);
void durability_test_fsync_reset(void);
void durability_test_fsync_fail_on_call(int call_number, int err);
void index_test_spill_open_fail_errno(int err);
void index_test_spill_write_fail(int mode);
void index_test_conf_publish_fail_stage(int stage);
/* One-shot: the next checked reindex build fails with this errno before
   touching any index file (checked-reindex failure cases). */
void index_test_fail_next_build(int en);
/* One-shot: the next bmfix startup bitmap repair fails with this errno
   before touching any index file (consumed only by
   bitmap_rebuild_shards_durable; independent of the reindex-build knob
   above). */
void index_test_bmfix_repair_fail_next(int en);
/* After N successful durable index mutations, make the next completed
   mutation report EIO. The mutation is intentionally performed first so
   callers can exercise partial index apply and its abort/recovery path. */
void index_test_abort_fail_after(int n);
/* ENG-2 fault knobs (one-shot): the next apply-window / apply-commit hook
   consumes its staged index state and then reports failure, so the
   coordinator's retry re-enters a hook whose staged state is gone. */
void bulk_ins_test_apply_window_fail_next(int n);
void v2_insert_test_apply_commit_fail_next(int n);
#endif
/* ENG-7/ENG-16 path log (definitions in slotcask.c): exact paths handed
   to the index durability flushes. TEST_BUILD keeps a real ring; other
   builds get no-ops. Reset before a request; read count and per-entry
   XXH64 through the test-control channel (selectors in test_control.c;
   wrappers in fixtures.c). */
#ifdef TEST_BUILD
void index_sync_test_log_path(const char *path);
long index_sync_test_log_count(void);
uint64_t index_sync_test_log_hash(int i);
void index_sync_test_log_reset(void);
#else
#define index_sync_test_log_path(p) ((void)(p))
#endif

/* ========== Function declarations ========== */

/* util.c */
void mkdirp(const char *path);
int parent_dir_copy(const char *path, char *out, size_t out_size);
/* Remove crash-abandoned index publication siblings without following links. */
int index_rebuild_temp_sweep(const char *db_root);
int fsync_file_path(const char *path);
int maint_restore_swap_recover(const char *obj_dir);
int fsync_parent_dir(const char *path);
char *read_file(const char *path, size_t *out_len);
int is_number(const char *s);
ExcludedKeys parse_excluded_keys(const char *csv);
int is_excluded(const ExcludedKeys *ex, const char *key);
void free_excluded(ExcludedKeys *ex);
void rmrf(const char *path);
static inline int typed_json_string_type(enum FieldType t) {
    return t == FT_VARCHAR || t == FT_SHORT || t == FT_INT ||
           t == FT_LONG || t == FT_TIMESTAMP || t == FT_BYTE ||
           t == FT_NUMERIC || t == FT_DOUBLE || t == FT_FLOAT;
}

/* JSON helpers */
const char *json_skip(const char *p);
const char *json_skip_value(const char *p);
const char *json_skip_value_span(const char *p, const char *end);
const char *json_raw_string_end(const char *p);

/* ========== Single-pass JSON object parser ==========
   shard-db's request / criterion / join / aggregate spec shapes are all
   known small objects with a handful of keys. Walking the JSON once per
   field extraction is pure waste — especially inside array loops where a
   10-element criteria array + 5 reads per element = 50 walks over the
   same sub-JSON. json_parse_object() walks once and materialises every
   top-level {"name": value, ...} field as a (name, value) span pair into
   a caller-provided JsonObj. Lookups become O(n) over the small array
   (typically <20 entries), avoiding both the walk AND the per-field
   malloc/memcpy that json_get_raw does. Values are spans pointing into
   the original JSON — no allocation, no ownership transfer; the original
   buffer must outlive the JsonObj. */

/* Maximum top-level fields we'll record per JsonObj. Sized at MAX_FIELDS so
   any legit schema's request fits; clients sending more get rejected at
   parse time rather than silently truncated. 8 KB of stack per call. */
#define JSON_OBJ_MAX_FIELDS MAX_FIELDS

typedef struct {
    const char *name; size_t nlen;
    const char *val;  size_t vlen;   /* raw span; includes quotes for strings, brackets for arrays/objects */
} JsonField;

typedef struct {
    JsonField f[JSON_OBJ_MAX_FIELDS];
    int n;
} JsonObj;

/* Parse the top-level object of `s`. Returns number of fields parsed (>=0),
   or -1 on malformed input / overflow. Safe to call on NULL or non-object
   input (returns -1). */
int  json_parse_object(const char *s, size_t slen, JsonObj *out);

/* Lookup by key. Returns 1 and fills (*val, *vlen) with the raw span
   (quoted strings still have quotes). Returns 0 on miss. */
int  json_obj_get(const JsonObj *o, const char *key, const char **val, size_t *vlen);

/* Same as json_obj_get, but strips surrounding quotes if present. Use for
   string / numeric / bool fields. For nested objects/arrays use json_obj_get
   which returns the span with brackets intact for recursive parsing. */
int  json_obj_unquoted(const JsonObj *o, const char *key, const char **val, size_t *vlen);
/* Decode JSON string escapes (\n, \r, \t, \\, \", \/, \b, \f, \uXXXX)
   in `in` (length `in_len`, NOT NUL-terminated required) and write the
   decoded bytes to a freshly malloc'd buffer returned via *out_buf;
   length goes to *out_len. The output is NUL-terminated as a courtesy.
   Returns 0 on success, -1 on malformed escape or OOM. Caller frees
   *out_buf. */
int  json_unescape_key(const char *in, size_t in_len, char **out, size_t *out_len, int validate);
int  json_obj_key_unescaped(const JsonObj *o, const char *name, char **out, size_t *out_len, int validate);
int  json_unescape_string(const char *in, size_t in_len,
                          char **out_buf, size_t *out_len);
/* As json_unescape_key, into the caller's `buf` (in_len + 1 bytes; may be `in`).
   0 or -1. */
int  json_unescape_into(const char *in, size_t in_len, char *buf, size_t *out_len, int validate);
int json_unescape_cstring(const char *in, size_t in_len,
                          char **out_buf, size_t *out_len);
/* Convenience wrapper for the common dispatcher pattern:
   - looks up `key` on the JsonObj
   - strips surrounding quotes (json_obj_unquoted)
   - JSON-unescapes the inner content
   - returns a malloc'd NUL-terminated string (caller frees) or NULL.
   The returned length excludes the trailing NUL; use the optional
   *out_len pointer if you need the byte length for the binary content
   (escapes may decode to bytes including embedded NULs is not
   supported — we treat \0 as malformed for storage safety). */
char *json_obj_strdup_unescaped(const JsonObj *o, const char *key,
                                size_t *out_len);

/* Convenience: parse an integer field. Returns `fallback` on miss. */
int  json_obj_int(const JsonObj *o, const char *key, int fallback);

/* Copy an unquoted string field into a caller-provided buffer (NUL-terminated).
   Returns number of bytes written (0 if missing or empty). Fits most uses that
   previously called json_get_raw + free. */
int  json_obj_copy(const JsonObj *o, const char *key, char *buf, size_t bufsz);

/* malloc-based wrapper for callers that still need a heap-owned NUL-terminated
   string (e.g. for long-lived storage). Returns NULL if missing. Caller frees. */
char *json_obj_strdup(const JsonObj *o, const char *key);
int   json_obj_is_true(const JsonObj *o, const char *key);

/* Raw span variant used for nested arrays/objects that the caller will parse
   further. Returns a malloc'd NUL-terminated copy including the surrounding
   brackets/quotes. Same ownership semantics as json_get_field with strip=0. */
char *json_obj_strdup_raw(const JsonObj *o, const char *key);

/* String-or-array field → comma-separated malloc'd string, or NULL on miss. */
char *json_obj_string_or_array(const JsonObj *o, const char *key);
/* 1 iff the raw JSON value span is the unquoted literal null (util.c).
   Call before quote stripping — quoted "null" is a string value. */
int json_span_is_null(const char *v, size_t len);
/* Base64 (util.c, RFC 4648 standard alphabet) */
size_t b64_encoded_size(size_t raw_len);
size_t b64_decoded_maxsize(size_t b64_len);
void b64_encode(const uint8_t *raw, size_t raw_len, char *out);
int b64_decode(const char *b64, size_t b64_len, uint8_t *out, size_t *out_len);
/* Strict variant for wire uploads: no whitespace, len % 4 == 0, '=' only in
   the final 0-2 positions. Empty input is valid (0 bytes). */
int b64_decode_strict(const char *b64, size_t len, uint8_t *out, size_t *out_len);

/* Filename sanitizer — rejects /, \, .., control chars, empty, >255 bytes */
int valid_filename(const char *name);
/* True iff `name` is the reserved upload-temp shape
   `.upload-tmp.<digits>.<digits>` (open_upload_tmp's output). */
int is_upload_tmp_name(const char *name);
int is_valid_object(const char *name);
int seq_name_path_safe(const char *name);
int valid_seq_name(const char *name);
int field_spec_seq_default_ok(const char *spec);

/* CalVer version helpers (util.c) — parse yyyy.mm.N, compare numerically. */
int shard_db_version_compare(const char *a, const char *b);
int shard_db_version_is_valid(const char *version);
int shard_db_version_decide(const char *disk_version, int version_present,
                            int db_empty, const char *current_version,
                            const char *required_source_version);

/* config.c */
int load_db_root(char *out, size_t outlen);
/* Pure INDEX_PAGE_SIZE parser (leading-digits atoi semantics preserved):
   *out_size is the effective size (parsed value in [1024,65536], else
   4096); *warn reports out-of-range or non-whitespace trailing text.
   Returns 1 when the parsed value is in range, 0 for the fallback. */
int index_page_size_parse(const char *value, int *out_size, int *warn);
Schema load_schema(const char *effective_root, const char *object);
/* Strict layout-token reader over the text after "dir:object:" of a
   schema.conf line. *out = 1 for exactly one `layout=packed` token, else 0.
   Returns 0 ok, -2 for any malformed/unknown/duplicate `layout` token. */
int schema_tail_layout(const char *tail, int *out);
/* Layout of an object from the global schema.conf. Returns 0 (*out set;
   0 when the object has no line or the root is outside DB_ROOT), -1 when
   schema.conf is unreadable, -2 for a malformed token. *out is 0 on error. */
int schema_conf_layout(const char *effective_root, const char *object, int *out);

/* The only writer of $DB_ROOT/schema.conf (create, drop, restore install,
   reshard / rebuild rollback). Serialised by a dedicated lock file
   $DB_ROOT/schema.conf.lock (never schema.conf itself, whose inode every
   rewrite replaces) and published by tmp + durability_publish_replace.
   `db_root` is the real DB root, never derived from g_db_root.
     SCO_ADD_IF_ABSENT          append `dir:object:splits:max_key:2:streams<tail>`
                                unless the line exists (spec->tail starts with ':')
     SCO_REMOVE                 strip the line; an absent line/file is success
     SCO_UPDATE_SPLITS_STREAMS  replace splits and/or streams (0 = keep),
                                preserving every trailing token; an absent
                                line returns 0 with a warning
   Returns 0; -1 with errno on failure (the old file is intact); 1 when the
   change is visible but the parent-directory sync failed. */
typedef enum { SCO_ADD_IF_ABSENT, SCO_REMOVE, SCO_UPDATE_SPLITS_STREAMS } SchemaConfOp;
typedef struct { int splits, max_key, streams; const char *tail; } SchemaConfSpec;
int schema_conf_edit(const char *db_root, SchemaConfOp op, const char *dir,
                     const char *object, const SchemaConfSpec *spec);
/* Split <real root>/<dir> into the real root (copied to `root`) and `dir`
   (pointer into the input). 0, or -1 with errno. */
int schema_conf_split_root(const char *tenant_root, char *root, size_t rsz,
                           const char **dir);
/* Uncached packed builder used by create-object. */
int typed_schema_build_packed(const char *const *lines, size_t nlines,
                              TypedSchema *out, char *err, size_t errsz);
void typed_schema_release(TypedSchema *ts);
/* R5b packed recompose helpers (query_find.c / query_schema.c). */
int  packed_schema_same(const PkrSchema *a, const PkrSchema *b);
/* Packed-grammar twin of parse_field_line: "name:type[:param][:default=..]".
   Returns 1 on a valid declaration (out->type/size/name/defaults/not_null/enum
   filled; pf_out, when non-NULL, receives the PkrField), 0 otherwise. Caller
   frees enum lists with free_enum_values(out). */
int  parse_field_line_packed(const char *line, TypedField *out, PkrField *pf_out);
/* >0 when "name:type..." is valid in the packed grammar, 0 otherwise. */
int  validate_packed_field_type(const char *field_spec);
/* Exact-suffix tombstone test: the loader treats only a fields.conf line that
   ENDS in ":removed" as a tombstone; ":removed" inside a default literal is
   data. Every remove/rename/compact/add decision must use this, never strstr. */
int  fields_line_is_removed(const char *line);
/* NEW field names (create-object, add-field, rename-field target): ASCII
   [A-Za-z0-9_.-], first char [A-Za-z0-9_], 1..127 bytes, and not (ignoring
   ASCII case) `index.conf` or `index.conf.*` (names that live in indexes/).
   Existing names are only looked up, never re-validated. */
int  field_name_valid(const char *name);
/* Reply for a refused new field name: `invalid field name [<name>]: ...`. */
void field_name_invalid_reply(const char *name);
/* 1 when `name` equals, ignoring ASCII case, an ACTIVE (non-tombstoned)
   field of `ts`. */
int  field_name_case_collides(const TypedSchema *ts, const char *name);
/* Reads fields.conf declaration lines exactly as load_typed_schema counts
   them (blank, '#' and colon-less lines skipped). 0 ok; caller releases with
   packed_free_decl_lines. */
int  packed_read_decl_lines(const char *obj_dir, char ***lines_out, size_t *n_out);
void packed_free_decl_lines(char **lines, size_t n);
int load_index_fields(const char *db_root, const char *object, char fields[][256], int max_fields);
/* Companion to load_index_fields — fills `types[i]` with the IndexType for
   each indexed field at the same position. Returns the same count. Legacy
   bare lines (no :type suffix) default to IT_BTREE. */
int load_index_types(const char *db_root, const char *object, enum IndexType *types, int max_fields);
/* Runtime index list (names + types) in one call. >= 0: number of specs
   copied (<= max_fields); -1: index.conf could not be read (non-ENOENT
   open error or read error), errno set — never cached, so the next call
   re-reads. A missing index.conf is 0 specs (cached). When the cache is
   full the freshly read list is returned uncached. Write paths must fail
   the request on -1; read paths treat it as "no index" (scan fallback).
   load_index_fields / load_index_types are wrappers returning -1 too. */
int load_index_specs(const char *db_root, const char *object,
                     char fields[][256], enum IndexType *types,
                     int max_fields);
void invalidate_idx_cache(const char *db_root, const char *object);
#ifdef TEST_BUILD
/* Home bucket of <db_root>:<object> in the runtime index-list cache. */
int idx_cache_test_home_slot(const char *db_root, const char *object);
#endif

/* index.conf line limit (D15): the same 255-byte limit create-object and
   add-index enforce on an index spec. Every reader that feeds an index
   build or the runtime list reads through index_conf_read_line; a longer
   line is skipped and logged (never split, never fatal). */
#define INDEX_CONF_LINE_MAX 255
/* Reads one index.conf line into buf (cap must be INDEX_CONF_LINE_MAX + 1).
   Returns 1: a line was consumed. Either *overlong == 0 and buf holds its
              content (no '\n'; may be empty), or *overlong is non-zero and
              buf is "": INDEX_CONF_OVERLONG (1) when the line had more than
              INDEX_CONF_LINE_MAX content bytes, INDEX_CONF_EMBEDDED_NUL (2)
              when it held a NUL byte (over-long wins when both apply); the
              line was drained to its '\n' or EOF without allocating.
           0: clean EOF before any byte.
          -1: read error (ferror), errno set (EIO when the stream left 0),
              or cap == 0 (EINVAL). */
int index_conf_read_line(FILE *fp, char *buf, size_t cap, int *overlong);
/* Non-zero *overlong values (both mean "invalid, skipped"; callers test it
   as a boolean): over INDEX_CONF_LINE_MAX bytes, or an embedded NUL byte
   (the over-long check wins when both apply). cap == 0 -> -1, EINVAL. */
#define INDEX_CONF_OVERLONG     1
#define INDEX_CONF_EMBEDDED_NUL 2
/* Log text for a non-zero *overlong: "longer than 255 bytes" or
   "with an embedded NUL byte". */
const char *index_conf_invalid_reason(int overlong);

/* Parsed index spec from a wire string or index.conf line. Centralises
   the suffix-recognition logic so create-object, add-index, and the
   reindex path all agree on the same grammar:
     "field"            → IT_BTREE,    max=0, explicit=0  (bare name)
     "field:btree"      → IT_BTREE,    max=0, explicit=1
     "field:bitmap"     → IT_BITMAP,   max=0, explicit=1
     "field:bitmap(N)"  → IT_BITMAP,   max=N, explicit=1
     "field:trigram"    → IT_TRIGRAM,  max=0, explicit=1
     "a+b" / "a+b:btree" → composite, btree-only
   Returns 0 on success, -1 on bad type token or unparsable cap. */
typedef struct {
    char           name[256];
    enum IndexType type;
    uint32_t       max_values;        /* bitmap-only; 0 means "default" */
    int            had_explicit_type; /* 1 if input had a recognised :type suffix */
    int            is_composite;      /* 1 if name contains '+' */
} ParsedIndexSpec;
int parse_index_spec(const char *spec, ParsedIndexSpec *out);
/* Wire-entry index-spec contract (create-object, add-index, add-indexes, the
   text add-index path): `ps` is already parsed AND auto-promoted. Checks that
   every `+` part is non-empty and names an ACTIVE field of `ts`, composite
   parts are distinct and btree-only, bitmap needs bool/varchar/enum, trigram
   needs varchar, an explicit bitmap cap is in [2, BM_HARD_CEILING]. Returns 0,
   or -1 with a plain-text reason in err (callers JSON-escape it). Existing
   index.conf lines are NEVER re-validated: only wire entry points call this. */
/* ---- index.conf handling for schema mutations (remove-field, rename-field,
   remove-index, purge-on-revive); all in index.c ---- */
typedef struct {
    char (*lines)[INDEX_CONF_LINE_MAX + 1];   /* matched lines, CANONICALISED (typed) */
    char (*new_lines)[INDEX_CONF_LINE_MAX + 1]; /* rename mode: the renamed spec of each lines[i] */
    int   n_lines;
    char *drop_text;   size_t drop_len;       /* index.conf without the matched lines */
    char *rename_text; size_t rename_len;     /* rename mode: matched parts renamed in place */
    char (*dir_pairs)[2][INDEX_CONF_LINE_MAX + 2]; /* rename mode: de-duplicated {old_dir,new_dir} */
    int   n_pairs;
    char *orig_text;   size_t orig_len;       /* original file bytes, as read */
    int   orig_exists;                        /* index.conf existed */
} IndexResolve;
/* Match index.conf lines naming any of names[0..n) (parts of a `+` composite
   included; typed suffixes kept). new_names != NULL: rename mode. Lines that
   parse_index_spec rejects: removed by the legacy raw-token match in remove
   mode, left untouched in rename mode. Over-long / NUL lines are never
   touched. Returns 0, or -1 with errno. */
int  index_conf_resolve_fields(const char *db_root, const char *object,
                               const char (*names)[256], int n,
                               const char (*new_names)[256], IndexResolve *out);
void index_resolve_free(IndexResolve *r);
/* 1 when `name` (plain or `+` composite) is made of plain path components. */
int  index_dirname_safe(const char *name);
void unlink_index_by_line(const char *db_root, const char *object,
                          const char *conf_line, int splits);
/* Durable index.conf publish: -1 (errno), 0 published, 1 published but the
   parent-directory sync is unconfirmed. */
int  index_conf_publish_text(const char *conf_path, const char *text, size_t len);
/* Invalidate btree/bm/tg caches for every shard path of indexes/<dir>. */
void index_dir_cache_invalidate(const char *db_root, const char *object,
                                const char *dir, int splits);
/* Remove indexes/<dir> (files plus `.spill_*` subdirectories, no symlink
   following); ENOENT is success, a plain file or other nesting fails. */
int  index_dir_remove_tree(const char *path);
/* Move indexes/<old> to indexes/<new>: caches invalidated, an existing
   target tree removed first, a missing source (lazily created) skipped.
   0 or -1 with errno. */
int  index_dir_move(const char *db_root, const char *object,
                    const char *old_dir, const char *new_dir, int splits);
/* Purge-on-revive: before `name` becomes a live field, drop index.conf lines
   naming it (ignoring ASCII case) and remove their directories and
   indexes/<name>. -1 aborts the caller; 1 = published, sync unconfirmed. */
int  index_purge_name(const char *db_root, const char *object, const char *name);
#ifdef TEST_BUILD
/* SCHEMA_TEST_FAIL_PUBLISH=<which>:<errno>:<skip>:<n> (which: 1 fields,
   2 index, 3 sync; 3 makes index publishes report rc 1). */
void schema_test_set_publish_fail(int which, int err, int skip, int n);
int  schema_test_publish_hook(int which);
#endif
int index_spec_check(const TypedSchema *ts, const ParsedIndexSpec *ps,
                     const char *raw, char *err, size_t cap);
/* Same contract for a raw wire spec of an existing object: parses, applies the
   auto-bitmap rule, and skips the check when the canonical line is already in
   index.conf (so `add-index ... force` can rebuild a legacy line). */
int index_spec_check_request(const char *db_root, const char *object,
                             const char *spec, char *err, size_t cap);
/* Batch form for the JSON `fields` array: every spec is checked before any is
   built; first failure wins. */
int index_specs_check_batch(const char *db_root, const char *object,
                            const char *fields_json, char *err, size_t cap);

/* The canonical auto-bitmap rule. Today: bool and enum fields whose
   spec was bare (no explicit :type) become bitmap. Single source of
   truth so the rule can never drift between create-object and reindex. */
int idx_should_auto_bitmap(int had_explicit_type, enum FieldType field_type);

/* FT_ENUM helpers (config.c). enum_value_index returns the 0-based
   byte index of a value string in an FT_ENUM field's value list (-1
   on miss). free_enum_values releases the heap-owned value strings
   on schema invalidation / re-parse. */
int  enum_value_index(const TypedField *f, const char *val, size_t vlen);
void free_enum_values(TypedField *f);

/* Read one '\n'-terminated line from fp into a malloc'd buffer.
   Returns the line without its trailing '\n' (caller frees), or NULL:
   clean EOF sets *err = 0, a read error sets *err = errno, and a line
   whose content reaches max_len before its newline sets *err = EOVERFLOW
   (the rest of the offending line is consumed), and a line holding an
   embedded NUL byte sets *err = EBADMSG (the whole line is consumed; the
   next line is read intact — never merged). Never returns a line of
   max_len bytes or longer. Deliberately not getline(): no feature-macro
   regime questions on macOS. fields.conf readers refuse the object on
   EBADMSG with the named error "fields.conf contains a NUL byte". */
char *conf_read_line(FILE *fp, size_t max_len, int *err);
/* Named reply for a fields.conf that does not load, by cause code (the
   errno load_typed_schema leaves on NULL, or a fields_conf_check_* result):
     EBADMSG   "fields.conf contains a NUL byte; object [<obj>] is refused
               until the file is repaired"
     EOVERFLOW "fields.conf line exceeds 65535 bytes; object [<obj>] …"
     EILSEQ    "fields.conf has a field line that does not parse (unknown
               type or invalid modifier); object [<obj>] …"
     EPROTO    "fields.conf does not bind to a valid packed layout; …"
     ENOENT    "fields.conf missing for [<obj>]"
     other     "fields.conf of object [<obj>] cannot be read or parsed (see
               the error log); refusing" (read errors; ENODATA for an
               unusable schema.conf layout; ENOSPC for a full typed cache). */
void typed_schema_load_failed_reply(const char *object, int load_errno);
/* UNCACHED full check of a fields.conf file: runs the exact parse and
   packed bind load_typed_schema runs (typed_schema_parse_stream), on the
   file as it is now. 0 when it loads, else the cause code above (EBADMSG,
   EOVERFLOW — wins when the same line also holds a NUL —, EILSEQ, EPROTO,
   ENOMEM, ENOENT / the fopen or read errno). load_typed_schema answers from
   its cache, so a schema cached before the file was changed still
   "loads": the rebuild entry points check the live file, and
   rebuild_txn_begin checks the copied fields.conf.rollback (the file a
   rollback restores). Logs on failure. */
int fields_conf_check_path(const char *path);
/* fields_conf_check_path on <db_root>/<object>/fields.conf. */
int fields_conf_check_on_disk(const char *db_root, const char *object);
/* fields_conf_check_on_disk + typed_schema_load_failed_reply: 0 ok, 1 when
   it replied a refusal. */
int fields_conf_preflight_reply(const char *db_root, const char *object);
#ifdef TEST_BUILD
/* db.env REBUILD_TEST_SKIP_FIELDS_PREFLIGHT: non-zero makes
   fields_conf_preflight_reply pass, leaving only rebuild_txn_begin's check
   of the copied fields.conf.rollback (tests only). */
void rebuild_test_skip_fields_preflight(int on);
#endif
/* As conf_read_line, but byte-exact: an embedded NUL is kept as content
   (never merging two lines) and *out_len is the content length, NULs
   included. Used by the index.conf rewriters, which copy a line holding a
   NUL through unchanged (D15, like an over-long line). */
char *conf_read_line_n(FILE *fp, size_t max_len, int *err, size_t *out_len);
char *typed_decode_bounded_size(const TypedSchema *ts,const uint8_t *data,int len,
    uint8_t hdr2,size_t budget,size_t *allocated);
char *typed_decode_bounded(const TypedSchema *ts,const uint8_t *data,int len,
    uint8_t hdr2,size_t budget);
int parse_default_modifier(char *type_spec_inout,TypedField *tf);
int parse_default_modifier_checked(char *type_spec_inout,TypedField *tf);
char *generate_default_owned(const TypedField *tf,const char *root,const char *object,size_t budget);

/* True when the spec's ":default=" tail exceeds TypedField.default_val's
   255-byte capacity. parse_default_modifier would silently truncate such
   a literal (and the applied default with it), so every wire gate calls
   this and rejects the spec instead. */
int field_default_too_long(const char *field_spec);
void load_dirs(void);
int is_valid_dir(const char *dir);
int dir_name_ok(const char *dir);
void build_effective_root(char *out, size_t outlen, const char *dir);

/* Typed field system */
TypedSchema *load_typed_schema(const char *db_root, const char *object);
/* Encode without defaults. Returns ts->total_size on success, -1 on
   bad args, or -2 when a :not_null field would produce NULL (explicit
   JSON null or an unparseable uuid/ipv4/ipv6 sentinel. On -1/-2 the
   err_buf channel carries the validation message. */
int typed_encode(const TypedSchema *ts, const char *json, uint8_t *out,
                 int out_size, char *err_buf, size_t err_buf_size);

/* Canonical ":not_null" rejection text — one source so wire errors,
   bulk skip-log lines, and the error-code docs stay identical. */
void fmt_not_null_err(const TypedField *f, char *err_buf, size_t err_buf_size);
int typed_encode_defaults(const TypedSchema *ts, const char *json, uint8_t *out,
                          int out_size, const char *db_root, const char *object,
                          char *err_buf, size_t err_buf_size);
/* Return minimum byte count to encode buf[0..full_len) at field boundaries.
   Fields trimmed to 0 decode as zero/empty — safe for all field types. */
size_t typed_encode_trim_len(const TypedSchema *ts, const uint8_t *buf,
                              size_t full_len);

/* SlotcaskTrimFn-compatible wrapper; ctx = const TypedSchema *. */
size_t schema_trim_fn(const void *val, size_t vlen, void *ctx);

char *typed_decode(const TypedSchema *ts, const uint8_t *data, int data_len,
                   uint8_t hdr2);
/* Checked FILE variant. Builds the complete JSON string before
   emitting bytes, so validation/render/allocation failures leave out untouched.
   Adds one owned whole-response buffer on the GET path; no schema-max arena.
   Returns 0 after fwrite accepts all bytes, -1 with errno on failure. FILE I/O
   errors may have emitted a prefix: callers must not append a replacement JSON
   error when ferror(out) is set. Does not flush, close or own the FILE. */
int   typed_decode_stream(const TypedSchema *ts, const uint8_t *data,
                          int data_len, FILE *out, uint8_t hdr2);
/* data_len is the number of valid bytes in data (may be < ts->total_size for
   trim-encoded records). Fields beyond data_len return NULL (== empty/default). */
char *typed_get_field_str(const TypedSchema *ts, const uint8_t *data,
                           int data_len, int field_idx, uint8_t hdr2);
void encode_field(const TypedField *f, const char *val, uint8_t *out);
/* Checked conversion boundary: returns 0 on success, -1 on
   validation failure with a field-specific message in err (if non-NULL).
   `out` is only written on success. Outer ASCII whitespace is stripped
   for the scalar numeric types only; varchar/enum are byte-exact. */
int encode_field_checked(const TypedField *f, const char *val, size_t vlen,
                         uint8_t *out, char *err, size_t errsz);
/* 1 iff f is a uuid field and v is a valid uuid literal (including the
   brace-wrapped form). Used to exempt such values from the "starts with
   '{' ⇒ computed-update object" gate. */
int value_is_braced_uuid(const TypedField *f, const char *v, size_t n);
/* Truth value of an already-validated bool literal (grammar: sg_bool);
   0 for anything the grammar rejects. */
uint8_t scalar_bool_value(const char *s);
/* Exact decimal text -> scaled int64 for the field's declared scale,
   ties away from zero, with identical rounding for writes and criteria.
   0 = ok, -1 = invalid,
   -2 = out of range. */
int conv_numeric_text(const TypedField *f, const char *val, size_t vlen,
                      int64_t *out, char *err, size_t errsz);
const char *typed_type_name(enum FieldType t);
void encode_field_len(const TypedField *f, const char *val, size_t vlen, uint8_t *out);
/* Index-key encoder: parses a textual value and emits memcmp-sortable bytes.
   Signed types get a top-bit flip (MIN→0x00..., 0→0x80..., MAX→0xFF...).
   Doubles get IEEE-754 total-order flip (positive: flip sign bit; negative:
   flip all bits). Varchar/byte/bool/composite are raw bytes, no flip.
   Output length returned via *out_len — callers must reserve at least
   f->size bytes (varchar: up to vlen bytes, no 2-byte length prefix). */
/* Internal typed-text lookup encoder. FT_LONG/TIMESTAMP/INT/SHORT/BYTE/
   DOUBLE/FLOAT require a complete C string: val[vlen] is a readable NUL.
   Numeric uses its existing exact length-aware converter; other type
   grammars retain their prior span semantics.
   Varchar remains an explicit binary span; embedded NUL bytes are valid.
   Scalar conversion is allocation-free; callers never receive a zero key
   merely because an allocation failed. Raw/mmap scalar spans need a
   separate checked adapter, not this text-only interface. */
void encode_field_text_for_index(const TypedField *f, const char *val, size_t vlen,
                            uint8_t *out, size_t *out_len);

/* Typed-binary → index-key encoder. Reads field bytes from a typed record
   (at the field's fixed offset) and emits the same memcmp-sortable bytes
   that encode_field_text_for_index would produce for the equivalent text input.
   Used by index scan paths that already hold typed binary records and want
   to skip the typed→ASCII→index-bytes roundtrip. */
void typed_field_to_index_key(const TypedSchema *ts, const uint8_t *data,
                              size_t data_len, int field_idx,
                              uint8_t *out, size_t *out_len);

/* Build an index key from a typed record for a (possibly composite) spec.
   Single-field: binary-encoded bytes (typed_field_to_index_key).
    Composite ("a+b+c"): typed binary concatenated values
    (typed_field_to_index_key per sub-field).
   Returns 1 on success with malloc'd *out_val and *out_len set; caller frees.
   Returns 0 if any sub-field is missing/empty or spec is unknown.
   build_index_payload_from_record_into (the fixed-buffer form) returns
   -1 when the payload needs more than out_cap — capacity, not absence:
   callers must fall back to the allocating wrapper, never skip the key. */
int build_index_payload_from_record_into(const TypedSchema *ts, const uint8_t *record,
                                          size_t record_len, uint8_t hdr2, const char *spec,
                                          uint8_t *out, size_t out_cap,
                                          size_t *out_len);
int build_index_payload_from_record(const TypedSchema *ts, const uint8_t *record,
                                     size_t record_len, uint8_t hdr2, const char *spec,
                                     uint8_t **out_val, size_t *out_len);
int build_index_key_from_record(const TypedSchema *ts, const uint8_t *record,
                                size_t record_len, uint8_t hdr2, const char *spec,
                                uint8_t **out_val, size_t *out_len);

/* Build an index key from a JSON object for a (possibly composite) spec.
   Extracts the necessary fields from json, then encodes:
     single-field → encode_field_text_for_index (binary),
      composite    → typed binary concatenation.
   Returns 1 on success with malloc'd *out_val and *out_len set; caller
   frees. ts may be NULL (untyped object) — in that case every field is
   treated as raw varchar text. Returns 0 only for a genuinely missing or
   empty value. Returns -1 on decode/allocation failure with errno set; a
   pre-commit caller must abort rather than treating that as field absence. */
int build_index_key_from_json(const TypedSchema *ts, const char *json,
                              const char *spec,
                              uint8_t **out_val, size_t *out_len);
int typed_field_index(const TypedSchema *ts, const char *name);
void parse_field_type(const char *spec, TypedField *f);

/* === Auto-key helpers (config.c) ===
 *
 * UUID + sequence generators that back the per-object auto_key feature
 * (Schema.auto_key). Single-record helpers are fine for cmd_insert;
 * the _batch variants amortise the fill_random() call or seq flock cost
 * for cmd_bulk_insert.
 *
 * `raw` / `string` distinction: raw = the 16-byte on-disk form,
 * string = the 36-char canonical dashed render. parse + format pair
 * convert between them; parse is strict (returns -1 on malformed).
 *
 * For seq: the existing `seq_next_val` was static in config.c; promoted
 * to public so storage.c can call it from the insert path. The batch
 * variant fetches N values under a single flock and returns the
 * starting value (range is [start, start+n-1]).
 *
 * parse_seq_key / format_seq_key: strict int64 decimal parser + writer
 * for the rendered seq-key wire form. Rejects leading zeros (except
 * literal "0"), scientific notation, hex prefixes, whitespace. */
int fill_random(void *buf, size_t n);
int gen_uuid4_raw(uint8_t out[16]);
int  gen_uuid4_batch(uint8_t *out, size_t n);
int  parse_uuid_string(const char *in, uint8_t out[16]);
void format_uuid_string(const uint8_t in[16], char out[37]);
int  parse_seq_key(const char *in, int64_t *out);
void format_seq_key(int64_t v, char out[24]);
/* Render a stored key as its wire-form string per the object's auto_key
   mode. AK_NONE → verbatim copy (caller's responsibility that buffer is
   sized to klen+1). AK_UUID → 36-char dashed string (key must be exactly
   16 bytes; outcap >= 37). AK_SEQ → decimal string from int64 BE (key
   must be exactly 8 bytes; outcap >= 24). Returns bytes written
   (excluding NUL) or -1 on bad input / buffer too small. */
int format_wire_key(const Schema *sc, const char *key, size_t klen,
                    char *out, size_t outcap);
long long seq_next_val(const char *db_root, const char *object,
                       const char *seq_name);
long long seq_next_val_batch(const char *db_root, const char *object,
                             const char *seq_name, int n);
/* Durable reset of one sequence to 0. Takes the same per-sequence flock the
   allocation paths hold, so reset cannot race a concurrent allocation.
   Returns 0 or -1. */
int seq_state_reset(const char *db_root, const char *object,
                    const char *seq_name);

/* storage.c */
void compute_hash_raw(const char *key, size_t key_len, uint8_t hash_out[16]);

/* Single source of truth for hash → shard_id. slotcask's shard_for_hash
   delegates to this; cross-shard callers (bulk-insert / multi-get /
   multi-exists dispatchers) call this directly. static inline so every
   TU (including shard-db-test/bench which don't link storage.c) sees
   the definition without an extra link target. */
static inline int compute_record_shard(const uint8_t hash[16], int splits) {
    uint16_t v = (uint16_t)hash[0] | ((uint16_t)hash[1] << 8);
    return (int)(v % (uint16_t)splits);
}
void build_idx_path(char *buf, size_t buflen,
                    const char *db_root, const char *object,
                    const char *field, int idx_shard_id);
/* A lightweight cache reference: cache-slot index + generation counter.
   Validated with a single atomic load — no table lock needed on warm hits.
   slot == -1 means "not yet populated" (safe initial value after calloc/memset). */
typedef struct SlotRef {
    int      slot;
    uint64_t gen;
} SlotRef;

void update_count(const char *db_root, const char *object, int delta);
void update_deleted_count(const char *db_root, const char *object, int delta);
/* Saturate at INT_MAX (never wrap). For heuristics / size hints only:
   print, answer or compare large counts with the _ll forms. */
int get_deleted_count(const char *db_root, const char *object);
int get_live_count(const char *db_root, const char *object);
/* Full-width counterparts — the true 64-bit live / deleted record counts
   with no truncation. Use these (not the int forms) anywhere the count
   may exceed INT_MAX or is printed, e.g. count / orphaned / vacuum-check /
   auto-reshard's 1B+ bands. */
long long get_live_count_ll(const char *db_root, const char *object);
int get_live_count_ll_checked(const char *db_root, const char *object,
                              long long *out);
long long get_deleted_count_ll(const char *db_root, const char *object);
/* Vacuum recommendation (vacuum-check and the auto-vacuum sweep): both
   thresholds must clear — deleted >= min_deleted (absolute floor) and
   deleted * 100 >= (live + deleted) * pct. Computed in 128-bit so objects
   past 21M tombstones / 214M records are still recommended (VC-1) and no
   64-bit product can overflow at any count. */
static inline int vacuum_recommended(long long live, long long deleted,
                                     int min_deleted, int pct) {
    __int128 total = (__int128)live + deleted;
    return deleted >= (long long)min_deleted && total > 0 &&
           (__int128)deleted * 100 >= total * (__int128)pct;
}
/* Schema-aware sibling of get_live_count_ll() — skips the internal
   load_schema() call for callers that already have a Schema in hand. */
long long get_live_count_ll_for_schema(const char *db_root, const char *object,
                                        const Schema *sc);
void counts_flush_all(void);

/* Drop the cached counters for an object — used after drop-object /
   create-object / truncate so a fresh object reads its starting count
   from disk (typically 0) instead of the stale cache. */
void counts_invalidate(const char *db_root, const char *object);
/* Single-key CRUD takes the key as raw bytes + length so binary keys
   with embedded NULs (auto_key=uuid 16-byte or auto_key=seq 8-byte int64
   BE) work end-to-end. String-key callers pass strlen(key) for klen. */
int cmd_get(const char *db_root, const char *object,
            const char *key, size_t klen);
int cmd_get_fields(const char *db_root, const char *object,
                    const char *key, size_t klen, const char *fields_csv);
int cmd_insert(const char *db_root, const char *object,
               const char *key, size_t klen,
               const char *value,
               const char *if_json, int if_not_exists, int return_record);
/* dry_mode: 0 = real insert, 1 = dry run, 2 = dry run with the key omitted on
   an auto-key object (key NULL; nothing generated, reply key:null). */
int cmd_insert_ex(const char *db_root, const char *object,
                  const char *key, size_t klen,
                  const char *value,
                  const char *if_json, int if_not_exists, int return_record,
                  int dry_mode);
int cmd_update(const char *db_root, const char *object,
               const char *key, size_t klen,
               const char *partial_json,
               const char *if_json, int dry_run, int return_record);
int cmd_delete(const char *db_root, const char *object,
               const char *key, size_t klen,
               const char *if_json, int dry_run, int return_record);
int cmd_get_multi(const char *db_root, const char *object, const char *keys_json,
                  const char *format, const char *delimiter);
int cmd_exists_multi(const char *db_root, const char *object, const char *keys_json,
                     const char *format, const char *delimiter);

/* CSV helpers exposed so storage.c (cmd_get_multi, cmd_exists_multi) can use them. */
void csv_emit_cell(const char *val, char delim);
char parse_csv_delim(const char *s);
int cmd_not_exists(const char *db_root, const char *object, const char *keys_json);

/* index.c */
/* Value is raw index-key bytes (see encode_field_text_for_index /
   typed_field_to_index_key). Composite indexes pass the typed binary
   concatenated sub-field index keys; single-field indexes pass encoded
   bytes + their true length. vlen may be 0 (empty key sorts before all others). */
int write_index_entry(const char *db_root, const char *object, const char *field,
                      int splits,
                      const uint8_t *val, size_t vlen, const uint8_t hash16[16]);
int delete_index_entry(const char *db_root, const char *object, const char *field,
                       int splits,
                       const uint8_t *val, size_t vlen, const uint8_t hash16[16]);
/* `types` is optional — when non-NULL, fields whose type isn't IT_BTREE
   are skipped (their index updates land via update_idx_fn in a separate
   parallel pass). When NULL, every field gets a btree write — matches
   legacy callers + the reindex builder path. */
int index_parallel(const char *db_root, const char *object, int splits,
                   const char *value, const uint8_t hash16[16],
                   char fields[][256], int nfields,
                   const enum IndexType *types);
int cmd_add_index(const char *db_root, const char *object, const char *field, int force);
int cmd_add_indexes(const char *db_root, const char *object, const char *fields_json, int force);

/* ========== Per-shard btree index wrappers ==========
   Each indexed field lives at $DB_ROOT/<obj>/indexes/<field>/<NNN>.idx,
   sharded into index_splits_for(splits) files (non-linear curve, see
   types.h above for the table). Writes route by hash16 to a single
   shard; reads fan out across all shards.

   For point-search and range scans, results from different shards arrive
   in arbitrary interleaving (per-shard order is preserved within a shard
   but not globally). Use btree_idx_walk_ordered for cursor pagination
   where global ordering matters. */
#include "btree.h"  /* bt_result_cb, BT_HASH_SIZE */

int btree_idx_insert(const char *db_root, const char *object,
                     const char *field, int splits,
                     const char *value, size_t vlen,
                     const uint8_t hash[BT_HASH_SIZE]);

int btree_idx_delete(const char *db_root, const char *object,
                     const char *field, int splits,
                     const char *value, size_t vlen,
                     const uint8_t hash[BT_HASH_SIZE]);

int btree_idx_search(const char *db_root, const char *object,
                      const char *field, int splits,
                      const char *value, size_t vlen,
                      bt_result_cb cb, void *ctx);

int btree_idx_range(const char *db_root, const char *object,
                     const char *field, int splits,
                     const char *min_val, size_t min_len,
                     const char *max_val, size_t max_len,
                     bt_result_cb cb, void *ctx);

int btree_idx_range_ex(const char *db_root, const char *object,
                        const char *field, int splits,
                        const char *min_val, size_t min_len, int min_exclusive,
                        const char *max_val, size_t max_len, int max_exclusive,
                        bt_result_cb cb, void *ctx);

/* Globally-ordered range walk across all shards. desc=1 reverses direction.
   The implementation is a k-way streaming merge. Callbacks may release all
   iterator locks through the handle before a blocking nested fetch; the walk
   reopens and resumes after the last delivered (value,hash) pair. */
int btree_idx_walk_ordered(const char *db_root, const char *object,
                            const char *field, int splits,
                            const char *min_val, size_t min_len, int min_exclusive,
                            const char *max_val, size_t max_len, int max_exclusive,
                            int desc, bt_ordered_result_cb cb, void *ctx);

/* Flush any thread-local accumulator populated by callbacks during the
   current btree per-shard walk. Defined in query.c (where idx_count_cb
   lives); shard_walk_worker (index.c) calls it after each per-shard
   btree_search/btree_range/btree_range_ex returns so the orchestrator's
   post-parallel_for read of the shared count sees every worker's
   contribution. Currently only idx_count_cb uses TLS; if more callbacks
   adopt the pattern, fan out from this single hook. */
void idx_count_cb_flush_thread(void);

/* Drop every shard file for an index and the parent directory. */
void btree_idx_unlink_all(const char *db_root, const char *object,
                          const char *field, int splits);

/* Returns 1 if any shard file exists with non-zero size. */
int  btree_idx_exists(const char *db_root, const char *object,
                      const char *field, int splits);

/* Rebuild every index for matching objects. NULL filters match all. The
   no-filter form walks every (dir, object) in schema.conf; tenant form walks
   every object under <dir>; object form rebuilds one. Writes a single
   summary JSON to OUT; per-object progress goes to the info log.
   When composites_only is non-zero, only fields containing '+' (composite
   indexes) are rebuilt. */
int cmd_reindex(const char *db_root, const char *dir_filter, const char *obj_filter, int composites_only);

/* Rebuild every index for one object from the data shards. Used by
   cmd_reindex's per-object pass and by rebuild_object after a
   vacuum --splits / --compact (the per-shard idx layout depends on
   `splits`, so a splits change requires a fresh idx build).
   Returns the number of indexes rebuilt; 0 if no index.conf.
   When composites_only is non-zero, only fields containing '+' (composite
   indexes) are rebuilt. */
int reindex_object(const char *eff_root, const char *object, int composites_only);
/* Every reindex_object_checked* form reads index.conf through
   index_conf_read_line: a line longer than INDEX_CONF_LINE_MAX is skipped
   (LOG_ERROR, never split) and counted in *out_skipped_specs (may be NULL).
   A stale spec — one naming a field fields.conf does not declare — is
   skipped the same way (LOG_WARN, counted) in every form, strict included,
   so the rollback reindex of an aborted rebuild and startup recovery always
   complete; `#` lines are ignored like the runtime loader does.
   reindex_object (above) is the lenient count-or-zero wrapper; it has no
   caller that reports success to a client. */
int reindex_object_checked(const char *eff_root, const char *object,
                           int composites_only, int *out_count,
                           int *out_skipped_specs);
/* Lenient form: same as reindex_object_checked, but on failure also
   reports the errno behind the failure via out_errno, and sets
   *out_unconfirmed = 1 when the build succeeded but its durability is
   unconfirmed (any of out_errno / out_unconfirmed / out_skipped_specs may
   be NULL). Used only by rebuild_txn_abort's rollback reindex (D20), which
   logs a WARN on an unconfirmed build. */
int reindex_object_checked_ex(const char *eff_root, const char *object,
                              int composites_only, int *out_count,
                              int *out_errno, int *out_unconfirmed,
                              int *out_skipped_specs);
/* Strict form: succeeds only when the build reports INDEX_BUILD_OK AND
   every requested shard was durably published
   (all_requested_shards_published). An unconfirmed build is a failure
   here, never a pass. Users: cmd_reindex (every object, I-2), the reshard
   commit in rebuild_object_v2, and cmd_truncate (T4). */
int reindex_one_object_locked(const char *eff_root, const char *dir,
                              const char *obj, int composites_only,
                              int *out_n, int *out_skipped);
int reindex_object_durable_checked_ex(const char *eff_root, const char *object,
                                      int composites_only, int *out_count,
                                      int *out_errno, int *out_skipped_specs);
/* Rebuild preflight: scan index.conf for a spec naming a field `ts` does not
   declare. 0 = clean (also: no index.conf, ts NULL); 1 = stale spec found
   (first offending field / whole line copied to bad_field / bad_spec, either
   may be NULL); -1 = index.conf unreadable (errno set). Over-long, empty and
   `#` lines are ignored (every reader skips them). */
int index_conf_check_fields(const char *eff_root, const char *object,
                            const TypedSchema *ts,
                            char *bad_field, size_t bad_field_cap,
                            char *bad_spec, size_t bad_spec_cap);
/* index_conf_check_fields + the client reply: returns 0 when clean; else
   emits {"error":"index.conf names unknown field <f> (index spec <s>);
   remove that spec with remove-index first"} (or "cannot read index.conf:
   <strerror>") and returns 1. Called by every rebuild_txn_begin caller
   (rebuild_object_v2, cmd_truncate) before the transaction begins. */
int index_conf_preflight_reply(const char *eff_root, const char *object,
                               const TypedSchema *ts);
/* Rebuild ONLY the selected shards' bitmaps for every bitmap field
   (bmfix startup repair + cmd_reindex's healing path). only_shards is
   NULL (all shards) or splits bytes with nonzero = rebuild that shard.
   Caller holds objlock_wrlock. 0 on success (or no bitmap fields);
   -1 with *out_errno on failure, durability-unconfirmed included. */
int bitmap_rebuild_shards_durable(const char *eff_root, const char *object,
                                  const uint8_t *only_shards, int *out_errno);
int cmd_remove_index(const char *db_root, const char *object, const char *field);
int cmd_remove_indexes(const char *db_root, const char *object, const char *fields_json);

/* Field schema context — typed binary via fields.conf */
typedef struct {
    char fields[MAX_FIELDS][256];
    int nfields;
    TypedSchema *ts;  /* non-NULL = typed binary mode */
    /* Auto-key rendering info — captured once at init_field_schema so
       every per-record print site can format the wire-form key without
       reloading the object schema. AK_NONE → keys emitted verbatim. */
    enum AutoKeyKind auto_key;
    Schema auto_key_schema_snapshot;  /* full Schema snapshot for format_wire_key */
} FieldSchema;
void init_field_schema(FieldSchema *fs, const char *db_root, const char *object);
char *decode_field(const char *raw, size_t raw_len, const char *field, FieldSchema *fs,
                   uint8_t hdr2);
char *json_escape_field(char *v);
char *json_projected_field(const char *raw, size_t raw_len, const char *field,
                           FieldSchema *fs, uint8_t hdr2);
/* Unprojected rows-format cell for typed field idx: JSON-quoted value, or
   the bare literal null for a NULL field on a nullmap record (§2.3). */
char *json_typed_row_cell(const TypedSchema *ts, const uint8_t *raw,
                          int raw_len, int idx, uint8_t hdr2);
char *json_escape_const(const char *v);
/* Echo caller-supplied text inside a hand-built {"error":"..."} line with JSON
   escaping (quotes, backslashes, control characters). FMT must contain exactly
   one %s. */
#define OUT_ERR_ESC(FMT, SRC) do { char *_esc = json_escape_const(SRC); \
    OUT(FMT, _esc ? _esc : "?"); free(_esc); } while (0)

/* Typed-binary fast path: compile criteria against a TypedSchema once, then
   call match_typed() per record during scan. Composite/unknown fields fall
   back to decode_field + match_criterion internally. */
CompiledCriterion *compile_criteria(const SearchCriterion *in, int n, const TypedSchema *ts);
void free_compiled_criteria(CompiledCriterion *arr, int n);
int  match_typed(const uint8_t *rec, size_t data_len, const CompiledCriterion *cc, FieldSchema *fs,
                uint8_t hdr2);
int  match_criterion(const char *val_str, const SearchCriterion *c);

/* query.c */
typedef int (*scan_callback)(const SlotHeader *hdr, const uint8_t *block, void *ctx); /* return 0=continue, 1=stop */
/* v2 scan bridge — adapts slotcask_walk_live to the SlotHeader-shaped
   scan_callback so existing callbacks work unchanged. */
struct SlotcaskDb;
void scan_shards_v2(struct SlotcaskDb *db, scan_callback cb, void *ctx);
/* Scan dispatch: routes through the slotcask registry. Returns -1 only
   when dispatch fails (open-time error); no caller currently inspects the
   return value. */
int  scan_dispatch(const char *db_root, const char *object,
                   const Schema *sc, const char *data_dir,
                   scan_callback cb, void *ctx);

/* Indexed record fetch: holds a copy of the record in inline_buf (fits) or
   a malloc'd fallback (too large for inline_buf). key + val point into a
   contiguous buffer with layout `[key bytes][val bytes]`. Caller must call
   release_record_ref to free the fallback allocation, if any. */
typedef struct {
    uint8_t       *v2_buf;    /* points at inline_buf (common case) or a
                                  malloc'd fallback (record too large for
                                  inline_buf) */
    uint8_t        inline_buf[2048]; /* fast path — avoids malloc/free for
                                         records that fit; same size convention
                                         as the stk[2048] pattern in query.c's
                                         KeySet-fallback record collection */
    const uint8_t *key;
    size_t         klen;
    const uint8_t *val;
    size_t         vlen;
    uint8_t        hdr2;    /* segment header byte 19 (generation flag) */
} RecordRef;

int  read_record_ref(const char *db_root, const char *object,
                     const Schema *sch, const uint8_t hash[16],
                     RecordRef *out);
void release_record_ref(RecordRef *r);
int cmd_size(const char *db_root, const char *object);
int cmd_orphaned(const char *db_root, const char *object);
void cmd_explain(const char *db_root, const char *object, const char *criteria_json,
                 const char *order_by, int fetching);
int cmd_count(const char *db_root, const char *object, const char *criteria_json);
int cmd_count_ex(const char *db_root, const char *object,
                 const char *criteria_json, const ExcludedKeys *excluded);
int cmd_count_tree(const char *db_root, const char *object, CriteriaNode *tree);

/* Object-scope write guard: pass only when (require_match) at least one
   / (require_match==0) zero OTHER live records match guard_json. The
   caller's own record (key, normalized stored bytes; NULL for fresh auto-key
   inserts) is excluded by comparing actual key bytes. Returns 0 with *out_pass and
   *out_matched (0/1 witness); -1 when the scan failed or was unproven (do not
   write); -2 for invalid guard criteria; -3 for scan timeout. Caller
   holds objlock_rdlock and the all-shard writer reservation (Task 4). */
int cas_guard_request(const char *db_root, const char *object,
                      const char *guard_json,
                      const char *key, size_t klen,
                      int require_match,
                      int *out_pass, size_t *out_matched);
int cmd_exists(const char *db_root, const char *object,
               const char *key, size_t klen);
int cmd_keys(const char *db_root, const char *object, int offset, int limit, const char *format, const char *delimiter);
int cmd_fetch(const char *db_root, const char *object, int offset, int limit, const char *proj_str, const char *cursor, const char *format, const char *delimiter, int want_total);
int cmd_find(const char *db_root, const char *object, const char *criteria_json, int offset, int limit, const char *proj_str, const char *excluded_csv, const char *format, const char *delimiter, const char *join_json, const char *order_by, const char *order_dir, const char *cursor_json, int want_total);
typedef struct JoinSpec JoinSpec;  /* defined in query_internal.h */
int cmd_find_tree(const char *db_root, const char *object, CriteriaNode *tree,
                  int offset, int limit, const char *proj_str,
                  const char *format, const char *delimiter,
                  const char *order_by, const char *order_dir, int want_total,
                  const char *cursor_json, JoinSpec *joins, int njoins);
void cmd_explain_tree(const char *db_root, const char *object, CriteriaNode *tree,
                      const char *order_by, int fetching);
/* if_not_exists=1 makes bulk-insert idempotent — keys that already exist
   are skipped instead of overwritten, and the response carries a "skipped"
   counter alongside "inserted". */
int cmd_bulk_insert_ex(const char *db_root, const char *object, const char *input,
                       int if_not_exists, int dry);
int cmd_bulk_insert_string_ex(const char *db_root, const char *object, char *json_str,
                              int if_not_exists, int dry);
int cmd_bulk_insert_span_ex(const char *db_root, const char *object, const char *json,
                            size_t len, int if_not_exists, int dry);
int cmd_bulk_insert_delimited_ex(const char *db_root, const char *object,
                                 const char *filepath, char delimiter,
                                 int if_not_exists, int dry);
int cmd_bulk_insert_delimited_string_ex(const char *db_root, const char *object,
                                        const char *data, size_t size,
                                        char delimiter, int if_not_exists, int dry);
int cmd_bulk_insert(const char *db_root, const char *object, const char *input,
                    int if_not_exists);
int cmd_bulk_insert_string(const char *db_root, const char *object, char *json_str,
                           int if_not_exists);
int cmd_bulk_delete(const char *db_root, const char *object, const char *input);
int cmd_bulk_delete_string(const char *db_root, const char *object, char *keys_str);
int cmd_bulk_delete_ex(const char *db_root, const char *object, const char *input, int dry);
int cmd_bulk_delete_string_ex(const char *db_root, const char *object, char *keys_str, int dry);
/* if_json (optional) is a JSON object {field:value,...} re-verified under
   the wrlock per record in phase 2 — same optimistic-concurrency semantics
   as single-op `if`. Records that match the criteria but fail the if are
   counted as skipped. NULL/"" means no CAS check. */
int cmd_bulk_update(const char *db_root, const char *object,
                    const char *criteria_json, const char *value_json,
                    const char *if_json, int limit, int dry_run);
/* Per-key partial update from a JSON array. Shape: [{"id":"k","data":{...}}, ...].
   Semantics: update-only, key must exist; only fields present in `data` are
   overwritten, fields absent from `data` keep their existing value.
   `input` is a file path; `cmd_bulk_update_json_string` accepts an in-memory
   JSON string (used by the server.c dispatcher when records arrive inline). */
int cmd_bulk_update_json(const char *db_root, const char *object,
                          const char *input);
int cmd_bulk_update_json_string(const char *db_root, const char *object,
                                 char *json_str);
int cmd_bulk_update_json_ex(const char *db_root, const char *object, const char *input,
                            const char *if_json, const char *if_by_key, int dry);
int cmd_bulk_update_json_string_ex(const char *db_root, const char *object, char *json_str,
                                    const char *if_json, const char *if_by_key, int dry);
int cmd_bulk_update_json_span_ex(const char *db_root, const char *object, const char *json,
                                 size_t len, const char *if_json, const char *if_by_key, int dry);
int cmd_bulk_update_delimited_ex(const char *db_root, const char *object,
                                  const char *filepath, char delimiter, int dry);
int cmd_bulk_update_delimited_string_ex(const char *db_root, const char *object,
                                          const char *data, size_t size,
                                          char delimiter, int dry);
int cmd_bulk_delete_criteria(const char *db_root, const char *object,
                             const char *criteria_json, const char *if_json,
                             int limit, int dry_run);
int cmd_vacuum(const char *db_root, const char *object,
               int compact, int new_splits);
int reshard_target_for_count(long long live);
/* new_streams_arg: 0 = keep current streams; >0 = rebuild with that count
   (only meaningful for v2 storage). Used by vacuum's streams-mismatch path. */
int rebuild_object(const char *db_root, const char *object,
                   int new_splits, int drop_tombstoned,
                   char (*added_lines)[MAX_FIELD_DEF], int n_added,
                   int new_streams_arg);
int cmd_shard_stats(const char *db_root, const char *object, int as_table);
int cmd_truncate(const char *db_root, const char *object);
int cmd_backup(const char *db_root, const char *object);
/* Symmetric to backup: copies data/ + indexes/ + metadata/ from
   <obj>/backup/<from>/ over the live tree. force=1 overwrites
   non-empty live subtrees. Holds objlock_wrlock. The manifest's auto_key
   (object.json) is validated and must match a live line's auto_key. */
int cmd_restore(const char *db_root, const char *object,
                const char *from, int force);
int cmd_sequence(const char *db_root, const char *object, const char *seq_name, const char *action, const char *batch_s, const char *value_s);
int seq_state_set(const char *db_root, const char *object, const char *seq_name, long long value);
long long seq_apply(const char *db_root, const char *object, const char *seq_name, int n, long long *start_out);
int seq_current(const char *db_root, const char *object, const char *seq_name, long long *out);
/* Write reserved-but-unused sequence values back (NULL = all, at shutdown). */
void seq_release(const char *path_prefix);
#ifdef TEST_BUILD
long seq_test_write_count(void);   /* durable counter writes since start */
#endif
/* Aggregate spec for NQL direct path — no JSON intermediate */
typedef struct {
    char fn[16];     /* "count" "sum" "avg" "min" "max" */
    char field[256]; /* empty for count()               */
} NqlAggSpec;
int cmd_aggregate(const char *db_root, const char *object,
                  const char *criteria_json, const char *group_by_json,
                  const char *aggregates_json, const char *having_json,
                  const char *order_by, int order_desc, int limit,
                  const char *format, const char *delimiter, int want_total);
int cmd_aggregate_tree(const char *db_root, const char *object,
                       CriteriaNode *criteria_tree,
                       const NqlAggSpec *aggs, int naggs,
                       const char *group_by_csv,
                       CriteriaNode *having_tree,
                       const char *order_by, int order_desc, int limit,
                       const char *format, const char *delimiter, int want_total);
int cmd_put_file(const char *db_root, const char *object, const char *src);
int cmd_get_file_path(const char *db_root, const char *object, const char *filename);
int cmd_put_file_b64(const char *db_root, const char *object,
                     const char *filename, const char *b64_data, size_t b64_len,
                     int if_not_exists);
int cmd_get_file_b64(const char *db_root, const char *object, const char *filename);
int cmd_delete_file(const char *db_root, const char *object, const char *filename);
/* One-shot migration: lift any pre-2026.05.2 XX/XX hash-bucketed files
   into the flat <obj>/files/<filename> layout. Walks every (dir, object)
   in schema.conf. Idempotent — second run is a no-op. Emits one-line
   JSON summary. */
/* List files under $DB_ROOT/<dir>/<object>/files/XX/XX/, optional pattern
   match (prefix|suffix|contains|glob — fnmatch(3) for glob), alphabetical
   pagination. NULL/empty pattern matches all. NULL/empty match defaults to
   prefix. limit ≤ 0 → g_global_limit. Returns
   {"files":[...],"total":N,"offset":N,"limit":N}. */
int cmd_list_files(const char *db_root, const char *object,
                   const char *pattern, const char *match,
                   int offset, int limit);
/* `auto_key_spec`: NULL/"" → no auto-key (today's behaviour); "uuid" →
   server-generated 16-byte UUIDv4 keys; "seq(<name>)" → 8-byte int64 BE
   from the named sequence (pre-initialised here if absent).
   Validated + persisted in schema.conf when set. */
int cmd_create_object(const char *db_root, const char *dir, const char *object,
                      const char *fields_json, const char *indexes_json,
                      int splits, int max_key, int if_not_exists,
                      const char *auto_key_spec);
/* Non-emitting auto_key spec checker shared by create-object and restore
   (backup manifest). Returns 0 none (NULL/""), 1 uuid, 2 seq(<name>) with
   the name in out_seq_name (seq_cap bytes), or -1 with the plain reason in
   `why` (why_cap >= 1; 256 bytes fit every message). */
int auto_key_spec_check(const char *spec, char *out_seq_name, size_t seq_cap,
                        char *why, size_t why_cap);
/* Drops an object entirely: data, metadata, indexes, fields.conf, indexes/,
   counts, and the schema.conf line. Invalidates caches. if_exists=1 makes
   the call idempotent (no-op if the object is already gone). */
int cmd_drop_object(const char *db_root, const char *dir, const char *object,
                    int if_exists);
/* Startup replay of the drop-object journal (the .drop files under $DB_ROOT/.trash) plus
   the sweep of schema.conf.tmp.* and orphaned .trash entries. Runs under the
   single-instance lock, before any recovery touches an object. 0, or -1 when
   the journal cannot be finished (start is refused). */
int drop_recover_all(const char *db_root);

/* Object discovery — used by shard-cli to populate menus. Both are read-level
   operations: list-objects needs tenant scope (or broader); describe-object
   needs object scope (or broader). */
int cmd_list_objects(const char *db_root, const char *dir);
int cmd_describe_object(const char *db_root, const char *dir, const char *object);

/* Tenant directory lifecycle (writes dirs.conf, mutates g_dirs). Server-admin
   operations — exposed as add-dir / remove-dir JSON modes. */
/* dirs_add: 0 added, 1 already registered, -2 invalid/reserved name,
   -3 tenant dir not creatable/not a directory/unreadable, -4 the dir already
   holds objects with no schema.conf entry (startup would refuse), -1 slot
   exhaustion or dirs.conf append failure. `why` (may be NULL) receives the
   reason / offending names. */
int dirs_add(const char *db_root, const char *dir, char *why, size_t whysz);

/* One schema.conf entry as startup reads it (embedded.c). dirs_add uses the
   same reader/lookup so add-dir refuses exactly what startup would refuse. */
typedef struct {
    char dir[PATH_MAX];
    char object[PATH_MAX];
    int streams;
    int layout_packed;   /* the line carries exactly layout=packed */
} StartupSchemaEntry;
int startup_read_schema(const char *db_root, StartupSchemaEntry **out_entries,
                        size_t *out_count);
int startup_find_schema(const StartupSchemaEntry *entries, size_t count,
                        const char *dir, const char *object);
int dirs_remove(const char *db_root, const char *dir, int check_empty);

/* Schema mutations */
int cmd_rename_field(const char *db_root, const char *object,
                     const char *old_name, const char *new_name);
int cmd_remove_fields(const char *db_root, const char *object,
                      char names[][256], int nnames);
int cmd_add_fields(const char *db_root, const char *object,
                   char (*lines)[MAX_FIELD_DEF], int nlines);
/* Edits one or more existing fields in-place — same-type only. Allowed
   edits: varchar grow/shrink (shrink refused pre-flight if any live
   value's content exceeds the new cap), int/long/short widen/narrow
   (narrow refused pre-flight on out-of-range), numeric scale change
   (overflow refused pre-flight), float→double widen. Cross-type changes
   are refused with a hint to use add-field + remove-field + bulk-update.
   v2 only — v1 objects are refused with a pointer to the historical
   2026.05.4 migration path.
   Triggers a rebuild_object_v2 walk that re-encodes affected fields, then
   rewrites fields.conf in place and rebuilds every index in index.conf
   (affected ones are stale; the wipe-and-rebuild keeps the code simple
   at the cost of touching unaffected indexes). Caller holds
   objlock_wrlock. */
int cmd_edit_fields(const char *db_root, const char *object,
                    char (*lines)[MAX_FIELD_DEF], int nlines,
                    int allow_rename, int dry_run);
void invalidate_schema_caches(const char *db_root, const char *object);
Schema load_schema_peek(const char *effective_root, const char *object);   /* no cache writes */
/* Frees every entry in the process-global schema/fields/typed/index caches
   (including typed cache enum_values). Call before the owning ShardDb is
   freed — see server.c and embedded.c shutdown sequences. */
void schema_caches_shutdown(void);

/* objlock.c — per-object rwlock + rebuild crash recovery */
void objlock_init(void);
void objlock_shutdown(void);
int objlock_rdlock(const char *db_root, const char *object);   /* 0 ok, -1 alloc failure */
int objlock_rdlock_many(const char *db_root, const char *const *objects, int n);
void objlock_rdunlock_many(const char *db_root, const char *const *objects, int n);
int objlock_try_rdlock(const char *db_root, const char *object); /* 0 ok, 1 not acquired (writer active), -1 alloc failure */
void objlock_rdunlock(const char *db_root, const char *object);
int objlock_wrlock(const char *db_root, const char *object);   /* 0 ok, -1 alloc failure */
void objlock_wrunlock(const char *db_root, const char *object);
int rebuild_recovery(const char *db_root);
int db_root_lock_acquire(const char *db_root, int *out_fd);
void db_root_lock_release(int *fd);

/* Read-only compatibility check. Caller holds the DB-root lock. */
int shard_db_version_check(const char *db_root,
                           char *out_disk_version, size_t out_sz);
/* Atomic compatibility commit, called only after recovery and validation. */
int shard_db_version_stamp(const char *db_root);
int shard_db_version_file_read(const char *db_root, char *out, size_t out_sz);
/* Read-only ambiguity check before interpreting pre-2026.10.2 schemas. */
int shard_db_version_file_write(const char *db_root, const char *version);
int shard_db_recover_before_stamp(const char *db_root,
                                  int *out_markers_replayed);
int shard_db_validate_before_stamp(const char *db_root);
int shard_db_mark_clean_if_safe(const char *db_root);

typedef struct RebuildTxn RebuildTxn;

/* Startup layout gate: -1 no active txn, 0 active with old_layout missing/0,
   1 active with old_layout=1, -2 unusable active path/meta. */
int rebuild_txn_active_layout(const char *eff_root, const char *object);
RebuildTxn *rebuild_txn_begin(const char *db_root, const char *object,
                              int old_splits, int old_streams,
                              int indexes_may_change);
const char *rebuild_txn_legacy_root(const RebuildTxn *txn);
/* Record (durably) that index files are about to be rewritten, so abort and
   recovery reindex against the restored keyfile. Idempotent. 0 ok, -1 failed. */
int rebuild_txn_set_indexes_may_change(RebuildTxn *txn);
/* As rebuild_txn_commit; additionally *durable = 1 when the parent-directory
   sync after the commit rename succeeded, 0 when it failed (still logged;
   errno is left set). On -1 (rename failed) *durable is 0. */
int rebuild_txn_commit_ex(RebuildTxn *txn, int *durable);
int rebuild_txn_commit(RebuildTxn *txn);
/* 0 rollback complete and its .rebuild_txn.done removed; 1 rollback complete
   and durable but removing .rebuild_txn.done failed (cleanup-only: the next
   begin or startup recovery removes it); -1 rollback incomplete. */
int rebuild_txn_abort(RebuildTxn *txn);
/* Runtime callers only (never startup recovery). Runs rebuild_txn_abort;
   returns 0 when it completed, 1 when it completed but only the .done
   cleanup failed (logged as a REBUILD-TXN WARN, no fail-stop); otherwise
   (rollback incomplete) writes a synchronous
   "REBUILD-TXN <root>/<obj>: <op> failed (<why>) ..." line to the error log
   and stderr and abort()s the process (D18): startup recovery
   (recover_transaction_layout) then completes the rollback or refuses to
   start. */
int rebuild_txn_abort_or_fail_stop(RebuildTxn *txn, const char *op,
                                   const char *why);
void rebuild_txn_cleanup_committed(RebuildTxn *txn);
void rebuild_txn_free(RebuildTxn *txn);
/* No-op unless the test-only db.env knobs REBUILD_TEST_PAUSE_PHASE/_MS are
   set: then marks <obj_dir>/.rebuild-test-<phase>.active and sleeps. */
void rebuild_test_pause(const char *obj_dir, const char *phase);
/* T9 R-1 rebuild free-space preflight (query_maint.c): 1 fits (or statvfs
   failed), 0 does not; *need = du(data)+du(indexes)+5%+64 MiB, *avail = free
   bytes (-1 unknown). */
int rebuild_space_check(const char *db_root, const char *object,
                        long long *need, long long *avail);
#ifdef TEST_BUILD
/* db.env REBUILD_TEST_FREE_BYTES: > 0 overrides the preflight's free bytes. */
void rebuild_test_set_free_bytes(long long n);
void reshard_test_set_count_scale(long long n);
/* Auto-reshard failure memory (AR-1, server.c). Not thread-safe: call only
   while no auto-reshard thread runs in this process. */
int  ar_failed_contains(const char *dir, const char *obj);
void ar_failed_note(const char *dir, const char *obj);
void auto_reshard_test_failed_reset(void);
int  auto_reshard_test_failed_count(void);
long long auto_reshard_test_skips(void);
/* Runs auto_reshard_sweep_one on one object (caller binds g_out). */
void auto_reshard_test_sweep_object(const char *dir_name, const char *eff,
                                    const char *obj_name);
#endif
#ifdef TEST_BUILD
/* One-shot: the next successful commit rename reports its directory sync as
   failed with this errno (db.env REBUILD_TXN_TEST_COMMIT_SYNC_FAIL). */
void rebuild_txn_test_commit_sync_fail(int err);
/* Sticky while > 0: every rebuild_txn_abort fails with this errno once the
   live data/ is in place (db.env REBUILD_TXN_TEST_ABORT_FAIL_AFTER_DATA). */
void rebuild_txn_test_abort_fail_after_data(int err);
#endif

/* logging — see src/db/log.h for the macros + subsystem registry. */
#include "log.h"
void log_init(const char *db_root);
void log_shutdown(void);

/* pthread_create wrapper that pre-sets stack size to 8 MB. macOS default
   thread stack is 512 KB (Linux is 8 MB) — too small for our deepest
   stack frames (db-dirs handler alone allocates 512 KB of `dirs_copy`
   on the stack). All daemon thread spawns should go through this. Returns
   pthread_create's rc. */
int db_thread_create(pthread_t *tid, void *(*fn)(void *), void *arg);
int shard_caches_init(void);

/* match / criteria / CAS */
int match_criterion(const char *val_str, const SearchCriterion *c);
enum SearchOp parse_op(const char *s);
int parse_criteria_json(const char *json, SearchCriterion **out, int *count);
void free_criteria(SearchCriterion *c, int count);

/* Tree parser — returns NULL for empty/no-criteria (not an error) or on parse
   failure (err_out set to a string literal). Caller owns the returned tree and
   must free via free_criteria_tree(). */
CriteriaNode *parse_criteria_tree(const char *json, const char **err_out);
void free_criteria_tree(CriteriaNode *root);

/* Pre-compile every leaf in the tree against the schema so match_typed() has
   zero-malloc-per-record cost during scans. Safe to call multiple times — leaves
   already compiled are skipped. */
int compile_one_checked(CompiledCriterion*, const SearchCriterion*, const TypedSchema*, char*, size_t);
int compile_criteria_tree_checked(CriteriaNode*, const TypedSchema*, char*, size_t);
int match_typed_checked(const uint8_t*, size_t, const CompiledCriterion*, FieldSchema*, uint8_t, int*);
int criteria_match_tree_checked(const uint8_t*, size_t, const CriteriaNode*, FieldSchema*, uint8_t, int*);
void compile_criteria_tree(CriteriaNode *root, const TypedSchema *ts);

/* Recursive match: AND short-circuits on first false, OR on first true. Passing
   NULL means "no criteria" → match-all (returns 1). */
int criteria_match_tree(const uint8_t *rec, size_t data_len, const CriteriaNode *node, FieldSchema *fs,
                       uint8_t hdr2);
/* Evaluate a COMPILED criteria tree against a typed record (CAS `if`).
   The tree must come from cas_prepare_tree; read-only on tree and fs,
   so one compiled tree may be shared across bulk workers. NULL tree
   passes vacuously (historical empty-`if` semantics). value_len is the
   number of valid bytes in value_ptr (may be < ts->total_size for
   trim-encoded records). */
int cas_check_tree(FieldSchema *fs, const uint8_t *value_ptr,
                   int value_len, uint8_t hdr2, const CriteriaNode *tree);
/* Internal conditional matcher: 1 match / 0 no match / -1 evaluation error.
   Key CAS fails closed on -1; guard search propagates it as a proof error. */
int cas_match_tree_checked(const uint8_t *rec, size_t len,
                            const CriteriaNode *tree, FieldSchema *fs,
                            uint8_t hdr2);

/* Parse, field-validate, and compile an `if` / guard criteria string.
   Returns a compiled tree the caller frees with free_criteria_tree, or
   NULL: with err_buf EMPTY (allow_empty=1 only) the span was an empty
   array — VACUOUS PASS; with err_buf NON-EMPTY it is invalid and
   err_buf holds the reason (caller-owned storage — do not hold
   pointers into this function's frames). */
CriteriaNode *cas_prepare_tree(const char *json, TypedSchema *ts,
                               int allow_empty,
                               char *err_buf, size_t err_sz);


/* config.c globals — moved to ShardDb struct (shard_db_internal.h) */
#define DIRS_BUCKETS 2048
#include "shard_db_internal.h"

/* resolve_timeout_ms — defined here so g_timeout macro is visible */
static inline uint32_t resolve_timeout_ms(void) {
    return g_request_timeout_ms > 0 ? g_request_timeout_ms
                                    : (uint32_t)(g_timeout * 1000);
}

/* server.c */
int cmd_server(const char *db_root, int daemonize);
int cmd_stop(const char *db_root);
int cmd_status(const char *db_root);
int cmd_query(int port, int argc, char **argv);
int cmd_query_json(int port, const char *json);
int cmd_put_file_tcp(int port, const char *dir, const char *object,
                     const char *local_path, int if_not_exists);
int cmd_get_file_tcp(int port, const char *dir, const char *object,
                     const char *filename, const char *out_path);
/* Schema migration: walk db-dirs / list-objects / describe-object to write a
   JSON manifest; replay via create-object. No data, no tokens — schema only.
   out_path NULL or "-" writes manifest to stdout. */
int cmd_export_schema(int port, const char *out_path);
int cmd_import_schema(int port, const char *in_path, int if_not_exists);
int read_server_port(const char *db_root);
void dispatch_json_query(const char *raw_db_root, const char *json, const char *client_ip);
void server_process_fast(const char *db_root, const char *line, const char *client_ip);
void load_allowed_ips_conf(const char *db_root);
void load_tokens_conf(const char *db_root);
int is_ip_trusted(const char *ip);
int is_token_valid(const char *token);

/* util.c — JSON-escape a byte string into a caller-provided buffer.
   Escapes " \ and U+0000..U+001F per RFC 8259; other bytes (incl.
   UTF-8 multi-byte) pass through. Worst-case expansion is 6x.
   Returns bytes written or -1 if dst_cap is too small. */
int json_escape_into(char *dst, size_t dst_cap,
                     const char *src, size_t slen);

/* index.c — comparators */
int cmp_btentry_fn(const void *a, const void *b);

/* index.c — index-key extractors (out_val alloc'd, caller frees; _into
   variant writes into out of capacity out_cap and returns -1 on overflow). */
int build_index_key_from_record(const TypedSchema *ts, const uint8_t *record,
                                size_t record_len, uint8_t hdr2, const char *spec,
                                uint8_t **out_val, size_t *out_len);
int build_index_key_from_record_into(const TypedSchema *ts, const uint8_t *record,
                                      size_t record_len, uint8_t hdr2, const char *spec,
                                      uint8_t *out, size_t out_cap,
                                      size_t *out_len);

/* index.c — per-field index update worker. Either old_key or new_key may
   be NULL (pure insert / pure delete); both NULL = no-op. Dispatched
   via parallel_for from every CRUD pre_commit.

   The (type, shard, slot, max_values) tuple is consumed by bitmap and
   trigram index types. For IT_BTREE callers can leave them zero — the
   btree path keys by `hash` and ignores them entirely. */
typedef struct {
    const char    *db_root;
    const char    *object;
    const char    *field;
    int            splits;
    uint8_t       *new_key;
    size_t         new_len;
    uint8_t       *old_key;
    size_t         old_len;
    const uint8_t *hash;
    enum IndexType type;          /* IT_BTREE (default) / IT_BITMAP / IT_TRIGRAM */
    int            kf_shard;      /* bitmap-only: data shard index */
    uint32_t       kf_slot;       /* bitmap-only: slot within data shard */
    uint32_t       bm_max_values; /* bitmap-only: per-file cap (0 = default) */
    int            out_error;     /* written by update_idx_fn: 0 ok, non-zero = abort.
                                     -1 = bitmap dict cap exceeded; pre_commit walks
                                     args[] after parallel_for and aborts the write. */
    int            out_errno;     /* errno captured on cache/I/O failure */
    int            sync_after;    /* set by CRUD pre_commit: sync btree/bitmap file
                                     after mutation via fdatasync. Index builds/
                                     reindex leave this 0. */
} UpdateIdxArg;
void *update_idx_fn(void *arg);

/* Flush the touched (field, idx-shard) files for one record's index
   mutations, in parallel. Commit hooks call this after applying mutations,
   before returning (index durable before marker clear). Bitmap fields must
   be filtered out by the caller, and only fields that actually received
   entries may be passed (writer acquire creates missing files). */
int index_sync_record_fields(const char *db_root, const char *object, int splits,
                             const uint8_t hash16[16],
                             const char *const *fields,
                             const enum IndexType *types, int nfields);

/* Flush one (field, kf shard) bitmap file through the bm cache — the bulk
   window flush seam's counterpart of index_sync_record_fields for bitmap
   fields (which index_sync_record_fields deliberately skips). */
int bitmap_sync_shard_path(const char *db_root, const char *object,
                           const char *field, int kf_shard, int splits);

/* Fdatasync a set of distinct index-file paths in parallel (bulk window
   flush seam). Paths must be distinct files; any failure → -1. */
int index_sync_path_set(const char *const *paths, size_t n);

/* ── Bitmap prepare/apply split ──────────────────────────────────────────
   Closes the cap-check-then-apply race without transferring rwlock-owned
   handles across threads: every BitmapShard writer handle opened by
   add() is held (rwlock stays locked) until the same call stack's
   apply()/abort() closes it — i.e. everything here must run on one
   thread, never split across a parallel_for boundary. That continuous
   hold is what makes the cap check race-free; see index.c. */
typedef struct {
    char           field[128];
    int            kf_shard;
    void          *bm;          /* opaque BitmapShard *, writer handle */
    const uint8_t *new_val;
    size_t         new_len;
    const uint8_t *old_val;
    size_t         old_len;
    uint32_t       kf_slot;
    int            sync_after;
} BitmapPrepareEntry;

typedef struct {
    BitmapPrepareEntry *entries;
    size_t              n;
    size_t              cap;
} BitmapPrepareSet;

int  bitmap_prepare_set_init(BitmapPrepareSet *set, size_t max_entries);
/* Returns 0 (staged), -1 (cap exceeded — err_field filled with the
   offending field name), -2 (I/O/OOM error). Never mutates on-disk state. */
int  bitmap_prepare_set_add(BitmapPrepareSet *set, const UpdateIdxArg *arg,
                            char *err_field, size_t err_field_len);
/* Applies every staged entry (clear/set/sync) and closes all handles,
   even on partial failure. Returns 0 on full success, -1 if any entry's
   bm_set failed (genuine I/O error post-cap-check — not expected in
   normal operation since the cap was already validated under the same
   continuously-held writer lock). */
int  bitmap_prepare_set_apply(BitmapPrepareSet *set);
/* Closes every staged handle without mutating. */
void bitmap_prepare_set_abort(BitmapPrepareSet *set);
void bitmap_prepare_set_free(BitmapPrepareSet *set);

/* Window-scoped variant for bulk: opens each (field, kf_shard) bitmap at
   most once, and tracks pending (not-yet-on-disk) distinct values per
   entry so multiple records in the same bulk window can share one cap
   budget without any of them touching disk until apply. */
typedef struct {
    const uint8_t *value;
    size_t         vlen;
} BitmapPendingValue;

typedef struct {
    char                field[128];
    int                 kf_shard;
    void               *bm;         /* opaque BitmapShard *, writer handle */
    BitmapPendingValue *pending;
    size_t              npending;
    size_t              pending_cap;
    /* Reopen parameters captured at first open, so apply can reacquire
       the handle within its own call stack (see unpark). */
    uint32_t            bm_max_values;
    int                 bool_fastpath;
} BitmapWindowEntry;

typedef struct {
    size_t         entry_idx;
    const uint8_t *new_val;
    size_t         new_len;
    const uint8_t *old_val;
    size_t         old_len;
    uint32_t       kf_slot;
    int            sync_after;
} BitmapWindowOp;

typedef struct {
    BitmapWindowEntry *entries;
    size_t              n_entries, cap_entries;
    BitmapWindowOp     *ops;
    size_t              n_ops, cap_ops;
    /* Origin coordinates for apply-time handle reopen (see unpark). */
    char                db_root[PATH_MAX];
    char                object[256];
    int                 splits;
} BitmapPrepareWindow;

int  bitmap_prepare_window_init(BitmapPrepareWindow *win, size_t max_fields,
                                size_t max_records);

/* One window entry per bitmap field, preopened before any record is
   processed. */
typedef struct {
    const char *field;        /* borrowed; lives for the call */
    int         bool_fastpath; /* schema-derived: field type == FT_BOOL */
} BitmapPreopenField;
/* Open every bitmap (field, kf_shard) handle the bulk window can touch, in
   the canonical lock order (ascending <field>/NNN.bm, bm_field_lock_cmp) —
   the same order bm_open_many_ro, the keyfile-rebuild remap and the
   single-insert staging use. After this returns 0, no window path takes a
   bitmap writer lock in any other order: add() only looks entries up, and
   apply() reopens parked handles in entry order. Untouched fields keep a
   valid empty .bm file (the same artifact set a reindex produces).
   Returns 0, or -2 with every handle released (err_field filled with the
   failing field). */
int  bitmap_prepare_window_preopen(BitmapPrepareWindow *win, int kf_shard,
                                   const BitmapPreopenField *fields, size_t n,
                                   char *err_field, size_t err_field_len);
/* Stages one record's bitmap mutation for `arg->field` at `arg->kf_shard`.
   Returns 0 (staged), 1 (this record would exceed the field's cap — the
   caller marks only this record rejected and does NOT call add() again
   for it), -2 (I/O/OOM error). Never mutates on-disk state. */
int  bitmap_prepare_window_add(BitmapPrepareWindow *win, const UpdateIdxArg *arg,
                               char *err_field, size_t err_field_len);
/* Applies every staged op in the order added, then closes all handles. */
int  bitmap_prepare_window_apply(BitmapPrepareWindow *win);
/* Release every entry's open bitmap handle while keeping the staged ops
   and pending-value bookkeeping. apply() reopens each handle within its
   own call stack. Bulk windows MUST unpark before their prepare call
   returns: a cache-entry writer lock parked across the deferred request's
   wave boundaries blocks every other bm-cache participant (including LRU
   eviction) for the request's whole span. */
void bitmap_prepare_window_unpark(BitmapPrepareWindow *win);
void bitmap_prepare_window_abort(BitmapPrepareWindow *win);
void bitmap_prepare_window_free(BitmapPrepareWindow *win);

/* Per-record undo point within a window: a record can stage ops for some
   of its bitmap fields and then get rejected by a later field's cap
   check. checkpoint()/rollback() let the caller unwind exactly that
   record's ops (win->n_ops truncated) and pending-value counts (restored
   per entry) so a rejected record leaves zero staged bitmap side effects
   — matching the already-established tg_ops truncation pattern for
   trigram fields. Take the checkpoint before processing a record's first
   bitmap field. cap_entries is bounded by MAX_FIELDS (one window entry
   per indexed field). */
typedef struct {
    size_t n_ops;
    size_t n_entries;
    size_t npending[MAX_FIELDS];
} BitmapWindowCheckpoint;
void bitmap_prepare_window_checkpoint(const BitmapPrepareWindow *win,
                                      BitmapWindowCheckpoint *cp);
void bitmap_prepare_window_rollback(BitmapPrepareWindow *win,
                                    const BitmapWindowCheckpoint *cp);
/* Release this thread's cached bitmap shard handle, if any. Called at
   batch boundaries (end of bulk worker, end of pre_commit's parallel_for)
   to drop fds and ensure subsequent reindex/wipe operations don't leave
   stale TLS pointers. Safe no-op when nothing cached. */
void bm_flush_thread_bitmap_cache(void);

/* util.c — FT_UUID helpers. The on-disk "unset" marker for a 16-byte UUID
   is all-zero bytes; canonical wire form is the 36-char dashed lowercase
   hex. Used by decode_field_to_buf, typed_get_field_str,
   typed_field_to_buf_raw, and decode_idx_to_buf. */
int  uuid_is_zero(const uint8_t b[16]);
int  uuid_format_canonical(char *buf, size_t buflen, const uint8_t b[16]);

/* query.c — estimate-index. Sample N records, project on-disk size for
   a hypothetical trigram index on the given field. Spec format
   "<field>:trigram". See [[trigram-impl-map]] phase 5. */
int cmd_estimate_index(const char *db_root, const char *object,
                       const char *spec);
#endif
