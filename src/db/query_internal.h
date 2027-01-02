#ifndef QUERY_INTERNAL_H
#define QUERY_INTERNAL_H
#include "types.h"
#include "slotcask.h"
#include <pthread.h>

/* Reply text for an indexed-path failure given its errno. ENOBUFS (a query
 * memory-budget refusal) names the budget; errno 0 keeps the generic text;
 * anything else appends strerror. Per-thread buffer: the pointer is valid
 * until the calling thread's next call. */
const char *idx_err_text(int e);

/* Pure auto-key wire -> stored-key normaliser (query_find.c). No user reply;
   returns 0 or -1 (errno EINVAL/ENOMEM). */
int auto_key_normalize_pure(const Schema *sc, const char *key,
                            char **out_buf, size_t *out_len);
/* 0 found, 1 not found, -1 error (errno). read_record_ref folds 1 and -1. */
int read_record_ref_status(const char *db_root, const char *object,
                           const Schema *sch, const uint8_t hash[16],
                           RecordRef *out);
/* count excludedKeys correction (query_find.c). */
int count_excluded_adjust(const char *db_root, const char *object,
                          const Schema *sch, CriteriaNode *tree,
                          FieldSchema *fs, const ExcludedKeys *excluded,
                          size_t base, size_t *out, int *err_out);
/* Validate an aggregate group_by JSON value (array of unique non-empty
   names, or a single non-empty string). 0 valid, -1 invalid with *err. */
int agg_validate_group_by_json(const char *json, const char **err);

#ifdef TEST_BUILD
typedef void (*order_walk_test_pause_fn)(void *ctx);
void order_walk_test_set_pause_hook(order_walk_test_pause_fn fn, void *ctx);
void order_walk_test_set_pause_hook_after(order_walk_test_pause_fn fn,
                                          void *ctx,
                                          size_t callbacks_to_skip);
void bulk_upd_json_test_set_fail_alloc(int fail_n);
void query_plan_test_set_fail_grow(int fail_n);
/* Bitmap-KeySet race seam (bitmap-keyset builders, TEST_BUILD only).
 * Arm an explicit stage (BMKS_RACE_* ids below) on the CALLING thread: the
 * next build_keyset_from_bitmap / build_keyset_bitmap_complement run on
 * this thread parks between its sizing pass and its enumeration pass,
 * publishing the sizing estimate and the allocated KeySet capacity, until
 * query_bm_test_race_open_gate() releases it (one-shot; rearm for a new
 * run). query_bm_test_race_reached/gate_opened report consumption;
 * allocated_cap/sized_total/insert_fails expose the observation counters.
 * query_bm_test_race_reset disarms without waiting. Stage ids must stay in
 * sync with the definitions in query.c. */
#define BMKS_RACE_EQ         1
#define BMKS_RACE_GENERIC    2
#define BMKS_RACE_COMPLEMENT 3
#define BMKS_RACE_OR         4
int query_bm_test_arm_keyset_race(int stage);
void query_bm_test_race_open_gate(void);
int query_bm_test_race_reached(void);
int query_bm_test_race_gate_opened(void);
unsigned query_bm_test_race_allocated_cap(void);
unsigned query_bm_test_race_sized_total(void);
unsigned query_bm_test_race_insert_fails(void);
void query_bm_test_race_reset(void);
/* Prepared small-limit find iterator observer (TEST_BUILD only): armed on
 * the thread that runs the find; reports iterator invocations, record
 * fetches, currently live RecordRefs and the peak live count. */
void query_test_prepared_stream_observe(int on);
void query_test_prepared_stream_stats(unsigned *calls, unsigned *fetches,
                                      unsigned *live, unsigned *peak_live);
/* Candidate sizing/overflow/fallback observation (thread that runs the
 * query): last admitted candidate allocation's actual slot count, actual
 * keyset_insert overflow hits in bitmap collectors, whole-record capacity
 * fallback recoveries, and the last prepared-find budget peak. */
void query_test_candidate_observe(int on);
void query_test_candidate_fallback_note(const char *kind);
int query_test_parallel_candidate_race(const char *field, int stage);
int query_test_parallel_candidate_fault(const char *field, int site, int error);
void query_test_parallel_candidate_stats(unsigned *workers, unsigned *joined,
                                         unsigned *capacity, unsigned *hard,
                                         unsigned *offthread, unsigned *consumed);
void query_test_candidate_stats(unsigned *last_slots, unsigned *overflow_hits,
                                unsigned *fallbacks, unsigned *budget_peak);
/* Thread-local override of a prepared find's request budget limit (0 =
 * query-buffer default); lets a test refuse only the preferred floor. */
void query_test_prepared_budget_limit(size_t limit);
size_t query_test_prepared_budget_limit_value(void);
/* Allocate the bitmap candidate KeySet the policy helper would build for an
 * initial estimate `m` (TEST_BUILD wrapper over the internal helper; reports
 * the actual admitted slot count). */
KeySet *query_test_candidate_keyset_alloc(size_t m, size_t *out_slots);
/* Streaming top-N deadline trap (armed on the thread that runs the
 * aggregate): consumed once at a capacity handoff, where it lets the
 * request's original absolute deadline elapse (bounded by max_wait_ms)
 * before the caller's recovery decision. Reports consumption count. */
void query_test_agg_topn_arm_deadline_trap(int max_wait_ms);
unsigned query_test_agg_topn_deadline_trap_consumed(void);
/* keyset_emit_find counters and one-shot fault seams (query.c).
   kef_test_arm(seam, n): fire on the n-th hit after arming (n >= 1);
   KEF_SEAM_BUDGET instead sets the record-copy budget in bytes (0 = default).
   SETUP_ALLOC: the call's first scratch allocation fails (ENOMEM).
   COPY_ALLOC: a record-copy allocation fails (ENOMEM).
   FETCH: a fetch attempt is not issued and reports -1/EIO.
   JOIN: a join resolution reports -1/EIO.  REGISTRY: the registry lookup
   yields NULL/EIO.  TIMEOUT: after a fetch attempt returns, the deadline is
   marked timed out.  Counters are process-wide; kef_test_reset() zeroes
   them and disarms every seam. */
enum { KEF_SEAM_SETUP_ALLOC = 1, KEF_SEAM_COPY_ALLOC, KEF_SEAM_FETCH, KEF_SEAM_JOIN,
       KEF_SEAM_REGISTRY, KEF_SEAM_TIMEOUT, KEF_SEAM_BUDGET, KEF_SEAM_COUNT };
typedef struct {
    long calls, fetch_calls, fetch_hashes, copies, copy_bytes,
         live_copies, live_bytes, peak_bytes;
} KefTestStats;
void kef_test_reset(void);
void kef_test_arm(int seam, long arg);
void kef_test_stats(KefTestStats *out);
/* Runs keyset_emit_find (use_reference = 0) or the retained previous
   whole-candidate-set implementation (use_reference = 1) on `ks`, writing rows (no envelope) to
   `out`. eff_root = <db_root>/<dir>; object is bare. criteria_json/
   excluded_csv/format/join_json may be NULL. Returns the function's rc with
   its errno; -1/EINVAL for bad arguments or criteria/join setup. */
int keyset_emit_find_for_test(const char *eff_root, const char *object, KeySet *ks,
        const char *criteria_json, const char *excluded_csv, int offset, int limit,
        const char *format, const char *join_json, uint32_t timeout_ms,
        int use_reference, FILE *out);
/* Streaming top-N aggregate counters and seams (query_aggregate.c).
   runs: stream answered (rc 0); declines: stream fell back (-2) on its own;
   forced: force_decline made it fall back; repeats: exact states scaled for
   selected groups. fail_repeat(n): the n-th repeat reports ENOMEM. */
void agg_topn_test_reset(void);
void agg_topn_test_force_decline(int on);
void agg_topn_test_fail_repeat(long nth);
void agg_topn_test_stats(long *runs, long *declines, long *forced, long *repeats);
/* TEST_BUILD wrapper over query_maint.c's internal copy_file (the
   backup/restore file copy) so test-backup-copy-sparse can exercise the
   copy directly. */
void maint_test_copy_file(const char *src, const char *dst);
/* While on, copy_file_sparse scribbles past EOF then fails, forcing the
   dense fallback (test-backup-copy-sparse). */
void maint_test_copy_partial_fail(int on);
/* ENG-9 overflow-checked capacity helper (static in query.c in production;
   external under TEST_BUILD so test-bulk-criteria-cap-overflow can unit-test
   the INT_MAX/2 boundary directly). */
int bulk_criteria_next_cap(int cap, int *out);
/* ENG-10 head-array accounting seam (query_aggregate.c): run the aggregate
   hash table's private lazy-init + resize charges against a caller-owned
   counter and cap. See the wrapper comment for the contract. */
int agg_test_ht_charge(size_t nslots, _Atomic size_t *counter,
                       size_t limit, int *out_budget_exceeded);
#endif

/* Prototypes for helpers shared across the query_*.c translation units.
   These were `static` inside the monolithic query.c; splitting the file
   forces them to external linkage. Keep this header private to src/db. */

typedef struct SlotcaskDb SlotcaskDb;  /* defined in slotcask.h */

#define MAX_INTERSECT_LEAVES 8

/* Why a bitmap candidate build produced NULL. errno stays available
 * for diagnostics but never decides the category: budget reservation and
 * read/lock errors can share errno values with capacity codes. */
typedef enum {
    CBF_NONE = 0,           /* success (KeySet returned) or deliberate empty */
    CBF_INSERT_CAPACITY,    /* an actual keyset_insert returned -1 */
    CBF_BUDGET,             /* budget reservation refused (owner's policy) */
    CBF_TIMEOUT,            /* deadline expired during the build */
    CBF_HARD                /* read/lock/allocation/arithmetic failure */
} CandidateBuildFailure;

/* Checked build outcome carried through candidate builders/consumers.
 * Request/call-owned — never a global or TLS last-failure slot. */
typedef struct {
    CandidateBuildFailure reason;
    int saved_errno;        /* meaningful for CBF_HARD and diagnostics */
} CandidateBuildOut;

static inline int candidate_deadline_expired(QueryDeadline *dl) {
    if (!dl || dl->timeout_ms == 0) return 0;
    if (atomic_load_explicit(&dl->timed_out, memory_order_relaxed)) return 1;
    if (now_ms_coarse() - dl->t0_ms > (uint64_t)dl->timeout_ms) {
        atomic_store_explicit(&dl->timed_out, 1, memory_order_relaxed);
        return 1;
    }
    return 0;
}

static inline void cb_out_init(CandidateBuildOut *o) {
    o->reason = CBF_NONE;
    o->saved_errno = 0;
}

/* Filter plan types — shared by query.c and query_aggregate.c */
typedef enum {
    FP_FULL_SCAN,        /* nothing indexed; cache-isolated scan + match_tree   (A5,B7,C2) */
    FP_PRIMARY_LEAF,     /* one selective indexed leaf seeds; rest post-filtered (A1,A3,A4,B2,B4,C3,B5-fetch) */
    FP_BITMAP_SMALLER,   /* lone/all-broad bitmap; smaller-of {match,complement} (A2,B3)   */
    FP_INTERSECT,        /* 2+ indexed leaves intersected index-only             (B1/B6 count, B3) */
    FP_UNION             /* pure OR, every child indexed; union keysets          (C1)   */
} FilterPlanKind;

typedef enum {
    FP_ORDER_NONE,              /* no order_by */
    FP_ORDER_COMPOSITE,         /* (filter+order) composite → sorted prefix scan       (D1) */
    FP_ORDER_COMPOSITE_EXACT,   /* all composite fields pinned by eq → exact key lookup (Phase B) */
    FP_ORDER_SORT,              /* bounded candidate set → sort in memory              (D2) */
    FP_ORDER_INDEX_WALK         /* candidates too broad → walk order_by index to limit (D3) */
} FilterOrderKind;

typedef struct FilterPlan {
    FilterPlanKind   kind;
    FilterOrderKind  order;                              /* overlay; NONE when no order_by */
    SearchCriterion *source_leaves[MAX_INTERSECT_LEAVES];/* seed: LEAF→[0]; INTERSECT→[0..n_source) */
    int              n_source;
    int              source_is_bitmap;                   /* primary seed is a bitmap (BITMAP_SMALLER, or bitmap primary) */
    CriteriaNode    *or_node;                            /* FP_UNION */
    SearchCriterion *postfilter_leaves[MAX_INTERSECT_LEAVES]; /* leaves not covered by source */
    int              n_postfilter;
    int              has_subtree;   /* criteria not fully represented
                                     * by the plan — an OR / nested-AND sub-tree
                                     * beside the source leaves, or an AND with
                                     * more than MAX_INTERSECT_LEAVES LEAF
                                     * children (leaves 9+ are dropped by
                                     * collect_and_leaves and appear in neither
                                     * list). No-fetch consumers must refuse. */
    int              total_cheap;                        /* plan materializes a KeySet → |KeySet| is a free total (1d) */
    int              fetching;                           /* dimension this plan was computed for */
    char             composite_field[256];               /* set when order==FP_ORDER_COMPOSITE_EXACT */
    SearchCriterion *order_range;     /* range/eq leaf on order_by to fold into the composite seek (EQ seed only) */
    size_t           prefilter_card;  /* estimated lower-bound cardinality for cursor prefilter sizing;
                                         0 = unknown (use keyset_size directly) */
    SearchCriterion *prefilter_source_leaf; /* the leaf that gave prefilter_card (NULL = no narrow leaf) */
    int              seed_broad;      /* the single seed is estimable AND saturated: it matches more than
                                         selectivity_budget(N) index entries (not merely unestimable) */
} FilterPlan;

/* Shared types */
typedef struct {
    uint8_t hash[16];
    int shard_id;
    int start_slot;
} CollectedHash;

typedef struct {
    CriteriaNode *tree;
    FieldSchema *fs;
    char **keys;
    _Atomic int count;
    int cap;
    int limit;
    QueryDeadline *deadline;
    int dl_counter;
    size_t buffer_bytes;
    _Atomic int budget_exceeded;
    pthread_mutex_t lock;
    int predicate_error;
    size_t *klens;   /* key lengths, parallel to keys[] (keys may hold 0x00) */
    size_t *vlens;   /* stored value length of each match (chunk sizing) */
    size_t extra_per_match;   /* bytes the caller will add per match, charged with it */
} BulkCriteriaCtx;

/* ========== Joins ========== */
enum JoinType { JOIN_INNER = 0, JOIN_LEFT = 1 };

typedef struct JoinSpec {
    char object[256];
    char local_field[256];
    char remote_field[256];       /* "key" OR indexed field name */
    char as_name[256];
    int  type;                    /* JOIN_INNER | JOIN_LEFT */

    char proj_fields[MAX_FIELDS][256];
    int  proj_count;              /* 0 filled by resolver if no explicit fields list */
    int  include_remote_key;      /* user requested "key" in fields array */
    int  as_explicit;             /* user supplied `as` (charset-restricted) */

    /* Resolved at parse time */
    Schema       remote_sch;
    FieldSchema  remote_fs;
    int          remote_is_key;
    char         remote_idx_path[PATH_MAX];

    /* Pre-resolved TypedFields for projection (NULL → composite/unknown fallback) */
    const TypedField *proj_tfs[MAX_FIELDS];

    /* Driver-side local field (NULL iff composite or unknown) */
    const TypedField *local_tf;
    int local_is_composite;
} JoinSpec;

/* Per-request lazy find response envelope. Opened once on the first row
   emit (or on a successful zero-row tail); errors before the first row
   emit a single error document and never open it. */
typedef struct FindEnvelope {
    pthread_mutex_t lock;
    int opened;
    int has_joins;
    int rows_fmt;
    int dict_fmt;
    int want_total;
    int cursor_shape;
    char csv_delim;
    const char *driver_object;
    const FieldSchema *fs;
    const char **proj_fields;
    int proj_count;
    const JoinSpec *joins;
    int njoins;
} FindEnvelope;

void find_envelope_configure(FindEnvelope *env, const char *driver_object,
                             const FieldSchema *fs,
                             const char **proj_fields, int proj_count,
                             int has_joins, int rows_fmt, int dict_fmt,
                             int cursor_shape, char csv_delim, int want_total,
                             const JoinSpec *joins, int njoins);
void find_envelope_open_once(FindEnvelope *env);

/* ========== v2 scan bridge (shared by query.c + query_find.c) ========== */
typedef struct {
    scan_callback cb;
    void         *ctx;
} V2ScanWrap;

/* Adapter context for od_seg_record_cb */
typedef struct {
    V2ScanWrap *wrap;      /* wraps the real scan_callback */
    int        *stop_flag;
} OdSegAdapterCtx;

/* query.c — rebuild engine (used by query_schema.c::cmd_edit_fields) */
typedef struct {
    int (*apply_metadata)(void *ctx);
    int (*rebuild_indexes)(void *ctx, int *out_rebuilt);
    void *ctx;
    int indexes_may_change;
    int quiet_status;   /* 1: the caller sends its own reply; skip the
                           {"status":"rebuilt"...} line (edit-field) */
} RebuildFinalizeOps;

int rebuild_object_v2(const char *db_root, const char *object,
                      const Schema *old_sch, const TypedSchema *old_ts,
                      const Schema *new_sch, TypedSchema *new_ts,
                      int *new_to_old, int slot_changed,
                      int splits_changed, int drop_tombstoned,
                      char (*added_lines)[MAX_FIELD_DEF], int n_added,
                      const RebuildFinalizeOps *finalize);
int v2_rebuild_walk_cb(const uint8_t hash16[16],
                       const void *key, size_t klen,
                       const void *value, size_t vlen,
                       uint8_t hdr2, void *ctxp);
int update_schema_conf_splits_streams(const char *db_root, const char *object,
                                     int new_splits, int new_streams);
int selective_reindex_dirty(const char *db_root, const char *object,
                            char dirty_names[][128], int n_dirty,
                            int *out_rebuilt, int *out_skipped);
int parse_field_line(const char *line, TypedField *out);
int packed_preflight_walk(SlotcaskDb *sdb, const TypedSchema *old_ts,
                          const TypedSchema *new_ts, const int *new_to_old,
                          char *field, size_t fsz, char *reason, size_t rsz);
int packed_probe_added(const TypedSchema *nts, const int *new_to_old,
                       char *err, size_t errsz);
int packed_probe_text(const TypedSchema *nts, int k, const char *text,
                      char *err, size_t errsz);
void transform_field_value(const TypedField *old_f,
                           const TypedField *new_f,
                           const uint8_t *src,
                           uint8_t *dst);
int field_needs_transform(const TypedField *old_f,
                           const TypedField *new_f);

int read_record_ref_try(const char *db_root, const char *object,
                        const Schema *sch, const uint8_t hash[16],
                        RecordRef *out);

/* query.c — bulk criteria (used by query_bulk.c::cmd_bulk_delete_criteria) */
/* One matched (or listed) key of a criteria update / bulk delete, ordered by
 * (kf shard, key) so chunks cover contiguous shard runs. vlen is the value
 * length seen when the key was matched or sized. */
typedef struct { char *key; size_t klen, vlen; int shard; } BulkMatch;
/* A criteria update's match: the key's hash moves with it through the sort.
 * BulkMatch comes first so both sort with bulk_match_cmp. */
typedef struct { BulkMatch m; uint8_t hash[16]; } BulkUpdMatch;

int bulk_criteria_append(BulkCriteriaCtx *bc, const void *key, size_t klen, size_t vlen);
int bulk_delete_phase1_indexed(const char *db_root, const char *object,
                               const Schema *sch, FieldSchema *fs,
                               CriteriaNode *tree, int limit,
                               QueryDeadline *dl,
                               BulkCriteriaCtx *out_ctx);


/* query_find.c — CSV output (used by query.c find/count paths) */
void csv_emit_header(const char **proj_fields, int proj_count,
                     FieldSchema *fs, char delim);
/* query_find.c — shard grouping (used by query.c find/count paths) */
int cmp_by_shard(const void *a, const void *b);
int shard_group_batch(CollectedHash *batch, int batch_count,
                      int *group_starts, int *group_sizes,
                      int max_groups);

/* query.c — Kf-boundary count for one indexed leaf: gathers candidates
   from the leaf's index, then validates+counts through the record fetch
   (which revalidates each candidate at the Kf reader). Raw index
   popcounts are never the count answer. Used by count/find totals and
   query_aggregate.c's NEQ fast path. */
int count_full_record_checked(const char *db_root, const char *object,
                              CriteriaNode *tree, FieldSchema *fs,
                              const Schema *sch, QueryDeadline *dl,
                              size_t *out_count);

size_t idx_count_for_leaf(const char *db_root, const char *object,
                          const Schema *sch, const FieldSchema *fs,
                          SearchCriterion *leaf, QueryDeadline *dl);
/* Checked variant: candidate build reasons (insertion-capacity, budget,
 * timeout, hard) are reported in *out for recovery decisions. */
size_t idx_count_for_leaf_ck(const char *db_root, const char *object,
                             const Schema *sch, const FieldSchema *fs,
                             SearchCriterion *leaf, QueryDeadline *dl,
                             CandidateBuildOut *out);
/* Checked candidate builders (query.c): reasons reported via *out;
 * external-facing signatures keep their wrappers. */
KeySet *build_keyset_from_leaf_ck(const char *db_root, const char *object,
                                  int splits, SearchCriterion *leaf,
                                  QueryDeadline *dl, KeySetBudget *budget,
                                  CandidateBuildOut *out);
KeySet *intersect_indexed_leaves_ck(const char *db_root, const char *object,
                                    int splits, SearchCriterion **leaves,
                                    int n, QueryDeadline *dl,
                                    int *out_small_primary,
                                    KeySetBudget *budget,
                                    CandidateBuildOut *out);
KeySet *build_or_keyset_ck(const char *db_root, const char *object, int splits,
                           const CriteriaNode *or_node, QueryDeadline *dl,
                           int *out_budget_exceeded, int target_count,
                           KeySetBudget *budget, CandidateBuildOut *out);
KeySet *build_smaller_bitmap_keyset_ck(const char *db_root, const char *object,
                                       int splits, const SearchCriterion *leaf,
                                       const TypedField *tf, QueryDeadline *dl,
                                       int *inverted, KeySetBudget *budget,
                                       CandidateBuildOut *out);

/* query_find.c — O_DIRECT scan helpers (used by query.c find/count paths) */
int od_seg_record_cb(const uint8_t *rec, size_t vlen,
                     const uint8_t hash16[16], void *raw_ctx);
int scan_shards_v2_o_direct_match_checked(SlotcaskDb *db,
                                   FieldSchema *fs,
                                   const CompiledCriterion *single_cc,
                                   const CriteriaNode *tree,
                                   QueryDeadline *dl,
                                   int64_t *out_count);
int scan_shards_v2_streaming(SlotcaskDb *db, scan_callback cb, void *ctx);
/* Like the scan above, but `cb` runs with no keyfile or segment held, so it may
   look up other records. */
int scan_shards_v2_join(SlotcaskDb *db, scan_callback cb, void *ctx);

/* query_find.c — row output (used by query.c find/keys paths) */
void emit_rows_columns(const char **proj_fields, int proj_count,
                       FieldSchema *fs);

/* query.c — aggregate support (used by query_aggregate.c) */
int validate_criteria_tree_fields(const CriteriaNode *n,
                                  const TypedSchema *ts,
                                  char *err, size_t err_sz);
int validate_field(const TypedSchema *ts, const char *name,
                   const char *label, char *err, size_t err_sz);
int composite_subfields_known(const TypedSchema *ts, const char *name,
                              char *bad, size_t bad_sz);
int field_known(const TypedSchema *ts, const char *name);
KeySet *build_or_keyset(const char *db_root, const char *object, int splits,
                        const CriteriaNode *or_node, QueryDeadline *dl,
                        int *out_budget_exceeded, int target_count);
KeySet *intersect_indexed_leaves(const char *db_root, const char *object,
                                int splits,
                                SearchCriterion **leaves, int n,
                                QueryDeadline *dl,
                                int *out_small_primary);
int agg_criteria_fully_covered(const char *db_root, const char *object,
                               CriteriaNode *tree);

/* query.c — inline helpers (moved here so query_aggregate.c can share them) */
static inline int64_t ld_be_i64(const uint8_t *p) {
    uint64_t u = ((uint64_t)p[0] << 56) | ((uint64_t)p[1] << 48) |
                 ((uint64_t)p[2] << 40) | ((uint64_t)p[3] << 32) |
                 ((uint64_t)p[4] << 24) | ((uint64_t)p[5] << 16) |
                 ((uint64_t)p[6] << 8)  |  (uint64_t)p[7];
    return (int64_t)u;
}
static inline int32_t ld_be_i32(const uint8_t *p) {
    uint32_t u = ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
                 ((uint32_t)p[2] << 8)  |  (uint32_t)p[3];
    return (int32_t)u;
}
static inline int16_t ld_be_i16(const uint8_t *p) {
    uint16_t u = ((uint16_t)p[0] << 8) | (uint16_t)p[1];
    return (int16_t)u;
}
static inline uint16_t ld_be_u16(const uint8_t *p) {
    return ((uint16_t)p[0] << 8) | (uint16_t)p[1];
}
static inline uint32_t ld_be_u24(const uint8_t *p) {
    return ((uint32_t)p[0] << 16) | ((uint32_t)p[1] << 8) |
           (uint32_t)p[2];
}
static inline uint32_t ld_be_u32(const uint8_t *p) {
    return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) |
           ((uint32_t)p[2] << 8)  |  (uint32_t)p[3];
}
static inline int varchar_eff_len(const uint8_t *p, int size) {
    int len = ((int)p[0] << 8) | (int)p[1];
    int content_max = size - 2;
    if (len > content_max) len = content_max;
    if (len < 0) len = 0;
    return len;
}

/* CollectCtx: mmap-backed hash collector for find/count/aggregate */
typedef struct {
    CollectedHash *entries;
    size_t reservation_bytes;
    size_t count;
    size_t cap;
    int splits;
    int collect_cap;
    SearchCriterion *primary_crit;
    int check_primary;
    const TypedField *tf;
    QueryDeadline *deadline;
    int dl_counter;
    int budget_exceeded;
} CollectCtx;

static inline void collect_ctx_init(CollectCtx *cc) {
    memset(cc, 0, sizeof(*cc));
    cc->reservation_bytes = g_query_buffer_max_bytes;
    cc->entries = mmap(NULL, cc->reservation_bytes,
                       PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (cc->entries == MAP_FAILED) {
        cc->entries = NULL;
        cc->cap = 0;
    } else {
        cc->cap = cc->reservation_bytes / sizeof(CollectedHash);
    }
}

static inline void collect_ctx_destroy(CollectCtx *cc) {
    if (cc->entries) munmap(cc->entries, cc->reservation_bytes);
    cc->entries = NULL;
}

/* StreamKeysetCtx: streaming keyset builder for min/max-with-criteria */
typedef struct {
    KeySet           *ks;
    SearchCriterion  *primary_crit;
    int               check_primary;
    const TypedField *tf;
    QueryDeadline    *deadline;
    int               dl_counter;
    _Atomic int       full;
} StreamKeysetCtx;

/* IdxCountCtx: per-criterion index count */
typedef struct {
    SearchCriterion *primary_crit;
    int check_primary;
    size_t count;
    QueryDeadline *deadline;
    int dl_counter;
    const TypedField *tf;
} IdxCountCtx;

/* query.c — advanced search context (shared by query.c + query_join.c) */
typedef struct {
    CriteriaNode *tree;
    const CompiledCriterion *fast_cc;
    int offset;
    int limit;
    _Atomic int count;
    _Atomic int printed;
    const char **proj_fields;
    int proj_count;
    ExcludedKeys excluded;
    FieldSchema *fs;
    int rows_fmt;
    int dict_fmt;
    char csv_delim;
    const char *driver_object;
    JoinSpec *joins;
    int njoins;
    const char *db_root;
    QueryDeadline *deadline;
    int dl_counter;
    pthread_mutex_t lock;
    int predicate_error;
    FindEnvelope *env;
} AdvSearchCtx;

/* query.c — callback functions (used by query_aggregate.c) */
int collect_hash_cb(const char *val, size_t vlen, const uint8_t *hash16, void *ctx);
int stream_keyset_cb(const char *val, size_t vlen, const uint8_t *hash16, void *ctx);
int idx_count_cb(const char *val, size_t vlen, const uint8_t *hash16, void *ctx);
void idx_count_cb_flush_thread(void);

/* query.c — operator classification (used by query_aggregate.c) */
int op_is_length(enum SearchOp op);
int match_length_vlen(size_t vlen, const SearchCriterion *c);
int op_needs_check_primary(enum SearchOp op);
int op_prefers_trigram(enum SearchOp op);

/* query.c — criterion encoding (used by query_aggregate.c) */
void group_by_csv_to_json(const char *csv, char *out, size_t out_sz);
/* Raw/varchar criteria are explicit spans. Libc-parsed scalar criteria
   must be full C strings with a readable terminator at val[vlen]. */
int encode_criterion_value_checked(const TypedSchema*,const TypedField*,const char*,size_t,uint8_t*,size_t,size_t*);
int btree_dispatch_schema_checked(const TypedSchema*,const char*,const char*,const char*,int,SearchCriterion*,const TypedField*,bt_result_cb,void*);
int btree_dispatch_checked(const char*,const char*,const char*,int,SearchCriterion*,const TypedField*,bt_result_cb,void*);
void encode_criterion_value(const TypedField *tf,
                            const char *val, size_t vlen,
                            uint8_t *buf, size_t *out_len);
const TypedField *resolve_idx_field(const TypedSchema *ts, const char *field);

/* query.c — index selection (used by query_aggregate.c) */
enum IndexType field_index_type(const char *db_root, const char *object,
                                const char *field);
int field_has_index_type(const char *db_root, const char *object,
                         const char *field, enum IndexType want);
int pick_index_for_leaf(const char *db_root, const char *object,
                        const SearchCriterion *c);

/* query.c — btree dispatch (used by query_aggregate.c) */
void btree_dispatch(const char *db_root, const char *object,
                    const char *field, int splits,
                    SearchCriterion *pc, const TypedField *tf,
                    bt_result_cb cb, void *ctx);
/* 1 = cb signalled stop; 0 = shard walked completely or logically empty
   (no keyfile / never-written bitmap); -1 = hard bitmap read failure with
   errno preserved. Callers must not confuse a stop with a failure. */
int bitmap_emit_for_shard(const char *db_root, const char *object,
                          const char *field, int shard_idx,
                          const uint8_t *value, size_t vlen,
                          bt_result_cb cb, void *ctx, SlotcaskDb *sdb);

int bitmap_emit_generic_for_shard(const char *db_root, const char *object,
                          const char *field, int shard_idx,
                          SearchCriterion *crit, const TypedField *tf,
                          bt_result_cb cb, void *ctx, SlotcaskDb *sdb,
                          const TypedSchema *schema, size_t budget);

/* query.c — criteria tree operations (used by query_aggregate.c) */
int recompile_criteria_tree(CriteriaNode *n, const TypedSchema *ts);
int pick_index_for_leaf_schema(const TypedSchema*,const char*,const char*,const SearchCriterion*);
int search_criterion_indexable(const TypedSchema*,const SearchCriterion*);
int leaf_is_indexed(const SearchCriterion *c, const char *db_root,
                    const char *object, char *out_idx_path, size_t out_sz);
int find_intersect_leaves(CriteriaNode *root,
                          const char *db_root, const char *object,
                          SearchCriterion *out_leaves[MAX_INTERSECT_LEAVES],
                          char out_paths[MAX_INTERSECT_LEAVES][PATH_MAX],
                          int *out_partial);

/* query.c — filter planner (used by query_aggregate.c) */
FilterPlan plan_filter(CriteriaNode *tree, const char *db_root,
                       const char *object, const FieldSchema *fs,
                       int splits, size_t N, const char *order_by,
                       int fetching, int limit);

/* query.c — bitmap/keyset builders (used by query_aggregate.c) */
/* Raw popcount (optimization / aggregate group-count input, not a
   validated count answer). A never-written shard contributes zero; a hard
   read failure returns SIZE_MAX with errno — check before summing. */
size_t bm_popcount_one_value(const char *db_root, const char *object,
                             const char *field, int splits,
                             const uint8_t *value, size_t vlen);
KeySet *build_smaller_bitmap_keyset(const char *db_root, const char *object,
                                    int splits, const SearchCriterion *leaf,
                                    const TypedField *tf, QueryDeadline *dl,
                                    int *inverted);
KeySet *build_keyset_from_trigram(const char *db_root, const char *object,
                                  int splits,
                                  const SearchCriterion *leaf,
                                  QueryDeadline *dl);
KeySet *build_keyset_from_leaf(const char *db_root, const char *object,
                               int splits,
                               SearchCriterion *leaf,
                               QueryDeadline *dl);
int keyset_to_collected_hashes(KeySet *ks, int splits,
                               CollectedHash **out_entries, size_t *out_count);

/* query_aggregate.c — typed field encode/decode (used by query.c join paths) */
int typed_field_to_buf_raw(const TypedField *f, const uint8_t *p,
                           char *buf, size_t bufsz, int keep_zero);
int decode_idx_to_buf(const TypedField *f, const uint8_t *p, size_t plen,
                      char *buf, size_t bufsz, int skip_zero);

/* query.c — sound tier-0 candidate pre-filter shared by every btree
   candidate callback (collect_hash_cb, stream_keyset_cb, idx_count_cb,
   stream_primary_check/filter). 1 = admit to per-record verification,
   0 = positively rejected on an exactly-decoded mismatch. */
int idx_candidate_admits(const TypedField *tf, const char *payload,
                         size_t plen, const SearchCriterion *c);

/* query_join.c — join helpers (used by query.c find paths) */
int parse_joins_json(const char *json, JoinSpec **out, int *count,
                     char *err, size_t errcap);
void join_errf(char *buf, size_t cap, const char *fmt, const char *name);
int join_specs_validate(const JoinSpec *specs, int n, char *err, size_t errcap);
int join_collect_objects(const char *join_json, char names[][256], int cap,
                         int *n, char *err, size_t errcap);
void free_joins(JoinSpec *arr, int n);
int resolve_joins(JoinSpec *joins, int n, const char *db_root,
                  const char *driver_object, FieldSchema *driver_fs);
#ifdef TEST_BUILD
void join_test_set_fail_alloc(int fail_n);
#endif
/* Number of rows emitted on the current find sub-path (and the shared
   error-document writer used by find code). */
extern __thread long t_find_rows_emitted;
void find_write_error(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
#ifdef TEST_BUILD
void find_test_arm_timeout_after_row(int on);
void find_test_note_row(QueryDeadline *dl, int printed);
void find_test_set_defer_budget(size_t v);
void agg_test_arm_bitmap_timeout(int on);
#else
static inline void find_test_arm_timeout_after_row(int on) { (void)on; }
static inline void find_test_note_row(QueryDeadline *dl, int printed) { (void)dl; (void)printed; }
static inline void find_test_set_defer_budget(size_t v) { (void)v; }
static inline void agg_test_arm_bitmap_timeout(int on) { (void)on; }
#endif
int buf_driver_values(const uint8_t *driver_raw, size_t driver_len, FieldSchema *driver_fs,
                      const char **driver_proj, int driver_proj_count,
                      uint8_t driver_hdr2, char *buf, size_t bufsz);
void emit_joined_csv_header(const char *driver_object,
                            FieldSchema *driver_fs,
                            const JoinSpec *joins, int njoins,
                            const char **driver_proj, int driver_proj_count,
                            char delim);
void emit_joined_columns(const char *driver_object,
                         FieldSchema *driver_fs,
                         const JoinSpec *joins, int njoins,
                         const char **driver_proj, int driver_proj_count);
int adv_search_cb(const SlotHeader *hdr, const uint8_t *block, void *ctx);

/* query_plan.c — criteria compilation (used by query.c) */
/* walk_err = 1 means an index walk failed while estimating (estimable is
   then 0): k is a partial count and must not be shown or used as an estimate.
   Distinct from an unestimable operator, which is estimable == 0 with
   walk_err == 0. */
typedef struct { size_t k; int saturated; int estimable; int walk_err; } CardEst;

void compile_one(CompiledCriterion *cc, const SearchCriterion *c,
                 const TypedSchema *ts);
/* Shared SQL-style LIKE matcher (query_plan.c): `%`, `_` (one UTF-8
   character), `\` escape (trailing lone `\` is a literal backslash);
   `*` is an alias for `%` iff star_alias is nonzero. ci lowercases ASCII
   only. No allocation. */
int like_match_raw(const char *pat, size_t plen, const char *hay,
                   size_t hlen, int ci, int star_alias);
/* Literal prefix of a LIKE pattern up to the first unescaped wildcard
   (`%`, `_`, or aliased `*`), with escapes resolved. out may be NULL to
   measure only. Returns 0, or -1 if the decoded prefix does not fit cap.
   *literal_complete is 1 iff no wildcard was encountered. */
int like_literal_prefix(const char *pat, size_t plen, int star_alias,
                        char *out, size_t cap, size_t *out_len,
                        int *literal_complete);
int validate_field_list(const char *const *names, int n,
                        const TypedSchema *ts, const char *label,
                        char *err, size_t err_sz);
typedef struct {
    unsigned intersect      : 1;
    unsigned composite_seed : 1;
    unsigned composite_exact: 1;
    unsigned order_bound    : 1;
    unsigned trigram_prefers: 1;
    unsigned trigram_starts : 1;
    int      rank;
} OpCaps;
OpCaps op_caps(enum SearchOp op);
CardEst card_est_leaf(const char *db_root, const char *object,
                      int splits, const SearchCriterion *leaf,
                      const TypedField *tf, size_t cap);
size_t selectivity_budget(size_t N);
int collect_and_leaves(CriteriaNode *tree, SearchCriterion **out, int max);
int prefer_fetch_sort(size_t candidates, size_t N, int offset, int limit,
                      int is_bitmap_seed);
int build_exact_composite_key(const FieldSchema *fs, const char *composite_field,
                              SearchCriterion **leaves, int nL,
                              uint8_t *out, size_t *out_len);

/* query.c — order walk bounds (used by query_plan.c test hook) */
typedef struct {
    uint8_t lo[1024]; size_t lo_len; int lo_excl;
    uint8_t hi[1024]; size_t hi_len; int hi_excl;
    int has_lo;
    int has_hi;
} OrderWalkBounds;
void order_walk_bounds(CriteriaNode *tree, FieldSchema *fs,
                       const char *order_by, OrderWalkBounds *b);

/* Render one complete bounded row before writing it; 0/-1 with errno. */
int typed_query_emit_row(FILE *out,const char *wire,size_t wire_len,
    const uint8_t *raw,size_t len,uint8_t flags,FieldSchema *fs,
    const char **fields,int nfields,int rows,int dict,char delimiter,int comma,
    const JoinSpec *joins,int njoins,const RecordRef *refs,size_t budget);

int typed_query_named_text(const TypedSchema *,const uint8_t *,size_t,uint8_t,const char *,size_t,char **,size_t *);
int typed_query_columns_into(const uint8_t *,size_t,uint8_t,FieldSchema *,const char **,int,char *,size_t);
int resolve_join_record(const JoinSpec *,const char *,const TypedSchema *,const uint8_t *,size_t,uint8_t,size_t,RecordRef *);
int order_walk_bounds_checked(CriteriaNode *,FieldSchema *,const char *,OrderWalkBounds *);
/* One btree iterator step for loops that test "got an entry": 1 -> true; 0
   (clean end) -> false; -1 (damaged leaf, object now quarantined) -> runs
   ONERR so the loop fails closed instead of reading as a short result. */
#define ITER_STEP(it, v, l, h, ONERR) \
    ({ int _r = btree_range_iter_next((it), (v), (l), (h)); \
       if (_r < 0) { ONERR; } _r == 1; })

/* Bulk fetch for a query: a record rewritten since the lookup found it is
   delivered only if it still matches the query's whole filter. */
int query_fetch_filtered(SlotcaskDb *db, const uint8_t (*hashes)[16], size_t n,
                         void *ctx, SlotcaskScanCb cb,
                         CriteriaNode *filter, FieldSchema *fs);
int query_fetch_resolved_filtered(SlotcaskDb *db, SlotcaskResolvedRec *recs,
                                  size_t n, void *ctx, SlotcaskScanCb cb,
                                  CriteriaNode *filter, FieldSchema *fs);

#endif
