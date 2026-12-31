#ifndef TYPED_BULK_INSERT_H
#define TYPED_BULK_INSERT_H
#include "typed_row.h"
#include <stdatomic.h>
/* Compile-time availability for internal bridge-specific regression fixtures. */
#define TYPED_BULK_INDEX_BRIDGE_API 1
/* Inputs of at least this size are prepared on the compute pool (SIZE_MAX = off).
 * Not a db.env setting: tests and benches switch the path with it. */
extern size_t g_typed_bulk_parallel_min_bytes;
typedef struct {size_t limit;_Atomic size_t used;int committing;} TypedBulkMemory;
/* Internal, synchronous command adapter. Never binds or publishes schemas.
 * borrows schema/input/optional database through return. Production passes NULL
 * for borrowed; tests pass a private physical object with the same geometry.
 * format=0 JSON dict/array, format=1 positional delimited input.
 * Indexed mutations share the legacy window batching and durability hooks.
 */
int typed_bulk_insert_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists);
/* Partial updates require OLD; omitted fields stay unchanged. Positional
 * empty/missing cells are unsupplied, JSON empty/null remain explicit values.
 * Unsupported packed if/criteria semantics fail closed.
 * source() borrows inline input or owns file bytes through synchronous return. */
int typed_bulk_update_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter);
int typed_bulk_update_source(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *input,int is_file);
/* Update forms with a top-level `if` (raw JSON array, NULL = none), a dict-form
 * per-key `if_by_key` (raw JSON object, NULL = none) and dry run. */
int typed_bulk_update_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,const char *if_json,
    const char *if_by_key,int dry);
int typed_bulk_update_source_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *input,int is_file,const char *if_json,const char *if_by_key,int dry);
/* Reply aggregation shared by every bulk-update form and every chunk of a
 * criteria update. Errors beyond BULK_UPD_ERRS are counted, not stored. */
#define BULK_UPD_ERRS 100
typedef struct {char *key;size_t klen;int key_null;char *text;} BulkUpdErr;
typedef struct {
    size_t matched,updated,skipped,errors,would,not_attempted,pending_rows;
    BulkUpdErr err[BULK_UPD_ERRS];size_t nerr;
    char *na[BULK_UPD_ERRS];size_t nna;
    int pending,global_error,dry;
    const char *fatal;      /* request-level failure text (static), replaces the generic partial-outcome text */
} BulkUpdAgg;
/* OLD-free validation of a criteria-update patch: a JSON object whose members name
 * live fields; a computed member holds exactly one `$incr` (number) or `$copy`
 * (a live sibling of the same type) on a numeric field. Returns 0, or -1 with err
 * filled. NOT NULL, NULL targets, overflow and scalar decoding stay per-row. */
int typed_update_patch_check(const TypedSchema *ts,const char *patch,char *err,size_t cap);
void bulk_upd_agg_free(BulkUpdAgg *g);
void bulk_upd_agg_not_attempted(BulkUpdAgg *g,const Schema *sc,const char *key,size_t klen);
int bulk_upd_agg_print(const BulkUpdAgg *g);   /* prints the reply, returns the exit code */
typedef struct TypedBulkIndexProbe TypedBulkIndexProbe;
/* The last timeout check of a bulk write, made just before its first write:
 * non-zero when the request's time is up. 0 for NULL or no timeout. */
int bulk_write_gate_expired(const QueryDeadline *d);
/* Read a whole bulk source (path, or stdin when NULL) within
 * QUERY_BUFFER_MB; NUL-terminated. -1 with errno (ENOMEM: over budget). */
int typed_bulk_read_source(const char *path,char **out,size_t *length);

/* Longest run [pos,*end_out) of a (shard,key)-ordered delete whose engine
 * memory fits `avail`, at most max_records long; *need_out is its estimate.
 * -1 (with the single record's need) when the record at pos does not fit. */
int typed_bulk_delete_chunk_end(const SlotcaskDb *db,const int *shards,const size_t *old_lens,
    size_t n,size_t pos,size_t max_records,int nidx,int raw_payload,size_t avail,
    size_t *end_out,size_t *need_out);

/* One chunk of a criteria update: keys are stored bytes owned by the caller. */
int typed_bulk_update_matched(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,SlotcaskDb *borrowed,char **keys,const size_t *klens,size_t n,
    const char *patch,CriteriaNode *crit,FieldSchema *crit_fs,CriteriaNode *cas,FieldSchema *cas_fs,
    const size_t *mvlens,int dry,BulkUpdAgg *agg,
    const TypedBulkIndexProbe *probe,size_t request_records,size_t mem_limit,
    const uint8_t *mhashes,const QueryDeadline *gate);
int typed_bulk_insert_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists,int dry);
int typed_bulk_insert_source_ex(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,const char *input,int format,char delimiter,int if_not_exists,int dry);
size_t typed_bulk_index_bridge_bytes(size_t count,int nidx);
/* touched_idx_mask: bit s set iff idx shard s can receive a new index entry
 * from this request (rows route by record-key hash; idx_shard_for_hash).
 * 0 or UINT64_MAX means "all shards" (fail-safe). */
uint64_t typed_bulk_index_touched_mask_add(const Schema *sc, uint64_t mask,
                                           const uint8_t hash[16]);
TypedBulkIndexProbe *typed_bulk_index_probe_create(const char *db_root,
    const char *object, const Schema *sc, const char fields[][256],
    const enum IndexType *types, int nidx, uint64_t touched_idx_mask);
void typed_bulk_index_probe_free(TypedBulkIndexProbe *p);
size_t typed_bulk_index_merge_peak_bytes(const TypedBulkIndexProbe *probe,
    const Schema *sc, const TypedSchema *ts, const char fields[][256],
    const enum IndexType *types, int nidx, size_t request_records,
    int request_old_possible, size_t window_cap);
size_t typed_bulk_index_commit_bytes(const Schema *sc,const TypedSchema *ts,
    const char fields[][256],const enum IndexType *types,int nidx,
    size_t n,size_t total_new,size_t total_old,size_t window_cap,
    size_t merge_peak);
/* `request_total` is the whole criteria update's matched row count (0 falls
 * back to nremaining); the shared probe's E0 snapshot is reused across
 * chunks, so the merge interval must cover the whole request, not one chunk.
 * `probe`: the request-scoped probe is required for non-dry runs when nidx > 0
 * (otherwise boundary sizing returns an error); `typed_bulk_update_matched`
 * accepts NULL and creates an owned probe, while `dry_run` needs none. */
size_t typed_bulk_update_matched_chunk_boundary(const Schema *sc,const TypedSchema *ts,
    const char fields[][256],const enum IndexType *types,int nidx,
    char *const *keys,const size_t *klens,const size_t *mvlens,const int *shards,
    size_t nremaining,const char *patch,size_t patch_len,size_t limit,size_t buffer_bytes,
    size_t *end_out,size_t *need_out,char *err,size_t errcap,
    const TypedBulkIndexProbe *probe,size_t request_total,int dry_run);
void *typed_bulk_index_bridge_create(const char*,const char*,const Schema*,
    const TypedSchema*,const char fields[][256],const enum IndexType*,int,
    SlotcaskBulkShardInput*,void *memory);
void typed_bulk_index_bridge_free(void*);
int typed_bulk_index_memory_take(void*,size_t);
void typed_bulk_index_memory_release(void*,size_t);
#endif
