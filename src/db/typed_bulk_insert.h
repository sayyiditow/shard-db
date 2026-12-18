#ifndef TYPED_BULK_INSERT_H
#define TYPED_BULK_INSERT_H
#include "typed_row.h"
#include <stdatomic.h>
/* Compile-time availability for internal bridge-specific regression fixtures. */
#define TYPED_BULK_INDEX_BRIDGE_API 1
typedef struct {size_t limit;_Atomic size_t used;} TypedBulkMemory;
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
/* One chunk of a criteria update: keys are stored bytes owned by the caller. */
int typed_bulk_update_matched(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,SlotcaskDb *borrowed,char **keys,const size_t *klens,size_t n,
    const char *patch,CriteriaNode *crit,FieldSchema *crit_fs,CriteriaNode *cas,FieldSchema *cas_fs,
    int dry,BulkUpdAgg *agg);
int typed_bulk_insert_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists,int dry);
int typed_bulk_insert_source_ex(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,const char *input,int format,char delimiter,int if_not_exists,int dry);
int typed_bulk_insert_source(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,const char *input,int format,char delimiter,int if_not_exists);
size_t typed_bulk_index_bridge_bytes(size_t count);
void *typed_bulk_index_bridge_create(const char*,const char*,const Schema*,
    const TypedSchema*,const char fields[][256],const enum IndexType*,int,
    SlotcaskBulkShardInput*,void *memory);
void typed_bulk_index_bridge_free(void*);
int typed_bulk_index_memory_take(void*,size_t);
void typed_bulk_index_memory_release(void*,size_t);
#endif
