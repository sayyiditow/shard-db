#ifndef SHARD_TYPED_INDEX_H
#define SHARD_TYPED_INDEX_H
#include "decimal_order.h"
#include "typed_row.h"
/* Field and composite keys are tiered; text and payload keys are untiered.
   key/payload functions return 1 present, 0 absent, -1 error. All output
   lengths/pointers reset on absent/error. into(out=NULL) measures exactly.
   No helper retains a borrowed row span. */
int typed_index_fixed_width(const TypedSchema *, size_t, size_t *);
int typed_index_field_key_into(const TypedSchema *, size_t, const uint8_t *,
                               size_t, uint8_t, uint8_t *, size_t, size_t *);
int typed_index_text_key_into(const TypedSchema *, size_t, const char *, size_t,
                              uint8_t *, size_t, size_t *);
int typed_index_record_key_into(const TypedSchema *, const uint8_t *, size_t,
                                uint8_t, const char *, uint8_t *, size_t,
                                size_t *);
int typed_index_record_payload_into(const TypedSchema *, const uint8_t *,
                                    size_t, uint8_t, const char *, uint8_t *,
                                    size_t, size_t *);
/* payload=0: NEW ordered admission, actual key <=544. payload=1: raw
   bitmap/trigram, no Btree cap. budget limits actual allocated bytes. */
int typed_index_record_alloc(const TypedSchema *, const uint8_t *, size_t,
                             uint8_t, const char *, int, size_t, uint8_t **,
                             size_t *);
int typed_index_validate_new(const TypedSchema *, const uint8_t *, size_t,
                             uint8_t, const char[][256], const enum IndexType *,
                             int);
int typed_index_old_record_key_into(const TypedSchema *, const uint8_t *,
                                    size_t, uint8_t, const char *, uint8_t *,
                                    size_t, size_t *);
int typed_index_old_record_key(const TypedSchema *, const uint8_t *, size_t,
                               uint8_t, const char *, uint8_t **, size_t *);
int typed_index_text_component_key_into(const TypedSchema *, size_t,
                                        const char *, size_t, int, uint8_t *,
                                        size_t, size_t *);
/* A request's index admission checks, with each definition parsed once.
   Fixed-width btree keys that fit, and fixed-width bitmap/trigram payloads,
   need no per-row check. A definition that does not resolve sends every row to
   typed_index_validate_new, so the per-row error is unchanged. */
#define TYPED_INDEX_PLAN_IDS 512
typedef struct {
    int fallback, ncheck, nidx;
    const char (*fields)[256];
    const enum IndexType *types;
    struct { uint16_t first, count; uint8_t type; } check[MAX_FIELDS];
    uint16_t ids[TYPED_INDEX_PLAN_IDS];
} TypedIndexPlan;
void typed_index_plan_build(const TypedSchema *, const char[][256],
                            const enum IndexType *, int, TypedIndexPlan *);
int typed_index_plan_check(const TypedIndexPlan *, const TypedSchema *,
                           const uint8_t *, size_t, uint8_t);
#endif
