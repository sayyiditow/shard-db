#include "typed_index.h"
#include <stdatomic.h>
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"
#include <errno.h>
#include <assert.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

typedef TypedBulkMemory BulkMemory;
/* Per-pool-worker credit line. Every per-row charge is an atomic update of
   the request's one shared `used`, so decode and prebuild workers contend on
   a single counter. A worker holding a credit line takes REFILL bytes from
   the shared counter at once and serves its charges from that balance:
     - the shared counter never under-counts (held credit stays in `used`);
     - refusal is decided against real usage: a shared take that would exceed
       the limit gives the credit back and retries the exact charge;
     - over-refusal is bounded by (workers - 1) * REFILL, the credit the other
       workers hold at that moment;
     - a worker hands its balance back when it leaves its task, so once the
       parallel phase returns `used` is exact again.
   Only real pool threads get a line; the request thread (single chunk) keeps
   the exact shared accounting. */
#define BULK_ACCT_REFILL (512u * 1024u)
typedef struct {BulkMemory *m;size_t credit;} BulkAcct;   /* credit <= BULK_ACCT_REFILL */
static _Thread_local BulkAcct t_bulk_acct;                /* m == NULL: no line on this thread */
static int bulk_take_shared(BulkMemory *m,size_t n){
    size_t used=atomic_load(&m->used);
    do{
        if(used>m->limit||n>m->limit-used){errno=ENOMEM;return -1;}
    }while(!atomic_compare_exchange_weak(&m->used,&used,used+n));
#ifdef TEST_BUILD
    {   /* budget hwm (see shard_test_ctl.h): records used+n after a successful CAS */
        size_t nw=used+n,cur=atomic_load(&g_shard_test_bulk_mem_hwm);
        while(nw>cur&&!atomic_compare_exchange_weak(&g_shard_test_bulk_mem_hwm,&cur,nw)){}
    }
#endif
    return 0;
}
static void bulk_release_shared(BulkMemory *m,size_t n){atomic_fetch_sub(&m->used,n);}
static int bulk_take_kind(BulkMemory *m,size_t n,int index_kind){
    if(m->committing){
#ifdef TEST_BUILD
        if(index_kind) shard_test_bulk_index_add(n);
        else shard_test_bulk_engine_add(n);
#else
        (void)n;(void)index_kind;
#endif
        return 0;
    }
    BulkAcct *a=t_bulk_acct.m?&t_bulk_acct:NULL;
    if(!a||a->m!=m) return bulk_take_shared(m,n);
    if(n<=a->credit){a->credit-=n;return 0;}
    /* Slow path: the charge plus a refill, less the credit it consumes. */
    size_t want=n-a->credit;
    if(want<=SIZE_MAX-BULK_ACCT_REFILL) want+=BULK_ACCT_REFILL;
    if(bulk_take_shared(m,want)==0){a->credit=a->credit+want-n;return 0;}
    if(a->credit){bulk_release_shared(m,a->credit);a->credit=0;}
    return bulk_take_shared(m,n);   /* refused, or charged exactly with no credit left */
}
static void bulk_release_kind(BulkMemory *m,size_t n,int index_kind){
    if(m->committing){
#ifdef TEST_BUILD
        if(index_kind) shard_test_bulk_index_sub(n);
        else shard_test_bulk_engine_sub(n);
#else
        (void)n;(void)index_kind;
#endif
        return;
    }
    BulkAcct *a=t_bulk_acct.m?&t_bulk_acct:NULL;
    if(a&&a->m==m){
        size_t room=BULK_ACCT_REFILL-a->credit;
        size_t keep=n<room?n:room;
        a->credit+=keep;n-=keep;
    }
    if(n) bulk_release_shared(m,n);
}
/* Leave one worker task: hand this line's balance back and restore the caller's. */
static void bulk_acct_leave(BulkAcct prev){
    if(t_bulk_acct.credit) bulk_release_shared(t_bulk_acct.m,t_bulk_acct.credit);
    t_bulk_acct=prev;
}
static int bulk_take(BulkMemory *m,size_t n){return bulk_take_kind(m,n,0);}
static void bulk_release(BulkMemory *m,size_t n){bulk_release_kind(m,n,0);}

int typed_bulk_index_memory_take(void *memory,size_t n){return memory?bulk_take_kind(memory,n,1):0;}
void typed_bulk_index_memory_release(void *memory,size_t n){if(memory)bulk_release_kind(memory,n,1);}
#ifdef TEST_BUILD
static shard_db_test_gate_fn g_bulk_check_gate_fn;
static void *g_bulk_check_gate_ctx;
void shard_db_test_set_bulk_check_gate_hook(shard_db_test_gate_fn fn, void *ctx){
    g_bulk_check_gate_fn=fn;g_bulk_check_gate_ctx=ctx;
}
void shard_db_test_bulk_check_gate(void){
    if(g_bulk_check_gate_fn)g_bulk_check_gate_fn(g_bulk_check_gate_ctx);
}
#endif

/* Row rejection causes (insert error groups). W_CTOR carries verbatim text. */
enum {W_NONE=0,W_INVALID_KEY,W_MISSING_KEY,W_KEY_LONG,W_NOT_OBJECT,W_FEW,W_MANY,
      W_CTOR,W_BOUND,W_NOMEM,W_OLD,W_COMMIT,W_SHARD_FULL,W_STORAGE};
static const char *const bulk_why_text[]={"","invalid key","missing key","key too long",
    "value is not an object","row has too few cells","row has too many cells","",
    "record exceeds storage bound","out of memory (index memory budget exceeded: reduce the request size or raise QUERY_BUFFER_MB)","invalid OLD record","commit failed",
    /* ENG-13: the shard's stage refused at the 2^31-slot growth ceiling
       (a capacity state, not a retryable commit failure); text shared
       with the single-write mapping (SHARD_FULL_MSG in slotcask.h). */
    SHARD_FULL_MSG,
    /* a segment pre-extension failed with ENOSPC (SlotcaskBulkRec.stage_errno) */
    "storage full"};
#define BULK_GROUPS 32
#define BULK_GROUP_KEYS 8
#define BULK_KEY_SHOW 64
typedef struct {
    char text[320];size_t n,more;
    char *keys[BULK_GROUP_KEYS];   /* NULL = the record had no key */
}BulkErrGroup;
typedef struct BulkShared {
    const TypedSchema *ts;
    const Schema *sc;
    const char *root,*object;
    const char (*indexes)[256];const enum IndexType *index_types;int nidx;
    /* Criteria-update request constants (all read-only, shared by the parallel
     * shard tasks like the criteria-delete workers do). patch is the one JSON
     * patch applied to every matched row (rows then carry no json). */
    const char *patch;size_t patch_len;
    CriteriaNode *crit;FieldSchema *crit_fs;   /* re-checked against locked OLD */
    CriteriaNode *cas;FieldSchema *cas_fs;     /* top-level `if` (ANDed with a row's own) */
    /* Request-wide row constants moved out of BulkRow/BulkCell. */
    BulkMemory *memory;
    const size_t *mvlens;      /* matched/update OLD lengths by ordinal */
    int matched;
    char delimiter;
    uint8_t update,dry,prebuild,if_not_exists;
    size_t base_const,want;int base_bad;
    unsigned prep;             /* TYPED_PREP_SCHEMA_OK|BORROW|DRY_DEFAULTS */
    int patch_valid;           /* the patch passed the grammar walk once */
    const TypedIndexPlan *index_plan;
} BulkShared;
enum { BULK_INPUT_NONE=0, BULK_INPUT_JSON=1, BULK_INPUT_LINE=2 };
#define BULK_F_GENERATED     0x01u
#define BULK_F_SAMPLED_OLD   0x02u
#define BULK_F_INPUT_SHIFT   2
#define BULK_F_INPUT_MASK    (3u<<BULK_F_INPUT_SHIFT)
#define BULK_F_CAS_TAKEN     0x10u
struct BulkRowExtra;
/* Rows stay in input order for the whole request. */
typedef struct BulkRow {
    char *key;                     /* into the input, the key arena or the caller; not NUL-terminated */
    union { char *json; const char *line; };
    size_t klen;
    union { size_t line_len; size_t vlen; };
    uint8_t *owned;
    uint32_t ordinal;
    uint32_t copies;               /* `$copy` count of a JSON update row */
    size_t sampled_old;            /* filled by bulk_sample_old when SAMPLED_OLD set */
    struct BulkRowExtra *extra;    /* cas/errtext/condition metadata, allocated lazily */
    const struct BulkShared *x;    /* request-wide constants */
    int32_t error;
    uint16_t shard;
    uint8_t flags;
    uint8_t why;
    uint8_t hash[16];              /* of exactly key/klen */
} BulkRow;
static inline int bulk_row_kind(const BulkRow *r){
    return (int)((r->flags&BULK_F_INPUT_MASK)>>BULK_F_INPUT_SHIFT);
}
static inline int bulk_row_is_json(const BulkRow *r){return bulk_row_kind(r)==BULK_INPUT_JSON;}
static inline int bulk_row_is_line(const BulkRow *r){return bulk_row_kind(r)==BULK_INPUT_LINE;}
static inline const char *bulk_row_json_text(const BulkRow *r){return bulk_row_is_json(r)?r->json:NULL;}
static inline const char *bulk_row_line_text(const BulkRow *r){return bulk_row_is_line(r)?r->line:NULL;}
static inline void bulk_row_set_kind(BulkRow *r,int kind){
    r->flags=(uint8_t)((r->flags&~BULK_F_INPUT_MASK)|((unsigned)kind<<BULK_F_INPUT_SHIFT));
}
static inline int bulk_row_generated(const BulkRow *r){return (r->flags&BULK_F_GENERATED)!=0;}
static void bulk_row_key(BulkRow *r,char *key,size_t klen,int splits){
    r->key=key;r->klen=klen;
    compute_hash_raw(key,klen,r->hash);
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bulk_key_hashes,1);
#endif
    r->shard=(uint16_t)compute_record_shard(r->hash,splits);
}
static inline int bulk_row_old_can(const BulkRow *r,const BulkShared *x){
    return (x->matched||x->update||x->nidx>0||!x->prebuild)&&!x->if_not_exists&&!bulk_row_generated(r);
}
static inline size_t bulk_row_incoming(const BulkRow *r,const BulkShared *x){
    const char *j=bulk_row_json_text(r);
    if(j)return r->line_len;
    if(x->patch)return x->patch_len;
    return bulk_row_is_line(r)?r->line_len:0;
}
/* Parse-time rejection of an update row, reported in the `errors` array.
 * `key` points at the row's arena copy. */
typedef struct {size_t ordinal;const char *key;size_t klen;const char *text;} BulkUpdReject;
#define BULK_CAS_CHARGE 4096
/* One `if_by_key` entry: the decoded record key and the raw `if` span (it points
 * into the request text, which outlives the call). */
typedef struct BulkIfEnt {char *key;size_t kn;const char *ifs,*ife;int used;} BulkIfEnt;
typedef struct BulkRowExtra {
    CriteriaNode *cas;
    char *errtext;
    const char *ifs,*ife;          /* condition span still to be compiled */
    const char *ctext;
    size_t cas_charge;
} BulkRowExtra;
/* Escaped, converted, generated and update keys. */
/* Blocks double from the first size to the largest, so a small request pays little. */
#define BULK_ARENA_FIRST (4u*1024u)
#define BULK_ARENA_BLOCK (64u*1024u)
typedef struct BulkBlock {struct BulkBlock *next;size_t used,cap;char data[];} BulkBlock;
typedef struct {
    BulkRow *rows;size_t count,cap,errors,skipped;
    BulkBlock *arena;
    size_t missing;                /* good auto-key inserts without a key */
    size_t bad;                    /* rows carrying a parse-time cause */
    size_t nif;                    /* rows carrying a condition span */
    uint32_t *shard_n;             /* rows per kf shard */
    int update;BulkMemory memory;
    int stored;                    /* matched mode: keys are stored bytes (no normalisation) */
    BulkUpdReject *urej;size_t nurej,urej_cap;
    CriteriaNode *top_cas;
    size_t seen;                   /* input ordinal counter (every record) */
    BulkMemory *mem;               /* the request's budget; a parse task points at its parent's */
    size_t base;                   /* a parse task's first input ordinal */
    int ranges;                    /* >1: prepared on the pool, row phases use this many tasks */
    int alone;                     /* no other bulk request was preparing when this one started */
    size_t *dropped,ndropped,dropped_cap; /* ordinals rejected before the engine */
    BulkErrGroup *groups;size_t ngroups;int groups_truncated;   /* allocated on first use */
    struct BulkIfEnt *ifm;size_t nifm;   /* dict-form `if_by_key`, sorted by key */
} BulkRows;
static const char *bulk_space(const char *p){
    while(*p==' '||*p=='\t'||*p=='\r'||*p=='\n')p++;
    return p;
}
static int bulk_fail(int code){errno=code;return -1;}
static char *bulk_copy(const char *p,size_t n){
    if(n==SIZE_MAX){errno=EOVERFLOW;return NULL;}
    char *s=malloc(n+1);if(!s)return NULL;
    memcpy(s,p,n);s[n]=0;return s;
}
typedef struct {BulkRows *b;size_t from,to;} BulkFreeTask;
static void *bulk_free_worker(void *raw){
    BulkFreeTask *t=raw;BulkRows *b=t->b;
    for(size_t i=t->from;i<t->to;i++){
        BulkRow *r=&b->rows[i];
        free(r->owned);
        if(r->extra){
            free(r->extra->errtext);
            free_criteria_tree(r->extra->cas);
            free(r->extra);
            bulk_release(b->mem,sizeof(*r->extra));
            r->extra=NULL;
        }
    }
    return NULL;
}
static void bulk_free(BulkRows *b){
    BulkFreeTask tasks[64];
    int n=b->ranges>64?64:b->ranges;
    if(n>1&&b->count>1){
        size_t per=(b->count+(size_t)n-1)/(size_t)n;int used=0;
        for(size_t from=0;from<b->count;from+=per)
            tasks[used++]=(BulkFreeTask){b,from,b->count-from>per?from+per:b->count};
        parallel_for(bulk_free_worker,tasks,used,sizeof(*tasks));
    }else{tasks[0]=(BulkFreeTask){b,0,b->count};bulk_free_worker(&tasks[0]);}
    free(b->urej);free_criteria_tree(b->top_cas);
    for(size_t g=0;g<b->ngroups;g++)for(size_t k=0;k<BULK_GROUP_KEYS&&k<b->groups[g].n;k++)free(b->groups[g].keys[k]);
    free(b->groups);free(b->dropped);free(b->shard_n);
    for(size_t i=0;i<b->nifm;i++)free(b->ifm[i].key);
    free(b->ifm);
    for(BulkBlock *a=b->arena,*n;a;a=n){n=a->next;free(a);}
    free(b->rows);memset(b,0,sizeof(*b));
}
/* `n` bytes of key storage that live until bulk_free; copies `p` when given. */
static char *bulk_arena(BulkRows *b,const void *p,size_t n){
    BulkBlock *a=b->arena;
    if(!a||a->cap-a->used<n){
        size_t cap=!a?BULK_ARENA_FIRST:a->cap>=BULK_ARENA_BLOCK/2?BULK_ARENA_BLOCK:a->cap*2;
        if(n>cap)cap=n;
        if(cap>SIZE_MAX-sizeof(*a)){errno=EOVERFLOW;return NULL;}
        if(bulk_take(b->mem,sizeof(*a)+cap))return NULL;
        a=malloc(sizeof(*a)+cap);
        if(!a){bulk_release(b->mem,sizeof(BulkBlock)+cap);errno=ENOMEM;return NULL;}
        a->next=b->arena;a->used=0;a->cap=cap;b->arena=a;
    }
    char *out=a->data+a->used;a->used+=n;
    if(p&&n)memcpy(out,p,n);
    return out;
}
static char *bulk_copy_b(BulkRows *b,const char *p,size_t n){
    if(n==SIZE_MAX){errno=EOVERFLOW;return NULL;}
    if(bulk_take(b->mem,n+1))return NULL;
    return bulk_copy(p,n);
}
/* Record one rejected row in its cause group (single-threaded callers only).
 * `text` is the group's error string; key==NULL renders null; the stored key is
 * the wire form (binary auto-keys formatted), truncated on a code-point
 * boundary so group storage stays bounded. */
static void bulk_note(BulkRows *b,const Schema *sc,int binary,const char *text,
    const char *key,size_t klen){
    BulkErrGroup *g=NULL;
    for(size_t i=0;i<b->ngroups;i++)if(!strcmp(b->groups[i].text,text)){g=&b->groups[i];break;}
    if(!g){
        if(b->ngroups==BULK_GROUPS){b->groups_truncated=1;return;}
        if(!b->groups&&!(b->groups=calloc(BULK_GROUPS,sizeof(*b->groups)))){
            b->groups_truncated=1;return;
        }
        g=&b->groups[b->ngroups++];snprintf(g->text,sizeof(g->text),"%s",text);
    }
    if(g->n>=BULK_GROUP_KEYS){g->more++;return;}
    char *copy=NULL;
    if(key){
        char wire[MAX_KEY_CEILING+1];const char *src=key;size_t n=klen;
        if(binary&&sc->auto_key!=AK_NONE){
            int w=format_wire_key(sc,key,klen,wire,sizeof(wire));
            if(w>=0){src=wire;n=(size_t)w;}
        }
        int cut=n>BULK_KEY_SHOW;size_t take=cut?BULK_KEY_SHOW:n;
        if(cut)while(take>0&&((unsigned char)src[take]&0xC0)==0x80)take--;
        /* The copy is charged to the request budget; if it does not fit the group
         * simply shows null for this key (the error is still counted). */
        if(!bulk_take(b->mem,take+4)){
            copy=malloc(take+4);
            if(copy){memcpy(copy,src,take);if(cut){memcpy(copy+take,"...",3);take+=3;}copy[take]=0;}
            else bulk_release(b->mem,take+4);
        }
    }
    g->keys[g->n++]=copy;
}
static int bulk_drop_ord(BulkRows *b,size_t ord){
    if(b->ndropped==b->dropped_cap){
        size_t cap=b->dropped_cap?b->dropped_cap*2:32;
        if(cap<b->dropped_cap||cap>SIZE_MAX/sizeof(*b->dropped))return bulk_fail(EOVERFLOW);
        if(bulk_take(b->mem,(cap-b->dropped_cap)*sizeof(*b->dropped)))return -1;
        size_t *d=realloc(b->dropped,cap*sizeof(*d));if(!d)return -1;
        b->dropped=d;b->dropped_cap=cap;
    }
    b->dropped[b->ndropped++]=ord;return 0;
}
/* A record rejected before the engine: counted, grouped, its ordinal kept so
 * the auto-key `keys` array stays aligned with the input. Update mode keeps
 * its existing `skipped` accounting and records nothing else. */
static int bulk_reject_text(BulkRows *b,const Schema *sc,const char *text,size_t ord,const char *key,size_t kn){
    if(b->update){
        /* Update keeps counting the row as `skipped` and also reports it in the
         * errors array (key null when it has none). The entry is charged to the
         * request budget; text is a static string. */
        b->skipped++;
        if(b->nurej==b->urej_cap){
            size_t cap=b->urej_cap?b->urej_cap*2:16;
            if(cap>SIZE_MAX/sizeof(*b->urej)||bulk_take(b->mem,(cap-b->urej_cap)*sizeof(*b->urej)))return -1;
            BulkUpdReject *n=realloc(b->urej,cap*sizeof(*n));if(!n)return -1;
            b->urej=n;b->urej_cap=cap;
        }
        b->urej[b->nurej++]=(BulkUpdReject){ord,key,kn,text};
        return 0;
    }
    b->errors++;
    bulk_note(b,sc,0,text,key,kn);
    return bulk_drop_ord(b,ord);
}
static int bulk_reject(BulkRows *b,const Schema *sc,int why,size_t ord,const char *key,size_t kn){
    return bulk_reject_text(b,sc,bulk_why_text[why],ord,key,kn);
}
/* Decode a JSON string span. validate: 0 none, 1 reject NUL/control (record
 * keys). A decode that is merely invalid (control byte, lone surrogate, NUL)
 * leaves key NULL and sets *invalid so the caller drops the row with cause
 * `invalid key` on every object, including auto-key ones where a missing key
 * would otherwise be generated. Only allocation failure returns -1. */
static int bulk_key(BulkRows *b,const char *p,const char *end,char **key,size_t *len,
    int validate,int *invalid){
    *key=NULL;*len=0;
    /* A present key that is not a string (null, number, ...) is invalid, never
     * "omitted": on an auto-key object an omitted key would be generated. */
    if(end-p<2||p[0]!='"'||end[-1]!='"'){if(invalid)*invalid=1;return 0;}
    if(bulk_take(b->mem,(size_t)(end-p-1)))return -1;
    int rc=json_unescape_key(p+1,(size_t)(end-p-2),key,len,validate);
    if(rc==-1){bulk_release(b->mem,(size_t)(end-p-1));*key=NULL;*len=0;if(invalid)*invalid=1;return 0;}
    if(rc)return -1;
    /* An explicit empty key is invalid for record keys (single insert rejects it too). */
    if(validate&&!*len){bulk_release(b->mem,(size_t)(end-p-1));free(*key);*key=NULL;*len=0;if(invalid)*invalid=1;}
    return 0;
}
static int bulk_ifent_order(const void *a,const void *b){
    const BulkIfEnt *x=a,*y=b;size_t n=x->kn<y->kn?x->kn:y->kn;
    int c=memcmp(x->key,y->key,n);return c?c:x->kn<y->kn?-1:x->kn>y->kn;
}
/* Parse the dict-form `if_by_key` object into b->ifm (sorted by decoded key).
 * 0 ok, -1 allocation/budget failure (errno set), else a request error:
 * 1 not an object, 2 duplicate key, 3 invalid key. */
static int bulk_ifmap_parse(BulkRows *b,const char *text){
    const char *p=bulk_space(text);
    if(*p!='{')return 1;
    size_t cap=0;
    p=bulk_space(p+1);
    while(*p!='}'){
        const char *ke=json_skip_value(p);char *k=NULL;size_t kn=0;int inv=0;
        if(bulk_key(b,p,ke,&k,&kn,1,&inv))return -1;
        if(inv||!k){free(k);return 3;}
        const char *x=bulk_space(bulk_space(ke)+1),*xe=json_skip_value(x);
        if(b->nifm==cap){
            size_t nc=cap?cap*2:16;
            if(nc<cap||nc>SIZE_MAX/sizeof(*b->ifm)){free(k);return bulk_fail(EOVERFLOW);}
            /* Delta charge: only the growth is new memory. */
            size_t delta=(nc-cap)*sizeof(*b->ifm);
            if(bulk_take(b->mem,delta)){free(k);return -1;}
            BulkIfEnt *e=realloc(b->ifm,nc*sizeof(*e));
            if(!e){bulk_release(b->mem,delta);free(k);errno=ENOMEM;return -1;}
            b->ifm=e;cap=nc;
        }
        b->ifm[b->nifm++]=(BulkIfEnt){.key=k,.kn=kn,.ifs=x,.ife=xe};
        p=bulk_space(xe);if(*p==',')p=bulk_space(p+1);
    }
    if(b->nifm>1){
        qsort(b->ifm,b->nifm,sizeof(*b->ifm),bulk_ifent_order);
        for(size_t i=1;i<b->nifm;i++)
            if(!bulk_ifent_order(&b->ifm[i-1],&b->ifm[i]))return 2;
    }
    return 0;
}
static BulkRowExtra *bulk_row_extra(BulkRow *r,BulkMemory *mem);
static void bulk_maybe_free_extra(BulkRow *r,BulkMemory *mem);

/* ---- record intake --------------------------------------------------------------------------
 * The parsers never reject inline: they mark rows with a cause, and bulk_settle reports them in
 * input order. */
/* Row array: double up to 4096 rows, then grow by a quarter. */
static BulkRow *bulk_row_new(BulkRows *b,const BulkShared *x){
    if(b->count>=UINT32_MAX){errno=EOVERFLOW;return NULL;}
    if(b->count==b->cap){
        size_t cap=!b->cap?32:b->cap<4096?b->cap*2:b->cap+b->cap/4;
        if(cap>SIZE_MAX/sizeof(*b->rows)){errno=EOVERFLOW;return NULL;}
        size_t delta=(cap-b->cap)*sizeof(*b->rows);
        if(bulk_take(b->mem,delta))return NULL;
        BulkRow *p=realloc(b->rows,cap*sizeof(*p));
        if(!p){bulk_release(b->mem,delta);errno=ENOMEM;return NULL;}
        b->rows=p;b->cap=cap;
    }
    BulkRow *r=&b->rows[b->count];
    memset(r,0,sizeof(*r));
    r->ordinal=(uint32_t)(b->base+b->count);r->x=x;
    b->count++;b->seen=b->count;
    return r;
}
static void bulk_rows_shrink(BulkRows *b){
    if(!b->count||b->count==b->cap)return;
    BulkRow *p=realloc(b->rows,b->count*sizeof(*p));
    if(!p)return;
    bulk_release(b->mem,(b->cap-b->count)*sizeof(*p));
    b->rows=p;b->cap=b->count;
}
/* An insert auto-key in wire form (not NUL-terminated) to its stored bytes. */
static int bulk_auto_key(const Schema *sc,const char *key,size_t klen,uint8_t out[16]){
    char text[64];
    if(klen>=sizeof(text)||memchr(key,0,klen))return -1;
    memcpy(text,key,klen);text[klen]=0;
    if(sc->auto_key==AK_UUID)return parse_uuid_string(text,out);
    int64_t number;
    if(parse_seq_key(text,&number))return -1;
    uint64_t v=(uint64_t)number;
    for(int j=7;j>=0;j--){out[j]=(uint8_t)v;v>>=8;}
    return 0;
}
/* Set the row's cause (first one wins: invalid key, missing key, key too long, too few
 * cells, not an object). A row without one gets its final key hashed here, except update
 * auto-keys and generated keys, which bulk_normalize completes. A rejected row keeps its
 * wire key text for the report. */
static int bulk_classify(BulkRows *b,const Schema *sc,BulkRow *r,int invalid,int key_only,int record){
    uint8_t bytes[16];
    int convert=!b->update&&sc->auto_key!=AK_NONE&&r->key&&r->klen;
    if(!invalid&&convert&&bulk_auto_key(sc,r->key,r->klen,bytes))invalid=1;
    int why=0;
    if(invalid)why=W_INVALID_KEY;
    else if((!r->key||!r->klen)&&(b->update||sc->auto_key==AK_NONE))why=W_MISSING_KEY;
    else if(r->klen>(sc->auto_key==AK_NONE?(size_t)sc->max_key:MAX_KEY_CEILING))why=W_KEY_LONG;
    else if(key_only)why=W_FEW;   /* a bare key is never a record */
    else if(!record)why=W_NOT_OBJECT;
    if(why){r->why=(uint8_t)why;b->bad++;return 0;}
    if(sc->auto_key==AK_NONE)bulk_row_key(r,r->key,r->klen,sc->splits);
    else if(!b->update){
        if(!convert){b->missing++;return 0;}
        size_t width=sc->auto_key==AK_UUID?16:8;
        char *key=bulk_arena(b,bytes,width);if(!key)return -1;
        bulk_row_key(r,key,width,sc->splits);
    }
    return 0;
}
/* A record key from its JSON string span (quotes included, already validated).
 * A plain insert key is borrowed from the input. A key that is not a string, is
 * empty or does not decode to a valid key leaves row->key NULL and sets *invalid. */
static int bulk_record_key(BulkRows *b,BulkRow *r,const char *p,const char *end,int escaped,int *invalid){
    if(end-p<2||p[0]!='"'){*invalid=1;return 0;}
    const char *s=p+1;size_t n=(size_t)(end-p-2);
    char *dec=NULL;
    if(escaped){
        if(bulk_take(b->mem,n+1))return -1;
        size_t dl=0;
        int rc=json_unescape_key(s,n,&dec,&dl,1);
        bulk_release(b->mem,n+1);
        if(rc==-1){*invalid=1;return 0;}
        if(rc)return -1;
        s=dec;n=dl;
    }
    if(!n){free(dec);*invalid=1;return 0;}
    char *key=(char*)s;
    if(escaped||b->update)key=bulk_arena(b,s,n);
    free(dec);
    if(!key)return -1;
    r->key=key;r->klen=n;
    return 0;
}
enum {BULK_M_OTHER=0,BULK_M_KEY,BULK_M_VALUE,BULK_M_IF};
/* Which record member a name span (quotes included) names; -1 on allocation failure. */
static int bulk_member(BulkRows *b,const char *p,const char *end,int escaped){
    const char *s=p+1;size_t n=(size_t)(end-p-2);
    char *dec=NULL;
    if(escaped){
        if(bulk_take(b->mem,n+1))return -1;
        size_t dl=0;
        int rc=json_unescape_key(s,n,&dec,&dl,0);
        bulk_release(b->mem,n+1);
        if(rc==-1)return BULK_M_OTHER;   /* valid JSON that cannot be decoded is ignored */
        if(rc)return -1;
        s=dec;n=dl;
    }
    int m=n==3&&!memcmp(s,"key",3)?BULK_M_KEY:n==5&&!memcmp(s,"value",5)?BULK_M_VALUE:
        n==2&&!memcmp(s,"if",2)?BULK_M_IF:BULK_M_OTHER;
    free(dec);
    return m;
}
static const char *bulk_ws(const char *p,const char *end){
    while(p<end&&(*p==' '||*p=='\t'||*p=='\r'||*p=='\n'))p++;
    return p;
}
static int bulk_row_if(BulkRows *b,BulkRow *r,const char *ifs,const char *ife){
    BulkRowExtra *e=bulk_row_extra(r,b->mem);
    if(!e)return bulk_fail(ENOMEM);
    e->ifs=ifs;e->ife=ife;b->nif++;
    return 0;
}

/* One record of the records text, from *pp to just past it: validated and added. */
static int bulk_json_record(BulkRows *b,const char **pp,const char *end,int dict,const Schema *sc,
    const BulkShared *x){
    const char *p=*pp;
    const char *k=NULL,*ke=NULL,*v=NULL,*ve=NULL,*ifs=NULL,*ife=NULL;
    int kesc=0;
    if(dict){
        k=p;
        if(typed_json_walk_string(&p,end,&kesc))return bulk_fail(EINVAL);
        ke=p;p=bulk_ws(p,end);
        if(p>=end||*p!=':')return bulk_fail(EINVAL);
        p=bulk_ws(p+1,end);v=p;
        if(typed_json_walk_value(&p,1,end))return bulk_fail(EINVAL);
        ve=p;
    }else if(p<end&&*p=='{'){
        p=bulk_ws(p+1,end);
        if(p>=end)return bulk_fail(EINVAL);
        if(*p!='}')for(;;){
            const char *name=p;int nesc=0,vesc=0;
            if(typed_json_walk_string(&p,end,&nesc))return bulk_fail(EINVAL);
            const char *ne=p;p=bulk_ws(p,end);
            if(p>=end||*p!=':')return bulk_fail(EINVAL);
            p=bulk_ws(p+1,end);
            const char *xs=p;
            if(p<end&&*p=='"'){if(typed_json_walk_string(&p,end,&vesc))return bulk_fail(EINVAL);}
            else if(typed_json_walk_value(&p,2,end))return bulk_fail(EINVAL);
            int m=bulk_member(b,name,ne,nesc);
            if(m<0)return -1;
            if(m==BULK_M_KEY){k=xs;ke=p;kesc=vesc;}
            else if(m==BULK_M_VALUE){v=xs;ve=p;}
            else if(m==BULK_M_IF&&b->update){ifs=xs;ife=p;}
            p=bulk_ws(p,end);
            if(p>=end)return bulk_fail(EINVAL);
            if(*p=='}')break;
            if(*p!=',')return bulk_fail(EINVAL);
            p=bulk_ws(p+1,end);
        }
        p++;
    }else if(typed_json_walk_value(&p,1,end))return bulk_fail(EINVAL);

    BulkRow *r=bulk_row_new(b,x);
    if(!r)return -1;
    int invalid=0;
    if(k&&bulk_record_key(b,r,k,ke,kesc,&invalid))return -1;
    if(v&&*v=='{'){
        r->json=(char*)v;r->line_len=(size_t)(ve-v);
        bulk_row_set_kind(r,BULK_INPUT_JSON);
    }
    if(dict&&b->nifm&&r->key){
        BulkIfEnt probe={.key=r->key,.kn=r->klen};
        BulkIfEnt *hit=bsearch(&probe,b->ifm,b->nifm,sizeof(*b->ifm),bulk_ifent_order);
        if(hit){__atomic_store_n(&hit->used,1,__ATOMIC_RELAXED);ifs=hit->ifs;ife=hit->ife;}
    }
    if(ifs&&bulk_row_if(b,r,ifs,ife))return -1;
    if(bulk_classify(b,sc,r,invalid,0,bulk_row_is_json(r)))return -1;
    *pp=p;
    return 0;
}
/* One walk over the records text: validates it and collects the rows. */
static int bulk_json_records(BulkRows *b,const char *text,size_t len,const Schema *sc,
    const BulkShared *x,QueryDeadline *dl){
    if(!len)return bulk_fail(EINVAL);
    const char *end=text+len,*p=bulk_ws(text,end);
    if(p>=end||(*p!='{'&&*p!='['))return bulk_fail(EINVAL);
    int dict=*p=='{';char close=dict?'}':']';
    p=bulk_ws(p+1,end);
    while(p>=end||*p!=close){
        if((b->count&1023)==0&&query_deadline_passed(dl))return bulk_fail(ETIMEDOUT);
        if(bulk_json_record(b,&p,end,dict,sc,x))return -1;

        p=bulk_ws(p,end);
        if(p>=end)return bulk_fail(EINVAL);
        if(*p==close)break;
        if(*p!=',')return bulk_fail(EINVAL);
        p=bulk_ws(p+1,end);
        /* A trailing comma fails in the next record's walk; in an object form it
         * must not be read as the closing bracket. */
        if(p>=end||*p==close)return bulk_fail(EINVAL);
    }
    if(bulk_ws(p+1,end)!=end)return bulk_fail(EINVAL);
    return 0;
}

/* ---- per-row `if`, compiled on the pool --------------------------------------------------- */
typedef struct {
    BulkRows *b;const TypedSchema *ts;size_t from,to;const QueryDeadline *dl;int error;
} BulkIfTask;
/* Compile the `if` spans of rows [from,to); 0 or an errno value. */
static int bulk_if_range(BulkRows *b,const TypedSchema *ts,size_t from,size_t to,const QueryDeadline *dl){
    for(size_t i=from;i<to;i++){
        BulkRowExtra *e=b->rows[i].extra;
        if(!e||!e->ifs)continue;
        if(query_deadline_passed(dl))return ETIMEDOUT;
        size_t il=(size_t)(e->ife-e->ifs);
        char *ibuf=bulk_copy_b(b,e->ifs,il);
        if(!ibuf)return errno?errno:ENOMEM;
        char cerr[256];cerr[0]=0;
        CriteriaNode *tree=cas_prepare_tree(ibuf,(TypedSchema*)ts,1,cerr,sizeof(cerr));
        free(ibuf);bulk_release(b->mem,il+1);
        if(!tree&&cerr[0])e->ctext="invalid if condition";
        else if(tree){e->cas=tree;e->cas_charge=BULK_CAS_CHARGE+8*il;}
    }
    return 0;
}
static void *bulk_if_worker(void *raw){
    BulkIfTask *t=raw;
    int pooled=parallel_in_pool_worker();   /* the request thread (single chunk) keeps exact shared accounting */
    BulkAcct prev=t_bulk_acct;
    if(pooled)t_bulk_acct=(BulkAcct){t->b->mem,0};
    t->error=bulk_if_range(t->b,t->ts,t->from,t->to,t->dl);
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
static int bulk_compile_ifs(BulkRows *b,const TypedSchema *ts,const QueryDeadline *dl){
    size_t n=b->count;
    /* Chunks: bounded task count; below 4096 records everything runs inline as one chunk. */
    size_t chunk=n<4096?n:(n+63)/64;if(chunk<2048&&n>=4096)chunk=2048;
    size_t ntasks=(n+chunk-1)/chunk;
    BulkIfTask *tasks=malloc(ntasks*sizeof(*tasks));
    if(!tasks)return bulk_fail(ENOMEM);
    for(size_t k=0;k<ntasks;k++)
        tasks[k]=(BulkIfTask){b,ts,k*chunk,(k+1)*chunk<n?(k+1)*chunk:n,dl,0};
    if(ntasks==1)bulk_if_worker(&tasks[0]);
    else parallel_for(bulk_if_worker,tasks,(int)ntasks,sizeof(*tasks));
    int error=0;
    for(size_t k=0;k<ntasks&&!error;k++)error=tasks[k].error;
    free(tasks);
    return error?bulk_fail(error):0;
}
/* Report marked rows in input order and close the gaps they leave. Runs only when a
 * row is bad or carries a condition. */
static int bulk_settle(BulkRows *b,const Schema *sc){
    size_t kept=0;
    for(size_t i=0;i<b->count;i++){
        BulkRow *r=&b->rows[i];
        BulkRowExtra *e=r->extra;
        size_t charge=e&&e->cas?e->cas_charge:0;
        if(charge){
            if(bulk_take(b->mem,charge))return bulk_fail(ENOMEM);
            r->flags|=BULK_F_CAS_TAKEN;
        }
        const char *ctext=e?e->ctext:NULL;
        if(r->why||ctext){
            int rc=r->why?bulk_reject(b,sc,r->why,r->ordinal,r->key,r->klen):
                bulk_reject_text(b,sc,ctext,r->ordinal,r->key,r->klen);
            if(rc)return -1;
            if(charge)bulk_release(b->mem,charge);
            if(e){
                free_criteria_tree(e->cas);free(e);
                bulk_release(b->mem,sizeof(*e));
            }
            memset(r,0,sizeof(*r));
            continue;
        }
        if(e){e->ifs=e->ife=NULL;bulk_maybe_free_extra(r,b->mem);}
        if(kept!=i){b->rows[kept]=*r;memset(r,0,sizeof(*r));}
        kept++;
    }
    b->count=kept;
    return 0;
}

/* ---- preparation on the compute pool -------------------------------------------------------
 * Large inputs are cut into chunks that run the same row functions as above. */
#ifndef BULK_CHUNK_MIN
#define BULK_CHUNK_MIN (256u*1024u)
#endif
#define BULK_RANGES 64
size_t g_typed_bulk_parallel_min_bytes=2048u*1024u;
/* Large bulk requests preparing now.  Only one that starts alone uses the pool:
 * with several at once the cores are already busy and splitting only adds work.
 * Small requests are not counted, so they cannot hold a large one back. */
_Atomic int g_typed_bulk_preparing;
static void bulk_prep_end(int *held){
    if(*held){atomic_fetch_sub(&g_typed_bulk_preparing,1);*held=0;}
}
#ifdef TEST_BUILD
size_t g_typed_bulk_chunk_bytes=0;
_Atomic size_t g_shard_test_bulk_par_parses;
_Atomic size_t g_shard_test_bulk_turns;
_Atomic int g_shard_test_bulk_worker_expire;
_Atomic int g_shard_test_bulk_gate_expire;
_Atomic int g_shard_test_bulk_hold;
static const QueryDeadline bulk_test_gone={0,1,0};
#endif
int bulk_write_gate_expired(const QueryDeadline *d){
    if(!d||!d->timeout_ms)return 0;
#ifdef TEST_BUILD
    if(atomic_load(&g_shard_test_bulk_gate_expire))return 1;
#endif
    return query_deadline_passed(d);
}
/* Whether an input of `len` bytes is big enough to take a turn on the pool. */
static int bulk_large(size_t len){
#ifdef TEST_BUILD
    if(g_typed_bulk_chunk_bytes)return 1;
#endif
    return len>=g_typed_bulk_parallel_min_bytes;
}
/* Chunk size for an input of `len` bytes; 0 = prepare on this thread. */
static size_t bulk_chunk_bytes(size_t len,int alone){
    if(!alone||parallel_in_pool_worker())return 0;
#ifdef TEST_BUILD
    if(g_typed_bulk_chunk_bytes)return g_typed_bulk_chunk_bytes;
#endif
    if(!bulk_large(len)||parallel_pool_size()<3)return 0;
    size_t chunk=len/BULK_RANGES+1;
    return chunk<BULK_CHUNK_MIN?BULK_CHUNK_MIN:chunk;
}
typedef struct {
    BulkRows tb;               /* this task's rows, arena and counts */
    const char *from,*stop,*end;
    size_t nrec,first;int last,dict;
    const Schema *sc;const TypedSchema *ts;const BulkShared *x;const QueryDeadline *dl;
    _Atomic int *halt;int error;
} BulkParseTask;
/* Cut the text into chunks of whole records, tracking only strings and depth:
 * right for as long as the text is valid, and the first chunk that is not
 * reports it. -1 with errno. */
static int bulk_json_split(const char *text,size_t len,size_t target,BulkParseTask **out,
    size_t *ntask,size_t *total){
    *out=NULL;*ntask=0;*total=0;
    if(!len)return bulk_fail(EINVAL);
    const char *end=text+len,*p=bulk_ws(text,end);
    if(p>=end||(*p!='{'&&*p!='['))return bulk_fail(EINVAL);
    int dict=*p=='{';char close=dict?'}':']';
    p++;
    const char *q=bulk_ws(p,end);
    if(q<end&&*q==close)return bulk_ws(q+1,end)==end?0:bulk_fail(EINVAL);
    size_t cap=len/target+2;
    BulkParseTask *t=calloc(cap,sizeof(*t));
    if(!t)return bulk_fail(ENOMEM);
    size_t n=0,records=0,depth=1;int string=0;
    const char *from=p,*stop=NULL;
    for(;p<end;p++){
        char c=*p;
        if(string){
            if(c=='\\')p++;
            else if(c=='"')string=0;
        }else if(c=='"')string=1;
        else if(c=='{'||c=='[')depth++;
        else if(c=='}'||c==']'){if(!--depth){stop=p;break;}}
        else if(c==','&&depth==1){
            records++;
            if((size_t)(p+1-from)>=target&&n+1<cap){
                t[n++]=(BulkParseTask){.from=from,.stop=p+1,.end=end,.nrec=records,.dict=dict};
                from=p+1;records=0;
            }
        }
    }
    if(!stop||*stop!=close||bulk_ws(stop+1,end)!=end){free(t);return bulk_fail(EINVAL);}
    t[n++]=(BulkParseTask){.from=from,.stop=stop,.end=end,.nrec=records+1,.last=1,.dict=dict};
    for(size_t k=0;k<n;k++){t[k].first=*total;*total+=t[k].nrec;}
    *out=t;*ntask=n;
    return 0;
}
/* A chunk holds exactly its counted records and ends where it was cut. */
static void *bulk_json_worker(void *raw){
    BulkParseTask *t=raw;
    int pooled=parallel_in_pool_worker();
    BulkAcct prev=t_bulk_acct;
    if(pooled)t_bulk_acct=(BulkAcct){t->tb.mem,0};
#ifdef TEST_BUILD
    if(atomic_load(&g_shard_test_bulk_worker_expire))t->dl=&bulk_test_gone;
#endif
    const char *p=t->from;
    for(size_t i=0;i<t->nrec&&!t->error;i++){
        if((i&1023)==0){
            if(atomic_load_explicit(t->halt,memory_order_relaxed))break;
            if(query_deadline_passed(t->dl)){t->error=ETIMEDOUT;break;}
        }
        p=bulk_ws(p,t->end);
        errno=0;
        if(p>=t->stop){t->error=EINVAL;break;}
        if(bulk_json_record(&t->tb,&p,t->end,t->dict,t->sc,t->x)){t->error=errno?errno:EINVAL;break;}
        p=bulk_ws(p,t->end);
        if(i+1<t->nrec){
            if(p>=t->stop||*p!=',')t->error=EINVAL;else p++;
        }else if(t->last?p!=t->stop:(p+1!=t->stop||*p!=','))t->error=EINVAL;
    }
    if(!t->error&&t->tb.nif&&!atomic_load_explicit(t->halt,memory_order_relaxed))
        t->error=bulk_if_range(&t->tb,t->ts,0,t->tb.count,t->dl);
    if(t->error)atomic_store_explicit(t->halt,1,memory_order_relaxed);
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
/* Join a task's key arena to the request's; bulk_free releases it. */
static void bulk_arena_join(BulkRows *b,BulkRows *t){
    if(!t->arena)return;
    BulkBlock *tail=t->arena;
    while(tail->next)tail=tail->next;
    tail->next=b->arena;b->arena=t->arena;t->arena=NULL;
}
/* A syntax error that a chunk reached outranks memory and timeout errors. Those
 * set `halt`, so other chunks may stop before reaching theirs. */
static int bulk_task_error(int so_far,int error){
    return !error?so_far:!so_far||error==EINVAL?error:so_far;
}
static void bulk_task_totals(BulkRows *b,BulkRows *t){
    b->bad+=t->bad;b->nif+=t->nif;b->missing+=t->missing;
    bulk_arena_join(b,t);
}
static void bulk_task_init(BulkRows *b,BulkRows *t){
    *t=(BulkRows){.mem=b->mem,.update=b->update,.ifm=b->ifm,.nifm=b->nifm};
}
static int bulk_json_parallel(BulkRows *b,const char *text,size_t len,size_t target,const Schema *sc,
    const TypedSchema *ts,const BulkShared *x,QueryDeadline *dl){
    BulkParseTask *t;size_t n,total;
    if(bulk_json_split(text,len,target,&t,&n,&total))return -1;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bulk_par_parses,1);
#endif
    if(!n)return 0;
    b->ranges=n<BULK_RANGES?(int)n:BULK_RANGES;
    if(total>=UINT32_MAX||total>SIZE_MAX/sizeof(*b->rows)){free(t);return bulk_fail(EOVERFLOW);}
    if(bulk_take(b->mem,total*sizeof(*b->rows))){free(t);return -1;}
    /* Zeroed and counted before the workers start, so bulk_free cleans up
     * whatever they filled. */
    b->rows=calloc(total,sizeof(*b->rows));
    if(!b->rows){bulk_release(b->mem,total*sizeof(*b->rows));free(t);return bulk_fail(ENOMEM);}
    b->count=b->cap=b->seen=total;
    _Atomic int halt;atomic_init(&halt,0);
    for(size_t k=0;k<n;k++){
        bulk_task_init(b,&t[k].tb);
        t[k].tb.rows=b->rows+t[k].first;t[k].tb.cap=t[k].nrec;t[k].tb.base=t[k].first;
        t[k].sc=sc;t[k].ts=ts;t[k].x=x;t[k].dl=dl;t[k].halt=&halt;
    }
    parallel_for(bulk_json_worker,t,(int)n,sizeof(*t));
    int error=0;
    for(size_t k=0;k<n;k++){bulk_task_totals(b,&t[k].tb);error=bulk_task_error(error,t[k].error);}
    free(t);
    return error?bulk_fail(error):0;
}
static int bulk_json(BulkRows *b,const char *text,size_t len,const Schema *sc,const TypedSchema *ts,
    const BulkShared *x,QueryDeadline *dl){
#ifdef TEST_BUILD
    size_t scan_base=atomic_load(&b->mem->used);
#endif
    size_t target=bulk_chunk_bytes(len,b->alone);
    if(target){
        if(bulk_json_parallel(b,text,len,target,sc,ts,x,dl))return -1;
    }else{
        if(bulk_json_records(b,text,len,sc,x,dl))return -1;
        bulk_rows_shrink(b);
    }
#ifdef TEST_BUILD
    atomic_store(&g_shard_test_bulk_scan_charge,atomic_load(&b->mem->used)-scan_base);
    atomic_store(&g_shard_test_bulk_parsed_charge,atomic_load(&b->mem->used)-scan_base);
#endif
    if(!target&&b->nif&&bulk_compile_ifs(b,ts,dl))return -1;
    if((b->bad||b->nif)&&bulk_settle(b,sc))return -1;
    return 0;
}
/* The lines starting in [from,len). */
static int bulk_lines(BulkRows *b,const char *data,size_t from,size_t len,
    const Schema *sc,char delimiter,const BulkShared *x,const QueryDeadline *dl){
    size_t at=from,lines=0;
    while(at<len){
        if((lines++&1023)==0&&query_deadline_passed(dl))return bulk_fail(ETIMEDOUT);
        size_t start=at;int control=0;
        while(at<len){
            unsigned char c=(unsigned char)data[at];
            if(c==(unsigned char)delimiter||c=='\n'||c=='\r')break;
            if(c<0x20)control=1;
            at++;
        }
        size_t key_end=at;
        while(at<len&&data[at]!='\n'&&data[at]!='\r')at++;
        size_t end=at;
        if(at<len&&data[at]=='\r')at++;
        if(at<len&&data[at]=='\n')at++;
        if(end==start)continue;
        /* A key alone is not a positional record: bulk-update skips it; insert
         * counts it as a row error (`too few cells`). */
        int key_only=key_end==end;
        if(key_only&&b->update)continue;
        size_t klen=key_end-start;
        BulkRow *r=bulk_row_new(b,x);
        if(!r)return -1;
        /* Update keys are copied: the CSV source is the user's file, mapped shared. */
        r->key=b->update?bulk_arena(b,data+start,klen):(char*)(data+start);
        if(!r->key)return -1;
        r->klen=klen;
        if(!key_only){
            r->line=data+key_end+1;r->line_len=(size_t)((data+end)-r->line);
            bulk_row_set_kind(r,BULK_INPUT_LINE);
        }
        if(bulk_classify(b,sc,r,!b->update&&control,key_only,!key_only))return -1;
    }
    return 0;
}
typedef struct {
    BulkRows tb;const char *data;size_t from,to,first;
    const Schema *sc;char delimiter;const BulkShared *x;const QueryDeadline *dl;
    BulkRow *into;int error;
} BulkLineTask;
static void *bulk_line_worker(void *raw){
    BulkLineTask *t=raw;
    int pooled=parallel_in_pool_worker();
    BulkAcct prev=t_bulk_acct;
    if(pooled)t_bulk_acct=(BulkAcct){t->tb.mem,0};
#ifdef TEST_BUILD
    if(atomic_load(&g_shard_test_bulk_worker_expire))t->dl=&bulk_test_gone;
#endif
    errno=0;
    if(bulk_lines(&t->tb,t->data,t->from,t->to,t->sc,t->delimiter,t->x,t->dl))
        t->error=errno?errno:ENOMEM;
    else bulk_rows_shrink(&t->tb);
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
static void bulk_line_release(BulkLineTask *t){
    bulk_release(t->tb.mem,t->tb.cap*sizeof(*t->tb.rows));
    free(t->tb.rows);t->tb.rows=NULL;t->tb.count=t->tb.cap=0;
}
static void *bulk_line_copy(void *raw){
    BulkLineTask *t=raw;
    for(size_t i=0;i<t->tb.count;i++){
        t->into[i]=t->tb.rows[i];
        t->into[i].ordinal=(uint32_t)(t->first+i);
    }
    bulk_line_release(t);
    return NULL;
}
static int bulk_delimited_parallel(BulkRows *b,const char *data,size_t len,size_t target,
    const Schema *sc,char delimiter,const BulkShared *x,QueryDeadline *dl){
    size_t cap=len/target+2,n=0;
    BulkLineTask *t=calloc(cap,sizeof(*t));
    if(!t)return bulk_fail(ENOMEM);
    /* Cut just after a line end; a "\r\n" cut in two leaves a blank line, which
     * is skipped anyway. */
    for(size_t from=0;from<len;){
        size_t to=len-from>target?from+target:len;
        while(to<len&&data[to-1]!='\n'&&data[to-1]!='\r')to++;
        bulk_task_init(b,&t[n].tb);
        t[n].data=data;t[n].from=from;t[n].to=to;t[n].sc=sc;t[n].delimiter=delimiter;t[n].x=x;t[n].dl=dl;
        n++;from=to;
    }
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_bulk_par_parses,1);
#endif
    b->ranges=n<BULK_RANGES?(int)n:BULK_RANGES;
    parallel_for(bulk_line_worker,t,(int)n,sizeof(*t));
    int error=0;size_t total=0;
    for(size_t k=0;k<n;k++){
        t[k].first=total;total+=t[k].tb.count;
        bulk_task_totals(b,&t[k].tb);error=bulk_task_error(error,t[k].error);
    }
    if(!error&&total>=UINT32_MAX)error=EOVERFLOW;
    if(!error&&total){
        if(bulk_take(b->mem,total*sizeof(*b->rows)))error=errno;
        else if(!(b->rows=malloc(total*sizeof(*b->rows)))){
            bulk_release(b->mem,total*sizeof(*b->rows));error=ENOMEM;
        }
    }
    if(!error&&total){
        b->count=b->cap=b->seen=total;
        for(size_t k=0;k<n;k++)t[k].into=b->rows+t[k].first;
        parallel_for(bulk_line_copy,t,(int)n,sizeof(*t));
    }else for(size_t k=0;k<n;k++)bulk_line_release(&t[k]);
    free(t);
    return error?bulk_fail(error):0;
}
static int bulk_delimited(BulkRows *b,const char *data,size_t len,
    const Schema *sc,char delimiter,const BulkShared *x,QueryDeadline *dl){
    if(!len||!delimiter||delimiter=='\n'||delimiter=='\r')return bulk_fail(EINVAL);
    size_t target=bulk_chunk_bytes(len,b->alone);
    if(target){
        if(bulk_delimited_parallel(b,data,len,target,sc,delimiter,x,dl))return -1;
    }else{
        if(bulk_lines(b,data,0,len,sc,delimiter,x,dl))return -1;
        bulk_rows_shrink(b);
    }
    if(b->bad&&bulk_settle(b,sc))return -1;
    return 0;
}
/* Immutable row pointer remains valid through synchronous join. */
typedef struct {BulkRow *row;} BulkCell;
/* Keep the constructor's text for the error group. Allocated only for failed
 * rows; a failed allocation keeps the cause code and falls back to a fixed text. */
/* Length of s without a trailing incomplete UTF-8 sequence (the constructor
 * truncates its message at its buffer size). */
static size_t bulk_utf8_len(const char *s){
    size_t n=strlen(s),i=n;
    while(i>0&&n-i<4&&((unsigned char)s[i-1]&0xC0)==0x80)i--;   /* continuation bytes */
    if(i==0)return n;
    unsigned char lead=(unsigned char)s[i-1];size_t need=lead>=0xF0?4:lead>=0xE0?3:lead>=0xC0?2:1;
    return (lead>=0xC0&&n-(i-1)<need)?i-1:n;
}
static BulkRowExtra *bulk_row_extra(BulkRow *r,BulkMemory *mem){
    if(r->extra)return r->extra;
    if(bulk_take(mem,sizeof(*r->extra)))return NULL;
    r->extra=calloc(1,sizeof(*r->extra));
    if(!r->extra){bulk_release(mem,sizeof(*r->extra));return NULL;}
    return r->extra;
}
static void bulk_maybe_free_extra(BulkRow *r,BulkMemory *mem){
    BulkRowExtra *e=r->extra;
    if(!e)return;
    if(!e->cas&&!e->errtext&&!e->ifs&&!e->ctext&&!e->cas_charge){
        r->extra=NULL;free(e);
        bulk_release(mem,sizeof(*e));
    }
}
static void bulk_set_errtext(BulkRow *r,const char *text){
    BulkMemory *mem=r->x?r->x->memory:NULL;
    if(!mem)return;
    size_t n=bulk_utf8_len(text)+1;
    if(bulk_take(mem,n))return;
    char *c=malloc(n);
    if(!c){bulk_release(mem,n);return;}
    memcpy(c,text,n-1);c[n-1]=0;
    BulkRowExtra *e=bulk_row_extra(r,mem);
    if(!e){free(c);bulk_release(mem,n);return;}
    e->errtext=c;
}
static void bulk_clear_errtext(BulkRow *r){
    BulkMemory *mem=r->x?r->x->memory:NULL;
    if(r->extra&&r->extra->errtext){
        if(mem)bulk_release(mem,strlen(r->extra->errtext)+1);
        free(r->extra->errtext);r->extra->errtext=NULL;
    }
    if(mem)bulk_maybe_free_extra(r,mem);
}
/* Re-check of the matched criteria and `if` conditions against the locked OLD
 * record (criteria update and per-record/top-level `if`). Returns 0 with *skip
 * set when a condition does not hold, or an errno for an evaluation failure. */
static int bulk_recheck(const BulkRow *r,const SlotcaskOldRecord *old,int *skip){
    const BulkShared *x=r->x;*skip=0;
    if(x->crit){
        int m=0;
        if(criteria_match_tree_checked(old->value,old->vlen,x->crit,x->crit_fs,old->hdr2,&m))return errno?errno:EILSEQ;
        if(!m){*skip=1;return 0;}
    }
    CriteriaNode *trees[2]={x->cas,r->extra?r->extra->cas:NULL};
    for(int i=0;i<2;i++)if(trees[i]){
        int m=cas_match_tree_checked(old->value,old->vlen,trees[i],x->cas_fs,old->hdr2);
        if(m<0)return errno?errno:EILSEQ;
        if(!m){*skip=1;return 0;}
    }
    return 0;
}
static int bulk_schema_const(const TypedSchema *ts,size_t *out){
    size_t base=(size_t)ts->packed.prefix+ts->packed.directory;
    for(int i=0;i<ts->nfields;i++){
        const TypedField *f=&ts->fields[i];size_t extra=0;
        if(ts->packed.fields[i].kind==PKR_FIXED)extra=ts->packed.fields[i].width;
        if(f->default_kind==DK_LITERAL)extra+=strlen(f->default_val);
        else if(f->default_kind==DK_RANDOM)extra+=2*(size_t)strtoul(f->default_val,NULL,10);
        else if(f->default_kind!=DK_NONE)extra+=256;
        if(extra>SIZE_MAX-base)return -1;
        base+=extra;
    }
    *out=base;return 0;
}
static int bulk_build(const SlotcaskOldRecord *old,const BulkCell *cell,size_t *out_len){
    BulkRow *r=cell->row;
    BulkMemory *mem=r->x->memory;
    const char *jtext=bulk_row_json_text(r);
    const char *ltext=bulk_row_line_text(r);
    free(r->owned);r->owned=NULL;r->error=0;r->why=0;bulk_clear_errtext(r);
#ifdef TEST_BUILD
    if(r->ordinal<64){
        unsigned long long bit=1ull<<r->ordinal;
        if(atomic_fetch_and(&g_shard_test_bulk_build_enomem_mask,~bit)&bit){r->error=ENOMEM;return -1;}
    }
#endif
    const char *patch=jtext?jtext:r->x->patch;   /* one effective patch for size and branch */
    size_t source=jtext?r->line_len:patch?r->x->patch_len:(ltext?r->line_len:0);
    if(r->x->base_bad){r->error=EOVERFLOW;return -1;}
    size_t base=r->x->base_const;
    if(old&&old->vlen>SIZE_MAX-base){r->error=EOVERFLOW;return -1;}
    if(old)base+=old->vlen;
    if(source>SIZE_MAX-base){r->error=EOVERFLOW;return -1;}base+=source;
    if(base>(SIZE_MAX-4096)/8){r->error=EOVERFLOW;return -1;}
    size_t reservation=8*base+4096;
    if(bulk_take(mem,reservation)){r->error=ENOMEM;return -1;}
    size_t held=reservation;
    TypedRowView view;
    if(old&&typed_row_open(r->x->ts,old->value,old->vlen,old->hdr2,&view)){
        r->error=EILSEQ;bulk_release(mem,held);return -1;
    }
    size_t len=0;int rc;char eb[288];eb[0]=0;
    unsigned prep=TYPED_PREP_STRICT|r->x->prep|
        (jtext||(patch&&r->x->patch_valid)?TYPED_PREP_VALIDATED:0);
    int is_update=r->x->update;
    if(is_update&&!old){r->error=EILSEQ;bulk_release(mem,held);return -1;}
    if(is_update){
        int skip=0,e=bulk_recheck(r,old,&skip);
        if(e){
            r->error=e;r->why=W_CTOR;bulk_set_errtext(r,"typed condition evaluation failed");
            bulk_release(mem,held);return -1;
        }
        if(skip){bulk_release(mem,held);return -1;}
    }
    if(patch){
        if(is_update)rc=typed_update_computed_alloc_span_ex(r->x->ts,old,patch,source,prep,&r->owned,&len,eb,sizeof(eb));
        else rc=typed_insert_alloc_span_ex(r->x->ts,old,patch,source,r->x->root,r->x->object,prep,&r->owned,&len,eb,sizeof(eb));
    }
    else{
        /* One pass splits the line into the live fields and counts the cells. */
        const TypedSchema *ts=r->x->ts;
        TypedInput inputs[MAX_FIELDS];memset(inputs,0,(size_t)ts->nfields*sizeof(inputs[0]));
        const char *at=ltext,*stop=ltext+r->line_len;size_t want=r->x->want,cells=0;int field=0;
        for(;;){
            const char *cut=at<stop?memchr(at,r->x->delimiter,(size_t)(stop-at)):NULL;
            size_t n=(size_t)((cut?cut:stop)-at);
            while(field<ts->nfields&&ts->fields[field].removed)field++;
            if(field<ts->nfields)inputs[field++]=(TypedInput){at,n,(uint8_t)(n!=0),0,0};
            cells++;
            if(!cut)break;
            at=cut+1;
        }
        /* An update may name fewer cells than there are fields; an insert may not. */
        if(cells>want||(!is_update&&cells!=want)){
            r->error=EINVAL;r->why=cells<want?W_FEW:W_MANY;
            bulk_release(mem,held);return -1;
        }
        if(is_update)rc=typed_update_alloc_ex(ts,old,inputs,1,prep,&r->owned,&len,eb,sizeof(eb));
        else rc=typed_insert_inputs_alloc_ex(ts,old,inputs,prep,r->x->root,r->x->object,&r->owned,&len,eb,sizeof(eb));
    }
    size_t physical=0;
    if(rc||len>(size_t)r->x->sc->max_value||
        pkr_record_fits(&r->x->ts->packed,len,r->klen,slotcask_seg_max_bytes(),&physical)!=DEC_OK||
        physical>(size_t)r->x->sc->slot_size){
        r->error=rc?(errno?errno:EINVAL):E2BIG;
        if(rc&&eb[0]){r->why=W_CTOR;bulk_set_errtext(r,eb);}
        free(r->owned);r->owned=NULL;bulk_release(mem,held);return -1;
    }
    if(typed_index_plan_check(r->x->index_plan,r->x->ts,r->owned,len,PKR_FLAGS)){
        r->error=errno?errno:EINVAL;r->why=W_CTOR;
        bulk_set_errtext(r,"indexed value exceeds the ordered-index key limit");free(r->owned);r->owned=NULL;
        bulk_release(mem,held);return -1;
    }
    if(len>held){r->error=EOVERFLOW;free(r->owned);r->owned=NULL;bulk_release(mem,held);return -1;}
    bulk_release(mem,held-len);
    *out_len=len;return 0;
}
static int bulk_value(const SlotcaskOldRecord *old,SlotcaskBulkRec *rec){
    BulkCell *cell=rec->user_ctx;BulkRow *r=cell->row;size_t len=0;
    if(bulk_build(old,cell,&len))return -1;
    rec->value=r->owned;rec->vlen=len;rec->hdr2=PKR_FLAGS;return 0;
}
#ifdef TEST_BUILD
/* Tests set this to force plain inserts through the in-window (value_compute) path. */
int g_typed_bulk_force_inwindow=0;
#endif
/* Plain-insert prebuild: every row's value is built here, before any shard lock, so the records ride
 * the batched P wave (parallel payload staging, one sync pass per file) instead of being staged and
 * synced per window after value_compute. Rows are independent; a failed row keeps its error. */
/* The record text is not needed once its value is built. */
static void bulk_prebuild_release_json(BulkRow *r){
    if(bulk_row_is_json(r)){r->json=NULL;bulk_row_set_kind(r,BULK_INPUT_NONE);}
}
static int bulk_prebuild_oom_error(int e){return e==ENOMEM||e==ENOBUFS;}
typedef struct {
    BulkRow *rows;size_t from,to;BulkMemory *memory;size_t failed,oom;
    uint32_t *counts;size_t per,splits;    /* NULL, or survivors per (row range, kf shard) */
} BulkPrebuild;
/* The row ranges the prebuild runs in; placement reuses them. */
static size_t bulk_prebuild_ranges(size_t count,size_t *per_out){
    size_t n=(count+2047)/2048;
    if(n>BULK_RANGES)n=BULK_RANGES;
    *per_out=n?(count+n-1)/n:0;
    return n;
}
static void bulk_prebuild_count(uint32_t *counts,size_t per,size_t splits,size_t i,const BulkRow *r){
    if(counts&&!r->error&&r->owned)counts[(i/per)*splits+r->shard]++;
}
static void *bulk_prebuild_worker(void *raw){
    BulkPrebuild *t=raw;
    int pooled=t->memory&&parallel_in_pool_worker();
    BulkAcct prev=t_bulk_acct;
    if(pooled)t_bulk_acct=(BulkAcct){t->memory,0};
    for(size_t i=t->from;i<t->to;i++){
        BulkRow *r=&t->rows[i];BulkCell cell={r};
        size_t built=0;
        (void)bulk_build(NULL,&cell,&built);
        if(!bulk_prebuild_oom_error(r->error)){
            bulk_prebuild_release_json(r);
            if(!r->error)r->vlen=built;
        }else t->oom++;
        if(r->error||!r->owned)t->failed++;
        bulk_prebuild_count(t->counts,t->per,t->splits,i,r);
    }
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
/* *failed_out: non-zero when some row has no value (the caller then corrects the
 * shard counts). */
static int bulk_prebuild_rows(BulkRow *rows,size_t count,size_t *failed_out,
    uint32_t *counts,size_t splits){
    *failed_out=0;
    size_t per=0,n=bulk_prebuild_ranges(count,&per);if(!n)return 0;
    BulkMemory *memory=rows[0].x?rows[0].x->memory:NULL;
    BulkPrebuild one={rows,0,count,memory,0,0,counts,per,splits},*tasks=NULL;
    size_t used=1;
    if(n>1)tasks=calloc(n,sizeof(*tasks));
    if(!tasks)bulk_prebuild_worker(&one);
    else{
        used=0;
        for(size_t k=0;k<n;k++){
            size_t from=k*per;if(from>=count)break;
            size_t to=from+per;if(to>count)to=count;
            tasks[used++]=(BulkPrebuild){rows,from,to,memory,0,0,counts,per,splits};
        }
        parallel_for(bulk_prebuild_worker,tasks,(int)used,sizeof(*tasks));
    }
    size_t failed=0,oom=0;
    for(size_t k=0;k<used;k++){failed+=(tasks?tasks:&one)[k].failed;oom+=(tasks?tasks:&one)[k].oom;}
    free(tasks);
    *failed_out=failed;
    /* Retry memory-failed rows one at a time, with the bridge reserve still
     * held.  A row that still fails becomes the whole-request ENOMEM failure. */
    for(size_t i=0;oom&&i<count;i++){
        BulkRow *r=&rows[i];
        if(!bulk_prebuild_oom_error(r->error))continue;
        BulkCell cell={r};
        size_t built=0;
        (void)bulk_build(NULL,&cell,&built);
        int still=r->error&&bulk_prebuild_oom_error(r->error);
        bulk_prebuild_release_json(r);
        if(still){errno=ENOMEM;return -1;}
        if(!r->error)r->vlen=built;
        bulk_prebuild_count(counts,per,splits,i,r);
    }
    return 0;
}
/* Emit keys as length-delimited JSON without a post-write allocation whose
 * failure could erase the error's identity. Values are never rendered here. */
static void bulk_quote(const char *s,size_t n){
    OUT("\"");
    for(size_t i=0;i<n;i++){
        unsigned char c=(unsigned char)s[i];
        if(c=='"'||c=='\\')OUT("\\%c",c);
        else if(c<32)OUT("\\u%04x",(unsigned)c);
        else OUT("%c",c);
    }
    OUT("\"");
}
/* Open-addressed table of key numbers (rows first, then rejected update keys). */
typedef struct {_Atomic uint32_t *slot;size_t mask,bytes;int shared;} BulkDups;   /* shared: pool tasks add at once */
static int bulk_dups_init(BulkRows *b,BulkDups *d,size_t keys){
    size_t cap=64;
    while(cap<keys*2){if(cap>SIZE_MAX/8)return bulk_fail(EOVERFLOW);cap<<=1;}
    if(keys>=UINT32_MAX||cap>SIZE_MAX/sizeof(*d->slot))return bulk_fail(EOVERFLOW);
    if(bulk_take(b->mem,cap*sizeof(*d->slot)))return -1;
    d->slot=calloc(cap,sizeof(*d->slot));
    if(!d->slot){bulk_release(b->mem,cap*sizeof(*d->slot));return bulk_fail(ENOMEM);}
    d->mask=cap-1;d->bytes=cap*sizeof(*d->slot);
    return 0;
}
static void bulk_dups_free(BulkRows *b,BulkDups *d){
    if(d->slot){bulk_release(b->mem,d->bytes);free(d->slot);d->slot=NULL;}
}
static void bulk_dups_key(const BulkRows *b,size_t n,const char **key,size_t *len){
    if(n<b->count){*key=b->rows[n].key;*len=b->rows[n].klen;}
    else{*key=b->urej[n-b->count].key;*len=b->urej[n-b->count].klen;}
}
/* Adds key number `n`; -1 with EEXIST when an equal key is already there. */
static int bulk_dups_add(const BulkRows *b,BulkDups *d,size_t n,const uint8_t hash[16]){
    const char *key,*other;size_t len,olen;
    bulk_dups_key(b,n,&key,&len);
    uint64_t h;memcpy(&h,hash,sizeof(h));
    for(size_t j=(size_t)h&d->mask;;j=(j+1)&d->mask){
        uint32_t e=atomic_load_explicit(&d->slot[j],memory_order_acquire);
        /* Claim an empty slot; a lost race leaves the winner in `e`. Alone, a
         * plain store does: a locked one per row is measurably slower. */
        if(!e&&!d->shared){atomic_store_explicit(&d->slot[j],(uint32_t)(n+1),memory_order_relaxed);return 0;}
        if(!e&&atomic_compare_exchange_strong_explicit(&d->slot[j],&e,(uint32_t)(n+1),
                memory_order_release,memory_order_acquire))return 0;
        bulk_dups_key(b,e-1,&other,&olen);
        if(olen==len&&!memcmp(other,key,len))return bulk_fail(EEXIST);
    }
}
/* One range of rows: finish each key, check it for duplicates, count its shard
 * and fold its hash into the index mask. */
typedef struct {
    BulkRows *b;const Schema *sc;BulkDups *d;
    size_t from,to,width,missing;
    uint32_t *shard_n;                 /* this task's rows per kf shard */
    uint64_t touched,full;int want,convert,error;
    /* generated keys: numbers follow input order */
    char *keys;const uint8_t *uuids;long long sequence;size_t generated;int dry;
} BulkNorm;
static void bulk_norm_count(BulkNorm *t,const BulkRow *r){
    t->shard_n[r->shard]++;
    if(t->want&&t->touched!=t->full&&t->touched!=UINT64_MAX)
        t->touched=typed_bulk_index_touched_mask_add(t->sc,t->touched,r->hash);
}
static void *bulk_norm_supplied(void *raw){
    BulkNorm *t=raw;BulkRows *b=t->b;
    for(size_t i=t->from;i<t->to;i++){
        BulkRow *r=&b->rows[i];
        if(!r->klen){t->missing++;continue;}   /* generated below */
        if(t->convert){                        /* serial only: the key goes in the arena */
            uint8_t bytes[16];
            if(bulk_auto_key(t->sc,r->key,r->klen,bytes)){t->error=EINVAL;break;}
            char *key=bulk_arena(b,bytes,t->width);
            if(!key){t->error=errno?errno:ENOMEM;break;}
            bulk_row_key(r,key,t->width,t->sc->splits);
        }
        if(t->d->slot&&bulk_dups_add(b,t->d,i,r->hash)){t->error=errno;break;}
        bulk_norm_count(t,r);
    }
    return NULL;
}
static void *bulk_norm_generated(void *raw){
    BulkNorm *t=raw;BulkRows *b=t->b;
    size_t g=t->generated,width=t->width;
    for(size_t i=t->from;i<t->to;i++){
        BulkRow *r=&b->rows[i];
        if(r->klen)continue;
        uint8_t bytes[16];
        if(t->dry){
            uint64_t v=g;memset(bytes,0xFD,sizeof(bytes));
            for(size_t j=width;j-->width-8;){bytes[j]=(uint8_t)v;v>>=8;}
        }else if(t->uuids)memcpy(bytes,t->uuids+16*g,16);
        else{
            uint64_t v=(uint64_t)(t->sequence+(long long)g);
            for(int j=7;j>=0;j--){bytes[j]=(uint8_t)v;v>>=8;}
        }
        char *key=t->keys+width*g++;
        memcpy(key,bytes,width);
        r->flags|=BULK_F_GENERATED;
        bulk_row_key(r,key,width,t->sc->splits);
        if(t->d->slot&&!t->dry&&bulk_dups_add(b,t->d,i,r->hash)){t->error=errno;break;}
        bulk_norm_count(t,r);
    }
    return NULL;
}
static int bulk_norm_run(void *(*fn)(void *),BulkNorm *t,int n){
    if(n==1)fn(t);else parallel_for(fn,t,n,sizeof(*t));
    for(int k=0;k<n;k++)if(t[k].error)return bulk_fail(t[k].error);
    return 0;
}
/* Duplicate check over wire keys, for auto-key updates that have rejected rows:
 * those keys are not converted, so rows are compared before conversion. */
static int bulk_dups_wire(BulkRows *b,size_t usable){
    BulkDups d={0};
    if(b->count+usable<2)return 0;
    if(bulk_dups_init(b,&d,b->count+usable))return -1;
    int rc=0;
    for(size_t n=0;!rc&&n<b->count+b->nurej;n++){
        const char *key;size_t len;uint8_t hash[16];
        bulk_dups_key(b,n,&key,&len);
        if(!key||!len)continue;
        compute_hash_raw(key,len,hash);
        rc=bulk_dups_add(b,&d,n,hash);
    }
    int e=errno;bulk_dups_free(b,&d);errno=e;
    return rc;
}
/* Each row once: finish its key, check it for duplicates, count its shard and fold
 * its hash into the index mask (`*touched_out`, NULL when not wanted). */
static int bulk_normalize(BulkRows *b,const Schema *sc,const char *root,const char *object,int dry,
    uint64_t *touched_out){
    if(sc->auto_key!=AK_NONE&&sc->auto_key!=AK_UUID&&sc->auto_key!=AK_SEQ)return bulk_fail(EINVAL);
    size_t width=sc->auto_key==AK_UUID?16:8;
    size_t missing=b->missing;
    if(missing>INT_MAX)return bulk_fail(EOVERFLOW);
    if(sc->auto_key!=AK_NONE&&!b->stored&&b->count&&width>(size_t)sc->max_key)return bulk_fail(EINVAL);
    size_t splits=(size_t)sc->splits;
    if(bulk_take(b->mem,splits*sizeof(*b->shard_n)))return -1;
    b->shard_n=calloc(splits,sizeof(*b->shard_n));
    if(!b->shard_n)return bulk_fail(ENOMEM);
    uint64_t full=0;
    if(touched_out){
        int in=index_splits_for(sc->splits);
        full=in>=64?UINT64_MAX:in<1?UINT64_MAX:(UINT64_C(1)<<in)-1;
    }
    size_t usable=0;
    for(size_t i=0;i<b->nurej;i++)if(b->urej[i].key&&b->urej[i].klen)usable++;
    int convert=b->update&&!b->stored&&sc->auto_key!=AK_NONE;
    if(convert&&b->nurej&&bulk_dups_wire(b,usable))return -1;
    if(convert)usable=0;
    BulkDups d={0};
    size_t supplied=b->count-missing;
    if(!b->stored&&b->count+usable>1&&supplied+usable>0&&bulk_dups_init(b,&d,b->count+usable))return -1;
    /* Ranges for the pool, each with its own shard counts; if those do not fit
     * the budget, one range counts straight into the request's. */
    BulkNorm one,*t=&one;
    int n=convert||b->stored||b->count<2?1:b->ranges>1?b->ranges:1;
    size_t counts_bytes=n>1?(size_t)n*splits*sizeof(uint32_t):0;
    uint32_t *counts=NULL;
    if(n>1){
        BulkNorm *many=NULL;
        if(!bulk_take(b->mem,counts_bytes)){
            counts=calloc((size_t)n*splits,sizeof(*counts));
            many=calloc((size_t)n,sizeof(*many));
            if(!counts||!many){free(counts);free(many);bulk_release(b->mem,counts_bytes);counts=NULL;}
            else t=many;
        }
        if(t==&one){n=1;counts_bytes=0;}
    }
    d.shared=n>1;
    size_t per=(b->count+(size_t)n-1)/(size_t)n;
    for(int k=0;k<n;k++){
        size_t from=(size_t)k*per<b->count?(size_t)k*per:b->count;
        t[k]=(BulkNorm){.b=b,.sc=sc,.d=&d,.from=from,.to=b->count-from>per?from+per:b->count,
            .width=width,.shard_n=counts?counts+(size_t)k*splits:b->shard_n,
            .full=full,.want=touched_out!=NULL,.convert=convert,.dry=dry};
    }
    uint8_t *uuids=NULL;
    if(bulk_norm_run(bulk_norm_supplied,t,n))goto fail;
    for(size_t i=0;d.slot&&!convert&&i<b->nurej;i++){
        if(!b->urej[i].key||!b->urej[i].klen)continue;
        uint8_t hash[16];compute_hash_raw(b->urej[i].key,b->urej[i].klen,hash);
        if(bulk_dups_add(b,&d,b->count+i,hash))goto fail;
    }
    if(missing){
        /* Drawn only now, so a request refused above moves no generator. A dry run
         * moves none at all: omitted keys get unique in-memory placeholders (never
         * rendered), which take no part in OLD reads or duplicate checks. */
        long long sequence=0;
        if(!dry&&sc->auto_key==AK_UUID){
            if(missing>SIZE_MAX/16||bulk_take(b->mem,16*missing))goto fail;
            uuids=malloc(16*missing);
            if(!uuids){errno=ENOMEM;goto fail;}
            if(gen_uuid4_batch(uuids,(int)missing)){errno=EIO;goto fail;}
        }else if(!dry){
            sequence=seq_next_val_batch(root,object,sc->auto_key_seq_name,(int)missing);
            if(sequence<0||(uint64_t)sequence>(uint64_t)INT64_MAX-(missing-1)){errno=EIO;goto fail;}
        }
        char *keys=bulk_arena(b,NULL,width*missing);
        if(!keys)goto fail;
        size_t before=0;
        for(int k=0;k<n;k++){
            t[k].keys=keys;t[k].uuids=uuids;t[k].sequence=sequence;t[k].generated=before;
            before+=t[k].missing;
        }
        if(bulk_norm_run(bulk_norm_generated,t,n))goto fail;
        if(uuids){bulk_release(b->mem,16*missing);free(uuids);uuids=NULL;}
    }
    uint64_t touched=0;
    for(int k=0;k<n;k++)touched|=t[k].touched;
    if(counts){
        for(int k=0;k<n;k++)for(size_t sh=0;sh<splits;sh++)b->shard_n[sh]+=counts[(size_t)k*splits+sh];
        bulk_release(b->mem,counts_bytes);free(counts);free(t);
    }
    bulk_dups_free(b,&d);
    if(touched_out)*touched_out=touched?touched:UINT64_MAX;
    return 0;
fail:;
    int e=errno;bulk_dups_free(b,&d);free(uuids);
    if(counts){free(counts);free(t);}
    errno=e;
    return -1;
}
/* Fixed cause -> group text for a row that failed after parse. */
static const char *bulk_row_text(const BulkRow *r,int *why_out){
    int w=r->why;
    if(!w&&r->error){
        w=r->error==ENOMEM?W_NOMEM:r->error==EILSEQ?W_OLD:
          (r->error==E2BIG||r->error==EOVERFLOW)?W_BOUND:W_CTOR;
    }
    *why_out=w;
    if(w==W_CTOR)return r->extra&&r->extra->errtext?r->extra->errtext:"invalid record";
    return bulk_why_text[w];
}
/* Fill the error groups from rows that failed in/after the engine. Decode-time
 * rejects were noted at rejection time. Rows are in input order, so the capped
 * lists fill in input order. `errors` gates the walk: a clean request pays nothing. */
static void bulk_collect_groups(BulkRows *b,const Schema *sc,int dry,size_t errors){
    for(size_t i=0;errors&&i<b->count;i++){
        const BulkRow *r=&b->rows[i];
        if(!r->why&&!r->error)continue;
        int w;const char *text=bulk_row_text(r,&w);
        bulk_note(b,sc,1,text,(dry&&bulk_row_generated(r))?NULL:r->key,r->klen);
    }
}
static void bulk_groups_out(const BulkRows *b){
    if(!b->ngroups)return;
    OUT(",\"error_groups\":[");
    for(size_t g=0;g<b->ngroups;g++){
        const BulkErrGroup *e=&b->groups[g];
        OUT("%s{\"error\":",g?",":"");bulk_quote(e->text,strlen(e->text));
        OUT(",\"keys\":[");
        for(size_t k=0;k<e->n;k++){
            if(k)OUT(",");
            if(e->keys[k])bulk_quote(e->keys[k],strlen(e->keys[k]));else OUT("null");
        }
        OUT("]");if(e->more)OUT(",\"more\":%zu",e->more);
        OUT("}");
    }
    OUT("]");
    if(b->groups_truncated)OUT(",\"error_groups_truncated\":true");
}
static int bulk_insert_response(BulkRows *b,const Schema *sc,size_t inserted,size_t updated,
    size_t skipped,size_t errors){
    int keyfail=0;
    OUT("{\"inserted\":%zu",inserted);
    if(updated)OUT(",\"updated\":%zu",updated);
    if(skipped||errors)OUT(",\"skipped\":%zu",skipped);
    if(errors)OUT(",\"errors\":%zu,\"error\":\"some_records_dropped\"",errors);
    bulk_groups_out(b);
    if(sc->auto_key!=AK_NONE){
        /* One entry per input record: the wire key for rows that reached the
         * engine, null for records rejected before it (ordinals kept in
         * b->dropped), so keys[i] always belongs to input record i. This is
         * positional (documented). b->rows is in input order, so this walk
         * allocates nothing and cannot fail. */
        OUT(",\"keys\":[");
        size_t di=0,at=0;
        for(size_t ord=0;ord<b->seen;ord++){
            if(ord)OUT(",");
            if(di<b->ndropped&&b->dropped[di]==ord){OUT("null");di++;continue;}
            const BulkRow *r=&b->rows[at++];
            char wire[MAX_KEY_CEILING+1];
            int n=format_wire_key(sc,r->key,r->klen,wire,sizeof(wire));
            if(n<0){OUT("null");keyfail=1;continue;}   /* keep the reply well-formed */
            bulk_quote(wire,(size_t)n);
        }
        OUT("]");
    }
    OUT("}\n");FILE *out=g_out?g_out:stdout;
    return errors||keyfail||ferror(out)||fflush(out)?1:0;
}
static int bulk_dry_response(BulkRows *b,size_t would_insert,size_t would_update,
    size_t skipped,size_t errors){
    OUT("{\"dry_run\":true,\"would_insert\":%zu,\"would_update\":%zu,\"skipped\":%zu,\"errors\":%zu",
        would_insert,would_update,skipped,errors);
    if(errors)OUT(",\"error\":\"some_records_dropped\"");
    bulk_groups_out(b);
    OUT("}\n");FILE *out=g_out?g_out:stdout;
    return errors||ferror(out)||fflush(out)?1:0;
}

/* ---- update reply aggregation (one printer for every update form and chunk) ---- */
static void bulk_agg_err(BulkUpdAgg *g,const char *key,size_t klen,int is_null,const char *text){
    g->errors++;
    if(g->nerr>=BULK_UPD_ERRS)return;
    BulkUpdErr *e=&g->err[g->nerr];
    e->key=NULL;e->klen=klen;e->key_null=is_null;
    if(!is_null){e->key=malloc(klen+1);if(e->key){memcpy(e->key,key,klen);e->key[klen]=0;}else e->key_null=1;}
    e->text=strdup(text);   /* NULL on OOM; the printer falls back to a fixed text */
    g->nerr++;
}
void bulk_upd_agg_free(BulkUpdAgg *g){
    for(size_t i=0;i<g->nerr;i++){free(g->err[i].key);free(g->err[i].text);}
    for(size_t i=0;i<g->nna;i++)free(g->na[i]);
    memset(g,0,sizeof(*g));
}
void bulk_upd_agg_not_attempted(BulkUpdAgg *g,const Schema *sc,const char *key,size_t klen){
    g->not_attempted++;
    if(g->nna>=BULK_UPD_ERRS)return;
    char wire[MAX_KEY_CEILING+1];const char *src=key;size_t n=klen;
    if(sc&&sc->auto_key!=AK_NONE){
        int w=format_wire_key(sc,key,klen,wire,sizeof(wire));
        if(w<0)return;   /* binary bytes never reach the reply; counted only */
        src=wire;n=(size_t)w;
    }
    char *c=malloc(n+1);if(!c)return;
    memcpy(c,src,n);c[n]=0;g->na[g->nna++]=c;
}
/* Engine-time row error text (fixed cause text wins over an errno mapping). */
static const char *bulk_upd_text(const BulkRow *r){
    if(r->why==W_CTOR)return r->extra&&r->extra->errtext?r->extra->errtext:"invalid packed update";
    if(r->why)return bulk_why_text[r->why];
    return r->error==ENOMEM?"out of memory (index memory budget exceeded: reduce the request size or raise QUERY_BUFFER_MB)":r->error==EILSEQ?"invalid OLD record":
        r->error==E2BIG?"record exceeds storage bound":r->error==EIO?"bulk update failed":"invalid packed update";
}
/* Fold one run's parse-time rejects and engine rows into the aggregate, merged
 * by input ordinal. wire keys: auto-key objects are formatted. */
static void bulk_agg_collect(BulkUpdAgg *g,BulkRows *b,const Schema *sc,size_t errors){
    size_t u=0,i=0,n=errors?b->count:0;
    for(;;){
        while(i<n&&!b->rows[i].why&&!b->rows[i].error)i++;
        const BulkRow *row=i<n?&b->rows[i]:NULL;
        if(u>=b->nurej&&!row)return;
        if(u<b->nurej&&(!row||b->urej[u].ordinal<row->ordinal)){
            bulk_agg_err(g,b->urej[u].key,b->urej[u].klen,!b->urej[u].key,b->urej[u].text);u++;
            continue;
        }
        char wire[MAX_KEY_CEILING+1];const char *key=row->key;size_t kn=row->klen;int isnull=0;
        if(sc&&sc->auto_key!=AK_NONE){
            int w=format_wire_key(sc,row->key,row->klen,wire,sizeof(wire));
            if(w<0)isnull=1;else{key=wire;kn=(size_t)w;}
        }
        bulk_agg_err(g,key,kn,isnull,bulk_upd_text(row));
        i++;
    }
}
static void bulk_agg_errors_out(const BulkUpdAgg *g){
    if(g->nerr){
        OUT(",\"errors\":[");
        for(size_t i=0;i<g->nerr;i++){
            OUT("%s{\"key\":",i?",":"");
            if(g->err[i].key_null||!g->err[i].key)OUT("null");else bulk_quote(g->err[i].key,g->err[i].klen);
            const char *t=g->err[i].text?g->err[i].text:"invalid packed update";
            OUT(",\"error\":");bulk_quote(t,strlen(t));OUT("}");
        }
        OUT("],\"error_count\":%zu",g->errors);
        if(g->errors>g->nerr)OUT(",\"errors_more\":%zu",g->errors-g->nerr);
    }
}
static void bulk_agg_na_out(const BulkUpdAgg *g){
    if(!g->not_attempted)return;
    OUT(",\"not_attempted\":%zu",g->not_attempted);
    if(g->nna){
        OUT(",\"not_attempted_keys\":[");
        for(size_t i=0;i<g->nna;i++){if(i)OUT(",");bulk_quote(g->na[i],strlen(g->na[i]));}
        OUT("]");
        if(g->not_attempted>g->nna)OUT(",\"not_attempted_more\":%zu",g->not_attempted-g->nna);
    }
}
/* Prints the reply for any bulk-update form; returns the exit code. */
int bulk_upd_agg_print(const BulkUpdAgg *g){
    if(g->pending){
        OUT("{\"error\":\"durability outcome pending; do not retry blindly\"");
        OUT(",\"completed\":{\"matched\":%zu,\"updated\":%zu,\"skipped\":%zu}",g->matched,g->updated,g->skipped);
        bulk_agg_errors_out(g);
        if(g->pending_rows)OUT(",\"pending_rows\":%zu",g->pending_rows);
        bulk_agg_na_out(g);
        OUT("}\n");return 1;
    }
    if(g->dry)OUT("{\"dry_run\":true,\"matched\":%zu,\"would_update\":%zu,\"skipped\":%zu",g->matched,g->would,g->skipped);
    else OUT("{\"matched\":%zu,\"updated\":%zu,\"skipped\":%zu",g->matched,g->updated,g->skipped);
    bulk_agg_errors_out(g);
    bulk_agg_na_out(g);
    if(g->fatal)OUT(",\"error\":\"%s\"",g->fatal);
    else if(g->global_error)OUT(",\"error\":\"bulk update failed; outcome may be partial\"");
    OUT("}\n");
    FILE *out=g_out?g_out:stdout;
    return g->errors||g->global_error||ferror(out)||fflush(out)?1:0;
}

static int patch_err(char *err,size_t cap,const char *fmt,const char *name){
    if(err&&cap)snprintf(err,cap,fmt,name);
    return -1;
}
static const TypedField *patch_field(const TypedSchema *ts,const char *name,size_t n,
                                   int *invalid_name){
    if(invalid_name)*invalid_name=0;
    /* A JSON-escaped name (\"na\\u006de\") names the same field as its decoded form,
     * exactly as the row constructor reads it. */
    char *dec=NULL;size_t dl=0;
    if(memchr(name,'\\',n)){
        if(json_unescape_string(name,n,&dec,&dl)!=0||!dec){
            if(invalid_name)*invalid_name=1;
            return NULL;
        }
        name=dec;n=dl;
    }
    const TypedField *hit=NULL;
    for(int i=0;i<ts->nfields&&!hit;i++){
        const TypedField *f=&ts->fields[i];
        if(!f->removed&&strlen(f->name)==n&&!memcmp(f->name,name,n))hit=f;
    }
    free(dec);
    return hit;
}
static int patch_numeric(enum FieldType t){
    return t==FT_SHORT||t==FT_INT||t==FT_LONG||t==FT_NUMERIC||t==FT_FLOAT||t==FT_DOUBLE;
}
int typed_update_patch_check(const TypedSchema *ts,const char *patch,char *err,size_t cap){
    if(err&&cap)err[0]=0;
    const char *p=patch?bulk_space(patch):"";
    JsonObj *o=malloc(sizeof(*o)),*in=malloc(sizeof(*in));
    int rc=-1;
    if(!o||!in){patch_err(err,cap,"%s","out of memory");goto done;}
    if(*p!='{'||typed_json_validate(patch)||json_parse_object(patch,strlen(patch),o)<0){
        patch_err(err,cap,"%s","value must be an object");goto done;
    }
    for(int i=0;i<o->n;i++){
        char name[260];size_t nl=o->f[i].nlen;
        if(nl>=sizeof(name))nl=sizeof(name)-1;
        memcpy(name,o->f[i].name,nl);name[nl]=0;
        int invalid_name=0;
        const TypedField *f=patch_field(ts,o->f[i].name,o->f[i].nlen,&invalid_name);
        if(!f){
            if(invalid_name)patch_err(err,cap,"invalid field name '%s'",name);
            else patch_err(err,cap,"unknown field '%s'",name);
            goto done;
        }
        const char *v=o->f[i].val;size_t vl=o->f[i].vlen;
        if(vl&&v[0]=='['){patch_err(err,cap,"invalid value for field '%s'",name);goto done;}
        if(vl&&v[0]=='{'){
            /* computed operation: exactly one of $incr / $copy */
            if(json_parse_object(v,vl,in)!=1){patch_err(err,cap,"invalid computed update for field '%s'",name);goto done;}
            if(!patch_numeric(f->type)){patch_err(err,cap,"computed update needs a numeric field: '%s'",name);goto done;}
            const JsonField *c=&in->f[0];
            if(c->nlen==5&&!memcmp(c->name,"$incr",5)){
                if(!c->vlen||(c->val[0]!='-'&&c->val[0]!='+'&&(c->val[0]<'0'||c->val[0]>'9'))){
                    patch_err(err,cap,"invalid increment for field '%s'",name);goto done;}
            }else if(c->nlen==5&&!memcmp(c->name,"$copy",5)){
                if(c->vlen<2||c->val[0]!='"'){patch_err(err,cap,"invalid copy source for field '%s'",name);goto done;}
                const TypedField *src=patch_field(ts,c->val+1,c->vlen-2,NULL);
                if(!src||src->type!=f->type){patch_err(err,cap,"invalid copy source for field '%s'",name);goto done;}
                for(int k=0;k<o->n;k++)
                    if(o->f[k].vlen&&o->f[k].val[0]=='{'&&patch_field(ts,o->f[k].name,o->f[k].nlen,NULL)==src){
                        patch_err(err,cap,"copy source is computed: '%s'",name);goto done;}
            }else{patch_err(err,cap,"invalid computed update for field '%s'",name);goto done;}
        }
    }
    rc=0;
done:
    free(o);free(in);return rc;
}

/* ---- Up-front bulk memory estimate (Task 4) ------------------------------------------ */
/* What one kf shard's rows add up to. */
typedef struct {size_t n,total,old,max_base,owned,top;} BulkGroupNeed;
typedef struct {
    const Schema *sc;const TypedSchema *ts;const SlotcaskDb *db;
    const char (*fields)[256];const enum IndexType *types;int nidx;
    size_t K,window_cap,schema_const,shared_copy;
    int num_shards;size_t ninputs;
    int cur_valid,cur_shard;
    BulkGroupNeed cur;
    size_t inwindow_owned,overlap_newlen;
    size_t *eng_top,*idx_top;           /* K entries each */
    size_t eng_n,idx_n;
    size_t merge_peak;
} BulkNeedAcc;
static size_t need_add(size_t a,size_t b){return a>SIZE_MAX-b?SIZE_MAX:a+b;}
static size_t need_mul(size_t a,size_t b){if(a&&b>SIZE_MAX/a)return SIZE_MAX;return a*b;}
static unsigned need_count_copy(const char *s,size_t n){
    if(!s)return 0;
    unsigned c=0;
    for(size_t i=0;i+5<=n;i++)if(!memcmp(s+i,"$copy",5)){c++;i+=4;}
    return c;
}
static int bulk_need_init(BulkNeedAcc *a,const SlotcaskDb *db,const Schema *sc,
    const TypedSchema *ts,const char (*fields)[256],const enum IndexType *types,int nidx,
    size_t K,int num_shards,size_t ninputs,const char *patch,size_t patch_len,
    size_t merge_peak){
    memset(a,0,sizeof(*a));
    a->sc=sc;a->ts=ts;a->db=db;a->fields=fields;a->types=types;a->nidx=nidx;
    a->merge_peak=merge_peak;
    a->K=K?K:1;if(num_shards>0&&a->K>(size_t)num_shards)a->K=(size_t)num_shards;
    a->window_cap=db&&db->bulk_commit_window>0?(size_t)db->bulk_commit_window:4096;
    a->num_shards=num_shards;a->ninputs=ninputs;
    if(bulk_schema_const(ts,&a->schema_const)){errno=EINVAL;return -1;}
    a->shared_copy=patch?need_count_copy(patch,patch_len):0;
    a->eng_top=calloc(a->K,2*sizeof(*a->eng_top));
    if(!a->eng_top){errno=ENOMEM;return -1;}
    a->idx_top=a->eng_top+a->K;
    return 0;
}
static void bulk_need_free(BulkNeedAcc *a){free(a->eng_top);a->eng_top=a->idx_top=NULL;}
static void need_top_push(size_t *top,size_t *cnt,size_t K,size_t v){
    if(K==0)K=1;
    if(*cnt<K){top[(*cnt)++]=v;return;}
    size_t mi=0;for(size_t i=1;i<*cnt;i++)if(top[i]<top[mi])mi=i;
    if(v>top[mi])top[mi]=v;
}
static void bulk_need_finish_shard(BulkNeedAcc *a){
    if(!a->cur_valid)return;
    const BulkGroupNeed *c=&a->cur;
    size_t eng=slotcask_bulk_commit_bytes(a->db,c->n);
    eng=need_add(eng,c->old);
    if(c->max_base)eng=need_add(eng,need_add(need_mul(8,c->max_base),4096));
    size_t idx=typed_bulk_index_commit_bytes(a->sc,a->ts,a->fields,a->types,a->nidx,
        c->n,c->total,c->old,a->window_cap,a->merge_peak);
    need_top_push(a->eng_top,&a->eng_n,a->K,eng);
    need_top_push(a->idx_top,&a->idx_n,a->K,idx);
    a->inwindow_owned=need_add(a->inwindow_owned,c->owned);
    if(c->top>a->overlap_newlen)a->overlap_newlen=c->top;
    a->cur_valid=0;memset(&a->cur,0,sizeof(a->cur));
}
static void bulk_group_add(BulkGroupNeed *g,const Schema *sc,size_t new_len,size_t old_len,
    size_t base_full,int in_window){
    g->n++;
    size_t est=new_len;
    if(in_window&&sc->max_value>=0&&est>(size_t)sc->max_value)est=(size_t)sc->max_value;
    g->total=need_add(g->total,est);
    g->old=need_add(g->old,old_len);
    if(in_window){
        if(base_full>g->max_base)g->max_base=base_full;
        g->owned=need_add(g->owned,est);
        if(est>g->top)g->top=est;
    }
}
static void bulk_need_add(BulkNeedAcc *a,int shard,size_t new_len,size_t old_len,
    size_t base_full,int in_window){
    if(!a->cur_valid||a->cur_shard!=shard){bulk_need_finish_shard(a);a->cur_valid=1;a->cur_shard=shard;}
    bulk_group_add(&a->cur,a->sc,new_len,old_len,base_full,in_window);
}
static void bulk_need_total(BulkNeedAcc *a,size_t *eng_out,size_t *idx_out,size_t *total_out){
    bulk_need_finish_shard(a);
    size_t req=slotcask_bulk_request_bytes(a->num_shards,a->ninputs);
    size_t owned=a->inwindow_owned>a->overlap_newlen?a->inwindow_owned-a->overlap_newlen:0;
    size_t eng=need_add(req,owned);
    for(size_t i=0;i<a->eng_n;i++)eng=need_add(eng,a->eng_top[i]);
    size_t idx=0;for(size_t i=0;i<a->idx_n;i++)idx=need_add(idx,a->idx_top[i]);
    if(eng_out)*eng_out=eng;
    if(idx_out)*idx_out=idx;
    if(total_out)*total_out=need_add(eng,idx);
}
static void bulk_need_record_hooks(size_t total,size_t eng,size_t idx){
#ifdef TEST_BUILD
    atomic_store(&g_shard_test_bulk_need,total);
    atomic_store(&g_shard_test_bulk_est_engine,eng);
    atomic_store(&g_shard_test_bulk_est_index,idx);
#else
    (void)total;(void)eng;(void)idx;
#endif
}
static size_t bulk_matched_fixed_charges(size_t n,size_t groups,size_t bridge_sum,int nidx){
    size_t f=need_mul(n,sizeof(BulkRow));
    f=need_add(f,need_mul(n,sizeof(SlotcaskBulkRec)+sizeof(BulkCell)));
    f=need_add(f,need_mul(groups,sizeof(SlotcaskBulkShardInput)+(nidx?sizeof(void*):0)));
    f=need_add(f,bridge_sum);
    return f;
}

typedef struct {
    int if_not_exists,update,dry;
    const char *if_json;                 /* top-level `if` (raw array), update only */
    const char *if_by_key;               /* dict-form per-key `if` (raw object), update only */
    char **mkeys;const size_t *mklens;const size_t *mvlens;size_t nm;   /* matched mode: stored key bytes */
    const uint8_t *mhashes;              /* matched mode: 16 bytes per key, NULL = compute */
    const char *patch;
    CriteriaNode *crit;FieldSchema *crit_fs;
    CriteriaNode *cas;FieldSchema *cas_fs;
    BulkUpdAgg *agg;                     /* accumulate instead of printing (matched mode) */
    const TypedBulkIndexProbe *probe;    /* borrowed request-scoped index probe */
    size_t request_records;              /* whole criteria update (0 -> this command) */
    /* Budget for this command; 0 = all of QUERY_BUFFER_MB. A criteria update
     * passes what its match set leaves, which is never 0 here: the chunk
     * boundary check refuses first. */
    size_t mem_limit;
    /* Matched mode: the request's deadline for its first chunk, NULL afterwards. */
    const QueryDeadline *gate;
} BulkOpts;

static int bulk_from_matched(BulkRows *b,const BulkOpts *o,const BulkShared *x,int splits){
    if(o->nm>=UINT32_MAX||o->nm>SIZE_MAX/sizeof(*b->rows)||bulk_take(b->mem,o->nm*sizeof(*b->rows))){errno=ENOMEM;return -1;}
    b->rows=calloc(o->nm,sizeof(*b->rows));if(!b->rows)return -1;
    b->cap=o->nm;b->stored=1;
    for(size_t i=0;i<o->nm;i++){
        BulkRow *r=&b->rows[i];
        r->ordinal=(uint32_t)i;r->x=x;
        if(o->mhashes){
            r->key=o->mkeys[i];r->klen=o->mklens[i];
            memcpy(r->hash,o->mhashes+16*i,16);
            r->shard=(uint16_t)compute_record_shard(r->hash,splits);
        }else bulk_row_key(r,o->mkeys[i],o->mklens[i],splits);
    }
    b->count=b->seen=o->nm;
    return 0;
}
/* Private errno sentinel for a failed storage read; EREMOTEIO is Linux-only. */
#ifdef EREMOTEIO
#define BULK_E_STORAGE EREMOTEIO
#else
#define BULK_E_STORAGE ENOLINK
#endif

static void bulk_need_format_error(char *buf,size_t cap,size_t need){
    size_t mib=(need+(1024*1024-1))/(1024*1024);
    if(!mib)mib=1;
    snprintf(buf,cap,"out of memory (query memory budget exceeded: needs about %zu MB, raise QUERY_BUFFER_MB or reduce the request size)",mib);
}
/* Memory need of a criteria-update chunk made of the first `rows` matched rows.
 * Linear in rows with constant work per row; the per-index formula runs once per
 * shard. Returns -1 with errno set. */
typedef struct {
    const SlotcaskDb *db;const Schema *sc;const TypedSchema *ts;
    const char (*fields)[256];const enum IndexType *types;int nidx;
    const size_t *mvlens;const int *shards;
    const char *patch;size_t patch_len,pool;
    const TypedBulkIndexProbe *probe;
    size_t request_total;               /* whole matched update (0 -> rows) */
    int dry_run;                        /* dry run does no merge/index write */
} BulkChunkPlan;
static int bulk_chunk_need(const BulkChunkPlan *p,size_t rows,size_t *need_out){
    BulkNeedAcc acc;
    size_t wc = p->db && p->db->bulk_commit_window > 0
              ? (size_t)p->db->bulk_commit_window : 4096;
    size_t req_total = p->request_total > rows ? p->request_total : rows;
    size_t merge_peak = (p->nidx > 0 && !p->dry_run)
        ? typed_bulk_index_merge_peak_bytes(p->probe, p->sc, p->ts, p->fields,
              p->types, p->nidx, req_total, req_total > 0 ? 1 : 0, wc)
        : 0;
    if(bulk_need_init(&acc,p->db,p->sc,p->ts,p->fields,p->types,p->nidx,
                      p->pool<rows?p->pool:rows,(int)p->sc->splits,0,p->patch,p->patch_len,
                      merge_peak))return -1;
    size_t groups=0,bridge_sum=0,in_shard=0;int last=0;
    for(size_t i=0;i<rows;i++){
        int sh=p->shards?p->shards[i]:0;
        if(!groups||sh!=last){
            if(groups&&p->nidx)bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(in_shard,p->nidx));
            groups++;in_shard=0;last=sh;
        }
        in_shard++;
        size_t old_len=p->mvlens?p->mvlens[i]:0;
        size_t base=need_add(acc.schema_const,need_add(old_len,p->patch_len));
        if(acc.shared_copy)base=need_add(base,need_mul(acc.shared_copy,old_len));
        size_t new_len=base;
        if(p->sc->max_value>=0&&new_len>(size_t)p->sc->max_value)new_len=(size_t)p->sc->max_value;
        bulk_need_add(&acc,sh,new_len,old_len,base,1);
    }
    if(groups&&p->nidx)bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(in_shard,p->nidx));
    acc.ninputs=groups;
    size_t total=0;
    bulk_need_total(&acc,NULL,NULL,&total);
    bulk_need_free(&acc);
    *need_out=need_add(total,bulk_matched_fixed_charges(rows,groups,bridge_sum,p->nidx));
    return 0;
}
size_t typed_bulk_update_matched_chunk_boundary(const Schema *sc,const TypedSchema *ts,
    const char fields[][256],const enum IndexType *types,int nidx,
    char *const *keys,const size_t *klens,const size_t *mvlens,const int *shards,
    size_t nremaining,const char *patch,size_t patch_len,size_t limit,size_t buffer_bytes,
    size_t *end_out,size_t *need_out,char *err,size_t errcap,
    const TypedBulkIndexProbe *probe,size_t request_total,int dry_run){
    if(end_out)*end_out=0;
    if(need_out)*need_out=0;
    if(!nremaining)return 0;
    (void)keys;(void)klens;
    if(nidx>0&&!probe&&!dry_run){
        if(err&&errcap)snprintf(err,errcap,"internal: missing index probe");
        return 1;
    }
    size_t pool=(size_t)parallel_io_pool_size();if(pool<1)pool=1;
    SlotcaskDb dummy;memset(&dummy,0,sizeof(dummy));
    dummy.bulk_commit_window=g_db?g_db->bulk_commit_window:0;
    BulkChunkPlan p={&dummy,sc,ts,fields,types,nidx,mvlens,shards,patch,patch_len,pool,probe,
                     request_total,dry_run};
    /* One budget: a chunk gets what the retained match set leaves. A dry run
     * writes nothing and keeps the full budget, so it never degrades to one
     * row per chunk. */
    size_t cap=dry_run?limit:limit>buffer_bytes?limit-buffer_bytes:0;
    /* The need only grows with the prefix, so gallop and then bisect for the
     * longest prefix within cap. */
    size_t lo=1,hi=0,lo_need=0,step=1;
    if(bulk_chunk_need(&p,1,&lo_need))goto bad;
    if(lo_need>cap){
        if(err&&errcap)bulk_need_format_error(err,errcap,need_add(lo_need,buffer_bytes));
        return 1;
    }
    while(lo_need<=cap&&lo<nremaining){
        size_t probe=nremaining-lo>step?lo+step:nremaining,v=0;
        if(bulk_chunk_need(&p,probe,&v))goto bad;
        if(v>cap){hi=probe;break;}
        lo=probe;lo_need=v;step*=2;
    }
    while(hi&&hi-lo>1){
        size_t mid=lo+(hi-lo)/2,v=0;
        if(bulk_chunk_need(&p,mid,&v))goto bad;
        if(v>cap)hi=mid;else{lo=mid;lo_need=v;}
    }
    if(end_out)*end_out=lo;
    if(need_out)*need_out=lo_need;
    return 0;
bad:
    if(err&&errcap)snprintf(err,errcap,errno==ENOMEM?"out of memory":"invalid packed bulk input");
    return 1;
}

/* The engine's delete planning arrays and marker slot, per record, which
 * slotcask_bulk_commit_bytes does not name. */
#define BULK_DEL_PLAN_BYTES 160u
static size_t bulk_del_group_need(const SlotcaskDb *db,size_t n,size_t max_old,int nidx,int raw_payload){
    size_t need=slotcask_bulk_commit_bytes(db,n);
    if(raw_payload)need=need_add(need,max_old);   /* apply_window builds the raw field */
    if(nidx>0)need=need_add(need,BT_MAX_VAL_LEN);
    return need;
}
int typed_bulk_delete_chunk_end(const SlotcaskDb *db,const int *shards,const size_t *old_lens,
    size_t n,size_t pos,size_t max_records,int nidx,int raw_payload,size_t avail,
    size_t *end_out,size_t *need_out){
    size_t closed=0,per_rec=0,groups=0,count=0,max_old=0,need=0,end=pos;
    while(end<n&&end-pos<max_records){
        int fresh=end==pos||shards[end]!=shards[end-1];
        size_t c=closed,g=groups,k=count,m=max_old;
        if(fresh){
            if(g)c=need_add(c,bulk_del_group_need(db,k,m,nidx,raw_payload));
            g++;k=0;m=0;
        }
        k++;
        if(old_lens[end]>m)m=old_lens[end];
        size_t r=need_add(per_rec,need_add(old_lens[end],BULK_DEL_PLAN_BYTES));
        size_t total=need_add(slotcask_bulk_request_bytes(db->num_shards,g),
                              need_add(r,need_add(c,bulk_del_group_need(db,k,m,nidx,raw_payload))));
        if(total>avail){
            if(end==pos){*end_out=pos;*need_out=total;return -1;}
            break;
        }
        closed=c;groups=g;count=k;max_old=m;per_rec=r;need=total;end++;
    }
    *end_out=end;*need_out=need;
    return 0;
}

static size_t bulk_row_est_old(const BulkRow *r,const BulkShared *x){
    if(x->matched&&x->mvlens)return x->mvlens[r->ordinal];
    if(r->flags&BULK_F_SAMPLED_OLD)return r->sampled_old;
    if(!bulk_row_old_can(r,x))return 0;
    return x->sc->max_value>0?(size_t)x->sc->max_value:0;
}
static BulkRow *bulk_active_row(SlotcaskBulkShardInput *inputs,size_t g,size_t i,
    SlotcaskBulkRec *rec_base,BulkCell *cell_base){
    size_t off=(size_t)(&inputs[g].recs[i]-rec_base);
    return cell_base[off].row;
}
/* One row's figures for the estimate. */
static void bulk_need_row(const BulkRow *r,size_t schema_const,size_t shared_copy,const Schema *sc,
    size_t *new_len,size_t *old_len,size_t *base_out,int *in_window_out){
    const BulkShared *x=r->x;
    int in_window=!x->prebuild;
    size_t old=bulk_row_est_old(r,x);
    size_t copies=bulk_row_json_text(r)?r->copies:(in_window?shared_copy:0);
    size_t base=need_add(schema_const,need_add(old,bulk_row_incoming(r,x)));
    if(copies)base=need_add(base,copies==UINT32_MAX?SIZE_MAX:need_mul(copies,old));
    size_t len;
    if(!in_window)len=r->vlen;
    else{
        len=base;
        if(sc->max_value>=0&&len>(size_t)sc->max_value)len=(size_t)sc->max_value;
    }
    *new_len=len;*old_len=old;*base_out=base;*in_window_out=in_window;
}
static void bulk_need_feed(BulkNeedAcc *a,SlotcaskBulkShardInput *inputs,size_t groups,
    SlotcaskBulkRec *rec_base,BulkCell *cell_base){
    for(size_t g=0;g<groups;g++){
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            size_t new_len,old_len,base;int in_window;
            bulk_need_row(r,a->schema_const,a->shared_copy,a->sc,&new_len,&old_len,&base,&in_window);
            bulk_need_add(a,inputs[g].kf_shard_id,new_len,old_len,base,in_window);
        }
    }
}
static int bulk_row_old_can_count(SlotcaskBulkShardInput *inputs,size_t groups,
    SlotcaskBulkRec *rec_base,BulkCell *cell_base){
    size_t n=0;
    for(size_t g=0;g<groups;g++)
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            if(bulk_row_old_can(r,r->x))n++;
        }
    return n>INT_MAX?INT_MAX:(int)n;
}
/* Sample up to 512 old sizes from up to 4 shards.  Returns 1 when every
 * row that can have an OLD was read (per-row sampled_old filled in),
 * 0 for a bounded sample (this function fills the uniform bound into every
 * old-capable row), -1 on no rows. */
static int bulk_sample_old(SlotcaskDb *db,SlotcaskBulkShardInput *inputs,size_t groups,
    SlotcaskBulkRec *rec_base,BulkCell *cell_base,size_t max_value,size_t *uniform_out){
    size_t groups_with_old=0,total_old=0;
    for(size_t g=0;g<groups;g++){
        size_t cnt=0;
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            if(bulk_row_old_can(r,r->x))cnt++;
        }
        if(cnt){groups_with_old++;total_old+=cnt;}
    }
    if(!total_old)return -1;
    size_t sel[4];size_t nsel=groups_with_old<4?groups_with_old:4;
    for(size_t k=0;k<nsel;k++){
        size_t target=nsel>1?(k*(groups_with_old-1))/(nsel-1):(groups_with_old-1)/2;
        size_t seen=0;sel[k]=0;
        for(size_t g=0;g<groups;g++){
            size_t cnt=0;
            for(size_t i=0;i<inputs[g].nrecs;i++){
                BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
                if(bulk_row_old_can(r,r->x))cnt++;
            }
            if(!cnt)continue;
            if(seen==target){sel[k]=g;break;}
            seen++;
        }
    }
    size_t selected_old=0;
    for(size_t k=0;k<nsel;k++){
        size_t g=sel[k];
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            if(bulk_row_old_can(r,r->x))selected_old++;
        }
    }
    size_t uniform=max_value;
    if(selected_old==total_old&&total_old<=512){
        size_t read_bytes=0;int stopped=0;
        for(size_t k=0;k<nsel&&!stopped;k++){
            size_t g=sel[k];
            for(size_t i=0;i<inputs[g].nrecs;i++){
                BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
                if(!bulk_row_old_can(r,r->x))continue;
                void *ov=NULL;size_t ovl=0;uint8_t oh=0;
                int ok=slotcask_get_ex(db,r->key,r->klen,&ov,&ovl,&oh)==0;
                if(ok){read_bytes+=ovl;free(ov);}
                else ovl=0;
                if(max_value<ovl)ovl=max_value;
                r->sampled_old=ovl;r->flags|=BULK_F_SAMPLED_OLD;
                if(read_bytes>=64ull*1024*1024){stopped=1;break;}
            }
        }
        if(!stopped)return 1;
        uniform=max_value;
        goto bounded;
    }
    {
        size_t samp=selected_old<512?selected_old:512;
        if(!samp){uniform=0;goto bounded;}
        size_t sumlen=0,sampled=0,cand_idx=0,read_bytes=0;int stopped=0;
        for(size_t k=0;k<nsel&&sampled<samp&&!stopped;k++){
            size_t g=sel[k];
            for(size_t i=0;i<inputs[g].nrecs&&sampled<samp&&!stopped;i++){
                BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
                if(!bulk_row_old_can(r,r->x))continue;
                size_t target=samp>1?(sampled*(selected_old-1))/(samp-1):0;
                if(cand_idx==target){
                    void *ov=NULL;size_t ovl=0;uint8_t oh=0;
                    int ok=slotcask_get_ex(db,r->key,r->klen,&ov,&ovl,&oh)==0;
                    if(ok){sumlen+=ovl;read_bytes+=ovl;free(ov);}
                    sampled++;
                    if(read_bytes>=64ull*1024*1024)stopped=1;
                }
                cand_idx++;
            }
        }
        if(!sampled){uniform=0;goto bounded;}
        size_t bound;
        if(sumlen>SIZE_MAX/5)bound=max_value;
        else{
            unsigned __int128 v=(unsigned __int128)sumlen*5;
            v/=(unsigned __int128)4*sampled;
            bound=v>SIZE_MAX?max_value:(size_t)v;
        }
        if(bound>max_value)bound=max_value;
        uniform=bound;
    }
bounded:
    *uniform_out=uniform;
    for(size_t g=0;g<groups;g++)
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            if(bulk_row_old_can(r,r->x)){r->sampled_old=uniform;r->flags|=BULK_F_SAMPLED_OLD;}
        }
    return 0;
}

/* ---- placement: each record into its shard's group ---- */
typedef struct {
    BulkRow *rows;SlotcaskBulkRec *recs;BulkCell *cells;SlotcaskBulkShardInput *inputs;
    const Schema *sc;const BulkShared *shared;
    const uint32_t *group_of,*shard_n;size_t shared_copy;int prebuild,update;
} BulkPlace;
static void bulk_place_row(const BulkPlace *p,BulkRow *r,size_t at,BulkGroupNeed *need,
    int *old_possible){
    p->cells[at]=(BulkCell){r};
    p->recs[at]=(SlotcaskBulkRec){.key=r->key,.klen=r->klen,.hdr2=PKR_FLAGS,.user_ctx=&p->cells[at],.status=-1,
        .if_not_exists=bulk_row_generated(r),.has_hash=1};
    memcpy(p->recs[at].hash,r->hash,16);
    if(p->prebuild){p->recs[at].value=r->owned;p->recs[at].vlen=r->vlen;}
    if(p->update&&bulk_row_is_json(r))r->copies=need_count_copy(r->json,r->line_len);
    size_t new_len,old_len,base;int in_window;
    bulk_need_row(r,p->shared->base_const,p->shared_copy,p->sc,&new_len,&old_len,&base,&in_window);
    bulk_group_add(need,p->sc,new_len,old_len,base,in_window);
    if(!*old_possible&&bulk_row_old_can(r,r->x))*old_possible=1;
}
typedef struct {
    const BulkPlace *p;size_t from,to;
    size_t *at,*end;BulkGroupNeed *need;   /* per group */
    int old_possible,misplaced;
} BulkPlaceTask;
static void *bulk_place_worker(void *raw){
    BulkPlaceTask *t=raw;const BulkPlace *p=t->p;
    for(size_t i=t->from;i<t->to;i++){
        BulkRow *r=&p->rows[i];
        if(p->prebuild&&(r->error||!r->owned))continue;
        uint32_t g=p->shard_n[r->shard]?p->group_of[r->shard]:0;
        if(!p->shard_n[r->shard]||t->at[g]>=t->end[g]){t->misplaced=1;break;}
        bulk_place_row(p,r,t->at[g]++,&t->need[g],&t->old_possible);
    }
    return NULL;
}
/* `counts` holds the survivors of each (row range, kf shard), which gives every
 * range its own slots in every group, in input order. 0 = the working arrays do
 * not fit and the caller places serially. */
static int bulk_place_parallel(BulkRows *b,const BulkPlace *p,const uint32_t *counts,
    size_t ranges,size_t per,size_t groups,BulkGroupNeed *gneed,int *old_possible,int *misplaced){
    if(!groups)return 0;
    size_t each=groups*(2*sizeof(size_t)+sizeof(BulkGroupNeed));
    size_t bytes=ranges*each;
    if(bulk_take(b->mem,bytes))return 0;
    BulkPlaceTask *t=calloc(ranges,sizeof(*t));
    size_t *pos=malloc(ranges*groups*2*sizeof(*pos));
    BulkGroupNeed *need=calloc(ranges*groups,sizeof(*need));
    if(!t||!pos||!need){free(t);free(pos);free(need);bulk_release(b->mem,bytes);return 0;}
    for(size_t k=0;k<ranges;k++){
        size_t from=k*per<b->count?k*per:b->count;
        t[k]=(BulkPlaceTask){.p=p,.from=from,.to=b->count-from>per?from+per:b->count,
            .at=pos+2*k*groups,.end=pos+(2*k+1)*groups,.need=need+k*groups};
    }
    for(size_t g=0;g<groups;g++){
        int sh=p->inputs[g].kf_shard_id;
        size_t at=(size_t)(p->inputs[g].recs-p->recs);
        for(size_t k=0;k<ranges;k++){
            t[k].at[g]=at;at+=counts[k*(size_t)p->sc->splits+(size_t)sh];t[k].end[g]=at;
        }
    }
    parallel_for(bulk_place_worker,t,(int)ranges,sizeof(*t));
    for(size_t k=0;k<ranges;k++){*old_possible|=t[k].old_possible;*misplaced|=t[k].misplaced;}
    for(size_t g=0;g<groups;g++){
        size_t at=(size_t)(p->inputs[g].recs-p->recs);
        for(size_t k=0;k<ranges;k++){
            const BulkGroupNeed *n=&t[k].need[g];
            gneed[g].n+=n->n;
            gneed[g].total=need_add(gneed[g].total,n->total);
            gneed[g].old=need_add(gneed[g].old,n->old);
            gneed[g].owned=need_add(gneed[g].owned,n->owned);
            if(n->max_base>gneed[g].max_base)gneed[g].max_base=n->max_base;
            if(n->top>gneed[g].top)gneed[g].top=n->top;
            /* Slots fill from the start of each range's share; a short range
             * leaves a hole, which the caller's count check refuses. */
            at+=n->n;
        }
        p->inputs[g].nrecs=at-(size_t)(p->inputs[g].recs-p->recs);
    }
    free(t);free(pos);free(need);bulk_release(b->mem,bytes);
    return 1;
}

/* Index bridges, one per group. They charge the shared budget directly, not
 * through a credit line: the matched-mode check needs an exact figure. */
typedef struct {
    const char *root,*object;const Schema *sc;const TypedSchema *ts;
    const char (*fields)[256];const enum IndexType *types;int nidx;BulkMemory *memory;
    SlotcaskBulkShardInput *input;void **out;int error;
} BulkBridgeTask;
static void *bulk_bridge_worker(void *raw){
    BulkBridgeTask *t=raw;
    errno=0;
    *t->out=typed_bulk_index_bridge_create(t->root,t->object,t->sc,t->ts,t->fields,t->types,
        t->nidx,t->input,t->memory);
    if(!*t->out)t->error=errno?errno:ENOMEM;
    return NULL;
}
/* On failure every bridge made is freed; -1 with errno. */
static int bulk_bridges_create(const BulkBridgeTask *make,SlotcaskBulkShardInput *inputs,
    void **bridges,size_t groups,int pooled){
    BulkBridgeTask *t=pooled&&groups>1?malloc(groups*sizeof(*t)):NULL;
    int error=0;
    if(t){
        for(size_t g=0;g<groups;g++){t[g]=*make;t[g].input=&inputs[g];t[g].out=&bridges[g];}
        parallel_for(bulk_bridge_worker,t,(int)groups,sizeof(*t));
        for(size_t g=0;g<groups&&!error;g++)error=t[g].error;
        free(t);
    }else for(size_t g=0;g<groups&&!error;g++){
        BulkBridgeTask one=*make;one.input=&inputs[g];one.out=&bridges[g];
        bulk_bridge_worker(&one);error=one.error;
    }
    if(!error)return 0;
    for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
    return bulk_fail(error);
}

static int typed_bulk_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,const BulkOpts *o){
    BulkGroupNeed *gneed=NULL;   /* a jump to fail: frees it */
    uint32_t *place_counts=NULL; /* likewise */
    int if_not_exists=o->if_not_exists,update=o->update,dry=o->dry;
    const char *fail_override=NULL;
    TypedBulkIndexProbe *owned_probe=NULL;
    if(!root||!object||!sc||!ts||(!data&&!o->nm)||format<0||format>1||!ts->packed.nfields||
        ts->nfields<1||ts->nfields>MAX_FIELDS||ts->packed.nfields!=(uint32_t)ts->nfields||
        sc->splits<1||sc->splits>MAX_SPLITS||sc->streams<1||sc->slot_size<32||sc->max_key<1||
        sc->max_value<0||ts->total_size>sc->max_value||
        (borrowed&&(borrowed->num_shards!=sc->splits||borrowed->slot_size!=sc->slot_size))){
        errno=EINVAL;
        if(o->agg){o->agg->fatal="invalid packed bulk input";o->agg->global_error=1;return 1;}
        OUT("{\"error\":\"invalid packed bulk input\"}\n");return 1;
    }
    char indexes[MAX_FIELDS][256];enum IndexType index_types[MAX_FIELDS];
    int nidx=load_index_specs(root,object,indexes,index_types,MAX_FIELDS);
    if(nidx<0){
        /* D16: fail before any mutation rather than skip index upkeep. */
        static __thread char ixerr[160];
        int e=errno?errno:EIO;
        snprintf(ixerr,sizeof(ixerr),"cannot read index.conf: %s",strerror(e));
        if(o->agg){o->agg->fatal=ixerr;o->agg->global_error=1;return 1;}
        OUT("{\"error\":\"%s\"}\n",ixerr);return 1;
    }
    SlotcaskDb *owned SDB_REG_REF=NULL;
    BulkRows b={.update=update};b.mem=&b.memory;FieldSchema cas_fs;b.memory.limit=o->mem_limit?o->mem_limit:g_query_buffer_max_bytes;
    atomic_init(&b.memory.used,0);
    BulkShared shared={.ts=ts,.sc=sc,.root=root,.object=object,.indexes=(const char (*)[256])indexes,
        .index_types=index_types,.nidx=nidx,.patch=o->patch,.patch_len=o->patch?strlen(o->patch):0,
        .crit=o->crit,.crit_fs=o->crit_fs,.cas=o->cas,.cas_fs=o->cas_fs,
        .memory=&b.memory,.mvlens=o->mvlens,.matched=o->nm>0,.delimiter=delimiter,
        .update=(uint8_t)update,.dry=(uint8_t)dry,.if_not_exists=(uint8_t)if_not_exists};
    shared.base_bad=bulk_schema_const(ts,&shared.base_const)!=0;
    for(int i=0;i<ts->nfields;i++)if(!ts->fields[i].removed)shared.want++;
    /* Checked once for the request; without the flags the per-row checks and
     * their errors stay as they are. */
    shared.prep=TYPED_PREP_BORROW|(dry?TYPED_PREP_DRY_DEFAULTS:0)|
        (typed_schema_ready(ts)?TYPED_PREP_SCHEMA_OK:0);
    shared.patch_valid=o->patch&&!typed_json_validate_span(o->patch,shared.patch_len);
    TypedIndexPlan index_plan;
    typed_index_plan_build(ts,shared.indexes,index_types,nidx,&index_plan);
    shared.index_plan=&index_plan;
    QueryDeadline dl={now_ms_coarse(),resolve_timeout_ms(),0};
    int rc;
    BulkUpdAgg local={0};BulkUpdAgg *agg=o->agg?o->agg:&local;agg->dry=dry;
    if(update&&!o->nm){
        init_field_schema(&cas_fs,root,object);shared.cas_fs=&cas_fs;
        if(o->if_json&&o->if_json[0]){
            /* Top-level `if`: compiled once, ANDed with each row's own. `[]` passes. */
            char cerr[256];cerr[0]=0;
            b.top_cas=cas_prepare_tree(o->if_json,(TypedSchema*)ts,1,cerr,sizeof(cerr));
            if(!b.top_cas&&cerr[0]){OUT("{\"error\":\"invalid if condition\"}\n");bulk_free(&b);return 1;}
            shared.cas=b.top_cas;
        }
    }
    uint64_t touched=UINT64_MAX;
    /* Counted until the engine takes over; the cleanup covers early returns. */
    int preparing __attribute__((cleanup(bulk_prep_end)))=!o->nm&&bulk_large(len);
    if(preparing){
        b.alone=atomic_fetch_add(&g_typed_bulk_preparing,1)==0;
#ifdef TEST_BUILD
        atomic_fetch_add(&g_shard_test_bulk_turns,1);
        /* 1: the next lone request stops here (2) until the test clears it. */
        int hold=1;
        if(b.alone&&atomic_compare_exchange_strong(&g_shard_test_bulk_hold,&hold,2))
            for(int i=0;i<30000&&atomic_load(&g_shard_test_bulk_hold)==2;i++)usleep(1000);
#endif
    }
    if(o->nm){
        if(bulk_from_matched(&b,o,&shared,sc->splits))goto fail;
    }else if(format){
        /* The source buffer is charged once, here and on the JSON path below. */
        if(len==SIZE_MAX||bulk_take(&b.memory,len+1))goto fail;
        rc=bulk_delimited(&b,data,len,sc,delimiter,&shared,&dl);
        if(rc||query_deadline_passed(&dl)){if(!rc)errno=ETIMEDOUT;goto fail;}
    }else{
        /* Parsed in place (no copy): every caller passes a NUL-terminated
         * buffer that outlives the request. */
        if(len==SIZE_MAX||bulk_take(&b.memory,len+1))goto fail;
        const char *json=data;
        if(o->if_by_key){
            /* bulk_json validates the records text before walking it; the map text
             * gets the same check, or json_skip_value would run past a truncated one. */
            int pr=typed_json_validate(o->if_by_key)?5:
                *bulk_space(json)=='{'?bulk_ifmap_parse(&b,o->if_by_key):4;
            if(pr<0)goto fail;
            if(pr>0){
                OUT("{\"error\":\"%s\"}\n",pr==5?"if_by_key is not valid JSON":
                    pr==1?"if_by_key must be an object":
                    pr==2?"duplicate key in if_by_key":pr==3?"invalid key in if_by_key":
                    "if_by_key requires the dict form of records");
                bulk_free(&b);return 1;
            }
        }
        rc=bulk_json(&b,json,len,sc,ts,&shared,&dl);
        for(size_t i=0;!rc&&i<b.nifm;i++){
            if(b.ifm[i].used)continue;
            char esc[600];int en=json_escape_into(esc,sizeof(esc)-1,b.ifm[i].key,b.ifm[i].kn);
            if(en<0){   /* long key: show a prefix (escaping can double it) */
                en=json_escape_into(esc,sizeof(esc)-4,b.ifm[i].key,b.ifm[i].kn<150?b.ifm[i].kn:150);
                if(en<0)en=0;
                memcpy(esc+en,"...",3);en+=3;
            }
            esc[en]=0;
            OUT("{\"error\":\"if_by_key key not in records: %s\"}\n",esc);
            bulk_free(&b);return 1;
        }
        if(rc||query_deadline_passed(&dl)){if(!rc)errno=ETIMEDOUT;goto fail;}
    }
    if(bulk_normalize(&b,sc,root,object,dry,nidx>0&&!o->probe&&!dry?&touched:NULL))goto fail;
    if(b.count>SIZE_MAX/sizeof(SlotcaskBulkRec)||b.count>SIZE_MAX/sizeof(BulkCell)){
        errno=EOVERFLOW;goto fail;
    }
    if(!b.count){
        if(update){
            agg->skipped+=b.skipped;bulk_agg_collect(agg,&b,sc,0);   /* rejects only */
            int urc=o->agg?0:bulk_upd_agg_print(agg);
            if(!o->agg)bulk_upd_agg_free(agg);
            bulk_free(&b);return urc;
        }
        int rrc=dry?bulk_dry_response(&b,0,0,0,b.errors):bulk_insert_response(&b,sc,0,0,0,b.errors);
        bulk_free(&b);return rrc;
    }
    if(dry){
        /* Dry run: same parse, normalize and constructors; OLD is read without
         * the kf lock (race-tolerant, like single-write dry run); nothing is
         * staged, no window/marker/index/sequence I/O. It cannot see engine
         * I/O errors or a generated key colliding with a stored record. */
        SlotcaskSchemaInfo dinfo={.splits=sc->splits,.slot_size=sc->slot_size,.streams=sc->streams};
        owned=borrowed?NULL:slotcask_registry_get(root,object,&dinfo);
        SlotcaskDb *ddb=borrowed?borrowed:owned;
        if(!ddb)goto fail;
        size_t would_insert=0,would_update=0,dskipped=0;
        for(size_t i=0;i<b.count;i++){
            BulkRow *r=&b.rows[i];
            void *ov=NULL;size_t ovl=0;uint8_t oh=0;
            int exists=0;
            if(!bulk_row_generated(r)){
                /* slotcask_exists tells "missing" (0) from a storage read error
                 * (-1); get_ex alone cannot. */
                int ex=slotcask_exists(ddb,r->key,r->klen);
                if(ex<0){
                    if(update){errno=BULK_E_STORAGE;goto fail;}
                    r->error=EIO;r->why=W_CTOR;bulk_set_errtext(r,"storage read failed");
                    b.errors++;continue;
                }
                exists=ex==1&&slotcask_get_ex(ddb,r->key,r->klen,&ov,&ovl,&oh)==0;
                if(ex==1&&!exists){
                    if(update){errno=BULK_E_STORAGE;goto fail;}
                    r->error=EIO;r->why=W_CTOR;bulk_set_errtext(r,"storage read failed");
                    b.errors++;continue;
                }
            }
            if(update&&!exists){dskipped++;free(ov);continue;}
            if(exists&&if_not_exists){dskipped++;free(ov);continue;}
            SlotcaskOldRecord orec={.value=ov,.vlen=ovl,.hdr2=oh};
            BulkCell cell={r};
            SlotcaskBulkRec rec={.user_ctx=&cell};
            int vrc=bulk_value(exists?&orec:NULL,&rec);
            free(ov);free(r->owned);r->owned=NULL;
            if(vrc==0&&rec.value)bulk_release(r->x->memory,rec.vlen);
            if(vrc){
                /* update: a non-zero return with no error is a condition that does not
                 * hold (skipped), never an error. */
                if(update&&!r->error&&!r->why)dskipped++;
                else{if(!r->error)r->error=EINVAL;b.errors++;}
            }
            else if(exists)would_update++;else would_insert++;
        }
        if(update){
            agg->matched+=b.count;agg->would+=would_update;agg->skipped+=b.skipped+dskipped;
            bulk_agg_collect(agg,&b,sc,b.errors);
            int urc=o->agg?0:bulk_upd_agg_print(agg);
            if(!o->agg)bulk_upd_agg_free(agg);
            bulk_free(&b);return urc;
        }
        bulk_collect_groups(&b,sc,1,b.errors);
        int drc=bulk_dry_response(&b,would_insert,would_update,dskipped,b.errors);
        bulk_free(&b);return drc;
    }
    size_t groups=0;
    for(int s=0;s<sc->splits;s++)if(b.shard_n[s])groups++;
    size_t metadata=b.count*(sizeof(SlotcaskBulkRec)+sizeof(BulkCell));
    if(groups>SIZE_MAX/sizeof(SlotcaskBulkShardInput)||metadata>SIZE_MAX-groups*sizeof(SlotcaskBulkShardInput)||
       bulk_take(&b.memory,metadata+groups*sizeof(SlotcaskBulkShardInput)))goto fail;
    SlotcaskBulkRec *recs=calloc(b.count,sizeof(*recs));
    BulkCell *cells=calloc(b.count,sizeof(*cells));
    SlotcaskBulkShardInput *inputs=calloc(groups,sizeof(*inputs));
    if(!recs||!cells||!inputs){free(recs);free(cells);free(inputs);errno=ENOMEM;goto fail;}
    /* Prebuild eligibility: plain upserts whose value never depends on OLD or on a server-side
     * counter (no auto_create, no seq default), not if_not_exists (a row rejected after P-wave staging
     * would leave an abandoned staged record). Everything else keeps the in-window value_compute path. */
    int prebuild=!update&&!if_not_exists;
#ifdef TEST_BUILD
    if(g_typed_bulk_force_inwindow)prebuild=0;
#endif
    for(int i=0;prebuild&&i<ts->nfields;i++)
        if(!ts->fields[i].removed&&(ts->fields[i].default_kind==DK_AUTO_CREATE||ts->fields[i].default_kind==DK_SEQ))prebuild=0;
    shared.prebuild=(uint8_t)prebuild;
    size_t failed=0,place_ranges=0,place_per=0,place_counts_bytes=0;
    if(prebuild){
        /* Reserve the bridges' charge (upper bound from the groups before failed rows leave) so a
         * bridge budget failure still surfaces before any per-row W_NOMEM drop, then release it
         * right before the bridges take their own. */
        size_t reserve=0;
        if(nidx){
            int over=groups>SIZE_MAX/sizeof(void*);
            reserve=over?SIZE_MAX:groups*sizeof(void*);
            for(int sh=0;sh<sc->splits&&!over;sh++){
                if(!b.shard_n[sh])continue;
                size_t bb=typed_bulk_index_bridge_bytes(b.shard_n[sh],nidx);
                if(bb>SIZE_MAX-reserve){over=1;reserve=SIZE_MAX;}else reserve+=bb;
            }
            if(bulk_take(&b.memory,reserve)){free(inputs);free(cells);free(recs);goto fail;}
        }
        if(b.ranges>1&&(place_ranges=bulk_prebuild_ranges(b.count,&place_per))>1){
            place_counts_bytes=place_ranges*(size_t)sc->splits*sizeof(*place_counts);
            if(!bulk_take(&b.memory,place_counts_bytes)){
                place_counts=calloc(place_ranges*(size_t)sc->splits,sizeof(*place_counts));
                if(!place_counts)bulk_release(&b.memory,place_counts_bytes);
            }
        }
        size_t unbuilt=0;
        if(bulk_prebuild_rows(b.rows,b.count,&unbuilt,place_counts,(size_t)sc->splits)){
            if(nidx)bulk_release(&b.memory,reserve);
            if(errno==ENOMEM)fail_override="out of memory (query memory budget exceeded: raise QUERY_BUFFER_MB or reduce the request size)";
            free(inputs);free(cells);free(recs);goto fail;
        }
        if(nidx)bulk_release(&b.memory,reserve);
        /* After the retries: every row without a value leaves its shard's count. */
        for(size_t i=0;unbuilt&&i<b.count;i++){
            const BulkRow *r=&b.rows[i];
            if(r->error||!r->owned){b.shard_n[r->shard]--;failed++;}
        }
    }
    /* Placement: one pass in input order writes each record into its shard's group and gathers
     * that group's figures for the estimate. */
    size_t place_bytes=(size_t)sc->splits*sizeof(uint32_t)+groups*sizeof(BulkGroupNeed);
    if(bulk_take(&b.memory,place_bytes)){free(inputs);free(cells);free(recs);goto fail;}
    uint32_t *group_of=malloc((size_t)sc->splits*sizeof(*group_of));
    gneed=calloc(groups?groups:1,sizeof(*gneed));
    if(!group_of||!gneed){free(group_of);free(inputs);free(cells);free(recs);errno=ENOMEM;goto fail;}
    size_t ng=0,nrec=0;
    for(int sh=0;sh<sc->splits;sh++){
        if(!b.shard_n[sh])continue;
        group_of[sh]=(uint32_t)ng;
        inputs[ng++]=(SlotcaskBulkShardInput){.kf_shard_id=sh,.recs=recs+nrec,
            .kind=SLOTCASK_BULK_INPUT_UPSERT,.rc=-1,
            .opts.upsert={.if_not_exists=if_not_exists,.require_existing=update,
                .value_compute=prebuild?NULL:bulk_value,.value_rewrites_payload=prebuild?0:1}};
        nrec+=b.shard_n[sh];
    }
    groups=ng;   /* a shard whose rows all failed gets no group */
    size_t shared_copy=shared.patch?need_count_copy(shared.patch,shared.patch_len):0;
    BulkPlace place={.rows=b.rows,.recs=recs,.cells=cells,.inputs=inputs,.sc=sc,.shared=&shared,
        .group_of=group_of,.shard_n=b.shard_n,.shared_copy=shared_copy,.prebuild=prebuild,.update=update};
    int request_old_possible=0,misplaced=0;
    int placed=place_counts?bulk_place_parallel(&b,&place,place_counts,place_ranges,place_per,
        groups,gneed,&request_old_possible,&misplaced):0;
    if(!placed){
        for(size_t i=0;i<b.count&&!misplaced;i++){
            BulkRow *r=&b.rows[i];
            if(prebuild&&(r->error||!r->owned))continue;
            uint32_t g=b.shard_n[r->shard]?group_of[r->shard]:0;
            if(!b.shard_n[r->shard]||inputs[g].nrecs>=b.shard_n[r->shard]){misplaced=1;break;}
            size_t at=(size_t)(inputs[g].recs-recs)+inputs[g].nrecs++;
            bulk_place_row(&place,r,at,&gneed[g],&request_old_possible);
        }
    }
    for(size_t g=0;g<groups&&!misplaced;g++)
        if(inputs[g].nrecs!=b.shard_n[inputs[g].kf_shard_id])misplaced=1;
    if(place_counts){bulk_release(&b.memory,place_counts_bytes);free(place_counts);place_counts=NULL;}
    free(group_of);
    if(misplaced){
        /* An unfilled record would be an empty key the engine could commit. */
        LOG_ERROR(LOG_SUB_SLOTCASK,"BULK_GROUPING internal error: shard counts do not match rows for %s/%s",root,object);
        fail_override="internal error: bulk shard grouping";
        free(inputs);free(cells);free(recs);errno=EINVAL;goto fail;
    }
    rc=0;
    SlotcaskDb *db=NULL;void **bridges=NULL;size_t bridge_array_bytes=0;
    if(groups){
        SlotcaskSchemaInfo info={.splits=sc->splits,.slot_size=sc->slot_size,.streams=sc->streams};
        owned=borrowed?NULL:slotcask_registry_get(root,object,&info);
        db=borrowed?borrowed:owned;
        if(!db){free(inputs);free(cells);free(recs);goto fail;}
        bridge_array_bytes=nidx?groups*sizeof(void*):0;
        if(bridge_array_bytes&&bulk_take(&b.memory,bridge_array_bytes)){
            free(inputs);free(cells);free(recs);goto fail;
        }
        bridges=nidx?calloc(groups,sizeof(*bridges)):NULL;
        if(nidx&&!bridges){free(inputs);free(cells);free(recs);goto fail;}
        if(nidx){
            BulkBridgeTask make={.root=root,.object=object,.sc=sc,.ts=ts,
                .fields=(const char (*)[256])indexes,.types=index_types,.nidx=nidx,.memory=&b.memory};
            if(bulk_bridges_create(&make,inputs,bridges,groups,b.ranges>1)){
                free(bridges);bulk_release(&b.memory,bridge_array_bytes);free(inputs);free(cells);free(recs);goto fail;
            }
        }
        bulk_prep_end(&preparing);
        /* Reserve-upfront estimate (Task 4/5). */
        int matched=shared.matched;
        const TypedBulkIndexProbe *probe=NULL;
        if(nidx>0){
            if(o->probe)probe=o->probe;
            else{
                owned_probe=typed_bulk_index_probe_create(root,object,sc,
                    (const char (*)[256])indexes,index_types,nidx,touched);
                if(!owned_probe){
                    if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
                    free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
                    free(inputs);free(cells);free(recs);errno=ENOMEM;goto fail;
                }
                probe=owned_probe;
            }
        }
        size_t window_cap=db->bulk_commit_window>0?(size_t)db->bulk_commit_window:4096;
        size_t request_total=o->request_records>nrec?o->request_records:nrec;
        size_t merge_peak=nidx>0?typed_bulk_index_merge_peak_bytes(probe,sc,ts,
            (const char (*)[256])indexes,index_types,nidx,request_total,request_old_possible,
            window_cap):0;
        size_t pool=(size_t)parallel_io_pool_size();if(pool<1)pool=1;
        size_t K=groups<pool?groups:pool;if(K<1)K=1;
        BulkNeedAcc acc;
        if(bulk_need_init(&acc,db,sc,ts,(const char (*)[256])indexes,index_types,nidx,
                          K,db->num_shards,groups,shared.patch,shared.patch_len,merge_peak)){
            if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
            free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
            free(inputs);free(cells);free(recs);goto fail;
        }
        for(size_t g=0;g<groups;g++){
            acc.cur=gneed[g];acc.cur_valid=1;acc.cur_shard=inputs[g].kf_shard_id;
            bulk_need_finish_shard(&acc);
        }
        size_t est_eng=0,est_idx=0,est_total=0;
        bulk_need_total(&acc,&est_eng,&est_idx,&est_total);
#ifdef TEST_BUILD
        {
            BulkNeedAcc check;size_t check_total=0;
            if(!bulk_need_init(&check,db,sc,ts,(const char (*)[256])indexes,index_types,nidx,
                               K,db->num_shards,groups,shared.patch,shared.patch_len,merge_peak)){
                bulk_need_feed(&check,inputs,groups,recs,cells);
                bulk_need_total(&check,NULL,NULL,&check_total);
                bulk_need_free(&check);
                assert(check_total==est_total);
            }
        }
#endif
        bulk_need_record_hooks(est_total,est_eng,est_idx);
        bulk_need_free(&acc);
        free(gneed);gneed=NULL;
        bulk_release(&b.memory,place_bytes);
        bulk_release(&b.memory,(size_t)sc->splits*sizeof(*b.shard_n));
        free(b.shard_n);b.shard_n=NULL;
        size_t used_now=atomic_load(&b.memory.used);
#ifdef TEST_BUILD
        atomic_store(&g_shard_test_bulk_used_at_check,used_now);
        if(matched&&o->mvlens){
            size_t bridge_sum=0;
            if(nidx)for(size_t g=0;g<groups;g++)
                bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(inputs[g].nrecs,nidx));
            size_t fixed_calc=bulk_matched_fixed_charges(b.count,groups,bridge_sum,nidx);
            assert(fixed_calc==used_now);
        }
#endif
        if(used_now>b.memory.limit||est_total>b.memory.limit-used_now){
            if(!matched&&bulk_row_old_can_count(inputs,groups,recs,cells)>0){
#ifdef TEST_BUILD
                atomic_fetch_add(&g_shard_test_bulk_samples,1);
#endif
                size_t uniform=0;
                int exact=bulk_sample_old(db,inputs,groups,recs,cells,sc->max_value,&uniform);
                (void)exact;
                if(bulk_need_init(&acc,db,sc,ts,(const char (*)[256])indexes,index_types,nidx,
                                  K,db->num_shards,groups,shared.patch,shared.patch_len,merge_peak)){
                    if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
                    free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
                    free(inputs);free(cells);free(recs);goto fail;
                }
                bulk_need_feed(&acc,inputs,groups,recs,cells);
                bulk_need_total(&acc,&est_eng,&est_idx,&est_total);
                bulk_need_record_hooks(est_total,est_eng,est_idx);
        bulk_need_free(&acc);
            }
            if(used_now>b.memory.limit||est_total>b.memory.limit-used_now){
                static __thread char bneed_err[256];
                bulk_need_format_error(bneed_err,sizeof(bneed_err),need_add(used_now,est_total));
                fail_override=bneed_err;
                if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
                free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
                free(inputs);free(cells);free(recs);errno=ENOMEM;goto fail;
            }
        }
#ifdef TEST_BUILD
        shard_db_test_bulk_check_gate();
#endif
        /* Last chance to time out: past here the request runs to the end. */
        if(bulk_write_gate_expired(o->nm?o->gate:&dl)){
            if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
            free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
            free(inputs);free(cells);free(recs);errno=ETIMEDOUT;goto fail;
        }
        b.memory.committing=1;
        rc=slotcask_bulk_request_execute(db,inputs,groups);
        b.memory.committing=0;
        if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
        free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
        typed_bulk_index_probe_free(owned_probe);owned_probe=NULL;
    }

    free(gneed);
    size_t inserted=0,skipped=b.skipped,errors=b.errors+failed,updated=0,overwritten=0;int pending=0;
    for(size_t g=0;g<groups;g++){
        if(inputs[g].rc==-2)pending=1;
        for(size_t i=0;i<inputs[g].nrecs;i++){
            SlotcaskBulkRec *r=&inputs[g].recs[i];
            /* A prebuilt row of a clean shard cannot carry an error of its own. */
            if(prebuild&&!r->status&&!inputs[g].rc){
                if(r->was_update)overwritten++;else inserted++;
                continue;
            }
            BulkCell *c=r->user_ctx;
            if(c->row->error){errors++;}
            else if(r->status==-2)skipped++;
            else if(r->status||(!update&&inputs[g].rc)){
                errors++;
                /* ENG-13: a failed row of a cap_reached shard reports the
                   growth-ceiling text, not a generic commit failure; for
                   updates the row also keeps an errno (bulk_upd_text
                   prefers the why, so W_SHARD_FULL wins). */
                if(inputs[g].cap_reached){
                    if(update){c->row->error=EIO;c->row->why=W_SHARD_FULL;}
                    else c->row->why=W_SHARD_FULL;
                }
                else if(r->stage_errno==ENOSPC){
                    if(update)c->row->error=EIO;
                    c->row->why=W_STORAGE;
                }
                else if(update){c->row->error=EIO;}else c->row->why=W_COMMIT;
            }else if(update)updated++;
            else if(!r->was_update)inserted++;
            else overwritten++;
        }
    }
    /* A hard shard failure may coexist with completed later windows. Count
     * update rows by terminal status, and report the request failure separately.
     * Pending durability still overrides all counts below. */
    int global_error=update?rc&&!pending:rc&&!pending&&!errors;
    if(global_error)errors++;
    free(inputs);free(cells);free(recs);
    if(update){
        int urc;
        if(pending){agg->pending=1;urc=o->agg?1:bulk_upd_agg_print(agg);}
        else{
            agg->matched+=b.count;agg->updated+=updated;agg->skipped+=skipped;
            if(global_error)agg->global_error=1;
            bulk_agg_collect(agg,&b,sc,errors);
            urc=o->agg?(global_error?1:0):bulk_upd_agg_print(agg);
        }
        if(!o->agg)bulk_upd_agg_free(agg);
        bulk_free(&b);return pending||urc||global_error?1:0;
    }
    if(pending){bulk_free(&b);OUT("{\"error\":\"durability outcome pending; do not retry blindly\"}\n");return 1;}
#ifdef TEST_BUILD
    /* Budget resident (shard_test_ctl.h): used at the one insert success
     * return that serves the response. */
    atomic_store(&g_shard_test_bulk_mem_resident,atomic_load(&b.memory.used));
#endif
    bulk_collect_groups(&b,sc,0,errors);
    int response=bulk_insert_response(&b,sc,inserted,overwritten,skipped,errors);
    bulk_free(&b);return response;
fail:{
    int saved=errno?errno:EINVAL;
    free(gneed);free(place_counts);
    typed_bulk_index_probe_free(owned_probe);owned_probe=NULL;
    bulk_free(&b);errno=saved;
    const char *text=fail_override?fail_override:
        saved==ENOMEM?"out of memory (index memory budget exceeded: reduce the request size or raise QUERY_BUFFER_MB)":saved==ETIMEDOUT?"query_timeout":
        saved==BULK_E_STORAGE?"storage read failed":
        saved==EEXIST?"duplicate key in records":"invalid packed bulk input";
    if(o->agg){o->agg->fatal=text;o->agg->global_error=1;return 1;}   /* the chunk loop prints */
    OUT("{\"error\":\"%s\"}\n",text);
    return 1;
}}

int typed_bulk_insert_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists,int dry){
    BulkOpts o={.if_not_exists=if_not_exists,.dry=dry};
    return typed_bulk_command(root,object,sc,ts,borrowed,data,len,format,delimiter,&o);
}
int typed_bulk_insert_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists){
    return typed_bulk_insert_command_ex(root,object,sc,ts,borrowed,data,len,format,delimiter,if_not_exists,0);
}
int typed_bulk_update_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,const char *if_json,
    const char *if_by_key,int dry){
    BulkOpts o={.update=1,.dry=dry,.if_json=if_json,.if_by_key=if_by_key};
    return typed_bulk_command(root,object,sc,ts,borrowed,data,len,format,delimiter,&o);
}
int typed_bulk_update_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter){
    return typed_bulk_update_command_ex(root,object,sc,ts,borrowed,data,len,format,delimiter,NULL,NULL,0);
}
/* One chunk of a criteria update: keys are stored bytes owned by the caller and
 * outlive the call; counts and row errors accumulate into agg (nothing printed). */
int typed_bulk_update_matched(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,SlotcaskDb *borrowed,char **keys,const size_t *klens,size_t n,
    const char *patch,CriteriaNode *crit,FieldSchema *crit_fs,CriteriaNode *cas,FieldSchema *cas_fs,
    const size_t *mvlens,int dry,BulkUpdAgg *agg,
    const TypedBulkIndexProbe *probe,size_t request_records,size_t mem_limit,
    const uint8_t *mhashes,const QueryDeadline *gate){
    BulkOpts o={.update=1,.dry=dry,.mkeys=keys,.mklens=klens,.mvlens=mvlens,.nm=n,.patch=patch,
        .crit=crit,.crit_fs=crit_fs,.cas=cas,.cas_fs=cas_fs,.agg=agg,.probe=probe,
        .request_records=request_records,.mem_limit=mem_limit,.mhashes=mhashes,.gate=gate};
    return typed_bulk_command(root,object,sc,ts,borrowed,NULL,0,0,0,&o);
}
/* File and inline JSON meet here before any legacy parser/default/index access.
 * A short read is a request failure; the full buffer lives through execute. */
int typed_bulk_read_source(const char *path,char **out,size_t *length){
    *out=NULL;*length=0;
    int fd=path?open_shed(path,O_RDONLY):dup(STDIN_FILENO);if(fd<0)return -1;
    size_t limit=g_query_buffer_max_bytes,capacity=limit/4<16384?limit/4:16384;
    if(capacity<2){close(fd);return bulk_fail(ENOMEM);}
    char *data=malloc(capacity);if(!data){close(fd);return -1;}
    size_t used=0;int error=0;
    for(;;){
        if(used==capacity-1){
            if(capacity==limit){char extra;ssize_t n;do{n=read(fd,&extra,1);}while(n<0&&errno==EINTR);
                if(n)error=n<0?errno:ENOMEM;
                break;}
            size_t next=capacity>limit/2?limit:capacity*2;
            /* Account for both buffers at a possible moving realloc. */
            if(next>limit-capacity){error=ENOMEM;break;}
            char *grown=realloc(data,next);if(!grown){error=ENOMEM;break;}data=grown;capacity=next;
        }
        ssize_t n=read(fd,data+used,capacity-1-used);
        if(n<0&&errno==EINTR)continue;
        if(n<0){error=errno;break;}if(!n)break;used+=(size_t)n;
    }
    if(close(fd)&&!error)error=errno?errno:EIO;
    if(error){free(data);return bulk_fail(error);}
    if(used+1<capacity){
        if(used+1>limit-capacity){free(data);return bulk_fail(ENOMEM);}
        char *exact=realloc(data,used+1);if(!exact){free(data);return -1;}data=exact;
    }
    data[used]=0;*out=data;*length=used;return 0;
}
int typed_bulk_insert_source_ex(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,const char *input,int format,char delimiter,int if_not_exists,int dry){
    char *data=NULL;size_t len=0;
    if(typed_bulk_read_source(input,&data,&len)){
        OUT("{\"error\":\"cannot read packed insert source within query memory limit\"}\n");return 1;}
    int rc=typed_bulk_insert_command_ex(root,object,sc,ts,NULL,data,len,format,delimiter,if_not_exists,dry);
    int saved=errno;free(data);errno=saved;return rc;
}

int typed_bulk_update_source_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *input,int is_file,const char *if_json,const char *if_by_key,int dry){
    if(!input){errno=EINVAL;OUT("{\"error\":\"invalid packed update source\"}\n");return 1;}
    if(!is_file)return typed_bulk_update_command_ex(root,object,sc,ts,borrowed,input,strlen(input),0,0,if_json,if_by_key,dry);
    int fd=open_shed(input,O_RDONLY);char *data=NULL;size_t len=0;int saved=0;
    if(fd<0)goto failed;
    struct stat st;
    if(fstat(fd,&st)||st.st_size<=0||(uintmax_t)st.st_size>SIZE_MAX-1){
        saved=EINVAL;goto failed;
    }
    len=(size_t)st.st_size;
    if(len>=g_query_buffer_max_bytes){saved=ENOMEM;goto failed;}
    data=malloc(len+1);if(!data){saved=ENOMEM;goto failed;}
    size_t at=0;
    while(at<len){
        size_t want=len-at;if(want>((size_t)1<<30))want=(size_t)1<<30;   /* bounded read chunks */
        ssize_t n=read(fd,data+at,want);
        if(n<0&&errno==EINTR)continue;
        if(n<=0||(size_t)n>want){saved=n<0?errno:EIO;goto failed;}at+=(size_t)n;   /* read() never returns more than asked; reject a lying return */
    }
    if(close(fd)){fd=-1;goto failed;}fd=-1;data[len]=0;
    int rc=typed_bulk_update_command_ex(root,object,sc,ts,borrowed,data,len,0,0,if_json,if_by_key,dry);
    saved=errno;free(data);errno=saved;return rc;
failed:
    if(!saved)saved=errno?errno:EIO;
    if(fd>=0)close(fd);
    free(data);errno=saved;
    OUT("{\"error\":\"%s\"}\n",saved==ENOMEM?"out of memory":"cannot read packed update source");return 1;
}
int typed_bulk_update_source(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *input,int is_file){
    return typed_bulk_update_source_ex(root,object,sc,ts,borrowed,input,is_file,NULL,NULL,0);
}
#ifdef TEST_BUILD
size_t shard_test_bulk_row_size(void){return sizeof(BulkRow);}
size_t shard_test_bulk_cell_size(void){return sizeof(BulkCell);}
#endif
