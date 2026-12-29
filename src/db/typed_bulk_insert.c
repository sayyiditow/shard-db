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
} BulkShared;
enum {
    BULK_INPUT_NONE=0,
    BULK_INPUT_JSON_OWNED=1,
    BULK_INPUT_JSON_ALIAS=2,
    BULK_INPUT_LINE=3
};
#define BULK_F_GENERATED     0x01u
#define BULK_F_BORROWED      0x02u
#define BULK_F_SAMPLED_OLD   0x04u
#define BULK_F_DECODE_ERR    0x08u
#define BULK_F_INPUT_SHIFT   4
#define BULK_F_INPUT_MASK    (3u<<BULK_F_INPUT_SHIFT)
#define BULK_F_CAS_TAKEN     0x40u
#define BULK_F_INVALID       0x80u
struct BulkRowExtra;
typedef struct BulkRow {
    char *key;
    union { char *json; const char *line; };
    size_t klen;
    union { size_t line_len; size_t vlen; };
    uint8_t *owned;
    size_t ordinal;
    size_t sampled_old;            /* filled by bulk_sample_old when SAMPLED_OLD set */
    struct BulkRowExtra *extra;    /* cas/errtext/decode metadata, allocated lazily */
    const struct BulkShared *x;    /* request-wide constants */
    int32_t error;
    uint16_t shard;
    uint8_t flags;
    uint8_t why;
} BulkRow;
static inline int bulk_row_kind(const BulkRow *r){
    return (int)((r->flags&BULK_F_INPUT_MASK)>>BULK_F_INPUT_SHIFT);
}
static inline int bulk_row_is_json(const BulkRow *r){
    int k=bulk_row_kind(r);return k==BULK_INPUT_JSON_OWNED||k==BULK_INPUT_JSON_ALIAS;
}
static inline int bulk_row_is_line(const BulkRow *r){return bulk_row_kind(r)==BULK_INPUT_LINE;}
static inline const char *bulk_row_json_text(const BulkRow *r){return bulk_row_is_json(r)?r->json:NULL;}
static inline const char *bulk_row_line_text(const BulkRow *r){return bulk_row_is_line(r)?r->line:NULL;}
static inline void bulk_row_set_kind(BulkRow *r,int kind){
    r->flags=(uint8_t)((r->flags&~BULK_F_INPUT_MASK)|((unsigned)kind<<BULK_F_INPUT_SHIFT));
}
static inline int bulk_row_generated(const BulkRow *r){return (r->flags&BULK_F_GENERATED)!=0;}
static inline int bulk_row_borrowed(const BulkRow *r){return (r->flags&BULK_F_BORROWED)!=0;}
static inline void bulk_row_set_generated(BulkRow *r,int v){if(v)r->flags|=BULK_F_GENERATED;else r->flags&=(uint8_t)~BULK_F_GENERATED;}
static inline int bulk_row_old_can(const BulkRow *r,const BulkShared *x){
    return (x->matched||x->update||x->nidx>0||!x->prebuild)&&!x->if_not_exists&&!bulk_row_generated(r);
}
static inline size_t bulk_row_incoming(const BulkRow *r,const BulkShared *x){
    const char *j=bulk_row_json_text(r);
    if(j)return r->line_len;
    if(x->patch)return x->patch_len;
    return bulk_row_is_line(r)?r->line_len:0;
}
/* Parse-time rejection of an update row, reported in the `errors` array. */
typedef struct {size_t ordinal;char *key;size_t klen;const char *text;} BulkUpdReject;
#define BULK_CAS_CHARGE 4096
typedef struct {char *key;size_t len;} BulkKey;
/* One `if_by_key` entry: the decoded record key and the raw `if` span (it points
 * into the request text, which outlives the call). */
typedef struct BulkIfEnt {char *key;size_t kn;const char *ifs,*ife;int used;} BulkIfEnt;
typedef struct BulkRowExtra {
    CriteriaNode *cas;
    char *errtext;
    BulkIfEnt *hit;
    const char *ctext;
    size_t cas_charge;
} BulkRowExtra;
typedef struct {
    BulkRow *rows;size_t count,cap,errors,skipped;
    BulkKey *keys;size_t nkeys,key_cap;
    int update;BulkMemory memory;
    int stored;                    /* matched mode: keys are stored bytes (no normalisation) */
    BulkUpdReject *urej;size_t nurej,urej_cap;
    CriteriaNode *top_cas;FieldSchema cas_fs;
    size_t seen;                   /* input ordinal counter (every record) */
    size_t cas_charge;             /* budget taken for the `if` tree being added (released on reject) */
    size_t *dropped,ndropped,dropped_cap; /* ordinals rejected before the engine */
    size_t *pos;                   /* auto-key inserts: ordinal->rows[] index; built and charged in
                                    * the pre-engine setup, so the keys[] reply cannot fail */
    BulkErrGroup groups[BULK_GROUPS];size_t ngroups;int groups_truncated;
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
static void bulk_free(BulkRows *b){
    for(size_t i=0;i<b->count;i++){
        BulkRow *r=&b->rows[i];
        if(!bulk_row_borrowed(r))free(r->key);
        if(bulk_row_kind(r)==BULK_INPUT_JSON_OWNED)free(r->json);
        free(r->owned);
        if(r->extra){
            free(r->extra->errtext);
            free_criteria_tree(r->extra->cas);
            free(r->extra);
            bulk_release(&b->memory,sizeof(*r->extra));
            r->extra=NULL;
        }
    }
    for(size_t i=0;i<b->nurej;i++)free(b->urej[i].key);
    free(b->urej);free_criteria_tree(b->top_cas);
    for(size_t g=0;g<b->ngroups;g++)for(size_t k=0;k<BULK_GROUP_KEYS&&k<b->groups[g].n;k++)free(b->groups[g].keys[k]);
    free(b->dropped);free(b->pos);
    for(size_t i=0;i<b->nifm;i++)free(b->ifm[i].key);
    free(b->ifm);
    for(size_t i=0;i<b->nkeys;i++)free(b->keys[i].key);
    free(b->keys);free(b->rows);memset(b,0,sizeof(*b));
}
/* Ownership of key/json transfers only on success. Row pointers are not exposed
 * to the engine until collection and sorting are complete. */
static char *bulk_copy_b(BulkRows *b,const char *p,size_t n){
    if(n==SIZE_MAX){errno=EOVERFLOW;return NULL;}
    if(bulk_take(&b->memory,n+1))return NULL;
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
        if(!bulk_take(&b->memory,take+4)){
            copy=malloc(take+4);
            if(copy){memcpy(copy,src,take);if(cut){memcpy(copy+take,"...",3);take+=3;}copy[take]=0;}
            else bulk_release(&b->memory,take+4);
        }
    }
    g->keys[g->n++]=copy;
}
static int bulk_drop_ord(BulkRows *b,size_t ord){
    if(b->ndropped==b->dropped_cap){
        size_t cap=b->dropped_cap?b->dropped_cap*2:32;
        if(cap<b->dropped_cap||cap>SIZE_MAX/sizeof(*b->dropped))return bulk_fail(EOVERFLOW);
        if(bulk_take(&b->memory,(cap-b->dropped_cap)*sizeof(*b->dropped)))return -1;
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
            if(cap>SIZE_MAX/sizeof(*b->urej)||bulk_take(&b->memory,(cap-b->urej_cap)*sizeof(*b->urej)))return -1;
            BulkUpdReject *n=realloc(b->urej,cap*sizeof(*n));if(!n)return -1;
            b->urej=n;b->urej_cap=cap;
        }
        char *copy=NULL;
        if(key){copy=bulk_copy_b(b,key,kn);if(!copy)return -1;}
        b->urej[b->nurej++]=(BulkUpdReject){ord,copy,kn,text};
        return 0;
    }
    b->errors++;
    bulk_note(b,sc,0,text,key,kn);
    return bulk_drop_ord(b,ord);
}
static int bulk_reject(BulkRows *b,const Schema *sc,int why,size_t ord,const char *key,size_t kn){
    return bulk_reject_text(b,sc,bulk_why_text[why],ord,key,kn);
}
static int bulk_track_key(BulkRows *b,const char *key,size_t len);
static int bulk_add(BulkRows *b,char *key,size_t kn,const char *json,size_t json_len,
    int json_owned,const char *line,size_t ln,const Schema *sc,int invalid,int key_only,
    CriteriaNode *cas,const char *ctext){
    size_t ord=b->seen++;
    int why=0;
    /* A provided auto-key that does not parse is a row error (insert only; update keeps
     * its existing request-level handling). */
    if(!invalid&&!b->update&&key&&kn&&sc->auto_key!=AK_NONE){
        uint8_t tmp[16];int64_t num;
        if(strlen(key)!=kn||(sc->auto_key==AK_UUID?parse_uuid_string(key,tmp):parse_seq_key(key,&num)))
            invalid=1;
    }
    if(invalid)why=W_INVALID_KEY;
    else if((!key||!kn)&&(b->update||sc->auto_key==AK_NONE))why=W_MISSING_KEY;
    else if(kn>(sc->auto_key==AK_NONE?(size_t)sc->max_key:MAX_KEY_CEILING))why=W_KEY_LONG;
    else if(key_only)why=W_FEW;   /* a bare key is never a record: row error before the engine */
    else if(!json&&!line)why=W_NOT_OBJECT;
    if(why||ctext){
        /* Ownership transfers only on success: a failed bookkeeping step (budget,
         * allocation) returns -1 with key/json/cas still owned by the caller. */
        int rc=why?bulk_reject(b,sc,why,ord,key,kn):bulk_reject_text(b,sc,ctext,ord,key,kn);   /* key is NULL when it could not be decoded */
        if(rc)return rc;
        if(cas)bulk_release(&b->memory,b->cas_charge);
        /* Release the rejected row's charges (success path of the rejection:
         * the row is dropped, its memory goes with it). The key's take was
         * bulk_key's escaped_len+1 or bulk_copy_b's klen+1 — both >= klen+1,
         * so releasing klen+1 under-releases (safe). The value copy's charge
         * is exactly strlen+1. The CAS charge is already released above. */
        if(key)bulk_release(&b->memory,kn+1);
        if(json&&json_owned){bulk_release(&b->memory,json_len+1);free((char*)json);}
        free(key);free_criteria_tree(cas);return 0;
    }
    /* Insert: only rows that passed the key checks take part in duplicate detection, so
     * rejected rows (invalid/too-long/not-an-object) are row errors, never a whole-request
     * duplicate failure. Update tracks every key up front (partial patches must not
     * compose independently against one OLD). */
    if(!b->update&&sc->auto_key!=AK_NONE&&bulk_track_key(b,key,kn))return -1;   /* AK_NONE keys never change: bulk_normalize's one key sort is the duplicate check */
    if(b->count==b->cap){
        size_t cap=b->cap?b->cap*2:32;
        if(cap<b->cap||cap>SIZE_MAX/sizeof(*b->rows))return bulk_fail(EOVERFLOW);
        /* Delta charge (matches bulk_drop_ord): only the growth is new memory. */
        size_t delta=(cap-b->cap)*sizeof(*b->rows);
        if(bulk_take(&b->memory,delta))return -1;
        BulkRow *r=realloc(b->rows,cap*sizeof(*r));
        if(!r){bulk_release(&b->memory,delta);return -1;}
        b->rows=r;b->cap=cap;
    }
    uint8_t hash[16]={0};if(key&&kn)compute_hash_raw(key,kn,hash);
    BulkRow *nr=&b->rows[b->count];
    memset(nr,0,sizeof(*nr));
    nr->key=key;nr->klen=kn;nr->ordinal=ord;
    nr->shard=(uint16_t)compute_record_shard(hash,sc->splits);
    if(json){
        nr->json=(char*)json;nr->line_len=json_len;
        bulk_row_set_kind(nr,json_owned?BULK_INPUT_JSON_OWNED:BULK_INPUT_JSON_ALIAS);
    }else if(line){
        nr->line=line;nr->line_len=ln;
        bulk_row_set_kind(nr,BULK_INPUT_LINE);
    }else{
        nr->line_len=ln;
        bulk_row_set_kind(nr,BULK_INPUT_NONE);
    }
    if(cas){
        if(bulk_take(&b->memory,sizeof(*nr->extra)))return -1;
        nr->extra=calloc(1,sizeof(*nr->extra));
        if(!nr->extra){bulk_release(&b->memory,sizeof(*nr->extra));return bulk_fail(ENOMEM);}
        nr->extra->cas=cas;
    }
    b->count++;return 0;
}
/* Track every update storage key before patch/key-size validation. Partial
 * patches of one key must not compose independently against the same OLD. */
static int bulk_track_key(BulkRows *b,const char *key,size_t len){
    if(!key||!len)return 0;
    if(b->nkeys==b->key_cap){
        size_t cap=b->key_cap?b->key_cap*2:32;
        if(cap<b->key_cap||cap>SIZE_MAX/sizeof(*b->keys))return bulk_fail(EOVERFLOW);
        /* Delta charge: only the growth is new memory. */
        size_t delta=(cap-b->key_cap)*sizeof(*b->keys);
        if(bulk_take(&b->memory,delta))return -1;
        BulkKey *p=realloc(b->keys,cap*sizeof(*p));
        if(!p){bulk_release(&b->memory,delta);return -1;}
        b->keys=p;b->key_cap=cap;
    }
    char *copy=bulk_copy_b(b,key,len);if(!copy)return -1;
    b->keys[b->nkeys++]=(BulkKey){copy,len};return 0;
}
static int bulk_key_order(const void *a,const void *b){
    const BulkKey *x=a,*y=b;size_t n=x->len<y->len?x->len:y->len;
    int c=memcmp(x->key,y->key,n);return c?c:x->len<y->len?-1:x->len>y->len;
}
static int bulk_check_duplicates(BulkRows *b){
    if(b->nkeys>1){
        qsort(b->keys,b->nkeys,sizeof(*b->keys),bulk_key_order);
        for(size_t i=1;i<b->nkeys;i++)
            if(!bulk_key_order(&b->keys[i-1],&b->keys[i]))return bulk_fail(EEXIST);
    }
    /* The copies exist only for this check: free them and release exactly
     * what bulk_track_key took. */
    for(size_t i=0;i<b->nkeys;i++){
        bulk_release(&b->memory,b->keys[i].len+1);
        free(b->keys[i].key);
    }
    bulk_release(&b->memory,b->key_cap*sizeof(*b->keys));
    free(b->keys);b->keys=NULL;b->nkeys=b->key_cap=0;
    return 0;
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
    if(bulk_take(&b->memory,(size_t)(end-p-1)))return -1;
    int rc=json_unescape_key(p+1,(size_t)(end-p-2),key,len,validate);
    if(rc==-1){bulk_release(&b->memory,(size_t)(end-p-1));*key=NULL;*len=0;if(invalid)*invalid=1;return 0;}
    if(rc)return -1;
    /* An explicit empty key is invalid for record keys (single insert rejects it too). */
    if(validate&&!*len){bulk_release(&b->memory,(size_t)(end-p-1));free(*key);*key=NULL;*len=0;if(invalid)*invalid=1;}
    return 0;
}
/* Delimited keys are raw cell bytes (never unescaped): NUL/control only. */
static int bulk_key_bytes_valid(const char *p,size_t n){
    for(size_t i=0;i<n;i++)if((unsigned char)p[i]<0x20)return 0;
    return 1;
}
static int bulk_expired(const QueryDeadline *d){
    return d->timeout_ms&&now_ms_coarse()-d->t0_ms>(uint64_t)d->timeout_ms;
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
            if(bulk_take(&b->memory,delta)){free(k);return -1;}
            BulkIfEnt *e=realloc(b->ifm,nc*sizeof(*e));
            if(!e){bulk_release(&b->memory,delta);free(k);errno=ENOMEM;return -1;}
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
/* Whole-document validation happens before this collector; skip_value never
 * sees malformed input. Non-object values are row errors, not partial JSON. */
static BulkRowExtra *bulk_row_extra(BulkRow *r,BulkMemory *mem);
static void bulk_maybe_free_extra(BulkRow *r,BulkMemory *mem);

/* ---- JSON record decode, in parallel ------------------------------------------------------
 * The serial scan finds each record's span; per-record decode runs on the CPU
 * pool directly into a pre-sized BulkRow array; the serial pass then validates,
 * accounts and compacts in input order, preserving bulk_add's ordering, error
 * groups and counters without a BulkDec intermediate array. */
typedef struct {const char *p,*end,*v,*ve;} BulkSpan;
typedef struct {
    BulkRows *b;const TypedSchema *ts;const BulkSpan *spans;BulkRow *rows;
    size_t from,to;int dict;const QueryDeadline *dl;const char *text_end;
} BulkDecodeTask;
#ifdef TEST_BUILD
size_t g_typed_bulk_chunk_records=0;   /* tests: force a chunk size (0 = default rule) */
#endif
static void bulk_decode_one(BulkDecodeTask *t,size_t i){
    BulkRows *b=t->b;const BulkSpan *sp=&t->spans[i];BulkRow *row=&t->rows[i];
    const char *p=sp->p,*end=sp->end,*v=sp->v,*ve=sp->ve,*ifs=NULL,*ife=NULL;
    row->ordinal=i;
    if(bulk_expired(t->dl)){row->error=ETIMEDOUT;row->flags|=BULK_F_DECODE_ERR;return;}
    if(t->dict){
        int inv=0;
        if(bulk_key(b,p,end,&row->key,&row->klen,1,&inv)){
            row->error=errno?errno:ENOMEM;row->flags|=BULK_F_DECODE_ERR;return;
        }
        if(inv)row->flags|=BULK_F_INVALID;
        if(b->nifm&&row->key){
            BulkIfEnt probe={.key=row->key,.kn=row->klen};
            BulkIfEnt *hit=bsearch(&probe,b->ifm,b->nifm,sizeof(*b->ifm),bulk_ifent_order);
            if(hit){
                BulkRowExtra *e=bulk_row_extra(row,&b->memory);
                if(!e){row->error=ENOMEM;row->flags|=BULK_F_DECODE_ERR;return;}
                e->hit=hit;ifs=hit->ifs;ife=hit->ife;
            }
        }
    }else{
        v=NULL;ve=NULL;
        if(*p=='{'){
            const char *q=bulk_space(p+1);
            while(*q!='}'){
                const char *ke=json_skip_value_span(q,sp->end);char *name=NULL;size_t nn=0;
                if(bulk_key(b,q,ke,&name,&nn,0,NULL)){
                    row->error=errno?errno:ENOMEM;row->flags|=BULK_F_DECODE_ERR;
                    free(row->key);row->key=NULL;return;
                }
                const char *x=bulk_space(bulk_space(ke)+1),*xe=json_skip_value_span(x,sp->end);
                if(nn==3&&!memcmp(name,"key",3)){
                    if(row->key)bulk_release(&b->memory,row->klen+1);
                    free(row->key);row->key=NULL;row->klen=0;
                    row->flags&=(uint8_t)~BULK_F_INVALID;
                    int inv=0;
                    if(bulk_key(b,x,xe,&row->key,&row->klen,1,&inv)){
                        row->error=errno?errno:ENOMEM;row->flags|=BULK_F_DECODE_ERR;
                        free(name);return;
                    }
                    if(inv)row->flags|=BULK_F_INVALID;
                }else if(nn==5&&!memcmp(name,"value",5)){v=x;ve=xe;}
                else if(b->update&&nn==2&&!memcmp(name,"if",2)){ifs=x;ife=xe;}
                if(name)bulk_release(&b->memory,(size_t)(ke-q-1));
                free(name);q=bulk_space(xe);if(*q==',')q=bulk_space(q+1);
            }
        }
    }
    if(v&&*v=='{'){
        row->json=(char*)v;row->line_len=(size_t)(ve-v);
        bulk_row_set_kind(row,BULK_INPUT_JSON_ALIAS);
    }
    if(ifs){
        size_t il=(size_t)(ife-ifs);
        char *ibuf=bulk_copy_b(b,ifs,il);
        if(!ibuf){row->error=errno?errno:ENOMEM;row->flags|=BULK_F_DECODE_ERR;return;}
        char cerr[256];cerr[0]=0;
        CriteriaNode *tree=cas_prepare_tree(ibuf,(TypedSchema*)t->ts,1,cerr,sizeof(cerr));
        free(ibuf);bulk_release(&b->memory,il+1);
        BulkRowExtra *e=bulk_row_extra(row,&b->memory);
        if(!e){free_criteria_tree(tree);row->error=ENOMEM;row->flags|=BULK_F_DECODE_ERR;return;}
        if(!tree&&cerr[0])e->ctext="invalid if condition";
        else if(tree){e->cas=tree;e->cas_charge=BULK_CAS_CHARGE+8*il;}
    }
}
static void *bulk_decode_worker(void *raw){
    BulkDecodeTask *t=raw;
    int pooled=parallel_in_pool_worker();   /* the request thread (single chunk) keeps exact shared accounting */
    BulkAcct prev=t_bulk_acct;
    if(pooled)t_bulk_acct=(BulkAcct){&t->b->memory,0};
    for(size_t i=t->from;i<t->to;i++){
        bulk_decode_one(t,i);
        if(t->rows[i].flags&BULK_F_DECODE_ERR)break;
    }
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
static void bulk_decode_cleanup_rows(BulkRows *b,size_t n){
    for(size_t i=0;i<n;i++){
        BulkRow *r=&b->rows[i];
        if(r->extra){
            if(r->extra->errtext){
                bulk_release(&b->memory,strlen(r->extra->errtext)+1);
                free(r->extra->errtext);
            }
            if((r->flags&BULK_F_CAS_TAKEN)&&r->extra->cas_charge)
                bulk_release(&b->memory,r->extra->cas_charge);
            free_criteria_tree(r->extra->cas);
            free(r->extra);
            bulk_release(&b->memory,sizeof(*r->extra));
            r->extra=NULL;
        }
        if(!bulk_row_borrowed(r)){
            if(r->key)bulk_release(&b->memory,r->klen+1);
            free(r->key);
        }
        if(bulk_row_kind(r)==BULK_INPUT_JSON_OWNED)free(r->json);
        free(r->owned);
        memset(r,0,sizeof(*r));
    }
    b->count=0;
}
static int bulk_finalize_decoded(BulkRows *b,const Schema *sc,size_t n){
    size_t kept=0;
    for(size_t i=0;i<n;i++){
        BulkRow *src=&b->rows[i];
        if(src->flags&BULK_F_DECODE_ERR){errno=src->error?src->error:EIO;return -1;}
        int invalid=(src->flags&BULK_F_INVALID)!=0;
        const char *json=bulk_row_json_text(src);
        if(src->extra&&src->extra->hit){src->extra->hit->used=1;}
        CriteriaNode *cas=src->extra?src->extra->cas:NULL;
        const char *ctext=src->extra?src->extra->ctext:NULL;
        if(cas){
            b->cas_charge=src->extra->cas_charge;
            if(bulk_take(&b->memory,b->cas_charge)){errno=ENOMEM;return -1;}
            src->flags|=BULK_F_CAS_TAKEN;
        }
        if(b->update&&bulk_track_key(b,src->key,src->klen))return -1;
        int why=0;
        if(!invalid&&!b->update&&src->key&&src->klen&&sc->auto_key!=AK_NONE){
            uint8_t tmp[16];int64_t num;
            if(strlen(src->key)!=src->klen||(sc->auto_key==AK_UUID?parse_uuid_string(src->key,tmp):parse_seq_key(src->key,&num)))
                invalid=1;
        }
        if(invalid)why=W_INVALID_KEY;
        else if((!src->key||!src->klen)&&(b->update||sc->auto_key==AK_NONE))why=W_MISSING_KEY;
        else if(src->klen>(sc->auto_key==AK_NONE?(size_t)sc->max_key:MAX_KEY_CEILING))why=W_KEY_LONG;
        else if(!json)why=W_NOT_OBJECT;
        if(why||ctext){
            int rc=why?bulk_reject(b,sc,why,i,src->key,src->klen):bulk_reject_text(b,sc,ctext,i,src->key,src->klen);
            if(rc)return -1;
            if(cas&&(src->flags&BULK_F_CAS_TAKEN)){bulk_release(&b->memory,b->cas_charge);src->flags&=(uint8_t)~BULK_F_CAS_TAKEN;}
            if(src->key)bulk_release(&b->memory,src->klen+1);
            if(src->extra){
                free(src->extra->errtext);
                free_criteria_tree(src->extra->cas);
                free(src->extra);
                bulk_release(&b->memory,sizeof(*src->extra));
                src->extra=NULL;
            }
            if(!bulk_row_borrowed(src))free(src->key);
            memset(src,0,sizeof(*src));
            continue;
        }
        if(!b->update&&sc->auto_key!=AK_NONE&&bulk_track_key(b,src->key,src->klen))return -1;
        uint8_t hash[16]={0};if(src->key&&src->klen)compute_hash_raw(src->key,src->klen,hash);
        src->shard=(uint16_t)compute_record_shard(hash,sc->splits);
        if(src->extra){
            src->extra->hit=NULL;src->extra->ctext=NULL;
            bulk_maybe_free_extra(src,&b->memory);
        }
        if(kept!=i){b->rows[kept]=*src;memset(src,0,sizeof(*src));}
        kept++;
    }
    b->count=kept;b->seen=n;
    return 0;
}
static int bulk_json(BulkRows *b,const char *text,size_t len,const Schema *sc,const TypedSchema *ts,QueryDeadline *dl){
    if(typed_json_validate_span(text,len))return -1;
    const char *text_end=text+len;
    const char *p=bulk_space(text);int dict=*p=='{';
    if(!dict&&*p!='[')return bulk_fail(EINVAL);
    char close=dict?'}':']';p=bulk_space(p+1);
    /* Serial span scan: only finds where each record ends. */
    BulkSpan *spans=NULL;size_t n=0,cap=0,charged=0;   /* charged: span-table bytes on the budget */
#ifdef TEST_BUILD
    size_t scan_base=atomic_load(&b->memory.used);
#endif
    int rc=-1;
    while(p<text_end&&*p!=close){
        if((n&4095)==0&&bulk_expired(dl)){errno=ETIMEDOUT;goto done;}
        if(n==cap){
            size_t nc=cap?cap*2:1024;
            if(nc>SIZE_MAX/sizeof(*spans)){errno=EOVERFLOW;goto done;}
            size_t delta=(nc-cap)*sizeof(*spans);
            if(bulk_take(&b->memory,delta))goto done;
            charged+=delta;
            BulkSpan *ns=realloc(spans,nc*sizeof(*ns));if(!ns)goto done;
            spans=ns;cap=nc;
        }
        BulkSpan *sp=&spans[n++];sp->p=p;sp->v=sp->ve=NULL;
        sp->end=json_skip_value_span(p,text_end);
        if(dict){sp->v=bulk_space(bulk_space(sp->end)+1);sp->ve=json_skip_value_span(sp->v,text_end);p=sp->ve;}
        else p=sp->end;
        if(p<text_end){p=bulk_space(p);if(p<text_end&&*p==',')p=bulk_space(p+1);}
    }
    if(!n){rc=0;goto done;}
    if(cap>n){
        BulkSpan *shr=realloc(spans,n*sizeof(*spans));
        if(shr){spans=shr;bulk_release(&b->memory,(cap-n)*sizeof(*spans));charged-=(cap-n)*sizeof(*spans);}
    }
    if(n>SIZE_MAX/sizeof(BulkRow)){errno=EOVERFLOW;goto done;}
    size_t rowbytes=n*sizeof(BulkRow);
    if(bulk_take(&b->memory,rowbytes))goto done;
    BulkRow *rows=calloc(n,sizeof(*rows));
    if(!rows){bulk_release(&b->memory,rowbytes);goto done;}
    b->rows=rows;b->cap=n;b->count=0;
#ifdef TEST_BUILD
    atomic_store(&g_shard_test_bulk_scan_charge,atomic_load(&b->memory.used)-scan_base);
#endif
    /* Chunks: bounded task count; below 4096 records everything runs inline as one chunk. */
    size_t chunk=n<4096?n:(n+63)/64;if(chunk<2048&&n>=4096)chunk=2048;
#ifdef TEST_BUILD
    if(g_typed_bulk_chunk_records)chunk=g_typed_bulk_chunk_records;
    {const char *e=getenv("SHARD_TEST_BULK_CHUNK");if(e&&atol(e)>0)chunk=(size_t)atol(e);}   /* suite-wide chunk forcing */
#endif
    size_t ntasks=(n+chunk-1)/chunk;
    BulkDecodeTask *tasks=malloc(ntasks*sizeof(*tasks));
    if(!tasks){bulk_release(&b->memory,rowbytes);free(rows);b->rows=NULL;b->cap=0;goto done;}
    for(size_t k=0;k<ntasks;k++){
        tasks[k]=(BulkDecodeTask){b,ts,spans,rows,k*chunk,(k+1)*chunk<n?(k+1)*chunk:n,dict,dl,text_end};
    }
    if(ntasks==1)bulk_decode_worker(&tasks[0]);
    else parallel_for(bulk_decode_worker,tasks,(int)ntasks,sizeof(*tasks));
    free(tasks);free(spans);bulk_release(&b->memory,charged);
#ifdef TEST_BUILD
    atomic_store(&g_shard_test_bulk_parsed_charge,atomic_load(&b->memory.used)-scan_base);
#endif
    rc=bulk_finalize_decoded(b,sc,n);
    if(rc){int e=errno;bulk_decode_cleanup_rows(b,n);errno=e;}
    return rc;
done:
    {int e=errno;free(spans);bulk_release(&b->memory,charged);errno=e;}
    return rc;
}
static int bulk_delimited(BulkRows *b,const char *data,size_t len,
    const Schema *sc,char delimiter,QueryDeadline *dl){
    if(!len||!delimiter||delimiter=='\n'||delimiter=='\r')return bulk_fail(EINVAL);
    size_t at=0;
    while(at<len){
        if(bulk_expired(dl))return bulk_fail(ETIMEDOUT);
        size_t start=at;while(at<len&&data[at]!='\n'&&data[at]!='\r')at++;
        size_t end=at;
        if(at<len&&data[at]=='\r')at++;
        if(at<len&&data[at]=='\n')at++;
        if(end==start)continue;
        size_t key_end=start;while(key_end<end&&data[key_end]!=delimiter)key_end++;
        /* A key alone is not a positional record: bulk-update skips it (slice 3
         * unchanged); insert counts it as a row error (`too few cells`). */
        int key_only=key_end==end;
        if(key_only&&b->update)continue;
        char *key=bulk_copy_b(b,data+start,key_end-start);if(!key)return -1;
        int invalid=!b->update&&!bulk_key_bytes_valid(key,key_end-start);
        if(b->update&&bulk_track_key(b,key,key_end-start)){free(key);return -1;}
        const char *line=key_only?NULL:data+key_end+1;
        size_t ln=key_only?0:(size_t)((data+end)-line);
        if(bulk_add(b,key,key_end-start,NULL,0,0,line,ln,sc,invalid,key_only,NULL,NULL)){free(key);return -1;}
    }
    return 0;
}
static int bulk_order(const void *a,const void *b){
    const BulkRow *x=a,*y=b;
    if(x->shard!=y->shard)return x->shard<y->shard?-1:1;
    return x->ordinal<y->ordinal?-1:x->ordinal>y->ordinal;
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
    if(!e->cas&&!e->errtext&&!e->hit&&!e->ctext&&!e->cas_charge){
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
    unsigned prep=TYPED_PREP_STRICT|(r->x->dry?TYPED_PREP_DRY_DEFAULTS:0);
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
        if(is_update)rc=typed_update_computed_alloc_span_ex(r->x->ts,old,patch,source,TYPED_PREP_STRICT,&r->owned,&len,eb,sizeof(eb));
        else rc=typed_insert_alloc_span_ex(r->x->ts,old,patch,source,r->x->root,r->x->object,prep,&r->owned,&len,eb,sizeof(eb));
    }
    else if(is_update){
        size_t want=r->x->want,cells=1;
        for(size_t k=0;k<r->line_len;k++)if(ltext[k]==r->x->delimiter)cells++;
        if(cells>want){
            r->error=EINVAL;r->why=W_MANY;
            bulk_release(mem,held);return -1;
        }
        TypedInput inputs[MAX_FIELDS];memset(inputs,0,(size_t)r->x->ts->nfields*sizeof(inputs[0]));size_t at=0;
        for(int i=0;i<r->x->ts->nfields;i++){
            if(r->x->ts->fields[i].removed)continue;
            size_t begin=at;while(at<r->line_len&&ltext[at]!=r->x->delimiter)at++;
            size_t n=at-begin;if(at<r->line_len)at++;
            inputs[i]=(TypedInput){ltext+begin,n,(uint8_t)(n!=0),0,0};
        }
        rc=typed_update_alloc(r->x->ts,old,inputs,1,&r->owned,&len,eb,sizeof(eb));
    }
    else{
        size_t want=r->x->want,cells=1;
        for(size_t k=0;k<r->line_len;k++)if(ltext[k]==r->x->delimiter)cells++;
        if(cells!=want){
            r->error=EINVAL;r->why=cells<want?W_FEW:W_MANY;
            bulk_release(mem,held);return -1;
        }
        TypedInput inputs[MAX_FIELDS];memset(inputs,0,(size_t)r->x->ts->nfields*sizeof(inputs[0]));size_t at=0;
        for(int i=0;i<r->x->ts->nfields;i++){
            if(r->x->ts->fields[i].removed)continue;
            size_t begin=at;while(at<r->line_len&&ltext[at]!=r->x->delimiter)at++;
            size_t n=at-begin;if(at<r->line_len)at++;
            inputs[i]=(TypedInput){ltext+begin,n,(uint8_t)(n!=0),0,0};
        }
        rc=typed_insert_inputs_alloc_ex(r->x->ts,old,inputs,prep,r->x->root,r->x->object,&r->owned,&len,eb,sizeof(eb));
    }
    size_t physical=0;
    if(rc||len>(size_t)r->x->sc->max_value||
        pkr_record_fits(&r->x->ts->packed,len,r->klen,slotcask_seg_max_bytes(),&physical)!=DEC_OK||
        physical>(size_t)r->x->sc->slot_size){
        r->error=rc?(errno?errno:EINVAL):E2BIG;
        if(rc&&eb[0]){r->why=W_CTOR;bulk_set_errtext(r,eb);}
        free(r->owned);r->owned=NULL;bulk_release(mem,held);return -1;
    }
    if(typed_index_validate_new(r->x->ts,r->owned,len,PKR_FLAGS,
        r->x->indexes,r->x->index_types,r->x->nidx)){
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
typedef struct {BulkRow *rows;size_t from,to;char delimiter;BulkMemory *memory;} BulkPrebuild;
static void bulk_prebuild_release_json(BulkRow *r){
    int kind=bulk_row_kind(r);
    if(kind==BULK_INPUT_JSON_OWNED||kind==BULK_INPUT_JSON_ALIAS){
        if(kind==BULK_INPUT_JSON_ALIAS){
            r->json=NULL;bulk_row_set_kind(r,BULK_INPUT_NONE);return;
        }
        size_t n=r->line_len?r->line_len:strlen(r->json);
        n+=1;
#ifdef TEST_BUILD
        atomic_fetch_add(&g_shard_test_bulk_mem_released_json,n);
#endif
        free(r->json);r->json=NULL;bulk_row_set_kind(r,BULK_INPUT_NONE);
        bulk_release(r->x->memory,n);
    }
}
static int bulk_prebuild_oom_error(int e){return e==ENOMEM||e==ENOBUFS;}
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
        }
    }
    if(pooled)bulk_acct_leave(prev);
    return NULL;
}
static int bulk_prebuild_rows(BulkRow *rows,size_t count,char delimiter){
    const size_t chunk=2048;
    size_t n=(count+chunk-1)/chunk;if(!n)return 0;
    BulkMemory *memory=rows[0].x?rows[0].x->memory:NULL;
    if(n==1){BulkPrebuild t={rows,0,count,delimiter,memory};bulk_prebuild_worker(&t);}
    else{
      if(n>64)n=64;
      size_t per=(count+n-1)/n;
      BulkPrebuild *tasks=calloc(n,sizeof(*tasks));
      if(!tasks){BulkPrebuild t={rows,0,count,delimiter,memory};bulk_prebuild_worker(&t);}
      else{
        size_t used=0;
        for(size_t k=0;k<n;k++){
            size_t from=k*per;if(from>=count)break;
            size_t to=from+per;if(to>count)to=count;
            tasks[used++]=(BulkPrebuild){rows,from,to,delimiter,memory};
        }
        parallel_for(bulk_prebuild_worker,tasks,(int)used,sizeof(*tasks));
        free(tasks);
      }
    }
    /* Retry memory-failed rows one at a time, with the bridge reserve still
     * held.  A row that still fails becomes the whole-request ENOMEM failure. */
    for(size_t i=0;i<count;i++){
        BulkRow *r=&rows[i];
        if(!bulk_prebuild_oom_error(r->error))continue;
        BulkCell cell={r};
        size_t built=0;
        (void)bulk_build(NULL,&cell,&built);
        int failed=r->error&&bulk_prebuild_oom_error(r->error);
        bulk_prebuild_release_json(r);
        if(failed){errno=ENOMEM;return -1;}
        if(!r->error)r->vlen=built;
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
static int bulk_normalize(BulkRows *b,const Schema *sc,const char *root,const char *object,int dry){
    if(sc->auto_key!=AK_NONE&&sc->auto_key!=AK_UUID&&sc->auto_key!=AK_SEQ)return bulk_fail(EINVAL);
    size_t missing=0;for(size_t i=0;i<b->count;i++)if(!b->rows[i].klen)missing++;
    if(missing&&(b->update||sc->auto_key==AK_NONE))return bulk_fail(EINVAL);
    if(missing>INT_MAX)return bulk_fail(EOVERFLOW);
    uint8_t *uuids=NULL;long long sequence=0;
    if(dry&&missing){
        /* Dry run: no generator moves. Omitted keys get unique in-memory
         * placeholders (never rendered) so rows still flow through the
         * constructors; they are excluded from OLD reads and duplicate checks. */
    }else if(missing&&sc->auto_key==AK_UUID){
        if(missing>SIZE_MAX/16||bulk_take(&b->memory,16*missing))return -1;
        uuids=malloc(16*missing);
        if(!uuids)return -1;
        if(gen_uuid4_batch(uuids,(int)missing)){free(uuids);return bulk_fail(EIO);}
    }else if(missing){
        sequence=seq_next_val_batch(root,object,sc->auto_key_seq_name,(int)missing);
        if(sequence<0||(uint64_t)sequence>(uint64_t)INT64_MAX-(missing-1)){free(uuids);return bulk_fail(EIO);}
    }
    /* Duplicate detection: one open-addressed table of row indexes keyed by the key hash, filled as
     * each row's final key is known (replaces a sort of every key). Rows are compared byte for byte
     * on a hash match, so a collision never reports a false duplicate. */
    uint32_t *dseen=NULL;size_t dmask=0;
    if(b->count>1&&!b->stored){
        size_t cap=64;while(cap<b->count*2){if(cap>SIZE_MAX/4){free(uuids);free(dseen);return bulk_fail(EOVERFLOW);}cap<<=1;}
        if(b->count>=UINT32_MAX||cap>SIZE_MAX/sizeof(*dseen)||bulk_take(&b->memory,cap*sizeof(*dseen))){free(uuids);free(dseen);return -1;}
        dseen=calloc(cap,sizeof(*dseen));if(!dseen){free(uuids);free(dseen);return -1;}
        dmask=cap-1;
    }
    size_t generated=0;
    for(size_t i=0;i<b->count;i++){
        BulkRow *r=&b->rows[i];
        if(sc->auto_key!=AK_NONE&&!b->stored){
            uint8_t bytes[16];size_t width=sc->auto_key==AK_UUID?16:8;
            bulk_row_set_generated(r,!r->klen);
            if(r->klen&&strlen(r->key)!=r->klen){free(uuids);free(dseen);return bulk_fail(EINVAL);}
            if(dry&&!r->klen){
                /* placeholder: 0xFD fill + counter, unique per omitted key */
                uint64_t g=generated++;memset(bytes,0xFD,sizeof(bytes));
                for(size_t j=width;j-->width-8;){bytes[j]=(uint8_t)g;g>>=8;}
            }else if(sc->auto_key==AK_UUID){
                if(!r->klen)memcpy(bytes,uuids+16*generated++,16);
                else if(parse_uuid_string(r->key,bytes)){free(uuids);free(dseen);return bulk_fail(EINVAL);}
            }else{
                int64_t number;
                if(!r->klen)number=(int64_t)(sequence+(long long)generated++);
                else if(parse_seq_key(r->key,&number)){free(uuids);free(dseen);return bulk_fail(EINVAL);}
                for(int j=7;j>=0;j--){bytes[j]=(uint8_t)(uint64_t)number;number=(int64_t)((uint64_t)number>>8);}
            }
            if(width>(size_t)sc->max_key||bulk_take(&b->memory,width+1)){free(uuids);free(dseen);return -1;}
            char *key=bulk_copy((const char*)bytes,width);if(!key){free(uuids);free(dseen);return -1;}
            /* A replaced (provided) key's charge goes with it: released by
             * the under-release rule (bulk_key charged escaped_len+1 or
             * bulk_copy_b/CSV klen+1 — both >= klen+1). The new key's
             * width+1 charge above stays (it is the new key). */
            if(r->key)bulk_release(&b->memory,r->klen+1);
            free(r->key);r->key=key;r->klen=width;
        }
        uint8_t hash[16];compute_hash_raw(r->key,r->klen,hash);
        r->shard=(uint16_t)compute_record_shard(hash,sc->splits);
        if(dseen&&!(dry&&bulk_row_generated(r))){
            uint64_t h;memcpy(&h,hash,sizeof(h));
            for(size_t j=(size_t)h&dmask;;j=(j+1)&dmask){
                uint32_t e=dseen[j];
                if(!e){dseen[j]=(uint32_t)(i+1);break;}
                const BulkRow *o=&b->rows[e-1];
                if(o->klen==r->klen&&!memcmp(o->key,r->key,r->klen)){free(uuids);free(dseen);return bulk_fail(EEXIST);}
            }
        }
    }
    /* Success path: the generator batch and the duplicate table are dead —
     * release exactly what was taken (uuids!=NULL / dseen!=NULL imply their
     * takes succeeded). Error exits above discard the whole request, so they
     * release nothing. */
    if(uuids)bulk_release(&b->memory,16*missing);
    if(dseen)bulk_release(&b->memory,(dmask+1)*sizeof(*dseen));
    free(uuids);free(dseen);
    return 0;
}
/* auto-key inserts: ordinal->rows[] index for the keys[] reply. Built and
 * charged before the up-front memory check, so that check already counts it
 * and the reply-side walk cannot fail. */
static int bulk_pos_build(BulkRows *b){
    if(bulk_take(&b->memory,(b->seen?b->seen:1)*sizeof(*b->pos)))return -1;
    b->pos=malloc((b->seen?b->seen:1)*sizeof(*b->pos));
    if(!b->pos)return -1;
    for(size_t i=0;i<b->count;i++)b->pos[b->rows[i].ordinal]=i;
    return 0;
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
/* Error lists are capped, so they are filled in input order. b->rows is in
 * engine (shard) order, but shard grouping is stable: it is a few runs of
 * ascending ordinals. A heap over the run heads walks them in input order
 * without moving rows, and only failing requests pay for it. After a commit
 * there is at most one run per shard (64 KiB of heap at most, uncharged: no
 * budget refusals are allowed there). If it cannot be allocated, rows are
 * walked as they stand. */
typedef struct {size_t next,end;} BulkRun;
typedef struct {const BulkRow *rows;BulkRun *run;size_t nrun,seq,count;} BulkWalk;
static void bulk_walk_sift(BulkWalk *w,size_t i){
    for(;;){
        size_t c=2*i+1;
        if(c>=w->nrun)return;
        if(c+1<w->nrun&&w->rows[w->run[c+1].next].ordinal<w->rows[w->run[c].next].ordinal)c++;
        if(w->rows[w->run[i].next].ordinal<=w->rows[w->run[c].next].ordinal)return;
        BulkRun t=w->run[i];w->run[i]=w->run[c];w->run[c]=t;i=c;
    }
}
static void bulk_walk_open(BulkWalk *w,const BulkRows *b,size_t errors){
    *w=(BulkWalk){.rows=b->rows,.count=errors?b->count:0};
    size_t runs=w->count?1:0;
    for(size_t i=1;i<w->count;i++)if(w->rows[i].ordinal<w->rows[i-1].ordinal)runs++;
    if(runs<2)return;
    w->run=malloc(runs*sizeof(*w->run));
    if(!w->run)return;
    for(size_t i=0,from=0;i<w->count;i++)
        if(i+1==w->count||w->rows[i+1].ordinal<w->rows[i].ordinal){
            w->run[w->nrun++]=(BulkRun){from,i+1};from=i+1;
        }
    for(size_t i=w->nrun/2;i--;)bulk_walk_sift(w,i);
}
/* Next row that failed in or after the engine, NULL when done. */
static const BulkRow *bulk_walk_failed(BulkWalk *w){
    for(;;){
        const BulkRow *r;
        if(w->run){
            if(!w->nrun)return NULL;
            r=&w->rows[w->run[0].next++];
            if(w->run[0].next==w->run[0].end)w->run[0]=w->run[--w->nrun];
            bulk_walk_sift(w,0);
        }else{
            if(w->seq>=w->count)return NULL;
            r=&w->rows[w->seq++];
        }
        if(r->why||r->error)return r;
    }
}
/* Fill the error groups from rows that failed in/after the engine. Decode-time
 * rejects were noted at rejection time, also in input order. `errors` gates the
 * walk: a clean request pays nothing. */
static void bulk_collect_groups(BulkRows *b,const Schema *sc,int dry,size_t errors){
    BulkWalk walk;bulk_walk_open(&walk,b,errors);
    for(const BulkRow *r;(r=bulk_walk_failed(&walk))!=NULL;){
        int w;const char *text=bulk_row_text(r,&w);
        bulk_note(b,sc,1,text,(dry&&bulk_row_generated(r))?NULL:r->key,r->klen);
    }
    free(walk.run);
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
         * positional (documented).
         * Resolved through b->pos (built and charged before the engine ran),
         * so this walk allocates nothing and cannot fail; b->rows keeps the
         * engine's shard order and is never sorted. */
        OUT(",\"keys\":[");
        size_t di=0;
        for(size_t ord=0;ord<b->seen;ord++){
            if(ord)OUT(",");
            if(di<b->ndropped&&b->dropped[di]==ord){OUT("null");di++;continue;}
            const BulkRow *r=&b->rows[b->pos[ord]];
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
    BulkWalk walk;bulk_walk_open(&walk,b,errors);
    const BulkRow *row=bulk_walk_failed(&walk);
    size_t u=0;
    while(u<b->nurej||row){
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
        row=bulk_walk_failed(&walk);
    }
    free(walk.run);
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
typedef struct {
    const Schema *sc;const TypedSchema *ts;const SlotcaskDb *db;
    const char (*fields)[256];const enum IndexType *types;int nidx;
    size_t K,window_cap,schema_const,shared_copy;
    int num_shards;size_t ninputs;
    int cur_valid,cur_shard;
    size_t cur_n,cur_total,cur_old,cur_max_base;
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
    size_t eng=slotcask_bulk_commit_bytes(a->db,a->cur_n);
    eng=need_add(eng,a->cur_old);
    if(a->cur_max_base)eng=need_add(eng,need_add(need_mul(8,a->cur_max_base),4096));
    size_t idx=typed_bulk_index_commit_bytes(a->sc,a->ts,a->fields,a->types,a->nidx,
        a->cur_n,a->cur_total,a->cur_old,a->window_cap,a->merge_peak);
    need_top_push(a->eng_top,&a->eng_n,a->K,eng);
    need_top_push(a->idx_top,&a->idx_n,a->K,idx);
    a->cur_valid=0;a->cur_n=0;a->cur_total=0;a->cur_old=0;a->cur_max_base=0;
}
static void bulk_need_add(BulkNeedAcc *a,int shard,size_t new_len,size_t old_len,
    size_t base_full,int in_window){
    if(!a->cur_valid||a->cur_shard!=shard){bulk_need_finish_shard(a);a->cur_valid=1;a->cur_shard=shard;}
    a->cur_n++;
    size_t est=new_len;
    if(in_window&&a->sc->max_value>=0&&est>(size_t)a->sc->max_value)est=(size_t)a->sc->max_value;
    a->cur_total=need_add(a->cur_total,est);
    a->cur_old=need_add(a->cur_old,old_len);
    if(in_window){
        if(base_full>a->cur_max_base)a->cur_max_base=base_full;
        a->inwindow_owned=need_add(a->inwindow_owned,est);
        if(est>a->overlap_newlen)a->overlap_newlen=est;
    }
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
} BulkOpts;

static int bulk_from_matched(BulkRows *b,const BulkOpts *o){
    if(o->nm>SIZE_MAX/sizeof(*b->rows)||bulk_take(&b->memory,o->nm*sizeof(*b->rows))){errno=ENOMEM;return -1;}
    b->rows=calloc(o->nm,sizeof(*b->rows));if(!b->rows)return -1;
    b->cap=o->nm;b->stored=1;
    for(size_t i=0;i<o->nm;i++){
        b->rows[i].key=o->mkeys[i];b->rows[i].klen=o->mklens[i];b->rows[i].ordinal=i;
        b->rows[i].flags|=BULK_F_BORROWED;
        bulk_row_set_kind(&b->rows[i],BULK_INPUT_NONE);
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

/* Group rows by kf shard, input order kept inside a shard. Rows are appended in ordinal order, so a
 * stable counting sort on the shard gives exactly the (shard, ordinal) order of bulk_order in linear
 * time; the rows are permuted in place (cycle following) through an index array charged to the
 * request budget. Anything unexpected (budget, allocation, shard out of range, ordinals out of
 * order) falls back to the comparison sort. */
static void bulk_sort_rows(BulkRows *b,int splits){
    size_t n=b->count;
    if(n<2)return;
    size_t *dest=NULL,*start=NULL;int ok=splits>0&&splits<=MAX_SPLITS&&n<=SIZE_MAX/sizeof(*dest);
    for(size_t i=0;ok&&i<n;i++){
        if((int)b->rows[i].shard>=splits)ok=0;
        else if(i&&b->rows[i].ordinal<b->rows[i-1].ordinal)ok=0;
    }
    size_t charge=ok?n*sizeof(*dest):0;
    if(ok&&bulk_take(&b->memory,charge))ok=0,charge=0;
    if(ok){dest=malloc(n*sizeof(*dest));start=calloc((size_t)splits+1,sizeof(*start));}
    if(!ok||!dest||!start){
        if(charge)bulk_release(&b->memory,charge);
        free(dest);free(start);
        qsort(b->rows,n,sizeof(*b->rows),bulk_order);return;
    }
    for(size_t i=0;i<n;i++)start[(size_t)b->rows[i].shard+1]++;
    for(int k=0;k<splits;k++)start[k+1]+=start[k];
    for(size_t i=0;i<n;i++)dest[i]=start[b->rows[i].shard]++;
    for(size_t i=0;i<n;i++)
        while(dest[i]!=i){
            size_t j=dest[i];BulkRow t=b->rows[i];
            b->rows[i]=b->rows[j];b->rows[j]=t;
            dest[i]=dest[j];dest[j]=j;
        }
    free(dest);free(start);bulk_release(&b->memory,charge);
}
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
            if(groups&&p->nidx)bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(in_shard));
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
    if(groups&&p->nidx)bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(in_shard));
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
static void bulk_need_feed(BulkNeedAcc *a,SlotcaskBulkShardInput *inputs,size_t groups,
    SlotcaskBulkRec *rec_base,BulkCell *cell_base){
    for(size_t g=0;g<groups;g++){
        for(size_t i=0;i<inputs[g].nrecs;i++){
            BulkRow *r=bulk_active_row(inputs,g,i,rec_base,cell_base);
            const BulkShared *x=r->x;
            int in_window=!x->prebuild;
            size_t old_len=bulk_row_est_old(r,x);
            const char *j=bulk_row_json_text(r);
            size_t copies=j?(x->update?need_count_copy(j,r->line_len):0):(in_window?a->shared_copy:0);
            size_t incoming=bulk_row_incoming(r,x);
            size_t base=need_add(a->schema_const,need_add(old_len,incoming));
            if(copies)base=need_add(base,need_mul(copies,old_len));
            size_t new_len;
            if(!in_window)new_len=r->vlen;
            else{
                new_len=base;
                if(a->sc->max_value>=0&&new_len>(size_t)a->sc->max_value)new_len=(size_t)a->sc->max_value;
            }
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

static int typed_bulk_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,const BulkOpts *o){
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
    BulkRows b={.update=update};b.memory.limit=o->mem_limit?o->mem_limit:g_query_buffer_max_bytes;
    atomic_init(&b.memory.used,0);
    BulkShared shared={.ts=ts,.sc=sc,.root=root,.object=object,.indexes=(const char (*)[256])indexes,
        .index_types=index_types,.nidx=nidx,.patch=o->patch,.patch_len=o->patch?strlen(o->patch):0,
        .crit=o->crit,.crit_fs=o->crit_fs,.cas=o->cas,.cas_fs=o->cas_fs,
        .memory=&b.memory,.mvlens=o->mvlens,.matched=o->nm>0,.delimiter=delimiter,
        .update=(uint8_t)update,.dry=(uint8_t)dry,.if_not_exists=(uint8_t)if_not_exists};
    shared.base_bad=bulk_schema_const(ts,&shared.base_const)!=0;
    for(int i=0;i<ts->nfields;i++)if(!ts->fields[i].removed)shared.want++;
    QueryDeadline dl={now_ms_coarse(),resolve_timeout_ms(),0};
    int rc;
    BulkUpdAgg local={0};BulkUpdAgg *agg=o->agg?o->agg:&local;agg->dry=dry;
    if(update&&!o->nm){
        init_field_schema(&b.cas_fs,root,object);shared.cas_fs=&b.cas_fs;
        if(o->if_json&&o->if_json[0]){
            /* Top-level `if`: compiled once, ANDed with each row's own. `[]` passes. */
            char cerr[256];cerr[0]=0;
            b.top_cas=cas_prepare_tree(o->if_json,(TypedSchema*)ts,1,cerr,sizeof(cerr));
            if(!b.top_cas&&cerr[0]){OUT("{\"error\":\"invalid if condition\"}\n");bulk_free(&b);return 1;}
            shared.cas=b.top_cas;
        }
    }
    if(o->nm){
        if(bulk_from_matched(&b,o))goto fail;
    }else if(format){
        /* The source buffer is charged once, here and on the JSON path below. */
        if(len==SIZE_MAX||bulk_take(&b.memory,len+1))goto fail;
        rc=bulk_delimited(&b,data,len,sc,delimiter,&dl);
        if(rc||bulk_expired(&dl)){if(!rc)errno=ETIMEDOUT;goto fail;}
    }else{
        /* Parsed in place (no copy): every caller passes a NUL-terminated
         * buffer that outlives the request. */
        if(len==SIZE_MAX||bulk_take(&b.memory,len+1))goto fail;
        if(memchr(data,0,len)){errno=EINVAL;goto fail;}
        char *json=(char*)data;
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
        rc=bulk_json(&b,json,len,sc,ts,&dl);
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
        if(rc||bulk_expired(&dl)){if(!rc)errno=ETIMEDOUT;goto fail;}
    }
    if(bulk_check_duplicates(&b)||bulk_normalize(&b,sc,root,object,dry))goto fail;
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
            BulkRow *r=&b.rows[i];r->x=&shared;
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
    bulk_sort_rows(&b,sc->splits);
    /* auto-key inserts: build the ordinal->row index for the keys[] reply now
     * that the rows sit in their final (shard) order — the budget is still
     * open, so failure here is the ordinary budget refusal, before the engine
     * runs. A dry run emits no keys and update replies have none, hence the
     * gate matching the reply's. */
    if(!update&&!dry&&sc->auto_key!=AK_NONE&&b.seen&&bulk_pos_build(&b))goto fail;
    size_t groups=1;
    for(size_t i=1;i<b.count;i++)if(b.rows[i].shard!=b.rows[i-1].shard)groups++;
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
    for(size_t i=0;i<b.count;i++)b.rows[i].x=&shared;
    if(prebuild){
        /* Reserve the bridges' charge (upper bound from the pre-compaction groups) so a bridge budget
         * failure still surfaces before any per-row W_NOMEM drop, then release it right before the
         * bridges take their own. */
        size_t reserve=0;
        if(nidx){
            int over=groups>SIZE_MAX/sizeof(void*);
            reserve=over?SIZE_MAX:groups*sizeof(void*);
            for(size_t i=0,from=0;i<b.count&&!over;i++){
                if(i+1==b.count||b.rows[i+1].shard!=b.rows[i].shard){
                    size_t bb=typed_bulk_index_bridge_bytes(i+1-from);
                    if(bb>SIZE_MAX-reserve){over=1;reserve=SIZE_MAX;}else reserve+=bb;
                    from=i+1;
                }
            }
            if(bulk_take(&b.memory,reserve)){free(inputs);free(cells);free(recs);goto fail;}
        }
        if(bulk_prebuild_rows(b.rows,b.count,delimiter)){
            if(nidx)bulk_release(&b.memory,reserve);
            if(errno==ENOMEM)fail_override="out of memory (query memory budget exceeded: raise QUERY_BUFFER_MB or reduce the request size)";
            free(inputs);free(cells);free(recs);goto fail;
        }
        if(nidx)bulk_release(&b.memory,reserve);
    }
    size_t ng=0,nrec=0,failed=0;
    for(size_t i=0;i<b.count;i++){
        BulkRow *r=&b.rows[i];
        if(prebuild&&(r->error||!r->owned)){failed++;continue;}
        cells[nrec]=(BulkCell){r};
        recs[nrec]=(SlotcaskBulkRec){.key=r->key,.klen=r->klen,.hdr2=PKR_FLAGS,.user_ctx=&cells[nrec],.status=-1,
            .if_not_exists=bulk_row_generated(r)};
        if(prebuild){recs[nrec].value=r->owned;recs[nrec].vlen=r->vlen;}
        if(!ng||r->shard!=(int)inputs[ng-1].kf_shard_id){
            inputs[ng++]=(SlotcaskBulkShardInput){.kf_shard_id=r->shard,.recs=recs+nrec,
                .kind=SLOTCASK_BULK_INPUT_UPSERT,.rc=-1,
                .opts.upsert={.if_not_exists=if_not_exists,.require_existing=update,
                    .value_compute=prebuild?NULL:bulk_value,.value_rewrites_payload=prebuild?0:1}};
        }
        inputs[ng-1].nrecs++;nrec++;
    }
    groups=ng;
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
        if(nidx)for(size_t g=0;g<groups;g++){
            if(!(bridges[g]=typed_bulk_index_bridge_create(
                root,object,sc,ts,(const char (*)[256])indexes,index_types,nidx,&inputs[g],&b.memory))){
                for(size_t k=0;k<g;k++)typed_bulk_index_bridge_free(bridges[k]);
                free(bridges);bulk_release(&b.memory,bridge_array_bytes);free(inputs);free(cells);free(recs);goto fail;
            }
        }
        /* Reserve-upfront estimate (Task 4/5). */
        int matched=shared.matched;
        int request_old_possible=0;
        for(size_t g=0;g<groups&&!request_old_possible;g++)
            for(size_t i=0;i<inputs[g].nrecs;i++){
                BulkRow *r=bulk_active_row(inputs,g,i,recs,cells);
                if(bulk_row_old_can(r,r->x)){request_old_possible=1;break;}
            }
        const TypedBulkIndexProbe *probe=NULL;
        if(nidx>0){
            if(o->probe)probe=o->probe;
            else{
                uint64_t touched=0;
                for(size_t i=0;i<b.count;i++){
                    if(!b.rows[i].key||!b.rows[i].klen){touched=UINT64_MAX;break;}
                    uint8_t h[16];
                    compute_hash_raw(b.rows[i].key,b.rows[i].klen,h);
                    touched=typed_bulk_index_touched_mask_add(sc,touched,h);
                    if(touched==UINT64_MAX)break;
                }
                if(!touched)touched=UINT64_MAX;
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
        bulk_need_feed(&acc,inputs,groups,recs,cells);
        size_t est_eng=0,est_idx=0,est_total=0;
        bulk_need_total(&acc,&est_eng,&est_idx,&est_total);
        bulk_need_record_hooks(est_total,est_eng,est_idx);
        bulk_need_free(&acc);
        size_t used_now=atomic_load(&b.memory.used);
#ifdef TEST_BUILD
        atomic_store(&g_shard_test_bulk_used_at_check,used_now);
        if(matched&&o->mvlens){
            size_t bridge_sum=0;
            if(nidx)for(size_t g=0;g<groups;g++)
                bridge_sum=need_add(bridge_sum,typed_bulk_index_bridge_bytes(inputs[g].nrecs));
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
        b.memory.committing=1;
        rc=slotcask_bulk_request_execute(db,inputs,groups);
        b.memory.committing=0;
        if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
        free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);
        typed_bulk_index_probe_free(owned_probe);owned_probe=NULL;
    }

    size_t inserted=0,skipped=b.skipped,errors=b.errors+failed,updated=0,overwritten=0;int pending=0;
    for(size_t g=0;g<groups;g++){
        if(inputs[g].rc==-2)pending=1;
        for(size_t i=0;i<inputs[g].nrecs;i++){
            SlotcaskBulkRec *r=&inputs[g].recs[i];BulkCell *c=r->user_ctx;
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
    const TypedBulkIndexProbe *probe,size_t request_records,size_t mem_limit){
    BulkOpts o={.update=1,.dry=dry,.mkeys=keys,.mklens=klens,.mvlens=mvlens,.nm=n,.patch=patch,
        .crit=crit,.crit_fs=crit_fs,.cas=cas,.cas_fs=cas_fs,.agg=agg,.probe=probe,
        .request_records=request_records,.mem_limit=mem_limit};
    return typed_bulk_command(root,object,sc,ts,borrowed,NULL,0,0,0,&o);
}
/* File and inline JSON meet here before any legacy parser/default/index access.
 * A short read is a request failure; the full buffer lives through execute. */
int typed_bulk_read_source(const char *path,char **out,size_t *length){
    *out=NULL;*length=0;
    int fd=path?open(path,O_RDONLY):dup(STDIN_FILENO);if(fd<0)return -1;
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
    int fd=open(input,O_RDONLY);char *data=NULL;size_t len=0;int saved=0;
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
size_t shard_test_bulk_span_size(void){return sizeof(BulkSpan);}
size_t shard_test_bulk_cell_size(void){return sizeof(BulkCell);}
#endif
