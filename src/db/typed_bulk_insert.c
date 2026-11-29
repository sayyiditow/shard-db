#include "typed_index.h"
#include <stdatomic.h>
#include "typed_bulk_insert.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

typedef TypedBulkMemory BulkMemory;
static int bulk_take(BulkMemory *m,size_t n){
    size_t used=atomic_load(&m->used);
    do{
        if(used>m->limit||n>m->limit-used){errno=ENOMEM;return -1;}
    }while(!atomic_compare_exchange_weak(&m->used,&used,used+n));
    return 0;
}
static void bulk_release(BulkMemory *m,size_t n){atomic_fetch_sub(&m->used,n);}

int typed_bulk_index_memory_take(void *memory,size_t n){return memory?bulk_take(memory,n):0;}
void typed_bulk_index_memory_release(void *memory,size_t n){if(memory)bulk_release(memory,n);}

/* Row rejection causes (insert error groups). W_CTOR carries verbatim text. */
enum {W_NONE=0,W_INVALID_KEY,W_MISSING_KEY,W_KEY_LONG,W_NOT_OBJECT,W_FEW,W_MANY,
      W_CTOR,W_BOUND,W_NOMEM,W_OLD,W_COMMIT};
static const char *const bulk_why_text[]={"","invalid key","missing key","key too long",
    "value is not an object","row has too few cells","row has too many cells","",
    "record exceeds storage bound","out of memory","invalid OLD record","commit failed"};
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
} BulkShared;
typedef struct {
    char *key,*json;
    size_t klen,ordinal;
    BulkMemory *memory;size_t charged;
    const char *line;
    size_t line_len;
    char *errtext;                 /* constructor text of a failed row; charged strlen+1 */
    int shard,error,generated;
    uint8_t why;
    uint8_t *owned;
    const struct BulkShared *x;     /* request-wide constants shared by every row */
} BulkRow;
typedef struct {char *key;size_t len;} BulkKey;
typedef struct {
    BulkRow *rows;size_t count,cap,errors,skipped;
    BulkKey *keys;size_t nkeys,key_cap;
    int update;BulkMemory memory;
    size_t seen;                   /* input ordinal counter (every record) */
    size_t *dropped,ndropped,dropped_cap; /* ordinals rejected before the engine */
    BulkErrGroup groups[BULK_GROUPS];size_t ngroups;int groups_truncated;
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
    for(size_t i=0;i<b->count;i++){free(b->rows[i].key);free(b->rows[i].json);free(b->rows[i].owned);free(b->rows[i].errtext);}
    for(size_t g=0;g<b->ngroups;g++)for(size_t k=0;k<BULK_GROUP_KEYS&&k<b->groups[g].n;k++)free(b->groups[g].keys[k]);
    free(b->dropped);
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
static int bulk_reject(BulkRows *b,const Schema *sc,int why,size_t ord,const char *key,size_t kn){
    if(b->update){b->skipped++;return 0;}
    b->errors++;
    bulk_note(b,sc,0,bulk_why_text[why],key,kn);
    return bulk_drop_ord(b,ord);
}
static int bulk_track_key(BulkRows *b,const char *key,size_t len);
static int bulk_add(BulkRows *b,char *key,size_t kn,char *json,
    const char *line,size_t ln,const Schema *sc,int invalid,int key_only){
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
    if(why){
        /* Ownership transfers only on success: a failed bookkeeping step (budget,
         * allocation) returns -1 with key/json still owned by the caller. */
        int rc=bulk_reject(b,sc,why,ord,key,kn);   /* key is NULL when it could not be decoded */
        if(rc)return rc;
        free(key);free(json);return 0;
    }
    /* Insert: only rows that passed the key checks take part in duplicate detection, so
     * rejected rows (invalid/too-long/not-an-object) are row errors, never a whole-request
     * duplicate failure. Update tracks every key up front (partial patches must not
     * compose independently against one OLD). */
    if(!b->update&&bulk_track_key(b,key,kn))return -1;
    if(b->count==b->cap){
        size_t cap=b->cap?b->cap*2:32;
        if(cap<b->cap||cap>SIZE_MAX/sizeof(*b->rows))return bulk_fail(EOVERFLOW);
        if(bulk_take(&b->memory,cap*sizeof(*b->rows)))return -1;
        BulkRow *r=realloc(b->rows,cap*sizeof(*r));if(!r)return -1;
        b->rows=r;b->cap=cap;
    }
    uint8_t hash[16]={0};if(key&&kn)compute_hash_raw(key,kn,hash);
    b->rows[b->count]=(BulkRow){.key=key,.klen=kn,.json=json,.line=line,.line_len=ln,
        .ordinal=ord,.shard=compute_record_shard(hash,sc->splits)};
    b->count++;return 0;
}
/* Track every update storage key before patch/key-size validation. Partial
 * patches of one key must not compose independently against the same OLD. */
static int bulk_track_key(BulkRows *b,const char *key,size_t len){
    if(!key||!len)return 0;
    if(b->nkeys==b->key_cap){
        size_t cap=b->key_cap?b->key_cap*2:32;
        if(cap<b->key_cap||cap>SIZE_MAX/sizeof(*b->keys))return bulk_fail(EOVERFLOW);
        if(bulk_take(&b->memory,cap*sizeof(*b->keys)))return -1;
        BulkKey *p=realloc(b->keys,cap*sizeof(*p));if(!p)return -1;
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
/* Whole-document validation happens before this collector; skip_value never
 * sees malformed input. Non-object values are row errors, not partial JSON. */
static int bulk_json(BulkRows *b,const char *text,const Schema *sc,QueryDeadline *dl){
    if(typed_json_validate(text))return -1;
    const char *p=bulk_space(text);int dict=*p=='{';
    if(!dict&&*p!='[')return bulk_fail(EINVAL);
    char close=dict?'}':']';p=bulk_space(p+1);
    while(*p!=close){
        if(bulk_expired(dl))return bulk_fail(ETIMEDOUT);
        char *key=NULL,*value=NULL;size_t kn=0;int invalid=0;
        const char *v=NULL,*ve=NULL,*end=NULL;
        if(dict){
            end=json_skip_value(p);
            if(bulk_key(b,p,end,&key,&kn,1,&invalid))return -1;
            v=bulk_space(bulk_space(end)+1);ve=json_skip_value(v);p=ve;
        }else{
            end=json_skip_value(p);
            if(*p=='{'){
                const char *q=bulk_space(p+1);
                while(*q!='}'){
                    const char *ke=json_skip_value(q);char *name=NULL;size_t nn=0;
                    if(bulk_key(b,q,ke,&name,&nn,0,NULL)){free(key);return -1;}
                    const char *x=bulk_space(bulk_space(ke)+1),*xe=json_skip_value(x);
                    if(nn==3&&!memcmp(name,"key",3)){
                        free(key);key=NULL;kn=0;invalid=0;
                        if(bulk_key(b,x,xe,&key,&kn,1,&invalid)){free(name);return -1;}
                    }else if(nn==5&&!memcmp(name,"value",5)){v=x;ve=xe;}
                    else if(b->update&&nn==2&&!memcmp(name,"if",2)){
                        free(name);free(key);return bulk_fail(ENOTSUP);
                    }
                    free(name);q=bulk_space(xe);if(*q==',')q=bulk_space(q+1);
                }
            }
            p=end;
        }
        if(b->update&&bulk_track_key(b,key,kn)){free(key);return -1;}
        if(v&&*v=='{'){
            value=bulk_copy_b(b,v,(size_t)(ve-v));
            if(!value){free(key);return -1;}
        }
        if(bulk_add(b,key,kn,value,NULL,0,sc,invalid,0)){free(key);free(value);return -1;}
        p=bulk_space(p);if(*p==',')p=bulk_space(p+1);
    }
    return 0;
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
        if(bulk_add(b,key,key_end-start,NULL,line,ln,sc,invalid,key_only)){free(key);return -1;}
    }
    return 0;
}
static int bulk_order(const void *a,const void *b){
    const BulkRow *x=a,*y=b;
    if(x->shard!=y->shard)return x->shard<y->shard?-1:1;
    return x->ordinal<y->ordinal?-1:x->ordinal>y->ordinal;
}
/* Immutable delimiter and row pointer remain valid through synchronous join. */
typedef struct {BulkRow *row;char delimiter;uint8_t update,dry;} BulkCell;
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
static void bulk_set_errtext(BulkRow *r,const char *text){
    size_t n=bulk_utf8_len(text)+1;
    if(bulk_take(r->memory,n))return;
    char *c=malloc(n);
    if(!c){bulk_release(r->memory,n);return;}
    memcpy(c,text,n-1);c[n-1]=0;r->errtext=c;
}
static void bulk_clear_errtext(BulkRow *r){
    if(r->errtext){bulk_release(r->memory,strlen(r->errtext)+1);free(r->errtext);r->errtext=NULL;}
}
static int bulk_value(const SlotcaskOldRecord *old,SlotcaskBulkRec *rec){
    BulkCell *cell=rec->user_ctx;BulkRow *r=cell->row;
    free(r->owned);r->owned=NULL;r->error=0;r->why=0;bulk_clear_errtext(r);
    if(r->charged){bulk_release(r->memory,r->charged);r->charged=0;}
    size_t source=r->json?strlen(r->json):r->line_len;
    size_t base=(size_t)r->x->ts->packed.prefix+r->x->ts->packed.directory;
    if(old&&old->vlen>SIZE_MAX-base){r->error=EOVERFLOW;return -1;}
    if(old)base+=old->vlen;
    if(source>SIZE_MAX-base){r->error=EOVERFLOW;return -1;}base+=source;
    for(int i=0;i<r->x->ts->nfields;i++){
        const TypedField *f=&r->x->ts->fields[i];size_t extra=0;
        if(r->x->ts->packed.fields[i].kind==PKR_FIXED)extra=r->x->ts->packed.fields[i].width;
        if(f->default_kind==DK_LITERAL)extra+=strlen(f->default_val);
        else if(f->default_kind==DK_RANDOM)extra+=2*(size_t)strtoul(f->default_val,NULL,10);
        else if(f->default_kind!=DK_NONE)extra+=256;
        if(extra>SIZE_MAX-base){r->error=EOVERFLOW;return -1;}base+=extra;
    }
    if(base>(SIZE_MAX-4096)/8){r->error=EOVERFLOW;return -1;}
    size_t reservation=8*base+4096;
    if(bulk_take(r->memory,reservation)){r->error=ENOMEM;return -1;}
    r->charged=reservation;
    TypedRowView view;
    if(old&&typed_row_open(r->x->ts,old->value,old->vlen,old->hdr2,&view)){
        r->error=EILSEQ;bulk_release(r->memory,r->charged);r->charged=0;return -1;
    }
    size_t len=0;int rc;char eb[288];eb[0]=0;
    unsigned prep=TYPED_PREP_STRICT|(cell->dry?TYPED_PREP_DRY_DEFAULTS:0);
    if(cell->update&&!old){r->error=EILSEQ;bulk_release(r->memory,r->charged);r->charged=0;return -1;}
    if(r->json){
        if(cell->update)rc=typed_update_json_alloc(r->x->ts,old,r->json,&r->owned,&len,NULL,0);
        else rc=typed_insert_alloc_ex(r->x->ts,old,r->json,r->x->root,r->x->object,prep,&r->owned,&len,eb,sizeof(eb));
    }
    else if(cell->update){
        TypedInput inputs[MAX_FIELDS]={0};size_t at=0;
        for(int i=0;i<r->x->ts->nfields;i++){
            if(r->x->ts->fields[i].removed)continue;
            size_t begin=at;while(at<r->line_len&&r->line[at]!=cell->delimiter)at++;
            size_t n=at-begin;if(at<r->line_len)at++;
            inputs[i]=(TypedInput){r->line+begin,n,(uint8_t)(n!=0),0,0};
        }
        rc=typed_update_alloc(r->x->ts,old,inputs,1,&r->owned,&len,NULL,0);
    }
    else{
        /* Positional insert: exactly one cell per non-removed field. An empty
         * cell is "absent" (default, else NULL if nullable, "" for a not_null
         * varchar, else a row error): see typed_insert_inputs_alloc_ex. */
        size_t want=0,cells=1;
        for(int i=0;i<r->x->ts->nfields;i++)if(!r->x->ts->fields[i].removed)want++;
        for(size_t k=0;k<r->line_len;k++)if(r->line[k]==cell->delimiter)cells++;
        if(cells!=want){
            r->error=EINVAL;r->why=cells<want?W_FEW:W_MANY;
            bulk_release(r->memory,r->charged);r->charged=0;return -1;
        }
        TypedInput inputs[MAX_FIELDS]={0};size_t at=0;
        for(int i=0;i<r->x->ts->nfields;i++){
            if(r->x->ts->fields[i].removed)continue;
            size_t begin=at;while(at<r->line_len&&r->line[at]!=cell->delimiter)at++;
            size_t n=at-begin;if(at<r->line_len)at++;
            inputs[i]=(TypedInput){r->line+begin,n,(uint8_t)(n!=0),0,0};
        }
        rc=typed_insert_inputs_alloc_ex(r->x->ts,old,inputs,prep,r->x->root,r->x->object,&r->owned,&len,eb,sizeof(eb));
    }
    size_t physical=0;
    if(rc||len>(size_t)r->x->sc->max_value||
        pkr_record_fits(&r->x->ts->packed,len,r->klen,slotcask_seg_max_bytes(),&physical)!=DEC_OK||
        physical>(size_t)r->x->sc->slot_size){
        r->error=rc?(errno?errno:EINVAL):E2BIG;
        if(rc&&eb[0]){r->why=W_CTOR;bulk_set_errtext(r,eb);}
        free(r->owned);r->owned=NULL;bulk_release(r->memory,r->charged);r->charged=0;return -1;
    }
    if(typed_index_validate_new(r->x->ts,r->owned,len,PKR_FLAGS,
        r->x->indexes,r->x->index_types,r->x->nidx)){
        r->error=errno?errno:EINVAL;r->why=W_CTOR;
        bulk_set_errtext(r,"indexed value exceeds the ordered-index key limit");free(r->owned);r->owned=NULL;
        bulk_release(r->memory,r->charged);r->charged=0;return -1;
    }
    if(len>r->charged){r->error=EOVERFLOW;free(r->owned);r->owned=NULL;bulk_release(r->memory,r->charged);r->charged=0;return -1;}
    bulk_release(r->memory,r->charged-len);r->charged=len;
    rec->value=r->owned;rec->vlen=len;rec->hdr2=PKR_FLAGS;return 0;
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
static void bulk_update_response(const BulkRows *b,size_t updated,size_t skipped,int global_error){
    OUT("{\"matched\":%zu,\"updated\":%zu,\"skipped\":%zu",b->count,updated,skipped);
    int first=1;
    for(size_t i=0;i<b->count;i++)if(b->rows[i].error){
        const BulkRow *r=&b->rows[i];
        OUT("%s",first?",\"errors\":[":",");first=0;
        OUT("{\"key\":");
        if(r->x->sc&&r->x->sc->auto_key!=AK_NONE){
            char wire[MAX_KEY_CEILING+1];int n=format_wire_key(r->x->sc,r->key,r->klen,wire,sizeof(wire));
            if(n<0)bulk_quote("",0);else bulk_quote(wire,(size_t)n);
        }else bulk_quote(r->key,r->klen);
        const char *why=r->error==ENOMEM?"out of memory":r->error==EILSEQ?
            "invalid OLD record":r->error==E2BIG?"record exceeds storage bound":
            r->error==EIO?"bulk update failed":"invalid packed update";
        OUT(",\"error\":\"%s\"}",why);
    }
    if(!first)OUT("]");
    if(global_error)OUT(",\"error\":\"bulk update failed; outcome may be partial\"");
    OUT("}\n");
}
static int bulk_row_key_order(const void *a,const void *b){
    const BulkRow *x=*(const BulkRow*const*)a,*y=*(const BulkRow*const*)b;
    size_t n=x->klen<y->klen?x->klen:y->klen;int c=memcmp(x->key,y->key,n);
    return c?c:x->klen<y->klen?-1:x->klen>y->klen;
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
    size_t generated=0;
    for(size_t i=0;i<b->count;i++){
        BulkRow *r=&b->rows[i];
        if(sc->auto_key!=AK_NONE){
            uint8_t bytes[16];size_t width=sc->auto_key==AK_UUID?16:8;
            r->generated=!r->klen;
            if(r->klen&&strlen(r->key)!=r->klen){free(uuids);return bulk_fail(EINVAL);}
            if(dry&&!r->klen){
                /* placeholder: 0xFD fill + counter, unique per omitted key */
                uint64_t g=generated++;memset(bytes,0xFD,sizeof(bytes));
                for(size_t j=width;j-->width-8;){bytes[j]=(uint8_t)g;g>>=8;}
            }else if(sc->auto_key==AK_UUID){
                if(!r->klen)memcpy(bytes,uuids+16*generated++,16);
                else if(parse_uuid_string(r->key,bytes)){free(uuids);return bulk_fail(EINVAL);}
            }else{
                int64_t number;
                if(!r->klen)number=(int64_t)(sequence+(long long)generated++);
                else if(parse_seq_key(r->key,&number)){free(uuids);return bulk_fail(EINVAL);}
                for(int j=7;j>=0;j--){bytes[j]=(uint8_t)(uint64_t)number;number=(int64_t)((uint64_t)number>>8);}
            }
            if(width>(size_t)sc->max_key||bulk_take(&b->memory,width+1)){free(uuids);return -1;}
            char *key=bulk_copy((const char*)bytes,width);if(!key){free(uuids);return -1;}
            free(r->key);r->key=key;r->klen=width;
        }
        uint8_t hash[16];compute_hash_raw(r->key,r->klen,hash);
        r->shard=compute_record_shard(hash,sc->splits);r->memory=&b->memory;
    }
    free(uuids);
    if(b->count>1){
        if(b->count>SIZE_MAX/sizeof(BulkRow*)||bulk_take(&b->memory,b->count*sizeof(BulkRow*)))return -1;
        BulkRow **order=malloc(b->count*sizeof(*order));if(!order)return -1;
        size_t norder=0;
        for(size_t i=0;i<b->count;i++)if(!(dry&&b->rows[i].generated))order[norder++]=&b->rows[i];
        qsort(order,norder,sizeof(*order),bulk_row_key_order);
        int duplicate=0;for(size_t i=1;i<norder;i++)if(!bulk_row_key_order(&order[i-1],&order[i])){duplicate=1;break;}
        free(order);if(duplicate)return bulk_fail(EEXIST);
    }
    return 0;
}
static int bulk_ordinal_order(const void *a,const void *b){
    const BulkRow *x=a,*y=b;return x->ordinal<y->ordinal?-1:x->ordinal>y->ordinal;
}
/* Fixed cause -> group text for a row that failed after parse. */
static const char *bulk_row_text(const BulkRow *r,int *why_out){
    int w=r->why;
    if(!w&&r->error){
        w=r->error==ENOMEM?W_NOMEM:r->error==EILSEQ?W_OLD:
          (r->error==E2BIG||r->error==EOVERFLOW)?W_BOUND:W_CTOR;
    }
    *why_out=w;
    if(w==W_CTOR)return r->errtext?r->errtext:"invalid record";
    return bulk_why_text[w];
}
/* Fill the error groups from rows that failed in/after the constructor or the
 * engine, in input order (single-threaded, after the engine has returned). */
static void bulk_collect_groups(BulkRows *b,const Schema *sc,int dry){
    if(b->count)qsort(b->rows,b->count,sizeof(*b->rows),bulk_ordinal_order);
    for(size_t i=0;i<b->count;i++){
        const BulkRow *r=&b->rows[i];int w;
        if(!r->why&&!r->error)continue;
        const char *text=bulk_row_text(r,&w);
        bulk_note(b,sc,1,text,(dry&&r->generated)?NULL:r->key,r->klen);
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
        if(b->count)qsort(b->rows,b->count,sizeof(*b->rows),bulk_ordinal_order);
        OUT(",\"keys\":[");
        /* One entry per input record: the wire key for rows that reached the
         * engine, null for records rejected before it (ordinals kept in
         * b->dropped), so keys[i] always belongs to input record i. */
        size_t ri=0,di=0;
        for(size_t ord=0;ord<b->seen;ord++){
            if(ord)OUT(",");
            if(di<b->ndropped&&b->dropped[di]==ord){OUT("null");di++;continue;}
            if(ri>=b->count){OUT("null");continue;}
            char wire[MAX_KEY_CEILING+1];
            int n=format_wire_key(sc,b->rows[ri].key,b->rows[ri].klen,wire,sizeof(wire));
            ri++;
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

static int typed_bulk_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists,int update,int dry){
    if(!root||!object||!sc||!ts||!data||format<0||format>1||!ts->packed.nfields||
        ts->nfields<1||ts->nfields>MAX_FIELDS||ts->packed.nfields!=(uint32_t)ts->nfields||
        sc->splits<1||sc->splits>MAX_SPLITS||sc->streams<1||sc->slot_size<32||sc->max_key<1||
        sc->max_value<0||ts->total_size>sc->max_value||
        (borrowed&&(borrowed->num_shards!=sc->splits||borrowed->slot_size!=sc->slot_size))){
        errno=EINVAL;OUT("{\"error\":\"invalid packed bulk input\"}\n");return 1;
    }
    char indexes[MAX_FIELDS][256];enum IndexType index_types[MAX_FIELDS];
    int nidx=load_index_fields(root,object,indexes,MAX_FIELDS);
    if(nidx<0){OUT("{\"error\":\"cannot load indexes\"}\n");return 1;}
    load_index_types(root,object,index_types,MAX_FIELDS);
    SlotcaskDb *owned SDB_REG_REF=NULL;
    BulkShared shared={ts,sc,root,object,(const char (*)[256])indexes,index_types,nidx};
    BulkRows b={.update=update};b.memory.limit=g_query_buffer_max_bytes;
    atomic_init(&b.memory.used,0);char *json=NULL;
    QueryDeadline dl={now_ms_coarse(),resolve_timeout_ms(),0};
    int rc;
    if(len==SIZE_MAX||bulk_take(&b.memory,len+1))goto fail;
    if(!format){
        if(memchr(data,0,len)){errno=EINVAL;goto fail;}
        json=bulk_copy_b(&b,data,len);if(!json)goto fail;
        rc=bulk_json(&b,json,sc,&dl);
    }else rc=bulk_delimited(&b,data,len,sc,delimiter,&dl);
    if(rc||bulk_expired(&dl)){if(!rc)errno=ETIMEDOUT;goto fail;}
    if(bulk_check_duplicates(&b)||bulk_normalize(&b,sc,root,object,dry))goto fail;
    if(b.count>SIZE_MAX/sizeof(SlotcaskBulkRec)||b.count>SIZE_MAX/sizeof(BulkCell)){
        errno=EOVERFLOW;goto fail;
    }
    if(!b.count){
        if(update){bulk_update_response(&b,0,b.skipped,0);bulk_free(&b);free(json);return 0;}
        int rrc=dry?bulk_dry_response(&b,0,0,0,b.errors):bulk_insert_response(&b,sc,0,0,0,b.errors);
        bulk_free(&b);free(json);return rrc;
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
            if(!r->generated){
                /* slotcask_exists tells "missing" (0) from a storage read error
                 * (-1); get_ex alone cannot. A read error is a row error, never
                 * "not found, would insert". */
                int ex=slotcask_exists(ddb,r->key,r->klen);
                if(ex<0){
                    r->error=EIO;r->why=W_CTOR;bulk_set_errtext(r,"storage read failed");
                    b.errors++;continue;
                }
                exists=ex==1&&slotcask_get_ex(ddb,r->key,r->klen,&ov,&ovl,&oh)==0;
                if(ex==1&&!exists){
                    r->error=EIO;r->why=W_CTOR;bulk_set_errtext(r,"storage read failed");
                    b.errors++;continue;
                }
            }
            if(exists&&if_not_exists){dskipped++;free(ov);continue;}
            SlotcaskOldRecord orec={.value=ov,.vlen=ovl,.hdr2=oh};
            BulkCell cell={r,delimiter,0,1};
            SlotcaskBulkRec rec={.user_ctx=&cell};
            int vrc=bulk_value(exists?&orec:NULL,&rec);
            free(ov);free(r->owned);r->owned=NULL;
            if(r->charged){bulk_release(r->memory,r->charged);r->charged=0;}
            if(vrc){if(!r->error)r->error=EINVAL;b.errors++;}
            else if(exists)would_update++;else would_insert++;
        }
        bulk_collect_groups(&b,sc,1);
        int drc=bulk_dry_response(&b,would_insert,would_update,dskipped,b.errors);
        bulk_free(&b);free(json);return drc;
    }
    qsort(b.rows,b.count,sizeof(*b.rows),bulk_order);
    size_t groups=1;
    for(size_t i=1;i<b.count;i++)if(b.rows[i].shard!=b.rows[i-1].shard)groups++;
    size_t metadata=b.count*(sizeof(SlotcaskBulkRec)+sizeof(BulkCell));
    if(groups>SIZE_MAX/sizeof(SlotcaskBulkShardInput)||metadata>SIZE_MAX-groups*sizeof(SlotcaskBulkShardInput)||
       bulk_take(&b.memory,metadata+groups*sizeof(SlotcaskBulkShardInput)))goto fail;
    SlotcaskBulkRec *recs=calloc(b.count,sizeof(*recs));
    BulkCell *cells=calloc(b.count,sizeof(*cells));
    SlotcaskBulkShardInput *inputs=calloc(groups,sizeof(*inputs));
    if(!recs||!cells||!inputs){free(recs);free(cells);free(inputs);errno=ENOMEM;goto fail;}
    for(size_t i=0,g=0;i<b.count;i++){
        BulkRow *r=&b.rows[i];r->x=&shared;
        cells[i]=(BulkCell){r,delimiter,update,0};
        recs[i]=(SlotcaskBulkRec){.key=r->key,.klen=r->klen,.hdr2=PKR_FLAGS,.user_ctx=&cells[i],.status=-1,
            .if_not_exists=r->generated};
        if(!i||r->shard!=b.rows[i-1].shard){
            if(i)g++;
            inputs[g]=(SlotcaskBulkShardInput){.kf_shard_id=r->shard,.recs=recs+i,
                .kind=SLOTCASK_BULK_INPUT_UPSERT,.rc=-1,
                .opts.upsert={.if_not_exists=if_not_exists,.require_existing=update,
                    .value_compute=bulk_value,.value_rewrites_payload=1}};
        }
        inputs[g].nrecs++;
    }
    SlotcaskSchemaInfo info={.splits=sc->splits,.slot_size=sc->slot_size,.streams=sc->streams};
    owned=borrowed?NULL:slotcask_registry_get(root,object,&info);
    SlotcaskDb *db=borrowed?borrowed:owned;
    if(!db){free(inputs);free(cells);free(recs);goto fail;}
    size_t bridge_array_bytes=nidx?groups*sizeof(void*):0;
    if(bridge_array_bytes&&bulk_take(&b.memory,bridge_array_bytes)){
        free(inputs);free(cells);free(recs);goto fail;
    }
    void **bridges=nidx?calloc(groups,sizeof(*bridges)):NULL;
    if(nidx&&!bridges){free(inputs);free(cells);free(recs);goto fail;}
    if(nidx)for(size_t g=0;g<groups;g++){
        if(!(bridges[g]=typed_bulk_index_bridge_create(
            root,object,sc,ts,(const char (*)[256])indexes,index_types,nidx,&inputs[g],&b.memory))){
            for(size_t k=0;k<g;k++)typed_bulk_index_bridge_free(bridges[k]);
            free(bridges);bulk_release(&b.memory,bridge_array_bytes);free(inputs);free(cells);free(recs);goto fail;
        }
    }
    rc=slotcask_bulk_request_execute(db,inputs,groups);
    if(nidx)for(size_t g=0;g<groups;g++)typed_bulk_index_bridge_free(bridges[g]);
    free(bridges);if(bridge_array_bytes)bulk_release(&b.memory,bridge_array_bytes);

    size_t inserted=0,skipped=b.skipped,errors=b.errors,updated=0,overwritten=0;int pending=0;
    for(size_t g=0;g<groups;g++){
        if(inputs[g].rc==-2)pending=1;
        for(size_t i=0;i<inputs[g].nrecs;i++){
            SlotcaskBulkRec *r=&inputs[g].recs[i];BulkCell *c=r->user_ctx;
            if(c->row->error){errors++;}
            else if(r->status==-2)skipped++;
            else if(r->status||(!update&&inputs[g].rc)){
                errors++;if(update){c->row->error=EIO;}else c->row->why=W_COMMIT;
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
        if(pending)OUT("{\"error\":\"durability outcome pending; do not retry blindly\"}\n");
        else bulk_update_response(&b,updated,skipped,global_error);
        bulk_free(&b);free(json);return pending||errors?1:0;
    }
    if(pending){bulk_free(&b);free(json);OUT("{\"error\":\"durability outcome pending; do not retry blindly\"}\n");return 1;}
    bulk_collect_groups(&b,sc,0);
    int response=bulk_insert_response(&b,sc,inserted,overwritten,skipped,errors);
    bulk_free(&b);free(json);return response;
fail:{
    int saved=errno?errno:EINVAL;bulk_free(&b);free(json);errno=saved;
    OUT("{\"error\":\"%s\"}\n",saved==ENOMEM?"out of memory":saved==ETIMEDOUT?"query_timeout":
        saved==ENOTSUP?"packed bulk conditions await integration":
        saved==EEXIST?"duplicate key in records":"invalid packed bulk input");
    return 1;
}}

int typed_bulk_insert_command_ex(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists,int dry){
    return typed_bulk_command(root,object,sc,ts,borrowed,data,len,format,delimiter,if_not_exists,0,dry);
}
int typed_bulk_insert_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter,int if_not_exists){
    return typed_bulk_insert_command_ex(root,object,sc,ts,borrowed,data,len,format,delimiter,if_not_exists,0);
}
int typed_bulk_update_command(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *data,size_t len,int format,char delimiter){
    return typed_bulk_command(root,object,sc,ts,borrowed,data,len,format,delimiter,0,1,0);
}
/* File and inline JSON meet here before any legacy parser/default/index access.
 * A short read is a request failure; the full buffer lives through execute. */
static int bulk_read_source(const char *path,char **out,size_t *length){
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
    if(bulk_read_source(input,&data,&len)){
        OUT("{\"error\":\"cannot read packed insert source within query memory limit\"}\n");return 1;}
    int rc=typed_bulk_insert_command_ex(root,object,sc,ts,NULL,data,len,format,delimiter,if_not_exists,dry);
    int saved=errno;free(data);errno=saved;return rc;
}

int typed_bulk_update_source(const char *root,const char *object,
    const Schema *sc,const TypedSchema *ts,SlotcaskDb *borrowed,
    const char *input,int is_file){
    if(!input){errno=EINVAL;OUT("{\"error\":\"invalid packed update source\"}\n");return 1;}
    if(!is_file)return typed_bulk_update_command(root,object,sc,ts,borrowed,input,strlen(input),0,0);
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
    int rc=typed_bulk_update_command(root,object,sc,ts,borrowed,data,len,0,0);
    saved=errno;free(data);errno=saved;return rc;
failed:
    if(!saved)saved=errno?errno:EIO;
    if(fd>=0)close(fd);
    free(data);errno=saved;
    OUT("{\"error\":\"%s\"}\n",saved==ENOMEM?"out of memory":"cannot read packed update source");return 1;
}
int typed_bulk_insert_source(const char *root,const char *object,const Schema *sc,
    const TypedSchema *ts,const char *input,int format,char delimiter,int if_not_exists){
    return typed_bulk_insert_source_ex(root,object,sc,ts,input,format,delimiter,if_not_exists,0);
}
