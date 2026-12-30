#include "typed_read_command.h"
#include "query_internal.h"
#include "packed_csv_command.h"
#include "shard_test_ctl.h"
#include <errno.h>
#include <stdatomic.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>
#ifdef TEST_BUILD
#define READ_BUF_ALLOC_NOTE() atomic_fetch_add(&g_shard_test_read_buf_allocs,1)
#else
#define READ_BUF_ALLOC_NOTE() ((void)0)
#endif
typedef struct {size_t at;char *data;size_t len;} ReadSplice;
/* Key rejected by the request-key decoder (bad escape, NUL, control byte).
 * Darwin has no EKEYREJECTED; the value only needs to be distinct from the
 * other codes read_error maps. */
#ifndef EKEYREJECTED
#define EKEYREJECTED 129
#endif
typedef struct {
    const FieldSchema *fs;const Schema *schema;const TypedReadOptions *options;
    char *buf;size_t len,cap;int borrowed;ReadSplice *splices;size_t nsplices;
    size_t charged; /* bytes of `retained` that pay for `buf` */
    size_t basis;   /* removed ReadPart design's charge for the output so far */
    size_t retained,count;int error,rows,dict,csv,found;
    int64_t skip;uint64_t began;const void *key;size_t keylen;
    const char *wire;size_t wirelen;
    char *selection;
    const char *names[MAX_FIELDS];int indices[MAX_FIELDS];size_t nfields;
    SlotcaskCursorPos after,last;int has_after;
    char msg[128];
} ReadCommand;
static void read_note_uncharged(const ReadCommand *c,size_t bufcharge){
#ifdef TEST_BUILD
    size_t held=c->borrowed?0:c->cap;
    size_t un=held>bufcharge?held-bufcharge:0;
    size_t cur=atomic_load(&g_shard_test_read_uncharged_max);
    while(un>cur&&!atomic_compare_exchange_weak(&g_shard_test_read_uncharged_max,&cur,un)){}
#else
    (void)c;(void)bufcharge;
#endif
}
static int read_error(FILE *out,int code,const char *msg){
    if(!out){errno=code;return -1;}
    if(msg&&msg[0]){
        char esc[128*6+1];
        int en=json_escape_into(esc,sizeof(esc)-1,msg,strlen(msg));
        if(en>=0){
            static const char prefix[]={'{','"','e','r','r','o','r','"',':','"'};
            static const char suffix[]={'"','}','\n'};
            if(fwrite(prefix,1,sizeof(prefix),out)!=sizeof(prefix)||
               fwrite(esc,1,(size_t)en,out)!=(size_t)en||
               fwrite(suffix,1,sizeof(suffix),out)!=sizeof(suffix)||fflush(out)||ferror(out)){errno=EIO;return -1;}
            errno=code;return -1;
        }
    }
    const char *message=code==ENOMEM||code==ENOBUFS?
        "{\"error\":\"query memory buffer exceeded or allocation failed\"}\n":
        code==ETIMEDOUT?"{\"error\":\"query timed out\"}\n":
        code==ENOENT?"{\"error\":\"Not found\"}\n":
        code==EKEYREJECTED?"{\"error\":\"invalid key\"}\n":
        code==EIO||code==EILSEQ?"{\"error\":\"corrupt record or storage read failed\"}\n":
        "{\"error\":\"invalid read request\"}\n";
    size_t n=strlen(message);
    if(fwrite(message,1,n,out)!=n||fflush(out)||ferror(out)){errno=EIO;return -1;}
    errno=code;return -1;
}
static void read_free(ReadCommand *c){
    if(!c->borrowed)free(c->buf);
    for(size_t i=0;i<c->nsplices;i++)free(c->splices[i].data);
    free(c->splices);free(c->selection);c->selection=NULL;
    c->buf=NULL;c->len=c->cap=0;c->borrowed=0;c->splices=NULL;c->nsplices=0;c->retained=0;
    c->charged=c->basis=0;
}
static size_t read_available(ReadCommand *c){
    size_t max=c->options->budget;
    return max>c->retained?max-c->retained:(c->error=ENOBUFS,0);
}
/* removed design on 64-bit: sizeof(ReadPart)=24 + NUL per fragment (on 32-bit
 * builds this overstates base's per-fragment charge by 12 bytes) */
#define READ_FRAGMENT_CHARGE 25
static size_t read_basis_add(size_t b,size_t n){if(b>SIZE_MAX-READ_FRAGMENT_CHARGE||n>SIZE_MAX-READ_FRAGMENT_CHARGE-b)return SIZE_MAX;return b+n+READ_FRAGMENT_CHARGE;}
static size_t read_room(const ReadCommand *c){
    return c->options->budget>c->retained?c->options->budget-c->retained:0;
}
/* Charging invariant: `retained` (also charged by slotcask_walk_live_after_checked
 * through &c.retained, and the seed of get-multi's ReadMemory) includes `charged`,
 * the cost of `buf`: a heap buffer is charged its full capacity (charged == cap),
 * the borrowed stack buffer only the bytes reserved in it. Spare capacity is
 * capped so that charged <= basis, the removed per-fragment design's charge for
 * the same output: memory held is always charged, and no later admission check
 * sees less room than it did before this buffer existed. */
static int read_reserve(ReadCommand *c,size_t n){
    if(n>SIZE_MAX-c->len){c->error=EOVERFLOW;return -1;}
    size_t need=c->len+n,room=read_room(c);
    if(c->borrowed&&need<=c->cap){
        if(need>c->charged){
            size_t add=need-c->charged;
            if(add>room){c->error=ENOBUFS;return -1;}
            c->retained+=add;c->charged=need;
        }
        return 0;
    }
    if(need<=c->cap)return 0;                 /* heap capacity is already charged */
    size_t min_extra=need-c->charged;         /* need > cap >= charged */
    if(min_extra>room){c->error=ENOBUFS;return -1;}
    size_t newcap=c->cap?(c->cap>SIZE_MAX/2?SIZE_MAX:c->cap*2):256;
    size_t basis=read_basis_add(c->basis,n);  /* basis once this fragment lands */
    if(newcap>basis)newcap=basis;
    if(newcap>c->charged+room)newcap=c->charged+room;   /* charged+room <= budget */
    if(newcap<need)newcap=need;
    char *p;
    if(c->borrowed){
        p=malloc(newcap);
        if(p){memcpy(p,c->buf,c->len);c->borrowed=0;}
    }else p=realloc(c->buf,newcap);
    if(!p){c->error=ENOMEM;return -1;}
    READ_BUF_ALLOC_NOTE();
    c->retained+=newcap-c->charged;c->charged=newcap;
    c->buf=p;c->cap=newcap;
    read_note_uncharged(c,c->charged);
    return 0;
}
static int read_append(ReadCommand *c,const void *p,size_t n){
    if(!n)return 0;
    if(read_reserve(c,n))return -1;
    memcpy(c->buf+c->len,p,n);c->len+=n;c->basis=read_basis_add(c->basis,n);return 0;
}
static int read_owned_size(ReadCommand *c,char *data,size_t n,size_t allocation){
    if(!data){c->error=errno?errno:EIO;return -1;}
    if(n==SIZE_MAX||n+1>allocation){free(data);c->error=ENOBUFS;return -1;}
    if(!c->buf&&!c->cap&&!c->len&&!c->borrowed&&!c->nsplices){
        if(allocation>read_room(c)){free(data);c->error=ENOBUFS;return -1;}
        c->buf=data;c->len=n;c->cap=allocation;c->charged=allocation;c->retained+=allocation;
        c->basis=read_basis_add(c->basis,n);read_note_uncharged(c,c->charged);return 0;
    }
    /* The rendered string is held while it is copied: charge it for that window,
     * but never more than base still had left, so the window cannot refuse what
     * base answered. */
    if(allocation>read_room(c)){free(data);c->error=ENOBUFS;return -1;}   /* base's own check */
    size_t need=c->len+n,w=0;
    if(need>c->cap){                       /* growth needed: charge the window, capped */
        size_t lim=c->basis>SIZE_MAX-READ_FRAGMENT_CHARGE-allocation?SIZE_MAX:
                   c->basis+READ_FRAGMENT_CHARGE-1+allocation;   /* base's charge after this fragment */
        w=allocation;
        if(lim>=need&&lim-need<w)w=lim-need;
    }
    c->retained+=w;int rc=read_append(c,data,n);c->retained-=w;free(data);return rc;
}
static int read_owned(ReadCommand *c,char *data,size_t n){
    if(n==SIZE_MAX){free(data);c->error=EOVERFLOW;return -1;}
    return read_owned_size(c,data,n,n+1);
}
static int read_literal(ReadCommand *c,const char *text){
    return read_append(c,text,strlen(text));
}
static int read_quote(ReadCommand *c,const char *s,size_t n){
    size_t need=2;
    for(size_t i=0;i<n;i++){
        unsigned char v=(unsigned char)s[i];size_t k=v=='"'||v=='\\'||v=='\b'||v=='\f'||v=='\n'||v=='\r'||v=='\t'?2:v<32?6:1;
        if(need>SIZE_MAX-k){c->error=EOVERFLOW;return -1;}need+=k;
    }
    if(need==SIZE_MAX){c->error=ENOBUFS;return -1;}
    if(read_reserve(c,need))return -1;
    c->buf[c->len]='"';
    int written=json_escape_into(c->buf+c->len+1,need-2,s,n);
    if(written<0||(size_t)written!=need-2){c->error=EILSEQ;return -1;}
    c->buf[c->len+need-1]='"';c->len+=need;c->basis=read_basis_add(c->basis,need);return 0;
}
static int read_deadline(ReadCommand *c){
    if(c->options->timeout_ms&&now_ms_coarse()-c->began>=c->options->timeout_ms){c->error=ETIMEDOUT;return -1;}return 0;
}
static int read_finish(ReadCommand *c,FILE *out){
    if(c->error){int code=c->error;char msg[128];memcpy(msg,c->msg,sizeof(msg));read_free(c);return read_error(out,code,msg);}
    size_t pos=0;int ok=1;
    for(size_t i=0;ok&&i<c->nsplices;i++){
        const ReadSplice *sp=&c->splices[i];
        if(sp->at>pos&&(fwrite(c->buf+pos,1,sp->at-pos,out)!=sp->at-pos||ferror(out)))ok=0;
        if(ok&&sp->len&&(fwrite(sp->data,1,sp->len,out)!=sp->len||ferror(out)))ok=0;
        pos=sp->at;
    }
    if(ok&&c->len>pos&&(fwrite(c->buf+pos,1,c->len-pos,out)!=c->len-pos||ferror(out)))ok=0;
    if(!ok){read_free(c);errno=EIO;return -1;}
    read_free(c);if(fflush(out)||ferror(out)){errno=EIO;return -1;}return 0;
}
static int read_live_field_index(const TypedSchema *ts,const char *name,size_t len){
    for(int i=0;i<ts->nfields;i++){
        const TypedField *f=&ts->fields[i];
        if(!f->removed&&(size_t)f->name_len==len&&!memcmp(f->name,name,len))return i;
    }
    return -1;
}
static int read_projection_known(const TypedSchema *ts,const char *name){
    if(!strchr(name,'+')){
        size_t len=strlen(name);
        return read_live_field_index(ts,name,len)>=0;
    }
    const char *p=name;
    while(*p){
        if(*p=='+')return 0;
        const char *end=strchr(p,'+');
        if(!end)end=p+strlen(p);
        if(read_live_field_index(ts,p,(size_t)(end-p))<0)return 0;
        p=end;
        if(*p=='+'){p++;if(!*p||*p=='+')return 0;}
    }
    return 1;
}
static void read_selection_error(ReadCommand *c,const char *msg){
    c->error=EINVAL;
    snprintf(c->msg,sizeof(c->msg),"%s",msg);
}
static int read_selection(ReadCommand *c){
    const char *fields=c->options->fields;
    if(!fields||!*fields){
        for(int i=0;i<c->fs->ts->nfields;i++)if(!c->fs->ts->fields[i].removed)
            {c->names[c->nfields]=c->fs->ts->fields[i].name;c->indices[c->nfields++]=i;}
        return 0;
    }
    size_t n=strnlen(fields,MAX_LINE);
    if(n==MAX_LINE){c->error=E2BIG;return -1;}
    if(n+1>read_available(c)){c->error=ENOBUFS;return -1;}
    c->selection=malloc(n+1);if(!c->selection){c->error=ENOMEM;return -1;}
    memcpy(c->selection,fields,n+1);c->retained+=n+1;
    size_t at=0;
    while(at<=n){
        size_t end=at;
        while(end<n&&c->selection[end]!=',')end++;
        if(end==at){
            read_selection_error(c,"fields must be a string or array of field names");
            return -1;
        }
        c->selection[end]='\0';
        char *name=c->selection+at;
        for(size_t i=0;i<c->nfields;i++){
            if(!strcmp(c->names[i],name)){
                read_selection_error(c,"fields must be a string or array of field names");
                return -1;
            }
        }
        const TypedSchema *ts=c->fs->ts;
        if(!read_projection_known(ts,name)){
            char buf[128];
            if(strchr(name,'+')){
                const char *p=name,*bad=NULL;size_t badlen=0;
                while(*p&&!bad){
                    const char *e=strchr(p,'+');if(!e)e=p+strlen(p);
                    if(read_live_field_index(ts,p,(size_t)(e-p))<0){
                        bad=p;badlen=(size_t)(e-p);
                    }
                    p=e;while(*p=='+')p++;
                }
                if(bad)snprintf(buf,sizeof(buf),"unknown field '%.*s' in projection",(int)badlen,bad);
                else snprintf(buf,sizeof(buf),"unknown field '%s' in projection",name);
            }else{
                snprintf(buf,sizeof(buf),"unknown field '%s' in projection",name);
            }
            read_selection_error(c,buf);
            return -1;
        }
        if(c->nfields==MAX_FIELDS){c->error=E2BIG;return -1;}
        c->names[c->nfields]=name;c->indices[c->nfields++]=-1;
        if(end==n)break;
        at=end+1;
    }
    return 0;
}
static int read_csv_key(ReadCommand *c,const char *wire,size_t n);
static int read_csv_header(ReadCommand *c){
    if(read_literal(c,"key"))return -1;
    if(c->options->kind==TYPED_READ_EXISTS_MULTI){char tail[16];snprintf(tail,sizeof(tail),"%cexists\n",c->options->delimiter);return read_literal(c,tail);}
    if(c->options->kind==TYPED_READ_KEYS||c->options->kind==TYPED_READ_NOT_EXISTS)return read_literal(c,"\n");
    char separator[2]={c->options->delimiter,0};
    for(size_t i=0;i<c->nfields;i++){
        if(read_literal(c,separator))return -1;
        size_t n=0,available=read_available(c);
        char *cell=available?typed_csv_cell_text(c->names[i],strlen(c->names[i]),c->options->delimiter,available,&n):NULL;
        if(read_owned(c,cell,n))return -1;
    }
    return read_literal(c,"\n");
}
static int read_value(ReadCommand *c,const void *v,size_t n,uint8_t flags,const char *name,int index){
    size_t available=read_available(c);if(!available)return -1;
    size_t allowance=typed_packed_render_allowance(c->fs->ts,v,n,flags,c->options->fields,available);
    if(!allowance){c->error=errno?errno:ENOBUFS;return -1;}
    char *text=name?(index>=0?
        typed_packed_projected_cell(c->fs->ts,v,n,flags,(size_t)index,allowance):
        typed_packed_named_json(c->fs->ts,v,n,flags,name,allowance)):
        c->options->fields&&*c->options->fields?
        typed_packed_project_json(c->fs->ts,v,n,flags,c->options->fields,allowance):
        typed_packed_decode(c->fs->ts,v,n,flags,allowance);
    return read_owned(c,text,text?strlen(text):0);
}
static int read_csv_key(ReadCommand *c,const char *wire,size_t n){
    size_t available=read_available(c),used=0;
    char *cell=available?typed_csv_cell_text(wire,n,c->options->delimiter,available,&used):NULL;
    return read_owned(c,cell,used);
}
static int read_row(ReadCommand *c,const void *v,size_t n,uint8_t flags,const char *wire,size_t wirelen){
    if(c->csv&&c->options->kind!=TYPED_READ_KEYS){
        size_t available=typed_packed_render_allowance(c->fs->ts,v,n,flags,c->options->fields,read_available(c)),used=0;
        char *text=available?typed_packed_csv_row(c->fs->ts,v,n,flags,wire,wirelen,c->options->fields,c->options->delimiter,available,&used):NULL;
        return read_owned(c,text,used);
    }
    if(c->count&&!c->csv&&read_literal(c,","))return -1;
    if(c->options->kind==TYPED_READ_KEYS){
        if(c->csv)return read_csv_key(c,wire,wirelen)||read_literal(c,"\n");
        return read_quote(c,wire,wirelen);
    }
    if(c->rows){
        size_t allowance=typed_packed_render_allowance(c->fs->ts,v,n,flags,c->options->fields,read_available(c));
        if(!allowance){c->error=errno?errno:ENOBUFS;return -1;}
        char *row=typed_packed_row_json(c->fs->ts,v,n,flags,wire,wirelen,c->options->fields,allowance);
        return read_owned(c,row,row?strlen(row):0);
    }
    if(!c->dict&&read_literal(c,"{\"key\":"))return -1;
    if(read_quote(c,wire,wirelen)||read_literal(c,c->dict?":":",\"value\":"))return -1;
    if(read_value(c,v,n,flags,NULL,-1))return -1;
    return c->dict?0:read_literal(c,"}");
}
static int read_walk(const uint8_t hash[16],const void *key,size_t klen,
    const void *value,size_t vlen,uint8_t flags,void *ctx){
    (void)hash;ReadCommand *c=ctx;if(read_deadline(c))return 1;
    char wire[MAX_KEY_CEILING+1];
    if(!klen||klen>MAX_KEY_CEILING){c->error=EILSEQ;return 1;}
    int n=format_wire_key(c->schema,key,klen,wire,sizeof(wire));
    if(n<0){c->error=EILSEQ;return 1;}
    int rc=read_row(c,value,vlen,flags,wire,(size_t)n);
    if(rc)return 1;
    c->count++;return c->count>=(size_t)c->options->limit;
}
static int read_lookup(const uint8_t hash[16],const void *key,size_t klen,
    const void *value,size_t vlen,uint8_t flags,void *ctx){
    (void)hash;ReadCommand *c=ctx;
    if(klen!=c->keylen||memcmp(key,c->key,klen))return 0;
    c->found=1;
    if(c->options->kind==TYPED_READ_GET_MULTI){
        if(c->csv)read_row(c,value,vlen,flags,c->wire,c->wirelen);
        else read_value(c,value,vlen,flags,NULL,-1);
    }
    return 1;
}
#define FETCH_CURSOR_STALE_MSG "cursor is stale: object was resharded; restart the walk"
static int fetch_cursor_dec(const char **pp,int *out){
    const char *p=*pp;
    if(*p<'0'||*p>'9')return -1;
    if(*p=='0'&&p[1]>='0'&&p[1]<='9')return -1;
    uint64_t v=0;
    while(*p>='0'&&*p<='9'){
        v=v*10+(uint64_t)(*p-'0');
        if(v>(uint64_t)INT_MAX)return -1;
        p++;
    }
    *out=(int)v;*pp=p;return 0;
}
static int fetch_hex_lower(char ch){
    if(ch>='0'&&ch<='9')return ch-'0';
    if(ch>='a'&&ch<='f')return 10+(ch-'a');
    return -1;
}
/* Returns 0 ok, -1 invalid. *stale is set for a well-formed token whose
   splits field differs from the live object (reshard invalidated it). */
static int fetch_cursor_parse(const char *s,int splits,SlotcaskCursorPos *out,int *stale){
    *stale=0;
    if(!s||strncmp(s,"k1:",3))return -1;
    const char *p=s+3;
    int tok_splits=0,shard=0;
    if(fetch_cursor_dec(&p,&tok_splits)||*p++!=':'||tok_splits<1)return -1;
    if(fetch_cursor_dec(&p,&shard)||*p++!=':'||shard<0||shard>=tok_splits)return -1;
    for(int i=0;i<16;i++){
        int hi=fetch_hex_lower(p[0]),lo=fetch_hex_lower(p[1]);
        if(hi<0||lo<0)return -1;
        out->hash[i]=(uint8_t)((hi<<4)|lo);
        p+=2;
    }
    if(*p)return -1;
    if(tok_splits!=splits){*stale=1;return -1;}
    out->shard=shard;
    return 0;
}
static int fetch_cursor_encode(char *out,size_t cap,int splits,const SlotcaskCursorPos *pos){
    int n=snprintf(out,cap,"k1:%d:%d:",splits,pos->shard);
    if(n<0||(size_t)n>=cap)return -1;
    for(int i=0;i<16;i++){
        int m=snprintf(out+n,cap-(size_t)n,"%02x",pos->hash[i]);
        if(m<0||(size_t)m>=cap-(size_t)n)return -1;
        n+=m;
    }
    return 0;
}
static int read_open(ReadCommand *c,const FieldSchema *fs,const Schema *sc,const TypedReadOptions *o,FILE *out){
    memset(c,0,sizeof(*c));c->fs=fs;c->schema=sc;c->options=o;
    if(!fs||!sc||!o||!out||((o->kind==TYPED_READ_FETCH||o->kind==TYPED_READ_GET_MULTI)&&(!fs->ts||!fs->ts->typed))){c->error=EINVAL;return -1;}
    if(o->kind<TYPED_READ_FETCH||o->kind>TYPED_READ_NOT_EXISTS||
       ((o->kind==TYPED_READ_FETCH||o->kind==TYPED_READ_GET_MULTI)&&
        (fs->ts->nfields<1||fs->ts->nfields>MAX_FIELDS))){c->error=EINVAL;return -1;}
    c->began=now_ms_coarse();c->dict=o->format&&!strcmp(o->format,"dict");
    c->rows=o->format&&!strcmp(o->format,"rows");
    c->csv=o->format&&!strcmp(o->format,"csv");
    unsigned char separator=(unsigned char)o->delimiter;
    if(c->csv&&separator!='\t'&&(separator<32||separator>126||separator=='"'||separator=='\\')){
        c->error=EINVAL;return -1;
    }
    if(o->kind==TYPED_READ_GET_MULTI&&o->fields){
        read_selection_error(c,"fields is not supported with keys");
        return -1;
    }
    if((o->kind==TYPED_READ_FETCH||o->kind==TYPED_READ_GET_MULTI)&&read_selection(c))return -1;
    if(o->kind==TYPED_READ_FETCH){
        if(o->limit<=0){c->error=EINVAL;return -1;}
        if(c->csv&&o->want_total){c->error=ENOTSUP;return -1;}
    }
    if(c->csv)return read_csv_header(c);
    if(o->kind==TYPED_READ_FETCH){
        if(c->rows){
            if(read_literal(c,"{\"columns\":[\"key\""))return -1;
            for(size_t i=0;i<c->nfields;i++)if(read_literal(c,",")||read_quote(c,c->names[i],strlen(c->names[i])))return -1;
            return read_literal(c,"],\"rows\":[");
        }
        return read_literal(c,c->dict?"{\"results\":{":"{\"results\":[");
    }
    if(c->csv){
        if(o->kind!=TYPED_READ_EXISTS_MULTI)return read_literal(c,"key\n");
        char header[16];snprintf(header,sizeof(header),"key%cexists\n",o->delimiter);
        return read_literal(c,header);
    }
    return read_literal(c,o->kind==TYPED_READ_KEYS||o->kind==TYPED_READ_NOT_EXISTS?"[":"{");
}
/* Retain the existing one-worker-per-touched-shard dispatch and batched
 * lookup/resolve-fetch paths. Only ownership, bounds and error status change. */
typedef struct {size_t limit;_Atomic size_t used;} ReadMemory;
#ifdef TEST_BUILD
_Atomic size_t g_shard_test_get_multi_match_steps;
_Atomic size_t g_shard_test_read_core_charge;
_Atomic size_t g_shard_test_read_buf_allocs;
_Atomic size_t g_shard_test_read_uncharged_max;
#endif
static int batch_take(ReadMemory *m,size_t n){
    size_t used=atomic_load(&m->used);
    do{if(used>m->limit||n>m->limit-used){errno=ENOBUFS;return -1;}}
    while(!atomic_compare_exchange_weak(&m->used,&used,used+n));
    return 0;
}
static void batch_release(ReadMemory *m,size_t n){atomic_fetch_sub(&m->used,n);}
typedef struct {
    char *wire;size_t wirelen,wirecharge,klen;uint8_t binary[16],hash[16];
    int shard,found;char *text;size_t textlen,charge;
} ReadEntry;
typedef struct {
    SlotcaskDb *db;ReadCommand *parent;ReadMemory *memory;
    ReadEntry **entries;size_t count;int error;int schema_checked;
} ReadShard;
static const void *batch_key(const ReadEntry *e,const Schema *sc){return sc->auto_key==AK_NONE?(const void*)e->wire:(const void*)e->binary;}
static void batch_parts_free(ReadEntry *e){
    free(e->text);e->text=NULL;e->textlen=e->charge=0;
}
static uint32_t batch_u32(const uint8_t *p){return (uint32_t)p[0]<<24|(uint32_t)p[1]<<16|(uint32_t)p[2]<<8|p[3];}
static int batch_schema_ok(const TypedSchema *ts){return pkr_schema_validate(&ts->packed)==DEC_OK&&ts->packed.nfields==(uint32_t)ts->nfields;}
/* No allocation: reserve output plus actual numeric/display workspace before
 * any validator/renderer allocates. This scan is never a validity substitute. */
static int batch_render_cost(const ReadCommand *c,const uint8_t *value,size_t len,size_t *cost){
    const TypedSchema *ts=c->fs->ts;size_t text=64,workspace=0;
    {
        if(!value||len<(size_t)ts->packed.prefix+ts->packed.directory)return -1;
        for(int i=0;i<ts->nfields;i++){
            const TypedField *f=&ts->fields[i];const PkrField *pf=&ts->packed.fields[i];
            size_t part=512;
            if(pf->kind!=PKR_FIXED){
                const uint8_t *d=value+ts->packed.prefix+pf->offset;
                size_t off=batch_u32(d),n=batch_u32(d+4);
                if(n>pf->payload_max||off>len-ts->packed.prefix||n>len-ts->packed.prefix-off)return -1;
                if(pf->kind==PKR_VARCHAR){if(n>(SIZE_MAX-4)/6)return -1;part=6*n+4;}
                else if(n){
                    if(n<16)return -1;
                    const uint8_t *p=value+ts->packed.prefix+off;
                    int64_t nd=batch_u32(p+4),m=(int32_t)batch_u32(p+8),scale=batch_u32(p+12);
                    if(nd>DEC_MAX_COEFF_DIGITS||scale>DEC_MAX_DSCALE||nd+m>DEC_MAX_INT_DIGITS)return -1;
                    int64_t integer=nd+m;if(integer<1)integer=1;
                    part=(size_t)integer+(size_t)scale+4;
                    if(n>(SIZE_MAX-128)/8)return -1;
                    size_t needed=8*n+128;if(needed>workspace)workspace=needed;
                }else part=4;
            }else if(f->type==FT_ENUM){
                size_t longest=0;
                for(int j=0;f->enum_values&&j<f->n_enum_values;j++)if(f->enum_values[j]){
                    size_t n=strlen(f->enum_values[j]);if(n>longest)longest=n;
                }
                if(longest>(SIZE_MAX-4)/6)return -1;
                part=6*longest+4;
            }
            size_t name=strnlen(f->name,sizeof(f->name));
            if(part>SIZE_MAX-text||6*name+16>SIZE_MAX-text-part)return -1;
            text+=part+6*name+16;
        }
    }
    size_t extra=4096+(size_t)ts->nfields*96+c->wirelen*6;
    if(c->options->fields){size_t n=strlen(c->options->fields);if(n>SIZE_MAX-extra-1)return -1;extra+=n+1;}
    if(text>(SIZE_MAX-workspace)/2||extra>SIZE_MAX-workspace-2*text)return -1;
    *cost=2*text+workspace+extra;return 0;
}
static int batch_fetch_indexed(size_t idx,const uint8_t hash[16],const void *key,size_t klen,
    const void *value,size_t len,uint8_t flags,void *ptr){
    ReadShard *w=ptr;
#ifdef TEST_BUILD
    atomic_fetch_add(&g_shard_test_get_multi_match_steps,1);
#endif
    if(idx>=w->count){w->error=EINVAL;return 1;}
    ReadEntry *e=w->entries[idx];
    if(e->found||e->klen!=klen||memcmp(batch_key(e,w->parent->schema),key,klen))return 0;
    if(!w->schema_checked){
        if(!batch_schema_ok(w->parent->fs->ts)){w->error=EILSEQ;return 1;}
        w->schema_checked=1;
    }
    TypedReadOptions options=*w->parent->options;
    ReadCommand row={.fs=w->parent->fs,.schema=w->parent->schema,.options=&options,
        .began=w->parent->began,.key=key,.keylen=klen,.wire=e->wire,.wirelen=e->wirelen,.csv=w->parent->csv};
    size_t reserve=0;
    if(batch_render_cost(&row,value,len,&reserve)){w->error=EILSEQ;return 1;}
    if(batch_take(w->memory,reserve)){w->error=errno;return 1;}
    options.budget=reserve;
    if(!read_deadline(&row))read_lookup(hash,key,klen,value,len,flags,&row);
    if(row.error){w->error=row.error;read_free(&row);batch_release(w->memory,reserve);return 1;}
    e->found=row.found;e->text=row.buf;e->textlen=row.len;e->charge=row.retained;row.buf=NULL;
    batch_release(w->memory,reserve-row.retained);
    return 0;
}
static void *batch_shard_worker(void *ptr){
    ReadShard *w=ptr;if(!w->count)return NULL;
    if(w->parent->options->kind==TYPED_READ_GET_MULTI){
        uint8_t (*hashes)[16]=malloc(w->count*sizeof(*hashes));
        if(!hashes){w->error=ENOMEM;return NULL;}
        for(size_t i=0;i<w->count;i++)memcpy(hashes[i],w->entries[i]->hash,16);
        if(slotcask_kf_shard_fetch_checked(w->db,w->entries[0]->shard,(const uint8_t (*)[16])hashes,w->count,batch_fetch_indexed,w)<0&&!w->error)w->error=errno?errno:EIO;
        free(hashes);
    }else{
        SlotcaskBulkRec *records=calloc(w->count,sizeof(*records));
        if(!records){w->error=ENOMEM;return NULL;}
        for(size_t i=0;i<w->count;i++){records[i].key=batch_key(w->entries[i],w->parent->schema);records[i].klen=w->entries[i]->klen;}
        if(slotcask_bulk_lookup_in_kfshard_checked(w->db,w->entries[0]->shard,records,w->count)<0)w->error=errno?errno:EIO;
        else for(size_t i=0;i<w->count;i++){
            if(records[i].status==-1){w->error=EIO;break;}
            w->entries[i]->found=records[i].status==0;
        }
        free(records);
    }
    return NULL;
}
static void read_key_error(ReadCommand *c,size_t index,const char *reason){
    c->error=EINVAL;
    snprintf(c->msg,sizeof(c->msg),"invalid key at index %zu: %s",index,reason);
}
static int read_keys_json(ReadCommand *c,SlotcaskDb *db){
    const Schema *sc=c->schema;const char *json=c->options->keys;
    if(!json||typed_json_validate(json)||sc->max_key<1||sc->max_key>MAX_KEY_CEILING||sc->splits<1||sc->splits!=db->num_shards||sc->splits>MAX_SPLITS){
        c->error=EINVAL;
        snprintf(c->msg,sizeof(c->msg),"keys must be an array of strings");
        return -1;
    }
    if(c->options->fields){
        c->error=EINVAL;
        snprintf(c->msg,sizeof(c->msg),"fields is not supported with keys");
        return -1;
    }
    ReadMemory memory={.limit=c->options->budget};atomic_init(&memory.used,c->retained);
    ReadEntry *entries=NULL;size_t count=0,capacity=0;ReadEntry **ordered=NULL;
    size_t *counts=NULL,*starts=NULL,*fill=NULL;ReadShard *workers=NULL;size_t nworkers=0;
    const char *p=json_skip(json);if(*p++!='['){
        c->error=EINVAL;
        snprintf(c->msg,sizeof(c->msg),"keys must be an array of strings");
        return -1;
    }
    p=json_skip(p);
    while(*p!=']'&&!c->error){
        if(read_deadline(c))break;
        size_t index=count;
        if(*p!='"'){read_key_error(c,index,"key must be a string");break;}
        const char *start=++p,*end=json_raw_string_end(start);size_t raw=(size_t)(end-start);
        size_t raw_limit=6u*(size_t)MAX_KEY_CEILING;
        if(*end!='"'||raw>raw_limit){read_key_error(c,index,"invalid key");break;}
        if(count==capacity){
            size_t next=capacity?capacity*2:16;
            if(next<capacity||next>SIZE_MAX/sizeof(*entries)||batch_take(&memory,next*sizeof(*entries))){c->error=ENOBUFS;break;}
            ReadEntry *grown=calloc(next,sizeof(*entries));if(!grown){c->error=ENOMEM;break;}
            if(count)memcpy(grown,entries,count*sizeof(*entries));
            free(entries);batch_release(&memory,capacity*sizeof(*entries));entries=grown;capacity=next;
        }
        ReadEntry *e=&entries[count];
        if(batch_take(&memory,raw+1)){c->error=errno;break;}
        {int krc=json_unescape_key(start,raw,&e->wire,&e->wirelen,1);if(krc){
            c->error=krc==-2?ENOMEM:EINVAL;
            if(krc!=-2)snprintf(c->msg,sizeof(c->msg),"invalid key at index %zu: invalid key",index);
            break;}}
        e->wirecharge=raw+1;count++;
        if(!e->wirelen){read_key_error(c,index,"key must not be empty");break;}
        if(e->wirelen>MAX_KEY_CEILING){read_key_error(c,index,"key too long");break;}
        e->klen=e->wirelen;
        if(sc->auto_key==AK_UUID){
            if(strlen(e->wire)!=e->wirelen||parse_uuid_string(e->wire,e->binary)){
                read_key_error(c,index,"Invalid key for auto_key=uuid: must be 36-char dashed UUID");break;
            }
            e->klen=16;
        }else if(sc->auto_key==AK_SEQ){
            int64_t n;
            if(strlen(e->wire)!=e->wirelen||parse_seq_key(e->wire,&n)){
                read_key_error(c,index,"Invalid key for auto_key=seq(...): must be strict decimal int64");break;
            }
            for(int j=7;j>=0;j--){e->binary[j]=(uint8_t)(uint64_t)n;n=(int64_t)((uint64_t)n>>8);}
            e->klen=8;
        }else if(sc->auto_key!=AK_NONE){read_key_error(c,index,"invalid key");break;}
        if(sc->auto_key!=AK_NONE&&e->klen>(size_t)sc->max_key){
            read_key_error(c,index,"key exceeds max_key");break;
        }
        compute_hash_raw(batch_key(e,sc),e->klen,e->hash);e->shard=compute_record_shard(e->hash,sc->splits);
        p=json_skip(end+1);if(*p==',')p=json_skip(p+1);else if(*p!=']'){
            c->error=EINVAL;
            snprintf(c->msg,sizeof(c->msg),"keys must be an array of strings");
        }
    }
    if(c->error||!count)goto done;
    size_t arrays=(size_t)sc->splits*3*sizeof(size_t)+count*sizeof(*ordered);
    if(batch_take(&memory,arrays)){c->error=errno;goto done;}
    counts=calloc((size_t)sc->splits,sizeof(*counts));starts=calloc((size_t)sc->splits,sizeof(*starts));fill=calloc((size_t)sc->splits,sizeof(*fill));ordered=malloc(count*sizeof(*ordered));
    if(!counts||!starts||!fill||!ordered){c->error=ENOMEM;goto done;}
    for(size_t i=0;i<count;i++)counts[entries[i].shard]++;
    size_t total=0;
    for(int i=0;i<sc->splits;i++){starts[i]=total;total+=counts[i];if(counts[i])nworkers++;}
    /* Admission covers what the get-multi shard fetch and the exists lookup
     * allocate: a fixed per-worker allowance plus a per-key record. */
    size_t per_key=c->options->kind==TYPED_READ_GET_MULTI?16+slotcask_kf_shard_fetch_bytes_per_hash():sizeof(SlotcaskBulkRec)+slotcask_bulk_lookup_bytes_per_rec();
    if(nworkers>SIZE_MAX/512||count>SIZE_MAX/per_key||count*per_key>SIZE_MAX-nworkers*512){c->error=ENOBUFS;goto done;}
    size_t core=nworkers*512+count*per_key;
#ifdef TEST_BUILD
    atomic_store(&g_shard_test_read_core_charge,core);
#endif
    if(batch_take(&memory,core)||batch_take(&memory,nworkers*sizeof(*workers))){c->error=errno;goto done;}
    workers=calloc(nworkers,sizeof(*workers));if(!workers){c->error=ENOMEM;goto done;}
    for(size_t i=0;i<count;i++)ordered[starts[entries[i].shard]+fill[entries[i].shard]++]=&entries[i];
    size_t wi=0;
    for(int i=0;i<sc->splits;i++)if(counts[i])workers[wi++]=(ReadShard){db,c,&memory,ordered+starts[i],counts[i],0,0};
    parallel_for_io(batch_shard_worker,workers,(int)nworkers,sizeof(*workers));
    for(size_t i=0;i<nworkers;i++)if(workers[i].error&&!c->error)c->error=workers[i].error;
    free(workers);workers=NULL;free(ordered);ordered=NULL;free(counts);counts=NULL;free(starts);starts=NULL;free(fill);fill=NULL;
    if(c->error)goto done;
    size_t metadata=capacity*sizeof(*entries),results=0;
    for(size_t i=0;i<count;i++){metadata+=entries[i].wirecharge;results+=entries[i].charge;}
    c->retained+=metadata+results;
    if(c->options->kind==TYPED_READ_GET_MULTI){
        size_t nfound=0;
        for(size_t i=0;i<count;i++)if(entries[i].found&&entries[i].textlen)nfound++;
        if(nfound){
            if(nfound>SIZE_MAX/sizeof(ReadSplice)||
               nfound*sizeof(ReadSplice)>read_room(c)){c->error=ENOBUFS;goto done;}
            c->splices=calloc(nfound,sizeof(ReadSplice));
            if(!c->splices){c->error=ENOMEM;goto done;}
            READ_BUF_ALLOC_NOTE();
            c->retained+=nfound*sizeof(ReadSplice);
        }
    }
    for(size_t i=0;i<count&&!c->error;i++){
        ReadEntry *e=&entries[i];
        if(c->options->kind!=TYPED_READ_NOT_EXISTS){
            if(c->count&&!c->csv&&read_literal(c,","))break;
            if(c->csv&&c->options->kind==TYPED_READ_GET_MULTI&&e->found){}
            else if(c->csv){
                if(read_csv_key(c,e->wire,e->wirelen))break;
                char separator[2]={c->options->delimiter,0};
                if((c->options->kind==TYPED_READ_EXISTS_MULTI||c->nfields)&&read_literal(c,separator))break;
            }else if(read_quote(c,e->wire,e->wirelen)||read_literal(c,":"))break;
        }
        if(c->options->kind==TYPED_READ_GET_MULTI){
            if(e->found){
                if(e->textlen){
                    c->splices[c->nsplices++]=(ReadSplice){.at=c->len,.data=e->text,.len=e->textlen};
                    e->text=NULL;
                }else{free(e->text);e->text=NULL;}
            }else if(c->csv){
                char separator[2]={c->options->delimiter,0};
                /* The first separator was emitted with the missing key. */
                for(size_t j=1;j<c->nfields&&!c->error;j++)read_literal(c,separator);
                read_literal(c,"\n");
            }else read_literal(c,"null");
            c->count++;
        }else if(c->options->kind==TYPED_READ_EXISTS_MULTI){read_literal(c,e->found?"true":"false");if(c->csv)read_literal(c,"\n");c->count++;}
        else if(!e->found){if(c->count&&!c->csv)read_literal(c,",");if(c->csv){read_csv_key(c,e->wire,e->wirelen);read_literal(c,"\n");}else read_quote(c,e->wire,e->wirelen);c->count++;}
    }
    c->retained-=metadata;
done:
    for(size_t i=0;i<count;i++){free(entries[i].wire);batch_parts_free(&entries[i]);}
    free(entries);free(ordered);free(counts);free(starts);free(fill);free(workers);
    return c->error?-1:0;
}
int typed_read_command(SlotcaskDb *db,const FieldSchema *fs,const Schema *schema,
    const TypedReadOptions *o,FILE *out){
    if(o&&o->format&&!strcmp(o->format,"csv")&&fs&&fs->ts){
        PackedCsvOptions csv={.fields=o->fields,.delimiter=o->delimiter,.buffer_budget=o->budget,.timeout_ms=o->timeout_ms};
        if(o->kind==TYPED_READ_FETCH)return packed_csv_fetch(db,fs,o->offset,o->limit,o->cursor,o->want_total,&csv,out);

    }
    ReadCommand c;if(read_open(&c,fs,schema,o,out))return read_finish(&c,out);
    if(!db){c.error=EIO;return read_finish(&c,out);}
    if(o->kind==TYPED_READ_FETCH||o->kind==TYPED_READ_KEYS){
        if(o->limit<=0){c.error=EINVAL;}
        else if(o->kind==TYPED_READ_KEYS){
            c.skip=o->offset>0?o->offset:0;
            int rc=slotcask_walk_live_skip_checked(db,c.skip,read_walk,&c);
            if(rc<0&&!c.error)c.error=errno==ENOMEM?ENOMEM:EIO;
        }else{
            if(o->cursor&&o->offset>0){
                c.error=EINVAL;
                snprintf(c.msg,sizeof(c.msg),"offset cannot be combined with cursor");
            }else{
                if(o->cursor){
                    int stale=0;
                    if(fetch_cursor_parse(o->cursor,db->num_shards,&c.after,&stale)<0){
                        c.error=EINVAL;
                        snprintf(c.msg,sizeof(c.msg),"%s",stale?FETCH_CURSOR_STALE_MSG:"invalid cursor");
                    }else c.has_after=1;
                }
                if(!c.error){
                    int rc=slotcask_walk_live_after_checked(db,
                        c.has_after?&c.after:NULL,o->offset>0?o->offset:0,
                        (size_t)o->limit,o->budget,&c.retained,read_walk,&c,&c.last);
                    if(rc<0&&!c.error)c.error=errno==ENOMEM?ENOMEM:EIO;
                }
            }
        }
    }else read_keys_json(&c,db);
    if(!c.error)read_deadline(&c);
    if(!c.error){
        if(o->kind==TYPED_READ_FETCH){
            if(c.rows){
                if(read_literal(&c,"]"))return read_finish(&c,out);
            }else{
                if(read_literal(&c,c.dict?"}":"]"))return read_finish(&c,out);
            }
            char cursor_tail[160];
            if(c.count==(size_t)o->limit){
                char tok[96];
                if(fetch_cursor_encode(tok,sizeof(tok),db->num_shards,&c.last)<0){
                    c.error=EOVERFLOW;
                    return read_finish(&c,out);
                }
                if(snprintf(cursor_tail,sizeof(cursor_tail),",\"cursor\":\"%s\"",tok)>=(int)sizeof(cursor_tail)){
                    c.error=EOVERFLOW;return read_finish(&c,out);
                }
            }else{
                snprintf(cursor_tail,sizeof(cursor_tail),",\"cursor\":null");
            }
            if(read_literal(&c,cursor_tail))return read_finish(&c,out);
            if(o->want_total){
                uint64_t total=0,deleted=0;
                if(slotcask_sum_kf_totals(db,&total,&deleted)!=0)c.error=EIO;
                else{
                    uint64_t live=total>deleted?total-deleted:0;
                    char total_tail[80];
                    snprintf(total_tail,sizeof(total_tail),",\"total\":%llu}\n",(unsigned long long)live);
                    if(read_literal(&c,total_tail))return read_finish(&c,out);
                }
            }else if(read_literal(&c,"}\n"))return read_finish(&c,out);
        }else if(!c.csv)read_literal(&c,o->kind==TYPED_READ_KEYS||o->kind==TYPED_READ_NOT_EXISTS?"]\n":"}\n");
    }
    return read_finish(&c,out);
}
int typed_read_single(SlotcaskDb *db,const FieldSchema *fs,const void *key,
    size_t keylen,const char *fields,size_t budget,FILE *out){
    TypedReadOptions options={.fields=fields,.budget=budget,.kind=TYPED_READ_GET_MULTI};
    ReadCommand c;memset(&c,0,sizeof(c));c.fs=fs;c.options=&options;
    if(!db||!fs||!fs->ts||!fs->ts->typed||!key||!keylen||keylen>MAX_KEY_CEILING||!out)
        return read_error(out,EINVAL,NULL);
    if(read_selection(&c))return read_finish(&c,out);
    c.key=key;c.keylen=keylen;
    uint8_t hash[16];compute_hash_raw(key,keylen,hash);
    int rc=slotcask_lookup_by_hash_checked(db,hash,read_lookup,&c);
    if(rc<0&&!c.error)c.error=EIO;
    if(!c.found&&!c.error)c.error=ENOENT;
    if(!c.error)read_literal(&c,"\n");
    return read_finish(&c,out);
}

int typed_read_route(const char *root,const char *object,const TypedReadOptions *o){
    FieldSchema fs;init_field_schema(&fs,root,object);Schema sc=load_schema(root,object);
    SlotcaskSchemaInfo info={.splits=sc.splits,.slot_size=sc.slot_size,.streams=sc.streams};
    SlotcaskDb *db SDB_REG_REF = slotcask_registry_get(root,object,&info);
    return typed_read_command(db,&fs,&sc,o,g_out?g_out:stdout);
}
int typed_read_single_route(const char *root,const char *object,const void *key,
    size_t len,const char *fields){
    FieldSchema fs;init_field_schema(&fs,root,object);Schema sc=load_schema(root,object);
    SlotcaskSchemaInfo info={.splits=sc.splits,.slot_size=sc.slot_size,.streams=sc.streams};
    SlotcaskDb *db SDB_REG_REF = slotcask_registry_get(root,object,&info);
    return typed_read_single(db,&fs,key,len,fields,g_query_buffer_max_bytes,g_out?g_out:stdout)!=0;
}
int typed_read_exists(const char *root,const char *object,const void *key,size_t len){
    FILE *out=g_out?g_out:stdout;
    if(!key||!len||len>MAX_KEY_CEILING)return read_error(out,EINVAL,NULL);
    Schema sc=load_schema(root,object);
    SlotcaskSchemaInfo info={.splits=sc.splits,.slot_size=sc.slot_size,.streams=sc.streams};
    SlotcaskDb *db SDB_REG_REF = slotcask_registry_get(root,object,&info);
    if(!db)return read_error(out,EIO,NULL);
    TypedReadOptions options={.kind=TYPED_READ_EXISTS_MULTI};
    ReadCommand c={.key=key,.keylen=len,.options=&options};
    uint8_t hash[16];compute_hash_raw(key,len,hash);
    int rc=slotcask_lookup_by_hash_checked(db,hash,read_lookup,&c);
    if(rc<0)return read_error(out,EIO,NULL);
    const char *text=c.found?"true\n":"false\n";size_t n=strlen(text);
    if(fwrite(text,1,n,out)!=n||fflush(out)||ferror(out)){errno=EIO;return -1;}
    return c.found?0:1;
}

/* Query rows borrow cache bytes only during construction. The existing caller
 * owns serialization; no lock, I/O pipeline or response buffering is added. */
static int query_cell(ReadCommand *c,const uint8_t *raw,size_t len,uint8_t flags,
                      const char *name,int native_json){
    int index=typed_field_index(c->fs->ts,name);
    size_t budget=typed_packed_render_allowance(c->fs->ts,raw,len,flags,name,read_available(c));
    if(!budget){c->error=errno?errno:ENOBUFS;return -1;}
    char *cell=typed_packed_named_json(c->fs->ts,raw,len,flags,name,budget);
    if(!cell){c->error=errno?errno:EILSEQ;return -1;}
    size_t n=strlen(cell);
    /* Join tables retain native JSON booleans; projected query cells retain
       their existing quoted-boolean representation. */
    if(native_json&&index>=0&&c->fs->ts->fields[index].type==FT_BOOL&&
       n>=2&&cell[0]=='"'&&cell[n-1]=='"'){
        memmove(cell,cell+1,n-2);cell[n-2]=0;
        return read_owned_size(c,cell,n-2,n+1);
    }
    return read_owned(c,cell,n);
}

static int query_csv_cell(ReadCommand *c,const uint8_t *raw,size_t len,uint8_t flags,
                          const char *name){
    char *text=NULL;size_t n=0;int null=0;
    size_t budget=typed_packed_render_allowance(c->fs->ts,raw,len,flags,name,read_available(c));
    if(!budget){c->error=errno?errno:ENOBUFS;return -1;}
    errno=0;text=typed_packed_named_text(c->fs->ts,raw,len,flags,name,budget,&n);
    if(!text&&errno){c->error=errno;return -1;}null=!text;
    if(null){free(text);return 0;}
    if(n==SIZE_MAX||n+1>read_available(c)){free(text);c->error=ENOBUFS;return -1;}
    c->retained+=n+1;size_t used=0;
    char *cell=typed_csv_cell_text(text,n,c->options->delimiter,read_available(c),&used);
    c->retained-=n+1;free(text);return read_owned(c,cell,used);
}

static int query_columns(ReadCommand *c,const uint8_t *raw,size_t len,uint8_t flags,
                         const char **names,int count,int csv,int native_json){
    if(!c->fs||!c->fs->ts||count<0||count>MAX_FIELDS){c->error=EINVAL;return -1;}
    char separator[2]={csv?c->options->delimiter:',',0};
    int total=count?count:c->fs->ts->nfields;
    for(int i=0;i<total;i++){
        if(!count&&c->fs->ts->fields[i].removed)continue;
        const char *name=count?names[i]:c->fs->ts->fields[i].name;
        if(read_literal(c,separator))return -1;
        if(!raw){if(!csv&&read_literal(c,"null"))return -1;continue;}
        if(csv?query_csv_cell(c,raw,len,flags,name):query_cell(c,raw,len,flags,name,native_json))return -1;
    }
    return 0;
}

/* Return owned complete logical field text for joins, with NULL distinct from
   errors. Account legacy decode and packed render workspace before allocation. */
int typed_query_named_text(const TypedSchema *ts,const uint8_t *raw,size_t len,
                           uint8_t flags,const char *name,size_t budget,
                           char **out,size_t *outlen){
    if(out)*out=NULL;
    if(outlen)*outlen=0;
    if(!ts||!name||!out||!outlen){errno=EINVAL;return -1;}
    size_t allowance=typed_packed_render_allowance(ts,raw,len,flags,name,budget);
    if(!allowance)return -1;
    errno=0;*out=typed_packed_named_text(ts,raw,len,flags,name,allowance,outlen);
    return *out?1:errno?-1:0;
}

int typed_query_emit_row(FILE *out,const char *wire,size_t wirelen,
    const uint8_t *raw,size_t len,uint8_t flags,FieldSchema *fs,
    const char **proj,int nproj,int rows,int dict,char csv,int comma,
    const JoinSpec *joins,int njoins,const RecordRef *jrefs,size_t budget){
    if(!out||!wire||!fs||!fs->ts||nproj<0||nproj>MAX_FIELDS||njoins<0||
       (nproj&&!proj)||(njoins&&(!joins||!jrefs))){errno=EINVAL;return -1;}
    for(int i=0;i<njoins;i++)if(joins[i].proj_count<0||joins[i].proj_count>MAX_FIELDS){errno=EINVAL;return -1;}
    TypedReadOptions options={.budget=budget,.delimiter=csv};
    char stackbuf[4096];
    ReadCommand c={.fs=fs,.options=&options};int rc=0;
    c.buf=stackbuf;c.cap=sizeof(stackbuf);c.borrowed=1;
    if(comma&&!csv)rc=read_literal(&c,",");
    if(!rc&&csv)rc=read_csv_key(&c,wire,wirelen);
    else if(!rc&&(rows||njoins))rc=read_literal(&c,"[")||read_quote(&c,wire,wirelen);
    else if(!rc){
        if(!dict)rc=read_literal(&c,"{\"key\":");
        if(!rc)rc=read_quote(&c,wire,wirelen)||read_literal(&c,dict?":":",\"value\":");
    }
    if(!rc&&(csv||rows||njoins))rc=query_columns(&c,raw,len,flags,proj,nproj,csv!=0,njoins>0);
    else if(!rc&&nproj){
        rc=read_literal(&c,"{");int emitted=0;
        for(int i=0;!rc&&i<nproj;i++){
            if(emitted++)rc=read_literal(&c,",");
            if(!rc)rc=read_quote(&c,proj[i],strlen(proj[i]))||read_literal(&c,":")||
                      query_cell(&c,raw,len,flags,proj[i],0);
        }
        if(!rc)rc=read_literal(&c,"}");
    }else if(!rc)rc=read_value(&c,raw,len,flags,NULL,-1);
    for(int i=0;!rc&&i<njoins;i++){
        c.fs=&joins[i].remote_fs;
        char separator[2]={csv?csv:',',0};
        if(joins[i].include_remote_key){
            rc=read_literal(&c,separator);
            if(rc)break;
            if(jrefs[i].key){
                char keybuf[1100];
                const Schema *sc=joins[i].remote_fs.auto_key!=AK_NONE?
                    &joins[i].remote_fs.auto_key_schema_snapshot:NULL;
                int kn=format_wire_key(sc,(const char*)jrefs[i].key,jrefs[i].klen,
                                       keybuf,sizeof(keybuf));
                if(kn<0){c.error=EILSEQ;rc=-1;break;}
                if(csv){
                    size_t used=0;
                    char *cell=typed_csv_cell_text(keybuf,(size_t)kn,csv,
                                                   read_available(&c),&used);
                    if(!cell){c.error=c.error?c.error:(errno?errno:ENOBUFS);rc=-1;break;}
                    rc=read_owned(&c,cell,used);
                }else{
                    rc=read_quote(&c,keybuf,(size_t)kn);
                }
            }else if(!csv){
                rc=read_literal(&c,"null");
            }
        }
        const char *names[MAX_FIELDS];
        for(int k=0;k<joins[i].proj_count;k++)names[k]=joins[i].proj_fields[k];
        if(!rc&&joins[i].proj_count>0)
            rc=query_columns(&c,jrefs[i].val,jrefs[i].vlen,jrefs[i].hdr2,
                             names,joins[i].proj_count,csv!=0,1);
    }
    if(!rc)rc=read_literal(&c,csv?"\n":rows||njoins?"]":dict?"":"}");
    if(rc||c.error){int code=c.error?c.error:errno?errno:EILSEQ;read_free(&c);errno=code;return -1;}
    if(c.len&&(fwrite(c.buf,1,c.len,out)!=c.len||ferror(out))){
        read_free(&c);errno=EIO;return -1;
    }
    read_free(&c);return 0;
}

/* Compatibility utility for existing bounded-buffer callers. Failure returns
   -1 with an empty destination, never a truncated syntactically valid row. */
int typed_query_columns_into(const uint8_t *raw,size_t len,uint8_t flags,
    FieldSchema *fs,const char **names,int count,char *out,size_t cap){
    if(out&&cap)out[0]=0;
    if(!out||!cap||!fs||!fs->ts){errno=EINVAL;return -1;}
    TypedReadOptions options={.budget=g_query_buffer_max_bytes};
    char stackbuf[4096];
    ReadCommand c={.fs=fs,.options=&options};
    c.buf=stackbuf;c.cap=sizeof(stackbuf);c.borrowed=1;
    if(query_columns(&c,raw,len,flags,names,count,0,1)){
        int error=c.error?c.error:errno;read_free(&c);errno=error?error:EILSEQ;return -1;
    }
    if(c.len>cap-1){read_free(&c);errno=ENOBUFS;return -1;}
    if(c.len>INT_MAX){read_free(&c);errno=EOVERFLOW;return -1;}
    size_t at=c.len;
    if(at)memcpy(out,c.buf,at);
    out[at]=0;read_free(&c);return (int)at;
}
