#define _GNU_SOURCE
#define _XOPEN_SOURCE 700
/* Darwin: keep the BSD surface (mkdtemp, funopen) visible despite the
   strict-POSIX _XOPEN_SOURCE above; the macro is inert elsewhere. */
#define _DARWIN_C_SOURCE
/* Regression suite for docs/plans/2026-12-29-read-response-buffer.md:
 * typed read responses are built in one buffer (no per-fragment allocation),
 * with byte-identical output and no newly refused request. */
#include "test_runner.h"
#include "test_assert.h"
#include "typed_read_command.h"
#include "typed_bulk_insert.h"
#include "schema_wire.h"
#include "fixtures.h"
#include "shard_test_ctl.h"
#include "bappend.h"
#include "slotcask.h"
#include "types.h"
#include "packed_record.h"
#include "query_internal.h"
#include <errno.h>
#include <ftw.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {TypedSchema *ts;FieldSchema fs;Schema sc;SlotcaskDb db;char root[96];int opened;} RbFixture;
static int rb_remove(const char *p,const struct stat *st,int kind,struct FTW *walk){
    (void)st;(void)walk;return kind==FTW_DP?rmdir(p):unlink(p);
}
static void rb_close(RbFixture *f){
    if(f->opened)slotcask_close(&f->db);
    slotcask_shutdown();free(f->ts);
    if(f->root[0])ASSERT_EQ_INT(nftw(f->root,rb_remove,16,FTW_DEPTH|FTW_PHYS),0,"remove rb object");
}
static int rb_open(RbFixture *f,int splits,int streams,const char *varchar_type){
    memset(f,0,sizeof(*f));f->ts=calloc(1,sizeof(*f->ts));ASSERT_NOT_NULL(f->ts,"rb schema");if(!f->ts)return -1;
    f->ts->typed=1;f->ts->nfields=3;const char *types[3]={"int",varchar_type,"numeric:12,2"};
    for(int i=0;i<3;i++){
        if(!strncmp(types[i],"numeric",7))f->ts->fields[i].type=FT_NUMERIC;
        else if(!strncmp(types[i],"varchar",7))f->ts->fields[i].type=FT_VARCHAR;
        else parse_field_type(types[i],&f->ts->fields[i]);
        snprintf(f->ts->fields[i].name,sizeof(f->ts->fields[i].name),"f%d",i);
        f->ts->fields[i].name_len=(int)strlen(f->ts->fields[i].name);
    }
    int rc=typed_schema_bind_packed(f->ts,types,3,NULL,0);ASSERT_EQ_INT(rc,0,"bind rb schema");if(rc)return -1;
    size_t bound=0;ASSERT_EQ_INT(pkr_slot_bound(&f->ts->packed,32,&bound),DEC_OK,"rb slot bound");
    f->sc=(Schema){.splits=splits,.streams=streams,.slot_size=(int)bound,.max_key=32,.max_value=f->ts->total_size};
    f->fs.ts=f->ts;f->fs.auto_key_schema_snapshot=f->sc;
    strcpy(f->root,"/tmp/shard-db-rb-XXXXXX");
    ASSERT_NOT_NULL(mkdtemp(f->root),"rb directory");
    slotcask_init(64,64);rc=slotcask_open(&f->db,f->root,splits,streams,(int)bound);f->opened=rc==0;
    ASSERT_EQ_INT(rc,0,"open rb object");return rc;
}
static int rb_seed_raw(RbFixture *f,const char *key,size_t klen,const char *json){
    uint8_t *bytes=NULL;size_t n=0;
    int rc=typed_encode_alloc(f->ts,json,1,NULL,NULL,&bytes,&n,NULL,0);
    ASSERT_EQ_INT(rc,0,"encode rb record");if(rc)return rc;
    rc=slotcask_upsert_with_hooks(&f->db,-1,key,klen,bytes,n,&(SlotcaskUpsertOpts){.record_hdr2=PKR_FLAGS},NULL);
    ASSERT_EQ_INT(rc,0,"store rb record");free(bytes);return rc;
}
static void rb_json(char *json,size_t cap,int i){
    snprintf(json,cap,"{\"f0\":%d,\"f1\":\"v%d\",\"f2\":\"%d.25\"}",i,i,i);
}
static int rb_seed_i(RbFixture *f,int i){
    char key[16],json[96];snprintf(key,sizeof(key),"k%05d",i);rb_json(json,sizeof(json),i);
    return rb_seed_raw(f,key,6,json);
}
static int rb_raw(RbFixture *f,int i,uint8_t **bytes,size_t *n){
    char json[96];rb_json(json,sizeof(json),i);
    int rc=typed_encode_alloc(f->ts,json,1,NULL,NULL,bytes,n,NULL,0);
    ASSERT_EQ_INT(rc,0,"encode rb raw value");return rc;
}
static char *rb_read(RbFixture *f,TypedReadKind kind,const char *format,const char *fields,const char *keys,int limit,size_t budget,int *rc){
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,"read stream");if(!out){*rc=-99;return NULL;}
    TypedReadOptions options={.kind=kind,.format=format,.fields=fields,.keys=keys,
        .limit=limit,.budget=budget,.delimiter=','};
    *rc=typed_read_command(&f->db,&f->fs,&f->sc,&options,out);
    ASSERT_EQ_INT(fclose(out),0,"close read stream");return text;
}
static size_t rb_count(const char *h,const char *needle){
    size_t n=0,l=strlen(needle);
    for(const char *p=h?strstr(h,needle):NULL;p;p=strstr(p+l,needle))n++;
    return n;
}
static char *rb_keys_json(int n){
    size_t cap=(size_t)n*12+16;char *buf=malloc(cap);if(!buf)return NULL;
    size_t pos=tappendf(buf,cap,0,"[");
    for(int i=0;i<n;i++)pos=tappendf(buf,cap,pos,"%s\"k%05d\"",i?",":"",i);
    tappendf(buf,cap,pos,"]");return buf;
}

/* ---- allocation counts ---- */
static void run_alloc_keys(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:64")){rb_close(&f);return;}
    for(int i=0;i<2000;i++)rb_seed_i(&f,i);
    int rc=0;atomic_store(&g_shard_test_read_buf_allocs,0);
    char *text=rb_read(&f,TYPED_READ_KEYS,NULL,NULL,NULL,2000,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"2000-row keys succeeds");
    size_t allocs=atomic_load(&g_shard_test_read_buf_allocs);
    TAP_DIAG("# keys response allocations: %zu\n",allocs);
    ASSERT_TRUE(allocs<=64,"keys response makes at most 64 allocations");
    free(text);rb_close(&f);
}
static void run_alloc_exists(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:64")){rb_close(&f);return;}
    for(int i=0;i<2000;i++)rb_seed_i(&f,i);
    char *keys=rb_keys_json(2000);ASSERT_NOT_NULL(keys,"keys array");
    int rc=0;atomic_store(&g_shard_test_read_buf_allocs,0);
    char *text=rb_read(&f,TYPED_READ_EXISTS_MULTI,NULL,NULL,keys,10,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"2000-key exists succeeds");
    size_t allocs=atomic_load(&g_shard_test_read_buf_allocs);
    TAP_DIAG("# exists response allocations: %zu\n",allocs);
    ASSERT_TRUE(allocs<=64,"exists response makes at most 64 allocations");
    free(text);free(keys);rb_close(&f);
}
static void run_alloc_emit(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,1,1,"varchar:64")){rb_close(&f);return;}
    rb_seed_i(&f,1);
    uint8_t *raw=NULL;size_t len=0;if(rb_raw(&f,1,&raw,&len)){rb_close(&f);return;}
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,"emit stream");if(!out){free(raw);rb_close(&f);return;}
    atomic_store(&g_shard_test_read_buf_allocs,0);
    int failures=0;
    for(int i=0;i<1000;i++)
        if(typed_query_emit_row(out,"k00001",6,raw,len,PKR_FLAGS,&f.fs,NULL,0,0,0,0,i>0,NULL,0,NULL,64u<<20))failures++;
    ASSERT_EQ_INT(failures,0,"1000 emit_row calls all return 0");
    size_t allocs=atomic_load(&g_shard_test_read_buf_allocs);
    TAP_DIAG("# emit_row allocations: %zu\n",allocs);
    ASSERT_TRUE(allocs<=64,"1000 emit_row calls make at most 64 allocations");
    ASSERT_EQ_INT(fclose(out),0,"close emit stream");
    free(text);free(raw);rb_close(&f);
}

/* ---- admission ---- */
static void run_budget_keys(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:64")){rb_close(&f);return;}
    for(int i=0;i<1000;i++)rb_seed_i(&f,i);
    int rc=0;char *text=rb_read(&f,TYPED_READ_KEYS,NULL,NULL,NULL,1000,32768,&rc);
    ASSERT_EQ_INT(rc,0,"1000-row keys fits a 32 KiB budget");
    size_t n=text?strlen(text):0;
    ASSERT_TRUE(n>=3&&!strncmp(text,"[\"k",3),"keys output opens the array");
    ASSERT_TRUE(n>=3&&!strcmp(text+n-3,"\"]\n"),"keys output closes the array");
    ASSERT_EQ_INT((int)rb_count(text,"\"k"),1000,"all 1000 keys returned");
    ASSERT_CONTAINS(text,"\"k00000\"","first key present");
    ASSERT_CONTAINS(text,"\"k00999\"","last key present");
    free(text);rb_close(&f);
}

/* smallest budget answered on perf/get-multi-matching @ a81e502 */
#define RB_MIN_FETCH 364544
#define RB_MIN_GET 770048
static void rb_seed_large(RbFixture *f){
    char *value=malloc(40000+1),*json=malloc(40000+96);
    ASSERT_TRUE(value&&json,"large value buffers");if(!value||!json){free(value);free(json);return;}
    memset(value,'a',40000);value[40000]=0;
    for(int i=0;i<8;i++){
        char key[16];snprintf(key,sizeof(key),"k%05d",i);
        snprintf(json,40000+96,"{\"f0\":%d,\"f1\":\"%s\",\"f2\":\"%d.25\"}",i,value,i);
        rb_seed_raw(f,key,6,json);
    }
    free(value);free(json);
}
static void rb_check_min(RbFixture *f,TypedReadKind kind,const char *keys,size_t min){
    int rc=0;char *full=rb_read(f,kind,NULL,NULL,keys,8,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"large read at 64 MiB succeeds");
    char *text=rb_read(f,kind,NULL,NULL,keys,8,min,&rc);
    ASSERT_EQ_INT(rc,0,"large read at the base minimum budget succeeds");
    ASSERT_TRUE(text&&full&&!strcmp(text,full),"minimum-budget output equals the 64 MiB output");
    free(text);free(full);
}
static void run_min_budget(void){
    shard_test_ctl_reset();
    RbFixture a;if(rb_open(&a,4,1,"varchar:65536")){rb_close(&a);return;}
    rb_seed_large(&a);
    rb_check_min(&a,TYPED_READ_FETCH,NULL,RB_MIN_FETCH);
    rb_close(&a);
    RbFixture b;if(rb_open(&b,1,1,"varchar:65536")){rb_close(&b);return;}
    rb_seed_large(&b);
    char *keys=rb_keys_json(8);ASSERT_NOT_NULL(keys,"keys array");
    rb_check_min(&b,TYPED_READ_GET_MULTI,keys,RB_MIN_GET);
    free(keys);rb_close(&b);
}

/* ---- golden bytes, captured on perf/get-multi-matching @ a81e502 ---- */
static void rb_golden(const char *label,char *text,int rc,const char *want){
    ASSERT_EQ_INT(rc,0,label);
    ASSERT_EQ_STR(text,want,label);
    free(text);
}
typedef struct {const char **proj;int nproj,rows,dict;char csv;int comma;} RbEmit;
static void rb_golden_emit(RbFixture *f,const char *label,const uint8_t *raw,size_t len,RbEmit e,const char *want){
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,label);if(!out)return;
    int rc=typed_query_emit_row(out,"k00001",6,raw,len,PKR_FLAGS,&f->fs,e.proj,e.nproj,
        e.rows,e.dict,e.csv,e.comma,NULL,0,NULL,64u<<20);
    ASSERT_EQ_INT(fclose(out),0,label);
    rb_golden(label,text,rc,want);
}
static void run_golden(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:64")){rb_close(&f);return;}
    for(int i=0;i<5;i++)rb_seed_i(&f,i);
    int rc=0;char *t;
#define RB_CASE(label,kind,format,fields,keys,want) \
    do{t=rb_read(&f,kind,format,fields,keys,10,64u<<20,&rc);rb_golden(label,t,rc,want);}while(0)
    RB_CASE("fetch default",TYPED_READ_FETCH,NULL,NULL,NULL,"{\"results\":[{\"key\":\"k00000\",\"value\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}},{\"key\":\"k00003\",\"value\":{\"f0\":3,\"f1\":\"v3\",\"f2\":3.25}},{\"key\":\"k00001\",\"value\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25}},{\"key\":\"k00002\",\"value\":{\"f0\":2,\"f1\":\"v2\",\"f2\":2.25}},{\"key\":\"k00004\",\"value\":{\"f0\":4,\"f1\":\"v4\",\"f2\":4.25}}],\"cursor\":null}\n");
    RB_CASE("fetch rows",TYPED_READ_FETCH,"rows",NULL,NULL,"{\"columns\":[\"key\",\"f0\",\"f1\",\"f2\"],\"rows\":[[\"k00000\",0,\"v0\",0.25],[\"k00003\",3,\"v3\",3.25],[\"k00001\",1,\"v1\",1.25],[\"k00002\",2,\"v2\",2.25],[\"k00004\",4,\"v4\",4.25]],\"cursor\":null}\n");
    RB_CASE("fetch dict",TYPED_READ_FETCH,"dict",NULL,NULL,"{\"results\":{\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25},\"k00003\":{\"f0\":3,\"f1\":\"v3\",\"f2\":3.25},\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00002\":{\"f0\":2,\"f1\":\"v2\",\"f2\":2.25},\"k00004\":{\"f0\":4,\"f1\":\"v4\",\"f2\":4.25}},\"cursor\":null}\n");
    RB_CASE("fetch rows projected",TYPED_READ_FETCH,"rows","f2,f0",NULL,"{\"columns\":[\"key\",\"f2\",\"f0\"],\"rows\":[[\"k00000\",0.25,0],[\"k00003\",3.25,3],[\"k00001\",1.25,1],[\"k00002\",2.25,2],[\"k00004\",4.25,4]],\"cursor\":null}\n");
    RB_CASE("keys json",TYPED_READ_KEYS,NULL,NULL,NULL,"[\"k00000\",\"k00003\",\"k00001\",\"k00004\",\"k00002\"]\n");
    RB_CASE("keys csv",TYPED_READ_KEYS,"csv",NULL,NULL,"key\nk00000\nk00003\nk00001\nk00004\nk00002\n");
    const char *gk="[\"k00001\",\"nope\",\"k00001\",\"k00000\"]";
    RB_CASE("get-multi default",TYPED_READ_GET_MULTI,NULL,NULL,gk,"{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n");
    RB_CASE("get-multi dict",TYPED_READ_GET_MULTI,"dict",NULL,gk,"{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n");
    RB_CASE("get-multi rows",TYPED_READ_GET_MULTI,"rows",NULL,gk,"{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n");
    RB_CASE("get-multi csv",TYPED_READ_GET_MULTI,"csv",NULL,gk,"key,f0,f1,f2\nk00001,1,v1,1.25\nnope,,,\nk00001,1,v1,1.25\nk00000,0,v0,0.25\n");
    const char *ek="[\"k00001\",\"nope\"]";
    RB_CASE("exists json",TYPED_READ_EXISTS_MULTI,NULL,NULL,ek,"{\"k00001\":true,\"nope\":false}\n");
    RB_CASE("exists csv",TYPED_READ_EXISTS_MULTI,"csv",NULL,ek,"key,exists\nk00001,true\nnope,false\n");
    RB_CASE("not-exists json",TYPED_READ_NOT_EXISTS,NULL,NULL,ek,"[\"nope\"]\n");
    RB_CASE("not-exists csv",TYPED_READ_NOT_EXISTS,"csv",NULL,ek,"key\nnope\n");
#undef RB_CASE
    const char *single_fields[2]={NULL,"f1,f0"};
    const char *single_want[2]={"{\"f0\":2,\"f1\":\"v2\",\"f2\":2.25}\n","{\"f1\":\"v2\",\"f0\":2}\n"};
    for(int i=0;i<2;i++){
        char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
        ASSERT_NOT_NULL(out,"single stream");if(!out)continue;
        rc=typed_read_single(&f.db,&f.fs,"k00002",6,single_fields[i],64u<<20,out);
        ASSERT_EQ_INT(fclose(out),0,"close single stream");
        rb_golden(i?"single projected":"single default",text,rc,single_want[i]);
    }
    uint8_t *raw=NULL;size_t len=0;if(rb_raw(&f,1,&raw,&len)){rb_close(&f);return;}
    const char *proj[2]={"f2","f0"};
    rb_golden_emit(&f,"emit default",raw,len,(RbEmit){0},"{\"key\":\"k00001\",\"value\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25}}");
    rb_golden_emit(&f,"emit comma",raw,len,(RbEmit){.comma=1},",{\"key\":\"k00001\",\"value\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25}}");
    rb_golden_emit(&f,"emit dict",raw,len,(RbEmit){.dict=1},"\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25}");
    rb_golden_emit(&f,"emit rows",raw,len,(RbEmit){.rows=1},"[\"k00001\",1,\"v1\",1.25]");
    rb_golden_emit(&f,"emit csv",raw,len,(RbEmit){.csv=','},"k00001,1,v1,1.25\n");
    rb_golden_emit(&f,"emit projection",raw,len,(RbEmit){.proj=proj,.nproj=2},"{\"key\":\"k00001\",\"value\":{\"f2\":1.25,\"f0\":1}}");
    const char *names[2]={"f0","f1"};char cols[256];
    int n=typed_query_columns_into(raw,len,PKR_FLAGS,&f.fs,names,2,cols,sizeof(cols));
    const char *cols_want=",1,\"v1\"";
    ASSERT_EQ_INT(n,strlen(cols_want),"columns_into length");
    ASSERT_EQ_STR(n>=0?cols:NULL,cols_want,"columns_into bytes");
    free(raw);rb_close(&f);
}

/* ---- errors and large values ---- */
#define RB_BUDGET_ERROR "{\"error\":\"query memory buffer exceeded or allocation failed\"}\n"
static void run_error_clean(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:64")){rb_close(&f);return;}
    for(int i=0;i<5;i++)rb_seed_i(&f,i);
    int rc=0;char *text=rb_read(&f,TYPED_READ_FETCH,NULL,NULL,NULL,10,32,&rc);
    ASSERT_EQ_INT(rc,-1,"fetch over a 32-byte budget fails");
    ASSERT_EQ_STR(text,RB_BUDGET_ERROR,"fetch answers only the budget error");
    free(text);
    text=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,"[\"k00001\"]",10,32,&rc);
    ASSERT_EQ_INT(rc,-1,"get-multi over a 32-byte budget fails");
    ASSERT_EQ_STR(text,RB_BUDGET_ERROR,"get-multi answers only the budget error");
    free(text);rb_close(&f);
}
static void run_large_value(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,1,1,"varchar:1048576")){rb_close(&f);return;}
    const size_t n=1048576;
    char *value=malloc(n+1),*json=malloc(n+96);
    ASSERT_TRUE(value&&json,"large value buffers");if(!value||!json){free(value);free(json);rb_close(&f);return;}
    memset(value,'a',n);value[n]=0;
    snprintf(json,n+96,"{\"f0\":1,\"f1\":\"%s\",\"f2\":\"1.25\"}",value);
    int seeded=rb_seed_raw(&f,"big",3,json);free(value);free(json);
    if(seeded){rb_close(&f);return;}
    char *one=NULL;size_t onesize=0;FILE *out=open_memstream(&one,&onesize);
    ASSERT_NOT_NULL(out,"single stream");if(!out){rb_close(&f);return;}
    int rc=typed_read_single(&f.db,&f.fs,"big",3,NULL,64u<<20,out);
    ASSERT_EQ_INT(rc,0,"single get of the large value succeeds");
    ASSERT_EQ_INT(fclose(out),0,"close single stream");
    ASSERT_TRUE(one&&onesize>n&&one[onesize-1]=='\n',"single get returned the large value");
    if(!one||!onesize){free(one);rb_close(&f);return;}
    one[onesize-1]=0;
    size_t cap=2*onesize+64;char *want=malloc(cap);
    ASSERT_NOT_NULL(want,"expected buffer");if(!want){free(one);rb_close(&f);return;}
    tappendf(want,cap,0,"{\"big\":%s,\"big\":%s}\n",one,one);
    char *text=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,"[\"big\",\"big\"]",10,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"get-multi of the large value succeeds");
    ASSERT_TRUE(text&&!strcmp(text,want),"get-multi equals the single-read bytes twice");
    free(text);free(want);free(one);rb_close(&f);
}

/* ---- charging: held buffer capacity is charged, capped at the old charge ---- */
static void rb_seed_big(RbFixture *f,int count,size_t vlen){
    char *value=malloc(vlen+1),*json=malloc(vlen+96);
    ASSERT_TRUE(value&&json,"big value buffers");if(!value||!json){free(value);free(json);return;}
    memset(value,'b',vlen);value[vlen]=0;
    for(int i=0;i<count;i++){
        char key[16];snprintf(key,sizeof(key),"k%05d",i);
        snprintf(json,vlen+96,"{\"f0\":%d,\"f1\":\"%s\",\"f2\":\"%d.25\"}",i,value,i);
        rb_seed_raw(f,key,6,json);
    }
    free(value);free(json);
}
static void run_uncharged(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,4,1,"varchar:4096")){rb_close(&f);return;}
    rb_seed_big(&f,200,2000);
    char *keys=rb_keys_json(50);ASSERT_NOT_NULL(keys,"keys array");
    int rc=0;
    char *text=rb_read(&f,TYPED_READ_FETCH,NULL,NULL,NULL,200,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"uncharged fetch succeeds");free(text);
    text=rb_read(&f,TYPED_READ_KEYS,NULL,NULL,NULL,200,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"uncharged keys succeeds");free(text);
    text=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,keys,200,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"uncharged get-multi succeeds");free(text);
    size_t un=atomic_load(&g_shard_test_read_uncharged_max);
    TAP_DIAG("# uncharged buffer bytes (max): %zu\n",un);
    ASSERT_TRUE(un==0,"no held buffer capacity is left uncharged");
    free(keys);rb_close(&f);
}

/* smallest budget answered on perf/get-multi-matching @ a81e502, byte-precise */
#define RB_BASE_MIN_F 120728
#define RB_BASE_MIN_G 488235
#define RB_BASE_MIN_C 9085
static char *rb_emit_csv(RbFixture *f,const uint8_t *raw,size_t len,size_t budget,int *rc){
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,"csv emit stream");if(!out){*rc=-99;return NULL;}
    *rc=typed_query_emit_row(out,"k00000",6,raw,len,PKR_FLAGS,&f->fs,(const char*[]){"f1"},1,
        0,0,',',0,NULL,0,NULL,budget);
    ASSERT_EQ_INT(fclose(out),0,"close csv emit stream");return text;
}
static void rb_check_shape(const char *label,char *full,int frc,char *text,int rc){
    ASSERT_EQ_INT(frc,0,label);
    ASSERT_EQ_INT(rc,0,label);
    ASSERT_TRUE(text&&full&&!strcmp(text,full),label);
    free(text);free(full);
}
static void run_base_shapes(void){
    shard_test_ctl_reset();
    int rc=0,frc=0;char *full,*text;
    RbFixture f;if(rb_open(&f,1,1,"varchar:65536")){rb_close(&f);return;}
    rb_seed_big(&f,2,40000);
    full=rb_read(&f,TYPED_READ_FETCH,NULL,NULL,NULL,2,64u<<20,&frc);
    text=rb_read(&f,TYPED_READ_FETCH,NULL,NULL,NULL,2,RB_BASE_MIN_F,&rc);
    rb_check_shape("shape F (fetch) answered at the base minimum",full,frc,text,rc);
    rb_close(&f);
    RbFixture g;if(rb_open(&g,1,1,"varchar:65536")){rb_close(&g);return;}
    rb_seed_big(&g,1,40000);
    char *keys=rb_keys_json(1);ASSERT_NOT_NULL(keys,"keys array");
    full=rb_read(&g,TYPED_READ_GET_MULTI,NULL,NULL,keys,1,64u<<20,&frc);
    text=rb_read(&g,TYPED_READ_GET_MULTI,NULL,NULL,keys,1,RB_BASE_MIN_G,&rc);
    rb_check_shape("shape G (get-multi) answered at the base minimum",full,frc,text,rc);
    free(keys);rb_close(&g);
    RbFixture c;if(rb_open(&c,1,1,"varchar:8192")){rb_close(&c);return;}
    char json[6096];size_t pos=tappendf(json,sizeof(json),0,"{\"f0\":1,\"f1\":\"");
    for(int i=0;i<3000;i++)pos=tappendf(json,sizeof(json),pos,"\\\"");
    tappendf(json,sizeof(json),pos,"\",\"f2\":\"1.25\"}");
    uint8_t *raw=NULL;size_t len=0;
    if(rb_seed_raw(&c,"k00000",6,json)||typed_encode_alloc(c.ts,json,1,NULL,NULL,&raw,&len,NULL,0)){
        ASSERT_TRUE(0,"encode shape C");rb_close(&c);return;
    }
    full=rb_emit_csv(&c,raw,len,64u<<20,&frc);
    text=rb_emit_csv(&c,raw,len,RB_BASE_MIN_C,&rc);
    rb_check_shape("shape C (csv cell) answered at the base minimum",full,frc,text,rc);
    free(raw);rb_close(&c);
}

/* ---- large emit_row / columns_into guards ---- */
#define RB_EMIT_LARGE_LEN 6051
#define RB_EMIT_LARGE_FNV 16030346908186453864ULL
#define RB_COLS_LARGE_LEN 6003
#define RB_COLS_LARGE_FNV 11363847310007443229ULL
static unsigned long long rb_fnv(const char *p,size_t n){
    unsigned long long h=1469598103934665603ULL;
    for(size_t i=0;i<n;i++){h^=(unsigned char)p[i];h*=1099511628211ULL;}
    return h;
}
static void run_emit_large(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,1,1,"varchar:8192")){rb_close(&f);return;}
    rb_seed_big(&f,1,6000);
    char *value=malloc(6001),*json=malloc(6096);
    ASSERT_TRUE(value&&json,"emit large buffers");if(!value||!json){free(value);free(json);rb_close(&f);return;}
    memset(value,'b',6000);value[6000]=0;
    snprintf(json,6096,"{\"f0\":0,\"f1\":\"%s\",\"f2\":\"0.25\"}",value);
    uint8_t *raw=NULL;size_t len=0;
    int enc=typed_encode_alloc(f.ts,json,1,NULL,NULL,&raw,&len,NULL,0);
    free(value);free(json);
    ASSERT_EQ_INT(enc,0,"encode emit large value");if(enc){rb_close(&f);return;}
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,"emit large stream");if(!out){free(raw);rb_close(&f);return;}
    int rc=typed_query_emit_row(out,"k00000",6,raw,len,PKR_FLAGS,&f.fs,NULL,0,0,0,0,0,NULL,0,NULL,1u<<20);
    ASSERT_EQ_INT(rc,0,"large emit_row succeeds");
    ASSERT_EQ_INT(fclose(out),0,"close emit large stream");
    ASSERT_EQ_INT((int)size,RB_EMIT_LARGE_LEN,"large emit_row length");
    ASSERT_TRUE(text&&rb_fnv(text,size)==RB_EMIT_LARGE_FNV,"large emit_row bytes");
    free(text);
    const char *names[1]={"f1"};char cols[16384];
    int n=typed_query_columns_into(raw,len,PKR_FLAGS,&f.fs,names,1,cols,16384);
    ASSERT_EQ_INT(n,RB_COLS_LARGE_LEN,"large columns_into length");
    ASSERT_TRUE(n>=0&&rb_fnv(cols,(size_t)n)==RB_COLS_LARGE_FNV,"large columns_into bytes");
    errno=0;n=typed_query_columns_into(raw,len,PKR_FLAGS,&f.fs,names,1,cols,1024);
    int err=errno;
    ASSERT_EQ_INT(n,-1,"columns_into over a 1 KiB cap fails");
    ASSERT_EQ_INT(err,ENOBUFS,"columns_into over a 1 KiB cap reports ENOBUFS");
    free(raw);rb_close(&f);
}

/* Failure points at every admission step, including after rows were spliced. */
static void run_budget_sweep(void){
    shard_test_ctl_reset();
    RbFixture f;if(rb_open(&f,1,1,"varchar:512")){rb_close(&f);return;}
    rb_seed_big(&f,40,300);
    char keys[1024];size_t pos=tappendf(keys,sizeof(keys),0,"[");
    for(int i=0;i<40;i++)pos=tappendf(keys,sizeof(keys),pos,"%s\"k%05d\"",i?",":"",i);
    for(int i=0;i<5;i++)pos=tappendf(keys,sizeof(keys),pos,",\"missing%d\"",i);
    tappendf(keys,sizeof(keys),pos,"]");
    int rc=0;char *full=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,keys,100,64u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"sweep read at 64 MiB succeeds");
    if(!full||rc){free(full);rb_close(&f);return;}
    size_t lo=0,hi=64u<<20;
    while(lo<hi){
        size_t mid=lo+(hi-lo)/2;
        char *t=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,keys,100,mid,&rc);
        if(t&&!strcmp(t,full))hi=mid;else lo=mid+1;
        free(t);
    }
    size_t m=lo,errors=0,bad=0;
    char *t=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,keys,100,m-1,&rc);
    ASSERT_TRUE(t&&strcmp(t,full),"m-1 does not answer in full");free(t);
    for(size_t b=0;b<=m;){
        t=rb_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,keys,100,b,&rc);
        if(t&&!strcmp(t,RB_BUDGET_ERROR))errors++;
        else if(!t||strcmp(t,full))bad++;
        free(t);
        size_t next=b+1;
        if(next<m-64){next=(b/64+1)*64;if(next>m-64)next=m-64;}
        b=next;
    }
    TAP_DIAG("# budget sweep: m=%zu errors=%zu\n",m,errors);
    ASSERT_EQ_INT((int)bad,0,"every sweep answer is the full output or the budget error");
    ASSERT_TRUE(errors>=1,"sweep sampled at least one failure");
    free(full);rb_close(&f);
}

static int test_read_buffer_run(void){
    run_alloc_keys();
    run_alloc_exists();
    run_alloc_emit();
    run_budget_keys();
    run_min_budget();
    run_golden();
    run_error_clean();
    run_large_value();
    run_uncharged();
    run_base_shapes();
    run_emit_large();
    run_budget_sweep();
    return t_ctx->failed?1:0;
}
TEST_REGISTER("test-read-buffer",test_read_buffer_run)
