#define _XOPEN_SOURCE 700
#define _DARWIN_C_SOURCE
#include "test_runner.h"
#include "test_assert.h"
#include "typed_bulk_insert.h"
#include "shard_test_ctl.h"
#include "fixtures.h"
#include <errno.h>
#include <ftw.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

/* Plain typed bulk inserts build every row before the shard locks and stage on the batched P wave;
 * the in-window path (forced here) must produce identical records and counts. */
extern int g_typed_bulk_force_inwindow;

typedef struct {TypedSchema *ts;Schema sc;SlotcaskDb db;char root[80];int opened;} PFixture;
static int p_remove(const char *p,const struct stat *s,int k,struct FTW *f){(void)s;(void)k;(void)f;return remove(p);}
static void p_close(PFixture *f){
    if(f->opened)slotcask_close(&f->db);
    invalidate_idx_cache(f->root,"obj");
    free(f->ts);slotcask_shutdown();
    if(f->root[0])ASSERT_EQ_INT(nftw(f->root,p_remove,16,FTW_DEPTH|FTW_PHYS),0,"remove fixture");
}
/* mode 0: plain; mode 1: field 4 is auto_create (ineligible for prebuild) */
static int p_open(PFixture *f,int autocreate){
    memset(f,0,sizeof(*f));f->ts=calloc(1,sizeof(*f->ts));
    ASSERT_NOT_NULL(f->ts,"schema");if(!f->ts)return -1;
    TypedSchema *ts=f->ts;ts->typed=1;ts->nfields=4;
    const char *tokens[4]={"varchar","numeric","int","varchar"};
    for(int i=0;i<4;i++){
        if(!strncmp(tokens[i],"numeric",7))ts->fields[i].type=FT_NUMERIC;
        else if(!strncmp(tokens[i],"varchar",7))ts->fields[i].type=FT_VARCHAR;
        else parse_field_type(tokens[i],&ts->fields[i]);
        snprintf(ts->fields[i].name,sizeof(ts->fields[i].name),"f%d",i);
        ts->fields[i].name_len=(int)strlen(ts->fields[i].name);
    }
    int rc=typed_schema_bind_packed(ts,tokens,4,NULL,0);
    ASSERT_EQ_INT(rc,0,"bind");if(rc)return -1;
    ts->fields[2].default_kind=DK_LITERAL;strcpy(ts->fields[2].default_val,"7");
    if(autocreate)ts->fields[3].default_kind=DK_AUTO_CREATE;
    size_t slot=0;ASSERT_EQ_INT(pkr_slot_bound(&ts->packed,32,&slot),DEC_OK,"bound");
    f->sc=(Schema){.splits=4,.streams=1,.slot_size=(int)slot,.max_key=32,.max_value=ts->total_size};
    strcpy(f->root,"/tmp/shard-prebuild-XXXXXX");
    if(!mkdtemp(f->root)){f->root[0]=0;return -1;}
    slotcask_init(64,64);rc=slotcask_open(&f->db,f->root,4,1,(int)slot);
    f->opened=!rc;ASSERT_EQ_INT(rc,0,"open");return rc;
}
static int p_json(PFixture *f,const char *s,char **out){
    size_t used=0;*out=NULL;FILE *fp=open_memstream(out,&used);if(!fp)return -1;
    FILE *save=g_out;g_out=fp;
    int rc=typed_bulk_insert_command(f->root,"obj",&f->sc,f->ts,&f->db,s,strlen(s),0,'|',0);
    g_out=save;if(fclose(fp))return -1;return rc;
}
static char *p_get(PFixture *f,const char *key){
    void *bytes=NULL;size_t n=0;uint8_t hdr=0;
    if(slotcask_get_ex(&f->db,key,strlen(key),&bytes,&n,&hdr))return NULL;
    char *s=typed_packed_decode(f->ts,bytes,n,hdr,16*1024*1024);free(bytes);return s;
}
/* Keys spread over every shard, a row with a bad numeric (constructor failure) per shard, a duplicate
 * key in one request, and an existing key that must be overwritten. */
static char *p_batch(int n){
    size_t cap=(size_t)n*96+64;char *b=malloc(cap);if(!b)return NULL;size_t u=0;b[u++]='{';
    for(int i=0;i<n;i++){
        const char *bad=i%7==3?"\"zz\"":"1.5";
        ASSERT_EQ_INT(tu_appendf(b,cap,&u,"%s\"k%d\":{\"f0\":\"v%d\",\"f1\":%s,\"f3\":\"x%d\"}",i?",":"",i,i,bad,i),0,"batch row fits");
    }
    ASSERT_TRUE(u+2<=cap,"batch closing fits");
    b[u++]='}';b[u]=0;return b;
}
static void p_run(PFixture *f,const char *label){
    char *out=NULL;
    ASSERT_EQ_INT(p_json(f,"{\"k5\":{\"f0\":\"old\",\"f1\":2.5}}",&out),0,"seed");free(out);
    char *batch=p_batch(200);ASSERT_NOT_NULL(batch,"batch");if(!batch)return;
    int rc=p_json(f,batch,&out);ASSERT_TRUE(rc==0||rc==1,label);
    if(out){fprintf(stderr,"%s: %s\n",label,out);free(out);}
    free(batch);
}
static int test_prebuild_equivalence(void){
    PFixture a,b;if(p_open(&a,0)||p_open(&b,0)){p_close(&a);p_close(&b);return 1;}
    atomic_store(&g_shard_test_staged_in_wave,0);
    g_typed_bulk_force_inwindow=0;p_run(&a,"prebuild");
    long staged=atomic_load(&g_shard_test_staged_in_wave);
    ASSERT_TRUE(staged>0,"eligible request stages on the P wave");
    atomic_store(&g_shard_test_staged_in_wave,0);
    g_typed_bulk_force_inwindow=1;p_run(&b,"inwindow");
    ASSERT_EQ_INT(atomic_load(&g_shard_test_staged_in_wave),0,"in-window path skips the P wave");
    g_typed_bulk_force_inwindow=0;
    for(int i=0;i<200;i++){
        char k[16];snprintf(k,sizeof(k),"k%d",i);
        char *x=p_get(&a,k),*y=p_get(&b,k);
        ASSERT_TRUE((x==NULL)==(y==NULL),"same presence");
        if(x&&y)ASSERT_EQ_STR(x,y,"same record bytes");
        free(x);free(y);
    }
    uint64_t t1=0,d1=0,t2=0,d2=0;
    slotcask_sum_kf_totals(&a.db,&t1,&d1);slotcask_sum_kf_totals(&b.db,&t2,&d2);
    ASSERT_TRUE(t1==t2&&d1==d2,"same counts");
    p_close(&a);p_close(&b);return t_ctx->failed?1:0;
}
static int test_prebuild_ineligible(void){
    PFixture f;if(p_open(&f,1)){p_close(&f);return 1;}
    atomic_store(&g_shard_test_staged_in_wave,0);
    g_typed_bulk_force_inwindow=0;p_run(&f,"auto_create");
    ASSERT_EQ_INT(atomic_load(&g_shard_test_staged_in_wave),0,"auto_create stays in-window");
    p_close(&f);return t_ctx->failed?1:0;
}
#ifdef __linux__
/* A failed segment pre-extension (ENOSPC) fails only the record that needed the claim, as a per-row
 * "storage full" error (in-window path); the batched P wave re-stages the record in the window path,
 * so that request converges. A retry stores everything and the stale errno poisons nothing. */
static void enospc_case(int inwindow){
    PFixture f;if(p_open(&f,0)){p_close(&f);return;}
    char b[8192];size_t u=0;b[u++]='{';
    for(int i=0;i<40;i++)ASSERT_EQ_INT(tu_appendf(b,sizeof(b),&u,"%s\"e%d\":{\"f0\":\"v%d\",\"f1\":1.5}",i?",":"",i,i),0,"batch row fits");
    ASSERT_TRUE(u+2<=sizeof(b),"batch closing fits");
    b[u++]='}';b[u]=0;
    g_typed_bulk_force_inwindow=inwindow;
    atomic_store(&g_seg_ext_claims,0);
    atomic_store(&g_seg_ext_fail_errno,ENOSPC);atomic_store(&g_seg_ext_fail_nth,1);
    char *out=NULL;(void)p_json(&f,b,&out);
    if(inwindow){
        ASSERT_TRUE(out&&strstr(out,"storage full"),"row error says storage full");
        ASSERT_TRUE(out&&strstr(out,"\"inserted\":39"),"only the record that needed the failed claim is lost");
        ASSERT_TRUE(!(out&&strstr(out,"commit failed")),"not reported as a generic commit failure");
    }else{
        ASSERT_TRUE(out&&(strstr(out,"storage full")||strstr(out,"\"inserted\":40")),"P wave: row error or converged by the window retry");
    }
    ASSERT_EQ_INT((int)atomic_load(&g_seg_ext_fail_nth),0,"seam fired exactly once");
    free(out);
    out=NULL;int rc=p_json(&f,b,&out);ASSERT_EQ_INT(rc,0,"retry succeeds");
    ASSERT_TRUE(!(out&&strstr(out,"storage full")),"stale errno does not poison the next request");
    free(out);
    for(int i=0;i<40;i++){
        char k[16];snprintf(k,sizeof(k),"e%d",i);
        char *x=p_get(&f,k);ASSERT_TRUE(x!=NULL,"every record stored after the retry");free(x);
    }
    g_typed_bulk_force_inwindow=0;
    atomic_store(&g_seg_ext_fail_nth,0);atomic_store(&g_seg_ext_fail_errno,0);
    p_close(&f);
}
static int test_seg_preextend_enospc(void){
    enospc_case(0);enospc_case(1);return t_ctx->failed?1:0;
}
/* Mapping stores (windows of >= 64 records) and pwrite stores produce identical records and counts. */
static int test_bulk_mapping_equivalence(void){
    PFixture a,b;if(p_open(&a,0)||p_open(&b,0)){p_close(&a);p_close(&b);return 1;}
    atomic_store(&g_shard_test_mapstore_windows,0);
    atomic_store(&g_shard_test_mapstore_min,(size_t)1<<30);p_run(&a,"pwrite");
    ASSERT_EQ_INT((int)atomic_load(&g_shard_test_mapstore_windows),0,"switch off: no mapping windows");
    int saved_fa=atomic_load(&g_shard_test_kf_fallocate);
    atomic_store(&g_shard_test_kf_fallocate,1);   /* mapping stores need reserved keyfiles */
    atomic_store(&g_shard_test_mapstore_min,1);p_run(&b,"mapping");
    atomic_store(&g_shard_test_kf_fallocate,saved_fa);
#ifdef __linux__
    ASSERT_TRUE(atomic_load(&g_shard_test_mapstore_windows)>0,"switch on: mapping windows used");
#endif
    atomic_store(&g_shard_test_mapstore_min,0);
    for(int i=0;i<200;i++){
        char k[16];snprintf(k,sizeof(k),"k%d",i);
        char *x=p_get(&a,k),*y=p_get(&b,k);
        ASSERT_TRUE((x==NULL)==(y==NULL),"same presence");
        if(x&&y)ASSERT_EQ_STR(x,y,"same record bytes");
        free(x);free(y);
    }
    uint64_t t1=0,d1=0,t2=0,d2=0;
    slotcask_sum_kf_totals(&a.db,&t1,&d1);slotcask_sum_kf_totals(&b.db,&t2,&d2);
    ASSERT_TRUE(t1==t2&&d1==d2,"same kf counters");
    p_close(&a);p_close(&b);return t_ctx->failed?1:0;
}
TEST_REGISTER("test-bulk-mapping-equivalence",test_bulk_mapping_equivalence)
TEST_REGISTER("test-seg-preextend-enospc",test_seg_preextend_enospc)
#endif /* __linux__: pre-extension is Linux-only */
TEST_REGISTER("test-typed-bulk-prebuild-equivalence",test_prebuild_equivalence)
TEST_REGISTER("test-typed-bulk-prebuild-ineligible",test_prebuild_ineligible)
