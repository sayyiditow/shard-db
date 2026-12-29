#define _GNU_SOURCE
#define _XOPEN_SOURCE 700
/* Darwin: keep the BSD surface (mkdtemp, funopen) visible despite the
   strict-POSIX _XOPEN_SOURCE above; the macro is inert elsewhere. */
#define _DARWIN_C_SOURCE
/* Regression suite for docs/plans/2026-12-29-get-multi-matching.md:
 * multi-key get / exists do work linear (n log n) in the keys of a shard, the
 * single-shard fetch primitive delivers input positions under one kf reader,
 * and the admission charge no longer grows with `splits`. */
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
#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {TypedSchema *ts;FieldSchema fs;Schema sc;SlotcaskDb db;char root[96];int opened;} CFixture;
static int c_remove(const char *p,const struct stat *st,int kind,struct FTW *walk){
    (void)st;(void)walk;return kind==FTW_DP?rmdir(p):unlink(p);
}
static void c_close(CFixture *f){
    if(f->opened)slotcask_close(&f->db);
    slotcask_shutdown();free(f->ts);
    if(f->root[0])ASSERT_EQ_INT(nftw(f->root,c_remove,16,FTW_DEPTH|FTW_PHYS),0,"remove gmm object");
}
static int c_open(CFixture *f,int splits,int streams){
    memset(f,0,sizeof(*f));f->ts=calloc(1,sizeof(*f->ts));ASSERT_NOT_NULL(f->ts,"gmm schema");if(!f->ts)return -1;
    f->ts->typed=1;f->ts->nfields=3;const char *types[3]={"int","varchar:64","numeric:12,2"};
    for(int i=0;i<3;i++){
        if(!strncmp(types[i],"numeric",7))f->ts->fields[i].type=FT_NUMERIC;
        else if(!strncmp(types[i],"varchar",7))f->ts->fields[i].type=FT_VARCHAR;
        else parse_field_type(types[i],&f->ts->fields[i]);
        snprintf(f->ts->fields[i].name,sizeof(f->ts->fields[i].name),"f%d",i);
        f->ts->fields[i].name_len=(int)strlen(f->ts->fields[i].name);
    }
    int rc=typed_schema_bind_packed(f->ts,types,3,NULL,0);ASSERT_EQ_INT(rc,0,"bind gmm schema");if(rc)return -1;
    size_t bound=0;ASSERT_EQ_INT(pkr_slot_bound(&f->ts->packed,32,&bound),DEC_OK,"gmm slot bound");
    f->sc=(Schema){.splits=splits,.streams=streams,.slot_size=(int)bound,.max_key=32,.max_value=f->ts->total_size};
    f->fs.ts=f->ts;f->fs.auto_key_schema_snapshot=f->sc;
    strcpy(f->root,"/tmp/shard-db-gmm-XXXXXX");
    ASSERT_NOT_NULL(mkdtemp(f->root),"gmm directory");
    slotcask_init(64,64);rc=slotcask_open(&f->db,f->root,splits,streams,(int)bound);f->opened=rc==0;
    ASSERT_EQ_INT(rc,0,"open gmm object");return rc;
}
static int c_seed_i(CFixture *f,int i){
    char key[16],json[96];snprintf(key,sizeof(key),"k%05d",i);
    snprintf(json,sizeof(json),"{\"f0\":%d,\"f1\":\"v%d\",\"f2\":\"%d.25\"}",i,i,i);
    uint8_t *bytes=NULL;size_t n=0;
    int rc=typed_encode_alloc(f->ts,json,1,NULL,NULL,&bytes,&n,NULL,0);
    ASSERT_EQ_INT(rc,0,"encode gmm record");if(rc)return rc;
    rc=slotcask_upsert_with_hooks(&f->db,-1,key,6,bytes,n,&(SlotcaskUpsertOpts){.record_hdr2=PKR_FLAGS},NULL);
    ASSERT_EQ_INT(rc,0,"store gmm record");free(bytes);return rc;
}
static char *r_read(CFixture *f,TypedReadKind kind,const char *format,const char *fields,const char *keys,size_t budget,int *rc){
    char *text=NULL;size_t size=0;FILE *out=open_memstream(&text,&size);
    ASSERT_NOT_NULL(out,"read stream");if(!out)return NULL;
    TypedReadOptions options={.kind=kind,.format=format,.fields=fields,.keys=keys,
        .limit=10,.budget=budget,.delimiter=','};
    *rc=typed_read_command(&f->db,&f->fs,&f->sc,&options,out);
    ASSERT_EQ_INT(fclose(out),0,"close read stream");return text;
}

/* ---- primitive: slotcask_kf_shard_fetch_checked ---- */
typedef struct {size_t calls;size_t cap;size_t *idx;char (*key)[8];size_t stop_after;} PrimCtx;
static int prim_cb(size_t idx,const uint8_t hash[16],const void *key,size_t klen,const void *value,size_t vlen,uint8_t hdr2,void *ctx){
    (void)hash;(void)value;(void)vlen;(void)hdr2;PrimCtx *p=ctx;
    if(p->calls<p->cap){p->idx[p->calls]=idx;memset(p->key[p->calls],0,8);memcpy(p->key[p->calls],key,klen<7?klen:7);}
    p->calls++;
    return p->stop_after&&p->calls>=p->stop_after?1:0;
}
static void run_primitive(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,2,3)){c_close(&f);return;}
    for(int i=0;i<64;i++)c_seed_i(&f,i);
    char keys[80][8];uint8_t hashes[80][16];size_t n=0;
    for(int i=0;i<64;i++){
        char key[8];snprintf(key,sizeof(key),"k%05d",i);uint8_t h[16];compute_hash_raw(key,6,h);
        if(compute_record_shard(h,2)==0){memcpy(keys[n],key,8);memcpy(hashes[n],h,16);n++;}
    }
    ASSERT_TRUE(n>=4,"enough keys route to shard 0");
    size_t present=n;
    memcpy(keys[n],keys[0],8);memcpy(hashes[n],hashes[0],16);n++;
    size_t absent_pos=n;
    for(int i=0;;i++){
        char key[8];snprintf(key,sizeof(key),"m%05d",i);uint8_t h[16];compute_hash_raw(key,6,h);
        if(compute_record_shard(h,2)==0){memcpy(keys[n],key,8);memcpy(hashes[n],h,16);n++;break;}
    }
    size_t idx[80];char kout[80][8];PrimCtx pc={.cap=80,.idx=idx,.key=kout};
    int rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])hashes,n,prim_cb,&pc);
    ASSERT_EQ_INT(rc,0,"primitive returns 0");
    ASSERT_EQ_INT((int)pc.calls,(int)(present+1),"one callback per present position incl. duplicate");
    int seen[80]={0},keys_ok=1;
    for(size_t c=0;c<pc.calls&&c<pc.cap;c++){
        if(idx[c]>=n){keys_ok=0;continue;}
        seen[idx[c]]++;
        if(memcmp(kout[c],keys[idx[c]],6))keys_ok=0;
    }
    int once=1;for(size_t i=0;i<=present;i++)if(seen[i]!=1)once=0;
    ASSERT_TRUE(once,"every present position delivered exactly once");
    ASSERT_EQ_INT(seen[absent_pos],0,"absent position never delivered");
    ASSERT_TRUE(keys_ok,"delivered key matches the hash at its position");

    /* delete the second shard-0 key (an input key that is not the duplicated one) */
    SlotcaskDeleteResult res={0};
    ASSERT_EQ_INT(slotcask_delete_with_hooks(&f.db,keys[1],6,NULL,&res),0,"delete second shard-0 key");
    PrimCtx pd={.cap=80,.idx=idx,.key=kout};
    rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])hashes,n,prim_cb,&pd);
    ASSERT_EQ_INT(rc,0,"primitive after delete returns 0");
    memset(seen,0,sizeof(seen));
    for(size_t c=0;c<pd.calls&&c<pd.cap;c++)if(idx[c]<n)seen[idx[c]]++;
    ASSERT_EQ_INT(seen[1],0,"deleted input key never delivered");
    int others=1;for(size_t i=0;i<=present;i++)if(i!=1&&seen[i]!=1)others=0;
    ASSERT_TRUE(others,"every other present position still delivered");

    /* a hash routing to shard 1 is rejected before anything runs */
    for(int i=0;;i++){
        char key[8];snprintf(key,sizeof(key),"k%05d",i);uint8_t h[16];compute_hash_raw(key,6,h);
        if(compute_record_shard(h,2)==1){memcpy(hashes[n],h,16);break;}
    }
    PrimCtx pw={.cap=80,.idx=idx,.key=kout};errno=0;
    rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])hashes,n+1,prim_cb,&pw);
    ASSERT_EQ_INT(rc,-1,"wrong-shard hash rejected");ASSERT_EQ_INT(errno,EINVAL,"wrong-shard errno EINVAL");
    ASSERT_EQ_INT((int)pw.calls,0,"no callback on wrong-shard input");

    /* callback stop */
    PrimCtx ps={.cap=80,.idx=idx,.key=kout,.stop_after=1};
    rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])hashes,n,prim_cb,&ps);
    ASSERT_EQ_INT(rc,0,"stopped call returns 0");ASSERT_EQ_INT((int)ps.calls,1,"callback stop ends the whole call");

    /* n == 0 */
    PrimCtx pz={.cap=80,.idx=idx,.key=kout};
    rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])hashes,0,prim_cb,&pz);
    ASSERT_EQ_INT(rc,0,"n==0 returns 0");ASSERT_EQ_INT((int)pz.calls,0,"n==0 no callback");
    c_close(&f);
}


/* ---- get-multi ---- */
static char *keys_json(const int *ids,size_t n,const char *prefix){
    size_t cap=n*12+16;char *buf=malloc(cap);if(!buf)return NULL;
    size_t pos=tappendf(buf,cap,0,"[");
    for(size_t i=0;i<n;i++)pos=tappendf(buf,cap,pos,"%s\"%s%05d\"",i?",":"",prefix,ids[i]);
    tappendf(buf,cap,pos,"]");
    return buf;
}
static void run_linear_get(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,1,1)){c_close(&f);return;}
    enum{N=4096};
    for(int i=0;i<N;i++)c_seed_i(&f,i);
    int *ids=malloc(N*sizeof(int));for(int i=0;i<N;i++)ids[i]=i;
    char *json=keys_json(ids,N,"k");free(ids);
    int rc=0;char *text=r_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,json,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"4096-key get-multi succeeds");
    size_t steps=atomic_load(&g_shard_test_get_multi_match_steps);
    TAP_DIAG("# match steps: %zu\n",steps);
    ASSERT_TRUE(steps<=2u*N,"get-multi matching work is linear in keys (steps <= 2*keys)");
    free(text);free(json);c_close(&f);
}
static char *single_text(CFixture *f,const char *key){
    char *text=NULL;size_t size=0;FILE *mem=open_memstream(&text,&size);
    if(!mem)return NULL;
    int rc=typed_read_single(&f->db,&f->fs,key,6,NULL,256u<<20,mem);
    fclose(mem);
    if(rc!=0){free(text);return NULL;}
    if(text&&size&&text[size-1]=='\n')text[size-1]=0;
    return text;
}
static void run_oracle(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,8,4)){c_close(&f);return;}
    for(int i=0;i<600;i++)c_seed_i(&f,i);
    enum{NK=900};
    int ids[NK];char pre[NK];size_t n=0;
    for(int i=0;i<600;i++){ids[n]=i;pre[n++]='k';}
    unsigned j=7;
    for(int i=0;i<200;i++){j=(j*1103515245u+12345u)%600;ids[n]=(int)j;pre[n++]='k';}
    for(int i=0;i<100;i++){ids[n]=i;pre[n++]='x';}
    size_t jcap=n*12+16;char *json=malloc(jcap);size_t jp=tappendf(json,jcap,0,"[");
    size_t ecap=n*200+16;char *expect=malloc(ecap);size_t ep=tappendf(expect,ecap,0,"{");
    for(size_t i=0;i<n;i++){
        char key[16];snprintf(key,sizeof(key),"%c%05d",pre[i],ids[i]);
        jp=tappendf(json,jcap,jp,"%s\"%s\"",i?",":"",key);
        char *one=single_text(&f,key);
        ep=tappendf(expect,ecap,ep,"%s\"%s\":%s",i?",":"",key,one?one:"null");
        free(one);
    }
    tappendf(json,jcap,jp,"]");tappendf(expect,ecap,ep,"}\n");
    int rc=0;char *text=r_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,json,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"oracle get-multi succeeds");
    ASSERT_TRUE(text&&!strcmp(text,expect),"get-multi output equals the single-read oracle byte for byte");
    free(text);free(json);free(expect);c_close(&f);
}
static void run_formats(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,4,2)){c_close(&f);return;}
    for(int i=0;i<3;i++)c_seed_i(&f,i);
    const char *keys="[\"k00001\",\"nope\",\"k00001\",\"k00000\"]";
    const char *fmts[4]={NULL,"dict","rows","csv"};
    const char *want[4]={
        "{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n",
        "{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n",
        "{\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"nope\":null,\"k00001\":{\"f0\":1,\"f1\":\"v1\",\"f2\":1.25},\"k00000\":{\"f0\":0,\"f1\":\"v0\",\"f2\":0.25}}\n",
        "key,f0,f1,f2\nk00001,1,v1,1.25\nnope,,,\nk00001,1,v1,1.25\nk00000,0,v0,0.25\n"};
    for(int i=0;i<4;i++){
        int rc=0;char *text=r_read(&f,TYPED_READ_GET_MULTI,fmts[i],NULL,keys,256u<<20,&rc);
        ASSERT_EQ_INT(rc,0,"format get-multi succeeds");
        ASSERT_TRUE(text&&!strcmp(text,want[i]),"format output is exact");
        free(text);
    }
    c_close(&f);
}

typedef struct {CFixture *f;int rc,close_rc;char *text;} GapReader;
static void *gap_reader_main(void *arg){
    GapReader *a=arg;size_t size=0;FILE *out=open_memstream(&a->text,&size);
    if(!out){a->rc=-99;return NULL;}
    TypedReadOptions o={.kind=TYPED_READ_GET_MULTI,.keys="[\"k00000\"]",.limit=10,.budget=256u<<20,.delimiter=','};
    a->rc=typed_read_command(&a->f->db,&a->f->fs,&a->f->sc,&o,out);
    a->close_rc=fclose(out);return NULL;
}
typedef struct {CFixture *f;const uint8_t *bytes;size_t n;int rc;_Atomic int done;} GapWriter;
static void *gap_writer_main(void *arg){
    GapWriter *b=arg;
    b->rc=slotcask_upsert_with_hooks(&b->f->db,-1,"k00000",6,b->bytes,b->n,&(SlotcaskUpsertOpts){.record_hdr2=PKR_FLAGS},NULL);
    atomic_store(&b->done,1);return NULL;
}
static void run_concurrent_update(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,1,1)){c_close(&f);return;}
    c_seed_i(&f,0);
    uint8_t *newbytes=NULL;size_t n=0;
    ASSERT_EQ_INT(typed_encode_alloc(f.ts,"{\"f0\":1,\"f1\":\"new\",\"f2\":\"1.25\"}",1,NULL,NULL,&newbytes,&n,NULL,0),0,"encode replacement");
    GapReader a={.f=&f};GapWriter b={.f=&f,.bytes=newbytes,.n=n};atomic_init(&b.done,0);
    pthread_t ta,tb;int bstarted=0,reached=0,bdone_at_release=0;
    atomic_store(&g_shard_test_get_multi_gap,1);
    int arc=pthread_create(&ta,NULL,gap_reader_main,&a);
    ASSERT_EQ_INT(arc,0,"start get-multi thread");
    if(arc==0){
        for(int i=0;i<5000&&atomic_load(&g_shard_test_get_multi_gap_hit)!=1;i++)usleep(1000);
        reached=atomic_load(&g_shard_test_get_multi_gap_hit)==1;
        if(reached){
            if(pthread_create(&tb,NULL,gap_writer_main,&b)==0){bstarted=1;usleep(200000);}
        }
        bdone_at_release=atomic_load(&b.done);
        atomic_store(&g_shard_test_get_multi_gap_release,1);
        pthread_join(ta,NULL);
        if(bstarted)pthread_join(tb,NULL);
    }
    ASSERT_TRUE(reached,"get-multi parked between probe and record read");
    ASSERT_EQ_INT(a.rc,0,"get-multi under concurrent update succeeds");
    ASSERT_EQ_INT(a.close_rc,0,"get-multi stream closes");
    ASSERT_EQ_INT(b.rc,0,"concurrent upsert succeeds");
    ASSERT_EQ_INT(bdone_at_release,0,"writer blocked while get-multi was parked");
    ASSERT_TRUE(a.text&&!strstr(a.text,"\"k00000\":null"),"updated key is not answered null");
    ASSERT_CONTAINS(a.text,"\"k00000\":{","get-multi returned a record for the key");
    ASSERT_CONTAINS(a.text,"\"f1\":\"v0\"","record is the one that existed before the update");
    char *after=single_text(&f,"k00000");
    ASSERT_CONTAINS(after,"\"f1\":\"new\"","writer committed after the park was released");
    free(after);free(a.text);free(newbytes);c_close(&f);
}


/* ---- exists ---- */
static void run_linear_exists(void){
    shard_test_ctl_reset();
    CFixture f;if(c_open(&f,1,8)){c_close(&f);return;}
    enum{N=4096};
    for(int i=0;i<N;i++)c_seed_i(&f,i);
    int *ids=malloc(N*sizeof(int));for(int i=0;i<N;i++)ids[i]=i;
    char *json=keys_json(ids,N,"k");free(ids);
    int rc=0;char *text=r_read(&f,TYPED_READ_EXISTS_MULTI,NULL,NULL,json,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"4096-key exists succeeds");
    ASSERT_CONTAINS(text,"\"k04095\":true","last key reported present");
    size_t cmps=atomic_load(&g_shard_test_lookup_sort_cmps);
    TAP_DIAG("# sort comparisons: %zu\n",cmps);
    ASSERT_TRUE(cmps<=8u*N*12,"exists ordering work is n log n (comparisons <= 8*n*12)");
    free(text);
    size_t cap=strlen(json)+16;char *with_zz=malloc(cap);
    size_t len=strlen(json);memcpy(with_zz,json,len-1);tappendf(with_zz,cap,len-1,",\"zz\"]");
    text=r_read(&f,TYPED_READ_NOT_EXISTS,NULL,NULL,with_zz,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"not-exists succeeds");
    ASSERT_TRUE(text&&!strcmp(text,"[\"zz\"]\n"),"not-exists reports only the absent key");
    free(text);free(with_zz);free(json);c_close(&f);
}


/* ---- admission ---- */
static size_t count_occ(const char *h,const char *needle){
    size_t n=0,l=strlen(needle);
    for(const char *p=h?strstr(h,needle):NULL;p;p=strstr(p+l,needle))n++;
    return n;
}
static void run_admission(void){
    shard_test_ctl_reset();
    atomic_store(&g_shard_test_kf_initial_slots,64);
    CFixture f;if(c_open(&f,4096,1)){c_close(&f);return;}
    unsigned char *seen=calloc(4096,1);size_t shards=0,keys=0,cap=4096*12+64;
    char *json=malloc(cap*2);size_t pos=tappendf(json,cap*2,0,"[");
    for(int i=0;shards<1700;i++){
        char key[16];snprintf(key,sizeof(key),"a%06d",i);
        uint8_t h[16];compute_hash_raw(key,7,h);int sh=compute_record_shard(h,4096);
        if(!seen[sh]){seen[sh]=1;shards++;}
        pos=tappendf(json,cap*2,pos,"%s\"%s\"",keys?",":"",key);keys++;
    }
    tappendf(json,cap*2,pos,"]");
    TAP_DIAG("# admission request: %zu keys over %zu shards\n",keys,shards);
    int rc=0;char *text=r_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,json,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"get-multi over >=1700 shards at splits=4096 is admitted");
    ASSERT_TRUE(text&&text[0]=='{',"get-multi answer is an object");
    ASSERT_EQ_INT((int)count_occ(text,":null"),(int)keys,"every absent key answered null");
    size_t charge=atomic_load(&g_shard_test_read_core_charge);
    ASSERT_TRUE(charge==shards*512+keys*(16+slotcask_kf_shard_fetch_bytes_per_hash()),"get-multi admission charge follows the documented formula");
    free(text);
    atomic_store(&g_shard_test_read_core_charge,0);
    text=r_read(&f,TYPED_READ_EXISTS_MULTI,NULL,NULL,json,256u<<20,&rc);
    ASSERT_EQ_INT(rc,0,"exists over >=1700 shards at splits=4096 is admitted");
    ASSERT_EQ_INT((int)count_occ(text,":false"),(int)keys,"every absent key answered false");
    charge=atomic_load(&g_shard_test_read_core_charge);
    ASSERT_TRUE(charge==shards*512+keys*(sizeof(SlotcaskBulkRec)+slotcask_bulk_lookup_bytes_per_rec()),"exists admission charge follows the documented formula");
    free(text);free(json);free(seen);c_close(&f);
}

/* ---- primitive on a corrupt record ---- */
static const uint8_t *g_needle;static int g_hits;
static int corrupt_walk(const char *path,const struct stat *st,int kind,struct FTW *walk){
    (void)walk;
    size_t len=strlen(path);
    if(kind!=FTW_F||len<4||strcmp(path+len-4,".dat")||st->st_size<=0)return 0;
    int fd=open(path,O_RDWR);if(fd<0)return 0;
    uint8_t *map=mmap(NULL,(size_t)st->st_size,PROT_READ,MAP_SHARED,fd,0);
    if(map==MAP_FAILED){close(fd);return 0;}
    size_t off=0;
    for(;;){
        const uint8_t *hit=memmem(map+off,(size_t)st->st_size-off,g_needle,16);
        if(!hit)break;
        size_t at=(size_t)(hit-map);uint8_t b=map[at]^0xFF;
        if(pwrite(fd,&b,1,(off_t)at)==1)g_hits++;
        off=at+16;if(off>=(size_t)st->st_size)break;
    }
    munmap(map,(size_t)st->st_size);close(fd);return 0;
}
static void run_corrupt(void){
    shard_test_ctl_reset();
    slotcask_test_set_seg_max_bytes(1u<<20);
    CFixture f;if(c_open(&f,1,1)){c_close(&f);slotcask_test_set_seg_max_bytes(0);return;}
    for(int i=0;i<8;i++)c_seed_i(&f,i);
    uint8_t hash[16];compute_hash_raw("k00003",6,hash);
    g_needle=hash;g_hits=0;
    nftw(f.root,corrupt_walk,16,FTW_PHYS);
    ASSERT_TRUE(g_hits>=1,"corrupted at least one segment copy of the hash");
    errno=0;PrimCtx pc={0};size_t idx[4];char kout[4][8];pc.cap=4;pc.idx=idx;pc.key=kout;
    int rc=slotcask_kf_shard_fetch_checked(&f.db,0,(const uint8_t (*)[16])&hash,1,prim_cb,&pc);
    ASSERT_EQ_INT(rc,-1,"corrupt record fails");ASSERT_EQ_INT(errno,EILSEQ,"corrupt record errno EILSEQ");
    int grc=0;char *text=r_read(&f,TYPED_READ_GET_MULTI,NULL,NULL,"[\"k00003\"]",256u<<20,&grc);
    ASSERT_EQ_INT(grc,-1,"get-multi over a corrupt record fails");
    ASSERT_EQ_STR(text,"{\"error\":\"corrupt record or storage read failed\"}\n","get-multi reports the corrupt record, not null");
    free(text);
    c_close(&f);
    slotcask_test_set_seg_max_bytes(0);
}

static int test_get_multi_matching_run(void){
    run_primitive();
    run_linear_get();
    run_oracle();
    run_formats();
    run_concurrent_update();
    run_linear_exists();
    run_admission();
    run_corrupt();
    return t_ctx->failed?1:0;
}
TEST_REGISTER("test-get-multi-matching",test_get_multi_matching_run)
