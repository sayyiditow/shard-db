#include "packed_csv_command.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

typedef struct CsvLine {struct CsvLine *next;char *text;size_t len;} CsvLine;
typedef struct {
    const FieldSchema *fs;
    const PackedCsvOptions *options;
    CsvLine *head,*tail;
    size_t bytes;
    int error,found;
    size_t count,limit;
    const uint8_t *storage_key;
    size_t storage_len;
    const char *wire_key;
    size_t wire_len;
    uint64_t started;
    char msg[128];
} CsvCommand;
static void csv_lines_free(CsvCommand *c){
    while(c->head){CsvLine *line=c->head;c->head=line->next;free(line->text);free(line);}
    c->tail=NULL;c->bytes=0;
}
static int csv_error(FILE *out,int code,const char *msg){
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
    const char *message=code==ENOMEM?"{\"error\":\"CSV response allocation or buffer limit exceeded\"}\n":
        code==ENOBUFS?"{\"error\":\"query memory buffer exceeded; reduce CSV rows or projection\"}\n":
        code==EILSEQ?"{\"error\":\"invalid packed CSV record or schema\"}\n":
        code==EIO?"{\"error\":\"CSV storage read failed\"}\n":
        code==ETIMEDOUT?"{\"error\":\"query timed out\"}\n":
        code==E2BIG?"{\"error\":\"CSV selector or key exceeds limit\"}\n":
        code==ENOTSUP?"{\"error\":\"total with format=csv is not supported\"}\n":
        "{\"error\":\"invalid packed CSV request\"}\n";
    size_t n=strlen(message);
    if(fwrite(message,1,n,out)!=n||fflush(out)||ferror(out)){errno=EIO;return -1;}
    errno=code;return -1;
}
static int csv_deadline(CsvCommand *c){
    if(c->options->timeout_ms&&now_ms_coarse()-c->started>=c->options->timeout_ms){
        c->error=ETIMEDOUT;return -1;
    }
    return 0;
}
static size_t csv_available(CsvCommand *c){
    size_t budget=c->options->buffer_budget;
    if(c->bytes>budget||budget-c->bytes<=sizeof(CsvLine)){
        c->error=ENOBUFS;return 0;
    }
    return budget-c->bytes-sizeof(CsvLine);
}
static int csv_add(CsvCommand *c,char *text,size_t n){
    if(!text){c->error=errno?errno:EIO;return -1;}
    size_t available=csv_available(c);
    if(n==SIZE_MAX||n+1>available){free(text);c->error=ENOBUFS;return -1;}
    CsvLine *line=malloc(sizeof(*line));
    if(!line){free(text);c->error=ENOMEM;return -1;}
    *line=(CsvLine){.text=text,.len=n};
    if(c->tail)c->tail->next=line;else c->head=line;
    c->tail=line;c->bytes+=sizeof(*line)+n+1;return 0;
}
static int csv_finish(CsvCommand *c,FILE *out){
    if(c->error){int code=c->error;char msg[128];memcpy(msg,c->msg,sizeof(msg));
        csv_lines_free(c);return csv_error(out,code,msg);}
    for(CsvLine *p=c->head;p;p=p->next){
        if(fwrite(p->text,1,p->len,out)!=p->len||ferror(out)){csv_lines_free(c);errno=EIO;return -1;}
    }
    csv_lines_free(c);if(fflush(out)||ferror(out)){errno=EIO;return -1;}return 0;
}
static int csv_start(CsvCommand *c,const FieldSchema *fs,
    const PackedCsvOptions *options,FILE *out){
    memset(c,0,sizeof(*c));
    if(!out||!fs||!fs->ts||!fs->ts->packed.nfields||!options){c->error=EINVAL;return -1;}
    c->fs=fs;c->options=options;c->started=now_ms_coarse();
    size_t budget=csv_available(c),n=0;if(!budget)return -1;
    size_t selector=options->fields?strnlen(options->fields,MAX_LINE)+1:0;
    if(selector>MAX_LINE||selector>=budget){c->error=ENOBUFS;return -1;}
    budget-=selector;
    char *text=typed_packed_csv_header(fs->ts,options->fields,options->delimiter,budget,&n);
    return csv_add(c,text,n);
}
static int csv_record(CsvCommand *c,const void *value,size_t vlen,uint8_t hdr2,
    const char *wire,size_t wire_len){
    if(csv_deadline(c))return -1;
    size_t budget=csv_available(c),n=0;if(!budget)return -1;
    budget=typed_packed_render_allowance(c->fs->ts,value,vlen,hdr2,c->options->fields,budget);
    if(!budget){c->error=errno?errno:ENOBUFS;return -1;}
    char *text=typed_packed_csv_row(c->fs->ts,value,vlen,hdr2,wire,wire_len,
        c->options->fields,c->options->delimiter,budget,&n);
    return csv_add(c,text,n);
}
static int csv_fetch_record(const uint8_t hash[16],const void *key,size_t klen,
    const void *value,size_t vlen,uint8_t hdr2,void *ptr){
    (void)hash;CsvCommand *c=ptr;
    if(csv_deadline(c))return 1;
    if(!klen||klen>MAX_KEY_CEILING){c->error=EILSEQ;return 1;}
    char wire[MAX_KEY_CEILING+1];
    const Schema *sc=c->fs->auto_key==AK_NONE?NULL:&c->fs->auto_key_schema_snapshot;
    int len=format_wire_key(sc,key,klen,wire,sizeof(wire));
    if(len<0){c->error=EILSEQ;return 1;}
    if(csv_record(c,value,vlen,hdr2,wire,(size_t)len))return 1;
    c->count++;return c->count>=c->limit;
}
int packed_csv_fetch(SlotcaskDb *db,const FieldSchema *fs,int offset,int limit,
    const char *cursor,int want_total,const PackedCsvOptions *options,FILE *out){
    CsvCommand c;
    if(csv_start(&c,fs,options,out))return csv_finish(&c,out);
    if(!db){c.error=EIO;return csv_finish(&c,out);}
    if(limit<=0){c.error=EINVAL;return csv_finish(&c,out);}
    if(cursor){
        c.error=EINVAL;
        snprintf(c.msg,sizeof(c.msg),"cursor cannot be combined with format csv");
        return csv_finish(&c,out);
    }
    if(want_total){c.error=ENOTSUP;return csv_finish(&c,out);}
    c.limit=(size_t)limit;
    int64_t skip=offset>0?(int64_t)offset:0;
    SlotcaskCursorPos last;
    int rc=slotcask_walk_live_after_checked(db,NULL,skip,c.limit,
        options->buffer_budget,&c.bytes,csv_fetch_record,&c,&last);
    if(rc<0&&!c.error)c.error=errno==ENOMEM?ENOBUFS:EIO;
    if(rc==1&&!c.error&&c.count!=c.limit)c.error=EIO;
    if(!c.error)csv_deadline(&c);
    return csv_finish(&c,out);
}
