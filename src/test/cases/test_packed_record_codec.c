#include "test_runner.h"
#include "test_assert.h"
#include "packed_record.h"
#include "types.h"
#include "typed_row.h"
#include "typed_index.h"
#include "decimal_order.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>
_Static_assert(PKR_MAX_FIELDS == MAX_FIELDS, "packed field-count contract");

static void numeric_case(const char *decl, const char *text, dec_status expected,
                          const char *render) {
    PkrField f; memset(&f, 0, sizeof(f));
    dec_status st = pkr_field_parse(decl, &f);
    ASSERT_EQ_INT(st, DEC_OK, "numeric declaration");
    if (st != DEC_OK) return;
    uint8_t bytes[1024]; memset(bytes, 0xA5, sizeof(bytes));
    size_t used = 99; char err[256];
    st = pkr_numeric_encode(&f, text, strlen(text), bytes, sizeof(bytes), &used,
                             err, sizeof(err));
    ASSERT_EQ_INT(st, expected, "exact numeric encoding status");
    if (st != DEC_OK) {
        ASSERT_EQ_INT(used, 0, "numeric failure clears length");
        ASSERT_EQ_INT(bytes[0], 0xA5, "numeric failure preserves buffer");
        return;
    }
    dec_t d; dec_init(&d); char out[2048]; size_t outn = 0;
    st = dec_unpack(bytes, used, &d);
    ASSERT_EQ_INT(st, DEC_OK, "numeric payload independently decodes");
    if (st == DEC_OK) {
        ASSERT_EQ_INT(dec_to_text(&d, out, sizeof(out), &outn), DEC_OK,
                      "numeric renders");
        ASSERT_EQ_STR(out, render, "exact numeric text");
    }
    dec_free(&d);
}
static void declarations(void) {
    const char *valid[] = {"varchar", "varchar:1", "varchar:1000000",
        "varchar:1000001", "varchar:4194304", "numeric", "numeric:26,10",
        "numeric:3,5", "numeric:4,-2", "numeric:1000,-1000", "currency",
        "numeric:1,+2", "numeric:00000000000000000001"};
    for (size_t i = 0; i < sizeof(valid)/sizeof(valid[0]); i++) {
        PkrField f; memset(&f, 0xA5, sizeof(f));
        ASSERT_EQ_INT(pkr_field_parse(valid[i], &f), DEC_OK, valid[i]);
    }
    const char *invalid[] = {"", "n:numeric", "varchar:0", "varchar:4194305",
        "varchar:-1", "varchar:12garbage", "numeric:0", "numeric:1001",
        "numeric:1,1001", "numeric:1,-1001", "numeric:1,", "numeric:1,2x",
        "numeric:+1", "numeric:9999999999999999999999999999999999999",
        "varchar:9999999999999999999999999999999999999"};
    for (size_t i = 0; i < sizeof(invalid)/sizeof(invalid[0]); i++) {
        PkrField f; memset(&f, 0xA5, sizeof(f));
        ASSERT_EQ_INT(pkr_field_parse(invalid[i], &f), DEC_ERR_INVALID, invalid[i]);
        ASSERT_EQ_INT(f.kind, 0, "invalid declaration clears metadata");
    }
    PkrField a, b;
    ASSERT_EQ_INT(pkr_field_parse(NULL, &a), DEC_ERR_INVALID, "NULL declaration");
    ASSERT_EQ_INT(pkr_field_parse("numeric", NULL), DEC_ERR_INVALID, "NULL field output");
    ASSERT_EQ_INT(pkr_field_fixed(0, &a), DEC_ERR_INVALID, "zero fixed width");
    ASSERT_EQ_INT(pkr_field_fixed(17, &a), DEC_ERR_INVALID, "oversized fixed width");
    ASSERT_EQ_INT(pkr_field_fixed(4, &a), DEC_OK, "four fixed bytes");
    ASSERT_EQ_INT(pkr_field_parse("numeric", &a), DEC_OK, "bare numeric metadata");
    ASSERT_EQ_INT(a.bare, 1, "bare numeric retained");
    ASSERT_EQ_INT(a.precision, -1, "bare precision marker");
    ASSERT_EQ_INT(a.payload_max, DEC_PAYLOAD_MAX, "bare numeric cap");
    ASSERT_EQ_INT(pkr_field_parse("numeric:1,1000", &a), DEC_OK, "S>P declaration");
    ASSERT_EQ_INT(a.payload_max, 17, "canonical S>P coefficient cap is P digits");
    ASSERT_EQ_INT(pkr_field_parse("numeric:2,-2", &a), DEC_OK, "negative scale");
    ASSERT_EQ_INT(a.payload_max, 17, "negative scale implicit zeros are not coefficient digits");
    ASSERT_EQ_INT(pkr_field_parse("currency", &a), DEC_OK, "currency metadata");
    ASSERT_EQ_INT(a.currency, 1, "currency identity retained");
    ASSERT_EQ_INT(pkr_field_parse("numeric:19,4", &b), DEC_OK, "same numeric contract");
    ASSERT_EQ_INT(b.currency, 0, "explicit numeric identity distinct");
    numeric_case("numeric:26,10", "1234567890123456.1234567890", DEC_OK,
                  "1234567890123456.1234567890");
    numeric_case("numeric:3,1", "1.25", DEC_OK, "1.3");
    numeric_case("numeric:3,1", "-1.25", DEC_OK, "-1.3");
    numeric_case("numeric:3,1", "99.95", DEC_ERR_PRECISION, NULL);
    numeric_case("numeric:3,5", "0.00999", DEC_OK, "0.00999");
    numeric_case("numeric:2,-2", "9949", DEC_OK, "9900");
    numeric_case("numeric:2,-2", "9950", DEC_ERR_PRECISION, NULL);
    numeric_case("currency", "12.34565", DEC_OK, "12.3457");
    numeric_case("numeric", "1.2300", DEC_OK, "1.2300");
    numeric_case("numeric", "1.0e2", DEC_OK, "100");
    numeric_case("numeric", "", DEC_ERR_SYNTAX, NULL);
    numeric_case("numeric", "NaN", DEC_ERR_SYNTAX, NULL);
}
static void mixed_and_capacity(void) {
    uint8_t integer[] = {0,0,0,7}, text[] = {'a','b'}, num[64]; size_t nn = 0;
    PkrField fnum;
    if (pkr_field_parse("numeric", &fnum) != DEC_OK) {
        ASSERT_TRUE(0, "mixed test prerequisite numeric parser"); return;
    }
    ASSERT_EQ_INT(pkr_numeric_encode(&fnum, "1.50", 4, num, sizeof(num), &nn,
                                     NULL, 0), DEC_OK, "mixed numeric payload");
    for (int pos = 0; pos < 3; pos++) {
        PkrField fields[3]; PkrCell cells[3];
        for (int i = 0; i < 3; i++) {
            if (i == pos) {
                pkr_field_fixed(4, &fields[i]);
                cells[i] = (PkrCell){integer,4,0};
            } else if (i == (pos+1)%3) {
                pkr_field_parse("varchar:8", &fields[i]);
                cells[i] = (PkrCell){text,2,0};
            } else { fields[i] = fnum; cells[i] = (PkrCell){num,nn,0}; }
        }
        PkrSchema s; dec_status st = pkr_schema_build(fields,3,&s);
        ASSERT_EQ_INT(st,DEC_OK,"mixed schema"); if (st != DEC_OK) continue;
        size_t need = 0; st = pkr_measure(&s,cells,3,&need);
        ASSERT_EQ_INT(st,DEC_OK,"measure mixed"); if (st != DEC_OK) continue;
        ASSERT_EQ_INT(need,2+4+8+8+2+nn,"actual includes only real payloads");
        uint8_t *out = malloc(need+16); ASSERT_NOT_NULL(out,"exact capacity plus canary");
        if (!out) continue;
        memset(out,0xA5,need+16); size_t used = 99;
        ASSERT_EQ_INT(pkr_compose(&s,cells,3,out,need-1,&used),DEC_ERR_TRUNCATED,
                      "one byte short");
        ASSERT_EQ_INT(used,0,"short failure length");
        int intact=1;for(size_t k=0;k<need+16;k++)if(out[k]!=0xA5)intact=0;
        ASSERT_TRUE(intact,"failed composition did not write");
        st=pkr_compose(&s,cells,3,out,need,&used);
        ASSERT_EQ_INT(st,DEC_OK,"actual capacity accepted below schema maximum");
        ASSERT_EQ_INT(used,need,"stored length exact");
        int canary=1;for(size_t k=need;k<need+16;k++)if(out[k]!=0xA5)canary=0;
        ASSERT_TRUE(canary,"no write after actual capacity");
        PkrView v;
        ASSERT_EQ_INT(pkr_view(&s,out,used,PKR_FLAGS,&v),DEC_OK,"composed view");
        for(size_t i=0;i<3;i++) {
            PkrSpan sp; st=pkr_span(&v,i,&sp);
            ASSERT_EQ_INT(st,DEC_OK,"mixed span");
            ASSERT_EQ_INT(sp.state,PKR_PRESENT,"mixed present");
            ASSERT_EQ_INT(sp.len,cells[i].len,"span length");
            if(st==DEC_OK&&sp.data&&sp.len==cells[i].len)
                ASSERT_EQ_INT(memcmp(sp.data,cells[i].data,sp.len),0,"exact bytes incl fixed int 7");
        }
        free(out);
    }
}
static void validation(void) {
    PkrField fields[2];pkr_field_parse("varchar:8",&fields[0]);
    pkr_field_parse("varchar:8",&fields[1]);PkrSchema s;
    if(pkr_schema_build(fields,2,&s)!=DEC_OK){ASSERT_TRUE(0,"view prerequisite");return;}
    const uint8_t a[]="abcd",b[]="wxyz";
    PkrCell cells[2]={{a,4,0},{b,4,0}};uint8_t good[64],bad[64];size_t used=0;
    dec_status st=pkr_compose(&s,cells,2,good,sizeof(good),&used);
    ASSERT_EQ_INT(st,DEC_OK,"validation seed");if(st!=DEC_OK)return;
    for(int test=0;test<12;test++) {
        memcpy(bad,good,used);uint8_t *d=bad+s.prefix;size_t n=used;
        switch(test) {
        case 0:d[3]=4;break;                /* inside directory */
        case 1:d[7]=5;break;                /* overlap */
        case 2:d[11]=21;break;              /* gap */
        case 3:d[3]=20;d[11]=16;break;      /* reverse order */
        case 4:d[0]=d[1]=d[2]=d[3]=255;break;
        case 5:d[7]=9;break;                /* field cap */
        case 6:d[3]=0;break;
        case 7:d[7]=0;break;                /* nonzero off, zero len */
        case 8:bad[1]|=1;break;             /* NULL with live payload */
        case 9:bad[0]=0;break;
        case 10:bad[1]|=0x80;break;         /* noncanonical bitmap padding */
        default:bad[n++]=0;break;           /* trailing bytes */
        }
        PkrView v;memset(&v,0xA5,sizeof(v));
        ASSERT_EQ_INT(pkr_view(&s,bad,n,PKR_FLAGS,&v),DEC_ERR_PAYLOAD,
                      "malformed record rejected");
        ASSERT_TRUE(!v.schema&&!v.value&&!v.len,"failed view cleared");
    }
    uint8_t flags[]={0,1,2,0xFF};
    for(size_t i=0;i<sizeof(flags);i++) {
        PkrView v;ASSERT_EQ_INT(pkr_view(&s,good,used,flags[i],&v),DEC_ERR_PAYLOAD,
                                "incompatible generation rejected");
    }
    PkrView v;ASSERT_EQ_INT(pkr_view(&s,good,used-1,PKR_FLAGS,&v),DEC_ERR_PAYLOAD,
                            "truncation rejected");
    size_t n=0;
    PkrCell alias[2]={{good+18,4,0},{b,4,0}};
    ASSERT_EQ_INT(pkr_compose(&s,alias,2,good,sizeof(good),&n),DEC_ERR_INVALID,
                  "overlapping output and payload rejected");
    cells[0]=(PkrCell){NULL,0,1};cells[1]=(PkrCell){NULL,0,0};
    ASSERT_EQ_INT(pkr_compose(&s,cells,2,good,sizeof(good),&used),DEC_OK,
                  "NULL and empty compose");
    ASSERT_EQ_INT(pkr_view(&s,good,used,PKR_FLAGS,&v),DEC_OK,"NULL/empty view");
    PkrSpan sp;
    ASSERT_EQ_INT(pkr_span(&v,0,&sp),DEC_OK,"NULL span");
    ASSERT_TRUE(sp.state==PKR_NULL&&!sp.data&&!sp.len,"NULL distinct");
    ASSERT_EQ_INT(pkr_span(&v,1,&sp),DEC_OK,"empty span");
    ASSERT_TRUE(sp.state==PKR_PRESENT&&sp.data&&sp.len==0,"empty present non-NULL pointer");
    ASSERT_EQ_INT(pkr_span(&v,2,&sp),DEC_ERR_INVALID,"bad index");
    ASSERT_EQ_INT(sp.state,PKR_INVALID,"failed span clear");
    s.fields[0].offset++;
    ASSERT_EQ_INT(pkr_measure(&s,cells,2,&used),DEC_ERR_INVALID,"tampered schema rejected");
}
static void numeric_cells(void) {
    PkrField f;PkrSchema s;uint8_t pay[64],record[128];size_t n=0,used=0;
    if(pkr_field_parse("numeric",&f)!=DEC_OK||pkr_schema_build(&f,1,&s)!=DEC_OK){
        ASSERT_TRUE(0,"numeric cell prerequisite");return;
    }
    ASSERT_EQ_INT(pkr_numeric_encode(&f,"0",1,pay,sizeof(pay),&n,NULL,0),DEC_OK,"zero encodes");
    ASSERT_EQ_INT(n,16,"numeric zero has header");
    PkrCell c={pay,n,0};
    ASSERT_EQ_INT(pkr_compose(&s,&c,1,record,sizeof(record),&used),DEC_OK,"zero compose");
    PkrView v;ASSERT_EQ_INT(pkr_view(&s,record,used,PKR_FLAGS,&v),DEC_OK,"zero view");
    PkrSpan sp;ASSERT_EQ_INT(pkr_span(&v,0,&sp),DEC_OK,"zero span");
    ASSERT_TRUE(sp.state==PKR_PRESENT&&sp.len==16,"zero not NULL or empty");
    c=(PkrCell){NULL,0,0};
    ASSERT_EQ_INT(pkr_measure(&s,&c,1,&used),DEC_ERR_PAYLOAD,"empty numeric payload rejected");
    pay[0]=99;c=(PkrCell){pay,n,0};
    ASSERT_EQ_INT(pkr_measure(&s,&c,1,&used),DEC_ERR_PAYLOAD,"invalid numeric rejected in sizing");
    ASSERT_EQ_INT(pkr_numeric_encode(&f,"1.25",4,pay,sizeof(pay),&n,NULL,0),DEC_OK,"bare1.25");
    ASSERT_EQ_INT(pkr_field_parse("numeric:3,1",&f),DEC_OK,"constrained cell schema");
    ASSERT_EQ_INT(pkr_schema_build(&f,1,&s),DEC_OK,"constrained schema");c=(PkrCell){pay,n,0};
    ASSERT_EQ_INT(pkr_measure(&s,&c,1,&used),DEC_ERR_PAYLOAD,"non-assigned constrained payload rejected");
}
static void largest_numeric(void) {
    PkrField f;PkrSchema schema;
    if(pkr_field_parse("numeric",&f)!=DEC_OK||pkr_schema_build(&f,1,&schema)!=DEC_OK){
        ASSERT_TRUE(0,"largest numeric prerequisite");return;
    }
    size_t chars=DEC_MAX_INT_DIGITS+1+DEC_MAX_FRAC_DIGITS;
    char *text=malloc(chars+1);uint8_t *payload=malloc(DEC_PAYLOAD_MAX);
    ASSERT_NOT_NULL(text,"147455-digit input");ASSERT_NOT_NULL(payload,"73744-byte payload");
    if(!text||!payload){free(text);free(payload);return;}
    memset(text,'9',chars);text[DEC_MAX_INT_DIGITS]='.';text[chars]='\0';size_t n=0;
    dec_status st=pkr_numeric_encode(&f,text,chars,payload,DEC_PAYLOAD_MAX,&n,NULL,0);
    ASSERT_EQ_INT(st,DEC_OK,"entire agreed numeric domain");
    ASSERT_EQ_INT(n,DEC_PAYLOAD_MAX,"max numeric payload exact");
    if(st==DEC_OK){PkrCell c={payload,n,0};size_t need=0;
        ASSERT_EQ_INT(pkr_measure(&schema,&c,1,&need),DEC_OK,"max numeric sizing");
        uint8_t *record=malloc(need);ASSERT_NOT_NULL(record,"max numeric actual row");
        if(record){size_t used=0;ASSERT_EQ_INT(pkr_compose(&schema,&c,1,record,need,&used),DEC_OK,
                                             "max numeric compose");
            PkrView v;ASSERT_EQ_INT(pkr_view(&schema,record,used,PKR_FLAGS,&v),DEC_OK,
                                    "max numeric validated view");
            free(record);}}
    free(payload);free(text);
}
static void maxima(void) {
    PkrField fields[PKR_MAX_FIELDS];PkrSchema s;PkrCell cells[PKR_MAX_FIELDS];
    PkrField f;if(pkr_field_parse("varchar",&f)!=DEC_OK){ASSERT_TRUE(0,"max prerequisite");return;}
    for(size_t i=0;i<PKR_MAX_FIELDS;i++){fields[i]=f;cells[i]=(PkrCell){NULL,0,1};}
    ASSERT_EQ_INT(pkr_schema_build(fields,PKR_MAX_FIELDS,&s),DEC_OK,"256 varchar schema");
    ASSERT_EQ_INT(s.maximum,1073743905,"4MiB maximum value bound");
    size_t slot=0;ASSERT_EQ_INT(pkr_slot_bound(&s,1024,&slot),DEC_OK,"maximum slot bound");
    ASSERT_EQ_INT(slot,1073744960,"maximum aligned slot");
    cells[127]=(PkrCell){(const uint8_t*)"tiny",4,0};size_t used=0;
    ASSERT_EQ_INT(pkr_measure(&s,cells,PKR_MAX_FIELDS,&used),DEC_OK,"maximum schema tiny measure");
    ASSERT_EQ_INT(used,2085,"small row no padding to maximum");
    uint8_t *out=malloc(used+1);ASSERT_NOT_NULL(out,"allocate actual2085 not1GiB");
    if(out){out[used]=0xA5;size_t n=0;
        ASSERT_EQ_INT(pkr_compose(&s,cells,PKR_MAX_FIELDS,out,used,&n),DEC_OK,"max schema exact output");
        ASSERT_EQ_INT(out[used],0xA5,"maxschema canary");
        PkrView v;ASSERT_EQ_INT(pkr_view(&s,out,n,PKR_FLAGS,&v),DEC_OK,"maxschema validates");free(out);}
    size_t bytes=0;
    ASSERT_EQ_INT(pkr_record_fits(&s,used,1,4096,&bytes),DEC_OK,"tiny record fits segment");
    ASSERT_EQ_INT(pkr_record_fits(&s,s.maximum,1024,128u*1024u*1024u,&bytes),DEC_ERR_RANGE,
                  "maximum theoretical row exceeds segment");
    ASSERT_EQ_INT(bytes,0,"segment rejection clears size");
    ASSERT_EQ_INT(pkr_record_fits(&s,used,1,32,&bytes),DEC_ERR_RANGE,"actual capacity gate");
    ASSERT_EQ_INT(pkr_slot_bound(&s,SIZE_MAX,&bytes),DEC_ERR_RANGE,"key overflow rejected");
    pkr_field_parse("numeric",&f);for(size_t i=0;i<PKR_MAX_FIELDS;i++)fields[i]=f;
    ASSERT_EQ_INT(pkr_schema_build(fields,PKR_MAX_FIELDS,&s),DEC_OK,"maxnumeric schema");
    ASSERT_EQ_INT(s.maximum,18880545,"maxnumeric bound");
    ASSERT_EQ_INT(pkr_slot_bound(&s,1024,&bytes),DEC_OK,"maxnumeric slot");
    ASSERT_EQ_INT(bytes,18881600,"maxnumeric aligned slot");
    ASSERT_EQ_INT(pkr_schema_build(fields,0,&s),DEC_ERR_INVALID,"zero fields rejected");
    ASSERT_EQ_INT(s.nfields,0,"failed schema cleared");
    ASSERT_EQ_INT(pkr_schema_build(fields,PKR_MAX_FIELDS+1,&s),DEC_ERR_INVALID,"too many fields");
}
static void numeric_fast_reference(void) {
    const char *decls[] = {"numeric:9,2","numeric:18,4","numeric:19,0",
                           "numeric:38,10","numeric","numeric:3,1","currency"};
    const char *texts[] = {"0","-0","0.00","1.25","-1.25","1.005","-1.005",
        "0.005","-0.005","12.34567","1.0e2","0.000",
        "99999999999999999999999999999999999999",
        "99999999999999999999999999999999999999.5",
        "-12345678901234567890123456789012345678.9012345678",
        "123456789012345678901234567890.1234567890"};
    for (size_t di = 0; di < sizeof(decls)/sizeof(decls[0]); di++) {
        PkrField f; memset(&f, 0, sizeof(f));
        ASSERT_EQ_INT(pkr_field_parse(decls[di], &f), DEC_OK, "fast-reference field");
        for (size_t ti = 0; ti < sizeof(texts)/sizeof(texts[0]); ti++) {
            const char *text = texts[ti];
            size_t tlen = strlen(text);
            uint8_t fast[128], ref[128]; size_t fn = 0, rn = 0;
            char err[256];
            dec_status fs = pkr_numeric_encode(&f, text, tlen,
                                               fast, sizeof fast, &fn,
                                               err, sizeof err);
            dec_t parsed, rounded;
            uint16_t pb[DEC_INLINE_LIMBS], rb[DEC_INLINE_LIMBS];
            dec_init_buf(&parsed, pb, DEC_INLINE_LIMBS);
            dec_init_buf(&rounded, rb, DEC_INLINE_LIMBS);
            dec_status rs = dec_parse(text, tlen, &parsed, NULL, 0);
            const dec_t *value = &parsed;
            if (rs == DEC_OK && !f.bare) {
                rs = dec_apply_precision(&parsed, f.precision, f.scale,
                                         &rounded, NULL, 0);
                value = &rounded;
            }
            if (rs == DEC_OK && dec_payload_len(value) > f.payload_max)
                rs = DEC_ERR_RANGE;
            if (rs == DEC_OK) rs = dec_pack(value, ref, sizeof ref, &rn);
            ASSERT_EQ_INT(fs, rs, "fast numeric status matches reference");
            if (fs == DEC_OK && rs == DEC_OK) {
                ASSERT_EQ_INT(fn, rn, "fast numeric length matches reference");
                ASSERT_TRUE(fn == rn && memcmp(fast, ref, fn) == 0,
                            "fast numeric payload matches reference");
            }
            dec_free(&rounded); dec_free(&parsed);
        }
    }
    /* Over-wide fractional input falls back to dec_parse and is rejected. */
    {
        PkrField f; memset(&f, 0, sizeof(f));
        ASSERT_EQ_INT(pkr_field_parse("numeric:10,2", &f), DEC_OK,
                      "over-wide fraction field");
        size_t frac = (size_t)DEC_MAX_DSCALE + 1;
        char *text = malloc(frac + 3);
        ASSERT_NOT_NULL(text, "over-wide fraction input");
        if (text) {
            text[0] = '0'; text[1] = '.';
            memset(text + 2, '0', frac - 1);
            text[2 + frac - 1] = '1';
            size_t tlen = frac + 2;
            uint8_t out[128]; size_t used = 0; char err[256];
            ASSERT_EQ_INT(pkr_numeric_encode(&f, text, tlen, out, sizeof out,
                                             &used, err, sizeof err),
                          DEC_ERR_RANGE, "bounded numeric refuses >16383 frac digits");
            ASSERT_EQ_INT(used, 0, "rejected over-wide fraction writes nothing");
            free(text);
        }
    }
}

static void numeric_text_and_increment_guards(void) {
    PkrField f; memset(&f, 0, sizeof(f));
    ASSERT_EQ_INT(pkr_field_parse("numeric:10,2", &f), DEC_OK, "increment field");
    uint8_t oldp[64]; size_t oldn = 0;
    ASSERT_EQ_INT(pkr_numeric_encode(&f, "0.00", 4, oldp, sizeof oldp,
                                     &oldn, NULL, 0), DEC_OK,
                  "increment zero payload");
    uint8_t out[64]; size_t used = 0;
    /* A long fraction is outside the fast increment domain and falls back
       instead of overflowing the scaling divisor. */
    {
        char delta[160]; size_t d = 0;
        delta[d++] = '0'; delta[d++] = '.';
        for (int z = 0; z < 80; z++) delta[d++] = '0';
        delta[d++] = '1'; delta[d] = '\0';
        ASSERT_EQ_INT(pkr_numeric_fast_increment(&f, oldp, oldn, delta, d,
                                                 out, sizeof out, &used), 0,
                      "long-fraction increment falls back");
    }
    /* Two signs are outside the fast grammar and fall back. */
    ASSERT_EQ_INT(pkr_numeric_fast_increment(&f, oldp, oldn, "+-5", 3,
                                             out, sizeof out, &used), 0,
                  "double-sign increment falls back");
    ASSERT_EQ_INT(pkr_numeric_fast_increment(&f, oldp, oldn, "-+5", 3,
                                             out, sizeof out, &used), 0,
                  "reverse double-sign increment falls back");
    /* A regular fast increment matches the canonical encoder. */
    {
        uint8_t ten[64], want[64], got[64]; size_t tn = 0, wn = 0, gn = 0;
        ASSERT_EQ_INT(pkr_numeric_encode(&f, "10.00", 5, ten, sizeof ten,
                                         &tn, NULL, 0), DEC_OK, "old 10.00");
        ASSERT_EQ_INT(pkr_numeric_encode(&f, "12.25", 5, want, sizeof want,
                                         &wn, NULL, 0), DEC_OK, "want 12.25");
        ASSERT_EQ_INT(pkr_numeric_fast_increment(&f, ten, tn, "2.25", 4,
                                                 got, sizeof got, &gn), 1,
                      "fast increment handled");
        ASSERT_TRUE(gn == wn && memcmp(got, want, wn) == 0,
                    "fast increment matches reference");
        /* Half-away-from-zero assignment rounding. */
        ASSERT_EQ_INT(pkr_numeric_encode(&f, "0.01", 4, want, sizeof want,
                                         &wn, NULL, 0), DEC_OK, "want 0.01");
        ASSERT_EQ_INT(pkr_numeric_fast_increment(&f, oldp, oldn, "0.005", 5,
                                                 got, sizeof got, &gn), 1,
                      "half increment handled");
        ASSERT_TRUE(gn == wn && memcmp(got, want, wn) == 0,
                    "half increment rounds away from zero");
    }
    /* Direct rendering matches dec_to_text. */
    {
        static const char *vals[] = {"0.00","-12.340","0.00123","100",
                                     "123456789012345678901234567890.1234567890"};
        PkrField bare; memset(&bare, 0, sizeof(bare));
        ASSERT_EQ_INT(pkr_field_parse("numeric", &bare), DEC_OK, "bare render field");
        for (size_t vi = 0; vi < sizeof(vals)/sizeof(vals[0]); vi++) {
            uint8_t pay[64]; size_t pn = 0;
            ASSERT_EQ_INT(pkr_numeric_encode(&bare, vals[vi], strlen(vals[vi]),
                                             pay, sizeof pay, &pn, NULL, 0),
                          DEC_OK, "render payload");
            char fast[512], ref[512]; size_t flen = 0, fn = 0, rlen = 0;
            ASSERT_EQ_INT(dec_payload_text_len(pay, pn, &flen), 0,
                          "direct render length");
            ASSERT_EQ_INT(dec_payload_to_text(pay, pn, fast, sizeof fast, &fn),
                          0, "direct render");
            ASSERT_EQ_INT(fn + 1, flen, "direct render length agrees");
            dec_t d; uint16_t db[DEC_INLINE_LIMBS];
            dec_init_buf(&d, db, DEC_INLINE_LIMBS);
            ASSERT_EQ_INT(dec_unpack(pay, pn, &d), DEC_OK, "render unpack");
            ASSERT_EQ_INT(dec_to_text(&d, ref, sizeof ref, &rlen), DEC_OK,
                          "reference render");
            ASSERT_EQ_STR(fast, ref, "direct render matches dec_to_text");
            dec_free(&d);
        }
    }
    /* A malformed payload whose header scale is below its exponent cannot
       make direct rendering report a short length and then write past it. */
    {
        uint8_t bad[DEC_PAYLOAD_HEADER + 1];
        memset(bad, 0, sizeof bad);
        bad[0] = DEC_PAYLOAD_VERSION;
        bad[1] = DEC_SIGN_POS;
        bad[4] = 0; bad[5] = 0; bad[6] = 0; bad[7] = 1;      /* nd = 1 */
        uint32_t m = (uint32_t)-100;
        bad[8] = (uint8_t)(m >> 24); bad[9] = (uint8_t)(m >> 16);
        bad[10] = (uint8_t)(m >> 8); bad[11] = (uint8_t)m;   /* m = -100 */
        bad[12] = 0; bad[13] = 0; bad[14] = 0; bad[15] = 1;  /* dscale = 1 */
        bad[16] = 0x10;                                      /* digit 1 */
        size_t n = 77;
        ASSERT_EQ_INT(dec_payload_text_len(bad, sizeof bad, &n), -1,
                      "corrupt payload length rejected");
        uint8_t buf[256]; memset(buf, 0xA5, sizeof buf); size_t bn = 99;
        ASSERT_EQ_INT(dec_payload_to_text(bad, sizeof bad, (char *)buf,
                                          sizeof buf, &bn), -1,
                      "corrupt payload render rejected");
        ASSERT_EQ_INT(bn, 0, "failed render clears used");
        int intact = 1;
        for (size_t i = 0; i < sizeof buf; i++)
            if (buf[i] != 0xA5) intact = 0;
        ASSERT_TRUE(intact, "failed render writes nothing");
        /* Too-small capacity is rejected before any output byte is written. */
        uint8_t good[64]; size_t gn = 0;
        ASSERT_EQ_INT(pkr_numeric_encode(&f, "1.25", 4, good, sizeof good,
                                         &gn, NULL, 0), DEC_OK, "good render payload");
        memset(buf, 0xA5, sizeof buf); bn = 99;
        ASSERT_EQ_INT(dec_payload_to_text(good, gn, (char *)buf, 4, &bn), -1,
                      "short output capacity rejected");
        ASSERT_EQ_INT(bn, 0, "short capacity clears used");
        intact = 1;
        for (size_t i = 0; i < sizeof buf; i++)
            if (buf[i] != 0xA5) intact = 0;
        ASSERT_TRUE(intact, "short capacity writes nothing");
    }
}

static void numeric_direct_compare(void) {
    static const char *vals[] = {
        "0", "-0", "0.00", "1", "1.0", "1.00", "1.0001", "-1", "10", "1000",
        "0.1", "0.0001", "0.00001", "-0.00001",
        "123456789012345678901234567890.1234567890",
        "99999999999999999999999999999999999999",
        "-99999999999999999999999999999999999999",
        "1e-4", "1.0e2", "0.00000000000000000000000000000000000001"
    };
    enum { NV = (int)(sizeof(vals)/sizeof(vals[0])) };
    uint8_t pay[NV][64]; size_t pn[NV];
    dec_t dec[NV];
    PkrField f; memset(&f, 0, sizeof(f));
    ASSERT_EQ_INT(pkr_field_parse("numeric", &f), DEC_OK, "compare field");
    for (int i = 0; i < NV; i++) {
        pn[i] = 0;
        ASSERT_EQ_INT(pkr_numeric_encode(&f, vals[i], strlen(vals[i]),
                                         pay[i], sizeof pay[i], &pn[i],
                                         NULL, 0), DEC_OK, "compare payload");
        dec_init(&dec[i]);
        ASSERT_EQ_INT(dec_parse(vals[i], strlen(vals[i]), &dec[i], NULL, 0),
                      DEC_OK, "compare dec parse");
    }
    for (int i = 0; i < NV; i++) {
        for (int j = 0; j < NV; j++) {
            int want = dec_cmp(&dec[i], &dec[j]);
            int cmp = 99;
            ASSERT_EQ_INT(dec_cmp_packed_packed(pay[i], pn[i], pay[j], pn[j], &cmp),
                          DEC_OK, "packed/packed compare status");
            ASSERT_EQ_INT(cmp, want, "packed/packed compare order");
            cmp = 99;
            ASSERT_EQ_INT(dec_cmp_packed_dec(pay[i], pn[i], &dec[j], &cmp),
                          DEC_OK, "packed/dec compare status");
            ASSERT_EQ_INT(cmp, want, "packed/dec compare order");
        }
    }
    for (int i = 0; i < NV; i++) dec_free(&dec[i]);
    int cmp = 99;
    uint8_t bad[64]; memcpy(bad, pay[3], pn[3]); bad[0] = 99; bad[1] = 0;
    uint8_t badp[64]; memcpy(badp, pay[3], pn[3]);
    ASSERT_TRUE(dec_cmp_packed_packed(bad, pn[3], pay[0], pn[0], &cmp) != DEC_OK,
                "packed/packed rejects malformed payload");
    ASSERT_EQ_INT(cmp, 0, "packed/packed failure resets cmp");
    cmp = 99;
    ASSERT_TRUE(dec_cmp_packed_packed(badp, pn[3] - 1, pay[0], pn[0], &cmp) != DEC_OK,
                "packed/packed rejects truncated payload");
    ASSERT_EQ_INT(cmp, 0, "packed/packed truncation resets cmp");
    dec_t zero; dec_init(&zero);
    ASSERT_EQ_INT(dec_cmp_packed_dec(bad, pn[3], &zero, &cmp), DEC_ERR_PAYLOAD,
                  "packed/dec rejects malformed payload");
    ASSERT_EQ_INT(cmp, 0, "packed/dec failure resets cmp");
    dec_free(&zero);
}

/* Long coefficients, a corrupt right operand, and a key past 20 limbs. */
static void numeric_direct_compare_long(void) {
    static const char *a = "1234567890123456789012345678901234567890123456781";
    static const char *b = "1234567890123456789012345678901234567890123456782";
    PkrField f; memset(&f, 0, sizeof(f));
    ASSERT_EQ_INT(pkr_field_parse("numeric", &f), DEC_OK, "long compare field");
    uint8_t pa[128], pb[128]; size_t an = 0, bn = 0;
    ASSERT_EQ_INT(pkr_numeric_encode(&f, a, strlen(a), pa, sizeof pa, &an, NULL, 0),
                  DEC_OK, "long a");
    ASSERT_EQ_INT(pkr_numeric_encode(&f, b, strlen(b), pb, sizeof pb, &bn, NULL, 0),
                  DEC_OK, "long b");
    int cmp = 0;
    ASSERT_EQ_INT(dec_cmp_packed_packed(pa, an, pb, bn, &cmp), DEC_OK, "long status");
    ASSERT_EQ_INT(cmp, -1, "differ only in the last digit");
    dec_t d; dec_init(&d);
    ASSERT_EQ_INT(dec_parse(b, strlen(b), &d, NULL, 0), DEC_OK, "long parse");
    ASSERT_EQ_INT(dec_cmp_packed_dec(pa, an, &d, &cmp), DEC_OK, "long dec status");
    ASSERT_EQ_INT(cmp, -1, "differ only in the last digit (dec)");
    dec_free(&d);
    pb[0] = 99;
    ASSERT_EQ_INT(dec_cmp_packed_packed(pa, an, pb, bn, &cmp), DEC_ERR_PAYLOAD,
                  "corrupt right operand rejected");

    char big[201]; memset(big, '7', 200); big[200] = 0;
    uint8_t pay[256], want[256], got[256]; size_t pn = 0, wn = 0, gn = 0;
    ASSERT_EQ_INT(pkr_numeric_encode(&f, big, 200, pay, sizeof pay, &pn, NULL, 0),
                  DEC_OK, "200 digit payload");
    dec_t u; dec_init(&u);
    ASSERT_EQ_INT(dec_unpack(pay, pn, &u), DEC_OK, "200 digit unpack");
    ASSERT_EQ_INT(decimal_order_into(&u, want, sizeof want, &wn), 0, "reference key");
    ASSERT_EQ_INT(decimal_order_packed_into(pay, pn, got, sizeof got, &gn), 0,
                  "200 digit order key");
    ASSERT_TRUE(wn == gn && memcmp(want, got, wn) == 0, "200 digit key matches");
    dec_free(&u);
}

/* The bulk single-pass key writer against the string-spec encoders, on both
   sides of the 544-byte key limit. */
static void view_key_matches_record_key(void) {
    const char *types[2] = { "varchar:2000", "int" };
    TypedSchema *ts = calloc(1, sizeof *ts);
    ASSERT_NOT_NULL(ts, "view key schema");
    if (!ts) return;
    ts->typed = 1; ts->nfields = 2;
    parse_field_type(types[0], &ts->fields[0]);
    parse_field_type(types[1], &ts->fields[1]);
    for (int i = 0; i < 2; i++) {
        snprintf(ts->fields[i].name, 256, "f%d", i); ts->fields[i].name_len = 2;
    }
    ASSERT_EQ_INT(typed_schema_bind_packed(ts, types, 2, NULL, 0), 0, "view key bind");
    static const int lens[] = { 1, 100, 538, 539, 540, 541, 542, 543, 544, 545, 700 };
    static const char *specs[] = { "f0", "f0+f1", "f1+f0" };
    for (size_t l = 0; l < sizeof lens / sizeof *lens; l++) {
        char text[800], json[900];
        memset(text, 'x', (size_t)lens[l]); text[lens[l]] = 0;
        snprintf(json, sizeof json, "{\"f0\":\"%s\",\"f1\":7}", text);
        uint8_t *value = NULL; size_t n = 0;
        ASSERT_EQ_INT(typed_encode_alloc(ts, json, 0, NULL, NULL, &value, &n, NULL, 0),
                      0, "view key encode");
        TypedRowView view;
        ASSERT_EQ_INT(typed_row_open(ts, value, n, PKR_FLAGS, &view), 0, "view key open");
        for (size_t s = 0; s < 3; s++) {
            TypedIndexSpec spec;
            typed_index_spec_resolve(ts, specs[s], &spec);
            ASSERT_TRUE(spec.ok, "spec resolves");
            for (int old_rule = 0; old_rule < 2; old_rule++) {
                uint8_t ref[544], got[544]; size_t rn = 0, gn = 0, mn = 0;
                errno = 0;
                int want = (old_rule ? typed_index_old_record_key_into
                                     : typed_index_record_key_into)(
                    ts, value, n, PKR_FLAGS, specs[s], ref, sizeof ref, &rn);
                int want_errno = errno;
                errno = 0;
                int rc = typed_index_view_key_into(ts, &view, &spec, old_rule,
                                                   got, sizeof got, &gn);
                int got_errno = errno;
                /* bulk maps a full NEW-key buffer to E2BIG */
                if (want < 0 && want_errno == ENOBUFS && !old_rule) want_errno = E2BIG;
                ASSERT_EQ_INT(rc, want, "view key result");
                if (rc < 0) ASSERT_EQ_INT(got_errno, want_errno, "view key errno");
                if (rc == 1)
                    ASSERT_TRUE(gn == rn && memcmp(got, ref, rn) == 0,
                                "view key bytes");
                errno = 0;
                int m = typed_index_view_key_into(ts, &view, &spec, old_rule,
                                                  NULL, 0, &mn);
                ASSERT_EQ_INT(m, want, "view key measure result");
                if (m == 1) ASSERT_EQ_INT(mn, rn, "view key measured length");
            }
        }
        free(value);
    }
    free(ts);
}

static int test_packed_record_codec_run(void) {
    declarations();mixed_and_capacity();validation();numeric_cells();largest_numeric();maxima();
    numeric_fast_reference();numeric_text_and_increment_guards();
    numeric_direct_compare();
    numeric_direct_compare_long();
    view_key_matches_record_key();
    return t_ctx->failed ? 1 : 0;
}
TEST_REGISTER("test-packed-record-codec",test_packed_record_codec_run)
