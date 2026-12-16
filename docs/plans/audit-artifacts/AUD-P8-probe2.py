# AUD Phase 3 slice 8, probe 2: semantic model check (python reference), order_by, offset/limit, fields, formats.
#   python3 AUD-P8-probe2.py > AUD-P8-probe2.out
import re,os,json
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P8-probe1.py")).read()
src=src.split("cases=[]")[0].replace("/s8/p1/","/s8/p2/").replace("PORT=48431","PORT=48432")
exec(src)
from decimal import Decimal
def val(k,f): return recs[k].get(f)
def mdl(f,op,v,v2=None):
    out=set()
    for k in recs:
        x=val(k,f)
        if x is None:
            if op=="nexists": out.add(k)
            continue
        if op=="exists": out.add(k); continue
        if op=="nexists": continue
        if f in("n",): y=int(v); z=x
        elif f=="d": y=float(v); z=x
        elif f=="m": y=Decimal(v); z=Decimal(x)
        elif f=="dt": y=int(v); z=x
        else: y=v; z=x
        if op=="eq": r=z==y
        elif op=="neq": r=z!=y
        elif op=="lt": r=z<y
        elif op=="gt": r=z>y
        elif op=="lte": r=z<=y
        elif op=="gte": r=z>=y
        elif op=="starts": r=z.startswith(y)
        elif op=="ends": r=z.endswith(y)
        elif op=="contains": r=y in z
        elif op=="not_contains": r=y not in z
        elif op=="icontains": r=y.lower() in z.lower()
        elif op=="istarts": r=z.lower().startswith(y.lower())
        elif op=="iends": r=z.lower().endswith(y.lower())
        elif op in("like","not_like","ilike","not_ilike"):
            pat="".join(".*" if c in "%*" else ("." if False else re.escape(c)) for c in y)
            fl=re.I if "ilike" in op else 0
            m=re.fullmatch(pat,z,fl|re.S) is not None
            r= (not m) if op.startswith("not_") else m
        elif op=="between": r=y<=z<=type(z)(v2) if f in("n","dt") else (y<=z<=(float(v2) if f=="d" else (Decimal(v2) if f=="m" else v2)))
        elif op=="len_eq": r=len(z.encode())==int(v)
        elif op=="len_lt": r=len(z.encode())<int(v)
        elif op=="len_gt": r=len(z.encode())>int(v)
        elif op=="len_lte": r=len(z.encode())<=int(v)
        elif op=="len_gte": r=len(z.encode())>=int(v)
        elif op=="len_neq": r=len(z.encode())!=int(v)
        if r: out.add(k)
    return out
bad=0;tot=0
def chk(f,op,v,v2=None):
    global bad,tot
    c={"field":f,"op":op}
    if v is not None: c["value"]=v
    if v2 is not None: c["value2"]=v2
    exp=sorted(mdl(f,op,v,v2)); got=keys("ix",[c]); got2=keys("nx",[c]); tot+=1
    if got!=exp or got2!=exp:
        bad+=1; print("MODEL-MISMATCH",json.dumps(c),"expected",len(exp),"ix",(got if isinstance(got,str) else len(got)),"nx",(got2 if isinstance(got2,str) else len(got2)))
        if isinstance(got,list): print("   ix-extra",sorted(set(got)-set(exp))[:4],"ix-missing",sorted(set(exp)-set(got))[:4])
for op in["eq","neq","lt","gt","lte","gte"]:
    for v in["0","-1","10","3"]: chk("n",op,v)
    for v in["0.5","1.0","-1.5"]: chk("d",op,v)
    for v in["1.50","-3.25","10"]: chk("m",op,v)
    for v in["20240229","20200101"]: chk("dt",op,v)
    for v in["alpha","zed","a%b"]: chk("s",op,v)
for op in["starts","ends","contains","not_contains","icontains","istarts","iends","like","not_like","ilike","not_ilike"]:
    for v in["al","ha","a","Z","a%b","al%","%ha","%l%","a*b","é"]: chk("s",op,v)
for op in["len_eq","len_neq","len_lt","len_gt","len_lte","len_gte"]:
    for v in["0","1","2","5"]: chk("s",op,v)
for f in("s","n","d","b","e","dt","m","t"):
    chk(f,"exists",None); chk(f,"nexists",None)
chk("n","between","0","10"); chk("s","between","a","c"); chk("m","between","0","10"); chk("dt","between","20200101","20261231"); chk("d","between","0","2")
print("model cases",tot,"mismatch",bad)
# ---- order_by / offset / limit / fields / formats ----
def find(o,**kw):
    r={"mode":"find","dir":"a","object":o,"criteria":[]}; r.update(kw); return J(r)
def ks(r): return [x["key"] for x in r] if isinstance(r,list) else r
for ob in ("n","d","s","m","dt","e","b"):
    for o in ("ix","nx"):
        for od in ("asc","desc"):
            r=find(o,order_by=ob,order=od,limit=1000)
            if not isinstance(r,list): print("ORDER-ERR",o,ob,od,str(r)[:100]); continue
            vals=[x["value"].get(ob) for x in r]
            nn=[v for v in vals if v is not None]
            def num(v): return v
            srt=sorted(nn,key=(lambda v:Decimal(v)) if ob=="m" else (lambda v:v)); 
            if ob=="e": srt=sorted(nn,key=["red","green","blue"].index)
            if od=="desc": srt=srt[::-1]
            if ob=="m": nn2=[Decimal(v) for v in nn]; srt2=[Decimal(v) for v in srt]; good=(nn2==srt2)
            else: good=(nn==srt)
            nulls_pos=[i for i,v in enumerate(vals) if v is None]
            tail=(nulls_pos==list(range(len(vals)-len(nulls_pos),len(vals)))) if od=="asc" else (nulls_pos==list(range(len(nulls_pos))))
            print("ORDER %s %-2s %-4s sorted=%s nulls_ok=%s n=%d"%(o,ob,od,good,tail,len(r)))
# offset/limit
allk=ks(find("nx",order_by="n",limit=1000))
print("order_by n total",len(allk),"unique",len(set(allk)))
for off,lim in[(0,5),(5,5),(295,10),(300,5),(1000,5),(0,0),(0,1),(299,1)]:
    r=ks(find("nx",order_by="n",offset=off,limit=lim))
    print("offset=%d limit=%d -> %s"%(off,lim,(len(r),) if isinstance(r,list) else r), "match_slice" if isinstance(r,list) and r==allk[off:off+lim] else "DIFF")
for bad_p in [{"offset":-1},{"offset":"abc"},{"limit":-1},{"limit":"x"},{"limit":"5"},{"offset":"2","limit":"3"},{"limit":99999999999},{"offset":3000000000,"limit":5},{"limit":1.5},{"limit":None},{"offset":True},{"limit":[1]}]:
    r=find("nx",**bad_p); print("param",json.dumps(bad_p),"->",(len(r) if isinstance(r,list) else str(r)[:90]))
# unordered paging: union of pages == full, no dup
pg=[];off=0
while True:
    r=ks(find("ix",offset=off,limit=37)); 
    if not isinstance(r,list) or not r: break
    pg+=r; off+=37
print("unordered paging: pages",len(pg),"unique",len(set(pg)),"== all",sorted(set(pg))==sorted(recs))
for o in("ix","nx"):
    pg=[];off=0
    while True:
        r=ks(find(o,order_by="n",offset=off,limit=41))
        if not isinstance(r,list) or not r: break
        pg+=r; off+=41
    print("ordered paging",o,len(pg),len(set(pg)))
# fields
for fl in ["s","s,n",["s","n"],"nosuch","s,nosuch","",[],"key","n,n","S"]:
    r=find("nx",fields=fl,limit=2); print("fields",json.dumps(fl),"->",json.dumps(r)[:160])
# formats
for fm in ["rows","dict","csv","json","xml","",None,5]:
    r=q({"mode":"find","dir":"a","object":"nx","criteria":[{"field":"n","op":"eq","value":"0"}],"limit":2,"format":fm,"fields":"s,n"}); print("format",fm,"->",r[:170].replace("\n","\\n"))
r=q({"mode":"find","dir":"a","object":"nx","criteria":[],"limit":3,"format":"csv","delimiter":"|","fields":"s,t"}); print("csv pipe ->",r.replace("\n","\\n")[:200])
r=q({"mode":"find","dir":"a","object":"nx","criteria":[],"limit":3,"format":"csv","delimiter":"ab"}); print("csv delim 'ab' ->",r[:100].replace("\n","\\n"))
# excludedKeys
ex=ks(find("nx",excludedKeys="k000,k001",limit=1000)); print("excludedKeys",len(ex),"has k000",("k000" in ex))
ex=ks(find("nx",excludedKeys=["k000","k001"],limit=1000)); print("excludedKeys arr",len(ex))
# count vs find consistency for empty criteria with limit
print("count empty",q({"mode":"count","dir":"a","object":"nx","criteria":[]}),"count no criteria key",q({"mode":"count","dir":"a","object":"nx"}),"find no criteria key",str(find("nx",criteria=None))[:60])
r=q({"mode":"find","dir":"a","object":"nx","limit":2}); print("find missing criteria ->",r[:100])
print("count limit ignored?",q({"mode":"count","dir":"a","object":"nx","criteria":[],"limit":5}),q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"gt","value":"0"}],"limit":5,"offset":2}))
p.terminate(); p.wait(20)
