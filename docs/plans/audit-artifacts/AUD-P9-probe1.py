# AUD slice 9 (aggregate), probe 1: differential matrix.
# Same records in `ix` (btree/bitmap indexes) and `nx` (no indexes); every aggregate request must agree
# between ix, nx and a python reference model (group_by, count/sum/avg/min/max, criteria, having, order, limit, total).
#   python3 AUD-P9-probe1.py > AUD-P9-probe1.out
import sys,os,json,subprocess,socket,time,shutil,random,itertools
from decimal import Decimal
RUN="/tmp/claude-1000/s9/p1/run"; PORT=49101; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n')
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
for _ in range(150):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=120)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<20)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def J(o):
    r=q(o)
    try: return json.loads(r,parse_float=Decimal,parse_int=int)
    except Exception: return "RAW:"+r[:120]
F=["g:varchar:12","h:int","e:enum(red,green,blue)","b:bool","n:int","l:long","d:double","m:numeric:10,2","s:varchar:12","dt:date"]
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"ix","splits":8,"max_key":12,"fields":F,"indexes":["g","h","e","b","n","d","m","dt"]}))
print(q({"mode":"create-object","dir":"a","object":"nx","splits":8,"max_key":12,"fields":F}))
random.seed(9)
recs={}
for i in range(600):
    v={}
    def put(k,val,pr=.9):
        if random.random()<pr: v[k]=val
    put("g",random.choice(["a","b","c","","dd"]))
    put("h",random.choice([1,2,3,-1]))
    put("e",random.choice(["red","green","blue"]))
    put("b",random.choice([True,False]))
    put("n",random.choice([-5,0,1,7,100,2147483647,-2147483648]))
    put("l",random.choice([0,1,9007199254740993,-9007199254740993,4000000000]))
    put("d",random.choice([-1.5,0.0,0.5,2.25,1e10]))
    put("m",random.choice(["0.00","1.50","-3.25","99999999.99","10.00"]))
    put("s",random.choice(["x","y","zz","Y",""]))
    put("dt",random.choice([20200101,20240229,19991231]))
    recs["k%04d"%i]=v
for o in ("ix","nx"):
    print("bulk",o,q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":k,"value":v} for k,v in recs.items()]})[:80])
def agg(o,**kw):
    req={"mode":"aggregate","dir":"a","object":o,"limit":100000}; req.update(kw); return J(req)
def norm(r):
    if isinstance(r,dict) and "error" in r: return "ERR:"+r["error"]
    return r
AG=[("count",None),("count","n"),("count","s"),("sum","n"),("sum","l"),("sum","d"),("sum","m"),("sum","b"),("avg","n"),("avg","l"),("avg","m"),("avg","d"),
    ("min","n"),("max","n"),("min","m"),("max","m"),("min","s"),("max","s"),("min","dt"),("max","dt"),("min","d"),("max","d"),("min","l"),("max","l"),("min","g")]
def spec(i,fn,f):
    s={"fn":fn,"alias":"a%d"%i}
    if f: s["field"]=f
    return s
GROUPS=[None,["g"],["h"],["e"],["b"],["g","h"],["dt"],["s"],["n"]]
CRIT=[[],[{"field":"h","op":"gt","value":"1"}],[{"field":"e","op":"eq","value":"red"}],[{"or":[{"field":"e","op":"eq","value":"red"},{"field":"h","op":"eq","value":"2"}]}],
      [{"field":"n","op":"between","value":"0,100"}],[{"field":"g","op":"neq","value":"a"}],[{"field":"b","op":"eq","value":"true"}]]
bad=0; total=0
def cmp(tag,**kw):
    global bad,total
    total+=1
    a=norm(agg("ix",**kw)); b=norm(agg("nx",**kw))
    if "order_by" not in kw:
        srt=lambda r: sorted(r,key=lambda x:json.dumps(x,sort_keys=True,default=str)) if isinstance(r,list) else r
        a,b=srt(a),srt(b)
    if a!=b:
        bad+=1
        if bad<=40: print("MISMATCH",tag,json.dumps(kw,default=str)[:300],"\n  ix:",str(a)[:300],"\n  nx:",str(b)[:300])
# 1: each aggregate x group x criteria, ix vs nx
for (fn,f) in AG:
    for gb in GROUPS:
        for cr in CRIT:
            kw={"aggregates":[spec(0,fn,f)],"criteria":cr}
            if gb: kw["group_by"]=gb
            cmp(f"{fn}({f}) gb={gb}",**kw)
# 2: all aggregates at once
for gb in GROUPS:
    for cr in CRIT[:4]:
        kw={"aggregates":[spec(i,fn,f) for i,(fn,f) in enumerate(AG)][:32],"criteria":cr}
        if gb: kw["group_by"]=gb
        cmp("ALL",**kw)
# 3: having / order_by / order / limit / total
for gb in (["g"],["h"],["g","h"],["e"]):
    for hv in ([{"field":"a0","op":"gt","value":"60"}],[{"field":"a1","op":"lte","value":"100"}],[{"field":"a0","op":"between","value":"10,80"}],[{"or":[{"field":"a0","op":"lt","value":"40"},{"field":"a2","op":"gt","value":"0"}]}],[{"field":gb[0],"op":"neq","value":"a"}]):
        for ob in ("a0","a1","a2",gb[0]):
            for od in ("asc","desc"):
                for lim in (None,1,3):
                    for tot in (False,True):
                        kw={"aggregates":[spec(0,"count",None),spec(1,"sum","n"),spec(2,"avg","m")],"group_by":gb,"having":hv,"order_by":ob,"order":od,"total":tot}
                        if lim: kw["limit"]=lim
                        cmp(f"having ob={ob}",**kw)
# 4: python model on a few
def model_count(cr_f,gkey):
    out={}
    for k,v in recs.items():
        if not cr_f(v): continue
        g=v.get(gkey); out[g]=out.get(g,0)+1
    return out
for gk in ("g","h","e","b"):
    r=agg("ix",group_by=[gk],aggregates=[{"fn":"count","alias":"c"}])
    lab=lambda x:None if x is None else (str(x).lower() if isinstance(x,bool) else str(x)); got={x[gk]:x["c"] for x in r}; want={lab(k):c for k,c in model_count(lambda v:True,gk).items()}
    total+=1
    if got!=want: bad+=1; print("MODEL MISMATCH count group",gk,got,want)
for gk in ("g","h","e"):
    r=agg("ix",group_by=[gk],aggregates=[{"fn":"sum","field":"l","alias":"s"},{"fn":"sum","field":"m","alias":"sm"}])
    lab=lambda x:None if x is None else str(x); got={x[gk]:(x["s"],x["sm"]) for x in r}; want={}
    for v in recs.values():
        t=want.setdefault(v.get(gk),[0,Decimal("0.00")])
        t[0]+=v.get("l",0); t[1]+=Decimal(v["m"]) if "m" in v else 0
    want={lab(k):(a,b) for k,(a,b) in want.items()}
    total+=1
    if {k:(a,Decimal(str(b))) for k,(a,b) in got.items()}!={k:(a,Decimal(str(b))) for k,(a,b) in want.items()}: bad+=1; print("MODEL MISMATCH sum",gk,list(got.items())[:3],list(want.items())[:3])
print("cases",total,"mismatches",bad)
p.terminate()
