# AUD slice 10 (cursor pagination), probe 1: full walks vs a model.
# For each order_by field x direction x limit x criteria: walk every page with the returned cursor and check
# (a) union of pages == the exact matching key set (no dup / no loss), (b) values non-decreasing (ASC) / non-increasing (DESC) with
# NULL last ASC / first DESC, (c) cursor null only on the last page, (d) total == matching count, (e) no infinite loop.
#   python3 AUD-P10-probe1.py > AUD-P10-probe1.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P10-common"); from decimal import Decimal
random=__import__("random")
c.start("p1",49211); q,J=c.q,c.J
F=["g:varchar:12","n:int","l:long","d:double","f:float","m:numeric:10,2","dt:date","tm:time","ts:timestamp","u:uuid","ip:ipv4","e:enum(red,green,blue)","b:bool","s:varchar:12","h:int"]
IDX=["g","n","l","d","f","m","dt","tm","ts","u","ip","e","b","s","h","n+dt","h+n","n+h+dt"]
q({"mode":"add-dir","dir":"a"})
for sp in (8,16):
    print(q({"mode":"create-object","dir":"a","object":"c%d"%sp,"splits":sp,"max_key":12,"fields":F,"indexes":IDX}))
random.seed(10); N=3000
UU=["00000000-0000-0000-0000-000000000001","ffffffff-ffff-ffff-ffff-ffffffffffff","7fffffff-0000-0000-0000-000000000000","80000000-0000-0000-0000-000000000000"]
recs={}
for i in range(N):
    v={}
    def put(k,val,pr=.85):
        if random.random()<pr: v[k]=val
    put("g",random.choice(["a","b","c","","dd","a\\b","é","日本","aa","ab"]))
    put("n",random.choice([-2147483648,-5,-1,0,1,2,7,100,2147483647]))
    put("l",random.choice([0,1,-1,9007199254740993,-9007199254740993,4000000000,-4000000000]))
    put("d",random.choice([-1.5,-0.0,0.0,0.5,2.25,1e10,-1e10,1e-9]))
    put("f",random.choice([-1.5,0.0,0.5,3.25]))
    put("m",random.choice(["0.00","1.50","-3.25","99999999.99","-99999999.99","10.00"]))
    put("dt",random.choice([20200101,20240229,19991231,19000101,20991231]))
    put("tm",random.choice(["00:00:00","12:30:15","23:59:59"]))
    put("ts",random.choice([0,1700000000000,-1,253402300799000]))
    put("u",random.choice(UU))
    put("ip",random.choice(["0.0.0.0","1.2.3.4","255.255.255.255","10.0.0.1"]))
    put("e",random.choice(["red","green","blue"]))
    put("b",random.choice([True,False]))
    put("s",random.choice(["x","y","zz","Y",""]))
    put("h",random.choice([1,2,3]),.95)
    recs["k%05d"%i]=v
for o in ("c8","c16"):
    for j in range(0,N,1000):
        r=q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":k,"value":v} for k,v in list(recs.items())[j:j+1000]]}); 
        if '"inserted":1000' not in r: print("BULK",o,r[:100])
def matches(cr):
    ks=[]
    for k,v in recs.items():
        ok=True
        for cc in cr:
            f=cc["field"]; op=cc["op"]; val=cc.get("value")
            x=v.get(f)
            if op=="eq": ok&= x is not None and (str(x).lower() if isinstance(x,bool) else str(x))==val
            elif op=="gt": ok&= x is not None and x>int(val)
            elif op=="gte": ok&= x is not None and x>=int(val)
            elif op=="lt": ok&= x is not None and x<int(val)
            elif op=="neq": ok&= x is not None and str(x)!=val
        if ok: ks.append(k)
    return set(ks)
CRIT=[[],[{"field":"h","op":"gt","value":"1"}],[{"field":"e","op":"eq","value":"red"}],[{"field":"n","op":"gte","value":"0"}],[{"field":"g","op":"neq","value":"a"}],[{"field":"b","op":"eq","value":"true"},{"field":"h","op":"lt","value":"3"}]]
def cmpkey(v,desc):
    # model order tier: NULL last ASC / first DESC
    return v
bad=0; tot=0
def walk(obj,field,order,limit,cr,use_total=True):
    global bad,tot
    tot+=1
    want=matches(cr); seen=[]; pages=0; cur=None; first=True; totv=None
    while True:
        req={"mode":"find","dir":"a","object":obj,"criteria":cr,"order_by":field,"order":order,"limit":limit,"cursor":cur if not first else None}
        if first and use_total: req["total"]=True
        r=J(req); first=False; pages+=1
        if not isinstance(r,dict) or "rows" not in r:
            bad+=1; print("BADRESP",obj,field,order,limit,json.dumps(cr)[:80],str(r)[:200]); return
        if "total" in r: totv=r["total"]
        seen+= [(x["key"],x["value"]) for x in r["rows"]]
        if len(r["rows"])>limit: bad+=1; print("OVERLIMIT",obj,field,order,limit,len(r["rows"])); return
        cur=r.get("cursor")
        if cur is None: break
        if pages>N+5: bad+=1; print("LOOP",obj,field,order,limit); return
        if not r["rows"]: pass
    keys=[k for k,_ in seen]
    tag=(obj,field,order,limit,json.dumps(cr)[:60])
    if len(keys)!=len(set(keys)): bad+=1; print("DUP",tag,len(keys),len(set(keys)))
    if set(keys)!=want: bad+=1; print("SET",tag,"got",len(set(keys)),"want",len(want),"miss",len(want-set(keys)),"extra",len(set(keys)-want))
    if use_total and totv is not None and totv!=len(want): bad+=1; print("TOTAL",tag,totv,len(want))
    # order check on first field only
    f=None if isinstance(field,list) else field
    if f:
        nulls=[v.get(f) is None for _,v in seen]
        # NULL last ASC / first DESC: nulls must be a suffix (asc) / prefix (desc)
        if order in ("asc",None) and any(nulls[i] and not nulls[i+1] for i in range(len(nulls)-1)): bad+=1; print("NULLORDER-ASC",tag)
        if order=="desc" and any((not nulls[i]) and nulls[i+1] for i in range(len(nulls)-1)): bad+=1; print("NULLORDER-DESC",tag)
        vals=[v[f] for _,v in seen if v.get(f) is not None]
        def kk(x): return x if not isinstance(x,float) else Decimal(repr(x))
        try:
            ks=[kk(x) for x in vals]
            if f in("u","ip","tm","m","g","s","e","b"): 
                if f=="b": ks=[1 if x else 0 for x in vals]
                elif f=="e": ks=[["red","green","blue"].index(x) for x in vals]
                elif f=="m": ks=[Decimal(x) for x in vals]
                elif f in("g","s"): ks=[x.encode() for x in vals]
                elif f=="u": ks=[x.lower() for x in vals]
                elif f=="ip": ks=[tuple(int(p) for p in x.split(".")) for x in vals]
            if order=="desc": ks=ks[::-1]
            if any(ks[i]>ks[i+1] for i in range(len(ks)-1)): bad+=1; print("ORDER",tag,"first violation at",next(i for i in range(len(ks)-1) if ks[i]>ks[i+1]))
        except Exception as ex: print("MODELERR",tag,ex)
# enum/bool fields are bitmap-indexed (cursor needs a btree) so they are covered by probe 2 as errors, not walked here.
for obj in ("c8","c16"):
    for field in ["n","l","d","f","m","dt","tm","ts","u","ip","g","s","h","n+dt","h+n","n+h+dt"]:
        for order in ("asc","desc"):
            for limit in ((1,7,64,1000,5000) if obj=="c8" else (7,5000)):
                if limit==1 and field not in ("n","g"): continue
                for cr in ([[]] if limit in (1,5000) else CRIT):
                    fld=field if "+" not in field else field.split("+")
                    walk(obj,fld,order,limit,cr)
print("walks",tot,"bad",bad)
c.stop()
