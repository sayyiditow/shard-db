# AUD slice 12 (find+join), probe 1: semantic correctness vs a Python oracle.
#   python3 AUD-P12-probe1.py > AUD-P12-probe1.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P12-common")
c.start("p1",28521); q,J=c.q,c.J
D="a"
def show(t,o,n=500): print("##",t); r=q(o); print("  ",r[:n].replace("\n","\\n")); return r
def mk(obj,fields,indexes=[],**kw):
    o={"mode":"create-object","dir":D,"object":obj,"splits":8,"max_key":40,"fields":fields,"indexes":indexes}; o.update(kw)
    r=q(o); print("create",obj,r.strip()[:200])
def ins(obj,k,v):
    o={"mode":"insert","dir":D,"object":obj,"value":v}
    if k is not None: o["key"]=k
    return q(o)
def norm(v):
    if v is None: return None
    return str(v)
def find(obj,join,**kw):
    o={"mode":"find","dir":D,"object":obj,"join":join}; o.update(kw); return J(o)
def rows_of(r):
    if not isinstance(r,dict) or "rows" not in r: return None
    return [tuple(norm(x) for x in row) for row in r["rows"]]
def cmp(title,got,exp,ordered=False):
    g=rows_of(got)
    if g is None: print("!! %s: non-table response %s"%(title,str(got)[:300])); return
    a=g if ordered else sorted(g,key=repr); b=exp if ordered else sorted(exp,key=repr)
    if a==b: print("OK %s (%d rows)"%(title,len(g)))
    else:
        print("!! MISMATCH %s: got %d exp %d"%(title,len(g),len(b)))
        sg=set(a); se=set(b)
        for x in a:
            if x not in se: print("    extra  ",x)
        for x in b:
            if x not in sg: print("    missing",x)
        if len(a)!=len(set(a)): print("    (got has duplicates)")

q({"mode":"add-dir","dir":D})
mk("users",["name:varchar:20","city:varchar:20","code:int","tier:enum(gold,silver)","active:bool","born:date","score:numeric:8,2"],["city","code","tier","active","born","score","city+code"])
mk("orders",["uid:varchar:40","uidint:int","amount:int","status:varchar:10","city:varchar:20","code:int","tier:varchar:10","active:bool","born:date","score:numeric:8,2","born_s:varchar:10"],["status"])
users={
 "u1":{"name":"Ana","city":"Berlin","code":1,"tier":"gold","active":True,"born":20000101,"score":"1.50"},
 "u2":{"name":"Bob","city":"Paris","code":2,"tier":"silver","active":False,"born":19990202,"score":"2.00"},
 "u3":{"name":"Cy","city":"Berlin","code":3,"tier":"gold","active":True,"born":20000101,"score":"1.50"},
 "U1":{"name":"UpperAna","city":"berlin","code":4,"tier":"silver","active":True,"born":20010101,"score":"0.00"},
 "42":{"name":"Num","city":"Rome","code":42,"tier":"gold","active":False,"born":20020202,"score":"42.00"},
 "":None,
}
for k,v in users.items():
    if v is not None: print("ins user",k,ins("users",k,v).strip())
orders={
 "o1":{"uid":"u1","uidint":42,"amount":10,"status":"paid","city":"Berlin","code":1,"tier":"gold","active":True,"born":20000101,"score":"1.50","born_s":"20000101"},
 "o2":{"uid":"u2","uidint":7,"amount":20,"status":"paid","city":"Paris","code":2,"tier":"silver","active":False,"born":19990202,"score":"2.00","born_s":"19990202"},
 "o3":{"uid":"zz","uidint":0,"amount":30,"status":"open","city":"Nowhere","code":99,"tier":"bronze","active":True,"born":20200101,"score":"9.99","born_s":"x"},
 "o4":{"uid":"U1","amount":40,"status":"paid","city":"berlin","code":4},
 "o5":{"uid":None,"uidint":None,"amount":50,"status":"open","city":None,"code":None},
 "o6":{"uid":"","amount":60,"status":"paid","city":""},
 "o7":{"amount":70,"status":"open"},
 "o8":{"uid":"42","uidint":42,"amount":80,"status":"paid","city":"Rome","code":42},
 "o9":{"uid":"u1 ","amount":90,"status":"paid","city":"Berlin ","code":1},
}
for k,v in orders.items(): print("ins order",k,ins("orders",k,v).strip())

UF=["name","city","code","tier","active","born","score"]
OF=["uid","uidint","amount","status","city","code","tier","active","born","score","born_s"]
def urow(k): return users.get(k)
def drow(k,v,fields=OF): return (k,)+tuple(norm(v.get(f)) for f in fields)
def exp_pk(local,typ,uf=["name"],crit=lambda k,v:True):
    out=[]
    for k,v in orders.items():
        if not crit(k,v): continue
        lv=v.get(local); lv=None if lv is None else str(lv)
        u=users.get(lv) if lv is not None else None
        if u is None:
            if typ=="inner": continue
            out.append(drow(k,v)+(None,)*len(uf))
        else: out.append(drow(k,v)+tuple(norm(u.get(f)) for f in uf))
    return out

print("\n=== raw dump of driver (to learn rendering) ===")
show("find orders all",{"mode":"find","dir":D,"object":"orders","format":"rows"},2000)
show("find users all",{"mode":"find","dir":D,"object":"users","format":"rows"},2000)

print("\n=== PK join inner/left, varchar local ===")
r=find("orders",[{"object":"users","local":"uid","remote":"key","as":"u","fields":["name"]}])
print("  columns",r.get("columns") if isinstance(r,dict) else r)
cmp("pk inner uid",r,exp_pk("uid","inner"))
r=find("orders",[{"object":"users","local":"uid","remote":"key","as":"u","type":"left","fields":["name"]}])
cmp("pk left uid",r,exp_pk("uid","left"))
print("\n=== PK join, int local -> varchar remote key ===")
r=find("orders",[{"object":"users","local":"uidint","remote":"key","as":"u","type":"left","fields":["name"]}])
cmp("pk left uidint",r,exp_pk("uidint","left"))

print("\n=== indexed-field joins on typed remote fields (left) ===")
def exp_idx(local,remote,typ,uf=["name"],conv=lambda x:x):
    out=[]
    for k,v in orders.items():
        lv=v.get(local)
        ms=[]
        if lv is not None:
            for uk,u in users.items():
                if u is None: continue
                if u.get(remote) is not None and conv(lv)==conv(u.get(remote)): ms.append(uk)
        if not ms:
            if typ=="inner": continue
            out.append(drow(k,v)+(None,)*len(uf))
        else:
            for uk in sorted(ms): out.append(drow(k,v)+tuple(norm(users[uk].get(f)) for f in uf))
    return out
for local,remote,conv in [("city","city",str),("code","code",int),("tier","tier",str),("active","active",bool),("born","born",int),("score","score",lambda x:float(x)),("born_s","born",lambda x:str(x))]:
    for typ in ["inner","left"]:
        r=find("orders",[{"object":"users","local":local,"remote":remote,"as":"u","type":typ,"fields":["name"]}])
        cmp("idx %s %s->%s (oracle=fan-out)"%(typ,local,remote),r,exp_idx(local,remote,typ,conv=conv))
        # first-match oracle: one row per driver
        g=rows_of(r)
        if g is not None:
            ks=[x[0] for x in g]
            if len(ks)!=len(set(ks)): print("   -> server fans out")
            else: print("   -> server emits <=1 row per driver row")

print("\n=== one-to-many determinism: repeat city join 20x, track chosen remote for o1 ===")
seen=set()
for i in range(20):
    r=find("orders",[{"object":"users","local":"city","remote":"city","as":"u","fields":["name"]}],criteria=[{"field":"status","op":"eq","value":"paid"}])
    for row in rows_of(r) or []:
        if row[0]=="o1": seen.add(row[-1])
print("  o1 matched names across runs:",seen)

print("\n=== composite ===")
r=find("orders",[{"object":"users","local":"city+code","remote":"city+code","as":"u","type":"left","fields":["name"]}])
cmp("composite city+code left",r,[drow(k,v)+((lambda m: norm(m["name"]) if m else None)(next((u for u in users.values() if u and v.get("city") is not None and v.get("code") is not None and u["city"]==v.get("city") and u["code"]==v.get("code")),None)),) for k,v in orders.items()])
show("composite local, non-composite remote",{"mode":"find","dir":D,"object":"orders","join":[{"object":"users","local":"city+code","remote":"city","as":"u","fields":["name"]}]})
show("non-composite local, composite remote",{"mode":"find","dir":D,"object":"orders","join":[{"object":"users","local":"city","remote":"city+code","as":"u","fields":["name"]}]})
show("composite remote not indexed (code+city)",{"mode":"find","dir":D,"object":"orders","join":[{"object":"users","local":"code+city","remote":"code+city","as":"u"}]})

print("\n=== validation: missing/unknown pieces ===")
for t,j in [
 ("unknown local field",{"object":"users","local":"nope","remote":"key","as":"u","fields":["name"]}),
 ("unknown local field, indexed",{"object":"users","local":"nope","remote":"city","as":"u","fields":["name"]}),
 ("unknown local left",{"object":"users","local":"nope","remote":"key","as":"u","type":"left","fields":["name"]}),
 ("missing remote",{"object":"users","local":"uid","as":"u","fields":["name"]}),
 ("missing local",{"object":"users","remote":"key","as":"u","fields":["name"]}),
 ("missing object",{"local":"uid","remote":"key","as":"u"}),
 ("unindexed remote",{"object":"users","local":"uid","remote":"name","as":"u"}),
 ("remote obj missing",{"object":"nousers","local":"uid","remote":"key"}),
 ("type RIGHT",{"object":"users","local":"uid","remote":"key","as":"u","type":"right","fields":["name"]}),
 ("type LEFT uppercase",{"object":"users","local":"uid","remote":"key","as":"u","type":"LEFT","fields":["name"]}),
 ("type outer",{"object":"users","local":"uid","remote":"key","as":"u","type":"outer","fields":["name"]}),
 ("as empty",{"object":"users","local":"uid","remote":"key","as":"","fields":["name"]}),
 ("as == driver",{"object":"users","local":"uid","remote":"key","as":"orders","fields":["name"]}),
 ("as with dot",{"object":"users","local":"uid","remote":"key","as":"u.x","fields":["name"]}),
 ("as with quote",{"object":"users","local":"uid","remote":"key","as":"u\"x","fields":["name"]}),
 ("as with comma csv",{"object":"users","local":"uid","remote":"key","as":"u,x","fields":["name"]}),
 ("fields []",{"object":"users","local":"uid","remote":"key","as":"u","fields":[]}),
 ("fields [key]",{"object":"users","local":"uid","remote":"key","as":"u","fields":["key"]}),
 ("fields [key,name]",{"object":"users","local":"uid","remote":"key","as":"u","fields":["key","name"]}),
 ("fields dup",{"object":"users","local":"uid","remote":"key","as":"u","fields":["name","name"]}),
 ("fields unknown",{"object":"users","local":"uid","remote":"key","as":"u","fields":["zzz"]}),
 ("fields string",{"object":"users","local":"uid","remote":"key","as":"u","fields":"name"}),
 ("fields number",{"object":"users","local":"uid","remote":"key","as":"u","fields":5}),
 ("fields escaped quote",{"object":"users","local":"uid","remote":"key","as":"u","fields":["na\"me"]}),
 ("object number",{"object":5,"local":"uid","remote":"key"}),
]:
    show(t,{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"status","op":"eq","value":"paid"}],"limit":3,"join":[j]},400)
show("join not array (object)",{"mode":"find","dir":D,"object":"orders","limit":2,"join":{"object":"users","local":"uid","remote":"key"}})
show("join empty array",{"mode":"find","dir":D,"object":"orders","limit":2,"join":[]})
show("join array of non-objects",{"mode":"find","dir":D,"object":"orders","limit":2,"join":[1,"x"]})
show("dup as",{"mode":"find","dir":D,"object":"orders","limit":2,"join":[{"object":"users","local":"uid","remote":"key"},{"object":"users","local":"city","remote":"city"}]})
show("as collides w/ other as by default name",{"mode":"find","dir":D,"object":"orders","limit":2,"join":[{"object":"users","local":"uid","remote":"key","as":"x"},{"object":"users","local":"uid","remote":"key","as":"users"},{"object":"users","local":"uid","remote":"key"}]})
show("as = driver field name 'uid'",{"mode":"find","dir":D,"object":"orders","limit":2,"join":[{"object":"users","local":"uid","remote":"key","as":"uid","fields":["name"]}]})
show("as making column collide: as='orders.uid'?",{"mode":"find","dir":D,"object":"orders","limit":2,"fields":"uid","join":[{"object":"users","local":"uid","remote":"key","as":"orders","fields":["name"]}]})
show("dict + join",{"mode":"find","dir":D,"object":"orders","limit":2,"format":"dict","join":[{"object":"users","local":"uid","remote":"key"}]})
show("cursor + join",{"mode":"find","dir":D,"object":"orders","limit":2,"order_by":"status","cursor":None,"join":[{"object":"users","local":"uid","remote":"key"}]})
show("order_by + join",{"mode":"find","dir":D,"object":"orders","limit":3,"order_by":"amount","join":[{"object":"users","local":"uid","remote":"key","fields":["name"]}]})
show("csv + join",{"mode":"find","dir":D,"object":"orders","limit":3,"format":"csv","criteria":[{"field":"status","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u","type":"left","fields":["name"]}]})
show("csv + join, as with comma",{"mode":"find","dir":D,"object":"orders","limit":2,"format":"csv","fields":"uid","join":[{"object":"users","local":"uid","remote":"key","as":"u,x","fields":["name"]}]})
show("rows format + join",{"mode":"find","dir":D,"object":"orders","limit":2,"format":"rows","join":[{"object":"users","local":"uid","remote":"key","fields":["name"]}]})
show("driver fields + join",{"mode":"find","dir":D,"object":"orders","limit":2,"fields":"amount","join":[{"object":"users","local":"uid","remote":"key","fields":["name"]}]})
show("driver fields key + join",{"mode":"find","dir":D,"object":"orders","limit":2,"fields":"key,amount","join":[{"object":"users","local":"uid","remote":"key","fields":["name"]}]})
show("driver fields excludes local field",{"mode":"find","dir":D,"object":"orders","limit":3,"fields":"amount","criteria":[{"field":"status","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","fields":["name"]}]})

print("\n=== self join ===")
r=find("users",[{"object":"users","local":"city","remote":"city","as":"same","fields":["name"]}],fields="name")
print("  ",r)
r=find("orders",[{"object":"orders","local":"uid","remote":"key","as":"self","type":"left","fields":["amount"]}],fields="uid",limit=20)
print("  self pk (no order key == uid):",r)

print("\n=== zero-record remote ===")
mk("empty",["x:varchar:10"],["x"])
cmp("inner vs empty (pk)",find("orders",[{"object":"empty","local":"uid","remote":"key","fields":["x"]}]),[])
r=find("orders",[{"object":"empty","local":"uid","remote":"x","type":"left","fields":["x"]}])
cmp("left vs empty (idx)",r,[drow(k,v)+(None,) for k,v in orders.items()])

print("\n=== chained ===")
j=[{"object":"users","local":"uid","remote":"key","as":"a","type":"left","fields":["name"]},
   {"object":"users","local":"city","remote":"city","as":"b","type":"left","fields":["name"]},
   {"object":"users","local":"code","remote":"code","as":"c","type":"inner","fields":["name"]},
   {"object":"users","local":"uidint","remote":"key","as":"d","type":"left","fields":["name","code"]}]
r=find("orders",j)
exp=[]
for k,v in orders.items():
    def pk(x): return users.get(None if x is None else str(x))
    def by(f):
        if v.get(f) is None: return None
        m=[uk for uk,u in users.items() if u and u.get(f)==v.get(f)]
        return users[sorted(m)[0]] if m else None
    a=pk(v.get("uid")); b=by("city"); cc=by("code"); d=pk(v.get("uidint"))
    if cc is None: continue
    nm=lambda u:(norm(u["name"]) if u else None)
    exp.append(drow(k,v)+(nm(a),nm(b),nm(cc),nm(d),norm(d["code"]) if d else None))
cmp("chained 4 (b uses first-sorted match; city is many)",r,exp)

print("\n=== limit/offset semantics ===")
allinner=exp_pk("uid","inner"); allleft=exp_pk("uid","left")
for lim,off in [(1,0),(2,0),(2,1),(3,2),(1,4),(100,0),(0,0),(2,10),(-1,0)]:
    for typ,full in [("inner",allinner),("left",allleft)]:
        o={"mode":"find","dir":D,"object":"orders","join":[{"object":"users","local":"uid","remote":"key","as":"u","type":typ,"fields":["name"]}],"limit":lim,"offset":off}
        r=J(o); g=rows_of(r)
        if g is None: print("!! lim=%d off=%d %s: %s"%(lim,off,typ,str(r)[:200])); continue
        okset=set(g)<=set(full)
        explen=len(full) if lim<=0 else max(0,min(lim,len(full)-off))
        print(("OK" if okset and len(g)==explen else "!!"),"lim=%d off=%d %s: got %d rows, exp %d, subset=%s"%(lim,off,typ,len(g),explen,okset))
# paging completeness: page through inner join 1 at a time
pages=[]
for off in range(0,12):
    g=rows_of(J({"mode":"find","dir":D,"object":"orders","join":[{"object":"users","local":"uid","remote":"key","as":"u","fields":["name"]}],"limit":1,"offset":off}))
    pages+=g or []
print(("OK" if sorted(pages)==sorted(allinner) else "!!"),"paged inner (limit 1) union == full:",len(pages),len(allinner))

print("\n=== driver criteria + join (planner paths) ===")
crits={
 "indexed eq":([{"field":"status","op":"eq","value":"paid"}],lambda k,v:v.get("status")=="paid"),
 "unindexed gt":([{"field":"amount","op":"gt","value":"30"}],lambda k,v:v["amount"]>30),
 "indexed+unindexed AND":([{"field":"status","op":"eq","value":"paid"},{"field":"amount","op":"lt","value":"60"}],lambda k,v:v.get("status")=="paid" and v["amount"]<60),
 "OR indexed":([{"or":[{"field":"status","op":"eq","value":"open"},{"field":"status","op":"eq","value":"paid"}]}],lambda k,v:True),
 "OR mixed":([{"or":[{"field":"status","op":"eq","value":"open"},{"field":"amount","op":"eq","value":"10"}]}],lambda k,v:v.get("status")=="open" or v["amount"]==10),
 "in indexed":([{"field":"status","op":"in","value":["open"]}],lambda k,v:v.get("status")=="open"),
}
for name,(cr,fn) in crits.items():
    for typ in ["inner","left"]:
        for lim in [0,2]:
            o={"mode":"find","dir":D,"object":"orders","criteria":cr,"join":[{"object":"users","local":"uid","remote":"key","as":"u","type":typ,"fields":["name"]}]}
            if lim: o["limit"]=lim
            g=rows_of(J(o)); full=exp_pk("uid",typ,crit=fn)
            if g is None: print("!!",name,typ,"non-table"); continue
            explen=len(full) if not lim else min(lim,len(full))
            print(("OK" if set(g)<=set(full) and len(g)==explen and len(g)==len(set(g)) else "!!"),"%s %s lim=%d: got %d exp %d"%(name,typ,lim,len(g),explen))

c.stop()
import shutil; shutil.rmtree(c.RUN,ignore_errors=True)
