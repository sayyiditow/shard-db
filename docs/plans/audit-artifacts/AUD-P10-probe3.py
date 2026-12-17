# AUD slice 10 (cursor pagination), probe 3: targeted checks of options probe 2 left ambiguous (offset, excludedKeys, total on later pages,
# join, bitmap/OR criteria totals, GLOBAL_LIMIT clamp, concurrent writers during a walk).
#   python3 AUD-P10-probe3.py > AUD-P10-probe3.out
import sys,os,json,threading,time; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P10-common")
c.start("p3",28213,"export GLOBAL_LIMIT=50\n"); q,J=c.q,c.J
q({"mode":"add-dir","dir":"a"})
F=["n:int","h:int","g:varchar:12","e:enum(a,b,c)","x:int"]
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":16,"fields":F,"indexes":["n","h","g","e:bitmap"]}))
print(q({"mode":"create-object","dir":"a","object":"u","splits":8,"max_key":16,"fields":["name:varchar:12"]}))
q({"mode":"bulk-insert","dir":"a","object":"u","records":[{"key":str(i),"value":{"name":"n%d"%i}} for i in range(3)]})
recs=[]
for i in range(300):
    v={"h":i%3,"g":"g%d"%(i%5),"e":["a","b","c"][i%3],"x":i}
    if i%6: v["n"]=i%10
    recs.append({"key":"k%03d"%i,"value":v})
print(q({"mode":"bulk-insert","dir":"a","object":"t","records":recs})[:40])
def f(**kw):
    r={"mode":"find","dir":"a","object":"t","criteria":[]}; r.update(kw); return J(r)
def keys(r): return [x["key"] for x in r["rows"]] if isinstance(r,dict) and "rows" in r else r
# A. offset with cursor
p=f(order_by="n",limit=5,cursor=None); po=f(order_by="n",limit=5,offset=3,cursor=None)
print("A offset ignored on page1:",keys(p)==keys(po),keys(po))
print("A offset on page 2 ignored:",keys(f(order_by="n",limit=5,cursor=p["cursor"]))==keys(f(order_by="n",limit=5,offset=2,cursor=p["cursor"])))
# B. excludedKeys
ex=keys(p)[:2]
pe=f(order_by="n",limit=5,cursor=None,excludedKeys=",".join(ex)); print("B excluded present in page:",[k for k in ex if k in keys(pe)],"len",len(keys(pe)))
full=[];cur=None;first=True
while True:
    r=f(order_by="n",limit=7,cursor=None if first else cur,excludedKeys=",".join(ex)); first=False
    full+=keys(r); cur=r.get("cursor")
    if cur is None: break
print("B walk excluded leaked:",[k for k in ex if k in full],"count",len(full),"expect",300-len(ex))
# C. total on later pages / correctness
for tag,cr in [("none",[]),("h=1",[{"field":"h","op":"eq","value":"1"}]),("or",[{"or":[{"field":"h","op":"eq","value":"1"},{"field":"h","op":"eq","value":"2"}]}]),
               ("bitmap e=a",[{"field":"e","op":"eq","value":"a"}]),("n>3",[{"field":"n","op":"gt","value":"3"}]),("h=1 & e=b",[{"field":"h","op":"eq","value":"1"},{"field":"e","op":"eq","value":"b"}]),
               ("contains",[{"field":"g","op":"contains","value":"3"}]),("nexists n",[{"field":"n","op":"not_exists"}])]:
    cnt=J({"mode":"count","dir":"a","object":"t","criteria":cr})
    r1=f(order_by="n",limit=5,cursor=None,total=True,criteria=cr)
    r2=f(order_by="n",limit=5,cursor=r1["cursor"],total=True,criteria=cr) if isinstance(r1,dict) and r1.get("cursor") else {}
    print("C total",tag,"count",cnt,"page1",r1.get("total","ABSENT") if isinstance(r1,dict) else r1,"page2",r2.get("total","ABSENT") if isinstance(r2,dict) else r2)
# D. join with cursor
print("D join:",str(f(order_by="n",limit=3,cursor=None,join=[{"object":"u","local":"h","remote":"key","as":"uu"}]))[:240])
print("D join NQL:",q('find a t --order-by n --limit 3 --cursor null --join u h=key as uu')[:200])
# E. GLOBAL_LIMIT=50
for lim in (None,0,50,51,1000):
    kw=dict(order_by="n",cursor=None)
    if lim is not None: kw["limit"]=lim
    r=f(**kw); print("E limit",lim,"rows",len(r["rows"]) if isinstance(r,dict) and "rows" in r else r,"cursor",bool(isinstance(r,dict) and r.get("cursor")))
# F. walk under concurrent writers: inserts at the far end / deletes behind the cursor / updates of unrelated fields
stop=False; wr={"i":0}
def writer():
    i=1000
    while not stop:
        q({"mode":"insert","dir":"a","object":"t","key":"w%05d"%i,"value":{"n":9,"h":1,"g":"w","x":i}}); i+=1
        q({"mode":"update","dir":"a","object":"t","key":"k%03d"%(i%300),"value":{"x":i}})
        if i%3==0: q({"mode":"delete","dir":"a","object":"t","key":"w%05d"%(i-2)})
        wr["i"]=i
th=threading.Thread(target=writer); th.start()
dups=0; miss=0
for rep in range(15):
    seen=[]; cur=None; first=True; pages=0
    while True:
        r=f(order_by="n",limit=11,cursor=None if first else cur); first=False
        if not isinstance(r,dict) or "rows" not in r: print("F error",str(r)[:150]); break
        seen+=keys(r); cur=r.get("cursor"); pages+=1
        if cur is None or pages>400: break
    d=len(seen)-len(set(seen)); dups+=d
    base=set("k%03d"%i for i in range(300)); miss+=len(base-set(seen))
stop=True; th.join()
print("F concurrent walks: dup keys",dups,"missing stable keys",miss,"writer ops",wr["i"]-1000)
c.stop()
