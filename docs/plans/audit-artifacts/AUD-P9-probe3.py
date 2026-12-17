# AUD slice 9, probe 3: count(field) per type, NQL aggregate, csv, explain, streaming top-N, ties, total.
#   python3 AUD-P9-probe3.py > AUD-P9-probe3.out
import os,json,subprocess,socket,time,shutil,random
RUN="/tmp/claude-1000/s9/p3/run"; PORT=49103; DB=RUN+"/db"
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
    try: return json.loads(q(o))
    except Exception as e: return "RAW"
T=["n:int","sh:short","l:long","f:float","d:double","m:numeric:10,2","b:bool","by:byte","dt:date","dtt:datetime","dtm:datetimems","tm:time","u:uuid","e:enum(a,b)","ip:ipv4","ip6:ipv6","ts:timestamp","s:varchar:20","g:varchar:8","k:int"]
IX=["n","l","d","m","e","s","g","k","dt","b"]
q({"mode":"add-dir","dir":"a"})
for o,ix in (("ix",IX),("nx",[])):
    print(q({"mode":"create-object","dir":"a","object":o,"splits":8,"max_key":12,"fields":T,"indexes":ix}).strip()[:60])
# 100 records; each typed field present in exactly the first half; k=group key
vals={"n":5,"sh":5,"l":5,"f":1.5,"d":2.5,"m":"3.00","b":True,"by":5,"dt":20240101,"dtt":20240101010101,"dtm":20240101010101123,"tm":"01:02:03","u":"11111111-1111-1111-1111-111111111111","e":"a","ip":"1.2.3.4","ip6":"::1","ts":1700000000000,"s":"v","g":"gg"}
zero={"n":0,"sh":0,"l":0,"f":0.0,"d":0.0,"m":"0.00","b":False,"by":0,"dt":0,"s":"","g":""}
recs={}
for i in range(100):
    v={"k":i%7}
    if i<50: v.update(vals)
    elif i<60: v.update({k:zero[k] for k in zero})   # explicit zero values
    recs["r%03d"%i]=v
for o in ("ix","nx"): print("bulk",q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":k,"value":v} for k,v in recs.items()]})[:50].strip())
print("## count(field): non-NULL expected 50 (+10 for fields with zero rows 50..59); k present everywhere=100")
for o in ("nx","ix"):
    out={}
    for f in [t.split(":")[0] for t in T]:
        out[f]=J({"mode":"aggregate","dir":"a","object":o,"aggregates":[{"fn":"count","field":f,"alias":"c"}]})
    print(o,{f:(r.get("c") if isinstance(r,dict) else r) for f,r in out.items()})
    print(o,"grouped count(field) by k:",{f:J({"mode":"aggregate","dir":"a","object":o,"group_by":["k"],"aggregates":[{"fn":"count","field":f,"alias":"c"}],"order_by":"k"})[0:2] for f in ("e","b","ip","n","s")})
def show(label,req):
    print("##",label,json.dumps(req)[:200]); print("  ->",q(req)[:500])
for o in ("ix","nx"):
    base={"mode":"aggregate","dir":"a","object":o}
    show("explain "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"criteria":[{"field":"n","op":"gt","value":"1"}],"explain":True})
    show("explain whole "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"explain":True})
    show("explain bad agg "+o,{**base,"aggregates":[{"fn":"sum","field":"dt","alias":"c"}],"explain":True})
    show("explain nonbool "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"explain":"yes"})
    show("csv group "+o,{**base,"aggregates":[{"fn":"count","alias":"c"},{"fn":"avg","field":"n","alias":"a"},{"fn":"min","field":"s","alias":"mn"}],"group_by":["k"],"format":"csv","order_by":"k"})
    show("csv whole "+o,{**base,"aggregates":[{"fn":"count","alias":"c"},{"fn":"min","field":"s","alias":"mn"}],"format":"csv"})
    show("csv empty "+o,{**base,"aggregates":[{"fn":"count","alias":"c"},{"fn":"avg","field":"n","alias":"a"}],"criteria":[{"field":"n","op":"eq","value":"999"}],"format":"csv"})
    show("csv delim tab "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["g"],"format":"csv","delimiter":"\\t"})
    show("csv bad delim "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["g"],"format":"csv","delimiter":"ab"})
    show("format xml "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"format":"xml"})
    show("format dict "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"format":"dict"})
    show("csv total "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"format":"csv","total":True})
    show("csv with comma/quote group "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["g"],"format":"csv"})
    show("total+limit "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"limit":3,"total":True,"order_by":"c","order":"desc"})
    show("ties order "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"order_by":"c","order":"desc"})
    show("ties order asc "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"order_by":"c","order":"asc"})
    show("topN "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"order_by":"c","order":"desc","limit":3,"total":True})
    show("topN with min/max "+o,{**base,"aggregates":[{"fn":"count","alias":"c"},{"fn":"max","field":"k","alias":"m"}],"group_by":["k"],"order_by":"c","order":"desc","limit":3})
    show("topN limit 10001 "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"order_by":"c","limit":10001})
    show("having+limit+total "+o,{**base,"aggregates":[{"fn":"count","alias":"c"}],"group_by":["k"],"having":[{"field":"c","op":"gte","value":"15"}],"limit":2,"total":True,"order_by":"k"})
# NQL via CLI and raw wire
def cli(args):
    r=subprocess.run([BIN]+args,cwd=RUN,capture_output=True,text=True,env={**os.environ,"DB_ROOT":DB,"PORT":str(PORT)}); return (r.stdout+r.stderr).strip()[:400]
for line in ["a ix aggregate count() as c group k","aggregate a ix count() group_by k","aggregate a ix 'k > 2' count(),sum(n) --group-by k","aggregate a ix 'e = a' count() --group-by k --order-by k","aggregate a ix count(),sum(l) --group-by e --having 'count > 5'"]:
    print("## NQL cli:",line); print("  ->",cli(line.split(" ")[:0] or [])) if False else None
for args in (["aggregate","a","ix","count()"],["aggregate","a","ix","count()","k"],["aggregate","a","ix",'[{"fn":"count","alias":"c"}]',"k"],["aggregate","a","ix",'[{"fn":"count","alias":"c"}]',"e","","[{\"field\":\"c\",\"op\":\"gt\",\"value\":\"5\"}]"]):
    print("## cli",args[2:]); print("  ->",cli(args))
for nql in ("aggregate a ix count() as c","aggregate a ix count() as c group by k","aggregate a ix 'k = 1' sum(n) as s,count() as c","aggregate a ix count() as c group by e having c > 5 order by c desc limit 2","aggregate a zz count() as c","aggregate a ix median(n) as c","aggregate a ix count() as c group by zz"):
    print("## NQL raw:",nql); print("  ->",q(nql)[:300])
p.terminate()
