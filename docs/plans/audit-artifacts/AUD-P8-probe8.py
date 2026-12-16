# AUD Phase 3 slice 8, probe 8: scale (600k records): buffer cap, timeout_ms, trigram vs scan, deep pages.
#   python3 AUD-P8-probe8.py > AUD-P8-probe8.out
import os,json,subprocess,socket,time,shutil,random
RUN="/tmp/claude-1000/s8/p8/run"; PORT=28438; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
QB=256
def launch():
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport QUERY_BUFFER_MB={QB}\n')
    pr=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(150):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
        except OSError: time.sleep(0.1)
    return pr
p=launch()
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=600)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def T(label,o,n=130):
    t=time.time(); r=q(o); dt=time.time()-t
    print("%-46s %6.2fs bytes=%-9d %s"%(label,dt,len(r),r[:n].replace("\n","\\n"))); return r
q({"mode":"add-dir","dir":"a"})
F=["s:varchar:20","n:int","t:varchar:16"]
for o,ix in(("big",["n","t:trigram"]),("bigx",[])):
    print(q({"mode":"create-object","dir":"a","object":o,"splits":16,"max_key":10,"fields":F,"indexes":ix})[:60])
random.seed(3); syl=["ka","ro","mi","tu","ve","lo","an","zi","pe","su"]
N=600000; CH=100000
for c in range(0,N,CH):
    recs=[{"key":"k%07d"%i,"value":{"s":random.choice(syl)+random.choice(syl),"n":random.randint(0,999),"t":"".join(random.choice(syl) for _ in range(3))}} for i in range(c,c+CH)]
    for o in("big","bigx"): r=q({"mode":"bulk-insert","dir":"a","object":o,"records":recs}); print("bulk",o,c,r[:120])
print("loaded",q({"mode":"count","dir":"a","object":"big","criteria":[]}).strip(),q({"mode":"count","dir":"a","object":"bigx","criteria":[]}).strip())
p.terminate(); p.wait(60); QB=8; p=launch()   # reload with the small per-query buffer
# trigram vs scan equivalence
for pat in["ka","kaka","ro%","%mi","%uvelo%","zz","a"]:
    for op in("like","contains","icontains","ilike"):
        a=q({"mode":"count","dir":"a","object":"big","criteria":[{"field":"t","op":op,"value":pat}]}).strip()
        b=q({"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"t","op":op,"value":pat}]}).strip()
        print("trigram",op,repr(pat),"ix",a,"scan",b,"OK" if a==b else "DIFF")
# buffer cap / limits
T("find unordered no limit (GLOBAL_LIMIT)",{"mode":"find","dir":"a","object":"bigx","criteria":[]},60)
r=q({"mode":"find","dir":"a","object":"bigx","criteria":[],"limit":1000000}); print("limit 1e6 rows:",len(json.loads(r)) if r.startswith("[") else r[:100])
T("order_by n unindexed full (buffer 8MB)",{"mode":"find","dir":"a","object":"bigx","criteria":[],"order_by":"n","limit":10})
T("order_by n indexed full",{"mode":"find","dir":"a","object":"big","criteria":[],"order_by":"n","limit":3},90)
T("order_by s offset 500000 limit 3",{"mode":"find","dir":"a","object":"bigx","criteria":[],"order_by":"s","offset":500000,"limit":3})
T("order_by n indexed offset 500000",{"mode":"find","dir":"a","object":"big","criteria":[],"order_by":"n","offset":500000,"limit":3},90)
T("cursor deep page (walk 30 pages)",{"mode":"find","dir":"a","object":"big","criteria":[],"order_by":"n","limit":1000,"cursor":None,"total":True},60)
T("count regex full scan",{"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}]})
for tm in(1,5,20):
    T("count regex timeout_ms=%d"%tm,{"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"timeout_ms":tm})
    T("find regex timeout_ms=%d"%tm,{"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"limit":100000,"timeout_ms":tm},90)
T("find 1e5 limit contains",{"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"contains","value":"k"}],"limit":100000},60)
T("count s contains k",{"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"s","op":"contains","value":"k"}]})
T("count n in 5000 values",{"mode":"count","dir":"a","object":"big","criteria":[{"field":"n","op":"in","value":",".join(str(i) for i in range(0,5000))}]})
T("count n_field eq_field",{"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"n","op":"eq_field","value":"n"}]})
# unordered paging at scale
seen=[];off=0
for _ in range(6):
    r=json.loads(q({"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"n","op":"lt","value":"5"}],"offset":off,"limit":2000})); seen+=[x["key"] for x in r]; off+=2000
print("scale unordered paging: pages",len(seen),"unique",len(set(seen)))
p.terminate(); p.wait(30)
