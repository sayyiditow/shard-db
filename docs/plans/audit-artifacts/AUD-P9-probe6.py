# AUD slice 9, probe 6: scale (200k rows), QUERY_BUFFER_MB cap, timeout_ms, auth scopes, concurrent writers vs aggregates.
#   python3 AUD-P9-probe6.py > AUD-P9-probe6.out
import os,json,subprocess,socket,time,shutil,threading,random
RUN="/tmp/claude-1000/s9/p6/run"; PORT=49106; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
def start(extra="",pre=None,wipe=True):
    if wipe: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    if pre: pre()
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n{extra}')
    p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(150):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
        except OSError: time.sleep(0.1)
    return p
def q(o,tok=None):
    if tok and isinstance(o,dict): o=dict(o,auth=tok)
    s=socket.create_connection(("127.0.0.1",PORT),timeout=300)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<20)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def J(o,tok=None):
    r=q(o,tok)
    try: return json.loads(r)
    except Exception: return "RAW:"+r[:100]
def mk(o,idx):
    q({"mode":"create-object","dir":"a","object":o,"splits":16,"max_key":12,"fields":["u:varchar:12","g:int","v:int","w:long","e:enum(a,b,c)"],"indexes":idx})
def load(o,N=200000):
    random.seed(1)
    for c in range(0,N,10000):
        r=q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":"k%07d"%i,"value":{"u":"u%d"%i,"g":i%50000,"v":i%97,"w":i*1000003,"e":"abc"[i%3]}} for i in range(c,c+10000)]})
        if "inserted" not in r: print("bulk err",r[:100])
p=start("export QUERY_BUFFER_MB=256\n")
q({"mode":"add-dir","dir":"a"}); mk("ix",["u","g","v","e"]); mk("nx",[]); load("ix"); load("nx")
p.terminate(); p.wait(); time.sleep(1); p=start("export QUERY_BUFFER_MB=8\n",wipe=False)
print("count",q({"mode":"count","dir":"a","object":"ix"}),q({"mode":"count","dir":"a","object":"nx"}))
def timed(label,req):
    t=time.time(); r=q(req); print("##",label,"%.2fs"%(time.time()-t),len(r),"bytes |",r[:160].replace("\n"," "))
for o in ("ix","nx"):
    b={"mode":"aggregate","dir":"a","object":o}
    timed(f"{o} group 200k distinct u count (QUERY_BUFFER 8MB)",{**b,"group_by":["u"],"aggregates":[{"fn":"count","alias":"c"}]})
    timed(f"{o} group 50k distinct g",{**b,"group_by":["g"],"aggregates":[{"fn":"count","alias":"c"},{"fn":"sum","field":"w","alias":"s"}]})
    timed(f"{o} group u,g composite limit 5 order",{**b,"group_by":["u","g"],"aggregates":[{"fn":"count","alias":"c"}],"order_by":"c","limit":5})
    timed(f"{o} group g top-N 10000",{**b,"group_by":["g"],"aggregates":[{"fn":"count","alias":"c"}],"order_by":"c","order":"desc","limit":10000})
    timed(f"{o} group g top-N limit 10001",{**b,"group_by":["g"],"aggregates":[{"fn":"count","alias":"c"}],"order_by":"c","order":"desc","limit":10001})
    timed(f"{o} group by v small",{**b,"group_by":["v"],"aggregates":[{"fn":"sum","field":"w","alias":"s"},{"fn":"avg","field":"w","alias":"a"}],"order_by":"s","limit":3,"total":True})
    timed(f"{o} whole table sum w",{**b,"aggregates":[{"fn":"sum","field":"w","alias":"s"},{"fn":"count","alias":"c"}]})
    timed(f"{o} timeout_ms 1 group u",{**b,"group_by":["u"],"aggregates":[{"fn":"count","alias":"c"}],"timeout_ms":1})
    timed(f"{o} timeout_ms 1 whole table",{**b,"aggregates":[{"fn":"sum","field":"w","alias":"s"}],"timeout_ms":1})
    timed(f"{o} timeout_ms 5 criteria",{**b,"group_by":["v"],"aggregates":[{"fn":"count","alias":"c"}],"criteria":[{"field":"u","op":"contains","value":"9"}],"timeout_ms":5})
    timed(f"{o} csv group u 200k",{**b,"group_by":["u"],"aggregates":[{"fn":"count","alias":"c"}],"format":"csv"})
# truth checks (sum equality between ix and nx at scale)
for req in ({"aggregates":[{"fn":"sum","field":"w","alias":"s"},{"fn":"avg","field":"v","alias":"a"},{"fn":"count","alias":"c"}]},{"group_by":["e"],"aggregates":[{"fn":"sum","field":"w","alias":"s"},{"fn":"count","alias":"c"}]},{"group_by":["v"],"aggregates":[{"fn":"count","alias":"c"}],"criteria":[{"field":"g","op":"lt","value":"100"}]}):
    a=J({"mode":"aggregate","dir":"a","object":"ix",**req}); b=J({"mode":"aggregate","dir":"a","object":"nx",**req})
    srt=lambda r: sorted(json.dumps(x,sort_keys=True) for x in r) if isinstance(r,list) else r
    print("scale ix==nx",srt(a)==srt(b),str(a)[:100])
p.terminate(); p.wait()
# auth: strict mode (create objects with trusted localhost first, then restart strict with tokens)
p=start(); q({"mode":"add-dir","dir":"a"}); q({"mode":"create-object","dir":"a","object":"o","splits":8,"max_key":8,"fields":["g:int"]}); q({"mode":"insert","dir":"a","object":"o","key":"x","value":{"g":1}})
p.terminate(); p.wait(); time.sleep(1)
open(DB+"/tokens.conf","w").write("G:rwx\nGR:r\n"); open(DB+"/a/tokens.conf","w").write("T:rw\n")
p=start("export DISABLE_LOCALHOST_TRUST=1\n",wipe=False)
for tok in (None,"bogus","G","GR","T"):
    print("auth",tok,q({"mode":"aggregate","dir":"a","object":"o","aggregates":[{"fn":"count","alias":"c"}]},tok)[:80].strip(),"| explain:",q({"mode":"aggregate","dir":"a","object":"o","aggregates":[{"fn":"count","alias":"c"}],"explain":True},tok)[:60].strip(),"| NQL:",q("aggregate a o count() --auth "+(tok or "x"))[:60].strip())
p.terminate(); p.wait()
# concurrency: writers vs aggregates
p=start(); q({"mode":"add-dir","dir":"a"}); mk("c",["g","v","e"]); load("c",100000)
stop=False; errs=[]; ops=[0]
def writer(sd):
    r=random.Random(sd)
    while not stop:
        i=r.randrange(100000); k="k%07d"%i
        m=r.random()
        if m<.4: res=q({"mode":"update","dir":"a","object":"c","key":k,"value":{"v":r.randrange(97),"e":"abc"[r.randrange(3)]}})
        elif m<.7: res=q({"mode":"delete","dir":"a","object":"c","key":k})
        else: res=q({"mode":"insert","dir":"a","object":"c","key":k,"value":{"u":"u","g":r.randrange(50000),"v":r.randrange(97),"w":i,"e":"abc"[r.randrange(3)]}})
        ops[0]+=1
def reader():
    while not stop:
        for req in ({"group_by":["e"],"aggregates":[{"fn":"count","alias":"c"},{"fn":"sum","field":"v","alias":"s"}]},{"group_by":["v"],"aggregates":[{"fn":"count","alias":"c"}],"order_by":"c","order":"desc","limit":5},{"aggregates":[{"fn":"count","alias":"c"},{"fn":"max","field":"w","alias":"m"}]},{"group_by":["e"],"aggregates":[{"fn":"count","alias":"c"}],"criteria":[{"or":[{"field":"e","op":"eq","value":"a"},{"field":"v","op":"lt","value":"10"}]}]}):
            r=J({"mode":"aggregate","dir":"a","object":"c",**req})
            if isinstance(r,dict) and "error" in r or isinstance(r,str): errs.append(str(r)[:120])
ts=[threading.Thread(target=writer,args=(i,)) for i in range(4)]+[threading.Thread(target=reader) for _ in range(4)]
[t.start() for t in ts]; time.sleep(20); stop=True; [t.join() for t in ts]
print("concurrency: ops",ops[0],"reader errors",len(errs),errs[:3])
tot=int(q({"mode":"count","dir":"a","object":"c"}))
g=J({"mode":"aggregate","dir":"a","object":"c","group_by":["e"],"aggregates":[{"fn":"count","alias":"c"}]})
print("quiesced: count",tot,"sum of group counts",sum(x["c"] for x in g),"groups",[ (x["e"],x["c"]) for x in g])
print("alive",q({"mode":"count","dir":"a","object":"c"}))
p.terminate()
