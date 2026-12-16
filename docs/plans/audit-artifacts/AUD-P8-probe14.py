# AUD Phase 3 slice 8, probe 14: where do the missing index entries go? (diagnostic for FC-13)
#   python3 AUD-P8-probe14.py > AUD-P8-probe14.out
import os,json,subprocess,socket,time,shutil,random,sys,collections,atexit
RUN="/tmp/claude-1000/s8/p14/run"; PORT=28444; DB=RUN+"/db"
BIN=os.environ.get("BIN","/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db")
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n')
try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); print("PORT BUSY"); sys.exit(3)
except OSError: pass
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
def _stop():
    p.terminate()
    try: p.wait(60)
    except Exception: p.kill()
    for _ in range(300):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); time.sleep(0.1)
        except OSError: break
atexit.register(_stop)
for _ in range(300):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=900)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
q({"mode":"add-dir","dir":"a"})
for o,ix in(("ix",["n"]),("nx",[])): q({"mode":"create-object","dir":"a","object":o,"splits":16,"max_key":10,"fields":["n:int"],"indexes":ix})
random.seed(3); truth={}
for c in range(2):
    recs=[]
    for i in range(c*100000,(c+1)*100000):
        v=random.randint(0,999); truth["k%07d"%i]=v; recs.append({"key":"k%07d"%i,"value":{"n":v}})
    for o in("ix","nx"): q({"mode":"bulk-insert","dir":"a","object":o,"records":recs})
    # per chunk: which keys are present in ix index vs truth
    seen={}
    for v in range(1000):
        r=json.loads(q({"mode":"find","dir":"a","object":"ix","criteria":[{"field":"n","op":"eq","value":str(v)}],"limit":1000000}))
        for x in r: seen[x["key"]]=v
    have=set(truth); lost=[k for k in have if k not in seen]; wrong=[k for k in seen if truth.get(k)!=seen[k]]
    print("after request %d: records %d  reachable via index %d  lost %d  under-wrong-value %d"%(c+1,len(have),len(seen),len(lost),len(wrong)))
    byv=collections.Counter(truth[k] for k in lost); print("   lost by value (top):",byv.most_common(8))
    print("   lost key numbers: min %s max %s; chunk membership %s"%(min(lost) if lost else None,max(lost) if lost else None,collections.Counter(int(k[1:])//100000 for k in lost)))
    ks=sorted(lost)[:5]; print("   sample lost:",ks,[truth[k] for k in ks])
    # kf shard of lost keys isn't visible; check by key mod patterns
    print("   lost by key%16:",sorted(collections.Counter(int(k[1:])%16 for k in lost).items())[:16])
