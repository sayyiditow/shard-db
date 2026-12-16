# AUD Phase 3 slice 8, probe 11: minimise the indexed-range loss after incremental bulk-insert.
#   python3 AUD-P8-probe11.py > AUD-P8-probe11.out
import os,json,subprocess,socket,time,shutil,random,sys
RUN="/tmp/claude-1000/s8/p11/run"; PORT=28441; DB=RUN+"/db"
BIN=os.environ.get("BIN","/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db")
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n')
try:
    socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); print("PORT BUSY: stale daemon, aborting"); sys.exit(3)
except OSError: pass
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
for _ in range(300):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
import atexit
def _stop():
    try: p.terminate(); p.wait(60)
    except Exception: pass
    for _ in range(600):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); time.sleep(0.1)
        except OSError: break
atexit.register(_stop)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=900)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def cnt(o,crit): return q({"mode":"count","dir":"a","object":o,"criteria":crit}).strip()
def fnd(o,crit): return len(json.loads(q({"mode":"find","dir":"a","object":o,"criteria":crit,"limit":10000000})))
q({"mode":"add-dir","dir":"a"})
for o,ix in(("ix",["n"]),("nx",[])):
    q({"mode":"create-object","dir":"a","object":o,"splits":int(os.environ.get("SPL","16")),"max_key":10,"fields":["n:int"],"indexes":ix})
random.seed(3)
CH=int(os.environ.get("CH","50000")); NCH=int(os.environ.get("NCH","2")); VR=int(os.environ.get("VR","1000"))
for c in range(NCH):
    recs=[{"key":"k%07d"%i,"value":{"n":random.randint(0,VR-1)}} for i in range(c*CH,(c+1)*CH)]
    for o in("ix","nx"): q({"mode":"bulk-insert","dir":"a","object":o,"records":recs})
print("config splits=%s chunk=%d nchunks=%d valrange=%d"%(os.environ.get("SPL","16"),CH,NCH,VR))
for v in range(0,min(VR,12)):
    c=[{"field":"n","op":"eq","value":str(v)}]; print("eq %d: ix %s scan %s"%(v,cnt("ix",c),cnt("nx",c)))
for name,c in[("lt 10",[{"field":"n","op":"lt","value":"10"}]),("lte 9",[{"field":"n","op":"lte","value":"9"}]),("between 0 9",[{"field":"n","op":"between","value":"0","value2":"9"}]),("between 2 5",[{"field":"n","op":"between","value":"2","value2":"5"}]),("gt 990",[{"field":"n","op":"gt","value":"990"}]),("gte 500",[{"field":"n","op":"gte","value":"500"}]),("in 1,2,3",[{"field":"n","op":"in","value":"1,2,3"}]),("lt 500",[{"field":"n","op":"lt","value":"500"}])]:
    a,b=cnt("ix",c),cnt("nx",c); print("%-12s count ix %-7s scan %-7s find ix %-7d %s"%(name,a,b,fnd("ix",c),"" if a==b else "<<< MISMATCH"))
r=q({"mode":"reindex","dir":"a","object":"ix"}); c=[{"field":"n","op":"lt","value":"10"}]
print("after reindex lt 10: ix",cnt("ix",c),"scan",cnt("nx",c))
p.terminate(); p.wait(60)
for _ in range(600):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); time.sleep(0.1)
    except OSError: break
