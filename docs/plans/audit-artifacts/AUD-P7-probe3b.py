# AUD Phase 3 slice 7, probe 3b: focused redo of T8 (concurrent add/remove-token) and T7b (loader overflow).
#   python3 AUD-P7-probe3b.py > AUD-P7-probe3b.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p3b/run"; PORT=48420; DB=RUN+"/db"; ADM="adm"
def launch(fresh=False,extra=""):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    os.makedirs(DB,exist_ok=True)
    if fresh: open(DB+"/tokens.conf","w").write(ADM+"\n")   # seed the admin token on disk; no wire bootstrap needed
    try: socket.create_connection(("127.0.0.1",PORT),timeout=0.4).close(); raise SystemExit("port busy - orphan")
    except OSError: pass
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport DISABLE_LOCALHOST_TRUST=1\n'+extra)
    n0=len(open(RUN+"/out.txt").read()) if os.path.exists(RUN+"/out.txt") else 0
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    ok=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); ok=True; break
        except OSError: time.sleep(0.1)
    return p,ok,n0
def stop(p,kill=False):
    if p.poll() is None: p.kill() if kill else p.terminate()
    try: p.wait(20)
    except Exception: p.kill(); p.wait()
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=180)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
class CA(C):
    def q(s,o):
        o=dict(o); o["auth"]=ADM; return C.q(s,o)
def q(o,tok=ADM):
    o=dict(o)
    if tok: o["auth"]=tok
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def tl():
    r=q({"mode":"list-tokens"})
    try: return json.loads(r)
    except Exception: return r
def valid(tok,mode="stats"):
    r=q({"mode":mode,"dir":"default","object":"u"},tok); return "auth failed" not in r and "unauthorized" not in r
def allfiles(): return {os.path.join(d,f).replace(DB+"/",""):[l for l in open(os.path.join(d,f)).read().split("\n") if l] for d,_,fs in os.walk(DB) for f in fs if f=="tokens.conf"}

print("== T8redo: 8 threads x 50 add-token then remove-token, strict auth, sane table")
p,ok,n0=launch(fresh=True); assert ok
c=CA(); c.q({"mode":"add-token","token":"g_r","perm":"r"}); c.s.close()
stop(p); p,ok,n0=launch(); assert ok
names=["k%03d"%i for i in range(400)]; errs=[]; fails=[]
def par(mode):
    def w(sub):
        try:
            c=CA()
            for n in sub:
                r=c.q({"mode":mode,"token":n,"perm":"r"})
                if mode=="add-token" and '"token_added"' not in r and len(fails)<3: fails.append(r.replace("\n",""))
            c.s.close()
        except Exception as e: errs.append(repr(e))
    ts=[threading.Thread(target=w,args=(names[i::8],)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
base=len(tl())
par("add-token")
good=sum(valid(n,"count") for n in names); files=allfiles(); nlines=sum(len(v) for v in files.values())
listed=tl()
if not isinstance(listed,list): print("   LIST-TOKENS BROKE:",listed); sys.exit(1)
print("   after adds: listed=%s (base %d + 400 = %d) | all 400 authenticate: %s | lines in all tokens.conf files=%d | sample failures %s | errors %s"%(
    (len(listed) if isinstance(listed,list) else listed), base, base+400, good==400, nlines, fails, errs[:2]))
gfile=allfiles().get("tokens.conf",[])
print("   memory set == file set (global scope): %s"%(sorted(t["token"] for t in listed if t["scope"]=="global")==sorted(l.split(":")[0] for l in gfile)))
par("remove-token")
good=sum(valid(n,"count") for n in names)
print("   after removes: listed=%d | tokens still authenticating: %d | lines=%d"%(len(tl()),good,sum(len(v) for v in allfiles().values())))

print("== T7bredo: restart with 301 lines on disk (adm first), TOKEN_CAP=64")
stop(p)
tmp=DB+"/tokens.conf.probe.tmp"
open(tmp,"w").write(ADM+"\n"+"\n".join("ovf%03d"%i for i in range(300))+"\n"); os.replace(tmp,DB+"/tokens.conf")
p,ok,n0=launch(extra="export TOKEN_CAP=64\n"); assert ok
ls=tl()
if not isinstance(ls,list): print("   LIST-TOKENS BROKE:",ls); sys.exit(1)
print("   listed=%s | adm authenticates: %s | ovf000..: %s"%(len(ls) if isinstance(ls,list) else ls,valid(ADM,"stats"),valid("ovf000","count")))
print("   stderr 'token store full' lines: %d (300 of 301 could not fit 64 slots minus adm... expect 301-64=237)"%open(RUN+"/out.txt").read()[n0:].count("token store full"))
print("   scopes of listed:",sorted(set(t["scope"] for t in ls)))
stop(p)
open(tmp,"w").write(ADM+"\n"); os.replace(tmp,DB+"/tokens.conf")
sys.exit(0)
