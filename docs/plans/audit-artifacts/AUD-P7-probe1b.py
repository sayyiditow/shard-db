# AUD Phase 3 slice 7, probe 1b: follow-ups to probe 1 (sequence).
#  - keyfile truncation on a HEALTHY, mapped object (probe 1 ran it on an already-broken object)
#  - text protocol with the argument order the server actually uses (cmd,dir,obj,name,action)
#  - exact no-lost-update count and torn-read rate
#   python3 AUD-P7-probe1b.py > AUD-P7-probe1b.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p1b/run"; PORT=48416; DB=RUN+"/db"
def launch(strict=False,fresh=False):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else ""))
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    ok=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); ok=True; break
        except OSError: time.sleep(0.1)
    return p,ok
def stop(p):
    if p.poll() is None: p.terminate()
    try: p.wait(20)
    except Exception: p.kill(); p.wait()
def signame(p):
    rc=p.poll()
    if rc is None: return "alive"
    if rc<0: return "KILLED by signal %d (%s)"%(-rc,{7:"SIGBUS",11:"SIGSEGV",6:"SIGABRT",15:"SIGTERM",9:"SIGKILL"}.get(-rc,"?"))
    return "exited %d"%rc
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=120)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
def q(o,tok=None):
    o=dict(o)
    if tok: o["auth"]=tok
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def show(label,o,tok=None,w=52):
    r=q(o,tok); print("%-*s => %s   [daemon: %s]"%(w,label,r[:260].replace("\n","\\n"),signame(p))); return r
def hdr(t): print("\n== "+t)
def up(n,rest): return "../"*n+rest
def logtail(n=5): return "".join(open(RUN+"/out.txt").readlines()[-n:]).rstrip()

p,ok=launch(fresh=True); assert ok, logtail()
q({"mode":"add-dir","dir":"a"}); q({"mode":"add-dir","dir":"b"}); q({"mode":"add-dir","dir":"c"})
for d,o in (("a","victim"),("b","other"),("c","ok")):
    q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
    for i in range(5): q({"mode":"insert","dir":d,"object":o,"key":"k%d"%i,"value":{"n":i,"s":"v"}})
q({"mode":"add-token","token":"ta_rw","dir":"a","perm":"rw"}); q({"mode":"add-token","token":"adm","perm":"rwx"})
stop(p); p,ok=launch(strict=True); assert ok, logtail()

hdr("A. in-place truncate (sequence next) of a keyfile shard on a HEALTHY object, caller ta_rw (tenant a rw)")
show("warm b/other (adm get k1)",{"mode":"get","dir":"b","object":"other","key":"k1"},"adm")
show("adm count b/other",{"mode":"count","dir":"b","object":"other"},"adm")
print("   kf shards:",sorted(os.listdir(DB+"/b/other/data/kf"))[:4],"size before:",os.path.getsize(DB+"/b/other/data/kf/000.kf"))
show("ta_rw: next on b/other data/kf/000.kf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/data/kf/000.kf"),"action":"next"},"ta_rw")
time.sleep(0.5); print("   after the truncate: daemon",signame(p),"| kf/000.kf size now:",os.path.getsize(DB+"/b/other/data/kf/000.kf"))
show("adm get b/other k2",{"mode":"get","dir":"b","object":"other","key":"k2"},"adm")
show("adm count b/other",{"mode":"count","dir":"b","object":"other"},"adm")
time.sleep(0.5); print("   daemon:",signame(p))
print("   daemon stderr tail:\n"+logtail(6))
if p.poll() is None: stop(p)
p,ok=launch(strict=True); print("   restart with the truncated shard: up=%s"%ok)
show("AFTER RESTART adm count b/other",{"mode":"count","dir":"b","object":"other"},"adm")
show("AFTER RESTART adm get b/other k3",{"mode":"get","dir":"b","object":"other","key":"k3"},"adm")
print("   log tail:\n"+logtail(4))

hdr("B. durable-replace variant (sequence reset -> temp + rename) on a healthy mapped object")
show("warm c/ok (adm get k1)",{"mode":"get","dir":"c","object":"ok","key":"k1"},"adm")
show("ta_rw: reset on c/ok data/kf/000.kf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"c/ok/data/kf/000.kf"),"action":"reset"},"ta_rw")
show("adm get c/ok k2",{"mode":"get","dir":"c","object":"ok","key":"k2"},"adm")
show("adm insert c/ok kx",{"mode":"insert","dir":"c","object":"ok","key":"kx","value":{"n":9,"s":"v"}},"adm")
time.sleep(0.5); print("   daemon:",signame(p))
if p.poll() is None: stop(p)
p,ok=launch(strict=True); print("   restart: up=%s"%ok)
show("AFTER RESTART adm count c/ok",{"mode":"count","dir":"c","object":"ok"},"adm")
show("AFTER RESTART adm get c/ok k2",{"mode":"get","dir":"c","object":"ok","key":"k2"},"adm")

hdr("C. text protocol from a trusted address (cmd,dir,object,name,action)")
stop(p); p,ok=launch(strict=False); assert ok
c=C(); print("   text sequence next            =>",c.q("sequence\x1Fa\x1Fvictim\x1Fs\x1Fnext"))
print("   text sequence, name traverses =>",c.q("sequence\x1Fa\x1Fvictim\x1F"+up(4,"b/other/planted2")+"\x1Fnext")); c.s.close()
print("   no token, trusted address: %s exists=%s content=%r"%(DB+"/b/other/planted2",os.path.exists(DB+"/b/other/planted2"),open(DB+"/b/other/planted2").read() if os.path.exists(DB+"/b/other/planted2") else None))

hdr("D. exact counts: 8 threads x 400 `next` (no lost updates?), then torn-read rate")
stop(p); p,ok=launch(strict=True); assert ok
def worker(kind,n,out):
    try:
        c=C(); last=-1
        for _ in range(n):
            if kind=="next":
                c.q({"mode":"sequence","dir":"a","object":"victim","name":"x","action":"next","auth":"ta_rw"}); out[0]+=1
            else:
                r=c.q({"mode":"sequence","dir":"a","object":"victim","name":"y","action":"current","auth":"ta_rw"})
                try: v=json.loads(r)["value"]
                except Exception: out[2]+=1; continue
                out[1]+=1
                if v==0: out[2]+=1
                elif v<last: out[3]+=1
                last=max(last,v)
        c.s.close()
    except Exception as e: out[4]+=1
out=[0]*5
ts=[threading.Thread(target=worker,args=("next",400,out)) for _ in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
print("   next calls:",out[0],"| final value:",q({"mode":"sequence","dir":"a","object":"victim","name":"x","action":"current"},"adm"))
out=[0]*5; stopat=time.time()+4.0
def mix(kind):
    o=[0]*5; c=C(); last=-1
    while time.time()<stopat:
        if kind=="next": c.q({"mode":"sequence","dir":"a","object":"victim","name":"y","action":"next","auth":"ta_rw"}); o[0]+=1
        else:
            r=c.q({"mode":"sequence","dir":"a","object":"victim","name":"y","action":"current","auth":"ta_rw"})
            try: v=json.loads(r)["value"]
            except Exception: o[2]+=1; continue
            o[1]+=1
            if v==0: o[2]+=1
            elif v<last: o[3]+=1
            last=max(last,v)
    c.s.close(); return o
res=[None]*16
ts=[threading.Thread(target=lambda i=i: res.__setitem__(i,mix("next" if i<8 else "current"))) for i in range(16)]
[t.start() for t in ts]; [t.join() for t in ts]
nxt=sum(r[0] for r in res[:8]); cur=[r for r in res[8:]]
tot=sum(r[1] for r in cur); zero=sum(r[2] for r in cur); back=sum(r[3] for r in cur)
print("   4 s, 8 next + 8 current on one counter: next=%d, current=%d, current answered 0: %d (%.1f%%), went backwards vs an earlier reply on the same connection: %d"%(nxt,tot,zero,100.0*zero/max(tot,1),back))

hdr("E. clean restart persistence")
for i in range(3): q({"mode":"sequence","dir":"a","object":"victim","name":"p","action":"next"},"adm")
q({"mode":"sequence","dir":"a","object":"victim","name":"pb","action":"next-batch","batch":10},"adm")
stop(p); p,ok=launch(strict=True); assert ok
show("AFTER RESTART p current",{"mode":"sequence","dir":"a","object":"victim","name":"p","action":"current"},"adm")
show("AFTER RESTART pb current",{"mode":"sequence","dir":"a","object":"victim","name":"pb","action":"current"},"adm")
stop(p)
sys.exit(0)
