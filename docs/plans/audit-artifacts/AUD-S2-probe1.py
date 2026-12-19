# Security slice B probe 1: damaged index files (.idx btree, .bm bitmap) -> daemon liveness / hangs on indexed queries.
import sys,glob,os,random,subprocess,time,shutil; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
N=1500
def load():
    J({"mode":"create-object","dir":"default","object":"o","splits":8,"max_key":16,
       "fields":["name:varchar:20","city:varchar:12","n:int","st:enum(a,b,c,d)","flag:bool"],
       "indexes":["name","city","n","st:bitmap","flag:bitmap","city+n"]})
    recs={"k%05d"%i:{"name":"nm%d"%(i*7%997),"city":"c%d"%(i%40),"n":i,"st":"abcd"[i%4],"flag":i%2==0} for i in range(N)}
    import json
    for lo in range(0,N,500):
        part={k:recs[k] for k in list(recs)[lo:lo+500]}
        J({"mode":"bulk-insert","dir":"default","object":"o","records":part})
QS=[{"mode":"find","dir":"default","object":"o","criteria":[{"field":"name","op":"eq","value":"nm5"}],"limit":50},
    {"mode":"find","dir":"default","object":"o","criteria":[{"field":"n","op":"between","value":[10,900]}],"limit":50},
    {"mode":"find","dir":"default","object":"o","criteria":[{"field":"name","op":"starts","value":"nm1"}],"limit":50},
    {"mode":"find","dir":"default","object":"o","criteria":[{"field":"name","op":"contains","value":"m9"}],"limit":50},
    {"mode":"find","dir":"default","object":"o","criteria":[{"field":"n","op":"gte","value":0}],"order_by":"n","cursor":None,"limit":20},
    {"mode":"find","dir":"default","object":"o","criteria":[{"field":"city","op":"eq","value":"c3"},{"field":"n","op":"gt","value":100}],"limit":50},
    {"mode":"count","dir":"default","object":"o","criteria":[{"field":"st","op":"eq","value":"b"},{"field":"flag","op":"eq","value":True}]},
    {"mode":"count","dir":"default","object":"o","criteria":[{"or":[{"field":"name","op":"eq","value":"nm1"},{"field":"n","op":"lt","value":50}]}]},
    {"mode":"aggregate","dir":"default","object":"o","aggregates":[{"fn":"count","as":"c"}],"group_by":"st"},
    {"mode":"aggregate","dir":"default","object":"o","aggregates":[{"fn":"sum","field":"n","as":"s"}],"group_by":"city"}]
def damage(mode,seed):
    rnd=random.Random(seed); files=sorted(glob.glob(C.DB+"/default/o/indexes/*/*.idx")+glob.glob(C.DB+"/default/o/indexes/*/*.bm")+glob.glob(C.DB+"/default/o/indexes/*/*/*.idx"))
    n=0
    for f in files:
        sz=os.path.getsize(f)
        if sz==0: continue
        with open(f,"r+b") as fh:
            if mode=="flip":
                for _ in range(int(os.environ.get("FLIPS","8"))):
                    fh.seek(rnd.randrange(sz)); fh.write(bytes([rnd.randrange(256)]))
            elif mode=="hdr":
                fh.seek(0); fh.write(bytes(rnd.randrange(256) for _ in range(min(96,sz))))
            elif mode=="zeropage":
                p=rnd.randrange(max(1,sz//4096))*4096; fh.seek(p); fh.write(b"\0"*min(4096,sz-p))
            elif mode=="trunc":
                fh.truncate(sz//2 if sz>8192 else sz//3)
            elif mode=="pagefill":   # fill one page with 0xFF
                p=rnd.randrange(max(1,sz//4096))*4096; fh.seek(p); fh.write(b"\xff"*min(4096,sz-p))
        n+=1
    return n
results=[]
for mode in os.environ.get("MODES","flip,hdr,zeropage,trunc,pagefill").split(","):
    for seed in range(int(sys.argv[1]) if len(sys.argv)>1 else 3):
        start("s3",28740); 
        try:
            load(); stop(); n=damage(mode,seed*101+7)
            C.restart(); alive=C.p.poll() is None
            line="%-9s seed=%d files=%d start_alive=%s"%(mode,seed,n,alive)
            if alive:
                errs=0;empty=0
                for i,m in enumerate(QS+[{"mode":"reindex","dir":"default","object":"o"},QS[0],QS[8]]):
                    t=time.time()
                    try: r=q(m)
                    except Exception as e: r="EXC "+type(e).__name__
                    dt=time.time()-t
                    if C.p.poll() is not None: line+="  DIED@q%d(%s) rc=%s"%(i,m["mode"],C.p.returncode); break
                    if dt>20: line+="  SLOW@q%d(%.0fs)"%(i,dt)
                    if r.startswith("EXC"): line+="  %s@q%d"%(r,i)
                    if '"error"' in r[:40]: errs+=1
                    elif r.strip() in ("[]","0"): empty+=1
            if alive: line+="  errors=%d empty=%d"%(errs,empty)
            print(line,flush=True)
            if C.p.poll() is not None or "SLOW" in line:
                os.makedirs("/tmp/claude-1000/s2crash",exist_ok=True)
                shutil.copy(C.RUN+"/out.txt","/tmp/claude-1000/s2crash/%s-%d.out"%(mode,seed))
        finally: stop()
