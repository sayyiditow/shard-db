import sys,os,json,base64,threading,time
import importlib.util
spec=importlib.util.spec_from_file_location("h",os.path.join(os.path.dirname(__file__),"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.ROOT="/tmp/claude-1000/s6/run3"; h.PORT=48414
import shutil; shutil.rmtree(h.ROOT,ignore_errors=True); os.makedirs(h.ROOT+"/db/d",exist_ok=True)
open(h.ROOT+"/db/tokens.conf","w").write("adm:rwx\nwtok:rw\nrtok:r\n")
_w=open
def start_strict():
    p=h.start(fresh=False); h.stop(p)
    open(h.ROOT+"/db.env","a").write("export DISABLE_LOCALHOST_TRUST=1\n")
    import subprocess,socket
    pr=subprocess.Popen([h.BIN,"server"],cwd=h.ROOT,stdout=open(h.ROOT+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(60):
        try: socket.create_connection(("127.0.0.1",h.PORT),timeout=1).close(); return pr
        except OSError: time.sleep(.2)
p=start_strict()
c=h.C()
b=lambda s: base64.b64encode(s if isinstance(s,bytes) else s.encode()).decode()
def q(o,tok="adm",show=True):
    o=dict(o); o["auth"]=tok; r=h.C().q(o)
    if show: print(tok,json.dumps({k:v for k,v in o.items() if k not in("auth","data")})[:120],"=>",r[:200].replace("\n"," "))
    return r
q({"mode":"create-object","dir":"d","object":"f","splits":8,"max_key":16,"fields":["a:int"]})
print("== perms")
for tok in ["rtok","wtok","adm","bad"]:
    for m,ex in [("put-file",{"filename":"p.txt","data":b("x")}),("get-file",{"filename":"p.txt"}),("get-file-path",{"filename":"p.txt"}),("list-files",{}),("delete-file",{"filename":"p.txt"}),("put-file",{"path":"/etc/hostname"})]:
        d={"mode":m,"dir":"d","object":"f"}; d.update(ex); q(d,tok)
h.stop(p)
sys.exit(0)
print("== if_not_exists race, 8MB payload, 12 threads")
big=b(b"z"*(6*1024*1024))
res=[]
def w(i):
    res.append(h.C().q({"mode":"put-file","dir":"d","object":"f","filename":"race.bin","data":big,"if_not_exists":True,"auth":"adm"}))
for rnd in range(3):
    res.clear(); q({"mode":"delete-file","filename":"race.bin","dir":"d","object":"f"},show=False)
    ts=[threading.Thread(target=w,args=(i,)) for i in range(12)]; [t.start() for t in ts]; [t.join() for t in ts]
    print("round",rnd,"stored:",sum('"stored"' in r for r in res),"exists:",sum('file exists' in r for r in res))
h.stop(p)
