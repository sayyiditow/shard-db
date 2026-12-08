import sys,os,json,base64,threading,time,shutil,subprocess
import importlib.util
spec=importlib.util.spec_from_file_location("h",os.path.join(os.path.dirname(__file__),"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.ROOT="/tmp/claude-1000/s6/run2"; h.PORT=48413
p=h.start()
c=h.C()
def q(o,cl=None):
    r=(cl or c).q(o); print(json.dumps(o)[:140],"=>",r[:260].replace("\n"," ")); return r
b=lambda s: base64.b64encode(s if isinstance(s,bytes) else s.encode()).decode()
D=h.ROOT+"/db/d/f/files"
q({"mode":"create-object","dir":"d","object":"f","splits":8,"max_key":16,"fields":["a:int"]})
print("== if_not_exists race (20 parallel)")
res=[]
def w(i):
    cc=h.C(); res.append(cc.q({"mode":"put-file","dir":"d","object":"f","filename":"race.bin","data":b("w%d"%i),"if_not_exists":True}))
ts=[threading.Thread(target=w,args=(i,)) for i in range(20)]; [t.start() for t in ts]; [t.join() for t in ts]
print("stored replies:",sum('"stored"' in r for r in res),"of 20")
print("== list-files edge cases")
for n in ["a.txt","b.txt","c.log","A.TXT","x[1].txt","x*.txt","new\nline"]:
    q({"mode":"put-file","dir":"d","object":"f","filename":n,"data":b("1")})
for o in [{"pattern":"a"},{"pattern":"txt","match":"suffix"},{"pattern":"*.txt","match":"glob"},{"pattern":"x[1]*","match":"glob"},{"pattern":"[","match":"glob"},{"pattern":"x*","match":"prefix"},{"pattern":"","match":"contains"},{"match":""},{"match":"regex"},{"match":5},{"offset":-1},{"offset":"abc"},{"offset":99999},{"limit":-5},{"limit":0},{"limit":"2"},{"limit":99999999999},{"offset":2,"limit":2},{"offset":3000000000},{"pattern":"A","match":"prefix"},{"pattern":123}]:
    d={"mode":"list-files","dir":"d","object":"f"}; d.update(o); q(d)
print("== orphan temp visibility")
open(D+"/zz.tmp.123.456","w").write("torn")
q({"mode":"list-files","dir":"d","object":"f","pattern":"zz"})
print("== get-file edge")
os.mkdir(D+"/subdir"); open(D+"/subdir/in","w").write("x")
q({"mode":"get-file","dir":"d","object":"f","filename":"subdir"})
q({"mode":"delete-file","dir":"d","object":"f","filename":"subdir"})
q({"mode":"put-file","dir":"d","object":"f","filename":"subdir","data":b("x")})
q({"mode":"list-files","dir":"d","object":"f","pattern":"sub"})
os.symlink("/etc/hostname",D+"/sl")
q({"mode":"get-file","dir":"d","object":"f","filename":"sl"})
q({"mode":"delete-file","dir":"d","object":"f","filename":"sl"})
print("== big file")
open(D+"/big","wb").write(b"x"*(300*1024*1024))
t=time.time(); r=q({"mode":"get-file","dir":"d","object":"f","filename":"big"}); print(len(r),time.time()-t)
os.unlink(D+"/big")
print("== put-file larger than MAX_REQUEST_SIZE")
r=q({"mode":"put-file","dir":"d","object":"f","filename":"huge","data":b(b"y"*(200*1024*1024))})
print("== truncate / drop")
q({"mode":"truncate","dir":"d","object":"f"})
print("after truncate files:",len(os.listdir(D)))
print("== backup/restore")
q({"mode":"backup","dir":"d","object":"f"})
q({"mode":"delete-file","dir":"d","object":"f","filename":"a.txt"})
q({"mode":"drop-object","dir":"d","object":"f"})
print("dropped tree exists:",os.path.exists(h.ROOT+"/db/d/f"))
h.stop(p)
