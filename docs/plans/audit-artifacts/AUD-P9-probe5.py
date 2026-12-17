# AUD slice 9, probe 5: whole-table vs grouped vs find-based count(field) with NULLs, per type, indexed and not.
#   python3 AUD-P9-probe5.py > AUD-P9-probe5.out
import os,json,subprocess,socket,time,shutil
RUN="/tmp/claude-1000/s9/p5/run"; PORT=49105; DB=RUN+"/db"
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
J=lambda o: json.loads(q(o))
vals={"n":5,"sh":5,"l":5,"f":1.5,"d":2.5,"m":"3.00","b":True,"by":5,"dt":20240101,"dtt":20240101010101,"dtm":20240101010101123,"tm":"01:02:03","u":"11111111-1111-1111-1111-111111111111","e":"a","ip":"1.2.3.4","ip6":"::1","ts":1700000000000,"s":"v","g":"gg"}
T=["n:int","sh:short","l:long","f:float","d:double","m:numeric:10,2","b:bool","by:byte","dt:date","dtt:datetime","dtm:datetimems","tm:time","u:uuid","e:enum(a,b)","ip:ipv4","ip6:ipv6","ts:timestamp","s:varchar:20","g:varchar:8","k:int"]
q({"mode":"add-dir","dir":"a"})
for o,ix in (("ix",["n","l","d","m","e","s","g","dt","b"]),("nx",[])):
    q({"mode":"create-object","dir":"a","object":o,"splits":8,"max_key":12,"fields":T,"indexes":ix})
    r=q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":"r%03d"%i,"value":{"k":i%3,**(vals if i<40 else {})}} for i in range(100)]})
    print(o,"bulk",r[:60].strip())
print("expected non-NULL per field = 40 (k=100)")
for o in ("nx","ix"):
    for f in [t.split(":")[0] for t in T]:
        whole=J({"mode":"aggregate","dir":"a","object":o,"aggregates":[{"fn":"count","field":f,"alias":"c"}]})["c"]
        grp=sum(x["c"] for x in J({"mode":"aggregate","dir":"a","object":o,"group_by":["k"],"aggregates":[{"fn":"count","field":f,"alias":"c"}]}))
        ex=J({"mode":"count","dir":"a","object":o,"criteria":[{"field":f,"op":"exists"}]})
        crit=J({"mode":"aggregate","dir":"a","object":o,"criteria":[{"field":"k","op":"gte","value":"0"}],"aggregates":[{"fn":"count","field":f,"alias":"c"}]})["c"]
        print(o,f,"whole",whole,"grouped",grp,"criteria",crit,"count-exists",ex,"" if whole==grp==ex==crit==40 else "<-- DIFF")
p.terminate()
