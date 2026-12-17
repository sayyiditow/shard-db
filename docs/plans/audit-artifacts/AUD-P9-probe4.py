# AUD slice 9, probe 4: NQL aggregate (raw wire) vs JSON equivalents, on the probe3 data shape.
#   python3 AUD-P9-probe4.py > AUD-P9-probe4.out
import os,json,subprocess,socket,time,shutil
RUN="/tmp/claude-1000/s9/p4/run"; PORT=49104; DB=RUN+"/db"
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
q({"mode":"add-dir","dir":"a"})
for o,ix in (("ix",["n","e","s","k"]),("nx",[])):
    q({"mode":"create-object","dir":"a","object":o,"splits":8,"max_key":12,"fields":["n:int","e:enum(a,b)","s:varchar:20","k:int","m:numeric:10,2"],"indexes":ix})
    q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":"r%03d"%i,"value":{"k":i%5,**({"n":i,"e":"a" if i%2 else "b","s":"v%d"%(i%3),"m":"%d.25"%i} if i<70 else {})}} for i in range(100)]})
def J(r):
    try: return json.loads(r)
    except Exception: return r
cases=[
 ("count()","count",[{"fn":"count","alias":"count"}],{}),
 ("sum(n),avg(n)","",[{"fn":"sum","field":"n","alias":"sum_n"},{"fn":"avg","field":"n","alias":"avg_n"}],{}),
 ("k > 2 | count()","",[{"fn":"count","alias":"count"}],{"criteria":[{"field":"k","op":"gt","value":"2"}]}),
 ("count(),sum(n) --group-by k --order-by k","",[{"fn":"count","alias":"count"},{"fn":"sum","field":"n","alias":"sum_n"}],{"group_by":["k"],"order_by":"k"}),
 ("count() --group-by e --order-by count:desc --limit 1","",[{"fn":"count","alias":"count"}],{"group_by":["e"],"order_by":"count","order":"desc","limit":1}),
 ("count() --group-by k --having 'count > 15' --order-by k","",[{"fn":"count","alias":"count"}],{"group_by":["k"],"having":[{"field":"count","op":"gt","value":"15"}],"order_by":"k"}),
 ("min(s),max(s),min(m) --group-by k --order-by k","",[{"fn":"min","field":"s","alias":"min_s"},{"fn":"max","field":"s","alias":"max_s"},{"fn":"min","field":"m","alias":"min_m"}],{"group_by":["k"],"order_by":"k"}),
 ("count(n) --group-by k --order-by k","",[{"fn":"count","field":"n","alias":"count_n"}],{"group_by":["k"],"order_by":"k"}),
]
for o in ("ix","nx"):
    for nq,_,aggs,extra in cases:
        # build NQL string
        if "|" in nq: f,a=[x.strip() for x in nq.split("|")]; line=f"aggregate a {o} '{f}' {a}"
        else: line=f"aggregate a {o} {nq}"
        nqlres=J(q(line))
        jr=J(q({"mode":"aggregate","dir":"a","object":o,"aggregates":aggs,**extra}))
        norm=lambda x: sorted(map(lambda y:json.dumps(y,sort_keys=True),x)) if isinstance(x,list) and "order_by" not in extra else x
        ok= norm(nqlres)==norm(jr)
        print("OK " if ok else "DIFF",o,line); 
        if not ok: print("   nql:",str(nqlres)[:250]); print("   json:",str(jr)[:250])
for line in ["aggregate a ix count() --group-by zz","aggregate a ix median(n)","aggregate a ix sum()","aggregate a ix count(n,k)","aggregate a ix count() --limit abc","aggregate a ix count() --limit -1","aggregate a ix count() --order-by zz","aggregate a ix 'k >' count()","aggregate a ix count() --having 'x'","aggregate a ix","aggregate a ix count() extra","aggregate a ix 'e = a' count() --filter 'k = 1'","aggregate a ix count() as c"]:
    print("##",line); print("  ->",q(line)[:200])
p.terminate()
