# AUD Phase 3 slice 8, probe 7: read-token auth matrix for find/count/explain/cursor/NQL (strict mode).
#   python3 AUD-P8-probe7.py > AUD-P8-probe7.out
import os,json,subprocess,socket,time,shutil
RUN="/tmp/claude-1000/s8/p7/run"; PORT=28437; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
def launch(strict):
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else ""))
    p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(150):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return p
        except OSError: time.sleep(0.1)
def q(o,tok=None):
    if isinstance(o,dict) and tok: o=dict(o,auth=tok)
    elif isinstance(o,str) and tok: o=o+" --auth "+tok
    s=socket.create_connection(("127.0.0.1",PORT),timeout=60)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<20)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
p=launch(False)
for d in("a","b"):
    q({"mode":"add-dir","dir":d})
    for o in("o1","o2"):
        q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":8,"fields":["n:int"],"indexes":["n"]})
        q({"mode":"insert","dir":d,"object":o,"key":"k1","value":{"n":1}})
for t,kw in[("g_r",{"perm":"r"}),("ta_r",{"dir":"a","perm":"r"}),("ta_rw",{"dir":"a","perm":"rw"}),("oa1_r",{"dir":"a","object":"o1","perm":"r"}),("tb_r",{"dir":"b","perm":"r"})]:
    q(dict({"mode":"add-token","token":t},**kw))
p.terminate(); p.wait(20); p=launch(True)
def show(label,o,tok):
    r=q(o,tok); print("%-44s %-6s => %s"%(label,tok or "none",r[:80].replace("\n","\\n")))
reqs=[("find a/o1",{"mode":"find","dir":"a","object":"o1","criteria":[]}),("count a/o1",{"mode":"count","dir":"a","object":"o1","criteria":[]}),
 ("count a/o2",{"mode":"count","dir":"a","object":"o2","criteria":[{"field":"n","op":"eq","value":"1"}]}),
 ("find b/o1",{"mode":"find","dir":"b","object":"o1","criteria":[]}),
 ("explain a/o1",{"mode":"find","dir":"a","object":"o1","criteria":[],"explain":True}),
 ("cursor a/o1",{"mode":"find","dir":"a","object":"o1","criteria":[],"order_by":"n","cursor":None,"total":True}),
 ("NQL count a o1",'count a o1 "n = 1"'),("NQL find b o1",'find b o1 "n = 1"')]
for tok in(None,"bogus","g_r","ta_r","ta_rw","oa1_r","tb_r"):
    for label,o in reqs: show(label,o,tok)
p.terminate(); p.wait(20)
