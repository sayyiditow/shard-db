# AUD Phase 3 slice 8, probe 10: where do indexed results go missing at scale? (bulk-insert, restart, reindex)
#   python3 AUD-P8-probe10.py > AUD-P8-probe10.out
import os,json,subprocess,socket,time,shutil,random,sys
RUN="/tmp/claude-1000/s8/p10/run"; PORT=28440; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
QB=int(sys.argv[1]) if len(sys.argv)>1 else 256
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
def launch(qb):
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport QUERY_BUFFER_MB={qb}\n')
    pr=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(600):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return pr
        except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=900)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def cnt(o,crit): return q({"mode":"count","dir":"a","object":o,"criteria":crit}).strip()
def stage(label):
    out=[]
    for crit in([{"field":"n","op":"eq","value":"0"}],[{"field":"n","op":"lt","value":"10"}],[{"field":"n","op":"gte","value":"0"}],[{"field":"t","op":"contains","value":"kaka"}]):
        a,b=cnt("big",crit),cnt("bigx",crit); out.append("%s/%s%s"%(a,b,"" if a==b else "!"))
    print("%-34s ix/scan: n=0 %s | n<10 %s | n>=0 %s | contains kaka %s"%(label,*out))
p=launch(QB)
q({"mode":"add-dir","dir":"a"})
F=["s:varchar:20","n:int","t:varchar:16"]
for o,ix in(("big",["n","t:trigram"]),("bigx",[])):
    q({"mode":"create-object","dir":"a","object":o,"splits":16,"max_key":10,"fields":F,"indexes":ix})
random.seed(3); syl=["ka","ro","mi","tu","ve","lo","an","zi","pe","su"]
N=300000; CH=50000
for c in range(0,N,CH):
    recs=[{"key":"k%07d"%i,"value":{"s":random.choice(syl)+random.choice(syl),"n":random.randint(0,999),"t":"".join(random.choice(syl) for _ in range(3))}} for i in range(c,c+CH)]
    for o in("big","bigx"):
        r=q({"mode":"bulk-insert","dir":"a","object":o,"records":recs})
        if '"inserted"' not in r: print("bulk",o,c,r[:100])
    stage("after chunk %d"%(c//CH+1))
p.terminate(); print("shutdown rc",p.wait(120)); p=launch(QB); stage("after clean restart")
print("reindex:",q({"mode":"reindex","dir":"a","object":"big"})[:100])
stage("after reindex")
p.terminate(); p.wait(120)
