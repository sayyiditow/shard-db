# AUD Phase 3 slice 8, probe 9: drill-down on scale findings (trigram contains, large `in`, timeout partials).
# Reuses the db built by probe 8 (must have been run first; same RUN dir).
#   python3 AUD-P8-probe9.py > AUD-P8-probe9.out
import os,json,subprocess,socket,time
RUN="/tmp/claude-1000/s8/p8/run"; PORT=28439; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport QUERY_BUFFER_MB=256\n')
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out9.txt","a"),stderr=subprocess.STDOUT)
for _ in range(300):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=600)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
def keys(o,crit):
    r=json.loads(q({"mode":"find","dir":"a","object":o,"criteria":crit,"limit":1000000}))
    return {x["key"]:x["value"] for x in r}
c=[{"field":"t","op":"contains","value":"kaka"}]
a,b=keys("big",c),keys("bigx",c)
miss=sorted(set(b)-set(a)); extra=sorted(set(a)-set(b))
print("trigram contains kaka: ix",len(a),"scan",len(b),"missing from ix",len(miss),"extra in ix",len(extra))
for k in miss[:8]: print("   missing",k,b[k]["t"])
# are the 'missing' records just those where kaka starts at offset 0/3/6 or overlaps?
import collections
pos=collections.Counter(b[k]["t"].find("kaka") for k in miss); print("   first-index of 'kaka' in missing:",dict(pos))
pos=collections.Counter(a[k]["t"].find("kaka") for k in a); print("   first-index of 'kaka' in found:  ",dict(pos))
for pat in["kaka","akak","karo","roka","kamikami","mi","ka","kakaka","kak","aka"]:
    x=len(keys("big",[{"field":"t","op":"contains","value":pat}])); y=len(keys("bigx",[{"field":"t","op":"contains","value":pat}]))
    print("contains %-9r ix %-7d scan %-7d %s"%(pat,x,y,"OK" if x==y else "DIFF"))
# same via count and via like %x%
for pat in["kaka","akak"]:
    print("count contains",pat,q({"mode":"count","dir":"a","object":"big","criteria":[{"field":"t","op":"contains","value":pat}]}).strip(),"like %x%",q({"mode":"count","dir":"a","object":"big","criteria":[{"field":"t","op":"like","value":"%"+pat+"%"}]}).strip(),"scan",q({"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"t","op":"contains","value":pat}]}).strip())
# large `in`
for n in(1,10,100,1000,2000,4000,4096,4097,5000,10000):
    vals=",".join(str(i) for i in range(n)); exp=sum(1 for i in range(n) if i<1000)
    r1=q({"mode":"count","dir":"a","object":"big","criteria":[{"field":"n","op":"in","value":vals}]}).strip()
    r2=q({"mode":"count","dir":"a","object":"bigx","criteria":[{"field":"n","op":"in","value":vals}]}).strip()
    print("in %5d values (%d in-range): indexed %-8s scan %-8s"%(n,exp,r1,r2))
# timeout partial
full=len(json.loads(q({"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"limit":1000000})))
print("regex full find rows",full)
for tm in(1,3,10,30):
    r=q({"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"limit":1000000,"timeout_ms":tm})
    try: n=len(json.loads(r)); tail="valid JSON array, no timeout marker"
    except Exception: n=-1; tail=r[-80:]
    print("find timeout_ms=%d -> rows %s of %d (%s)"%(tm,n,full,tail))
    r=q({"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"limit":1000000,"timeout_ms":tm,"format":"csv"}); print("   csv rows",r.count("\n")-1)
    r=q({"mode":"find","dir":"a","object":"bigx","criteria":[{"field":"s","op":"regex","value":"^ka.*zi$"}],"limit":1000000,"timeout_ms":tm,"order_by":"n"}); print("   ordered ->",r[:90].replace("\n","\\n"))
p.terminate(); p.wait(30)
