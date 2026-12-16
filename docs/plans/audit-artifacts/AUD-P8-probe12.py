# AUD Phase 3 slice 8, probe 12: query buffer cap (QUERY_BUFFER_MB=8) on large KeySet / candidate plans, after reindex.
# Reuses the 600k-record db built by probe 8.
#   python3 AUD-P8-probe12.py > AUD-P8-probe12.out
import os,json,subprocess,socket,time,atexit,sys
RUN="/tmp/claude-1000/s8/p8/run"; PORT=28442; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
def launch(qb):
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport QUERY_BUFFER_MB={qb}\n')
    pr=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out12.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(600):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return pr
        except OSError: time.sleep(0.1)
def stop(pr):
    pr.terminate(); pr.wait(120)
    for _ in range(600):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); time.sleep(0.1)
        except OSError: break
try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); print("PORT BUSY"); sys.exit(3)
except OSError: pass
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=900)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
p=launch(256); atexit.register(lambda: stop(p))
print("reindex big:",q({"mode":"reindex","dir":"a","object":"big"})[:80])
stop(p); p=launch(8)
def both(label,crit,mode="count",extra=None):
    out=[]
    for o in("big","bigx"):
        r={"mode":mode,"dir":"a","object":o,"criteria":crit}
        if mode=="find": r["limit"]=3000000
        if extra: r.update(extra)
        t=q(r).strip()
        if mode=="find":
            try: t="rows=%d"%len(json.loads(t))
            except Exception: t=t[:90].replace("\n","\\n")
        out.append(t[:90].replace("\n","\\n"))
    print("%-42s ix=%-34s scan=%s%s"%(label,out[0],out[1],"" if out[0]==out[1] else "   <<< DIFF"))
both("n in 5000 values",[{"field":"n","op":"in","value":",".join(str(i) for i in range(5000))}])
both("n lt 900",[{"field":"n","op":"lt","value":"900"}])
both("n lt 900 (find)",[{"field":"n","op":"lt","value":"900"}],"find")
both("or: n<400 or n>600",[{"or":[{"field":"n","op":"lt","value":"400"},{"field":"n","op":"gt","value":"600"}]}])
both("or find: n<400 or n>600",[{"or":[{"field":"n","op":"lt","value":"400"},{"field":"n","op":"gt","value":"600"}]}],"find")
both("and: n<900 and n>=100 (intersect)",[{"field":"n","op":"lt","value":"900"},{"field":"n","op":"gte","value":"100"}])
both("and find: n<900 and n>=100",[{"field":"n","op":"lt","value":"900"},{"field":"n","op":"gte","value":"100"}],"find")
both("trigram contains k",[{"field":"t","op":"contains","value":"k"}])
both("trigram contains kaka (count)",[{"field":"t","op":"contains","value":"kaka"}])
both("trigram contains kaka (find)",[{"field":"t","op":"contains","value":"kaka"}],"find")
both("n eq 5 find",[{"field":"n","op":"eq","value":"5"}],"find")
both("order_by t unindexed limit 5",[],"find",{"order_by":"s","limit":5})
both("cursor n total",[],"find",{"order_by":"n","cursor":None,"total":True,"limit":3})
p.terminate()
