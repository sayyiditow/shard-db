# AUD Phase 3 slice 8, probe 13: find/count/cursor while writers insert, update and delete.
# Invariants: no error objects, no duplicate keys within one response, sizes sane, daemon alive, count bounds.
#   python3 AUD-P8-probe13.py > AUD-P8-probe13.out
import os,json,subprocess,socket,time,shutil,random,threading,atexit,sys,collections
RUN="/tmp/claude-1000/s8/p13/run"; PORT=28443; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n')
try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); print("PORT BUSY"); sys.exit(3)
except OSError: pass
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
def _stop():
    p.terminate()
    try: p.wait(120)
    except Exception: p.kill()
atexit.register(_stop)
for _ in range(300):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=120)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<22)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
q({"mode":"add-dir","dir":"a"})
q({"mode":"create-object","dir":"a","object":"c","splits":8,"max_key":10,"fields":["n:int","s:varchar:16"],"indexes":["n","s"]})
q({"mode":"bulk-insert","dir":"a","object":"c","records":[{"key":"k%06d"%i,"value":{"n":i%100,"s":"v%d"%(i%50)}} for i in range(20000)]})
stop=time.time()+20; errs=collections.Counter(); ops=collections.Counter(); lock=threading.Lock()
def note(k,msg=None):
    with lock:
        ops[k]+=1
        if msg: errs[msg[:110]]+=1
def writer(w):
    r=random.Random(w); n=0
    while time.time()<stop:
        k="k%06d"%r.randint(0,40000); t=r.random()
        if t<.4: res=q({"mode":"insert","dir":"a","object":"c","key":k,"value":{"n":r.randint(0,99),"s":"v%d"%r.randint(0,49)}})
        elif t<.8: res=q({"mode":"update","dir":"a","object":"c","key":k,"value":{"n":r.randint(0,99)}})
        else: res=q({"mode":"delete","dir":"a","object":"c","key":k})
        note("write", res if res.startswith('{"error"') and "not found" not in res and "exists" not in res else None)
def reader(w):
    r=random.Random(100+w)
    while time.time()<stop:
        kind=r.choice(["find","count","cursor","or","order"]); v=str(r.randint(0,99))
        if kind=="find":
            res=q({"mode":"find","dir":"a","object":"c","criteria":[{"field":"n","op":"eq","value":v}],"limit":100000})
            try:
                rows=json.loads(res); ks=[x["key"] for x in rows]
                if len(ks)!=len(set(ks)): note("dupkey","duplicate keys in one find response")
                if any(x["value"].get("n")!=int(v) for x in rows): note("wrongrow","find returned row not matching n=%s"%v)
                note("find")
            except Exception: note("find","find bad reply: "+res[:80])
        elif kind=="count":
            res=q({"mode":"count","dir":"a","object":"c","criteria":[{"field":"n","op":"eq","value":v}]})
            note("count", None if res.strip().isdigit() else "count reply: "+res[:80])
        elif kind=="or":
            res=q({"mode":"count","dir":"a","object":"c","criteria":[{"or":[{"field":"n","op":"eq","value":v},{"field":"s","op":"eq","value":"v%d"%r.randint(0,49)}]}]})
            note("orcount", None if res.strip().isdigit() else "or count reply: "+res[:80])
        elif kind=="order":
            res=q({"mode":"find","dir":"a","object":"c","criteria":[{"field":"n","op":"lt","value":v}],"order_by":"s","limit":50})
            try:
                rows=json.loads(res); vals=[x["value"].get("s") for x in rows]; sv=[x for x in vals if x is not None]
                note("order" if sv==sorted(sv) else "orderbad", None if sv==sorted(sv) else "order_by s not sorted")
            except Exception: note("order","order reply: "+res[:80])
        else:
            cur=None;seen=[];pages=0
            while pages<400:
                res=q({"mode":"find","dir":"a","object":"c","criteria":[],"order_by":"n","limit":500,"cursor":cur,"total":True})
                try: d=json.loads(res)
                except Exception: note("cursor","cursor bad reply: "+res[:80]); break
                if "error" in d: note("cursor","cursor error: "+d["error"][:80]); break
                seen+=[x["key"] for x in d["rows"]]; cur=d.get("cursor"); pages+=1
                if cur is None: break
            dup=len(seen)-len(set(seen)); note("cursor"); 
            if dup>len(seen)*0.05: note("cursordup","cursor walk duplicates %d of %d"%(dup,len(seen)))
ths=[threading.Thread(target=writer,args=(i,)) for i in range(4)]+[threading.Thread(target=reader,args=(i,)) for i in range(4)]
[t.start() for t in ths]; [t.join() for t in ths]
print("ops:",dict(ops)); print("distinct problems:",len(errs))
for m,c in errs.most_common(12): print("  %5d x %s"%(c,m))
print("daemon alive:",p.poll() is None)
# post-run consistency: index vs scan on same object after reindex-free comparison
tot=int(q({"mode":"count","dir":"a","object":"c","criteria":[]}).strip())
bad=0
for v in range(0,100):
    a=q({"mode":"count","dir":"a","object":"c","criteria":[{"field":"n","op":"eq","value":str(v)}]}).strip()
    f=len(json.loads(q({"mode":"find","dir":"a","object":"c","criteria":[{"field":"n","op":"eq","value":str(v)}],"limit":100000})))
    if str(f)!=a: bad+=1; print("  quiesced count/find mismatch n=%d count=%s find=%d"%(v,a,f))
s_total=sum(int(q({"mode":"count","dir":"a","object":"c","criteria":[{"field":"n","op":"eq","value":str(v)}]}).strip()) for v in range(100))
print("quiesced: total=%d sum over n=%d bad=%d"%(tot,s_total,bad))
