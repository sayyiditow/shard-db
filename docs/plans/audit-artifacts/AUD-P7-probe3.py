# AUD Phase 3 slice 7, probe 3: add-token / remove-token / list-tokens (+ tokens.conf loader, auth gate).
# Live against a scratch daemon under /tmp/claude-1000/s7/p3. Runs with DISABLE_LOCALHOST_TRUST=1 so that
# "is this token valid" is really answered by the token (localhost is not trusted).
#   python3 AUD-P7-probe3.py > AUD-P7-probe3.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading,random,re
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p3/run"; PORT=48419; DB=RUN+"/db"; ADM="adm"
def launch(strict=True,fresh=False,extra=""):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport AUTO_VACUUM=0\nexport AUTO_RESHARD_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else "")+extra)
    try: socket.create_connection(("127.0.0.1",PORT),timeout=0.4).close(); raise SystemExit("port %d busy - orphan daemon, aborting instead of talking to it"%PORT)
    except OSError: pass
    n0=len(open(RUN+"/out.txt").read()) if os.path.exists(RUN+"/out.txt") else 0
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    ok=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); ok=True; break
        except OSError: time.sleep(0.1)
    return p,ok,n0
def stop(p,kill=False):
    if p.poll() is None: p.kill() if kill else p.terminate()
    try: p.wait(20)
    except Exception: p.kill(); p.wait()
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=180)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
class CA(C):                          # same connection, but carries the admin token on every request
    def q(s,o):
        o=dict(o); o["auth"]=ADM; return C.q(s,o)
def q(o,tok=ADM):                     # tok="" sends no token at all
    o=dict(o)
    if tok: o["auth"]=tok
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def show(label,o,tok=ADM,w=48):
    r=q(o,tok); print("%-*s => %s"%(w,label,r[:250].replace("\n","\\n"))); return r
def hdr(t): print("\n== "+t)
def newlog(n0): return "".join(open(RUN+"/out.txt").read()[n0:])
def short(s): return [l if len(l)<22 else l[:10]+"...(len %d)"%len(l) for l in s]
def tlines(): return [l for l in open(DB+"/tokens.conf").read().split("\n") if l] if os.path.exists(DB+"/tokens.conf") else []
def tl():
    r=q({"mode":"list-tokens"})
    try: return json.loads(r)
    except Exception: return "<<not JSON: %s>>"%r[:80]
def scopes(): return sorted("%s %s %s"%(t["scope"],t["perm"],t["token"]) for t in tl())
def valid(tok,mode="stats"):
    r=q({"mode":mode,"dir":"default","object":"u"},tok); return "auth failed" not in r and "unauthorized" not in r
def all_token_files():
    out={}
    for d,_,fs in os.walk(DB):
        if "tokens.conf" in fs: out[os.path.join(d,"tokens.conf").replace(DB+"/","")]=[l for l in open(os.path.join(d,"tokens.conf")).read().split("\n") if l]
    return out
def rewrite(path,text):
    tmp=path+".probe.tmp"; open(tmp,"w").write(text); os.replace(tmp,path)
def tmp_leftovers(): return [os.path.join(d,f).replace(DB+"/","") for d,_,fs in os.walk(DB) for f in fs if ".tmp." in f]
def daemonlog(grep):
    hits=[]
    if os.path.isdir(RUN+"/logs"):
        for f in os.listdir(RUN+"/logs"):
            for l in open(RUN+"/logs/"+f,errors="replace"):
                if grep in l: hits.append(l.strip()[-120:])
    return hits

p,ok,n0=launch(strict=False,fresh=True); assert ok, newlog(n0)      # setup only: localhost trusted
q({"mode":"add-dir","dir":"a"}); q({"mode":"add-dir","dir":"b"})
for d,o in (("default","u"),("a","o"),("a","p"),("b","z")):
    q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["n:int"]})
q({"mode":"insert","dir":"default","object":"u","key":"k1","value":{"n":1}})
q({"mode":"add-token","token":ADM,"perm":"rwx"})
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)
print("strict mode (DISABLE_LOCALHOST_TRUST=1): list-tokens with no token => %s"%q({"mode":"list-tokens"},""))

# ---------------- T1: token values the tokens.conf loader cannot round-trip ----------------
hdr("T1 add-token accepts values the tokens.conf loader cannot read back (all global scope)")
specials=[("plain_ok","rwx"),("ab:cd","rwx"),("ef:gh","r"),("#hash","rwx"),(" lead","rwx"),("trail ","rwx"),("T"*300,"rwx")]
nm=lambda t: repr(t) if len(t)<12 else "'T'*300"
for tok,perm in specials:
    r=q({"mode":"add-token","token":tok,"perm":perm}); print("   add-token %-11s perm=%-3s => %s"%(nm(tok),perm,r.replace("\n","")))
print("   token valid before a restart: "+", ".join("%s=%s"%(nm(t),valid(t,"count" if pm=="r" else "stats")) for t,pm in specials))
print("   the 300-char token valid with only its first 255 chars: %s"%valid("T"*255))
print("   tokens.conf lines:",short(tlines()))
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)
print("   daemon stderr produced by the reload:"); [print("      "+l.strip()) for l in newlog(n0).split("\n") if "load_tokens_conf" in l]
print("   token valid AFTER RESTART:      "+", ".join("%s=%s"%(nm(t),valid(t,"count" if pm=="r" else "stats")) for t,pm in specials))
print("   'lead' (leading space stripped by the loader) valid after restart: %s | 'T'*255 valid: %s"%(valid("lead"),valid("T"*255)))
print("   list-tokens:",scopes())
print("   tokens.conf lines (unchanged):",short(tlines()))
show("remove-token with the 300-char token as sent",{"mode":"remove-token","token":"T"*300})
show("remove-token with its 255-char prefix",{"mode":"remove-token","token":"T"*255})
show("remove-token 'ab' (what the loader would make of ab:cd)",{"mode":"remove-token","token":"ab"})
for t in ("plain_ok","#hash"," lead","lead","trail ","ef"):
    q({"mode":"remove-token","token":t})

# ---------------- T2: wrong-type parameters ----------------
hdr("T2 wrong-type JSON values are taken as their literal text")
show("add-token token=null (no perm: default)",{"mode":"add-token","token":None})
show("add-token token=123",{"mode":"add-token","token":123})
show("add-token token=true",{"mode":"add-token","token":True})
show("add-token token=[]",{"mode":"add-token","token":[]})
show("add-token perm=null",{"mode":"add-token","token":"x1","perm":None})
show("add-token perm=1",{"mode":"add-token","token":"x2","perm":1})
show("auth=\"null\" inserts (write)",{"mode":"insert","dir":"default","object":"u","key":"k9","value":{"n":9}},"null")
show("auth=\"null\" list-tokens (admin)",{"mode":"list-tokens"},"null")
show("auth=\"123\" inserts (write)",{"mode":"insert","dir":"default","object":"u","key":"k8","value":{"n":8}},"123")
print("   tokens.conf lines:",short(tlines()))
show("add-token dir=[\"a\"] (array value)",{"mode":"add-token","token":"x3","dir":["a"]})
for t in ("null","123","true","[]"):
    q({"mode":"remove-token","token":t})
print("   tokens.conf now:",short(tlines()))

# ---------------- T3: fingerprints ----------------
hdr("T3 fingerprints: every token of <= 16 bytes prints as ****")
for t in ("short1","short2","longtoken_aaaaa_xyzw","longtoken_bbbbb_xyzw"): q({"mode":"add-token","token":t,"perm":"r"})
print("   list-tokens:",scopes())
show("remove-token fingerprint ****",{"mode":"remove-token","fingerprint":"****"})
show("remove-token fingerprint long...xyzw",{"mode":"remove-token","fingerprint":"long...xyzw"})
show("remove-token fingerprint long...abcd (no match)",{"mode":"remove-token","fingerprint":"long...abcd"})
show("remove-token token=short1 + fingerprint=long...xyzw",{"mode":"remove-token","token":"short1","fingerprint":"long...xyzw"})
show("remove-token (neither given)",{"mode":"remove-token"})
show("remove-token unknown token",{"mode":"remove-token","token":"nope"})
print("   tokens.conf now:",short(tlines()))

# ---------------- T4: add-token validation ----------------
hdr("T4 add-token validation")
show("unknown dir",{"mode":"add-token","token":"v1","dir":"nope"})
show("object without dir",{"mode":"add-token","token":"v2","object":"o"})
show("object that does not exist",{"mode":"add-token","token":"v3","dir":"a","object":"nope"})
show("object=null",{"mode":"add-token","token":"v5","dir":"a","object":None})
show("bad perm",{"mode":"add-token","token":"v6","perm":"admin"})
show("perm=\"\" (default)",{"mode":"add-token","token":"v7","perm":""})
show("same token, another scope (global -> tenant)",{"mode":"add-token","token":"v7","dir":"a"})
show("same token, tenant -> object",{"mode":"add-token","token":"v7","dir":"a","object":"o"})
show("same scope, new perm (global rw -> r)",{"mode":"add-token","token":"v7","dir":"a","object":"o"})     # refused above, so still global
show("same scope, new perm (global rw -> r), real",{"mode":"add-token","token":"v7","perm":"r"})
print("   v7 now: %s"%[s for s in scopes() if "global" in s and "r" == s.split()[1]][-1:])
show("tenant token, same tenant, other object? (tenant -> object is another scope)",{"mode":"add-token","token":"v8","dir":"a","perm":"rwx"})
show("  then v8 with object",{"mode":"add-token","token":"v8","dir":"a","object":"o"})
print("   list-tokens:",scopes()); print("   a/tokens.conf:",open(DB+"/a/tokens.conf").read().split())
for t in ("v7","v8"): q({"mode":"remove-token","token":t})

# ---------------- T5: tokens outliving their scope ----------------
hdr("T5 object-scoped tokens after drop-object")
q({"mode":"add-token","token":"ov","dir":"a","object":"o","perm":"rwx"}); q({"mode":"add-token","token":"ow","dir":"a","object":"o","perm":"rw"})
show("drop-object a/o",{"mode":"drop-object","dir":"a","object":"o"})
print("   a/o directory exists: %s | a/o/tokens.conf exists: %s"%(os.path.isdir(DB+"/a/o"),os.path.exists(DB+"/a/o/tokens.conf")))
print("   list-tokens entries with scope a/o: %s"%[s for s in scopes() if s.startswith("a/o")])
show("remove-token ov",{"mode":"remove-token","token":"ov"})
show("remove-token ow",{"mode":"remove-token","token":"ow"})
show("add-token ov, same scope, perm r",{"mode":"add-token","token":"ov","dir":"a","object":"o","perm":"r"})
print("   still in the store: ov=%s ow=%s"%(valid("ov","count"),valid("ow","count")))
show("recreate a/o",{"mode":"create-object","dir":"a","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
show("ov inserts into the NEW a/o",{"mode":"insert","dir":"a","object":"o","key":"n1","value":{"n":1}},"ov")
show("ow (rw) inserts too",{"mode":"insert","dir":"a","object":"o","key":"n2","value":{"n":2}},"ow")
show("ov (rwx) truncates the NEW a/o",{"mode":"truncate","dir":"a","object":"o"},"ov")
show("ov on another object of the same tenant",{"mode":"insert","dir":"a","object":"p","key":"n1","value":{"n":1}},"ov")
show("remove-token ov (object exists again)",{"mode":"remove-token","token":"ov"})
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)
print("   AFTER RESTART: scope a/o entries: %s | ov valid: %s | ow valid: %s"%([s for s in scopes() if s.startswith("a/o")],valid("ov","count"),valid("ow","count")))

hdr("T5b tenant token after the operator removes the tenant directory by hand")
q({"mode":"add-dir","dir":"g"}); q({"mode":"create-object","dir":"g","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
q({"mode":"add-token","token":"gt","dir":"g","perm":"rwx"})
shutil.rmtree(DB+"/g"); q({"mode":"remove-dir","dir":"g","check_empty":False})
show("remove-token gt",{"mode":"remove-token","token":"gt"})
print("   still listed with scope g: %s"%[s for s in scopes() if s.startswith("g ")])

# ---------------- T6: auth gate ----------------
hdr("T6 admin gate: who may call the eight auth/tenant modes")
for t,perm in (("g_r","r"),("g_rw","rw")): q({"mode":"add-token","token":t,"perm":perm})
q({"mode":"add-token","token":"g_rwx","perm":"rwx"}); q({"mode":"add-token","token":"a_rwx","dir":"a","perm":"rwx"}); q({"mode":"add-token","token":"a_rw","dir":"a","perm":"rw"})
q({"mode":"add-token","token":"o_rwx","dir":"a","object":"p","perm":"rwx"})
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)
modes=[("add-token",{"token":"newt","perm":"rwx"}),("remove-token",{"token":"g_r"}),("list-tokens",{}),("add-ip",{"ip":"10.7.7.7"}),("remove-ip",{"ip":"10.7.7.7"}),("list-ips",{}),("add-dir",{"dir":"newd"}),("remove-dir",{"dir":"b"})]
okrow=lambda r: "ok" if ("auth failed" not in r and "unauthorized" not in r) else "denied"
for tok in ("g_r","g_rw","a_rwx","a_rw","o_rwx","bogus","g_rwx"):
    row=[]
    for m,ex in modes:
        o={"mode":m}; o.update(ex); row.append("%s:%s"%(m.replace("-token","-tok").replace("list-","L"),okrow(q(o,tok))))
    print("   %-6s %s"%(tok,"  ".join(row)))
print("   (last row: global rwx is meant to pass) newd registered=%s | b registered=%s | g_r still listed=%s"%("newd" in json.loads(q({"mode":"db-dirs"})),"b" in json.loads(q({"mode":"db-dirs"})),valid("g_r","count")))
show("g_rwx minting a tenant-admin token for b",{"mode":"add-token","token":"b_rwx","dir":"b","perm":"rwx"})
show("o_rwx add-token for its own object",{"mode":"add-token","token":"x","dir":"a","object":"p"},"o_rwx")
show("global rw calling restore",{"mode":"restore","dir":"a","object":"p","from":"nope","force":True},"g_rw")
show("object rwx calling restore on its object",{"mode":"restore","dir":"a","object":"p","from":"nope","force":True},"o_rwx")
show("object rwx calling drop-object on its object",{"mode":"drop-object","dir":"a","object":"p"},"o_rwx")
show("object rwx calling backup on its object",{"mode":"backup","dir":"a","object":"p"},"o_rwx")
show("tenant rw calling create-object",{"mode":"create-object","dir":"a","object":"new1","splits":8,"max_key":16,"fields":["n:int"]},"a_rw")
show("tenant rwx calling create-object",{"mode":"create-object","dir":"a","object":"new1","splits":8,"max_key":16,"fields":["n:int"]},"a_rwx")
show("tenant rwx calling drop-object",{"mode":"drop-object","dir":"a","object":"new1"},"a_rwx")
show("mode ADD-TOKEN (case) with g_r",{"mode":"ADD-TOKEN","token":"casey"},"g_r")
print("   'casey' valid (would mean a bypass): %s"%valid("casey"))
for t in ("b_rwx","x","casey"): q({"mode":"remove-token","token":t})
for d in ("a/p",):
    if os.path.isdir(DB+"/"+d): q({"mode":"drop-object","dir":"a","object":"p"})
q({"mode":"create-object","dir":"a","object":"p","splits":8,"max_key":16,"fields":["n:int"]})
q({"mode":"remove-dir","dir":"newd"}) if "newd" in json.loads(q({"mode":"db-dirs"})) else None
stop(p); p,ok,n0=launch(strict=False); assert ok, newlog(n0)
show("trusted address + wrong token (IP wins)",{"mode":"list-tokens"},"garbage")
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)

# ---------------- T7: table capacity ----------------
hdr("T7 TOKEN_CAP (set to its minimum, 64)")
stop(p); p,ok,n0=launch(extra="export TOKEN_CAP=64\n"); assert ok, newlog(n0)
have=len(tl()); res={}
for i in range(90):
    r=q({"mode":"add-token","token":"cap%02d"%i,"perm":"r"}); res.setdefault(r,[]).append(i)
print("   tokens present before: %d"%have)
for r,ix in res.items(): print("   %d calls -> %s   (indices %d..%d)"%(len(ix),r.replace("\n",""),ix[0],ix[-1]))
print("   in memory: %d | tokens.conf lines: %d"%(len(tl()),len(tlines())))
stop(p); p,ok,n0=launch(extra="export TOKEN_CAP=64\n"); assert ok, newlog(n0)
print("   restart, same cap: in memory %d"%len(tl()))
over=[l.split(":")[0] for l in tlines()]            # everything on disk
skipped=[t for t in over if not valid(t,"count")]
print("   tokens in tokens.conf: %d | of those, refused with 'auth failed' although on disk: %s"%(len(over),skipped[:4]))
print("   what the restart printed on stderr about them: %s"%[l.strip()[-90:] for l in newlog(n0).split("\n") if "token store full" in l][:2])
print("   what went to the daemon log (LOG_DIR) about them: %s"%daemonlog("token store full")[:1])
stop(p); p,ok,n0=launch(extra="export TOKEN_CAP=4096\n"); assert ok, newlog(n0)
c=CA(); fails=0
for i in range(90):
    if '"token_removed"' not in c.q({"mode":"remove-token","token":"cap%02d"%i}): fails+=1
c.s.close(); print("   cleanup: %d of 90 removals failed; listed now %d"%(fails,len(tl())))

hdr("T7b restart with far more tokens on disk than TOKEN_CAP (written by hand)")
stop(p)
rewrite(DB+"/tokens.conf","\n".join("ovf%03d"%i for i in range(300))+"\n")
p,ok,n0=launch(extra="export TOKEN_CAP=64\n"); assert ok, newlog(n0)
print("   300 lines on disk, cap=64: listed=%d | stderr 'token store full' lines: %d"%(len(tl()),newlog(n0).count("token store full")))
rewrite(DB+"/tokens.conf",ADM+"\n")

# ---------------- T8: concurrency and crash ----------------
hdr("T8 8 threads x 50 add-token, then 8 threads x remove-token")
names=["k%03d"%i for i in range(400)]; errs=[]; base=len(tl())
def par(mode):
    def w(sub):
        try:
            c=CA()
            for n in sub: c.q({"mode":mode,"token":n,"perm":"r"})
            c.s.close()
        except Exception as e: errs.append(repr(e))
    ts=[threading.Thread(target=w,args=(names[i::8],)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
par("add-token")
good=sum(valid(n,"count") for n in names); files=all_token_files(); nlines=sum(len(v) for v in files.values())
print("   after adds: listed=%d (expected %d) | all 400 tokens authenticate: %s | lines in all tokens.conf files=%d | errors %s"%(len(tl()),base+400,good==400,nlines,errs[:2]))
par("remove-token")
good=sum(valid(n,"count") for n in names); nlines=sum(len(v) for v in all_token_files().values())
print("   after removes: listed=%d (expected %d) | tokens still authenticating: %d | lines in all tokens.conf files=%d"%(len(tl()),base,good,nlines))

hdr("T9 SIGKILL during heavy add-token traffic (6 rounds), then restart")
stop(p); p,ok,n0=launch(extra="export TOKEN_CAP=16384\n"); assert ok, newlog(n0)
for rnd in range(6):
    base_lines=tlines(); stop(p,kill=True); p,ok,n0=launch(extra="export TOKEN_CAP=16384\n"); assert ok, newlog(n0)
    acked=[]; fails=[]; lock=threading.Lock(); fin=[False]
    def adder(sub):
        try:
            c=CA()
            for n in sub:
                if fin[0]: break
                r=c.q({"mode":"add-token","token":n,"perm":"rwx"})
                if '"token_added"' in r:
                    with lock: acked.append(n)
                elif len(fails)<3:
                    with lock: fails.append(r.replace("\n",""))
            c.s.close()
        except Exception: pass
    ts=[threading.Thread(target=adder,args=(["r%d_%04d"%(rnd,i) for i in range(s,3000,8)],)) for s in range(8)]
    [t.start() for t in ts]; time.sleep(random.uniform(0.1,1.2)); p.kill(); p.wait(); fin[0]=True; [t.join() for t in ts]
    lines=tlines(); mine=[l for l in lines if re.match(r"^r%d_\d{4}"%rnd,l)]
    torn=[l for l in mine if not re.match(r"^r\d+_\d{4}$",l)]
    acked_lost=[a for a in acked if a not in lines]
    t1=tmp_leftovers()
    p,ok,n0=launch(extra="export TOKEN_CAP=16384\n"); assert ok, newlog(n0)
    sample=mine[::max(1,len(mine)//60)]; badtok=[t for t in sample if not valid(t,"stats")]
    t2=tmp_leftovers()
    print("   round %d: acked=%d (sample failures %s) | lines for this round=%d, torn=%d, acked-but-missing=%d | restart up=%s, listed=%d, sample not authenticating=%d | leftover *.tmp.* before/after restart: %d/%d %s"%(rnd,len(acked),fails[:2],len(mine),len(torn),len(acked_lost),ok,len(tl()),len(badtok),len(t1),len(t2),t1[:2]))
    c=CA()
    for l in mine: c.q({"mode":"remove-token","token":l})
    c.s.close()
stop(p); p,ok,n0=launch(); assert ok, newlog(n0)

hdr("T10 same token added and removed concurrently (200 rounds)")
bad=[]; replies=set()
for it in range(200):
    res=[]; lock=threading.Lock()
    def a():
        r=q({"mode":"add-token","token":"race","perm":"r"})
        with lock: replies.add(r)
    def r_():
        r=q({"mode":"remove-token","token":"race"})
        with lock: replies.add(r)
    t1=threading.Thread(target=a); t2=threading.Thread(target=r_); t1.start(); t2.start(); t1.join(); t2.join()
    inmem=valid("race","count"); infile="race" in open(DB+"/tokens.conf").read()
    if inmem!=infile: bad.append((it,inmem,infile))
    if inmem: q({"mode":"remove-token","token":"race"})
print("   rounds where the store and tokens.conf disagreed right after the pair: %d of 200 %s"%(len(bad),bad[:3]))
print("   replies seen: %s"%sorted(replies))
stop(p)
print("\nfinal token files:",{k:len(v) for k,v in all_token_files().items()},"| leftover tmp files:",tmp_leftovers())
sys.exit(0)
