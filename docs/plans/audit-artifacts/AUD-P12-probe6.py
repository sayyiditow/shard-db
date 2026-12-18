# AUD-P12 probe6: join find under concurrent writes / schema mutations / rebuilds; leak check
import sys,os,json,socket,time,threading,shutil,collections,random
import importlib.util
spec=importlib.util.spec_from_file_location("c",os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P12-common.py"))
c=importlib.util.module_from_spec(spec); spec.loader.exec_module(c)

N=int(os.environ.get("P6_N","2000"))
PHASE_S=float(os.environ.get("P6_PHASE_S","4"))
import atexit; atexit.register(lambda: c.stop())
c.start("p6",28543,"export WORKERS=8\n")
q=c.q
D,R="drv","rem"
RF=["self:varchar:16","tag:varchar:16","ver:int","chk:varchar:32"]
def mk_remote():
    print("create rem",q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]})[:120])
    fill_remote(0)
def fill_remote(ver):
    for s in range(0,N,1000):
        r=q({"mode":"bulk-insert","dir":"default","object":R,"records":[
            {"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":ver,"chk":f"r{i}:{ver}"}} for i in range(s,min(N,s+1000))]})
        if '"error"' in r: print("fill_remote err",r[:200])
print("create drv",q({"mode":"create-object","dir":"default","object":D,"splits":8,"max_key":16,"fields":["rk:varchar:16","rtag:varchar:16","dv:int"]})[:120])
for s in range(0,N,1000):
    q({"mode":"bulk-insert","dir":"default","object":D,"records":[
        {"key":f"d{i}","value":{"rk":f"r{i}","rtag":f"t{i}","dv":i}} for i in range(s,min(N,s+1000))]})
mk_remote()

JKEY={"mode":"find","dir":"default","object":D,"criteria":[],"limit":100000,
      "join":[{"object":R,"local":"rk","remote":"key","as":"u","fields":["self","tag","ver","chk"]}]}
JTAG={"mode":"find","dir":"default","object":D,"criteria":[],"limit":100000,
      "join":[{"object":R,"local":"rtag","remote":"tag","as":"t","type":"left","fields":["self","tag","ver","chk"]}]}

stats=collections.defaultdict(lambda: collections.Counter())
samples=collections.defaultdict(list)
phase=["setup"]; complete=[True]; drv_complete=[True]
stop_ev=threading.Event()
def note(kind,detail=None):
    ph=phase[0]; stats[ph][kind]+=1
    if detail is not None and len(samples[(ph,kind)])<3: samples[(ph,kind)].append(detail)

def check(which,b):
    if b.endswith(b"<<TIMEOUT>>"): note("TIMEOUT",b[:200]); return
    if not b.endswith(b"\0\n"): note("UNFRAMED/partial",b[-200:]); return
    body=b[:-2].decode(errors="replace")
    try: doc=json.loads(body)
    except Exception as e: note("MALFORMED",body[:120]+" ... "+body[-200:]); return
    if isinstance(doc,dict) and "error" in doc:
        if len(doc)!=1: note("ERR_EXTRA_KEYS",body[:200])
        note("err:"+doc["error"][:90]); return
    if not isinstance(doc,dict) or "rows" not in doc: note("UNEXPECTED_SHAPE",body[:200]); return
    rows=doc["rows"]; cols=doc["columns"]
    ix={k:i for i,k in enumerate(cols)}
    p="u." if which=="key" else "t."
    nulls=0; torn=0
    for r in rows:
        rk,rtag=r[ix[D+".rk"]],r[ix[D+".rtag"]]
        s,t,v,ck=r[ix[p+"self"]],r[ix[p+"tag"]],r[ix[p+"ver"]],r[ix[p+"chk"]]
        if s is None and t is None and v is None and ck is None:
            nulls+=1; continue
        exp_self = rk if which=="key" else "r"+rtag[1:]
        if s!=exp_self or t!="t"+exp_self[1:] or ck!=f"{s}:{v}" or (which=="tag" and t!=rtag):
            torn+=1
            if torn<=1: note("TORN_ROW",(which,r))
    if torn: note("torn_responses")
    n=len(rows)
    if complete[0] and drv_complete[0]:
        if which=="key" and n!=N: note("SHORT_KEYJOIN_COMPLETE",n)
        if which=="tag" and (n!=N or nulls): note("TAGJOIN_COMPLETE_MISMATCH",(n,nulls))
    note("ok_"+which)

def joiner(which):
    o=JKEY if which=="key" else JTAG
    while not stop_ev.is_set():
        try: b=c.raw(o,timeout=60)
        except Exception as e: note("SOCKERR",repr(e)); time.sleep(0.05); continue
        check(which,b)

def ok(r,label):
    if '"error"' in r: note("mut_err:"+label+":"+r[:100])
    else: note("mut_ok:"+label)
    return r
ctr=[0]
def bulk_update_remote():
    ctr[0]+=1; v=ctr[0]
    ks=random.sample(range(N),300)
    ok(q({"mode":"bulk-update","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"ver":v,"chk":f"r{i}:{v}"}} for i in ks]}),"bupd_rem")
    ok(q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":v,"chk":f"r{i}:{v}"}} for i in ks]}),"bins_rem")
def bulk_delete_reinsert_remote():
    ks=random.sample(range(N),200)
    ok(q({"mode":"bulk-delete","dir":"default","object":R,"keys":[f"r{i}" for i in ks]}),"bdel_rem")
    ok(q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":0,"chk":f"r{i}:0"}} for i in ks]}),"bins_rem")
def bulk_driver():
    ks=random.sample(range(N),200)
    ok(q({"mode":"bulk-update","dir":"default","object":D,"records":[{"key":f"d{i}","value":{"dv":random.randint(0,9)}} for i in ks]}),"bupd_drv")
    ok(q({"mode":"bulk-delete","dir":"default","object":D,"keys":[f"d{i}" for i in ks[:50]]}),"bdel_drv")
    ok(q({"mode":"bulk-insert","dir":"default","object":D,"records":[{"key":f"d{i}","value":{"rk":f"r{i}","rtag":f"t{i}","dv":i}} for i in ks[:50]]}),"bins_drv")
def vac(obj,**kw):
    return lambda: ok(q(dict(mode="vacuum",dir="default",object=obj,**kw)),f"vac_{obj}_{kw}")
sp=[8]
def reshard(obj):
    def f():
        sp[0]=16 if sp[0]==8 else 8
        ok(q({"mode":"vacuum","dir":"default","object":obj,"splits":sp[0]}),f"reshard_{obj}")
    return f
def idx_flip():
    ok(q({"mode":"remove-index","dir":"default","object":R,"field":"tag"}),"rmidx")
    time.sleep(0.05)
    ok(q({"mode":"add-index","dir":"default","object":R,"field":"tag"}),"addidx")
fn=[0]
def field_ops():
    fn[0]+=1; n=f"x{fn[0]}"
    ok(q({"mode":"add-field","dir":"default","object":R,"fields":[f"{n}:int:default=7"]}),"addfield")
    ok(q({"mode":"edit-field","dir":"default","object":R,"fields":["chk:varchar:40" if fn[0]%2 else "chk:varchar:32"]}),"editfield")
    ok(q({"mode":"remove-field","dir":"default","object":R,"fields":[n]}),"rmfield")
def truncate_refill():
    ok(q({"mode":"truncate","dir":"default","object":R}),"truncate"); time.sleep(0.05); fill_remote(0)
def drop_recreate():
    ok(q({"mode":"drop-object","dir":"default","object":R}),"drop"); time.sleep(0.05); mk_remote()
def reindex_obj():
    ok(q({"mode":"reindex","dir":"default","object":R}),"reindex_rem")
    ok(q({"mode":"reindex","dir":"default","object":D}),"reindex_drv")

PHASES=[("idle",None,True,True),
        ("bulk_upd_ins_remote",bulk_update_remote,True,True),
        ("bulk_del_reins_remote",bulk_delete_reinsert_remote,False,True),
        ("bulk_driver",bulk_driver,True,False),
        ("vacuum_remote",vac(R),True,True),
        ("vacuum_compact_remote",vac(R,compact=True),True,True),
        ("reshard_remote",reshard(R),True,True),
        ("reshard_driver",reshard(D),True,True),
        ("vacuum_compact_driver",vac(D,compact=True),True,True),
        ("idx_remove_add_remote_tag",idx_flip,True,True),
        ("field_add_edit_remove_remote",field_ops,True,True),
        ("reindex",reindex_obj,True,True),
        ("truncate_remote",truncate_refill,False,True),
        ("drop_recreate_remote",drop_recreate,False,True),
        ("idle_after",None,True,True)]

ths=[threading.Thread(target=joiner,args=(w,),daemon=True) for w in ("key","tag","key","tag")]
for t in ths: t.start()
for name,op,comp,dcomp in PHASES:
    # restore the complete state before marking the phase complete again
    phase[0]=name+"/settle"; complete[0]=False; drv_complete[0]=False
    time.sleep(0.3)
    phase[0]=name; complete[0]=comp if op is None else (comp and op not in ()); drv_complete[0]=dcomp
    # phases that mutate the remote set are not "complete" while running
    if op in (bulk_delete_reinsert_remote,truncate_refill,drop_recreate,bulk_update_remote): complete[0]=(op is bulk_update_remote)
    if op is idx_flip: complete[0]=False   # left tag-join may legitimately error; still checked for torn
    t0=time.time()
    while time.time()-t0<PHASE_S:
        if op:
            try: op()
            except Exception as e: note("MUT_EXC",repr(e))
        else: time.sleep(0.1)
    alive=c.p.poll() is None
    if not alive: note("DAEMON_DEAD"); print("DAEMON DIED in",name); break
stop_ev.set()
for t in ths: t.join(70)
phase[0]="post"
print("\n== per-phase results ==")
for ph,cn in stats.items():
    print(ph, dict(cn))
print("\n== samples of anomalies ==")
for (ph,k),v in samples.items():
    if k.startswith(("ok_","mut_ok")): continue
    print(ph,k,[str(x)[:300] for x in v])

print("\n== post-checks: daemon alive, no leaked locks ==")
print("alive:",c.p.poll() is None)
def tq(o,t=20):
    b=c.raw(o,timeout=t); return b[:300]
_fr=q({"mode":"find","dir":"default","object":R,"criteria":[],"limit":1})
print("rem exists after phases? find:",_fr.strip()[:120], " count:",q({"mode":"count","dir":"default","object":R}).strip()[:60])
if '"error"' in _fr:
    print("  (rem left missing by stale drop intent) re-drop:",q({"mode":"drop-object","dir":"default","object":R,"if_exists":True}).strip()[:100])
    mk_remote()
print("insert rem:",tq({"mode":"insert","dir":"default","object":R,"key":"zz","value":{"self":"zz","tag":"tzz","ver":1,"chk":"zz:1"}}))
print("insert drv:",tq({"mode":"insert","dir":"default","object":D,"key":"zz","value":{"rk":"zz","rtag":"tzz","dv":1}}))
print("vacuum compact rem:",tq({"mode":"vacuum","dir":"default","object":R,"compact":True},60))
print("add-index drv rk:",tq({"mode":"add-index","dir":"default","object":D,"field":"rk"},60))
print("join key count:",len(json.loads(q(JKEY))["rows"]),"tag count:",len(json.loads(q(JTAG))["rows"]))

print("\n== remove-index between resolve and lookup (single shot; idx removed, then join) ==")
print("rmidx:",q({"mode":"remove-index","dir":"default","object":R,"field":"tag"}))
print("join tag after rmidx:",q(JTAG)[:200])
print("re-add:",q({"mode":"add-index","dir":"default","object":R,"field":"tag"})[:100])
# simulate stale index dir: remove btree files under the daemon while index.conf still lists tag
idxdir=c.DB+"/default/"+R+"/indexes/tag"
files=sorted(os.listdir(idxdir)) if os.path.isdir(idxdir) else []
print("tag idx files:",files)
if files:
    os.rename(idxdir+"/"+files[0],c.RUN+"/stash.idx")
    print("join tag with one idx shard missing:",q(JTAG)[:250])
    os.rename(c.RUN+"/stash.idx",idxdir+"/"+files[0])

print("\n== RSS leak check (2000 joins: key + tag, csv, error paths) ==")
pid=c.p.pid
def rss():
    for l in open(f"/proc/{pid}/status"):
        if l.startswith("VmRSS"): return int(l.split()[1])
SMALL=dict(JKEY); SMALL["limit"]=50
SMALLT=dict(JTAG); SMALLT["limit"]=50
BAD=dict(JKEY); BAD["join"]=[{"object":"nope","local":"rk","remote":"key"}]
BADF=dict(JKEY); BADF["join"]=[{"object":R,"local":"rk","remote":"key","fields":["nofield"]}]
CSV=dict(SMALL); CSV["format"]="csv"
mix=[SMALL,SMALLT,BAD,BADF,CSV]
for i in range(400): q(mix[i%5])  # warm
r0=rss()
for i in range(2000): q(mix[i%5])
r1=rss()
for i in range(2000): q(mix[i%5])
r2=rss()
print(f"VmRSS kB: warm={r0} after2000={r1} after4000={r2} delta1={r1-r0} delta2={r2-r1}")
c.stop()
print("daemon exit code:",c.p.returncode)
os.system(f"grep -hiE 'error|fatal|abort|assert|sanit' {c.RUN}/out.txt {c.RUN}/logs/* 2>/dev/null | grep -v 'AUTH' | sort | uniq -c | sort -rn | head -25")
shutil.rmtree(c.RUN,ignore_errors=True)

# ================= focused repros (fresh daemon, port 28544) =================
print("\n\n######## FOCUSED REPROS ########")
c.start("p6f",28544,"export WORKERS=8\n")
q=c.q
N=2000
print("create drv",q({"mode":"create-object","dir":"default","object":D,"splits":8,"max_key":16,"fields":["rk:varchar:16","rtag:varchar:16","dv:int"]})[:60])
for s in range(0,N,1000):
    q({"mode":"bulk-insert","dir":"default","object":D,"records":[{"key":f"d{i}","value":{"rk":f"r{i}","rtag":f"t{i}","dv":i}} for i in range(s,min(N,s+1000))]})
mk_remote()
def loop_join(o,ev,out):
    while not ev.is_set():
        b=c.raw(o,timeout=30); out.append(b)
def classify(b):
    if not b.endswith(b"\0\n"): return "unframed"
    s=b[:-2]
    try: d=json.loads(s)
    except Exception: return "malformed"
    if isinstance(d,dict) and "error" in d: return "error:"+d["error"][:70]
    return "rows=%d nulls=%d"%(len(d["rows"]),sum(1 for r in d["rows"] if r[-1] is None))

print("\n-- F1: silent short/empty inner join while remote is vacuum-compacted (single joiner) --")
ev=threading.Event(); out=[]; t=threading.Thread(target=loop_join,args=(JKEY,ev,out)); t.start()
for i in range(6): print(" vacuum compact:",q({"mode":"vacuum","dir":"default","object":R,"compact":True})[:80].strip())
ev.set(); t.join()
cl=collections.Counter(classify(b) for b in out); print(" join outcomes:",dict(cl))

print("\n-- F2: malformed/partial bodies while remote fields are edited --")
ev=threading.Event(); out=[]; ts=[threading.Thread(target=loop_join,args=(o,ev,out)) for o in (JKEY,JTAG)]; [x.start() for x in ts]
for i in range(4):
    print(" add-field:",q({"mode":"add-field","dir":"default","object":R,"fields":[f"y{i}:int"]})[:60].strip(),
          " edit:",q({"mode":"edit-field","dir":"default","object":R,"fields":["chk:varchar:40" if i%2==0 else "chk:varchar:32"]})[:60].strip())
ev.set(); [x.join() for x in ts]
cl=collections.Counter(classify(b) for b in out); print(" join outcomes:",dict(cl))
bad=[b for b in out if classify(b) in ("malformed","unframed")]
if bad:
    b=bad[0]; s=b[:-2].decode(errors="replace")
    open(c.RUN+"/../malformed_sample.txt","w").write(s)
    print(" first malformed: len=%d envelopes=%d error_in_body=%s tail=%r"%(len(s),s.count('{"columns"'),'"error"' in s,s[-160:]))
    for b in bad[:5]:
        s=b[:-2].decode(errors="replace"); i=s.find('"error"')
        print("  sample: len=%d envelopes=%d err_at=%d err=%r"%(len(s),s.count('{"columns"'),i,s[i-2:i+120] if i>=0 else ""))

print("\n-- F3: drop-object of remote while joins run: tree resurrection / stale drop intent --")
for attempt in range(10):
    ev=threading.Event(); out=[]; ts=[threading.Thread(target=loop_join,args=(o,ev,out)) for o in (JKEY,JTAG)]; [x.start() for x in ts]
    time.sleep(0.2)
    dr=q({"mode":"drop-object","dir":"default","object":R})
    time.sleep(0.3); ev.set(); [x.join() for x in ts]
    objdir=c.DB+"/default/"+R
    left=[]
    for root,dirs,files in os.walk(objdir):
        for f in dirs+files: left.append(os.path.relpath(os.path.join(root,f),objdir))
    trash=os.listdir(c.DB+"/.trash") if os.path.isdir(c.DB+"/.trash") else []
    cr=q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]})
    bi=q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"r1","value":{"self":"r1","tag":"t1","ver":0,"chk":"r1:0"}}]})
    print(f" attempt {attempt}: drop={dr.strip()[:50]} objdir_exists={os.path.exists(objdir)} left={left[:8]} trash={trash[:3]}")
    print(f"    create={cr.strip()[:140]}")
    print(f"    bulk-insert-after-create={bi.strip()[:100]}")
    if '"error"' in cr or '"error"' in bi:
        # does the condition persist with no concurrent readers?
        time.sleep(0.5)
        print("    quiescent retry drop:",q({"mode":"drop-object","dir":"default","object":R,"if_exists":True}).strip()[:120])
        print("    quiescent retry create:",q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]}).strip()[:160])
        print("    quiescent retry bulk:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"r1","value":{"self":"r1","tag":"t1","ver":0,"chk":"r1:0"}}]}).strip()[:120])
        print("    insert single:",q({"mode":"insert","dir":"default","object":R,"key":"r2","value":{"self":"r2","tag":"t2","ver":0,"chk":"r2:0"}}).strip()[:120])
        print("    find:",q({"mode":"find","dir":"default","object":R,"criteria":[]}).strip()[:160])
        break
    fill_remote(0)

print("\n-- F4: no concurrency: drop, then ONE join on the missing object, then create + bulk --")
q({"mode":"drop-object","dir":"default","object":R,"if_exists":True})
print(" join on missing:",q(JKEY).strip()[:100])
print(" create:",q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]}).strip()[:100])
print(" bulk:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"r1","value":{"self":"r1","tag":"t1","ver":0,"chk":"r1:0"}}]}).strip()[:100])
print(" F4b same but recreate with DIFFERENT splits/fields after a join warmed the old one:")
q({"mode":"drop-object","dir":"default","object":R,"if_exists":True})
q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]}); fill_remote(0)
print("  join warm:",classify(c.raw(JKEY)))
print("  drop:",q({"mode":"drop-object","dir":"default","object":R}).strip())
print("  create splits16 + extra field:",q({"mode":"create-object","dir":"default","object":R,"splits":16,"max_key":16,"fields":RF+["zz:varchar:64"],"indexes":["tag"]}).strip()[:100])
print("  bulk:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"r1","value":{"self":"r1","tag":"t1","ver":0,"chk":"r1:0","zz":"x"}}]}).strip()[:100])
print("  join:",classify(c.raw(JKEY)))
print("\n-- F6: drop+recreate with a DIFFERENT slot_size while joins run (stale cached handle/schema) --")
WIDE=RF+["pad:varchar:200"]
for attempt in range(12):
    q({"mode":"drop-object","dir":"default","object":R,"if_exists":True})
    q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":WIDE,"indexes":["tag"]})
    q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":0,"chk":f"r{i}:0","pad":"P"*150}} for i in range(500)]})
    ev=threading.Event(); out=[]; ts=[threading.Thread(target=loop_join,args=(o,ev,out)) for o in (JKEY,JTAG,JKEY)]; [x.start() for x in ts]
    time.sleep(0.15)
    dr=q({"mode":"drop-object","dir":"default","object":R})
    cr=q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]})
    bi=q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":0,"chk":f"r{i}:0"}} for i in range(N)]})
    si=q({"mode":"insert","dir":"default","object":R,"key":"single","value":{"self":"single","tag":"tsingle","ver":1,"chk":"single:1"}})
    ev.set(); [x.join() for x in ts]
    g=q({"mode":"get","dir":"default","object":R,"key":"single"})
    cnt=q({"mode":"count","dir":"default","object":R})
    print(f" attempt {attempt}: drop={dr.strip()[:30]} create={cr.strip()[:60]} bulk={bi.strip()[:70]} single={si.strip()[:60]} get={g.strip()[:80]} count={cnt.strip()}")
    if '"error"' in bi or '"error"' in si or '"error"' in g:
        print("   quiescent bulk:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"q1","value":{"self":"q1","tag":"tq1","ver":0,"chk":"q1:0"}}]}).strip()[:100])
        print("   quiescent get r5:",q({"mode":"get","dir":"default","object":R,"key":"r5"}).strip()[:120])
        print("   join:",classify(c.raw(JKEY)))
        objdir=c.DB+"/default/"+R
        print("   resurrected tree:",sorted(os.path.relpath(os.path.join(r,f),objdir) for r,d,fs in os.walk(objdir) for f in fs)[:20])
        print("   .trash:",os.listdir(c.DB+"/.trash"),"schema.conf rem line:",[l.strip() for l in open(c.DB+"/schema.conf") if ":"+R+":" in l])
        c.restart("")
        time.sleep(1.0)
        if c.p.poll() is not None:
            print("   RESTART REFUSED, exit",c.p.returncode,"; out.txt tail:")
            print("   "+"".join(open(c.RUN+"/out.txt").readlines()[-3:]).replace("\n","\n   "))
            print("   manual fix: rm -rf resurrected tree then start again")
            shutil.rmtree(objdir,ignore_errors=True); c.restart("")
            time.sleep(1.0); print("   alive after manual cleanup:",c.p.poll() is None)
        print("   after restart get single:",q({"mode":"get","dir":"default","object":R,"key":"single"}).strip()[:120],"count:",q({"mode":"count","dir":"default","object":R}).strip())
        print("   after restart bulk:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"q2","value":{"self":"q2","tag":"tq2","ver":0,"chk":"q2:0"}}]}).strip()[:100])
        break
print("\n-- F5: restart clears? --")
c.restart("")
print(" bulk after restart:",q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":"r3","value":{"self":"r3","tag":"t3","ver":0,"chk":"r3:0"}}]}).strip()[:100])
print(" alive:",c.p.poll() is None)
c.stop()
os.system(f"grep -hE 'ERROR|FATAL|WARN' {c.RUN}/logs/* {c.RUN}/out.txt 2>/dev/null | sed 's/^[0-9-]* [0-9:]* //' | sed -E 's/[0-9a-f]+-[0-9a-f]+-[0-9a-f]+\\.drop/<n>.drop/g' | sort | uniq -c | sort -rn | head -20")
shutil.rmtree(c.RUN,ignore_errors=True)

print("\n-- F7: drop-object under concurrent joins, NO recreate, then restart --")
c.start("p6g",28545,"export WORKERS=8\n")
q=c.q
q({"mode":"create-object","dir":"default","object":D,"splits":8,"max_key":16,"fields":["rk:varchar:16","rtag:varchar:16","dv:int"]})
q({"mode":"bulk-insert","dir":"default","object":D,"records":[{"key":f"d{i}","value":{"rk":f"r{i}","rtag":f"t{i}","dv":i}} for i in range(500)]})
for attempt in range(15):
    q({"mode":"create-object","dir":"default","object":R,"splits":8,"max_key":16,"fields":RF,"indexes":["tag"]})
    q({"mode":"bulk-insert","dir":"default","object":R,"records":[{"key":f"r{i}","value":{"self":f"r{i}","tag":f"t{i}","ver":0,"chk":f"r{i}:0"}} for i in range(500)]})
    ev=threading.Event(); out=[]; ts=[threading.Thread(target=loop_join,args=(o,ev,out)) for o in (JKEY,JTAG,JKEY)]; [x.start() for x in ts]
    time.sleep(0.15); dr=q({"mode":"drop-object","dir":"default","object":R}); time.sleep(0.2)
    ev.set(); [x.join() for x in ts]
    objdir=c.DB+"/default/"+R; trash=os.listdir(c.DB+"/.trash") if os.path.isdir(c.DB+"/.trash") else []
    print(f" attempt {attempt}: drop={dr.strip()[:40]} objdir_exists={os.path.exists(objdir)} intents={trash}")
    if trash or os.path.exists(objdir):
        print(" schema.conf rem line:",[l.strip() for l in open(c.DB+"/schema.conf") if ":"+R+":" in l])
        c.restart(""); time.sleep(1.5)
        if c.p.poll() is not None:
            print(" RESTART REFUSED exit",c.p.returncode,"out.txt tail:","".join(open(c.RUN+"/out.txt").readlines()[-2:]).strip())
            os.system(f"grep -h 'DROP-RECOVER\\|refus\\|validation' {c.RUN}/logs/* | tail -3")
        else:
            print(" restart ok; driver find:",q({"mode":"find","dir":"default","object":D,"criteria":[],"limit":1}).strip()[:80])
        break
    q({"mode":"drop-object","dir":"default","object":R,"if_exists":True})
c.stop(); shutil.rmtree(c.RUN,ignore_errors=True)
