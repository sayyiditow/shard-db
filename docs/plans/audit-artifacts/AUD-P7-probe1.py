# AUD Phase 3 slice 7, probe 1: `sequence` mode.
# Live against a scratch daemon. Nothing here touches anything outside /tmp/claude-1000/s7.
#   python3 AUD-P7-probe1.py > AUD-P7-probe1.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p1/run"; PORT=48415; DB=RUN+"/db"
def launch(strict=False,fresh=False):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else ""))
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    up=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); up=True; break
        except OSError: time.sleep(0.1)
    return p,up
def stop(p):
    if p.poll() is None: p.terminate()
    try: p.wait(20)
    except Exception: p.kill(); p.wait()
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=120)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
def q(o,tok=None):
    o=dict(o)
    if tok: o["auth"]=tok
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def show(label,o,tok=None,w=58):
    r=q(o,tok); print("%-*s => %s"%(w,label,r[:330].replace("\n","\\n"))); return r
def hdr(t): print("\n== "+t)
def logtail(n=6):
    try: return "".join(open(RUN+"/out.txt").readlines()[-n:]).rstrip()
    except Exception as e: return "<<no log: %s>>"%e
def rd(p):
    try: return open(p).read()
    except Exception as e: return "<<%s>>"%e
def up(n,rest): return "../"*n+rest       # <obj>/metadata/sequences -> n levels up
def touch(p,content):
    os.makedirs(os.path.dirname(p),exist_ok=True); open(p,"w").write(content)

# ---------- setup (localhost trusted) ----------
p,up_ok=launch(fresh=True); assert up_ok, logtail()
show("add-dir a",{"mode":"add-dir","dir":"a"}); show("add-dir b",{"mode":"add-dir","dir":"b"})
show("create a/victim",{"mode":"create-object","dir":"a","object":"victim","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
show("create b/other",{"mode":"create-object","dir":"b","object":"other","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
show("create a/ak (auto_key seq)",{"mode":"create-object","dir":"a","object":"ak","splits":8,"max_key":8,"auto_key":"seq(k)","fields":["n:int"]})
for k in ("o1","o2"): show("insert b/other %s"%k,{"mode":"insert","dir":"b","object":"other","key":k,"value":{"n":1,"s":"tenant-b-secret"}})
for k in ("k1","k2"): show("insert a/victim %s"%k,{"mode":"insert","dir":"a","object":"victim","key":k,"value":{"n":1,"s":"x"}})
show("b/other sequence inv next",{"mode":"sequence","dir":"b","object":"other","name":"inv","action":"next"})
show("b/other sequence inv next",{"mode":"sequence","dir":"b","object":"other","name":"inv","action":"next"})
show("add-token ta_rw (tenant a, rw)",{"mode":"add-token","token":"ta_rw","dir":"a","perm":"rw"})
show("add-token ta_r (tenant a, r)",{"mode":"add-token","token":"ta_r","dir":"a","perm":"r"})
show("add-token ob_rw (object a/victim, rw)",{"mode":"add-token","token":"ob_rw","dir":"a","object":"victim","perm":"rw"})
show("add-token adm (global rwx)",{"mode":"add-token","token":"adm","perm":"rwx"})
stop(p)
p,up_ok=launch(strict=True); assert up_ok, logtail()      # DISABLE_LOCALHOST_TRUST=1: every request needs a token
print("strict mode: no token      =>",q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"current"}))

# ---------- SQ-1: `name` is not validated ----------
hdr("SQ-1 path traversal in sequence `name`, caller = tenant-scoped rw token `ta_rw` on dir a")
print("   caller ta_rw cannot read tenant b directly:",q({"mode":"get","dir":"b","object":"other","key":"o1"},"ta_rw"))
seq_dir=DB+"/a/victim/metadata/sequences"; print("   <obj>/metadata/sequences =",seq_dir,"(4 x '..' reaches DB_ROOT)")
show("read b/other counter (current)",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/metadata/sequences/inv"),"action":"current"},"ta_rw")
show("advance b/other counter (next)",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/metadata/sequences/inv"),"action":"next"},"ta_rw")
show("adm sees b/other counter",{"mode":"sequence","dir":"b","object":"other","name":"inv","action":"current"},"adm")
depth=len(seq_dir.strip("/").split("/"))
touch(RUN+"/outside/secret_number.txt","424242 is a number stored outside DB_ROOT\n")
show("read file outside DB_ROOT",{"mode":"sequence","dir":"a","victim":1,"dir":"a","object":"victim","name":up(depth,(RUN+"/outside/secret_number.txt").lstrip("/")),"action":"current"},"ta_rw")
show("read host file /proc/sys/kernel/pid_max",{"mode":"sequence","dir":"a","object":"victim","name":up(depth,"proc/sys/kernel/pid_max"),"action":"current"},"ta_rw")
show("reset b/other fields.conf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/fields.conf"),"action":"reset"},"ta_rw")
print("   b/other/fields.conf is now:",repr(rd(DB+"/b/other/fields.conf")[:40]))
show("adm get b/other o1",{"mode":"get","dir":"b","object":"other","key":"o1"},"adm")
show("adm count b/other",{"mode":"count","dir":"b","object":"other"},"adm")
show("next on b/other/planted (creates .lock)",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/planted"),"action":"next"},"ta_rw")
print("   b/other dir listing:",sorted(os.listdir(DB+"/b/other")))
show("r token ta_r tries traversal",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/metadata/sequences/inv"),"action":"current"},"ta_r")

hdr("SQ-1 consequences after a restart (each file overwritten by `sequence next` from ta_rw)")
toks=rd(DB+"/tokens.conf"); dirs=rd(DB+"/dirs.conf"); schm=rd(DB+"/schema.conf")
show("next on <DB>/tokens.conf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"tokens.conf"),"action":"next"},"ta_rw")
print("   tokens.conf is now:",repr(rd(DB+"/tokens.conf")),"| ta_rw still works in memory:",q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"current"},"ta_rw")[:40])
stop(p); p,up_ok=launch(strict=True); assert up_ok
show("AFTER RESTART list-tokens with auth=1",{"mode":"list-tokens"},"1")
show("AFTER RESTART get b/other as auth=1",{"mode":"get","dir":"b","object":"other","key":"o1"},"1")
show("AFTER RESTART add-token as auth=1",{"mode":"add-token","token":"minted_by_tenant_token","perm":"rwx"},"1")
show("AFTER RESTART old admin token",{"mode":"list-tokens"},"adm")
touch(DB+"/tokens.conf",toks)
stop(p); p,up_ok=launch(strict=True); assert up_ok

show("next on <DB>/dirs.conf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"dirs.conf"),"action":"next"},"ta_rw")
print("   dirs.conf is now:",repr(rd(DB+"/dirs.conf")),"| reply to the same caller in memory:",q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"current"},"ta_rw")[:50])
stop(p); p,up_ok=launch(strict=True); assert up_ok
show("AFTER RESTART db-dirs",{"mode":"db-dirs"},"adm")
show("AFTER RESTART get a/victim",{"mode":"get","dir":"a","object":"victim","key":"k1"},"adm")
touch(DB+"/dirs.conf",dirs)
stop(p); p,up_ok=launch(strict=True); assert up_ok

show("next on <DB>/schema.conf",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"schema.conf"),"action":"next"},"ta_rw")
print("   schema.conf is now:",repr(rd(DB+"/schema.conf")))
stop(p); p,up_ok=launch(strict=True)
print("   restart with that schema.conf: daemon up = %s, exit=%s"%(up_ok,p.poll()))
print("   daemon stderr tail:\n"+logtail(4))
touch(DB+"/schema.conf",schm)
stop(p); p,up_ok=launch(strict=True); assert up_ok
show("warm b/other (adm get o1)",{"mode":"get","dir":"b","object":"other","key":"o1"},"adm")
show("next on b/other data/kf/000.kf (ta_rw)",{"mode":"sequence","dir":"a","object":"victim","name":up(4,"b/other/data/kf/000.kf"),"action":"next"},"ta_rw")
time.sleep(1.0)
print("   daemon alive after in-place truncate of a mapped kf shard? poll=%s (None = alive; -7 = SIGBUS)"%p.poll())
print("   kf/000.kf size now:",os.path.getsize(DB+"/b/other/data/kf/000.kf") if os.path.exists(DB+"/b/other/data/kf/000.kf") else "gone")
print("   log tail:\n"+logtail(4))
stop(p); p,up_ok=launch(strict=True); assert up_ok
show("AFTER RESTART adm count b/other",{"mode":"count","dir":"b","object":"other"},"adm")
show("AFTER RESTART adm get b/other o2",{"mode":"get","dir":"b","object":"other","key":"o2"},"adm")
# put tenant b back for the remaining probes
shutil.rmtree(DB+"/b/other/backup",ignore_errors=True)
show("drop b/other",{"mode":"drop-object","dir":"b","object":"other"},"adm")
show("recreate b/other",{"mode":"create-object","dir":"b","object":"other","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]},"adm")

# ---------- SQ-3: torn read of `current` under concurrent `next` ----------
hdr("SQ-3 `current` takes no lock while `next` rewrites the file in place (8 next + 8 current writers, 4 s)")
def seq_path(o): return DB+"/a/%s/metadata/sequences/%s"%(o[0],o[1])
os.makedirs(DB+"/a/victim/metadata/sequences",exist_ok=True)
obs=[]; err=[]; stopat=time.time()+4.0
def nx():
    try:
        c=C()
        while time.time()<stopat: c.q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"next","auth":"ta_rw"})
        c.s.close()
    except Exception as e: err.append(repr(e))
def cur():
    try:
        c=C(); last=-1
        while time.time()<stopat:
            r=c.q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"current","auth":"ta_rw"})
            try: v=json.loads(r)["value"]
            except Exception: obs.append(("unparseable",r[:60])); continue
            if v==0: obs.append(("zero",v))
            elif v<last: obs.append(("went_backwards",last,v))
            elif v==last: pass
            last=v
        c.s.close()
    except Exception as e: err.append(repr(e))
ts=[threading.Thread(target=nx) for _ in range(8)]+[threading.Thread(target=cur) for _ in range(8)]
[t.start() for t in ts]; [t.join() for t in ts]
final=json.loads(q({"mode":"sequence","dir":"a","object":"victim","name":"s","action":"current"},"adm"))["value"]
print("   final counter:",final,"| anomalous `current` replies:",len(obs),"| examples:",obs[:8],"| errors:",err[:3])

# ---------- SQ-4: batch / state validation ----------
hdr("SQ-4 `batch` goes through atoi; counter state is not validated")
base={"mode":"sequence","dir":"a","object":"victim","action":"next-batch"}
for b in ["abc",-5,0,99999999999,2147483648,"7",2147483647,"5abc"]:
    o=dict(base); o["name"]="b1"; o["batch"]=b; show("next-batch batch=%r"%b,o,"ta_rw")
show("current b1",{"mode":"sequence","dir":"a","object":"victim","name":"b1","action":"current"},"ta_rw")
show("sequence next -> creates 's2'",{"mode":"sequence","dir":"a","object":"victim","name":"s2","action":"next"},"ta_rw")
touch(seq_path(("victim","s2")),"-5\n")
show("file edited to -5: current",{"mode":"sequence","dir":"a","object":"victim","name":"s2","action":"current"},"ta_rw")
show("file edited to -5: next",{"mode":"sequence","dir":"a","object":"victim","name":"s2","action":"next"},"ta_rw")
touch(seq_path(("victim","s2")),"9223372036854775807\n")
show("file edited to LLONG_MAX: next",{"mode":"sequence","dir":"a","object":"victim","name":"s2","action":"next"},"ta_rw")
touch(seq_path(("victim","s2")),"garbage\n")
show("file edited to garbage: current",{"mode":"sequence","dir":"a","object":"victim","name":"s2","action":"current"},"ta_rw")
show("insert into a/ak (auto_key seq k) #1",{"mode":"insert","dir":"a","object":"ak","value":{"n":1}},"ta_rw")
touch(DB+"/a/ak/metadata/sequences/k","-5\n")
show("k edited to -5: single insert",{"mode":"insert","dir":"a","object":"ak","value":{"n":2}},"ta_rw")
show("k is -5: bulk-insert 2 records",{"mode":"bulk-insert","dir":"a","object":"ak","records":[{"value":{"n":3}},{"value":{"n":4}}]},"ta_rw")

hdr("SQ-2 consequence of a lost counter write: empty state file reads as 0")
show("a/ak key 1 before",{"mode":"get","dir":"a","object":"ak","key":"1"},"ta_rw")
open(DB+"/a/ak/metadata/sequences/k","w").close()      # what a crash inside fopen("w")+fprintf can leave
stop(p); p,up_ok=launch(strict=True); assert up_ok
show("AFTER RESTART sequence k current",{"mode":"sequence","dir":"a","object":"ak","name":"k","action":"current"},"ta_rw")
show("insert after lost counter",{"mode":"insert","dir":"a","object":"ak","value":{"n":99}},"ta_rw")
show("a/ak key 1 after",{"mode":"get","dir":"a","object":"ak","key":"1"},"ta_rw")

# ---------- SQ-5: echo / leaks / wrong types ----------
hdr("SQ-5 reply escaping, path leak, wrong-type params")
show("name with a quote",{"mode":"sequence","dir":"a","object":"victim","name":'a"b',"action":"current"},"ta_rw")
show("name with a slash (no dir)",{"mode":"sequence","dir":"a","object":"victim","name":"nope/x","action":"next"},"ta_rw")
show("name null, action next",{"mode":"sequence","dir":"a","object":"victim","name":None,"action":"next"},"ta_rw")
show("name 123, action 'null'",{"mode":"sequence","dir":"a","object":"victim","name":123,"action":"null"},"ta_rw")
print("   sequence files now:",sorted(os.listdir(DB+"/a/victim/metadata/sequences")))
show("action NEXT (case)",{"mode":"sequence","dir":"a","object":"victim","name":"s","action":"NEXT"},"ta_rw")
show("mode Sequence (case), r token",{"mode":"Sequence","dir":"a","object":"victim","name":"s","action":"next"},"ta_r")

hdr("text protocol (needs a trusted address)")
c=C(); print("   strict, text sequence next     =>",c.q("sequence\x1Fvictim\x1Fs\x1Fnext")); c.s.close()
c=C(); print("   strict, text restore           =>",c.q("restore\x1Fvictim\x1Fnope\x1F--force")); c.s.close()
stop(p); p,up_ok=launch(strict=False); assert up_ok
c=C(); print("   trusted addr, text sequence    =>",c.q("sequence\x1Fvictim\x1Fs\x1Fnext"))
print("   trusted addr, text traversal   =>",c.q("sequence\x1Fvictim\x1F"+up(4,"b/other/metadata/sequences/tx")+"\x1Fnext")); c.s.close()
show("text traversal landed in tenant b",{"mode":"sequence","dir":"b","object":"other","name":"tx","action":"current"})
show("trusted addr, text restore (no token, no object rwx)",{"mode":"restore","dir":"a","object":"victim","from":"nope","force":True})
stop(p)
print("\ndaemon stderr tail:\n"+logtail(5))
print("leftover sequence dir:",sorted(os.listdir(DB+"/a/victim/metadata/sequences")))
sys.exit(0)
