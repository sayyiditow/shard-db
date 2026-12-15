# AUD Phase 3 slice 7, probe 4: restore from the wire (+ add-ip validation extras).
# Live against a scratch daemon under /tmp/claude-1000/s7/p4.
#   python3 AUD-P7-probe4.py > AUD-P7-probe4.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading,random,re
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p4/run"; PORT=48421; DB=RUN+"/db"; OUTSIDE=RUN+"/outside"; ADM="adm"
def launch(fresh=False,strict=True,extra=""):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True); os.makedirs(DB,exist_ok=True); os.makedirs(OUTSIDE,exist_ok=True)
    try: socket.create_connection(("127.0.0.1",PORT),timeout=0.4).close(); raise SystemExit("port busy - orphan")
    except OSError: pass
    if fresh: open(DB+"/tokens.conf","w").write(ADM+"\n")
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport AUTO_VACUUM=0\nexport AUTO_RESHARD_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else "")+extra)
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
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=300)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
def q(o,tok=ADM):
    if isinstance(o,str):        # raw wire bytes: splice the auth member in before the closing brace
        if tok: o=o[:-1]+',"auth":"%s"}'%tok
    else:
        o=dict(o)
        if tok: o["auth"]=tok
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def show(label,o,tok=ADM,w=50):
    r=q(o,tok); print("%-*s => %s"%(w,label,r[:250].replace("\n","\\n"))); return r
def hdr(t): print("\n== "+t)
def jsonok(r):
    try: json.loads(r); return True
    except Exception: return False
def seed(d="a",o="u",n=5):
    q({"mode":"add-dir","dir":d})
    q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
    for i in range(n): q({"mode":"insert","dir":d,"object":o,"key":"r%d"%i,"value":{"n":i,"s":"row%d"%i}})
def latest_backup(d="a",o="u"):
    b=DB+"/%s/%s/backup"%(d,o); return sorted(os.listdir(b))[-1] if os.path.isdir(b) else None

p,ok,n0=launch(fresh=True,strict=False); assert ok        # setup with localhost trusted (no seed weirdness)
q({"mode":"add-token","token":ADM,"perm":"rwx"})
seed(); show("count a/u",{"mode":"count","dir":"a","object":"u"})
show("backup a/u",{"mode":"backup","dir":"a","object":"u"})
bak=latest_backup(); print("   backup dir:",bak,"| contents:",sorted(os.listdir(DB+"/a/u/backup/"+bak)))

hdr("R1 happy path: mutate, refuse without force, restore with force")
show("insert r9",{"mode":"insert","dir":"a","object":"u","key":"r9","value":{"n":9,"s":"extra"}})
show("delete r1",{"mode":"delete","dir":"a","object":"u","key":"r1"})
show("count after mutation",{"mode":"count","dir":"a","object":"u"})
show("restore (no force)",{"mode":"restore","dir":"a","object":"u","from":bak})
show("restore force",{"mode":"restore","dir":"a","object":"u","from":bak,"force":True})
print("   after restore: r9 (post-backup row) still readable: %s | r1 back: %s"%(q({"mode":"get","dir":"a","object":"u","key":"r9"})[:40],q({"mode":"get","dir":"a","object":"u","key":"r1"})[:40]))
show("count after restore",{"mode":"count","dir":"a","object":"u"})
show("get r1 after restore",{"mode":"get","dir":"a","object":"u","key":"r1"})

hdr("R2 restore after truncate (force)")
show("truncate a/u",{"mode":"truncate","dir":"a","object":"u"})
show("restore (no force, post-truncate)",{"mode":"restore","dir":"a","object":"u","from":bak})
show("restore force (post-truncate)",{"mode":"restore","dir":"a","object":"u","from":bak,"force":True})
show("count after that",{"mode":"count","dir":"a","object":"u"})

hdr("R3 `from` parameter: traversal, odd values, wrong types")
for f in ["../u","a/b","..",".","","x\"y","a\tb","%s"%(bak),123,True,["x"],None,"backup"]:
    r=show("from=%r"%f,{"mode":"restore","dir":"a","object":"u","from":f,"force":True})
    print("      reply is valid JSON: %s"%jsonok(r))
r=q('{"mode":"restore","dir":"a","object":"u","from":"x\\qy","force":true}')   # raw invalid JSON escape in the string
print("   %-50s => %s   [valid JSON: %s]"%("from with a raw \\q escape (invalid JSON sent)",r,jsonok(r)))
print("   any directory planted outside backup/ by those:",[d for d in os.listdir(DB+"/a") if d!="u"])

hdr("R4 geometry / auto_key mismatch refusals")
q({"mode":"add-dir","dir":"b"}); q({"mode":"create-object","dir":"b","object":"w","splits":16,"max_key":16,"fields":["n:int","s:varchar:32"]})
show("backup b/w (splits=16)",{"mode":"backup","dir":"b","object":"w"})
bw=latest_backup("b","w")
shutil.copytree(DB+"/b/w/backup/"+bw,DB+"/a/u/backup/bwgeo")
show("restore bwgeo (splits 16 vs live 8)",{"mode":"restore","dir":"a","object":"u","from":"bwgeo","force":True})
show("a/u count after the refusal",{"mode":"count","dir":"a","object":"u"})
q({"mode":"create-object","dir":"b","object":"uk","splits":8,"max_key":8,"auto_key":"seq(k)","fields":["n:int"]})
show("backup b/uk",{"mode":"backup","dir":"b","object":"uk"})
uk=latest_backup("b","uk")
shutil.copytree(DB+"/b/uk/backup/"+uk,DB+"/a/u/backup/bukseq")
show("restore bukseq (auto_key seq + max_key 8 vs live none/16)",{"mode":"restore","dir":"a","object":"u","from":"bukseq","force":True})
print("   a/u count after:",q({"mode":"count","dir":"a","object":"u"}))
for junk in ("bwgeo","bukseq"): shutil.rmtree(DB+"/a/u/backup/"+junk)

hdr("R5 hostile manifests")
hdr("R5a object.json with splits=0 restored into an object whose schema.conf line is gone")
q({"mode":"drop-object","dir":"b","object":"w"})
q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
show("backup b/w",{"mode":"backup","dir":"b","object":"w"}); bw2=latest_backup("b","w")
show("insert b/w one row",{"mode":"insert","dir":"b","object":"w","key":"z1","value":{"n":1,"s":"v"}})
show("backup b/w again",{"mode":"backup","dir":"b","object":"w"}); bw3=latest_backup("b","w")
mpath=DB+"/b/w/backup/"+bw3+"/object.json"
man=json.load(open(mpath)); man["splits"]=0; json.dump(man,open(mpath,"w"),separators=(",",":"))
print("   tampered manifest:",open(mpath).read()[:120])
# operator wipes the schema line ON DISK while the daemon keeps running (a restart in this state
# is refused with good reason; restore's install path is the in-session recovery for it)
lines=[l for l in open(DB+"/schema.conf").read().split("\n") if l and not l.startswith("b:w")]
tmp=DB+"/schema.conf.probe"; open(tmp,"w").write("\n".join(lines)+"\n"); os.replace(tmp,DB+"/schema.conf")
print("   line removed on disk while running; b:w lines now:",[l for l in open(DB+"/schema.conf").read().split("\n") if l.startswith("b:w")])
show("restore b/w (no live line, tampered splits=0)",{"mode":"restore","dir":"b","object":"w","from":bw3,"force":True})
print("   schema.conf b:w line now:",[l for l in open(DB+"/schema.conf").read().split("\n") if l.startswith("b:w")])
stop(p); p,ok,n0=launch(strict=True)
print("   restart with that line: up=%s"%ok)
if not ok: print("      stderr:",[l.strip() for l in open(RUN+"/out.txt") if "refusing" in l][-1:])
show("count b/w after restart",{"mode":"count","dir":"b","object":"w"})
show("get b/w z1 after restart",{"mode":"get","dir":"b","object":"w","key":"z1"})
# repair by hand for the next sections (daemon may be down; bring it up either way)
if p.poll() is not None or not ok:
    lines=[l for l in open(DB+"/schema.conf").read().split("\n") if l and not l.startswith("b:w")]
    lines.append("b:w:8:16:2:8:layout=packed")
    open(tmp,"w").write("\n".join(lines)+"\n"); os.replace(tmp,DB+"/schema.conf")
    p,ok,n0=launch(); assert ok

hdr("R5b manifest with splits=-1 / garbage")
for bad in ('{"splits":-1,"max_key":16,"storage_version":2,"streams":8,"layout":"packed","files":1}',
            '{"splits":8,"max_key":16,"storage_version":2,"streams":0,"layout":"packed","files":1}',
            'not json at all',
            '{"splits":8,"max_key":16,"storage_version":1,"streams":8,"layout":"packed","files":1}'):
    q({"mode":"drop-object","dir":"b","object":"w"}); q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
    show("backup b/w",{"mode":"backup","dir":"b","object":"w"}); bx=latest_backup("b","w")
    open(DB+"/b/w/backup/"+bx+"/object.json","w").write(bad)
    show("manifest=%s => restore"%bad[:48],{"mode":"restore","dir":"b","object":"w","from":bx,"force":True})

hdr("R6 backup/<from> is a symlink to outside the DB root (hand-planted; stat follows it)")
q({"mode":"drop-object","dir":"b","object":"w"}); q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
show("backup b/w",{"mode":"backup","dir":"b","object":"w"}); bx=latest_backup("b","w")
os.rename(DB+"/b/w/backup/"+bx,OUTSIDE+"/evilbak"); os.symlink(OUTSIDE+"/evilbak",DB+"/b/w/backup/"+bx)
show("tamper the hijacked manifest",{"mode":"count","dir":"b","object":"w"})
man_p=OUTSIDE+"/evilbak/object.json"; man=json.load(open(man_p)); man["splits"]=8; json.dump(man,open(man_p,"w"),separators=(",",":"))
show("restore through the symlink",{"mode":"restore","dir":"b","object":"w","from":bx,"force":True})
show("b/w count after (outside data now live?)",{"mode":"count","dir":"b","object":"w"})
os.remove(DB+"/b/w/backup/"+bx)

hdr("R7 entry-level symlinks inside the backup: silently skipped by the copy")
q({"mode":"drop-object","dir":"b","object":"w"}); q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
for i in range(40): q({"mode":"insert","dir":"b","object":"w","key":"s%02d"%i,"value":{"n":i,"s":"v"}})
show("backup b/w (40 keys, all shards)",{"mode":"backup","dir":"b","object":"w"}); bx=latest_backup("b","w")
kfd=DB+"/b/w/backup/"+bx+"/data/kf"
for f in os.listdir(kfd):
    os.remove(kfd+"/"+f); os.symlink("/etc/hostname",kfd+"/"+f)
print("   data/kf entries now (all symlinks):",sorted(os.listdir(kfd))[:4],"...")
show("restore (force) from the gutted backup",{"mode":"restore","dir":"b","object":"w","from":bx,"force":True})
show("b/w count after",{"mode":"count","dir":"b","object":"w"})
bad=0
for i in range(40):
    r=q({"mode":"get","dir":"b","object":"w","key":"s%02d"%i})
    if '"s":"v"' not in r: bad+=1
print("   keys unreadable after the restore: %d of 40 (backup entries were symlinks the copier skipped silently)"%bad)

hdr("R8 backup without fields.conf while the live schema has moved on")
q({"mode":"drop-object","dir":"b","object":"w"}); q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
q({"mode":"insert","dir":"b","object":"w","key":"z1","value":{"n":1,"s":"v"}})
show("backup b/w (1-field era)",{"mode":"backup","dir":"b","object":"w"}); bx=latest_backup("b","w")
show("add-field t:long (rebuild, 3 fields now)",{"mode":"add-field","dir":"b","object":"w","fields":["t:long:default=7"]})
show("insert z2 (3-field record)",{"mode":"insert","dir":"b","object":"w","key":"z2","value":{"n":2,"s":"v","t":5}})
os.remove(DB+"/b/w/backup/"+bx+"/fields.conf")
show("restore old data with fields.conf deleted from the backup",{"mode":"restore","dir":"b","object":"w","from":bx,"force":True})
print("   live fields.conf now:",open(DB+"/b/w/fields.conf").read().split())
show("get z1 (old-layout record under new schema)",{"mode":"get","dir":"b","object":"w","key":"z1"})
show("count b/w",{"mode":"count","dir":"b","object":"w"})
show("fetch 2 rows",{"mode":"fetch","dir":"b","object":"w","offset":0,"limit":5})

hdr("R9 restore_tokens")
q({"mode":"drop-object","dir":"b","object":"w"}); q({"mode":"create-object","dir":"b","object":"w","splits":8,"max_key":16,"fields":["n:int","s:varchar:32"]})
q({"mode":"insert","dir":"b","object":"w","key":"z1","value":{"n":1,"s":"v"}})
show("backup b/w",{"mode":"backup","dir":"b","object":"w"}); bx=latest_backup("b","w")
show("remove-token... create object token btok",{"mode":"add-token","token":"btok","dir":"b","object":"w","perm":"rw"})
show("backup again (tokens included)",{"mode":"backup","dir":"b","object":"w"}); bx2=latest_backup("b","w")
open(DB+"/b/w/backup/"+bx2+"/tokens.conf","a").write("sneaky\nlongsneakyXXXX:rwx\n")
print("   backup tokens.conf now:",open(DB+"/b/w/backup/"+bx2+"/tokens.conf").read().split())
show("restore WITHOUT restore_tokens (force, into the live object)",{"mode":"restore","dir":"b","object":"w","from":bx2,"force":True})
show("sneaky still dead (write)",{"mode":"insert","dir":"b","object":"w","key":"k","value":{"n":1,"s":"v"}},"sneaky")
show("restore WITH restore_tokens:true",{"mode":"restore","dir":"b","object":"w","from":bx2,"force":True,"restore_tokens":True})
show("sneaky now writes (rw)",{"mode":"insert","dir":"b","object":"w","key":"k","value":{"n":1,"s":"v"}},"sneaky")
show("longsneakyXXXX (rwx) truncates",{"mode":"truncate","dir":"b","object":"w"},"longsneakyXXXX")
show("longsneakyXXXX on another object of b",{"mode":"insert","dir":"b","object":"uk","key":"x","value":{"n":1}},"longsneakyXXXX")
print("   b/w/tokens.conf on disk after the merge:",open(DB+"/b/w/tokens.conf").read().split() if os.path.exists(DB+"/b/w/tokens.conf") else "(absent)")
show("remove-token sneaky",{"mode":"remove-token","token":"sneaky"})
show("remove-token longsneakyXXXX",{"mode":"remove-token","token":"longsneakyXXXX"})

hdr("R10 crash mid-restore (SIGKILL, 6 rounds): restart must roll back or commit cleanly")
stop(p); p,ok,n0=launch(); assert ok
q({"mode":"drop-object","dir":"b","object":"big"} if False else {"mode":"db-dirs"})
q({"mode":"create-object","dir":"b","object":"big","splits":8,"max_key":16,"fields":["n:int","s:varchar:512"]})
bigv="x"*400
c=C(); badins=0
for i in range(60000):
    if '"inserted"' not in c.q({"mode":"insert","dir":"b","object":"big","key":"b%05d"%i,"value":{"n":i,"s":bigv},"auth":ADM}): badins+=1
c.s.close()
print("   seeded 60000 rows, failed inserts: %d | count now: %s"%(badins,q({"mode":"count","dir":"b","object":"big"})))
show("backup b/big",{"mode":"backup","dir":"b","object":"big"}); bigbak=latest_backup("b","big")
show("count before backup",{"mode":"count","dir":"b","object":"big"})
bsz=0
for d_,_,fsz in os.walk(DB+"/b/big/backup/"+bigbak):
    for f in fsz: bsz+=os.stat(os.path.join(d_,f)).st_size
print("   backup size: %.1f MB"%(bsz/1048576.0))
for rnd in range(6):
    show("mutate b/big round %d (insert + delete)"%rnd,{"mode":"insert","dir":"b","object":"big","key":"m%d"%rnd,"value":{"n":1,"s":"m"}})
    q({"mode":"delete","dir":"b","object":"big","key":"b%05d"%(rnd*7)})
    res=[]; stopflag=[False]
    def do_restore():
        try: res.append(q({"mode":"restore","dir":"b","object":"big","from":bigbak,"force":True}))
        except Exception as e: res.append("CONN FAIL %s"%e)
    t=threading.Thread(target=do_restore); t.start(); time.sleep(random.uniform(0.02,0.4)); p.kill(); p.wait(); stopflag[0]=True; t.join()
    stages=[d_ for d_ in os.listdir(DB+"/b/big") if d_.startswith(".restore-")]
    p,ok,n0=launch(); assert ok, "restart refused after mid-restore kill"
    cnt=q({"mode":"count","dir":"b","object":"big"})
    sample=q({"mode":"get","dir":"b","object":"big","key":"b%05d"%(rnd*7)})
    mrow=q({"mode":"get","dir":"b","object":"big","key":"m%d"%rnd})
    stages2=[d_ for d_ in os.listdir(DB+"/b/big") if d_.startswith(".restore-")]
    print("   round %d: restore reply before kill: %s | stages before restart: %d | restart up=%s | count=%s | deleted-row state: %s | mutated-row: %s | stages after restart: %d"%(
        rnd,(res[0][:60].replace("\n"," ") if res else "?"),len(stages),ok,cnt[:40],sample[:70].replace("\n"," "),mrow[:60].replace("\n"," "),len(stages2)))

show("final clean restore after the crash rounds",{"mode":"restore","dir":"b","object":"big","from":bigbak,"force":True})
show("count after the final restore (expect 15000)",{"mode":"count","dir":"b","object":"big"})

hdr("R11 add-ip validation extras (same daemon, admin via token)")
show("add-ip not-an-ip",{"mode":"add-ip","ip":"not-an-ip"})
show("add-ip 300-char junk",{"mode":"add-ip","ip":"Z"*300})
print("   stored form: %r"%q({"mode":"list-ips"})[:200])
show("add-ip duplicate 10.1.1.1",{"mode":"add-ip","ip":"10.1.1.1"})
show("add-ip 10.1.1.1 again",{"mode":"add-ip","ip":"10.1.1.1"})
show("remove-ip 10.1.1.1",{"mode":"remove-ip","ip":"10.1.1.1"})
show("remove-ip 10.1.1.1 again",{"mode":"remove-ip","ip":"10.1.1.1"})
show("add-ip ip=null",{"mode":"add-ip","ip":None})
show("add-ip ip=[]",{"mode":"add-ip","ip":[]})
print("   list-ips:",q({"mode":"list-ips"}))
stop(p)
print("\nleftover restore stages anywhere:",[os.path.join(r,d_) for r,ds,fs in os.walk(DB) for d_ in ds if d_.startswith(".restore-")])
sys.exit(0)
