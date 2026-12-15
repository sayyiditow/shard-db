# AUD Phase 3 slice 7, probe 2: add-dir / remove-dir (+ dirs.conf loader, startup interplay).
# Live against a scratch daemon under /tmp/claude-1000/s7/p2.
#   python3 AUD-P7-probe2.py > AUD-P7-probe2.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util,threading,random
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p2/run"; PORT=48417; DB=RUN+"/db"
p=None
def launch(strict=False,fresh=False,quiet=False):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\nexport AUTO_VACUUM=0\nexport AUTO_RESHARD_ENABLE=0\n'+("export DISABLE_LOCALHOST_TRUST=1\n" if strict else ""))
    out=open(RUN+"/out.txt","a")
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=out,stderr=subprocess.STDOUT)
    ok=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); ok=True; break
        except OSError: time.sleep(0.1)
    if not ok and not quiet: print("   START REFUSED (exit=%s). daemon stderr: %s"%(p.poll(),refusal()))
    return p,ok
def refusal():
    ls=[l.rstrip() for l in open(RUN+"/out.txt") if "refusing to start" in l or "Error" in l or "failed" in l.lower()]
    return ls[-1] if ls else "(no refusal line)"
def stop(p_):
    if p_ and p_.poll() is None: p_.terminate()
    try: p_.wait(20)
    except Exception:
        if p_: p_.kill(); p_.wait()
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
def show(label,o,tok=None,w=50):
    r=q(o,tok); print("%-*s => %s"%(w,label,r[:300].replace("\n","\\n"))); return r
def hdr(t): print("\n== "+t)
def dirs():
    try: return json.loads(q({"mode":"db-dirs"}))
    except Exception: return "<<daemon down>>"
def file_lines(): return [l for l in open(DB+"/dirs.conf").read().split("\n") if l]
def schema_lines(): return [l for l in open(DB+"/schema.conf").read().split("\n") if l]
def mkobj(d,o="o",tok=None): return q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["n:int"]},tok)
def restart(strict=False,quiet=False):
    stop(p); return launch(strict,quiet=quiet)
def rewrite(path,text):
    tmp=path+".probe.tmp"; open(tmp,"w").write(text); os.replace(tmp,path)
def handfix(drop_dirnames):
    """operator-style repair: drop the tenant from dirs.conf/schema.conf and remove its tree"""
    keep=[l for l in file_lines() if l not in drop_dirnames]
    sk=[l for l in schema_lines() if l.split(":")[0] not in drop_dirnames]
    rewrite(DB+"/dirs.conf","\n".join(keep)+"\n"); rewrite(DB+"/schema.conf","\n".join(sk)+"\n")
    for d in drop_dirnames: shutil.rmtree(DB+"/"+d,ignore_errors=True)

p,ok=launch(fresh=True); assert ok, refusal()
show("create default/u",{"mode":"create-object","dir":"default","object":"u","splits":8,"max_key":16,"fields":["n:int"]})
show("insert default/u k1",{"mode":"insert","dir":"default","object":"u","key":"k1","value":{"n":1}})

# ---------------- A. names the loaders treat specially ----------------
hdr("A1 tenant name starting with '#': a comment for the dirs.conf loader and for schema.conf")
show("add-dir #x",{"mode":"add-dir","dir":"#x"})
show("create-object in #x",{"mode":"create-object","dir":"#x","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
show("insert #x/o k1",{"mode":"insert","dir":"#x","object":"o","key":"k1","value":{"n":1}})
show("get #x/o k1",{"mode":"get","dir":"#x","object":"o","key":"k1"})
show("add-token tenant #x",{"mode":"add-token","token":"hashdir","dir":"#x","perm":"rwx"})
print("   dirs.conf:",file_lines(),"| schema.conf:",schema_lines())
p,ok=restart(); print("   restart after that: up=%s"%ok)
print("   AFTER RESTART db-dirs:",dirs())
show("add-dir #x (again)",{"mode":"add-dir","dir":"#x"})
show("get #x/o k1",{"mode":"get","dir":"#x","object":"o","key":"k1"})
show("list-objects #x",{"mode":"list-objects","dir":"#x"})
print("   dirs.conf now:",file_lines())
handfix(["#x"])

hdr("A2 tenant name with a LEADING SPACE: works at runtime, next start refuses the whole instance")
show("add-dir ' lead'",{"mode":"add-dir","dir":" lead"})
show("create-object in ' lead'",{"mode":"create-object","dir":" lead","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
show("insert ' lead'/o k1",{"mode":"insert","dir":" lead","object":"o","key":"k1","value":{"n":1}})
show("get ' lead'/o k1",{"mode":"get","dir":" lead","object":"o","key":"k1"})
print("   schema.conf:",[l for l in schema_lines() if "lead" in l],"| db-dirs has it:", " lead" in dirs())
p,ok=restart(quiet=True); print("   stop + start again: up=%s exit=%s | stderr: %s"%(ok,p.poll(),refusal()))
print("   another tenant in the same root, right now:",q({"mode":"get","dir":"default","object":"u","key":"k1"}))
handfix([" lead"])
p,ok=restart(); print("   after a hand fix (drop the tenant from dirs.conf + schema.conf): up=%s"%ok)

hdr("A2b same name WITHOUT an object, plus a tenant token: the token file is looked up under the stripped name")
show("add-dir ' lead'",{"mode":"add-dir","dir":" lead"})
show("add-token tenant ' lead' (rwx)",{"mode":"add-token","token":"spacetok","dir":" lead","perm":"rwx"})
print("   on disk:",repr(open(DB+"/ lead/tokens.conf").read()))
p,ok=restart(strict=True); print("   restart (no object there): up=%s"%ok)
show("AFTER RESTART list-tokens",{"mode":"list-tokens"},"spacetok")
p,ok=restart()
print("   AFTER RESTART list-tokens (trusted addr):",q({"mode":"list-tokens"}))
handfix([" lead"])

hdr("A2c trailing space and embedded space are fine at runtime and after a restart")
for nm in ("trail ","mid dle"):
    show("add-dir %r"%nm,{"mode":"add-dir","dir":nm}); show("create-object in %r"%nm,{"mode":"create-object","dir":nm,"object":"o","splits":8,"max_key":16,"fields":["n:int"]})
    show("insert %r/o k1"%nm,{"mode":"insert","dir":nm,"object":"o","key":"k1","value":{"n":1}})
p,ok=restart(quiet=True); print("   restart: up=%s"%ok)
for nm in ("trail ","mid dle"): show("AFTER RESTART get %r/o k1"%nm,{"mode":"get","dir":nm,"object":"o","key":"k1"})
handfix(["trail ","mid dle"])
p,ok=restart(); assert ok, refusal()

hdr("A3 rejected names")
for n in ['a"b',"a/b","a\\b","..",".hidden","a..b","a:b","x"*65,"a\tb","a\x01b",""]:
    show("add-dir %r"%n,{"mode":"add-dir","dir":n})
show("add-dir 64-char name",{"mode":"add-dir","dir":"y"*64})
show("remove-dir 64-char name",{"mode":"remove-dir","dir":"y"*64})

hdr("A4 tenant named like one of the root's own files: add-dir answers dir_added, the next start is refused")
for nm in ("tokens.conf","schema.conf","dirs.conf","allowed_ips.conf"):
    if not os.path.exists(DB+"/"+nm): open(DB+"/"+nm,"w").write("seed\n")
    show("add-dir %s (a file with that name exists)"%nm,{"mode":"add-dir","dir":nm})
    print("   %s is a %s"%(nm,"directory" if os.path.isdir(DB+"/"+nm) else "regular file"))
    p,ok=restart(quiet=True)
    print("   stop + start: up=%s exit=%s | stderr: %s"%(ok,p.poll(),refusal()))
    if not ok:
        keep=[l for l in file_lines() if l!=nm]; rewrite(DB+"/dirs.conf","\n".join(keep)+"\n")
        p,ok=restart(quiet=True); print("   after removing the line from dirs.conf: up=%s"%ok)
show("add-dir allowed_ips.conf when no such file exists yet",{"mode":"add-dir","dir":"allowed_ips.conf"})
print("   allowed_ips.conf is a:",("directory" if os.path.isdir(DB+"/allowed_ips.conf") else "file"))
show("add-ip 10.9.9.9",{"mode":"add-ip","ip":"10.9.9.9"})
show("list-ips",{"mode":"list-ips"})
if os.path.isdir(DB+"/allowed_ips.conf"): shutil.rmtree(DB+"/allowed_ips.conf")
q({"mode":"remove-dir","dir":"allowed_ips.conf","check_empty":False})
p,ok=restart(); assert ok, refusal()

hdr("A5 a tenant directory that holds an object tree but no schema.conf line (the 'Moving tenants' doc flow: copy <dir>/ over, register it)")
shutil.copytree(DB+"/default/u",DB+"/moved/u")
show("add-dir moved (object tree copied in)",{"mode":"add-dir","dir":"moved"})
show("get moved/u k1",{"mode":"get","dir":"moved","object":"u","key":"k1"})
show("count moved/u",{"mode":"count","dir":"moved","object":"u"})
p,ok=restart(quiet=True); print("   stop + start: up=%s exit=%s | stderr: %s"%(ok,p.poll(),refusal()))
handfix(["moved"]); p,ok=restart(); assert ok, refusal()

# ---------------- B. remove-dir ----------------
hdr("B1 check_empty (default)")
show("add-dir t1",{"mode":"add-dir","dir":"t1"}); mkobj("t1")
show("remove-dir t1 (has an object)",{"mode":"remove-dir","dir":"t1"})
show("add-dir t2",{"mode":"add-dir","dir":"t2"}); open(DB+"/t2/tokens.conf","w").write("a:r\n")
show("remove-dir t2 (only tokens.conf)",{"mode":"remove-dir","dir":"t2"})
show("add-dir t3",{"mode":"add-dir","dir":"t3"}); open(DB+"/t3/.DS_Store","w").write("")
show("remove-dir t3 (no object, one stray file)",{"mode":"remove-dir","dir":"t3"})
show("list-objects t3 (shows no object)",{"mode":"list-objects","dir":"t3"})
os.remove(DB+"/t3/.DS_Store"); show("remove-dir t3 (stray file removed)",{"mode":"remove-dir","dir":"t3"})

hdr("B2 check_empty values, each on a dir that still holds an object")
for i,v in enumerate([0,"0",False,"false",None,"","FALSE",[],{},1,"true"]):
    d="c%d"%i; q({"mode":"add-dir","dir":d}); mkobj(d)
    r=show("object present, check_empty=%r"%v,{"mode":"remove-dir","dir":d,"check_empty":v})
    print("   %-24s object tree on disk: %s | tenant still registered: %s"%("",os.path.exists(DB+"/%s/o/fields.conf"%d),d in dirs()))
    if d in dirs(): q({"mode":"remove-dir","dir":d,"check_empty":False})
    shutil.rmtree(DB+"/"+d,ignore_errors=True)

hdr("B3 check_empty:false on a dir with data: is the tree removed?")
q({"mode":"add-dir","dir":"fd"}); mkobj("fd"); q({"mode":"insert","dir":"fd","object":"o","key":"k1","value":{"n":7}})
show("remove-dir fd check_empty:false",{"mode":"remove-dir","dir":"fd","check_empty":False})
print("   <db>/fd/o/fields.conf still on disk: %s | schema.conf still names fd: %s"%(os.path.exists(DB+"/fd/o/fields.conf"),any(l.startswith("fd:") for l in schema_lines())))
show("get fd/o k1",{"mode":"get","dir":"fd","object":"o","key":"k1"})
p,ok=restart(); print("   restart: up=%s | db-dirs: %s"%(ok,dirs()))
show("AFTER RESTART get fd/o k1",{"mode":"get","dir":"fd","object":"o","key":"k1"})
show("add-dir fd again",{"mode":"add-dir","dir":"fd"})
show("then get fd/o k1",{"mode":"get","dir":"fd","object":"o","key":"k1"})
q({"mode":"remove-dir","dir":"fd"}); shutil.rmtree(DB+"/fd",ignore_errors=True)

hdr("B4 remove-dir does not validate the name: directory-emptiness oracle for arbitrary paths (server admin)")
os.makedirs(RUN+"/outside_nonempty",exist_ok=True); open(RUN+"/outside_nonempty/f","w").write("x"); os.makedirs(RUN+"/outside_empty",exist_ok=True)
show("remove-dir ../outside_nonempty",{"mode":"remove-dir","dir":"../outside_nonempty"})
show("remove-dir ../outside_empty",{"mode":"remove-dir","dir":"../outside_empty"})
show("remove-dir ../does_not_exist",{"mode":"remove-dir","dir":"../does_not_exist"})
print("   db-dirs still:",dirs())

hdr("B5 wrong-type / odd parameters")
show("remove-dir dir=[\"a\"]",{"mode":"remove-dir","dir":["a"]})
show("remove-dir dir={\"a\":1}",{"mode":"remove-dir","dir":{"a":1}})
show("add-dir dir=null",{"mode":"add-dir","dir":None})
show("add-dir dir=123",{"mode":"add-dir","dir":123})
show("add-dir dir=[\"arr\"]",{"mode":"add-dir","dir":["arr"]})
print("   db-dirs:",dirs(),"| on disk:",[d for d in os.listdir(DB) if d in ("null","123")],"| is 'arr' a dir:",os.path.isdir(DB+"/arr"))
for d in ("null","123","arr"):
    if d in dirs(): q({"mode":"remove-dir","dir":d})
    shutil.rmtree(DB+"/"+d,ignore_errors=True)
show("remove-dir (no dir)",{"mode":"remove-dir"})
show("remove-dir default",{"mode":"remove-dir","dir":"default"})
show("then get default/u k1",{"mode":"get","dir":"default","object":"u","key":"k1"})
show("db-dirs",{"mode":"db-dirs"})
p,ok=restart(quiet=True); print("   restart with the auto-registered 'default' tenant removed: up=%s | db-dirs=%s"%(ok,dirs()))
show("create-object re-registers default?",{"mode":"create-object","dir":"default","object":"v","splits":8,"max_key":16,"fields":["n:int"]})
show("db-dirs",{"mode":"db-dirs"}); q({"mode":"drop-object","dir":"default","object":"v"})

# ---------------- C. persistence when the write fails ----------------
hdr("C. read-only DB_ROOT directory (chmod 555): what the daemon reports vs what is on disk")
os.chmod(DB,0o555)
try:
    show("add-dir ro1 (root is read-only)",{"mode":"add-dir","dir":"ro1"})
    print("   ro1 registered in memory: %s | on disk: dir=%s, line in dirs.conf=%s"%("ro1" in dirs(),os.path.isdir(DB+"/ro1"),"ro1" in file_lines()))
    show("create-object in ro1",{"mode":"create-object","dir":"ro1","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
    q({"mode":"add-dir","dir":"gone1"}) if False else None
finally:
    os.chmod(DB,0o755)
show("add-dir rw2 (root writable again)",{"mode":"add-dir","dir":"rw2"})
os.chmod(DB,0o555)
try:
    show("remove-dir rw2 (root is read-only)",{"mode":"remove-dir","dir":"rw2"})
    print("   rw2 still registered after the reply: %s | still a line in dirs.conf: %s"%("rw2" in dirs(),"rw2" in file_lines()))
finally:
    os.chmod(DB,0o755)
print("   daemon log lines about the failed write:",[l.strip()[-120:] for l in open(RUN+"/out.txt") if "remove_dir" in l or "add_dir" in l][-3:])
p,ok=restart(); print("   AFTER RESTART: ro1 registered=%s | rw2 registered=%s | db-dirs=%s"%("ro1" in dirs(),"rw2" in dirs(),dirs()))

# ---------------- D. crash mid add-dir ----------------
hdr("D. SIGKILL during bursts of add-dir, then restart (5 rounds)")
for rnd in range(5):
    p,ok=restart(); assert ok, refusal()
    names=["k%d_%d"%(rnd,i) for i in range(400)]; done=[]; lock=threading.Lock(); stopflag=[False]
    def adder(sub):
        try:
            c=C()
            for n in sub:
                if stopflag[0]: break
                r=c.q({"mode":"add-dir","dir":n})
                if '"dir_added"' in r or '"dir_exists"' in r:
                    with lock: done.append(n)
            c.s.close()
        except Exception: pass
    ts=[threading.Thread(target=adder,args=(names[i::8],)) for i in range(8)]
    [t.start() for t in ts]; time.sleep(random.uniform(0.03,0.25)); p.kill(); p.wait(); stopflag[0]=True; [t.join() for t in ts]
    lines=file_lines(); other=[l for l in lines if not l.startswith("k%d_"%rnd)]
    torn=[l for l in lines if l.startswith("k%d_"%rnd) and l not in names]
    acked_lost=set(done)-set(lines)
    p,ok=restart(quiet=True)
    print("   round %d: acked=%d | lines for this round=%d, torn=%d, duplicated=%d, acked-but-not-on-disk=%d | restart up=%s, registered=%d, schema/default lines kept=%s"%(
        rnd,len(done),len(lines)-len(other),len(torn),len(lines)-len(set(lines)),len(acked_lost),ok,len(dirs()),all(l in dirs() for l in other if not l.startswith("#"))))
    for n in names: shutil.rmtree(DB+"/"+n,ignore_errors=True)
    keep=[l for l in file_lines() if not l.startswith("k%d_"%rnd)]; rewrite(DB+"/dirs.conf","\n".join(keep)+"\n")
p,ok=restart(); assert ok, refusal()

# ---------------- E. concurrency ----------------
hdr("E1 8 threads x 60 add-dir, then 8 threads x remove-dir")
names=["e%03d"%i for i in range(480)]; errs=[]
def run(fn):
    try:
        c=C()
        for n in fn: c.q({"mode":("add-dir" if fn is names else "remove-dir"),"dir":n})
        c.s.close()
    except Exception as e: errs.append(repr(e))
def par(mode):
    def w(sub):
        try:
            c=C()
            for n in sub: c.q({"mode":mode,"dir":n})
            c.s.close()
        except Exception as e: errs.append(repr(e))
    ts=[threading.Thread(target=w,args=(names[i::8],)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
par("add-dir")
mem=set(dirs()); fl=file_lines()
print("   in memory: %d (expected 481) | lines in dirs.conf: %d | names missing from memory: %d | missing from file: %d | duplicate lines: %d | errors: %s"%(len(mem),len(fl),len(set(names)-mem),len(set(names)-set(fl)),len(fl)-len(set(fl)),errs[:2]))
par("remove-dir")
print("   after removal: db-dirs=%s file=%s"%(dirs(),file_lines()))
for n in names: shutil.rmtree(DB+"/"+n,ignore_errors=True)

hdr("E2 check_empty TOCTOU: thread A creates/drops tX/o while thread B calls remove-dir tX (default check_empty)")
q({"mode":"add-dir","dir":"tX"}); wins=[]; rm=[0]; tries=[0]
def creator():
    c=C()
    for i in range(150):
        if '"created"' in c.q({"mode":"create-object","dir":"tX","object":"o","splits":8,"max_key":16,"fields":["n:int"]}):
            time.sleep(0.002); c.q({"mode":"drop-object","dir":"tX","object":"o"})
    c.s.close()
def remover():
    c=C()
    for i in range(150):
        tries[0]+=1
        r=c.q({"mode":"remove-dir","dir":"tX"})
        if '"dir_removed"' in r:
            rm[0]+=1
            if os.path.exists(DB+"/tX/o"): wins.append("object tree present")
            q({"mode":"add-dir","dir":"tX"})
    c.s.close()
a=threading.Thread(target=creator); b=threading.Thread(target=remover); a.start(); b.start(); a.join(); b.join()
print("   remove-dir calls: %d | answered dir_removed: %d | of those, an object tree existed on disk right after: %d"%(tries[0],rm[0],len(wins)))
shutil.rmtree(DB+"/tX",ignore_errors=True); q({"mode":"remove-dir","dir":"tX","check_empty":False})

# ---------------- F. DIRS_BUCKETS ----------------
hdr("F. more tenants than DIRS_BUCKETS (2048)")
p,ok=restart(); assert ok, refusal()
c=C(); first_fail=None; n_ok=0
for i in range(2100):
    r=c.q({"mode":"add-dir","dir":"m%04d"%i})
    if '"dir_added"' in r: n_ok+=1
    elif first_fail is None: first_fail=(i,r)
c.s.close()
print("   add-dir calls: 2100 | dir_added: %d | first refusal: %s"%(n_ok,first_fail))
print("   in memory now: %d | lines in dirs.conf: %d"%(len(dirs()),len(file_lines())))
p,ok=restart(); assert ok, refusal()
mem=dirs(); fl=file_lines()
print("   AFTER RESTART: in memory: %d | lines in dirs.conf: %d | silently not loaded: %d | e.g. %s"%(len(mem),len(fl),len(set(fl)-set(mem)),sorted(set(fl)-set(mem))[:5]))
print("   anything logged about them:",[l.strip()[-100:] for l in open(RUN+"/out.txt") if "dirs" in l.lower()][-2:])
lost=sorted(set(fl)-set(mem))
show("get in a tenant that was not loaded",{"mode":"get","dir":lost[0] if lost else "m0000","object":"u","key":"k1"})
c=C(); c.q({"mode":"add-dir","dir":"m_new_one"}); c.s.close()
for i in range(2100): shutil.rmtree(DB+"/m%04d"%i,ignore_errors=True)
shutil.rmtree(DB+"/m_new_one",ignore_errors=True); rewrite(DB+"/dirs.conf","default\n")

# ---------------- G. hand-edited dirs.conf shapes ----------------
hdr("G. hand-edited dirs.conf: CRLF, indented comment, duplicated line")
stop(p); open(DB+"/dirs.conf","wb").write(b"default\r\nacme\r\n # a comment the operator indented\r\n")
p,ok=launch(); assert ok, refusal()
print("   db-dirs:",dirs())
show("get default/u k1",{"mode":"get","dir":"default","object":"u","key":"k1"})
show("add-dir acme (on disk as 'acme\\r')",{"mode":"add-dir","dir":"acme"})
print("   dirs.conf bytes:",open(DB+"/dirs.conf","rb").read())
stop(p); open(DB+"/dirs.conf","w").write("default\ndup\ndup\n")
p,ok=launch(); assert ok, refusal()
print("   db-dirs with one name on two lines:",dirs())
show("remove-dir dup",{"mode":"remove-dir","dir":"dup"}); print("   then db-dirs:",dirs())
stop(p)
open(RUN+"/dirs.conf.final","w").write(open(DB+"/dirs.conf").read())
print("\nlog tail:\n"+"".join(open(RUN+"/out.txt").readlines()[-3:]).rstrip())
sys.exit(0)
