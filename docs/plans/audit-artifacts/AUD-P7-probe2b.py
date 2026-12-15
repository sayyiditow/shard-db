# AUD Phase 3 slice 7, probe 2b: follow-ups to probe 2 (dirs).
#  - add-dir when the append to dirs.conf fails (read-only FILE; probe 2 only made the directory read-only)
#  - dirs.conf with more lines than DIRS_BUCKETS (probe 2 could not reach that from the wire)
#   python3 AUD-P7-probe2b.py > AUD-P7-probe2b.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
RUN="/tmp/claude-1000/s7/p2b/run"; PORT=48418; DB=RUN+"/db"
def launch(fresh=False):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=8\nexport TLS_ENABLE=0\nexport AUTO_VACUUM=0\nexport AUTO_RESHARD_ENABLE=0\n')
    p=subprocess.Popen([h.BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    ok=False
    for _ in range(150):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); ok=True; break
        except OSError: time.sleep(0.1)
    return p,ok
def stop(p):
    if p.poll() is None: p.terminate()
    try: p.wait(20)
    except Exception: p.kill(); p.wait()
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=60)
    def q(s,o):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(1<<20)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
def q(o):
    try: c=C(); r=c.q(o); c.s.close(); return r
    except Exception as e: return "<<CONN FAIL %s>>"%e
def show(label,o,w=46):
    r=q(o); print("%-*s => %s"%(w,label,r[:200].replace("\n","\\n"))); return r
def dirs(): return q({"mode":"db-dirs"})
def nlines(): return len([l for l in open(DB+"/dirs.conf").read().split("\n") if l])
def loglines(): return [l.rstrip()[-110:] for l in open(RUN+"/out.txt") if ("add_dir" in l or "dirs_add" in l or "remove_dir" in l or "load_dirs" in l)]

p,ok=launch(fresh=True); assert ok
show("add-dir a",{"mode":"add-dir","dir":"a"}); show("add-dir b",{"mode":"add-dir","dir":"b"})
show("create-object a/o",{"mode":"create-object","dir":"a","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
show("insert a/o k1",{"mode":"insert","dir":"a","object":"o","key":"k1","value":{"n":1}})

print("== 1. dirs.conf file made read-only (chmod 444): the append fails")
os.chmod(DB+"/dirs.conf",0o444)
show("add-dir ro2 (file is read-only)",{"mode":"add-dir","dir":"ro2"})
print("   reply above | registered in memory: %s | line in dirs.conf: %s | directory created: %s | logged: %s"%("ro2" in dirs(),"ro2" in open(DB+"/dirs.conf").read(),os.path.isdir(DB+"/ro2"),loglines()[-1:]))
show("create-object in ro2 (no tenant directory)",{"mode":"create-object","dir":"ro2","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
os.chmod(DB+"/dirs.conf",0o644)
stop(p); p,ok=launch(); print("   AFTER RESTART: ro2 registered=%s | db-dirs=%s"%("ro2" in dirs(),dirs()))
show("add-dir ro2 again, then create + insert",{"mode":"add-dir","dir":"ro2"})
show("  create-object ro2/o",{"mode":"create-object","dir":"ro2","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
show("  insert ro2/o k1",{"mode":"insert","dir":"ro2","object":"o","key":"k1","value":{"n":1}})
os.chmod(DB+"/dirs.conf",0o444)
q({"mode":"remove-dir","dir":"b"})           # rewrite path: dirs.conf.new + rename (works on a read-only file)
os.chmod(DB+"/dirs.conf",0o644)

print("== 2. dirs.conf with more lines than DIRS_BUCKETS (2048), written by hand")
stop(p)
names=["t%04d"%i for i in range(2060)]
open(DB+"/dirs.conf","w").write("\n".join(names)+"\n")
p,ok=launch(); print("   daemon up=%s | lines in dirs.conf: %d | tenants loaded: %d | not loaded: %s"%(ok,nlines(),len(dirs()),sorted(set(names)-set(dirs()))[:6]))
print("   logged about the ones not loaded:",[l for l in loglines() if "full" in l.lower() or "skip" in l.lower()][-2:])
show("get in t2059 (on disk in dirs.conf, not loaded)",{"mode":"get","dir":"t2059","object":"o","key":"k1"})
show("add-dir t2059 (already on disk, table full)",{"mode":"add-dir","dir":"t2059"})
print("   dirs.conf lines now: %d"%nlines())

print("== 3. same file after the extra lines are removed again")
stop(p); open(DB+"/dirs.conf","w").write("\n".join(names[:2048])+"\n"); p,ok=launch()
print("   lines: %d | loaded: %d"%(nlines(),len(dirs())))
show("add-dir one_more (table exactly full)",{"mode":"add-dir","dir":"one_more"})
print("   daemon stderr for that call:",loglines()[-1:])
stop(p)
shutil.rmtree(RUN,ignore_errors=True)
sys.exit(0)
