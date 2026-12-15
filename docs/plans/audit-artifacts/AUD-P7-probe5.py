# AUD Phase 3 slice 7, probe 5: CLI admin shortcuts (src/db/main.c) against the wire.
#   python3 AUD-P7-probe5.py > AUD-P7-probe5.out
import sys,os,json,subprocess,socket,time,shutil,importlib.util
HERE=os.path.dirname(os.path.abspath(__file__))
spec=importlib.util.spec_from_file_location("h",os.path.join(HERE,"AUD_P5_harness.py")); h=importlib.util.module_from_spec(spec); spec.loader.exec_module(h)
h.BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
CLI=h.BIN
RUN="/tmp/claude-1000/s7/p5/run"; PORT=48422; DB=RUN+"/db"
def launch(fresh=False):
    if fresh: shutil.rmtree(RUN,ignore_errors=True)
    os.makedirs(RUN,exist_ok=True); os.makedirs(DB,exist_ok=True)
    try: socket.create_connection(("127.0.0.1",PORT),timeout=0.4).close(); raise SystemExit("port busy - orphan")
    except OSError: pass
    open(DB+"/tokens.conf","w").write("adm\nclitok:rw\n")
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=4\nexport TLS_ENABLE=0\n')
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
def cli(args,cwd=RUN):
    r=subprocess.run([CLI]+args,cwd=cwd,capture_output=True,text=True,timeout=60)
    return "rc=%d out=%r err=%r"%(r.returncode,r.stdout[:260],r.stderr[:200])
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

p,ok=launch(fresh=True); assert ok
q({"mode":"add-dir","dir":"a"}); q({"mode":"create-object","dir":"a","object":"u","splits":8,"max_key":16,"fields":["n:int"]})

print("== C1 add-token usage text vs the server's actual default perm")
print("   ",cli(["add-token"]))
print("   add-token with no --perm:",cli(["add-token","clitok2"]))
print("   list-tokens:",q({"mode":"list-tokens"}))

print("== C2 list-tokens --dir filter (CLI sends dir; does the server apply it?)")
q({"mode":"add-token","token":"aten","dir":"a","perm":"rwx"})
print("   CLI: list-tokens --dir a:")
print("   ",cli(["list-tokens","--dir","a"]))
print("   wire list-tokens:",q({"mode":"list-tokens"}))

print("== C3 unescaped names in the CLI's hand-built JSON")
print("   add-token 'we\"ird':",cli(["add-token",'we"ird']))
print("   add-dir 'x\"y':",cli(["add-dir",'x"y']))
print("   remove-dir 'x\"y' --force:",cli(["remove-dir",'x"y',"--force"]))
print("   wire db-dirs:",q({"mode":"db-dirs"}))
print("   wire list-tokens:",q({"mode":"list-tokens"}))

print("== C4 remove-dir --force mapping (check_empty:false)")
print("   add-dir full:",cli(["add-dir","full"]))
q({"mode":"create-object","dir":"full","object":"o","splits":8,"max_key":16,"fields":["n:int"]})
print("   remove-dir full (no flag):",cli(["remove-dir","full"]))
print("   remove-dir full --force:",cli(["remove-dir","full","--force"]))
print("   wire db-dirs:",q({"mode":"db-dirs"}))

print("== C5 add-ip with a quote")
print("   add-ip '10\"1':",cli(["add-ip",'10"1']))
print("   wire list-ips:",q({"mode":"list-ips"}))
stop(p)
sys.exit(0)
