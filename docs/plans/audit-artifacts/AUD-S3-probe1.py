# Security slice C probe 1: damaged/hostile config files at startup (schema.conf, fields.conf, index.conf, tokens.conf,
# dirs.conf, allowed_ips.conf, db.env) -> must refuse or run, never crash / overflow.
import sys,os,random,subprocess,time,socket,shutil,glob; sys.path.insert(0,'.')
import AUD_P13_common as C
from AUD_P13_common import *
BASE="/tmp/claude-1000/c13/s4base"
def build_base():
    start("s4base",28760)
    J({"mode":"add-dir","dir":"acme"})
    J({"mode":"create-object","dir":"default","object":"o","splits":8,"max_key":16,"fields":["name:varchar:20","n:int","st:enum(a,b,c)"],"indexes":["name","n","st:bitmap"]})
    J({"mode":"create-object","dir":"acme","object":"p","splits":8,"max_key":16,"fields":["v:varchar:8"],"auto_key":"uuid"})
    J({"mode":"add-token","token":"tok-aaaaaaaaaaaaaaaa","dir":"default","perm":"rw"})
    J({"mode":"add-ip","ip":"10.1.2.3"})
    J({"mode":"insert","dir":"default","object":"o","key":"a","value":{"name":"x","n":1,"st":"a"}})
    stop()
build_base()
TARGETS=["schema.conf","dirs.conf","tokens.conf","allowed_ips.conf","default/o/fields.conf","default/o/indexes/index.conf","default/tokens.conf","acme/p/fields.conf"]
JUNK=[b"\0"*5,b"A"*70000,b"\n"*5000,b":::::::\n",b"-1:-1:-1:-1:2:-1\n",b"d:o:99999999999:16:2:16\n",b"x:y:8:16:2:0:auto_key=seq(\n",
      b"\xff\xfe\xfd\n",b"a:b:c:d:e:f:g:h:i:j:k:l:m\n",b"name:varchar:999999999999\n",b"n:numeric:99999,99999\n",b"e:enum(" + b"v,"*5000 + b")\n",
      b"tok:rwxrwx\n",b"%s%s%n%n\n",b"../../../../etc/passwd\n",b"[::ffff:1.2.3.4]\n",b"1.2.3.4/99\n"]
def variant(rnd):
    d="/tmp/claude-1000/c13/s4var"; shutil.rmtree(d,ignore_errors=True); shutil.copytree(BASE,d,symlinks=True)
    f=d+"/db/"+rnd.choice(TARGETS)
    if not os.path.exists(f): open(f,"wb").write(b"")
    b=bytearray(open(f,"rb").read())
    op=rnd.choice(["flip","insert","append","trunc","replace"])
    if op=="flip" and b:
        for _ in range(rnd.randint(1,6)): b[rnd.randrange(len(b))]=rnd.randrange(256)
    elif op=="insert": pos=rnd.randrange(len(b)+1); b[pos:pos]=rnd.choice(JUNK)
    elif op=="append": b+=rnd.choice(JUNK)
    elif op=="trunc": b=b[:rnd.randrange(len(b)+1)]
    else: b=bytearray(rnd.choice(JUNK))
    open(f,"wb").write(bytes(b)); return d,f.split("/db/")[1],op
N=int(sys.argv[1]) if len(sys.argv)>1 else 60
rnd=random.Random(int(sys.argv[2]) if len(sys.argv)>2 else 1)
bad=0
for i in range(N):
    d,t,op=variant(rnd)
    port=28761
    env=open(d+"/db.env").read().replace("PORT=28760","PORT=%d"%port).replace("/tmp/claude-1000/c13/s4base","/tmp/claude-1000/c13/s4var")
    open(d+"/db.env","w").write(env)
    p=subprocess.Popen([BIN,"server"],cwd=d,stdout=open(d+"/out.txt","w"),stderr=subprocess.STDOUT)
    up=False
    for _ in range(60):
        if p.poll() is not None: break
        try: socket.create_connection(("127.0.0.1",port),timeout=1).close(); up=True; break
        except OSError: time.sleep(0.2)
    rc=p.poll()
    if up:
        C.PORT=port
        try: r=q({"mode":"list-objects","dir":"default"}); q({"mode":"find","dir":"default","object":"o","criteria":[],"limit":5}); q({"mode":"stats"})
        except Exception as e: r="EXC"
        rc=p.poll()
        p.terminate(); 
        try: p.wait(10)
        except Exception: p.kill()
    out=open(d+"/out.txt",errors="replace").read()
    crashed=(rc is not None and rc<0) or ("AddressSanitizer" in out) or ("runtime error" in out)
    print("%3d %-34s %-8s up=%-5s rc=%s%s"%(i,t,op,up,rc,"  *** CRASH ***" if crashed else ""),flush=True)
    if crashed:
        bad+=1; os.makedirs("/tmp/claude-1000/s3crash",exist_ok=True); shutil.copytree(d,"/tmp/claude-1000/s3crash/v%d"%i,symlinks=True,dirs_exist_ok=True)
print("crashes:",bad)
