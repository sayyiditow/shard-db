# Shared harness for the diagnostics audit probes (AUD-P13-*): private daemon + q()/J()/raw().
import sys,os,json,subprocess,socket,time,shutil,random
from decimal import Decimal
BIN=os.environ.get("SHARD_BIN","/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db")
def start(tag,port,env_extra=""):
    global RUN,PORT,DB,p
    RUN="/tmp/claude-1000/c13/%s"%tag; PORT=port; DB=RUN+"/db"
    shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
    open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n{env_extra}')
    p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(150):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return
        except OSError: time.sleep(0.1)
def stop():
    try: p.terminate(); p.wait(10)
    except Exception: pass
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=float(os.environ.get("QTO","300")))
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<20)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace") if b.endswith(b"\0\n") else b.decode(errors="replace")
def J(o):
    r=q(o)
    try: return json.loads(r,parse_float=Decimal,parse_int=int)
    except Exception: return "RAW:"+r[:200]
def raw(o,timeout=30):
    # returns raw bytes (including the \0\n frame) so framing can be checked
    s=socket.create_connection(("127.0.0.1",PORT),timeout=timeout)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    try:
        while not b.endswith(b"\0\n"):
            d=s.recv(1<<20)
            if not d: break
            b+=d
    except socket.timeout: b+=b"<<TIMEOUT>>"
    s.close(); return b
def restart(env_extra=""):
    # restart the daemon on the same DB_ROOT/port (keeps data), appending env_extra to db.env
    global p
    stop()
    open(RUN+"/db.env","a").write(env_extra)
    p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
    for _ in range(150):
        try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return
        except OSError: time.sleep(0.1)
