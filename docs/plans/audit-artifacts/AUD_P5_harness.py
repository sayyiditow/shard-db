import socket,json,os,subprocess,time,sys,shutil
ROOT="/tmp/claude-1000/s5/run"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
PORT=48411
def start(fresh=True):
    if fresh: shutil.rmtree(ROOT,ignore_errors=True)
    os.makedirs(ROOT+"/logs",exist_ok=True)
    open(ROOT+"/db.env","w").write(f'export DB_ROOT="{ROOT}/db"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{ROOT}/logs"\nexport LOG_LEVEL=3\nexport THREADS=2\nexport TLS_ENABLE=0\n')
    p=subprocess.Popen([BIN,"server"],cwd=ROOT,stdout=open(ROOT+"/out.txt","a"),stderr=subprocess.STDOUT)
    open("/tmp/claude-1000/s5/pid","w").write(str(p.pid))
    for _ in range(60):
        try:
            socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); return p
        except OSError: time.sleep(0.2)
    raise SystemExit("daemon did not start: "+open(ROOT+"/out.txt").read()[-500:])
def stop(p):
    p.terminate()
    try: p.wait(10)
    except Exception: p.kill()
class C:
    def __init__(s): s.s=socket.create_connection(("127.0.0.1",PORT),timeout=60)
    def q(s,o,raw=False):
        s.s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode())
        b=b""
        while not b.endswith(b"\0\n"):
            d=s.s.recv(65536)
            if not d: break
            b+=d
        return b[:-2].decode(errors="replace")
