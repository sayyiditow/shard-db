import os,sys,json,socket,subprocess,time,shutil
BIN="/tmp/claude-1000/prof/build/bin/shard-db"; RUN=os.environ.get("RUN_DIR","/tmp/claude-1000/prof/run2"); PORT=28990
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{RUN}/db"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=1\nexport THREADS=4\nexport TLS_ENABLE=0\n')
d=subprocess.Popen(["strace","-f","-tt","-T","-s","80","-o",RUN+"/strace.txt",BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
for _ in range(100):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
s=socket.create_connection(("127.0.0.1",PORT)); buf=b""
def q(o):
    global buf
    s.sendall((json.dumps(o)+"\n").encode())
    while not buf.endswith(b"\0\n"): buf+=s.recv(1<<20)
    r=buf[:-2]; buf=b""; return r.decode()
obj=sys.argv[1]
q({"mode":"create-object","dir":"default","object":obj,"splits":16,"max_key":16,"fields":["name:varchar:24","n:int","cat:varchar:12","amount:long"],"indexes":(["name","n"] if obj=="ind" else [])})
for i in range(50): q({"mode":"insert","dir":"default","object":obj,"key":"w%d"%i,"value":{"name":"x%d"%i,"n":i,"cat":"c","amount":i}})
time.sleep(1.0)
q({"mode":"insert","dir":"default","object":obj,"key":"traceme","value":{"name":"tt","n":7,"cat":"c","amount":1}})
time.sleep(0.5)
d.terminate()
try: d.wait(10)
except Exception:
    import signal
    d.kill()
    os.system("ss -ltnp 2>/dev/null | grep ':%d ' | sed 's/.*pid=\\([0-9]*\\).*/\\1/' | xargs -r kill -9"%PORT)

