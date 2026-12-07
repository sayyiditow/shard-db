#!/bin/bash
# Phase 3 slice 4 probe 3: can a TENANT-scoped admin token restore through a traversal dir?
R=/tmp/shard-db-p4s4c; rm -rf $R; mkdir -p $R/db
PORT=52988
BIN=$(readlink -f "$(dirname "$0")/../../../build/bin/shard-db")
cat > $R/db.env <<ENV
export DB_ROOT="$R/db"
export PORT=$PORT
export TIMEOUT=30
export THREADS=2
export TLS_ENABLE=0
export DISABLE_LOCALHOST_TRUST=1
ENV
echo "gtok:rwx" > $R/db/tokens.conf
cd $R
$BIN server > $R/stdout.log 2>&1 &
DPID=$!
for i in $(seq 1 60); do sleep 0.25; python3 -c "import socket;socket.create_connection(('127.0.0.1',$PORT),1).close()" 2>/dev/null && break; done
python3 - "$PORT" "$R" <<'PY'
import socket, sys, json, os, shutil
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=20)
R=sys.argv[2]
def raw(b):
    s.sendall(b+b"\n"); r=b""
    while b"\0\n" not in r:
        try: d=s.recv(65536)
        except socket.timeout: return "<<TIMEOUT>>"
        if not d: return "<<CLOSED>>"
        r+=d
    return r.replace(b"\0\n",b"").decode(errors="replace").strip()
def q(o,tok="gtok"): o=dict(o); o["auth"]=tok; return raw(json.dumps(o).encode())
def show(l,o,tok="gtok"): print(f"{l}: {q(o,tok)}")
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,"fields":["name:varchar:8"]})
b=q({"mode":"backup","dir":"d","object":"t"}); print("backup:",b)
ts=os.path.basename(json.loads(b)["path"])
show("add tenant admin token", {"mode":"add-token","dir":"d","token":"ttok","perm":"rwx"})
os.makedirs(R+"/outside/t", exist_ok=True)
shutil.copytree(R+"/db/d/t", R+"/outside/t", dirs_exist_ok=True)
for lab,d in [("own dir d","d"),("traversal d/../../outside","d/../../outside"),("traversal ../outside","../outside")]:
    show("tenant token restore dir="+lab, {"mode":"restore","dir":d,"object":"t","from":ts,"force":True}, tok="ttok")
PY
kill $DPID 2>/dev/null; wait $DPID 2>/dev/null
