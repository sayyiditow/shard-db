#!/bin/bash
# Phase 3 slice 4 probe 2: restore dir validation + token resurrection
R=/tmp/shard-db-p4s4b; rm -rf $R; mkdir -p $R/db
PORT=52987
BIN=$(readlink -f "$(dirname "$0")/../../../build/bin/shard-db")
cat > $R/db.env <<ENV
export DB_ROOT="$R/db"
export PORT=$PORT
export TIMEOUT=30
export THREADS=2
export TLS_ENABLE=0
ENV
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
def q(o): return raw(json.dumps(o).encode())
def show(l,o): print(f"{l}: {q(o)}")
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,"fields":["name:varchar:8"]})
q({"mode":"bulk-insert","dir":"d","object":"t","records":{"k1":{"name":"a"}}})
b=q({"mode":"backup","dir":"d","object":"t"}); print("backup:",b)
ts=os.path.basename(json.loads(b)["path"])
print("--- restore with unregistered / traversal dir")
# copy the backup to an unregistered tenant dir next to the DB root
os.makedirs(R+"/db/ghost/t", exist_ok=True)
shutil.copytree(R+"/db/d/t", R+"/db/ghost/t", dirs_exist_ok=True)
show("restore dir=ghost (not in dirs.conf)", {"mode":"restore","dir":"ghost","object":"t","from":ts,"force":True})
os.makedirs(R+"/outside/t", exist_ok=True)
shutil.copytree(R+"/db/d/t", R+"/outside/t", dirs_exist_ok=True)
show("restore dir=../outside (outside DB_ROOT)", {"mode":"restore","dir":"../outside","object":"t","from":ts,"force":True})
show("compare find on unregistered dir", {"mode":"find","dir":"ghost","object":"t","criteria":[]})
print("--- token resurrection")
show("add-token", {"mode":"add-token","dir":"d","object":"t","token":"tok-old","perm":"rwx"})
b2=q({"mode":"backup","dir":"d","object":"t"}); print("backup2:",b2)
ts2=os.path.basename(json.loads(b2)["path"])
print("backup tokens.conf:", open(R+"/db/d/t/backup/"+ts2+"/tokens.conf").read().strip() if os.path.exists(R+"/db/d/t/backup/"+ts2+"/tokens.conf") else "<none>")
show("remove-token (revoke)", {"mode":"remove-token","dir":"d","object":"t","token":"tok-old"})
show("list-tokens after revoke", {"mode":"list-tokens","dir":"d","object":"t"})
show("restore force", {"mode":"restore","dir":"d","object":"t","from":ts2,"force":True})
show("list-tokens after restore", {"mode":"list-tokens","dir":"d","object":"t"})
PY
kill $DPID 2>/dev/null; wait $DPID 2>/dev/null
