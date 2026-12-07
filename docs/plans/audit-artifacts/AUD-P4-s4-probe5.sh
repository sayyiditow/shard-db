#!/bin/bash
# Phase 3 slice 4 probe 5: estimate-index on packed objects, size vs backup, vacuum-check/orphaned shapes
R=/tmp/shard-db-p4s4e; rm -rf $R; mkdir -p $R/db
PORT=52990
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
import socket, sys, json, os
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=20)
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
show("create", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":16,"fields":["body:varchar:200","n:int"]})
words=["alpha beta gamma delta epsilon","the quick brown fox jumps over","lorem ipsum dolor sit amet","zzz"]
q({"mode":"bulk-insert","dir":"d","object":"t","records":{f"k{i}":{"body":words[i%4]*3,"n":i} for i in range(400)}})
show("estimate-index body:trigram", {"mode":"estimate-index","dir":"d","object":"t","spec":"body:trigram"})
show("estimate-index body:trigram (shorter text)", {"mode":"estimate-index","dir":"d","object":"t","spec":"body:trigram"})
print("--- size includes backup?")
print("size before:", q({"mode":"size","dir":"d","object":"t"}))
print("backup:", q({"mode":"backup","dir":"d","object":"t"}))
print("size after backup:", q({"mode":"size","dir":"d","object":"t"}))
print("--- orphaned / vacuum-check shapes")
q({"mode":"bulk-delete","dir":"d","object":"t","keys":[f"k{i}" for i in range(0,200)]})
print("orphaned:", q({"mode":"orphaned","dir":"d","object":"t"}))
print("count:", q({"mode":"count","dir":"d","object":"t"}))
print("vacuum-check:", q({"mode":"vacuum-check"}))
print("vacuum:", q({"mode":"vacuum","dir":"d","object":"t"}))
print("orphaned after vacuum:", q({"mode":"orphaned","dir":"d","object":"t"}))
print("recount:", q({"mode":"recount","dir":"d","object":"t"}))
PY
kill $DPID 2>/dev/null; wait $DPID 2>/dev/null
