#!/bin/bash
# Phase 3 slice 4 probe 4: truncate vs indexes, sequences, crash-ish leftovers
R=/tmp/shard-db-p4s4d; rm -rf $R; mkdir -p $R/db
PORT=52989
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
import socket, sys, json, os, subprocess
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
def tree(p): return subprocess.run(["bash","-c",f"cd {R}/db/d/t && find indexes metadata -type f | sort | head -30"],capture_output=True,text=True).stdout
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":16,"auto_key":"seq(sq)",
  "fields":["name:varchar:8","age:int","flag:bool"],"indexes":["age","name:bitmap","flag"]})
show("insert 1", {"mode":"insert","dir":"d","object":"t","value":{"name":"a","age":1,"flag":True}})
show("insert 2", {"mode":"insert","dir":"d","object":"t","value":{"name":"b","age":2,"flag":False}})
q({"mode":"sequence","dir":"d","object":"t","name":"sq","action":"current"})
print("index files before truncate:\n"+tree(0))
show("truncate", {"mode":"truncate","dir":"d","object":"t"})
print("index files after truncate:\n"+tree(0))
show("count", {"mode":"count","dir":"d","object":"t"})
show("find age=1 (btree)", {"mode":"find","dir":"d","object":"t","criteria":[{"field":"age","op":"eq","value":1}]})
show("find name=a (bitmap)", {"mode":"find","dir":"d","object":"t","criteria":[{"field":"name","op":"eq","value":"a"}]})
show("count age=1", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"age","op":"eq","value":1}]})
show("count flag=true", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"flag","op":"eq","value":True}]})
show("insert after truncate", {"mode":"insert","dir":"d","object":"t","value":{"name":"c","age":3,"flag":True}})
show("count age=1 after insert", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"age","op":"eq","value":1}]})
show("find age>=1 after insert", {"mode":"find","dir":"d","object":"t","criteria":[{"field":"age","op":"gte","value":1}]})
show("count name=a (stale bitmap bit, same key '1' reused)", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"name","op":"eq","value":"a"}]})
show("find name=a", {"mode":"find","dir":"d","object":"t","criteria":[{"field":"name","op":"eq","value":"a"}]})
show("count name=c", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"name","op":"eq","value":"c"}]})
show("count age=1 (stale btree)", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"age","op":"eq","value":1}]})
show("count flag=true AND name=a", {"mode":"count","dir":"d","object":"t","criteria":[{"field":"flag","op":"eq","value":True},{"field":"name","op":"eq","value":"a"}]})
show("aggregate count group by name", {"mode":"aggregate","dir":"d","object":"t","aggregates":[{"op":"count"}],"group_by":"name"})
PY
kill $DPID 2>/dev/null; wait $DPID 2>/dev/null
