#!/bin/bash
# Phase 3 slice 3: bulk-delete / bulk-update / bulk-update-delimited probes
R=/tmp/shard-db-p3s3; rm -rf $R; mkdir -p $R/db
PORT=52985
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
python3 - "$PORT" <<'PY'
import socket, sys, json
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=15)
def raw(b):
    s.sendall(b+b"\n"); r=b""
    while b"\0\n" not in r:
        d=s.recv(65536)
        if not d: break
        r+=d
    return r.replace(b"\0\n",b"").decode(errors="replace").strip()
def q(o): return raw(json.dumps(o).encode())
def show(l,o): print(f"{l}: {q(o) if isinstance(o,dict) else raw(o)}")
D={"dir":"d","object":"t"}


def rq(label, text): print(f"{label}: {raw(text.encode())}")
def seed(obj="t", n=6):
    q({"mode":"truncate","dir":"d","object":obj})
    rec={f"k{i}":{"name":f"n{i}","age":i*10,"req":"r"} for i in range(1,n+1)}
    q({"mode":"bulk-insert","dir":"d","object":obj,"records":rec})
D={"dir":"d","object":"t"}

D={"dir":"d","object":"t"}
def seed(n=6):
    q({"mode":"truncate","dir":"d","object":"t"})
    rec={f"k{i}":{"name":f"n{i}","age":i*10,"req":"r"} for i in range(1,n+1)}
    q({"mode":"bulk-insert","dir":"d","object":"t","records":rec})
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null"],"indexes":["age"]})
for op,val in [("neq","x"),("not_in",["x"]),("not_exists",None),("not_like","%x%"),("not_contains","x")]:
    seed()
    c={"field":"nofield","op":op}
    if val is not None: c["value"]=val
    show(f"N1 delete unknown field op={op}", {"mode":"bulk-delete",**D,"criteria":[c]})
    show("N1 count", {"mode":"count",**D})
seed()
show("N2 find unknown field neq", {"mode":"find",**D,"criteria":[{"field":"nofield","op":"neq","value":"x"}]})
seed()
show("N3 update-delimited dry_run with real tab? skip", {"mode":"count",**D})
show("N4 delete criteria value wrong type", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"eq","value":"abc"}]})
show("N4 count", {"mode":"count",**D})
show("N5 delete criteria or-tree", {"mode":"bulk-delete",**D,"criteria":{"or":[{"field":"age","op":"eq","value":"10"},{"field":"age","op":"eq","value":"20"}]}})
show("N5 count", {"mode":"count",**D})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
