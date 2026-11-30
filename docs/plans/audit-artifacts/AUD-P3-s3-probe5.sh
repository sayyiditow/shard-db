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

D={"dir":"d","object":"t"}
def seed():
    q({"mode":"truncate","dir":"d","object":"t"})
    rec={f"k{i}":{"name":f"n{i}","age":i*10,"req":"r"} for i in range(1,7)}
    rec["a"]={"name":"A","age":1,"req":"r"}; rec["key"]={"name":"K","age":2,"req":"r"}
    q({"mode":"bulk-insert","dir":"d","object":"t","records":rec})

import json
show("create sq", {"mode":"create-object","dir":"d","object":"sq","splits":8,"max_key":8,"auto_key":"seq(s1)","fields":["n:int"],"indexes":["n"]})
show("create uq", {"mode":"create-object","dir":"d","object":"uq","splits":8,"max_key":16,"auto_key":"uuid","fields":["n:int"],"indexes":["n"]})
r=q({"mode":"bulk-insert","dir":"d","object":"sq","records":[{"value":{"n":1}},{"value":{"n":2}},{"value":{"n":3}}]})
print("sq keys", json.loads(r)["keys"])
show("S1 criteria delete on seq-key object n>=2", {"mode":"bulk-delete","dir":"d","object":"sq","criteria":[{"field":"n","op":"gte","value":"2"}]})
show("S1 count (1 expected)", {"mode":"count","dir":"d","object":"sq"})
show("S1 keys", {"mode":"keys","dir":"d","object":"sq"})
show("S2 key-list delete seq key '1'", {"mode":"bulk-delete","dir":"d","object":"sq","keys":["1"]})
show("S2 count", {"mode":"count","dir":"d","object":"sq"})
r=q({"mode":"bulk-insert","dir":"d","object":"uq","records":[{"value":{"n":1}},{"value":{"n":2}}]})
show("U1 criteria delete on uuid-key object", {"mode":"bulk-delete","dir":"d","object":"uq","criteria":[{"field":"n","op":"eq","value":"1"}]})
show("U1 count (1 expected)", {"mode":"count","dir":"d","object":"uq"})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
