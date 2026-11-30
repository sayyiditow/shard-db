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
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null"],"indexes":["age"]})
show("create ak", {"mode":"create-object","dir":"d","object":"ak","splits":8,"max_key":16,"auto_key":"uuid","fields":["n:int"]})
seed()
show("E1 delete [{key:a}]", {"mode":"bulk-delete",**D,"keys":[{"key":"a"}]})
show("E1 exists a,key", {"mode":"exists",**D,"keys":["a","key"]})
seed()
show("E2 delete [[a]]", {"mode":"bulk-delete",**D,"keys":[["a"]]})
show("E2 exists a", {"mode":"exists",**D,"keys":["a"]})
seed()
show("E3 keys + top-level if (name mismatch)", {"mode":"bulk-delete",**D,"keys":["k1"],"if":[{"field":"name","op":"eq","value":"nomatch"}]})
show("E3 exists k1 (false = if ignored)", {"mode":"exists",**D,"keys":["k1"]})
show("E4 records + top-level if", {"mode":"bulk-update",**D,"records":{"k2":{"name":"E4"}},"if":[{"field":"name","op":"eq","value":"nomatch"}]})
show("E4 get k2 (E4 = if ignored)", {"mode":"get",**D,"key":"k2"})
show("E5 records + value (value ignored)", {"mode":"bulk-update",**D,"records":{"k3":{"name":"E5a"}},"value":{"name":"E5b"}})
show("E5 get k3", {"mode":"get",**D,"key":"k3"})
show("E6 old id/data member + dict non-object", {"mode":"bulk-update",**D,"records":[{"id":"k4","data":{"name":"x"}},{"key":"k5","value":5}]})
show("E6b dict non-object", {"mode":"bulk-update",**D,"records":{"k6":5}})
show("E7 delimited-style extra cells via file", {"mode":"count",**D})
# auto-key key-list delete
r=q({"mode":"bulk-insert","dir":"d","object":"ak","records":[{"value":{"n":1}},{"value":{"n":2}}]})
import json
keys=json.loads(r)["keys"]
print("ak keys", keys)
show("A1 count ak", {"mode":"count","dir":"d","object":"ak"})
show("A2 bulk-delete uuid wire keys", {"mode":"bulk-delete","dir":"d","object":"ak","keys":keys})
show("A2 count ak (0 = works)", {"mode":"count","dir":"d","object":"ak"})
r=q({"mode":"bulk-insert","dir":"d","object":"ak","records":[{"value":{"n":1}}]})
keys=json.loads(r)["keys"]
show("A3 bulk-update uuid wire key", {"mode":"bulk-update","dir":"d","object":"ak","records":{keys[0]:{"n":9}}})
show("A3 get", {"mode":"get","dir":"d","object":"ak","key":keys[0]})
show("A4 dup spellings upper/lower", {"mode":"bulk-delete","dir":"d","object":"ak","keys":[keys[0],keys[0].upper()]})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
