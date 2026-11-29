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
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null"],"indexes":["age"]})
seed()
# dup delete: count and orphaned after
show("X1 dup delete", {"mode":"bulk-delete",**D,"keys":["k1","k1"]})
show("X1 count (5 expected)", {"mode":"count",**D})
show("X1 orphaned (1 expected)", {"mode":"orphaned",**D})
# file-form delimited update with real newlines
open("/tmp/s3_upd.csv","w").write("k1|fnew1\nk2|fnew2|99\nnope|x\nk3\n")
show("F1 delimited file", {"mode":"bulk-update-delimited",**D,"delimiter":"|","file":"/tmp/s3_upd.csv"})
show("F1 get k1", {"mode":"get",**D,"key":"k1"})
show("F1 get k2", {"mode":"get",**D,"key":"k2"})
show("F1 get k3", {"mode":"get",**D,"key":"k3"})
# file-form default delimiter
open("/tmp/s3_upd2.csv","w").write("k4,c4\nk5,c5,55\n")
show("F2 delimited file default delim", {"mode":"bulk-update-delimited",**D,"file":"/tmp/s3_upd2.csv"})
show("F2 get k4", {"mode":"get",**D,"key":"k4"})
# inline single row, no trailing newline
show("I1 inline single row no newline", {"mode":"bulk-update-delimited",**D,"delimiter":"|","data":"k6|inl6"})
show("I1 get k6", {"mode":"get",**D,"key":"k6"})
# dry_run on file form
open("/tmp/s3_upd3.csv","w").write("k6|DRY6\n")
show("F3 dry_run file", {"mode":"bulk-update-delimited",**D,"delimiter":"|","dry_run":True,"file":"/tmp/s3_upd3.csv"})
show("F3 get k6", {"mode":"get",**D,"key":"k6"})
# file form of bulk-update records
open("/tmp/s3_rec.json","w").write('{"k4":{"name":"jf4"},"k5":{"name":"jf5"}}')
show("F4 bulk-update file", {"mode":"bulk-update",**D,"file":"/tmp/s3_rec.json"})
show("F4 get k4", {"mode":"get",**D,"key":"k4"})
# bulk-delete file form
open("/tmp/s3_keys.json","w").write('["k4","k5"]')
show("F5 bulk-delete file", {"mode":"bulk-delete",**D,"file":"/tmp/s3_keys.json"})
show("F5 count", {"mode":"count",**D})
open("/tmp/s3_keys2.txt","w").write('k1\nk2\n')
show("F6 bulk-delete newline file", {"mode":"bulk-delete",**D,"file":"/tmp/s3_keys2.txt"})
show("F6 count", {"mode":"count",**D})
# index consistency after bulk-delete criteria
seed()
show("C1 bulk-delete criteria indexed field", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"30"}]})
show("C1 find age>=30 (0 expected)", {"mode":"find",**D,"criteria":[{"field":"age","op":"gte","value":"30"}]})
show("C1 find age>=0", {"mode":"find",**D,"criteria":[{"field":"age","op":"gte","value":"0"}]})
# bulk-delete criteria with bad op
show("C2 bad op", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"zzz","value":"1"}]})
show("C3 criteria not array", {"mode":"bulk-delete",**D,"criteria":"age"})
# keys with invalid escape
rq("K1 bulk-delete invalid key", '{"mode":"bulk-delete","dir":"d","object":"t","keys":["a\\u0001"]}')
# auth: read-only? skip
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
