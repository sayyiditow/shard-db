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
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null"],"indexes":["age"]})
seed()
D={"dir":"d","object":"t"}
# ---- bulk-delete
show("D1 keys dry_run", {"mode":"bulk-delete",**D,"keys":["k1","k2"],"dry_run":True})
show("D1 count after (6 = honoured, 4 = ignored)", {"mode":"count",**D})
seed()
show("D2 keys with missing", {"mode":"bulk-delete",**D,"keys":["k1","nope"]})
seed()
show("D3 criteria dry_run", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"30"}],"dry_run":True})
show("D3 count", {"mode":"count",**D})
show("D4 criteria limit 2", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"limit":2})
show("D4 count", {"mode":"count",**D})
seed()
show("D5 criteria limit -1", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"limit":-1})
show("D5 count", {"mode":"count",**D})
seed()
show("D6 criteria limit abc", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"limit":"abc"})
show("D6 count", {"mode":"count",**D})
seed()
show("D7 criteria + if", {"mode":"bulk-delete",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"if":[{"field":"name","op":"eq","value":"n1"}]})
show("D7 count", {"mode":"count",**D})
seed()
show("D8 bad criteria", {"mode":"bulk-delete",**D,"criteria":[{"field":"nofield","op":"eq","value":"1"}]})
show("D9 empty criteria []", {"mode":"bulk-delete",**D,"criteria":[]})
show("D9 count (0 = deleted everything)", {"mode":"count",**D})
seed()
show("D10 keys not array", {"mode":"bulk-delete",**D,"keys":"k1"})
show("D11 keys + criteria both", {"mode":"bulk-delete",**D,"keys":["k1"],"criteria":[{"field":"age","op":"eq","value":"20"}]})
show("D11 count", {"mode":"count",**D})
seed()
show("D12 keys empty array", {"mode":"bulk-delete",**D,"keys":[]})
show("D13 keys dup", {"mode":"bulk-delete",**D,"keys":["k1","k1"]})
# ---- bulk-update
seed()
show("U1 criteria update", {"mode":"bulk-update",**D,"criteria":[{"field":"age","op":"gte","value":"30"}],"value":{"name":"zz"}})
seed()
show("U2 records dict", {"mode":"bulk-update",**D,"records":{"k1":{"name":"u1"},"nope":{"name":"x"}}})
show("U2 get k1", {"mode":"get",**D,"key":"k1"})
show("U3 records dry_run", {"mode":"bulk-update",**D,"dry_run":True,"records":{"k2":{"name":"dry"}}})
show("U3 get k2 (dry = n2)", {"mode":"get",**D,"key":"k2"})
show("U4 unknown field in patch", {"mode":"bulk-update",**D,"records":{"k3":{"nmae":"x"}}})
show("U5 null into not_null", {"mode":"bulk-update",**D,"records":{"k3":{"req":None}}})
show("U6 array if ok / miss", {"mode":"bulk-update",**D,"records":[{"key":"k4","value":{"name":"if1"},"if":[{"field":"age","op":"eq","value":"40"}]},{"key":"k5","value":{"name":"if2"},"if":[{"field":"age","op":"eq","value":"999"}]}]})
show("U7 dup keys", {"mode":"bulk-update",**D,"records":[{"key":"k1","value":{"name":"a"}},{"key":"k1","value":{"name":"b"}}]})
show("U8 limit on records", {"mode":"bulk-update",**D,"limit":1,"records":{"k1":{"name":"L"},"k2":{"name":"L"}}})
show("U9 criteria dry_run", {"mode":"bulk-update",**D,"dry_run":True,"criteria":[{"field":"age","op":"gte","value":"10"}],"value":{"name":"dd"}})
show("U10 criteria value empty", {"mode":"bulk-update",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"value":{}})
show("U11 criteria missing value", {"mode":"bulk-update",**D,"criteria":[{"field":"age","op":"gte","value":"10"}]})
show("U12 criteria value non-object", {"mode":"bulk-update",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"value":5})
show("U13 criteria value computed", {"mode":"bulk-update",**D,"criteria":[{"field":"age","op":"gte","value":"10"}],"value":{"age":{"$incr":1}}})
show("U14 key invalid escape", {"mode":"bulk-update",**D,"records":{"k1\\u0001":{"name":"x"}}})
# ---- bulk-update-delimited
seed()
show("L1 inline two rows", {"mode":"bulk-update-delimited",**D,"delimiter":"|","data":"k1|new1\nk2|new2\n"})
show("L1 get k1", {"mode":"get",**D,"key":"k1"})
show("L1 get k2", {"mode":"get",**D,"key":"k2"})
show("L2 dry_run", {"mode":"bulk-update-delimited",**D,"delimiter":"|","dry_run":True,"data":"k3|DRY\n"})
show("L2 get k3", {"mode":"get",**D,"key":"k3"})
show("L3 default delimiter", {"mode":"bulk-update-delimited",**D,"data":"k4,comma4\n"})
show("L3 get k4", {"mode":"get",**D,"key":"k4"})
show("L4 tab escape", {"mode":"bulk-update-delimited",**D,"delimiter":"\\t","data":"k5\\ttab5\n"})
show("L4 get k5", {"mode":"get",**D,"key":"k5"})
show("L5 missing key + extra cells", {"mode":"bulk-update-delimited",**D,"delimiter":"|","data":"nope|x\nk6|a|10|r|extra|more\n"})
show("L6 empty data", {"mode":"bulk-update-delimited",**D,"delimiter":"|","data":""})
show("L7 file missing", {"mode":"bulk-update-delimited",**D,"delimiter":"|","file":"/nonexistent"})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
