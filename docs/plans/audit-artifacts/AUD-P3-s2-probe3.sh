#!/bin/bash
# Phase 3 slice 2: bulk-insert / bulk-insert-delimited probes
R=/tmp/shard-db-p3s2; rm -rf $R; mkdir -p $R/db
PORT=52983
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
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null","n2:int:not_null"]})
V={"req":"r","n2":1}
def rq(label, text): print(f"{label}: {raw(text.encode())}")
# B tab delimiter, CRLF
rq("B tab+CRLF", r'{"mode":"bulk-insert-delimited","dir":"d","object":"t","delimiter":"\t","data":"t1\tn\t3\tr\t4\r\nt2\tn\t3\tr\t4\r\n"}')
show("B get t2", {"mode":"get",**D,"key":"t2"})
# C key escapes: bulk vs single, key with a double quote
rq("C bulk quote key", r'{"mode":"bulk-insert","dir":"d","object":"t","records":{"q\"1":{"req":"r","n2":1}}}')
rq("C single quote key", r'{"mode":"insert","dir":"d","object":"t","key":"q\"2","value":{"req":"r","n2":1}}')
show("C keys", {"mode":"keys",**D})
rq("C get bulk q1", r'{"mode":"get","dir":"d","object":"t","key":"q\"1"}')
rq("C get single q2", r'{"mode":"get","dir":"d","object":"t","key":"q\"2"}')
# D NUL key via bulk (JSON \u0000)
rq("D bulk NUL", r'{"mode":"bulk-insert","dir":"d","object":"t","records":{"a\u0000b":{"req":"r","n2":1}}}')
rq("D get NUL", r'{"mode":"get","dir":"d","object":"t","key":"a\u0000b"}')
rq("D delete NUL", r'{"mode":"delete","dir":"d","object":"t","key":"a\u0000b"}')
show("D count", {"mode":"count",**D})
show("D keys", {"mode":"keys",**D})
show("D vacuum", {"mode":"vacuum",**D})
show("D count after vacuum", {"mode":"count",**D})
# E array element shapes
rq("E key number", r'{"mode":"bulk-insert","dir":"d","object":"t","records":[{"key":5,"value":{"req":"r","n2":1}}]}')
rq("E old id/data", r'{"mode":"bulk-insert","dir":"d","object":"t","records":[{"id":"z","data":{"req":"r","n2":1}}]}')
show("E too-long key", {"mode":"bulk-insert",**D,"records":{"123456789":V}})
show("E mixed good/bad", {"mode":"bulk-insert",**D,"records":{"g1":V,"b1":{"req":"r"},"g2":V}})
show("E keys g/b", {"mode":"exists",**D,"keys":["g1","b1","g2"]})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
