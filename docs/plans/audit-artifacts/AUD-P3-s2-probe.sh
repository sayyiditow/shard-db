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
 "fields":["name:varchar:8","age:int:default=7","req:varchar:8:not_null"]})
show("create ak", {"mode":"create-object","dir":"d","object":"ak","splits":8,"max_key":16,"auto_key":"uuid",
 "fields":["n:int"]})
# 1 dry_run on bulk-insert (documented only for update/delete)
show("1 dry_run bulk-insert", {"mode":"bulk-insert",**D,"dry_run":True,"records":{"a":{"req":"r"}}})
show("1 count after", {"mode":"count",**D})
# 2 duplicate keys in one request
show("2 dup keys dict", b'{"mode":"bulk-insert","dir":"d","object":"t","records":{"x":{"req":"1"},"x":{"req":"2"}}}')
show("2 dup keys array", {"mode":"bulk-insert",**D,"records":[{"key":"y","value":{"req":"1"}},{"key":"y","value":{"req":"2"}}]})
# 3 pure overwrite: response counter
show("3 first", {"mode":"bulk-insert",**D,"records":{"o1":{"req":"a"}}})
show("3 overwrite", {"mode":"bulk-insert",**D,"records":{"o1":{"req":"b"}}})
# 4 unknown field (typo)
show("4 typo field", {"mode":"bulk-insert",**D,"records":{"u1":{"nmae":"x","req":"r"}}})
show("4 get u1", {"mode":"get",**D,"key":"u1"})
# 5 missing object / no typed schema
show("5 missing object", {"mode":"bulk-insert","dir":"d","object":"nope","records":{"a":{}}})
# 6 auto-key keys array alignment with a dropped row
show("6 ak mixed", {"mode":"bulk-insert","dir":"d","object":"ak","records":[{"value":{"n":1}},{"value":5},{"value":{"n":3}}]})
# 7 delimited default delimiter (docs say |)
show("7 delim default", {"mode":"bulk-insert-delimited",**D,"data":"p1|Al|5|r1\np2|Bo|6|r2\n"})
show("7 count", {"mode":"count",**D})
show("7 delim comma default", {"mode":"bulk-insert-delimited",**D,"data":"c1,Al,5,r1\n"})
show("7 get c1", {"mode":"get",**D,"key":"c1"})
# 8 delimited: key-only line, short row, long row
show("8 key-only+short+long", {"mode":"bulk-insert-delimited",**D,"delimiter":"|","data":"k1\nk2|n\nk3|n|1|r|extra\nk4|n|2|r\n"})
show("8 keys", {"mode":"keys",**D})
# 9 delimiter multi-char / tab
show("9 multichar", {"mode":"bulk-insert-delimited",**D,"delimiter":"||","data":"m1||n||3||r\n"})
show("9 get m1", {"mode":"get",**D,"key":"m1"})
show("9 tab literal", {"mode":"bulk-insert-delimited",**D,"delimiter":"\\t","data":"t1\tn\t3\tr\n"})
show("9 get t1", {"mode":"get",**D,"key":"t1"})
# 10 embedded NUL in key
show("10 json NUL key", b'{"mode":"bulk-insert","dir":"d","object":"t","records":{"a\\u0000b":{"req":"r"}}}')
show("10 single NUL key", b'{"mode":"insert","dir":"d","object":"t","key":"a\\u0000c","value":{"req":"r"}}')
show("10 keys", {"mode":"keys",**D})
# 11 request-level errors
show("11 records non-container", {"mode":"bulk-insert",**D,"records":"abc"})
show("11 records number", b'{"mode":"bulk-insert","dir":"d","object":"t","records":5}')
show("11 neither", {"mode":"bulk-insert",**D})
show("11 file missing", {"mode":"bulk-insert",**D,"file":"/nonexistent"})
# 12 if_not_exists
show("12 ifne", {"mode":"bulk-insert",**D,"if_not_exists":True,"records":{"o1":{"req":"z"},"n1":{"req":"z"}}})
show("12 get o1", {"mode":"get",**D,"key":"o1"})
PY
kill $DPID 2>/dev/null; wait 2>/dev/null
