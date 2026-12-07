#!/bin/bash
# Phase 3 slice 4 probe 1: maintenance request validation + missing-object replies + auto_key through backup/restore
R=/tmp/shard-db-p4s4; rm -rf $R; mkdir -p $R/db
PORT=52986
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
import socket, sys, json, subprocess, os
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=20)
R=sys.argv[2]
def raw(b):
    s.sendall(b+b"\n"); r=b""
    while b"\0\n" not in r:
        try: d=s.recv(65536)
        except socket.timeout: return "<<TIMEOUT: no reply>>"
        if not d: return "<<CLOSED>>"
        r+=d
    return r.replace(b"\0\n",b"").decode(errors="replace").strip()
def q(o): return raw(json.dumps(o).encode())
def show(l,o): print(f"{l}: {q(o) if isinstance(o,dict) else raw(o)}")
show("create t", {"mode":"create-object","dir":"d","object":"t","splits":8,"max_key":8,
 "fields":["name:varchar:8"],"indexes":[]})
q({"mode":"bulk-insert","dir":"d","object":"t","records":{f"k{i}":{"name":f"n{i}"} for i in range(1,6)}})
D={"dir":"d","object":"t"}
print("--- vacuum parameter validation (V-1/V-2)")
for lab,extra in [("splits abc",{"splits":"abc"}),("splits 0",{"splits":0}),("splits -16",{"splits":-16}),
                  ("typo split",{"split":16}),("splits 16.5",{"splits":16.5}),("splits 12",{"splits":12}),
                  ("splits 7",{"splits":7}),("compact 1",{"compact":1}),("compact yes",{"compact":"yes"}),
                  ("splits 8 same",{"splits":8})]:
    show("vacuum "+lab, dict(mode="vacuum",**D,**extra))
print("--- missing object replies (wire)")
M={"dir":"d","object":"nosuch"}
for m in ["vacuum","backup","truncate","recount","size","orphaned","reindex"]:
    show(m+" missing", dict(mode=m,**M))
show("restore missing", dict(mode="restore",**M,**{"from":"20260101_000000"}))
print("--- auto_key through backup/restore")
show("create u", {"mode":"create-object","dir":"d","object":"u","splits":8,"max_key":16,"fields":["name:varchar:8"],"auto_key":"uuid"})
show("insert u", {"mode":"insert","dir":"d","object":"u","value":{"name":"a"}})
show("keys u", {"mode":"keys","dir":"d","object":"u"})
b=q({"mode":"backup","dir":"d","object":"u"}); print("backup u:",b)
ts=os.path.basename(json.loads(b)["path"])
# wipe the schema.conf line (operator wiped metadata), then restore recreates it
sc=R+"/db/schema.conf"
lines=open(sc).read().splitlines()
print("schema.conf before:",[l for l in lines if ":u:" in l])
open(sc,"w").write("\n".join(l for l in lines if ":u:" not in l)+"\n")
show("restore u", {"mode":"restore","dir":"d","object":"u","from":ts,"force":True})
print("schema.conf after:",[l for l in open(sc).read().splitlines() if ":u:" in l])
show("keys u after restore", {"mode":"keys","dir":"d","object":"u"})
show("describe u", {"mode":"describe-object","dir":"d","object":"u"})
PY
kill $DPID 2>/dev/null; wait $DPID 2>/dev/null
