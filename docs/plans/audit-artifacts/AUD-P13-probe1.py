# Probe 1: diagnostics shapes, JSON validity, escaping, scope/auth.
import sys,json; sys.path.insert(0,'.')
from AUD_P13_common import *
start("p1",28601,"export DISABLE_LOCALHOST_TRUST=0\nexport SLOW_QUERY_MS=100\n")
def valid(r):
    try: json.loads(r); return True
    except Exception: return False
def show(tag,r): print("%-34s valid=%-5s %s"%(tag,valid(r) if not r.startswith("#") and not r.startswith("uptime") else "n/a",r[:300].replace("\n","\\n")))
try:
    J({"mode":"add-dir","dir":"acme"})
    for o in ("a","b"):
        J({"mode":"create-object","dir":"default","object":o,"splits":8,"max_key":16,"fields":["v:varchar:10"]})
    J({"mode":"create-object","dir":"acme","object":"c","splits":8,"max_key":16,"fields":["v:varchar:10"]})
    for i in range(30): J({"mode":"insert","dir":"default","object":"a","key":"k%d"%i,"value":{"v":"x"}})
    for i in range(30): J({"mode":"delete","dir":"default","object":"a","key":"k%d"%i}) if i%2 else None
    print("--- shapes")
    for m in ({"mode":"db-dirs"},{"mode":"list-objects","dir":"default"},{"mode":"list-objects","dir":"nope"},
              {"mode":"list-objects","dir":'a"b'},{"mode":"list-objects"},{"mode":"list-objects","dir":"../x"},
              {"mode":"describe-object","dir":"default","object":"a"},
              {"mode":"describe-object","dir":"default","object":"zz"},
              {"mode":"describe-object","dir":'x"y',"object":"a"},
              {"mode":"describe-object","dir":"default","object":'z"z'},
              {"mode":"vacuum-check"},{"mode":"shard-stats"},{"mode":"shard-stats","dir":"nope"},
              {"mode":"shard-stats","dir":'a"b'},{"mode":"shard-stats","dir":"default","object":"a"},
              {"mode":"shard-stats","object":"a"},{"mode":"shard-stats","dir":"default","object":"zz"},
              {"mode":"shard-stats","dir":"default","object":"a","format":"table"},
              {"mode":"stats"},{"mode":"list-ips"},{"mode":"list-tokens"}):
        show(json.dumps(m)[:34],q(m))
    print(q({"mode":"stats","format":"table"})); print(q({"mode":"stats-prom"})[:400])
    print("--- list-objects order / count")
    for o in ("zeta","alpha","mid"): J({"mode":"create-object","dir":"default","object":o,"splits":8,"max_key":16,"fields":["v:varchar:10"]})
    show("list-objects order",q({"mode":"list-objects","dir":"default"}))
    print("--- admin scope")
    J({"mode":"add-token","token":"tenant-acme-token-0123456789","dir":"acme","perm":"rwx"})
    J({"mode":"add-token","token":"obj-token-aaaaaaaaaaaaaaaaaa","dir":"default","object":"a","perm":"r"})
    J({"mode":"add-token","token":"glob-r-token-bbbbbbbbbbbbbbbb","perm":"r"})
    print("note: localhost trusted by default; use a non-trusted check below")
finally:
    stop()
