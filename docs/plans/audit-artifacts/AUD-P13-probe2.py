# Probe 2: authorization matrix for diagnostics modes (localhost trust off).
import sys,json,os; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
start("p2",28602,"export DISABLE_LOCALHOST_TRUST=1\n")
try:
    stop(); os.makedirs(C.DB,exist_ok=True)
    open(C.DB+"/tokens.conf","w").write("ADMIN-global-token-0000000000:rwx\n")
    C.restart()
    A="ADMIN-global-token-0000000000"
    def a(o,tok=A): o=dict(o); o["auth"]=tok; return q(o)
    a({"mode":"add-dir","dir":"acme"}); a({"mode":"add-dir","dir":"beta"})
    for d,o in (("acme","c"),("beta","d"),("acme","e")):
        a({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["v:varchar:10"]})
    toks={"G_r":("GLOBAL-r-token-00000000001",None,None,"r"),"G_rw":("GLOBAL-rw-token-0000000002",None,None,"rw"),
          "T_r":("TENANT-r-token-0000000003","acme",None,"r"),"T_rwx":("TENANT-rwx-token-000000004","acme",None,"rwx"),
          "O_r":("OBJECT-r-token-0000000005","acme","c","r"),"O_rwx":("OBJECT-rwx-token-000000006","acme","c","rwx")}
    for k,(t,d,o,p) in toks.items():
        m={"mode":"add-token","token":t,"perm":p}
        if d: m["dir"]=d
        if o: m["object"]=o
        a(m)
    reqs=[("stats",{"mode":"stats"}),("stats dir=acme",{"mode":"stats","dir":"acme"}),("stats-prom dir=acme",{"mode":"stats-prom","dir":"acme"}),
          ("db-dirs",{"mode":"db-dirs"}),("db-dirs dir=acme",{"mode":"db-dirs","dir":"acme"}),
          ("vacuum-check dir=acme",{"mode":"vacuum-check","dir":"acme"}),
          ("shard-stats dir=acme",{"mode":"shard-stats","dir":"acme"}),("shard-stats acme/c",{"mode":"shard-stats","dir":"acme","object":"c"}),
          ("list-objects acme",{"mode":"list-objects","dir":"acme"}),("list-objects beta",{"mode":"list-objects","dir":"beta"}),
          ("list-objects none",{"mode":"list-objects"}),
          ("describe acme/c",{"mode":"describe-object","dir":"acme","object":"c"}),("describe acme/e",{"mode":"describe-object","dir":"acme","object":"e"}),
          ("describe beta/d",{"mode":"describe-object","dir":"beta","object":"d"}),
          ("list-tokens dir=acme",{"mode":"list-tokens","dir":"acme"}),("list-ips dir=acme",{"mode":"list-ips","dir":"acme"}),
          ("size acme/c",{"mode":"size","dir":"acme","object":"c"}),("orphaned acme/c",{"mode":"orphaned","dir":"acme","object":"c"})]
    print("%-24s"%"request"+"".join("%-9s"%k for k in toks))
    for name,m in reqs:
        row=""
        for k,(t,d,o,p) in toks.items():
            r=a(m,t); ok = not r.startswith('{"error":"auth failed"}')
            row+="%-9s"%("ok" if ok else "deny")
        print("%-24s%s"%(name,row))
    print("note: tenant tokens vs 'stats dir=acme': ok means cross-tenant info available")
    print(a({"mode":"stats","dir":"acme"},toks["T_r"][0])[:200])
    print(a({"mode":"db-dirs","dir":"acme"},toks["T_r"][0])[:200])
finally: stop()
