# Probe 2b: what list-tokens / list-ips answer per token class; admin sanity.
import sys,json,os; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
start("p2b",28603,"export DISABLE_LOCALHOST_TRUST=1\n")
try:
    stop(); os.makedirs(C.DB,exist_ok=True)
    open(C.DB+"/tokens.conf","w").write("ADMIN-global-token-0000000000:rwx\n")
    C.restart()
    A="ADMIN-global-token-0000000000"
    a=lambda o,t=A: q(dict(o,auth=t))
    a({"mode":"add-dir","dir":"acme"}); a({"mode":"create-object","dir":"acme","object":"c","splits":8,"max_key":16,"fields":["v:varchar:10"]})
    for t,d,o,p in (("TENANT-r-token-0000000003","acme",None,"r"),("OBJECT-r-token-0000000005","acme","c","r"),("GLOBAL-r-token-00000000001",None,None,"r"),("short",None,None,"r"),("short",None,None,"r")):
        m={"mode":"add-token","token":t,"perm":p}
        if d: m["dir"]=d
        if o: m["object"]=o
        print("add",t[:8],a(m))
    for who,t in (("admin",A),("T_r","TENANT-r-token-0000000003"),("O_r","OBJECT-r-token-0000000005"),("G_r","GLOBAL-r-token-00000000001"),("none",None)):
        for m in ({"mode":"list-tokens"},{"mode":"list-ips"},{"mode":"stats"},{"mode":"db-dirs"}):
            r=q(m) if t is None else a(m,t)
            print("%-6s %-12s %s"%(who,m["mode"],r.replace("\n","")[:230]))
finally: stop()
