# Reported bug: cursor tie-break hashes the wire-form key (uuid text / seq decimal) instead of the stored key.
import sys,json; sys.path.insert(0,'.')
from AUD_P13_common import *
start("r1",28790)
def walk(obj,ps,desc=False,cap=40):
    seen=[]; cur=None; pages=0
    while pages<cap:
        m={"mode":"find","dir":"default","object":obj,"criteria":[{"field":"g","op":"gte","value":0}],"order_by":"g"+(":desc" if desc else ""),"limit":ps,"cursor":cur if cur else None}
        r=J(m); pages+=1
        if not isinstance(r,dict) or "rows" not in r: return seen,pages,"ERR "+str(r)[:120]
        seen+= [x["key"] for x in r["rows"]]
        cur=r.get("cursor")
        if not cur or not r["rows"]: return seen,pages,"done"
    return seen,pages,"CAP (no termination)"
try:
    for ak,tag in (("uuid","uuid"),("seq(s1)","seq"),(None,"natural")):
        for ps in (1,2,3):
            for desc in (False,True):
                o="o_%s_%d%s"%(tag,ps,"d" if desc else "a")
                m={"mode":"create-object","dir":"default","object":o,"splits":8,"max_key":16,"fields":["g:int"],"indexes":["g"]}
                if ak: m["auto_key"]=ak
                J(m)
                keys=[]
                for i in range(8):
                    r=J({"mode":"insert","dir":"default","object":o,"value":{"g":7}} if ak else {"mode":"insert","dir":"default","object":o,"key":"k%d"%i,"value":{"g":7}})
                    keys.append(r.get("key") if isinstance(r,dict) else None)
                seen,pages,st=walk(o,ps,desc)
                ok=(len(seen)==8 and len(set(seen))==8 and st=="done")
                print("%-8s pagesize=%d %-4s %s rows_seen=%d unique=%d pages=%d %s"%(tag,ps,"desc" if desc else "asc","OK  " if ok else "FAIL",len(seen),len(set(seen)),pages,st))
finally: stop()
