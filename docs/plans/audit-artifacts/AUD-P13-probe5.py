# Probe 5: do per-object diagnostics block behind a rebuild (objlock wrlock)?
import sys,json,threading,time; sys.path.insert(0,'.')
from AUD_P13_common import *
start("p5",28606,"")
try:
    J({"mode":"create-object","dir":"default","object":"big","splits":8,"max_key":16,"fields":["v:varchar:100","n:int"],"indexes":["n"]})
    recs={"k%d"%i:{"v":"x"*40,"n":i} for i in range(250000)}
    t=time.time(); J({"mode":"bulk-insert","dir":"default","object":"big","records":recs}); print("load %.1fs"%(time.time()-t), q({"mode":"count","dir":"default","object":"big"}))
    res={}
    def vac(): t=time.time(); res["vac"]=(q({"mode":"vacuum","dir":"default","object":"big","splits":16})[:80],time.time()-t)
    th=threading.Thread(target=vac); th.start(); time.sleep(0.3)
    for tag,m in (("shard-stats all",{"mode":"shard-stats"}),("vacuum-check",{"mode":"vacuum-check"}),("stats",{"mode":"stats"}),
                  ("list-objects",{"mode":"list-objects","dir":"default"}),
                  ("shard-stats 1obj",{"mode":"shard-stats","dir":"default","object":"big"}),
                  ("describe-object",{"mode":"describe-object","dir":"default","object":"big"})):
        t=time.time(); r=q(m); print("%-18s %6.2fs  %s"%(tag,time.time()-t,r[:70].replace("\n","")))
    th.join(); print("vacuum:",res["vac"])
finally: stop()
