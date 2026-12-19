# Probe 4: diagnostics racing schema/rebuild churn; list-tokens/list-ips racing add/remove.
import sys,json,os,threading,time,glob; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
start("p4",28605,"export THREADS=24\n")
bad=[];cnt={}
def chk(tag,r):
    cnt[tag]=cnt.get(tag,0)+1
    try: json.loads(r)
    except Exception: bad.append((tag,r[:160]))
stopf=False
def diag(m,tag):
    while not stopf: chk(tag,q(m))
def churn_objects():
    for i in range(25):
        o="ch%d"%(i%4)
        q({"mode":"create-object","dir":"default","object":o,"splits":8,"max_key":16,"fields":["v:varchar:10"],"if_not_exists":True})
        for k in range(20): q({"mode":"insert","dir":"default","object":o,"key":"k%d"%k,"value":{"v":"x"}})
        for k in range(10): q({"mode":"delete","dir":"default","object":o,"key":"k%d"%k})
        r=q({"mode":"vacuum","dir":"default","object":o,"compact":True}) if i%3==0 else ""
        r=q({"mode":"truncate","dir":"default","object":o}) if i%5==0 else ""
        q({"mode":"drop-object","dir":"default","object":o})
def churn_tok():
    for i in range(300):
        t="CHURN-token-%04d-aaaaaaaaaaaaaa"%(i%40)
        q({"mode":"add-token","token":t,"perm":"r"}); q({"mode":"remove-token","token":t})
        q({"mode":"add-ip","ip":"10.0.%d.%d"%(i%7,i%200+1)}); q({"mode":"remove-ip","ip":"10.0.%d.%d"%(i%7,i%200+1)})
ths=[threading.Thread(target=diag,args=(m,t)) for m,t in (({"mode":"vacuum-check"},"vcheck"),({"mode":"shard-stats"},"sstats-all"),({"mode":"list-objects","dir":"default"},"list-obj"),({"mode":"list-tokens"},"list-tok"),({"mode":"list-ips"},"list-ips"),({"mode":"stats"},"stats"),({"mode":"describe-object","dir":"default","object":"ch0"},"describe"),({"mode":"shard-stats","dir":"default","object":"ch1"},"sstats-1"))]
for t in ths: t.start()
w=[threading.Thread(target=churn_objects),threading.Thread(target=churn_tok)]
for t in w: t.start()
for t in w: t.join()
stopf=True
for t in ths: t.join()
print("requests:",cnt); print("invalid JSON replies:",len(bad)); 
for b in bad[:10]: print(" ",b)
print("daemon alive:",q({"mode":"stats"})[:40])
errs={}
print("leftover dirs under default:",[os.path.basename(p) for p in glob.glob(C.DB+"/default/*")])
print("trash:",os.listdir(C.DB+"/.trash") if os.path.isdir(C.DB+"/.trash") else None)
print(open(C.RUN+"/out.txt").read()[-600:])
stop()
