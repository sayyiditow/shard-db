from AUD_P5_harness import *
import threading
p=start(); c=C()
c.q({"mode":"add-dir","dir":"d"}); c.q({"mode":"add-dir","dir":"e"})
def show(l,r): print(f"{l:34} {r.strip()[:230]}")
def mk(d,o):
    return c.q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":16,"fields":["name:varchar:20","n:int"],"indexes":["name"],"auto_key":"seq(sq)"})
show("create",mk("d","o")); 
for i in range(5): c.q({"mode":"insert","dir":"d","object":"o","value":{"name":"a","n":i}})
show("backup",c.q({"mode":"backup","dir":"d","object":"o"}))
show("seq current",c.q({"mode":"sequence","dir":"d","object":"o","name":"sq","action":"current"}))
show("drop no confirm",c.q({"mode":"drop-object","dir":"d","object":"o"}))
show("drop",c.q({"mode":"drop-object","dir":"d","object":"o","confirm":True}))
print(subprocess.run(f"ls -a {ROOT}/db/d {ROOT}/db/.trash; cat {ROOT}/db/schema.conf",shell=True,capture_output=True,text=True).stdout)
show("get after drop",c.q({"mode":"get","dir":"d","object":"o","key":"1"}))
show("recreate",mk("d","o"))
show("count recreated",c.q({"mode":"count","dir":"d","object":"o"}))
show("seq after recreate",c.q({"mode":"insert","dir":"d","object":"o","value":{"name":"b","n":1}}))
show("list backups?",subprocess.run(f"ls {ROOT}/db/d/o",shell=True,capture_output=True,text=True).stdout)
# drop nonexistent / bad names / tokens
show("drop nonexist",c.q({"mode":"drop-object","dir":"d","object":"nope","confirm":True}))
show("drop ../x",c.q({"mode":"drop-object","dir":"d","object":"../x","confirm":True}))
show("drop dir ..",c.q({"mode":"drop-object","dir":"..","object":"o","confirm":True}))
# concurrent: drop while reader + create race
res=[]
def reader():
    cc=C()
    for _ in range(200):
        res.append(cc.q({"mode":"count","dir":"d","object":"o"}).strip()[:40])
t=threading.Thread(target=reader); t.start()
time.sleep(0.05)
show("drop during reads",c.q({"mode":"drop-object","dir":"d","object":"o","confirm":True}))
t.join()
from collections import Counter
print("reader results:",Counter(res).most_common(5))
# create race
out=[]
def cr(i):
    cc=C(); out.append(cc.q({"mode":"create-object","dir":"e","object":"race","splits":8,"max_key":16,"fields":["a:int"]}).strip()[:60])
ts=[threading.Thread(target=cr,args=(i,)) for i in range(8)]
[t.start() for t in ts]; [t.join() for t in ts]
print("race results:",Counter(out).most_common(4))
print(open(f"{ROOT}/db/schema.conf").read())
stop(p)
