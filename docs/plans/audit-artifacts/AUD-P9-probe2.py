# AUD slice 9, probe 2: exactness, type errors, limits, having/param validation. Prints request -> response for review.
#   python3 AUD-P9-probe2.py > AUD-P9-probe2.out
import os,json,subprocess,socket,time,shutil
RUN="/tmp/claude-1000/s9/p2/run"; PORT=49102; DB=RUN+"/db"
BIN="/home/hashim/junk-system/git-workspace/sayyiditow/shard-db/build/bin/shard-db"
shutil.rmtree(RUN,ignore_errors=True); os.makedirs(RUN)
open(RUN+"/db.env","w").write(f'export DB_ROOT="{DB}"\nexport PORT={PORT}\nexport TIMEOUT=0\nexport LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=3\nexport THREADS=16\nexport TLS_ENABLE=0\n')
p=subprocess.Popen([BIN,"server"],cwd=RUN,stdout=open(RUN+"/out.txt","a"),stderr=subprocess.STDOUT)
for _ in range(150):
    try: socket.create_connection(("127.0.0.1",PORT),timeout=1).close(); break
    except OSError: time.sleep(0.1)
def q(o):
    s=socket.create_connection(("127.0.0.1",PORT),timeout=120)
    s.sendall(((o if isinstance(o,str) else json.dumps(o))+"\n").encode()); b=b""
    while not b.endswith(b"\0\n"):
        d=s.recv(1<<20)
        if not d: break
        b+=d
    s.close(); return b[:-2].decode(errors="replace")
F=["g:varchar:600","n:int","sh:short","l:long","f:float","d:double","m:numeric:10,2","bn:numeric","b:bool","by:byte","dt:date","dtt:datetime","tm:time","u:uuid","e:enum(a,b)","ip:ipv4","ts:timestamp","s:varchar:20"]
q({"mode":"add-dir","dir":"a"})
for o,ix in (("ix",["g","n","l","d","m","s"]),("nx",[])):
    print(q({"mode":"create-object","dir":"a","object":o,"splits":8,"max_key":12,"fields":F,"indexes":ix}))
recs={
 "k1":{"g":"x","n":2147483647,"sh":32767,"l":9223372036854775807,"f":1.5,"d":0.1,"m":"0.10","bn":"1.0","b":True,"by":255,"dt":20240101,"dtt":20240101120000,"tm":"00:00:00","u":"00000000-0000-0000-0000-000000000000","e":"a","ip":"1.2.3.4","ts":1700000000000,"s":"a"},
 "k2":{"g":"x","n":1,"sh":1,"l":1,"f":2.5,"d":0.2,"m":"0.20","bn":"1.00","b":False,"by":1,"dt":20240102,"dtt":20240102120000,"tm":"01:00:00","u":"11111111-1111-1111-1111-111111111111","e":"b","ip":"1.2.3.5","ts":1700000000001,"s":"b"},
 "k3":{"g":"y","n":-1,"sh":-1,"l":-9223372036854775807,"f":-1.0,"d":0.3,"m":"0.30","bn":"2","b":True,"by":0,"s":""},
 "k4":{"g":"","n":5},
 "k5":{"s":"A"},
}
for o in ("ix","nx"):
    print("bulk",o,q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":k,"value":v} for k,v in recs.items()]})[:80])
def A(label,o="nx",**kw):
    req={"mode":"aggregate","dir":"a","object":o}; req.update(kw)
    print("##",label,"|",o,json.dumps({k:v for k,v in kw.items()})[:200]); print("  ->",q(req)[:400])
c=lambda a,f=None,**k:{"fn":"count" if False else a,"alias":"r",**({"field":f} if f else {})}
for o in ("nx","ix"):
    # exactness
    A("sum long overflow",o,aggregates=[c("sum","l")])
    A("sum long 2^53+",o,aggregates=[c("sum","l")],criteria=[{"field":"n","op":"eq","value":"1"}])
    A("sum int",o,aggregates=[c("sum","n")]); A("sum short",o,aggregates=[c("sum","sh")]); A("sum byte",o,aggregates=[c("sum","by")]); A("sum bool",o,aggregates=[c("sum","b")])
    A("sum float",o,aggregates=[c("sum","f")]); A("sum double 0.1+0.2+0.3",o,aggregates=[c("sum","d")]); A("avg double",o,aggregates=[c("avg","d")])
    A("sum numeric",o,aggregates=[c("sum","m")]); A("avg numeric",o,aggregates=[c("avg","m")]); A("sum bare numeric",o,aggregates=[c("sum","bn")])
    A("avg int",o,aggregates=[c("avg","n")]); A("avg long",o,aggregates=[c("avg","l")]); A("sum ts",o,aggregates=[c("sum","ts")]); A("min/max ts",o,aggregates=[c("min","ts"),{"fn":"max","field":"ts","alias":"r2"}])
    A("empty set sums",o,aggregates=[c("sum","n"),{"fn":"avg","field":"n","alias":"a"},{"fn":"min","field":"n","alias":"mi"},{"fn":"count","alias":"c"}],criteria=[{"field":"n","op":"eq","value":"12345"}])
    A("empty grouped",o,group_by=["g"],aggregates=[c("count")],criteria=[{"field":"n","op":"eq","value":"12345"}])
    # unsupported combos
    for fn in ("sum","avg","min","max","count"):
        for f in ("dt","dtt","tm","u","e","ip","b","s","g"):
            A(f"{fn}({f})",o,aggregates=[c(fn,f)])
    # param validation
    A("no aggregates",o); A("empty aggregates",o,aggregates=[]); A("aggregates not array",o,aggregates="count")
    A("missing alias",o,aggregates=[{"fn":"count"}]); A("dup alias",o,aggregates=[c("count"),c("count")]); A("alias empty",o,aggregates=[{"fn":"count","alias":""}])
    A("alias special",o,aggregates=[{"fn":"count","alias":"a\"b\\c"}]); A("alias = group field",o,group_by=["g"],aggregates=[{"fn":"count","alias":"g"}])
    A("unknown fn",o,aggregates=[{"fn":"median","field":"n","alias":"r"}]); A("sum no field",o,aggregates=[{"fn":"sum","alias":"r"}]); A("unknown field",o,aggregates=[c("sum","zz")])
    A("33 aggregates",o,aggregates=[{"fn":"count","alias":"a%d"%i} for i in range(33)]); A("32 aggregates",o,aggregates=[{"fn":"count","alias":"a%d"%i} for i in range(32)])
    A("group_by unknown",o,group_by=["zz"],aggregates=[c("count")]); A("group_by string",o,group_by="g",aggregates=[c("count")]); A("group_by empty",o,group_by=[],aggregates=[c("count")])
    A("group_by dup",o,group_by=["g","g"],aggregates=[c("count")]); A("group_by 17 fields",o,group_by=["g"]*17,aggregates=[c("count")])
    for bad in (0,-1,"x",None,1.5,[1],True,3000000000):
        A(f"limit {bad!r}",o,group_by=["g"],aggregates=[c("count")],limit=bad)
    for bad in ("sideways",5,None,""):
        A(f"order {bad!r}",o,group_by=["g"],aggregates=[c("count")],order_by="r",order=bad)
    A("order_by unknown",o,group_by=["g"],aggregates=[c("count")],order_by="zz"); A("order_by non-grouped field",o,group_by=["g"],aggregates=[c("count")],order_by="n")
    A("total not bool",o,group_by=["g"],aggregates=[c("count")],total="yes"); A("total whole table",o,aggregates=[c("count")],total=True)
    A("criteria null",o,aggregates=[c("count")],criteria=None); A("criteria bad op",o,aggregates=[c("count")],criteria=[{"field":"n","op":"zz","value":"1"}])
    A("criteria unknown field",o,aggregates=[c("count")],criteria=[{"field":"zz","op":"eq","value":"1"}])
    # having validation
    for hv in ([{"field":"r","op":"gt","value":"abc"}],[{"field":"zz","op":"gt","value":"1"}],[{"field":"r","op":"regex","value":"1"}],[{"field":"r","op":"like","value":"1%"}],[{"field":"r","op":"gt"}],[{"field":"r","op":"in","value":"1,2"}],[{"field":"r","op":"between","value":"1"}],[],None,"x",[{"field":"g","op":"eq","value":"x"}],[{"field":"g","op":"contains","value":"x"}],[{"field":"r","op":"gt","value":""}],[{"field":"r","op":"eq","value":"1e400"}]):
        A(f"having {json.dumps(hv)[:60]}",o,group_by=["g"],aggregates=[c("count")],having=hv)
    # group value limits
    A("group long value ok 511",o,group_by=["g"],aggregates=[c("count")],criteria=[{"field":"n","op":"eq","value":"-1"}])
    print(q({"mode":"insert","dir":"a","object":o,"key":"L1","value":{"g":"z"*511}})); print(q({"mode":"insert","dir":"a","object":o,"key":"L2","value":{"g":"w"*512}})); print(q({"mode":"insert","dir":"a","object":o,"key":"L3","value":{"g":"v"*600}}))
    A("group 512/600 bytes",o,group_by=["g"],aggregates=[c("count")]); A("group by g,s composite",o,group_by=["g","s"],aggregates=[c("count")])
    for k in ("L1","L2","L3"): q({"mode":"delete","dir":"a","object":o,"key":k})
    # bad object/dir
    A("unknown object","zz",aggregates=[c("count")])
print(q({"mode":"aggregate","dir":"nope","object":"ix","aggregates":[c("count")]}))
p.terminate()
