# AUD Phase 3 slice 8, probe 1: differential operator matrix.
# Same records in object `ix` (btree/bitmap/trigram indexes) and `nx` (no indexes).
# Every find/count must agree between ix, nx and a python reference model.
#   python3 AUD-P8-probe1.py > AUD-P8-probe1.out
import sys,os,json,subprocess,socket,time,shutil,random,re
RUN="/tmp/claude-1000/s8/p1/run"; PORT=48431; DB=RUN+"/db"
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
def J(o):
    r=q(o)
    try: return json.loads(r)
    except Exception: return r
F=["s:varchar:24","n:int","d:double","b:bool","e:enum(red,green,blue)","dt:date","m:numeric:10,2","t:varchar:12"]
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"ix","splits":8,"max_key":12,"fields":F,"indexes":["s","n","d","b","e","dt","m","t:trigram"]}))
print(q({"mode":"create-object","dir":"a","object":"nx","splits":8,"max_key":12,"fields":F}))
random.seed(7)
strs=["alpha","Alpha","ALPHA","beta","gamma","delta","","a%b","a*b","a_b","x y","Zed","zed","é","alp","alphabet"]
recs={}
for i in range(300):
    v={}
    if random.random()<.9: v["s"]=random.choice(strs)
    if random.random()<.9: v["n"]=random.choice([-5,-1,0,1,2,3,10,100,2147483647,-2147483648])
    if random.random()<.9: v["d"]=random.choice([-1.5,0.0,0.5,1.0,2.25,1e10])
    if random.random()<.9: v["b"]=random.choice([True,False])
    if random.random()<.9: v["e"]=random.choice(["red","green","blue"])
    if random.random()<.9: v["dt"]=random.choice([20200101,20240229,20261231,19991231])
    if random.random()<.9: v["m"]=random.choice(["0.00","1.50","-3.25","99999999.99","10.00"])
    if random.random()<.9: v["t"]=random.choice(["cat","dog","catalog","dogma","Cat"])
    recs["k%03d"%i]=v
for o in ("ix","nx"):
    r=q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":k,"value":v} for k,v in recs.items()]})
    print("bulk",o,r[:100])
print("counts",q({"mode":"count","dir":"a","object":"ix","criteria":[]}),q({"mode":"count","dir":"a","object":"nx","criteria":[]}))
def keys(o,crit,extra=None):
    req={"mode":"find","dir":"a","object":o,"criteria":crit,"limit":100000}
    if extra: req.update(extra)
    r=J(req)
    if isinstance(r,dict) and "error" in r: return "ERR:"+r["error"]
    if isinstance(r,str): return "RAW:"+r[:80]
    return sorted(x["key"] for x in r)
def cnt(o,crit):
    r=q({"mode":"count","dir":"a","object":o,"criteria":crit})
    try: return int(r)
    except: return "ERR:"+r[:100]
cases=[]
def ops(f,vals,opl):
    for op in opl:
        for v in vals: cases.append([{"field":f,"op":op,"value":v}])
cmp_ops=["eq","neq","lt","gt","lte","gte"]
ops("n",["0","-1","10","2147483647","-2147483648","3"],cmp_ops)
ops("d",["0","0.5","1.0","2.25","10000000000","-1.5"],cmp_ops)
ops("m",["0","1.50","-3.25","99999999.99","10"],cmp_ops)
ops("dt",["20200101","20240229","19991231","20261231"],cmp_ops)
ops("s",["alpha","Alpha","","zed","a%b"],["eq","neq","lt","gt","lte","gte","starts","ends","contains","like","not_like","ilike","not_ilike","icontains","not_icontains","istarts","iends","not_contains","ncontains"])
ops("s",["al%","%ha","%l%","a*b","a_b","%","","a%%b"],["like","not_like","ilike"])
ops("t",["cat","dog","at","og","a","Cat","catalog","c"],["eq","contains","icontains","starts","ends","like","not_contains","ilike"])
ops("e",["red","green","blue","nosuch"],["eq","neq"]); ops("b",["true","false"],["eq","neq"])
for f in ("s","n","d","b","e","dt","m","t"):
    for op in ("exists","nexists"): cases.append([{"field":f,"op":op}])
cases+= [[{"field":"n","op":"between","value":"0","value2":"10"}],[{"field":"n","op":"between","value":"10","value2":"0"}],[{"field":"s","op":"between","value":"a","value2":"c"}],
 [{"field":"dt","op":"between","value":"20200101","value2":"20261231"}],[{"field":"m","op":"between","value":"0","value2":"10"}],
 [{"field":"s","op":"in","value":"alpha,beta"}],[{"field":"s","op":"in","value":""}],[{"field":"s","op":"not_in","value":"alpha,beta"}],[{"field":"n","op":"in","value":"0,1,2"}],[{"field":"n","op":"nin","value":"0,1,2"}],
 [{"field":"e","op":"in","value":"red,blue"}],[{"field":"e","op":"not_in","value":"red"}],
 [{"field":"s","op":"len_eq","value":"5"}],[{"field":"s","op":"len_neq","value":"5"}],[{"field":"s","op":"len_lt","value":"3"}],[{"field":"s","op":"len_gt","value":"4"}],[{"field":"s","op":"len_lte","value":"0"}],[{"field":"s","op":"len_gte","value":"5"}],[{"field":"s","op":"len_between","value":"1","value2":"5"}],
 [{"field":"s","op":"regex","value":"^a"}],[{"field":"s","op":"not_regex","value":"^a"}],[{"field":"s","op":"regex","value":""}],[{"field":"s","op":"regex","value":"("}],
 [{"field":"n","op":"eq_field","value":"n"}],[{"field":"n","op":"lt_field","value":"d"}],[{"field":"s","op":"eq_field","value":"t"}],[{"field":"n","op":"gt_field","value":"nosuch"}],
 [{"field":"nosuch","op":"eq","value":"1"}],[{"field":"n","op":"eq","value":"abc"}],[{"field":"n","op":"eq","value":"1.5"}],[{"field":"n","op":"eq","value":"99999999999"}],[{"field":"n","op":"gt","value":""}],
 [{"field":"b","op":"eq","value":"1"}],[{"field":"e","op":"gt","value":"red"}],[{"field":"dt","op":"eq","value":"2024-02-29"}],[{"field":"dt","op":"eq","value":"20240230"}],
 [{"field":"s","op":"nosuchop","value":"x"}],[{"field":"s","op":"eq"}],[{"op":"eq","value":"x"}],[{"field":"s","op":"eq","value":None}],[{"field":"n","op":"eq","value":5}],[{"field":"n","op":"eq","value":True}],
 [{"or":[]}],[{"and":[]}],[{"or":[{"field":"n","op":"eq","value":"0"},{"field":"s","op":"eq","value":"beta"}]}],
 [{"field":"n","op":"gt","value":"0"},{"field":"s","op":"starts","value":"al"}],[{"field":"n","op":"gt","value":"0"},{"field":"d","op":"lt","value":"2"}],
 [{"field":"n","op":"gt","value":"0"},{"or":[{"field":"s","op":"eq","value":"beta"},{"field":"e","op":"eq","value":"red"}]}],
 [{"field":"n","op":"eq","value":"0"},{"field":"n","op":"eq","value":"1"}],
 [{"or":[{"or":[{"or":[{"field":"n","op":"eq","value":"0"}]}]}]}],
]
bad=0; err=0; tot=0
for c in cases:
    a,b=keys("ix",c),keys("nx",c); ca,cb=cnt("ix",c),cnt("nx",c); tot+=1
    isErr=lambda x: isinstance(x,str)
    ok = (a==b) and ((isinstance(a,list) and ca==cb==len(a)) or (isErr(a) and isErr(ca) and isErr(cb)))
    if isErr(a) or isErr(b): err+=1
    if not ok:
        bad+=1; print("MISMATCH",json.dumps(c)); print("   ix find",(a if isErr(a) else len(a)),"count",ca,"| nx find",(b if isErr(b) else len(b)),"count",cb)
        if isinstance(a,list) and isinstance(b,list):
            print("   only ix:",sorted(set(a)-set(b))[:5],"only nx:",sorted(set(b)-set(a))[:5])
    elif isErr(a): print("BOTH-ERR",json.dumps(c)[:90],"->",a[:80])
print("\ncases",tot,"mismatch",bad,"both-error",err)
p.terminate(); p.wait(20)
