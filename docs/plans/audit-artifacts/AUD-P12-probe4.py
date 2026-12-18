# AUD slice 12 (find+join), probe 4: join-spec parsing robustness, number of joins, fan-out, QUERY_BUFFER_MB, timeout_ms,
# limit/offset boundaries, allocation failure in parse_joins_json (daemon under an address-space rlimit).
#   python3 AUD-P12-probe4.py > AUD-P12-probe4.out
import sys,os,json,time,csv,io,stat; csv.field_size_limit(1<<30); sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P12-common")
q,J,raw=c.q,c.J,c.raw
def valid(t):
    try: json.loads(t); return "valid"
    except Exception: return "INVALID-JSON"
def rss():
    try:
        for l in open("/proc/%d/status"%c.p.pid):
            if l.startswith(("VmHWM","VmRSS")): print("   ",l.strip())
    except Exception as e: print("   rss?",e)
def alive():
    return c.p.poll() is None

c.start("p4",28533)
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"drv","splits":8,"max_key":32,"fields":["i:int","rk:varchar:32","g:int","w:varchar:4000"],"indexes":["i"]}))
print(q({"mode":"create-object","dir":"a","object":"rem","splits":8,"max_key":32,"fields":["i:int","g:int","w:varchar:4000"],"indexes":["i","g"]}))
for n in range(10):
    q({"mode":"insert","dir":"a","object":"rem","key":"r%d"%n,"value":{"i":n,"g":n%2}})
    q({"mode":"insert","dir":"a","object":"drv","key":"d%d"%n,"value":{"i":n,"rk":"r%d"%n if n%2==0 else "zz","g":n%2}})
B={"mode":"find","dir":"a","object":"drv","criteria":[],"limit":100}
def F(join,**kw):
    r=dict(B); r.update(kw); r["join"]=join; return q(r)
def shape(t):
    if valid(t)!="valid": return "INVALID-JSON: "+t.strip()[:200]
    if t.startswith('{"columns"'):
        o=json.loads(t); return "TABULAR cols=%s nrows=%d"%(o["columns"][3:],len(o["rows"]))
    if t.startswith('['): return "PLAIN-ARRAY nrows=%d"%len(json.loads(t))
    return t.strip()[:200]

print("\n== A. join value shapes ==")
for jv in ['null','{}','"rem"','1','true','[]','[1,2]','[null]','[[]]','[{}]','[{"object":"rem"}]','{"object":"rem","local":"rk","remote":"key"}',
           '[{"object":"rem","local":"rk","remote":"key"}, 5]','[{"object":"rem","local":"rk","remote":"key"},{}]','[{"object":"rem","local":"rk","remote":"key"}',
           '[{"object":"rem","local":"rk","remote":"key"}]x']:
    t=q('{"mode":"find","dir":"a","object":"drv","criteria":[],"limit":100,"join":%s}'%jv)
    print("join=",jv,"->",shape(t) if valid(t)=="valid" else "INVALID "+t[:150])

print("\n== B. join entry: missing / empty / wrong-type keys ==")
base={"object":"rem","local":"rk","remote":"key","fields":["i"]}
for drop in ["object","local","remote"]:
    e=dict(base); del e[drop]; print("missing",drop,"->",shape(F([e])))
    e=dict(base); e[drop]=""; print("empty",drop,"->",shape(F([e])))
    for bad in [1,None,["rem"],{"x":1},True]:
        e=dict(base); e[drop]=bad; print("type",drop,json.dumps(bad),"->",shape(F([e])))
for k,v in [("as",""),("as",1),("as",None),("as",["x"]),("type","LEFT"),("type","right"),("type","outer"),("type","full"),("type",1),("type",None),("type",""),
            ("typ","left"),("Type","left"),("feilds",["i"]),("join",[{"object":"rem","local":"rk","remote":"key"}]),("where",[{"field":"i","op":"eq","value":"1"}]),
            ("criteria",[{"field":"i","op":"eq","value":"999"}]),("local","nosuch"),("local","rk+nosuch"),("local","KEY"),("local","key"),("remote","KEY"),("remote","i"),("remote","w"),("remote","nosuch")]:
    e=dict(base); e[k]=v; print("entry %s=%s"%(k,json.dumps(v)),"->",shape(F([e])))
print("valid + invalid entry mixed ->",shape(F([base,{"object":"rem"}])))
print("valid + empty-as entry (as R2 expected col) ->",shape(F([base,{"object":"rem","local":"rk","remote":"key","as":"","fields":["g"]}])))
print("two entries no as same object ->",shape(F([base,base])))
print("dup entries distinct as ->",shape(F([dict(base,**{"as":"A"}),dict(base,**{"as":"B"})])))
print("as == other join's object name ->",shape(F([dict(base,**{"as":"x"}),dict(base,**{"as":"rem"})])))
print("join to self (driver as remote) ->",shape(F([{"object":"drv","local":"rk","remote":"key","as":"me","fields":["i"]}])))
print("join to other dir path object ../ ->",shape(F([{"object":"../b/rem","local":"rk","remote":"key"}])))
print("join object with slash ->",shape(F([{"object":"a/rem","local":"rk","remote":"key"}])))
# oversize single entry (>= MAX_LINE 65536 bytes) silently skipped?
big=dict(base); big["fields"]=["i"]+["pad%05d"%k for k in range(9000)]
print("entry > MAX_LINE (fields pad) ->",shape(F([big]))[:200])
big2=dict(base); big2["comment"]="x"*70000
print("entry > MAX_LINE (unknown key padding) ->",shape(F([big2]))[:200])
print("fields 300 valid-name dups (cap MAX_FIELDS=256) ->",shape(F([dict(base,fields=["i"]*300)]))[:120])
print("very long as (1000) ->",shape(F([dict(base,**{"as":"A"*1000})]))[:120])
print("long as 256 vs 257 differing only after 255 ->",shape(F([dict(base,**{"as":"A"*255+"1"}),dict(base,**{"as":"A"*255+"2"})]))[:200])
print("long object 300 ->",shape(F([dict(base,object="rem"+"x"*297)]))[:200])

print("\n== C. fan-out on indexed remote field (rem.g has 5 records per value) ==")
t=F([{"object":"rem","local":"g","remote":"g","as":"R","fields":["key","i"]}],fields="g")
o=json.loads(t); print("driver rows=10, remote matches per row=5 -> rows:",len(o["rows"]),"sample",o["rows"][:4])
outs=set()
for _ in range(20):
    o=json.loads(F([{"object":"rem","local":"g","remote":"g","as":"R","fields":["i"]}],fields="g",criteria=[{"field":"i","op":"eq","value":"0"}]))
    outs.add(tuple(map(tuple,o["rows"])))
print("d0 joined remote i across 20 runs (should be stable / all 5):",sorted(outs))

print("\n== D. limit/offset boundaries ==")
inner=[{"object":"rem","local":"rk","remote":"key","fields":["i"]}]
left=[{"object":"rem","local":"rk","remote":"key","type":"left","fields":["i"]}]
for jn,nm in [(inner,"inner"),(left,"left")]:
    for off,lim in [(0,1),(0,3),(0,5),(0,6),(0,10),(0,11),(3,3),(4,5),(5,5),(9,1),(10,1),(0,0),(2,0)]:
        o=json.loads(F(jn,offset=off,limit=lim,fields="i")); ks=sorted(r[0] for r in o["rows"])
        print(nm,"off",off,"lim",lim,"->",len(o["rows"]),ks)
    print(nm,"limit 1000000000 ->",shape(F(jn,limit=1000000000)))
    print(nm,"limit 2147483648 ->",shape(F(jn,limit=2147483648)))
# offset paging consistency for inner join: union of pages == full set?
allk=set(); seen=[]
for off in range(0,6,2):
    o=json.loads(F(inner,offset=off,limit=2,fields="i")); seen+= [r[0] for r in o["rows"]]
print("inner pages of 2 union:",sorted(seen),"dups" if len(seen)!=len(set(seen)) else "nodup")
# indexed driver criteria (non-scan path) + join + limit
for cr in [[{"field":"i","op":"gte","value":"0"}],[{"field":"i","op":"in","value":["0","1","2","3","4","5"]}],[{"field":"i","op":"lt","value":"6"}]]:
    for lim in [1,2,3,4]:
        o=json.loads(F(inner,criteria=cr,limit=lim,fields="i")); print("indexed",cr[0]["op"],"inner lim",lim,"->",sorted(r[0] for r in o["rows"]))

print("\n== E. number of joins ==")
for N in [1,8,9,16,32,64,128,256,512,1000,2000]:
    jn=[{"object":"rem","local":"rk","remote":"key","as":"j%d"%k,"type":"left","fields":["i"]} for k in range(N)]
    t0=time.time(); t=F(jn,limit=10,fields="i"); dt=time.time()-t0
    s=shape(t) if valid(t)=="valid" else "INVALID "+t[:100]
    if s.startswith("TABULAR"): s="TABULAR ncols=%d nrows=%d"%(len(json.loads(t)["columns"]),len(json.loads(t)["rows"]))
    print("N=%d"%N,"%.2fs"%dt,"bytes=%d"%len(t),s);
rss()
print("alive",alive())

print("\n== F. QUERY_BUFFER_MB / big output ==")
q({"mode":"create-object","dir":"a","object":"bd","splits":8,"max_key":16,"fields":["i:int","rk:varchar:16","w:varchar:4194304"],"indexes":["i"]})
q({"mode":"create-object","dir":"a","object":"br","splits":8,"max_key":16,"fields":["i:int","w:varchar:4194304"],"indexes":["i"]})
W="é"*1500  # 3000 bytes
for j in range(0,1500,500):
    q({"mode":"bulk-insert","dir":"a","object":"br","records":[{"key":"r%d"%k,"value":{"i":k,"w":W}} for k in range(j,j+500)]})
    q({"mode":"bulk-insert","dir":"a","object":"bd","records":[{"key":"d%d"%k,"value":{"i":k,"rk":"r%d"%k,"w":W}} for k in range(j,j+500)]})
# 1.2 MB records
q({"mode":"insert","dir":"a","object":"br","key":"big","value":{"i":-1,"w":"x"*1200000}})
q({"mode":"insert","dir":"a","object":"bd","key":"bigd","value":{"i":-1,"rk":"big","w":"y"*1200000}})
JB=[{"object":"br","local":"rk","remote":"key","as":"R","fields":["w"]},{"object":"br","local":"rk","remote":"key","as":"S","type":"left","fields":["w","i"]}]
def big(label,req,to=120):
    t0=time.time(); b=raw(req,timeout=to); dt=time.time()-t0
    framed=b.endswith(b"\0\n"); body=b[:-2] if framed else b
    try:
        if req.get("format")=="csv":
            s=body.decode();
            if s.startswith('{"error"'): v="error "+s.strip()
            else:
                rows=list(csv.reader(io.StringIO(s,newline=""))); w=set(len(r) for r in rows); v="csv rows=%d widths=%s endsNL=%s"%(len(rows)-1,w,s.endswith("\n"))
        else:
            o=json.loads(body); v=("error "+o["error"]) if isinstance(o,dict) and "error" in o else ("OK array/dict" if not (isinstance(o,dict) and "rows" in o) else "OK rows=%d"%len(o["rows"])) if True else ("error "+o["error"]) if isinstance(o,dict) and "error" in o else "OK rows=%d"%len(o["rows"])
    except Exception as e: v="MALFORMED (%s) tail=%r"%(type(e).__name__,body[-120:])
    print(label,"%.2fs"%dt,"bytes=%d framed=%s"%(len(b),framed),v)
for env in [None,"export QUERY_BUFFER_MB=1\n"]:
    if env: c.restart(env); print("-- restarted with",env.strip())
    for crit in [[], [{"field":"i","op":"gte","value":"0"}], [{"field":"i","op":"eq","value":"-1"}]]:
        for fmt in [None,"csv","rows"]:
            req={"mode":"find","dir":"a","object":"bd","criteria":crit,"join":JB,"fields":"w"}
            if fmt: req["format"]=fmt
            big("crit=%s fmt=%s"%(json.dumps(crit)[:40],fmt),req)
            big("  +limit 100",dict(req,limit=100))
    big("plain find bigd (no join)",{"mode":"find","dir":"a","object":"bd","criteria":[{"field":"i","op":"eq","value":"-1"}],"fields":"w"})
    big("plain get big",{"mode":"get","dir":"a","object":"bd","key":"bigd"})
    print("alive",alive())

print("\n== G. timeout_ms on large join ==")
c.restart("export QUERY_BUFFER_MB=256\n")
JT=[{"object":"br","local":"rk","remote":"key","as":"j%d"%k,"type":"left","fields":["i"]} for k in range(40)]
for tm in [1,5,20,100,0]:
    for fmt in [None,"csv"]:
        req={"mode":"find","dir":"a","object":"bd","criteria":[],"join":JT,"fields":"i","timeout_ms":tm}
        if fmt: req["format"]=fmt
        big("timeout_ms=%d fmt=%s"%(tm,fmt),req)
        req["criteria"]=[{"field":"i","op":"gte","value":"0"}]
        big("  indexed timeout_ms=%d fmt=%s"%(tm,fmt),req)
print("alive",alive())
c.stop()

print("\n== H. parse_joins_json allocation failure (daemon under 7 GiB address-space (idle daemon VmSize ~4.4 GiB) limit) ==")
wrap="/tmp/claude-1000/c12/prl.sh"
open(wrap,"w").write('#!/bin/sh\nexec prlimit --as=7516192768 -- %s "$@"\n'%c.BIN); os.chmod(wrap,0o755)
c.BIN=wrap
c.start("p4h",28534)
q({"mode":"add-dir","dir":"a"})
q({"mode":"create-object","dir":"a","object":"drv","splits":8,"max_key":32,"fields":["i:int","rk:varchar:32"],"indexes":["i"]})
q({"mode":"create-object","dir":"a","object":"rem","splits":8,"max_key":32,"fields":["i:int"],"indexes":["i"]})
q({"mode":"insert","dir":"a","object":"drv","key":"d0","value":{"i":0,"rk":"r0"}})
print("baseline",q({"mode":"find","dir":"a","object":"drv","criteria":[],"join":[{"object":"rem","local":"rk","remote":"key","type":"left"}]}))
for N in [2000,20000]:
    jn=",".join('{"object":"rem","local":"rk","remote":"key","as":"j%d"}'%k for k in range(N))
    try: b=raw('{"mode":"find","dir":"a","object":"drv","criteria":[],"join":[%s]}'%jn,timeout=60)
    except Exception as e: b=("EXC %r"%e).encode()
    print("N=%d"%N,"resp:",b[:200],"len",len(b),"daemon alive:",alive(),"exit:",c.p.poll())
    if not alive(): break
try: print("tail out.txt:",open(c.RUN+"/out.txt").read()[-600:])
except Exception: pass
c.stop()
import shutil
for d in ("p4","p4h"): shutil.rmtree("/tmp/claude-1000/c12/"+d,ignore_errors=True)
