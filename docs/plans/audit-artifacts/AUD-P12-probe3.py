# AUD slice 12 (find+join), probe 3: value rendering + output formats.
# Every field type on driver and remote side, rendered via join JSON {columns,rows} and join CSV (custom delimiters),
# compared against plain get (JSON) and plain find format:csv on the same records. Also format dict/rows/unknown,
# cursor/total/order_by/fields with join, join on count/aggregate/fetch/get, header escaping of weird names.
#   python3 AUD-P12-probe3.py > AUD-P12-probe3.out
import sys,os,json,csv,io; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P12-common"); from decimal import Decimal
c.start("p3",28531); q,J,raw=c.q,c.J,c.raw
F=["i:int","l:long","s:short","b:byte","f:float","d:double","n:numeric:10,2","c:currency","bo:bool","dt:date",
   "dtt:datetime","dms:datetimems","tm:time","ts:timestamp","u:uuid","ip4:ipv4","ip6:ipv6","e:enum(red,green,blue)","v:varchar:200"]
q({"mode":"add-dir","dir":"a"})
print("create drv",q({"mode":"create-object","dir":"a","object":"drv","splits":8,"max_key":64,"fields":F+["rk:varchar:64"],"indexes":["i"]}))
print("create rem",q({"mode":"create-object","dir":"a","object":"rem","splits":8,"max_key":64,"fields":F,"indexes":["i","v","u"]}))
VALS=[
 {"i":-2147483648,"l":-9223372036854775808,"s":-32768,"b":-128,"f":1.5,"d":-0.0,"n":"-12345678.99","c":"922337203685477.5807","bo":True,
  "dt":"19000101","dtt":"2024-02-29T23:59:59","dms":"2024-02-29T23:59:59.999","tm":"23:59:59","ts":-1,"u":"00000000-0000-0000-0000-000000000001",
  "ip4":"255.255.255.255","ip6":"::1","e":"red","v":"plain"},
 {"i":2147483647,"l":9223372036854775807,"s":32767,"b":127,"f":3.4028234663852886e38,"d":1e-300,"n":"0.01","c":"-0.0001","bo":False,
  "dt":"20991231","dtt":"1970-01-01T00:00:00","dms":"1970-01-01T00:00:00.000","tm":"00:00:00","ts":253402300799000,"u":"ffffffff-ffff-ffff-ffff-ffffffffffff",
  "ip4":"0.0.0.0","ip6":"2001:db8::ff00:42:8329","e":"blue","v":"q\"uote,comma\nnl\\bs\ttab|pipe\r\u0001\u001f\u007f\u00e9\u65e5\U0001F600 end"},
 {"i":0,"v":""},  # mostly NULL
 {"i":7,"d":1e308,"f":-1e-45,"v":"   lead/trail   ","e":"green"},
]
VALS[3]["n"]="99999999.99"
recs={}
for idx,v in enumerate(VALS):
    rk="r%d"%idx
    rv=dict(v); recs[rk]=rv
    print("ins rem",rk,q({"mode":"insert","dir":"a","object":"rem","key":rk,"value":rv}))
    dv=dict(v); dv["rk"]=rk
    print("ins drv d%d"%idx,q({"mode":"insert","dir":"a","object":"drv","key":"d%d"%idx,"value":dv}))
# keys with weird chars
WK=["k,comma","k\"q","k\nnl","k\\bs","k\u00e9\U0001F600","k|pipe","k\ttab"]
for k in WK:
    print("ins rem weird",repr(k),q({"mode":"insert","dir":"a","object":"rem","key":k,"value":{"i":42,"v":"w"}}))
    print("ins drv weird",repr(k),q({"mode":"insert","dir":"a","object":"drv","key":"D"+k,"value":{"i":43,"rk":k,"v":"wd"}}))

def get(o,k): return J({"mode":"get","dir":"a","object":o,"key":k})
print("\n== 1. JSON join vs get, driver+remote all types (key join) ==")
r=J({"mode":"find","dir":"a","object":"drv","criteria":[],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["key"]+[x.split(":")[0] for x in F]}],"limit":100})
if isinstance(r,str): print("BAD",r)
else:
    cols=r["columns"]; print("ncols",len(cols),"nrows",len(r["rows"])); print("cols",cols)
    widths=set(len(x) for x in r["rows"]); print("row widths",widths, "OK" if widths=={len(cols)} else "MISMATCH")
    mism=0
    for row in r["rows"]:
        d=dict(zip(cols,row)); dk=d["drv.key"]; g=get("drv",dk)
        for fn in [x.split(":")[0] for x in F]+["rk"]:
            jv=d.get("drv."+fn); gv=g.get(fn) if isinstance(g,dict) else "GETERR"
            if jv!=gv: mism+=1; print("  DRV MISMATCH",repr(dk),fn,"join=",repr(jv),"get=",repr(gv))
        rk=g.get("rk") if isinstance(g,dict) else None
        rg=get("rem",rk) if rk is not None else None
        if not isinstance(rg,dict): continue
        if d.get("R.key")!=rk: mism+=1; print("  RKEY MISMATCH",repr(d.get("R.key")),repr(rk))
        for fn in [x.split(":")[0] for x in F]:
            jv=d.get("R."+fn); gv=rg.get(fn)
            if jv!=gv: mism+=1; print("  REM MISMATCH",repr(rk),fn,"join=",repr(jv),"get=",repr(gv))
    print("mismatches",mism)
# raw text check of number formatting for d0/d1
print("raw join row text (d1):",q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"2147483647"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["f","d","n","c","l"]}]})[:600])
print("raw get text (d1):",q({"mode":"get","dir":"a","object":"drv","key":"d1"})[:600])
print("raw find text (d1):",q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"2147483647"}],"fields":"f,d,n,c,l"})[:600])
print("raw join (d3):",q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"7"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["f","d","n"]}]})[:600])
print("raw get (d3):",q({"mode":"get","dir":"a","object":"drv","key":"d3"})[:600])

print("\n== 2. CSV join vs plain find CSV, delimiters ==")
for delim in [None,"|","\t","\\t",";"]:
    req={"mode":"find","dir":"a","object":"drv","criteria":[],"format":"csv","join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":[x.split(":")[0] for x in F]}],"limit":100}
    base={"mode":"find","dir":"a","object":"drv","criteria":[],"format":"csv","limit":100}
    rem={"mode":"find","dir":"a","object":"rem","criteria":[],"format":"csv","limit":100}
    if delim is not None: req["delimiter"]=delim; base["delimiter"]=delim; rem["delimiter"]=delim
    t=q(req); tb=q(base); tr=q(rem)
    dch={None:",","\\t":"\t"}.get(delim,delim)
    try:
        rows=list(csv.reader(io.StringIO(t,newline=""),delimiter=dch)); brows=list(csv.reader(io.StringIO(tb,newline=""),delimiter=dch)); rrows=list(csv.reader(io.StringIO(tr,newline=""),delimiter=dch))
    except Exception as e: print("delim",repr(delim),"CSV PARSE FAIL",e,repr(t[:300])); continue
    hdr=rows[0]; widths=set(len(x) for x in rows); print("delim",repr(delim),"hdr",hdr[:3],"...","nrows",len(rows)-1,"widths",widths)
    bmap={r[0]:r for r in brows[1:]}; bh=brows[0]; rmap={r[0]:r for r in rrows[1:]}; rh=rrows[0]
    mm=0
    for row in rows[1:]:
        d=dict(zip(hdr,row)); k=d.get("drv.key"); b=bmap.get(k)
        if b is None: mm+=1; print("  no plain row for",repr(k)); continue
        bd=dict(zip(bh,b))
        for col in bh:
            if col=="key": continue
            if d.get("drv."+col)!=bd.get(col): mm+=1; print("  DRV CSV MISMATCH",repr(k),col,repr(d.get("drv."+col)),repr(bd.get(col)))
        rk=bd.get("rk"); rr=rmap.get(rk)
        if rr is None: continue
        rd=dict(zip(rh,rr))
        for col in rh:
            if col=="key": continue
            if d.get("R."+col)!=rd.get(col): mm+=1; print("  REM CSV MISMATCH",repr(rk),col,repr(d.get("R."+col)),repr(rd.get(col)))
    print("  csv mismatches",mm)
print("raw csv d1 row:",repr(q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"2147483647"}],"format":"csv","join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["v","f","bo"]}]})))
print("raw csv d2 (NULLs + empty varchar):",repr(q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"format":"csv","fields":"v,d","join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["v","d"]}]})))
print("raw csv plain d2:",repr(q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"format":"csv","fields":"v,d"})))
print("raw json d2:",q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"fields":"v,d","join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["v","d"]}]}))
for dl in ["","ab","\\n","\n","\"","\r","\u00e9",",",None]:
    rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"format":"csv","fields":"v","delimiter":dl,"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["v"]}]}
    print("delimiter",repr(dl),"->",repr(q(rq))[:200], "| plain:",repr(q({k:v for k,v in rq.items() if k!="join"}))[:120])
print("delimiter 5 (number):",repr(q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"format":"csv","delimiter":5,"join":[{"object":"rem","local":"rk","remote":"key","fields":["v"]}]}))[:200])
print("delimiter without csv:",repr(q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"0"}],"delimiter":"|","join":[{"object":"rem","local":"rk","remote":"key","fields":["v"]}]}))[:200])

print("\n== 3. weird keys (driver + remote key column) ==")
r=J({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"43"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["key","i"]}]})
print("json:",r if isinstance(r,str) else sorted(map(tuple,r["rows"])))
t=q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"43"}],"format":"csv","join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["key","i"]}]})
rows=list(csv.reader(io.StringIO(t,newline=""))); print("csv rows parsed:",rows); print("csv raw:",repr(t))

print("\n== 4. formats with join ==")
JN=[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["i"]}]
base={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"7"}],"join":JN}
for fmt in ["dict","rows","json","array","xml","CSV",""," csv",None]:
    rq=dict(base); rq["format"]=fmt; print("format",repr(fmt),"->",q(rq)[:200])
print("format 1 ->",q(dict(base,format=1))[:200])
print("no format ->",q(base)[:200])

print("\n== 5. cursor / total / order_by / fields / offset / limit with join ==")
for extra in [{"cursor":None},{"cursor":{}},{"cursor":"abc"},{"total":True},{"total":True,"format":"csv"},{"total":True,"limit":1},
              {"order_by":"i"},{"order_by":"i","order":"desc"},{"order_by":"i","limit":2},{"order_by":"nosuch"},{"order":"desc"},
              {"fields":"i"},{"fields":["i","v"]},{"fields":"nosuch"},{"fields":"key"},{"fields":"i,i"},{"fields":[]},{"fields":""},
              {"offset":1,"limit":1},{"limit":0},{"offset":1000},{"limit":-1},{"limit":"2"}]:
    rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"gte","value":"0"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":["i"]}]}
    rq.update(extra); print(json.dumps(extra),"->",q(rq)[:300])
print("order_by i desc w/o join (reference):",q({"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"gte","value":"0"}],"order_by":"i","order":"desc","fields":"i"})[:300])

print("\n== 6. join on other modes ==")
J1=[{"object":"rem","local":"rk","remote":"key","as":"R"}]
for m in [{"mode":"count","criteria":[]},{"mode":"aggregate","aggregates":[{"fn":"count","alias":"n"}]},{"mode":"fetch"},{"mode":"get","key":"d0"},
          {"mode":"get","keys":["d0","d1"]},{"mode":"exists","key":"d0"},{"mode":"keys"},{"mode":"bulk-delete","criteria":[{"field":"i","op":"eq","value":"999"}]},
          {"mode":"explain","criteria":[]},{"mode":"find","criteria":[],"explain":True}]:
    rq={"dir":"a","object":"drv"}; rq.update(m); rq["join"]=J1; print(m["mode"],json.dumps({k:v for k,v in m.items() if k!="mode"}),"->",q(rq)[:200])
print("find w/o criteria w/ join ->",q({"mode":"find","dir":"a","object":"drv","join":J1,"limit":1})[:200])

print("\n== 7. header escaping: weird as / field names ==")
for asn in ["a\"b","a\\b","a,b","a\nb","a|b","\u00e9","x"*300,""," ","drv","R.x","key"]:
    rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"7"}],"join":[{"object":"rem","local":"rk","remote":"key","as":asn,"fields":["i"]}]}
    t=q(rq);
    try: json.loads(t); ok="valid-json"
    except Exception: ok="INVALID-JSON"
    tc=q(dict(rq,format="csv",delimiter="|"))
    print("as",repr(asn)[:40],ok,repr(t)[:160]," | csv:",repr(tc)[:160])
# remote field projections: weird strings
for fl in [["i\"x"],["key","key"],["i","i"],["KEY"],["key"],[1,2],"i",["i",None],["i\\u0041"],["  i"],["v+i"],{"a":"i"}]:
    rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"7"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","fields":fl}]}
    t=q(rq)
    try: json.loads(t); ok="valid-json"
    except Exception: ok="INVALID-JSON"
    print("fields",json.dumps(fl),ok,t[:220])

print("\n== 8. empty result shapes ==")
for fmt in [None,"csv","rows"]:
    for typ in ["inner","left"]:
        rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"123456"}],"join":[{"object":"rem","local":"rk","remote":"key","as":"R","type":typ,"fields":["i"]}]}
        if fmt: rq["format"]=fmt
        print("empty driver",fmt,typ,"->",repr(q(rq)))
    rq={"mode":"find","dir":"a","object":"drv","criteria":[{"field":"i","op":"eq","value":"7"}],"join":[{"object":"rem","local":"v","remote":"key","as":"R","fields":["i"]}]}
    if fmt: rq["format"]=fmt
    print("inner-all-dropped",fmt,"->",repr(q(rq)))
    rq["join"][0]["type"]="left"; print("left-null",fmt,"->",repr(q(rq)))

print("\n== 9. column order stability / column count vs row width over many variants ==")
bad=0
for fl in [None,["i"],["v","i","key"],["key"]]:
    for dfl in [None,"v","i,v,rk"]:
        for fmt in [None,"rows","csv"]:
            jn={"object":"rem","local":"rk","remote":"key","as":"R"}
            if fl is not None: jn["fields"]=fl
            rq={"mode":"find","dir":"a","object":"drv","criteria":[],"join":[jn,{"object":"rem","local":"rk","remote":"key","as":"S","type":"left","fields":["e"]}],"limit":50}
            if dfl: rq["fields"]=dfl
            if fmt: rq["format"]=fmt
            outs=[q(rq) for _ in range(3)]
            if len(set(outs))!=1: bad+=1; print("UNSTABLE",fl,dfl,fmt)
            t=outs[0]
            if fmt=="csv":
                rows=list(csv.reader(io.StringIO(t,newline=""))); w=set(len(x) for x in rows)
                if len(w)!=1: bad+=1; print("CSV WIDTH",fl,dfl,w)
            else:
                try:
                    o=json.loads(t); w=set(len(x) for x in o["rows"])
                    if w and w!={len(o["columns"])}: bad+=1; print("WIDTH",fl,dfl,fmt,len(o["columns"]),w)
                except Exception as e: bad+=1; print("PARSE",fl,dfl,fmt,t[:200])
print("variant issues",bad)
c.stop()
import shutil; shutil.rmtree("/tmp/claude-1000/c12/p3",ignore_errors=True)
