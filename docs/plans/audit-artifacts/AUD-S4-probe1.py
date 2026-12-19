# Boundary-value matrix: for every indexable scalar type, the same boundary records live in an indexed object and an
# unindexed twin; every operator must return the same key set on both (differential), and ordered cursor walks must
# agree with the buffered sort. Any difference is an index/planner bug.
import sys,json,itertools; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
T={ # type: (spec, values)
 "int":("int",[-2147483648,-1,0,1,2147483647]),
 "short":("short",[-32768,-1,0,1,32767]),
 "long":("long",[-9223372036854775808,-1,0,1,9223372036854775807]),
 "float":("float",[-3.4028235e38,-1.5,-0.0,0.0,1.5,3.4028235e38]),
 "double":("double",[-1.7976931348623157e308,-1.0,-0.0,0.0,5e-324,1.7976931348623157e308]),
 "bool":("bool",[True,False]),
 "byte":("byte",[0,1,127,128,255]),
 "date":("date",["00010101","19700101","20240229","99991231"]),
 "datetime":("datetime",["00010101000000","19700101000000","20240229120000","99991231235959"]),
 "datetimems":("datetimems",["00010101000000000","20240229120000500","99991231235959999"]),
 "time":("time",["00:00:00","00:00:01","12:00:00","23:59:59"]),
 "timestamp":("timestamp",[0,-1,1700000000000,9223372036854775807]),
 "uuid":("uuid",["00000000-0000-0000-0000-000000000000","00000000-0000-0000-0000-000000000001","7fffffff-ffff-ffff-ffff-ffffffffffff","80000000-0000-0000-0000-000000000000","ffffffff-ffff-ffff-ffff-ffffffffffff"]),
 "ipv4":("ipv4",["0.0.0.0","0.0.0.1","127.0.0.1","128.0.0.0","255.255.255.255"]),
 "ipv6":("ipv6",["::","::1","8000::","ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"]),
 "numeric":("numeric:10,2",["-99999999.99","-0.01","0","0.01","99999999.99"]),
 "currency":("currency",["-922337203685477.5808","-0.0001","0","0.0001","922337203685477.5807"]),
 "enum":("enum(a,b,c)",["a","b","c"]),
 "varchar":("varchar:20",["","a","A","ab","abc","z"*20,"é","b"]),
}
OPS=["eq","neq","lt","lte","gt","gte"]
import ipaddress,uuid as _uuid
def skey(name,v):
    if name in("ipv4","ipv6"): return int(ipaddress.ip_address(v))
    if name=="uuid": return _uuid.UUID(v).int
    if name in("numeric","currency"): return Decimal(v)
    if name=="varchar": return v.encode()
    if name=="enum": return "abc".index(v)
    if name=="bool": return int(bool(v))
    return v
def oracle(name,vs,op,arg):
    out=[]
    for i,v in enumerate(vs):
        k=skey(name,v)
        if op=="between": lo,hi=skey(name,arg[0]),skey(name,arg[1]); ok=lo<=k<=hi
        elif op=="in": ok=any(k==skey(name,a) for a in arg)
        elif op=="not_in": ok=all(k!=skey(name,a) for a in arg)
        else:
            a=skey(name,arg); ok={"eq":k==a,"neq":k!=a,"lt":k<a,"lte":k<=a,"gt":k>a,"gte":k>=a}[op]
        if ok: out+=["v%d"%i,"w%d"%i]
    return sorted(out)
def keys(r):
    if isinstance(r,dict) or not isinstance(r,list): return r if not isinstance(r,Decimal) else str(r)
    return sorted(x["key"] for x in r)
def vals(r):
    if isinstance(r,dict) and "rows" in r: r=r["rows"]
    return [x["value"].get("f") for x in r] if isinstance(r,list) else r
def q1(obj,crit,extra=None):
    m={"mode":"find","dir":"default","object":obj,"criteria":crit,"limit":5000}
    if extra: m.update(extra)
    return J(m)
start("s5",28770)
bad=0; checks=0
try:
    for name,(spec,vs) in T.items():
        idxs=["f"]+(["f:bitmap"] if name in("bool","enum","byte") else [])
        for tag,ix in (("btree",["f"]),)+((("bitmap",["f:bitmap"]),) if name in("bool","enum") else ()):
            a="ix_"+name+"_"+tag; b="sc_"+name+"_"+tag
            for o,idx in ((a,ix),(b,[])):
                r=J({"mode":"create-object","dir":"default","object":o,"splits":8,"max_key":16,"fields":["f:%s"%spec,"g:int"],"indexes":idx})
                if isinstance(r,dict) and "error" in r: print("CREATE FAIL",o,r); 
            recs={}
            for i,v in enumerate(vs):
                recs["v%d"%i]={"f":v,"g":i}
                recs["w%d"%i]={"f":v,"g":100+i}   # duplicates
            recs["nul"]={"g":999}  # NULL f
            for o in (a,b):
                r=J({"mode":"bulk-insert","dir":"default","object":o,"records":recs})
                if not(isinstance(r,dict) and r.get("inserted")==len(recs)): print("LOAD FAIL",o,str(r)[:150]); 
            probes=list(vs)
            for v in probes:
                for op in OPS:
                    c=[{"field":"f","op":op,"value":v}]
                    ra,rb=keys(q1(a,c)),keys(q1(b,c)); checks+=1; ro=oracle(name,vs,op,v)
                    if ra!=ro or rb!=ro: bad+=1; print("WRONG %-10s %-6s %-6s v=%r %s%s\n   want=%s\n   ix=%s\n   sc=%s"%(name,tag,op,v,"IX " if ra!=ro else "","SC" if rb!=ro else "",ro,str(ra)[:160],str(rb)[:160]))
                c=[{"field":"f","op":"in","value":vs[:3]}]; ra,rb=keys(q1(a,c)),keys(q1(b,c)); checks+=1; ro=oracle(name,vs,"in",vs[:3])
                if ra!=ro or rb!=ro: bad+=1; print("DIFF %s %s in\n   ix=%s\n   sc=%s"%(name,tag,str(ra)[:160],str(rb)[:160]))
                c=[{"field":"f","op":"not_in","value":vs[:2]}]; ra,rb=keys(q1(a,c)),keys(q1(b,c)); checks+=1; ro=oracle(name,vs,"not_in",vs[:2])
                if ra!=ro or rb!=ro: bad+=1; print("DIFF %s %s not_in\n   ix=%s\n   sc=%s"%(name,tag,str(ra)[:160],str(rb)[:160]))
                break
            for lo,hi in itertools.combinations(range(len(vs)),2):
                c=[{"field":"f","op":"between","value":[vs[lo],vs[hi]]}]
                ra,rb=keys(q1(a,c)),keys(q1(b,c)); checks+=1; ro=oracle(name,vs,"between",[vs[lo],vs[hi]])
                if ra!=ro or rb!=ro: bad+=1; print("WRONG %-10s %-6s between %r..%r %s%s\n   want=%s\n   ix=%s\n   sc=%s"%(name,tag,vs[lo],vs[hi],"IX " if ra!=ro else "","SC" if rb!=ro else "",ro,str(ra)[:160],str(rb)[:160]))
            for c in ([{"field":"f","op":"exists"}],[{"field":"f","op":"not_exists"}]):
                ra,rb=keys(q1(a,c)),keys(q1(b,c)); checks+=1
                if ra!=rb: bad+=1; print("DIFF %s %s %s\n   ix=%s\n   sc=%s"%(name,tag,c[0]["op"],str(ra)[:160],str(rb)[:160]))
            for d in (("asc","desc") if name not in("bool","enum") else ()):
                ra=q1(a,[{"field":"f","op":"exists"}],{"order_by":"f:"+d,"cursor":None,"limit":5000})
                rb=q1(b,[{"field":"f","op":"exists"}],{"order_by":"f:"+d,"limit":5000})
                va,vb=vals(ra),vals(rb); checks+=1
                if va!=vb: bad+=1; print("ORDER DIFF %s %s %s\n   ix=%s\n   sc=%s"%(name,tag,d,str(va)[:200],str(vb)[:200]))
            for o in (a,b): J({"mode":"drop-object","dir":"default","object":o})
    print("checks=%d diffs=%d"%(checks,bad))
finally: stop()
