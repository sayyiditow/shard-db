# AUD slice 12 (find+join), probe 2: auto_key remotes, typed local/remote mismatches, remote mutations
# (delete/update/stale index), OR+limit pushdown under joins (btree + bitmap), remote key column,
# order_by with join, pagination stability, schema mutations on remote, many-duplicate fan-out.
#   python3 AUD-P12-probe2.py > AUD-P12-probe2.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P12-common")
c.start("p2",28523); q,J=c.q,c.J
D="a"
def show(t,o,n=600): print("##",t); r=q(o); print("  ",r[:n].replace("\n","\\n")); return r
def mk(obj,fields,indexes=[],**kw):
    o={"mode":"create-object","dir":D,"object":obj,"splits":8,"max_key":40,"fields":fields,"indexes":indexes}; o.update(kw)
    print("create",obj,q(o).strip()[:160])
def ins(obj,k,v):
    o={"mode":"insert","dir":D,"object":obj,"value":v}
    if k is not None: o["key"]=k
    return J(o)
def rows(o):
    r=J(o)
    return r["rows"] if isinstance(r,dict) and "rows" in r else r
q({"mode":"add-dir","dir":D})

print("\n=== auto_key uuid / seq remotes ===")
mk("ru",["name:varchar:10"],[],max_key=16,auto_key="uuid")
mk("rs",["name:varchar:10"],[],max_key=8,auto_key="seq(s1)")
ru=ins("ru",None,{"name":"U-A"}); print("ru insert",ru)
rs1=ins("rs",None,{"name":"S-1"}); rs2=ins("rs",None,{"name":"S-2"}); print("rs inserts",rs1,rs2)
uk=ru.get("key"); sk=rs1.get("key")
mk("drv",["lu:varchar:40","lut:uuid","ls:varchar:20","lsi:long","li:int"],[])
cases={"d1":{"lu":uk,"lut":uk,"ls":str(sk),"lsi":int(sk),"li":int(sk)},
       "d2":{"lu":uk.upper(),"ls":"0"+str(sk)},
       "d3":{"lu":"{"+uk+"}","ls":"+"+str(sk)},
       "d4":{"lu":uk.replace("-",""),"ls":" "+str(sk)},
       "d5":{"lu":"not-a-uuid","ls":"-1"},
       "d6":{"ls":"99999999999999999999"}}
for k,v in cases.items(): print("ins",k,ins("drv",k,v))
for local in ["lu","lut"]:
    print(local,"->ru.key",rows({"mode":"find","dir":D,"object":"drv","fields":"lu","join":[{"object":"ru","local":local,"remote":"key","as":"r","type":"left","fields":["key","name"]}]}))
for local in ["ls","lsi","li"]:
    print(local,"->rs.key",rows({"mode":"find","dir":D,"object":"drv","fields":"ls","join":[{"object":"rs","local":local,"remote":"key","as":"r","type":"left","fields":["name"]}]}))
show("get rs with key '0'+sk",{"mode":"get","dir":D,"object":"rs","key":"0"+str(sk)})
show("get ru with upper key",{"mode":"get","dir":D,"object":"ru","key":uk.upper()})

print("\n=== remote 'key' column in output ===")
mk("users",["name:varchar:20","city:varchar:20","code:int"],["city","code"])
mk("orders",["uid:varchar:20","city:varchar:20","code:int","st:varchar:8","n:int"],["st","n"])
for k,v in {"u1":{"name":"Ana","city":"Berlin","code":1},"u2":{"name":"Bob","city":"Paris","code":2},"u3":{"name":"Cy","city":"Berlin","code":3}}.items(): ins("users",k,v)
for k,v in {"o1":{"uid":"u1","city":"Berlin","code":1,"st":"paid","n":1},"o2":{"uid":"u2","city":"Paris","code":2,"st":"paid","n":2},
            "o3":{"uid":"zz","city":"X","code":9,"st":"open","n":3},"o4":{"uid":"zz","city":"X","code":9,"st":"open","n":4},
            "o5":{"uid":"zz","city":"X","code":9,"st":"open","n":5},"o6":{"uid":"u3","city":"Berlin","code":3,"st":"open","n":6}}.items(): ins("orders",k,v)
show("pk join fields [key,name]",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u","fields":["key","name"]}]})
show("idx join fields [key,name]",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"city","remote":"city","as":"u","fields":["key","name"]}]})
show("csv pk join fields [key,name]",{"mode":"find","dir":D,"object":"orders","format":"csv","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u","fields":["key","name"]}]})
show("describe orders (index kinds)",{"mode":"describe-object","dir":D,"object":"orders"},400)

print("\n=== OR + inner join + limit (candidate pushdown) ===")
J1=[{"object":"users","local":"uid","remote":"key","as":"u","fields":["name"]}]
full_inner=[r[0] for r in rows({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"n","op":"gt","value":"0"}],"join":J1})]
print("oracle inner rows (scan):",sorted(full_inner))
for name,cr in [("OR btree int n",[{"or":[{"field":"n","op":"lte","value":"3"},{"field":"n","op":"gte","value":"4"}]}]),
                ("OR st varchar",[{"or":[{"field":"st","op":"eq","value":"open"},{"field":"st","op":"eq","value":"paid"}]}]),
                ("OR bare (no AND wrapper)",{"or":[{"field":"n","op":"lte","value":"3"},{"field":"n","op":"gte","value":"4"}]})]:
    for lim in [1,2,3,4,6]:
        r=rows({"mode":"find","dir":D,"object":"orders","criteria":cr,"limit":lim,"join":J1})
        got=[x[0] for x in r] if isinstance(r,list) else r
        exp=min(lim,len(full_inner))
        print(("OK" if isinstance(got,list) and len(got)==exp else "!!"),name,"lim",lim,"got",got,"exp count",exp)
    r=rows({"mode":"find","dir":D,"object":"orders","criteria":cr,"limit":2,"offset":1,"join":J1})
    print("   offset1 lim2:",[x[0] for x in r] if isinstance(r,list) else r)
print("-- same OR shape, no join, excluded keys (adjacent check):")
show("OR st lim2 excluded o3,o4",{"mode":"find","dir":D,"object":"orders","criteria":[{"or":[{"field":"st","op":"eq","value":"open"},{"field":"st","op":"eq","value":"paid"}]}],"limit":2,"excluded_keys":"o3,o4,o5","fields":"n"})
show("OR st lim2 exclude o3,o4,o5 (exclude param name)",{"mode":"find","dir":D,"object":"orders","criteria":[{"or":[{"field":"st","op":"eq","value":"open"},{"field":"st","op":"eq","value":"paid"}]}],"limit":2,"exclude":["o3","o4","o5"],"fields":"n"})

print("\n=== order_by with join ===")
show("order_by n desc + join",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"n","op":"gt","value":"0"}],"order_by":"n","order":"desc","join":J1,"fields":"n"})
show("order_by unindexed city + join",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"n","op":"gt","value":"0"}],"order_by":"city","join":J1,"fields":"city"})

print("\n=== pagination stability (offset paging) with and without join ===")
def pages(join):
    seen=[]
    for off in range(0,8):
        o={"mode":"find","dir":D,"object":"orders","criteria":[{"field":"code","op":"gt","value":"0"}],"limit":1,"offset":off,"fields":"n"}
        if join: o["join"]=[{"object":"users","local":"uid","remote":"key","as":"u","type":"left","fields":["name"]}]
        r=rows(o) if join else J(o)
        seen+= [x[0] for x in r] if join else [x["key"] for x in r]
    return seen
for t in range(3):
    a=pages(True); b=pages(False)
    print("  join pages:",a,"dups/missing:",len(a)-len(set(a)),6-len(set(a)))
    print("  plain pages:",b,"dups/missing:",len(b)-len(set(b)),6-len(set(b)))

print("\n=== remote mutations: delete / update indexed field / reinsert ===")
CJ=[{"object":"users","local":"city","remote":"city","as":"u","type":"left","fields":["key","name","city"]}]
def city_join(t):
    r=rows({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"n","op":"gt","value":"0"}],"join":CJ,"fields":"city"})
    print("  [%s]"%t,sorted([tuple(x) for x in r]) if isinstance(r,list) else r)
city_join("initial (Berlin has u1,u3)")
print("  delete u1",q({"mode":"delete","dir":D,"object":"users","key":"u1"}).strip())
city_join("after delete u1 -> Berlin rows must show Cy")
print("  update u3 city->Paris",q({"mode":"update","dir":D,"object":"users","key":"u3","value":{"city":"Paris"}}).strip())
city_join("after u3 moved to Paris -> Berlin rows null; Paris matches Bob or Cy")
print("  reinsert u1 Berlin",q({"mode":"insert","dir":D,"object":"users","key":"u1","value":{"name":"Ana2","city":"Berlin","code":1}}).strip())
city_join("after reinsert u1 -> Berlin rows Ana2")
print("  pk join after delete u2:",q({"mode":"delete","dir":D,"object":"users","key":"u2"}).strip())
print("  ",rows({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u","type":"left","fields":["name"]}],"fields":"uid"}))
print("  bulk-delete all users then idx join (index dir exists, zero records)")
print("  ",q({"mode":"bulk-delete","dir":D,"object":"users","keys":["u1","u2","u3"]}).strip()[:200])
print("  ",q({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":CJ,"fields":"city"}).strip()[:300])
print("  truncate users then idx join")
print("  ",q({"mode":"truncate","dir":D,"object":"users"}).strip()[:200])
print("  ",q({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":CJ,"fields":"city"}).strip()[:300])

print("\n=== remote mutation between two paged calls ===")
for k,v in {"u1":{"name":"Ana","city":"Berlin","code":1},"u2":{"name":"Bob","city":"Paris","code":2},"u3":{"name":"Cy","city":"Berlin","code":3}}.items(): ins("users",k,v)
P=lambda off:rows({"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"in","value":["paid","open"]}],"join":J1,"limit":1,"offset":off,"fields":"uid"})
p0=P(0); print("  page0",p0); print("  delete",p0[0][1] if p0 else None,q({"mode":"delete","dir":D,"object":"users","key":p0[0][1]}).strip() if p0 else "")
print("  page1",P(1),"(inner set shrank; offset semantics re-evaluated per call — expected, documents drift)")

print("\n=== remote schema mutations: remove-field / rename-field / remove-index ===")
for k,v in {"u1":{"name":"Ana","city":"Berlin","code":1},"u2":{"name":"Bob","city":"Paris","code":2}}.items(): ins("users",k,v)
show("remove-field users.code",{"mode":"remove-field","dir":D,"object":"users","field":"code"},200)
show("remove-field users.code (fields list form)",{"mode":"remove-field","dir":D,"object":"users","fields":["code"]},200)
show("join fields [code] after removal",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u","fields":["code"]}]})
show("join default fields after removal",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"uid","remote":"key","as":"u"}]})
show("join remote=code (removed, was indexed)",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"code","remote":"code","as":"u","fields":["name"]}]})
show("remove-index users.city",{"mode":"remove-index","dir":D,"object":"users","field":"city"},200)
show("join remote=city after remove-index",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"city","remote":"city","as":"u","fields":["name"]}]})
show("driver local = removed field? remove orders.code then join local code",{"mode":"remove-field","dir":D,"object":"orders","field":"code"},200)
show("join local=code (removed on driver)",{"mode":"find","dir":D,"object":"orders","criteria":[{"field":"st","op":"eq","value":"paid"}],"join":[{"object":"users","local":"code","remote":"key","as":"u","type":"left","fields":["name"]}]})

print("\n=== many duplicates on indexed remote field: which row wins, is it stable? ===")
mk("dup",["g:varchar:8","name:varchar:10"],["g"],splits=64)
for i in range(60): ins("dup","k%02d"%i,{"g":"same","name":"n%02d"%i})
mk("dd",["g:varchar:8"],[])
ins("dd","x",{"g":"same"})
won={}
for i in range(40):
    r=rows({"mode":"find","dir":D,"object":"dd","criteria":[{"field":"g","op":"eq","value":"same"}],"join":[{"object":"dup","local":"g","remote":"g","as":"d","fields":["name"]}]})
    nm=r[0][-1] if isinstance(r,list) and r else str(r)
    won[nm]=won.get(nm,0)+1
print("  winners over 40 identical queries:",won,"(rows per driver:",len(r) if isinstance(r,list) else r,")")

print("\n=== typed mismatches on indexed remote ===")
mk("rem",["vc:varchar:8","iv:int","dv:double","dt:date","ts:timestamp","ip:ipv4","uu:uuid"],["vc","iv","dv","dt","ts","ip","uu"])
ins("rem","r1",{"vc":"42","iv":42,"dv":42.0,"dt":20240101,"ts":1700000000000,"ip":"10.0.0.1","uu":"7fffffff-0000-0000-0000-000000000001"})
mk("loc",["vc:varchar:12","iv:int","dv:double","dts:varchar:12","ipv:varchar:20","uuv:varchar:40","lng:long"],[])
ins("loc","a",{"vc":"042","iv":42,"dv":42.0,"dts":"2024-01-01","ipv":"10.0.0.1","uuv":"7FFFFFFF-0000-0000-0000-000000000001","lng":42})
ins("loc","b",{"vc":"42.0","iv":42,"dv":42.5,"dts":"20240101","ipv":"010.0.0.1","uuv":"7fffffff-0000-0000-0000-000000000001","lng":4294967338})
for local,remote in [("vc","iv"),("iv","vc"),("dv","iv"),("iv","dv"),("vc","dv"),("dts","dt"),("ipv","ip"),("uuv","uu"),("lng","iv"),("iv","ts")]:
    r=rows({"mode":"find","dir":D,"object":"loc","criteria":[{"field":"iv","op":"gt","value":"0"}],"fields":local,"join":[{"object":"rem","local":local,"remote":remote,"as":"r","type":"left","fields":[remote]}]})
    print("  %s->%s:"%(local,remote),sorted([tuple(map(str,x)) for x in r]) if isinstance(r,list) else r)
show("find rem iv eq '042' (driver criteria comparison baseline)",{"mode":"find","dir":D,"object":"rem","criteria":[{"field":"iv","op":"eq","value":"042"}],"fields":"iv"})
show("find rem iv eq 4294967338 (overflow baseline)",{"mode":"find","dir":D,"object":"rem","criteria":[{"field":"iv","op":"eq","value":"4294967338"}],"fields":"iv"})

c.stop()
import shutil; shutil.rmtree(c.RUN,ignore_errors=True)
