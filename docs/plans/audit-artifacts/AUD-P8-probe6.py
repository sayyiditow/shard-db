# AUD Phase 3 slice 8, probe 6: multi-field order_by vs model, count+excludedKeys, misc params.
#   python3 AUD-P8-probe6.py > AUD-P8-probe6.out
import os,json
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P8-probe1.py")).read()
src=src.split("cases=[]")[0].replace("/s8/p1/","/s8/p6/").replace("PORT=48431","PORT=28436")
exec(src)
def find(o,**kw):
    r={"mode":"find","dir":"a","object":o,"criteria":[]}; r.update(kw); return J(r)
# multi-field buffered sort vs model (ties broken by nothing -> compare only the (a,b) tuples sequence)
def tup(r,fs): return [tuple(x["value"].get(f) for f in fs) for x in r]
def keyfn(fs,dirs):
    def kf(v):
        out=[]
        for f,d in zip(fs,dirs):
            x=v.get(f)
            out.append((x is None, x if x is not None else 0))
        return out
    return kf
for fs,dirs,spec in[(["e","n"],["asc","desc"],["e:asc","n:desc"]),(["n","s"],["asc","asc"],["n","s"]),(["s","n"],["desc","desc"],["s:desc","n:desc"])]:
    r=find("nx",order_by=spec,limit=1000)
    if not isinstance(r,list): print("MULTI",spec,str(r)[:100]); continue
    t=tup(r,fs)
    # check monotone per spec, NULL last asc / first desc
    def cmpt(a,b):
        for i,(x,y) in enumerate(zip(a,b)):
            if x==y: continue
            d=dirs[i]
            if x is None: return -1 if d=="desc" else 1
            if y is None: return 1 if d=="desc" else -1
            if fs[i]=="e": x,y=["red","green","blue"].index(x),["red","green","blue"].index(y)
            c=-1 if x<y else 1
            return c if d=="asc" else -c
        return 0
    viol=sum(1 for a,b in zip(t,t[1:]) if cmpt(a,b)>0)
    print("MULTI order_by",spec,"rows",len(r),"order violations",viol)
# count + excludedKeys / limit / offset
print("count excludedKeys:",q({"mode":"count","dir":"a","object":"nx","criteria":[],"excludedKeys":"k000,k001"}),"find:",len(find("nx",excludedKeys="k000,k001",limit=1000)))
print("count crit+excludedKeys:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"gt","value":"0"}],"excludedKeys":"k000,k001,k002,k003,k004,k005,k006,k007,k008,k009"}),"find:",len(find("nx",criteria=[{"field":"n","op":"gt","value":"0"}],excludedKeys="k000,k001,k002,k003,k004,k005,k006,k007,k008,k009",limit=1000)),"no-excl:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"gt","value":"0"}]}))
print("excludedKeys bad:",str(find("nx",excludedKeys="a\\u0000b",limit=2))[:100],str(find("nx",excludedKeys=5,limit=2))[:100],str(find("nx",excludedKeys=[1,2],limit=2))[:100])
# unknown dir/object, empty object
print("unknown object:",q({"mode":"find","dir":"a","object":"zz","criteria":[]}),q({"mode":"count","dir":"zz","object":"zz","criteria":[]}))
q({"mode":"create-object","dir":"a","object":"em","splits":8,"max_key":8,"fields":["n:int"]})
print("empty object find/count/ordered/cursor:",q({"mode":"find","dir":"a","object":"em","criteria":[]}),q({"mode":"count","dir":"a","object":"em","criteria":[]}),q({"mode":"find","dir":"a","object":"em","criteria":[],"order_by":"n"}),q({"mode":"find","dir":"a","object":"em","criteria":[],"order_by":"n","cursor":None,"total":True}))
print("criteria object form:",q({"mode":"count","dir":"a","object":"nx","criteria":{"field":"n","op":"eq","value":"0"}}),"criteria string:",q({"mode":"count","dir":"a","object":"nx","criteria":"n=0"}),"criteria null:",q({"mode":"count","dir":"a","object":"nx","criteria":None}))
print("op aliases:",[q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":o,"value":"0"}]}).strip() for o in("eq","equal","EQ","Eq","=","==","neq","not_equal","less","greater_eq","gt ")])
print("field case:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"N","op":"eq","value":"0"}]}).strip(),q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"key","op":"eq","value":"k000"}]}).strip(),q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"key","op":"starts","value":"k00"}]}).strip())
# value/value2 types
print("between missing value2:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"between","value":"1"}]}).strip()[:100])
print("in set sizes:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"in","value":",".join(str(i) for i in range(20000))}]}).strip()[:100])
print("in w/ spaces:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"in","value":"0, 1"}]}).strip()[:100],q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"s","op":"in","value":"alpha, beta"}]}).strip()[:100],q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"s","op":"in","value":"alpha,beta"}]}).strip()[:100])
print("in comma-in-value impossible?",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"s","op":"in","value":"a\\,b"}]}).strip()[:100])
print("deep nest 17:",q({"mode":"count","dir":"a","object":"nx","criteria":[json.loads('{"or":['*17+'{"field":"n","op":"eq","value":"0"}'+']}'*17)]}).strip()[:100])
print("deep nest 16:",q({"mode":"count","dir":"a","object":"nx","criteria":[json.loads('{"or":['*16+'{"field":"n","op":"eq","value":"0"}'+']}'*16)]}).strip()[:100])
print("many leaves 400:",q({"mode":"count","dir":"a","object":"nx","criteria":[{"field":"n","op":"gte","value":"-2147483648"}]*400}).strip()[:100])
print("timeout_ms=1 on find:",q({"mode":"find","dir":"a","object":"nx","criteria":[{"field":"s","op":"regex","value":"a.*b.*c"}],"timeout_ms":1})[:100])
p.terminate(); p.wait(20)
