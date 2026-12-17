# AUD slice 10 (cursor pagination), probe 2: request/token validation, option combinations, mutation between pages.
#   python3 AUD-P10-probe2.py > AUD-P10-probe2.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P10-common")
c.start("p2",28212); q,J=c.q,c.J
F=["n:int","h:int","g:varchar:12","s:varchar:40","m:numeric:10,2","dt:date","e:enum(a,b,c)","b:bool","x:int"]
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":16,"fields":F,"indexes":["n","h","g","s","m","dt","n+h","h+n","e:bitmap","b:bitmap"]}))
recs=[]
for i in range(60):
    v={"h":i%3,"g":"g%d"%(i%5),"s":"s\"q\\%02d é"%(i%7),"m":"%d.%02d"%(i%9,i%100),"dt":20200101+(i%5),"e":["a","b","c"][i%3],"b":bool(i%2),"x":i}
    if i%6: v["n"]=i%10
    recs.append({"key":"k%03d"%i,"value":v})
print(q({"mode":"bulk-insert","dir":"a","object":"t","records":recs})[:60])
def f(**kw):
    r={"mode":"find","dir":"a","object":"t","criteria":[]}; r.update(kw); return J(r)
def show(tag,r):
    s=json.dumps(r,default=str) if not isinstance(r,str) else r
    print("%-52s %s"%(tag,s[:230]))
base=dict(order_by="n",limit=5)
r=f(**base,cursor=None); show("page1 n",r); cur=r.get("cursor") if isinstance(r,dict) else None
# 1. token shape / content tampering
for tag,tok in [("string","abc"),("number",5),("array",[1,2]),("true",True),("empty obj",{}),
    ("no key",{k:v for k,v in cur.items() if k!="key"}),("no n",{k:v for k,v in cur.items() if k!="n"}),
    ("no tiers",{k:v for k,v in cur.items() if k!="tiers"}),
    ("tiers []",{**cur,"tiers":[]}),("tiers [2]",{**cur,"tiers":[2]}),("tiers [-1]",{**cur,"tiers":[-1]}),("tiers ['x']",{**cur,"tiers":["x"]}),("tiers [0,0]",{**cur,"tiers":[0,0]}),("tiers 1 (not array)",{**cur,"tiers":1}),
    ("n unparseable",{**cur,"n":"abc"}),("n float",{**cur,"n":"1.5"}),("n huge",{**cur,"n":"99999999999999999999"}),("n number type",{**cur,"n":3}),("n null",{**cur,"n":None}),("n obj",{**cur,"n":{}}),
    ("key unknown",{**cur,"key":"nope"}),("key empty",{**cur,"key":""}),("key number",{**cur,"key":5}),("key null",{**cur,"key":None}),("key too long",{**cur,"key":"k"*5000}),
    ("extra field",{**cur,"zzz":1}),("wrong field name",{"h":"1","key":cur["key"],"tiers":[0]}),
    ("tiers=1 resume at null",{"n":"","tiers":[1],"key":"k000"}),("tiers=0 with n empty",{"n":"","tiers":[0],"key":"k000"})]:
    show("tok "+tag,f(**base,cursor=tok))
# 2. same token against different order_by / direction / limit
show("tok n used with order_by h",f(order_by="h",limit=5,cursor=cur))
show("tok n used with desc",f(order_by="n",order="desc",limit=5,cursor=cur))
show("tok n used with composite n,h",f(order_by=["n","h"],limit=5,cursor=cur))
show("tok n used w/ different criteria",f(order_by="n",limit=5,criteria=[{"field":"h","op":"eq","value":"1"}],cursor=cur))
# 3. cursor request rules
show("cursor, order_by missing",f(limit=5,cursor=None))
show("cursor, order_by non-indexed (x)",f(order_by="x",limit=5,cursor=None))
show("cursor, order_by bitmap-only (e)",f(order_by="e",limit=5,cursor=None))
show("cursor, order_by bitmap-only (b)",f(order_by="b",limit=5,cursor=None))
show("cursor, order_by key",f(order_by="key",limit=5,cursor=None))
show("cursor, order_by unknown",f(order_by="zz",limit=5,cursor=None))
show("cursor, composite exact n,h",f(order_by=["n","h"],limit=5,cursor=None))
show("cursor, composite CSV 'n,h'",f(order_by="n,h",limit=5,cursor=None))
show("cursor, composite h,n",f(order_by=["h","n"],limit=5,cursor=None))
show("cursor, composite varchar non-final g,n",f(order_by=["g","n"],limit=5,cursor=None))
show("cursor, composite w/o index n,dt",f(order_by=["n","dt"],limit=5,cursor=None))
show("cursor, 5 fields",f(order_by=["n","h","g","s","m"],limit=5,cursor=None))
show("cursor, mixed dirs n:asc,h:desc",f(order_by=["n:asc","h:desc"],limit=5,cursor=None))
show("cursor, per-field same dir n:desc,h:desc",f(order_by=["n:desc","h:desc"],limit=5,cursor=None))
show("cursor, order_by n:desc + order asc",f(order_by="n:desc",order="asc",limit=5,cursor=None))
show("cursor + offset",f(order_by="n",limit=5,offset=3,cursor=None))
show("cursor + offset on page 2",f(order_by="n",limit=5,offset=2,cursor=cur))
show("cursor + format csv",f(order_by="n",limit=5,cursor=None,format="csv"))
show("cursor + format rows",f(order_by="n",limit=5,cursor=None,format="rows"))
show("cursor + format dict",f(order_by="n",limit=5,cursor=None,format="dict"))
show("cursor + format dict page2",f(order_by="n",limit=5,cursor=cur,format="dict"))
show("cursor + join",f(order_by="n",limit=5,cursor=None,join=[{"object":"t","local":"h","remote":"key"}]))
show("cursor + fields",f(order_by="n",limit=5,cursor=None,fields="n,g"))
show("cursor + fields (no n)",f(order_by="n",limit=5,cursor=None,fields="g"))
show("cursor + excludedKeys",f(order_by="n",limit=5,cursor=None,excludedKeys="k001,k002"))
show("cursor + limit 0",f(order_by="n",limit=0,cursor=None))
show("cursor + no limit",f(order_by="n",cursor=None))
show("cursor + limit 1",f(order_by="n",limit=1,cursor=None))
show("cursor + explain",f(order_by="n",limit=5,cursor=None,explain=True))
show("cursor + total string true",f(order_by="n",limit=5,cursor=None,total="true"))
show("cursor + total on page2",f(order_by="n",limit=5,cursor=cur,total=True))
show("cursor + total w/ criteria",f(order_by="n",limit=5,cursor=None,total=True,criteria=[{"field":"h","op":"eq","value":"1"}]))
show("cursor + criteria OR + total",f(order_by="n",limit=5,cursor=None,total=True,criteria=[{"or":[{"field":"h","op":"eq","value":"1"},{"field":"h","op":"eq","value":"2"}]}]))
show("cursor + bitmap criteria",f(order_by="n",limit=5,cursor=None,total=True,criteria=[{"field":"e","op":"eq","value":"a"}]))
show("cursor + criteria on order field range",f(order_by="n",limit=5,cursor=None,total=True,criteria=[{"field":"n","op":"gt","value":"3"}]))
show("cursor + criteria no matches",f(order_by="n",limit=5,cursor=None,total=True,criteria=[{"field":"h","op":"eq","value":"99"}]))
show("cursor + criteria no matches page2",f(order_by="n",limit=5,cursor=cur,total=True,criteria=[{"field":"h","op":"eq","value":"99"}]))
show("cursor {} equals null?",f(order_by="n",limit=5,cursor={}))
show("cursor key as string 'null'",f(order_by="n",limit=5,cursor="null"))
show("cursor false",f(order_by="n",limit=5,cursor=False))
show("cursor 0",f(order_by="n",limit=5,cursor=0))
# 4. varchar with quotes/backslash/unicode round trip
r=f(order_by="s",limit=3,cursor=None); show("s page1 (quotes,backslash,é)",r)
seen=[]; cur2=None; first=True; n=0
while True:
    r=f(order_by="s",limit=4,cursor=None if first else cur2); first=False
    if not isinstance(r,dict) or "rows" not in r: show("s walk break",r); break
    seen+=[x["key"] for x in r["rows"]]; cur2=r.get("cursor"); n+=1
    if cur2 is None or n>40: break
print("s walk pages",n,"keys",len(seen),"uniq",len(set(seen)))
for fld,lim in [("m",4),("dt",4),("g",4)]:
    seen=[]; cur2=None; first=True; n=0
    while True:
        r=f(order_by=fld,limit=lim,cursor=None if first else cur2); first=False
        if not isinstance(r,dict) or "rows" not in r: show(fld+" walk break",r); break
        seen+=[x["key"] for x in r["rows"]]; cur2=r.get("cursor"); n+=1
        if cur2 is None or n>40: break
    print(fld,"walk pages",n,"keys",len(seen),"uniq",len(set(seen)))
# 5. mutation between pages
r=f(order_by="n",limit=10,cursor=None); cur=r["cursor"]; last=cur["key"]; print("page1 last key",last,cur)
print(q({"mode":"delete","dir":"a","object":"t","key":last}))
show("page2 after deleting cursor row",f(order_by="n",limit=10,cursor=cur))
print(q({"mode":"update","dir":"a","object":"t","key":"k005","value":{"n":0}}))
r2=f(order_by="n",limit=10,cursor=cur); show("page2 after moving k005 to n=0",[x["key"] for x in r2["rows"]] if isinstance(r2,dict) and "rows" in r2 else r2)
print(q({"mode":"insert","dir":"a","object":"t","key":"knew","value":{"n":3,"h":1,"x":999}}))
r3=f(order_by="n",limit=60,cursor=cur); show("after insert: rows with n==3 present?",any(x["key"]=="knew" for x in r3["rows"]) if isinstance(r3,dict) and "rows" in r3 else r3)
# 6. NQL
for line in ['find a t "h > 0" --order-by n --limit 3 --cursor null','find a t --order-by n --limit 3 --cursor null','find a t --order-by n --limit 3 --cursor {"n":"3","tiers":[0],"key":"k003"}','find a t --order-by n --limit 3 --cursor abc','find a t --limit 3 --cursor null']:
    show("NQL "+line[:44],q(line))
c.stop()
