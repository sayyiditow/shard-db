# AUD slice 10 (cursor pagination), probe 5: negative zero in double/float/numeric order_by fields (CUR-2 reproducer).
#   python3 AUD-P10-probe5.py > AUD-P10-probe5.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P10-common"); c.start("p5",28218); q,J=c.q,c.J
q({"mode":"add-dir","dir":"a"})
q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":16,"fields":["d:double","f:float","m:numeric:10,2"],"indexes":["d","f","m"]})
q({"mode":"create-object","dir":"a","object":"nx","splits":8,"max_key":16,"fields":["d:double","f:float","m:numeric:10,2"]})
recs=[{"key":"n%d"%j,"value":{"d":-0.0,"f":-0.0,"m":"-0.00"}} for j in range(10)]+[{"key":"p%d"%j,"value":{"d":0.0,"f":0.0,"m":"0.00"}} for j in range(10)]+[{"key":"x%d"%j,"value":{"d":1.0,"f":1.0,"m":"1.00"}} for j in range(10)]
for o in ("t","nx"): print(q({"mode":"bulk-insert","dir":"a","object":o,"records":recs})[:30])
for fld in ("d","f","m"):
  for order in ("asc","desc"):
    seen=[];cur=None;first=True;pages=0;tok=[]
    while True:
        r=J({"mode":"find","dir":"a","object":"t","criteria":[],"order_by":fld,"order":order,"limit":4,"cursor":None if first else cur}); first=False
        seen+=[x["key"] for x in r["rows"]]; cur=r.get("cursor"); pages+=1
        if cur: tok.append(cur[fld])
        if cur is None or pages>30: break
    print(fld,order,"pages",pages,"seen",len(seen),"uniq",len(set(seen)),"missing",30-len(set(seen)),"tokens",tok[:8])
print("read back -0.0 via get:",q({"mode":"get","dir":"a","object":"t","key":"n0"}).strip())
for o in ("t","nx"):
    print(o,"count d eq 0:",J({"mode":"count","dir":"a","object":o,"criteria":[{"field":"d","op":"eq","value":"0"}]}),
          "eq -0:",J({"mode":"count","dir":"a","object":o,"criteria":[{"field":"d","op":"eq","value":"-0"}]}),
          "lte 0:",J({"mode":"count","dir":"a","object":o,"criteria":[{"field":"d","op":"lte","value":"0"}]}),
          "gte 0:",J({"mode":"count","dir":"a","object":o,"criteria":[{"field":"d","op":"gte","value":"0"}]}))
c.stop()
