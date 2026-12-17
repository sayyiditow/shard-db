# AUD slice 10 (cursor pagination), probe 4: long / tied / special varchar order values, many-NULL boundaries, tiny limits on huge ties,
# DESC walks, numeric precision, and a cursor token resumed after the object was reindexed / vacuumed.
#   python3 AUD-P10-probe4.py > AUD-P10-probe4.out
import sys,os,json,random; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P10-common")
c.start("p4",28215); q,J=c.q,c.J
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":24,"fields":["s:varchar:700","m:numeric:20,6","d:double","t:varchar:20","o:int"],"indexes":["s","m","d","t","o"]})[:80])
random.seed(4); recs={}
P="p"*520   # long shared prefix beyond the indexed-prefix window
for i in range(400):
    v={}
    r=random.random()
    if r<.3: v["s"]=P+"%04d"%(i%7)                         # long, tied on the first 520 bytes
    elif r<.5: v["s"]="q\"\\\n\t"+"%02d"%(i%5)             # quotes, backslash, newline, tab
    elif r<.65: v["s"]="é日本"+"%d"%(i%3)
    elif r<.75: v["s"]=""
    elif r<.85: v["s"]="a"*(540+(i%3))                    # around BT_MAX_VAL_LEN
    # else NULL
    if random.random()<.8: v["m"]=random.choice(["0.000001","0.000002","-0.000001","12345678901234.123456","-12345678901234.123456","0.000000","1.000000"])
    if random.random()<.8: v["d"]=random.choice([0.1,0.2,0.30000000000000004,1/3,2/3,0.0,1e-300,1e300,5e-324,-5e-324])  # -0.0 is covered separately in probe 5 (CUR-2)
    if random.random()<.5: v["t"]=random.choice(["x","y"])
    v["o"]=i%2
    recs["k%04d"%i]=v
print(q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":k,"value":v} for k,v in recs.items()]})[:60])
bad=0
def walk(field,order,limit,cr=[]):
    global bad
    seen=[]; cur=None; first=True; pages=0
    while True:
        r=J({"mode":"find","dir":"a","object":"t","criteria":cr,"order_by":field,"order":order,"limit":limit,"cursor":None if first else cur}); first=False
        if not isinstance(r,dict) or "rows" not in r: print("ERR",field,order,limit,str(r)[:200]); bad+=1; return None
        seen+=[x["key"] for x in r["rows"]]; cur=r.get("cursor"); pages+=1
        if cur is None: break
        if pages>2000: print("LOOP",field,order,limit); bad+=1; return None
    want=set(k for k,v in recs.items() if (not cr) or all(True for _ in cr))
    if len(seen)!=len(set(seen)): bad+=1; print("DUP",field,order,limit,len(seen),len(set(seen)))
    if set(seen)!=want: bad+=1; print("SET",field,order,limit,"got",len(set(seen)),"want",len(want))
    return seen
for field in ("s","m","d","t","o"):
    for order in ("asc","desc"):
        for limit in (1,3,50):
            walk(field,order,limit)
print("walks done bad",bad)
# non-cursor sorted order must equal the cursor-walk order for fields without ties issues (compare multiset order ignoring tie order)
for field in ("s","m","d"):
    for order in ("asc","desc"):
        a=walk(field,order,25)
        if a is None: continue
        r=J({"mode":"find","dir":"a","object":"t","criteria":[],"order_by":field,"order":order,"limit":1000})
        b=[x["key"] for x in r]
        def val(k):
            v=recs[k].get(field); return v
        # compare the sequence of order-field values (ties may permute keys)
        va=[recs[k].get(field) for k in a]; vb=[recs[k].get(field) for k in b]
        print("cursor vs buffered value sequence",field,order,"equal" if va==vb else "DIFFER")
        if va!=vb:
            i=next(i for i in range(min(len(va),len(vb))) if va[i]!=vb[i]); print("   first diff at",i,repr(va[i])[:60],repr(vb[i])[:60])
# token after reindex / vacuum
r=J({"mode":"find","dir":"a","object":"t","criteria":[],"order_by":"m","limit":10,"cursor":None}); cur=r["cursor"]
print("reindex:",q({"mode":"reindex","dir":"a","object":"t"})[:80])
r2=J({"mode":"find","dir":"a","object":"t","criteria":[],"order_by":"m","limit":10,"cursor":cur}); print("token after reindex ok:",isinstance(r2,dict) and "rows" in r2, str(r2)[:100] if not (isinstance(r2,dict) and "rows" in r2) else len(r2["rows"]))
print("vacuum:",q({"mode":"vacuum","dir":"a","object":"t"})[:80])
r3=J({"mode":"find","dir":"a","object":"t","criteria":[],"order_by":"m","limit":10,"cursor":cur}); print("token after vacuum ok:",isinstance(r3,dict) and "rows" in r3, [x["key"] for x in r3["rows"]]==[x["key"] for x in r2["rows"]] if isinstance(r3,dict) and "rows" in r3 and isinstance(r2,dict) and "rows" in r2 else str(r3)[:100])
c.stop()
