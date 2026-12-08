from AUD_P5_harness import *
p=start(); c=C()
c.q({"mode":"add-dir","dir":"d"})
def co(name,fields,**kw):
    return c.q({"mode":"create-object","dir":"d","object":name,"splits":8,"max_key":16,"fields":fields,**kw})
for nm,f in [("h1",["#c:int","d:int"]),("h2",['a"b:int',"d:int"]),("h3",["a\\b:int","d:int"]),("h4",["a\tb:int","d:int"]),("h5",["key:int","d:int"]),(" h6",[" a:int"]),("h7",["a\u0000b:int"])]:
    r=co(nm.strip(),f); print(nm,json.dumps(f),"->",r[:110].strip())
print(open(f"{ROOT}/db/d/h1/fields.conf").read().replace("\n","|"))
print("h1 insert:",c.q({"mode":"insert","dir":"d","object":"h1","key":"k","value":{"#c":5,"d":1}}).strip()[:150])
print("h1 get:",c.q({"mode":"get","dir":"d","object":"h1","key":"k"}).strip()[:150])
print("h2 describe:",c.q({"mode":"describe-object","dir":"d","object":"h2"}).strip()[:300])
print("h2 insert/get:",c.q({"mode":"insert","dir":"d","object":"h2","key":"k","value":{'a"b':5,"d":1}}).strip()[:100],c.q({"mode":"get","dir":"d","object":"h2","key":"k"}).strip()[:100])
print("h5 insert/get:",c.q({"mode":"insert","dir":"d","object":"h5","key":"k","value":{'key':5,"d":1}}).strip()[:100],c.q({"mode":"find","dir":"d","object":"h5"}).strip()[:150])
stop(p)
p=start(fresh=False); c=C()
print("after restart h1 describe:",c.q({"mode":"describe-object","dir":"d","object":"h1"}).strip()[:300])
print("after restart h1 get:",c.q({"mode":"get","dir":"d","object":"h1","key":"k"}).strip()[:150])
stop(p)
