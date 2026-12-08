from AUD_P5_harness import *
p=start(); c=C()
c.q({"mode":"add-dir","dir":"d"})
def co(name,fields,**kw):
    return c.q({"mode":"create-object","dir":"d","object":name,"splits":8,"max_key":16,"fields":fields,**kw})
print(co("t1",["x/y:int","k:int"],indexes=["x/y"])[:120])
print(co("t2",["../../esc:int","k:int"],indexes=["../../esc"])[:120])
print(co("t3",["a:int","b:int"],indexes=["a","a","a+a","a+","+a","a++b"])[:120])
print(co("t4",["a:int"],indexes="a")[:120])
for o in ["t1","t2","t3","t4"]:
    f=f"{ROOT}/db/d/{o}/indexes/index.conf"
    print(o,"index.conf:",repr(open(f).read()) if os.path.exists(f) else None)
for o,fld in [("t1","x/y"),("t2","../../esc")]:
    print(o,"insert:",c.q({"mode":"insert","dir":"d","object":o,"key":"k1","value":{fld:5,"k":1}})[:150])
    print(o,"find:",c.q({"mode":"find","dir":"d","object":o,"criteria":[{"field":fld,"op":"eq","value":5}]})[:150])
print(subprocess.run(f"find {ROOT}/db -path '*esc*' -o -path '*x/y*' | head; ls {ROOT}/db/d/t2/indexes; ls {ROOT}/db/d/t1/indexes; ls -la {ROOT}/db | head -20",shell=True,capture_output=True,text=True).stdout)
print("add-index:",c.q({"mode":"add-index","dir":"d","object":"t4","field":"../x"})[:150])
print("add-index2:",c.q({"mode":"add-index","dir":"d","object":"t4","field":"a+a"})[:150])
print("add-index dup:",c.q({"mode":"add-index","dir":"d","object":"t4","field":"a"})[:150])
print(repr(open(f"{ROOT}/db/d/t4/indexes/index.conf").read()))
print(c.q({"mode":"describe-object","dir":"d","object":"t3"})[:400])
stop(p)
