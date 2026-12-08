from AUD_P5_harness import *
p=start(); c=C()
c.q({"mode":"add-dir","dir":"d"})
def show(l,r): print(f"{l:34} {r.strip()[:210]}")
def mk(o,fields,idx=[]):
    c.q({"mode":"create-object","dir":"d","object":o,"splits":8,"max_key":16,"fields":fields,"indexes":idx})
    for i in range(10):
        c.q({"mode":"insert","dir":"d","object":o,"key":f"k{i}","value":{"name":"x"*(15 if i==0 else 3),"st":["red","green"][i%2],"age":i}})
mk("e",["name:varchar:20","st:enum(red,green,blue)","age:int"],["name","st"])
def ef(spec): return c.q({"mode":"edit-field","dir":"d","object":"e","fields":[spec]})
show("edit varchar:20->5 (data len 15)",ef("name:varchar:5"))
show("get k0",c.q({"mode":"get","dir":"d","object":"e","key":"k0"}))
show("edit varchar:5->40",ef("name:varchar:40"))
show("edit enum drop 'green' (in use)",ef("st:enum(red,blue)"))
show("get k1",c.q({"mode":"get","dir":"d","object":"e","key":"k1"}))
show("edit enum reorder",ef("st:enum(green,red,blue)"))
show("get k0,k1",c.q({"mode":"get","dir":"d","object":"e","key":"k0"})+c.q({"mode":"get","dir":"d","object":"e","key":"k1"}))
show("edit enum append",ef("st:enum(red,green,blue,pink)"))
show("edit int->long",ef("age:long"))
show("edit name '../x:int'",ef("../x:int"))
show("edit with default",ef("age:int:default=5"))
for l,f in [("add ../x",["../x:int"]),("add #h",["#h:int"]),("add a+b",["a+b:int"]),("add 'a b'",["a b:int"]),("add dup in req",["z:int","z:int"]),("add enum default bad",["q:enum(a,b):default=c"]),("add int default text",["w:int:default=abc"])]:
    show(l,c.q({"mode":"add-field","dir":"d","object":"e","fields":f}))
print(open(f"{ROOT}/db/d/e/fields.conf").read().replace("\n","|"))
show("get k0 after adds",c.q({"mode":"get","dir":"d","object":"e","key":"k0"}))
for l,f in [("add-index nonexist","zzz"),("add-index existing name","name"),("add-index 'name '","name "),("add-index age:bitmap","age:bitmap"),("add-index name:trigram","name:trigram"),("add-index name:trigram again","name:trigram"),("add-index a+a","age+age"),("add-index '+age'","+age")]:
    show(l,c.q({"mode":"add-index","dir":"d","object":"e","field":f}))
print(open(f"{ROOT}/db/d/e/indexes/index.conf").read().replace("\n","|"))
for l,f in [("rm-index nonexist","zzz"),("rm-index name","name"),("rm-index name again","name"),("rm-index ''","")]:
    show(l,c.q({"mode":"remove-index","dir":"d","object":"e","field":f}))
print(open(f"{ROOT}/db/d/e/indexes/index.conf").read().replace("\n","|"))
stop(p)
