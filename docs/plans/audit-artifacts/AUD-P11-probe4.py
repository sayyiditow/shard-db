# AUD slice 11, probe 4: auth matrix for get/exists/not-exists/keys/fetch (global/tenant/object scope x r/rw/rwx, wrong tenant/object, no token, wrong token).
# DISABLE_LOCALHOST_TRUST=1 so 127.0.0.1 is not trusted.
#   python3 AUD-P11-probe4.py > AUD-P11-probe4.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P11-common")
c.start("p4",28314); q,J=c.q,c.J
q({"mode":"add-dir","dir":"a"}); q({"mode":"add-dir","dir":"b"})
for d in "ab":
    for o in ("x","y"):
        q({"mode":"create-object","dir":d,"object":o,"splits":8,"max_key":8,"fields":["n:int"]})
        q({"mode":"insert","dir":d,"object":o,"key":"k","value":{"n":1}})
for t in [{"mode":"add-token","token":"G_R","perm":"r"},{"mode":"add-token","token":"G_RW","perm":"rw"},{"mode":"add-token","token":"T_A_R","dir":"a","perm":"r"},{"mode":"add-token","token":"O_AX_R","dir":"a","object":"x","perm":"r"},{"mode":"add-token","token":"O_AX_RW","dir":"a","object":"x","perm":"rw"}]:
    print(q(t))
c.restart("export DISABLE_LOCALHOST_TRUST=1\n")
print(q({"mode":"get","dir":"a","object":"x","key":"k"}))
print("list-tokens notoken:",q({"mode":"list-tokens"})[:100])
TOK=[None,"BAD","G_R","G_RW","T_A_R","O_AX_R","O_AX_RW"]
TARGETS=[("a","x"),("a","y"),("b","x"),("zz","x"),("a","zz")]
MODES=[("get",{"key":"k"}),("get-multi",{"keys":["k"]}),("exists",{"key":"k"}),("exists-multi",{"keys":["k"]}),("not-exists",{"keys":["k"]}),("keys",{}),("fetch",{}),("fetch-fields",{"fields":"n"}),("count",{}),("find",{"criteria":[]}),("size",{}),("orphaned",{}),("describe-object",{}),("shard-stats",{}),("list-objects",{})]
print("tok | target | mode -> result prefix")
for tk in TOK:
    for d,o in TARGETS:
        row=[]
        for name,extra in MODES:
            mode=name.split("-multi")[0] if name.endswith("-multi") else name
            if name=="fetch-fields": mode="fetch"
            r={"mode":mode,"dir":d,"object":o}; r.update(extra)
            if tk: r["auth"]=tk
            res=q(r)
            row.append("%s=%s"%(name,res.strip().replace("\n","")[:34]))
        print(tk,d,o,"|"," ; ".join(row))
# auth field edge cases
print("## auth edge")
for a in ["G_R",["G_R"],None,"","g_r"," G_R","G_R\n",5]:
    print(repr(a),q({"mode":"get","dir":"a","object":"x","key":"k","auth":a}).strip()[:80])
c.stop()
