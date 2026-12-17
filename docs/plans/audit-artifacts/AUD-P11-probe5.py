# AUD slice 11, probe 5: max_key boundary, large values vs QUERY_BUFFER_MB, control chars / NUL in values, NULL vs "" in CSV/rows, fetch+join, keys/get multi error shapes.
#   python3 AUD-P11-probe5.py > AUD-P11-probe5.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P11-common")
c.start("p5",28315,"export QUERY_BUFFER_MB=1\n"); q,J,raw=c.q,c.J,c.raw
def show(t,o,n=300):
    print("##",t); r=q(o); print("  ",len(r),r[:n].replace("\n","\\n"))
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":8,"fields":["g:varchar:4194304","n:int"]}))
print("## max_key boundary (max_key=8)")
for k in ["12345678","123456789","日本語"]:  # 8 ascii; 9 ascii; 9 bytes utf8
    print("  key",repr(k),len(k.encode()),"insert:",q({"mode":"insert","dir":"a","object":"t","key":k,"value":{"n":1}}).strip()[:90],
          "| get:",q({"mode":"get","dir":"a","object":"t","key":k}).strip()[:60],"| exists:",q({"mode":"exists","dir":"a","object":"t","key":k}).strip(),
          "| multi get:",q({"mode":"get","dir":"a","object":"t","keys":[k]}).strip()[:60],"| multi exists:",q({"mode":"exists","dir":"a","object":"t","keys":[k]}).strip()[:60])
print("## multi with one over-long key among valid ones")
show("get",{"mode":"get","dir":"a","object":"t","keys":["12345678","123456789"]})
show("exists",{"mode":"exists","dir":"a","object":"t","keys":["12345678","123456789"]})
show("not-exists",{"mode":"not-exists","dir":"a","object":"t","keys":["12345678","123456789"]})
show("get csv",{"mode":"get","dir":"a","object":"t","keys":["12345678","123456789"],"format":"csv"})
print("## control chars / NUL in values")
V="a\u0000b\u0001c\u001fd\u007fe\u2028f\ud83d\ude00\\u0041"
print(q({"mode":"insert","dir":"a","object":"t","key":"ctl","value":{"g":V,"n":1}}).strip())
print(q({"mode":"insert","dir":"a","object":"t","key":"emp","value":{"g":"","n":2}}).strip())
print(q({"mode":"insert","dir":"a","object":"t","key":"nul","value":{"n":3}}).strip())
for md,extra in (("get",{"key":"ctl"}),("get",{"keys":["ctl"]}),("get",{"keys":["ctl"],"format":"csv"}),("fetch",{"limit":10}),("fetch",{"format":"csv","limit":10}),("fetch",{"format":"rows","limit":10}),("fetch",{"format":"dict","limit":10}),("find",{"criteria":[],"format":"csv"})):
    r=q({"mode":md,"dir":"a","object":"t",**extra}); print("  ",md,list(extra),repr(r[:260]))
    if r.startswith(("{","[")):
        try: j=json.loads(r)
        except Exception as e: print("   INVALID JSON",e)
print("## fetch/get roundtrip of g through each format equals the inserted value?")
j=json.loads(q({"mode":"get","dir":"a","object":"t","key":"ctl"})); print("   get equal:",j["g"]==V)
j=json.loads(q({"mode":"fetch","dir":"a","object":"t","limit":10})); d={x["key"]:x["value"] for x in j["results"]}; print("   fetch equal:",d["ctl"]["g"]==V)
print("## fetch + join / format combos")
show("fetch join",{"mode":"fetch","dir":"a","object":"t","join":[{"object":"t","on":"n","as":"j"}],"limit":2})
show("fetch join csv",{"mode":"fetch","dir":"a","object":"t","join":[{"object":"t","on":"n","as":"j"}],"limit":2,"format":"csv"})
show("fetch join dict",{"mode":"fetch","dir":"a","object":"t","join":[{"object":"t","on":"n","as":"j"}],"limit":2,"format":"dict"})
show("find join dict",{"mode":"find","dir":"a","object":"t","criteria":[],"join":[{"object":"t","on":"n","as":"j"}],"limit":2,"format":"dict"})
show("keys join",{"mode":"keys","dir":"a","object":"t","join":[{}]})
show("get join",{"mode":"get","dir":"a","object":"t","key":"ctl","join":[{}]},120)
print("## NULL vs empty string vs missing in CSV/rows (emp has g='', nul has g=NULL)")
for fm in ("csv","rows"):
    print("  ",fm,repr(q({"mode":"fetch","dir":"a","object":"t","format":fm,"fields":"n,g","limit":10,"offset":0})[:300]))
# large values vs QUERY_BUFFER_MB=1: 100 rows x 20KB = ~2MB of response
big="x"*20000
for i in range(100): q({"mode":"insert","dir":"a","object":"t","key":"b%d"%i,"value":{"g":big,"n":i}})
print("## 100 x 20KB rows with QUERY_BUFFER_MB=1; count =",q({"mode":"count","dir":"a","object":"t"}).strip())
def tail(r): return (len(r),r[:70].replace("\n","\\n"),r[-50:].replace("\n","\\n"))
K=["b%d"%i for i in range(100)]
for md,extra in (("fetch",{"limit":100}),("fetch",{"limit":100,"format":"csv"}),("fetch",{"limit":100,"format":"rows"}),("fetch",{"limit":100,"format":"dict"}),("fetch",{"limit":10}),("fetch",{"limit":100,"fields":"n"}),("get",{"keys":K}),("get",{"keys":K,"format":"csv"}),("get",{"key":"b0"}),("keys",{"limit":1000}),("find",{"criteria":[],"limit":100})):
    r=q({"mode":md,"dir":"a","object":"t",**extra}); print("  ",md,{k:v for k,v in extra.items() if k!="keys"},"keys[100]" if "keys" in extra else "",tail(r))
    if r[:1] in "[{" and not r.startswith('{"error"'):
        try: json.loads(r)
        except Exception as e: print("      INVALID JSON:",str(e)[:60])
c.stop()
