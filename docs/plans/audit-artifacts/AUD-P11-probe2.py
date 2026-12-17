# AUD slice 11, probe 2: keys + fetch: offset/limit boundaries, formats, fields, delimiter, cursor, total, empty object, special keys, auto_key.
#   python3 AUD-P11-probe2.py > AUD-P11-probe2.out
import sys,os,json,re; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P11-common")
c.start("p2",28312,"export GLOBAL_LIMIT=7\n"); q,J,raw=c.q,c.J,c.raw
def show(t,o,n=300): print("##",t); r=q(o); print("  ",r[:n].replace("\n","\\n"))
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":24,"fields":["g:varchar:30","n:int","m:numeric:10,2","b:bool"],"indexes":["n"]}))
print(q({"mode":"create-object","dir":"a","object":"e","splits":8,"max_key":24,"fields":["g:varchar:30","n:int"]}))
print(q({"mode":"create-object","dir":"a","object":"u","splits":8,"max_key":16,"fields":["g:varchar:30"],"auto_key":"uuid"}))
print(q({"mode":"create-object","dir":"a","object":"s","splits":8,"max_key":8,"fields":["g:varchar:30"],"auto_key":"seq(sq)"}))
N=25
q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"k%02d"%i,"value":{"g":"v%d"%i,"n":i,"m":"%d.50"%i,"b":i%2==0} if i%5 else {}} for i in range(N)]})
print("count",q({"mode":"count","dir":"a","object":"t"}))
T={"mode":"keys","dir":"a","object":"t"}
for md in ("keys","fetch"):
  print("=========",md)
  B={"mode":md,"dir":"a","object":"t"}
  def run(t,**kw):
      r=dict(B); r.update(kw); show(md+" "+t,r,160)
  def nrows(r):
      try:
          j=json.loads(r)
          if isinstance(j,list): return len(j)
          if isinstance(j,dict) and "results" in j: return len(j["results"])
          if isinstance(j,dict): return len(j)
      except Exception: pass
      return r[:80]
  print("## counts: default",nrows(q(B)),"limit0",nrows(q({**B,"limit":0})),"limit1",nrows(q({**B,"limit":1})),"limit25",nrows(q({**B,"limit":25})),"limit26",nrows(q({**B,"limit":26})),"limit1e9",nrows(q({**B,"limit":10**9})),"limit INT_MAX",nrows(q({**B,"limit":2147483647})),"limit INT_MAX+1",nrows(q({**B,"limit":2147483648})))
  print("## offset: 0",nrows(q({**B,"offset":0,"limit":100})),"24",nrows(q({**B,"offset":24,"limit":100})),"25",nrows(q({**B,"offset":25,"limit":100})),"26",nrows(q({**B,"offset":26,"limit":100})),"huge",nrows(q({**B,"offset":2147483647,"limit":100})),"INT_MAX+1",nrows(q({**B,"offset":2147483648})))
  for t,kw in [("neg offset",{"offset":-1}),("neg limit",{"limit":-1}),("float offset",{"offset":1.5}),("float limit",{"limit":2.0}),("str offset",{"offset":"2","limit":2}),("str limit",{"limit":"2"}),("garbage limit",{"limit":"abc"}),("bool limit",{"limit":True}),("null limit",{"limit":None}),("array offset",{"offset":[1]}),("offset 1e2",{"offset":1e2,"limit":2}),("limit 0x10",{"limit":"0x10"}),("limit ' 2'",{"limit":" 2"}),("limit '+2'",{"limit":"+2"}),("limit '02'",{"limit":"02"}),("bad format",{"format":"xml"}),("format null",{"format":None}),("format number",{"format":1}),("delimiter 2ch",{"format":"csv","delimiter":"ab"}),("delimiter empty",{"format":"csv","delimiter":""}),("delimiter quote",{"format":"csv","delimiter":"\""}),("delimiter tab-text",{"format":"csv","delimiter":"\\t","limit":2}),("delimiter tab-real",{"format":"csv","delimiter":"\t","limit":2}),("delimiter pipe json fmt",{"delimiter":"|","limit":2}),("delimiter number",{"format":"csv","delimiter":5}),("delimiter nl",{"format":"csv","delimiter":"\n"}),("delimiter backslash",{"format":"csv","delimiter":"\\\\"}),("delimiter utf8",{"format":"csv","delimiter":"é"}),("csv",{"format":"csv","limit":3}),("rows",{"format":"rows","limit":3}),("dict",{"format":"dict","limit":3}),("FORMAT case",{"format":"CSV","limit":2}),("csv pipe",{"format":"csv","delimiter":"|","limit":3}),("csv offset",{"format":"csv","offset":23,"limit":10}),("csv offset past",{"format":"csv","offset":30}),("rows offset past",{"format":"rows","offset":30}),("dict offset past",{"format":"dict","offset":30}),("json offset past",{"offset":30})]:
      run(t,**kw)
  if md=="fetch":
    for t,kw in [("fields csv",{"fields":"g,n","limit":3}),("fields arr",{"fields":["n","g"],"limit":3}),("fields csv fmt csv",{"fields":"n,g","format":"csv","limit":3}),("fields unknown",{"fields":"zz","limit":2}),("fields unknown csv",{"fields":"g,zz","format":"csv","limit":2}),("fields unknown rows",{"fields":"g,zz","format":"rows","limit":2}),("fields dup",{"fields":"n,n","limit":2}),("fields dup csv",{"fields":"n,n","format":"csv","limit":2}),("fields dict",{"fields":"n","format":"dict","limit":2}),("fields rows",{"fields":"n,g","format":"rows","limit":2}),("fields empty",{"fields":"","limit":2}),("fields ,",{"fields":",","limit":2}),("fields spaced",{"fields":"n, g","limit":2}),("fields number",{"fields":5,"limit":2}),("fields arr nonstring",{"fields":[1],"limit":2}),("fields null",{"fields":None,"limit":2}),("fields quote",{"fields":"n\"x","limit":2}),("total",{"total":True,"limit":2}),("total csv",{"total":True,"format":"csv","limit":2}),("total rows",{"total":True,"format":"rows","limit":2}),("total dict",{"total":True,"format":"dict","limit":2}),("total str",{"total":"true","limit":2}),("cursor 0",{"cursor":"0","limit":2}),("cursor null",{"cursor":None,"limit":2}),("cursor num",{"cursor":2,"limit":2}),("cursor garbage",{"cursor":"abc","limit":2}),("cursor neg",{"cursor":"-1","limit":2}),("cursor huge",{"cursor":"99999999999999999999","limit":2}),("cursor + offset",{"cursor":"2","offset":2,"limit":2}),("cursor csv",{"cursor":"2","format":"csv","limit":2}),("cursor dict",{"cursor":"2","format":"dict","limit":2}),("cursor rows",{"cursor":"2","format":"rows","limit":2}),("cursor beyond",{"cursor":"100","limit":2}),("cursor empty str",{"cursor":"","limit":2}),("cursor obj",{"cursor":{},"limit":2}),("join",{"join":[{"object":"t","on":"n"}],"limit":2}),("criteria ignored",{"criteria":[{"field":"n","op":"eq","value":"1"}],"limit":3})]:
        run(t,**kw)
# order / completeness: walk fetch with cursor
print("## cursor walk")
seen=[];cur="0"
for _ in range(20):
    r=J({"mode":"fetch","dir":"a","object":"t","limit":4,"cursor":cur}); 
    if not isinstance(r,dict): print("walk err",r); break
    seen+= [x["key"] for x in r["results"]]; cur=r["cursor"]
    if cur is None: break
print("walk keys",len(seen),"unique",len(set(seen)),"cursor-last",cur)
kk=J({"mode":"keys","dir":"a","object":"t","limit":100}); print("keys list",kk if not isinstance(kk,list) else (len(kk),kk[:5]))
print("fetch offset walk == keys:",[x["key"] for x in J({"mode":"fetch","dir":"a","object":"t","limit":100})["results"]]==kk if isinstance(kk,list) else "n/a")
# offset/limit pages equal the whole
for md in ("keys","fetch"):
    allv=[]
    for off in range(0,30,4):
        r=J({"mode":md,"dir":"a","object":"t","offset":off,"limit":4})
        allv+= [x["key"] if isinstance(x,dict) else x for x in (r["results"] if isinstance(r,dict) else r)]
    print(md,"paged by offset:",len(allv),len(set(allv)))
# empty object
print("## empty object")
for md in ("keys","fetch"):
    for fm in (None,"csv","rows","dict"):
        o={"mode":md,"dir":"a","object":"e"}; 
        if fm: o["format"]=fm
        show("empty "+md+" "+str(fm),o)
show("empty fetch total",{"mode":"fetch","dir":"a","object":"e","total":True})
show("empty get-multi csv",{"mode":"get","dir":"a","object":"e","keys":["x"],"format":"csv"})
show("fetch bad obj",{"mode":"fetch","dir":"a","object":"zz"}); show("keys bad obj",{"mode":"keys","dir":"a","object":"zz"})
show("fetch no dir",{"mode":"fetch","object":"t"}); show("keys no object",{"mode":"keys","dir":"a"})
# special keys
print("## special keys in keys/fetch")
SK=["a b","a\"b","a\\b","a/b","日本","a,b","a|b","'; x","a b","a\u007fb","ÿ","<script>"]
for k in SK: q({"mode":"insert","dir":"a","object":"e","key":k,"value":{"g":k,"n":1}})
for fm in (None,"csv","rows","dict"):
    for md in ("keys","fetch"):
        o={"mode":md,"dir":"a","object":"e"}
        if fm: o["format"]=fm
        r=q(o); ok=""
        if fm in (None,"rows","dict"):
            try: j=json.loads(r); ok="json-valid"
            except Exception as ex: ok="INVALID JSON: "+str(ex)
        print("  ",md,fm,ok,"|",r[:420].replace("\n","\\n"))
# auto_key
print("## auto_key")
print(q({"mode":"insert","dir":"a","object":"u","value":{"g":"x"}}),q({"mode":"insert","dir":"a","object":"u","value":{"g":"y"}}))
print(q({"mode":"insert","dir":"a","object":"u","key":"AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE","value":{"g":"up"}}))
for i in range(3): q({"mode":"insert","dir":"a","object":"s","value":{"g":"s%d"%i}})
print(q({"mode":"insert","dir":"a","object":"s","key":"9223372036854775807","value":{"g":"max"}}))
print(q({"mode":"insert","dir":"a","object":"s","key":"0","value":{"g":"zero"}}))
for ob in ("u","s"):
    for md in ("keys","fetch"):
        for fm in (None,"csv","rows","dict"):
            o={"mode":md,"dir":"a","object":ob}
            if fm: o["format"]=fm
            show("auto %s %s %s"%(ob,md,fm),o,500)
    ks=J({"mode":"keys","dir":"a","object":ob}); 
    if isinstance(ks,list):
        print("  get each:",[ (k, q({"mode":"get","dir":"a","object":ob,"key":k})[:40], q({"mode":"exists","dir":"a","object":ob,"key":k})) for k in ks[:2]])
        print("  uuid upper/lower get:", q({"mode":"get","dir":"a","object":ob,"key":ks[0].upper()})[:50], q({"mode":"exists","dir":"a","object":ob,"key":ks[0].upper()}))
        print("  multi get:", q({"mode":"get","dir":"a","object":ob,"keys":ks+["nope"]})[:200])
        print("  multi exists:", q({"mode":"exists","dir":"a","object":ob,"keys":ks+["nope"]})[:300])
        print("  multi get csv:", q({"mode":"get","dir":"a","object":ob,"keys":ks[:2],"format":"csv"})[:300])
show("auto bad key get",{"mode":"get","dir":"a","object":"u","key":"zzz"}); show("auto bad key exists",{"mode":"exists","dir":"a","object":"u","key":"zzz"})
show("auto bad key multi",{"mode":"get","dir":"a","object":"u","keys":["zzz"]}); show("auto bad key multi exists",{"mode":"exists","dir":"a","object":"u","keys":["zzz","aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"]})
show("seq bad key",{"mode":"get","dir":"a","object":"s","key":"01"}); show("seq key +1",{"mode":"get","dir":"a","object":"s","key":"+1"}); show("seq key 1",{"mode":"get","dir":"a","object":"s","key":"1"}); show("seq exists 1",{"mode":"exists","dir":"a","object":"s","key":"1"})
show("seq exists '01'",{"mode":"exists","dir":"a","object":"s","key":"01"})
c.stop()
