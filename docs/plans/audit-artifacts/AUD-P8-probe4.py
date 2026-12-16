# AUD Phase 3 slice 8, probe 4: cursor pagination, total, order_by errors, explain, NQL, csv escaping.
#   python3 AUD-P8-probe4.py > AUD-P8-probe4.out
import os,json,subprocess
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P8-probe1.py")).read()
src=src.split("cases=[]")[0].replace("/s8/p1/","/s8/p4/").replace("PORT=48431","PORT=48434")
exec(src)
def find(o,**kw):
    r={"mode":"find","dir":"a","object":o,"criteria":[]}; r.update(kw); return J(r)
def cur_walk(o,ob,od,per,crit=None,total=False,fmt=None):
    keys_=[];cur=None;n=0;firsttotal=None;envelopes=set()
    while n<400:
        kw={"order_by":ob,"order":od,"limit":per,"cursor":cur if cur is not None else None}
        if crit: kw["criteria"]=crit
        if total and n==0: kw["total"]=True
        if fmt: kw["format"]=fmt
        r=find(o,**kw); n+=1
        if not isinstance(r,dict): return "BAD:"+str(r)[:120],None
        if "error" in r: return "ERR:"+r["error"],None
        envelopes|=set(r.keys())
        rows=r.get("rows") or r.get("results") or []
        if isinstance(rows,dict): keys_+=list(rows.keys())
        elif fmt=="rows" and rows and isinstance(rows[0],list): keys_+=[x[0] for x in rows]
        else: keys_+=[x["key"] for x in rows]
        if n==1 and "total" in r: firsttotal=r["total"]
        cur=r.get("cursor")
        if cur is None: break
    return keys_,(firsttotal,sorted(envelopes))
for ob in("n","s","d","dt","m","e","b"):
    for od in("asc","desc"):
        k,meta=cur_walk("ix",ob,od,29,total=True)
        if isinstance(k,str): print("CURSOR ix",ob,od,k); continue
        print("CURSOR ix %-2s %-4s rows=%d unique=%d total=%s env=%s"%(ob,od,len(k),len(set(k)),meta[0],meta[1]))
# cursor with criteria + total correctness
crit=[{"field":"n","op":"gt","value":"0"}]
exp=len(keys("ix",crit)); k,meta=cur_walk("ix","s","asc",17,crit=crit,total=True)
print("CURSOR crit rows=%s unique=%s expected=%d total=%s"%(len(k) if isinstance(k,list) else k,len(set(k)) if isinstance(k,list) else "-",exp,meta[0] if meta else None))
for fmt in("rows","dict","csv"):
    k,meta=cur_walk("ix","n","asc",50,fmt=fmt); print("CURSOR format",fmt,"->",(len(k) if isinstance(k,list) else k))
# cursor on unindexed / errors
for kw in[{"order_by":"n","cursor":None},{"order_by":"nosuch","cursor":None},{"cursor":None},{"order_by":"n","cursor":"garbage"},{"order_by":"n","cursor":{"n":"abc","key":"zz"}},{"order_by":"n","cursor":{"n":"5"}},{"order_by":"n","cursor":{"s":"x","key":"k1"}},{"order_by":"n","cursor":[1]},{"order_by":"n","order":"sideways"},{"order_by":"n:sideways"},{"order_by":"n,n"},{"order_by":["n","s","d","b","e"]},{"order_by":""},{"order_by":["n"],"order":"DESC"}]:
    o=("nx" if kw.get("order_by")=="n" and "cursor" in kw and kw["cursor"] is None else "ix")
    r=find(o,limit=3,**kw); print("order/cursor",o,json.dumps(kw),"->",(str(r)[:110] if not isinstance(r,list) else "list(%d)"%len(r)))
# cursor stability: updates mid-walk -> dup/skip?
cur=None;seen=[];first=find("ix",order_by="n",limit=20,cursor=None); seen+=[x["key"] for x in first["rows"]]; cur=first["cursor"]
q({"mode":"update","dir":"a","object":"ix","key":seen[0],"value":{"n":2147483000}})
q({"mode":"delete","dir":"a","object":"ix","key":seen[1]})
while cur is not None:
    r=find("ix",order_by="n",limit=20,cursor=cur); seen+=[x["key"] for x in r["rows"]]; cur=r.get("cursor")
print("cursor walk with mid-walk update+delete: rows",len(seen),"unique",len(set(seen)))
# explain
for crit in([],[{"field":"n","op":"eq","value":"0"}],[{"field":"n","op":"eq","value":"0"},{"field":"s","op":"eq","value":"beta"}],[{"or":[{"field":"n","op":"eq","value":"0"},{"field":"s","op":"eq","value":"beta"}]}],[{"field":"b","op":"eq","value":"true"}]):
    for mode in("find","count"):
        r=q({"mode":mode,"dir":"a","object":"ix","criteria":crit,"explain":True}); print("EXPLAIN",mode,json.dumps(crit)[:70],"->",r[:230].replace("\n"," "))
print("explain bad crit:",q({"mode":"find","dir":"a","object":"ix","criteria":[{"field":"zz","op":"eq","value":"1"}],"explain":True})[:120])
print("explain + format csv:",q({"mode":"find","dir":"a","object":"ix","criteria":[],"explain":True,"format":"csv"})[:100])
print("explain string:",q({"mode":"find","dir":"a","object":"ix","criteria":[],"explain":"true"})[:80])
# csv escaping
q({"mode":"create-object","dir":"a","object":"cs","splits":8,"max_key":16,"fields":["s:varchar:40","n:int"]})
for k,v in {"c1":'a,b',"c2":'q"uote',"c3":"line1\nline2","c4":"","c5":"=SUM(A1)","c6":"tab\there","c7":" lead","c8":"\r"}.items():
    q({"mode":"insert","dir":"a","object":"cs","key":k,"value":{"s":v,"n":1}})
q({"mode":"insert","dir":"a","object":"cs","key":"c9","value":{"n":2}})
print("CSV:",repr(q({"mode":"find","dir":"a","object":"cs","criteria":[],"format":"csv","order_by":"n"})))
print("CSV tab:",repr(q({"mode":"find","dir":"a","object":"cs","criteria":[{"field":"n","op":"eq","value":"1"}],"format":"csv","delimiter":"\\t","fields":"s","limit":3})))
print("CSV quote delim:",repr(q({"mode":"find","dir":"a","object":"cs","criteria":[],"format":"csv","delimiter":"\"","limit":2})))
print("CSV newline delim:",repr(q({"mode":"find","dir":"a","object":"cs","criteria":[],"format":"csv","delimiter":"\n","limit":2})))
# NQL
open(RUN+"/cli.env","w").write(open(RUN+"/db.env").read())
def cli(*a):
    r=subprocess.run(["bash","-c","set -a; . %s/db.env; set +a; cd %s; %s %s"%(RUN,RUN,BIN," ".join("'%s'"%x.replace("'","'\\''") for x in a))],capture_output=True,text=True,timeout=60)
    return (r.stdout+r.stderr).strip().replace("\n","\\n")[:230]
for expr in["n > 0 and s = alpha","n > 0 or s = beta","s like 'al%'","s = ''","not n = 0","n in (1,2)","(n > 0 and s = alpha) or e = red","s = alpha and and","n >","bogus = 1","s = 'it''s'","n between 1 and 5","s ilike 'ALPHA'","s is null","s is not null","n = 0 order by n","n > 0 limit 2"]:
    print("NQL find",repr(expr),"->",cli("find","a","nx",expr,"0","2"))
    print("NQL count",repr(expr),"->",cli("count","a","nx",expr))
p.terminate(); p.wait(20)
