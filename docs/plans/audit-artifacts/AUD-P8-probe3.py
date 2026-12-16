# AUD Phase 3 slice 8, probe 3: LIKE wildcard semantics, paging determinism.
#   python3 AUD-P8-probe3.py > AUD-P8-probe3.out
import os,json
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P8-probe1.py")).read()
src=src.split("cases=[]")[0].replace("/s8/p1/","/s8/p3/").replace("PORT=48431","PORT=48433")
exec(src)
# tiny dedicated dataset for LIKE
q({"mode":"create-object","dir":"a","object":"lk","splits":8,"max_key":8,"fields":["s:varchar:24"]})
q({"mode":"create-object","dir":"a","object":"lki","splits":8,"max_key":8,"fields":["s:varchar:24"],"indexes":["s"]})
words=["alpha","Alpha","alphabet","a%b","a*b","a_b","ab","aXb","aXXb","xalpha","ha","hah","","b","a"]
for o in("lk","lki"):
    q({"mode":"bulk-insert","dir":"a","object":o,"records":[{"key":"w%02d"%i,"value":{"s":w}} for i,w in enumerate(words)]})
def likes(pat,op="like"):
    out={}
    for o in("lk","lki"):
        r=J({"mode":"find","dir":"a","object":o,"criteria":[{"field":"s","op":op,"value":pat}],"limit":100})
        out[o]=sorted(x["value"]["s"] for x in r) if isinstance(r,list) else str(r)[:80]
    return out
for pat in["alpha","alp%","%ha","%lph%","a%b","a*b","a%","%","*","a%%b","%a%b%","a_b","al_ha","%h_","\\%","a\\%b"]:
    r=likes(pat); print("like %-8r ->"%pat, "SAME" if r["lk"]==r["lki"] else "IX-DIFF", r["lk"] if r["lk"]==r["lki"] else r)
for pat in["%ha","a%b"]:
    for op in["not_like","ilike","contains","ends"]:
        r=likes(pat,op); print("%-9s %-5r"%(op,pat), "SAME" if r["lk"]==r["lki"] else "IX-DIFF", r["lk"])
# paging determinism
def pages(o,per,**kw):
    seen=[];off=0
    while off<400:
        r=J({"mode":"find","dir":"a","object":o,"criteria":[],"offset":off,"limit":per,**kw})
        if not isinstance(r,list) or not r: break
        seen+=[x["key"] for x in r]; off+=per
    return seen
for o in("ix","nx"):
    a=pages(o,37); b=pages(o,37)
    print("unordered %s: pages=%d unique=%d same-twice=%s"%(o,len(a),len(set(a)),a==b))
    a=pages(o,41,order_by="n"); b=pages(o,41,order_by="n")
    print("order_by n %s: pages=%d unique=%d same-twice=%s"%(o,len(a),len(set(a)),a==b))
    a=pages(o,41,order_by="s"); print("order_by s %s: pages=%d unique=%d"%(o,len(a),len(set(a))))
    a=pages(o,41,order_by="n,s"); print("order_by n,s %s: pages=%d unique=%d"%(o,len(a),len(set(a))))
# same single request repeated: stable?
reqs=[J({"mode":"find","dir":"a","object":"nx","criteria":[],"limit":10,"order_by":"n"}) for _ in range(4)]
print("repeat order_by n limit10 identical:",all([x["key"] for x in r]==[x["key"] for x in reqs[0]] for r in reqs))
reqs=[J({"mode":"find","dir":"a","object":"nx","criteria":[],"limit":10}) for _ in range(4)]
print("repeat unordered limit10 identical:",all([x["key"] for x in r]==[x["key"] for x in reqs[0]] for r in reqs))
p.terminate(); p.wait(20)
