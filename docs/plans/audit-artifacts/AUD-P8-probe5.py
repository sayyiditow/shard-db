# AUD Phase 3 slice 8, probe 5: NQL find/count over the raw wire, csv delimiter forms.
#   python3 AUD-P8-probe5.py > AUD-P8-probe5.out
import os,json
src=open(os.path.join(os.path.dirname(os.path.abspath(__file__)),"AUD-P8-probe1.py")).read()
src=src.split("cases=[]")[0].replace("/s8/p1/","/s8/p5/").replace("PORT=48431","PORT=48435")
exec(src)
def jc(crit): return cnt("nx",crit)
pairs=[("n > 0 and s = alpha",[{"field":"n","op":"gt","value":"0"},{"field":"s","op":"eq","value":"alpha"}]),
 ("n > 0 or s = beta",[{"or":[{"field":"n","op":"gt","value":"0"},{"field":"s","op":"eq","value":"beta"}]}]),
 ("s like 'al%'",[{"field":"s","op":"like","value":"al%"}]),
 ("s starts al",[{"field":"s","op":"starts","value":"al"}]),
 ("not n = 0",None),("n in (1,2)",[{"field":"n","op":"in","value":"1,2"}]),
 ("(n > 0 and s = alpha) or e = red",[{"or":[{"and":[{"field":"n","op":"gt","value":"0"},{"field":"s","op":"eq","value":"alpha"}]},{"field":"e","op":"eq","value":"red"}]}]),
 ("n between 1 and 5",[{"field":"n","op":"between","value":"1","value2":"5"}]),
 ("s ilike 'ALPHA'",[{"field":"s","op":"ilike","value":"ALPHA"}]),
 ("s exists",[{"field":"s","op":"exists"}]),("s is null",None),("s = ''",None),("s = 'a b'",None),("s = x y",None),
 ("s = alpha and and",None),("n >",None),("bogus = 1",None),("s = 'it''s'",None),("n = 1 or n = 2 and s = beta",None),
 ("n gt 0",[{"field":"n","op":"gt","value":"0"}]),("n >= 0",[{"field":"n","op":"gte","value":"0"}]),("n != 0",[{"field":"n","op":"neq","value":"0"}]),
 ("n<>0",None),("S = alpha",None),("s = ALPHA",None),("n = -5",[{"field":"n","op":"eq","value":"-5"}]),("d = 1e10",None),("n > 0 limit 2",None),("",None)]
for expr,crit in pairs:
    for mode in("count","find"):
        wire='%s a nx "%s"'%(mode,expr.replace('"','""')) if expr else '%s a nx'%mode
        r=q(wire)
        shown=r[:110].replace("\n","\\n")
        extra=""
        if mode=="count" and crit is not None:
            extra=" JSON=%s %s"%(jc(crit),"OK" if str(jc(crit))==r.strip() else "DIFF")
        if mode=="count" or True: print("NQL %-5s %-34r -> %s%s"%(mode,expr,shown,extra))
print("flags:",q('find a nx "n > 0" --limit 2 --order-by n:desc')[:200].replace("\n","\\n"))
print("flags bad:",q('find a nx "n > 0" --limit abc')[:200].replace("\n","\\n"))
print("flags bad2:",q('find a nx "n > 0" --bogus 1')[:200].replace("\n","\\n"))
print("flags offset:",q('find a nx "n > 0" --offset 295 --limit 100 --fields n')[:200].replace("\n","\\n"))
# csv delimiters
for d in["|","\\t","\t",";","ab","\"","\n","",",","\\\\"]:
    r=q({"mode":"find","dir":"a","object":"nx","criteria":[{"field":"n","op":"eq","value":"0"}],"format":"csv","delimiter":d,"fields":"s,n","limit":2})
    print("delimiter",repr(d),"->",repr(r[:60]))
p.terminate(); p.wait(20)
