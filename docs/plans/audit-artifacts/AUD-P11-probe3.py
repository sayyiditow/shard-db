# AUD slice 11, probe 3: fetch cursor/offset stability under concurrent mutation (cursor is a numeric skip count, not a keyset).
#   python3 AUD-P11-probe3.py > AUD-P11-probe3.out
import sys,os,json; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import importlib; c=importlib.import_module("AUD-P11-common")
c.start("p3",28313); q,J=c.q,c.J
q({"mode":"add-dir","dir":"a"})
print(q({"mode":"create-object","dir":"a","object":"t","splits":8,"max_key":24,"fields":["n:int"]}))
N=2000
q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"s%05d"%i,"value":{"n":i}} for i in range(N)]})
stable={"s%05d"%i for i in range(N)}
def walk(mutate=None,limit=100):
    seen=[];cur="0";pg=0
    while cur is not None:
        r=J({"mode":"fetch","dir":"a","object":"t","limit":limit,"cursor":cur})
        seen+=[x["key"] for x in r["results"]]; cur=r["cursor"]; pg+=1
        if mutate: mutate(pg)
    return seen
s=walk(); print("A. quiet walk: rows",len(s),"unique",len(set(s)),"missing stable",len(stable-set(s)))
# B: delete already-served keys between pages
def delserved(pg):
    pass
seen=[];cur="0";pg=0
while cur is not None:
    r=J({"mode":"fetch","dir":"a","object":"t","limit":100,"cursor":cur})
    ks=[x["key"] for x in r["results"]]; seen+=ks; cur=r["cursor"]
    # delete the keys just served (client has consumed them)
    q({"mode":"bulk-delete","dir":"a","object":"t","keys":ks})
print("B. consume-and-delete walk (delete each served page): served",len(seen),"unique",len(set(seen)),"never served (silently skipped)",len(stable-set(seen)),"left in object",q({"mode":"count","dir":"a","object":"t"}))
# C: concurrent inserts forcing shard growth between pages
q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"s%05d"%i,"value":{"n":i}} for i in range(N)]})
st=0
def grow(pg):
    global st
    if pg in (2,4,6):
        q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"g%d_%06d"%(pg,i),"value":{"n":i}} for i in range(60000)]})
s=walk(grow)
print("C. walk with 3x60000-row bulk inserts between pages: rows",len(s),"unique",len(set(s)),"duplicates",len(s)-len(set(s)),"stable keys never served",len(stable-set(s)))
# D: update-only (no structural change)
q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"s%05d"%i,"value":{"n":i}} for i in range(N)]})
q({"mode":"truncate","dir":"a","object":"t"})
q({"mode":"bulk-insert","dir":"a","object":"t","records":[{"key":"s%05d"%i,"value":{"n":i}} for i in range(N)]})
def upd(pg): q({"mode":"bulk-update","dir":"a","object":"t","records":[{"key":"s%05d"%i,"value":{"n":-pg}} for i in range(0,N,3)]})
s=walk(upd); print("D. walk with in-place updates: rows",len(s),"unique",len(set(s)),"missing",len(stable-set(s)))
# E: delete unserved keys (shrinks) between pages -> offset skips others
def dels(pg):
    if pg==1: q({"mode":"bulk-delete","dir":"a","object":"t","keys":["s%05d"%i for i in range(0,N,2)]})
s=walk(dels); live=set(J({"mode":"keys","dir":"a","object":"t","limit":100000}))
print("E. walk, 1000 rows deleted after page 1: rows",len(s),"survivors never served",len(live-set(s)),"of",len(live))
c.stop()
