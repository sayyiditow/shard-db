# Security slice A probe 2: kf slot damage (offset / stream_id / file_id out of range) -> read behaviour, daemon liveness.
import sys,glob,struct,os,mmap; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
def patch_live(field,val):
    n=0
    for f in sorted(glob.glob(C.DB+"/default/o/data/kf/*.kf")):
        with open(f,"r+b") as fh:
            m=mmap.mmap(fh.fileno(),0)
            sz=len(m); i=24
            while i+24<=sz:
                if m[i+16]==1:
                    if field=="offset": m[i+20:i+24]=struct.pack("<I",val)
                    if field=="stream": m[i+17]=val
                    if field=="file":   m[i+18:i+20]=struct.pack("<H",val)
                    n+=1; break
                i+=24
            m.flush(); m.close()
    return n
for case,(fld,val) in {"offset_huge":("offset",0xFFFFFF00),"stream_oob":("stream",200),"file_missing":("file",9999)}.items():
    start("s2"+case,28710+len(case))
    try:
        J({"mode":"create-object","dir":"default","object":"o","splits":8,"max_key":16,"fields":["v:varchar:10"]})
        for i in range(40): J({"mode":"insert","dir":"default","object":"o","key":"k%02d"%i,"value":{"v":"x%d"%i}})
        stop(); n=patch_live(fld,val); print(case,"patched shards",n)
        C.restart()
        alive=C.p.poll() is None; print("  after-start alive=%s"%alive)
        if not alive: print("  rc",C.p.returncode); continue
        for m in [{"mode":"get","dir":"default","object":"o","key":"k%02d"%i} for i in range(40)]+[
                  {"mode":"find","dir":"default","object":"o","criteria":[],"limit":100},
                  {"mode":"fetch","dir":"default","object":"o","limit":100},
                  {"mode":"count","dir":"default","object":"o"},{"mode":"count","dir":"default","object":"o","criteria":[{"field":"v","op":"neq","value":"zz"}]},{"mode":"aggregate","dir":"default","object":"o","aggregates":[{"fn":"count","as":"c"}]},{"mode":"bulk-delete","dir":"default","object":"o","criteria":[{"field":"v","op":"neq","value":"zz"}],"dry_run":True},
                  {"mode":"vacuum","dir":"default","object":"o"}]:
            try: r=q(m)
            except Exception as e: r="EXC "+repr(e)
            alive=C.p.poll() is None
            if not alive:
                print("  DAEMON DIED on",m["mode"],m.get("key",""),"rc",C.p.returncode); break
            if True or r.startswith('{"error'): print("  %-8s n=%s %s"%(m["mode"],(r.count('"key"') if m["mode"]=="find" else "-"),r[:90].replace("\n","\\n")))
    finally: stop()
