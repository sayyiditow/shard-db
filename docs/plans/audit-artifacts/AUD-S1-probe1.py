# Security slice A probe 1: on-disk segment record damage (vlen / klen) -> get/find/fetch behaviour.
import sys,glob,struct,os,time; sys.path.insert(0,'.')
from AUD_P13_common import *
import AUD_P13_common as C
def seg_file():
    return sorted(glob.glob(C.DB+"/default/o/data/streams/*/*.dat"))
def patch(key,field,val):
    for f in seg_file():
        b=bytearray(open(f,"rb").read()); i=b.find(key.encode())
        if i>=24:
            h=i-24
            if field=="vlen": b[h+20:h+24]=struct.pack("<I",val)
            if field=="klen": b[h+16:h+18]=struct.pack("<H",val)
            open(f,"r+b").write(bytes(b)); return f,h
    return None
for case,(fld,val) in {"vlen_huge":("vlen",0xFFFFFFF0),"vlen_big_in_map":("vlen",50_000_000),"klen_huge":("klen",60000)}.items():
    start("s1"+case,28701)
    try:
        J({"mode":"create-object","dir":"default","object":"o","splits":8,"max_key":16,"fields":["v:varchar:10"]})
        for i in range(20): J({"mode":"insert","dir":"default","object":"o","key":"k%02d"%i,"value":{"v":"x%d"%i}})
        stop(); r=patch("k05",fld,val); print(case,"patched",r)
        C.restart()
        for m in ({"mode":"get","dir":"default","object":"o","key":"k05"},
                  {"mode":"get","dir":"default","object":"o","key":"k06"},
                  {"mode":"find","dir":"default","object":"o","criteria":[],"limit":100},
                  {"mode":"fetch","dir":"default","object":"o","limit":100},
                  {"mode":"count","dir":"default","object":"o"}):
            try: r=q(m)
            except Exception as e: r="EXC "+repr(e)
            alive=C.p.poll() is None
            print("  %-12s alive=%s %s"%(m["mode"],alive,r[:120].replace("\n","\\n")))
            if not alive: print("  DAEMON DIED rc",C.p.returncode); break
    finally: stop()
