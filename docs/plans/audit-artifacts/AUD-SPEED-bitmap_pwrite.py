"""Bitmap bit set: read-modify-write one byte at a random position of a warm
bitmap file, then fdatasync. mmap store vs pwrite (readers see it either way)."""
import os,mmap,random,statistics as st,time
random.seed(9)
N=600
def run(size,use_pwrite):
    p=os.path.join(os.path.expanduser("~/.cache"),"bm.bin")
    fd=os.open(p,os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644)
    for o in range(0,size,1<<20): os.pwrite(fd,b"\0"*min(1<<20,size-o),o)
    os.fsync(fd); mm=mmap.mmap(fd,size)
    for o in range(0,size,4096): mm[o]=mm[o]
    mm.flush(); os.fsync(fd)
    xs=[]
    for i in range(N):
        o=random.randrange(0,size)
        t=time.perf_counter()
        b=mm[o]|(1<<random.randrange(8))
        if use_pwrite: os.pwrite(fd,bytes([b]),o)
        else: mm[o]=b
        os.fdatasync(fd); xs.append((time.perf_counter()-t)*1e6)
        assert mm[o]==b
    mm.close(); os.close(fd); os.unlink(p)
    return st.median(xs)
for size in (1<<20,16<<20):
    rs=[]
    for r in range(5):
        a=run(size,False); b=run(size,True); rs.append((a,b))
    a=st.median(x for x,_ in rs); b=st.median(y for _,y in rs)
    print(f"bitmap {size>>20:3d} MB: mmap {a:6.0f} us   pwrite {b:6.0f} us   ({(b/a-1)*100:+.0f}%)")
