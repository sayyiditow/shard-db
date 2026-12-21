"""Btree insert model: each op edits one random warm leaf page (a ~300-byte
shift inside a 4 KiB page) and the 64-byte header at page 0, then fdatasync.
Current: stores through the mapping.  Candidate: build the edited page image
from the mapping and pwrite whole page + header (what a pwrite btree would do)."""
import os,mmap,random,statistics as st,time
random.seed(3)
N=600; PG=4096
def run(size,use_pwrite):
    p=os.path.join(os.path.expanduser("~/.cache"),"bt.bin")
    fd=os.open(p,os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644)
    for o in range(0,size,1<<20): os.pwrite(fd,b"\3"*min(1<<20,size-o),o)
    os.fsync(fd); mm=mmap.mmap(fd,size)
    for o in range(0,size,PG): mm[o]=mm[o]
    mm.flush(); os.fsync(fd)
    xs=[]
    for i in range(N):
        pg=random.randrange(1,size//PG)*PG
        t=time.perf_counter()
        if use_pwrite:
            img=bytearray(mm[pg:pg+PG]); img[100:100+300]=img[110:110+300]; img[100]=i&255
            os.pwrite(fd,bytes(img),pg); os.pwrite(fd,bytes([i&255])*64,0)
        else:
            mm[pg+100:pg+400]=mm[pg+110:pg+410]; mm[pg+100]=i&255
            mm[0:64]=bytes([i&255])*64
        os.fdatasync(fd); xs.append((time.perf_counter()-t)*1e6)
    mm.close(); os.close(fd); os.unlink(p)
    return st.median(xs)
for size in (16<<20,128<<20):
    rs=[(run(size,False),run(size,True)) for _ in range(5)]
    a=st.median(x for x,_ in rs); b=st.median(y for _,y in rs)
    print(f"btree {size>>20:3d} MB: mmap {a:6.0f} us   pwrite {b:6.0f} us   ({(b/a-1)*100:+.0f}%)")
