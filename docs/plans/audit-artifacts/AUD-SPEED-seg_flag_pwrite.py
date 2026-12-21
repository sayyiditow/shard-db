"""Segment activation flag flip: the record was just stored through the mapping
and synced (P); A flips one flag byte in the same, now clean, page and syncs.
Compare the A step done as mmap store vs pwrite (P identical in both)."""
import os,mmap,random,statistics as st,sys
random.seed(5)
SZ=64<<20; N=600; REC=96
def run(use_pwrite):
    d=os.environ.get("D",os.path.expanduser("~/.cache"))
    p=os.path.join(d,"seg.bin")
    fd=os.open(p,os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644); os.ftruncate(fd,SZ)   # sparse, like a segment
    mm=mmap.mmap(fd,SZ); import time
    tp=[];ta=[]; off=0
    for i in range(N):
        off=(off+REC+random.randrange(0,64)*8)&~7
        t=time.perf_counter(); mm[off:off+REC]=bytes([7])*REC; os.fdatasync(fd); tp.append((time.perf_counter()-t)*1e6)
        t=time.perf_counter()
        if use_pwrite: os.pwrite(fd,b"\1",off+18)
        else: mm[off+18]=1
        os.fdatasync(fd); ta.append((time.perf_counter()-t)*1e6)
        assert mm[off+18]==1
    mm.close(); os.close(fd); os.unlink(p)
    return st.median(tp),st.median(ta)
for rnd in range(7):
    a=run(False); b=run(True)
    print(f"round {rnd}: P {a[0]:6.0f}/{b[0]:6.0f}   A mmap {a[1]:6.0f} us   A pwrite {b[1]:6.0f} us   ({(b[1]/a[1]-1)*100:+.0f}%)")
