"""Segment tombstone (T): flip flag byte (offset+18) of an OLD record that sits at
a random, warm (written, synced, clean) page of a segment file, then make it
durable. Current: mmap store + msync(range) + fdatasync. Candidate: pwrite + fdatasync."""
import os,mmap,random,statistics as st,time
random.seed(11)
N=600
def run(size,use_pwrite):
    p=os.path.join(os.path.expanduser("~/.cache"),"tomb.bin")
    fd=os.open(p,os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644)
    for o in range(0,size,1<<20): os.pwrite(fd,b"\1"*min(1<<20,size-o),o)
    os.fsync(fd); mm=mmap.mmap(fd,size)
    for o in range(0,size,4096): mm[o]=mm[o]   # fault pages in, like a warm segcache map
    mm.flush(); os.fsync(fd)
    xs=[]
    for i in range(N):
        o=random.randrange(0,size-64)&~7
        t=time.perf_counter()
        if use_pwrite:
            os.pwrite(fd,b"\2",o+18)
        else:
            mm[o+18]=2
            mm.flush(o&~4095,4096)
        os.fdatasync(fd); xs.append((time.perf_counter()-t)*1e6)
        assert mm[o+18]==2
    mm.close(); os.close(fd); os.unlink(p)
    return st.median(xs)
for size in (16<<20,128<<20):
    rs=[(run(size,False),run(size,True)) for _ in range(5)]
    a=st.median(x for x,_ in rs); b=st.median(y for _,y in rs)
    print(f"segment {size>>20:3d} MB: mmap+msync {a:6.0f} us   pwrite {b:6.0f} us   ({(b/a-1)*100:+.0f}%)")
