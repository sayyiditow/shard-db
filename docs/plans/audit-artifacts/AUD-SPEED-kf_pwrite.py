import os,mmap,random,statistics as st,time
random.seed(3)
SZ=25<<20; N=800
def mk(fill):
    fd=os.open("kf.bin",os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644); os.ftruncate(fd,SZ)
    if fill:
        for o in range(0,SZ,1<<20): os.pwrite(fd,b"\0"*(1<<20),o)
        os.fsync(fd)
    return fd
def run(label,fn,pre=None):
    xs=[]
    for i in range(N):
        s=random.randrange(0,SZ//24-1)*24
        t=time.perf_counter(); fn(s); xs.append((time.perf_counter()-t)*1e6)
    xs.sort(); print(f"  {label:52} median {xs[N//2]:7.0f}  p90 {xs[int(N*.9)]:7.0f} us")
for state in ("COLD sparse (first touch)","WARM (blocks allocated+touched)"):
    print("==",state)
    warm=state.startswith("WARM")
    for name in ("mmap store+msync","mmap store+fdatasync","pwrite+fdatasync","pwrite+fdatasync, mmap reader sees it"):
        fd=mk(warm); mm=mmap.mmap(fd,SZ)
        if warm:
            for o in range(0,SZ,4096): mm[o]=mm[o]   # touch every page (dirty), then sync once
            mm.flush(); os.fsync(fd)
        if name=="mmap store+msync":
            f=lambda s:(mm.__setitem__(slice(s,s+24),b"k"*24), mm.flush(s&~4095,4096))
        elif name=="mmap store+fdatasync":
            f=lambda s:(mm.__setitem__(slice(s,s+24),b"k"*24), os.fdatasync(fd))
        elif name=="pwrite+fdatasync":
            f=lambda s:(os.pwrite(fd,b"k"*24,s), os.fdatasync(fd))
        else:
            def f(s):
                os.pwrite(fd,b"k"*24,s); os.fdatasync(fd); assert mm[s:s+24]==b"k"*24
        run(name,f); mm.close(); os.close(fd)
