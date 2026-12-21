# Run from a directory on a real disk (not tmpfs): python3 AUD-SPEED-marker_slot.py
import os,time
N=400
dfd=os.open(".",os.O_RDONLY)
def timeit(f):
    xs=[]
    for i in range(N):
        t=time.perf_counter(); f(i); xs.append((time.perf_counter()-t)*1e6)
    xs.sort(); return xs[N//2], xs[int(N*.9)]
body=b"K"*64
def cur(i):
    t=f"t{i}.tmp"; f=f"f{i}.m"
    m=os.open(t,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644); os.write(m,body); os.fsync(m); os.close(m)
    os.link(t,f); os.unlink(t); os.fsync(dfd)
    os.unlink(f); os.fsync(dfd)
fd=os.open("slot.mk",os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644)
os.write(fd,b"\0"*4096); os.fsync(fd); os.fsync(dfd)
def slot(i):
    os.pwrite(fd,b"\x01"+body,0); os.fdatasync(fd)
    os.pwrite(fd,b"\x00",0); os.fdatasync(fd)
def slot_pub_only(i):
    os.pwrite(fd,b"\x01"+body,0); os.fdatasync(fd)
for name,f in (("current (file create/link/unlink + 2 dir fsyncs)",cur),("slot: publish+clear (2x pwrite+fdatasync)",slot),("slot: publish only",slot_pub_only)):
    m,p=timeit(f); print(f"  {name:55} median {m:8.0f} us  p90 {p:8.0f} us")
