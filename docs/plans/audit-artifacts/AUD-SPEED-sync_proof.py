import os,time,mmap,random,threading,statistics as st
random.seed(7)
def avg(fn,n):
    xs=[]
    for i in range(n):
        t=time.perf_counter(); fn(i); xs.append((time.perf_counter()-t)*1e6)
    return st.mean(xs), st.median(xs)
def row(label,fn,n): m,md=avg(fn,n); print(f"  {label:58} mean {m:8.0f}  median {md:8.0f} us")
def mkfile(name,size,fill):
    fd=os.open(name,os.O_RDWR|os.O_CREAT|os.O_TRUNC,0o644); os.ftruncate(fd,size)
    t=time.perf_counter()
    if fill:
        buf=b"\0"*(1<<20)
        for off in range(0,size,1<<20): os.pwrite(fd,buf,off)
        os.fsync(fd)
    return fd,(time.perf_counter()-t)
print("== ITEM 1: cost of making blocks cheap to sync (segment 128MB append, keyfile 25MB random slots)")
N=1500
# segment: sequential append of 120B records
fd,_=mkfile("seg_sparse",128<<20,False)
row("segment append 120B + fdatasync, SPARSE",lambda i:(os.pwrite(fd,b"r"*120,i*120),os.fdatasync(fd)),N)
fd,z=mkfile("seg_zero",128<<20,True)
row("segment append 120B + fdatasync, ZERO-FILLED",lambda i:(os.pwrite(fd,b"r"*120,i*120),os.fdatasync(fd)),N)
print(f"    one-time zero-fill of 128MB segment: {z*1000:.0f} ms")
# ahead-of-head chunking: zero 1MB ahead every 1MB of use (amortised)
fd,_=mkfile("seg_ahead",128<<20,False)
state={"filled":0}
def ahead(i):
    off=i*120
    if off+120>state["filled"]:
        buf=b"\0"*(1<<20); os.pwrite(fd,buf,state["filled"]); state["filled"]+=1<<20; os.fdatasync(fd)
    os.pwrite(fd,b"r"*120,off); os.fdatasync(fd)
row("segment append, zero 1MB AHEAD of head (amortised)",ahead,N)
# keyfile: random 24B slot updates via mmap+msync
for label,fill in (("SPARSE",False),("ZERO-FILLED",True)):
    fd,z=mkfile("kf_"+label,25<<20,fill)
    mm=mmap.mmap(fd,25<<20)
    def kf(i):
        slot=random.randrange(0,(25<<20)//24-1)*24; mm[slot:slot+24]=b"k"*24; mm.flush(slot&~4095,4096)
    row(f"keyfile random 24B slot + msync, {label}",kf,N)
    if fill: print(f"    one-time zero-fill of 25MB keyfile: {z*1000:.0f} ms")
    mm.close(); os.close(fd)

print("== ITEM 2: serial vs parallel independent syncs (seg fdatasync + marker-content fsync)")
for label,fill in (("sparse seg",False),("zero-filled seg",True)):
    sfd,_=mkfile("s2_"+label,128<<20,fill)
    def serial(i):
        os.pwrite(sfd,b"r"*120,i*4096); os.fdatasync(sfd)
        m=os.open(f"m{i}.tmp",os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644); os.write(m,b"x"*48); os.fsync(m); os.close(m); os.unlink(f"m{i}.tmp")
    def parallel(i):
        os.pwrite(sfd,b"r"*120,(i+5000)*4096)
        def a(): os.fdatasync(sfd)
        def b():
            m=os.open(f"p{i}.tmp",os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644); os.write(m,b"x"*48); os.fsync(m); os.close(m); os.unlink(f"p{i}.tmp")
        t=threading.Thread(target=a); t.start(); b(); t.join()
    row(f"serial   fdatasync(seg) then fsync(marker file), {label}",serial,400)
    row(f"parallel fdatasync(seg) || fsync(marker file),   {label}",parallel,400)

print("== ITEM 4: marker publish/retire variants (dir fsyncs are the expensive part)")
dfd=os.open(".",os.O_RDONLY)
def cycle(sync_file,retire_sync):
    def f(i):
        t=f"t{i}.tmp"
        m=os.open(t,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o644); os.write(m,b"x"*48); sync_file(m); os.close(m)
        os.link(t,f"f{i}.m"); os.unlink(t); os.fsync(dfd)        # publish (one dir fsync covers link+unlink)
        os.unlink(f"f{i}.m")
        if retire_sync: os.fsync(dfd)                               # retire
    return f
row("current: fsync(file), dirsync publish, dirsync retire",cycle(os.fsync,True),300)
row("fdatasync(file) instead of fsync(file)",cycle(os.fdatasync,True),300)
row("(ACID-UNSAFE until proven) no dirsync on retire",cycle(os.fsync,False),300)
