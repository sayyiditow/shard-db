#!/usr/bin/env python3
"""Write-path profiling driver (scratch; becomes the seed of the micro-bench).

Runs one phase at a time against a private daemon, attaches `perf record`
to the daemon pid for the phase, and reports wall time, daemon CPU time
(utime+stime from /proc) and an off-CPU estimate (wall - cpu).
Usage: profile_write.py <phase> [N]
"""
import os, sys, json, socket, subprocess, time, shutil, signal

BIN = os.environ.get("SHARD_BIN", "/tmp/claude-1000/prof/build/bin/shard-db")
RUN = os.environ.get("RUN_DIR", "/tmp/claude-1000/prof/run")
PORT = 28800 + (os.getpid() % 150)
PHASE = sys.argv[1]
N = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
PERF = os.environ.get("PERF", "1") == "1"

shutil.rmtree(RUN, ignore_errors=True)
os.makedirs(RUN)
open(RUN + "/db.env", "w").write(
    f'export DB_ROOT="{RUN}/db"\nexport PORT={PORT}\nexport TIMEOUT=0\n'
    f'export LOG_DIR="{RUN}/logs"\nexport LOG_LEVEL=1\nexport THREADS=16\nexport TLS_ENABLE=0\n')
daemon = subprocess.Popen([BIN, "server"], cwd=RUN, stdout=open(RUN + "/out.txt", "a"),
                          stderr=subprocess.STDOUT)
import atexit
atexit.register(lambda: (daemon.kill() if daemon.poll() is None else None))
for _ in range(200):
    if daemon.poll() is not None:
        sys.exit("daemon exited: " + open(RUN + "/out.txt").read())
    try:
        socket.create_connection(("127.0.0.1", PORT), timeout=1).close()
        break
    except OSError:
        time.sleep(0.1)
assert daemon.poll() is None


class Conn:
    def __init__(self):
        self.s = socket.create_connection(("127.0.0.1", PORT), timeout=300)
        self.buf = b""

    def q(self, o):
        data = (o if isinstance(o, str) else json.dumps(o)) + "\n"
        self.s.sendall(data.encode())
        while not self.buf.endswith(b"\0\n"):
            d = self.s.recv(1 << 20)
            if not d:
                break
            self.buf += d
        r, self.buf = self.buf[:-2].decode(errors="replace"), b""
        return r


c = Conn()
F = ["name:varchar:24", "n:int", "cat:varchar:12", "amount:long"]


def mk(obj, indexes):
    r = c.q({"mode": "create-object", "dir": "default", "object": obj, "splits": 16,
             "max_key": 16, "fields": F, "indexes": indexes})
    assert "error" not in r, r


mk("ind", ["name", "n"])
mk("flat", [])


def val(i):
    return {"name": "nm%08d" % i, "n": i % 1000, "cat": "c%d" % (i % 7), "amount": i * 3}


def keys(prefix, n):
    return ["%s%09d" % (prefix, i) for i in range(n)]


def cpu_ticks():
    f = open(f"/proc/{daemon.pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def prepare():
    """Seed data a phase needs *before* measurement."""
    if PHASE in ("update_ind", "update_flat", "bupdate_ind", "bupdate_flat",
                 "delete_ind", "delete_flat", "bdelete_ind", "bdelete_flat"):
        obj = PHASE.split("_")[1]
        for chunk in range(0, N, 10000):
            recs = {k: val(i) for i, k in
                    zip(range(chunk, min(N, chunk + 10000)), keys("k", N)[chunk:chunk + 10000])}
            r = c.q({"mode": "bulk-insert", "dir": "default", "object": obj, "records": recs})
            assert "error" not in r, r


prepare()

perf = None
if PERF:
    out = os.environ.get("PERF_OUT", f"{RUN}/perf.data")
    perf = subprocess.Popen(["perf", "record", "-e", "cpu-clock", "-F", "1999", "-p", str(daemon.pid),
                             "-o", out], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(1.0)

cpu0 = cpu_ticks()
t0 = time.time()
ops = 0
obj = PHASE.split("_")[1] if "_" in PHASE else "ind"
ks = keys("k", N)

if PHASE.startswith("insert_"):
    for i, k in enumerate(ks):
        r = c.q({"mode": "insert", "dir": "default", "object": obj, "key": k, "value": val(i)})
        assert "error" not in r, r
        ops += 1
elif PHASE.startswith("binsert_"):
    CH = 10000
    for chunk in range(0, N, CH):
        recs = {ks[i]: val(i) for i in range(chunk, min(N, chunk + CH))}
        r = c.q({"mode": "bulk-insert", "dir": "default", "object": obj, "records": recs})
        assert "error" not in r, r
        ops += len(recs)
elif PHASE.startswith("update_"):
    for i, k in enumerate(ks):
        r = c.q({"mode": "update", "dir": "default", "object": obj, "key": k,
                 "value": {"n": (i * 7) % 1000, "amount": i}})
        assert "error" not in r, r
        ops += 1
elif PHASE.startswith("bupdate_"):
    CH = 10000
    for chunk in range(0, N, CH):
        recs = {ks[i]: {"n": (i * 7) % 1000, "amount": i} for i in range(chunk, min(N, chunk + CH))}
        r = c.q({"mode": "bulk-update", "dir": "default", "object": obj, "records": recs})
        assert "error" not in r, r
        ops += len(recs)
elif PHASE.startswith("delete_"):
    for k in ks:
        r = c.q({"mode": "delete", "dir": "default", "object": obj, "key": k})
        assert "error" not in r, r
        ops += 1
elif PHASE.startswith("bdelete_"):
    CH = 10000
    for chunk in range(0, N, CH):
        r = c.q({"mode": "bulk-delete", "dir": "default", "object": obj, "keys": ks[chunk:chunk + CH]})
        assert "error" not in r, r
        ops += min(CH, N - chunk)
else:
    sys.exit("unknown phase " + PHASE)

wall = time.time() - t0
cpu = cpu_ticks() - cpu0
if perf:
    perf.send_signal(signal.SIGINT)
    perf.wait()
daemon.terminate()
try:
    daemon.wait(20)
except Exception:
    daemon.kill()
print(f"{PHASE:14} N={ops:7d} wall={wall:7.2f}s  {ops / wall:10.0f} ops/s  "
      f"{wall / ops * 1e6:8.1f} us/op  daemon_cpu={cpu:6.2f}s ({cpu / wall * 100:4.0f}% of wall)"
      f"  cpu/op={cpu / ops * 1e6:7.1f}us  offcpu/op={(wall - cpu) / ops * 1e6:7.1f}us")
