#!/usr/bin/env python3
"""Interleaved A/B runner for shard-db-bench micro-benchmarks.

    scripts/bench-ab.py <binary-A> <binary-B> <bench-name> [rounds]

Runs A, B, A, B, ... (default 5 rounds each) so slow disk drift hits both
equally, parses lines of the form
    "  insert  N=1500  median= 123.4 us   p90= 150.2 us"
and prints, per phase, the median of the per-round medians for A and B and
the change. Environment (SHARD_BENCH_COUNT, SHARD_BENCH_DIR, ...) is passed
through. A change under ~5 % is within this tool's noise; keep an
optimisation only if it clears the agreed threshold on every phase it targets.
"""
import re, statistics as st, subprocess, sys

if len(sys.argv) < 4:
    sys.exit(__doc__)
a, b, name = sys.argv[1:4]
rounds = int(sys.argv[4]) if len(sys.argv) > 4 else 5
pat = re.compile(r"^\s+(\w+)\s+N=\d+\s+median=\s*([\d.]+) us\s+p90=\s*([\d.]+) us")
res = {"A": {}, "B": {}}
for r in range(rounds):
    for tag, binary in (("A", a), ("B", b)):
        out = subprocess.run([binary, "run", name], capture_output=True, text=True)
        if out.returncode != 0:
            sys.exit(f"{tag} failed (round {r}):\n{out.stdout}\n{out.stderr}")
        for line in out.stdout.splitlines():
            m = pat.match(line)
            if m:
                res[tag].setdefault(m.group(1), []).append((float(m.group(2)), float(m.group(3))))
        print(f"round {r + 1}/{rounds} {tag} done", file=sys.stderr)
print(f"\n{name}: {rounds} interleaved rounds each (median of per-round medians)")
print(f"{'phase':10} {'A median us':>12} {'B median us':>12} {'change':>9}   {'A p90':>9} {'B p90':>9}")
for phase in res["A"]:
    am = st.median(x[0] for x in res["A"][phase]); bm = st.median(x[0] for x in res["B"][phase])
    ap = st.median(x[1] for x in res["A"][phase]); bp = st.median(x[1] for x in res["B"][phase])
    print(f"{phase:10} {am:12.1f} {bm:12.1f} {(bm - am) / am * 100:+8.1f}%   {ap:9.1f} {bp:9.1f}")
