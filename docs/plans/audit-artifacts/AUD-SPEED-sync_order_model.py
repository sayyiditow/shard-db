#!/usr/bin/env python3
"""Exhaustive durable-state model for the commit window recovery rule (AUD-SPEED item 2).

State after the marker M is durable (marker implies payload P durable):
  A  new flag=1 durable        I  index apply durable        K  kf slot durable
  T  old flag=2 durable        (T only exists for update/delete)
Replay model transcribes kf_marker_replay_{upsert,delete}_entry_locked (slotcask.c):
  upsert: step0 flag0->1; if has_old and OLD already flag2 -> success ONLY IF kf==NEW
          (no index diff!); else kf->NEW, index diff, T.
  delete: if OLD flag2 -> success ONLY IF kf tombstoned (no index diff!);
          else index diff, verify/tombstone kf, T.
Outcome is CORRECT iff final (A,I,K,T) are all durable-equivalent to done; SILENT-DAMAGE
if replay reports success while some of A,I,K is missing; FAIL-CLOSED if replay refuses.
"""
import itertools, sys

def replay(op, has_old, A, I, K, T):
    if op == "delete":
        if T:                       # Gap B shortcut: seg tombstoned
            return ("ok", dict(A=True, I=I, K=K, T=True)) if K else ("fail", None)
        # normal path: diff index, tombstone kf (idempotent if K already), tombstone seg
        return "ok", dict(A=True, I=True, K=True, T=True)
    # upsert
    A = True                        # step 0 activates if flag==0
    if has_old and T:               # Gap C shortcut
        return ("ok", dict(A=A, I=I, K=K, T=True)) if K else ("fail", None)
    return "ok", dict(A=True, I=True, K=True, T=True)

def verdict(op, has_old, S, T):
    A, I, K = (x in S for x in "AIK")
    r, st = replay(op, has_old, A, I, K, T)
    if r == "fail": return "FAIL-CLOSED"
    return "CORRECT" if all(st.values()) else "SILENT-DAMAGE"

def run(name, reachable):
    bad = 0
    for op, has_old in (("insert", False), ("update", True), ("delete", True)):
        for k in range(4):
            for S in itertools.combinations("AIK", k):
                for T in ([False, True] if has_old else [False]):
                    if not reachable(set(S), T): continue
                    if op == "delete" and "A" in S: continue   # delete has no A
                    v = verdict(op, has_old, set(S), T)
                    if v != "CORRECT":
                        bad += 1
                        print(f"  {name}: {op:6} durable={''.join(S) or '-':3} T={int(T)} -> {v}")
    print(f"{name}: non-correct reachable states = {bad}")
    return bad

# (a) Early T (pre-ENG-5): T may be durable with any subset -> model must flag it (validates the model).
early = run("early-T (ENG-5 bug)", lambda S, T: True)
# (b) Current schedule: syncs I, K, A, T in order; T stored only after all three synced.
#     Any subset of A,I,K can be durable via kernel writeback of the earlier *stores*; T durable => A,I,K durable.
cur = run("current order", lambda S, T: (not T) or S >= {"A", "I", "K"})
# (c) Proposed: A,I,K syncs issued in parallel, T stored+synced strictly after all three return.
#     Reachable set identical to (b): the stores all precede the syncs in both schedules.
new = run("parallel A|I|K, T after", lambda S, T: (not T) or S >= {"A", "I", "K"})
sys.exit(0 if (early > 0 and cur == 0 and new == 0) else 1)
