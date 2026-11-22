"""Item 448: the runs an order index holds when one merge runs at a time, each taking a time by its entries.

Run as `python3 -I i448-model.py <speed>...`, a speed the commits' entries a merge reads in a commit's time; it
prints the most runs over 100,000 commits of one size and the first commit past a manifest's 256.
"""
import math, sys
FAN = 4
def plan(r):
    best = None
    for f in range(len(r) - FAN, -1, -1):
        l = r[f][0]
        if (best is None or l < best[0]) and all(x == l for x, _ in r[f:f + FAN]):
            best = (l, (f, f + FAN, l + 1))
    return best and best[1]
for R in map(int, sys.argv[1:]):
    runs = []; m = None; most = 0; at = None; over = None
    for c in range(1, 100001):
        runs.insert(0, (0, 1))
        if m: m = [m[0] + 1, m[1] + 1, m[2], m[3] - 1]
        while True:
            if m and m[3] <= 0:
                f, t, l, _ = m; runs[f:t] = [(l, sum(e for _, e in runs[f:t]))]; m = None
            elif m: break
            else:
                p = plan(runs)
                if not p: break
                m = [p[0], p[1], p[2], math.ceil(sum(e for _, e in runs[p[0]:p[1]]) / R)]
        if len(runs) > most: most = len(runs); at = c
        if over is None and len(runs) > 256: over = c
    print(f"a merge reads {R} commits' entries in a commit's time: most runs {most} at commit {at}, past 256 at {over}", flush=True)
