"""Item 448's fix direction: one merge a level beside one another, the shard's merge speed shared evenly among them.

Run as `python3 -I i448-levels.py <speed>...`, as i448-model.py is.
"""
import sys
FAN = 4
def plan(r, busy, levels):
    best = None
    for f in range(len(r) - FAN, -1, -1):
        l = r[f][0]
        if l in levels or (best is not None and l >= best[0]):
            continue
        if all(x == l for x, _ in r[f:f + FAN]) and not any(busy[f:f + FAN]):
            best = (l, (f, f + FAN, l + 1))
    return best and best[1]
for R in map(int, sys.argv[1:]):
    runs, busy, ms = [], [], []
    most = at = over = None
    most = 0
    for c in range(1, 100001):
        runs.insert(0, (0, 1)); busy.insert(0, False)
        for m in ms:
            m[0] += 1; m[1] += 1
        if ms:
            share = R / len(ms)
            for m in ms:
                m[3] -= share
        while True:
            done = sorted((m for m in ms if m[3] <= 0), key=lambda m: -m[0])
            for m in done:
                f, t, l, _ = m
                runs[f:t] = [(l, sum(e for _, e in runs[f:t]))]; busy[f:t] = [False]; ms.remove(m)
                for o in ms:
                    if o[0] > f:
                        o[0] -= t - f - 1; o[1] -= t - f - 1
            p = plan(runs, busy, {m[2] - 1 for m in ms})
            if not p:
                break
            for i in range(p[0], p[1]):
                busy[i] = True
            ms.append([p[0], p[1], p[2], float(sum(e for _, e in runs[p[0]:p[1]]))])
            if not done and p is None:
                break
        if len(runs) > most:
            most, at = len(runs), c
        if over is None and len(runs) > 256:
            over = c
    print(f"one merge a level, {R} commits' entries a commit's time shared: most runs {most} at commit {at}, past 256 at {over}", flush=True)
