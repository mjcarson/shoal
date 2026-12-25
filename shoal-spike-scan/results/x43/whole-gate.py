"""X43's leg 4: side B's gate by arm, from a member's `x43 gate` journal lines over one Big capture

    journalctl -u shoal-m23 --since <capture start> --until <its end> -o cat > gate.log
    python3 -I shoal-spike-scan/results/x43/whole-gate.py <LAB>/captures/m23-r<N>-big gate.log

Each line carries the process's takes the gate let on unpaced (open) and held to the share (held) since the node
started, logged at most every 10 s; an arm's figures are the counters' change from the last line before it to the
last line within it, its window read from the capture's `started_at` and its seconds.
"""
import json, sys, datetime, re
cap = sys.argv[1]; logf = sys.argv[2]
d = json.load(open(cap + '/bench.json'))
def ts(s): return datetime.datetime.strptime(s, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc).timestamp()
wins = []
for i, arm in enumerate(d['arms']):
    for r in arm['runs']:
        t0 = ts(r['started_at']); n = len(r.get('series', []))
        wins.append((i, t0, t0 + n))
pts = []
for line in open(logf):
    line = re.sub(r'\x1b\[[0-9;]*m', '', line)
    m = re.search(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)Z\s+WARN.*x43 gate" open=(\d+) held=(\d+)', line)
    if not m: continue
    t = datetime.datetime.strptime(m.group(1)[:26], '%Y-%m-%dT%H:%M:%S.%f').replace(tzinfo=datetime.timezone.utc).timestamp()
    pts.append((t, int(m.group(2)), int(m.group(3))))
for i, a, b in wins:
    inw = [p for p in pts if a <= p[0] <= b + 5]
    pre = [p for p in pts if p[0] < a]
    if not inw: print(i, 'no lines'); continue
    base = pre[-1] if pre else (a, 0, 0)
    last = inw[-1]
    o = last[1] - base[1]; h = last[2] - base[2]
    if o < 0 or h < 0: o, h = last[1], last[2]
    print(f"arm {i}: open {o} held {h} open share {o/max(1,o+h):.3f}")
