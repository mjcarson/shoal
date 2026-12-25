"""X43's leg 4: a host's device I/O by arm of one Big capture, from the samples m23-lab.sh keeps

    python3 -I shoal-spike-scan/results/x43/whole-disk.py <capture> <samples-host.log.gz> <host> <device>

The samples are /proc/diskstats at each `@ <unix time>` mark; an arm's figures are the counters' change over its
window from 2 s past its start, read from the capture's `started_at` and its seconds. It found the paced stream's
writes keeping a 970 EVO's Standard I/O within the gate's hold through Big's arm alone.
"""
import json, gzip, sys, datetime
cap = sys.argv[1]; samples = sys.argv[2]; host = sys.argv[3]; dev = sys.argv[4]
d = json.load(open(cap + '/bench.json'))
wins = []
for i, arm in enumerate(d['arms']):
    for r in arm['runs']:
        t0 = datetime.datetime.strptime(r['started_at'], '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=datetime.timezone.utc).timestamp()
        n = len(r.get('series', []))
        wins.append((i, arm.get('name') or arm.get('label') or str(i), t0, t0 + n))
snaps = []
cur = None
for line in gzip.open(samples, 'rt'):
    if line.startswith('@'):
        cur = [float(line.split()[1]), None]; snaps.append(cur)
    else:
        f = line.split()
        if len(f) > 10 and f[2] == dev and cur is not None:
            cur[1] = [int(x) for x in f[3:]]
snaps = [s for s in snaps if s[1]]
for i, name, a, b in wins:
    inw = [s for s in snaps if a + 2 <= s[0] <= b]
    if len(inw) < 2: print(i, name, 'no samples'); continue
    s0, s1 = inw[0], inw[-1]; dt = s1[0] - s0[0]
    rd = [y - x for x, y in zip(s0[1], s1[1])]
    # fields: reads, rmerged, rsect, rms, writes, wmerged, wsect, wms, inflight, ioms, wtms, discards.., flushes(idx 14), flushms
    fl = rd[14] if len(rd) > 14 else 0
    print(f"{i} {name[:30]:30} {dt:5.1f}s reads/s {rd[0]/dt:8.0f} rMiB/s {rd[2]*512/dt/2**20:7.1f} writes/s {rd[4]/dt:7.0f} wMiB/s {rd[6]*512/dt/2**20:6.2f} flush/s {fl/dt:6.0f} busy {rd[9]/dt/10:5.1f}%")
