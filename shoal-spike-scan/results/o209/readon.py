"""O209's Zen1 reads a 1,000 partitions by side: data reads, map reads, records read on and kept."""
import json, os, statistics, sys

base = sys.argv[1]
zen1 = ("hyperion", "titan")
rows = {}
for r in range(1, 9):
    path = os.path.join(base, f"m23-r{r}-big.json")
    side = open(os.path.join(base, f"m23-r{r}-side.txt")).read().split()[1].rstrip(":")
    d = json.load(open(path))
    for arm in d["arms"]:
        name = arm["id"]
        if not name.startswith("scan/"):
            continue
        run = arm["runs"][0]
        ss = [sample for sample in run["server_series"] if "scans" in sample and all(h in sample["scans"] for h in zen1)]
        tot = {k: 0 for k in ("partitions", "reads", "map_reads", "read_on", "kept", "kept_dropped", "map_bytes", "bytes")}
        for host in zen1:
            first = ss[0]["scans"][host]["scan"]
            last = ss[-1]["scans"][host]["scan"]
            for k in tot:
                tot[k] += last[k] - first[k]
        p = tot["partitions"] / 1000
        rows.setdefault((name, side), []).append({
            "data reads": (tot["reads"] - tot["map_reads"]) / p,
            "map reads": tot["map_reads"] / p,
            "read_on": tot["read_on"] / p,
            "kept": tot["kept"] / p,
            "kept_dropped": tot["kept_dropped"] / p,
            "bytes a partition": tot["bytes"] / tot["partitions"],
        })
for (name, side), vals in sorted(rows.items()):
    out = []
    for k in vals[0]:
        xs = sorted(v[k] for v in vals)
        out.append(f"{k} {statistics.median(xs):.3f} [{xs[0]:.3f}, {xs[-1]:.3f}]")
    print(name, side, "| " + " | ".join(out))
