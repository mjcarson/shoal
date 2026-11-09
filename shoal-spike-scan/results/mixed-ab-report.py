"""O151's mixed bench side against side: round 14's load and mixed bench on a TMDB side cluster in each WAL mode

Reads the side-rounds `m23-lab.sh fetch` copied for MIXED_ONLY=1 into <out>/mixed/mixed-r<n>-<side>/: the side and
its WAL mode (side.txt), when the load began and ended and the bench ended (times.txt), the loader's `drive` summary
(drive.json) and every host's /proc/diskstats each second (samples-<host>.log.gz). Prints every round, then each
figure's sides as a median and the range of its rounds, their ratio and whether the ranges are disjoint, the rule an
A/B is judged by.

    python3 -I shoal-spike-scan/results/mixed-ab-report.py shoal-spike-scan/results/o151-mixed/mixed
    python3 -I shoal-spike-scan/results/mixed-ab-report.py <out>/mixed --pair A,C   # a third side (O147)

Since O147's A/B a run may name three sides; `--pair X,Y` compares side Y with side X, A against B unless named.
"""

import gzip
import json
import os
import re
import sys

# the hosts whose whole NVMe counts its flushes (europa's Optane writes through and flushes nothing)
FLUSH_HOSTS = ("titan", "hyperion")
# the mixed bench's kinds, in the order a row prints them
KINDS = ("get", "keyword", "update", "insert")


def median_range(values):
    """A list's median and its range, or None for an empty one

    Arguments:
        values: the values
    """
    values = sorted(value for value in values if value is not None)
    if not values:
        return None
    middle = len(values) // 2
    median = values[middle] if len(values) % 2 else (values[middle - 1] + values[middle]) / 2
    return median, values[0], values[-1]


def disjoint(one, other):
    """Whether two ranges share no value

    Arguments:
        one: a (median, low, high)
        other: another
    """
    return one[2] < other[1] or other[2] < one[1]


def nvme_flushes(path, low, high):
    """A host's whole NVMe's flushes a second between two times, from its samples

    The samples are m23-fall-sample.sh's, every host's /proc/diskstats each second after a line `@ <unix seconds>`;
    a flush is the 18th stat of a whole device's line. None without two samples inside the window.

    Arguments:
        path: the host's samples
        low: the window's start, unix seconds
        high: its end
    """
    if not os.path.exists(path):
        return None
    points = []
    at = None
    with gzip.open(path, "rt") as handle:
        for line in handle:
            if line.startswith("@ "):
                at = float(line.split()[1])
                continue
            fields = line.split()
            if at is not None and len(fields) > 18 and fields[2] == "nvme0n1":
                points.append((at, int(fields[18])))
    inside = [point for point in points if low <= point[0] <= high]
    if len(inside) < 2 or inside[-1][0] <= inside[0][0]:
        return None
    return (inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0])


def round_figures(directory):
    """One side-round's figures, by name, and its side

    Arguments:
        directory: the side-round's directory
    """
    side_line = open(os.path.join(directory, "side.txt")).read()
    side = side_line.split(":")[0].split()[-1]
    wal = re.search(r"wal \[([^\]]*)\]", side_line)
    times = {}
    for line in open(os.path.join(directory, "times.txt")):
        key, value = line.split()
        times[key] = float(value)
    drive = json.load(open(os.path.join(directory, "drive.json")))
    total = drive.get("total") or {}
    figures = {
        "load s": times["load_end"] - times["load_start"],
        "mixed ops/s": sum((total.get(kind) or {}).get("per_sec", 0) for kind in total),
        # a kind's errors are a count by code
        "errors": sum(sum(((total.get(kind) or {}).get("errors") or {}).values()) for kind in total),
    }
    # each kind's rate and its tail
    for kind in KINDS:
        stats = total.get(kind) or {}
        figures[f"{kind}/s"] = stats.get("per_sec")
        figures[f"{kind} p99 ms"] = stats.get("p99_ms")
    # and each Zen1 host's flushes over the load and over the bench, its window the bench's own seconds before its end
    drive_end = times["drive_end"]
    drive_start = drive_end - (drive.get("seconds") or 0)
    for host in FLUSH_HOSTS:
        samples = os.path.join(directory, f"samples-{host}.log.gz")
        figures[f"{host} flushes/s, load"] = nvme_flushes(samples, times["load_start"], times["load_end"])
        figures[f"{host} flushes/s, bench"] = nvme_flushes(samples, drive_start, drive_end)
    return side, (wal.group(1) if wal else "?"), figures


def number(value):
    """A figure as a row prints it

    Arguments:
        value: the figure, or None
    """
    if value is None:
        return "-"
    if abs(value) >= 1000:
        return f"{value:,.0f}"
    if abs(value) >= 100:
        return f"{value:.1f}"
    return f"{value:.3g}"


def main(root, first="A", second="B"):
    """Print the report for one results directory's side-rounds

    Arguments:
        root: the directory holding mixed-r<n>-<side>/
        first: the side the other is compared with
        second: the side compared with it
    """
    rounds = []
    for name in sorted(os.listdir(root), key=lambda name: int(re.search(r"-r(\d+)-", name).group(1))):
        if name.startswith("mixed-r") and os.path.isdir(os.path.join(root, name)):
            side, wal, figures = round_figures(os.path.join(root, name))
            rounds.append((name, side, wal, figures))
    if not rounds:
        sys.exit(f"no side-rounds under {root}")
    names = list(rounds[0][3].keys())
    # every round
    print("### Every round\n")
    print("| Round | Side | WAL | " + " | ".join(names) + " |")
    print("| --- | --- | --- | " + " | ".join("---" for _ in names) + " |")
    for name, side, wal, figures in rounds:
        print(f"| {name} | {side} | {wal} | " + " | ".join(number(figures[key]) for key in names) + " |")
    # the sides against each other
    walls = {side: wal for _, side, wal, _ in rounds}
    print(f"\n### Side {first} ({walls.get(first)}) against side {second} ({walls.get(second)})\n")
    print(f"| Figure | {first}, median [range] | {second}, median [range] | {second}/{first} | Disjoint |")
    print("| --- | --- | --- | --- | --- |")
    for key in names:
        sides = {}
        for side in (first, second):
            sides[side] = median_range([figures[key] for _, s, _, figures in rounds if s == side])
        a, b = sides[first], sides[second]
        if a is None or b is None:
            print(f"| {key} | - | - | - | - |")
            continue
        ratio = b[0] / a[0] if a[0] else None
        print(f"| {key} | {number(a[0])} [{number(a[1])}, {number(a[2])}] | {number(b[0])} [{number(b[1])}, "
              f"{number(b[2])}] | {number(ratio) if ratio is not None else '-'} | {'yes' if disjoint(a, b) else 'no'} |")


if __name__ == "__main__":
    args = sys.argv[1:]
    # the pair of sides compared, A against B unless named
    pair = ("A", "B")
    if "--pair" in args:
        at = args.index("--pair")
        pair = tuple(args[at + 1].split(","))
        del args[at:at + 2]
    if len(args) != 1:
        sys.exit("usage: mixed-ab-report.py <out>/mixed [--pair X,Y]")
    main(args[0], *pair)
