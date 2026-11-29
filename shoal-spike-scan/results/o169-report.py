#!/usr/bin/env python3
"""O169's report: what a paced walk's archive reads fault, by where their buffers are freed.

Reads every run's lines under a results directory (`runs/<round>-<side>[-traced]/lines.jsonl`, which
`o169-lab.sh` writes) and prints, by arm and side, each figure a mebibyte read as the median of the timed
rounds with its range, whether two arms' or two sides' ranges are disjoint, and the traced rounds' faults
by kind of thread. Run it with `python3 -I`:

    python3 -I shoal-spike-scan/results/o169-report.py ../shoal-benchmarks/shoal-spike-scan/results/o169
"""

import json
import pathlib
import statistics
import sys

# the arms in the order the record reads them, and the sides
ARMS = ["walk", "kept-none", "partitions", "partitions-1"]
SIDES = {"A": "mimalloc's default purge delay", "B": "a purge delay of 100 ms"}
PACES = {
    "product": "the product's pace, its ceiling of 100 MiB a second holding the Optane",
    "share": "the ceiling lifted, the device's share of busy time holding it, as it held E4",
}
MIB = float(1 << 20)


def mebibytes(line):
    """The mebibytes an arm read: its device's, or the table's kibibyte rows where none was counted"""
    read = line.get("device_read_bytes", 0)
    if read <= 0:
        read = line.get("mebibytes", 0) * MIB
    return max(read, 1) / MIB


def thread(line, cls, field):
    """A class of threads' figure over an arm"""
    return line.get("threads", {}).get(cls, {}).get(field, 0)


def traced(line, cls, field):
    """A class of threads' traced faults over an arm"""
    return line.get("traced", {}).get(cls, {}).get(field, 0)


# each timed figure: its title and how it is taken from a line
FIGURES = [
    ("Seconds", lambda l: l["took_ms"] / 1e3),
    ("Busy, µs a MiB", lambda l: l["busy_us"] / mebibytes(l)),
    ("Pace waits, µs a MiB", lambda l: l["take_wait_us"] / mebibytes(l)),
    ("Pace waits, µs a page", lambda l: l["take_wait_us"] / max(l["scan_pages"], 1)),
    ("Learned cost, ps a byte", lambda l: l["cost_ps"]),
    ("Shards' minor faults a MiB", lambda l: thread(l, "shards", "minflt") / mebibytes(l)),
    ("io workers' minor faults a MiB", lambda l: thread(l, "io_workers", "minflt") / mebibytes(l)),
    ("Shards' cpu, ms a MiB", lambda l: thread(l, "shards", "on_cpu_ns") / 1e6 / mebibytes(l)),
    ("io workers' cpu, ms a MiB", lambda l: thread(l, "io_workers", "on_cpu_ns") / 1e6 / mebibytes(l)),
    ("Scan pages", lambda l: l["scan_pages"]),
    ("Scan reads", lambda l: l["scan_reads"]),
    ("MiB read", mebibytes),
]

# each traced figure, by class of thread
TRACED = [
    ("Shards' pins a MiB", lambda l: traced(l, "shards", "pins") / mebibytes(l)),
    ("Shards' pins, µs a MiB", lambda l: traced(l, "shards", "pin_ns") / 1e3 / mebibytes(l)),
    ("Shards' touches a MiB", lambda l: traced(l, "shards", "touches") / mebibytes(l)),
    ("Shards' touches, µs a MiB", lambda l: traced(l, "shards", "touch_ns") / 1e3 / mebibytes(l)),
    ("io workers' pins a MiB", lambda l: traced(l, "io_workers", "pins") / mebibytes(l)),
    ("io workers' pins, µs a MiB", lambda l: traced(l, "io_workers", "pin_ns") / 1e3 / mebibytes(l)),
    ("io workers' touches a MiB", lambda l: traced(l, "io_workers", "touches") / mebibytes(l)),
    ("Client's touches a MiB", lambda l: traced(l, "client", "touches") / mebibytes(l)),
    ("Busy, µs a MiB (traced)", lambda l: l["busy_us"] / mebibytes(l)),
]


def load(root):
    """Every run's lines, timed and traced apart"""
    timed, traced_lines = [], []
    for path in sorted(pathlib.Path(root).glob("runs/*/lines.jsonl")):
        is_traced = path.parent.name.endswith("-traced")
        for text in path.read_text().splitlines():
            if text.strip():
                (traced_lines if is_traced else timed).append(json.loads(text))
    return timed, traced_lines


def values(lines, side, arm, take, pace):
    """A figure's values over the rounds of one arm, side and pace"""
    return [
        take(line)
        for line in lines
        if line.get("side") == side and line.get("arm") == arm and line.get("pace", "product") == pace
    ]


def summary(vals):
    """A median and its range"""
    if not vals:
        return "-"
    return f"{statistics.median(vals):.4g} [{min(vals):.4g}, {max(vals):.4g}]"


def disjoint(left, right):
    """Whether two ranges are disjoint, and which way"""
    if not left or not right:
        return "-"
    if max(left) < min(right):
        return "below, disjoint"
    if min(left) > max(right):
        return "above, disjoint"
    return "overlap"


def ratio(left, right):
    """The ratio of two medians"""
    if not left or not right or statistics.median(right) == 0:
        return "-"
    return f"{statistics.median(left) / statistics.median(right):.3f}"


def main():
    if len(sys.argv) != 2:
        sys.exit("usage: o169-report.py <results directory>")
    timed, traced_lines = load(sys.argv[1])
    rounds = sorted({line.get("round") for line in timed})
    print(f"# O169's figures\n\nTimed rounds: {len(rounds)} ({', '.join(str(r) for r in rounds)}). "
          f"A figure is the median of the rounds with its range in brackets.\n")
    for pace, pace_label in PACES.items():
        if not any(line.get("pace", "product") == pace for line in timed):
            continue
        print(f"## At {pace_label}\n")
        for side, label in SIDES.items():
            print(f"### Side {side}: {label}\n")
            print("| Figure | " + " | ".join(ARMS) + " |")
            print("| --- |" + " ---: |" * len(ARMS))
            for title, take in FIGURES:
                cells = [summary(values(timed, side, arm, take, pace)) for arm in ARMS]
                print(f"| {title} | " + " | ".join(cells) + " |")
            print()
            print("Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):\n")
            print("| Figure | " + " | ".join(arm for arm in ARMS if arm != "kept-none") + " |")
            print("| --- |" + " --- |" * (len(ARMS) - 1))
            for title, take in FIGURES[:9]:
                base = values(timed, side, "kept-none", take, pace)
                cells = []
                for arm in ARMS:
                    if arm == "kept-none":
                        continue
                    arm_vals = values(timed, side, arm, take, pace)
                    cells.append(f"{ratio(arm_vals, base)}, {disjoint(arm_vals, base)}")
                print(f"| {title} | " + " | ".join(cells) + " |")
            print()
        print("### Side B against side A, each arm (ratio of medians, ranges)\n")
        print("| Figure | " + " | ".join(ARMS) + " |")
        print("| --- |" + " --- |" * len(ARMS))
        for title, take in FIGURES[:9]:
            cells = []
            for arm in ARMS:
                a, b = values(timed, "A", arm, take, pace), values(timed, "B", arm, take, pace)
                cells.append(f"{ratio(b, a)}, {disjoint(b, a)}")
            print(f"| {title} | " + " | ".join(cells) + " |")
        print()
    if traced_lines:
        print("## The traced rounds: every fault in `handle_mm_fault`, a pin (no registers) apart from a touch\n")
        print("One round a side; its timings are the tracer's as much as the arm's, and are not compared.\n")
        for pace, pace_label in PACES.items():
            if not any(line.get("pace", "product") == pace for line in traced_lines):
                continue
            for side, label in SIDES.items():
                print(f"### Side {side}, at {pace_label}\n")
                print("| Figure | " + " | ".join(ARMS) + " |")
                print("| --- |" + " ---: |" * len(ARMS))
                for title, take in TRACED:
                    cells = []
                    for arm in ARMS:
                        vals = values(traced_lines, side, arm, take, pace)
                        cells.append(f"{statistics.median(vals):.4g}" if vals else "-")
                    print(f"| {title} | " + " | ".join(cells) + " |")
                print()

if __name__ == "__main__":
    main()
