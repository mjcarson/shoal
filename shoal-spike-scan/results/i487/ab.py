#!/usr/bin/env python3
"""Item 487's A/B report (item 486's, its runs named with their allocator too): what_an_index_step_costs' lines from host.sh's runs, the sides set beside each other.

Each run file is r<round>-<side>-<allocator>-<log>.txt (item 487's host.sh) or r<round>-<side>-<log>.txt (item 486's) and holds one line a read: `resident, round N: ...` three times, then
`after a restart, round N: ...` three times. A read's figures are its index steps, their mean on their own cpu, the
cost a key on their own cpu, and the steps past 100 us on their own cpu. The first read of each kind (round 0) reads
its pages off the device and is set apart from the two after it.

    python3 -I ab.py <dir of a host's runs> [<dir> ...]
"""

import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

LINE = re.compile(
    r"^(?P<kind>resident|after a restart), round (?P<read>\d): (?P<entries>\d+) entries in (?P<pages>\d+) pages, "
    r"(?P<steps>\d+) index steps: (?P<wall>[\d.]+) us mean by the wall, (?P<cpu>[\d.]+) us on their own cpu, "
    r"(?P<nskey>[\d.]+) ns a key on their cpu, (?P<past>\d+) past 100 us by the wall and (?P<pastcpu>\d+) on their cpu"
)
RUNS = re.compile(r"^(loaded|restarted): runs \[(?P<runs>[\d, ]+)\], open generations \[(?P<open>[\d, ]+)\]")
NAME = re.compile(r"^r(?P<round>\d+)-(?P<side>[a-z0-9]+)(?:-(?P<alloc>system|mimalloc))?-(?P<log>[a-z0-9]+)\.txt$")


def spread(values):
    """A list's median and range, as the report writes it

    Arguments:
        values: the figures
    """
    if not values:
        return ""
    med = statistics.median(values)
    low, high = min(values), max(values)
    fmt = (lambda v: f"{v:,.0f}") if max(abs(v) for v in values) >= 100 else (lambda v: f"{v:.1f}")
    if low == high:
        return fmt(med)
    return f"{fmt(med)} [{fmt(low)}, {fmt(high)}]"


def read_host(folder):
    """Every read of every run in a host's folder, by (log, kind, first or later) and side

    Arguments:
        folder: the host's runs
    """
    reads = defaultdict(lambda: defaultdict(list))
    runs = defaultdict(lambda: defaultdict(list))
    opens = defaultdict(lambda: defaultdict(list))
    for path in sorted(Path(folder).glob("r*-*-*.txt")):
        name = NAME.match(path.name)
        if not name:
            continue
        side, log = name["side"], name["log"]
        kind_runs, kind_open = {}, {}
        for line in path.read_text().splitlines():
            ran = RUNS.match(line)
            if ran:
                kind = "resident" if line.startswith("loaded") else "after a restart"
                kind_runs[kind] = sum(int(x) for x in ran["runs"].split(","))
                kind_open[kind] = max(int(x) for x in ran["open"].split(","))
                continue
            got = LINE.match(line)
            if not got:
                continue
            first = "first" if got["read"] == "0" else "later"
            key = (log, got["kind"], first)
            reads[key][side].append(
                {
                    "steps": int(got["steps"]),
                    "cpu": float(got["cpu"]),
                    "nskey": float(got["nskey"]),
                    "pastcpu": int(got["pastcpu"]),
                }
            )
            if got["kind"] in kind_runs:
                runs[key][side].append(kind_runs[got["kind"]])
                opens[key][side].append(kind_open[got["kind"]])
    return reads, runs, opens


def main():
    """Write the report, a table a host"""
    for folder in sys.argv[1:]:
        reads, runs, opens = read_host(folder)
        sides = sorted({side for key in reads for side in reads[key]}, key=lambda s: (s != "before", s))
        print(f"## {Path(folder).name}\n")
        print("Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a")
        print("shard's most open generations as its load ended or its restart began.\n")
        head = ["Logs", "Read", "Runs", "Open maps"]
        for figure in ("cost a key, ns", "mean step on its cpu, us", "steps a read", "past 100 us on their cpu"):
            for side in sides:
                head.append(f"{figure}: {side}")
        print("| " + " | ".join(head) + " |")
        print("|" + " --- |" * len(head))
        order = {"default": 0, "262144": 1, "16384": 2}
        for key in sorted(reads, key=lambda k: (order.get(k[0], 9), k[1] != "resident", k[2] != "first")):
            log, kind, first = key
            ran = sorted({r for side in runs[key] for r in runs[key][side]})
            opened = [o for side in opens[key] for o in opens[key][side]]
            row = [log, f"{kind}, {first}", ",".join(str(r) for r in ran), f"{min(opened)} to {max(opened)}" if opened else ""]
            for figure in ("nskey", "cpu", "steps", "pastcpu"):
                for side in sides:
                    row.append(spread([read[figure] for read in reads[key].get(side, [])]))
            print("| " + " | ".join(row) + " |")
        print()


if __name__ == "__main__":
    main()
