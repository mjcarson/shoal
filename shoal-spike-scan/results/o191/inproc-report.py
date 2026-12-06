#!/usr/bin/env python3
"""O191's in-process report: each harness's runs, reading on held against on, from inproc.sh's output.

    python3 -I shoal-spike-scan/results/o191/inproc-report.py <inproc directory>

`merge.txt` holds what_a_merge_costs's JSON lines (scan_cpu.rs, SHOAL_O191_AB): for every table, state and way it
gives, a side each, the archive reads a walk, the shard threads' cpu and their kernel time a row, the wall, and the
records read on and kept; `listing.txt` holds what_a_scattered_listing_reads's JSON lines, from which it gives the
archived entries a device read, the device bytes an entry and the entries a second. Each figure is its median and
range a side, on over held, and whether the ranges are disjoint.
"""

import json
import pathlib
import statistics
import sys


def spread(values):
    """A figure's median and range as text, and the three numbers"""
    values = sorted(values)
    median = statistics.median(values)
    # whole numbers past a thousand, four figures below
    shown = (lambda value: f"{value:,.0f}") if abs(median) >= 1000 else (lambda value: f"{value:,.4g}")
    return f"{shown(median)} [{shown(values[0])}, {shown(values[-1])}]", median, values[0], values[-1]


def compare(held, on):
    """One figure's row: held, on, on over held, and whether their ranges are disjoint"""
    held_text, held_median, held_lo, held_hi = spread(held)
    on_text, on_median, on_lo, on_hi = spread(on)
    ratio = f"{on_median / held_median:.3f}" if held_median else "-"
    disjoint = "yes" if on_hi < held_lo or on_lo > held_hi else "no"
    return held_text, on_text, ratio, disjoint


def lines(path):
    """Every JSON line of a harness's output"""
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("{"):
            out.append(json.loads(line))
    return out


def merge_report(path):
    """what_a_merge_costs's figures by table, state and way, a side each"""
    runs = lines(path)
    figures = {
        "reads a walk": lambda run: run["reads"] / max(run["walks"], 1),
        "shard cpu ns a row": lambda run: run["shards_cpu_ns"] / run["rows"],
        "shard kernel ns a row": lambda run: run["shard_threads"]["system_ns"] / run["rows"],
        "wall s": lambda run: run["seconds"],
        "read on a scan": lambda run: run["records_read_on"],
        "kept a scan": lambda run: run["kept_records"],
    }
    groups = {}
    for run in runs:
        key = (run["state"], run["body_bytes"], run["rows"], run["way"])
        groups.setdefault(key, {"held": [], "on": []})[run["read_on"]].append(run)
    print("## what_a_merge_costs, reading on held against on")
    print()
    print("| State | Item | Rows | Way | Figure | Held | On | On / held | Disjoint |")
    print("| --- | ---: | ---: | --- | --- | ---: | ---: | ---: | --- |")
    for (state, body, rows, way), sides in sorted(groups.items(), key=lambda pair: (pair[0][0] != "resident", pair[0][1], -pair[0][2], pair[0][3])):
        if not sides["held"] or not sides["on"]:
            continue
        for name, of in figures.items():
            held, on, ratio, disjoint = compare([of(run) for run in sides["held"]], [of(run) for run in sides["on"]])
            print(f"| {state} | {body} B | {rows:,} | {way} | {name} | {held} | {on} | {ratio} | {disjoint} |")
    print()


def listing_report(path):
    """what_a_scattered_listing_reads's figures by size, a side each"""
    runs = lines(path)
    figures = {
        "archived entries a read": lambda run: run["archived"] / max(run["reads"], 1),
        "device bytes an entry": lambda run: run["device"] / run["entries"],
        "entries a second": lambda run: run["entries"] / (run["took_us"] / 1e6),
        "kept share of the archived": lambda run: run["kept"] / max(run["archived"], 1),
    }
    groups = {}
    for run in runs:
        groups.setdefault(run["inline"], {"held": [], "read on": []})[run["side"]].append(run)
    print("## what_a_scattered_listing_reads, reading on held against on")
    print()
    print("| Inline | Figure | Held | On | On / held | Disjoint |")
    print("| ---: | --- | ---: | ---: | ---: | --- |")
    for size, sides in sorted(groups.items(), reverse=True):
        for name, of in figures.items():
            held, on, ratio, disjoint = compare([of(run) for run in sides["held"]], [of(run) for run in sides["read on"]])
            print(f"| {size >> 10} KiB | {name} | {held} | {on} | {ratio} | {disjoint} |")
    print()


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    root = pathlib.Path(sys.argv[1])
    listing_report(root / "listing.txt")
    merge_report(root / "merge.txt")


if __name__ == "__main__":
    main()
