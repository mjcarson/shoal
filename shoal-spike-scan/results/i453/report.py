#!/usr/bin/env python3
"""I453's lab A/B report: every arm's figures, the tree before (a) against the fix (b)

Reads the runs `ab-host.sh` wrote, `runs/r<round>-<side>-<arm>.json`, each one shoal-workload arm's capture, and prints
a markdown table a figure a row: each side's median over its rounds and its least and greatest, the change, and whether
the two sides' ranges are disjoint, the only change the lab's rule reads as a result.

Usage: report.py <the runs folder>
"""

import glob
import json
import os
import re
import statistics
import sys


def figures(path):
    """Every figure one run measured: its wall clock and each op's p50 and p99

    Arguments:
        path: the run's capture
    """
    with open(path, encoding="utf-8") as capture:
        workloads = json.load(capture)["workloads"]
    # one arm a capture
    (arm, record), = workloads.items()
    found = {"wall ms": statistics.median(record["wall_clock_ns"]) / 1e6}
    for op, stats in sorted(record["ops"].items()):
        for quantile in ("p50", "p99"):
            span = stats[quantile]
            found[f"{op} {quantile} µs"] = (span["secs"] * 1e9 + span["nanos"]) / 1e3
    return arm, found


def main():
    """Print the table"""
    folder = sys.argv[1]
    # every run's figures, by arm, side and figure
    runs = {}
    for path in sorted(glob.glob(os.path.join(folder, "r*-*-*.json"))):
        side = re.match(r"r\d+-([ab])-", os.path.basename(path)).group(1)
        arm, found = figures(path)
        for name, value in found.items():
            runs.setdefault(arm, {}).setdefault(name, {}).setdefault(side, []).append(value)
    print("| Arm | Figure | Before (a) | After (b) | Change | Disjoint |")
    print("| --- | --- | ---: | ---: | ---: | --- |")
    for arm, named in runs.items():
        for name, sides in named.items():
            a, b = sides.get("a", []), sides.get("b", [])
            if not a or not b:
                continue
            ma, mb = statistics.median(a), statistics.median(b)
            disjoint = max(a) < min(b) or max(b) < min(a)
            change = (mb - ma) / ma * 100 if ma else 0.0
            cell = lambda values, median: f"{median:,.1f} [{min(values):,.1f}, {max(values):,.1f}]"
            print(f"| `{arm}` | {name} | {cell(a, ma)} | {cell(b, mb)} | {change:+.1f}% | {'yes' if disjoint else 'no'} |")


if __name__ == "__main__":
    main()
