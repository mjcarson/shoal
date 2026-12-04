#!/usr/bin/env python3
"""I378's lab A/B report: read the runs ab-host.sh wrote and print, for each width, each side's median over its rounds
with its range, and whether the two sides' ranges are disjoint, which is when a difference is a result.

    python3 -I report.py ../../../../shoal-benchmarks/shoal-spike-scan/results/i378/runs
"""

import json
import pathlib
import statistics
import sys

# the figures each run writes, and which way is better
FIGURES = [("rate", "updates/s", "higher"), ("p50_us", "p50 µs", "lower"), ("p99_us", "p99 µs", "lower"),
           ("p999_us", "p99.9 µs", "lower")]


def runs_of(directory):
    """Every run's figures by its width and side, a list a round

    Arguments:
        directory: where the runs' json files are
    """
    # r<round>-<side>-<width>.json, each one run's figures
    runs = {}
    for path in sorted(pathlib.Path(directory).glob("r*-*-*.json")):
        _, side, width = path.stem.split("-")
        runs.setdefault((int(width), side), []).append(json.loads(path.read_text()))
    return runs


def main():
    """Print the table"""
    runs = runs_of(sys.argv[1])
    widths = sorted({width for width, _ in runs})
    print("| Width | Figure | Before (a) | After (b) | Change | Disjoint |")
    print("| ---: | --- | ---: | ---: | ---: | --- |")
    for width in widths:
        for key, name, _better in FIGURES:
            # each side's median over its rounds, and its range
            sides = {}
            for side in "ab":
                values = [run[key] for run in runs.get((width, side), [])]
                sides[side] = (statistics.median(values), min(values), max(values), len(values))
            (a, a_lo, a_hi, a_n), (b, b_lo, b_hi, b_n) = sides["a"], sides["b"]
            disjoint = a_hi < b_lo or b_hi < a_lo
            change = (b - a) / a * 100 if a else 0.0
            fmt = "{:,.0f}" if key == "rate" else "{:,.0f}"
            cell = lambda m, lo, hi, n: f"{fmt.format(m)} [{fmt.format(lo)}, {fmt.format(hi)}] ×{n}"
            print(f"| {width:,} B | {name} | {cell(a, a_lo, a_hi, a_n)} | {cell(b, b_lo, b_hi, b_n)} "
                  f"| {change:+.1f}% | {'yes' if disjoint else 'no'} |")


if __name__ == "__main__":
    main()
