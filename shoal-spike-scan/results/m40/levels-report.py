#!/usr/bin/env python3
"""m40-shard's timing, read: a get of a cold partition at Critical against the same get named at no level, by load.

Reads the lines `levels_timing` in `shoal/tests/levels.rs` wrote
(../shoal-benchmarks/shoal-spike-scan/results/m40/levels.jsonl) and writes markdown: for each load, each side's p50,
p99 and p999 (medians over the runs, each with its range), the Standard gets and Bulk pages a second beside it, and
the Critical side's p99 as a share of the control's, each run paired with itself, with whether the sides' ranges are
disjoint. m40-shard's third criterion is the share beside Standard gets at saturation, at most a half.

    python3 shoal-spike-scan/results/m40/levels-report.py [FILE] > shoal-spike-scan/results/m40/levels-report.md
"""

import json
import math
import statistics
import sys
from collections import defaultdict

PATH = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/m40/levels.jsonl"
LOADS = ["alone", "standard", "bulk", "both"]
SIDES = ["control", "critical"]


def fmt(value):
    """A figure to three significant digits"""
    if value is None:
        return "-"
    if value == 0:
        return "0"
    digits = max(0, 2 - int(math.floor(math.log10(abs(value)))))
    return f"{value:,.{digits}f}"


def med(values):
    """The median and range of some values, as text"""
    if not values:
        return "-"
    return f"{fmt(statistics.median(values))} [{fmt(min(values))}, {fmt(max(values))}]"


def disjoint(low, high):
    """Whether every value of one side lies under every value of the other"""
    return max(low) < min(high) or max(high) < min(low)


def main():
    """The tables"""
    lines = defaultdict(dict)
    for raw in open(PATH):
        line = json.loads(raw)
        lines[(line["load"], line["side"])][line["run"]] = line
    runs = sorted({run for by_run in lines.values() for run in by_run})
    print("# m40-shard's timing, every run\n")
    print(f"Read from `{PATH}` by `levels-report.py`: {len(runs)} runs, medians over them with their ranges, in µs.\n")
    print("| Load | Side | p50 | p99 | p999 | Standard gets/s | Bulk pages/s | Critical connections |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for load in LOADS:
        for side in SIDES:
            by_run = lines.get((load, side), {})
            if not by_run:
                continue
            got = list(by_run.values())
            print(
                f"| {load} | {side} | {med([g['gets']['p50_us'] for g in got])} | {med([g['gets']['p99_us'] for g in got])} | "
                f"{med([g['gets']['p999_us'] for g in got])} | {med([g['standard_gets_per_s'] for g in got])} | "
                f"{med([g['bulk_pages_per_s'] for g in got])} | {sum(g['critical_connections'] for g in got)} |"
            )
    print("\n## Critical against the control, paired by run\n")
    print("Each run's Critical p99 over its control's, and the difference, the control's less Critical's; positive is Critical faster.\n")
    print("| Load | p99 share of the control's, median [range] | p99 difference | p50 difference | Disjoint p99 |")
    print("| --- | --- | --- | --- | --- |")
    for load in LOADS:
        a, b = lines.get((load, "control"), {}), lines.get((load, "critical"), {})
        both = [run for run in runs if run in a and run in b]
        if not both:
            continue
        share = [b[run]["gets"]["p99_us"] / a[run]["gets"]["p99_us"] for run in both]
        d99 = [a[run]["gets"]["p99_us"] - b[run]["gets"]["p99_us"] for run in both]
        d50 = [a[run]["gets"]["p50_us"] - b[run]["gets"]["p50_us"] for run in both]
        dis = disjoint([a[run]["gets"]["p99_us"] for run in both], [b[run]["gets"]["p99_us"] for run in both])
        print(f"| {load} | {med(share)} | {med(d99)} | {med(d50)} | {'yes' if dis else 'no'} |")
    print("\n## Standard's rate with Critical gets beside it\n")
    print("The Critical side's Standard gets a second against the control's in the same run.\n")
    print("| Load | Of the control's, median [range] |")
    print("| --- | --- |")
    for load in ["standard", "both"]:
        a, c = lines.get((load, "critical"), {}), lines.get((load, "control"), {})
        both = [run for run in runs if run in a and run in c and c[run]["standard_gets_per_s"] > 0]
        ratio = [a[run]["standard_gets_per_s"] / c[run]["standard_gets_per_s"] for run in both]
        print(f"| {load} | {med(ratio)} |")


if __name__ == "__main__":
    main()
