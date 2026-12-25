#!/usr/bin/env python3
"""X43's leg 1, read: a Critical get's latency by side and load over the runs.

Reads the lines `shoal/tests/levels.rs` wrote on the lab branch
(../shoal-benchmarks/shoal-spike-scan/results/x43/cpu/levels.jsonl) and writes markdown: for each load, each side's
Critical p50, p99 and p999 (medians over the runs, each with its range), the Standard gets and Bulk pages a second
beside it, and the latency ring's gain on the main ring and the Critical queue's on the control, each run paired
with itself, with whether the sides' ranges are disjoint.

    python3 shoal-spike-scan/results/x43/cpu-report.py [FILE] > shoal-spike-scan/results/x43/cpu-report.md
"""

import json
import math
import statistics
import sys
from collections import defaultdict

PATH = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/x43/cpu/levels.jsonl"
LOADS = ["alone", "standard", "bulk", "both"]
SIDES = ["control", "main", "latency"]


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
    print("# X43's leg 1, every run\n")
    print(f"Read from `{PATH}` by `cpu-report.py`: {len(runs)} runs, medians over them with their ranges, in µs.\n")
    print("| Load | Side | Critical p50 | Critical p99 | Critical p999 | Standard gets/s | Bulk pages/s | Critical bundles, reads |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for load in LOADS:
        for side in SIDES:
            by_run = lines.get((load, side), {})
            if not by_run:
                continue
            got = list(by_run.values())
            print(
                f"| {load} | {side} | {med([g['critical']['p50_us'] for g in got])} | {med([g['critical']['p99_us'] for g in got])} | "
                f"{med([g['critical']['p999_us'] for g in got])} | {med([g['standard_gets_per_s'] for g in got])} | "
                f"{med([g['bulk_pages_per_s'] for g in got])} | {sum(g['critical_bundles'] for g in got)}, {sum(g['critical_reads'] for g in got)} |"
            )
    print("\n## Paired by run\n")
    print("Each run's p99 difference, the first side's less the second's; positive is the second side faster.\n")
    print("| Load | Pair | p99 difference, median [range] | p50 difference | Disjoint p99 |")
    print("| --- | --- | --- | --- | --- |")
    for load in LOADS:
        for first, second, name in [("main", "latency", "the latency ring on the main"), ("control", "main", "the Critical queue on the control")]:
            a, b = lines.get((load, first), {}), lines.get((load, second), {})
            both = [run for run in runs if run in a and run in b]
            if not both:
                continue
            d99 = [a[run]["critical"]["p99_us"] - b[run]["critical"]["p99_us"] for run in both]
            d50 = [a[run]["critical"]["p50_us"] - b[run]["critical"]["p50_us"] for run in both]
            dis = disjoint([a[run]["critical"]["p99_us"] for run in both], [b[run]["critical"]["p99_us"] for run in both])
            print(f"| {load} | {name} | {med(d99)} | {med(d50)} | {'yes' if dis else 'no'} |")
    print("\n## Standard's rate with Critical gets beside it\n")
    print("Each Critical side's Standard gets a second against the control's in the same run.\n")
    print("| Load | Side | Of the control's, median [range] |")
    print("| --- | --- | --- |")
    for load in ["standard", "both"]:
        for side in ["main", "latency"]:
            a, c = lines.get((load, side), {}), lines.get((load, "control"), {})
            both = [run for run in runs if run in a and run in c and c[run]["standard_gets_per_s"] > 0]
            ratio = [a[run]["standard_gets_per_s"] / c[run]["standard_gets_per_s"] for run in both]
            print(f"| {load} | {side} | {med(ratio)} |")


if __name__ == "__main__":
    main()
