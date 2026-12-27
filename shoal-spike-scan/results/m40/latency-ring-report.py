#!/usr/bin/env python3
"""m40-latency-ring's timing, read: a Critical get's read on glommio's latency ring against the main ring, by load.

Reads the lines `levels_timing` in `shoal/tests/levels.rs` wrote with `LEVELS_SIDES="control main critical"`
(../shoal-benchmarks/shoal-spike-scan/results/m40/latency-ring.jsonl) and writes markdown: for each load, each side's
p50, p99 and p999 (medians over the runs, each with its range) and the Standard gets and Bulk pages a second beside it;
then the latency ring's p99 against the main ring's, each run paired with itself, with whether the sides' ranges are
disjoint. `main` is a Critical get whose read stays on the main ring (faults::keep_critical_reads_on_main_ring),
`critical` the same get on the latency ring (F181), `control` the get named at no level. m40-latency-ring's perf
criterion is the difference beside Standard gets at saturation, at least 20 µs.

    python3 -I shoal-spike-scan/results/m40/latency-ring-report.py [FILE] > shoal-spike-scan/results/m40/latency-ring-report.md
"""

import json
import math
import statistics
import sys
from collections import defaultdict

PATH = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/m40/latency-ring.jsonl"
LOADS = ["alone", "standard", "bulk", "both"]
SIDES = ["control", "main", "critical"]
NAMES = {"control": "control (no level)", "main": "Critical, main ring", "critical": "Critical, latency ring"}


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


def paired(lines, runs, load, base, other):
    """One load's row: other's p99 over base's, base's p99 and p50 less other's, and whether the p99s are disjoint"""
    a, b = lines.get((load, base), {}), lines.get((load, other), {})
    both = [run for run in runs if run in a and run in b]
    if not both:
        return None
    share = [b[run]["gets"]["p99_us"] / a[run]["gets"]["p99_us"] for run in both]
    d99 = [a[run]["gets"]["p99_us"] - b[run]["gets"]["p99_us"] for run in both]
    d50 = [a[run]["gets"]["p50_us"] - b[run]["gets"]["p50_us"] for run in both]
    dis = disjoint([a[run]["gets"]["p99_us"] for run in both], [b[run]["gets"]["p99_us"] for run in both])
    return f"| {load} | {med(share)} | {med(d99)} | {med(d50)} | {'yes' if dis else 'no'} |"


def main():
    """The tables"""
    lines = defaultdict(dict)
    with open(PATH) as data:
        for raw in data:
            line = json.loads(raw)
            lines[(line["load"], line["side"])][line["run"]] = line
    runs = sorted({run for by_run in lines.values() for run in by_run})
    print("# m40-latency-ring's timing, every run\n")
    print(f"Read from `{PATH}` by `latency-ring-report.py`: {len(runs)} runs, medians over them with their ranges, in µs.\n")
    print("| Load | Side | p50 | p99 | p999 | Standard gets/s | Bulk pages/s | Critical connections |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for load in LOADS:
        for side in SIDES:
            by_run = lines.get((load, side), {})
            if not by_run:
                continue
            got = list(by_run.values())
            print(
                f"| {load} | {NAMES[side]} | {med([g['gets']['p50_us'] for g in got])} | {med([g['gets']['p99_us'] for g in got])} | "
                f"{med([g['gets']['p999_us'] for g in got])} | {med([g['standard_gets_per_s'] for g in got])} | "
                f"{med([g['bulk_pages_per_s'] for g in got])} | {sum(g['critical_connections'] for g in got)} |"
            )
    for title, base, other, what in [
        ("The latency ring against the main ring", "main", "critical", "the main ring's less the latency ring's; positive is the latency ring faster"),
        ("The latency ring against the control", "control", "critical", "the control's less the latency ring's; positive is Critical faster"),
        ("The main ring against the control", "control", "main", "the control's less the main ring's; positive is Critical faster"),
    ]:
        print(f"\n## {title}, paired by run\n")
        print(f"Each run's {NAMES[other]} p99 over its {NAMES[base]} p99, and the difference, {what}.\n")
        print(f"| Load | p99 share of the {base} side's, median [range] | p99 difference | p50 difference | Disjoint p99 |")
        print("| --- | --- | --- | --- | --- |")
        for load in LOADS:
            row = paired(lines, runs, load, base, other)
            if row:
                print(row)
    print("\n## Standard's rate with Critical gets beside it\n")
    print("Each Critical side's Standard gets a second against the control's in the same run.\n")
    print("| Load | Main ring, of the control's | Latency ring, of the control's |")
    print("| --- | --- | --- |")
    for load in ["standard", "both"]:
        control = lines.get((load, "control"), {})
        cells = []
        for side in ["main", "critical"]:
            got = lines.get((load, side), {})
            both = [run for run in runs if run in got and run in control and control[run]["standard_gets_per_s"] > 0]
            cells.append(med([got[run]["standard_gets_per_s"] / control[run]["standard_gets_per_s"] for run in both]))
        if any(cell != "-" for cell in cells):
            print(f"| {load} | {cells[0]} | {cells[1]} |")


if __name__ == "__main__":
    main()
