#!/usr/bin/env python3
"""O204's in-process A/B, side against side: each way's median seconds, walks, pages and captures.

Reads the runs `inproc.sh` wrote, one file a run named `r<n>-<side>.txt`, each holding the table
`what_a_count_of_small_partitions_costs` prints. A figure's sides are its median over the side's rounds
and its range; a difference is a result only when the ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import re
import statistics
import sys
from pathlib import Path

# the columns the benchmark prints, in order
COLUMNS = [
    "state", "way", "seconds", "rows_per_s", "pages", "walks", "walks_a_page", "ended_limit", "ended_bytes",
    "ended_range", "ended_short", "captures", "capture_cpu_us", "captures_past", "archive_reads", "map_reads",
    "map_cached",
]

# the columns the harness prints since its device waits were added (O204's second harness), after the first ones
WAIT_COLUMNS = [
    "slowest", "busy_us", "take_waits", "take_wait_us", "read_waits", "read_wait_us", "task_cpu_ms", "merge_cpu_ms",
]

# the figures the report sets side against side, each with its name in the table
FIGURES = [
    ("seconds", "seconds"),
    ("walks", "walks a run"),
    ("ended_limit", "walks ended at their limit, a run"),
    ("ended_bytes", "walks ended at their bytes, a run"),
    ("ended_short", "walks ended short, a run"),
    ("pages", "pages a run"),
    ("captures", "captures a run"),
    ("captures_past", "captures past 100 µs, a run"),
    ("capture_cpu_us", "capture cpu µs each"),
    ("archive_reads", "archive reads a run"),
    ("map_reads", "map reads a run"),
    ("slowest", "slowest run, seconds"),
    ("busy_us", "device busy µs a run"),
    ("take_waits", "takes waiting for their device's pace, a run"),
    ("take_wait_us", "take wait µs a run"),
    ("read_waits", "reads waiting for a place in flight, a run"),
    ("read_wait_us", "read wait µs a run"),
    ("task_cpu_ms", "task cpu ms a run"),
    ("merge_cpu_ms", "merge cpu ms a run"),
]


def read_run(path):
    """Every way's row of one run, keyed by its state and way.

    Arguments:
        path: the run's output
    """
    rows = {}
    for line in path.read_text().splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) not in (len(COLUMNS), len(COLUMNS) + len(WAIT_COLUMNS)) or cells[0] not in ("resident", "archived"):
            continue
        row = dict(zip(COLUMNS + WAIT_COLUMNS, cells))
        rows[(row["state"], row["way"])] = row
    return rows


def side_figures(runs, key, column):
    """One figure of one way over a side's runs, as floats.

    Arguments:
        runs: the side's runs
        key: the way's state and name
        column: the figure
    """
    return [float(run[key][column]) for run in runs if key in run and column in run[key]]


def summary(values):
    """A side's median and range, written for the table.

    Arguments:
        values: the side's figures
    """
    if not values:
        return "-", None
    lo, hi = min(values), max(values)
    return f"{statistics.median(values):.4g} [{lo:.4g}, {hi:.4g}]", (lo, hi)


def main():
    root = Path(sys.argv[1])
    sides = {"A": [], "B": []}
    # every run, by its side
    for path in sorted(root.glob("r*-*.txt")):
        match = re.match(r"r(\d+)-([AB])\.txt", path.name)
        if match:
            sides[match.group(2)].append(read_run(path))
    # the ways in the order the benchmark printed them
    keys = []
    for run in sides["A"] + sides["B"]:
        for key in run:
            if key not in keys:
                keys.append(key)
    print(f"Rounds: A {len(sides['A'])}, B {len(sides['B'])}\n")
    print("| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for key in keys:
        for column, name in FIGURES:
            a_values = side_figures(sides["A"], key, column)
            b_values = side_figures(sides["B"], key, column)
            if not a_values and not b_values:
                continue
            a_text, a_range = summary(a_values)
            b_text, b_range = summary(b_values)
            # the ratio of the medians, where side A's is not nothing
            ratio = "-"
            if a_values and b_values and statistics.median(a_values) > 0:
                ratio = f"{statistics.median(b_values) / statistics.median(a_values):.3f}"
            # a result only where the ranges do not meet
            disjoint = "-"
            if a_range and b_range:
                disjoint = "yes" if a_range[1] < b_range[0] or b_range[1] < a_range[0] else "no"
            print(f"| {key[0]} | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
