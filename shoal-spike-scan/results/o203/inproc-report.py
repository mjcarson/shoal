#!/usr/bin/env python3
"""O203's in-process A/B, side against side: each way's median seconds, archive reads and map reads, the sorted gets among them.

Reads the runs `inproc.sh` wrote, one file a run named `r<n>-<side>.txt`, each holding the table
`what_an_aggregate_costs_beside_a_scan_of_rows` prints. A figure's sides are its median over the side's
rounds and its range; a difference is a result only when the ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import re
import statistics
import sys
from pathlib import Path

# the columns the benchmark prints since O185, in order, every way's, O203's sorted gets among them
COLUMNS = [
    "state", "way", "seconds", "rows_per_s", "pages", "answer_bytes", "encode_steps", "captures",
    "capture_cpu_us", "captures_past", "archive_reads", "map_reads",
]


def read_run(path):
    """Every way's row of one run, keyed by its state and way.

    Arguments:
        path: the run's output
    """
    rows = {}
    for line in path.read_text().splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != len(COLUMNS) or cells[0] not in ("resident", "archived"):
            continue
        row = dict(zip(COLUMNS, cells))
        rows[(row["state"], row["way"])] = row
    return rows


def side_figures(runs, key, column):
    """One figure of one way over a side's runs, as floats.

    Arguments:
        runs: the side's runs
        key: the way's state and name
        column: the figure
    """
    return [float(run[key][column]) for run in runs if key in run]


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
    for path in sorted(root.glob("r*-*.txt")):
        match = re.match(r"r(\d+)-([AB])\.txt", path.name)
        if match:
            sides[match.group(2)].append(read_run(path))
    keys = []
    for run in sides["A"] + sides["B"]:
        for key in run:
            if key not in keys:
                keys.append(key)
    print(f"Rounds: A {len(sides['A'])}, B {len(sides['B'])}\n")
    print("| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for key in keys:
        for column, name in (("seconds", "seconds"), ("archive_reads", "archive reads a run"),
                             ("map_reads", "map reads a run"), ("pages", "pages a run")):
            a_values = side_figures(sides["A"], key, column)
            b_values = side_figures(sides["B"], key, column)
            a_text, a_range = summary(a_values)
            b_text, b_range = summary(b_values)
            ratio = "-"
            if a_values and b_values and statistics.median(a_values) > 0:
                ratio = f"{statistics.median(b_values) / statistics.median(a_values):.3f}"
            disjoint = "-"
            if a_range and b_range:
                disjoint = "yes" if a_range[1] < b_range[0] or b_range[1] < a_range[0] else "no"
            print(f"| {key[0]} | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
