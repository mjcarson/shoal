#!/usr/bin/env python3
"""The group counts' in-process A/Bs, side against side: each way's median seconds and range over its side's rounds.

Reads the runs `inproc.sh` wrote, `<dir>/<pair>/r<n>-<side>.txt`, each holding the table its timing printed. A difference is a
result only when the two sides' ranges are disjoint. Side B's ways are then set beside its own plain count of the same table.

Usage: python3 -I inproc-report.py <dir of pairs>
"""

import re
import statistics
import sys
from pathlib import Path


def read_run(path):
    """Every way's cells of one run by their headings, keyed by its state and way.

    Arguments:
        path: the run's output
    """
    rows, heads = {}, None
    for line in path.read_text().splitlines():
        # the harness's own lines may come before a row on its line, so a row starts at its first bar
        if "|" not in line:
            continue
        cells = [cell.strip() for cell in line[line.index("|"):].strip().strip("|").split("|")]
        if cells[0] == "State":
            heads = cells
        elif heads and cells[0] in ("resident", "archived") and len(cells) == len(heads):
            rows[(cells[0], cells[1])] = dict(zip(heads, cells))
    return rows


def seconds(runs, key):
    """One way's median seconds in each of a side's runs.

    Arguments:
        runs: the side's runs
        key: the way's state and name
    """
    return [float(run[key]["Median seconds"]) for run in runs if key in run]


def said(values):
    """A side's median and range, written for a table.

    Arguments:
        values: the side's seconds
    """
    return f"{statistics.median(values):.4f} [{min(values):.4f}, {max(values):.4f}]" if values else "-"


def main():
    """Write each pair's tables."""
    for pair in sorted(path for path in Path(sys.argv[1]).iterdir() if path.is_dir()):
        sides = {"A": [], "B": []}
        for path in sorted(pair.glob("r*-*.txt")):
            sides[re.match(r"r\d+-([AB])\.txt", path.name).group(1)].append(read_run(path))
        keys = list(dict.fromkeys(key for run in sides["A"] + sides["B"] for key in run))
        print(f"## {pair.name}\n\nRounds: A {len(sides['A'])}, B {len(sides['B'])}. Seconds, median [range].\n")
        print("| State | Way | A | B | B/A | Disjoint |\n| --- | --- | --- | --- | --- | --- |")
        for key in keys:
            a, b = seconds(sides["A"], key), seconds(sides["B"], key)
            ratio, disjoint = "-", "-"
            if a and b:
                ratio = f"{statistics.median(b) / statistics.median(a):.3f}"
                disjoint = "yes" if max(a) < min(b) or max(b) < min(a) else "no"
            print(f"| {key[0]} | {key[1]} | {said(a)} | {said(b)} | {ratio} | {disjoint} |")
        print("\nSide B's ways beside its own plain count and sum of the same table, medians.\n")
        print("| State | Way | Seconds | Of the count | Of the sum | Pages | Answer bytes |")
        print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
        for key in keys:
            b = seconds(sides["B"], key)
            if not b:
                continue
            base = "sorted count" if key[1].startswith("sorted") else "count"
            count = seconds(sides["B"], (key[0], base))
            sums = seconds(sides["B"], (key[0], "sum")) or seconds(sides["B"], (key[0], "sum of two fields"))
            of_sum = "-" if key[1].startswith("sorted") else f"{statistics.median(b) / statistics.median(sums):.2f}"
            last = next(run[key] for run in reversed(sides["B"]) if key in run)
            of_count = statistics.median(b) / statistics.median(count)
            print(f"| {key[0]} | {key[1]} | {statistics.median(b):.4f} | {of_count:.2f} | {of_sum} "
                  f"| {last['Pages']} | {last['Answer bytes']} |")
        print()


if __name__ == "__main__":
    main()
