#!/usr/bin/env python3
"""O177's in-process A/B, side against side: what a scan's small copies cost its shard and its client.

Reads the runs `inproc-cgu1.sh` wrote, one file a round, `r<n>-<side>-copies.txt`: the JSON lines
`what_small_copies_cost` prints, three runs a way, a way a row size and how it is answered.

A round's figure for a way is the median of its three runs, each figure on its own, so the shard's and the client's
cpu are each their own median. A figure's sides are its median over the side's rounds and its range. A difference is
a result only when the ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import json
import re
import statistics
import sys
from pathlib import Path

# the figures of a run this reports, each with its name and how it is printed
FIGURES = [
    ("client_ns_row", "client's cpu, ns a row", "{:.1f}"),
    ("shard_ns_row", "shard's cpu, ns a row", "{:.1f}"),
    ("seconds", "seconds", "{:.4f}"),
    ("steps_ns_row", "loop steps, ns a row", "{:.1f}"),
    ("merge_ns_row", "merges and readers, ns a row", "{:.1f}"),
    ("task_ns_row", "tasks, ns a row", "{:.1f}"),
    ("pages", "pages", "{:.0f}"),
    ("mb", "MB answered", "{:.3f}"),
]


def figures_of(run):
    """A run as the figures this reports.

    Arguments:
        run: the run's JSON line, read
    """
    rows = run["rows"]
    return {
        "client_ns_row": run["client_cpu_ns"] / rows,
        "shard_ns_row": run["shards_cpu_ns"] / rows,
        "seconds": run["seconds"],
        "steps_ns_row": run["steps_cpu_ns"] / rows,
        "merge_ns_row": run["merge_cpu_ns"] / rows,
        "task_ns_row": run["task_cpu_ns"] / rows,
        "pages": run["pages"],
        "mb": run["bytes"] / 1e6,
    }


def read_round(path):
    """Each way's figures in one round, each the median of its runs, keyed by its row size and way.

    Arguments:
        path: the round's output
    """
    runs = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        runs.setdefault((run["body_bytes"], run["way"]), []).append(figures_of(run))
    # each figure the median of the way's runs, on its own
    medians = {}
    for key, ways in runs.items():
        medians[key] = {figure: statistics.median(run[figure] for run in ways) for figure, _, _ in FIGURES}
    return medians


def summary(values, form):
    """A side's median and range, written for the table, and the range.

    Arguments:
        values: the side's figures
        form: how one is written
    """
    if not values:
        return "-", None
    lo, hi = min(values), max(values)
    median = statistics.median(values)
    return f"{form.format(median)} [{form.format(lo)}, {form.format(hi)}]", (lo, hi, median)


def compare(a_values, b_values, form):
    """A row's sides, their ratio and whether their ranges are disjoint.

    Arguments:
        a_values: side A's figures
        b_values: side B's figures
        form: how one is written
    """
    a_text, a_range = summary(a_values, form)
    b_text, b_range = summary(b_values, form)
    ratio, disjoint = "-", "-"
    if a_range and b_range:
        if a_range[2]:
            ratio = f"{b_range[2] / a_range[2]:.3f}"
        disjoint = "yes" if a_range[1] < b_range[0] or b_range[1] < a_range[0] else "no"
    return a_text, b_text, ratio, disjoint


def keys_of(rounds):
    """Every key the rounds hold, in the order first seen.

    Arguments:
        rounds: each side's rounds
    """
    keys = []
    for run in rounds:
        for key in run:
            if key not in keys:
                keys.append(key)
    return keys


def table(rounds, keys, figure, form):
    """One figure's table, every way, side against side.

    Arguments:
        rounds: each side's rounds
        keys: the ways, in order
        figure: the figure
        form: how one is written
    """
    print("| Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- |")
    for key in keys:
        a_values = [run[key][figure] for run in rounds["A"] if key in run]
        b_values = [run[key][figure] for run in rounds["B"] if key in run]
        a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
        print(f"| {key[0]} B | {key[1]} | {a_text} | {b_text} | {ratio} | {disjoint} |")


def main():
    root = Path(sys.argv[1])
    rounds = {"A": [], "B": []}
    for path in sorted(root.glob("r*-*-copies.txt")):
        match = re.match(r"r(\d+)-([AB])-copies\.txt", path.name)
        if match:
            rounds[match.group(2)].append(read_round(path))
    print(f"Rounds: A {len(rounds['A'])}, B {len(rounds['B'])}\n")
    keys = keys_of(rounds["A"] + rounds["B"])
    # the client's cpu a row and the shard's first, every way, then each way's figures in full
    print("## The client's cpu a row\n")
    table(rounds, keys, "client_ns_row", "{:.1f}")
    print("\n## The shard's cpu a row\n")
    table(rounds, keys, "shard_ns_row", "{:.1f}")
    print("\n## Wall time, seconds a run\n")
    table(rounds, keys, "seconds", "{:.4f}")
    print("\n## Every figure\n")
    print("| Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for key in keys:
        for figure, name, form in FIGURES:
            a_values = [run[key][figure] for run in rounds["A"] if key in run]
            b_values = [run[key][figure] for run in rounds["B"] if key in run]
            a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
            print(f"| {key[0]} B | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
