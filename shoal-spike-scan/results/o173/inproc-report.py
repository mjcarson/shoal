#!/usr/bin/env python3
"""O173's in-process A/B, side against side: the cut partition's figures and scan_cpu's.

Reads the runs `inproc.sh` wrote, two files a round:
- `r<n>-<side>-cut.txt`, the JSON lines `what_a_cut_partition_costs` prints, three runs a way;
- `r<n>-<side>-cpu.txt`, the table `where_a_scans_cpu_lands` prints, each way its median of three runs.

A round's figure for a cut partition's way is its median run by wall time. A figure's sides are its median over
the side's rounds and its range. A difference is a result only when the ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import json
import re
import statistics
import sys
from pathlib import Path

# the figures of a cut partition's run this reports, each with its name and how it is printed
CUT_FIGURES = [
    ("seconds", "seconds", "{:.4f}"),
    ("shards_cpu_ms", "shard threads' cpu, ms", "{:.1f}"),
    ("merge_cpu_ms", "merges' cpu, ms", "{:.1f}"),
    ("task_cpu_ms", "tasks' cpu, ms", "{:.1f}"),
    ("validated", "records validated", "{:.0f}"),
    ("validated_mb", "MB validated", "{:.2f}"),
    ("reads", "records read", "{:.0f}"),
    ("read_mb", "MB read or handed out", "{:.2f}"),
    ("merge_past_100us", "merges' polls past 100 µs", "{:.0f}"),
    ("merge_past_1ms", "merges' polls past 1 ms", "{:.0f}"),
    ("task_past_100us", "tasks' polls past 100 µs", "{:.0f}"),
    ("task_past_1ms", "tasks' polls past 1 ms", "{:.0f}"),
    ("pages", "pages", "{:.0f}"),
]

# the columns `where_a_scans_cpu_lands` prints since O173, in order
CPU_COLUMNS = [
    "state", "way", "seconds", "rows_per_s", "steps_ns", "merges_ns", "tasks_ns", "threads_ns", "share",
    "validated_bytes",
]


def cut_figures(run):
    """A cut partition's run as the figures this reports.

    Arguments:
        run: the run's JSON line, read
    """
    return {
        "seconds": run["seconds"],
        "shards_cpu_ms": run["shards_cpu_ns"] / 1e6,
        "merge_cpu_ms": run["merge_cpu_ns"] / 1e6,
        "task_cpu_ms": run["task_cpu_ns"] / 1e6,
        "validated": run["validated"],
        "validated_mb": run["validated_bytes"] / 1e6,
        "reads": run["reads"],
        "read_mb": (run["from_archives"] + run["from_memory"]) / 1e6,
        "merge_past_100us": run["merge_polls_past"][0],
        "merge_past_1ms": run["merge_polls_past"][1],
        "task_past_100us": run["task_polls_past"][0],
        "task_past_1ms": run["task_polls_past"][1],
        "pages": run["pages"],
    }


def read_cut(path):
    """Each way's median run of one round, by wall time, keyed by its state and body.

    Arguments:
        path: the round's output
    """
    runs = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        runs.setdefault((run["state"], run["body"]), []).append(run)
    medians = {}
    for key, ways in runs.items():
        ways.sort(key=lambda run: run["seconds"])
        medians[key] = cut_figures(ways[len(ways) // 2])
    return medians


def read_cpu(path):
    """Every way's row of one round of scan_cpu's table, keyed by its state and way.

    Arguments:
        path: the round's output
    """
    rows = {}
    for line in path.read_text().splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) != len(CPU_COLUMNS) or cells[0] not in ("resident", "archived"):
            continue
        row = dict(zip(CPU_COLUMNS, cells))
        row["share"] = row["share"].rstrip("%")
        rows[(row["state"], row["way"])] = {column: float(row[column]) for column in CPU_COLUMNS[2:]}
    return rows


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


def main():
    root = Path(sys.argv[1])
    cut = {"A": [], "B": []}
    cpu = {"A": [], "B": []}
    for path in sorted(root.glob("r*-*-*.txt")):
        match = re.match(r"r(\d+)-([AB])-(cut|cpu)\.txt", path.name)
        if not match:
            continue
        side, kind = match.group(2), match.group(3)
        if kind == "cut":
            cut[side].append(read_cut(path))
        else:
            cpu[side].append(read_cpu(path))
    print(f"Rounds: A {len(cut['A'])}, B {len(cut['B'])}\n")
    print("## The cut partition\n")
    print("| State | Body | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for key in keys_of(cut["A"] + cut["B"]):
        for figure, name, form in CUT_FIGURES:
            a_values = [run[key][figure] for run in cut["A"] if key in run]
            b_values = [run[key][figure] for run in cut["B"] if key in run]
            a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
            print(f"| {key[0]} | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")
    print("\n## Where a scan's cpu lands\n")
    print("| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for key in keys_of(cpu["A"] + cpu["B"]):
        for figure, name, form in (
            ("seconds", "seconds", "{:.3f}"),
            ("threads_ns", "shard threads, ns a row", "{:.0f}"),
            ("merges_ns", "merges, ns a row", "{:.0f}"),
            ("tasks_ns", "tasks, ns a row", "{:.0f}"),
            ("validated_bytes", "validated, bytes a row", "{:.0f}"),
        ):
            a_values = [run[key][figure] for run in cpu["A"] if key in run]
            b_values = [run[key][figure] for run in cpu["B"] if key in run]
            a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
            print(f"| {key[0]} | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
