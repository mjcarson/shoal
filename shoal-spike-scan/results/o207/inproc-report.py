#!/usr/bin/env python3
"""O207's in-process A/B, side against side: what a filter of many values costs searched in a line against looked up.

Reads the runs `inproc.sh` wrote, one file a round, `r<n>-<side>-spec.txt`: the JSON lines `what_a_spec_costs`
prints, three runs a way. A scan's figure is a page's, and a get way's a get's.

A round's figure for a way is its median run by the shard's cpu. A figure's sides are its median over the side's
rounds and its range. A difference is a result only when the ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import json
import re
import statistics
import sys
from pathlib import Path

# the figures of a run this reports, each with its name and how it is printed
FIGURES = [
    ("shard_ms_page", "shard's cpu, ms a page or a get", "{:.3f}"),
    ("shard_ms", "shard's cpu, ms", "{:.1f}"),
    ("seconds", "seconds", "{:.4f}"),
    ("steps_ms", "loop steps, ms", "{:.1f}"),
    ("task_ms", "tasks, ms", "{:.1f}"),
    ("pages", "pages", "{:.0f}"),
    ("walks", "walks", "{:.0f}"),
    ("rows", "rows kept", "{:.0f}"),
    ("specs_read", "specs read", "{:.0f}"),
    ("spec_bytes", "a spec's bytes", "{:.0f}"),
    ("task_past_100us", "tasks' polls past 100 µs", "{:.0f}"),
    ("task_past_1ms", "tasks' polls past 1 ms", "{:.0f}"),
]


# the ways the rule's third clause sets against each other, the long filter first
PAIRS = [
    ("3,000 titles", "3 titles"),
    ("300 titles", "3 titles"),
    ("30 titles", "3 titles"),
    ("10,000 kinds", "one kind"),
    ("gets, 3,000 titles", "gets, 3 titles"),
]


def figures_of(run):
    """A run as the figures this reports.

    Arguments:
        run: the run's JSON line, read
    """
    return {
        "shard_ms_page": run["shards_cpu_ns"] / 1e6 / max(run["pages"] or run.get("gets", 0), 1),
        "shard_ms": run["shards_cpu_ns"] / 1e6,
        "seconds": run["seconds"],
        "steps_ms": run["steps_cpu_ns"] / 1e6,
        "task_ms": run["task_cpu_ns"] / 1e6,
        "pages": run["pages"],
        "walks": run["walks"],
        "rows": run["rows"],
        "specs_read": run["specs_read"],
        "spec_bytes": run["spec_bytes"],
        "task_past_100us": run["task_polls_past"][0],
        "task_past_1ms": run["task_polls_past"][1],
    }


def read_round(path):
    """Each way's median run of one round, by the shard's cpu, keyed by its way.

    Arguments:
        path: the round's output
    """
    runs = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        runs.setdefault(run["way"], []).append(run)
    medians = {}
    for key, ways in runs.items():
        ways.sort(key=lambda run: run["shards_cpu_ns"])
        medians[key] = figures_of(ways[len(ways) // 2])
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
    """Every way the rounds hold, in the order first seen.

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
    """Print the side by side tables of the runs in the directory named."""
    root = Path(sys.argv[1])
    rounds = {"A": [], "B": []}
    for path in sorted(root.glob("r*-*-spec.txt")):
        match = re.match(r"r(\d+)-([AB])-spec\.txt", path.name)
        if match:
            rounds[match.group(2)].append(read_round(path))
    print(f"Rounds: A {len(rounds['A'])}, B {len(rounds['B'])}\n")
    # the shard's cpu a page first, every way, then each way's figures in full
    print("## The shard's cpu a page, or a get\n")
    print("| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- |")
    keys = keys_of(rounds["A"] + rounds["B"])
    for key in keys:
        a_values = [run[key]["shard_ms_page"] for run in rounds["A"] if key in run]
        b_values = [run[key]["shard_ms_page"] for run in rounds["B"] if key in run]
        a_text, b_text, ratio, disjoint = compare(a_values, b_values, "{:.3f}")
        print(f"| {key} | {a_text} | {b_text} | {ratio} | {disjoint} |")
    # the rule's third clause: a long filter against a short one on each side, by their medians
    print("\n## A long filter against a short one, medians of the shard's cpu a page\n")
    print("| Long | Short | A | B |")
    print("| --- | --- | --- | --- |")
    for long, short in PAIRS:
        cells = []
        for side in ("A", "B"):
            longs = [run[long]["shard_ms_page"] for run in rounds[side] if long in run]
            shorts = [run[short]["shard_ms_page"] for run in rounds[side] if short in run]
            cells.append(f"{statistics.median(longs) / statistics.median(shorts):.3f}" if longs and shorts else "-")
        print(f"| {long} | {short} | {cells[0]} | {cells[1]} |")
    print("\n## Every figure\n")
    print("| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- |")
    for key in keys:
        for figure, name, form in FIGURES:
            a_values = [run[key][figure] for run in rounds["A"] if key in run]
            b_values = [run[key][figure] for run in rounds["B"] if key in run]
            a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
            print(f"| {key} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
