#!/usr/bin/env python3
"""O205's in-process A/B, side against side: a sparse table's scans on an idle loop and beside a busy one.

Adapted from O174's report, with the planned partitions side B's capture steps encoded.

Reads the runs `inproc.sh` wrote, one file a round, `r<n>-<side>-sparse.txt`: the JSON lines
`what_a_sparse_scan_costs` prints, three runs a way, a way a state (resident or archived) and a loop (idle or
busy). A round's figure for a way is its median run by wall time, its foreground's figures that run's. A
figure's sides are its median over the side's rounds and its range. A difference is a result only when the
ranges are disjoint.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import json
import re
import statistics
import sys
from pathlib import Path

# the figures of a run this reports, each with its name and how it is printed
FIGURES = [
    ("seconds", "seconds", "{:.4f}"),
    ("pages", "pages", "{:.0f}"),
    ("tablets_read", "tablets read", "{:.0f}"),
    ("captures", "capture steps", "{:.0f}"),
    ("encodes", "encode steps", "{:.0f}"),
    ("captures_past_100us", "captures past 100 µs", "{:.0f}"),
    ("captures_past_cpu_100us", "captures past 100 µs on their own cpu", "{:.0f}"),
    ("steps_past_100us", "steps past 100 µs", "{:.0f}"),
    ("reads", "archive reads", "{:.0f}"),
    ("ahead", "tablets taken ahead", "{:.0f}"),
    ("ahead_read", "taken ahead and read", "{:.0f}"),
    ("ahead_dropped", "taken ahead and let go", "{:.0f}"),
    ("capture_encoded", "partitions capture steps encoded", "{:.0f}"),
    ("gets_per_s", "foreground gets a second", "{:.0f}"),
    ("p50_us", "foreground p50, µs", "{:.1f}"),
    ("p99_us", "foreground p99, µs", "{:.1f}"),
    ("p999_us", "foreground p99.9, µs", "{:.1f}"),
    ("max_us", "foreground's longest get, µs", "{:.1f}"),
    ("window_gets_per_s", "over 6 s: gets a second", "{:.0f}"),
    ("window_p99_us", "over 6 s: p99, µs", "{:.1f}"),
    ("window_p999_us", "over 6 s: p99.9, µs", "{:.1f}"),
    ("scan_cpu_ms", "the scan's own cpu on its shard, ms", "{:.2f}"),
    ("capture_cpu_ms", "of it, capture steps, ms", "{:.2f}"),
    ("encode_cpu_ms", "of it, encode steps, ms", "{:.2f}"),
    ("merge_cpu_ms", "of it, merges and readers, ms", "{:.2f}"),
    ("task_cpu_ms", "of it, page tasks, ms", "{:.2f}"),
    ("scan_share", "the scan's cpu over its run, %", "{:.1f}"),
    ("polls_past_100us", "merges', readers' and tasks' polls past 100 µs", "{:.0f}"),
]


def figures_of(run):
    """A run as the figures this reports; a figure the run's build did not print is left out.

    Arguments:
        run: the run's JSON line, read
    """
    # a control run is the foreground alone
    if run["loop"] == "control":
        figures = {"seconds": run["seconds"]}
        foreground = run["foreground"]
        for figure in ("gets_per_s", "p50_us", "p99_us", "p999_us", "max_us"):
            if figure in foreground:
                figures[figure] = foreground[figure]
        return figures
    figures = {
        "seconds": run["seconds"],
        "pages": run["pages"],
        "tablets_read": run["tablets_read"],
        "captures": run["captures"],
        "encodes": run["encodes"],
        "captures_past_100us": run["captures_past"][0],
        "captures_past_cpu_100us": run["captures_past_cpu"][0],
        "steps_past_100us": run["steps_past"][0],
        "reads": run["reads"],
    }
    # the tablets taken ahead, which only O174's build counts, and the partitions only O205's encodes in a capture
    for figure in ("ahead", "ahead_read", "ahead_dropped", "capture_encoded"):
        if figure in run:
            figures[figure] = run[figure]
    # a busy run's foreground while its scan ran, and over its whole window where it printed one
    foreground = run.get("foreground")
    if foreground:
        for figure in ("gets_per_s", "p50_us", "p99_us", "p999_us", "max_us"):
            if figure in foreground:
                figures[figure] = foreground[figure]
    window = run.get("window")
    if window:
        for figure in ("gets_per_s", "p99_us", "p999_us"):
            figures["window_" + figure] = window[figure]
    # where the run's time on its shard went, where it printed it
    diagnosis = run.get("diagnosis")
    if diagnosis:
        parts = {part: diagnosis[part + "_cpu_ns"] / 1e6 for part in ("capture", "encode", "merge", "task")}
        for part, ms in parts.items():
            figures[part + "_cpu_ms"] = ms
        figures["scan_cpu_ms"] = sum(parts.values())
        figures["scan_share"] = 100 * figures["scan_cpu_ms"] / 1e3 / run["seconds"]
        figures["polls_past_100us"] = sum(diagnosis[kind][0] for kind in ("merge_polls_past", "reader_polls_past", "task_polls_past"))
    return figures


def read_round(path):
    """Each way's median run of one round, by wall time, keyed by its state and loop.

    Arguments:
        path: the round's output
    """
    runs = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        runs.setdefault((run["state"], run["loop"]), []).append(run)
    medians = {}
    for key, ways in runs.items():
        ways.sort(key=lambda run: run["seconds"])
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


def main():
    root = Path(sys.argv[1])
    rounds = {"A": [], "B": []}
    for path in sorted(root.glob("r*-*-sparse.txt")):
        match = re.match(r"r(\d+)-([AB])-sparse\.txt", path.name)
        if match:
            rounds[match.group(2)].append(read_round(path))
    print(f"Rounds: A {len(rounds['A'])}, B {len(rounds['B'])}\n")
    print("| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    keys = []
    for state in ("resident", "archived"):
        keys += [(state, "control"), (state, "idle"), (state, "busy")]
    for key in keys:
        for figure, name, form in FIGURES:
            a_values = [run[key][figure] for run in rounds["A"] if key in run and figure in run[key]]
            b_values = [run[key][figure] for run in rounds["B"] if key in run and figure in run[key]]
            if not a_values and not b_values:
                continue
            a_text, b_text, ratio, disjoint = compare(a_values, b_values, form)
            print(f"| {key[0]} | {key[1]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
