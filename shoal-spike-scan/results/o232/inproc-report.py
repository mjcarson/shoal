#!/usr/bin/env python3
"""O232's in-process A/B, side against side, on each allocator: what a body in partitions costs against one in rows.

Reads the runs `inproc.sh` wrote, one file a round and allocator, `r<n>-<side>-<allocator>.txt`: the JSON lines
`what_a_body_in_partitions_costs` prints, three runs a way, a way a state, a row size and how it is answered.

A round's figure for a way is its median run by the shard's cpu. A figure's sides are its median over the side's
rounds and its range. A difference is a result only when the ranges are disjoint. Outside is the shard's cpu less the
parts the scan class counts: the loop's steps, the merges and readers, and the pages' tasks.

It prints, for each allocator, the shard's cpu a row of every way, the decision rule's clauses judged (O232's: clause 1
on stock mimalloc alone), each side's partitions at the largest page against its rows at the largest page, and then
every figure in full, the shard's minor faults a thousand rows among them.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import json
import re
import statistics
import sys
from pathlib import Path

# the allocators, the one the rule is judged on first: stock mimalloc, mimalloc at a node's setting, the system's malloc
ALLOCATORS = ["mimalloc", "node", "system"]

# the figures of a run this reports, each with its name and how it is printed
FIGURES = [
    ("shard_ns_row", "shard's cpu, ns a row", "{:.1f}"),
    ("seconds", "seconds", "{:.4f}"),
    ("steps_ns_row", "loop steps, ns a row", "{:.1f}"),
    ("merge_ns_row", "merges and readers, ns a row", "{:.1f}"),
    ("task_ns_row", "tasks, ns a row", "{:.1f}"),
    ("outside_ns_row", "outside them, ns a row", "{:.1f}"),
    ("client_ns_row", "the client's cpu, ns a row", "{:.1f}"),
    ("faults_krow", "the shard's minor faults a 1,000 rows", "{:.2f}"),
    ("pages", "pages", "{:.0f}"),
    ("mb", "MB answered", "{:.2f}"),
    ("reads", "archive reads", "{:.0f}"),
    ("task_past_100us", "tasks' polls past 100 µs", "{:.0f}"),
]


def figures_of(run):
    """A run as the figures this reports.

    Arguments:
        run: the run's JSON line, read
    """
    rows = run["rows"]
    counted = run["steps_cpu_ns"] + run["merge_cpu_ns"] + run["task_cpu_ns"]
    return {
        "shard_ns_row": run["shards_cpu_ns"] / rows,
        "seconds": run["seconds"],
        "steps_ns_row": run["steps_cpu_ns"] / rows,
        "merge_ns_row": run["merge_cpu_ns"] / rows,
        "task_ns_row": run["task_cpu_ns"] / rows,
        "outside_ns_row": (run["shards_cpu_ns"] - counted) / rows,
        "client_ns_row": run["client_cpu_ns"] / rows,
        "faults_krow": run["shards_minor_faults"] * 1000 / rows,
        "pages": run["pages"],
        "mb": run["bytes"] / 1e6,
        "reads": run["reads"],
        "task_past_100us": run["task_polls_past"][0],
    }


def read_round(path):
    """Each way's median run of one round, by the shard's cpu, keyed by its state, row size and way.

    Arguments:
        path: the round's output
    """
    runs = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        run = json.loads(line)
        runs.setdefault((run["state"], run["body_bytes"], run["way"]), []).append(run)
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
    """A row's sides, their ratio, whether their ranges are disjoint, and whether B is slower beyond A's range.

    Arguments:
        a_values: side A's figures
        b_values: side B's figures
        form: how one is written
    """
    a_text, a_range = summary(a_values, form)
    b_text, b_range = summary(b_values, form)
    ratio, disjoint, slower, lower = "-", "-", False, False
    if a_range and b_range:
        if a_range[2]:
            ratio = f"{b_range[2] / a_range[2]:.3f}"
        disjoint = "yes" if a_range[1] < b_range[0] or b_range[1] < a_range[0] else "no"
        slower = b_range[0] > a_range[1]
        lower = b_range[1] < a_range[0]
    return a_text, b_text, ratio, disjoint, slower, lower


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
    """Print each allocator's sides, the rule judged, and every figure."""
    root = Path(sys.argv[1])
    rounds = {(alloc, side): [] for alloc in ALLOCATORS for side in "AB"}
    for path in sorted(root.glob("r*-*-*.txt")):
        match = re.match(r"r(\d+)-([AB])-(\w+)\.txt", path.name)
        if match and match.group(3) in ALLOCATORS:
            rounds[(match.group(3), match.group(2))].append(read_round(path))
    for alloc in ALLOCATORS:
        a_rounds, b_rounds = rounds[(alloc, "A")], rounds[(alloc, "B")]
        if not a_rounds and not b_rounds:
            continue
        print(f"\n# {alloc}: rounds A {len(a_rounds)}, B {len(b_rounds)}\n")
        keys = keys_of(a_rounds + b_rounds)
        print("## The shard's cpu a row\n")
        print("| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |")
        print("| --- | --- | --- | --- | --- | --- | --- |")
        slower_ways = []
        lower = {}
        for key in keys:
            a_values = [run[key]["shard_ns_row"] for run in a_rounds if key in run]
            b_values = [run[key]["shard_ns_row"] for run in b_rounds if key in run]
            a_text, b_text, ratio, disjoint, slower, low = compare(a_values, b_values, "{:.1f}")
            lower[key] = low
            if slower:
                slower_ways.append(f"{key} shard's cpu")
            print(f"| {key[0]} | {key[1]} B | {key[2]} | {a_text} | {b_text} | {ratio} | {disjoint} |")
            # the wall time is the rule's second figure
            a_secs = [run[key]["seconds"] for run in a_rounds if key in run]
            b_secs = [run[key]["seconds"] for run in b_rounds if key in run]
            if compare(a_secs, b_secs, "{:.4f}")[4]:
                slower_ways.append(f"{key} seconds")
        # the rule: clause 1 on stock mimalloc, clause 2 on every allocator
        target = ("resident", 1000, "partitions, max page")
        rows_key = ("resident", 1000, "rows, max page")
        b_parts = [run[target]["shard_ns_row"] for run in b_rounds if target in run]
        b_rows = [run[rows_key]["shard_ns_row"] for run in b_rounds if rows_key in run]
        under = bool(b_parts and b_rows) and statistics.median(b_parts) <= max(b_rows)
        first = under and lower.get(target, False)
        print("\n**The rule.**\n")
        if alloc == "mimalloc":
            print(f"1. Resident kibibyte in partitions at the largest page: B's median "
                  f"{statistics.median(b_parts):.1f} at or under the top of B's rows ({max(b_rows):.1f}): "
                  f"{'yes' if under else 'no'}; lower than A, disjoint: {'yes' if lower.get(target) else 'no'}. "
                  f"Clause 1 {'held' if first else 'failed'}.")
        print(f"2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: "
              f"{'held' if not slower_ways else 'failed: ' + '; '.join(slower_ways)}.")
        # each side's gap to rows
        print("\n## Partitions at the largest page against rows at the largest page, each side's medians\n")
        print("| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more | B's rows' top |")
        print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
        for state in ("resident", "archived"):
            for body in (1000, 64):
                cells = []
                for side_rounds in (a_rounds, b_rounds):
                    parts = [run[(state, body, "partitions, max page")]["shard_ns_row"] for run in side_rounds
                             if (state, body, "partitions, max page") in run]
                    rows = [run[(state, body, "rows, max page")]["shard_ns_row"] for run in side_rounds
                            if (state, body, "rows, max page") in run]
                    if parts and rows:
                        cells.append((statistics.median(parts), statistics.median(rows), max(rows)))
                if len(cells) == 2:
                    (pa, ra, _), (pb, rb, top) = cells
                    print(f"| {state} | {body} B | {pa / ra:.3f} | {pb / rb:.3f} | {pa - ra:+.1f} | {pb - rb:+.1f} "
                          f"| {top:.1f} |")
        print("\n## Every figure\n")
        print("| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
        print("| --- | --- | --- | --- | --- | --- | --- | --- |")
        for key in keys:
            for figure, name, form in FIGURES:
                a_values = [run[key][figure] for run in a_rounds if key in run]
                b_values = [run[key][figure] for run in b_rounds if key in run]
                a_text, b_text, ratio, disjoint, _, _ = compare(a_values, b_values, form)
                print(f"| {key[0]} | {key[1]} B | {key[2]} | {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
