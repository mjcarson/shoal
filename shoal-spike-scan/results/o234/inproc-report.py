#!/usr/bin/env python3
"""O234's in-process A/B, side against side: a filter of titles alone looked up against the same filter searched.

Reads the runs `inproc.sh` wrote, two files a round: `r<n>-<side>-titles.txt`, the JSON lines
`what_a_title_lookup_costs` prints (each way a table, a shape of titles and a count), and `r<n>-<side>-spec.txt`, the
lines `what_a_spec_costs` prints (O176's and O207's ways). Three runs a way in each.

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
    ("shard_ms", "shard's cpu, ms a run", "{:.1f}"),
    ("seconds", "seconds a run", "{:.4f}"),
    ("steps_ms", "loop steps, ms", "{:.1f}"),
    ("task_ms", "tasks, ms", "{:.1f}"),
    ("pages", "pages", "{:.0f}"),
    ("rows", "rows kept", "{:.0f}"),
]

# the counts and shapes of titles the rule's first clause judges, items looked up against line items searched
COUNTS = [3, 5, 10, 20, 30]
JUDGED = [5, 10, 20]
SHAPES = ["rows' lengths", "lengths lacked"]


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
        "rows": run["rows"],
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


def disjoint(first, second):
    """Whether two ranges share no value.

    Arguments:
        first: one range, its least, greatest and median
        second: the other
    """
    return first[1] < second[0] or second[1] < first[0]


def compare(a_values, b_values, form):
    """A row's sides, their ratio and whether their ranges are disjoint.

    Arguments:
        a_values: side A's figures, or the first of two ways'
        b_values: side B's figures, or the second's
        form: how one is written
    """
    a_text, a_range = summary(a_values, form)
    b_text, b_range = summary(b_values, form)
    ratio, apart = "-", "-"
    if a_range and b_range:
        if a_range[2]:
            ratio = f"{b_range[2] / a_range[2]:.3f}"
        apart = "yes" if disjoint(a_range, b_range) else "no"
    return a_text, b_text, ratio, apart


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


def read_rounds(root, test):
    """Each side's rounds of one test, in round order.

    Arguments:
        root: the directory of runs
        test: the files' test, `titles` or `spec`
    """
    rounds = {"A": [], "B": []}
    paths = sorted(root.glob(f"r*-*-{test}.txt"), key=lambda path: int(re.match(r"r(\d+)", path.name).group(1)))
    for path in paths:
        match = re.match(rf"r(\d+)-([AB])-{test}\.txt", path.name)
        if match:
            rounds[match.group(2)].append(read_round(path))
    return rounds


def values_of(rounds, key, figure="shard_ms_page"):
    """A way's figure in each round that holds it.

    Arguments:
        rounds: one side's rounds
        key: the way
        figure: the figure
    """
    return [run[key][figure] for run in rounds if key in run]


def side_by_side(rounds, title):
    """Print every way's shard cpu a page, side A against side B.

    Arguments:
        rounds: each side's rounds
        title: the table's heading
    """
    print(f"## {title}\n")
    print("| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- |")
    for key in keys_of(rounds["A"] + rounds["B"]):
        a_text, b_text, ratio, apart = compare(values_of(rounds["A"], key), values_of(rounds["B"], key), "{:.3f}")
        print(f"| {key} | {a_text} | {b_text} | {ratio} | {apart} |")
    print()


def looked_up_against_searched(rounds):
    """Print, on each side, each count and shape's items looked up against its line items searched: the rule's
    first clause, items no more than line items, their ranges overlapping or the items' lower.

    Arguments:
        rounds: each side's rounds
    """
    print("## Looked up against searched in a line, the shard's cpu a page\n")
    print("By 3 titles both tables search in a line, so the two are held to costing alike there.\n")
    print("| Side | Titles | Shape | Items, ms | Line items, ms | Items/line | Disjoint | No more |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for side in ("A", "B"):
        for count in COUNTS:
            for shape in SHAPES:
                items = values_of(rounds[side], f"items, {count} titles, {shape}")
                lines = values_of(rounds[side], f"line items, {count} titles, {shape}")
                line_text, item_text, ratio, apart = compare(lines, items, "{:.3f}")
                _, item_range = summary(items, "{:.3f}")
                _, line_range = summary(lines, "{:.3f}")
                # no more: the ranges overlap, or the items' lies below
                held = "-"
                if item_range and line_range:
                    held = "yes" if not disjoint(item_range, line_range) or item_range[1] < line_range[0] else "**no**"
                judged = " (judged)" if side == "B" and count in JUDGED else ""
                print(f"| {side} | {count}{judged} | {shape} | {item_text} | {line_text} | {ratio} | {apart} | {held} |")
    print()


def every_figure(rounds, title):
    """Print every figure of every way, side A against side B.

    Arguments:
        rounds: each side's rounds
        title: the table's heading
    """
    print(f"## {title}: every figure\n")
    print("| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |")
    print("| --- | --- | --- | --- | --- | --- |")
    for key in keys_of(rounds["A"] + rounds["B"]):
        for figure, name, form in FIGURES:
            a_text, b_text, ratio, apart = compare(
                values_of(rounds["A"], key, figure), values_of(rounds["B"], key, figure), form
            )
            print(f"| {key} | {name} | {a_text} | {b_text} | {ratio} | {apart} |")
    print()


def main():
    """Print the side by side tables of the runs in the directory named."""
    root = Path(sys.argv[1])
    titles = read_rounds(root, "titles")
    spec = read_rounds(root, "spec")
    print(f"Rounds: titles A {len(titles['A'])}, B {len(titles['B'])}; spec A {len(spec['A'])}, B {len(spec['B'])}\n")
    looked_up_against_searched(titles)
    side_by_side(titles, "Filters of titles alone, the shard's cpu a page")
    side_by_side(spec, "O176's and O207's ways, the shard's cpu a page, or a get")
    every_figure(titles, "Filters of titles alone")
    every_figure(spec, "O176's and O207's ways")


if __name__ == "__main__":
    main()
