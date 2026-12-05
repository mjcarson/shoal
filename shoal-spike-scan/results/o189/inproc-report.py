#!/usr/bin/env python3
"""O189's in-process A/B/C, side against side, on each allocator.

Reads the runs `inproc-cgu1.sh` wrote, `r<n>-<side>-<allocator>.txt`, each a whole run of `what_a_merge_costs`
printing a JSON line a run of each way. A round's figure for a way is the median of its three runs; a side's is the
median of its rounds, with the least and the greatest beside it. Prints, for each allocator, a table a figure, each
way's sides beside each other and B and C against A, a pair of ranges marked disjoint where they do not meet; then
the decision rules of `predictions.md`, judged on the figures.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import collections
import json
import re
import statistics
import sys
from pathlib import Path

# the sides, in the order the tables print them
SIDES = ["A", "B", "C"]


def per_row(name):
    """A figure a row the table holds, read from a run's line by a function of it.

    Arguments:
        name: how the figure is read from a run's line
    """
    return lambda run: name(run) / run["rows"]


# the figures each table prints, by name, and how each is read from a run's line
FIGURES = [
    ("merges and wave readers, ns a row", per_row(lambda run: run["merge_cpu_ns"])),
    ("merges alone, ns a row", per_row(lambda run: run["merges"]["cpu_ns"])),
    ("wave readers, ns a row", per_row(lambda run: run["readers"]["cpu_ns"])),
    ("the shard's cpu, ns a row", per_row(lambda run: run["shards_cpu_ns"])),
    ("the client's cpu, ns a row", per_row(lambda run: run["client_cpu_ns"])),
    ("tasks, ns a row", per_row(lambda run: run["task_cpu_ns"])),
    ("loop steps, ns a row", per_row(lambda run: run["captures"]["cpu_ns"] + run["encodes"]["cpu_ns"])),
    ("merge polls a walk", lambda run: run["merges"]["polls"] / max(run["walks"], 1)),
    ("wall time, ms", lambda run: run["seconds"] * 1000),
]

# the figures a side may not be slower by beyond its ranges (the rules' second clause)
SLOWER = ["the shard's cpu, ns a row", "the client's cpu, ns a row", "wall time, ms"]


def way_of(run):
    """A run's way, keyed by its table and state.

    Arguments:
        run: a run's line
    """
    return (run["state"], run["body_bytes"], run["rows"], run["way"])


def rounds(directory, allocator):
    """Each side's rounds: for each way, each figure's median over the round's runs.

    Arguments:
        directory: the directory of the runs
        allocator: which allocator's runs
    """
    sides = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list)))
    for path in sorted(Path(directory).glob(f"r*-*-{allocator}.txt")):
        side = re.match(r"r\d+-([A-Z])-", path.name).group(1)
        by_way = collections.defaultdict(list)
        for line in open(path):
            if line.startswith("{"):
                run = json.loads(line)
                by_way[way_of(run)].append(run)
        for way, runs in by_way.items():
            for name, read in FIGURES:
                sides[side][way][name].append(statistics.median(read(run) for run in runs))
    return sides


def summary(values):
    """A side's median over its rounds, and the least and the greatest.

    Arguments:
        values: each round's figure
    """
    return statistics.median(values), min(values), max(values)


def disjoint(left, right):
    """Whether two sides' ranges do not meet.

    Arguments:
        left: one side's median, least and greatest
        right: the other's
    """
    return left[2] < right[1] or right[2] < left[1]


def number(value):
    """A figure as the tables print it.

    Arguments:
        value: the figure
    """
    return f"{value:,.0f}" if abs(value) >= 100 else f"{value:.2f}"


def main():
    """Print each allocator's tables and its rules judged."""
    directory = sys.argv[1]
    for allocator in ("mimalloc", "system"):
        sides = rounds(directory, allocator)
        if not sides:
            continue
        print(f"\n## On {allocator}\n")
        ways = sorted(sides["A"])
        for name, _ in FIGURES:
            print(f"\n### {name[0].upper() + name[1:]}\n")
            print("| State | Items | Rows | Way | A | B | C | B/A | C/A | C/B |")
            print("| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
            for way in ways:
                cells = {side: summary(sides[side][way][name]) for side in SIDES if sides[side][way][name]}
                if len(cells) < len(SIDES):
                    continue
                shown = [f"{number(cells[s][0])} [{number(cells[s][1])}, {number(cells[s][2])}]" for s in SIDES]
                ratios = []
                for top, bottom in (("B", "A"), ("C", "A"), ("C", "B")):
                    ratio = cells[top][0] / cells[bottom][0] if cells[bottom][0] else 0.0
                    mark = " (disjoint)" if disjoint(cells[top], cells[bottom]) else ""
                    ratios.append(f"{ratio:.3f}{mark}")
                state, body, rows, way_name = way
                print(f"| {state} | {body} B | {rows:,} | {way_name} | " + " | ".join(shown + ratios) + " |")
        print(f"\n### The decision rules on {allocator}\n")
        for side in ("B", "C"):
            for state, key in (("resident", "merge-cpu-rows-kib"), ("archived", "merge-cpu-archived-kib")):
                way = (state, 1000, 200000, "rows")
                mine = summary(sides[side][way]["merges and wave readers, ns a row"])
                base = summary(sides["A"][way]["merges and wave readers, ns a row"])
                lower = mine[0] < base[0] and disjoint(mine, base)
                print(f"- Side {side}, rule 1 ({key}): {number(mine[0])} against A's {number(base[0])}, "
                      f"{'lower, disjoint' if lower else 'not lower beyond the ranges'}")
            slower = []
            for way in ways:
                for name in SLOWER:
                    mine = summary(sides[side][way][name])
                    base = summary(sides["A"][way][name])
                    if mine[0] > base[0] and disjoint(mine, base):
                        slower.append(f"{way[0]} {way[1]} B {way[2]:,} {way[3]}: {name} {mine[0] / base[0]:.3f}")
            verdict = "holds" if not slower else "misses: " + "; ".join(slower)
            print(f"- Side {side}, rule 2 (nothing slower than A beyond its ranges): {verdict}")


if __name__ == "__main__":
    main()
