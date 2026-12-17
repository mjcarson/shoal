#!/usr/bin/env python3
"""O212's in-process A/B, side B against side A.

Reads the runs `inproc.sh` wrote, `r<n>-<side>-mimalloc.txt`, each a whole run of `what_a_merge_costs` printing a
JSON line a run of each way. A round's figure for a way is the median of its three runs; a side's is the median of
its rounds, with the least and the greatest beside it. Prints a table a figure, each way's two sides beside each other
and B against A, the pair of ranges marked disjoint where they do not meet; then O212's performance criterion and the
figures its node records, judged on the archived kibibyte rows of the full table, every row handed out.

Side A reads its page parts' own cpu by the thread's clock, side B by each poll's wall, so the parts' figures are read
two ways; the shard thread's own time (`shards_cpu_ns`, from its schedstat, and its user and system time from its stat)
is read the same way on both and is what the criterion judges.

Usage: python3 -I inproc-report.py <dir of runs>
"""

import collections
import json
import re
import statistics
import sys
from pathlib import Path

# the sides, in the order the tables print them
SIDES = ["A", "B"]


def per_row(name):
    """A figure a row the table holds, read from a run's line by a function of it.

    Arguments:
        name: how the figure is read from a run's line
    """
    return lambda run: name(run) / run["rows"]


# the figures each table prints, by name, and how each is read from a run's line
FIGURES = [
    ("the shard's cpu, ns a row", per_row(lambda run: run["shards_cpu_ns"])),
    ("the shard's system time, ns a row", per_row(lambda run: run["shard_threads"]["system_ns"])),
    ("the shard's user time, ns a row", per_row(lambda run: run["shard_threads"]["user_ns"])),
    ("merges and wave readers, ns a row (A by the thread's clock, B by the wall)", per_row(lambda run: run["merge_cpu_ns"])),
    ("tasks, ns a row (A by the thread's clock, B by the wall)", per_row(lambda run: run["task_cpu_ns"])),
    ("loop steps, ns a row", per_row(lambda run: run["captures"]["cpu_ns"] + run["encodes"]["cpu_ns"])),
    ("merge polls a walk", lambda run: run["merges"]["polls"] / max(run["walks"], 1)),
    ("reader polls a walk", lambda run: run["readers"]["polls"] / max(run["walks"], 1)),
    ("the client's cpu, ns a row", per_row(lambda run: run["client_cpu_ns"])),
    ("wall time, ms", lambda run: run["seconds"] * 1000),
]

# the way the criterion judges: archived kibibyte rows of the full table, every row handed out
CRITERION = ("archived", 1000, 200000, "rows")


def way_of(run):
    """A run's way, keyed by its table and state.

    Arguments:
        run: a run's line
    """
    return (run["state"], run["body_bytes"], run["rows"], run["way"])


def rounds(directory):
    """Each side's rounds: for each way, each figure's median over the round's runs.

    Arguments:
        directory: the directory of the runs
    """
    sides = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list)))
    for path in sorted(Path(directory).glob("r*-*-mimalloc.txt")):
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
    """Print each figure's table, then the criterion judged."""
    sides = rounds(sys.argv[1])
    counts = {side: len(sides[side][CRITERION]["wall time, ms"]) for side in SIDES}
    print(f"Rounds: A {counts['A']}, B {counts['B']}, on mimalloc; a cell is a side's median [least, greatest].")
    ways = sorted(sides["A"])
    for name, _ in FIGURES:
        print(f"\n### {name[0].upper() + name[1:]}\n")
        print("| State | Items | Rows | Way | A | B | B − A | B/A |")
        print("| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |")
        for way in ways:
            cells = {side: summary(sides[side][way][name]) for side in SIDES if sides[side][way][name]}
            if len(cells) < len(SIDES):
                continue
            shown = [f"{number(cells[s][0])} [{number(cells[s][1])}, {number(cells[s][2])}]" for s in SIDES]
            ratio = cells["B"][0] / cells["A"][0] if cells["A"][0] else 0.0
            mark = " (disjoint)" if disjoint(cells["B"], cells["A"]) else ""
            state, body, rows, way_name = way
            print(f"| {state} | {body} B | {rows:,} | {way_name} | " + " | ".join(shown)
                  + f" | {number(cells['B'][0] - cells['A'][0])} | {ratio:.3f}{mark} |")
    print("\n### O212's criterion\n")
    mine = summary(sides["B"][CRITERION]["the shard's cpu, ns a row"])
    base = summary(sides["A"][CRITERION]["the shard's cpu, ns a row"])
    fell = base[0] - mine[0]
    met = fell >= 100 and disjoint(mine, base)
    print(f"- The shard's cpu an archived kibibyte row, every row handed out: A {number(base[0])} "
          f"[{number(base[1])}, {number(base[2])}], B {number(mine[0])} [{number(mine[1])}, {number(mine[2])}], "
          f"{number(fell)} ns less, {'disjoint' if disjoint(mine, base) else 'the ranges meet'}: "
          f"{'met' if met else 'unmet'} (at least 100 ns less, disjoint)")
    print(f"- reef figures (o212-archived-shard-ns): before [{base[0]:.0f}, {base[1]:.0f}, {base[2]:.0f}], "
          f"after [{mine[0]:.0f}, {mine[1]:.0f}, {mine[2]:.0f}]")


if __name__ == "__main__":
    main()
