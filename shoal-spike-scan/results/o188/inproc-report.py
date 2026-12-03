#!/usr/bin/env python3
"""O188's in-process A/B/C, side against side, on each allocator.

Reads the runs `inproc-cgu1.sh` wrote, `r<n>-<side>-<allocator>.txt`, each a whole run of
`what_an_encode_step_costs` printing a JSON line a run of each way. A round's figure for a way is the median of
its three runs; a side's is the median of its rounds, with the least and the greatest beside it. Prints, for
each allocator, a table a figure, each way's sides beside each other and B and C against A, a pair of ranges
marked disjoint where they do not meet; then the decision rules of `predictions.md`, judged on the figures.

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

# the figures each table prints, by name: how each is read from a run's line, a row's share where it is one
FIGURES = [
    ("encode steps' own cpu, ns a row", lambda d: d["encodes"]["cpu_ns"] / d["rows"]),
    ("captures' own cpu, ns a row", lambda d: d["captures"]["cpu_ns"] / d["rows"]),
    ("the shard's cpu, ns a row", lambda d: d["shards_cpu_ns"] / d["rows"]),
    ("the client's cpu, ns a row", lambda d: d["client_cpu_ns"] / d["rows"]),
    ("merges and wave readers, ns a row", lambda d: d["merge_cpu_ns"] / d["rows"]),
    ("tasks, ns a row", lambda d: d["task_cpu_ns"] / d["rows"]),
    ("bytes the encode steps copied, a row", lambda d: d["encodes"]["bytes"] / d["rows"]),
    ("keys an encode step", lambda d: d["encode_keys_a_step"]),
    ("wall time, ms", lambda d: d["seconds"] * 1000),
]

# the figures a side may not be slower by beyond its ranges (the rules' second clauses)
SLOWER = ["the shard's cpu, ns a row", "the client's cpu, ns a row", "wall time, ms"]


def way_of(line):
    """A run's way, as its table, its rows' bytes and its way.

    Arguments:
        line: the run's line
    """
    return (line["table"], line["body_bytes"], line["way"])


def read(root):
    """Every round's figure of every way, by allocator, side and way: a list of the rounds' medians.

    Arguments:
        root: the directory of runs
    """
    figures = collections.defaultdict(lambda: collections.defaultdict(list))
    for path in sorted(root.glob("r*-*-*.txt")):
        named = re.match(r"r(\d+)-([ABC])-(\w+)\.txt$", path.name)
        if not named:
            continue
        side, allocator = named.group(2), named.group(3)
        runs = collections.defaultdict(list)
        for text in path.read_text().splitlines():
            if text.startswith("{"):
                line = json.loads(text)
                runs[way_of(line)].append(line)
        # a round's figure is the median of its runs
        for way, lines in runs.items():
            round_figure = {name: statistics.median(read_figure(line) for line in lines) for name, read_figure in FIGURES}
            figures[allocator][(side, way)].append(round_figure)
    return figures


def spread(rounds, name):
    """A side's figure over its rounds: the median, the least and the greatest.

    Arguments:
        rounds: its rounds' figures
        name: the figure
    """
    values = [round_figure[name] for round_figure in rounds]
    return statistics.median(values), min(values), max(values)


def shown(value):
    """A figure's median and range as a table prints it.

    Arguments:
        value: the median, least and greatest
    """
    median, least, greatest = value
    digits = 0 if median >= 100 else 2
    return f"{median:.{digits}f} [{least:.{digits}f}, {greatest:.{digits}f}]"


def against(side, base):
    """A side's median against another's, and whether their ranges are disjoint.

    Arguments:
        side: the side's median, least and greatest
        base: the other's
    """
    ratio = side[0] / base[0] if base[0] else float("nan")
    disjoint = side[2] < base[1] or side[1] > base[2]
    return f"{ratio:.3f}{' (disjoint)' if disjoint else ''}"


def main():
    """Print each allocator's tables, then the rules judged."""
    figures = read(Path(sys.argv[1]))
    for allocator in sorted(figures):
        by = figures[allocator]
        ways = sorted({way for (_, way) in by})
        print(f"\n## On {allocator}\n")
        for name, _ in FIGURES:
            print(f"\n### {name.capitalize()}\n")
            print("| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |")
            print("| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
            for way in ways:
                sides = {side: spread(by[(side, way)], name) for side in SIDES if by.get((side, way))}
                if len(sides) < len(SIDES):
                    continue
                print(f"| {way[0]} | {way[1]} | {way[2]} | "
                      + " | ".join(shown(sides[side]) for side in SIDES)
                      + f" | {against(sides['B'], sides['A'])} | {against(sides['C'], sides['A'])} | "
                      f"{against(sides['C'], sides['B'])} |")
        # the rules, as predictions.md wrote them
        print(f"\n### The decision rules on {allocator}\n")
        encode = "encode steps' own cpu, ns a row"
        rows_kib = ("items", 1000, "rows")
        filtered_kib = ("items", 1000, "filtered, one kind in a hundred")
        projected_kib = ("items", 1000, "projected to its title")
        def lower(side, base, way):
            """Whether a side's encode cpu a row is lower than another's, the ranges disjoint."""
            return spread(by[(side, way)], encode)[2] < spread(by[(base, way)], encode)[1]
        def slower(side):
            """Every way and figure a side is slower by than A beyond its ranges."""
            found = []
            for way in ways:
                for name in SLOWER:
                    if spread(by[(side, way)], name)[1] > spread(by[("A", way)], name)[2]:
                        found.append(f"{way[0]} {way[1]} {way[2]}: {name}")
            return found
        b_slower, c_slower = slower("B"), slower("C")
        print(f"- B's first clause, a kibibyte item's encode cpu a row in rows lower than A's, disjoint: "
              f"{'held' if lower('B', 'A', rows_kib) else 'missed'}")
        print(f"- B's second clause, no way slower than A beyond its ranges: {'held' if not b_slower else 'missed: ' + '; '.join(b_slower)}")
        print(f"- C's first clause, the filtered and projected kibibyte items' encode cpu a row lower than B's, disjoint: "
              f"{'held' if lower('C', 'B', filtered_kib) and lower('C', 'B', projected_kib) else 'missed'}")
        print(f"- C's second clause, no way slower than A beyond its ranges: {'held' if not c_slower else 'missed: ' + '; '.join(c_slower)}")


if __name__ == "__main__":
    main()
