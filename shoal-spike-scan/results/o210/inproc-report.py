#!/usr/bin/env python3
"""O210's in-process A/B, side against side.

Reads the runs `inproc.sh` wrote, `r<n>-<side>.txt`, each a whole run of `what_an_encode_step_costs` printing a
JSON line a run of each way. A round's figure for a way is the median of its three runs; a side's is the median of
its rounds, with the least and the greatest beside it. Prints a table a figure, each way's sides beside each other
and B against A, a pair of ranges marked disjoint where they do not meet; then O210's two performance criteria,
judged on the sorted events read in rows.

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

# the figures each table prints, by name, and how each is read from a run's line
FIGURES = [
    ("archive reads", lambda d: d["reads"]),
    ("partitions from memory", lambda d: d["resident"]),
    ("wall time, ms", lambda d: d["seconds"] * 1000),
    ("the shard's cpu, ms", lambda d: d["shards_cpu_ns"] / 1e6),
    ("the client's cpu, ms", lambda d: d["client_cpu_ns"] / 1e6),
    ("merges and wave readers, ms", lambda d: d["merge_cpu_ns"] / 1e6),
]

# the way O210's criteria are judged on: the sorted events read whole in rows
EVENTS_ROWS = ("events", 1000, "rows")


def way_of(line):
    """A run's way, as its table, its rows' bytes and its way.

    Arguments:
        line: the run's line
    """
    return (line["table"], line["body_bytes"], line["way"])


def read(root):
    """Every round's figure of every way, by side and way: a list of the rounds' medians.

    Arguments:
        root: the directory of runs
    """
    figures = collections.defaultdict(list)
    for path in sorted(root.glob("r*-*.txt")):
        named = re.match(r"r(\d+)-([AB])\.txt$", path.name)
        if not named:
            continue
        side = named.group(2)
        runs = collections.defaultdict(list)
        for text in path.read_text().splitlines():
            if text.startswith("{"):
                line = json.loads(text)
                runs[way_of(line)].append(line)
        # a round's figure is the median of its runs
        for way, lines in runs.items():
            round_figure = {name: statistics.median(read_figure(line) for line in lines) for name, read_figure in FIGURES}
            figures[(side, way)].append(round_figure)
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
    """Print each figure's table, then O210's criteria judged."""
    by = read(Path(sys.argv[1]))
    ways = sorted({way for (_, way) in by})
    rounds = {side: len(by.get((side, EVENTS_ROWS), [])) for side in SIDES}
    print(f"Rounds a side: {rounds}")
    for name, _ in FIGURES:
        print(f"\n### {name.capitalize()}\n")
        print("| Table | Rows' bytes | Way | A | B | B/A |")
        print("| --- | ---: | --- | ---: | ---: | ---: |")
        for way in ways:
            sides = {side: spread(by[(side, way)], name) for side in SIDES if by.get((side, way))}
            if len(sides) < len(SIDES):
                continue
            print(f"| {way[0]} | {way[1]} | {way[2]} | {shown(sides['A'])} | {shown(sides['B'])} | "
                  f"{against(sides['B'], sides['A'])} |")
    # O210's criteria, as its node wrote them before any round
    print("\n### O210's criteria\n")
    reads_a = spread(by[("A", EVENTS_ROWS)], "archive reads")
    reads_b = spread(by[("B", EVENTS_ROWS)], "archive reads")
    wall_a = spread(by[("A", EVENTS_ROWS)], "wall time, ms")
    wall_b = spread(by[("B", EVENTS_ROWS)], "wall time, ms")
    held_reads = reads_b[0] <= reads_a[0] / 100
    held_wall = wall_b[0] <= wall_a[0] / 2 and wall_b[2] < wall_a[1]
    print(f"- The events' archive reads in rows, B at most 1% of A's: B {shown(reads_b)} against A {shown(reads_a)}, "
          f"{'held' if held_reads else 'missed'}")
    print(f"- Their wall time, B at most half A's, the ranges disjoint: B {shown(wall_b)} against A {shown(wall_a)}, "
          f"{'held' if held_wall else 'missed'}")


if __name__ == "__main__":
    main()
