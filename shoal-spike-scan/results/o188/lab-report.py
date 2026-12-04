#!/usr/bin/env python3
"""O188's A/B/C on titan, side against side: M24's exit harness's pace sweep with sides.

Reads `arms.json`, which `m24-exit-report.py` wrote of a run's captures beside its report. An arm's kind is
`pace-<way><side>`, the way `p25` (a scan in rows at the default share), `projected` or `filtered`, and the side
`A`, `B` or `C`; the control is `pace-ctl`. A side's figure for a way is the median of its rounds, with the least and
the greatest beside it. Prints, for each way, the sides beside each other and B and C against A, a pair of ranges
marked disjoint where they do not meet:

- the cell's read p99 during the scan, and its ratio over the window before it;
- the node's cpu a row the scan read, and its scan steps' own cpu a row read;
- the encode steps' own cpu a row the scan read;
- the scan's seconds.

Usage: python3 -I lab-report.py <arms.json>
"""

import json
import re
import statistics
import sys

# the sides, in the order the tables print them
SIDES = ["A", "B", "C"]

# the ways, as their arms are tagged, and as the tables name them
WAYS = [("p25", "a scan in rows, 25% of the link"), ("projected", "projected"), ("filtered", "filtered")]

# each figure by name, and how it is read from an arm
FIGURES = [
    ("the cell's read p99 during, µs", lambda arm: arm["read_p99"][1]),
    ("the cell's read p99, during over before", lambda arm: arm["read_ratio"]),
    ("the node's cpu a row read, µs", lambda arm: arm["scan"]["node_cpu_us_per_read"]),
    ("scan steps' own cpu a row read, µs", lambda arm: arm["scan"]["step_cpu_us_per_read"]),
    # by the rows the scan read, since a row side C drops on the loop is taken and copied nothing
    ("encode steps' own cpu a row read, ns", lambda arm: arm["encodes"]["cpu_ns"] / max(arm["scan"]["rows_read"], 1)),
    ("the scan's seconds", lambda arm: arm["scan"]["secs"]),
]


def spread(values):
    """A figure over its rounds: the median, the least and the greatest.

    Arguments:
        values: its rounds' values
    """
    return statistics.median(values), min(values), max(values)


def shown(value):
    """A figure's median and range as a table prints it.

    Arguments:
        value: the median, least and greatest
    """
    median, least, greatest = value
    digits = 0 if median >= 100 else (2 if median < 10 else 1)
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
    """Print each figure's table, the ways down and the sides across, and the control."""
    arms = json.load(open(sys.argv[1]))["arms"]
    by = {}
    controls = []
    for arm in arms:
        kind = arm.get("kind", "")
        if kind == "pace-ctl":
            controls.append(arm)
            continue
        named = re.match(r"pace-(p25|projected|filtered)([ABC])$", kind)
        if named and arm.get("scan"):
            by.setdefault((named.group(1), named.group(2)), []).append(arm)
    rounds = sorted({arm["round"] for arm in arms})
    print(f"# O188's A/B/C on titan: {len(rounds)} rounds\n")
    if controls:
        print(f"The control, the cell alone: its read p99 {shown(spread([arm['read_p99'][1] for arm in controls]))} µs, "
              f"during over before {shown(spread([arm['read_ratio'] for arm in controls]))}.\n")
    for name, read in FIGURES:
        print(f"\n## {name.capitalize()}\n")
        print("| Way | A | B | C | B/A | C/A | C/B |")
        print("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for way, way_name in WAYS:
            sides = {}
            for side in SIDES:
                values = [read(arm) for arm in by.get((way, side), [])]
                if values:
                    sides[side] = spread(values)
            if len(sides) < len(SIDES):
                continue
            print(f"| {way_name} | " + " | ".join(shown(sides[side]) for side in SIDES)
                  + f" | {against(sides['B'], sides['A'])} | {against(sides['C'], sides['A'])} | {against(sides['C'], sides['B'])} |")


if __name__ == "__main__":
    main()
