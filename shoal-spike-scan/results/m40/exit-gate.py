#!/usr/bin/env python3
"""M40's exit: each member's levels by arm, from the slim captures m23-lab.sh's `fetch` writes

Reads `m23-r<round>-big.json` and `m23-r<round>-side.txt` under a results directory (`<out>/m23`) and, for every
arm of every round, each member's F180 figures (`server_series[].levels`, counted since the member started) as the
change from the arm's first sample to its last: Bulk's takes a device's gate let on open and held to its floor, and
the share open; Bulk's and Standard's device I/Os; and Bulk's client scan pages. A sample may lag its arm by up to
four seconds (the bench samples every 2 s, a node reports every 2 s), so a short arm's figures carry a little of the
next. Prints a table a round, then each figure's median and range over a side's rounds.

    python3 -I shoal-spike-scan/results/m40/exit-gate.py ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23
"""

import json
import os
import re
import statistics
import sys
from collections import defaultdict

BIG = re.compile(r"^m23-r(\d+)-big\.json$")
MEMBERS = ["europa", "titan", "hyperion"]
# each arm the reports name, by its id
ARMS = {
    "rw50/b1/none": "cell alone",
    "scan/Big/none": "Big alone",
    "scan/Keyword/none": "Keyword alone",
    "rw50/b1/scan": "cell beside Big",
}


def side_of(directory, round_):
    """A round's side, from its side.txt"""
    path = os.path.join(directory, f"m23-r{round_}-side.txt")
    if not os.path.exists(path):
        return "?"
    return open(path).read().split(":")[0].replace("side", "").strip()


def delta(series, member, level, figure):
    """A member's figure at a level, its last sample less its first"""
    values = [
        ((sample.get("levels") or {}).get(member) or {}).get(level, {}).get(figure)
        for sample in series
    ]
    values = [value for value in values if value is not None]
    if len(values) < 2:
        return None
    return values[-1] - values[0]


def arm_figures(run):
    """Each member's figures over one arm's run"""
    series = run.get("server_series") or []
    figures = {}
    for member in MEMBERS:
        opened = delta(series, member, "bulk", "gate_open")
        shut = delta(series, member, "bulk", "gate_shut")
        if opened is None or shut is None:
            continue
        figures[(member, "Bulk gate takes, open")] = opened
        figures[(member, "Bulk gate takes, shut")] = shut
        if opened + shut:
            figures[(member, "Bulk gate open share")] = opened / (opened + shut)
        for level in ("bulk", "standard"):
            ios = delta(series, member, level, "device_ios")
            if ios is not None:
                figures[(member, f"{level.capitalize()} device I/Os")] = ios
        pages = delta(series, member, "bulk", "pages")
        if pages is not None:
            figures[(member, "Bulk scan pages")] = pages
    return figures


def fmt(value):
    """A figure to three significant digits"""
    if value is None:
        return "-"
    if isinstance(value, float) and abs(value) < 10:
        return f"{value:.3f}"
    return f"{value:,.0f}"


def main():
    """The tables"""
    directory = sys.argv[1]
    rounds = sorted(
        (int(m.group(1)), name) for name in os.listdir(directory) if (m := BIG.match(name))
    )
    by_side = defaultdict(lambda: defaultdict(list))
    print("# M40's exit: each member's levels by arm\n")
    print(f"Read from `{directory}` by `exit-gate.py`: F180's figures, each arm's last sample less its first.\n")
    for round_, name in rounds:
        side = side_of(directory, round_)
        capture = json.load(open(os.path.join(directory, name)))
        print(f"## Round {round_}, side {side}\n")
        print("| Arm | Member | Figure | Value |")
        print("| --- | --- | --- | --- |")
        for arm in capture.get("arms") or []:
            label = ARMS.get(arm.get("id"))
            if label is None:
                continue
            for run in arm.get("runs") or []:
                for (member, figure), value in sorted(arm_figures(run).items()):
                    print(f"| {label} | {member} | {figure} | {fmt(value)} |")
                    by_side[side][(label, member, figure)].append(value)
        print()
    print("## By side, median [range] over its rounds\n")
    sides = sorted(by_side)
    print("| Arm | Member | Figure | " + " | ".join(sides) + " |")
    print("| --- | --- | --- | " + " | ".join("---" for _ in sides) + " |")
    keys = sorted({key for side in sides for key in by_side[side]})
    for key in keys:
        cells = []
        for side in sides:
            values = by_side[side].get(key) or []
            if values:
                cells.append(f"{fmt(statistics.median(values))} [{fmt(min(values))}, {fmt(max(values))}]")
            else:
                cells.append("-")
        print(f"| {key[0]} | {key[1]} | {key[2]} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
