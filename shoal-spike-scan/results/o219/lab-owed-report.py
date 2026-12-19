#!/usr/bin/env python3
"""What a cell's nodes returned of what their purge budgets left owed, before evicting (O219's fourth and fifth cells).

Reads a cell directory of captures (cell-r<round>-<side>-cell.json) and prints, for each host and side, the checks
that began returning what a shard owed (`owed_returns`), the pieces those payments returned (`owed_pieces`, the
fifth cell's build on: the fourth's paid whole and counts none), the bytes they returned (`owed_bytes`) and the
checks that put their eviction off for a payment (`owed_deferrals`, the fifth cell's on) over each side-round's
measured arms, each the median of the side's rounds with its range; the partitions evicted are o194/overhead-report.py's
to say. A member's figures are counted since its node started, so an arm's are its last sample less its first.

    python3 -I shoal-spike-scan/results/o219/lab-owed-report.py <cell dir>
"""

import json
import re
import statistics
import sys
from pathlib import Path


# the figures read, in the order every list here keeps them
NAMES = ("owed_returns", "owed_pieces", "owed_bytes", "owed_deferrals")


def arm_figures(arm):
    """Each host's figures over an arm's runs, by NAMES, each its last sample less its first"""
    figures = {}
    for run in arm.get("runs", []):
        series = run.get("server_series", [])
        if len(series) < 2:
            continue
        first, last = series[0].get("memory", {}), series[-1].get("memory", {})
        for host, end in last.items():
            start = first.get(host, {})
            totals = figures.setdefault(host, [0] * len(NAMES))
            for at, name in enumerate(NAMES):
                totals[at] += end.get(name, 0) - start.get(name, 0)
    return figures


def side_round_figures(path):
    """A side-round's figures over both its measured arms, by host"""
    capture = json.loads(Path(path).read_text())
    totals = {}
    for arm in capture.get("arms", []):
        for host, figures in arm_figures(arm).items():
            summed = totals.setdefault(host, [0] * len(NAMES))
            for at in range(len(NAMES)):
                summed[at] += figures[at]
    return totals


def spread(values):
    """A median with its range, as the record quotes them"""
    return f"{statistics.median(values):,.0f} [{min(values):,.0f}, {max(values):,.0f}]"


def main():
    """Print the table"""
    cell = Path(sys.argv[1])
    # every side-round's figures, by side then host
    by_side = {}
    for path in sorted(cell.glob("cell-r*-cell.json")):
        side = re.match(r"cell-r\d+-([A-Z])-cell\.json", path.name).group(1)
        for host, figures in side_round_figures(path).items():
            by_side.setdefault(side, {}).setdefault(host, []).append(figures)
    print(f"# What the nodes returned of what they owed before evicting, {cell}\n")
    print("| Host | Side | Rounds | Checks that began paying what was owed | Pieces | MiB returned | Evictions put off |")
    print("| --- | --- | --- | --- | --- | --- | --- |")
    for side in sorted(by_side):
        for host in sorted(by_side[side]):
            rounds = by_side[side][host]
            returns = [figures[0] for figures in rounds]
            pieces = [figures[1] for figures in rounds]
            mib = [figures[2] / (1 << 20) for figures in rounds]
            deferrals = [figures[3] for figures in rounds]
            print(f"| {host} | {side} | {len(rounds)} | {spread(returns)} | {spread(pieces)} | {spread(mib)} | {spread(deferrals)} |")


if __name__ == "__main__":
    main()