#!/usr/bin/env python3
"""What a cell's nodes returned of what their purge budgets left owed, before evicting (O219's fourth cell).

Reads a cell directory of captures (cell-r<round>-<side>-cell.json) and prints, for each host and side, the checks
that returned what a shard owed (`owed_returns`) and the bytes they returned (`owed_bytes`) over each side-round's
measured arms, each the median of the side's rounds with its range; the partitions evicted are o194/overhead-report.py's
to say. A member's figures are counted since its node started, so an arm's are its last sample less its first.

    python3 -I shoal-spike-scan/results/o219/lab-owed-report.py <cell dir>
"""

import json
import re
import statistics
import sys
from pathlib import Path


def arm_figures(arm):
    """Each host's owed returns, owed bytes and partitions evicted over an arm's runs, last sample less first"""
    figures = {}
    for run in arm.get("runs", []):
        series = run.get("server_series", [])
        if len(series) < 2:
            continue
        first, last = series[0].get("memory", {}), series[-1].get("memory", {})
        for host, end in last.items():
            start = first.get(host, {})
            totals = figures.setdefault(host, [0, 0, 0])
            for at, name in enumerate(("owed_returns", "owed_bytes", "evicted_by_resident")):
                totals[at] += end.get(name, 0) - start.get(name, 0)
    return figures


def side_round_figures(path):
    """A side-round's figures over both its measured arms, by host"""
    capture = json.loads(Path(path).read_text())
    totals = {}
    for arm in capture.get("arms", []):
        for host, figures in arm_figures(arm).items():
            summed = totals.setdefault(host, [0, 0, 0])
            for at in range(3):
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
    print("| Host | Side | Rounds | Checks that returned what was owed | MiB returned |")
    print("| --- | --- | --- | --- | --- |")
    for side in sorted(by_side):
        for host in sorted(by_side[side]):
            rounds = by_side[side][host]
            returns = [figures[0] for figures in rounds]
            mib = [figures[1] / (1 << 20) for figures in rounds]
            print(f"| {host} | {side} | {len(rounds)} | {spread(returns)} | {spread(mib)} |")


if __name__ == "__main__":
    main()
