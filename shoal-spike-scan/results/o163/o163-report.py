"""O163's before and after: each refusal's time and encode steps, and the cell's p99s beside the asks against alone

Reads the runs o163-ab.sh wrote, `r<round>-<side>.json`, side A the tree before O163 and side B O163's, and prints a
markdown table of each figure's medians by side, their ranges over the rounds, and whether the ranges are disjoint,
which is the lab's rule for a difference.

    python3 -I shoal-spike-scan/results/o163/o163-report.py ../shoal-benchmarks/shoal-spike-scan/results/o163/runs
"""

import json
import pathlib
import statistics
import sys

SIDES = {"A": "before", "B": "after"}


def runs(folder):
    """Every run's record by side, in round order

    Arguments:
        folder: the runs' folder
    """
    by_side = {side: [] for side in SIDES}
    for path in sorted(folder.glob("r*-*.json"), key=lambda path: int(path.stem[1:].split("-")[0])):
        side = path.stem.split("-")[1]
        by_side[side].append(json.loads(path.read_text()))
    return by_side


def figures(record):
    """The figures one run gives, by name: each refusal's median time and steps, and the cell's p99 ratios

    Arguments:
        record: the run's record
    """
    out = {}
    for name, refusal in record["refusals"].items():
        out[f"{name} refusal, ms"] = statistics.median(refusal["ms"])
        out[f"{name} encode steps an ask"] = statistics.median(refusal["steps"])
    alone, beside = record["alone"], record["beside"]
    out["cell insert p99 beside / alone"] = beside["insert_p99_us"] / alone["insert_p99_us"]
    out["cell get p99 beside / alone"] = beside["get_p99_us"] / alone["get_p99_us"]
    out["cell insert p99 alone, us"] = alone["insert_p99_us"]
    out["cell get p99 alone, us"] = alone["get_p99_us"]
    out["asks in 20 s beside the cell"] = record["asks"]
    return out


def main():
    """Print the table"""
    folder = pathlib.Path(sys.argv[1])
    by_side = {side: [figures(record) for record in records] for side, records in runs(folder).items()}
    names = list(by_side["A"][0]) if by_side["A"] else list(by_side["B"][0])
    print(f"Rounds: {len(by_side['A'])} before, {len(by_side['B'])} after.\n")
    print("| Figure | Before | After | Disjoint |")
    print("| --- | --- | --- | --- |")
    for name in names:
        cells = []
        ranges = []
        for side in SIDES:
            values = [run[name] for run in by_side[side]]
            low, high = min(values), max(values)
            ranges.append((low, high))
            cells.append(f"{statistics.median(values):.3g} [{low:.3g}, {high:.3g}]")
        disjoint = ranges[0][1] < ranges[1][0] or ranges[1][1] < ranges[0][0]
        print(f"| {name} | {cells[0]} | {cells[1]} | {'yes' if disjoint else 'no'} |")


if __name__ == "__main__":
    main()
