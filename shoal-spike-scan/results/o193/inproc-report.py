#!/usr/bin/env python3
"""O193's in-process report: what_an_index_of_many_commits_costs's runs, the merge rule held against lazy leveling.

    python3 -I shoal-spike-scan/results/o193/inproc-report.py <inproc directory> [runs.jsonl]

Each line of the runs file is one run (order_runs.rs, ORDER_RUNS): a fresh standalone node of two shards, a shape
loaded into a declared table, every index's runs sampled while it loaded, the index at rest, then the node restarted
and covering ordered pages read cold. For each shape it gives, a side each, the runs an index held on average over the
load, the most it held, its runs at rest, an entry's rewrites, the writes a second and the process's cpu a write, and
what a covering page read of the index: its pages from the device and found cached, and the pages a second; each its
median and range over the rounds, every side over `tiered`, and whether their ranges are disjoint.
"""

import json
import pathlib
import statistics
import sys


def spread(values):
    """A figure's median and range as text, and the three numbers"""
    values = sorted(values)
    median = statistics.median(values)
    # whole numbers past a thousand, four figures below
    shown = (lambda value: f"{value:,.0f}") if abs(median) >= 1000 else (lambda value: f"{value:,.4g}")
    return f"{shown(median)} [{shown(values[0])}, {shown(values[-1])}]", median, values[0], values[-1]


def against(base, other):
    """A side's row cells against the base: its ratio of medians, and whether their ranges are disjoint"""
    _, base_median, base_lo, base_hi = spread(base)
    _, median, lo, hi = spread(other)
    ratio = f"{median / base_median:.3f}" if base_median else "-"
    disjoint = "yes" if hi < base_lo or lo > base_hi else "no"
    return f"{ratio}, {disjoint}"


def mean(values):
    """A list's mean, zero for none"""
    return sum(values) / len(values) if values else 0.0


# every figure a run gives, by its name in the table
FIGURES = {
    "runs an index, mean over the load": lambda run: run["runs_mean"],
    "most runs an index held": lambda run: max(run["runs_max"]),
    "runs an index at rest": lambda run: mean(run["runs"]),
    "runs an index after the restart": lambda run: mean(run["started_runs"]),
    "commits an index": lambda run: mean(run["commits"]),
    "rewrites an entry": lambda run: run["rewrites"],
    "merges": lambda run: run["merges"],
    "writes a second": lambda run: run["writes_per_sec"],
    "process cpu a write, µs": lambda run: run["cpu_ns_per_write"] / 1000,
    "index pages a covering page, device": lambda run: run["index_pages_per_page"],
    "index pages a covering page, cached": lambda run: run["index_hits_per_page"],
    "covering pages a second": lambda run: run["pages_per_sec"],
}


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    root = pathlib.Path(sys.argv[1])
    name = sys.argv[2] if len(sys.argv) == 3 else "runs.jsonl"
    runs = [json.loads(line) for line in (root / name).read_text(encoding="utf-8").splitlines() if line.startswith("{")]
    groups = {}
    for run in runs:
        groups.setdefault(run["shape"], {}).setdefault(run["side"], []).append(run)
    label = runs[0]["label"] if runs else "-"
    print(f"## what_an_index_of_many_commits_costs on {label}, {len(runs)} runs")
    print()
    for shape, sides in sorted(groups.items()):
        others = [side for side in ("lazy", "lazy2") if side in sides]
        base = sides.get("tiered", [])
        print(f"### {shape}, {len(base)} rounds of tiered")
        print()
        header = " | ".join(["Tiered"] + [side.capitalize() for side in others] + [f"{side.capitalize()} / tiered, disjoint" for side in others])
        print(f"| Figure | {header} |")
        print("| --- | " + " | ".join(["---:"] * (1 + 2 * len(others))) + " |")
        for figure, of in FIGURES.items():
            base_values = [of(run) for run in base]
            cells = [spread(base_values)[0] if base else "-"]
            cells += [spread([of(run) for run in sides[side]])[0] for side in others]
            cells += [against(base_values, [of(run) for run in sides[side]]) if base else "-" for side in others]
            print(f"| {figure} | " + " | ".join(cells) + " |")
        print()


if __name__ == "__main__":
    main()
