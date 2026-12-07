#!/usr/bin/env python3
"""O192's in-process report: what_a_merge_holds's runs, a merge's steps held against on, from inproc.sh's output.

    python3 -I shoal-spike-scan/results/o192/inproc-report.py <inproc directory> [runs.jsonl]

Each line of the runs file is one run (merge_holds.rs, MERGE_HOLD): a fresh cluster of one, new partitions `depth`
in flight through a warmup and a window, every poll of every compaction job timed by its own cpu. For each depth it
gives the inserts a second, their p50, p99, p99.9 and max, a merge's polls past 100 µs, 1 ms and 10 ms of their own
cpu and the longest, and a merge job's wall and partitions, each its median and range a side, on over held, and
whether the ranges are disjoint; then, a side each, the long polls by the phases they ran in, summed over its runs.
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


def compare(held, on):
    """One figure's row: held, on, on over held, and whether their ranges are disjoint"""
    held_text, held_median, held_lo, held_hi = spread(held)
    on_text, on_median, on_lo, on_hi = spread(on)
    ratio = f"{on_median / held_median:.3f}" if held_median else "-"
    disjoint = "yes" if on_hi < held_lo or on_lo > held_hi else "no"
    return held_text, on_text, ratio, disjoint


# every figure a run gives, by its name in the table
FIGURES = {
    "inserts a second": lambda run: run["insert_per_sec"],
    "insert p50, ms": lambda run: run["insert_p50_us"] / 1000,
    "insert p99, ms": lambda run: run["insert_p99_us"] / 1000,
    "insert p99.9, ms": lambda run: run["insert_p999_us"] / 1000,
    "insert max, ms": lambda run: run["insert_max_us"] / 1000,
    "merge polls": lambda run: run["polls"],
    "merge polls past 100 µs": lambda run: run["polls_past_100us"],
    "merge polls past 1 ms": lambda run: run["polls_past_1ms"],
    "merge polls past 10 ms": lambda run: run["polls_past_10ms"],
    "longest merge poll, µs": lambda run: run["poll_longest_cpu_ns"] / 1000,
    "longest merge poll by wall, µs": lambda run: run["poll_longest_wall_ns"] / 1000,
    "merge jobs": lambda run: run["jobs"],
    "merge job, ms": lambda run: run["job_wall_ns"] / max(run["jobs"], 1) / 1e6,
    "longest merge job, ms": lambda run: run["job_wall_max_ns"] / 1e6,
    "partitions a job": lambda run: run["job_partitions"] / max(run["jobs"], 1),
    "merged over inserted": lambda run: run["job_partitions"] / max(run.get("inserted", run["insert_per_sec"] * run["secs"]), 1),
}


def main():
    if len(sys.argv) not in (2, 3):
        sys.exit(__doc__)
    root = pathlib.Path(sys.argv[1])
    name = sys.argv[2] if len(sys.argv) == 3 else "runs.jsonl"
    runs = [json.loads(line) for line in (root / name).read_text(encoding="utf-8").splitlines() if line.startswith("{")]
    groups = {}
    for run in runs:
        groups.setdefault(run["depth"], {}).setdefault(run["side"], []).append(run)
    label = runs[0]["label"] if runs else "-"
    print(f"## what_a_merge_holds on {label}, {len(runs)} runs")
    print()
    # every side that ran against held, by its name in the runs: the runs of 2026-12-07 named the merge queue at
    # 100 µs `on` and at 500 µs, the goal shipped, `on500`; later runs name the shipped goal `on` and 100 µs `on100`
    others = sorted({side for sides in groups.values() for side in sides if side != "held"})
    header = " | ".join(["Held"] + [side.capitalize() for side in others] + [f"{side.capitalize()} / held, disjoint" for side in others])
    print(f"| Depth | Figure | {header} |")
    print("| ---: | --- | " + " | ".join(["---:"] * (1 + 2 * len(others))) + " |")
    for depth, sides in sorted(groups.items()):
        held = sides.get("held", [])
        for figure, of in FIGURES.items():
            held_values = [of(run) for run in held]
            cells = [spread(held_values)[0] if held else "-"]
            ratios = []
            for side in others:
                runs_of = sides.get(side, [])
                values = [of(run) for run in runs_of]
                if held and runs_of:
                    _, text, ratio, disjoint = compare(held_values, values)
                    ratios.append(f"{ratio}, {disjoint}")
                else:
                    text = spread(values)[0] if runs_of else "-"
                    ratios.append("-")
                cells.append(text)
            print(f"| {depth} | {figure} | " + " | ".join(cells + ratios) + " |")
    print()
    # the long polls by phase, a side and depth each, summed over its runs, the longest the longest of any
    print("### Long polls by the phases they ran in, summed over a side's runs")
    print()
    print("| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Longest, µs |")
    print("| ---: | --- | --- | ---: | ---: | ---: | ---: |")
    for depth, sides in sorted(groups.items()):
        for side, side_runs in sorted(sides.items()):
            phases = {}
            for run in side_runs:
                for phase, figures in run["phases"].items():
                    held = phases.setdefault(phase, {"past_100us": 0, "past_1ms": 0, "past_1ms_alone": 0, "longest_ns": 0})
                    for key in ("past_100us", "past_1ms", "past_1ms_alone"):
                        held[key] += figures[key]
                    held["longest_ns"] = max(held["longest_ns"], figures["longest_ns"])
            for phase, figures in phases.items():
                if figures["past_100us"] == 0:
                    continue
                print(
                    f"| {depth} | {side} | {phase} | {figures['past_100us']:,} | {figures['past_1ms']:,} | "
                    f"{figures['past_1ms_alone']:,} | {figures['longest_ns'] / 1000:,.0f} |"
                )
    print()


if __name__ == "__main__":
    main()
