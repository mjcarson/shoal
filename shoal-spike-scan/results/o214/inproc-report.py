#!/usr/bin/env python3
"""O214's in-process report: what_a_merge_holds's runs, the map's commit as before O214 against on, from inproc.sh's output.

    python3 -I shoal-spike-scan/results/o214/inproc-report.py <inproc directory> [runs.jsonl] [base side]

Each line of the runs file is one run (merge_holds.rs, MERGE_HOLD): a fresh cluster of one, new partitions `depth`
in flight through a warmup and a window, every poll of every compaction job timed by its own cpu, and by its longest
item, the wall between two of its steps. For each depth it gives the inserts a second, their tails, a merge's polls
past 100 µs, 1 ms and 10 ms and the longest, and a merge job's wall, each its median and range a side, every side
over the base (`mapheld` unless named) and whether the ranges are disjoint; then the settle phase's figures by run,
the acceptance's count among them (settle polls past 1 ms whose longest item passed the goal); then, a side each, the
long polls by the phases they ran in, summed over its runs; then, where the runs name them (`long_items`, since the
commit after the A/B's), the steps each phase's long-item polls were held between, summed over a side's runs.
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


def compare(base, side):
    """One figure's row: the side, the side over the base, and whether their ranges are disjoint"""
    _, base_median, base_lo, base_hi = spread(base)
    side_text, side_median, side_lo, side_hi = spread(side)
    ratio = f"{side_median / base_median:.3f}" if base_median else "-"
    disjoint = "yes" if side_hi < base_lo or side_lo > base_hi else "no"
    return side_text, ratio, disjoint


def settle(run, key):
    """A run's figure for its settle phase, zero where the phase held no long poll"""
    return run["phases"].get("settle", {}).get(key, 0)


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
    "merge jobs": lambda run: run["jobs"],
    "merge job, ms": lambda run: run["job_wall_ns"] / max(run["jobs"], 1) / 1e6,
    "longest merge job, ms": lambda run: run["job_wall_max_ns"] / 1e6,
    "settle polls past 100 µs": lambda run: settle(run, "past_100us"),
    "settle polls past 1 ms": lambda run: settle(run, "past_1ms"),
    "settle polls past 1 ms, one item's": lambda run: settle(run, "past_1ms_long_item"),
    "longest settle poll, µs": lambda run: settle(run, "longest_ns") / 1000,
    "longest settle item, µs": lambda run: settle(run, "longest_item_ns") / 1000,
}

# what each phase's figures are summed or taken the longest of, over a side's runs
SUMMED = ("past_100us", "past_1ms", "past_1ms_alone", "past_1ms_long_item")
LONGEST = ("longest_ns", "longest_item_ns")


def main():
    if len(sys.argv) not in (2, 3, 4):
        sys.exit(__doc__)
    root = pathlib.Path(sys.argv[1])
    name = sys.argv[2] if len(sys.argv) >= 3 else "runs.jsonl"
    base = sys.argv[3] if len(sys.argv) == 4 else "mapheld"
    runs = [json.loads(line) for line in (root / name).read_text(encoding="utf-8").splitlines() if line.startswith("{")]
    groups = {}
    for run in runs:
        groups.setdefault(run["depth"], {}).setdefault(run["side"], []).append(run)
    label = runs[0]["label"] if runs else "-"
    print(f"## what_a_merge_holds on {label}, {len(runs)} runs, against {base}")
    print()
    others = sorted({side for sides in groups.values() for side in sides if side != base})
    header = " | ".join([base] + others + [f"{side} / {base}, disjoint" for side in others])
    print(f"| Depth | Figure | {header} |")
    print("| ---: | --- | " + " | ".join(["---:"] * (1 + 2 * len(others))) + " |")
    for depth, sides in sorted(groups.items()):
        base_runs = sides.get(base, [])
        for figure, of in FIGURES.items():
            base_values = [of(run) for run in base_runs]
            cells = [spread(base_values)[0] if base_runs else "-"]
            ratios = []
            for side in others:
                values = [of(run) for run in sides.get(side, [])]
                if base_values and values:
                    text, ratio, disjoint = compare(base_values, values)
                    ratios.append(f"{ratio}, {disjoint}")
                else:
                    text = spread(values)[0] if values else "-"
                    ratios.append("-")
                cells.append(text)
            print(f"| {depth} | {figure} | " + " | ".join(cells + ratios) + " |")
    print()
    # the settle phase run by run, so a single run's long item is seen where a median would hide it
    print("### The settle phase, run by run")
    print()
    print("| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |")
    print("| ---: | --- | ---: | ---: | ---: | ---: | ---: |")
    for depth, sides in sorted(groups.items()):
        for side, side_runs in sorted(sides.items()):
            for run in side_runs:
                print(
                    f"| {depth} | {side} | {run.get('round', '-')} | {settle(run, 'past_1ms'):,} | "
                    f"{settle(run, 'past_1ms_long_item'):,} | {settle(run, 'longest_ns') / 1000:,.0f} | "
                    f"{settle(run, 'longest_item_ns') / 1000:,.0f} |"
                )
    print()
    # the long polls by phase, a side and depth each, summed over its runs, the longest the longest of any
    print("### Long polls by the phases they ran in, summed over a side's runs")
    print()
    print("| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |")
    print("| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for depth, sides in sorted(groups.items()):
        for side, side_runs in sorted(sides.items()):
            phases = {}
            for run in side_runs:
                for phase, figures in run["phases"].items():
                    held = phases.setdefault(phase, dict.fromkeys(SUMMED + LONGEST, 0))
                    for key in SUMMED:
                        held[key] += figures.get(key, 0)
                    for key in LONGEST:
                        held[key] = max(held[key], figures.get(key, 0))
            for phase, figures in phases.items():
                if figures["past_100us"] == 0:
                    continue
                print(
                    f"| {depth} | {side} | {phase} | {figures['past_100us']:,} | {figures['past_1ms']:,} | "
                    f"{figures['past_1ms_alone']:,} | {figures['past_1ms_long_item']:,} | "
                    f"{figures['longest_ns'] / 1000:,.0f} | {figures['longest_item_ns'] / 1000:,.0f} |"
                )
    print()
    # where the long-item polls were held, by the two steps their longest item ran between, where the runs say
    if any(run.get("long_items") for run in runs):
        print("### Where the long-item polls were held, summed over a side's runs")
        print()
        print("| Depth | Side | Phase | From | To | Polls | Longest item, µs | User, µs | System, µs | Minor faults |")
        print("| ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |")
        for depth, sides in sorted(groups.items()):
            for side, side_runs in sorted(sides.items()):
                held = {}
                for run in side_runs:
                    for item in run.get("long_items", []):
                        key = (item["phase"], short(item["from"]), short(item["to"]))
                        polls, longest, user, system, faults = held.get(key, (0, 0, 0, 0, 0))
                        # what the kernel says their threads used, where the runs say (since O214's last settle poll)
                        held[key] = (
                            polls + item["polls"],
                            max(longest, item["longest_ns"]),
                            user + item.get("user_us", 0),
                            system + item.get("system_us", 0),
                            faults + item.get("minor_faults", 0),
                        )
                # the most held first, eight a side
                for (phase, start, end), (polls, longest, user, system, faults) in sorted(
                    held.items(), key=lambda kv: -kv[1][0]
                )[:8]:
                    print(
                        f"| {depth} | {side} | {phase} | {start} | {end} | {polls:,} | {longest / 1000:,.0f} | "
                        f"{user:,} | {system:,} | {faults:,} |"
                    )
        print()


def short(step):
    """A step's call site without the crate's long path, or the poll's own start or end as it is"""
    for prefix in ("shoal-core/src/server/tables/storage/fs/", "shoal-core/src/server/"):
        if step.startswith(prefix):
            return step[len(prefix):]
    return step


if __name__ == "__main__":
    main()
