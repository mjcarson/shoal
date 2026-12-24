#!/usr/bin/env python3
"""O231's in-process A/B (and C), side against side: each way's median and slowest seconds, and each run by its place.

Reads the rounds `inproc.sh` wrote, one file a round named `r<n>-<side>.txt`, each holding the two tables
`what_a_count_of_small_partitions_costs` prints since O231: a way's row over its runs, and each run's own line in the
order it ran, with its node's shard threads' cpu, run-queue wait and faults and the process's faults and times; and
after them the host's compaction and huge-page fault counters around the round. A figure's sides are its median over
the side's rounds and its range; a difference is a result only when the ranges are disjoint. Where the rounds hold a
side C (O231's fix), each figure sets C against A and against B as well as B against A.

Usage: python3 -I inproc-report.py <dir of rounds>
"""

import re
import statistics
import sys
from pathlib import Path

# the first table's columns, in order
COLUMNS = [
    "state", "way", "seconds", "rows_per_s", "pages", "walks", "walks_a_page", "ended_limit", "ended_bytes",
    "ended_range", "ended_short", "captures", "capture_cpu_us", "captures_past", "archive_reads", "map_reads",
    "map_cached", "slowest", "busy_us", "take_waits", "take_wait_us", "read_waits", "read_wait_us", "task_cpu_ms",
    "merge_cpu_ms",
]

# the second table's columns, a run's own line, in order
RUN_COLUMNS = [
    "state", "way", "run", "seconds", "shard_cpu_ms", "shard_queue_ms", "shard_faults", "process_faults",
    "process_system_ms", "process_user_ms", "merge_cpu_ms", "task_cpu_ms", "walks", "map_reads", "map_cached",
    "take_waits", "take_wait_us", "busy_us",
]

# the first table's figures the report sets side against side, each with its name
FIGURES = [
    ("seconds", "median run, seconds"),
    ("slowest", "slowest run, seconds"),
    ("walks", "walks a run"),
    ("pages", "pages a run"),
    ("map_reads", "map reads a run"),
    ("map_cached", "map reads cached a run"),
    ("take_waits", "takes waiting for their device's pace, a run"),
    ("take_wait_us", "take wait µs a run"),
    ("task_cpu_ms", "task cpu ms a run"),
    ("merge_cpu_ms", "merge cpu ms a run"),
]

# each run's figures the report sets side against side by the run's place, each with its name
RUN_FIGURES = [
    ("seconds", "seconds"),
    ("shard_cpu_ms", "shards' cpu ms"),
    ("shard_queue_ms", "shards' run-queue ms"),
    ("shard_faults", "shards' minor faults"),
    ("process_faults", "process minor faults"),
    ("process_system_ms", "process system ms"),
    ("merge_cpu_ms", "merge cpu ms"),
    ("map_reads", "map reads"),
    ("map_cached", "map reads cached"),
    ("take_wait_us", "take wait µs"),
]

# the host's counters each round's file ends with
VMSTAT = ["compact_stall", "compact_fail", "compact_success", "thp_fault_alloc", "thp_fault_fallback"]


def cells_of(line):
    """A markdown table line's cells, stripped.

    Arguments:
        line: the line
    """
    return [cell.strip() for cell in line.strip().strip("|").split("|")]


def read_round(path):
    """One round's ways, its runs and the host's counters around it.

    Arguments:
        path: the round's output
    """
    ways, runs, host = {}, {}, {}
    in_runs = False
    for line in path.read_text().splitlines():
        # the second table begins at its title
        if line.startswith("Each run"):
            in_runs = True
            continue
        if line.startswith("vmstat before:") or line.startswith("vmstat after:"):
            which = "before" if "before" in line else "after"
            host[which] = dict(re.findall(r"(\w+) (\d+)", line.split(":", 1)[1]))
            continue
        if line.startswith("buddyinfo before:"):
            # the free 2 MiB blocks of the Normal zone: its order 9, and twice its order 10
            counts = [int(field) for field in line.split()[6:]]
            if len(counts) >= 11:
                host["free_2mib"] = counts[9] + 2 * counts[10]
            continue
        cells = cells_of(line)
        if not cells or cells[0] not in ("resident", "archived"):
            continue
        if in_runs and len(cells) == len(RUN_COLUMNS):
            row = dict(zip(RUN_COLUMNS, cells))
            runs.setdefault((row["state"], row["way"]), []).append(row)
        elif not in_runs and len(cells) == len(COLUMNS):
            row = dict(zip(COLUMNS, cells))
            ways[(row["state"], row["way"])] = row
    return {"ways": ways, "runs": runs, "host": host}


def summary(values):
    """A side's median and range, written for the table, and the range itself.

    Arguments:
        values: the side's figures
    """
    if not values:
        return "-", None
    lo, hi = min(values), max(values)
    return f"{statistics.median(values):.4g} [{lo:.4g}, {hi:.4g}]", (lo, hi)


def pair(base_values, other_values):
    """One side set against another as two cells: the ratio of their medians, and whether their ranges are disjoint.

    Arguments:
        base_values: the figures of the side the ratio divides by
        other_values: the other side's figures
    """
    _, base_range = summary(base_values)
    _, other_range = summary(other_values)
    # the ratio of the medians, where the base's is not nothing
    ratio = "-"
    if base_values and other_values and statistics.median(base_values) > 0:
        ratio = f"{statistics.median(other_values) / statistics.median(base_values):.3f}"
    # a result only where the ranges do not meet
    disjoint = "-"
    if base_range and other_range:
        disjoint = "yes" if base_range[1] < other_range[0] or other_range[1] < base_range[0] else "no"
    return f"{ratio} | {disjoint}"


def compare(values, order, pairs):
    """Every side's figures as a table's last cells: each side's median and range, then each pair's ratio and whether
    disjoint.

    Arguments:
        values: each side's figures, by its name
        order: the sides, in the order their cells go
        pairs: each pair set against each other, as (other, base)
    """
    # each side's median and range
    cells = [summary(values[side])[0] for side in order]
    # and each pair's ratio and whether disjoint
    cells += [pair(values[base], values[other]) for other, base in pairs]
    return " | ".join(cells)


def header(order, pairs):
    """The cells a table's header gives the sides and their pairs, and its separator's.

    Arguments:
        order: the sides, in the order their cells go
        pairs: each pair set against each other, as (other, base)
    """
    # a side's median and range, then each pair's ratio and whether its ranges are disjoint
    names = [f"{side}, median [range]" for side in order]
    names += [cell for other, base in pairs for cell in (f"{other}/{base}", f"{other}-{base} disjoint")]
    return " | ".join(names), " | ".join("---" for _ in names)


def main():
    """Print the report of the rounds in the directory the first argument names."""
    root = Path(sys.argv[1])
    sides = {"A": [], "B": [], "C": []}
    names = {"A": [], "B": [], "C": []}
    # every round, by its side, in its order
    paths = sorted(root.glob("r*-*.txt"), key=lambda path: int(re.match(r"r(\d+)", path.name).group(1)))
    for path in paths:
        match = re.match(r"r(\d+)-([ABC])\.txt", path.name)
        if match:
            sides[match.group(2)].append(read_round(path))
            names[match.group(2)].append(path.name)
    # the sides the rounds hold, and each pair set against each other: B against A, and C against both
    order = [side for side in ("A", "B", "C") if sides[side]]
    pairs = [(other, base) for other, base in (("B", "A"), ("C", "A"), ("C", "B")) if sides[other] and sides[base]]
    every = [one for side in order for one in sides[side]]
    head, rule = header(order, pairs)
    # the ways in the order the benchmark printed them
    keys = []
    for one in every:
        for key in one["ways"]:
            if key not in keys:
                keys.append(key)
    print("Rounds: " + ", ".join(f"{side} {len(sides[side])}" for side in order) + "\n")
    print("## Each way over its runs\n")
    print(f"| State | Way | Figure | {head} |")
    print(f"| --- | --- | --- | {rule} |")
    for key in keys:
        for column, name in FIGURES:
            values = {side: [float(one["ways"][key][column]) for one in sides[side] if key in one["ways"]] for side in order}
            if any(values.values()):
                print(f"| {key[0]} | {key[1]} | {name} | {compare(values, order, pairs)} |")
    print("\n## Each run by its place\n")
    print("A run's place is its turn among its way's runs, the first right after the way before it.\n")
    print(f"| State | Way | Figure | Run | {head} |")
    print(f"| --- | --- | --- | ---: | {rule} |")
    for key in keys:
        places = max((len(one["runs"].get(key, [])) for one in every), default=0)
        for column, name in RUN_FIGURES:
            for place in range(places):
                values = {
                    side: [float(one["runs"][key][place][column]) for one in sides[side] if len(one["runs"].get(key, [])) > place]
                    for side in order
                }
                if any(values.values()):
                    print(f"| {key[0]} | {key[1]} | {name} | {place + 1} | {compare(values, order, pairs)} |")
    print("\n## Which run was each round's slowest\n")
    print("| State | Way | Side | Rounds whose slowest run was the first, second, ... |")
    print("| --- | --- | --- | --- |")
    for key in keys:
        for side in order:
            counts = {}
            for one in sides[side]:
                runs = one["runs"].get(key, [])
                if runs:
                    slowest = max(range(len(runs)), key=lambda place: float(runs[place]["seconds"]))
                    counts[slowest + 1] = counts.get(slowest + 1, 0) + 1
            places = ", ".join(f"run {place}: {counts[place]}" for place in sorted(counts))
            print(f"| {key[0]} | {key[1]} | {side} | {places} |")
    print("\n## The host around each round\n")
    print("| Round | Free 2 MiB blocks before | " + " | ".join(VMSTAT) + " |")
    print("| --- | ---: | " + " | ".join("---:" for _ in VMSTAT) + " |")
    for side in order:
        for name, one in zip(names[side], sides[side]):
            host = one["host"]
            moved = [
                str(int(host.get("after", {}).get(counter, 0)) - int(host.get("before", {}).get(counter, 0)))
                for counter in VMSTAT
            ]
            print(f"| {name} | {host.get('free_2mib', '-')} | " + " | ".join(moved) + " |")


if __name__ == "__main__":
    main()
