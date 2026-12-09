"""O194's memory beside the cell, by side: what each node holds beyond what its engine counts

Reads every `cell-r<round>-<side>-cell.json` slim capture under a results directory (m23-lab.sh's
CELL_ONLY captures, fetched) and, for each arm and member, the second the arm's run ended at: the
member's resident set (`resident_bytes`), the memory its engine counts for its rows
(`memory_bytes`), its indexes (`table_index_bytes`, `wal_index_bytes`, `archive_map_bytes`) and
the cell's rows acked over the arm (its feed's `acked`). What the resident set holds beyond the
rows and the indexes is the allocator's own and every buffer the engine does not count, where pages
a rarer heap collection leaves behind would show; it does not move with how many rows a round's
drives let the cell insert, which the resident set alone does. Beside them, the partitions each member
evicted for its memory over the arm, whatever began it, and that count for every thousand of the
cell's rows acked, which a round's insert rate moves less. Each figure is printed as its median
and range over each side's rounds, the ratio of the medians, B over A, and whether the ranges are
disjoint, as `cell-ab-report.py` prints its own.

    python3 -I shoal-spike-scan/results/o194/overhead-report.py ../shoal-benchmarks/shoal-spike-scan/results/o194/lab/cell
"""

import json
import os
import re
import statistics
import sys

# a mebibyte
MIB = 1024 * 1024


def median_range(values):
    """A list's median and range, or None for an empty list

    Arguments:
        values: the values
    """
    # only the values a round had
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def disjoint(one, other):
    """Whether two ranges do not overlap

    Arguments:
        one: a (median, low, high)
        other: another
    """
    return one[2] < other[1] or other[2] < one[1]


def evicted(seconds):
    """Each member's partitions evicted for its memory over a run's seconds, whatever began them

    A member's counts are since its process started, so every rise between two seconds is summed,
    and a second below the one before it counts as a rise from zero, as `cell-ab-report.py` sums them.
    A slim capture leaves a count of zero out.

    Arguments:
        seconds: the run's server series
    """
    # what began an eviction: the budget, the resident set or the floor
    fields = ("evicted_by_budget", "evicted_by_resident", "evicted_at_floor")
    totals = {}
    last = {}
    for second in seconds:
        for host, memory in (second.get("memory") or {}).items():
            # every cause's count at this second, together
            value = sum((memory or {}).get(field) or 0 for field in fields)
            before = last.get(host)
            if before is None:
                totals.setdefault(host, 0)
            elif value >= before:
                totals[host] = totals.get(host, 0) + value - before
            else:
                totals[host] = totals.get(host, 0) + value
            last[host] = value
    return totals


def arm_figures(arm):
    """Each member's figures at the last second of an arm's run, and the cell's rows acked over it

    Arguments:
        arm: one arm of a slim capture
    """
    # the arm's one run and its last second the members answered in
    run = arm["runs"][0]
    seconds = [second for second in run.get("server_series") or [] if second.get("memory")]
    if not seconds:
        return {}, None
    last = seconds[-1]["memory"]
    # the cell's rows acked over the arm, warmup and window both
    acked = ((run.get("feeds") or {}).get("Cell") or {}).get("acked")
    # the partitions each member evicted for its memory over the arm
    evictions = evicted(seconds)
    # what each member holds, in MiB
    figures = {}
    for host, memory in last.items():
        if not memory:
            continue
        resident = memory["resident_bytes"] / MIB
        rows = memory["memory_bytes"] / MIB
        indexes = (memory["table_index_bytes"] + memory["wal_index_bytes"] + memory["archive_map_bytes"]) / MIB
        figures[host] = {
            "resident MiB": resident,
            "rows MiB": rows,
            "indexes MiB": indexes,
            "beyond rows and indexes MiB": resident - rows - indexes,
            "resident over rows": resident / rows if rows else None,
            "partitions evicted": evictions.get(host, 0),
            "partitions evicted a thousand rows acked": evictions.get(host, 0) * 1000 / acked if acked else None,
        }
    return figures, acked


def main(directory):
    """Print each figure by side for every arm and member

    Arguments:
        directory: the fetched `cell` directory
    """
    # every side-round's cell capture, its round and side from its name
    named = re.compile(r"^cell-r(\d+)-([ABC])-cell\.json$")
    by_side = {}
    order = []
    for name in sorted(os.listdir(directory)):
        found = named.match(name)
        if not found:
            continue
        side = found.group(2)
        order.append((int(found.group(1)), side))
        with open(os.path.join(directory, name)) as file:
            capture = json.load(file)
        # each arm's figures under the arm's workload and the member's name
        for arm in capture.get("arms", []):
            figures, acked = arm_figures(arm)
            workload = arm["workload"]
            by_side.setdefault(side, {}).setdefault((workload, "cell rows acked"), []).append(acked)
            for host, values in figures.items():
                for figure, value in values.items():
                    by_side[side].setdefault((workload, f"{figure} {host}"), []).append(value)
    # the sides in the order the rounds ran them
    print("rounds: " + " ".join(f"{round_}{side}" for round_, side in sorted(order)))
    print()
    print("| figure | A median [range] | B median [range] | B/A | disjoint |")
    print("| --- | --- | --- | --- | --- |")
    keys = sorted(set(by_side.get("A", {})) | set(by_side.get("B", {})))
    for key in keys:
        one = median_range(by_side.get("A", {}).get(key, []))
        other = median_range(by_side.get("B", {}).get(key, []))
        if one is None or other is None:
            continue
        ratio = f"{other[0] / one[0]:.3f}" if one[0] else "-"
        apart = "yes" if disjoint(one, other) else "no"
        print(
            f"| {key[0]} {key[1]} | {one[0]:.3f} [{one[1]:.3f}, {one[2]:.3f}] | "
            f"{other[0]:.3f} [{other[1]:.3f}, {other[2]:.3f}] | {ratio} | {apart} |"
        )


if __name__ == "__main__":
    # the fetched cell directory
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
