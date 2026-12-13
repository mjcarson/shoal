#!/usr/bin/env python3
"""O202's A/B on titan, side against side: M24's exit harness's pace sweep with sides, each arm traced
(`o180-alloc.bt`) and counted (`perf stat`), as O180's run was.

Reads `arms.json`, which `m24-exit-report.py` wrote of a run's captures beside its report. An arm's kind is
`pace-<tag><side>`: the tag `none` (a resident scan in rows, unpaced), `p25` (paced to 25% of the link) or
`nopurge` (paced, the allocator never purging), and the side `A` (the tree before O202) or `B` (O202's). The
control, the cell alone, is `pace-ctl`. A side's figure for an arm is the median of its rounds, with the least and
the greatest beside it. Prints each figure's table, the arms down and the sides across, B against A marked
disjoint where their ranges do not meet, and then O202's three criteria as its predictions judge them:

1. B's paced scan's shards call `madvise(MADV_DONTNEED)` and fault at most as often as beside B's unpaced scan;
2. B's paced scan's every encode step's own cpu a row falls below A's paced, disjoint, toward A's purge-off, and
   its encode steps past 100 µs on their own cpu a 10,000 fall to within A's purge-off range (O180's own paced and
   purge-off arms overlapped on the long steps, so a fall by the purge's share is judged by where it lands);
3. no arm's node evicted, and every node's resident set stayed within its budget, B's peak no more than A's and
   five shards' kept room.

Usage: python3 -I lab-report.py <arms.json> [node memory, MiB; 6144]
"""

import json
import re
import statistics
import sys

# the sides, in the order the tables print them
SIDES = ["A", "B"]

# the arms, as they are tagged, and as the tables name them
TAGS = [("none", "unpaced"), ("p25", "25% of the link"), ("nopurge", "25%, never purging")]

# the room a shard keeps at most, MiB, and the shards of titan's node
KEPT_MIB = 4
SHARDS = 5


def ratio(top, bottom):
    """A quotient, or none where either side is missing or the bottom is nought.

    Arguments:
        top: the dividend
        bottom: the divisor
    """
    if top is None or not bottom:
        return None
    return top / bottom


def dig(arm, *keys):
    """A figure nested in an arm, or none where any step of its path is missing.

    Arguments:
        arm: the arm
        keys: the path to the figure
    """
    value = arm
    for key in keys:
        if not isinstance(value, dict) or value.get(key) is None:
            return None
        value = value[key]
    return value


def evictions(arm):
    """Every eviction pass and floor check the node made over the scan, summed, or none without its figures.

    Arguments:
        arm: the arm
    """
    node = arm.get("node")
    if not node:
        return None
    return sum(node.get(key, 0) for key in ("resident_passes", "budget_passes", "floor_passes", "floor_checks"))


# each figure by name, how it is read from an arm, and its digits
FIGURES = [
    ("encode steps past 100 µs on their own cpu, a 10,000",
     lambda arm: ratio(dig(arm, "encodes", "past_cpu") * 10000.0 if dig(arm, "encodes", "past_cpu") is not None else None,
                       dig(arm, "encodes", "steps")), 1),
    ("of them faulted, a 10,000",
     lambda arm: ratio(dig(arm, "encodes", "past_cpu_faulted") * 10000.0
                       if dig(arm, "encodes", "past_cpu_faulted") is not None else None, dig(arm, "encodes", "steps")), 1),
    ("every encode step's own cpu a row, µs",
     lambda arm: ratio(dig(arm, "encodes", "cpu_ns"), dig(arm, "encodes", "rows") * 1000.0
                       if dig(arm, "encodes", "rows") else None), 3),
    ("MADV_DONTNEED a second on the shards, beside the scan", lambda arm: dig(arm, "alloc", "during", "dontneed_per_sec"), 1),
    ("MADV_DONTNEED a second on the shards, before the scan", lambda arm: dig(arm, "alloc", "before", "dontneed_per_sec"), 1),
    ("faults a second on the shards, beside the scan", lambda arm: dig(arm, "alloc", "during", "faults_per_sec"), 0),
    ("faults a second on the shards, before the scan", lambda arm: dig(arm, "alloc", "before", "faults_per_sec"), 0),
    ("system calls of every kind past 100 µs beside the scan, a second",
     lambda arm: ratio(dig(arm, "alloc", "during", "calls_over_100"), dig(arm, "alloc", "during", "secs")), 2),
    ("the node's resident set beside the scan, median, MiB", lambda arm: dig(arm, "titan", "rss_mib"), 0),
    ("the node's resident set beside the scan, peak, MiB", lambda arm: dig(arm, "titan", "rss_peak_mib"), 0),
    ("the node's eviction passes and floor checks over the scan", evictions, 0),
    ("the cell's read p99 beside the scan, µs", lambda arm: dig(arm, "read_p99")[1] if dig(arm, "read_p99") else None, 0),
    ("the cell's operations a second, beside over before", lambda arm: arm.get("ops_ratio"), 3),
    ("the scan's seconds", lambda arm: dig(arm, "scan", "secs"), 1),
]


def spread(values):
    """A figure over its rounds: the median, the least and the greatest, or none with no round's value.

    Arguments:
        values: its rounds' values, a missing one none
    """
    values = [value for value in values if value is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values)


def shown(value, digits):
    """A figure's median and range as a table prints it.

    Arguments:
        value: the median, least and greatest, or none
        digits: the digits after the point
    """
    if value is None:
        return "-"
    median, least, greatest = value
    return f"{median:,.{digits}f} [{least:,.{digits}f}, {greatest:,.{digits}f}]"


def against(side, base):
    """A side's median against another's, and whether their ranges are disjoint.

    Arguments:
        side: the side's median, least and greatest
        base: the other's
    """
    if side is None or base is None:
        return "-"
    ratio_shown = f"{side[0] / base[0]:.3f}" if base[0] else "-"
    disjoint = side[2] < base[1] or side[1] > base[2]
    return f"{ratio_shown}{' (disjoint)' if disjoint else ''}"


def main():
    """Print each figure's table, the arms down and the sides across, the control, and the three criteria."""
    arms = json.load(open(sys.argv[1]))["arms"]
    budget_mib = float(sys.argv[2]) if len(sys.argv) > 2 else 6144.0
    by, controls = {}, []
    for arm in arms:
        kind = arm.get("kind", "")
        if kind == "pace-ctl":
            controls.append(arm)
            continue
        named = re.match(r"pace-(none|p25|nopurge)([AB])$", kind)
        if named:
            by.setdefault((named.group(1), named.group(2)), []).append(arm)
    rounds = sorted({arm["round"] for arm in arms})
    print(f"# O202's A/B on titan: {len(rounds)} rounds\n")
    print("Every arm's scan whole: " + ("yes" if all(dig(arm, "scan", "whole") for group in by.values() for arm in group)
                                        else "NO") + "; cell operations failed: "
          + f"{sum(arm.get('failed', 0) for group in by.values() for arm in group)}.\n")
    if controls:
        read = spread([arm["read_p99"][1] for arm in controls if arm.get("read_p99")])
        print(f"The control, the cell alone: its read p99 {shown(read, 0)} µs, its resident set "
              f"{shown(spread([dig(arm, 'titan', 'rss_mib') for arm in controls]), 0)} MiB.\n")
    figures = {}
    for name, read, digits in FIGURES:
        print(f"\n## {name[0].upper() + name[1:]}\n")
        print("| Arm | A | B | B/A |")
        print("| --- | ---: | ---: | ---: |")
        for tag, tag_name in TAGS:
            sides = {side: spread([read(arm) for arm in by.get((tag, side), [])]) for side in SIDES}
            figures[(name, tag)] = sides
            print(f"| {tag_name} | {shown(sides['A'], digits)} | {shown(sides['B'], digits)} | "
                  f"{against(sides['B'], sides['A'])} |")

    print("\n## O202's criteria\n")
    pick = lambda name, tag, side: figures.get((name, tag), {}).get(side)
    dontneed, faults = FIGURES[3][0], FIGURES[5][0]
    long_steps, a_row = FIGURES[0][0], FIGURES[2][0]
    # 1: B's paced arm purges and faults no more than B's unpaced arm, its median within or under that range
    first = []
    for name in (dontneed, faults):
        paced, unpaced = pick(name, "p25", "B"), pick(name, "none", "B")
        first.append(paced is not None and unpaced is not None and paced[0] <= unpaced[2])
    print(f"1. B's paced scan's `MADV_DONTNEED` a second {shown(pick(dontneed, 'p25', 'B'), 1)} against B's unpaced "
          f"{shown(pick(dontneed, 'none', 'B'), 1)}; its faults a second {shown(pick(faults, 'p25', 'B'), 0)} against "
          f"{shown(pick(faults, 'none', 'B'), 0)}: **{'met' if all(first) else 'unmet'}**.")
    # 2: B's paced cost a row under A's, disjoint, toward A's purge-off; its long steps to within A's purge-off range
    a_paced, b_paced, a_off = pick(long_steps, "p25", "A"), pick(long_steps, "p25", "B"), pick(long_steps, "nopurge", "A")
    landed = b_paced is not None and a_off is not None and b_paced[0] <= a_off[2]
    share = f"{a_paced[0] - a_off[0]:.1f}" if a_paced and a_off else "-"
    took = f"{a_paced[0] - b_paced[0]:.1f}" if a_paced and b_paced else "-"
    row_a, row_b, row_off = pick(a_row, "p25", "A"), pick(a_row, "p25", "B"), pick(a_row, "nopurge", "A")
    cheaper = row_a is not None and row_b is not None and row_b[2] < row_a[1]
    print(f"2. Every paced encode step's own cpu a row: A {shown(row_a, 3)}, B {shown(row_b, 3)}, A never purging "
          f"{shown(row_off, 3)} µs, B {against(row_b, row_a)} of A's. Paced encode steps past 100 µs a 10,000: "
          f"A {shown(a_paced, 1)}, B {shown(b_paced, 1)}, A never purging {shown(a_off, 1)}; B took {took} off them where "
          f"the purge's share was {share}, its median {'within' if landed else 'past'} A's purge-off range: "
          f"**{'met' if cheaper and landed else 'unmet'}**.")
    # 3: no eviction anywhere, every resident set under the budget, B's paced peak within A's and the kept room
    evicted = [figures[(FIGURES[10][0], tag)][side] for tag, _ in TAGS for side in SIDES]
    none_evicted = all(value is None or value[2] == 0 for value in evicted)
    peaks = [figures[(FIGURES[9][0], tag)][side] for tag, _ in TAGS for side in SIDES]
    under = all(value is None or value[2] < budget_mib for value in peaks)
    peak_a, peak_b = pick(FIGURES[9][0], "p25", "A"), pick(FIGURES[9][0], "p25", "B")
    within = peak_a is not None and peak_b is not None and peak_b[0] <= peak_a[0] + KEPT_MIB * SHARDS
    print(f"3. Eviction passes and floor checks in every arm: {'none' if none_evicted else 'SOME'}; every node's peak "
          f"under {budget_mib:,.0f} MiB: {'yes' if under else 'NO'}; B's paced peak {shown(peak_b, 0)} against A's "
          f"{shown(peak_a, 0)} MiB, within A's and {KEPT_MIB * SHARDS} MiB: {'yes' if within else 'no'}: "
          f"**{'met' if none_evicted and under and within else 'unmet'}**.")


if __name__ == "__main__":
    main()
