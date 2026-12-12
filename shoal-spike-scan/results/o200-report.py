"""O200's before and after: a sealed segment's hand-off on each member, side against side

Reads m23-lab.sh's CELL_ONLY side-rounds of two `loop-profile` builds, as loop-profile-report.py reads
them. Both sides time a segment sweep by its parts (O160): `sealed:*` for the sweep a sealed segment's
message runs, `sweep:*` for every other. Side B also takes a hand-off past its first step from the
loop's second inbox, each step's whole hold counted as `step:handoff`, and the frames of a segment a
step finished as `count:handoff-frames`.

For each arm's measured window and each member, every shard's loop profile is summed and taken as
the change between the window's first and last report. Hand-offs come about once in 24 s a node, so
each hold kind is shown by its mean and by its top bucket, the longest any of them held the loop.
For each arm, member and kind it prints:

- each side's median of its rounds' means, with their range;
- the highest top bucket of any round;
- the segments handed and their frames, summed over the rounds;
- the steps past 128 and 256 µs, summed over the rounds, beside the segments handed: a cost a
  hand-off pays once shows as about one a segment whatever the step's size;
- the member's own get p99, the median of its seconds.

    python3 -I shoal-spike-scan/results/o200-report.py target/lab/o200/captures
"""

import importlib.util
import json
import os
import re
import statistics
import sys

# loop-profile-report.py's readers, loaded from beside this file
SPEC = importlib.util.spec_from_file_location(
    "loop_profile_report", os.path.join(os.path.dirname(os.path.abspath(__file__)), "loop-profile-report.py")
)
LP = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LP)

# the holds a hand-off takes, the sweeps whole first, then their parts and the steps
HOLDS = [
    "message:WalSealed",
    "loop:sweep",
    "sealed:frames",
    "sealed:send",
    "sweep:frames",
    "sweep:send",
    "step:handoff",
    "sealed:judge",
    "sweep:judge",
    "sealed:delete",
    "sweep:delete",
]

# the frames a hand-off handed, by where it finished: a count's figure is its value, not a time
FRAMES = ["count:sealed-frames", "count:sweep-frames", "count:handoff-frames"]


def top_us(buckets):
    """The upper edge of the highest bucket anything fell in, in microseconds, or none

    Arguments:
        buckets: the log2 buckets
    """
    # the last bucket with a count is the longest hold
    for bucket in range(len(buckets) - 1, -1, -1):
        if buckets[bucket]:
            return 1 if bucket == 0 else 2 ** bucket
    return None


def past(buckets, us):
    """How many holds took at least a given time, by the log2 buckets' edges

    Arguments:
        buckets: the log2 buckets
        us: the time, a power of two in microseconds
    """
    # bucket b holds what took under 2**b µs and at least half that, so `us` begins bucket log2(us) + 1
    first = us.bit_length()
    return sum(buckets[first:])


def windows(root):
    """Every side-round's arms' figures by member: each hold's mean and top bucket, the frames, the get p99

    Arguments:
        root: the captures directory
    """
    # (arm, host, side) -> one dict a round
    out = {}
    for name in sorted(os.listdir(root)):
        found = re.match(r"cell-r(\d+)-([AB])-cell$", name)
        if not found:
            continue
        round_, side = int(found.group(1)), found.group(2)
        mem = os.path.join(root, name[: -len("cell")] + "mem")
        stats_path = os.path.join(mem, "stats.json")
        if not os.path.exists(stats_path):
            stats_path += ".gz"
        if not os.path.exists(stats_path):
            continue
        streams = LP.stats_stream(stats_path)
        capture = json.load(open(os.path.join(root, name, "bench.json")))
        for arm in capture.get("arms", []):
            for run in arm.get("runs", []):
                # the measured window, past the warmup
                warmup = run.get("warmup") or {}
                start = LP.epoch(run["started_at"]) + (warmup.get("secs", 0) if isinstance(warmup, dict) else warmup)
                secs = (run.get("measured") or {}).get("secs") or 0
                for host, seconds in streams.items():
                    inside = sorted(at for at in seconds if start <= at <= start + secs)
                    if len(inside) < 2:
                        continue
                    first, last = seconds[inside[0]], seconds[inside[-1]]
                    kinds = LP.changed(LP.summed(first), LP.summed(last))
                    figures = {"round": round_}
                    for kind in HOLDS:
                        held = kinds.get(kind)
                        if held and held["count"]:
                            figures[kind] = held["total_us"] / held["count"]
                            figures[kind + " top"] = top_us(held["buckets"])
                            figures[kind + " count"] = held["count"]
                            figures[kind + " past 128"] = past(held["buckets"], 128)
                            figures[kind + " past 256"] = past(held["buckets"], 256)
                    # each count kind's total is its frames, and its count the segments it named
                    for kind in FRAMES:
                        held = kinds.get(kind)
                        if held and held["count"]:
                            figures[kind] = held["total_us"]
                            figures[kind + " segments"] = held["count"]
                    p99s = sorted(p for p in (LP.get_p99(seconds[at]) for at in inside) if p is not None)
                    if p99s:
                        figures["get p99 ms"] = p99s[len(p99s) // 2]
                    out.setdefault((arm["id"], host, side), []).append(figures)
    return out


def side(rounds, key):
    """A side's median of its rounds' figures with their range, or none

    Arguments:
        rounds: the side's rounds
        key: the figure
    """
    values = [figures[key] for figures in rounds if figures.get(key) is not None]
    if not values:
        return None
    return statistics.median(values), min(values), max(values), len(values)


def shown(figure, digits=1):
    """A side's figure as `median [lo, hi]`

    Arguments:
        figure: the side's median, range and count
        digits: the decimals to show
    """
    if figure is None:
        return "-"
    median, lo, hi, _ = figure
    return "%.*f [%.*f, %.*f]" % (digits, median, digits, lo, digits, hi)


def highest(rounds, key):
    """The highest of a side's rounds' figures, or none

    Arguments:
        rounds: the side's rounds
        key: the figure
    """
    values = [figures[key] for figures in rounds if figures.get(key) is not None]
    return max(values) if values else None


def total(rounds, key):
    """A side's figure summed over its rounds

    Arguments:
        rounds: the side's rounds
        key: the figure
    """
    return sum(figures.get(key) or 0 for figures in rounds)


def main(root):
    """Print each arm's members, hold by hold, side against side

    Arguments:
        root: the captures directory
    """
    found = windows(root)
    arms = sorted({arm for arm, _, _ in found})
    hosts = sorted({host for _, host, _ in found})
    for arm in arms:
        print("## %s, each mean the median of a side's rounds with their range\n" % arm)
        for host in hosts:
            a, b = found.get((arm, host, "A"), []), found.get((arm, host, "B"), [])
            if not a and not b:
                continue
            print("### %s (A %d rounds, B %d)\n" % (host, len(a), len(b)))
            print("| hold | A mean µs | B mean µs | B / A | disjoint | A top | B top | A holds | B holds |")
            print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
            for key in HOLDS:
                fa, fb = side(a, key), side(b, key)
                if fa is None and fb is None:
                    continue
                ratio = "%.3f" % (fb[0] / fa[0]) if fa and fb and fa[0] else "-"
                disjoint = "-"
                if fa and fb:
                    disjoint = "yes" if fa[2] < fb[1] or fb[2] < fa[1] else "no"
                ta, tb = highest(a, key + " top"), highest(b, key + " top")
                print(
                    "| %s | %s | %s | %s | %s | %s | %s | %d | %d |"
                    % (
                        key,
                        shown(fa),
                        shown(fb),
                        ratio,
                        disjoint,
                        "-" if ta is None else "%d µs" % ta,
                        "-" if tb is None else "%d µs" % tb,
                        total(a, key + " count"),
                        total(b, key + " count"),
                    )
                )
            print()
            print("| frames handed, over the rounds | A segments | A frames | B segments | B frames |")
            print("| --- | --- | --- | --- | --- |")
            for key in FRAMES:
                print(
                    "| %s | %d | %d | %d | %d |"
                    % (key, total(a, key + " segments"), total(a, key), total(b, key + " segments"), total(b, key))
                )
            # B's steps past a time, beside the segments they handed
            steps = total(b, "step:handoff count")
            if steps:
                print(
                    "\nB's steps: %d over %d segments, %d past 128 µs and %d past 256"
                    % (
                        steps,
                        total(b, "count:handoff-frames segments"),
                        total(b, "step:handoff past 128"),
                        total(b, "step:handoff past 256"),
                    )
                )
            fa, fb = side(a, "get p99 ms"), side(b, "get p99 ms")
            print("\nget p99 ms: A %s, B %s\n" % (shown(fa, 2), shown(fb, 2)))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "target/lab/o200/captures")
