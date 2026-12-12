"""O199's before and after: a tick's replication report on each member, side against side

Reads m23-lab.sh's CELL_ONLY side-rounds of two `loop-profile` builds, the tick's report timed by its
parts in both (`report:*`, O199's first commit), as loop-profile-report.py reads them. A build that
steps its report on the loop's second inbox counts each step's whole hold as `step:report`, so the
report's hold is the longer of its tick's and a step's, which is printed first. For each arm's
measured window and each member, every shard's loop profile summed and taken as the change between
the window's first and last report. For each arm, member and kind it prints each side's median of its
rounds' means with their range, the sides' ratio and whether the ranges are disjoint, then the tick's
p99 bucket and the member's own get p99 the same way.

    python3 -I shoal-spike-scan/results/o199-report.py target/lab/o199/captures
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

# the kinds whose means are compared, the tick and its report first
KINDS = [
    "message:Tick",
    "tick:report",
    "step:report",
    "report:usage",
    "report:groups",
    "report:recovery",
    "report:index",
    "report:profile",
    "report:shard",
    "report:compare",
    "report:send",
]


def windows(root):
    """Every side-round's arms' figures by member: each kind's mean and p99, and the get p99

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
                    for kind in KINDS:
                        held = kinds.get(kind)
                        if held and held["count"]:
                            figures[kind] = held["total_us"] / held["count"]
                            figures[kind + " p99"] = LP.quantile_us(held["buckets"], 0.99)
                    # the report's longest hold: its tick's, or a step's where it is built in steps
                    holds = [figures[kind] for kind in ("tick:report", "step:report") if kind in figures]
                    if holds:
                        figures["report hold"] = max(holds)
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


def main(root):
    """Print each arm's members, kind by kind, side against side

    Arguments:
        root: the captures directory
    """
    found = windows(root)
    arms = sorted({arm for arm, _, _ in found})
    hosts = sorted({host for _, host, _ in found})
    for arm in arms:
        print("## %s, each figure the median of a side's rounds with their range\n" % arm)
        for host in hosts:
            a, b = found.get((arm, host, "A"), []), found.get((arm, host, "B"), [])
            if not a and not b:
                continue
            print("### %s (A %d rounds, B %d)\n" % (host, len(a), len(b)))
            print("| figure | A | B | B / A | disjoint |")
            print("| --- | --- | --- | --- | --- |")
            keys = ["report hold"] + [kind for kind in KINDS] + [
                "message:Tick p99",
                "tick:report p99",
                "step:report p99",
                "get p99 ms",
            ]
            for key in keys:
                fa, fb = side(a, key), side(b, key)
                if fa is None and fb is None:
                    continue
                digits = 2 if key == "get p99 ms" else 1
                ratio = "%.3f" % (fb[0] / fa[0]) if fa and fb and fa[0] else "-"
                disjoint = "-"
                if fa and fb:
                    disjoint = "yes" if fa[2] < fb[1] or fb[2] < fa[1] else "no"
                unit = "" if key.endswith("ms") else (" µs" if not key.endswith("p99") else " µs's bucket")
                print("| %s%s | %s | %s | %s | %s |" % (key, unit, shown(fa, digits), shown(fb, digits), ratio, disjoint))
            print()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "target/lab/o199/captures")
