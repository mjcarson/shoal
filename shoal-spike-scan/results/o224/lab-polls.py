#!/usr/bin/env python3
"""O224 on the lab: each member's scan polls past 100 us, side against side.

Reads the slim captures `m23-lab.sh fetch` writes for BIG_ONLY's A/B rounds (`m23-r<n>-big.json`, each round's
side in `m23-r<n>-side.txt`) and, for each arm with a scan, each member's merge, reader and task polls of the scan
class (`server_series[].scans.<host>.scan.polls`, counters over the run) between the first and last sample of the
arm that names the member: the polls past 100 us a 10,000 polls, with the median and range over a side's rounds.

    python3 -I shoal-spike-scan/results/o224/lab-polls.py ../shoal-benchmarks/shoal-spike-scan/results/o224/cluster/m23
"""

import json
import os
import statistics
import sys

# the members of the m23 cluster and the kinds of a scan's polls
HOSTS = ("europa", "titan", "hyperion")
KINDS = ("merges", "tasks", "readers")


def side_of(root, round_):
    """Reads a round's side from the line m23-lab.sh wrote for it.

    Arguments:
        root: the folder of fetched captures
        round_: the round's number

    Returns:
        the side's letter
    """
    # the line opens "side A: ..."
    with open(os.path.join(root, f"m23-r{round_}-side.txt"), encoding="utf-8") as handle:
        return handle.read().split()[1].rstrip(":")


def polls_of(root):
    """Counts each member's scan polls past 100 us over each arm, round by round.

    Arguments:
        root: the folder of fetched captures

    Returns:
        a dict of (arm, host, kind, side) to a list of (polls past 100 us, polls) a round
    """
    # every round fetched, in order
    rounds = sorted(int(name[5:-9]) for name in os.listdir(root) if name.startswith("m23-r") and name.endswith("-big.json"))
    found = {}
    for round_ in rounds:
        side = side_of(root, round_)
        with open(os.path.join(root, f"m23-r{round_}-big.json"), encoding="utf-8") as handle:
            capture = json.load(handle)
        for arm in capture["arms"]:
            for run in arm["runs"]:
                series = run.get("server_series") or []
                for host in HOSTS:
                    # the samples of this arm that name the member, its first and last
                    have = [sample for sample in series if isinstance(sample, dict) and host in (sample.get("scans") or {})]
                    if len(have) < 2:
                        continue
                    first = have[0]["scans"][host]["scan"]["polls"]
                    last = have[-1]["scans"][host]["scan"]["polls"]
                    for kind in KINDS:
                        polls = last[kind]["polls"] - first[kind]["polls"]
                        past = last[kind]["past"][0] - first[kind]["past"][0]
                        if polls > 0:
                            found.setdefault((arm["id"], host, kind, side), []).append((past, polls))
    return found


def main():
    """Prints a table an arm: each member's and kind's polls past 100 us a 10,000, a column a side."""
    # the folder of captures
    root = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/o224/cluster/m23"
    found = polls_of(root)
    sides = sorted({side for *_, side in found})
    for arm in sorted({arm for arm, *_ in found}):
        print(f"## {arm}\n")
        print("| Member, polls | " + " | ".join(f"{side}, past 100 us a 10,000" for side in sides) + " |")
        print("| --- | " + " | ".join("---" for _ in sides) + " |")
        for host in HOSTS:
            for kind in KINDS:
                cells = []
                for side in sides:
                    rows = found.get((arm, host, kind, side), [])
                    per = [1e4 * past / polls for past, polls in rows]
                    if not per:
                        cells.append("-")
                        continue
                    cells.append(f"{statistics.median(per):,.1f} [{min(per):,.1f}, {max(per):,.1f}]")
                print(f"| {host} {kind} | " + " | ".join(cells) + " |")
        print()


if __name__ == "__main__":
    main()
