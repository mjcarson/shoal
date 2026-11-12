"""M24's reference cell before and after, on a lab host

Reads the runs `m24-ab-host.sh` wrote, one `shoal-workload run` measurement a run named
`r<round>-<side>-<arm>.json`, and prints, for each arm, each side's median and range over the rounds
of its operations a second and of every operation kind's p50, p99 and mean, the after side's median
over the before side's, and whether the two ranges are apart, which is the only way a difference is
a result.

    python3 -I shoal-spike-scan/results/m24-ab-report.py shoal-spike-scan/results/m24-ab/runs
"""

import json
import os
import re
import sys

# the summary figures a run's operations carry that the report reads
FIGURES = ("p50", "p99", "avg")


def micros(duration):
    """A serialized duration in microseconds

    Arguments:
        duration: a `{"secs", "nanos"}` pair
    """
    return duration["secs"] * 1e6 + duration["nanos"] / 1e3


def runs(root):
    """Every run's figures by arm, figure and side, a value a round

    Arguments:
        root: the directory of runs
    """
    out = {}
    for name in sorted(os.listdir(root)):
        found = re.match(r"r(\d+)-(before|after)-(.+)\.json$", name)
        if not found:
            continue
        _, side, arm = found.groups()
        measured = json.load(open(os.path.join(root, name)))
        for workload in measured["workloads"].values():
            figures = out.setdefault(arm, {})
            # the run's rate: every operation it timed over its measured wall clock
            done = sum(kind["count"] for kind in workload["ops"].values())
            wall = sum(workload["wall_clock_ns"]) / 1e9
            figures.setdefault("operations a second", {}).setdefault(side, []).append(done / wall)
            for kind, summary in sorted(workload["ops"].items()):
                for figure in FIGURES:
                    label = "%s %s us" % (kind, "mean" if figure == "avg" else figure)
                    figures.setdefault(label, {}).setdefault(side, []).append(micros(summary[figure]))
    return out


def median(values):
    """The median of a list, the mean of the middle two when it is even

    Arguments:
        values: the values
    """
    ordered = sorted(values)
    half = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[half]
    return (ordered[half - 1] + ordered[half]) / 2


def main(root):
    """Print a table an arm

    Arguments:
        root: the directory of runs
    """
    for arm, figures in sorted(runs(root).items()):
        print("### %s" % arm)
        print()
        print("| figure | before median [range] | after median [range] | after / before | ranges | rounds |")
        print("| --- | --- | --- | --- | --- | --- |")
        for figure, sides in figures.items():
            if "before" not in sides or "after" not in sides:
                continue
            before, after = sides["before"], sides["after"]
            apart = max(before) < min(after) or max(after) < min(before)
            print(
                "| %s | %.0f [%.0f, %.0f] | %.0f [%.0f, %.0f] | %.3f | %s | %d |"
                % (
                    figure,
                    median(before),
                    min(before),
                    max(before),
                    median(after),
                    min(after),
                    max(after),
                    median(after) / median(before),
                    "apart" if apart else "within",
                    min(len(before), len(after)),
                )
            )
        print()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "shoal-spike-scan/results/m24-ab/runs")
