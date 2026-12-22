#!/usr/bin/env python3
"""O223's in-process figures: page_holds' arms from two builds, side by side.

O224's report (results/o224/report.py), its sides named by each run's file rather than by the poll
budget, since both of O223's builds run at the node's default budget: a run's file is named
`r<n>-<side>.txt`, its side `A` (the build before O223) or `B` (O223's). Prints, for each path and
side, the median of its runs with their range: the pages beside the gets, the merge and task polls
past 100 us and how many had a get in flight across their end, how long those gets had waited for
the poll, and every get's latency.

    python3 -I shoal-spike-scan/results/o223/report.py ../shoal-benchmarks/shoal-spike-scan/results/o223/page-holds
"""

import re
import statistics
import sys
from pathlib import Path

# an arm's label: its partition, its records' bound, its path, its budget and its shard's cpu
LABEL = r"(?P<label>\d+ MiB, [^,|]+, (?P<path>walk|client|get), (?P<budget>poll budget \d+ µs|timer alone), shard on cpu \d+)"
# the arm's table row: pages, alone, beside, and the gets past 1 and 5 ms beside
ROW = re.compile(
    r"^\| " + LABEL + r" \| (?P<pages>\d+) \| (?P<ap99>\d+) µs, (?P<amax>\d+) µs, (?P<apast>\d+) \| "
    r"(?P<bp99>\d+) µs, (?P<bmax>\d+) µs \| (?P<b1>\d+), (?P<b5>\d+) in (?P<secs>\d+) s \|"
)
# what a page cost its shard's cpu
COST = re.compile("^" + LABEL + r", a page's cost to its shard: on its cpu (?P<cpu>[\d.]+) µs")
# the scan pages' polls past 0.1, 1 and 10 ms by kind
POLLS = re.compile(
    "^" + LABEL + r", its scan pages: steps past [^;]+; polls past them: merges \[(?P<m>\d+), \d+, \d+\], "
    r"longest (?P<mlong>\d+) µs, readers \[(?P<r>\d+), \d+, \d+\], longest \d+ µs, tasks \[(?P<t>\d+), \d+, \d+\], "
    r"longest (?P<tlong>\d+) µs"
)
# the long polls recorded by kind, and what held them most
LONG = re.compile(
    "^" + LABEL + r", long polls of its (?P<kind>merges|tasks): (?:(?P<n>\d+) past 100 µs, mean (?P<mean>\d+) µs "
    r"by the wall.*?held most by: (?P<held>[^;]+);|none recorded)"
)
# the gets in flight across a long poll's end, by kind
WAITING = re.compile(
    "^" + LABEL + r", gets waiting on its (?P<kind>merges|tasks)' long polls: (?P<with>\d+) of (?P<of>\d+) long polls "
    r"had a get in flight across their end, (?P<before>\d+) of them sent before the poll began; each had waited "
    r"for the poll (?P<p50>\d+) µs at the median, (?P<p99>\d+) µs at p99, (?P<max>\d+) µs at most"
)
# the gets across a long poll's end against every other get beside the pages
GETS = re.compile(
    "^" + LABEL + r", gets across a long poll's end: (?P<an>\d+) gets, p50 (?P<ap50>\d+) µs, p99 (?P<ap99>\d+) µs, "
    r"max (?P<amax>\d+) µs; every other get beside: (?P<on>\d+) gets, p50 (?P<op50>\d+) µs, p99 (?P<op99>\d+) µs, "
    r"max (?P<omax>\d+) µs"
)


# a run's file: its number and its side
RUN = re.compile(r"^r\d+-(?P<side>[AB])\.txt$")


def parse(path):
    """Reads one run's output into its arms' figures, keyed by path and the run's side.

    Arguments:
        path: the run's page_holds output, named for its side

    Returns:
        a dict of (path, side) to a dict of figure names to numbers
    """
    # the side the run's file names
    named = RUN.match(path.name)
    if not named:
        sys.exit(f"{path.name} names no side: r<n>-A.txt or r<n>-B.txt")
    side = "before O223 (A)" if named["side"] == "A" else "O223 (B)"
    # every arm's figures, by its path and side
    arms = {}
    for line in path.read_text(errors="replace").splitlines():
        line = line.strip()
        # each pattern fills the figures it names
        for pattern in (ROW, COST, POLLS, LONG, WAITING, GETS):
            found = pattern.match(line)
            if not found:
                continue
            figures = arms.setdefault((found["path"], side), {})
            values = found.groupdict()
            kind = values.pop("kind", None)
            held = values.pop("held", None)
            # name each figure by its pattern, and by its kind where a pattern has one
            prefix = {ROW: "row", COST: "cost", POLLS: "polls", LONG: "long", WAITING: "waiting", GETS: "gets"}[pattern]
            if kind:
                prefix = f"{prefix}_{kind}"
            for name, value in values.items():
                if name in ("label", "path", "budget") or value is None:
                    continue
                figures[f"{prefix}_{name}"] = float(value)
            if held:
                figures[f"{prefix}_held"] = held.strip()
            # a kind with no long poll recorded has none
            if pattern is LONG and found["n"] is None:
                figures[f"{prefix}_n"] = 0.0
    return arms


def spread(values):
    """Writes a figure's median over the runs with its range.

    Arguments:
        values: the figure in each run

    Returns:
        the median and its range, as text
    """
    # none where no run had it
    if not values:
        return "-"
    median = statistics.median(values)
    def fmt(value):
        # whole numbers as counts, the rest to a tenth below ten
        if value == int(value) or abs(value) >= 10:
            return f"{value:,.0f}"
        return f"{value:.1f}"
    if len(values) == 1:
        return fmt(median)
    return f"{fmt(median)} [{fmt(min(values))}, {fmt(max(values))}]"


def disjoint(before, after):
    """Whether two sides' ranges over their runs do not meet.

    Arguments:
        before: one side's figure in each run
        after: the other's

    Returns:
        "disjoint" or "overlapping", or "-" where a side has none
    """
    # a side with no runs cannot be judged
    if not before or not after:
        return "-"
    return "disjoint" if max(before) < min(after) or max(after) < min(before) else "overlapping"


# the figures the report sets side by side, each by its name and how it is read
FIGURES = [
    ("Pages beside the gets", lambda f: f.get("row_pages")),
    ("A page's cost on its shard's cpu, µs", lambda f: f.get("cost_cpu")),
    ("Merge polls past 100 µs", lambda f: f.get("polls_m")),
    ("Task polls past 100 µs", lambda f: f.get("polls_t")),
    ("Longest merge poll, µs", lambda f: f.get("polls_mlong")),
    ("Longest task poll, µs", lambda f: f.get("polls_tlong")),
    ("Long merge polls recorded", lambda f: f.get("long_merges_n")),
    ("Long task polls recorded", lambda f: f.get("long_tasks_n")),
    ("Long polls with a get across their end (scan-long-polls-with-a-get)",
     lambda f: (f.get("waiting_merges_with") or 0) + (f.get("waiting_tasks_with") or 0)
     if "waiting_merges_with" in f or "waiting_tasks_with" in f else None),
    ("A merge's waiting get had waited, median µs", lambda f: f.get("waiting_merges_p50") if f.get("waiting_merges_with") else None),
    ("A merge's waiting get had waited, p99 µs", lambda f: f.get("waiting_merges_p99") if f.get("waiting_merges_with") else None),
    ("A task's waiting get had waited, median µs", lambda f: f.get("waiting_tasks_p50") if f.get("waiting_tasks_with") else None),
    ("Gets across a long poll's end", lambda f: f.get("gets_an")),
    ("Their p50, µs", lambda f: f.get("gets_ap50") if f.get("gets_an") else None),
    ("Their p99, µs", lambda f: f.get("gets_ap99") if f.get("gets_an") else None),
    ("Every other get beside", lambda f: f.get("gets_on")),
    ("Every other get's p50, µs", lambda f: f.get("gets_op50")),
    ("Every other get's p99, µs", lambda f: f.get("gets_op99")),
    ("Every other get's max, µs", lambda f: f.get("gets_omax")),
    ("Every get beside, p99 µs", lambda f: f.get("row_bp99")),
    ("Every get beside, max µs", lambda f: f.get("row_bmax")),
    ("Gets beside past 1 ms", lambda f: f.get("row_b1")),
]


def main():
    """Prints every path's figures on each side, one table a path."""
    # the folder of runs, one file a run
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/o223/page-holds")
    runs = sorted(p for p in folder.glob("*.txt"))
    if not runs:
        sys.exit(f"no runs in {folder}")
    parsed = [(run.name, parse(run)) for run in runs]
    print(f"Runs: {', '.join(name for name, _ in parsed)}\n")
    # every path and budget any run had
    keys = sorted({key for _, arms in parsed for key in arms})
    for path in sorted({path for path, _ in keys}):
        budgets = [budget for p, budget in keys if p == path]
        # the side before O223 first
        budgets.sort(key=lambda b: (b != "before O223 (A)", b))
        print(f"## {path}\n")
        print("| Figure | " + " | ".join(budgets) + (" | Ranges |" if len(budgets) == 2 else " |"))
        print("| --- | " + " | ".join("---" for _ in budgets) + (" | --- |" if len(budgets) == 2 else " |"))
        for name, read in FIGURES:
            sides = []
            for budget in budgets:
                values = [read(arms[(path, budget)]) for _, arms in parsed if (path, budget) in arms]
                sides.append([v for v in values if v is not None])
            if not any(sides):
                continue
            cells = [spread(values) for values in sides]
            ranges = f" {disjoint(*sides)} |" if len(sides) == 2 else ""
            print(f"| {name} | " + " | ".join(cells) + " |" + ranges)
        # what held the long polls most, run by run
        for kind in ("merges", "tasks"):
            held = {budget: [arms[(path, budget)].get(f"long_{kind}_held", "none")
                             for _, arms in parsed if (path, budget) in arms] for budget in budgets}
            print(f"\nLong {kind} held most by, run by run: " +
                  "; ".join(f"{budget}: {', '.join(held[budget])}" for budget in budgets))
        print()


if __name__ == "__main__":
    main()
