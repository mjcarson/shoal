#!/usr/bin/env python3
"""O225's in-process figures: page_holds' walk arms at each record bound and scans poll budget, side by side.

Reads every page_holds output in a folder (one file a run, each holding every arm at every bound and budget in
turn) and prints, for each bound and budget, the median of its runs with their range: the pages beside the gets and
what a page cost its shard, the merge polls past 100 us and how many were held most by a record's look (`look`, or
its validation, `validate`, a part of its own since O225), the longest merge poll, each long merge poll's parts, and
every get's latency beside the pages. Criterion 1 of O225 is the row "held most by a look" at 1024 KiB and 40 us.

    python3 -I shoal-spike-scan/results/o225/report.py ../shoal-benchmarks/shoal-spike-scan/results/o225/titan
"""

import re
import statistics
import sys
from pathlib import Path

# an arm's label: its partition, its records' bound, its path, its budget and its shard's cpu
LABEL = (
    r"(?P<label>\d+ MiB, bounded at (?P<bound>\d+) KiB, (?P<path>walk|client|get), "
    r"(?P<budget>poll budget \d+ µs|timer alone), shard on cpu (?P<cpu>\d+))"
)
# the arm's table row: pages, alone, beside, and the gets past 1 and 5 ms beside
ROW = re.compile(
    r"^\| " + LABEL + r" \| (?P<pages>\d+) \| (?P<ap99>\d+) µs, (?P<amax>\d+) µs, (?P<apast>\d+) \| "
    r"(?P<bp99>\d+) µs, (?P<bmax>\d+) µs \| (?P<b1>\d+), (?P<b5>\d+) in (?P<secs>\d+) s \|"
)
# the partition's records
RECORDS = re.compile("^" + LABEL + r", its partition: (?P<records>\d+) records")
# what a page cost its shard's cpu
COST = re.compile("^" + LABEL + r", a page's cost to its shard: on its cpu (?P<cpu_us>[\d.]+) µs")
# the scan pages' polls past 0.1, 1 and 10 ms by kind
POLLS = re.compile(
    "^" + LABEL + r", its scan pages: steps past [^;]+; polls past them: merges \[(?P<m>\d+), \d+, \d+\], "
    r"longest (?P<mlong>\d+) µs, readers \[(?P<r>\d+), \d+, \d+\], longest \d+ µs, tasks \[(?P<t>\d+), \d+, \d+\], "
    r"longest (?P<tlong>\d+) µs"
)
# the long merge polls: how many, their mean and longest, what held them most, each part's mean, the kernel's events
LONG = re.compile(
    "^" + LABEL + r", long polls of its merges: (?:(?P<n>\d+) past 100 µs, mean (?P<mean>\d+) µs by the wall and "
    r"(?P<mcpu>\d+) µs on its cpu, longest (?P<longest>\d+) µs; held most by: (?P<held>[^;]+); mean µs by part: "
    r"(?P<parts>[^;]+); (?P<faults>\d+) faults, (?P<invol>\d+) involuntary switches, (?P<vol>\d+) voluntary|none recorded)"
)
# the gets in flight across a long merge poll's end
WAITING = re.compile(
    "^" + LABEL + r", gets waiting on its merges' long polls: (?P<with>\d+) of (?P<of>\d+) long polls "
    r"had a get in flight across their end"
)

# the parts a record's look is made of since O225
LOOK_PARTS = ("look", "validate")


def named_counts(text):
    """Reads a list of `name count` pairs, as page_holds prints what held its long polls and their parts' means.

    Arguments:
        text: the list, comma separated

    Returns:
        a dict of names to numbers
    """
    # each pair's last word is its number
    counts = {}
    for pair in text.split(","):
        words = pair.strip().rsplit(" ", 1)
        if len(words) == 2:
            counts[words[0]] = float(words[1])
    return counts


def parse(path):
    """Reads one run's output into its arms' figures, keyed by bound and budget.

    Arguments:
        path: the run's page_holds output

    Returns:
        a dict of (bound, budget) to a dict of figure names to numbers
    """
    # every arm's figures, by its bound and budget
    arms = {}
    for line in path.read_text(errors="replace").splitlines():
        line = line.strip()
        for name, pattern in (("row", ROW), ("records", RECORDS), ("cost", COST), ("polls", POLLS),
                              ("long", LONG), ("waiting", WAITING)):
            found = pattern.match(line)
            if not found or found["path"] != "walk":
                continue
            figures = arms.setdefault((int(found["bound"]), found["budget"]), {})
            figures["cpu"] = int(found["cpu"])
            values = found.groupdict()
            # the lists read apart, the rest as numbers
            held = values.pop("held", None)
            parts = values.pop("parts", None)
            for key, value in values.items():
                if key in ("label", "bound", "path", "budget", "cpu") or value is None:
                    continue
                figures[f"{name}_{key}"] = float(value)
            if name == "long":
                if found["n"] is None:
                    # none recorded: no long poll, held by nothing
                    figures["long_n"] = 0.0
                    figures["long_held"] = {}
                    figures["long_parts"] = {}
                else:
                    figures["long_held"] = named_counts(held)
                    figures["long_parts"] = named_counts(parts)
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


def held_by_look(figures):
    """The long merge polls held most by a record's look, its validation or the rest of it.

    Arguments:
        figures: an arm's figures

    Returns:
        the count, or None where the arm printed no long polls
    """
    # an arm with no long-poll line says nothing
    if "long_held" not in figures:
        return None
    return sum(figures["long_held"].get(part, 0.0) for part in LOOK_PARTS)


def part_mean(figures, part):
    """A part's mean wall in a long merge poll, in µs, or None where no long poll was recorded.

    Arguments:
        figures: an arm's figures
        part: the part's name
    """
    # no long poll, no parts
    if not figures.get("long_n"):
        return None
    return figures["long_parts"].get(part, 0.0)


def validation_share(figures):
    """Validation's share of a look in the long merge polls, as a fraction, or None.

    Arguments:
        figures: an arm's figures
    """
    # the look's two parts together
    look = part_mean(figures, "look")
    validate = part_mean(figures, "validate")
    if look is None or validate is None or look + validate == 0:
        return None
    return validate / (look + validate)


# the figures the report sets side by side, each by its name and how it is read
FIGURES = [
    ("Shard's cpu", lambda f: f.get("cpu")),
    ("Records in the partition", lambda f: f.get("records_records")),
    ("Pages beside the gets", lambda f: f.get("row_pages")),
    ("A page's cost on its shard's cpu, µs", lambda f: f.get("cost_cpu_us")),
    ("A page's cost a record, µs", lambda f: f["cost_cpu_us"] / f["records_records"]
     if f.get("cost_cpu_us") and f.get("records_records") else None),
    ("Merge polls past 100 µs", lambda f: f.get("polls_m")),
    ("Long merge polls held most by a look (look or validate) (walk-long-polls)", held_by_look),
    ("Longest merge poll, µs", lambda f: f.get("polls_mlong")),
    ("Long merge polls' mean by the wall, µs", lambda f: f.get("long_mean") if f.get("long_n") else None),
    ("Their mean on the shard's cpu, µs", lambda f: f.get("long_mcpu") if f.get("long_n") else None),
    ("Their mean validate, µs", lambda f: part_mean(f, "validate")),
    ("Their mean look apart from validate, µs", lambda f: part_mean(f, "look")),
    ("Validation's share of a look", lambda f: None if validation_share(f) is None else round(validation_share(f), 2)),
    ("Their faults, a run", lambda f: f.get("long_faults") if f.get("long_n") else None),
    ("Their involuntary switches, a run", lambda f: f.get("long_invol") if f.get("long_n") else None),
    ("Long merge polls with a get across their end", lambda f: f.get("waiting_with")),
    ("Every get beside, p99 µs", lambda f: f.get("row_bp99")),
    ("Every get beside, max µs", lambda f: f.get("row_bmax")),
    ("Gets alone, p99 µs", lambda f: f.get("row_ap99")),
]


def main():
    """Prints every bound and budget's figures, one column each, and what held the long polls run by run."""
    # the folder of runs, one file a run
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/o225/titan")
    runs = sorted(p for p in folder.rglob("r*.txt"))
    if not runs:
        sys.exit(f"no runs in {folder}")
    parsed = [(run.name, parse(run)) for run in runs]
    print(f"Runs: {', '.join(name for name, _ in parsed)}\n")
    # every bound and budget any run had: the larger bound first, the budget before the timer alone
    keys = sorted({key for _, arms in parsed for key in arms}, key=lambda k: (-k[0], k[1] == "timer alone", k[1]))
    print("| Figure | " + " | ".join(f"{bound} KiB, {budget}" for bound, budget in keys) + " |")
    print("| --- | " + " | ".join("---" for _ in keys) + " |")
    for name, read in FIGURES:
        cells = []
        for key in keys:
            values = [read(arms[key]) for _, arms in parsed if key in arms]
            cells.append(spread([v for v in values if v is not None]))
        if all(cell == "-" for cell in cells):
            continue
        print(f"| {name} | " + " | ".join(cells) + " |")
    # what held the long merge polls most, run by run
    print()
    for key in keys:
        held = []
        for run, arms in parsed:
            if key in arms:
                counts = arms[key].get("long_held", {})
                held.append(", ".join(f"{part} {count:.0f}" for part, count in counts.items()) or "none")
        print(f"- {key[0]} KiB, {key[1]}, long merge polls held most by, run by run: {'; '.join(held)}")


if __name__ == "__main__":
    main()
