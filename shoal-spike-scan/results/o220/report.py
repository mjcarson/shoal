"""O220's in-process measurement read side by side: each arm's pages a second, page p50 and p99, sheds and the place
queue's figures, the median over every round of every run of a side with the range in brackets; then 16 and 32 at
once against 2, taken within each round, and whether two sides' ranges are apart.

    python3 -I report.py <dir of runs> [<dir of runs> ...]

A run is a side's markdown file from inproc.sh (`<side>-run<n>.md`), its table the test's printed rows. A column a
side's binary did not print reads `-`.
"""

import collections
import pathlib
import statistics
import sys

# every figure an arm row may carry, the queue's three since O220's harness
COLUMNS = (
    "Pages a second",
    "Page p50 µs",
    "Page p99 µs",
    "Shed",
    "Shed full",
    "Queued",
    "Displaced",
    "Queue µs",
)

# the widths past the places read against 2 at once
PAST = (16, 32)


def rows_of(path):
    """Every arm row of a run's file, as a dict of its columns

    # Arguments

    * `path` - The run's markdown file
    """
    header, rows = None, []
    for line in path.read_text().splitlines():
        # the test's table, its header first
        if not line.startswith("| "):
            continue
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        if cells[0] == "State":
            header = cells
            continue
        if header is None or cells[0].startswith("---"):
            continue
        rows.append(dict(zip(header, cells)))
    return rows


def number(row, column):
    """A row's figure as a number

    # Arguments

    * `row` - The arm's row
    * `column` - The figure's column
    """
    return float(row[column].replace(",", ""))


def spread(values, places=1):
    """A median and its range, as the record writes it

    # Arguments

    * `values` - The figures
    * `places` - The decimal places to write
    """
    if not values:
        return "-"
    median = statistics.median(values)
    return f"{median:,.{places}f} [{min(values):,.{places}f}, {max(values):,.{places}f}]"


def apart(first, second):
    """Whether two sides' ranges are disjoint, the only difference the record takes as a result

    # Arguments

    * `first` - One side's figures
    * `second` - The other's
    """
    if not first or not second:
        return "-"
    return "yes" if max(first) < min(second) or max(second) < min(first) else "no"


def main():
    """Read every run named and print each arm's figures by side, then the widths past the places against 2"""
    by = collections.defaultdict(lambda: collections.defaultdict(list))
    # each round's own rows, so a ratio is taken within a round and its spread read across rounds
    rounds = collections.defaultdict(dict)
    sides = []
    for folder in sys.argv[1:]:
        for path in sorted(pathlib.Path(folder).glob("*-run*.md")):
            side = path.name.split("-run")[0]
            if side not in sides:
                sides.append(side)
            for row in rows_of(path):
                key = (row["State"], row["Way"], int(row["In flight"]))
                # a column an older harness never printed is left out, not read as zero
                for column in COLUMNS:
                    if column in row:
                        by[(side, key)][column].append(number(row, column))
                rounds[(side, path.name, row["Round"])][key] = row
    # the before side first, which every other side is judged apart from
    sides.sort(key=lambda side: side != "before")
    keys = sorted({key for (_, key) in by}, key=lambda key: (key[0] != "resident", key[1], key[2]))
    print("| State | Way | In flight | Side | Rounds | " + " | ".join(COLUMNS) + " |")
    print("| --- | --- | ---: | --- | ---: | " + " | ".join("---:" for _ in COLUMNS) + " |")
    for key in keys:
        for side in sides:
            figures = by.get((side, key))
            if not figures:
                continue
            count = len(figures["Pages a second"])
            cells = " | ".join(spread(figures.get(column, [])) for column in COLUMNS)
            print(f"| {key[0]} | {key[1]} | {key[2]} | {side} | {count} | {cells} |")
    # each state and way at 16 and 32 against 2 at once, by side, taken within each round: what the places past two
    # cost, and how long the slowest pages wait against a fair turn of 2's
    print()
    print("| State | Way | Width | Side | Rounds | Over 2, pages a second | Page p99 over 2's p50 | Apart, rate | Apart, tail |")
    print("| --- | --- | ---: | --- | ---: | ---: | ---: | --- | --- |")
    pairs = sorted({(key[0], key[1]) for key in keys}, key=lambda pair: (pair[0] != "resident", pair[1]))
    for state, way in pairs:
        for width in PAST:
            ratios = {}
            for side in sides:
                rates, tails = [], []
                for (each, _, _), rows in rounds.items():
                    two, past = rows.get((state, way, 2)), rows.get((state, way, width))
                    if each != side or two is None or past is None:
                        continue
                    rates.append(number(past, "Pages a second") / number(two, "Pages a second"))
                    tails.append(number(past, "Page p99 µs") / number(two, "Page p50 µs"))
                ratios[side] = (rates, tails)
            for side in sides:
                rates, tails = ratios[side]
                if not rates:
                    continue
                # apart from the first side, for every side after it
                first = ratios[sides[0]]
                rate_apart = apart(first[0], rates) if side != sides[0] else ""
                tail_apart = apart(first[1], tails) if side != sides[0] else ""
                print(
                    f"| {state} | {way} | {width} | {side} | {len(rates)} | {spread(rates, 4)} | {spread(tails)} | "
                    f"{rate_apart} | {tail_apart} |"
                )


if __name__ == "__main__":
    main()
