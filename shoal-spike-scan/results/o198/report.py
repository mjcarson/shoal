"""O198's in-process measurement read side by side: each arm's pages a second, page p50 and p99 and sheds, the median
over every round of every run of a side with the range in brackets, and whether two sides' ranges are disjoint.

    python3 -I report.py <dir of runs> [<dir of runs> ...]

A run is a side's markdown file from inproc.sh (`<side>-run<n>.md`), its table the test's printed rows.
"""

import collections
import pathlib
import statistics
import sys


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


def spread(values):
    """A median and its range, as the record writes it

    # Arguments

    * `values` - The figures
    """
    if not values:
        return "-"
    median = statistics.median(values)
    return f"{median:,.1f} [{min(values):,.1f}, {max(values):,.1f}]"


def main():
    """Read every run named and print each arm's figures by side"""
    by = collections.defaultdict(lambda: collections.defaultdict(list))
    sides = []
    for folder in sys.argv[1:]:
        for path in sorted(pathlib.Path(folder).glob("*-run*.md")):
            side = path.name.split("-run")[0]
            if side not in sides:
                sides.append(side)
            for row in rows_of(path):
                key = (row["State"], row["Way"], int(row["In flight"]))
                for column in ("Pages a second", "Page p50 µs", "Page p99 µs", "Shed", "Shed full", "Shed turn"):
                    by[(side, key)][column].append(float(row[column].replace(",", "")))
    keys = sorted({key for (_, key) in by}, key=lambda key: (key[0] != "resident", key[1], key[2]))
    print("| State | Way | In flight | Side | Runs | Pages a second | Page p50 µs | Page p99 µs | Shed | Shed turn |")
    print("| --- | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for key in keys:
        for side in sides:
            figures = by.get((side, key))
            if not figures:
                continue
            count = len(figures["Pages a second"])
            print(
                f"| {key[0]} | {key[1]} | {key[2]} | {side} | {count} | {spread(figures['Pages a second'])} | "
                f"{spread(figures['Page p50 µs'])} | {spread(figures['Page p99 µs'])} | {spread(figures['Shed'])} | "
                f"{spread(figures['Shed turn'])} |"
            )
    # each state and way at 16 against 2 at once, by side: what the places past two cost
    print()
    print("| State | Way | Side | 16 at once over 2, pages a second | 16's p99 over 2's p50 |")
    print("| --- | --- | --- | ---: | ---: |")
    for state, way in sorted({(key[0], key[1]) for key in keys}, key=lambda pair: (pair[0] != "resident", pair[1])):
        for side in sides:
            two, sixteen = by.get((side, (state, way, 2))), by.get((side, (state, way, 16)))
            if not two or not sixteen:
                continue
            rate = statistics.median(sixteen["Pages a second"]) / statistics.median(two["Pages a second"])
            tail = statistics.median(sixteen["Page p99 µs"]) / statistics.median(two["Page p50 µs"])
            print(f"| {state} | {way} | {side} | {rate:.4f} | {tail:,.1f} |")


if __name__ == "__main__":
    main()
