"""Item 377's report: each case's peak draw against its partition's bytes, and its pages' median time, by side and round,
then each case's medians over the rounds of each side.

Reads the `I377 {...}` lines `what_a_lone_row_draws` printed into each round's output under the folder given,
`r<n>-<side>.txt` as run.sh names them, and prints markdown tables.
"""

import json
import pathlib
import re
import statistics
import sys


def rounds(folder):
    """Every round's cases, keyed by (round, side)."""
    found = {}
    for path in sorted(pathlib.Path(folder).glob("r*-*.txt")):
        match = re.fullmatch(r"r(\d+)-(\w+)\.txt", path.name)
        if not match:
            continue
        cases = []
        for line in path.read_text().splitlines():
            # the harness may print its own words before the line on the same row
            at = line.find("I377 {")
            if at >= 0:
                cases.append(json.loads(line[at + 5:]))
        found[(int(match.group(1)), match.group(2))] = cases
    return found


def spread(values):
    """A median and the range it came from, as the records write them."""
    return f"{statistics.median(values):.1f} [{min(values):.1f}, {max(values):.1f}]"


def main(folder):
    """Print the table of every round's cases, then each case's medians by side."""
    found = rounds(folder)
    print("| Round | Side | Case | Bytes | Peak | Peak / bytes | Page median (ms) | Paced median (ms) | Merge cpu median (ms) |")
    print("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    by_case = {}
    for (number, side), cases in sorted(found.items()):
        for case in cases:
            page = statistics.median(case["ms"])
            merge = statistics.median(case.get("merge_cpu_ms") or [0])
            print(
                f"| {number} | {side} | {case['case']} | {case['bytes']:,} | {case['peak']:,} | "
                f"{case['peak_over_bytes']:.3f} | {page:.1f} | {statistics.median(case.get('paced_ms') or [0]):.1f} | "
                f"{merge:.2f} |"
            )
            entry = by_case.setdefault(case["case"], {}).setdefault(side, {"over": [], "page": [], "merge": []})
            entry["over"].append(case["peak_over_bytes"])
            entry["page"].append(page)
            entry["merge"].append(merge)
    print()
    print("| Case | Peak / bytes before | Peak / bytes after | Page before (ms) | Page after (ms) | Merge cpu before (ms) | Merge cpu after (ms) |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for name, sides in by_case.items():
        before = sides.get("before", {"over": [0], "page": [0], "merge": [0]})
        after = sides.get("after", {"over": [0], "page": [0], "merge": [0]})
        print(
            f"| {name} | {statistics.median(before['over']):.3f} | {statistics.median(after['over']):.3f} | "
            f"{spread(before['page'])} | {spread(after['page'])} | {spread(before['merge'])} | {spread(after['merge'])} |"
        )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/i377")
