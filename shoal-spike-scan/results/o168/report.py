"""O168's report: each case's peak draw against its partition's bytes, and its pages' median time, by side and round.

Reads the `O168 {...}` lines `what_a_fragmented_partition_draws` printed into each round's output under the folder given,
`r<n>-<side>.txt` as run.sh names them, and prints a markdown table.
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
            at = line.find("O168 {")
            if at >= 0:
                cases.append(json.loads(line[at + 5:]))
        found[(int(match.group(1)), match.group(2))] = cases
    return found


def main(folder):
    """Print the table of every round's cases."""
    print("| Round | Side | Case | Bytes | Peak | Peak / bytes | Reads | Page median (ms) | Paced median (ms) | Merge cpu median (ms) |")
    print("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for (number, side), cases in sorted(rounds(folder).items()):
        for case in cases:
            if isinstance(case.get("ms"), list):
                print(
                    f"| {number} | {side} | {case['case']} | {case['bytes']:,} | {case['peak']:,} | "
                    f"{case['peak_over_bytes']:.3f} | {case['reads']} | {statistics.median(case['ms']):.1f} | "
                    f"{statistics.median(case.get('paced_ms') or [0]):.1f} | {statistics.median(case.get('merge_cpu_ms') or [0]):.2f} |"
                )
            else:
                outcome = case["outcome"]
                if outcome.get("served"):
                    said = f"served, {outcome['bytes']:,} bytes"
                else:
                    needed = re.search(r"hold (\d+) bytes", outcome.get("msg", ""))
                    said = f"refused {outcome['code']}" + (f", needs {int(needed.group(1)):,}" if needed else "")
                print(
                    f"| {number} | {side} | {case['case']} (budget {case['budget']:,}) | | {case['peak']:,} | | | "
                    f"{case['ms']:.1f}, {said} | | |"
                )


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/o168")
