#!/usr/bin/env python3
"""O226: the median of gets 2 to 10 of each phase, a run a line, and each binary's range over its runs.

    python3 report.py <run dir> [<run dir> ...]
"""
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

LINE = re.compile(r"^o226 (\w+) (\d+) get (\d+) (\d+)$")


def medians(path):
    """Each phase's median of gets 2 to 10, in ms, over every round of the phase in one run."""
    gets = defaultdict(list)
    for line in path.read_text(errors="replace").splitlines():
        m = LINE.match(line.strip())
        if m and int(m.group(3)) >= 2:
            gets[m.group(1)].append(int(m.group(4)) / 1000.0)
    return {phase: statistics.median(v) for phase, v in gets.items()}


def main():
    by_bin = defaultdict(lambda: defaultdict(list))
    for d in sys.argv[1:]:
        for path in sorted(Path(d).glob("r*-*.txt")):
            rnd, binary = path.stem.split("-", 1)
            meds = medians(path)
            if not meds:
                print(f"{path}: no timings (failed?)")
                continue
            print(f"{path.parent.name}/{path.name}: " + ", ".join(f"{p} {m:.2f} ms" for p, m in sorted(meds.items())))
            for phase, m in meds.items():
                by_bin[binary][phase].append(m)
    print()
    print("| binary | phase | runs | median of medians (ms) | range (ms) |")
    print("| --- | --- | --- | --- | --- |")
    for binary in sorted(by_bin):
        for phase in sorted(by_bin[binary]):
            v = by_bin[binary][phase]
            print(f"| {binary} | {phase} | {len(v)} | {statistics.median(v):.2f} | {min(v):.2f} to {max(v):.2f} |")


if __name__ == "__main__":
    main()
