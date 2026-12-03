#!/usr/bin/env python3
"""O176's profile of rule 2's miss, side against side: the shard thread's cycles and instructions by symbol.

Reads the profiles `perf.sh` wrote, `p<n>-<side>.data`, each a whole run of `what_a_spec_costs` under
`perf record -e cycles:u -e instructions:u -F 4000`, two a side. A side's figure for a symbol is the mean of its two
runs' event counts on the shard's thread (`unnamed-1`). Prints each side's totals, then the symbols B spends the most
cycles more on, and the most fewer, with each side's instructions beside them: a symbol whose instructions are the same
on both sides and whose cycles are not ran the same code at another speed.

Usage: python3 -I perf-symbols.py <dir of profiles>
"""

import collections
import re
import subprocess
import sys
from pathlib import Path

# the events each profile sampled
EVENTS = ["cycles:u", "instructions:u"]


def read(path):
    """A profile's event counts on the shard's thread, by event and then by symbol.

    Arguments:
        path: the profile
    """
    out = subprocess.run(
        ["perf", "report", "-i", str(path), "--comm", "unnamed-1", "--sort", "sym", "--stdio",
         "-F", "period,sym", "--no-children"],
        capture_output=True, text=True, check=True,
    ).stdout
    events, current = {}, None
    for line in out.splitlines():
        # each event's report opens with its name
        named = re.match(r"# Samples: .* of event '([^']+)'", line)
        if named:
            current = named.group(1)
            events[current] = collections.Counter()
            continue
        counted = re.match(r"\s+(\d+)\s+\[\.\]\s+(.*)$", line)
        if counted and current:
            events[current][counted.group(2).strip()[:160]] += int(counted.group(1))
    return events


def main():
    """Print the sides' totals and the symbols they differ most on."""
    root = Path(sys.argv[1])
    sides = {"A": sorted(root.glob("p*-A.data")), "B": sorted(root.glob("p*-B.data"))}
    totals = {}
    for side, paths in sides.items():
        counts = {event: collections.Counter() for event in EVENTS}
        for path in paths:
            for event, symbols in read(path).items():
                if event in counts:
                    counts[event].update(symbols)
        # a side's mean over its runs
        totals[side] = {event: {sym: n / len(paths) for sym, n in counted.items()} for event, counted in counts.items()}
    for event in EVENTS:
        a, b = sum(totals["A"][event].values()), sum(totals["B"][event].values())
        print(f"{event}: A {a / 1e9:.2f} G, B {b / 1e9:.2f} G")
    symbols = set(totals["A"]["cycles:u"]) | set(totals["B"]["cycles:u"])
    rows = []
    for sym in symbols:
        cycles = [totals[side]["cycles:u"].get(sym, 0) for side in "AB"]
        instructions = [totals[side]["instructions:u"].get(sym, 0) for side in "AB"]
        rows.append((cycles[1] - cycles[0], cycles, instructions, sym))
    rows.sort(key=lambda row: row[0], reverse=True)
    print("\n| B - A cycles, M | A cycles, M | B cycles, M | A instructions, M | B instructions, M | Symbol |")
    print("| ---: | ---: | ---: | ---: | ---: | --- |")
    for delta, cycles, instructions, sym in rows[:25] + rows[-12:]:
        print(f"| {delta / 1e6:.1f} | {cycles[0] / 1e6:.1f} | {cycles[1] / 1e6:.1f} | "
              f"{instructions[0] / 1e6:.1f} | {instructions[1] / 1e6:.1f} | `{sym[:130]}` |")


if __name__ == "__main__":
    main()
