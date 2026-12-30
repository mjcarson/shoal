#!/usr/bin/env python3
"""The two sides of an import beside each other, from the lines runs.sh wrote.

Usage: report.py <runs.txt>...
"""

import re
import statistics
import sys

runs = {}
counted = []
for path in sys.argv[1:]:
    for line in open(path):
        told = re.match(r"(\w+) (\w+) (\w+) ([AB]) (.*)", line)
        if not told:
            counted.append(line.strip())
            continue
        kind, table, round_, side, rest = told.groups()
        # the first load of each cluster is not counted
        if round_ == "warm":
            continue
        run = {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", rest)}
        runs.setdefault((kind, table), {"A": [], "B": []})[side].append(run)


def spread(values, form="{:,.0f}"):
    """A median and its range"""
    said = [form.format(value) for value in (statistics.median(values), min(values), max(values))]
    return f"{said[0]} ({said[1]} to {said[2]})"


def rate(run):
    """How many rows a second landed"""
    return run["landed"] * 1000 / run["took_ms"]


print("| Storage and rows | Side | Rounds | Rows a second | Seconds | Stopped early | Rows refused | Rows shed | Rows timed out | Most in flight |")
print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
for (kind, table), sides in runs.items():
    for side, of in sides.items():
        if not of:
            continue
        took = spread([run["took_ms"] / 1000 for run in of], "{:.1f}")
        print(
            f"| {kind}, {table} | {side} | {len(of)} | {spread([rate(run) for run in of])} | {took} | {sum(run['exit'] != 0 for run in of)} "
            f"| {spread([run['refused'] for run in of])} | {spread([run['shed'] for run in of])} "
            f"| {spread([run['timed_out'] for run in of])} | {spread([run['most_in_flight'] for run in of])} |"
        )
print()
for (kind, table), sides in runs.items():
    a, b = ([rate(run) for run in sides[side]] for side in "AB")
    if not a or not b:
        continue
    apart = "disjoint" if min(b) > max(a) or min(a) > max(b) else "overlapping"
    print(f"- **{kind}, {table}**: B lands {statistics.median(b) / statistics.median(a):.2f} times as many rows a second, the ranges {apart}.")
print()
for line in counted:
    print(f"- {line}")
