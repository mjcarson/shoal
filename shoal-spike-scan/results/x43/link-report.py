#!/usr/bin/env python3
"""X43's link leg, read: each arm's Standard latency and each Bulk member's rate over the rounds.

Reads the lines x43-link wrote (../shoal-benchmarks/shoal-spike-scan/results/x43/link/link-r<N>.jsonl, and each
round's retrans-r<N>.txt, the quick pass's left out) and writes markdown: each arm's Standard p50, p99 and p999,
its p99 against the share's with as many members and against Standard alone, each Bulk member's Mbit a second, and
the segments each server retransmitted over the arm.

    python3 shoal-spike-scan/results/x43/link-report.py [DIR] > shoal-spike-scan/results/x43/link-report.md
"""

import glob
import json
import math
import os
import re
import statistics
import sys
from collections import defaultdict

DIR = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/x43/link"


def fmt(value):
    """A figure to three significant digits"""
    if value is None:
        return "-"
    if value == 0:
        return "0"
    digits = max(0, 2 - int(math.floor(math.log10(abs(value)))))
    return f"{value:,.{digits}f}"


def med(values):
    """The median and range of some values, as text"""
    values = [value for value in values if value is not None]
    if not values:
        return "-"
    return f"{fmt(statistics.median(values))} [{fmt(min(values))}, {fmt(max(values))}]"


def load():
    """Every arm's lines over the rounds, and each arm's retransmissions by server over the rounds"""
    arms = defaultdict(list)
    for path in sorted(glob.glob(os.path.join(DIR, "link-r*.jsonl"))):
        for raw in open(path):
            line = json.loads(raw)
            arms[line["tag"]].append(line)
    retrans = defaultdict(lambda: defaultdict(list))
    for path in sorted(glob.glob(os.path.join(DIR, "retrans-r*.txt"))):
        for raw in open(path):
            match = re.match(r"^(\S+) before (.*) after (.*)$", raw.strip())
            if not match:
                continue
            before = dict(pair.split("=") for pair in match[2].split())
            after = dict(pair.split("=") for pair in match[3].split())
            for host in after:
                if before.get(host, "").isdigit() and after[host].isdigit():
                    retrans[match[1]][host].append(int(after[host]) - int(before[host]))
    return arms, retrans


def main():
    """The table, and the rows each prediction reads"""
    arms, retrans = load()
    print("# X43's link leg, every round\n")
    print(f"Read from `{DIR}` by `link-report.py`. Medians over rounds, each with its range.\n")
    print("| Arm | Rounds | Std p50 ms | Std p99 ms | Std p999 ms | p99 of the share's | p99 of alone | titan Mbit/s | hyperion Mbit/s | titan retrans | hyperion retrans |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    def p99(tag):
        lines = arms.get(tag, [])
        return statistics.median(line["std"]["p99_us"] for line in lines) if lines and lines[0]["rate"] > 0 else None
    for tag in sorted(arms, key=lambda tag: (tag.split("-")[0], tag)):
        lines = arms[tag]
        members = tag.split("-")[0]
        share = p99(f"{members}-share")
        alone = p99(f"{members}-alone") or p99("m1-alone")
        here = p99(tag)
        def mbit(host):
            values = [rate for line in lines for member, rate in line["bulk_mbit"].items() if member.startswith(host)]
            return med(values) if values else "-"
        std = lambda key: med([line["std"][key] / 1000 for line in lines]) if lines[0]["rate"] > 0 else "-"
        print(
            f"| {tag} | {len(lines)} | {std('p50_us')} | {std('p99_us')} | {std('p999_us')} | "
            f"{fmt(here / share) if here and share else '-'} | {fmt(here / alone) if here and alone else '-'} | "
            f"{mbit('titan')} | {mbit('hyperion')} | {med(retrans[tag]['titan'])} | {med(retrans[tag]['hyperion'])} |"
        )


if __name__ == "__main__":
    main()
