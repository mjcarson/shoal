#!/usr/bin/env python3
"""X43's device leg, read: every device's arms over its rounds, each beside its rate's arm alone.

Reads the lines x43-device wrote (../shoal-benchmarks/shoal-spike-scan/results/x43/device/<host>-<kind>-r<N>.jsonl,
the quick pass's left out) and writes markdown: for each device and each Standard stream, its p99 alone, W7's budget
(max(1.10 x alone, alone + 0.1 ms), at the median over rounds), and each arm beside it, today's pace, Bulk unpaced and
every gate cell, with Bulk's rate, the gate's contended share against prediction 3's, and whether the arm holds the
budget. Then each device's best cell: the one holding the budget that reads the most beside the stream, and each
stream's gate cells against prediction 3's band, with the cells whose hold is past the WAL's period apart.

The contended share is the measured window's time the gate was shut, sampled at each of the Bulk task's wakes and each
interval counted by the state at its end, so a shut stretch that ends inside a long wait counts open.

    python3 shoal-spike-scan/results/x43/device-report.py [DIR] > shoal-spike-scan/results/x43/device-report.md
"""

import glob
import json
import math
import os
import re
import statistics
import sys
from collections import defaultdict

DIR = sys.argv[1] if len(sys.argv) > 1 else "../shoal-benchmarks/shoal-spike-scan/results/x43/device"
NAME = re.compile(r"^(?P<host>[a-z]+)-(?P<kind>[a-z]+)-(?P<prio>prio-)?r(?P<round>\d+)\.jsonl$")


def load():
    """Every line, by device, by tag, a list over rounds, the priorities' pass apart"""
    lines = defaultdict(lambda: defaultdict(list))
    for path in sorted(glob.glob(os.path.join(DIR, "*.jsonl"))):
        name = os.path.basename(path)
        match = NAME.match(name)
        if not match:
            continue
        device = f"{match['host']}-{match['kind']}" + (" (mq-deadline)" if match["prio"] else "")
        for raw in open(path):
            line = json.loads(raw)
            line["round"] = int(match["round"])
            lines[device][line["tag"]].append(line)
    return lines


def med(values):
    """The median and range of some values, as text"""
    values = [value for value in values if value is not None]
    if not values:
        return "-"
    middle = statistics.median(values)
    return f"{fmt(middle)} [{fmt(min(values))}, {fmt(max(values))}]"


def fmt(value):
    """A figure to three significant digits"""
    if value is None:
        return "-"
    if value == 0:
        return "0"
    digits = max(0, 2 - int(math.floor(math.log10(abs(value)))))
    return f"{value:,.{digits}f}"


def budget(alone_p99):
    """W7's budget over a p99 alone, in microseconds"""
    return max(1.10 * alone_p99, alone_p99 + 100.0)


def predicted(rate, wal, hold_us):
    """Prediction 3's contended share: 1 - exp(-(rate + wal) x hold)"""
    return 1.0 - math.exp(-(rate + wal) * hold_us / 1e6)


def stream_of(tag):
    """A tag's Standard stream: its prefix before the arm, as s1000 or n1000, or none for Bulk alone"""
    head = tag.split("-")[0]
    return None if head in ("bulk", "warm") else head


def report(lines):
    """Every device's tables"""
    out = []
    best = []
    # each stream's gate cells against prediction 3: (device, stream) -> [(hold, measured, predicted, period)]
    against = defaultdict(list)
    for device in sorted(lines):
        tags = lines[device]
        out.append(f"## {device}\n")
        # Bulk alone first: the clause's three quarters
        unpaced = [line["bulk_mib_s"] for line in tags.get("bulk-unpaced", [])]
        paced = [line["bulk_mib_s"] for line in tags.get("bulk-pace", [])]
        gated = [line["bulk_mib_s"] for line in tags.get("bulk-gate", [])]
        if unpaced:
            out.append("| Bulk alone | MiB a second, median [range] | Of unpaced |")
            out.append("| --- | --- | --- |")
            out.append(f"| Unpaced | {med(unpaced)} | 1 |")
            if paced:
                out.append(f"| Today's pace | {med(paced)} | {fmt(statistics.median(paced) / statistics.median(unpaced))} |")
            if gated:
                out.append(f"| The gate | {med(gated)} | {fmt(statistics.median(gated) / statistics.median(unpaced))} |")
            out.append("")
        streams = sorted({stream_of(tag) for tag in tags if stream_of(tag)}, key=lambda s: (s.rstrip("0123456789"), int(s.lstrip("abcdefghijklmnopqrstuvwxyz"))))
        for stream in streams:
            alone = tags.get(f"{stream}-alone", [])
            if not alone:
                continue
            alone_p99 = statistics.median(line["std"]["p99_us"] for line in alone)
            line_budget = budget(alone_p99)
            rate = alone[0]["std_rate"]
            wal_asked = alone[0]["wal_rate"]
            wal_done = statistics.median(line["wal"]["n"] / line["secs"] for line in alone) if wal_asked else 0.0
            out.append(f"### {stream}: Standard at {fmt(rate)} a second" + (f", the WAL asked {fmt(wal_asked)} and doing {fmt(wal_done)}" if wal_asked else ", no WAL"))
            out.append("")
            out.append(f"Alone: p50 {med([line['std']['p50_us'] for line in alone])} µs, p99 {med([line['std']['p99_us'] for line in alone])} µs; the budget {fmt(line_budget)} µs.")
            out.append("")
            out.append("| Arm | Std p99 µs | Of alone | Holds | Std p50 µs | Bulk MiB/s | Contended | Predicted (asked WAL) | Predicted (WAL done) | Bulk depth |")
            out.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
            arms = [tag for tag in tags if stream_of(tag) == stream and tag != f"{stream}-alone"]
            def order(tag):
                rest = tag[len(stream) + 1:]
                match = re.match(r"g(\d+)-d(\d+)", rest)
                return (1, int(match[1]), int(match[2]), rest) if match else (0, 0, 0, rest)
            for tag in sorted(arms, key=order):
                arm = tags[tag]
                p99s = [line["std"]["p99_us"] for line in arm]
                p99 = statistics.median(p99s)
                holds = "yes" if p99 <= line_budget else "no"
                hold_us = arm[0].get("hold_us", 0)
                gate = arm[0]["bulk"] == "gate"
                contended = [line["bulk_contended_frac"] for line in arm] if gate else []
                out.append(
                    f"| {tag[len(stream) + 1:]} | {med(p99s)} | {fmt(p99 / alone_p99)} | {holds} | "
                    f"{med([line['std']['p50_us'] for line in arm])} | {med([line['bulk_mib_s'] for line in arm])} | "
                    f"{med(contended) if gate else '-'} | {fmt(predicted(rate, wal_asked, hold_us)) if gate else '-'} | "
                    f"{fmt(predicted(rate, wal_done, hold_us)) if gate else '-'} | {med([line['bulk_mean_depth'] for line in arm])} |"
                )
                if gate:
                    period = 1e6 / wal_done if wal_done else None
                    against[(device, stream)].append((hold_us, statistics.median(contended), predicted(rate, wal_done, hold_us), period))
                if gate and holds == "yes":
                    best.append((device, stream, tag, statistics.median(line["bulk_mib_s"] for line in arm), p99 / alone_p99))
            out.append("")
    # each device and stream's best cell holding the budget
    out.append("## The best cell holding the budget, by device and stream\n")
    out.append("| Device | Stream | Cell | Bulk MiB/s | Std p99 of alone |")
    out.append("| --- | --- | --- | --- | --- |")
    chosen = {}
    for device, stream, tag, mib, ratio in best:
        key = (device, stream)
        if key not in chosen or mib > chosen[key][1]:
            chosen[key] = (tag, mib, ratio)
    for (device, stream), (tag, mib, ratio) in sorted(chosen.items()):
        out.append(f"| {device} | {stream} | {tag[len(stream) + 1:]} | {fmt(mib)} | {fmt(ratio)} |")
    # prediction 3: the contended share within [-0.05, +0.15] of 1 - exp(-(rate + WAL done) x hold)
    out.append("\n## Prediction 3, the gate's contended share, by device and stream\n")
    out.append("A cell is within the band when its median share lies in [−0.05, +0.15] of `1 − exp(−(rate + WAL) × hold)`, the")
    out.append("WAL's rate as done. A steady WAL ends an I/O every period, so a hold past its period is never open whatever")
    out.append("the formula says: those cells are counted apart, with their least share.\n")
    out.append("| Device | Stream | Cells | Within the band | Holds under the WAL's period, within | Holds past it | Their least share |")
    out.append("| --- | --- | --- | --- | --- | --- | --- |")
    for (device, stream), cells in sorted(against.items()):
        within = sum(1 for _, got, want, _ in cells if -0.05 <= got - want <= 0.15)
        under = [(got, want) for hold, got, want, period in cells if period is None or hold < period]
        past = [got for hold, got, _, period in cells if period is not None and hold >= period]
        under_within = sum(1 for got, want in under if -0.05 <= got - want <= 0.15)
        out.append(
            f"| {device} | {stream} | {len(cells)} | {within} | {under_within} of {len(under)} | {len(past)} | "
            f"{fmt(min(past)) if past else '-'} |"
        )
    # prediction 7: Bulk at ioprio idle against best effort, on the disks' mq-deadline and the NVMe switched to it
    out.append("\n## Prediction 7, ioprio idle\n")
    out.append("Each stream's Standard p99 beside Bulk at ioprio idle over the same arm at best effort, on the same scheduler;")
    out.append("then each arm of the priorities' pass, the NVMe switched to mq-deadline with Bulk at idle, over the same arm")
    out.append("at best effort under none in the main rounds (its alone over theirs, the scheduler's own cost).\n")
    out.append("| Device | Stream | Arm | Best effort p99 µs | Idle p99 µs | Idle over best effort | Bulk MiB/s, best effort | Bulk MiB/s, idle |")
    out.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for device in sorted(lines):
        tags = lines[device]
        plain = lines.get(device.replace(" (mq-deadline)", ""), {})
        for tag in sorted(tags):
            if device.endswith("(mq-deadline)"):
                # the priorities' pass: each arm against the same arm at best effort under none in the main rounds,
                # its stream named p<rate> for s<rate> and pn1000 for n1000
                stream, _, arm = tag.partition("-")
                if not stream.startswith("p"):
                    continue
                stream = stream[1:] if stream[1:].startswith("n") else "s" + stream[1:]
                base = plain.get(f"{stream}-{arm.removesuffix('-idle')}", [])
            elif tag.endswith("-idle"):
                base = tags.get(tag[: -len("-idle")], [])
            else:
                continue
            if not base:
                continue
            got = statistics.median(line["std"]["p99_us"] for line in tags[tag])
            was = statistics.median(line["std"]["p99_us"] for line in base)
            out.append(
                f"| {device} | {stream_of(tag)} | {tag[len(stream_of(tag)) + 1:]} | {fmt(was)} | {fmt(got)} | {fmt(got / was)} | "
                f"{med([line['bulk_mib_s'] for line in base])} | {med([line['bulk_mib_s'] for line in tags[tag]])} |"
            )
    return "\n".join(out)


if __name__ == "__main__":
    print("# X43's device leg, every round\n")
    print(f"Read from `{DIR}` by `device-report.py`. Medians over rounds, each with its range; an arm holds W7's")
    print("budget when its median p99 is within max(1.10 x alone, alone + 0.1 ms) of its stream's median alone.\n")
    print(report(load()))
