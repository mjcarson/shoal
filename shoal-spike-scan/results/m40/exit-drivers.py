#!/usr/bin/env python3
"""M40's exit, row 4: the drivers' events under Standard load, from `m23-lab.sh`'s drivers captures.

For each arm (in flight x event) and round: how long the event took from its asking to its done, its outcome, the
gets a second and their p99 before the event and during it, and F180's figures of each member over the event's
window (Bulk's device I/Os, its gate's open and shut takes, Standard's device I/Os). Then each figure's median and
range over the rounds.

Usage: python3 -I exit-drivers.py <dir holding m23-drivers-after-r<N>[/bench.json] or .json>
"""

import json
import pathlib
import re
import statistics
import sys

# a drivers capture's name: its side and its round
DRIVERS = re.compile(r"^m23-drivers-(\w+)-r(\d+)(?:\.json)?$")
# the members, in the order the tables list them
MEMBERS = ("europa", "titan", "hyperion")
# a capture's server series lags its arm by up to about four seconds (two samples of 2 s)
LAG_MS = 4000


def load(root):
    """Every drivers capture under a directory, whole or slimmed, by its side and round"""
    captures = {}
    for path in sorted(pathlib.Path(root).iterdir()):
        match = DRIVERS.match(path.name)
        if not match:
            continue
        file = path if path.is_file() else path / "bench.json"
        if file.exists():
            with open(file, encoding="utf-8") as handle:
                captures[(match.group(1), int(match.group(2)))] = json.load(handle)
    return captures


def marks(run):
    """An event's first asking and last done, in ms from its arm's start, either none"""
    found = (run.get("event") or {}).get("marks") or []
    asked = [mark["at_ms"] for mark in found if mark.get("kind") == "requested"]
    done = [mark["at_ms"] for mark in found if mark.get("kind") == "done"]
    return (min(asked) if asked else None), (max(done) if done else None)


def gets(summary):
    """A window's gets a second and their p99 in ms, either none"""
    kind = ((summary or {}).get("kinds") or {}).get("get") or {}
    return kind.get("per_sec"), (kind.get("latency") or {}).get("p99_ms")


def level_delta(series, member, level, figure, low, high):
    """How much a member's cumulative level figure grew over the samples from low to high ms"""
    values = [
        ((sample.get("levels") or {}).get(member) or {}).get(level, {}).get(figure)
        for sample in series
        if low <= sample.get("at_ms", -1) <= high
    ]
    values = [value for value in values if value is not None]
    return values[-1] - values[0] if len(values) > 1 else None


def figures(run):
    """One run's figures, by name"""
    out = {}
    event = run.get("event") or {}
    windows = event.get("windows") or {}
    asked, done = marks(run)
    # the event's span, and whether the bench called it finished
    if asked is not None and done is not None:
        out["event done after s"] = (done - asked) / 1000
    if event.get("outcome"):
        out["outcome"] = event["outcome"]
    # the gets before the event and during it, or over the arm where it had none
    for name, summary in (("before", windows.get("before")), ("during", windows.get("during"))):
        rate, p99 = gets(summary)
        if rate is not None:
            out[f"gets/s {name}"] = rate
        if p99 is not None:
            out[f"get p99 ms {name}"] = p99
    # each run's gets during over before, paired within the run, which a side's rounds are judged by (item 549's cause)
    if out.get("gets/s before") and "gets/s during" in out:
        out["gets during over before"] = out["gets/s during"] / out["gets/s before"]
    if out.get("get p99 ms before") and "get p99 ms during" in out:
        out["get p99 during over before"] = out["get p99 ms during"] / out["get p99 ms before"]
    if not windows:
        rate, p99 = gets(run.get("measured"))
        out["gets/s measured"], out["get p99 ms measured"] = rate, p99
    # F180's figures over the event's window, else over the whole arm
    series = run.get("server_series") or []
    low = asked if asked is not None else 0
    high = (done if done is not None else (series[-1]["at_ms"] if series else 0)) + LAG_MS
    for member in MEMBERS:
        bulk_ios = level_delta(series, member, "bulk", "device_ios", low, high)
        opened = level_delta(series, member, "bulk", "gate_open", low, high)
        shut = level_delta(series, member, "bulk", "gate_shut", low, high)
        standard_ios = level_delta(series, member, "standard", "device_ios", low, high)
        if bulk_ios is not None:
            out[f"{member} Bulk device I/Os"] = bulk_ios
        if opened is not None and shut is not None and opened + shut:
            out[f"{member} Bulk gate shut share"] = shut / (opened + shut)
        if standard_ios is not None:
            out[f"{member} Standard device I/Os"] = standard_ios
    return out


def cell(values):
    """A figure's rounds as its median and range, or each value where they are words"""
    if not values:
        return "-"
    if any(isinstance(value, str) for value in values):
        return ", ".join(str(value) for value in values)
    ordered = sorted(values)
    median = statistics.median(ordered)
    return f"{median:.3g} [{ordered[0]:.3g}, {ordered[-1]:.3g}] (n {len(ordered)})"


def main():
    """Every arm's figures by round, then their medians"""
    captures = load(sys.argv[1])
    # arm -> figure -> {round: value}
    rows = {}
    for (side, round_), capture in sorted(captures.items()):
        for arm in capture.get("arms") or []:
            for run in arm.get("runs") or []:
                for name, value in figures(run).items():
                    rows.setdefault(f"{side} {arm['id']}", {}).setdefault(name, {})[round_] = value
    for arm_id in sorted(rows):
        print(f"\n### {arm_id}\n")
        rounds = sorted({round_ for values in rows[arm_id].values() for round_ in values})
        print("| Figure | " + " | ".join(f"r{round_}" for round_ in rounds) + " | Median [range] |")
        print("| --- | " + " | ".join("---" for _ in rounds) + " | --- |")
        for name, values in rows[arm_id].items():
            shown = [values.get(round_) for round_ in rounds]
            text = [("-" if value is None else (value if isinstance(value, str) else f"{value:.4g}")) for value in shown]
            print(f"| {name} | " + " | ".join(text) + f" | {cell([v for v in shown if v is not None])} |")


if __name__ == "__main__":
    main()
