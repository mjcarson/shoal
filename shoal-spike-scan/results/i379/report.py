#!/usr/bin/env python3
"""I379's lab run: each side's kill of titan, its restart and converged marks and its catch-up samples.

usage: report.py <label>=<capture dir> ...

Each capture dir holds a `shoaladm bench` capture's bench.json. Prints a markdown table, a row a run, and each
run's samples after it.
"""

import json
import sys


def runs(path):
    """Every run of every arm in a capture, as (arm id, run)."""
    capture = json.load(open(f"{path}/bench.json"))
    for arm in capture["arms"]:
        for run in arm["runs"]:
            yield arm.get("id", "?"), run


def mark(event, kind):
    """The first mark of a kind, in seconds on the arm's clock, or None."""
    for each in event.get("marks", []):
        if each["kind"] == kind:
            return each["at_ms"] / 1000.0
    return None


def seconds(value):
    """A time in seconds, or a dash."""
    return "-" if value is None else f"{value:.1f}"


def main():
    sides = [arg.split("=", 1) for arg in sys.argv[1:]]
    print("| Side | Run | Kill | Restart | Converged | Converged less restart | Inserts ran out | First sample | Outcome |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    series = []
    for label, path in sides:
        for _, run in runs(path):
            event = run.get("event") or {}
            catchup = event.get("catchup") or {}
            samples = catchup.get("samples") or []
            kill, restart, converged = mark(event, "kill"), mark(event, "restart"), mark(event, "converged")
            since = None if converged is None or restart is None else converged - restart
            ended = (run.get("ended_early") or {}).get("at_secs")
            first = "-" if not samples else f"{samples[0][1]:,} at {samples[0][0] / 1000.0:.1f} s"
            print(
                f"| {label} | {run['run']} | {seconds(kill)} | {seconds(restart)} | {seconds(converged)} | "
                f"{seconds(since)} | {seconds(ended)} | {first} | {event.get('outcome', '-')} |"
            )
            series.append((label, run["run"], samples))
    print()
    for label, number, samples in series:
        shown = ", ".join(f"{at / 1000.0:.1f} s: {gap:,}" for at, gap in samples)
        print(f"- **{label}, run {number}:** {shown}")


if __name__ == "__main__":
    main()
