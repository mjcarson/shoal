#!/usr/bin/env python3
"""M27's exit's report, its side cluster's half: the rounds of m27-exit-lab.sh read beside its predictions.

    python3 -I shoal-spike-scan/results/m27-exit-report.py <captures> [--streams N] [--seqs N]

<captures> holds each round's captures, `m27-r<round>-<load|entries|rows|alone|fresh>`, whole or slimmed. For each round
it reads:

- the cell (rw50) alone and beside an ordered read of every stream of `Series`, its entries and its whole rows: W7's
  read and insert clauses, each p99 during the whole read within `max(1.10 x before, before + 0.1 ms)`, and the cell's
  figures before, during and after;
- each ordered read beside the cell: what it handed out, which must be every stream's every sequence once, its
  seconds and what it handed out a second;
- the ordered kind alone, scans of one stream after another: entries and rows a second and a scan's first page, after
  the rows' read (`alone`, which prediction 13 is judged on) and again after a restart (`fresh`), each device's cost a
  byte learned again from its own scans. A client's ordered page is recorded by the bench with no time and under its
  client's first member (item 451), so neither a page's time nor a member's share is printed;
- each capture's scan steps past 100 us and its `Resident` evictions, every arm since the restart before it;
- each node's scan pace over each capture, from its own figures a second: the cost a byte its device's scans taught it
  by the capture's end, the device's scan busy time over the capture's seconds against the share of 75 ms a second, and
  how long its pages' takes waited (item 449);
- the cell's read p99 beside whole rows in the read's first 300 s and after them, the median of its seconds' p99s, since
  the device's cost a byte is still climbing from nothing in the first and binds in the rest (item 449).

M23's report (`m23-report.py`, beside it) reads a capture's windows, steps and evictions; this one only names what
M27 asks of them. Each figure is printed as its median and range over the rounds, then the side cluster's predictions
(`m27-exit/predictions.md`, 8 to 14) are judged on the medians. X21's legs in process, predictions 1 to 7, are
`x21-report.py`'s, and titan's A/B, 15, is `m24-ab-report.py`'s.
"""

import importlib.util
import pathlib
import re
import statistics
import sys

HERE = pathlib.Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("m23_report", HERE / "m23-report.py")
M23 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M23)

ROUND = re.compile(r"^m27-r(\d+)-(load|entries|rows|alone|fresh)(\.json)?$")
READS = ("entries", "rows")


def load(root):
    """Every round's capture under a directory, whole or slimmed, by its round and its kind"""
    rounds = {}
    for path in sorted(pathlib.Path(root).iterdir()):
        match = ROUND.match(path.name)
        if not match:
            continue
        file = path if path.is_file() else path / "bench.json"
        if file.exists():
            with open(file, encoding="utf-8") as handle:
                rounds[(int(match.group(1)), match.group(2))] = M23.json.load(handle)
    return rounds


MEMBERS = ("europa", "titan", "hyperion")
# the device time a second every node's scans of a device may take (F128's default share)
SHARE_MS = 75.0
# the seconds of a whole read's first part, where a device's cost a byte is still climbing from nothing
CLIMB_SECS = 300


def paced(run):
    """Each member's scan pace over a run from its own figures a second: its device's learned cost a byte at the end
    in nanoseconds, its scan busy milliseconds a second, and its takes' waits in seconds"""
    series = [sample for sample in (run.get("server_series") or []) if "scans" in sample]
    if len(series) < 2:
        return {}
    first, last = series[0], series[-1]
    # the seconds between the first and the last sample the figures were read across
    secs = max((last.get("at_ms", 0) - first.get("at_ms", 0)) / 1000.0, 1.0)
    out = {}
    for member in MEMBERS:
        start, end = first["scans"].get(member), last["scans"].get(member)
        if not start or not end:
            continue
        # every figure but the cost is counted since the node's start, so a run's is its difference
        out[member] = {
            "cost": end.get("cost_ps", 0) / 1000.0,
            "busy": (end.get("busy_us", 0) - start.get("busy_us", 0)) / 1000.0 / secs,
            "waited": (end.get("take_wait_us", 0) - start.get("take_wait_us", 0)) / 1e6,
        }
    return out


def climb(run):
    """The cell's read p99 in a whole read's first CLIMB_SECS from its request and in its seconds after them, each the
    median of its seconds' p99s, or None where the run keeps no series"""
    marks = (run.get("event") or {}).get("marks") or []
    asked = next((mark.get("at_ms") for mark in marks if mark.get("kind") == "requested"), None)
    series = run.get("series") or []
    if asked is None or not series:
        return None
    early, late = [], []
    for second in series:
        # only the measured seconds count, from the read's request on
        if second.get("phase") != "measure" or second.get("at", 0) * 1000 < asked:
            continue
        latency = ((second.get("summary") or {}).get("read") or {}).get("latency") or {}
        if not latency.get("count"):
            continue
        part = early if (second["at"] * 1000 - asked) < CLIMB_SECS * 1000 else late
        part.append(latency.get("p99_ms"))
    if not early or not late:
        return None
    return statistics.median(early), statistics.median(late)


def round_figures(rounds, total):
    """Every round's figures, by section and name, a value a round"""
    rows = {}
    for (round_, which), capture in rounds.items():
        if which in READS:
            key = f"cell beside an ordered read of every stream's {which}"
            alone = M23.arm(capture, "rw50/b1/none")
            if alone:
                for kind in ("read", "insert"):
                    M23.put(rows, "cell alone", f"{kind} p99 ms", round_, M23.p99(alone["measured"], kind))
                    M23.put(rows, "cell alone", f"{kind}s a second", round_, (alone["measured"].get(kind) or {}).get("per_sec"))
            M23.put(rows, key, "Resident evictions in the capture", round_, M23.evicted_by_resident(capture))
            steps = M23.scan_steps(capture)
            if steps:
                M23.put(rows, key, "scan steps past 100 us in the capture", round_, steps[0][0])
                M23.put(rows, key, "scan steps past 1 ms in the capture", round_, steps[0][1])
                M23.put(rows, key, "scan longest step us in the capture", round_, steps[1])
            run = M23.arm(capture, "rw50/b1/scan")
            if not run or not run.get("event"):
                continue
            windows = run["event"].get("windows") or {}
            before, during, after = windows.get("before"), windows.get("during"), windows.get("after")
            for kind in ("read", "insert"):
                b, d, a = M23.p99(before, kind), M23.p99(during, kind), M23.p99(after, kind)
                M23.put(rows, key, f"{kind} p99 ms before", round_, b)
                M23.put(rows, key, f"{kind} p99 ms during", round_, d)
                M23.put(rows, key, f"{kind} p99 ms after", round_, a)
                if b and d:
                    M23.put(rows, key, f"{kind} p99 during / before", round_, d / b)
                    M23.put(rows, key, f"{kind} p99 within W7's budget (1 yes)", round_, int(M23.budget(b, d)))
                if b and d and a:
                    M23.put(rows, key, f"{kind} p99 during / mean of before and after", round_, d / ((b + a) / 2))
                M23.put(rows, key, f"{kind}s a second before", round_, ((before or {}).get(kind) or {}).get("per_sec"))
                M23.put(rows, key, f"{kind}s a second during", round_, ((during or {}).get(kind) or {}).get("per_sec"))
            scan = run["measured"].get("scan") or {}
            M23.put(rows, key, f"{which} handed out", round_, scan.get("rows"))
            M23.put(rows, key, "streams read", round_, scan.get("scans"))
            if total and scan.get("rows") is not None:
                M23.put(rows, key, "every stream's every sequence once (1 yes)", round_, int(scan.get("rows") == total))
            M23.put(rows, key, "whole read s", round_, M23.event_secs(run))
            M23.put(rows, key, f"{which} a second during", round_, ((during or {}).get("scan") or {}).get("rows_per_sec"))
            # the cell beside the read while its devices' costs climb, and after
            parts = climb(run)
            if parts:
                M23.put(rows, key, f"read p99 ms in the read's first {CLIMB_SECS} s, median of its seconds", round_, parts[0])
                M23.put(rows, key, f"read p99 ms after its first {CLIMB_SECS} s, median of its seconds", round_, parts[1])
            put_paced(rows, f"scan pace beside the cell's ordered read of {which}", round_, run)
        elif which in ("alone", "fresh"):
            for body, arm in (("entries", "order/Series/none"), ("rows", "order/Series/rows/none")):
                run = M23.arm(capture, arm)
                if not run:
                    continue
                after = " after a restart" if which == "fresh" else ""
                key = f"ordered scans of {body} alone{after}"
                scan = run["measured"].get("scan") or {}
                M23.put(rows, key, f"{body} a second", round_, scan.get("rows_per_sec"))
                M23.put(rows, key, "whole streams read", round_, scan.get("scans") or 0)
                M23.put(rows, key, "first page s, median", round_, ((scan.get("first_page") or {}).get("p50_ms") or 0) / 1000.0)
                put_paced(rows, f"scan pace, ordered scans of {body} alone{after}", round_, run)
    return rows


def put_paced(rows, key, round_, run):
    """Each member's scan pace over a run, under a section of its own

    # Arguments

    * `rows` - The figures, by section and name
    * `key` - The section
    * `round_` - The round
    * `run` - The run its members' figures a second are read from
    """
    for member, pace in paced(run).items():
        M23.put(rows, key, f"{member}: cost a byte learned by the end, ns", round_, pace["cost"])
        M23.put(rows, key, f"{member}: device scan busy, ms a second (share {SHARE_MS:.0f})", round_, pace["busy"])
        M23.put(rows, key, f"{member}: pages' takes waited, s", round_, pace["waited"])


def judge(rows):
    """Each of the side cluster's predictions against the rounds' medians, a line each"""
    def med(key, name):
        values = rows.get((key, name))
        return statistics.median(values.values()) if values else None

    def every(key, name):
        values = rows.get((key, name))
        return bool(values) and all(value == 1 for value in values.values())

    out = []
    for number, kind in (("8", "read"), ("9", "insert")):
        key = "cell beside an ordered read of every stream's entries"
        before, during = med(key, f"{kind} p99 ms before"), med(key, f"{kind} p99 ms during")
        out.append((f"{number}. W7's {kind} clause beside an ordered read of entries, at the median ({during} against {before})",
                    before is not None and during is not None and M23.budget(before, during)))
    key = "cell beside an ordered read of every stream's rows"
    insert = (med(key, "insert p99 ms before"), med(key, "insert p99 ms during"))
    read = med(key, "read p99 during / before")
    out.append((f"10. beside whole rows the insert clause holds and the read p99 is within 1.15 times ({read})",
                None not in insert and M23.budget(*insert) and read is not None and read <= 1.15))
    evictions = [med(f"cell beside an ordered read of every stream's {r}", "Resident evictions in the capture") for r in READS]
    out.append(("11. no Resident eviction pass in a capture with an ordered read",
                all(value == 0 for value in evictions if value is not None)))
    out.append(("12. every ordered read hands out every stream's every sequence once",
                all(every(f"cell beside an ordered read of every stream's {r}", "every stream's every sequence once (1 yes)") for r in READS)))
    entries = med("ordered scans of entries alone", "entries a second")
    whole = med("ordered scans of rows alone", "rows a second")
    fresh = (med("ordered scans of entries alone after a restart", "entries a second"),
             med("ordered scans of rows alone after a restart", "rows a second"))
    out.append((f"13. alone, at least 200,000 entries and 20,000 whole rows a second ({entries}, {whole}; after a "
                f"restart {fresh[0]}, {fresh[1]})",
                entries is not None and whole is not None and entries >= 200_000 and whole >= 20_000))
    steps = [med(f"cell beside an ordered read of every stream's {r}", "scan steps past 100 us in the capture") for r in READS]
    out.append((f"14. no scan step past 100 us in a capture with an ordered read ({steps})",
                all(value == 0 for value in steps if value is not None)))
    return out


def main():
    """Every section's figures, then the side cluster's predictions judged"""
    args = sys.argv[1:]
    root = args[0]
    streams = int(args[args.index("--streams") + 1]) if "--streams" in args else 64
    seqs = int(args[args.index("--seqs") + 1]) if "--seqs" in args else 65536
    rounds = load(root)
    rows = round_figures(rounds, streams * seqs)
    print(f"# M27's exit, its side cluster: {len({r for r, _ in rounds})} rounds, {streams} streams of {seqs} sequences")
    for key in sorted({key for (key, _) in rows}):
        print(f"\n### {key}\n")
        print("| Figure | Rounds |")
        print("| --- | --- |")
        for (k, name), values in sorted(rows.items()):
            if k == key:
                print(f"| {name} | {M23.cell(values)} |")
    print("\n### The predictions\n")
    print("| Prediction | Held |")
    print("| --- | --- |")
    for line, held in judge(rows):
        print(f"| {line} | {'yes' if held else 'no'} |")


if __name__ == "__main__":
    main()
