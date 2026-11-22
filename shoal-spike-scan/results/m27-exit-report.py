#!/usr/bin/env python3
"""M27's exit's report, its side cluster's half: the rounds of m27-exit-lab.sh read beside its predictions.

    python3 -I shoal-spike-scan/results/m27-exit-report.py <captures> [--streams N] [--seqs N]

<captures> holds each round's captures, `m27-r<round>-<load|entries|rows|alone>`, whole or slimmed. For each round it
reads:

- the cell (rw50) alone and beside an ordered read of every stream of `Series`, its entries and its whole rows: W7's
  read and insert clauses, each p99 during the whole read within `max(1.10 x before, before + 0.1 ms)`, and the cell's
  figures before, during and after;
- each ordered read beside the cell: what it handed out, which must be every stream's every sequence once, its
  seconds and what it handed out a second;
- the ordered kind alone, scans of one stream after another: entries and rows a second, and the member that answered
  the most;
- each capture's scan steps past 100 us and its `Resident` evictions, every arm since the restart before it.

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

ROUND = re.compile(r"^m27-r(\d+)-(load|entries|rows|alone)(\.json)?$")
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


def members_by_rows(scan):
    """Each member's rows in an ordered arm's record, most first"""
    members = scan.get("members") or {}
    return sorted(((name, (figures or {}).get("rows", 0)) for name, figures in members.items()),
                  key=lambda pair: -pair[1])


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
        elif which == "alone":
            for body, arm in (("entries", "order/Series/none"), ("rows", "order/Series/rows/none")):
                run = M23.arm(capture, arm)
                if not run:
                    continue
                key = f"ordered scans of {body} alone"
                scan = run["measured"].get("scan") or {}
                M23.put(rows, key, f"{body} a second", round_, scan.get("rows_per_sec"))
                M23.put(rows, key, "streams a second", round_, (scan.get("scans") or 0) / max(run.get("secs") or 1, 1))
                M23.put(rows, key, "page p99 ms", round_, (scan.get("read") or {}).get("p99_ms"))
                ranked = members_by_rows(scan)
                grand = sum(count for _, count in ranked) or 1
                for name, count in ranked:
                    M23.put(rows, key, f"{name}'s share", round_, count / grand)
    return rows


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
    out.append((f"13. alone, at least 200,000 entries and 20,000 whole rows a second ({entries}, {whole})",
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
