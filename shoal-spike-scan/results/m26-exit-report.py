#!/usr/bin/env python3
"""M26's exit's report: the rounds of m26-exit-lab.sh read beside its predictions.

    python3 -I shoal-spike-scan/results/m26-exit-report.py <captures> [--inline N] [--striped N]

<captures> holds each round's captures, `m26-r<round>-<load|inline|striped|alone>`, whole or slimmed. For
each round it reads:

- the cell (rw50) alone and beside a listing of each bucket: W7's read and insert clauses, each p99 during a
  whole listing within `max(1.10 x before, before + 0.1 ms)`, and the cell's figures before, during and after;
- each listing beside the cell: its entries, which must be every object of its bucket once, its seconds and its
  entries a second;
- each bucket listed alone, whole listings back to back: entries a second, the member that answered the most,
  the device bytes each entry cost on the SSDs, and whether every whole listing listed every object;
- each capture's scan steps past 100 us and its `Resident` evictions, every arm since the restart before it.

M23's report (`m23-report.py`, beside it) reads a capture's windows, steps and evictions; this one only names
what M26 asks of them. Each figure is printed as its median and range over the rounds, then the predictions
(`m26-exit/predictions.md`) are judged on the medians.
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

ROUND = re.compile(r"^m26-r(\d+)-(load|inline|striped|alone)(\.json)?$")
BUCKETS = ("Inline", "Striped")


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


def members_by_entries(scan):
    """Each member's entries in a listing's record, most first"""
    members = scan.get("members") or {}
    return sorted(((name, (figures or {}).get("rows", 0)) for name, figures in members.items()),
                  key=lambda pair: -pair[1])


def device_bytes_an_entry(run, scan, members):
    """The bytes some hosts' devices read over a run, over the entries their members listed in it and its warmup"""
    warm = (run.get("warmup") or {}).get("scan") or {}
    entries = sum(((scan.get("members") or {}).get(member) or {}).get("rows", 0)
                  + ((warm.get("members") or {}).get(member) or {}).get("rows", 0) for member in members)
    if not entries:
        return None
    return M23.device_sum(run, "read_bytes", members) / entries


def whole_listings_once(scan, objects):
    """Whether whole listings back to back listed every object once each: their entries no fewer than a whole
    bucket each and fewer than one more, the last cut by the arm's end"""
    scans, rows = scan.get("scans") or 0, scan.get("rows") or 0
    if not scans or not objects:
        return None
    return scans * objects <= rows < (scans + 1) * objects


def round_figures(rounds, objects):
    """Every round's figures, by section and name, a value a round"""
    rows = {}
    for (round_, which), capture in rounds.items():
        if which in ("inline", "striped"):
            bucket = which.capitalize()
            key = f"cell beside a listing of {bucket}"
            alone = M23.arm(capture, "rw50/b1/none")
            if alone:
                for kind in ("read", "insert"):
                    M23.put(rows, "cell alone", f"{kind} p99 ms", round_, M23.p99(alone["measured"], kind))
                    M23.put(rows, "cell alone", f"{kind}s a second", round_, (alone["measured"].get(kind) or {}).get("per_sec"))
                # how busy each host's devices were under the cell alone, which the load before it leaves behind
                for name, members in M23.GROUPS:
                    secs = M23.device_secs(alone, members)
                    if secs:
                        M23.put(rows, "cell alone", f"{name} device busy ms a second, beside {bucket}", round_,
                                M23.device_sum(alone, "busy_ms", members) / len(members) / secs)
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
                # beside the cell's own drift over a long arm, as M23's report reads it: during over the mean of its
                # before and after, which a listing that finished leaves the after window free of
                if b and d and a:
                    M23.put(rows, key, f"{kind} p99 during / mean of before and after", round_, d / ((b + a) / 2))
                M23.put(rows, key, f"{kind}s a second before", round_, ((before or {}).get(kind) or {}).get("per_sec"))
                M23.put(rows, key, f"{kind}s a second during", round_, ((during or {}).get(kind) or {}).get("per_sec"))
            scan = run["measured"].get("scan") or {}
            M23.put(rows, key, "entries listed", round_, scan.get("rows"))
            M23.put(rows, key, "whole listings", round_, scan.get("scans"))
            if objects.get(bucket) and scan.get("scans") == 1:
                M23.put(rows, key, "every object listed once (1 yes)", round_, int(scan.get("rows") == objects[bucket]))
            M23.put(rows, key, "whole listing s", round_, M23.event_secs(run))
            M23.put(rows, key, "entries a second during", round_, ((during or {}).get("scan") or {}).get("rows_per_sec"))
        elif which == "alone":
            for bucket in BUCKETS:
                run = M23.arm(capture, f"list/{bucket}/none")
                if not run:
                    continue
                key = f"{bucket} listed alone"
                scan = run["measured"].get("scan") or {}
                M23.put(rows, key, "entries a second", round_, scan.get("rows_per_sec"))
                M23.put(rows, key, "pages a second", round_, scan.get("pages_per_sec"))
                if scan.get("pages"):
                    M23.put(rows, key, "entries a page", round_, (scan.get("rows") or 0) / scan["pages"])
                M23.put(rows, key, "whole listings", round_, scan.get("scans"))
                once = whole_listings_once(scan, objects.get(bucket))
                if once is not None:
                    M23.put(rows, key, "every whole listing listed every object (1 yes)", round_, int(once))
                ranked = members_by_entries(scan)
                total = sum(entries for _, entries in ranked) or 1
                for name, entries in ranked:
                    M23.put(rows, key, f"{name}'s share of the entries", round_, entries / total)
                if ranked:
                    M23.put(rows, key, "europa answered the most (1 yes)", round_, int(ranked[0][0] == "europa"))
                M23.put(rows, key, "page p99 ms", round_, (scan.get("read") or {}).get("p99_ms"))
                for name, members in M23.GROUPS:
                    M23.put(rows, key, f"{name} device bytes an entry", round_, device_bytes_an_entry(run, scan, members))
    return rows


def judge(rows):
    """Each prediction against the rounds' medians, a line each"""
    def med(key, name):
        values = rows.get((key, name))
        return statistics.median(values.values()) if values else None

    def every(key, name):
        values = rows.get((key, name))
        return bool(values) and all(value == 1 for value in values.values())

    out = []
    once = all(every(f"cell beside a listing of {b}", "every object listed once (1 yes)") for b in BUCKETS) and all(
        every(f"{b} listed alone", "every whole listing listed every object (1 yes)") for b in BUCKETS)
    out.append(("1. every listing lists every object once", once))
    for number, kind in (("2", "read"), ("3", "insert")):
        held = []
        for bucket in BUCKETS:
            key = f"cell beside a listing of {bucket}"
            before, during = med(key, f"{kind} p99 ms before"), med(key, f"{kind} p99 ms during")
            held.append(before is not None and during is not None and M23.budget(before, during))
        out.append((f"{number}. W7's {kind} clause beside a listing of either bucket, at the median", all(held)))
    evictions = [med(f"cell beside a listing of {b}", "Resident evictions in the capture") for b in BUCKETS]
    out.append(("4. no Resident eviction pass in a capture with a listing (steps reported beside it)",
                all(value == 0 for value in evictions if value is not None)))
    inline = med("Inline listed alone", "entries a second")
    out.append((f"5. the cluster lists Inline alone at 15,000 entries a second or more ({inline})",
                inline is not None and inline >= 15000 and every("Inline listed alone", "europa answered the most (1 yes)")))
    striped = med("Striped listed alone", "entries a second")
    ratio = striped / inline if striped and inline else None
    out.append((f"6. Striped within 0.75 and 1.33 times Inline's entries a second ({ratio})",
                ratio is not None and 0.75 <= ratio <= 1.33))
    zen1 = med("Inline listed alone", "Zen1 hosts' device bytes an entry")
    out.append((f"7. Inline's listing reads at most 1,000 device bytes an entry on the 970 EVOs ({zen1})",
                zen1 is not None and zen1 <= 1000))
    return out


def main():
    """Every section's figures, then the predictions judged"""
    args = sys.argv[1:]
    root = args[0]
    objects = {"Inline": 262144, "Striped": 262144}
    for flag, bucket in (("--inline", "Inline"), ("--striped", "Striped")):
        if flag in args:
            objects[bucket] = int(args[args.index(flag) + 1])
    rounds = load(root)
    rows = round_figures(rounds, objects)
    print(f"# M26's exit: {len({r for r, _ in rounds})} rounds, {objects['Inline']} objects in Inline and "
          f"{objects['Striped']} in Striped")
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
