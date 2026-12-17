#!/usr/bin/env python3
"""O213's lab report: Inline listed alone, side A against side B, from o213-lab.sh's captures (taken from O191's,
o191-report.py, its arms named o213-).

    python3 -I shoal-spike-scan/results/o213/o213-report.py <captures>

<captures> holds each round's captures, `o213-r<round>-<A|B>`, whole or slimmed with their nodes' series kept. From
each arm (`list/Inline/none`) it reads, for the Zen1 hosts together and for europa apart:

- device bytes an entry: the hosts' devices' read bytes over the arm, over the entries their members listed;
- archived entries a read: the partitions their members' walks took from archives over the archive reads they
  issued, from each member's own scan figures across the arm's series;
- map bytes an entry: the bytes their walks read of their archive maps, over the entries they listed;
- record bytes an archived entry: the device's bytes less the map's, over the partitions taken from archives;
- kept a read on: what the walks took from their page's kept records, over the partitions taken from archives;

and the arm's entries a second. Each is printed as its median and range a side, side B's median over side A's, and
whether the sides' ranges are disjoint, which is when a difference is a result.
"""

import importlib.util
import pathlib
import re
import statistics
import sys

HERE = pathlib.Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("m23_report", HERE.parent / "m23-report.py")
M23 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(M23)

ARM = re.compile(r"^o213-r(\d+)-([AB])(\.json)?$")
GROUPS = (("Zen1 hosts'", ("titan", "hyperion")), ("europa's", ("europa",)))


def load(root):
    """Every arm's capture under a directory, whole or slimmed, by its round and its side"""
    arms = {}
    for path in sorted(pathlib.Path(root).iterdir()):
        match = ARM.match(path.name)
        if not match:
            continue
        file = path if path.is_file() else path / "bench.json"
        if file.exists():
            with open(file, encoding="utf-8") as handle:
                arms[(int(match.group(1)), match.group(2))] = M23.json.load(handle)
    return arms


def moved(run, field):
    """What each member's scan class figure moved over a run's series, from the first sample holding the member to
    the last, by member"""
    series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(series) < 2:
        return {}
    by_member = {}
    for member, last in series[-1]["scans"].items():
        first = next((sample["scans"][member] for sample in series if member in sample["scans"]), {})
        by_member[member] = ((last or {}).get("scan") or {}).get(field, 0) - ((first or {}).get("scan") or {}).get(field, 0)
    return by_member


def entries_of(run, scan, members):
    """The entries some members listed over a run and its warmup"""
    warm = (run.get("warmup") or {}).get("scan") or {}
    return sum(((scan.get("members") or {}).get(member) or {}).get("rows", 0)
               + ((warm.get("members") or {}).get(member) or {}).get("rows", 0) for member in members)


def arm_figures(capture):
    """One arm's figures, by name"""
    run = M23.arm(capture, "list/Inline/none")
    if not run:
        return {}
    scan = run["measured"].get("scan") or {}
    out = {"entries a second": scan.get("rows_per_sec"), "whole listings": scan.get("scans")}
    archived, reads, maps, kept = (moved(run, field) for field in ("archived", "reads", "map_bytes", "kept"))
    for name, members in GROUPS:
        entries = entries_of(run, scan, members)
        device = M23.device_sum(run, "read_bytes", members)
        held = sum(archived.get(member, 0) for member in members)
        issued = sum(reads.get(member, 0) for member in members)
        map_bytes = sum(maps.get(member, 0) for member in members)
        taken = sum(kept.get(member, 0) for member in members)
        if entries:
            out[f"{name} device bytes an entry"] = device / entries
            out[f"{name} map bytes an entry"] = map_bytes / entries
        if issued:
            out[f"{name} archived entries a read"] = held / issued
        if held:
            out[f"{name} record bytes an archived entry"] = max(device - map_bytes, 0) / held
            out[f"{name} kept share of the archived"] = taken / held
    return out


def spread(values):
    """The median of some values and their range, as text"""
    values = sorted(value for value in values if value is not None)
    if not values:
        return "-", None, None, None
    median = statistics.median(values)
    # whole numbers past a thousand, three figures below
    shown = (lambda value: f"{value:,.0f}") if abs(median) >= 1000 else (lambda value: f"{value:,.3g}")
    return f"{shown(median)} [{shown(values[0])}, {shown(values[-1])}]", median, values[0], values[-1]


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    arms = load(sys.argv[1])
    if not arms:
        sys.exit(f"no capture of O213's arms under {sys.argv[1]}")
    by_side = {"A": {}, "B": {}}
    for (round_, side), capture in sorted(arms.items()):
        for name, value in arm_figures(capture).items():
            by_side[side].setdefault(name, []).append(value)
    names = sorted(set(by_side["A"]) | set(by_side["B"]))
    rounds = sorted({round_ for round_, _ in arms})
    print(f"O213 on the lab, Inline listed alone: {len(rounds)} rounds ({', '.join(str(r) for r in rounds)}), "
          f"{len(by_side['A'].get('entries a second', []))} arms of side A and {len(by_side['B'].get('entries a second', []))} of side B")
    print()
    print("| Figure | Side A | Side B | B / A | Disjoint |")
    print("| --- | ---: | ---: | ---: | --- |")
    for name in names:
        a_text, a_med, a_lo, a_hi = spread(by_side["A"].get(name, []))
        b_text, b_med, b_lo, b_hi = spread(by_side["B"].get(name, []))
        ratio = f"{b_med / a_med:.3f}" if a_med and b_med is not None else "-"
        if None in (a_lo, a_hi, b_lo, b_hi):
            disjoint = "-"
        else:
            disjoint = "yes" if b_hi < a_lo or b_lo > a_hi else "no"
        print(f"| {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")


if __name__ == "__main__":
    main()
