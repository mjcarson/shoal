#!/usr/bin/env python3
"""o190-beside-the-cell's lab report: the cell beside a listing of recently read rows, side A against side B.

    python3 -I shoal-spike-scan/results/o190/lab-report.py <captures> [--objects N] [--prefix o190q]

<captures> holds each arm's capture from o190-lab.sh, `o190-r<round>-<A|B>`, or with `--prefix o190q` a quick pass's
`o190q-r<round>-<A|B>`, whole or slimmed with the cell's series beside the listing kept (`rw50/b1/scan`). Side A shares a row held as its
archive's bytes whole, as every listing did before O190; side B captures it as its fields (O190). Each arm follows a
restart of every node and a get pass (F171) of every Inline object through each member at `One`. If an `env`
directory sits beside <captures>, each arm's `env/<label>.txt` names the environment its nodes ran with, and the
side that environment says is checked against the label's.

From each arm it reads:

- W7's clauses: the cell's read and insert p99 before, during and after the listings, during over before, and its
  share of W7's budget `max(1.10 x before, before + 0.1 ms)`, which is within the budget at 1.0 or under;
- the listings: whole listings in the window and whether each listed every object once, the seconds a listing,
  and entries a second;
- what the listing read: each member's entries read from memory and from archives, over the arm's series, and the
  bytes its walks handed out an entry, which sharing a row whole makes its inline bytes;
- what it cost the loop: each member's capture and encode steps' own cpu an entry, and the scan steps past 100 us
  and 1 ms and the longest since the restart (M23's `scan_steps`), and the merges' polls past 100 us over the arm;
- memory: the evictions by the process's memory, by a shard's budget and at its floor, since the restart;
- the get pass: each member's gets, the objects it found none of, those with other bytes, and its seconds.

Each is printed as its median and range a side, side B's median over side A's, and whether the sides' ranges are
disjoint, which is when a difference is a result; then the rounds within W7's budget a side.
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

ARM = re.compile(r"^(o190q?)-r(\d+)-([AB])(\.json)?$")
GROUPS = (("Zen1 hosts'", ("titan", "hyperion")), ("europa's", ("europa",)))
MEMBERS = ("europa", "titan", "hyperion")


def load(root, prefix):
    """Every arm's capture of one run under a directory, whole or slimmed, by its round and its side, with its label

    Arguments:
        root: the directory
        prefix: the run's labels' prefix, `o190` for the rounds or `o190q` for a quick pass, whose rounds share numbers
    """
    arms = {}
    for path in sorted(pathlib.Path(root).iterdir()):
        match = ARM.match(path.name)
        # another run's arm, whose round would stand in for this one's
        if not match or match.group(1) != prefix:
            continue
        file = path if path.is_file() else path / "bench.json"
        if file.exists():
            with open(file, encoding="utf-8") as handle:
                label = f"{match.group(1)}-r{match.group(2)}-{match.group(3)}"
                arms[(int(match.group(2)), match.group(3))] = (label, M23.json.load(handle))
    return arms


def env_side(root, label):
    """The side an arm's environment says its nodes ran: A if every host's node ran with M26_RESIDENT_WHOLE=1, B if
    none did, `mixed` otherwise, or none with no record of it"""
    path = pathlib.Path(root).resolve().parent / "env" / f"{label}.txt"
    if not path.exists():
        return None
    armed = [("M26_RESIDENT_WHOLE=1" in line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    if armed and all(armed):
        return "A"
    if not any(armed):
        return "B"
    return "mixed"


def figure(sample, path):
    """A nested figure of one member's scan figures, by its path of keys, or nothing"""
    value = sample
    for key in path:
        # a key into a record, or an index into a list of counts such as the steps past 100 us, 1 ms and 10 ms
        if isinstance(value, dict):
            value = value.get(key)
        elif isinstance(value, list) and isinstance(key, int) and key < len(value):
            value = value[key]
        else:
            value = None
    return value or 0


def moved(run, path):
    """What a scan figure moved over a run's series on each member, from the first sample holding it to the last"""
    series = [sample for sample in run.get("server_series") or [] if sample.get("scans")]
    if len(series) < 2:
        return {}
    out = {}
    for member, last in series[-1]["scans"].items():
        first = next((sample["scans"][member] for sample in series if member in sample["scans"]), {})
        out[member] = figure(last, path) - figure(first, path)
    return out


def memory_counts(capture, field):
    """A memory figure on every member since the restart before a capture, from its last sample, summed"""
    last = None
    for entry in capture.get("arms", []):
        for run in entry.get("runs", []):
            for sample in run.get("server_series") or []:
                if sample.get("memory"):
                    last = sample["memory"]
    if last is None:
        return None
    return sum((figures or {}).get(field, 0) for figures in last.values())


def share(before, during):
    """A p99 during over W7's budget of its before, max(1.10 x, + 0.1 ms): within the budget at 1.0 or under"""
    return during / max(1.10 * before, before + 0.1)


def arm_figures(capture, objects):
    """One arm's figures, by name"""
    out = {}
    run = M23.arm(capture, "rw50/b1/scan")
    if not run or not run.get("event"):
        return out
    windows = run["event"].get("windows") or {}
    before, during, after = windows.get("before"), windows.get("during"), windows.get("after")
    # W7's clauses, read and insert, over the listings' own seconds
    for kind in ("read", "insert"):
        b, d, a = M23.p99(before, kind), M23.p99(during, kind), M23.p99(after, kind)
        out[f"cell {kind} p99 ms before"] = b
        out[f"cell {kind} p99 ms during"] = d
        out[f"cell {kind} p99 ms after"] = a
        if b and d:
            out[f"cell {kind} p99 during / before"] = d / b
            out[f"cell {kind} p99 share of W7's budget"] = share(b, d)
        if b and d and a:
            out[f"cell {kind} p99 during / mean of before and after"] = d / ((b + a) / 2)
        out[f"cell {kind}s a second during"] = ((during or {}).get(kind) or {}).get("per_sec")
        out[f"cell {kind}s during the window"] = ((during or {}).get(kind) or {}).get("ok")
    # the listings: every object once a listing, their time and rate
    scan = run["measured"].get("scan") or {}
    scans, rows = scan.get("scans") or 0, scan.get("rows") or 0
    out["whole listings in the window"] = scans
    if scans and objects:
        out["every listing listed every object once (1 yes)"] = int(rows == scans * objects)
    secs = M23.event_secs(run)
    if secs and scans:
        out["seconds a whole listing"] = secs / scans
        out["listing window s"] = secs
        out["entries a second, the listings"] = rows / secs
    # what the listings read, and what each member's walks handed out an entry
    resident, archived = moved(run, ("scan", "resident")), moved(run, ("scan", "archived"))
    handed, partitions = moved(run, ("scan", "bytes")), moved(run, ("scan", "partitions"))
    loop = {member: moved(run, ("scan", "captures", "all", "cpu_ns")).get(member, 0)
            + moved(run, ("scan", "encodes", "all", "cpu_ns")).get(member, 0) for member in MEMBERS}
    merges_past = moved(run, ("scan", "polls", "merges", "past", 0))
    for member in MEMBERS:
        read = resident.get(member, 0) + archived.get(member, 0)
        if read:
            out[f"{member}'s entries from memory"] = resident.get(member, 0) / read
        if partitions.get(member):
            out[f"{member}'s bytes walked an entry"] = handed.get(member, 0) / partitions[member]
    for name, members in GROUPS:
        listed = sum(partitions.get(member, 0) for member in members)
        if listed:
            out[f"{name} loop ns an entry"] = sum(loop.get(member, 0) for member in members) / listed
    out["entries from memory, every member"] = (sum(resident.values()) / (sum(resident.values()) + sum(archived.values()))
                                                if (sum(resident.values()) + sum(archived.values())) else None)
    out["merge polls past 100 us in the arm"] = sum(merges_past.values()) if merges_past else None
    steps = M23.scan_steps(capture)
    if steps:
        out["scan steps past 100 us since the restart"] = steps[0][0]
        out["scan steps past 1 ms since the restart"] = steps[0][1]
        out["longest scan step us since the restart"] = steps[1]
    # memory since the restart
    for field in ("evicted_by_resident", "evicted_by_budget", "evicted_at_floor"):
        out[f"{field} since the restart"] = memory_counts(capture, field)
    # the get pass before the arm
    for passed in capture.get("get_passes") or []:
        for member, gets in (passed.get("members") or {}).items():
            out[f"{member}'s get pass gets"] = gets.get("gets")
            out[f"{member}'s get pass not found"] = gets.get("missing")
            out[f"{member}'s get pass other bytes"] = gets.get("mismatched")
            out[f"{member}'s get pass s"] = gets.get("secs")
            out[f"{member}'s get pass failed"] = sum((gets.get("failed") or {}).values())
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
    """Every figure a side, then each side's rounds within W7's budget"""
    args = sys.argv[1:]
    objects, prefix = 262144, "o190"
    if "--objects" in args:
        at = args.index("--objects")
        objects = int(args[at + 1])
        del args[at:at + 2]
    if "--prefix" in args:
        at = args.index("--prefix")
        prefix = args[at + 1]
        del args[at:at + 2]
    if len(args) != 1:
        sys.exit(__doc__)
    arms = load(args[0], prefix)
    if not arms:
        sys.exit(f"no capture of o190-lab.sh's arms under {args[0]}")
    by_side = {"A": {}, "B": {}}
    sides_ran = []
    for (round_, side), (label, capture) in sorted(arms.items()):
        ran = env_side(args[0], label)
        sides_ran.append(f"{label}: ran {ran or 'unrecorded'}")
        for name, value in arm_figures(capture, objects).items():
            by_side[side].setdefault(name, []).append(value)
    names = sorted(set(by_side["A"]) | set(by_side["B"]))
    rounds = sorted({round_ for round_, _ in arms})
    print(f"o190-beside-the-cell on the lab: {len(rounds)} rounds ({', '.join(str(r) for r in rounds)}); "
          f"side A shares a recently read row whole, side B captures it as its fields")
    print()
    print("Each arm's environment: " + "; ".join(sides_ran))
    print()
    print("| Figure | Side A | Side B | B / A | Disjoint |")
    print("| --- | ---: | ---: | ---: | --- |")
    for name in names:
        a_text, a_med, a_lo, a_hi = spread(by_side["A"].get(name, []))
        b_text, b_med, b_lo, b_hi = spread(by_side["B"].get(name, []))
        ratio = f"{b_med / a_med:.3f}" if a_med and b_med is not None else "-"
        if None in (a_lo, a_hi, b_lo, b_hi) or len(by_side["A"].get(name, [])) < 2:
            disjoint = "-"
        else:
            disjoint = "yes" if b_hi < a_lo or b_lo > a_hi else "no"
        print(f"| {name} | {a_text} | {b_text} | {ratio} | {disjoint} |")
    print()
    # W7 judged a side at its medians, and round by round
    for side in ("A", "B"):
        for kind in ("read", "insert"):
            shares = [value for value in by_side[side].get(f"cell {kind} p99 share of W7's budget", []) if value is not None]
            if shares:
                within = sum(1 for value in shares if value <= 1.0)
                print(f"side {side}, W7's {kind} clause: median share {statistics.median(shares):.3f}, "
                      f"{'held' if statistics.median(shares) <= 1.0 else 'missed'} at the median, "
                      f"{within} of {len(shares)} rounds within")


if __name__ == "__main__":
    main()
